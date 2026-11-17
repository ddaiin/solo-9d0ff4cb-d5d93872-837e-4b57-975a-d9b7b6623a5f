"""路由决策审计 API 端到端自测（不依赖 Docker，直接驱动本地四个进程）。

覆盖：
G1. 每次 /routes 查询落一条审计：实例/服务/状态码/实际节点与修订/请求 ID
G2. 两实例共享审计库，seq 全局单调，按服务可回看、after_seq 可增量
G3. 回源失败/跨修订 409：只记录最终对外结果（每个请求恰好一条），原因可回看
G4. 源失联降级：degraded=1 的旧快照记录与已核实现役路由（valid）明确区分
G5. 记录不可变：后来发布、快照改动（debug/reset 之外的重新发布）不改写旧记录
G6. 审计落库故障：成功与失败路由都不返回，统一 503 明确报不可用；
    原快照库不受影响；故障解除后恢复记录
G7. 并发不串单：N 个并发请求各自的 request_id/instance_id 归属正确，无重复无错配
G8. 多服务过滤、/docs 可用
"""
from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
PY = str(ROOT / ".venv" / "bin" / "python")
DATA = ROOT / "data"
LOG = DATA / "logs"
SRC, C1, C2 = "http://127.0.0.1:8080", "http://127.0.0.1:8081", "http://127.0.0.1:8082"

PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, str, str]] = []


def record(name: str, ok: bool, detail: str = "") -> None:
    results.append((PASS if ok else FAIL, name, detail))
    print(f"[{PASS if ok else FAIL}] {name} {detail}")


class Stack:
    def __init__(self) -> None:
        self.procs: list[subprocess.Popen] = []

    def start(self, what: str, port: int, env: dict[str, str]) -> subprocess.Popen:
        log = open(LOG / f"audit_{what}_{port}.log", "ab")
        p = subprocess.Popen(
            [PY, "-m", "uvicorn", f"app.{what}:app", "--host", "127.0.0.1", "--port", str(port)],
            cwd=str(ROOT),
            env={**os.environ, **env},
            stdout=log,
            stderr=subprocess.STDOUT,
            preexec_fn=os.setsid,
        )
        self.procs.append(p)
        return p

    def stop_all(self) -> None:
        for p in self.procs:
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGTERM)
            except ProcessLookupError:
                pass
        for p in self.procs:
            try:
                p.wait(timeout=5)
            except Exception:
                try:
                    os.killpg(os.getpgid(p.pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass


async def wait_ready(client: httpx.AsyncClient, urls: list[str], timeout: float = 20) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        ok = True
        for u in urls:
            try:
                r = await client.get(u)
                if r.status_code != 200:
                    ok = False
            except Exception:
                ok = False
        if ok:
            return
        await asyncio.sleep(0.3)
    raise RuntimeError("services did not become ready")


async def main() -> int:
    DATA.mkdir(exist_ok=True)
    LOG.mkdir(parents=True, exist_ok=True)
    for f in (DATA / "audit_src.db", DATA / "audit_cache.db", DATA / "audit_audit.db"):
        for suffix in ("", "-wal", "-shm"):
            Path(str(f) + suffix).unlink(missing_ok=True)

    stack = Stack()
    base_env = {
        "SOURCE_DB": str(DATA / "audit_src.db"),
        "CACHE_DB": str(DATA / "audit_cache.db"),
        "AUDIT_DB": str(DATA / "audit_audit.db"),
    }
    stack.start("source", 8080, base_env)
    stack.start("cache", 8081, {**base_env, "SOURCE_BASE": SRC, "INSTANCE_ID": "cache1"})
    c1_proc = stack.procs[-1]
    stack.start("cache", 8082, {**base_env, "SOURCE_BASE": SRC, "INSTANCE_ID": "cache2"})

    try:
        async with httpx.AsyncClient(timeout=45) as c:
            await wait_ready(c, [f"{SRC}/docs", f"{C1}/health", f"{C2}/health"])
            await c.post(f"{C1}/debug/reset")
            await c.post(f"{SRC}/admin/fault", json={"mode": "ok", "delay": 0, "code": 500})

            svc = "payments"
            # ------------------------------------------------ G1/G2: 基本字段 + 跨实例共享
            await c.post(f"{SRC}/admin/publish",
                         json={"service": svc, "nodes": ["10.0.0.1:80", "10.0.0.2:80"]})
            r1 = await c.get(f"{C1}/routes/{svc}")
            r2 = await c.get(f"{C2}/routes/{svc}")
            body1, body2 = r1.json(), r2.json()
            entries = (await c.get(f"{C1}/audit/routes/{svc}")).json()["entries"]
            by_req = {e["request_id"]: e for e in entries}
            e1, e2 = by_req.get(body1["request_id"]), by_req.get(body2["request_id"])
            ok_g1 = (
                r1.status_code == 200 and r2.status_code == 200
                and e1 is not None and e2 is not None
                and e1["instance_id"] == "cache1" and e2["instance_id"] == "cache2"
                and e1["status_code"] == 200 and e2["status_code"] == 200
                and e1["revision"] == 1 and e2["revision"] == 1
                and e1["nodes"] == ["10.0.0.1:80", "10.0.0.2:80"]
                and e2["nodes"] == ["10.0.0.1:80", "10.0.0.2:80"]
                and e1["degraded"] is False and e1["snapshot_status"] == "valid"
                and e2["from_cache"] is True and e2["degraded"] is False
            )
            record("G1 审计记录实例/服务/状态/实际节点与修订/请求ID", ok_g1,
                   f"instances={e1 and e1['instance_id']},{e2 and e2['instance_id']} "
                   f"seqs={[e['seq'] for e in entries]}")

            seqs = [e["seq"] for e in entries]
            ok_g2 = seqs == sorted(seqs) and len(set(seqs)) == len(seqs)
            # after_seq 增量
            inc = (await c.get(f"{C2}/audit/routes/{svc}",
                               params={"after_seq": seqs[0]})).json()["entries"]
            ok_g2 = ok_g2 and [e["seq"] for e in inc] == seqs[1:]
            record("G2 共享审计库 seq 全局单调、按服务回看、after_seq 增量", ok_g2,
                   f"seqs={seqs} after_seq={[e['seq'] for e in inc]}")

            # ------------------------------------------------ G3: 回源失败只记最终结果
            await c.post(f"{SRC}/admin/publish",
                         json={"service": svc, "nodes": ["10.0.0.3:80"]})  # rev2
            await c.post(f"{SRC}/admin/fault", json={"mode": "error", "code": 500})
            rf = await c.get(f"{C1}/routes/{svc}")
            fail_req = rf.json()["detail"]["request_id"]
            await c.post(f"{SRC}/admin/fault", json={"mode": "ok"})
            await asyncio.sleep(3.2)  # 过冷却
            rr = await c.get(f"{C2}/routes/{svc}")  # rev2 成功
            entries = (await c.get(f"{C1}/audit/routes/{svc}")).json()["entries"]
            fail_entries = [e for e in entries if e["request_id"] == fail_req]
            ok_g3a = (
                rf.status_code == 503 and len(fail_entries) == 1
                and fail_entries[0]["status_code"] == 503
                and fail_entries[0]["revision"] == 2
                and fail_entries[0]["nodes"] is None
                and "injected error 500" in (fail_entries[0]["reason"] or "")
            )
            record("G3a 回源失败每请求恰好一条最终 503 审计，原因可回看、无节点泄露",
                   ok_g3a, f"count={len(fail_entries)} reason={fail_entries[0]['reason'] if fail_entries else None}")

            # 慢回源跨修订 409 也只记最终结果
            await c.post(f"{SRC}/admin/publish",
                         json={"service": svc, "nodes": ["10.0.0.4:80"]})  # rev3
            await c.post(f"{SRC}/admin/fault", json={"mode": "delay", "delay": 2.0})
            t0 = time.time()
            task_409 = asyncio.create_task(c.get(f"{C1}/routes/{svc}"))
            await asyncio.sleep(0.8)
            await c.post(f"{SRC}/admin/publish",
                         json={"service": svc, "nodes": ["10.0.0.5:80"]})  # rev4
            await c.post(f"{SRC}/admin/fault", json={"mode": "ok"})
            r409 = await task_409
            elapsed = time.time() - t0
            req_409 = r409.json()["detail"]["request_id"]
            entries = (await c.get(f"{C2}/audit/routes/{svc}")).json()["entries"]
            e409 = [e for e in entries if e["request_id"] == req_409]
            ok_g3b = (r409.status_code == 409 and len(e409) == 1
                      and e409[0]["status_code"] == 409 and e409[0]["nodes"] is None
                      and "revision advanced" in (e409[0]["reason"] or "")
                      and elapsed >= 1.5)
            record("G3b 跨修订 409 只记最终对外结果（单条、无节点）", ok_g3b,
                   f"status={r409.status_code} count={len(e409)} elapsed={elapsed:.1f}s")

            # ------------------------------------------------ G4: 源失联降级与现役路由区分
            r_latest = await c.get(f"{C1}/routes/{svc}")  # 先确保 rev4 已缓存
            ok_cache = r_latest.status_code == 200 and r_latest.json()["revision"] == 4
            # 找 source 进程并 kill
            src_proc = next(p for p in stack.procs if p.args and "source" in " ".join(p.args))
            os.killpg(os.getpgid(src_proc.pid), signal.SIGKILL)
            await asyncio.sleep(0.5)
            rd = await c.get(f"{C2}/routes/{svc}")
            deg_req = rd.json().get("request_id")
            ok_g4a = (rd.status_code == 200 and rd.json().get("degraded") is True
                      and rd.json()["revision"] == 4)
            entries = (await c.get(f"{C1}/audit/routes/{svc}")).json()["entries"]
            deg_entry = next(e for e in entries if e["request_id"] == deg_req)
            fresh_entries = [e for e in entries
                             if e["status_code"] == 200 and not e["degraded"]
                             and e["revision"] == 4]
            ok_g4b = (deg_entry["degraded"] is True
                      and deg_entry["snapshot_status"] == "stale"
                      and deg_entry["nodes"] == ["10.0.0.5:80"]
                      and all(e["snapshot_status"] == "valid" for e in fresh_entries))
            record("G4 源失联降级记录(degraded/stale)与已核实现役路由(valid)明确区分",
                   ok_g4a and ok_g4b,
                   f"degraded={deg_entry['degraded']} stale={deg_entry['snapshot_status']} "
                   f"valid_fresh={len(fresh_entries)}")

            # 源失联且无快照 -> 503 也落审计
            r_nonew = await c.get(f"{C1}/routes/brand-new-svc")
            entries_all = (await c.get(f"{C2}/audit/routes")).json()["entries"]
            e_nonew = [e for e in entries_all
                       if e["service"] == "brand-new-svc" and e["status_code"] == 503]
            ok_g4c = r_nonew.status_code == 503 and len(e_nonew) == 1 and e_nonew[0]["nodes"] is None
            record("G4c 源失联无快照 503 同样落审计且不带节点", ok_g4c,
                   f"status={r_nonew.status_code} count={len(e_nonew)}")

            # ------------------------------------------------ G5: 旧记录不可变
            before = {e["seq"]: dict(e) for e in entries_all}
            # 重启源并发布新修订；快照随后被新数据覆盖/新增
            stack.start("source", 8080, base_env)
            await wait_ready(c, [f"{SRC}/docs"])
            await c.post(f"{SRC}/admin/publish",
                         json={"service": svc, "nodes": ["10.0.0.9:80"]})  # rev5
            await c.get(f"{C1}/routes/{svc}")
            after = (await c.get(f"{C2}/audit/routes")).json()["entries"]
            after_map = {e["seq"]: e for e in after}
            unchanged = all(after_map.get(k) == v for k, v in before.items())
            # 旧的 rev1 审计节点必须仍是当时返回的节点
            old_rev1 = [e for e in after if e["service"] == svc and e["revision"] == 1]
            ok_g5 = unchanged and all(e["nodes"] == ["10.0.0.1:80", "10.0.0.2:80"]
                                      for e in old_rev1)
            record("G5 后来发布/快照改动不重写旧审计记录（只追加）", ok_g5,
                   f"unchanged_rows={len(before)} old_rev1={len(old_rev1)}")

            # ------------------------------------------------ G6: 审计存储故障
            # 先确认快照可用
            snap_before = (await c.get(f"{C1}/snapshots/{svc}")).json()["snapshots"]
            await c.post(f"{C1}/debug/audit-fault", json={"fail": True})
            await c.post(f"{C2}/debug/audit-fault", json={"fail": True})
            r_ok_blocked = await c.get(f"{C1}/routes/{svc}")       # 本会成功
            r_404_blocked = await c.get(f"{C2}/routes/unknown-svc")  # 本会 404
            detail_ok = r_ok_blocked.json()["detail"]
            ok_g6a = (r_ok_blocked.status_code == 503
                      and detail_ok.get("original_status_code") == 200
                      and "audit storage unavailable" in detail_ok.get("error", "")
                      and r_404_blocked.status_code == 503
                      and r_404_blocked.json()["detail"].get("original_status_code") == 404)
            record("G6a 审计落库失败：成功/失败路由都不返回，统一明确 503", ok_g6a,
                   f"blocked_ok={r_ok_blocked.status_code} blocked_404={r_404_blocked.status_code}")

            # 原快照库未被破坏
            snap_after = (await c.get(f"{C2}/snapshots/{svc}")).json()["snapshots"]
            ok_g6b = snap_after == snap_before
            record("G6b 审计故障不破坏原快照库", ok_g6b,
                   f"snapshots_before={len(snap_before)} after={len(snap_after)}")

            # 故障期间没有新增任何审计记录
            during_fault = (await c.get(f"{C1}/audit/routes")).json()["entries"]
            ok_g6c = len(during_fault) == len(after)
            record("G6c 故障期间无未记录的成功路由混入审计表", ok_g6c,
                   f"before={len(after)} during={len(during_fault)}")

            # 解除故障后恢复
            await c.post(f"{C1}/debug/audit-fault", json={"fail": False})
            await c.post(f"{C2}/debug/audit-fault", json={"fail": False})
            r_restore = await c.get(f"{C1}/routes/{svc}")
            ok_g6d = r_restore.status_code == 200 and r_restore.json().get("audit_seq") is not None
            record("G6d 审计存储恢复后查询与记录正常", ok_g6d,
                   f"status={r_restore.status_code} seq={r_restore.json().get('audit_seq')}")

            # 真实磁盘故障（env 启动即失败的独立实例），验证非注入开关路径
            bad = stack.start(
                "cache", 8083,
                {**base_env, "SOURCE_BASE": SRC, "INSTANCE_ID": "cache-bad",
                 "AUDIT_DB": "/nonexistent-dir-xyz/audit.db",
                 "AUDIT_FAIL_ON_WRITE": "false"},
            )
            await wait_ready(c, ["http://127.0.0.1:8083/health"])
            r_real = await c.get("http://127.0.0.1:8083/routes/" + svc)
            ok_g6e = r_real.status_code == 503 and "audit storage unavailable" in \
                r_real.json()["detail"].get("error", "")
            record("G6e 审计库路径不可写（真实存储故障）同样 fail-closed 503", ok_g6e,
                   f"status={r_real.status_code}")
            os.killpg(os.getpgid(bad.pid), signal.SIGKILL)

            # ------------------------------------------------ G7: 并发归属不串单
            await c.post(f"{SRC}/admin/publish",
                         json={"service": svc, "nodes": ["10.0.0.7:80"]})  # rev6
            await c.post(f"{SRC}/admin/fault", json={"mode": "delay", "delay": 1.2})
            reqs = [c.get(f"{C1 if i % 2 else C2}/routes/{svc}") for i in range(12)]
            responses = await asyncio.gather(*reqs, return_exceptions=True)
            await c.post(f"{SRC}/admin/fault", json={"mode": "ok"})
            resp_info = [(x.json()["request_id"], x.json().get("served_by"), x.status_code)
                         for x in responses if hasattr(x, "status_code")]
            entries = (await c.get(f"{C1}/audit/routes/{svc}",
                                   params={"limit": 500})).json()["entries"]
            audit_by_req = {e["request_id"]: e for e in entries}
            matched = []
            for rid, served_by, sc in resp_info:
                e = audit_by_req.get(rid)
                if e is None:
                    matched.append(False)
                    continue
                # 记录归属：处理该请求的实例 == 审计里的 instance，且状态一致
                matched.append(e["instance_id"] == served_by and e["status_code"] == sc
                               and e["request_id"] == rid)
            ok_g7 = (len(resp_info) == 12 and len(matched) == 12 and all(matched)
                     and len({rid for rid, _, _ in resp_info}) == 12)
            record("G7 12 并发请求审计记录各自归属正确实例/请求，不串单", ok_g7,
                   f"requests={len(resp_info)} matched={sum(matched)}")

            # ------------------------------------------------ G8: 多服务过滤 + docs
            await c.post(f"{SRC}/admin/publish", json={"service": "billing", "nodes": ["b1"]})
            await c.get(f"{C1}/routes/billing")
            pay_entries = (await c.get(f"{C2}/audit/routes/payments")).json()["entries"]
            bill_entries = (await c.get(f"{C2}/audit/routes/billing")).json()["entries"]
            ok_g8a = (all(e["service"] == "payments" for e in pay_entries)
                      and all(e["service"] == "billing" for e in bill_entries)
                      and len(bill_entries) >= 1)
            record("G8a 按服务过滤回看互不混淆", ok_g8a,
                   f"payments={len(pay_entries)} billing={len(bill_entries)}")

            for name, url in [("cache1 /docs", f"{C1}/docs"), ("cache2 /docs", f"{C2}/docs")]:
                rd = await c.get(url)
                record(f"G8 {name} 可打开并可回看审计", rd.status_code == 200, f"status={rd.status_code}")

    finally:
        stack.stop_all()

    failed = [r for r in results if r[0] == FAIL]
    print("\n================ 审计自测汇总 ================")
    for st, name, detail in results:
        print(f"  [{st}] {name} {detail}")
    print(f"\n通过 {len(results) - len(failed)}/{len(results)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
