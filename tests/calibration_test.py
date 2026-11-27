#!/usr/bin/env python3
"""在线校准专项测试(纯标准库).

覆盖:
1. 旧数据卷导致 node.allocated 漂移 -> calibrate 按 Pod 实占修正(偏高/偏低).
2. 开始校准即 pending_verification(待核); 待核期间:
   - POST /pods / PUT /node / POST /admin/reset 一律 409;
   - reinit 的额外额度申领 409(已在初始化中的幂等 no-op 不受影响);
   - init/complete 归还、DELETE Pod 放行.
3. 扫描中归还 + 删除: 校准写回值必须等于操作提交后的 Pod 实占.
4. 校准故障注入 -> 500 且持续待核、可重试 -> 重试成功恢复接单.
5. 实占超过总额: 照实入账(allocated>total, remaining 为负), Pod 保留.

用法:
  python3 tests/calibration_test.py [base_url] [--db /path/to/admission.db]
默认 base_url=http://localhost:8000; 不给 --db 时跳过需要直接改库的漂移/超卖用例.
退出码非 0 表示有失败项.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = "http://localhost:8000"
DB_PATH: str | None = None

_failures: list[str] = []
_checks = 0


def req(method: str, path: str, body=None, timeout: float = 30.0):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, (json.loads(raw) if raw else {})
        except Exception:
            return e.code, {"raw": raw.decode(errors="replace")}


def check(name: str, cond: bool, detail="") -> None:
    global _checks
    _checks += 1
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f"  | {detail}" if detail else ""))
    if not cond:
        _failures.append(name)


def node():
    st, b = req("GET", "/node")
    assert st == 200, b
    return b


def wait_until(pred, timeout=8.0, interval=0.02):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    return None


def db_exec(sql: str, params=()):
    assert DB_PATH, "no --db path"
    conn = sqlite3.connect(DB_PATH, timeout=5)
    try:
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute(sql, params)
        conn.commit()
    finally:
        conn.close()


def pod_truth() -> int:
    conn = sqlite3.connect(DB_PATH, timeout=5)
    try:
        row = conn.execute(
            "SELECT COALESCE(SUM(resident_millicores + "
            "CASE WHEN extra_held=1 THEN extra_millicores ELSE 0 END),0) FROM pods"
        ).fetchone()
        return int(row[0])
    finally:
        conn.close()


def reset_4000():
    st, b = req("POST", "/admin/reset")
    assert st == 200, b
    st, b = req("PUT", "/node", {"total_millicores": 4000})
    assert st == 200, b


def admit(pid: str, resident=300, extra=100):
    st, b = req("POST", "/pods", {
        "pod_id": pid,
        "resident_millicores": resident,
        "init_extra_millicores": extra,
    })
    assert st == 201, (st, b)
    return b


# ---------------------------------------------------------------------------

def test_docs_alive():
    print("\n-- 0. /docs 与 openapi 包含校准入口 --")
    try:
        with urllib.request.urlopen(BASE + "/docs", timeout=10) as r:
            check("/docs 200", r.status == 200)
    except Exception as e:  # noqa: BLE001
        check("/docs 200", False, repr(e))
    st, spec = req("GET", "/openapi.json")
    paths = spec.get("paths", {})
    check("openapi 含 /node/calibrate", "/node/calibrate" in paths, sorted(paths))


def test_drift_correction():
    if not DB_PATH:
        print("\n-- 1. 漂移修正: 跳过(未提供 --db) --")
        return
    print("\n-- 1. 旧卷计数器漂移(偏高/偏低), 校准按 Pod 实占修正 --")
    reset_4000()
    a = admit("drift-a", 1000, 500)
    admit("drift-b", 1000, 500)
    st, b = req("POST", "/pods/drift-a/init/complete", {"round_token": a["round_token"]})
    assert st == 200 and b["released"], b
    # 真实占用: a=1000(已归还500), b=1500(仍持有额外) => 2500
    check("校准前 API 计数正确=2500", node()["allocated_millicores"] == 2500)

    db_exec("UPDATE node SET allocated_millicores=9999 WHERE id=1")
    n = node()
    check("直接改库模拟旧卷漂移(偏高)", n["allocated_millicores"] == 9999
          and n["remaining_millicores"] == 4000 - 9999)

    st, b = req("POST", "/node/calibrate", {"scan_delay_ms": 0})
    check("校准 200 且写回真实占用 2500",
          st == 200 and b["recomputed_allocated_millicores"] == 2500
          and b["allocated_millicores"] == 2500
          and b["calibration_status"] == "verified", b)
    check("校准后余量=1500 且恢复可接单",
          node()["remaining_millicores"] == 1500
          and node()["accepting_new_occupancy"] is True)

    db_exec("UPDATE node SET allocated_millicores=100 WHERE id=1")
    st, b = req("POST", "/admin/reset")  # verified 状态下 reset 可用, 先不 reset
    # 上面 reset 会清掉 Pod; 改为重新造漂移场景:
    if st == 200:
        a = admit("drift2-a", 1000, 500)
        st, _ = req("POST", "/pods/drift2-a/init/complete", {"round_token": a["round_token"]})
        assert st == 200
        db_exec("UPDATE node SET allocated_millicores=100 WHERE id=1")
        st, b = req("POST", "/node/calibrate", {"scan_delay_ms": 0})
        check("偏低漂移也修正为 1000",
              st == 200 and b["allocated_millicores"] == 1000, b)


def test_gating_and_interleave():
    print("\n-- 2. 待核门禁 + 扫描中归还/删除(同步校准跑在另一线程) --")
    reset_4000()
    pods = [admit(f"scan-{i}", 300, 100) for i in range(8)]
    # 8 * 400 = 3200
    check("造数: 8 Pod 共占 3200m", node()["allocated_millicores"] == 3200)

    result = {}

    def calibrate():
        # 每个 Pod 停 200ms -> 约 1.6s 扫描窗口, 足够中途操作
        return req("POST", "/node/calibrate", {"scan_delay_ms": 200}, timeout=20)

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut = pool.submit(calibrate)
        # 等待节点进入待核/扫描中
        pending_seen = wait_until(lambda: node() if node()["pending_verification"] else None, 5)
        check("发起后很快显示待核 pending_verification",
              bool(pending_seen) and pending_seen["calibration_status"] == "pending_verification",
              pending_seen.get("calibration", {}) if pending_seen else "timeout")
        active_seen = wait_until(
            lambda: node() if node()["calibrating"] and node()["calibration"]["scanned_pods"] >= 1 else None,
            5)
        check("扫描进度可见且本进程活动标记 calibrating=true", bool(active_seen),
              active_seen.get("calibration", {}) if active_seen else "timeout")

        # ---- 待核门禁 ----
        st, b = req("POST", "/pods", {
            "pod_id": "blocked-1", "resident_millicores": 100,
            "init_extra_millicores": 100})
        check("待核时新增 Pod 被 409 node_pending_verification 拒绝",
              st == 409 and b["detail"]["error"] == "node_pending_verification",
              b.get("detail", {}).get("error"))

        st, b = req("PUT", "/node", {"total_millicores": 9999})
        check("待核时改总额被 409 拒绝",
              st == 409 and b["detail"]["error"] == "node_pending_verification")

        st, b = req("POST", "/admin/reset")
        check("待核时清场 reset 被 409 拒绝",
              st == 409 and b["detail"]["error"] == "node_pending_verification")

        # ---- 扫描中允许: 初始化归还 ----
        token1 = pods[1]["round_token"]
        st, b = req("POST", f"/pods/scan-1/init/complete", {"round_token": token1})
        check("扫描中初始化归还 200 且 released",
              st == 200 and b.get("released") is True, b.get("detail", b))

        # scan-1 现在 RUNNING 且不持有额外: reinit 会新增占用 -> 必须拒绝
        st, b = req("POST", "/pods/scan-1/reinit")
        check("待核时 reinit 申领额外额度被 409 拒绝(归还后的新增占用)",
              st == 409 and b["detail"]["error"] == "node_pending_verification",
              b.get("detail", {}).get("error"))

        # scan-0 仍在 INITIALIZING: 幂等 reinit 不新增占用, 安全放行
        st, b = req("POST", "/pods/scan-0/reinit")
        check("待核时已在初始化的幂等 reinit(不新增占用)仍 200",
              st == 200 and b.get("already_initializing") is True)

        # ---- 扫描中允许: 删除 ----
        st, b = req("DELETE", "/pods/scan-2")
        check("扫描中删除 Pod 200 并释放 400m",
              st == 200 and b.get("freed_millicores") == 400, b)

        st, cal = fut.result()
        result["status"] = st
        result["body"] = cal

    # 初始 3200 - scan-1 归还 100 - 删除 scan-2(400) = 2700
    expected = 2700
    cal = result["body"]
    check("校准请求最终 200", result["status"] == 200, result["status"])
    check("写回占用 == 操作提交后的 Pod 实占 2700",
          cal.get("recomputed_allocated_millicores") == expected
          and cal.get("allocated_millicores") == expected,
          {"recomputed": cal.get("recomputed_allocated_millicores"),
           "allocated": cal.get("allocated_millicores")})
    n = wait_until(lambda: node() if node()["calibration_status"] == "verified" else None, 5)
    check("校准后状态 verified", bool(n))
    if DB_PATH:
        check("与直连 SQLite 的 Pod SUM 完全一致", pod_truth() == expected, pod_truth())

    # 门禁解除, 可以正常接单
    st, b = req("POST", "/pods", {
        "pod_id": "after-cal", "resident_millicores": 100, "init_extra_millicores": 100})
    check("成功写回后恢复接单", st == 201, b.get("detail"))
    req("POST", "/admin/reset")


def test_failure_and_retry():
    print("\n-- 3. 校准出错 -> 持续待核 -> 重试成功 --")
    reset_4000()
    pods = [admit(f"err-{i}", 400, 100) for i in range(3)]  # 1500

    st, b = req("POST", "/node/calibrate",
                {"scan_delay_ms": 20, "fail_after_pods": 1})
    check("故障注入: 校准请求返回 500 calibration_failed",
          st == 500 and b["detail"]["error"] == "calibration_failed",
          (st, b.get("detail", {}).get("error")))
    n = node()
    check("出错后节点仍显示待核 pending_verification",
          n["calibration_status"] == "pending_verification"
          and n["calibration"]["can_retry"] is True
          and "injected_calibration_failure" in (n["calibration"]["error"] or ""),
          n["calibration"])

    st, b = req("POST", "/pods", {
        "pod_id": "err-blocked", "resident_millicores": 1, "init_extra_millicores": 1})
    check("出错待核期间仍拒绝新增占用", st == 409
          and b["detail"]["error"] == "node_pending_verification")
    st, _ = req("PUT", "/node", {"total_millicores": 1})
    check("出错待核期间仍拒绝改总额", st == 409)
    st, _ = req("POST", "/admin/reset")
    check("出错待核期间仍拒绝清场", st == 409)

    # 待核期间归还 + 删除仍可提交
    st, b = req("POST", f"/pods/err-0/init/complete",
                {"round_token": pods[0]["round_token"]})
    check("出错待核期间初始化归还仍 200", st == 200 and b.get("released") is True)
    st, b = req("DELETE", "/pods/err-1")
    check("出错待核期间删除仍 200", st == 200)

    # 重试(不带故障注入): 剩余 err-0 已归还 -> 400; err-2 初始化中 -> 500; 合计 900
    st, b = req("POST", "/node/calibrate", {"scan_delay_ms": 0})
    check("重试校准 200 且写回 900",
          st == 200 and b["calibrated"] is True
          and b["recomputed_allocated_millicores"] == 900, b)
    n = node()
    check("重试成功 -> verified, 余量 3100",
          n["calibration_status"] == "verified" and n["remaining_millicores"] == 3100)
    st, _ = req("POST", "/pods", {
        "pod_id": "err-ok", "resident_millicores": 100, "init_extra_millicores": 100})
    check("重试成功后可接单", st == 201)
    req("POST", "/admin/reset")


def test_over_total():
    if not DB_PATH:
        print("\n-- 4. 超总额照实入账: 跳过(未提供 --db) --")
        return
    print("\n-- 4. 实占超过总额: 照实入账(负余量), 保留 Pod --")
    reset_4000()
    admit("over-1", 1000, 500)
    admit("over-2", 1000, 500)  # 实占 3000
    db_exec("UPDATE node SET total_millicores=2000, allocated_millicores=0 WHERE id=1")
    st, b = req("POST", "/node/calibrate", {"scan_delay_ms": 0})
    check("超总额校准仍 200, allocated=3000",
          st == 200 and b["allocated_millicores"] == 3000, b)
    n = node()
    check("余量为 -1000 且状态 verified(照实入账)",
          n["remaining_millicores"] == -1000 and n["calibration_status"] == "verified", n)
    st, lst = req("GET", "/pods")
    check("Pod 全部保留(2 个)", st == 200 and len(lst["pods"]) == 2)
    st, b = req("POST", "/pods", {
        "pod_id": "over-new", "resident_millicores": 1, "init_extra_millicores": 1})
    check("超总额后新申领被原子条件 409 拒绝(不超卖)",
          st == 409 and b["detail"]["error"] == "insufficient_node_cpu")
    st, b = req("DELETE", "/pods/over-1")  # 初始化中: 释放 1500
    check("删除后在真实值上扣减 -> allocated=1500, remaining=500",
          st == 200 and b["node"]["allocated_millicores"] == 1500
          and b["node"]["remaining_millicores"] == 500, b.get("node"))
    req("POST", "/admin/reset")
    req("PUT", "/node", {"total_millicores": 4000})


def test_background_mode():
    print("\n-- 5. 后台模式: POST 立即 202, 轮询到 verified --")
    reset_4000()
    admit("bg-1", 200, 100)
    st, b = req("POST", "/node/calibrate?background=true&scan_delay_ms=300", None)
    check("background=true 返回 202 且立即是待核",
          st == 202 and b.get("calibration_started") is True
          and b["calibration_status"] == "pending_verification", (st, b))
    n = wait_until(lambda: node() if node()["calibration_status"] == "verified" else None, 6)
    check("轮询最终 verified 且占用=300",
          bool(n) and n["allocated_millicores"] == 300,
          None if not n else n["calibration"])
    req("POST", "/admin/reset")


def main():
    global BASE, DB_PATH
    ap = argparse.ArgumentParser()
    ap.add_argument("base_url", nargs="?", default="http://localhost:8000")
    ap.add_argument("--db", default=__import__("os").environ.get("ADMISSION_DB"))
    args = ap.parse_args()
    BASE = args.base_url.rstrip("/")
    DB_PATH = args.db
    print(f"== 校准专项测试目标: {BASE} | db={DB_PATH or '(未提供, 部分用例跳过)'} ==")

    test_docs_alive()
    test_drift_correction()
    test_gating_and_interleave()
    test_failure_and_retry()
    test_over_total()
    test_background_mode()

    print(f"\n== 结果: {_checks - len(_failures)}/{_checks} 通过 ==")
    if _failures:
        print("失败项:", *_failures, sep="\n  - ")
        sys.exit(1)
    print("全部通过")


if __name__ == "__main__":
    main()
