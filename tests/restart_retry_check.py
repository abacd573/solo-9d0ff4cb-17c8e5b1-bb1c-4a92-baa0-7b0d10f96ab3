#!/usr/bin/env python3
"""中断后重试 专项自检(会自己拉起/强杀/重启 uvicorn, 仅 POSIX).

流程:
1. 临时目录建 SQLite 库, 以很长的逐 Pod 扫描延迟启动 uvicorn;
2. 造 4 个 Pod 并把 node.allocated 改成漂移值, 后台发起校准;
3. 确认进入 pending_verification/scanning 后 SIGKILL 整个服务进程;
4. 断言 DB 里校准状态仍为 pending_verification(待核持久化);
5. 用同一 DB 重启服务: GET /node 仍待核、can_retry=true、门禁 409;
6. 重试校准 -> verified 且写回 == Pod 实占, 之后可接单.

用法: python3 tests/restart_retry_check.py
依赖 fastapi/uvicorn 已在当前 python 环境(仓库 requirements.txt).
退出码非 0 表示失败.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

_failures: list[str] = []
_checks = 0


def check(name, cond, detail=""):
    global _checks
    _checks += 1
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  | {detail}" if detail else ""))
    if not cond:
        _failures.append(name)


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def req(base, method, path, body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(base + path, data=data, method=method,
                               headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read()
        return e.code, json.loads(raw) if raw else {}


def wait_health(base, proc, timeout=25):
    end = time.time() + timeout
    while time.time() < end:
        if proc.poll() is not None:
            raise RuntimeError(f"uvicorn exited early code={proc.returncode}")
        try:
            with urllib.request.urlopen(base + "/healthz", timeout=2) as r:
                if r.status == 200:
                    return
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("uvicorn did not become healthy")


def start_server(port: int, db: str, delay_ms: int) -> subprocess.Popen:
    env = dict(os.environ)
    env["DB_PATH"] = db
    env["NODE_TOTAL_MILLICORES"] = "4000"
    env["CALIBRATION_SCAN_DELAY_MS"] = str(delay_ms)
    # 允许在未全局安装依赖的沙箱里通过 PYTHONPATH 注入(若存在 /tmp/pylibs)
    if os.path.isdir("/tmp/pylibs"):
        env["PYTHONPATH"] = "/tmp/pylibs" + os.pathsep + env.get("PYTHONPATH", "")
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        start_new_session=True,
    )


def db_row(db: str):
    c = sqlite3.connect(db, timeout=5)
    c.row_factory = sqlite3.Row
    r = c.execute(
        "SELECT allocated_millicores, calibration_status, calibration_phase, "
        "calibration_scanned_pods, calibration_error FROM node WHERE id=1"
    ).fetchone()
    d = dict(r)
    c.close()
    return d


def main():
    if os.name != "posix":
        print("此自检仅支持 POSIX(SIGKILL/进程组); 跳过")
        return
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    tmp = tempfile.mkdtemp(prefix="calrestart-")
    db = os.path.join(tmp, "admission.db")

    print(f"== 中断重试自检: {base} db={db} ==")
    proc = start_server(port, db, 2000)
    try:
        wait_health(base, proc)
        req(base, "POST", "/admin/reset")
        for i in range(4):
            st, b = req(base, "POST", "/pods", {
                "pod_id": f"k{i}", "resident_millicores": 300,
                "init_extra_millicores": 100})
            assert st == 201, (st, b)
        # 真实占用 4*400=1600; 计数器改成漂移值
        c = sqlite3.connect(db)
        c.execute("UPDATE node SET allocated_millicores=8888 WHERE id=1")
        c.commit(); c.close()

        st, b = req(base, "POST", "/node/calibrate?background=true", None)
        check("后台校准启动 202 且待核", st == 202
              and b["calibration_status"] == "pending_verification", (st, b))

        deadline = time.time() + 10
        seen = False
        while time.time() < deadline:
            n = req(base, "GET", "/node")[1]
            if n["calibration_active"] and n["calibration"]["scanned_pods"] >= 1:
                seen = True
                break
            time.sleep(0.1)
        check("确认进入扫描中途(active 且 scanned>=1)", seen)

        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        proc.wait(timeout=5)
        time.sleep(0.5)

        row = db_row(db)
        check("SIGKILL 后 DB 仍为 pending_verification 且未写回",
              row["calibration_status"] == "pending_verification"
              and row["allocated_millicores"] == 8888, row)
    finally:
        if proc.poll() is None:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)

    # 用同一数据卷重启(延迟 0, 重试要快)
    proc2 = start_server(port, db, 0)
    try:
        wait_health(base, proc2)
        n = req(base, "GET", "/node")[1]
        check("重启后 GET /node 仍显示待核",
              n["calibration_status"] == "pending_verification", n.get("calibration"))
        check("重启后无活动扫描但 can_retry=true",
              n["calibration_active"] is False
              and n["calibration"]["can_retry"] is True)
        check("有重启中断说明",
              "restart" in (n["calibration"]["error"] or ""), n["calibration"]["error"])

        st, b = req(base, "POST", "/pods", {
            "pod_id": "blocked", "resident_millicores": 1, "init_extra_millicores": 1})
        check("待核期间新增占用 409",
              st == 409 and b["detail"]["error"] == "node_pending_verification")
        st, _ = req(base, "POST", "/admin/reset")
        check("待核期间清场 409", st == 409)

        st, b = req(base, "POST", "/node/calibrate", {"scan_delay_ms": 0}, timeout=20)
        check("重试校准成功并写回真实占用 1600",
              st == 200 and b["calibration_status"] == "verified"
              and b["recomputed_allocated_millicores"] == 1600, (st, b))

        st, b = req(base, "POST", "/pods", {
            "pod_id": "after", "resident_millicores": 100, "init_extra_millicores": 100})
        check("校准后恢复接单(201)", st == 201, (st, b))
    finally:
        if proc2.poll() is None:
            os.killpg(os.getpgid(proc2.pid), signal.SIGTERM)
            try:
                proc2.wait(timeout=5)
            except Exception:
                os.killpg(os.getpgid(proc2.pid), signal.SIGKILL)

    print(f"\n== 结果: {_checks - len(_failures)}/{_checks} 通过 ==")
    if _failures:
        print("失败项:", *_failures, sep="\n  - ")
        sys.exit(1)
    print("全部通过")


if __name__ == "__main__":
    main()
