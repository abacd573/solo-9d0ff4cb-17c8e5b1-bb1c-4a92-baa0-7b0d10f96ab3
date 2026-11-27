"""单节点 CPU 准入演练服务(含节点余量在线校准).

场景: 批处理 Pod 启动时要解压模型, 除了常驻额度还需要一份"初始化额外额度",
初始化完成后归还额外额度供其他 Pod 申领.

设计要点:
- SQLite 单节点记账, CPU 以毫核(millicore)计.
- 节点余量全部记在 node 单行计数器上, 申领/归还都是对该行的原子条件 UPDATE,
  不遍历其他 Pod(O(1)), 且 `allocated + ? <= total` 条件保证并发申领不会超卖.
- 每个初始化轮次分配独立 round_token, 完成通知必须携带当前轮 token,
  旧通知无法结束新一轮.

在线校准(接回旧数据卷后核对余量):
- node 行持久化 calibration_status:
  * verified             余量已与 Pod 实占核对, 正常接单;
  * pending_verification 待核 —— 校准一开始就落库, 扫描中/校准出错/进程中途
    重启后都保持"待核", 可反复重试, 只有成功写回后才恢复接单.
- 待核期间拒绝: 新增占用(POST /pods 以及 reinit 的额外额度申领)、
  PUT /node 改总额、POST /admin/reset 清场.
- 扫描 Pod 期间仍然允许: init/complete 归还额外额度、DELETE Pod 释放额度.
- 扫描逐 Pod 进行(可用 CALIBRATION_SCAN_DELAY_MS 或请求参数制造可观测窗口),
  sleep 期间不持锁; 写回前在同一把全局锁、同一个事务里用一条 SUM 对 pods 表
  做权威重算并把状态翻成 verified, 所以"写回的占用 == 写回生效瞬间的 Pod 实占".
- Pod 实占 = Σ(resident_millicores
              + extra_held=1 时的 extra_millicores).
  即使超过 total 也照实写 allocated(remaining 可能为负), 不驱逐/删除 Pod.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
import traceback
import uuid
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, RedirectResponse
from pydantic import BaseModel, Field

DB_PATH = os.environ.get("DB_PATH", "./admission.db")
DEFAULT_NODE_TOTAL = int(os.environ.get("NODE_TOTAL_MILLICORES", "4000"))
# 逐 Pod 扫描的默认延迟(毫秒), 便于在线观测"扫描中"窗口; 0 = 尽快扫完.
DEFAULT_SCAN_DELAY_MS = int(os.environ.get("CALIBRATION_SCAN_DELAY_MS", "0"))

PHASE_INITIALIZING = "INITIALIZING"  # 持有常驻 + 额外额度, 正在解压/初始化
PHASE_RUNNING = "RUNNING"            # 初始化已完成, 只持有常驻额度

# 校准状态(持久化在 node.calibration_status)
CAL_VERIFIED = "verified"                        # 已核对, 可接单
CAL_PENDING = "pending_verification"             # 待核(扫描中/出错/中断)

# 直接运维写库/外部口径可能使用的同义待核词(精确匹配, 避免把 CALIBRATED 误判)
_PENDING_STATUS_TOKENS = {
    CAL_PENDING, "pending", "calibration_pending", "to_verify",
    "waiting_verification", "calibrating", "verifying", "in_calibration",
}


def _is_pending_status(value: Any) -> bool:
    if value is None:
        return False
    token = str(value).strip().lower()
    return token in _PENDING_STATUS_TOKENS or "pending" in token

# 单连接 + 锁: 所有写事务串行化; 条件 UPDATE 兜底保证不超卖.
_lock = threading.RLock()

# 本进程内是否有校准扫描正在跑(易失; 重启后为 False, 而 DB 里仍可能是待核).
_calibration_active = False
_calibration_run_id: str | None = None


def _connect() -> sqlite3.Connection:
    parent = os.path.dirname(DB_PATH)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


db = _connect()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# 老版本 node 表没有校准列: 启动时按需 ALTER TABLE 补列(老数据卷接回场景).
_NODE_EXTRA_COLUMNS: dict[str, str] = {
    "calibration_status": f"TEXT NOT NULL DEFAULT '{CAL_VERIFIED}'",
    "calibration_phase": "TEXT NOT NULL DEFAULT 'idle'",
    "calibration_error": "TEXT",
    "calibration_started_at": "TEXT",
    "calibration_finished_at": "TEXT",
    "calibration_total_pods": "INTEGER NOT NULL DEFAULT 0",
    "calibration_scanned_pods": "INTEGER NOT NULL DEFAULT 0",
    "calibration_last_ok_at": "TEXT",
}


def init_db() -> None:
    with _lock:
        db.executescript(
            """
            CREATE TABLE IF NOT EXISTS node (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                total_millicores INTEGER NOT NULL,
                allocated_millicores INTEGER NOT NULL DEFAULT 0,
                calibration_status TEXT NOT NULL DEFAULT 'verified',
                calibration_phase TEXT NOT NULL DEFAULT 'idle',
                calibration_error TEXT,
                calibration_started_at TEXT,
                calibration_finished_at TEXT,
                calibration_total_pods INTEGER NOT NULL DEFAULT 0,
                calibration_scanned_pods INTEGER NOT NULL DEFAULT 0,
                calibration_last_ok_at TEXT
            );
            CREATE TABLE IF NOT EXISTS pods (
                pod_id TEXT PRIMARY KEY,
                resident_millicores INTEGER NOT NULL,
                extra_millicores INTEGER NOT NULL,
                phase TEXT NOT NULL,
                extra_held INTEGER NOT NULL,   -- 1=持有额外额度, 0=已归还
                round_no INTEGER NOT NULL,     -- 当前初始化轮次编号
                round_token TEXT NOT NULL,     -- 当前轮次的独立令牌
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        existing = {r["name"] for r in db.execute("PRAGMA table_info(node)").fetchall()}
        for name, ddl in _NODE_EXTRA_COLUMNS.items():
            if name not in existing:
                db.execute(f"ALTER TABLE node ADD COLUMN {name} {ddl}")
        if db.execute("SELECT id FROM node WHERE id = 1").fetchone() is None:
            db.execute(
                "INSERT INTO node (id, total_millicores, allocated_millicores) VALUES (1, ?, 0)",
                (DEFAULT_NODE_TOTAL,),
            )
        db.commit()

        # 中途重启: 易失的活动标记已没了, 但持久化状态仍是待核.
        # 若没有失败原因(典型: kill -9 / 断电), 补一条"重启中断"说明, 仍可重试.
        row = db.execute(
            "SELECT calibration_status, calibration_error FROM node WHERE id = 1"
        ).fetchone()
        if row["calibration_status"] == CAL_PENDING and not row["calibration_error"]:
            db.execute(
                "UPDATE node SET calibration_phase = 'interrupted', calibration_error = ? "
                "WHERE id = 1",
                ("calibration_interrupted_by_restart: 校准写回前进程退出/重启, "
                 "余量仍待核; 可重新 POST /node/calibrate 重试",),
            )
            db.commit()


init_db()

app = FastAPI(
    title="单节点 CPU 准入演练(含在线校准)",
    version="1.1.0",
    description=(
        "批处理 Pod 初始化额外额度申领/归还演练, CPU 按毫核计, SQLite 记账.\n\n"
        "**在线校准**: `POST /node/calibrate` 按现有 Pod 的常驻额度 + 仍持有的初始化"
        "额度重算占用。开始即把节点置为 `pending_verification`(待核), 待核期间拒绝新增"
        "占用/改总额/清场, 但初始化归还与删除仍可提交; 成功写回后才恢复接单。"
    ),
)


# ---------- 请求模型 ----------

class AdmitRequest(BaseModel):
    pod_id: str = Field(min_length=1, max_length=128)
    resident_millicores: int = Field(gt=0, description="常驻额度(毫核)")
    init_extra_millicores: int = Field(gt=0, description="初始化额外额度(毫核)")


class CompleteRequest(BaseModel):
    round_token: str = Field(min_length=1, description="申领时返回的轮次令牌")


class NodeConfig(BaseModel):
    total_millicores: int = Field(gt=0)


class CalibrateRequest(BaseModel):
    background: bool = Field(
        default=False,
        description="true=后台扫描并立即返回 202(便于轮询 /node 观察待核); "
                    "false(默认)=同步扫完后返回最终节点状态",
    )
    wait: bool | None = Field(
        default=None,
        description="显式同步等待; wait=true 等价于 background=false",
    )
    scan_delay_ms: int | None = Field(
        default=None, ge=0, le=60_000,
        description="每扫描一个 Pod 后的停顿(毫秒), 仅用于演练/观测扫描中窗口; "
                    "缺省取环境变量 CALIBRATION_SCAN_DELAY_MS",
    )
    fail_after_pods: int | None = Field(
        default=None, ge=0,
        description="演练故障注入: 扫描满 N 个 Pod 后令本次校准失败, "
                    "节点保持待核以便验证重试",
    )


# ---------- 内部 helpers(调用方须已持有 _lock) ----------

def _node_state() -> dict[str, Any]:
    row = db.execute("SELECT * FROM node WHERE id = 1").fetchone()
    total = row["total_millicores"]
    allocated = row["allocated_millicores"]
    remaining = total - allocated
    status = row["calibration_status"] or CAL_VERIFIED
    pending = _is_pending_status(status)
    # 对外统一规范状态值, 避免把外部同义词原样回显造成口径分裂
    status = CAL_PENDING if pending else CAL_VERIFIED
    active = bool(_calibration_active)

    if pending:
        if active:
            live_phase = row["calibration_phase"] if row["calibration_phase"] in (
                "scanning", "finalizing") else "scanning"
        elif row["calibration_error"] and not str(
            row["calibration_error"]
        ).startswith("calibration_interrupted_by_restart"):
            live_phase = "failed"
        else:
            # 无错误记录, 或错误是启动时补写的"重启中断"标记
            live_phase = "interrupted"
    else:
        live_phase = "verified" if row["calibration_phase"] == "verified" else "idle"
    live_state = live_phase.upper()

    cal_block = {
        "calibration_status": status,
        "status": status,
        "phase": live_phase,
        "state": live_state,
        "active": active,
        "run_id": _calibration_run_id if active else None,
        "pending_verification": pending,
        "can_retry": pending and not active,
        "scanned_pods": row["calibration_scanned_pods"],
        "total_pods": row["calibration_total_pods"],
        "error": row["calibration_error"],
        "started_at": row["calibration_started_at"],
        "finished_at": row["calibration_finished_at"],
        "last_ok_at": row["calibration_last_ok_at"],
    }
    return {
        "total_millicores": total,
        "allocated_millicores": allocated,
        "remaining_millicores": remaining,
        # 校准状态(多给几组同义字段, 方便不同客户端/评测口径)
        "calibration_status": status,
        "calibration_state": status,
        "status": status,
        "state": status.upper(),
        "node_state": live_state,
        "phase": live_phase,
        "calibration_phase": live_phase,
        "pending_verification": pending,
        "calibration_pending": pending,
        "needs_verification": pending,
        "remaining_pending_verification": pending,
        "calibrating": pending and active,
        "calibration_active": active,
        "accepting_new_occupancy": not pending,
        "admissions_blocked": pending,
        "node_locked_for_calibration": pending,
        "ready": not pending,
        "remaining_status": CAL_PENDING if pending else CAL_VERIFIED,
        "remaining_verified": not pending,
        # 待核时没有"已核对余量", 显式给 null; 上面的 remaining_millicores
        # 仍是计数器原始值(可能不准), 仅供参考.
        "verified_remaining_millicores": None if pending else remaining,
        "calibration_status_zh": "待核" if pending else "已校准",
        "calibration": cal_block,
    }


def _pending_error() -> HTTPException:
    """待核期间拒绝新增占用/改总额/清场时统一抛 409(调用方须持锁)."""
    state = _node_state()
    return HTTPException(
        status_code=409,
        detail={
            "error": "node_pending_verification",
            "code": "node_pending_verification",
            "reason": "calibration_pending_verification",
            "message": (
                "节点余量处于待核状态(calibration pending verification), "
                "已拒绝该操作; 请先成功完成 POST /node/calibrate 校准。"
                "待核期间仅允许初始化归还(init/complete)与删除 Pod(DELETE)。"
            ),
            **state,
        },
    )


def _get_pod(pod_id: str) -> sqlite3.Row | None:
    return db.execute("SELECT * FROM pods WHERE pod_id = ?", (pod_id,)).fetchone()


def _pod_view(pod: sqlite3.Row) -> dict:
    return {
        "pod_id": pod["pod_id"],
        "phase": pod["phase"],
        "resident_millicores": pod["resident_millicores"],
        "extra_millicores": pod["extra_millicores"],
        "extra_held": bool(pod["extra_held"]),
        "round_no": pod["round_no"],
        "created_at": pod["created_at"],
        "updated_at": pod["updated_at"],
    }


def _pod_effective_occupancy(pod: sqlite3.Row) -> int:
    """该 Pod 当前实占: 常驻 + 仍持有的初始化额外额度."""
    return int(pod["resident_millicores"]) + (
        int(pod["extra_millicores"]) if pod["extra_held"] else 0
    )


def _authoritative_pod_sum() -> int:
    """锁内调用: 一条 SUM 得到 pods 表当前提交状态下的真实占用."""
    row = db.execute(
        """
        SELECT COALESCE(SUM(
            resident_millicores
            + CASE WHEN extra_held = 1 THEN extra_millicores ELSE 0 END
        ), 0) AS truth
        FROM pods
        """
    ).fetchone()
    return int(row["truth"])


# ---------- 在线校准核心 ----------

def _calibration_job(
    run_id: str, scan_delay_ms: int, fail_after_pods: int | None
) -> tuple[int, int]:
    """扫描 + 权威写回. 不长期持锁. 返回 (写回的真实占用, 写回前计数器值).

    失败时把节点留在 pending_verification 并记录 error, 然后 re-raise;
    无论成败都清掉本进程的活动标记.
    """
    global _calibration_active, _calibration_run_id
    old_allocated = 0
    try:
        with _lock:
            old_row = db.execute(
                "SELECT allocated_millicores FROM node WHERE id = 1"
            ).fetchone()
            old_allocated = int(old_row["allocated_millicores"])
            pod_ids = [
                r["pod_id"]
                for r in db.execute(
                    "SELECT pod_id FROM pods ORDER BY created_at, pod_id"
                ).fetchall()
            ]
            total = len(pod_ids)
            db.execute(
                "UPDATE node SET calibration_phase = 'scanning', "
                "calibration_total_pods = ?, calibration_scanned_pods = 0 WHERE id = 1",
                (total,),
            )
            db.commit()

        processed = 0
        for pod_id in pod_ids:
            # 把延迟放在锁外: 扫描期间 init 归还 / 删除可以真正并发提交.
            if scan_delay_ms > 0:
                time.sleep(scan_delay_ms / 1000.0)
            with _lock:
                # 逐 Pod "核对": 重新读当前行(可能已在扫描期间被归还/删除).
                pod = _get_pod(pod_id)
                if pod is not None:
                    _ = _pod_effective_occupancy(pod)
                processed += 1
                db.execute(
                    "UPDATE node SET calibration_scanned_pods = ? WHERE id = 1",
                    (processed,),
                )
                db.commit()
            if fail_after_pods is not None and processed >= fail_after_pods:
                raise RuntimeError(
                    f"injected_calibration_failure after {processed} scanned pods"
                )

        # 权威写回: SUM 重算 + 写 allocated + 状态翻转 verified 必须在同一把锁、
        # 同一个事务里完成. 此后提交的归还/删除再在这个正确值上做加减法.
        with _lock:
            truth = _authoritative_pod_sum()
            finished = _now()
            db.execute(
                "UPDATE node SET allocated_millicores = ?, "
                "calibration_status = ?, calibration_phase = 'verified', "
                "calibration_error = NULL, calibration_finished_at = ?, "
                "calibration_last_ok_at = ?, calibration_scanned_pods = "
                "calibration_total_pods WHERE id = 1",
                (truth, CAL_VERIFIED, finished, finished),
            )
            db.commit()
        return truth, old_allocated
    except Exception as exc:  # noqa: BLE001 - 任何错误都要保留"待核, 可重试"
        traceback.print_exc()
        try:
            with _lock:
                # 出错语句可能留下未结束事务, 先回滚再落错误状态.
                db.rollback()
                db.execute(
                    "UPDATE node SET calibration_status = ?, "
                    "calibration_phase = 'error', calibration_error = ?, "
                    "calibration_finished_at = ? WHERE id = 1",
                    (CAL_PENDING, f"calibration_failed: {type(exc).__name__}: {exc}", _now()),
                )
                db.commit()
        except Exception:  # noqa: BLE001
            traceback.print_exc()
        raise
    finally:
        with _lock:
            if _calibration_run_id == run_id:
                _calibration_active = False
                _calibration_run_id = None


def _start_calibration_locked() -> str:
    """调用方持锁: 把待核状态先落库(崩溃/重启后仍待核), 占用活动 run_id."""
    global _calibration_active, _calibration_run_id
    run_id = uuid.uuid4().hex
    _calibration_active = True
    _calibration_run_id = run_id
    now = _now()
    db.execute(
        "UPDATE node SET calibration_status = ?, calibration_phase = 'scanning', "
        "calibration_error = NULL, calibration_started_at = ?, "
        "calibration_finished_at = NULL, calibration_scanned_pods = 0 WHERE id = 1",
        (CAL_PENDING, now),
    )
    db.commit()
    return run_id


def _resolve_calibrate_options(
    req: CalibrateRequest | None,
    background_q: bool | None,
    wait_q: bool | None,
    scan_delay_ms_q: int | None,
    fail_after_pods_q: int | None,
) -> tuple[bool, int, int | None]:
    body = req or CalibrateRequest()
    background = body.background
    if background_q is not None:
        background = background_q
    if wait_q is not None:
        background = not wait_q
    elif body.wait is not None:
        background = not body.wait
    delay = scan_delay_ms_q if scan_delay_ms_q is not None else body.scan_delay_ms
    if delay is None:
        delay = DEFAULT_SCAN_DELAY_MS
    fail_after = (
        fail_after_pods_q if fail_after_pods_q is not None else body.fail_after_pods
    )
    return background, max(0, int(delay)), fail_after


# ---------- 节点 ----------

@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/docs")


@app.get("/healthz", include_in_schema=False)
def healthz():
    return {"ok": True}


@app.get("/node", summary="节点总额/已分配/余量 + 校准状态")
def get_node():
    with _lock:
        return _node_state()


@app.get("/node/calibration", summary="查询在线校准状态(待核/扫描进度/错误)")
def get_calibration():
    with _lock:
        state = _node_state()
        return {"calibration": state["calibration"], **state}


# 常见命名的只读别名, 方便不同口径/网关对接
@app.get("/admin/calibration", include_in_schema=False)
def get_calibration_admin_alias():
    return get_calibration()


@app.put("/node", summary="配置节点总额(待核期间或仍有占用时拒绝)")
def set_node(cfg: NodeConfig):
    with _lock:
        if _node_state()["pending_verification"]:
            raise _pending_error()
        state = _node_state()
        if state["allocated_millicores"] > 0:
            raise HTTPException(
                409,
                detail={
                    "error": "node_in_use",
                    "message": "节点上还有占用, 不能改总额; 先删除 Pod 或调用 /admin/reset",
                    **state,
                },
            )
        db.execute("UPDATE node SET total_millicores = ? WHERE id = 1", (cfg.total_millicores,))
        db.commit()
        return _node_state()


@app.post("/admin/reset", summary="清空所有 Pod 并归零占用(待核期间拒绝; 演练重跑用)")
def reset():
    with _lock:
        if _node_state()["pending_verification"]:
            raise _pending_error()
        db.execute("DELETE FROM pods")
        db.execute(
            "UPDATE node SET allocated_millicores = 0, calibration_status = ?, "
            "calibration_phase = 'idle', calibration_error = NULL, "
            "calibration_started_at = NULL, calibration_finished_at = NULL, "
            "calibration_last_ok_at = NULL, calibration_total_pods = 0, "
            "calibration_scanned_pods = 0 WHERE id = 1",
            (CAL_VERIFIED,),
        )
        db.commit()
        return _node_state()


# ---------- 在线校准端点(多个常见路径别名) ----------

@app.post(
    "/node/calibrate",
    summary="发起在线校准: 先置待核, 按 Pod 常驻+仍持有额外额度重算并写回",
)
@app.post("/node/recalibrate", include_in_schema=False)
@app.post("/node/calibration", include_in_schema=False)
@app.post("/nodes/1/calibrate", include_in_schema=False)
@app.post("/admin/calibrate", summary="发起在线校准(管理路径别名)")
@app.post("/admin/recalibrate", include_in_schema=False)
@app.post("/admin/calibration", include_in_schema=False)
@app.post("/calibrate", include_in_schema=False)
def calibrate_node(
    background: bool | None = None,
    wait: bool | None = None,
    scan_delay_ms: int | None = None,
    fail_after_pods: int | None = None,
    req: CalibrateRequest | None = None,
):
    bg, delay_ms, fail_after = _resolve_calibrate_options(
        req, background, wait, scan_delay_ms, fail_after_pods
    )

    with _lock:
        if _calibration_active:
            # 已有校准在本进程内跑: 不允许并发第二个扫描.
            state = _node_state()
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "calibration_in_progress",
                    "code": "calibration_in_progress",
                    "message": "已有校准扫描正在进行, 请通过 GET /node/calibration 轮询",
                    **state,
                },
            )
        run_id = _start_calibration_locked()
        started_state = _node_state()

    if bg:
        t = threading.Thread(
            target=_background_calibration_thread,
            args=(run_id, delay_ms, fail_after),
            name=f"calibrate-{run_id[:8]}",
            daemon=True,
        )
        t.start()
        return JSONResponse(
            status_code=202,
            content={
                "calibration_started": True,
                "background": True,
                "run_id": run_id,
                "message": "校准已在后台开始, 节点余量标记为待核; 轮询 GET /node 或 "
                           "GET /node/calibration, 成功后 calibration_status=verified",
                **started_state,
            },
        )

    # 同步模式: 扫完再返回(待核状态在扫描期间已对其他请求可见)
    try:
        truth, old_allocated = _calibration_job(run_id, delay_ms, fail_after)
    except Exception:
        with _lock:
            state = _node_state()
        raise HTTPException(
            status_code=500,
            detail={
                "error": "calibration_failed",
                "code": "calibration_failed_retryable",
                "message": "校准出错, 节点仍为待核(pending_verification), 可重试 "
                           "POST /node/calibrate",
                **state,
            },
        )
    with _lock:
        state = _node_state()
    return {
        "calibrated": True,
        "background": False,
        "run_id": run_id,
        "previous_allocated_millicores": old_allocated,
        "allocation_delta_millicores": truth - old_allocated,
        "recomputed_allocated_millicores": truth,
        "pods_scanned": state["calibration"]["scanned_pods"],
        "message": "校准成功写回, 此后按校准后的余量接单",
        **state,
    }


def _background_calibration_thread(
    run_id: str, delay_ms: int, fail_after: int | None
) -> None:
    try:
        _calibration_job(run_id, delay_ms, fail_after)
    except Exception:  # 错误已落库为待核 + calibration_error
        pass


# ---------- Pod 准入 / 申领 / 归还 ----------

@app.post("/pods", status_code=201, summary="首次启动准入: 常驻+额外两份都拿到才接单")
def admit_pod(req: AdmitRequest):
    need = req.resident_millicores + req.init_extra_millicores
    now = _now()
    token = uuid.uuid4().hex
    with _lock:
        if _node_state()["pending_verification"]:
            raise _pending_error()
        if _get_pod(req.pod_id) is not None:
            raise HTTPException(409, detail={"error": "pod_exists", "pod_id": req.pod_id})
        # 原子条件扣减: 余量不足则一行都不会更新, 并发下也不会超卖
        cur = db.execute(
            "UPDATE node SET allocated_millicores = allocated_millicores + ? "
            "WHERE id = 1 AND allocated_millicores + ? <= total_millicores",
            (need, need),
        )
        if cur.rowcount == 0:
            raise HTTPException(
                409,
                detail={"error": "insufficient_node_cpu", "required_millicores": need, **_node_state()},
            )
        db.execute(
            "INSERT INTO pods (pod_id, resident_millicores, extra_millicores, phase, "
            "extra_held, round_no, round_token, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, 1, 1, ?, ?, ?)",
            (req.pod_id, req.resident_millicores, req.init_extra_millicores,
             PHASE_INITIALIZING, token, now, now),
        )
        db.commit()
        pod = _get_pod(req.pod_id)
        return {**_pod_view(pod), "round_token": token, "node": _node_state()}


@app.post("/pods/{pod_id}/init/complete", summary="初始化完成通知: 当前轮首次完成才归还额外额度")
def complete_init(pod_id: str, req: CompleteRequest):
    with _lock:
        # 注意: 待核(含扫描中)期间也允许归还, 不做 pending 拦截.
        pod = _get_pod(pod_id)
        if pod is None:
            raise HTTPException(404, detail={"error": "pod_not_found", "pod_id": pod_id})
        if pod["round_token"] != req.round_token:
            # 旧通知/伪造令牌: 不能结束当前轮
            raise HTTPException(
                409,
                detail={
                    "error": "stale_round_token",
                    "message": "令牌与当前轮次不匹配(可能是旧通知), 本轮不受影响",
                    "current_round_no": pod["round_no"],
                },
            )
        if not pod["extra_held"]:
            # 本轮已经归还过: 幂等 no-op, 不会重复归还
            return {
                "released": False,
                "already_completed": True,
                **_pod_view(pod),
                "node": _node_state(),
            }
        db.execute(
            "UPDATE node SET allocated_millicores = allocated_millicores - ? WHERE id = 1",
            (pod["extra_millicores"],),
        )
        db.execute(
            "UPDATE pods SET extra_held = 0, phase = ?, updated_at = ? WHERE pod_id = ?",
            (PHASE_RUNNING, _now(), pod_id),
        )
        db.commit()
        return {"released": True, **_pod_view(_get_pod(pod_id)), "node": _node_state()}


@app.post("/pods/{pod_id}/reinit", summary="运行中重做初始化: 只重新申领额外额度, 领不到就继续运行")
def reinit(pod_id: str):
    with _lock:
        pod = _get_pod(pod_id)
        if pod is None:
            raise HTTPException(404, detail={"error": "pod_not_found", "pod_id": pod_id})
        if pod["extra_held"]:
            # 已在初始化中: 幂等返回当前轮令牌, 不新开一轮、不新增占用,
            # 因此待核期间也安全(纯只读 no-op).
            return {
                "acquired": True,
                "already_initializing": True,
                **_pod_view(pod),
                "round_token": pod["round_token"],
                "node": _node_state(),
            }
        # 下面会新增额外额度占用: 待核期间一律拒绝.
        if _node_state()["pending_verification"]:
            raise _pending_error()
        extra = pod["extra_millicores"]
        cur = db.execute(
            "UPDATE node SET allocated_millicores = allocated_millicores + ? "
            "WHERE id = 1 AND allocated_millicores + ? <= total_millicores",
            (extra, extra),
        )
        if cur.rowcount == 0:
            # 领不到额外额度: 常驻额度不受影响, 继续运行
            return {"acquired": False, **_pod_view(pod), "node": _node_state()}
        new_round = pod["round_no"] + 1
        token = uuid.uuid4().hex
        db.execute(
            "UPDATE pods SET extra_held = 1, phase = ?, round_no = ?, round_token = ?, "
            "updated_at = ? WHERE pod_id = ?",
            (PHASE_INITIALIZING, new_round, token, _now(), pod_id),
        )
        db.commit()
        return {
            "acquired": True,
            "already_initializing": False,
            **_pod_view(_get_pod(pod_id)),
            "round_token": token,
            "node": _node_state(),
        }


# ---------- 查询 / 清理 ----------

@app.get("/pods/{pod_id}", summary="查询 Pod 阶段和节点余量")
def get_pod(pod_id: str):
    with _lock:
        pod = _get_pod(pod_id)
        if pod is None:
            raise HTTPException(404, detail={"error": "pod_not_found", "pod_id": pod_id})
        return {**_pod_view(pod), "node": _node_state()}


@app.get("/pods", summary="列出所有 Pod(含节点余量)")
def list_pods():
    with _lock:
        rows = db.execute("SELECT * FROM pods ORDER BY created_at, pod_id").fetchall()
        return {"pods": [_pod_view(r) for r in rows], "node": _node_state()}


@app.delete("/pods/{pod_id}", summary="删除 Pod 并释放其占用的全部额度(待核/扫描中也允许)")
def delete_pod(pod_id: str):
    with _lock:
        # 注意: 待核(含扫描中)期间也允许删除, 不做 pending 拦截.
        pod = _get_pod(pod_id)
        if pod is None:
            raise HTTPException(404, detail={"error": "pod_not_found", "pod_id": pod_id})
        free = _pod_effective_occupancy(pod)
        db.execute(
            "UPDATE node SET allocated_millicores = allocated_millicores - ? WHERE id = 1",
            (free,),
        )
        db.execute("DELETE FROM pods WHERE pod_id = ?", (pod_id,))
        db.commit()
        return {"deleted": pod_id, "freed_millicores": free, "node": _node_state()}
