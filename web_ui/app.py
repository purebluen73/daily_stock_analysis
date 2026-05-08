from __future__ import annotations

import fcntl
import json
import logging
import os
import re
import secrets
import shutil
import subprocess
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

BASE_DIR = Path("/opt/daily_stock_analysis")
WEB_DIR = BASE_DIR / "web_ui"
STATIC_DIR = WEB_DIR / "static"
STATE_DIR = WEB_DIR / "state"
TASK_RUN_DIR = STATE_DIR / "task_runs"
TARGET_STOCKS = BASE_DIR / "target_stocks.json"
TASK_RUNNER = BASE_DIR / "ops" / "task_runner.sh"
WATCHLIST_LOCK = STATE_DIR / "watchlist.lock"
TASK_LOCK = STATE_DIR / "task.lock"
CODE_RE = re.compile(r"^[0-9]{6}$")
TASK_TIMEOUT_SEC = 1800
ALLOWED_TASKS = {
    "mq_sync": [],
    "quant_herd": [],
    "evening_review": [],
    "review_boost": [],
    "mq_data_push": ["--source", "web-ui"],
}

logger = logging.getLogger("stock_web_ui")
security = HTTPBasic()
app = FastAPI(title="Stock Analyzer Web UI", docs_url=None, redoc_url=None, openapi_url=None)


class WatchlistPayload(BaseModel):
    codes: list[str]


class TaskPayload(BaseModel):
    task: str


def require_auth(credentials: HTTPBasicCredentials = Depends(security)) -> str:
    expected_user = os.environ.get("STOCK_WEB_UI_USER")
    expected_password = os.environ.get("STOCK_WEB_UI_PASSWORD")
    if not expected_user or not expected_password:
        raise HTTPException(status_code=503, detail="Auth is not configured")
    ok_user = secrets.compare_digest(credentials.username, expected_user)
    ok_password = secrets.compare_digest(credentials.password, expected_password)
    if not (ok_user and ok_password):
        raise HTTPException(status_code=401, detail="Invalid credentials", headers={"WWW-Authenticate": "Basic"})
    return credentials.username


def file_meta(path: Path) -> dict[str, Any]:
    try:
        stat = path.stat()
        return {"path": str(path), "size": stat.st_size, "mtime": datetime.fromtimestamp(stat.st_mtime).strftime("%Y-%m-%d %H:%M:%S")}
    except FileNotFoundError:
        return {"path": str(path), "status": "missing"}


def load_json(path: Path, fallback: Any) -> dict[str, Any]:
    meta = file_meta(path)
    try:
        return {"ok": True, "meta": meta, "data": json.loads(path.read_text(encoding="utf-8"))}
    except FileNotFoundError:
        return {"ok": False, "status": "missing", "meta": meta, "data": fallback}
    except Exception as exc:
        return {"ok": False, "status": "error", "meta": meta, "error": type(exc).__name__, "data": fallback}


def top_items(value: Any, limit: int = 8) -> list[Any]:
    return value[:limit] if isinstance(value, list) else []


def summarize_mq_portfolio(payload: dict[str, Any]) -> dict[str, Any]:
    data = payload.get("data") if payload.get("ok") else {}
    data = data if isinstance(data, dict) else {}
    intended = data.get("intended_positions") if isinstance(data.get("intended_positions"), dict) else {}
    return {
        "source": payload.get("meta", {}),
        "ok": payload.get("ok", False),
        "last_updated": data.get("last_updated"),
        "last_reconcile": data.get("last_reconcile"),
        "intended_positions_count": len(intended),
        "intended_positions": intended,
        "stale_orders": top_items(data.get("stale_orders"), 8),
        "exit_cooldown_count": len(data.get("exit_cooldown_set", [])) if isinstance(data.get("exit_cooldown_set"), list) else 0,
    }


def summarize_rank(payload: dict[str, Any]) -> dict[str, Any]:
    data = payload.get("data") if payload.get("ok") else {}
    data = data if isinstance(data, dict) else {}
    return {
        "source": payload.get("meta", {}),
        "ok": payload.get("ok", False),
        "timestamp": data.get("timestamp"),
        "cycle_id": data.get("cycle_id"),
        "portfolio_comment": data.get("portfolio_comment"),
        "pre_filter_count": data.get("pre_filter_count"),
        "total_pool": data.get("total_pool"),
        "buy_candidates": top_items(data.get("buy_candidates"), 10),
        "hold_assessments": top_items(data.get("hold_assessments"), 10),
    }


def summarize_quant_herd(payload: dict[str, Any]) -> dict[str, Any]:
    data = payload.get("data") if payload.get("ok") else {}
    data = data if isinstance(data, dict) else {}
    uniqueness = data.get("uniqueness") if isinstance(data.get("uniqueness"), dict) else {}
    return {
        "source": payload.get("meta", {}),
        "ok": payload.get("ok", False),
        "date": data.get("date"),
        "generated_at": data.get("generated_at"),
        "signal": data.get("signal"),
        "signal_id": data.get("signal_id"),
        "holding": data.get("holding", []),
        "layer2_candidates": top_items(data.get("layer2_candidates"), 8),
        "uniqueness": uniqueness,
        "notify_status": data.get("notify_status"),
        "archive_path": data.get("archive_path"),
    }


def summarize_report_context(payload: dict[str, Any]) -> dict[str, Any]:
    data = payload.get("data") if payload.get("ok") else {}
    data = data if isinstance(data, dict) else {}
    latest = data.get("latest") if isinstance(data.get("latest"), dict) else {}
    return {
        "source": payload.get("meta", {}),
        "ok": payload.get("ok", False),
        "updated_at": data.get("updated_at"),
        "latest": {
            key: {
                "report_id": value.get("report_id"),
                "trade_date": value.get("trade_date"),
                "generated_at": value.get("generated_at"),
                "report_name": value.get("report_name"),
                "status": value.get("status"),
                "source_file": value.get("source_file"),
            }
            for key, value in latest.items()
            if isinstance(value, dict)
        },
    }


def summarize_evening(payload: dict[str, Any]) -> dict[str, Any]:
    data = payload.get("data") if payload.get("ok") else {}
    data = data if isinstance(data, dict) else {}
    spot = data.get("spot_data") if isinstance(data.get("spot_data"), dict) else {}
    return {
        "source": payload.get("meta", {}),
        "ok": payload.get("ok", False),
        "date": data.get("date"),
        "updated_at": data.get("updated_at"),
        "turnover_total": (data.get("index_data") or {}).get("turnover_total") if isinstance(data.get("index_data"), dict) else None,
        "advancers": spot.get("advancers"),
        "decliners": spot.get("decliners"),
        "limit_up": spot.get("limit_up"),
        "limit_down": spot.get("limit_down"),
        "concepts": top_items(data.get("concepts"), 10),
    }


def summarize_intraday(payload: dict[str, Any]) -> dict[str, Any]:
    data = payload.get("data") if payload.get("ok") else []
    rows = data if isinstance(data, list) else []
    return {
        "source": payload.get("meta", {}),
        "ok": payload.get("ok", False),
        "count": len(rows),
        "latest": rows[-12:],
    }


def read_watchlist_strict() -> list[str]:
    try:
        payload = json.loads(TARGET_STOCKS.read_text(encoding="utf-8"))
    except Exception as exc:
        raise HTTPException(status_code=409, detail=f"Cannot read target_stocks.json: {type(exc).__name__}") from exc
    if not isinstance(payload, dict) or set(payload.keys()) != {"codes"} or not isinstance(payload.get("codes"), list):
        raise HTTPException(status_code=409, detail="target_stocks.json schema is not codes-only")
    codes = [str(x).strip() for x in payload["codes"]]
    invalid = [code for code in codes if not CODE_RE.match(code)]
    if invalid:
        raise HTTPException(status_code=409, detail=f"target_stocks.json contains invalid codes: {invalid[:3]}")
    return codes


def append_audit(action: str, user: str, request: Request, payload: dict[str, Any]) -> str:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    record = {
        "ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "action": action,
        "user": user,
        "remote_addr": request.client.host if request.client else "unknown",
        "payload": payload,
    }
    try:
        with (STATE_DIR / "audit.log").open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
        return "ok"
    except Exception:
        logger.exception("audit_write_failed")
        return "degraded"


def fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def write_watchlist_atomic(codes: list[str]) -> Path:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    with WATCHLIST_LOCK.open("a+") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        read_watchlist_strict()
        suffix = f"{time.time_ns()}.{uuid.uuid4().hex}"
        backup = TARGET_STOCKS.with_name(f"{TARGET_STOCKS.name}.bak.{suffix}.web_ui")
        shutil.copy2(TARGET_STOCKS, backup)
        tmp = TARGET_STOCKS.with_name(f".{TARGET_STOCKS.name}.{suffix}.tmp")
        with tmp.open("w", encoding="utf-8") as f:
            f.write(json.dumps({"codes": codes}, ensure_ascii=False, separators=(",", ":")) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, TARGET_STOCKS)
        fsync_dir(TARGET_STOCKS.parent)
        if read_watchlist_strict() != codes:
            raise HTTPException(status_code=500, detail="Watchlist write verification failed")
        return backup


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/")
def index(_: str = Depends(require_auth)) -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/dashboard")
def dashboard(_: str = Depends(require_auth)) -> dict[str, Any]:
    return {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "mq_portfolio": summarize_mq_portfolio(load_json(BASE_DIR / "data" / "mq_portfolio_state.json", {})),
        "mq_rank": summarize_rank(load_json(BASE_DIR / "data" / "mq_rank_result.json", {})),
        "quant_herd": summarize_quant_herd(load_json(BASE_DIR / "data" / "quant_herd_signal.json", {})),
        "ops_metrics": load_json(BASE_DIR / "data" / "ops_metrics.json", {}),
        "report_context": summarize_report_context(load_json(BASE_DIR / "data" / "report_strategy_context.json", {})),
        "evening_review": summarize_evening(load_json(BASE_DIR / "data" / "evening_review_cache.json", {})),
        "intraday": summarize_intraday(load_json(BASE_DIR / "data" / "intraday_simulation.json", [])),
    }


@app.get("/api/watchlist")
def get_watchlist(_: str = Depends(require_auth)) -> dict[str, Any]:
    return {"codes": read_watchlist_strict(), "schema": "codes-only", "meta": file_meta(TARGET_STOCKS)}


@app.post("/api/watchlist")
def update_watchlist(payload: WatchlistPayload, request: Request, user: str = Depends(require_auth)) -> dict[str, Any]:
    normalized: list[str] = []
    seen: set[str] = set()
    for raw in payload.codes:
        code = str(raw).strip()
        if not CODE_RE.match(code):
            raise HTTPException(status_code=400, detail=f"Invalid stock code: {code}")
        if code not in seen:
            normalized.append(code)
            seen.add(code)
    backup = write_watchlist_atomic(normalized)
    audit_status = append_audit("watchlist.update", user, request, {"count": len(normalized), "backup": str(backup)})
    return {"ok": True, "count": len(normalized), "backup": str(backup), "audit_status": audit_status}


@app.get("/api/reports")
def reports(_: str = Depends(require_auth)) -> dict[str, Any]:
    quant_report = BASE_DIR / "data" / "quant_herd" / "reports"
    latest_quant = None
    try:
        candidates = sorted(quant_report.glob("*/latest.md"), key=lambda p: p.stat().st_mtime, reverse=True)
        latest_quant = str(candidates[0]) if candidates else None
    except Exception:
        latest_quant = None
    return {
        "report_context": summarize_report_context(load_json(BASE_DIR / "data" / "report_strategy_context.json", {})),
        "evening_review": summarize_evening(load_json(BASE_DIR / "data" / "evening_review_cache.json", {})),
        "quant_herd_latest_markdown": latest_quant,
    }


@app.post("/api/tasks/run")
def run_task(payload: TaskPayload, request: Request, user: str = Depends(require_auth)) -> dict[str, Any]:
    task = payload.task.strip()
    if task not in ALLOWED_TASKS:
        raise HTTPException(status_code=400, detail="Task is not allowed")
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    TASK_RUN_DIR.mkdir(parents=True, exist_ok=True)
    with TASK_LOCK.open("a+") as lock_file:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise HTTPException(status_code=409, detail="Another UI-triggered task is running") from exc
        run_id = f"{datetime.now().strftime('%Y%m%d_%H%M%S')}.{uuid.uuid4().hex}"
        log_path = TASK_RUN_DIR / f"{task}.{run_id}.log"
        cmd = [str(TASK_RUNNER), task] + ALLOWED_TASKS[task]
        started = time.monotonic()
        try:
            with log_path.open("w", encoding="utf-8") as log:
                proc = subprocess.run(cmd, cwd=str(BASE_DIR), text=True, stdout=log, stderr=subprocess.STDOUT, timeout=TASK_TIMEOUT_SEC, check=False)
            duration = round(time.monotonic() - started, 3)
            audit_status = append_audit("task.run", user, request, {"task": task, "returncode": proc.returncode, "duration_sec": duration, "log_path": str(log_path)})
            return {"ok": proc.returncode == 0, "returncode": proc.returncode, "duration_sec": duration, "log_path": str(log_path), "audit_status": audit_status}
        except subprocess.TimeoutExpired as exc:
            duration = round(time.monotonic() - started, 3)
            audit_status = append_audit("task.timeout", user, request, {"task": task, "timeout_sec": TASK_TIMEOUT_SEC, "duration_sec": duration, "log_path": str(log_path)})
            raise HTTPException(status_code=504, detail={"ok": False, "status": "timeout", "timeout_sec": TASK_TIMEOUT_SEC, "duration_sec": duration, "log_path": str(log_path), "audit_status": audit_status}) from exc


app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
