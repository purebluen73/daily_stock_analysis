from __future__ import annotations

from collections import deque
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

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from core.report_context_store import load_report_context

BASE_DIR = Path("/opt/daily_stock_analysis")
WEB_DIR = BASE_DIR / "web_ui"
STATIC_DIR = WEB_DIR / "static"
STATE_DIR = WEB_DIR / "state"
TASK_RUN_DIR = STATE_DIR / "task_runs"
TARGET_STOCKS = BASE_DIR / "target_stocks.json"
TASK_RUNNER = BASE_DIR / "ops" / "task_runner.sh"
WATCHLIST_LOCK = STATE_DIR / "watchlist.lock"
TASK_LOCK = STATE_DIR / "task.lock"
REPORT_CONTEXT_FILE = BASE_DIR / "data" / "report_strategy_context.json"
CODE_RE = re.compile(r"^[0-9]{6}$")
TASK_TIMEOUT_SEC = 1800
ALLOWED_TASKS = {
    "evening_stock_analysis": [],
    "mq_sync": [],
    "quant_herd": [],
    "evening_review": [],
    "review_boost": [],
    "mq_data_push": ["--source", "web-ui"],
}
DETAIL_SOURCES = {
    "mq_rank": BASE_DIR / "data" / "mq_rank_result.json",
    "mq_portfolio": BASE_DIR / "data" / "mq_portfolio_state.json",
    "quant_herd": BASE_DIR / "data" / "quant_herd_signal.json",
    "report_context": REPORT_CONTEXT_FILE,
    "evening_review": BASE_DIR / "data" / "evening_review_cache.json",
    "intraday": BASE_DIR / "data" / "intraday_simulation.json",
    "ops_metrics": BASE_DIR / "data" / "ops_metrics.json",
}
LOG_LINE_DEFAULT = 300
LOG_LINE_MAX = 1000
LOG_TEXT_MAX_CHARS = 200_000
SERVICE_LOG_TIMEOUT_SEC = 5
TASK_LOG_NAME_RE = re.compile(r"^[A-Za-z0-9._-]+\.log$")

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


def load_active_report_context() -> dict[str, Any]:
    meta = file_meta(REPORT_CONTEXT_FILE)
    try:
        return {"ok": True, "meta": meta, "data": load_report_context()}
    except Exception as exc:
        return {"ok": False, "status": "error", "meta": meta, "error": type(exc).__name__, "data": {}}


def clamp_lines(lines: int) -> int:
    return max(1, min(LOG_LINE_MAX, int(lines)))


def validate_fixed_file(path: Path) -> Path:
    if path.is_symlink() or not path.is_file():
        raise HTTPException(status_code=404, detail="Source is not available")
    resolved = path.resolve(strict=True)
    if resolved != path:
        raise HTTPException(status_code=404, detail="Source is not available")
    return path


def detail_path(name: str) -> Path:
    path = DETAIL_SOURCES.get(name)
    if path is None:
        raise HTTPException(status_code=404, detail="Detail source is not allowed")
    return validate_fixed_file(path)


def detail_payload(name: str) -> dict[str, Any]:
    if name == "report_context":
        payload = load_active_report_context()
        return {"name": name, "ok": payload.get("ok"), "meta": payload.get("meta"), "data": payload.get("data")}
    path = detail_path(name)
    payload = load_json(path, {})
    return {"name": name, "ok": payload.get("ok"), "meta": payload.get("meta"), "data": payload.get("data")}


def safe_task_log_path(name: str) -> Path:
    if not TASK_LOG_NAME_RE.match(name) or "/" in name or ".." in name:
        raise HTTPException(status_code=400, detail="Invalid task log name")
    candidate = TASK_RUN_DIR / name
    if candidate.is_symlink():
        raise HTTPException(status_code=400, detail="Invalid task log name")
    try:
        candidate.resolve().relative_to(TASK_RUN_DIR.resolve())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid task log name") from exc
    if not candidate.is_file():
        raise HTTPException(status_code=404, detail="Task log not found")
    return candidate


def tail_file_bounded(path: Path, lines: int) -> str:
    rows: deque[str] = deque(maxlen=clamp_lines(lines))
    with path.open("r", encoding="utf-8", errors="replace") as f:
        for row in f:
            rows.append(row.rstrip("\n"))
    return "\n".join(rows)[-LOG_TEXT_MAX_CHARS:]


def task_log_items() -> list[dict[str, Any]]:
    try:
        logs = sorted(TASK_RUN_DIR.glob("*.log"), key=lambda p: p.stat().st_mtime, reverse=True)[:20]
    except Exception:
        logs = []
    return [{"name": p.name, **file_meta(p)} for p in logs if p.is_file() and not p.is_symlink()]


def read_service_log(lines: int) -> dict[str, Any]:
    try:
        proc = subprocess.run(
            ["/usr/bin/journalctl", "-u", "stock-web-ui.service", "-n", str(clamp_lines(lines)), "--no-pager"],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=SERVICE_LOG_TIMEOUT_SEC,
            check=False,
        )
        return {"ok": proc.returncode == 0, "returncode": proc.returncode, "timed_out": False, "text": (proc.stdout or "")[-LOG_TEXT_MAX_CHARS:]}
    except subprocess.TimeoutExpired:
        return {"ok": False, "returncode": None, "timed_out": True, "text": "journalctl timed out"}


def top_items(value: Any, limit: int = 8) -> list[Any]:
    return value[:limit] if isinstance(value, list) else []


def collect_stock_names(*values: Any) -> dict[str, str]:
    names: dict[str, str] = {}

    def visit(value: Any) -> None:
        if isinstance(value, dict):
            code = str(value.get("code") or value.get("stock_code") or "").strip()
            name = str(value.get("name") or value.get("stock_name") or value.get("股票名称") or value.get("证券简称") or "").strip()
            if CODE_RE.match(code) and name:
                names.setdefault(code, name)
            for child in value.values():
                visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)

    for value in values:
        visit(value)
    return names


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
    mq_portfolio = load_json(BASE_DIR / "data" / "mq_portfolio_state.json", {})
    mq_rank = load_json(BASE_DIR / "data" / "mq_rank_result.json", {})
    quant_herd = load_json(BASE_DIR / "data" / "quant_herd_signal.json", {})
    report_context = load_active_report_context()
    evening_review = load_json(BASE_DIR / "data" / "evening_review_cache.json", {})
    intraday = load_json(BASE_DIR / "data" / "intraday_simulation.json", [])
    return {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "stock_names": collect_stock_names(mq_rank.get("data"), mq_portfolio.get("data"), quant_herd.get("data"), report_context.get("data"), evening_review.get("data"), intraday.get("data")),
        "mq_portfolio": summarize_mq_portfolio(mq_portfolio),
        "mq_rank": summarize_rank(mq_rank),
        "quant_herd": summarize_quant_herd(quant_herd),
        "ops_metrics": load_json(BASE_DIR / "data" / "ops_metrics.json", {}),
        "report_context": summarize_report_context(report_context),
        "evening_review": summarize_evening(evening_review),
        "intraday": summarize_intraday(intraday),
    }


@app.get("/api/watchlist")
def get_watchlist(_: str = Depends(require_auth)) -> dict[str, Any]:
    report_context = load_active_report_context()
    quant_herd = load_json(BASE_DIR / "data" / "quant_herd_signal.json", {})
    evening_review = load_json(BASE_DIR / "data" / "evening_review_cache.json", {})
    intraday = load_json(BASE_DIR / "data" / "intraday_simulation.json", [])
    return {"codes": read_watchlist_strict(), "schema": "codes-only", "stock_names": collect_stock_names(report_context.get("data"), quant_herd.get("data"), evening_review.get("data"), intraday.get("data")), "meta": file_meta(TARGET_STOCKS)}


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
        "report_context": summarize_report_context(load_active_report_context()),
        "evening_review": summarize_evening(load_json(BASE_DIR / "data" / "evening_review_cache.json", {})),
        "quant_herd_latest_markdown": latest_quant,
    }


@app.get("/api/details/{name}")
def detail(name: str, _: str = Depends(require_auth)) -> dict[str, Any]:
    return detail_payload(name)


@app.get("/api/logs")
def logs(_: str = Depends(require_auth)) -> dict[str, Any]:
    audit = STATE_DIR / "audit.log"
    audit_meta = file_meta(audit) if audit.exists() and not audit.is_symlink() else {"path": str(audit), "status": "missing"}
    return {
        "audit": audit_meta,
        "task_runs": task_log_items(),
        "service": {"name": "stock-web-ui.service", "source": "journalctl", "max_lines": LOG_LINE_MAX},
    }


@app.get("/api/logs/{source}")
def read_log(source: str, name: str | None = None, lines: int = Query(LOG_LINE_DEFAULT, ge=1, le=LOG_LINE_MAX), _: str = Depends(require_auth)) -> dict[str, Any]:
    bounded = clamp_lines(lines)
    if source == "audit":
        path = validate_fixed_file(STATE_DIR / "audit.log")
        return {"source": source, "meta": file_meta(path), "lines": bounded, "text": tail_file_bounded(path, bounded)}
    if source == "task_run":
        if not name:
            raise HTTPException(status_code=400, detail="Task log name is required")
        path = safe_task_log_path(name)
        return {"source": source, "name": name, "meta": file_meta(path), "lines": bounded, "text": tail_file_bounded(path, bounded)}
    if source == "service":
        data = read_service_log(bounded)
        return {"source": source, "name": "stock-web-ui.service", "lines": bounded, **data}
    raise HTTPException(status_code=404, detail="Log source is not allowed")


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
