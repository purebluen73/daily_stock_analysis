from __future__ import annotations

from collections import deque
from datetime import datetime
import fcntl
import json
import logging
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import time
from typing import Any
import uuid

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import core.report_context_store as report_context_store
from core.report_context_store import load_report_context

APP_DIR = Path(__file__).resolve().parent
CODE_RE = re.compile(r"^[0-9]{6}$")
TASK_LOG_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}\.log$")
TASK_TIMEOUT_SEC = 1800
LOG_LINE_DEFAULT = 300
LOG_LINE_MAX = 1000
LOG_TEXT_MAX_CHARS = 200_000
SERVICE_LOG_TIMEOUT_SEC = 5

ALLOWED_TASKS: dict[str, list[str]] = {
    "evening_stock_analysis": [],
    "mq_sync": [],
    "quant_herd": [],
    "evening_review": [],
    "review_boost": [],
    "mq_data_push": ["--source", "web-ui"],
}
_DETAIL_REL_PATHS: dict[str, tuple[str, ...]] = {
    "mq_rank": ("data", "mq_rank_result.json"),
    "mq_portfolio": ("data", "mq_portfolio_state.json"),
    "quant_herd": ("data", "quant_herd_signal.json"),
    "report_context": ("data", "report_strategy_context.json"),
    "evening_review": ("data", "evening_review_cache.json"),
    "intraday": ("data", "intraday_simulation.json"),
    "ops_metrics": ("data", "ops_metrics.json"),
}
_SOURCE_FALLBACK_TYPES: dict[str, type] = {"intraday": list}
_REPORT_FIELDS = ("report_id", "trade_date", "generated_at", "report_name", "status", "source_file")


def configure_paths(base_dir: Path | str | None = None) -> Path:
    """Resolve runtime paths from STOCK_BASE_DIR or repo root (no hardcoded /opt path)."""
    global BASE_DIR, WEB_DIR, STATIC_DIR, STATE_DIR, TASK_RUN_DIR
    global TARGET_STOCKS, TASK_RUNNER, WATCHLIST_LOCK, TASK_LOCK
    global REPORT_CONTEXT_FILE, DETAIL_SOURCES

    raw = base_dir if base_dir is not None else (os.environ.get("STOCK_BASE_DIR") or APP_DIR.parent)
    BASE_DIR = Path(raw).resolve()
    WEB_DIR = BASE_DIR / "web_ui"
    STATIC_DIR = (WEB_DIR / "static") if (WEB_DIR / "static").is_dir() else (APP_DIR / "static")
    STATE_DIR = WEB_DIR / "state"
    TASK_RUN_DIR = STATE_DIR / "task_runs"
    TARGET_STOCKS = BASE_DIR / "target_stocks.json"
    TASK_RUNNER = BASE_DIR / "ops" / "task_runner.sh"
    WATCHLIST_LOCK = STATE_DIR / "watchlist.lock"
    TASK_LOCK = STATE_DIR / "task.lock"
    DETAIL_SOURCES = {name: BASE_DIR.joinpath(*parts) for name, parts in _DETAIL_REL_PATHS.items()}
    REPORT_CONTEXT_FILE = DETAIL_SOURCES["report_context"]
    return BASE_DIR


configure_paths()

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
        if REPORT_CONTEXT_FILE.resolve(strict=False) == report_context_store.REPORT_CONTEXT_PATH.resolve():
            return {"ok": True, "meta": meta, "data": load_report_context()}
        raw = json.loads(REPORT_CONTEXT_FILE.read_text(encoding="utf-8")) if REPORT_CONTEXT_FILE.is_file() else None
        valid = isinstance(raw, dict) and isinstance(raw.get("latest"), dict) and isinstance(raw.get("history"), dict)
        return {"ok": True, "meta": meta, "data": raw if valid else report_context_store._empty_store()}
    except Exception as exc:
        return {"ok": False, "status": "error", "meta": meta, "error": type(exc).__name__, "data": {}}


def load_source(name: str) -> dict[str, Any]:
    if name == "report_context":
        return load_active_report_context()
    return load_json(DETAIL_SOURCES[name], _SOURCE_FALLBACK_TYPES.get(name, dict)())


def clamp_lines(lines: int) -> int:
    return max(1, min(LOG_LINE_MAX, int(lines)))


def validate_fixed_file(path: Path, root: Path | None = None) -> Path:
    allowed_root = (root or BASE_DIR).resolve()
    try:
        rel_parts = path.relative_to(allowed_root).parts
    except ValueError as exc:
        raise HTTPException(status_code=404, detail="Source is not available") from exc
    cur = allowed_root
    for part in rel_parts:
        cur = cur / part
        if cur.is_symlink():
            raise HTTPException(status_code=404, detail="Source is not available")
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Source is not available")
    resolved = path.resolve(strict=True)
    if not resolved.is_relative_to(allowed_root) or resolved == allowed_root:
        raise HTTPException(status_code=404, detail="Source is not available")
    return resolved


def safe_task_log_path(name: str) -> Path:
    if not isinstance(name, str) or any(bad in name for bad in ("\x00", "/", "\\", "..")) or not TASK_LOG_NAME_RE.match(name):
        raise HTTPException(status_code=400, detail="Invalid task log name")
    root = TASK_RUN_DIR.resolve()
    candidate = root / name
    if candidate.is_symlink():
        raise HTTPException(status_code=400, detail="Invalid task log name")
    resolved = candidate.resolve(strict=False)
    if not resolved.is_relative_to(root) or resolved.parent != root:
        raise HTTPException(status_code=400, detail="Invalid task log name")
    if not candidate.is_file():
        raise HTTPException(status_code=404, detail="Task log not found")
    return resolved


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
            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=SERVICE_LOG_TIMEOUT_SEC, check=False,
        )
        return {"ok": proc.returncode == 0, "returncode": proc.returncode, "timed_out": False, "text": (proc.stdout or "")[-LOG_TEXT_MAX_CHARS:]}
    except subprocess.TimeoutExpired:
        return {"ok": False, "returncode": None, "timed_out": True, "text": "journalctl timed out"}
    except OSError as exc:
        return {"ok": False, "returncode": None, "timed_out": False, "text": f"journalctl unavailable: {exc.strerror or type(exc).__name__}"}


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


def _summary_base(payload: dict[str, Any], expected: type = dict) -> tuple[dict[str, Any], Any]:
    ok = bool(payload.get("ok", False))
    raw = payload.get("data") if ok else None
    return {"source": payload.get("meta", {}), "ok": ok}, (raw if isinstance(raw, expected) else expected())


def _head(val: Any, limit: int) -> list[Any]:
    return val[:limit] if isinstance(val, list) else []


def summarize_mq_portfolio(payload: dict[str, Any]) -> dict[str, Any]:
    base, d = _summary_base(payload)
    intended = d.get("intended_positions") if isinstance(d.get("intended_positions"), dict) else {}
    cooldown = d.get("exit_cooldown_set")
    return {**base, "last_updated": d.get("last_updated"), "last_reconcile": d.get("last_reconcile"), "intended_positions_count": len(intended), "intended_positions": intended, "stale_orders": _head(d.get("stale_orders"), 8), "exit_cooldown_count": len(cooldown) if isinstance(cooldown, list) else 0}


def summarize_rank(payload: dict[str, Any]) -> dict[str, Any]:
    base, d = _summary_base(payload)
    return {**base, **{k: d.get(k) for k in ("timestamp", "cycle_id", "portfolio_comment", "pre_filter_count", "total_pool")}, "buy_candidates": _head(d.get("buy_candidates"), 10), "hold_assessments": _head(d.get("hold_assessments"), 10)}


def summarize_quant_herd(payload: dict[str, Any]) -> dict[str, Any]:
    base, d = _summary_base(payload)
    return {**base, **{k: d.get(k) for k in ("date", "generated_at", "signal", "signal_id", "notify_status", "archive_path")}, "holding": d.get("holding", []), "layer2_candidates": _head(d.get("layer2_candidates"), 8), "uniqueness": d.get("uniqueness") if isinstance(d.get("uniqueness"), dict) else {}}


def summarize_report_context(payload: dict[str, Any]) -> dict[str, Any]:
    base, d = _summary_base(payload)
    latest = d.get("latest") if isinstance(d.get("latest"), dict) else {}
    return {**base, "updated_at": d.get("updated_at"), "latest": {k: {f: v.get(f) for f in _REPORT_FIELDS} for k, v in latest.items() if isinstance(v, dict)}}


def summarize_evening(payload: dict[str, Any]) -> dict[str, Any]:
    base, d = _summary_base(payload)
    spot = d.get("spot_data") if isinstance(d.get("spot_data"), dict) else {}
    idx = d.get("index_data") if isinstance(d.get("index_data"), dict) else {}
    return {**base, "date": d.get("date"), "updated_at": d.get("updated_at"), "turnover_total": idx.get("turnover_total"), **{k: spot.get(k) for k in ("advancers", "decliners", "limit_up", "limit_down")}, "concepts": _head(d.get("concepts"), 10)}


def summarize_intraday(payload: dict[str, Any]) -> dict[str, Any]:
    base, rows = _summary_base(payload, list)
    return {**base, "count": len(rows), "latest": rows[-12:]}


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
        try:
            with tmp.open("w", encoding="utf-8") as f:
                f.write(json.dumps({"codes": codes}, ensure_ascii=False, separators=(",", ":")) + "\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, TARGET_STOCKS)
            fsync_dir(TARGET_STOCKS.parent)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise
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
    s = {name: load_source(name) for name in DETAIL_SOURCES}
    return {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "stock_names": collect_stock_names(*(s[k].get("data") for k in ("mq_rank", "mq_portfolio", "quant_herd", "report_context", "evening_review", "intraday"))),
        "mq_portfolio": summarize_mq_portfolio(s["mq_portfolio"]),
        "mq_rank": summarize_rank(s["mq_rank"]),
        "quant_herd": summarize_quant_herd(s["quant_herd"]),
        "ops_metrics": s["ops_metrics"],
        "report_context": summarize_report_context(s["report_context"]),
        "evening_review": summarize_evening(s["evening_review"]),
        "intraday": summarize_intraday(s["intraday"]),
    }


@app.get("/api/watchlist")
def get_watchlist(_: str = Depends(require_auth)) -> dict[str, Any]:
    sources = (load_source(k).get("data") for k in ("report_context", "quant_herd", "evening_review", "intraday"))
    return {"codes": read_watchlist_strict(), "schema": "codes-only", "stock_names": collect_stock_names(*sources), "meta": file_meta(TARGET_STOCKS)}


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
    try:
        candidates = sorted((BASE_DIR / "data" / "quant_herd" / "reports").glob("*/latest.md"), key=lambda p: p.stat().st_mtime, reverse=True)
        latest_quant = str(candidates[0]) if candidates else None
    except Exception:
        latest_quant = None
    return {
        "report_context": summarize_report_context(load_source("report_context")),
        "evening_review": summarize_evening(load_source("evening_review")),
        "quant_herd_latest_markdown": latest_quant,
    }


@app.get("/api/details/{name}")
def detail(name: str, _: str = Depends(require_auth)) -> dict[str, Any]:
    if name == "report_context":
        payload = load_active_report_context()
    else:
        path = DETAIL_SOURCES.get(name)
        if path is None:
            raise HTTPException(status_code=404, detail="Detail source is not allowed")
        payload = load_json(validate_fixed_file(path, BASE_DIR), _SOURCE_FALLBACK_TYPES.get(name, dict)())
    return {"name": name, "ok": payload.get("ok"), "meta": payload.get("meta"), "data": payload.get("data")}


@app.get("/api/logs")
def logs(_: str = Depends(require_auth)) -> dict[str, Any]:
    audit = STATE_DIR / "audit.log"
    audit_meta = file_meta(audit) if audit.exists() and not audit.is_symlink() else {"path": str(audit), "status": "missing"}
    return {"audit": audit_meta, "task_runs": task_log_items(), "service": {"name": "stock-web-ui.service", "source": "journalctl", "max_lines": LOG_LINE_MAX}}


@app.get("/api/logs/{source}")
def read_log(
    source: str,
    name: str | None = None,
    lines: int = Query(LOG_LINE_DEFAULT, ge=1, le=LOG_LINE_MAX),
    _: str = Depends(require_auth),
) -> dict[str, Any]:
    bounded = clamp_lines(lines)
    if source == "audit":
        path = validate_fixed_file(STATE_DIR / "audit.log", STATE_DIR)
        return {"source": source, "meta": file_meta(path), "lines": bounded, "text": tail_file_bounded(path, bounded)}
    if source == "task_run":
        if not name:
            raise HTTPException(status_code=400, detail="Task log name is required")
        path = safe_task_log_path(name)
        return {"source": source, "name": name, "meta": file_meta(path), "lines": bounded, "text": tail_file_bounded(path, bounded)}
    if source == "service":
        return {"source": source, "name": "stock-web-ui.service", "lines": bounded, **read_service_log(bounded)}
    raise HTTPException(status_code=404, detail="Log source is not allowed")


@app.post("/api/tasks/run")
def run_task(payload: TaskPayload, request: Request, user: str = Depends(require_auth)) -> dict[str, Any]:
    task = payload.task.strip()
    if task not in ALLOWED_TASKS:
        raise HTTPException(status_code=400, detail="Task is not allowed")
    try:
        runner = validate_fixed_file(TASK_RUNNER, BASE_DIR)
    except HTTPException as exc:
        raise HTTPException(status_code=503, detail="Task runner is not available") from exc
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    TASK_RUN_DIR.mkdir(parents=True, exist_ok=True)
    with TASK_LOCK.open("a+") as lock_file:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise HTTPException(status_code=409, detail="Another UI-triggered task is running") from exc
        log_path = TASK_RUN_DIR / f"{task}.{datetime.now().strftime('%Y%m%d_%H%M%S')}.{uuid.uuid4().hex}.log"
        started = time.monotonic()

        def finish(action: str, extra: dict[str, Any]) -> tuple[float, str]:
            dur = round(time.monotonic() - started, 3)
            return dur, append_audit(action, user, request, {"task": task, **extra, "duration_sec": dur, "log_path": str(log_path)})

        try:
            with log_path.open("w", encoding="utf-8") as log:
                proc = subprocess.run(
                    [str(runner), task, *ALLOWED_TASKS[task]],
                    cwd=str(BASE_DIR), text=True, stdout=log, stderr=subprocess.STDOUT, timeout=TASK_TIMEOUT_SEC, check=False,
                )
            duration, audit_status = finish("task.run", {"returncode": proc.returncode})
            return {"ok": proc.returncode == 0, "returncode": proc.returncode, "duration_sec": duration, "log_path": str(log_path), "audit_status": audit_status}
        except subprocess.TimeoutExpired as exc:
            duration, audit_status = finish("task.timeout", {"timeout_sec": TASK_TIMEOUT_SEC})
            raise HTTPException(status_code=504, detail={"ok": False, "status": "timeout", "timeout_sec": TASK_TIMEOUT_SEC, "duration_sec": duration, "log_path": str(log_path), "audit_status": audit_status}) from exc
        except OSError as exc:
            _, audit_status = finish("task.error", {"error": type(exc).__name__})
            raise HTTPException(status_code=500, detail={"ok": False, "status": "error", "error": type(exc).__name__, "audit_status": audit_status}) from exc


app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
