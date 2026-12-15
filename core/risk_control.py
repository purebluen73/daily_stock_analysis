import json
import math
import os
import tempfile
from datetime import date, datetime
from functools import lru_cache
from pathlib import Path

from core.trading_calendar import MARKET_TZ, CalendarYearUnsupported, prev_cn_trading_days

ABSOLUTE_MAX_POSITIONS = 10
RISK_LIMITS = {
    "RISK_MAX_POSITION_PCT": (20.0, 100.0, True),
    "RISK_MAX_DAILY_LOSS_PCT": (3.0, 100.0, False),
    "MQ_SINGLE_POSITION_CAP": (0.20, 0.30, True),
    "MQ_STOP_LOSS_PCT": (0.05, 1.0, False),
    "MQ_TAKE_PROFIT_PCT": (0.15, 5.0, True),
}
TRUE_SWITCHES = frozenset({"on", "true", "1", "yes"})
FALSE_SWITCHES = frozenset({"off", "false", "0", "no"})


def finite_number(value, *, text=False):
    if isinstance(value, bool) or not isinstance(value, (int, float, str) if text else (int, float)):
        return None
    try:
        number = float(value)
    except (ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def configured_flag(cfg, key, default):
    value = str(cfg.get(key, "")).strip().lower()
    if value in TRUE_SWITCHES:
        return True
    if value in FALSE_SWITCHES:
        return False
    return default


def configured_position_count(cfg):
    try:
        count = int(str(cfg.get("MQ_MAX_POSITIONS", 8)))
    except ValueError:
        count = 8
    return min(ABSOLUTE_MAX_POSITIONS, max(1, count))


def risk_limit(cfg, key):
    default, upper, inclusive = RISK_LIMITS[key]
    value = finite_number(cfg.get(key, default), text=True)
    if value is not None and value > 0 and (value < upper or inclusive and value == upper):
        return value
    return None


def effective_single_position_cap(cfg):
    return min(risk_limit(cfg, "MQ_SINGLE_POSITION_CAP") or 0.0,
               (risk_limit(cfg, "RISK_MAX_POSITION_PCT") or 0.0) / 100.0, 0.30)


def is_black_swan_active(cfg, *, dry_run=False):
    return configured_flag(cfg, "RISK_BLACK_SWAN_SWITCH",
                           "RISK_BLACK_SWAN_SWITCH" in cfg and not dry_run)


def market_date():
    return datetime.now(MARKET_TZ).date()


def parse_market_date(value):
    if not isinstance(value, str):
        return None
    try:
        day = date.fromisoformat(value)
    except ValueError:
        return None
    return day if day.isoformat() == value else None


def previous_close_nav(history, today):
    try:
        day = prev_cn_trading_days(today, 1)[0].isoformat()
    except CalendarYearUnsupported:
        return None
    for record in reversed(history):
        if isinstance(record, dict) and record.get("date") == day and not record.get("dry_run"):
            return finite_number(record.get("nav"), text=True)
    return None


def daily_nav_return(nav, prev_nav):
    nav = finite_number(nav, text=True)
    prev_nav = finite_number(prev_nav, text=True)
    if nav is not None and nav > 0 and prev_nav is not None and prev_nav > 0:
        return finite_number((nav - prev_nav) / prev_nav * 100.0)
    return None


def evaluate_daily_loss_guard(cfg, nav_state, nav_history, dry_run, *, today):
    limit = risk_limit(cfg, "RISK_MAX_DAILY_LOSS_PCT")
    if limit is None:
        return True
    if not isinstance(nav_state, dict) or nav_state.get("dry_run") and not dry_run:
        return not dry_run

    status = nav_state.get("status")
    failures = finite_number(nav_state.get("consecutive_failures", 0))
    if status == "fail" and (failures is None or failures >= 3):
        return True
    if nav_state.get("date") != today.isoformat():
        return not dry_run

    previous = nav_state.get("prev_nav")
    if previous is None and isinstance(nav_history, list):
        previous = previous_close_nav(nav_history, today)
    daily_return = finite_number(nav_state.get("daily_return_pct"), text=True)
    explicit_loss = finite_number(nav_state.get("daily_loss_pct"), text=True)
    calculated = daily_nav_return(nav_state.get("nav"), previous)
    losses = [loss for loss in (explicit_loss,
                               -daily_return if daily_return is not None else None,
                               -calculated if calculated is not None else None) if loss is not None]
    if any(loss >= limit or math.isclose(loss, limit, rel_tol=1e-12) for loss in losses):
        return True
    return not dry_run and (status not in ("ok", "fail") or not losses)


def _unique_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value
    return result


@lru_cache(maxsize=16)
def _read_risk_json(path, mtime_ns, size):
    try:
        return json.loads(path.read_bytes(), object_pairs_hook=_unique_json_object)
    except (OSError, ValueError, RecursionError):
        return None


def read_risk_json(path):
    try:
        stat = path.stat()
    except OSError:
        return None
    return _read_risk_json(path, stat.st_mtime_ns, stat.st_size)


def daily_loss_blocked(cfg, data_dir, dry_run, *, today, nav_state=...):
    if nav_state is ...:
        nav_state = read_risk_json(data_dir.parent / ".nav_state.json")
    history = None
    if (isinstance(nav_state, dict) and nav_state.get("date") == today.isoformat()
            and nav_state.get("prev_nav") is None and nav_state.get("nav") is not None):
        history = read_risk_json(data_dir / "mq_nav_history.json")
    return evaluate_daily_loss_guard(cfg, nav_state, history, dry_run, today=today)


def write_json_snapshot(path: Path, payload):
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    parent = path.parent
    try:
        fd, temporary = tempfile.mkstemp(dir=parent, suffix=".tmp")
    except FileNotFoundError:
        parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(dir=parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


def apply_risk_policy(wyckoff: dict, quant_data: dict, cfg: dict) -> dict:
    out = dict(wyckoff)
    decision = str(out.get("final_decision", "WAIT")).upper()
    if is_black_swan_active(cfg):
        if decision in {"BUY", "HOLD"}:
            out["final_decision"] = "WAIT"
            out["reason"] = f"[RISK] black swan switch on | {out.get('reason', '')}"
            out["trade_style"] = "🛑风险熔断"
    elif str(cfg.get("RISK_MODE", "normal")).strip().lower() == "conservative":
        if not quant_data.get("is_demon", False) and decision == "BUY":
            out["final_decision"] = "WAIT"
            out["reason"] = f"[RISK] conservative mode non-demon downgrade | {out.get('reason', '')}"
            out["trade_style"] = "🛡️保守模式"
    return out
