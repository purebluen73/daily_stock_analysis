import fcntl
import json
import logging
import math
import os
import tempfile
from contextlib import contextmanager
from datetime import date, datetime, time
from functools import lru_cache
from pathlib import Path

from core.trading_calendar import MARKET_TZ, CalendarYearUnsupported, is_cn_trading_day, prev_cn_trading_days

logger = logging.getLogger(__name__)
ABSOLUTE_MAX_POSITIONS = 10
_NAV_MAX_AGE_SEC = 300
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


def market_now():
    return datetime.now(MARKET_TZ)


def market_date():
    return market_now().date()


def parse_market_date(value):
    if not isinstance(value, str):
        return None
    try:
        day = date.fromisoformat(value)
    except ValueError:
        return None
    return day if day.isoformat() == value else None


def _sample_time(sample):
    try:
        stamp = datetime.fromisoformat(sample.get("timestamp", ""))
    except (ValueError, TypeError):
        return None
    return stamp.astimezone(MARKET_TZ) if stamp.tzinfo is not None else None


def nav_sample_is_fresh(sample, account_id, now):
    today = now.date()
    if (not is_cn_trading_day(today) or not isinstance(sample, dict)
            or not account_id or sample.get("account_id") != account_id
            or sample.get("date") != today.isoformat() or sample.get("dry_run")):
        return False
    stamp = _sample_time(sample)
    return (stamp is not None and stamp.date() == today
            and 0 <= (now - stamp).total_seconds() < _NAV_MAX_AGE_SEC)


def previous_close_nav_sample(history, today, account_id):
    try:
        trading_day = prev_cn_trading_days(today, 1)[0]
    except CalendarYearUnsupported:
        return None
    for record in reversed(history):
        if (not isinstance(record, dict) or record.get("date") != trading_day.isoformat()
                or record.get("account_id") != account_id or record.get("dry_run")):
            continue
        stamp = _sample_time(record)
        close = datetime.combine(trading_day, time(15), MARKET_TZ)
        if stamp is not None and stamp.date() == trading_day and stamp >= close:
            return record
    return None


def daily_nav_return(nav, prev_nav):
    nav = finite_number(nav, text=True)
    prev_nav = finite_number(prev_nav, text=True)
    if nav is not None and nav > 0 and prev_nav is not None and prev_nav > 0:
        return finite_number((nav - prev_nav) / prev_nav * 100.0)
    return None


def evaluate_daily_loss_guard(cfg, nav_state, dry_run, *, today):
    limit = risk_limit(cfg, "RISK_MAX_DAILY_LOSS_PCT")
    if limit is None:
        return True
    if not isinstance(nav_state, dict) or nav_state.get("dry_run") and not dry_run:
        return not dry_run

    status = nav_state.get("status")
    if not dry_run:
        account = str(cfg.get("MQ_ACCOUNT_ID") or "").strip()
        if status != "ok" or not nav_sample_is_fresh(nav_state, account, market_now()):
            return True
    failures = finite_number(nav_state.get("consecutive_failures", 0))
    if status == "fail" and (failures is None or failures >= 3):
        return True
    if nav_state.get("date") != today.isoformat():
        return not dry_run

    previous = nav_state.get("prev_nav")
    if not dry_run:
        current_flow = finite_number(nav_state.get("cum_inout"), text=True)
        previous_flow = finite_number(nav_state.get("prev_cum_inout"), text=True)
        if current_flow is None or previous_flow is None or current_flow != previous_flow:
            return True
        daily_return = daily_nav_return(nav_state.get("nav"), previous)
        return (daily_return is None or -daily_return >= limit
                or math.isclose(-daily_return, limit, rel_tol=1e-12))

    daily_return = finite_number(nav_state.get("daily_return_pct"), text=True)
    explicit_loss = finite_number(nav_state.get("daily_loss_pct"), text=True)
    calculated = daily_nav_return(nav_state.get("nav"), previous)
    losses = [loss for loss in (explicit_loss,
                               -daily_return if daily_return is not None else None,
                               -calculated if calculated is not None else None) if loss is not None]
    return any(loss >= limit or math.isclose(loss, limit, rel_tol=1e-12) for loss in losses)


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
    return evaluate_daily_loss_guard(cfg, nav_state, dry_run, today=today)


@contextmanager
def lock_risk_snapshot(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def sample_nav(bridge, data, account_id) -> bool:
    started = market_now()
    if not account_id or not is_cn_trading_day(started.date()):
        return False
    state_path = data.parent / ".nav_state.json"
    history_path = data / "mq_nav_history.json"
    try:
        with lock_risk_snapshot(state_path):
            return _write_nav_sample(bridge, account_id, state_path, history_path, started)
    except (OSError, ValueError, TypeError) as error:
        logger.error("[MQ NAV] NAV update failed: %s", type(error).__name__)
        return False


def _write_nav_sample(bridge, account_id, state_path, history_path, started):
    today = started.date()
    state = read_risk_json(state_path)
    state = state if isinstance(state, dict) and state.get("account_id") == account_id else {}
    try:
        sample = bridge.get_nav_sample() if not getattr(bridge, "_live_unavailable", False) else None
    except Exception:
        sample = None
    sampled_at = market_now()
    nav = finite_number(sample.get("nav"), text=True) if isinstance(sample, dict) else None
    if (nav is None or nav <= 0 or sampled_at.date() != today
            or not 0 <= (sampled_at - started).total_seconds() < _NAV_MAX_AGE_SEC):
        count = state.get("consecutive_failures")
        failures = count + 1 if state.get("status") == "fail" and type(count) is int and count >= 0 else 1
        write_json_snapshot(state_path, {
            "account_id": account_id, "status": "fail", "date": today.isoformat(),
            "consecutive_failures": failures, "timestamp": sampled_at.isoformat(sep=" ", timespec="seconds"),
        })
        logger.log(logging.WARNING if failures >= 3 else logging.INFO,
                   "[MQ NAV] NAV unavailable (%d consecutive failures)", failures)
        return False

    cum_inout = finite_number(sample.get("cum_inout"), text=True)
    history = read_risk_json(history_path)
    if history is None and not history_path.exists():
        history = []
    if not isinstance(history, list):
        write_json_snapshot(state_path, {
            "account_id": account_id, "status": "fail", "date": today.isoformat(),
            "consecutive_failures": 1, "timestamp": sampled_at.isoformat(sep=" ", timespec="seconds"),
        })
        logger.error("[MQ NAV] NAV history unreadable")
        return False
    prior = previous_close_nav_sample(history, today, account_id)
    prev_nav = prior.get("nav") if prior else None
    prev_flow = finite_number(prior.get("cum_inout"), text=True) if prior else None
    sampled = {
        "account_id": account_id, "date": today.isoformat(), "nav": nav,
        "cum_inout": cum_inout, "timestamp": started.isoformat(sep=" ", timespec="seconds"),
    }
    write_json_snapshot(history_path, [*history, sampled])
    write_json_snapshot(state_path, sampled | {
        "status": "ok", "prev_nav": prev_nav, "prev_cum_inout": prev_flow,
        "daily_return_pct": daily_nav_return(nav, prev_nav) if cum_inout is not None and cum_inout == prev_flow else None,
        "consecutive_failures": 0,
    })
    logger.info("[MQ NAV] NAV sampled")
    return True


def write_json_snapshot(path: Path, payload, *, durable=False):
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
            if durable:
                stream.flush()
                os.fsync(stream.fileno())
        os.replace(temporary, path)
        if durable:
            descriptor = os.open(parent, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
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
