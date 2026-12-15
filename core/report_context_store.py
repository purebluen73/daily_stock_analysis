import fcntl
import hashlib
import json
import os
import tempfile
from datetime import date, datetime
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo

from core.evening_candidate_params import CODE_PATTERNS


SGT = ZoneInfo("Asia/Singapore")
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
REPORT_CONTEXT_PATH = DATA_DIR / "report_strategy_context.json"
MAX_REPORT_AGE_DAYS = 10
_MAX_REPORT_LEAD_DAYS = 12
_REPORT_TYPES = ("watchlist", "evening_stock")


def _now_str():
    return datetime.now(SGT).strftime("%Y-%m-%d %H:%M:%S")


def _today_str():
    return datetime.now(SGT).strftime("%Y-%m-%d")


def _empty_store():
    return {
        "schema_version": 1,
        "updated_at": "",
        "latest": {
            "evening_stock": None,
            "watchlist": None,
        },
        "history": {
            "evening_stock": [],
            "watchlist": [],
        },
    }


def _safe_attr(obj, key, default=None):
    """Handle both dict and object-style payloads."""
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _trim(text, limit=160):
    text = str(text or "").strip()
    return text if len(text) <= limit else text[:limit] + "..."


@lru_cache(maxsize=1)
def _read_snapshot(path, mtime_ns, size):
    with path.open(encoding="utf-8") as stream:
        data = json.load(stream)
        opened = os.fstat(stream.fileno())
    if (opened.st_mtime_ns, opened.st_size) != (mtime_ns, size):
        # The file changed between the path stat and the read.
        raise OSError("report context changed during read")
    if not isinstance(data, dict):
        return _empty_store()
    if not isinstance(data.get("latest"), dict) or not isinstance(data.get("history"), dict):
        return _empty_store()

    data.setdefault("schema_version", 1)
    data.setdefault("updated_at", "")
    data["latest"].pop("email", None)
    data["history"].pop("email", None)
    for report_type in _REPORT_TYPES:
        data["latest"].setdefault(report_type, None)
        data["history"].setdefault(report_type, [])
    return data


def _copy_snapshot(value):
    # JSON containers are mutable and their scalar values can be shared.
    if type(value) is dict:
        return {key: _copy_snapshot(item) for key, item in value.items()}
    if type(value) is list:
        return [_copy_snapshot(item) for item in value]
    return value


def load_report_context():
    path = REPORT_CONTEXT_PATH
    for _ in range(2):
        try:
            info = path.stat()
            return _copy_snapshot(_read_snapshot(path, info.st_mtime_ns, info.st_size))
        except FileNotFoundError:
            break
        except (OSError, ValueError, RecursionError):
            continue
    return _empty_store()


def save_report_context(payload):
    """Atomic write to prevent partial JSON corruption."""
    REPORT_CONTEXT_PATH.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(
        prefix="report_strategy_context.",
        suffix=".tmp",
        dir=str(REPORT_CONTEXT_PATH.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, REPORT_CONTEXT_PATH)
        _read_snapshot.cache_clear()
    except Exception:
        try:
            os.remove(tmp_path)
        except Exception:
            pass
        raise


def build_stock_context_item(item):
    if item.get("is_error"):
        return None

    w = item.get("wyckoff", {}) or {}
    q = item.get("quant")
    code = str(item.get("code", "")).strip()
    if not code:
        return None

    name = item.get("name", code)

    trend_status = _safe_attr(q, "trend_status", "")
    if hasattr(trend_status, "value"):
        trend_status = trend_status.value

    return {
        "code": code,
        "name": name,
        "source": str(item.get("source", "unknown")),
        "trade_style": w.get("trade_style", ""),
        "final_decision": w.get("final_decision", ""),
        "confidence": w.get("confidence", 0),
        "wyckoff_phase": w.get("wyckoff_phase", ""),
        "reason": _trim(w.get("reason", "")),
        "main_force_analysis": _trim(w.get("main_force_analysis", "")),
        "vpa_analysis": _trim(w.get("vpa_analysis", "")),
        "support_resistance_analysis": _trim(w.get("support_resistance_analysis", "")),
        "stop_loss_price": w.get("stop_loss_price"),
        "dynamic_thresholds": w.get("dynamic_thresholds", {}) or {},
        "scenarios": w.get("scenarios", {}) or {},
        "next_day_setup": w.get("next_day_setup") or item.get("next_day_setup") or {},
        "trend_status": trend_status,
        "volume_ratio_5d": _safe_attr(q, "volume_ratio_5d", None),
        "limit_up_count_6d": _safe_attr(q, "limit_up_count_6d", None),
        "is_shrink_drop": _safe_attr(q, "is_shrink_drop", None),
        "is_demon": _safe_attr(q, "is_demon", None),
    }


def _is_valid_stock_context(stock_ctx):
    if not isinstance(stock_ctx, dict):
        return False

    scenarios = stock_ctx.get("scenarios", {}) or {}
    required = [
        stock_ctx.get("final_decision"),
        stock_ctx.get("trade_style"),
        stock_ctx.get("reason"),
        stock_ctx.get("wyckoff_phase"),
        scenarios.get("primary"),
        scenarios.get("secondary"),
        scenarios.get("circuit_breaker"),
    ]
    return all(bool(str(x or "").strip()) for x in required)


def _build_hash(report_type, trade_date, valid_codes, stocks):
    hash_input = {
        "report_type": report_type,
        "trade_date": trade_date,
        "codes": sorted(valid_codes),
        "stocks": stocks,
    }
    raw = json.dumps(hash_input, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.md5(raw).hexdigest()[:8]


def _parse_report_date(value):
    value = value.strip()
    if len(value) == 8 and value.isdecimal():
        value = f"{value[:4]}-{value[4:6]}-{value[6:]}"
    return date.fromisoformat(value[:10])


def _report_freshness_key(report_type, report):
    if not isinstance(report, dict):
        return None
    generated_at = str(report.get("generated_at") or "")
    raw_date = str(report.get("trade_date") or "").strip()
    try:
        timestamp = datetime.fromisoformat(generated_at)
    except ValueError:
        if not raw_date:
            return None
        timestamp = datetime.min
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=SGT)
    try:
        report_date = _parse_report_date(raw_date) if raw_date else timestamp.astimezone(SGT).date()
    except (ValueError, OverflowError):
        return None
    return report_date, timestamp, report_type == "watchlist"


def get_report_context_for_stock(store, code, today=None):
    """Pick valid reports by trade date, generation time, and watchlist on ties.

    The market-date window covers ten days back and twelve days forward to
    allow a next-session report across holidays. Undated reports use their
    generation date.
    """
    latest = (store or {}).get("latest", {}) or {}
    result = {"selected_type": "", "selected": {}, "watchlist": {}, "evening_stock": {}}
    if not isinstance(latest, dict):
        return result

    query = str(code).strip()
    for pattern in CODE_PATTERNS:
        match = pattern.fullmatch(query)
        if match:
            code = match["code"]
            break
    else:
        return result

    if today is None:
        today = datetime.now(SGT).date()
    elif isinstance(today, str):
        today = _parse_report_date(today)

    selected_key = None
    for report_type in _REPORT_TYPES:
        report = latest.get(report_type)
        if not isinstance(report, dict) or report.get("status") != "valid":
            continue
        key = _report_freshness_key(report_type, report)
        if key is None or not -_MAX_REPORT_LEAD_DAYS <= (today - key[0]).days <= MAX_REPORT_AGE_DAYS:
            continue
        stocks = report.get("stocks")
        if not isinstance(stocks, dict) or not stocks.get(code):
            continue
        result[report_type] = stocks[code]
        if selected_key is None or key > selected_key:
            selected_key = key
            result["selected_type"] = report_type
            result["selected"] = stocks[code]
    return result


def write_report_context(
    results,
    report_type,
    source_file,
    market_sentiment,
    source_concepts,
    report_name="",
    trade_date="",
    quality_passed=True,
):
    if report_type not in _REPORT_TYPES:
        raise ValueError("unsupported report_type: %s" % report_type)

    trade_date = trade_date or _today_str()

    stocks = {}
    for item in results:
        payload = build_stock_context_item(item)
        if not payload:
            continue
        stocks[payload["code"]] = payload

    valid_codes = [code for code, stock in stocks.items() if _is_valid_stock_context(stock)]
    is_valid_report = bool(valid_codes) and bool(quality_passed)

    payload = {
        "report_id": "",
        "trade_date": trade_date,
        "report_type": report_type,
        "generated_at": _now_str(),
        "source_file": source_file,
        "report_name": report_name,
        "status": "valid" if is_valid_report else "invalid",
        "hash": "",
        "global_context": {
            "market_sentiment": market_sentiment,
            "source_concepts": source_concepts or [],
        },
        "stocks": {code: stocks[code] for code in valid_codes},
    }

    payload["hash"] = _build_hash(report_type, trade_date, valid_codes, payload["stocks"])
    payload["report_id"] = (
        "%s_%s_%s_%s"
        % (
            trade_date,
            report_type,
            datetime.now(SGT).strftime("%H%M%S"),
            payload["hash"],
        )
    )

    # Separate report tasks can write to the same store simultaneously.
    REPORT_CONTEXT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with REPORT_CONTEXT_PATH.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _record_report(payload)


def _record_report(payload):
    report_type = payload["report_type"]
    new_key = _report_freshness_key(report_type, payload)
    if new_key is None:
        payload["status"] = "invalid"
    store = load_report_context()
    latest = store["latest"].get(report_type)
    current_key = _report_freshness_key(report_type, latest)
    outcome = {
        "path": str(REPORT_CONTEXT_PATH),
        "status": payload["status"],
        "report_type": report_type,
        "upgraded_latest": False,
        "is_duplicate": isinstance(latest, dict) and latest.get("hash") == payload["hash"],
        "valid_stock_count": len(payload["stocks"]),
        "hash": payload["hash"],
    }

    if current_key is not None and new_key is not None and new_key < current_key:
        return {**outcome, "reason": "older_than_latest"}

    store["updated_at"] = _now_str()
    history = store["history"][report_type]
    if not isinstance(history, list):
        history = store["history"][report_type] = []
    history.insert(0, {key: payload[key] for key in ("report_id", "generated_at", "status", "hash")})
    del history[20:]

    if payload["status"] == "valid" and not outcome["is_duplicate"]:
        store["latest"][report_type] = payload
        outcome["upgraded_latest"] = True

    save_report_context(store)
    return outcome
