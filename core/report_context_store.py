import fcntl
import hashlib
import json
import os
import tempfile
from functools import lru_cache
from pathlib import Path

from core import report_pit
from core.evening_candidate_params import CODE_PATTERNS
from core.report_scope import stock_code, unique_json_object
from core.run_quality import DEFENSE_FIELDS, is_defensive
from core.trading_calendar import MARKET_TZ as SGT


BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
REPORT_CONTEXT_PATH = DATA_DIR / "report_strategy_context.json"
MAX_REPORT_AGE_DAYS = 10
_MAX_REPORT_LEAD_DAYS = 12
_REPORT_TYPES = ("watchlist", "evening_stock")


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


def _file_key(info):
    return info.st_dev, info.st_ino, info.st_mtime_ns, info.st_size


@lru_cache(maxsize=1)
def _read_snapshot(path, key):
    with path.open(encoding="utf-8") as stream:
        data = json.load(stream, object_pairs_hook=unique_json_object)
        opened = _file_key(os.fstat(stream.fileno()))
    if opened != key:
        # The file changed between the path stat and the read.
        raise OSError("report context changed during read")
    if not isinstance(data, dict) or not isinstance(data.get("latest"), dict) or not isinstance(data.get("history"), dict):
        raise ValueError("Invalid report context store")

    version = data.setdefault("schema_version", 1)
    if type(version) is not int or version != 1:
        raise ValueError("Unsupported report context store schema")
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


def _load_report_context():
    path = REPORT_CONTEXT_PATH
    for attempt in range(2):
        try:
            return _copy_snapshot(_read_snapshot(path, _file_key(path.stat())))
        except FileNotFoundError:
            return _empty_store()
        except OSError:
            if attempt:
                raise


def load_report_context():
    try:
        return _load_report_context()
    except (OSError, ValueError, RecursionError):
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
    code = stock_code(item.get("code"))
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

    scenarios = stock_ctx.get("scenarios")
    if not isinstance(scenarios, dict):
        return False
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


def _build_hash(report):
    hash_input = {key: report.get(key) for key in ("report_type", "trade_date", "status", "stocks", "global_context")}
    raw = json.dumps(hash_input, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _report_freshness_key(report_type, report, cutoff):
    if not isinstance(report, dict) or is_defensive(report):
        return None
    timestamp = report_pit.validate_pit(report.get("generated_at"), cutoff)
    if timestamp is None:
        return None
    raw_date = report.get("trade_date")
    day = timestamp.date() if raw_date in (None, "") else report_pit.parse_report_day(raw_date)
    if day is not None and (day - timestamp.date()).days <= _MAX_REPORT_LEAD_DAYS:
        return day, timestamp, report_type == "watchlist"
    return None


def get_report_context_for_stock(store, code, today=None):
    """Pick valid reports by trade date, generation time, and watchlist on ties.

    Generation must be visible at the query cutoff. A report can target an
    upcoming session across a holiday. Legacy labels use the generation day.
    """
    latest = store.get("latest") if isinstance(store, dict) else None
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

    now = report_pit.market_now()
    today = now.date() if today is None else report_pit.parse_report_day(today)
    if today is None:
        return result
    cutoff = report_pit.PITCutoff(now, today)

    selected_key = None
    for report_type in _REPORT_TYPES:
        report = latest.get(report_type)
        if not isinstance(report, dict) or report.get("status") != "valid":
            continue
        key = _report_freshness_key(report_type, report, cutoff)
        if key is None or not -_MAX_REPORT_LEAD_DAYS <= (today - key[0]).days <= MAX_REPORT_AGE_DAYS:
            continue
        stocks = report.get("stocks")
        stock = stocks.get(code) if isinstance(stocks, dict) else None
        if not isinstance(stock, dict) or not stock or stock.get("code", code) != code or is_defensive(stock):
            continue
        result[report_type] = stock
        if selected_key is None or key > selected_key:
            selected_key = key
            result["selected_type"] = report_type
            result["selected"] = stock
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
    *,
    run_quality=None,
    eval_eligible=None,
):
    if report_type not in _REPORT_TYPES:
        raise ValueError("unsupported report_type: %s" % report_type)

    trade_day = report_pit.parse_report_day(trade_date)
    if trade_date and trade_day is None:
        raise ValueError("Invalid report context trade date")

    results = tuple(results)
    if is_defensive({"run_quality": run_quality, "eval_eligible": eval_eligible}, *results):
        return {**DEFENSE_FIELDS, "path": str(REPORT_CONTEXT_PATH), "report_type": report_type, "status": "invalid",
                "upgraded_latest": False, "is_duplicate": False, "valid_stock_count": 0, "hash": ""}

    stocks = {}
    for item in results:
        payload = build_stock_context_item(item)
        if not payload:
            continue
        if payload["code"] in stocks:
            raise ValueError("Duplicate stock identity in report context")
        stocks[payload["code"]] = payload

    valid_codes = [code for code, stock in stocks.items() if _is_valid_stock_context(stock)]
    is_valid_report = bool(valid_codes) and bool(quality_passed)

    payload = {
        "report_type": report_type,
        "source_file": source_file,
        "report_name": report_name,
        "status": "valid" if is_valid_report else "invalid",
        "global_context": {
            "market_sentiment": market_sentiment,
            "source_concepts": source_concepts or [],
        },
        "stocks": {code: stocks[code] for code in valid_codes},
    }

    # Separate report tasks can write to the same store simultaneously.
    REPORT_CONTEXT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with REPORT_CONTEXT_PATH.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        cutoff = report_pit.PITCutoff(report_pit.market_now())
        payload["trade_date"] = (trade_day or cutoff.day).isoformat()
        payload["generated_at"] = cutoff.as_of.isoformat()
        payload["hash"] = _build_hash(payload)
        payload["report_id"] = f"{payload['trade_date']}_{report_type}_{payload['hash']}"
        return _record_report(payload, cutoff)


def _record_report(payload, cutoff):
    report_type = payload["report_type"]
    new_key = _report_freshness_key(report_type, payload, cutoff)
    if new_key is None:
        raise ValueError("Report context date exceeds its generation window")
    store = _load_report_context()
    latest = store["latest"].get(report_type)
    current_key = _report_freshness_key(report_type, latest, cutoff)
    keys = store.setdefault("report_keys", {})
    if not isinstance(keys, dict):
        raise ValueError("Invalid report context identity index")
    report_id = payload["report_id"]
    prior_id = None
    if current_key is not None:
        prior_day = current_key[0].isoformat()
        prior_hash = _build_hash({**latest, "report_type": report_type, "trade_date": prior_day})
        prior_id = f"{prior_day}_{report_type}_{prior_hash}"
    outcome = {
        "path": str(REPORT_CONTEXT_PATH),
        "status": payload["status"],
        "report_type": report_type,
        "upgraded_latest": False,
        "is_duplicate": report_id in keys or report_id == prior_id,
        "valid_stock_count": len(payload["stocks"]),
        "hash": payload["hash"],
    }

    if outcome["is_duplicate"]:
        return outcome
    if current_key is not None and new_key < current_key:
        return {**outcome, "reason": "older_than_latest"}

    keys[report_id] = True
    if prior_id is not None:
        keys[prior_id] = True
    store["updated_at"] = payload["generated_at"]
    history = store["history"][report_type]
    if not isinstance(history, list):
        history = store["history"][report_type] = []
    history.insert(0, {key: payload[key] for key in ("report_id", "generated_at", "status", "hash")})
    del history[20:]

    if payload["status"] == "valid":
        store["latest"][report_type] = payload
        outcome["upgraded_latest"] = True

    save_report_context(store)
    return outcome
