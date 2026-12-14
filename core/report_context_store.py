import hashlib
import json
import os
import tempfile
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo


SGT = ZoneInfo("Asia/Singapore")
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
REPORT_CONTEXT_PATH = DATA_DIR / "report_strategy_context.json"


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


def load_report_context():
    try:
        with open(REPORT_CONTEXT_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
            if not isinstance(data, dict):
                return _empty_store()
            if not isinstance(data.get("latest"), dict):
                return _empty_store()
            if not isinstance(data.get("history"), dict):
                return _empty_store()

            data.setdefault("schema_version", 1)
            data.setdefault("updated_at", "")
            data["latest"].pop("email", None)
            data["history"].pop("email", None)
            data["latest"].setdefault("evening_stock", None)
            data["latest"].setdefault("watchlist", None)
            data["history"].setdefault("evening_stock", [])
            data["history"].setdefault("watchlist", [])
            return data
    except Exception:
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


def _report_freshness_key(report_type, report):
    """Sort report contexts by freshness, with same-time watchlist taking precedence."""
    if not isinstance(report, dict):
        return ("", "", 0)
    trade_date = str(report.get("trade_date") or "")
    generated_at = str(report.get("generated_at") or "")
    type_priority = 1 if report_type == "watchlist" else 0
    return (trade_date, generated_at, type_priority)


MAX_REPORT_AGE_DAYS = 10


def _report_is_fresh(report, today, max_age_days=MAX_REPORT_AGE_DAYS):
    """A report may only pose as 'last night's report' while it is recent.

    Without this guard a months-old watchlist report (e.g. trade_date
    2026-05-24 still selected in Dec 2026) feeds stale price anchors to
    intraday decisions and self-reflection. Ten calendar days covers
    weekends and long holidays while rejecting genuinely stale reports.
    Reports with no parseable date are treated as stale.
    """
    raw = str(report.get("trade_date") or report.get("generated_at") or "")[:10]
    try:
        report_date = datetime.strptime(raw, "%Y-%m-%d").date()
    except ValueError:
        return False
    age_days = (today - report_date).days
    return -1 <= age_days <= max_age_days


def get_report_context_for_stock(store, code, today=None):
    latest = (store or {}).get("latest", {}) or {}
    code = str(code).strip()
    if today is None:
        today = datetime.now(SGT).date()
    elif isinstance(today, str):
        today = datetime.strptime(today, "%Y-%m-%d").date()

    watchlist_report = latest.get("watchlist") or {}
    evening_report = latest.get("evening_stock") or {}
    watchlist_ctx = (watchlist_report.get("stocks") or {}).get(code)
    evening_ctx = (evening_report.get("stocks") or {}).get(code)
    if watchlist_ctx and not _report_is_fresh(watchlist_report, today):
        watchlist_ctx = None
    if evening_ctx and not _report_is_fresh(evening_report, today):
        evening_ctx = None

    candidates = []
    if evening_ctx:
        candidates.append(("evening_stock", evening_report, evening_ctx))
    if watchlist_ctx:
        candidates.append(("watchlist", watchlist_report, watchlist_ctx))

    selected_type = ""
    selected = {}
    if candidates:
        selected_type, _report, selected = max(
            candidates,
            key=lambda item: _report_freshness_key(item[0], item[1]),
        )

    return {
        "selected_type": selected_type,
        "selected": selected,
        "watchlist": watchlist_ctx or {},
        "evening_stock": evening_ctx or {},
    }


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
    if report_type not in ("evening_stock", "watchlist"):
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

    store = load_report_context()
    store["updated_at"] = _now_str()

    current_latest = (store.get("latest", {}) or {}).get(report_type)
    is_duplicate = bool(current_latest) and current_latest.get("hash") == payload["hash"]

    # Guard: prevent older context from overwriting newer latest.
    # NOTE: This relies on generated_at format "%Y-%m-%d %H:%M:%S" so lexicographic compare equals time compare.
    if current_latest:
        latest_ts = str(current_latest.get("generated_at", ""))
        new_ts = str(payload.get("generated_at", ""))
        if latest_ts and new_ts and new_ts < latest_ts:
            return {
                "path": str(REPORT_CONTEXT_PATH),
                "status": payload["status"],
                "report_type": report_type,
                "upgraded_latest": False,
                "is_duplicate": is_duplicate,
                "valid_stock_count": len(valid_codes),
                "hash": payload["hash"],
                "reason": "older_than_latest",
            }

    history_entry = {
        "report_id": payload["report_id"],
        "generated_at": payload["generated_at"],
        "status": payload["status"],
        "hash": payload["hash"],
    }
    history = (store.get("history", {}) or {}).setdefault(report_type, [])
    history.insert(0, history_entry)
    del history[20:]

    if is_valid_report and not is_duplicate:
        store.setdefault("latest", {})
        store["latest"][report_type] = payload

    save_report_context(store)

    return {
        "path": str(REPORT_CONTEXT_PATH),
        "status": payload["status"],
        "report_type": report_type,
        "upgraded_latest": bool(is_valid_report and not is_duplicate),
        "is_duplicate": is_duplicate,
        "valid_stock_count": len(valid_codes),
        "hash": payload["hash"],
    }
