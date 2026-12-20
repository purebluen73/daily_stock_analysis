#!/usr/bin/env python3
from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import hashlib
import json
import logging
import math
import os
import re
import tempfile
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.utils import parsedate_to_datetime
from functools import lru_cache
from heapq import nlargest
from itertools import pairwise
from pathlib import Path
from typing import Any

import httpx

from core.config_loader import load_runtime_config
from core.herd_signal_loader import _SIGNAL_VALUES, _normalize_signal, _supported_schema, cn_trading_days_between
from core.ledger_pit import (
    HERD_FINAL_WINDOW_END, HERD_QUOTE_CLOCK_FIELDS, HERD_QUOTE_DAY_FIELDS, HERD_QUOTE_OBSERVATION_FIELDS,
    HERD_USABLE_QUOTE, QUOTE_STALE_BLOCKED, TENCENT_DIRECTED_SOURCE, TENCENT_GENERATED_SOURCE, MarketTimestamp,
    PITCutoff, closing_quote_bounds, herd_quote_status, herd_row_quote, loads_pit_json, read_pit_json,
    rolling_final_visible,
)
from core.price_limit import DEFAULT_LIMIT_TOLERANCE_PCT, price_pattern
from core.risk_control import _unique_json_object, finite_number
from core.run_quality import DEFENSE_FIELDS, DEGRADED_DEFENSE, is_defensive
from core.stock_symbol import exchange_prefix, is_a_share
from core.trading_calendar import CalendarYearUnsupported, MARKET_TZ, is_cn_trading_day, is_supported_year, prev_cn_trading_days

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
SIGNAL_PATH = DATA_DIR / "quant_herd_signal.json"
STATE_PATH = DATA_DIR / "quant_herd_state.json"
LOCK_PATH = DATA_DIR / ".quant_herd.lock"
HS300_CACHE_PATH = DATA_DIR / "quant_herd" / "hs300_cache.json"
MEMORY_PATH = DATA_DIR / "stock_memory.json"

EASTMONEY_HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Referer": "https://quote.eastmoney.com/center/gridlist.html",
    "Accept": "application/json, text/plain, */*",
}
EASTMONEY_URL_PUSH2_DELAY = "https://push2delay.eastmoney.com/api/qt/clist/get"
EASTMONEY_URL_PUSH2 = "https://push2.eastmoney.com/api/qt/clist/get"
SINA_HQNODE_URL = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData"
TENCENT_QT_URL = "https://qt.gtimg.cn/q="
EASTMONEY_FIELDS = "f12,f14,f13,f2,f3,f8,f21,f6,f10,f124"
EASTMONEY_HTTP_TIMEOUT = httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0)
TENCENT_BATCH_SIZE = 120
TENCENT_HTTP_TIMEOUT = httpx.Timeout(connect=5.0, read=15.0, write=5.0, pool=5.0)
FEISHU_API_BASE = "https://open.feishu.cn/open-apis"
FEISHU_HTTP_TIMEOUT = httpx.Timeout(connect=2.0, read=5.0, write=5.0, pool=2.0)
FEISHU_MAX_ATTEMPTS = 1
TENCENT_SYMBOL_RANGES = (
    ("sh", 600000, 609999),
    ("sh", 688000, 689999),
    ("sz", 0, 3999),
    ("sz", 300000, 309999),
)

SCORE_THRESHOLD = 50
UNIQUENESS_RATIO = 1.3
CHAOS_MIN_COUNT = 3
SWITCH_SCORE_ADVANTAGE = 10
SWITCH_TURNOVER_RATIO = 1.20
SCORE_TIE_GAP = 5
TIE_TURNOVER_RATIO = 1.10
EXTREME_TURNOVER_RATIO = 1.50
WEAK_PRICE_PATTERNS = {"大跌", "放量大跌", "跌停"}
CORE_MEMORY_WINDOW_DAYS = 15
CORE_WATCH_MIN_AMOUNT_RATIO = 0.85
CORE_WATCH_MIN_SCORE = 40
SCHEMA_VERSION = 3
_TENCENT_FIELD_TURNOVER_WAN = 37
_TENCENT_FIELD_FLOAT_CAP_YI = 44
_QUOTE_FIELDS = ("code", "name", "symbol", "latest_price", "change_pct", "turnover_rate",
                 "float_cap", "turnover_amount", "volume_ratio", "price_pattern", "market")
_TENCENT_FIELD_SOURCES = dict.fromkeys(_QUOTE_FIELDS, "tencent_qt") | {"price_pattern": "derived"}
_QUOTE_PRECISION = {"latest_price": 3, "turnover_amount": 2, "turnover_rate": 2, "float_cap": 2,
                    "volume_ratio": 2, "change_pct": 2}
_MARKET_OPEN = dt.time(9, 15)
_LUNCH_START = dt.time(11, 30)
_LUNCH_END = dt.time(13)
_MARKET_CLOSE = dt.time(15)
_MIN_LIMIT_TRIGGER = 5.0 - DEFAULT_LIMIT_TOLERANCE_PCT

log = logging.getLogger("quant_herd_daily")


def _safe_error_text(exc: Exception, limit: int = 200) -> str:
    txt = str(exc).strip() or exc.__class__.__name__
    txt = " ".join(txt.split())
    return txt[:limit]


def to_float(v: Any) -> float:
    if isinstance(v, bool):
        return 0.0
    try:
        number = float(v)
    except (TypeError, ValueError, OverflowError):
        if not isinstance(v, str):
            return 0.0
        try:
            number = float(v.replace(",", "").replace("%", ""))
        except ValueError:
            return 0.0
    return number if math.isfinite(number) else 0.0


def _parse_quote_datetime(value: Any, snapshot_dt: dt.datetime) -> tuple[dt.datetime | None, str]:
    stamp = PITCutoff(snapshot_dt).check(value)
    return (stamp.instant, "parsed") if stamp is not None else (None, "unparseable")


def _quote_snapshot(
    rows: list[dict[str, Any]], snapshot_dt: dt.datetime,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    cutoff = PITCutoff(snapshot_dt)
    best = None
    observation = {}
    valid_rows = same_day_rows = 0
    captured_invalid = targeted_blocked = False
    usable = []
    exclusions, missing_metrics = Counter(), Counter()
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        quote = herd_row_quote(row, cutoff)
        if quote.stamp is not None and quote.stamp <= cutoff.instant and is_cn_trading_day(quote.stamp.date()):
            valid_rows += 1
            same_day_rows += quote.stamp.date() == cutoff.day
        if quote.status not in HERD_USABLE_QUOTE:
            if "quote_observed_at" in row:
                captured_invalid = True
                targeted_blocked |= row.get("quote_source") != TENCENT_GENERATED_SOURCE
            exclusions["missing_clock" if quote.status == "UNKNOWN" else "invalid_or_stale_clock"] += 1
            continue
        stock = _materialize_quote(row, quote.stamp, cutoff)
        missing_metrics.update(field for field in _QUOTE_PRECISION if stock[field] is None)
        usable.append(stock)
        if best is None or quote.stamp > best.stamp:
            best = quote
            observation = {key: row[key] for key in HERD_QUOTE_OBSERVATION_FIELDS if key in row}

    fresh = best.status if best else "STALE" if exclusions["invalid_or_stale_clock"] else "UNKNOWN"
    note = {"OK": "quote_time_ok", "WARN": "quote_time_ok", "STALE": "quote_time_invalid_or_stale",
            "UNKNOWN": "quote_time_unavailable"}[fresh]
    if same_day_rows * 5 < valid_rows * 4:
        fresh, note = "STALE", "low_same_day_quote_coverage"
    quote_blocked = targeted_blocked or (captured_invalid and not usable)
    if quote_blocked:
        fresh, note = "STALE", QUOTE_STALE_BLOCKED
    lag_seconds = None
    if best:
        lag = cutoff.instant.instant - best.stamp.instant
        lag_seconds = lag.days * 86400 + lag.seconds
        if lag.microseconds == 0 and cutoff.instant.extra_nanoseconds < best.stamp.extra_nanoseconds:
            lag_seconds -= 1
    return {
        "snapshot_time": cutoff.instant.local_text(),
        "quote_time": best.stamp.local_text() if best else None,
        "quote_lag_sec": lag_seconds,
        "freshness_status": fresh,
        "freshness_note": note,
        "quote_time_field": best.field if best else None,
        "quote_time_same_day_rows": same_day_rows,
        "quote_time_valid_rows": valid_rows,
        "quote_exclusions": dict(exclusions),
        "missing_quote_fields": dict(missing_metrics),
        **observation,
        **({"quote_status": QUOTE_STALE_BLOCKED} if quote_blocked else {}),
    }, usable


def extract_quote_time(rows: list[dict[str, Any]], snapshot_dt: dt.datetime) -> tuple[dt.datetime | None, str | None, str]:
    summary, _ = _quote_snapshot(rows, snapshot_dt)
    stamp = PITCutoff(snapshot_dt).check(summary["quote_time"])
    return stamp.instant if stamp else None, summary["quote_time_field"], summary["freshness_note"]


def classify_lag(lag: float | None) -> str:
    if lag is None or lag < 0:
        return "UNKNOWN"
    if lag <= 120:
        return "OK"
    if lag <= 300:
        return "WARN"
    return "STALE"


def build_freshness_metadata(source_name: str, rows: list[dict[str, Any]], snapshot_dt: dt.datetime) -> dict[str, Any]:
    summary, _ = _quote_snapshot(rows, snapshot_dt)
    return dict(summary, source=source_name or "snapshot_fallback")


def _attach_freshness_to_attempts(attempts: list[dict[str, Any]], source_name: str, freshness: dict[str, Any]) -> list[dict[str, Any]]:
    for attempt in attempts:
        if attempt.get("source") == source_name and attempt.get("quality_gate_passed"):
            for field in HERD_QUOTE_OBSERVATION_FIELDS:
                attempt.pop(field, None)
            attempt.update({field: freshness[field] for field in (
                "snapshot_time", "quote_time", "quote_lag_sec", "freshness_status", "quote_time_field", "freshness_note",
                *HERD_QUOTE_OBSERVATION_FIELDS,
            ) if field in freshness})
    return attempts


def _snapshot_label(snapshot_type: str) -> str:
    return "尾盘快照，不是收盘确认" if snapshot_type == "preview" else "收盘确认"


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    _atomic_write_text(path, json.dumps(data, ensure_ascii=False, indent=2))


def _safe_read_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_object)
    except Exception:
        return default


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=str(path.parent), suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, str(path))
        _sync_parent(path)
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def _sync_parent(path: Path) -> None:
    dir_fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def _next_available_path(path: Path) -> Path:
    if not path.exists():
        return path
    stem = path.stem
    suffix = path.suffix
    for i in range(1, 1000):
        candidate = path.with_name(f"{stem}_{i}{suffix}")
        if not candidate.exists():
            return candidate
    return path.with_name(f"{stem}_{uuid.uuid4().hex[:8]}{suffix}")


def _exclusive_write_json(path: Path, data: dict[str, Any]) -> Path:
    return _exclusive_write_text(path, json.dumps(data, ensure_ascii=False, indent=2))


def _exclusive_write_text(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    final_path = _next_available_path(path)
    fd = os.open(str(final_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        _sync_parent(final_path)
    except Exception:
        final_path.unlink(missing_ok=True)
        raise
    return final_path


_SNAPSHOT_CLOCK_FIELDS = ("snapshot_time", "generated_at", "_stale_at")
_HERD_CLOCK_FIELDS = (*HERD_QUOTE_CLOCK_FIELDS, "quote_observed_at", "quote_response_at", "snapshot_time", "generated_at", "_stale_at",
                      "updated_at", "last_seen_at")
_ARCHIVE_NAME = re.compile(r"(?P<clock>[0-9]{6})_[A-Za-z0-9][A-Za-z0-9_.-]*[.]json")


def _snapshot_clocks(raw: dict, cutoff: PITCutoff, day: dt.date | None,
                     *, allow_unanchored_quote: bool = False) -> dict[str, MarketTimestamp] | None:
    clocks = {}
    for field in _SNAPSHOT_CLOCK_FIELDS:
        if field not in raw:
            continue
        stamp = cutoff.check(raw[field], day=day)
        if stamp is None:
            return None
        clocks[field] = stamp
    snapshot = clocks.get("snapshot_time", clocks.get("generated_at"))
    quote = herd_row_quote(raw, snapshot)
    if snapshot is None and quote.stamp is not None and allow_unanchored_quote:
        if cutoff.check(quote.stamp, day=day) is None:
            return None
        quote = quote._replace(status=herd_quote_status(quote.stamp, quote.stamp))
    if any(earlier > later for earlier, later in pairwise(clocks.values())) or quote.status == "STALE":
        return None
    if quote.stamp is not None:
        clocks["quote_time"] = quote.stamp
    return clocks


def _authoritative_snapshot(raw: object) -> bool:
    if not isinstance(raw, dict) or not _supported_schema(raw.get("schema_version", 1)) or is_defensive(raw):
        return False
    signal = raw.get("signal", "WAIT")
    profile = raw.get("snapshot_type", "final")
    freshness = raw.get("freshness_status", "OK")
    quality = raw.get("data_quality", {"quality_gate_passed": True})
    return (
        isinstance(signal, str) and signal.strip().upper() in _SIGNAL_VALUES
        and isinstance(profile, str) and profile.strip().lower() == "final"
        and isinstance(freshness, str) and freshness.strip().upper() in {"OK", "WARN"}
        and all(raw.get(key, False) is False for key in ("_stale", "stale"))
        and not any(key in raw for key in ("_stale_at", "_stale_reason"))
        and isinstance(quality, dict) and quality.get("quality_gate_passed") is True
    )


def _legacy_archive(raw: dict) -> bool:
    return raw.get("schema_version", 1) < SCHEMA_VERSION and "holding_quotes" not in raw


def _snapshot_pit(raw: dict, cutoff: PITCutoff, *, day: dt.date | None = None,
                  archive_name: str | None = None) -> tuple[dt.date | None, dict[str, MarketTimestamp], PITCutoff] | None:
    for field in ("date", "trading_day", "expected_trading_day"):
        if field not in raw:
            continue
        label = cutoff.check(raw[field], day=day, date_label=True)
        if label is None:
            return None
        day = label
    legacy = _legacy_archive(raw)
    clocks = _snapshot_clocks(raw, cutoff, day, allow_unanchored_quote=legacy)
    if clocks is None:
        return None
    if day is None:
        clock_days = {stamp.date() for stamp in clocks.values()}
        if len(clock_days) > 1:
            return None
        day = next(iter(clock_days), None)
    if day is not None and not is_cn_trading_day(day):
        return None

    observed = clocks.get("snapshot_time", clocks.get("generated_at"))
    if not legacy and ("snapshot_time" not in clocks or "quote_time" not in clocks):
        return None
    for field in ("layer2_candidates", "core_watchlist", "holding_quotes"):
        rows = raw.get(field, [])
        if not isinstance(rows, list):
            return None
        for row in rows:
            if not isinstance(row, dict):
                return None
            status = herd_row_quote(row, observed).status
            if status not in HERD_USABLE_QUOTE and not (legacy and status == "UNKNOWN"):
                return None

    declared_path = raw.get("archive_path")
    if "archive_path" in raw and (not isinstance(declared_path, str) or not declared_path):
        return None
    names = [archive_name] if archive_name not in (None, "latest.json") else []
    if declared_path:
        declared = Path(declared_path)
        if declared.parent.name and not cutoff.check(declared.parent.name, day=day, date_label=True):
            return None
        names.append(declared.name)
    for name in names:
        match = _ARCHIVE_NAME.fullmatch(name)
        if match is None or day is None or not cutoff.check(f"{day:%Y%m%d}{match['clock']}", day=day):
            return None

    published = clocks.get("generated_at", clocks.get("snapshot_time"))
    evidence_cutoff = PITCutoff(published) if published is not None else cutoff
    for attempts in (raw.get("_source_attempts", []), raw.get("data_quality", {}).get("source_attempts", [])):
        if not isinstance(attempts, list) or any(
            not isinstance(attempt, dict) or _snapshot_clocks(attempt, evidence_cutoff, day) is None for attempt in attempts
        ):
            return None

    return day, clocks, evidence_cutoff


def _day_index(value: object) -> int | None:
    if type(value) is int:
        return value if value >= 0 else None
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        try:
            return int(value)
        except ValueError:
            pass
    return None


def _archive_code(value: object) -> str:
    code = value.strip() if isinstance(value, str) else ""
    return code if re.fullmatch(r"[0-9]{6}", code) else ""


def _parse_codes(value: object) -> list[str] | None:
    if not isinstance(value, list):
        return None
    codes = [_archive_code(item) for item in value]
    return codes if all(codes) and len(set(codes)) == len(codes) else None


def _validated_state(raw: Any, cutoff: PITCutoff, *, day: dt.date | None = None,
                     prior_only: bool = False) -> dict | None:
    if not isinstance(raw, dict):
        return None
    day_label = raw.get("last_updated", "")
    state_day = cutoff.check(day_label, day=day, date_label=True) if day_label != "" else None
    if day_label != "" and state_day is None:
        return None
    updated = None
    if "updated_at" in raw:
        updated = cutoff.check(raw["updated_at"], day=state_day or day)
        if updated is None:
            return None
        state_day = updated.date()
    if state_day is not None and not is_cn_trading_day(state_day):
        return None
    if prior_only and "updated_at" not in raw and state_day == cutoff.day:
        return None
    state = dict(raw)
    if "day_index" in state:
        index = _day_index(state["day_index"])
        if index is None:
            return None
        state["day_index"] = index
    if "holding" in state:
        holding = _parse_codes(state["holding"])
        if holding is None:
            return None
        state["holding"] = holding
    if "recent_l2_history" in state:
        history = state["recent_l2_history"]
        if not isinstance(history, list):
            return None
        days = [_parse_codes(rows) for rows in history]
        if any(codes is None for codes in days):
            return None
        state["recent_l2_history"] = days
    if state_day is not None:
        state["last_updated"] = state_day.isoformat()
    state_cutoff = PITCutoff(updated) if updated is not None else cutoff
    if "core_memory" in state:
        memory_day = state_day or day
        state["core_memory"] = _normalize_core_memory(
            state["core_memory"], state.get("day_index", 0), state_cutoff, through=memory_day,
        ) if memory_day is not None else {}
    if "_pre_day_state" in state:
        before = state["_pre_day_state"]
        state["_pre_day_state"] = _validated_state(
            {key: value for key, value in before.items() if key != "_pre_day_state"},
            state_cutoff, prior_only=True,
        ) if isinstance(before, dict) else None
    return state


def _load_snapshot_and_state(cutoff: PITCutoff) -> tuple[dict, dict]:
    raw = read_pit_json(SIGNAL_PATH, _HERD_CLOCK_FIELDS)
    evidence = _snapshot_pit(raw, cutoff) if _authoritative_snapshot(raw) and _archive_candidates(raw) is not None else None
    cached = raw if evidence is not None else {}
    if cached:
        day, _, evidence_cutoff = evidence
        state = _validated_state(cached.get("_state"), evidence_cutoff, day=day)
        if state is not None:
            return dict(cached, _state=state), state
        if "_state" in cached:
            cached = {}

    saved = read_pit_json(STATE_PATH, _HERD_CLOCK_FIELDS)
    state = _validated_state(saved, cutoff, prior_only=True) or {}
    # A companion copy of an invalid snapshot cannot independently establish memory provenance.
    if not cached and isinstance(raw, dict) and isinstance(raw.get("_state"), dict):
        embedded = raw["_state"]
        embedded_day = cutoff.check(embedded.get("last_updated"), date_label=True)
        if embedded_day == cutoff.check(state.get("last_updated"), date_label=True):
            if state.get("core_memory"):
                state["core_memory"] = {}
            if isinstance(state.get("_pre_day_state"), dict):
                state["_pre_day_state"] = dict(state["_pre_day_state"], core_memory={})
    return cached, state


def load_state_from_snapshot() -> dict[str, Any]:
    return _load_snapshot_and_state(PITCutoff(dt.datetime.now(MARKET_TZ)))[1]


@lru_cache(maxsize=8)
def _read_hs300_codes(path: Path, mtime_ns: int, size: int) -> frozenset[str]:
    raw = _safe_read_json(path, [])
    return frozenset(code for x in raw if (code := str(x).strip())) if isinstance(raw, list) else frozenset()


def load_hs300_codes() -> frozenset[str]:
    try:
        stat = HS300_CACHE_PATH.stat()
    except OSError:
        return frozenset()
    return _read_hs300_codes(HS300_CACHE_PATH, stat.st_mtime_ns, stat.st_size)


def _price_pattern(change_pct: float, code: Any = "", name: Any = "") -> str:
    return price_pattern(change_pct, code=code, name=name)


def _price_pattern_v2(change_pct: float, volume_ratio: Any, code: Any = "", name: Any = "") -> str:
    return price_pattern(change_pct, volume_ratio, code, name)


def _safe_market_from_f13(raw_f13: Any) -> str:
    s = "" if raw_f13 is None else str(raw_f13).strip()
    if s in {"0", "1"}:
        return s
    return ""


def _quote_metric(field: str, value: Any, scale: float = 1) -> float | None:
    if isinstance(value, str):
        value = value.replace(",", "").removesuffix("%")
    number = finite_number(value, text=True)
    if number is None or (field != "change_pct" and number < 0) or (field == "latest_price" and number == 0):
        return None
    return number / scale


def _quote_labels(raw: dict) -> dict:
    return {field: raw[field] for field in (*HERD_QUOTE_CLOCK_FIELDS, *HERD_QUOTE_DAY_FIELDS) if field in raw}


def _quotes_by_code(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    by_code = {}
    conflicts = set()
    for row in rows:
        code = row.get("code", "")
        previous = by_code.setdefault(code, row)
        if previous is not row and previous != row:
            conflicts.add(code)
    for code in conflicts:
        del by_code[code]
    return by_code


def _build_source_attempt(source: str, ok: bool, error: str, rows: list[dict[str, Any]] | None, gate_type: str,
                          elapsed_ms: float | None = None, *, gated: tuple[dict, list[dict]] | None = None) -> dict[str, Any]:
    unique = _quotes_by_code(rows or [])
    row_count = len(unique)
    missing_code_or_name = sum(not _archive_code(code) or not str(row.get("name") or "").strip()
                               for code, row in unique.items())
    summary, usable = gated if gated is not None else _quote_snapshot(list(unique.values()), dt.datetime.now(MARKET_TZ))
    usable_count = len(usable)
    amounts = [row["turnover_amount"] for row in usable if row["turnover_amount"] is not None]
    total_turnover_yi = sum(amounts) if amounts else None
    shenzhen_rows = sum(str(row.get("symbol") or "").startswith("SZ") for row in usable)

    missing_rate = (missing_code_or_name / row_count) if row_count else 1.0
    coverage = sum(amount > 0 for amount in amounts) / usable_count if usable_count else None
    volume_ratio_coverage = (sum(row["volume_ratio"] is not None and row["volume_ratio"] > 0 for row in usable)
                             / usable_count if usable_count else None)

    degraded = gate_type == "degraded"
    gate_pass = (
        summary["freshness_status"] in HERD_USABLE_QUOTE
        and row_count >= (2500 if degraded else 3000) and not missing_code_or_name
        and total_turnover_yi is not None and 3000.0 <= total_turnover_yi <= 80000.0
        and coverage >= (0.80 if degraded else 0.90)
        and (degraded or shenzhen_rows > 0)
        and (gate_type != "tencent" or volume_ratio_coverage >= 0.80)
    )

    attempt = {
        **summary,
        "source": str(source),
        "ok": bool(ok),
        "error": str(error or ""),
        "row_count": row_count,
        "usable_quote_rows": usable_count,
        "total_turnover_yi": round(total_turnover_yi, 2) if total_turnover_yi is not None else None,
        "critical_missing": {
            "code_or_name_missing_count": missing_code_or_name,
            "code_or_name_missing_rate": round(missing_rate, 6),
        },
        "positive_turnover_coverage": round(coverage, 6) if coverage is not None else None,
        "positive_volume_ratio_coverage": round(volume_ratio_coverage, 6) if volume_ratio_coverage is not None else None,
        "shenzhen_rows": shenzhen_rows,
        "quality_gate_passed": bool(ok and gate_pass),
        "gate_profile": gate_type,
    }
    if elapsed_ms is not None:
        attempt["elapsed_ms"] = round(max(0.0, float(elapsed_ms)), 1)
    return attempt


def _fetch_eastmoney_from_url(client: httpx.Client, url: str, source_name: str, follow_redirects: bool) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    fs = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
    out: list[dict[str, Any]] = []
    page = 1
    while True:
        params = {
            "pn": str(page),
            "pz": "5000",
            "po": "1",
            "np": "1",
            "fltt": "2",
            "invt": "2",
            "fid": "f12",
            "fs": fs,
            "fields": EASTMONEY_FIELDS,
        }
        r = client.get(url, params=params, follow_redirects=follow_redirects)
        r.raise_for_status()
        body = loads_pit_json(r.content, HERD_QUOTE_CLOCK_FIELDS)
        data = body.get("data", {}) if isinstance(body, dict) else {}
        diff = data.get("diff", []) if isinstance(data, dict) else []
        if not diff:
            break
        for item in diff:
            code = str(item.get("f12") or "").strip()
            name = str(item.get("f14") or "").strip()
            market = _safe_market_from_f13(item.get("f13"))
            if not is_a_share(code) or market not in {"0", "1"}:
                continue
            change_pct = _quote_metric("change_pct", item.get("f3"))
            volume_ratio = _quote_metric("volume_ratio", item.get("f10"))
            exchange = exchange_prefix(code)
            if market != ("1" if exchange == "sh" else "0"):
                continue
            symbol = exchange.upper() + code

            base = {
                "code": code,
                "name": name,
                "symbol": symbol,
                "latest_price": _quote_metric("latest_price", item.get("f2")),
                "change_pct": change_pct,
                "turnover_rate": _quote_metric("turnover_rate", item.get("f8")),
                "float_cap": _quote_metric("float_cap", item.get("f21"), 1e8),
                "turnover_amount": _quote_metric("turnover_amount", item.get("f6"), 1e8),
                "volume_ratio": volume_ratio,
                "price_pattern": _price_pattern_v2(change_pct, volume_ratio, code, name) if change_pct is not None else None,
                **_quote_labels(item),
            }
            out.append(base)
        page += 1
    partial_map = _quotes_by_code(out)
    return list(partial_map.values()), {"source": source_name, "map": partial_map}


def _get_with_retry(client: httpx.Client, url: str, *, params: dict[str, Any] | None = None, attempts: int = 3) -> httpx.Response:
    last_exc: Exception | None = None
    for i in range(attempts):
        try:
            r = client.get(url, params=params)
            r.raise_for_status()
            return r
        except Exception as exc:  # noqa: BLE001 - retry any transport/HTTP failure
            last_exc = exc
            if i + 1 < attempts:
                time.sleep(0.8 * (i + 1))
    assert last_exc is not None
    raise last_exc


def fetch_today_universe_sina() -> list[dict[str, Any]]:
    headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"}

    def fetch_page(page: int) -> list[dict[str, Any]]:
        params = {
            "page": str(page), "num": "100", "sort": "symbol", "asc": "1",
            "node": "hs_a", "symbol": "", "_s_r_a": "init",
        }
        with httpx.Client(timeout=30.0, headers=headers) as client:
            body = loads_pit_json(_get_with_retry(client, SINA_HQNODE_URL, params=params).content, HERD_QUOTE_CLOCK_FIELDS)
        return body if isinstance(body, list) else []

    pages: dict[int, list[dict[str, Any]]] = {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(fetch_page, pg): pg for pg in range(1, 65)}
        for fut in as_completed(futures):
            pg = futures[fut]
            try:
                pages[pg] = fut.result()
            except Exception as exc:  # noqa: BLE001
                log.warning("sina_page_failed page=%d error=%s", pg, _safe_error_text(exc))
                pages[pg] = []

    out: list[dict[str, Any]] = []
    for page in sorted(pages):
        for item in pages[page]:
            if not isinstance(item, dict):
                continue
            code = str(item.get("code") or "").strip()
            name = str(item.get("name") or "").strip()
            if not is_a_share(code):
                continue
            symbol = exchange_prefix(code).upper() + code
            change_pct = _quote_metric("change_pct", item.get("changepercent"))
            out.append(
                {
                    "code": code,
                    "name": name,
                    "symbol": symbol,
                    "latest_price": _quote_metric("latest_price", item.get("trade")),
                    "change_pct": change_pct,
                    "turnover_rate": _quote_metric("turnover_rate", item.get("turnoverratio")),
                    "float_cap": _quote_metric("float_cap", item.get("nmc"), 1e4),
                    "turnover_amount": _quote_metric("turnover_amount", item.get("amount"), 1e8),
                    "volume_ratio": None,
                    "price_pattern": _price_pattern(change_pct, code, name) if change_pct is not None else None,
                    **_quote_labels(item),
                }
            )
    unique = _quotes_by_code(out)
    if len(unique) < 2500:
        raise RuntimeError(f"sina universe too small: {len(unique)} rows")
    return list(unique.values())


def _tencent_symbol_from_stock(row: dict[str, Any]) -> str:
    code = str(row.get("code") or "").strip()
    return prefix + code if (prefix := exchange_prefix(code)) else ""


def _parse_tencent_quote_line(line: str) -> dict[str, Any] | None:
    text = str(line or "").lstrip()
    if not text.startswith("v_"):
        return None
    start = text.find('"')
    end = text.rfind('"')
    if start <= 2 or end <= start or text[start - 1] != "=":
        return None
    fields = text[start + 1:end].split("~", 50)
    if len(fields) < 50:
        return None
    code, name = fields[2].strip(), fields[1].strip()
    prefix = exchange_prefix(code)
    if not prefix or not name or text[2:start - 1].strip().lower() != prefix + code:
        return None
    market = prefix.upper()

    change = _quote_metric("change_pct", fields[32])
    ratio = _quote_metric("volume_ratio", fields[49])
    if change is None:
        pattern = None
    elif abs(change) >= _MIN_LIMIT_TRIGGER:
        pattern = price_pattern(change, ratio, code, name)
    elif change >= 1.0 and ratio is not None and ratio >= 2.0:
        pattern = "放量上攻"
    elif abs(change) < 1.0 and ratio is not None and ratio < 0.8:
        pattern = "缩量震荡"
    else:
        pattern = "震荡"

    return {
        "code": code,
        "name": name,
        "symbol": market + code,
        "market": market,
        "latest_price": _quote_metric("latest_price", fields[3]),
        "change_pct": change,
        "turnover_rate": _quote_metric("turnover_rate", fields[38]),
        "float_cap": _quote_metric("float_cap", fields[_TENCENT_FIELD_FLOAT_CAP_YI]),
        "turnover_amount": _quote_metric("turnover_amount", fields[_TENCENT_FIELD_TURNOVER_WAN], 1e4),
        "volume_ratio": ratio,
        "price_pattern": pattern,
        "quote_time_raw": fields[30],
        "tencent_timestamp": fields[30],
        "_field_sources": _TENCENT_FIELD_SOURCES.copy(),
    }


def _generate_tencent_symbol_universe() -> list[str]:
    symbols: list[str] = []
    for prefix, start, end in TENCENT_SYMBOL_RANGES:
        for n in range(start, end + 1):
            symbols.append(f"{prefix}{n:06d}")
    return symbols


class _TargetedQuoteBlocked(RuntimeError):
    pass


def _tencent_response_clock(response: httpx.Response, cutoff: PITCutoff) -> MarketTimestamp | None:
    headers = getattr(response, "headers", {})
    if headers.get("age", "0").strip() != "0":
        return None
    try:
        stamp = parsedate_to_datetime(headers.get("date", ""))
    except (TypeError, ValueError, OverflowError):
        return None
    return cutoff.check(stamp, day=cutoff.day) if stamp.utcoffset() is not None else None


def fetch_tencent_snapshot_from_universe(universe_rows: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    source = TENCENT_GENERATED_SOURCE if universe_rows is None else TENCENT_DIRECTED_SOURCE
    if universe_rows is None:
        symbols = _generate_tencent_symbol_universe()
    else:
        ordered = sorted(
            (row for row in universe_rows if isinstance(row, dict)),
            key=lambda row: to_float(row.get("turnover_amount")),
            reverse=True,
        )
        symbols = list(dict.fromkeys(symbol for row in ordered if (symbol := _tencent_symbol_from_stock(row))))

    batches = [symbols[i:i + TENCENT_BATCH_SIZE] for i in range(0, len(symbols), TENCENT_BATCH_SIZE)]
    headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://stockapp.finance.qq.com/", "Cache-Control": "no-cache"}

    def fetch_batch(batch: list[str]) -> list[dict[str, Any]]:
        with httpx.Client(timeout=TENCENT_HTTP_TIMEOUT, headers=headers) as client:
            r = _get_with_retry(client, TENCENT_QT_URL + ",".join(batch))
            cutoff = PITCutoff(dt.datetime.now(MARKET_TZ))
        response_at = _tencent_response_clock(r, cutoff)
        observed = cutoff.instant.local_text()
        close_end = MarketTimestamp(closing_quote_bounds(cutoff.day)[1])
        text = r.content.decode("gbk", errors="replace")
        requested = set(batch)
        rows = []
        for part in text.splitlines():
            symbol = part.lstrip().removeprefix("v_").split("=", 1)[0]
            if symbol not in requested:
                continue
            item = _parse_tencent_quote_line(part)
            if item is None:
                if universe_rows is not None:
                    raise _TargetedQuoteBlocked(QUOTE_STALE_BLOCKED)
                continue
            item.update(quote_observed_at=observed, quote_source=source)
            stamp = cutoff.check(item["quote_time_raw"], day=cutoff.day)
            if response_at is not None and stamp is not None and stamp > close_end:
                item["quote_response_at"] = response_at.local_text()
            rows.append(item)
        return rows

    out: list[dict[str, Any]] = []
    failed_batches = 0
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(fetch_batch, b) for b in batches if b]
        for fut in as_completed(futures):
            try:
                out.extend(fut.result())
            except _TargetedQuoteBlocked:
                raise
            except Exception as exc:  # noqa: BLE001
                failed_batches += 1
                log.warning("tencent_batch_failed error=%s", _safe_error_text(exc))
    unique = _quotes_by_code(out)
    if universe_rows is not None and (
        len(unique) != len({row["code"] for row in out})
        or any(symbol.startswith("sh900") and symbol[2:] not in unique for symbol in symbols)
    ):
        raise _TargetedQuoteBlocked(QUOTE_STALE_BLOCKED)
    if failed_batches:
        log.warning("tencent_partial: failed_batches=%d/%d rows=%d", failed_batches, len(batches), len(unique))
    if not unique:
        raise RuntimeError("tencent snapshot empty (all batches failed)")
    return list(unique.values())


def _merge_sina_with_tencent_repair(
    sina_rows: list[dict[str, Any]],
    tencent_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, int], float]:
    tmap = _quotes_by_code(tencent_rows)
    cutoff = PITCutoff(dt.datetime.now(MARKET_TZ))
    counts = Counter()
    out: list[dict[str, Any]] = []
    for row in sina_rows:
        item = dict(row)
        code = str(item.get("code") or "")
        item["market"] = exchange_prefix(code).upper()
        item["_field_sources"] = dict.fromkeys(_QUOTE_FIELDS, "sina_hqnode")
        counts.update(_repair_quote_fields(item, tmap.get(code), ("volume_ratio",), "tencent_repair", cutoff))
        out.append(item)
    _, usable = _quote_snapshot(out, cutoff.instant.instant)
    top = nlargest(300, (row for row in usable if row["turnover_amount"] is not None),
                   key=lambda row: row["turnover_amount"])
    top_vr = (sum(1 for r in top if float(r.get("volume_ratio", 0.0) or 0.0) > 0) / len(top)) if top else 0.0
    return out, dict(counts), top_vr


def _repairable_value(field: str, value: Any) -> Any:
    if field in {"name", "market"}:
        return value.strip() or None if isinstance(value, str) else None
    return _quote_metric(field, value)


def _repair_quote_fields(item: dict, donor: dict | None, fields: tuple[str, ...], source: str, cutoff: PITCutoff):
    if donor is None:
        return
    if herd_row_quote(item, cutoff).status not in HERD_USABLE_QUOTE:
        return
    evidence = herd_row_quote(donor, cutoff)
    if evidence.status not in HERD_USABLE_QUOTE or herd_quote_status(evidence.stamp, cutoff) not in HERD_USABLE_QUOTE:
        return
    clocks = dict(item.get("_quote_repairs", {}))
    for field in fields:
        if _repairable_value(field, item.get(field)) is not None:
            continue
        value = _repairable_value(field, donor.get(field))
        if value is not None:
            item[field] = value
            item["_field_sources"][field] = source
            clocks[field] = evidence.stamp.local_text()
            yield field
    if clocks:
        item["_quote_repairs"] = clocks


def _materialize_quote(row: dict, stamp: MarketTimestamp, cutoff: PITCutoff) -> dict:
    stock = dict(row, quote_time=stamp.local_text())
    repairs = stock.pop("_quote_repairs", {})
    if repairs:
        used = set()
        sources = stock["_field_sources"] = dict(stock["_field_sources"])
        for field, clock in repairs.items():
            if herd_quote_status(clock, cutoff) in HERD_USABLE_QUOTE:
                used.add(clock)
            else:
                stock[field] = None
                sources.pop(field, None)
        stock["repair_quote_times"] = sorted(used)
    stock.update({field: _quote_metric(field, stock.get(field)) for field in _QUOTE_PRECISION})
    if repairs or not stock.get("price_pattern"):
        change = stock["change_pct"]
        stock["price_pattern"] = None if change is None else price_pattern(
            change, stock["volume_ratio"], stock.get("code"), stock.get("name"), trade_date=cutoff.day,
        )
    return stock


def _repair_fallback_with_partial(
    fallback_rows: list[dict[str, Any]],
    eastmoney_partial_map: dict[str, dict[str, Any]] | None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    if not eastmoney_partial_map:
        return fallback_rows, {}

    cutoff = PITCutoff(dt.datetime.now(MARKET_TZ))
    repair_fields = (*_QUOTE_PRECISION, "market", "name")
    counts = Counter()
    out: list[dict[str, Any]] = []
    for row in fallback_rows:
        item = dict(row)
        code = str(item.get("code") or "").strip()
        partial = eastmoney_partial_map.get(code) if code else None
        item["_field_sources"] = dict(item.get("_field_sources") or dict.fromkeys(_QUOTE_FIELDS, "fallback"))
        if partial:
            partial_market = "SH" if str(partial.get("symbol", "")).startswith("SH") else ("SZ" if str(partial.get("symbol", "")).startswith("SZ") else "")
            counts.update(_repair_quote_fields(item, dict(partial, market=partial_market), repair_fields,
                                               "eastmoney_partial_repair", cutoff))
        out.append(item)
    return out, dict(counts)


def fetch_market_snapshot_with_fallback() -> tuple[list[dict[str, Any]], str, list[dict[str, Any]], dict[str, Any] | None, dict[str, int]]:
    attempts: list[dict[str, Any]] = []
    eastmoney_partial: dict[str, Any] | None = None
    sina_rows: list[dict[str, Any]] = []

    started = time.monotonic()
    try:
        sina_rows = fetch_today_universe_sina()
        elapsed_ms = (time.monotonic() - started) * 1000.0
        attempt = _build_source_attempt("sina_hqnode", True, "", sina_rows, "degraded", elapsed_ms=elapsed_ms)
        attempts.append(attempt)
        log.info("herd_sina_universe count=%d gate=%s", len(sina_rows), attempt["quality_gate_passed"])
        if attempt["row_count"] < 2500 or attempt["critical_missing"]["code_or_name_missing_count"]:
            sina_rows = []
    except Exception as exc:  # noqa: BLE001
        elapsed_ms = (time.monotonic() - started) * 1000.0
        attempts.append(_build_source_attempt("sina_hqnode", False, _safe_error_text(exc), [], "degraded", elapsed_ms=elapsed_ms))
        log.warning("herd_sina_universe_failed error=%s", _safe_error_text(exc))

    if sina_rows:
        started = time.monotonic()
        try:
            sina_codes = {row["code"] for row in sina_rows}
            tencent_rows = [
                row for code, row in _quotes_by_code(fetch_tencent_snapshot_from_universe(sina_rows)).items()
                if code in sina_codes
            ]
            elapsed_ms = (time.monotonic() - started) * 1000.0
            attempt = _build_source_attempt(TENCENT_DIRECTED_SOURCE, True, "", tencent_rows, "tencent", elapsed_ms=elapsed_ms)
            attempts.append(attempt)
            if attempt.get("quote_status") == QUOTE_STALE_BLOCKED:
                return [], "", attempts, eastmoney_partial, {}
            coverage = len(tencent_rows) / len(sina_codes)
            if attempt["quality_gate_passed"] and coverage >= 0.95:
                log.info("herd_source=tencent_qt_sina_universe count=%d coverage=%.3f", len(tencent_rows), coverage)
                return tencent_rows, TENCENT_DIRECTED_SOURCE, attempts, eastmoney_partial, {}
            merged, repair_counts, top_vr = _merge_sina_with_tencent_repair(sina_rows, tencent_rows)
            merged_attempt = _build_source_attempt("sina_tencent_merged", True, "", merged, "degraded", elapsed_ms=elapsed_ms)
            merged_attempt["top300_volume_ratio_coverage"] = round(top_vr, 6)
            attempts.append(merged_attempt)
            if merged_attempt["quality_gate_passed"] and top_vr >= 0.90:
                log.info(
                    "herd_source=sina_tencent_merged count=%d vr_repaired=%d top300_vr=%.3f",
                    len(merged), repair_counts.get("volume_ratio", 0), top_vr,
                )
                return merged, "sina_tencent_merged", attempts, eastmoney_partial, repair_counts
            log.warning("herd_merged_gate_failed top300_vr=%.3f coverage=%.3f", top_vr, coverage)
            sina_rows = merged  # keep repairs for later fallbacks
        except _TargetedQuoteBlocked:
            attempts.append({"source": TENCENT_DIRECTED_SOURCE, "quote_status": QUOTE_STALE_BLOCKED,
                             "freshness_status": "STALE", "quality_gate_passed": False})
            return [], "", attempts, eastmoney_partial, {}
        except Exception as exc:  # noqa: BLE001
            elapsed_ms = (time.monotonic() - started) * 1000.0
            attempts.append(_build_source_attempt(TENCENT_DIRECTED_SOURCE, False, _safe_error_text(exc), [], "tencent", elapsed_ms=elapsed_ms))
            log.warning("herd_tencent_targeted_failed error=%s", _safe_error_text(exc))

    with httpx.Client(timeout=EASTMONEY_HTTP_TIMEOUT, headers=EASTMONEY_HEADERS) as client:
        ordered = [
            ("eastmoney_push2delay", EASTMONEY_URL_PUSH2_DELAY, False),
            ("eastmoney_push2_follow_redirects", EASTMONEY_URL_PUSH2, True),
        ]
        for source_name, url, follow_redirects in ordered:
            started = time.monotonic()
            try:
                stocks, partial = _fetch_eastmoney_from_url(client, url, source_name, follow_redirects)
                elapsed_ms = (time.monotonic() - started) * 1000.0
                if partial:
                    eastmoney_partial = partial
                attempt = _build_source_attempt(source_name, True, "", stocks, "eastmoney", elapsed_ms=elapsed_ms)
                attempts.append(attempt)
                if attempt["quality_gate_passed"]:
                    for s in stocks:
                        s["market"] = exchange_prefix(s["code"]).upper()
                        s["_field_sources"] = dict.fromkeys(_QUOTE_FIELDS, source_name)
                    log.info("herd_source=%s count=%d", source_name, len(stocks))
                    return stocks, source_name, attempts, eastmoney_partial, {}
                log.warning("herd_source_gate_failed: source=%s row_count=%s", source_name, attempt.get("row_count"))
            except Exception as exc:  # noqa: BLE001
                elapsed_ms = (time.monotonic() - started) * 1000.0
                err = _safe_error_text(exc)
                attempts.append(_build_source_attempt(source_name, False, err, [], "eastmoney", elapsed_ms=elapsed_ms))
                log.warning("herd_source_exception: source=%s elapsed_ms=%.0f error=%s", source_name, elapsed_ms, err)

    if sina_rows:
        repaired, repair_counts = _repair_fallback_with_partial(
            sina_rows, (eastmoney_partial or {}).get("map") if eastmoney_partial else None
        )
        for s in repaired:
            if not s.get("market"):
                s["market"] = exchange_prefix(s["code"]).upper()
            if "_field_sources" not in s:
                s["_field_sources"] = {key: "fallback" for key in _QUOTE_FIELDS if key in s}
        attempt = _build_source_attempt("sina_hqnode", True, "", repaired, "degraded")
        attempts.append(attempt)
        if attempt["quality_gate_passed"]:
            log.warning("herd_source=sina_hqnode degraded_fallback count=%d", len(repaired))
            return repaired, "sina_hqnode", attempts, eastmoney_partial, repair_counts

    started = time.monotonic()
    try:
        tencent_rows = fetch_tencent_snapshot_from_universe()
        elapsed_ms = (time.monotonic() - started) * 1000.0
        attempt = _build_source_attempt(TENCENT_GENERATED_SOURCE, True, "", tencent_rows, "tencent", elapsed_ms=elapsed_ms)
        attempts.append(attempt)
        if attempt["quality_gate_passed"]:
            log.info("herd_source=tencent_qt_generated_universe count=%d", len(tencent_rows))
            return tencent_rows, TENCENT_GENERATED_SOURCE, attempts, eastmoney_partial, {}
        log.warning("herd_source_gate_failed: source=tencent_qt_generated_universe row_count=%s", attempt.get("row_count"))
    except Exception as exc:  # noqa: BLE001
        elapsed_ms = (time.monotonic() - started) * 1000.0
        attempts.append(_build_source_attempt(TENCENT_GENERATED_SOURCE, False, _safe_error_text(exc), [], "tencent", elapsed_ms=elapsed_ms))
        log.warning("herd_tencent_generated_failed error=%s", _safe_error_text(exc))

    return [], "", attempts, eastmoney_partial, {}


def _percentile(ordered: list[float], q: float) -> float:
    if not ordered:
        return 0.0
    pos = (len(ordered) - 1) * (q / 100.0)
    lo = int(pos)
    fraction = pos - lo
    if not fraction:
        return ordered[lo]
    return ordered[lo] * (1 - fraction) + ordered[lo + 1] * fraction


def compute_market_context(all_stocks: list[dict[str, Any]], hs300_codes: set[str] | frozenset[str]) -> dict[str, Any]:
    turnover_all = []
    non_hs = []
    for stock in all_stocks:
        amount = _quote_metric("turnover_amount", stock.get("turnover_amount"))
        if amount is not None:
            turnover_all.append(amount)
            if amount > 0 and stock.get("code") not in hs300_codes:
                non_hs.append(amount)
    total_turnover_yi = sum(turnover_all)
    base = non_hs or [amount for amount in turnover_all if amount > 0]
    base.sort()
    p99, p995, p998 = (_percentile(base, q) for q in (99.0, 99.5, 99.8))

    layer1_threshold = max(60.0, min(180.0, max(total_turnover_yi * 0.003, p995)))

    return {
        "total_turnover_yi": round(total_turnover_yi, 2) if turnover_all else None,
        "p99_turnover_yi": round(p99, 2) if base else None,
        "p995_turnover_yi": round(p995, 2) if base else None,
        "p998_turnover_yi": round(p998, 2) if base else None,
        "layer1_threshold_yi": round(layer1_threshold, 2),
        "distribution_base": "non_hs300" if non_hs else "all_stock_fallback",
    }


def build_dual_failure_fallback(
    today: str,
    state_out: dict[str, Any],
    source_attempts: list[dict[str, Any]],
    data_quality: dict[str, Any],
    prev: dict[str, Any],
) -> dict[str, Any]:
    stale_at = dt.datetime.now(MARKET_TZ).strftime("%Y-%m-%d %H:%M:%S")

    if isinstance(prev, dict) and prev:
        fallback = dict(prev)
        fallback.setdefault("prev_signal_before_stale", fallback.get("signal", "WAIT"))
        fallback["date"] = str(fallback.get("date", today) or today)
        fallback["trading_day"] = str(fallback.get("trading_day", today) or today)
    else:
        fallback = {
            "date": today,
            "trading_day": today,
            "signal_id": str(uuid.uuid4())[:8],
            "holding": [],
            "prev_holding": [],
            "layer2_candidates": [],
            "uniqueness": apply_uniqueness([]),
            "prev_signal": "WAIT",
            "strategy_version": "V3",
        }
    fallback.update(
        schema_version=SCHEMA_VERSION,
        generated_at=stale_at,
        signal="WAIT",
        _stale=True,
        _stale_reason="dual_source_failed" if prev and isinstance(prev, dict) else "dual_source_failed_no_snapshot",
        _stale_at=stale_at,
        _source="snapshot_fallback",
        _source_attempts=source_attempts,
        _state=state_out,
        holding=state_out.get("holding", []),
        prev_holding=state_out.get("holding", []),
        layer2_candidates=[],
        core_watchlist=[],
        holding_quotes=[],
        uniqueness=apply_uniqueness([]),
        market_context={},
        data_quality=data_quality,
    )
    return fallback


def _core_memory_age_band(age: int) -> str:
    if age <= 5:
        return "0-5"
    if age <= 10:
        return "6-10"
    return "11-15"


def _age_weighted_value(age: int, early: int, middle: int, late: int) -> int:
    if age <= 5:
        return early
    if age <= 10:
        return middle
    return late


def _normalize_core_memory(raw: Any, current_day_index: int, cutoff: PITCutoff,
                           *, through: dt.date | None = None, legacy_archive: bool = False) -> dict[str, dict[str, Any]]:
    if not isinstance(raw, dict):
        return {}
    out: dict[str, dict[str, Any]] = {}
    for code, item in raw.items():
        if not isinstance(item, dict):
            continue
        code_s = _archive_code(code)
        if not code_s or _archive_code(item.get("code", code)) != code_s:
            continue
        last_seen_day = _day_index(item.get("last_seen_day_index"))
        if last_seen_day is None or not 0 <= current_day_index - last_seen_day <= CORE_MEMORY_WINDOW_DAYS:
            continue
        seen_day = cutoff.check(item.get("last_seen_date"), date_label=True)
        if "last_seen_date" in item and (seen_day is None or (through is not None and seen_day > through)):
            continue
        stamp = None
        if "last_seen_at" in item:
            stamp = cutoff.check(item["last_seen_at"], day=seen_day)
            if stamp is None or through is not None and stamp.date() > through:
                continue
            seen_day = stamp.date()
        if seen_day is not None:
            age = cn_trading_days_between(seen_day, cutoff.day)
            if age is None or age > CORE_MEMORY_WINDOW_DAYS or not is_cn_trading_day(seen_day):
                continue
        status = herd_row_quote(item, stamp).status
        if status not in HERD_USABLE_QUOTE and not (legacy_archive and status == "UNKNOWN" and seen_day is not None):
            continue
        out[code_s] = dict(item, code=code_s, last_seen_day_index=last_seen_day)
    return out


def _memory_event_priority(role: Any) -> int:
    return {
        "holding": 4,
        "top1": 3,
        "top2": 2,
        "candidate": 1,
    }.get(str(role or ""), 0)


def _remember_core_event(
    memory: dict[str, dict[str, Any]],
    stock: dict[str, Any],
    *,
    role: str,
    today: str,
    day_index: int,
    layer1_threshold: float,
    observed: MarketTimestamp | None,
    legacy_archive: bool = False,
) -> None:
    code = str(stock.get("code") or "").strip()
    if not code:
        return
    existing = memory.get(code)
    if (
        isinstance(existing, dict)
        and int(existing.get("last_seen_day_index", -9999) or -9999) == day_index
        and _memory_event_priority(existing.get("last_seen_role")) > _memory_event_priority(role)
    ):
        return

    quote = herd_row_quote(stock, observed)
    if quote.status not in HERD_USABLE_QUOTE and not (legacy_archive and quote.status == "UNKNOWN"):
        return
    latest_price = _quote_metric("latest_price", stock.get("latest_price"))
    turnover_amount = _quote_metric("turnover_amount", stock.get("turnover_amount"))
    change = _quote_metric("change_pct", stock.get("change_pct"))
    amount_ratio = turnover_amount / layer1_threshold if turnover_amount is not None else None
    memory[code] = {
        "code": code,
        "name": str(stock.get("name") or ""),
        "last_seen_date": today,
        "last_seen_day_index": day_index,
        "last_seen_role": role,
        "last_seen_close": round(latest_price, 3) if latest_price is not None else None,
        "last_score": stock.get("score"),
        "last_turnover_amount": round(turnover_amount, 2) if turnover_amount is not None else None,
        "last_amount_ratio": round(amount_ratio, 4) if amount_ratio is not None else None,
        "last_change_pct": round(change, 2) if change is not None else None,
    }
    if quote.stamp is not None:
        memory[code].update(last_seen_at=observed.local_text(), quote_time=quote.stamp.local_text())
    if stock.get("repair_quote_times"):
        memory[code]["repair_quote_times"] = stock["repair_quote_times"]


def _archive_candidates(raw: dict) -> tuple[list[tuple[dict, str]], float] | None:
    candidates = raw.get("layer2_candidates", [])
    holding_quotes = raw.get("holding_quotes", [])
    holding = _parse_codes(raw.get("holding", []))
    uniqueness = raw.get("uniqueness", {})
    context = raw.get("market_context", {})
    if (not isinstance(candidates, list) or not isinstance(holding_quotes, list) or holding is None
            or not isinstance(uniqueness, dict) or not isinstance(context, dict)):
        return None
    held = set(holding)
    leaders = [uniqueness.get("top1"), uniqueness.get("top2")]
    top1, top2 = map(_archive_code, leaders)
    if any(value is not None and not _archive_code(value) for value in leaders) or (top1 and top1 == top2):
        return None
    layer1 = finite_number(context.get("layer1_threshold_yi", 60), text=True)
    if layer1 is None or layer1 <= 0:
        return None

    rows = []
    seen = set()
    for index, item in enumerate((*candidates, *holding_quotes)):
        code = _archive_code(item.get("code")) if isinstance(item, dict) else ""
        if not code or code in seen or index >= len(candidates) and code not in held:
            return None
        price = finite_number(item.get("latest_price"), text=True)
        turnover = finite_number(item.get("turnover_amount"), text=True)
        score = finite_number(item.get("score"), text=True)
        if (price is None or price <= 0 or turnover is not None and turnover < 0
                or "turnover_amount" in item and turnover is None or score is None or not score.is_integer()):
            return None
        seen.add(code)
        role = "holding" if code in held else "top1" if code == top1 else "top2" if code == top2 else "candidate"
        rows.append((dict(item, code=code, latest_price=price, turnover_amount=turnover, score=int(score)), role))
    if any(code and code not in seen for code in (top1, top2)):
        return None
    if raw.get("schema_version", 1) >= 3 and not held <= seen:
        return None
    return rows, layer1


def _archive_paths(directory: Path) -> tuple[Path, ...]:
    return (directory / "latest.json", *sorted(directory.glob("[0-9]*_*.json"), reverse=True))


def _bootstrap_core_memory_from_signals(
    current_day_index: int, *, as_of: dt.datetime | PITCutoff | None = None, through: dt.date | None = None,
) -> dict[str, dict[str, Any]]:
    memory: dict[str, dict[str, Any]] = {}
    signal_dir = DATA_DIR / "quant_herd" / "signals"
    if not signal_dir.is_dir():
        return memory

    cutoff = as_of if isinstance(as_of, PITCutoff) else PITCutoff(as_of or dt.datetime.now(MARKET_TZ))
    archives = sorted(
        (day, directory) for directory in signal_dir.iterdir()
        if not directory.is_symlink() and directory.is_dir()
        and (day := cutoff.check(directory.name, date_label=True)) is not None
    )
    for day, directory in archives:
        age = cn_trading_days_between(day, cutoff.day)
        if age is None or age > CORE_MEMORY_WINDOW_DAYS or (through is not None and day > through) or not is_cn_trading_day(day):
            continue
        for path in _archive_paths(directory):
            if path.is_symlink():
                continue
            raw = read_pit_json(path, _HERD_CLOCK_FIELDS)
            if not _authoritative_snapshot(raw):
                continue
            evidence = _snapshot_pit(raw, cutoff, day=day, archive_name=path.name)
            if evidence is None:
                continue
            _, clocks, evidence_cutoff = evidence
            state = _validated_state(raw.get("_state"), evidence_cutoff, day=day)
            index = state.get("day_index") if state is not None else None
            if index is None or not 0 <= current_day_index - index <= CORE_MEMORY_WINDOW_DAYS:
                continue
            candidates = _archive_candidates(raw)
            if candidates is None:
                continue
            rows, layer1 = candidates
            for item, role in rows:
                _remember_core_event(memory, item, role=role, today=day.isoformat(), day_index=index,
                                     layer1_threshold=layer1, observed=clocks.get("snapshot_time", clocks.get("generated_at")),
                                     legacy_archive=_legacy_archive(raw))
            break
    return _normalize_core_memory(memory, current_day_index, cutoff, legacy_archive=True)


def _core_memory_adjustment(
    stock: dict[str, Any],
    memory_item: dict[str, Any] | None,
    *,
    day_index: int,
    layer1_threshold: float,
) -> dict[str, Any]:
    if not isinstance(memory_item, dict):
        return {"adjustment": 0, "reason": "new_no_memory", "memory": None}

    try:
        last_seen_day = int(memory_item.get("last_seen_day_index"))
    except (TypeError, ValueError):
        return {"adjustment": 0, "reason": "invalid_memory", "memory": None}

    age = day_index - last_seen_day
    if age <= 0 or age > CORE_MEMORY_WINDOW_DAYS:
        return {"adjustment": 0, "reason": "memory_out_of_window", "memory": None}

    latest_price = to_float(stock.get("latest_price"))
    last_close = to_float(memory_item.get("last_seen_close"))
    since_memory_ret = None
    if latest_price > 0 and last_close > 0:
        since_memory_ret = (latest_price / last_close - 1.0) * 100.0

    change_pct = _quote_metric("change_pct", stock.get("change_pct"))
    turnover_amount = _quote_metric("turnover_amount", stock.get("turnover_amount"))
    if change_pct is None or turnover_amount is None:
        return {"adjustment": 0, "reason": "missing_quote_metrics", "memory": None}
    amount_ratio = turnover_amount / layer1_threshold if layer1_threshold > 0 else 0.0
    band = _core_memory_age_band(age)

    adjustment = 0
    reason = "memory_neutral"
    if since_memory_ret is None:
        reason = "memory_missing_price"
    elif since_memory_ret <= -3.0 and change_pct <= 0.0:
        adjustment = -10
        reason = "failed_memory"
    elif change_pct <= -2.0 and amount_ratio < 1.0:
        adjustment = -6
        reason = "weak_below_bar"
    elif amount_ratio >= 1.50 and change_pct >= 5.0 and since_memory_ret >= 5.0:
        adjustment = _age_weighted_value(age, 10, 8, 6)
        reason = "strong_main_core"
    elif amount_ratio >= 1.25 and change_pct >= 2.0 and since_memory_ret >= 3.0:
        adjustment = _age_weighted_value(age, 6, 5, 4)
        reason = "main_core_continue"
    elif amount_ratio >= 0.90 and change_pct >= 5.0 and since_memory_ret >= 5.0:
        adjustment = _age_weighted_value(age, 4, 3, 2)
        reason = "second_wave_core"
    elif amount_ratio >= 0.85 and change_pct >= 3.0 and since_memory_ret > 0.0:
        adjustment = 1
        reason = "watch_core"

    return {
        "adjustment": adjustment,
        "reason": reason,
        "memory": {
            "last_seen_date": memory_item.get("last_seen_date", ""),
            "last_seen_day_index": last_seen_day,
            "age_days": age,
            "age_band": band,
            "last_seen_role": memory_item.get("last_seen_role", ""),
            "quote_time": memory_item.get("quote_time"),
            "last_seen_close": round(last_close, 3),
            "since_memory_return_pct": None if since_memory_ret is None else round(since_memory_ret, 2),
            "amount_ratio": round(amount_ratio, 4),
        },
    }


def score_stock(
    stock: dict[str, Any],
    recent_l2_counts: dict[str, int],
    *,
    core_memory: dict[str, dict[str, Any]] | None = None,
    day_index: int = 0,
    layer1_threshold: float = 60.0,
) -> dict[str, Any]:
    code = stock.get("code", "")
    tr = _quote_metric("turnover_rate", stock.get("turnover_rate"))
    cap = _quote_metric("float_cap", stock.get("float_cap"))
    vr = _quote_metric("volume_ratio", stock.get("volume_ratio"))
    pattern = stock.get("price_pattern", "震荡")

    tr_score = None if tr is None else 30 if tr >= 20 else 24 if tr >= 10 else 18 if tr >= 5 else 8
    cap_score = None if cap is None else 0 if cap == 0 else 25 if cap <= 500 else 18 if cap <= 1000 else 10
    vr_score = None if vr is None else 30 if vr >= 3 else 24 if vr >= 2 else 18 if vr >= 1.5 else 8
    pp_score = {
        "涨停": 5,
        "放量大涨": 4,
        "放量上攻": 4,
        "大涨": 3,
        "震荡": 2,
        "缩量震荡": 1,
        "大跌": 1,
        "放量大跌": 1,
        "跌停": 1,
    }.get(pattern, 2) if pattern is not None else None

    memory_adjustment = _core_memory_adjustment(
        stock,
        (core_memory or {}).get(str(code).strip()),
        day_index=day_index,
        layer1_threshold=layer1_threshold,
    )
    adjustment = int(memory_adjustment.get("adjustment", 0) or 0)
    if memory_adjustment.get("reason") == "new_no_memory":
        repeat = int(recent_l2_counts.get(code, 0))
        adjustment = -15 if repeat >= 4 else (-8 if repeat >= 2 else 0)
        if adjustment:
            memory_adjustment["reason"] = "legacy_repeat_penalty"

    components = (tr_score, cap_score, vr_score, pp_score)
    base_score = sum(components) if None not in components else None
    out = dict(stock)
    out["score"] = base_score + adjustment if base_score is not None else None
    out["breakdown"] = {
        "turnover_rate": tr_score,
        "float_cap": cap_score,
        "volume_ratio": vr_score,
        "price_pattern": pp_score,
        "base_score": base_score,
        "repeat_penalty": adjustment,
        "repeat_adjustment": adjustment,
        "repeat_reason": memory_adjustment.get("reason", ""),
        "core_memory": memory_adjustment.get("memory"),
    }
    return out


def _serialize_signal_stock(stock: dict[str, Any]) -> dict[str, Any]:
    breakdown = stock.get("breakdown") if isinstance(stock.get("breakdown"), dict) else {}
    memory = breakdown.get("core_memory") if isinstance(breakdown.get("core_memory"), dict) else None
    return {
        "code": stock.get("code", ""),
        "name": stock.get("name", ""),
        **{field: round(value, digits) if (value := _quote_metric(field, stock.get(field))) is not None else None
           for field, digits in _QUOTE_PRECISION.items()},
        "quote_time": stock.get("quote_time"),
        **{field: stock[field] for field in HERD_QUOTE_OBSERVATION_FIELDS if field in stock},
        **({"repair_quote_times": stock["repair_quote_times"]} if stock.get("repair_quote_times") else {}),
        "price_pattern": stock.get("price_pattern", ""),
        "market": stock.get("market", ""),
        "score": stock.get("score"),
        "repeat_adjustment": int(breakdown.get("repeat_adjustment", 0) or 0),
        "repeat_reason": str(breakdown.get("repeat_reason", "")),
        "amount_ratio": (memory or {}).get("amount_ratio"),
        "core_memory": memory,
        "breakdown": breakdown,
        "_field_sources": stock.get("_field_sources", {}),
    }


def apply_uniqueness(scored: list[dict[str, Any]]) -> dict[str, Any]:
    if not scored:
        return {
            "status": "no_candidates",
            "ratio": None,
            "top1": None,
            "top1_name": "",
            "top1_amount": 0.0,
            "top2": None,
            "top2_name": "",
            "top2_amount": 0.0,
            "passed_count": 0,
        }

    ranked = nlargest(2, scored, key=_candidate_turnover)
    top1 = ranked[0]
    top2 = ranked[1] if len(ranked) > 1 else None
    a1 = float(top1.get("turnover_amount", 0.0) or 0.0)
    a2 = float(top2.get("turnover_amount", 0.0) or 0.0) if top2 else 0.0

    ratio = None
    if a2 > 0:
        ratio = a1 / a2

    if top2 is None:
        status = "single_candidate"
    elif ratio is None:
        status = "strong"
    elif ratio >= 2.0:
        status = "strong"
    elif ratio >= UNIQUENESS_RATIO:
        status = "normal"
    else:
        status = "chaos"

    return {
        "status": status,
        "ratio": round(ratio, 4) if isinstance(ratio, float) and math.isfinite(ratio) else None,
        "top1": top1.get("code"),
        "top1_name": top1.get("name", ""),
        "top1_amount": round(a1, 2),
        "top2": top2.get("code") if top2 else None,
        "top2_name": top2.get("name", "") if top2 else "",
        "top2_amount": round(a2, 2),
        "passed_count": len(scored),
    }


def _candidate_score(stock: dict[str, Any]) -> int:
    return int(to_float(stock.get("score")))


def _candidate_turnover(stock: dict[str, Any]) -> float:
    return to_float(stock.get("turnover_amount"))


def _is_weak_price_pattern(stock: dict[str, Any]) -> bool:
    return str(stock.get("price_pattern", "")).strip() in WEAK_PRICE_PATTERNS


def select_score_led_candidate(scored: list[dict[str, Any]]) -> dict[str, Any] | None:
    if not scored:
        return None

    ranks = [(stock, _candidate_score(stock), _candidate_turnover(stock)) for stock in scored]
    selected, selected_score, selected_turnover = max(ranks, key=lambda row: (row[1], row[2]))

    near_score = (row for row in ranks if selected_score - row[1] <= SCORE_TIE_GAP)
    turnover_leader, _, leader_turnover = max(near_score, key=lambda row: (row[2], row[1]))
    if selected_turnover > 0 and leader_turnover / selected_turnover >= TIE_TURNOVER_RATIO:
        selected, selected_turnover = turnover_leader, leader_turnover

    amount_leader, amount_score, amount_turnover = max(ranks, key=lambda row: row[2])
    if (
        amount_leader is not selected
        and selected_turnover > 0
        and amount_turnover / selected_turnover >= EXTREME_TURNOVER_RATIO
        and amount_score >= SCORE_THRESHOLD
        and not _is_weak_price_pattern(amount_leader)
    ):
        selected = amount_leader

    return selected


def determine_signal(
    uni: dict[str, Any],
    scored: list[dict[str, Any]],
    holding: list[str],
    prev_signal: str,
    last_exit: dict[str, int],
    day_index: int,
    cooldown_days: int = 3,
) -> tuple[str, list[str]]:
    selected = select_score_led_candidate(scored)
    selected_code = str(selected.get("code") or "").strip() if selected else ""
    status = uni.get("status", "no_candidates")

    if not selected_code:
        if holding:
            return "EXIT_ALL", []
        return "WAIT", []

    if status == "chaos" and int(uni.get("passed_count", 0) or 0) >= CHAOS_MIN_COUNT:
        if holding:
            if prev_signal == "EXIT_WARNING":
                return "EXIT_ALL", []
            return "EXIT_WARNING", holding
        return "WAIT", []

    if not holding:
        return "ENTRY", [selected_code]

    current = holding[0]
    current_candidate = next((stock for stock in reversed(scored) if str(stock.get("code") or "").strip() == current), None)

    if current_candidate is not None:
        if selected_code == current:
            return "HOLD", holding

        selected_score = _candidate_score(selected)
        current_score = _candidate_score(current_candidate)
        selected_turnover = _candidate_turnover(selected)
        current_turnover = _candidate_turnover(current_candidate)
        can_switch = (
            selected_score >= current_score + SWITCH_SCORE_ADVANTAGE
            and current_turnover > 0
            and selected_turnover / current_turnover >= SWITCH_TURNOVER_RATIO
        )
        if not can_switch:
            return "HOLD", holding

        if day_index - int(last_exit.get(selected_code, -9999)) <= cooldown_days:
            return "HOLD", holding
        return "SWITCH", [selected_code]

    if day_index - int(last_exit.get(selected_code, -9999)) <= cooldown_days:
        return "HOLD", holding
    return "SWITCH", [selected_code]


def _sanitize_token_for_filename(token: str) -> str:
    t = re.sub(r"[^A-Za-z0-9._-]", "_", str(token or "").strip())
    t = re.sub(r"_+", "_", t).strip("._-")
    if t:
        return t
    return hashlib.sha1(str(uuid.uuid4()).encode("utf-8")).hexdigest()[:8]


def _escape_md_cell(s: Any, max_len: int = 120) -> str:
    text = str(s if s is not None else "缺失")
    text = re.sub(r"[\x00-\x1f\x7f]", " ", text)
    text = text.replace("\n", " ").replace("\r", " ")
    text = text.replace("|", "\\|")
    text = " ".join(text.split())
    if len(text) > max_len:
        return text[: max_len - 3] + "..."
    return text


def _build_md_table(headers: list[str], rows: list[list[Any]]) -> str:
    out = []
    out.append("| " + " | ".join(_escape_md_cell(h) for h in headers) + " |")
    out.append("| " + " | ".join(["---"] * len(headers)) + " |")
    for row in rows:
        out.append("| " + " | ".join(_escape_md_cell(v) for v in row) + " |")
    return "\n".join(out)


def _load_memory_cautions(codes: list[str]) -> list[dict[str, Any]]:
    raw = _safe_read_json(MEMORY_PATH, {})
    if not isinstance(raw, dict):
        return []
    wanted = {str(c).strip() for c in codes if str(c).strip()}
    out: list[dict[str, Any]] = []
    for code in wanted:
        item = raw.get(code)
        if not isinstance(item, dict):
            continue
        tags = item.get("tags") if isinstance(item.get("tags"), list) else []
        traps = item.get("trap_history") if isinstance(item.get("trap_history"), list) else []
        note_parts = []
        if tags:
            note_parts.append("tags=" + ",".join(str(x) for x in tags[:6]))
        if traps:
            note_parts.append(f"trap_history_count={len(traps)}")
        if note_parts:
            out.append({"code": code, "name": str(item.get("name") or ""), "note": "; ".join(note_parts)})
    cautions = raw.get("cautions")
    if isinstance(cautions, list):
        for x in cautions:
            if isinstance(x, dict) and str(x.get("code") or "") in wanted:
                out.append({"code": str(x.get("code") or ""), "name": str(x.get("name") or ""), "note": str(x.get("note") or "")})
    return out[:20]


def _display_signal(signal_data: dict[str, Any]) -> str:
    if signal_data.get("snapshot_type") == "preview" and not signal_data.get("_stale"):
        state = signal_data.get("_state")
        if isinstance(state, dict) and state.get("prev_signal"):
            return str(state["prev_signal"])
    return str(signal_data.get("signal", "WAIT"))


def build_markdown_report(signal_data: dict[str, Any]) -> str:
    def _zh_bool(value: Any) -> str:
        return "是" if bool(value) else "否"

    def _zh_signal(value: Any) -> str:
        raw = str(value or "WAIT")
        return {
            "BUY": "买入",
            "ENTRY": "建仓",
            "HOLD": "持有",
            "WAIT": "等待",
            "SELL": "卖出",
            "SWITCH": "换仓",
            "EXIT_ALL": "清仓",
            "EXIT_WARNING": "退出预警",
            "ENTER_WARNING": "进入预警",
        }.get(raw, raw)

    def _zh_uniqueness(value: Any) -> str:
        raw = str(value or "")
        return {
            "chaos": "分散/混沌",
            "single_candidate": "单候选/无可比对象",
            "unique": "单一龙头突出",
            "strong": "强集中",
            "normal": "正常",
            "no_candidates": "无候选",
            "none": "无",
        }.get(raw, raw)

    def _zh_note(value: Any) -> str:
        return str(value or "").replace("tags=", "标签=").replace("trap_history_count=", "陷阱历史次数=")

    def _zh_notify_status(value: Any) -> str:
        status = value if isinstance(value, dict) else {}
        if status.get("skipped"):
            reason = str(status.get("reason") or "skipped")
            if reason == "env_no_notify":
                return "未发送（NO_NOTIFY）"
            if reason == "missing_app_credentials":
                return "未发送（缺少应用凭证）"
            if reason == "missing_receive_id":
                return "未发送（缺少接收对象）"
            if reason == "auto_push_disabled":
                return "未发送（自动推送关闭）"
            if reason == "outside_trading_session":
                return "未发送（非交易时段）"
            return f"未发送（{reason}）"
        if status.get("ok") is True:
            return "成功"
        reason = str(status.get("reason") or "")
        if reason in {"", "not_attempted", "not_sent_yet"}:
            return "待发送"
        return f"失败（{reason}）"

    top20 = list(signal_data.get("layer2_candidates", []))[:20]
    attempts = list(signal_data.get("_source_attempts", []))
    mc = dict(signal_data.get("market_context", {}))
    dq = dict(signal_data.get("data_quality", {}))
    selected_codes = [str(signal_data.get("uniqueness", {}).get("top1") or "")]
    selected_codes.extend(str(x.get("code") or "") for x in top20[:5] if isinstance(x, dict))
    cautions = _load_memory_cautions(selected_codes)

    stale = bool(signal_data.get("_stale"))
    historical = stale and signal_data.get("_stale_reason") in {"previous_trading_day_signal", "closing_signal_reused"}
    degraded = bool(dq.get("degraded_mode"))
    run_state = "STALE" if stale else ("DEGRADED" if degraded else "NORMAL")
    run_state_cn = {"NORMAL": "正常", "DEGRADED": "降级", "STALE": "过期"}.get(run_state, run_state)
    signal_raw = _display_signal(signal_data)

    snapshot_type = str(signal_data.get("snapshot_type") or "final")
    snapshot_label = str(signal_data.get("snapshot_label") or _snapshot_label(snapshot_type))
    source_display = signal_data.get("source") or signal_data.get("_source") or ""

    lines: list[str] = []
    if historical:
        lines.append(f"# 抱团信号归档回看 - {signal_data['trading_day']}")
    elif "expected_trading_day" in signal_data:
        lines.append(f"# 抱团信号不可用 - {signal_data['date']}")
    elif snapshot_type == "preview":
        lines.append(f"# 抱团信号尾盘快照 - {signal_data.get('date', '')}（不是收盘确认）")
    else:
        lines.append(f"# 抱团信号收盘确认 - {signal_data.get('date', '')}")
    lines.append("")
    lines.append("## 摘要")
    lines.append(f"- 快照类型: {snapshot_label}")
    lines.append(f"- 运行状态: {run_state_cn} ({run_state})")
    if signal_data.get("run_quality") == DEGRADED_DEFENSE:
        lines.append(f"- RUN_QUALITY={DEGRADED_DEFENSE}，仓位 0%")
    lines.append(f"- 信号: {_zh_signal(signal_raw)} ({signal_raw})")
    if stale:
        lines.append(f"- STALE 原因: {signal_data.get('_stale_reason', '')}")
        if signal_data.get("trading_day") and signal_data.get("prev_signal_before_stale"):
            prior_signal = signal_data["prev_signal_before_stale"]
            lines.append(f"- 归档信号: {_zh_signal(prior_signal)} ({prior_signal})")
        if signal_data.get("expected_trading_day"):
            lines.append(f"- 待核对交易日: {signal_data['expected_trading_day']}")
    holding_label = "归档持仓" if historical else "当前持仓"
    lines.append(f"- {holding_label}: {', '.join(signal_data.get('holding', []) or []) or '无'}")
    lines.append(f"- 数据源: {source_display}")
    if snapshot_type == "preview" and not stale:
        lines.append("- 注意: 人工决策需结合最后10分钟盘口。")
    lines.append("")

    lines.append("## 数据新鲜度")
    lines.append(f"- 快照标签 snapshot_label: {snapshot_label}")
    lines.append(f"- 程序抓取时间 snapshot_time: {signal_data.get('snapshot_time', '')}")
    lines.append(f"- 数据源 source: {source_display}")
    lines.append(f"- 行情源时间 quote_time: {signal_data.get('quote_time') or 'UNKNOWN'}")
    if "quote_response_at" in signal_data:
        lines.append(f"- 行情响应实际接收时间 quote_observed_at: {signal_data['quote_observed_at']}")
        lines.append(f"- 行情响应 HTTP Date quote_response_at: {signal_data['quote_response_at']}")
    lines.append(f"- 行情延迟 quote_lag_sec: {signal_data.get('quote_lag_sec') if signal_data.get('quote_lag_sec') is not None else 'UNKNOWN'}")
    lines.append(f"- 新鲜度状态 freshness_status: {signal_data.get('freshness_status', 'UNKNOWN')}")
    lines.append(f"- 新鲜度说明 freshness_note: {signal_data.get('freshness_note', '')}")
    if "quote_time_valid_rows" in signal_data:
        lines.append(f"- 当日/有效报价时间: {signal_data.get('quote_time_same_day_rows', 0)}/{signal_data['quote_time_valid_rows']}")
    if "usable_quote_rows" in dq:
        lines.append(f"- 可用报价行/源行数: {dq['usable_quote_rows']}/{dq['row_count']}")
    for field, label in (("quote_exclusions", "排除报价"), ("missing_quote_fields", "缺失行情字段")):
        if counts := signal_data.get(field):
            lines.append(f"- {label}: " + "，".join(f"{key}={count}" for key, count in sorted(counts.items())))
    lines.append("")

    lines.append("## 市场环境")
    lines.append(_build_md_table(
        ["总成交额(亿)", "P99", "P99.5", "P99.8", "一层阈值(亿)", "分布基准"],
        [[
            mc.get("total_turnover_yi"),
            mc.get("p99_turnover_yi"),
            mc.get("p995_turnover_yi"),
            mc.get("p998_turnover_yi"),
            mc.get("layer1_threshold_yi"),
            mc.get("distribution_base", ""),
        ]],
    ))
    lines.append("")

    lines.append("## 数据源尝试")
    rows = []
    for a in attempts:
        rows.append([
            a.get("source", ""),
            _zh_bool(a.get("ok", False)),
            _zh_bool(a.get("quality_gate_passed", False)),
            a.get("row_count", 0),
            a.get("usable_quote_rows"),
            a.get("total_turnover_yi"),
            (a.get("critical_missing") or {}).get("code_or_name_missing_rate", 1.0),
            a.get("positive_turnover_coverage"),
            a.get("positive_volume_ratio_coverage"),
            round(float(a.get("elapsed_ms", 0.0) or 0.0) / 1000.0, 2),
            a.get("error", ""),
        ])
    lines.append(_build_md_table(
        ["数据源", "成功", "质量门", "源行数", "可用行数", "有效成交额(亿)", "代码/名称缺失率", "正成交额覆盖率", "量比覆盖率", "耗时(s)", "错误"],
        rows,
    ))
    lines.append("")

    lines.append("## Top 20 候选股")
    cand_rows = []
    for s in top20:
        breakdown = s.get("breakdown") if isinstance(s.get("breakdown"), dict) else {}
        memory = breakdown.get("core_memory") if isinstance(breakdown.get("core_memory"), dict) else {}
        memory_note = ""
        if memory:
            memory_note = f"{memory.get('last_seen_role', '')}@{memory.get('age_days', '')}d"
            if memory.get("quote_time") is None:
                memory_note += "（旧档逐行时钟缺失）"
        cand_rows.append([
            s.get("code", ""),
            s.get("name", ""),
            s.get("turnover_amount", 0.0),
            s.get("turnover_rate", 0.0),
            s.get("volume_ratio", 0.0),
            s.get("change_pct", 0.0),
            s.get("score", 0),
            breakdown.get("repeat_adjustment", 0),
            memory_note,
            s.get("price_pattern", ""),
        ])
    lines.append(_build_md_table(
        ["代码", "名称", "成交额(亿)", "换手率", "量比", "涨跌幅", "分数", "加减分", "核心记忆", "价格形态"],
        cand_rows,
    ))
    lines.append("")

    core_watchlist = list(signal_data.get("core_watchlist", []))
    lines.append("## 核心记忆观察")
    if core_watchlist:
        watch_rows = []
        for s in core_watchlist[:10]:
            memory = s.get("core_memory") if isinstance(s.get("core_memory"), dict) else {}
            watch_rows.append([
                s.get("code", ""),
                s.get("name", ""),
                s.get("score", 0),
                s.get("repeat_adjustment", 0),
                s.get("amount_ratio", 0.0),
                s.get("change_pct", 0.0),
                f"{memory.get('last_seen_role', '')}@{memory.get('age_days', '')}d",
                s.get("repeat_reason", ""),
            ])
        lines.append(_build_md_table(
            ["代码", "名称", "观察分", "加减分", "成交额/阈值", "涨跌幅", "核心记忆", "原因"],
            watch_rows,
        ))
    else:
        lines.append("- 暂无二线核心观察。")
    lines.append("")

    lines.append("## 选择说明")
    uni = dict(signal_data.get("uniqueness", {}))
    lines.append(f"- 唯一性状态: {_zh_uniqueness(uni.get('status', ''))}")
    lines.append(f"- 第一候选: {uni.get('top1_name', '')}({uni.get('top1', '')}) 成交额={uni.get('top1_amount', 0.0)}亿")
    ratio = uni.get("ratio")
    lines.append(f"- 集中度比例: {ratio if ratio is not None else 'N/A'}")
    lines.append("")

    lines.append("## 记忆风险提示")
    if cautions:
        lines.append(_build_md_table(
            ["代码", "名称", "提示"],
            [[x.get("code", ""), x.get("name", ""), _zh_note(x.get("note", ""))] for x in cautions],
        ))
    else:
        lines.append("- 暂无记忆风险提示。")
    lines.append("")

    lines.append("## 运维元数据")
    lines.append(f"- 数据结构版本: {signal_data.get('schema_version', SCHEMA_VERSION)}")
    lines.append(f"- 生成时间: {signal_data.get('generated_at', '')}")
    lines.append(f"- 信号ID: {signal_data.get('signal_id', '')}")
    lines.append(f"- JSON归档路径: {signal_data.get('archive_path', '')}")
    lines.append(f"- 报告归档路径: {signal_data.get('report_path', '')}")
    lines.append(f"- latest JSON路径: {signal_data.get('latest_json_path', '')}")
    lines.append(f"- latest 报告路径: {signal_data.get('latest_report_path', '')}")
    lines.append(f"- Telegram发送状态: {_zh_notify_status(signal_data.get('notify_status'))}")

    return "\n".join(lines).strip() + "\n"


def _build_telegram_caption(signal_data: dict[str, Any]) -> str:
    sig = _display_signal(signal_data)
    snapshot_type = str(signal_data.get("snapshot_type") or "final").upper()
    snapshot_label = str(signal_data.get("snapshot_label") or _snapshot_label(str(signal_data.get("snapshot_type") or "final")))
    freshness_status = str(signal_data.get("freshness_status") or "UNKNOWN")
    lag = signal_data.get("quote_lag_sec")
    lag_text = f"lag={lag}s {freshness_status}" if lag is not None else f"lag=UNKNOWN {freshness_status}"
    run_flags = []
    if signal_data.get("_stale"):
        run_flags.append("STALE")
    if (signal_data.get("data_quality") or {}).get("degraded_mode"):
        run_flags.append("DEGRADED")
    flag_text = f" [{' '.join(run_flags)}]" if run_flags else ""
    uni = signal_data.get("uniqueness", {}) or {}
    ratio = uni.get("ratio")
    ratio_text = "N/A" if ratio is None else f"{float(ratio):.2f}"
    adjusted = []
    for s in list(signal_data.get("layer2_candidates", []))[:8]:
        if not isinstance(s, dict):
            continue
        adj = int(s.get("repeat_adjustment", 0) or 0)
        memory = s.get("core_memory") if isinstance(s.get("core_memory"), dict) else {}
        if adj or memory:
            sign = "+" if adj > 0 else ""
            adjusted.append(f"{s.get('name', '')}{sign}{adj}")
        if len(adjusted) >= 2:
            break
    watched = []
    for s in list(signal_data.get("core_watchlist", []))[:2]:
        if isinstance(s, dict):
            watched.append(f"{s.get('name', '')}{s.get('score', 0)}")

    extra_lines = []
    if adjusted:
        extra_lines.append("Adj: " + ", ".join(adjusted))
    if watched:
        extra_lines.append("Watch: " + ", ".join(watched))
    extra_text = ("\n" + "\n".join(extra_lines)) if extra_lines else ""
    return (
        f"[Quant Herd {snapshot_type}]{flag_text} {sig} | {signal_data.get('date', '')}\n"
        f"{snapshot_label} | {lag_text}\n"
        f"Top1: {uni.get('top1_name', '')}({uni.get('top1', '')})\n"
        f"Amount: {float(uni.get('top1_amount', 0.0) or 0.0):.1f}亿 | Ratio: {ratio_text}"
        f"{extra_text}"
    )


def send_tg_document(signal_data: dict[str, Any], cfg: dict[str, Any], report_path: Path) -> dict[str, Any]:
    no_notify = str(os.environ.get("NO_NOTIFY", "")).strip() == "1" or str(os.environ.get("HERD_NO_NOTIFY", "")).strip() == "1"
    if no_notify:
        return {"ok": True, "skipped": True, "reason": "env_no_notify", "attempts": 0}

    auto_push = str(cfg.get("HERD_TG_AUTO_PUSH", "true")).strip().lower() in {"1", "true", "yes", "on"}
    if not auto_push:
        return {"ok": True, "skipped": True, "reason": "auto_push_disabled", "attempts": 0}

    token = str(cfg.get("TG_BOT_TOKEN", "")).strip()
    chat_id = str(cfg.get("TG_CHAT_ID", "")).strip()
    if not token or not chat_id:
        return {"ok": True, "skipped": True, "reason": "missing_token_or_chat", "attempts": 0}

    url = f"https://api.telegram.org/bot{token}/sendDocument"
    caption = _build_telegram_caption(signal_data)
    last_status: dict[str, Any] = {"reason": "not_attempted"}
    for attempt in range(1, 4):
        try:
            with report_path.open("rb") as fp:
                with httpx.Client(timeout=20.0) as client:
                    resp = client.post(
                        url,
                        data={"chat_id": chat_id, "caption": caption},
                        files={"document": (report_path.name, fp, "text/markdown")},
                    )
            if resp.status_code != 200:
                last_status = {
                    "reason": "http_status_non_200",
                    "http_status": resp.status_code,
                    "response_excerpt": resp.text[:200],
                }
            else:
                body = resp.json()
                if isinstance(body, dict) and body.get("ok", False):
                    result = body.get("result") if isinstance(body.get("result"), dict) else {}
                    return {
                        "ok": True,
                        "skipped": False,
                        "reason": "sent_document",
                        "attempts": attempt,
                        "message_id": result.get("message_id"),
                    }
                last_status = {"reason": "telegram_api_not_ok", "response_excerpt": str(body)[:200]}
        except Exception as exc:
            last_status = {"reason": type(exc).__name__, "error": _safe_error_text(exc)}
        log.warning("herd_tg_send_document_failed attempt=%d reason=%s", attempt, last_status.get("reason"))
    out = {"ok": False, "skipped": False, "attempts": 3}
    out.update(last_status)
    return out


def _cfg_bool(cfg: dict[str, Any], key: str, default: str = "true") -> bool:
    return str(cfg.get(key, default)).strip().lower() in {"1", "true", "yes", "on"}


def _feishu_error_status(reason: str, resp: httpx.Response | None = None, body: Any | None = None) -> dict[str, Any]:
    status: dict[str, Any] = {"reason": reason}
    if resp is not None:
        status["http_status"] = resp.status_code
    if isinstance(body, dict):
        status["api_code"] = body.get("code")
        status["api_msg"] = str(body.get("msg") or "")[:200]
    elif body is not None:
        status["response_excerpt"] = str(body)[:200]
    return status


def _get_feishu_tenant_access_token(client: httpx.Client, app_id: str, app_secret: str) -> tuple[str | None, dict[str, Any]]:
    try:
        resp = client.post(
            f"{FEISHU_API_BASE}/auth/v3/tenant_access_token/internal",
            json={"app_id": app_id, "app_secret": app_secret},
        )
        body = resp.json()
    except Exception as exc:
        return None, {"reason": type(exc).__name__, "error": _safe_error_text(exc)}
    if resp.status_code != 200:
        return None, _feishu_error_status("tenant_token_http_status_non_200", resp, body)
    if not isinstance(body, dict) or body.get("code") != 0:
        return None, _feishu_error_status("tenant_token_api_not_ok", resp, body)
    token = str(body.get("tenant_access_token") or "").strip()
    if not token:
        return None, _feishu_error_status("tenant_token_missing", resp, body)
    return token, {"reason": "tenant_token_ok"}


def send_feishu_document(signal_data: dict[str, Any], cfg: dict[str, Any], report_path: Path) -> dict[str, Any]:
    no_notify = str(os.environ.get("NO_NOTIFY", "")).strip() == "1" or str(os.environ.get("HERD_NO_NOTIFY", "")).strip() == "1"
    if no_notify:
        return {"ok": True, "skipped": True, "reason": "env_no_notify", "attempts": 0}

    if not _cfg_bool(cfg, "HERD_FEISHU_AUTO_PUSH", "true"):
        return {"ok": True, "skipped": True, "reason": "auto_push_disabled", "attempts": 0}

    app_id = str(cfg.get("FEISHU_APP_ID", "") or cfg.get("LARK_APP_ID", "")).strip()
    app_secret = str(cfg.get("FEISHU_APP_SECRET", "") or cfg.get("LARK_APP_SECRET", "")).strip()
    if not app_id or not app_secret:
        return {"ok": True, "skipped": True, "reason": "missing_app_credentials", "attempts": 0}

    receive_id = str(cfg.get("HERD_FEISHU_RECEIVE_ID", "") or cfg.get("FEISHU_RECEIVE_ID", "")).strip()
    receive_id_type = str(cfg.get("HERD_FEISHU_RECEIVE_ID_TYPE", "") or cfg.get("FEISHU_RECEIVE_ID_TYPE", "chat_id")).strip()
    if not receive_id:
        return {"ok": True, "skipped": True, "reason": "missing_receive_id", "attempts": 0}
    if receive_id_type not in {"open_id", "user_id", "union_id", "email", "chat_id"}:
        return {"ok": True, "skipped": True, "reason": "invalid_receive_id_type", "attempts": 0}

    last_status: dict[str, Any] = {"reason": "not_attempted"}
    for attempt in range(1, FEISHU_MAX_ATTEMPTS + 1):
        try:
            with httpx.Client(timeout=FEISHU_HTTP_TIMEOUT) as client:
                token, token_status = _get_feishu_tenant_access_token(client, app_id, app_secret)
                if not token:
                    last_status = token_status
                    continue

                headers = {"Authorization": f"Bearer {token}"}
                with report_path.open("rb") as fp:
                    upload_resp = client.post(
                        f"{FEISHU_API_BASE}/im/v1/files",
                        headers=headers,
                        data={"file_type": "stream", "file_name": report_path.name},
                        files={"file": (report_path.name, fp, "text/markdown")},
                    )
                upload_body = upload_resp.json()
                if upload_resp.status_code != 200:
                    last_status = _feishu_error_status("file_upload_http_status_non_200", upload_resp, upload_body)
                    continue
                if not isinstance(upload_body, dict) or upload_body.get("code") != 0:
                    last_status = _feishu_error_status("file_upload_api_not_ok", upload_resp, upload_body)
                    continue

                upload_data = upload_body.get("data") if isinstance(upload_body.get("data"), dict) else {}
                file_key = str(upload_data.get("file_key") or "").strip()
                if not file_key:
                    last_status = _feishu_error_status("file_key_missing", upload_resp, upload_body)
                    continue

                send_resp = client.post(
                    f"{FEISHU_API_BASE}/im/v1/messages",
                    params={"receive_id_type": receive_id_type},
                    headers=headers,
                    json={
                        "receive_id": receive_id,
                        "msg_type": "file",
                        "content": json.dumps({"file_key": file_key}, ensure_ascii=False),
                    },
                )
                send_body = send_resp.json()
                if send_resp.status_code != 200:
                    last_status = _feishu_error_status("message_send_http_status_non_200", send_resp, send_body)
                elif isinstance(send_body, dict) and send_body.get("code") == 0:
                    data = send_body.get("data") if isinstance(send_body.get("data"), dict) else {}
                    return {
                        "ok": True,
                        "skipped": False,
                        "reason": "sent_document",
                        "attempts": attempt,
                        "message_id": data.get("message_id"),
                        "receive_id_type": receive_id_type,
                    }
                else:
                    last_status = _feishu_error_status("message_send_api_not_ok", send_resp, send_body)
        except Exception as exc:
            last_status = {"reason": type(exc).__name__, "error": _safe_error_text(exc)}
    return {
        "ok": True,
        "skipped": True,
        "reason": "best_effort_failed",
        "attempts": FEISHU_MAX_ATTEMPTS,
        "last_reason": str(last_status.get("reason") or "unknown")[:120],
    }


def _finalize_signal_outputs(
    signal_data: dict[str, Any], cfg: dict[str, Any], output_profile: str = "final", *, off_session: bool = False,
) -> dict[str, Any]:
    if output_profile not in {"preview", "final"}:
        raise ValueError(f"invalid output_profile={output_profile}")

    defensive = is_defensive(signal_data)
    if defensive:
        signal_data.update(DEFENSE_FIELDS, signal="WAIT", position_pct=0)
    now = dt.datetime.now(MARKET_TZ)
    stamp = signal_data.get("generated_at" if off_session else "snapshot_time")
    day = str(stamp or now.date().isoformat())[:10]
    hhmmss = now.strftime("%H%M%S")
    safe_id = _sanitize_token_for_filename(str(signal_data.get("signal_id") or ""))

    if off_session:
        signal_archive_dir = report_archive_dir = DATA_DIR / "quant_herd" / "off_session" / output_profile / day
    elif output_profile == "preview":
        signal_archive_dir = DATA_DIR / "quant_herd" / "preview_signals" / day
        report_archive_dir = DATA_DIR / "quant_herd" / "preview_reports" / day
    else:
        signal_archive_dir = DATA_DIR / "quant_herd" / "signals" / day
        report_archive_dir = DATA_DIR / "quant_herd" / "reports" / day

    if output_profile == "preview" and not off_session and (
        signal_archive_dir.parts[-2] != "preview_signals" or report_archive_dir.parts[-2] != "preview_reports"
    ):
        raise RuntimeError("preview output profile resolved to authoritative final paths")

    signal_archive_path = _next_available_path(signal_archive_dir / f"{hhmmss}_{safe_id}.json")
    report_archive_path = _next_available_path(report_archive_dir / f"{hhmmss}_{safe_id}.md")

    signal_data["archive_path"] = str(signal_archive_path)
    signal_data["latest_json_path"] = str(signal_archive_dir / "latest.json")
    signal_data["latest_report_path"] = str(report_archive_dir / "latest.md")

    signal_data["report_path"] = str(report_archive_path)
    if off_session:
        signal_data["notify_status"] = {"ok": True, "skipped": True, "reason": "outside_trading_session", "attempts": 0}
    report_md = build_markdown_report(signal_data)
    final_report_path = _exclusive_write_text(report_archive_path, report_md)
    signal_data["report_path"] = str(final_report_path)

    if not off_session:
        signal_data["notify_status"] = send_tg_document(signal_data, cfg, final_report_path)
        try:
            send_feishu_document(signal_data, cfg, final_report_path)
        except Exception:
            pass
    report_md = build_markdown_report(signal_data)
    _atomic_write_text(final_report_path, report_md)

    signal_data["archive_path"] = str(signal_archive_path)
    final_signal_path = _exclusive_write_json(signal_archive_path, signal_data)
    signal_data["archive_path"] = str(final_signal_path)

    _atomic_write_json(Path(signal_data["latest_json_path"]), signal_data)
    _atomic_write_text(Path(signal_data["latest_report_path"]), report_md)

    if output_profile == "final":
        _atomic_write_json(SIGNAL_PATH, signal_data)
        if not off_session and not defensive:
            _atomic_write_json(STATE_PATH, signal_data.get("_state", {}))
    return signal_data


def _latest_final_signal(trading_day: dt.date, now: dt.datetime) -> dict[str, Any] | None:
    cutoff = PITCutoff(now)
    archive = DATA_DIR / "quant_herd" / "signals" / trading_day.isoformat()
    # A failed rerun can replace latest.json while the valid immutable archive remains.
    latest, *immutable = _archive_paths(archive)
    for path in (latest, SIGNAL_PATH, *immutable):
        if path != SIGNAL_PATH and path.is_symlink():
            continue
        raw = read_pit_json(path, _HERD_CLOCK_FIELDS)
        if not _authoritative_snapshot(raw) or not {"freshness_status", "data_quality"} <= raw.keys() or _archive_candidates(raw) is None:
            continue
        evidence = _snapshot_pit(raw, cutoff, day=trading_day, archive_name=path.name if path != SIGNAL_PATH else None)
        if evidence is None:
            continue
        _, clocks, evidence_cutoff = evidence
        if "_state" in raw and _validated_state(raw["_state"], evidence_cutoff, day=trading_day) is None:
            continue
        if not {"snapshot_time", "quote_time"} <= clocks.keys():
            continue
        if clocks["snapshot_time"].instant.time() < _MARKET_CLOSE:
            continue
        signal = _normalize_signal(raw, trading_day, 0, True)
        candidates = signal["layer2_candidates"]
        if signal["_stale"] or signal["signal"] != raw.get("signal") or not isinstance(raw.get("layer2_candidates"), list):
            continue
        if len(candidates) != len(raw["layer2_candidates"]) or any(
            candidate["latest_price"] <= 0 or type(item.get("score")) is not int
            for candidate, item in zip(candidates, raw["layer2_candidates"])
        ):
            continue
        if signal["signal"] in {"ENTRY", "SWITCH"} and not candidates:
            continue
        if any(signal[key] != raw.get(key, []) for key in ("holding", "prev_holding")):
            continue
        if any(not isinstance(raw.get(key, {}), dict) for key in ("market_context", "uniqueness")):
            continue
        if any(
            not isinstance(raw.get(key, []), list) or any(not isinstance(item, dict) for item in raw.get(key, []))
            for key in ("core_watchlist", "_source_attempts")
        ):
            continue
        return raw
    return None


def _finish_off_session(
    now: dt.datetime, trading_day: dt.date | None, historical: dict[str, Any] | None,
    state: dict[str, Any], cfg: dict[str, Any], snapshot_type: str,
) -> dict[str, Any]:
    generated_at = now.strftime("%Y-%m-%d %H:%M:%S")
    if historical:
        day = trading_day.isoformat()
        reason = "previous_trading_day_signal" if trading_day < now.date() else "closing_signal_reused"
        result = dict(historical, date=day, trading_day=day, prev_signal_before_stale=historical["signal"])
    else:
        reason = "missing_latest_trading_day_signal" if trading_day else "unsupported_calendar_year"
        result = {
            "date": now.date().isoformat(),
            "trading_day": None,
            "expected_trading_day": trading_day.isoformat() if trading_day else None,
            "signal_id": str(uuid.uuid4())[:8],
            "holding": [],
            "prev_holding": [],
            "layer2_candidates": [],
            "core_watchlist": [],
            "uniqueness": apply_uniqueness([]),
            "_source": "snapshot_fallback",
            "data_quality": {"quality_gate_passed": False},
        }
    result.update(
        schema_version=SCHEMA_VERSION,
        snapshot_type=snapshot_type,
        snapshot_label="历史收盘信号" if historical else "缺少有效收盘信号",
        signal="WAIT",
        generated_at=generated_at,
        freshness_status="STALE",
        _stale=True,
        _stale_reason=reason,
        _stale_at=generated_at,
        _state=state,
    )
    return _finalize_signal_outputs(result, cfg, output_profile=snapshot_type, off_session=True)


def _day_baseline(state: dict[str, Any], cached: dict[str, Any], today: str) -> dict[str, Any]:
    if state.get("last_updated") != today:
        return state
    day_index = int(state.get("day_index", 0) or 0)
    before = state.get("_pre_day_state")
    required_types = {
        "last_updated": str, "holding": list, "prev_signal": str, "last_exit": dict,
        "recent_l2_history": list, "day_index": int, "core_memory": dict,
    }
    if (
        isinstance(before, dict)
        and all(isinstance(before.get(key), kind) for key, kind in required_types.items())
        and before["last_updated"] != today
        and before["day_index"] == day_index - 1
    ):
        return before

    # Legacy same-day snapshots can recover the prior holding and warning, but may have replaced prior memory events.
    history = state.get("recent_l2_history")
    last_exit = state.get("last_exit")
    return {
        "last_updated": "",
        "holding": cached.get("prev_holding", state.get("holding")),
        "prev_signal": cached.get("prev_signal", "HOLD"),
        "last_exit": {code: index for code, index in last_exit.items() if to_float(index) < day_index}
        if isinstance(last_exit, dict) else {},
        "recent_l2_history": history[:-1] if isinstance(history, list) else [],
        "day_index": max(0, day_index - 1),
        "core_memory": state.get("core_memory"),
    }


def run_daily(snapshot_type: str = "final", force: bool = False) -> dict[str, Any]:
    if snapshot_type not in {"preview", "final"}:
        raise ValueError(f"invalid snapshot_type={snapshot_type}")
    cfg = load_runtime_config()
    with open(LOCK_PATH, "w", encoding="utf-8") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)

        started_at = dt.datetime.now(MARKET_TZ)
        cutoff = PITCutoff(started_at)
        run_day = started_at.date()
        today = run_day.isoformat()
        cached, state = _load_snapshot_and_state(cutoff)
        clock = started_at.time()
        trading_day = is_cn_trading_day(run_day)
        if trading_day and clock >= HERD_FINAL_WINDOW_END and not force:
            historical = _latest_final_signal(run_day, started_at)
            return _finish_off_session(started_at, run_day, historical, state, cfg, snapshot_type)
        if not trading_day or clock < _MARKET_OPEN or _LUNCH_START < clock < _LUNCH_END:
            try:
                previous_day = prev_cn_trading_days(run_day, 1)[0] if is_supported_year(run_day.year) else None
            except CalendarYearUnsupported:
                previous_day = None
            historical = _latest_final_signal(previous_day, started_at) if previous_day else None
            return _finish_off_session(started_at, previous_day, historical, state, cfg, snapshot_type)

        closing_run = clock >= _MARKET_CLOSE
        if (
            snapshot_type == "final" and not force and state.get("last_updated") == today
            and cutoff.check(cached.get("trading_day"), day=run_day, date_label=True)
            and (not closing_run or (
                (cached_snapshot := cutoff.check(cached.get("snapshot_time"), day=run_day)) is not None
                and cached_snapshot.instant.time() >= _MARKET_CLOSE
            ))
            and rolling_final_visible(cached, cutoff.instant)
        ):
            if read_pit_json(STATE_PATH, _HERD_CLOCK_FIELDS) != state:
                _atomic_write_json(STATE_PATH, state)
            return cached
        source_rows, source_name, source_attempts, eastmoney_partial, _ = fetch_market_snapshot_with_fallback()
        snapshot_dt = dt.datetime.now(MARKET_TZ)
        today = snapshot_dt.date().isoformat()
        freshness_metadata, usable = _quote_snapshot(source_rows, snapshot_dt)
        rolling = "quote_response_at" in freshness_metadata
        quote_blocked = (freshness_metadata.get("quote_status") == QUOTE_STALE_BLOCKED
                         or (rolling and (snapshot_type != "final" or freshness_metadata.get("quote_source") != source_name))
                         or any(attempt.get("quote_status") == QUOTE_STALE_BLOCKED for attempt in source_attempts))
        all_stocks_by_code = _quotes_by_code(usable)
        all_stocks = list(all_stocks_by_code.values())
        scorable = {
            code: stock for code, stock in all_stocks_by_code.items()
            if _archive_code(code) and all(stock[field] is not None for field in _QUOTE_PRECISION)
        }
        observed = PITCutoff(snapshot_dt)
        accepted_attempt = next(
            (a for a in reversed(source_attempts) if a.get("source") == source_name and a.get("quality_gate_passed")),
            {},
        )
        source_defensive = is_defensive(accepted_attempt)
        source_attempts = _attach_freshness_to_attempts(source_attempts, source_name, freshness_metadata)
        snapshot_fields = {
            "snapshot_type": snapshot_type,
            "snapshot_label": _snapshot_label(snapshot_type),
            "source": source_name or "snapshot_fallback",
            **freshness_metadata,
        }

        if "gate_profile" in accepted_attempt:
            accepted_attempt.update(_build_source_attempt(
                source_name, True, "", source_rows, accepted_attempt["gate_profile"],
                gated=(freshness_metadata, all_stocks),
            ))
        data_quality = {
            "accepted_source": source_name or "snapshot_fallback",
            "quality_gate_passed": accepted_attempt.get("quality_gate_passed", False),
            "row_count": int(accepted_attempt.get("row_count", 0) or 0),
            "usable_quote_rows": len(all_stocks),
            "total_turnover_yi": None,
            "positive_turnover_coverage": round(
                sum(stock["turnover_amount"] is not None and stock["turnover_amount"] > 0 for stock in all_stocks)
                / len(all_stocks), 6,
            ) if all_stocks else None,
            "source_attempts": source_attempts,
            "field_repair_counts": dict(Counter(
                field for stock in all_stocks for field, source in stock.get("_field_sources", {}).items()
                if source in {"eastmoney_partial_repair", "tencent_repair"}
            )),
            "degraded_mode": accepted_attempt.get("gate_profile") == "degraded" or source_name not in {
                TENCENT_GENERATED_SOURCE, TENCENT_DIRECTED_SOURCE, "eastmoney_push2delay", "eastmoney_push2_follow_redirects",
            },
            "eastmoney_partial_available": bool(eastmoney_partial and eastmoney_partial.get("map")),
        }

        notify_pending = {"ok": False, "skipped": False, "reason": "not_sent_yet"}

        def finish_fallback(reason: str | None = None) -> dict[str, Any]:
            if closing_run and not force and reason in {None, "stale_quote_time", "missing_quote_time"}:
                historical = _latest_final_signal(snapshot_dt.date(), started_at)
                if historical:
                    return _finish_off_session(snapshot_dt, snapshot_dt.date(), historical, state, cfg, snapshot_type)
            stale_state = dict(state, last_updated=str(state.get("last_updated", "")))
            fallback = build_dual_failure_fallback(today, stale_state, source_attempts, data_quality, cached)
            fallback.update(snapshot_fields, notify_status=notify_pending)
            if reason:
                fallback["_stale_reason"] = reason
            if closing_run:
                fallback.update(
                    date=today, trading_day=None, expected_trading_day=today, freshness_status="STALE",
                )
            return _finalize_signal_outputs(fallback, cfg, output_profile=snapshot_type)

        if quote_blocked:
            snapshot_fields.update(quote_status=QUOTE_STALE_BLOCKED, freshness_status="STALE", freshness_note=QUOTE_STALE_BLOCKED)
            data_quality["quality_gate_passed"] = False
            return finish_fallback(QUOTE_STALE_BLOCKED)
        if not all_stocks or snapshot_fields["freshness_status"] not in HERD_USABLE_QUOTE or observed.day != run_day:
            reason = ("missing_quote_time" if snapshot_fields["freshness_status"] == "UNKNOWN" else "stale_quote_time") if source_rows else None
            return finish_fallback(reason)
        if not data_quality["quality_gate_passed"]:
            return finish_fallback()
        if source_defensive or is_defensive(data_quality, snapshot_fields, accepted_attempt):
            return finish_fallback("degraded_source" if data_quality["degraded_mode"] else "defensive_source")

        baseline = _day_baseline(state, cached, today)
        holding = list(baseline["holding"]) if isinstance(baseline.get("holding"), list) else []
        if any(code not in scorable for code in holding):
            snapshot_fields.update(freshness_status="STALE", freshness_note="holding_quote_unavailable")
            return finish_fallback("holding_quote_unavailable")
        prev_signal = str(baseline.get("prev_signal", "WAIT"))
        last_exit = baseline.get("last_exit")
        last_exit = dict(last_exit) if isinstance(last_exit, dict) else {}
        recent_l2_history = baseline.get("recent_l2_history")
        if not isinstance(recent_l2_history, list):
            recent_l2_history = []
        day_index_raw = int(baseline.get("day_index", 0) or 0)
        day_index = day_index_raw + 1
        baseline_day = cutoff.check(baseline.get("last_updated"), date_label=True)
        if baseline_day is None and state.get("last_updated") == today:
            baseline_day = run_day - dt.timedelta(days=1)
        core_memory = _normalize_core_memory(baseline.get("core_memory"), day_index_raw, cutoff, through=baseline_day)
        if not core_memory:
            core_memory = _bootstrap_core_memory_from_signals(day_index_raw, as_of=cutoff, through=run_day - dt.timedelta(days=1))
        pre_day_state = {
            "last_updated": str(baseline.get("last_updated", "") or ""),
            "holding": holding,
            "prev_signal": prev_signal,
            "last_exit": last_exit.copy(),
            "recent_l2_history": recent_l2_history,
            "day_index": day_index_raw,
            "core_memory": _normalize_core_memory(core_memory, day_index_raw, cutoff, through=baseline_day),
        }
        if "updated_at" in baseline:
            pre_day_state["updated_at"] = baseline["updated_at"]

        hs300_codes = load_hs300_codes()
        market_context = compute_market_context(all_stocks, hs300_codes)
        data_quality["total_turnover_yi"] = market_context["total_turnover_yi"]
        layer1_threshold = market_context["layer1_threshold_yi"]
        layer1 = [
            stock for code, stock in scorable.items()
            if stock["turnover_amount"] >= layer1_threshold and code not in hs300_codes
        ]

        recent_l2_counts: dict[str, int] = {}
        for day_codes in recent_l2_history[-10:]:
            for code in day_codes:
                recent_l2_counts[code] = recent_l2_counts.get(code, 0) + 1

        scored = []
        for s in layer1:
            rs = score_stock(
                s,
                recent_l2_counts,
                core_memory=core_memory,
                day_index=day_index,
                layer1_threshold=layer1_threshold,
            )
            if rs["score"] is not None and rs["score"] >= SCORE_THRESHOLD:
                scored.append(rs)

        uni = apply_uniqueness(scored)
        scored_codes = {s["code"] for s in scored}
        core_watchlist = []
        for code in core_memory:
            if code in scored_codes or code in hs300_codes:
                continue
            stock = scorable.get(code)
            if stock is None:
                continue
            amount_ratio = stock["turnover_amount"] / layer1_threshold
            if amount_ratio < CORE_WATCH_MIN_AMOUNT_RATIO:
                continue
            watched = score_stock(
                stock,
                recent_l2_counts,
                core_memory=core_memory,
                day_index=day_index,
                layer1_threshold=layer1_threshold,
            )
            if watched["score"] is not None and watched["score"] >= CORE_WATCH_MIN_SCORE:
                core_watchlist.append(watched)
        core_watchlist = sorted(
            core_watchlist,
            key=lambda x: (int(x.get("score", 0) or 0), float(x.get("turnover_amount", 0.0) or 0.0)),
            reverse=True,
        )

        old_holding = list(holding)
        signal, holding = determine_signal(uni, scored, holding, prev_signal, last_exit, day_index, cooldown_days=3)

        if signal in {"EXIT_ALL", "SWITCH"} and old_holding:
            for code in old_holding:
                if code not in holding:
                    last_exit[code] = day_index

        day_l2_codes = [s.get("code", "") for s in scored if s.get("code")]
        recent_l2_history = recent_l2_history[-14:] + [day_l2_codes]

        top1_code = str(uni.get("top1") or "")
        top2_code = str(uni.get("top2") or "")
        holding_set = {str(x).strip() for x in holding if str(x).strip()}
        for s in scored:
            code = str(s.get("code") or "").strip()
            role = "candidate"
            if code in holding_set:
                role = "holding"
            elif code == top1_code:
                role = "top1"
            elif code == top2_code:
                role = "top2"
            _remember_core_event(
                core_memory,
                s,
                role=role,
                today=today,
                day_index=day_index,
                layer1_threshold=layer1_threshold,
                observed=observed.instant,
            )
        holding_quotes = []
        for code in holding:
            if code in scored_codes:
                continue
            stock = scorable.get(code)
            if stock is None:
                continue
            held_score = score_stock(
                stock,
                recent_l2_counts,
                core_memory=core_memory,
                day_index=day_index,
                layer1_threshold=layer1_threshold,
            )
            if held_score["score"] is not None:
                holding_quotes.append(_serialize_signal_stock(held_score))
                _remember_core_event(core_memory, held_score, role="holding", today=today, day_index=day_index,
                                     layer1_threshold=layer1_threshold, observed=observed.instant)
        core_memory = _normalize_core_memory(core_memory, day_index, observed)

        state_out = {
            "last_updated": today,
            "updated_at": snapshot_dt.isoformat(),
            "holding": holding,
            "prev_signal": signal,
            "last_exit": last_exit,
            "recent_l2_history": recent_l2_history,
            "core_memory": core_memory,
            "day_index": day_index,
            "_pre_day_state": pre_day_state,
        }

        layer2_for_signal = sorted(scored, key=lambda x: x.get("turnover_amount", 0.0), reverse=True)
        signal_data = {
            "schema_version": SCHEMA_VERSION,
            **snapshot_fields,
            "date": today,
            "trading_day": today,
            "signal_id": str(uuid.uuid4())[:8],
            "generated_at": snapshot_fields["snapshot_time"],
            "signal": "WAIT" if snapshot_type == "preview" else signal,
            "holding": holding,
            "prev_holding": old_holding,
            "layer2_candidates": [_serialize_signal_stock(s) for s in layer2_for_signal],
            "holding_quotes": holding_quotes,
            "core_watchlist": [_serialize_signal_stock(s) for s in core_watchlist[:20]],
            "uniqueness": uni,
            "prev_signal": prev_signal,
            "strategy_version": "V4-core-memory",
            "_source": source_name,
            "_source_attempts": source_attempts,
            "_stale": False,
            "_state": state_out,
            "market_context": market_context,
            "data_quality": data_quality,
            "notify_status": notify_pending,
        }
        return _finalize_signal_outputs(signal_data, cfg, output_profile=snapshot_type)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot-type", choices=["preview", "final"], default="final")
    parser.add_argument("--force", action="store_true")
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    args = parse_args()
    try:
        result = run_daily(snapshot_type=args.snapshot_type, force=args.force)
        status = "STALE" if result.get("_stale") else result.get("freshness_status", "UNKNOWN")
        print(
            f"Snapshot: {result.get('snapshot_type', args.snapshot_type)} | Status: {status}"
            f" | Signal date: {result.get('trading_day') or 'none'} | Signal: {_display_signal(result)}"
            f" | Holding: {result.get('holding', [])} | L2: {len(result.get('layer2_candidates', []))}"
        )
        if result.get("_stale"):
            print(f"STALE reason: {result.get('_stale_reason')}")
        if result.get("trading_day") and result.get("prev_signal_before_stale"):
            print(f"Archived signal: {result['prev_signal_before_stale']}")
        if "expected_trading_day" in result:
            print(f"Expected trading day: {result['expected_trading_day'] or 'unknown'}")
            raise SystemExit(1)
        raise SystemExit(0)
    except Exception as exc:
        log.exception("quant_herd_daily failed: %s", exc)
        raise SystemExit(1)
