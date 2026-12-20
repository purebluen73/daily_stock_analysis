from __future__ import annotations

import datetime as dt
import json
import logging
import math
import os
from collections.abc import Callable
from functools import lru_cache, partial
from pathlib import Path
from typing import Any

from core.daemon_pit import HERD_CLOCK_FIELDS, PITCutoff, PITSource, visible_at
from core.risk_control import _unique_json_object, finite_number
from core.run_quality import DEFENSE_FIELDS, is_defensive
from core.stock_lists import parse_stock_list, stock_code
from core.trading_calendar import MARKET_TZ, is_cn_trading_day, is_supported_year, supported_years

try:
    import core.ledger_pit as ledger_pit
except ModuleNotFoundError as exc:
    if exc.name != "core.ledger_pit":
        raise
    ledger_pit = None

log = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
SIGNAL_PATH = DATA_DIR / "quant_herd_signal.json"
_SIGNAL_VALUES = frozenset({"WAIT", "ENTRY", "HOLD", "SWITCH", "EXIT_WARNING", "EXIT_ALL"})
_RISK_SIGNALS = frozenset({"ENTRY", "SWITCH"})
_SUPPORTED_SCHEMAS = frozenset({1, 2, 3})
_HERD_QUOTE_BINDING_FIELDS = ("quote_observed_at", "quote_response_at", "quote_source")
_HERD_PIT_FIELDS = (*HERD_CLOCK_FIELDS, *_HERD_QUOTE_BINDING_FIELDS)


def _calendar_index() -> dict[dt.date, tuple[int, int]]:
    index = {}
    previous_year = start_year = day_count = 0
    one_day = dt.timedelta(days=1)
    for year in supported_years():
        if year != previous_year + 1:
            start_year, day_count = year, 0
        day = dt.date(year, 1, 1)
        while day.year == year:
            day_count += is_cn_trading_day(day)
            index[day] = (start_year, day_count)
            day += one_day
        previous_year = year
    return index


_TRADING_DAY_INDEX = _calendar_index()


def cn_trading_days_between(start_day: dt.date, end_day: dt.date) -> int | None:
    start = _TRADING_DAY_INDEX.get(start_day)
    end = _TRADING_DAY_INDEX.get(end_day)
    if start_day > end_day or start is None or end is None or start[0] != end[0]:
        return None
    return end[1] - start[1]


def _safe_text(value: Any, default: str = "") -> str:
    return str(value or "").strip() or default


def _safe_float(value: Any, default: float = 0.0) -> float:
    if isinstance(value, bool):
        return default
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return number if math.isfinite(number) else default


def _dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _quality_passed(value: Any) -> bool:
    return isinstance(value, dict) and value.get("quality_gate_passed", True) is True


def _source_attempts(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    return [
        {"source": _safe_text(item.get("source")), "ok": bool(item.get("ok")), "error": _safe_text(item.get("error"))}
        for item in value if isinstance(item, dict)
    ]


def _rounded(value: object, digits: int) -> float | None:
    number = finite_number(value, text=True)
    return round(number, digits) if number is not None else None


def _layer2(value: Any) -> tuple[dict[str, dict[str, Any]], set[str], set[str]]:
    candidates: dict[str, dict[str, Any]] = {}
    prices: dict[str, float] = {}
    conflicts: set[str] = set()
    invalid_scores: set[str] = set()
    if not isinstance(value, list):
        return candidates, conflicts, invalid_scores
    for item in value:
        code = stock_code(item.get("code")) if isinstance(item, dict) else ""
        if not code:
            continue
        price = _safe_float(item.get("latest_price"))
        if code in candidates:
            if prices[code] > 0 and price > 0 and price != prices[code]:
                conflicts.add(code)
            if price <= 0 or prices[code] > 0:
                continue
        prices[code] = price
        score = finite_number(item.get("score"), text=True)
        if score is None and "score" in item:
            invalid_scores.add(code)
        else:
            invalid_scores.discard(code)
        candidates[code] = {
            "code": code,
            "name": _safe_text(item.get("name")),
            "latest_price": _rounded(item.get("latest_price"), 3),
            "turnover_amount": _rounded(item.get("turnover_amount"), 2),
            "turnover_rate": _rounded(item.get("turnover_rate"), 2),
            "float_cap": _rounded(item.get("float_cap"), 2),
            "volume_ratio": _rounded(item.get("volume_ratio"), 2),
            "change_pct": _rounded(item.get("change_pct"), 2),
            "price_pattern": _safe_text(item.get("price_pattern")),
            "score": int(score) if score is not None else None,
            "breakdown": _dict(item.get("breakdown")),
            **{field: item[field] for field in ("quote_time", "repair_quote_times", *_HERD_QUOTE_BINDING_FIELDS)
               if field in item},
        }
    return candidates, conflicts, invalid_scores


def _supported_schema(version: Any) -> bool:
    return type(version) is int and version in _SUPPORTED_SCHEMAS


def _normalize_signal(
    raw: dict[str, Any], today: dt.date, max_days: int, exists: bool,
) -> dict[str, Any]:
    date_text = _safe_text(raw.get("date"))
    trading_day = _safe_text(raw.get("trading_day"), "" if "expected_trading_day" in raw else date_text)
    signal_raw = str(raw.get("signal", "WAIT")).strip().upper()
    raw_snapshot_type = raw.get("snapshot_type", "")
    snapshot_type = raw_snapshot_type.strip().lower() if isinstance(raw_snapshot_type, str) else ""
    schema_version = raw.get("schema_version", 1)
    data_quality = raw.get("data_quality", {})
    holding = list(parse_stock_list(raw.get("holding")).codes)
    raw_candidates = raw.get("layer2_candidates")
    candidates, conflicts, invalid_scores = _layer2(raw_candidates)
    holding_quotes, held_conflicts, held_invalid_scores = _layer2(raw.get("holding_quotes"))
    target = holding[0] if holding else ""
    reasons = []
    age = None

    if not exists:
        reasons.append("missing_signal_file")
    if raw.get("_stale") or raw.get("stale"):
        reasons.append("source_stale_flag")
    if not isinstance(raw_snapshot_type, str) or snapshot_type not in ("", "preview", "final"):
        reasons.append("invalid_snapshot_type")
    if snapshot_type == "preview":
        reasons.append("preview_snapshot_not_authoritative")
    if not _supported_schema(schema_version):
        reasons.append("unsupported_schema_version")
    if signal_raw not in _SIGNAL_VALUES:
        reasons.append("invalid_signal")
    if not _quality_passed(data_quality):
        reasons.append("quality_gate_failed")
    if _safe_text(raw.get("freshness_status")).upper() == "STALE":
        reasons.append("stale_quote_time")
    if target in conflicts or target in held_conflicts:
        reasons.append("conflicting_duplicate_candidate")
    if signal_raw in _RISK_SIGNALS:
        if not target:
            reasons.append("missing_valid_holding")
        elif (raw_candidates is not None and not isinstance(raw_candidates, list)) or (
            (raw_candidates or holding_quotes)
            and ((candidates.get(target) or holding_quotes.get(target, {})).get("latest_price") or 0) <= 0
        ):
            reasons.append("missing_or_invalid_target_candidate")
        elif target in invalid_scores or target in held_invalid_scores:
            reasons.append("invalid_target_score")

    try:
        day = dt.date.fromisoformat(trading_day)
    except ValueError:
        day = None
    if day is None or day.isoformat() != trading_day:
        reasons.append("missing_or_invalid_trading_day")
    else:
        if day > today:
            reasons.append("future_trading_day")
        if not is_supported_year(day.year) or not is_supported_year(today.year):
            reasons.append("unsupported_calendar_year")
        elif day <= today:
            age = cn_trading_days_between(day, today)
            if age is None:
                reasons.append("unsupported_calendar_year")
            elif not is_cn_trading_day(day):
                reasons.append("non_trading_day")
            elif age > max_days:
                reasons.append(f"exceed_max_staleness:{age}>{max_days}")

    if not reasons and is_defensive(raw):
        reasons.append("defensive_run_quality")
    stale = bool(reasons)
    signal = signal_raw
    if snapshot_type == "preview" or signal not in _SIGNAL_VALUES or (stale and signal in _RISK_SIGNALS):
        signal = "WAIT"
    if stale:
        log.warning("herd_signal_stale: signal=%s reasons=%s", signal_raw, ",".join(reasons))

    return {
        **(DEFENSE_FIELDS if stale else {}),
        "date": date_text,
        "trading_day": trading_day,
        "generated_at": _safe_text(raw.get("generated_at")),
        "signal_id": _safe_text(raw.get("signal_id")),
        "schema_version": schema_version,
        "snapshot_type": snapshot_type,
        "signal": signal,
        "holding": holding,
        "prev_holding": list(parse_stock_list(raw.get("prev_holding")).codes),
        "layer2_candidates": list(candidates.values()),
        **({"holding_quotes": list(holding_quotes.values())} if holding_quotes else {}),
        "uniqueness": _dict(raw.get("uniqueness")),
        "data_quality": _dict(data_quality),
        "prev_signal": _safe_text(raw.get("prev_signal"), "WAIT"),
        "strategy_version": _safe_text(raw.get("strategy_version"), "V3"),
        "_source": _safe_text(raw.get("_source"), "unknown"),
        "_source_attempts": _source_attempts(raw.get("_source_attempts")),
        "_stale": stale,
        "_stale_reason": _safe_text(raw.get("_stale_reason"), ";".join(reasons)),
        "_stale_at": _safe_text(raw.get("_stale_at")),
        "stale": stale,
        "active": not stale and signal != "WAIT",
        "meta": {
            "exists": exists,
            "max_staleness_days": max_days,
            "trading_days_old": age,
            "stale_reasons": reasons,
            "signal_raw": signal_raw,
            "stale_signal_downgraded": stale and signal != signal_raw,
        },
    }


def _copy_mapping(copy: Callable, nested: list) -> dict:
    result = copy()
    for key, copier in nested:
        result[key] = copier()
    return result


def _snapshot_copier(value: Any) -> Callable[[], Any]:
    if isinstance(value, dict):
        copy = value.copy
        nested = [(key, _snapshot_copier(item)) for key, item in value.items() if isinstance(item, (dict, list))]
        return partial(_copy_mapping, copy, nested) if nested else copy
    if isinstance(value, list):
        if any(isinstance(item, (dict, list)) for item in value):
            copies = [_snapshot_copier(item) for item in value]
            return lambda: [copier() for copier in copies]
        return value.copy
    return lambda: value


@lru_cache(maxsize=32)
def _resolve_signal_path(path: str, identity: tuple[int, int, int]) -> str:
    return os.path.realpath(path)


def _snapshot_rows(raw: dict) -> tuple[dict, dict[str, str], str]:
    if ledger_pit is None:
        return raw, {}, "missing_herd_quote_validator"

    snapshot = raw.get("snapshot_time")
    status = ledger_pit.herd_row_quote(raw, snapshot).status
    if status not in {"OK", "WARN"}:
        reason = "missing_snapshot_quote_time" if status == "UNKNOWN" else "stale_snapshot_quote_time"
        return raw, {}, reason
    if "freshness_status" in raw and _safe_text(raw["freshness_status"]).upper() not in {"OK", "WARN"}:
        return raw, {}, "invalid_freshness_status"

    codes = parse_stock_list(raw.get("holding", []))
    if not codes.valid or not parse_stock_list(raw.get("prev_holding", [])).valid:
        return raw, {}, "invalid_stock_list"
    held = set(codes.codes)
    accepted: dict[str, dict[str, dict]] = {"layer2_candidates": {}, "holding_quotes": {}}
    excluded: dict[str, str] = {}
    seen: set[str] = set()
    for field, candidates in accepted.items():
        rows = raw.get(field, [])
        if not isinstance(rows, list):
            return raw, {}, "invalid_stock_list"
        for row in rows:
            code = stock_code(row.get("code")) if isinstance(row, dict) else ""
            if not code or (field == "holding_quotes" and code not in held):
                return raw, {}, "invalid_stock_list"
            if code in seen:
                excluded[code] = "duplicate_candidate"
                for previous in accepted.values():
                    previous.pop(code, None)
                continue
            seen.add(code)
            repairs = row.get("repair_quote_times", ())
            if not isinstance(repairs, (list, tuple)) or any(not isinstance(item, str) for item in repairs):
                excluded[code] = "invalid_candidate_provenance"
                continue
            quote = ledger_pit.herd_row_quote(row, snapshot)
            if quote.status not in {"OK", "WARN"} or quote.stamp is None:
                excluded[code] = "missing_candidate_quote_time" if quote.status == "UNKNOWN" else "stale_candidate_quote_time"
                continue
            price = _rounded(row.get("latest_price"), 3)
            score = finite_number(row.get("score"), text=True)
            if price is None or price <= 0 or score is None or not score.is_integer():
                excluded[code] = "missing_or_invalid_candidate_metrics"
                continue
            candidates[code] = dict(row, code=code, quote_time=quote.stamp.local_text())

    qualified = accepted["layer2_candidates"].keys() | accepted["holding_quotes"].keys()
    missing = held - qualified
    for code in sorted(missing):
        excluded.setdefault(code, "missing_holding_quote")
    projected = raw | {field: list(rows.values()) for field, rows in accepted.items()}
    uniqueness = _dict(raw.get("uniqueness"))
    layer2 = accepted["layer2_candidates"]
    if (excluded or stock_code(uniqueness.get("top1")) not in layer2
            or (uniqueness.get("top2") and stock_code(uniqueness["top2"]) not in layer2)):
        projected["uniqueness"] = {}
    return projected, excluded, "holding_candidate_unavailable" if missing else ""


def _has_snapshot_clocks(raw: dict) -> bool:
    if ledger_pit is None or any(field in raw for field in _HERD_PIT_FIELDS) or "holding_quotes" in raw:
        return True
    rows = raw.get("layer2_candidates")
    fields = (*ledger_pit.HERD_QUOTE_CLOCK_FIELDS, *_HERD_QUOTE_BINDING_FIELDS, "repair_quote_times")
    return isinstance(rows, list) and any(isinstance(row, dict) and any(field in row for field in fields) for row in rows)


def _mark_stale(result: dict, reason: str) -> None:
    result.update(DEFENSE_FIELDS, active=False, stale=True, _stale=True, _stale_reason=reason)
    result["meta"]["stale_reasons"].append(reason)
    if result["signal"] in _RISK_SIGNALS:
        result["signal"] = "WAIT"
        result["meta"]["stale_signal_downgraded"] = True


@lru_cache(maxsize=32)
def _signal_for_version(
    resolved_path: str, mtime_ns: int, size: int, today_iso: str, max_days: int, identity: tuple[int, int, int],
    require_provenance: bool,
) -> tuple[Callable[[], dict[str, Any]], dict[str, Any] | None]:
    path = Path(resolved_path)
    raw = ledger_pit.read_pit_json(path, ledger_pit.HERD_QUOTE_CLOCK_FIELDS) if ledger_pit is not None else None
    invalid_snapshot = raw is None and ledger_pit is not None
    if raw is None:
        try:
            with path.open(encoding="utf-8") as stream:
                raw = json.load(stream, object_pairs_hook=_unique_json_object)
        except (OSError, ValueError, RecursionError):
            raw = {}
    raw = _dict(raw)
    clocks = None
    excluded, reason = {}, ""
    if raw and (require_provenance or _has_snapshot_clocks(raw)):
        clocks = {field: raw[field] for field in (*_HERD_PIT_FIELDS, "date", "trading_day") if field in raw}
        if invalid_snapshot:
            reason = "invalid_snapshot_json"
        elif not (is_defensive(raw) or raw.get("_stale") or raw.get("stale")):
            raw, excluded, reason = _snapshot_rows(raw)
    normalized = _normalize_signal(raw, dt.date.fromisoformat(today_iso), max_days, True)
    if reason:
        _mark_stale(normalized, reason)
    if excluded:
        normalized["meta"]["excluded_candidates"] = excluded
    return _snapshot_copier(normalized), clocks


def load_herd_signal(
    max_staleness_days: int = 1, path: str | Path | None = None, *, cutoff: PITCutoff | None = None,
) -> dict[str, Any]:
    """Validate timed snapshots and require provenance for explicitly PIT-bound consumers."""
    path_text = os.fspath(path if path is not None else SIGNAL_PATH)
    at = cutoff or PITCutoff(dt.datetime.now(MARKET_TZ))
    today = at.at.date()
    max_days = int(max_staleness_days)
    try:
        stat = os.stat(path_text)
    except OSError:
        result = _normalize_signal({}, today, max_days, False)
    else:
        identity = (stat.st_dev, stat.st_ino, stat.st_ctime_ns)
        absolute_path = path_text if os.path.isabs(path_text) else os.path.join(os.getcwd(), path_text)
        resolved_path = _resolve_signal_path(absolute_path, identity)
        copy, clocks = _signal_for_version(
            resolved_path, stat.st_mtime_ns, stat.st_size, today.isoformat(), max_days, identity, cutoff is not None,
        )
        result = copy()
        if clocks is not None:
            if not visible_at(PITSource.HERD, clocks, at):
                if not result["stale"]:
                    _mark_stale(result, "outside_pit_window")
                result["meta"].pop("excluded_candidates", None)
            if result["stale"]:
                result.update(holding=[], prev_holding=[], layer2_candidates=[], uniqueness={})
                result.pop("holding_quotes", None)
            else:
                result.update({field: clocks[field] for field in _HERD_PIT_FIELDS if field in clocks})
    result["meta"]["path"] = path_text
    return result


def is_herd_active(herd_signal: Any) -> bool:
    if not isinstance(herd_signal, dict):
        return False
    signal = _safe_text(herd_signal.get("signal"), "WAIT").upper()
    return (
        signal in _SIGNAL_VALUES
        and signal != "WAIT"
        and not is_defensive(herd_signal)
        and not (herd_signal.get("_stale") or herd_signal.get("stale"))
        and herd_signal.get("active", True) is True
        and _safe_text(herd_signal.get("snapshot_type")).lower() != "preview"
        and _supported_schema(herd_signal.get("schema_version", 1))
        and _quality_passed(herd_signal.get("data_quality", {}))
    )
