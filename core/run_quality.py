"""Shared fail-closed quality checks for reports and their evidence."""

import json
import re
from collections.abc import Mapping

from core.risk_control import finite_number

DEGRADED_DEFENSE = "DEGRADED_DEFENSE"
DEFENSE_FIELDS = {"run_quality": DEGRADED_DEFENSE, "eval_eligible": False}

_JSON_MEMBER = re.compile(r'[{,]\s*("(?:[^"\\]|\\.)*")\s*:\s*')
_BLOCKED = {DEGRADED_DEFENSE, "DEGRADED", "STALE", "STALE_EXPIRED", "QUOTE_STALE_BLOCKED"}
_STATUS_FIELDS = ("run_quality", "run_state", "status", "freshness_status", "quote_status", "error_code")
_EVIDENCE_FIELDS = (
    "meta", "market_data", "index_data", "spot_data", "data_quality", "market_context",
    "prediction", "actual", "evaluation", "global_context", "wyckoff", "snapshot",
    "context_fingerprint", "report_context_fingerprint",
)
_ROW_FIELDS = (
    "indices", "spot_lookup", "concepts", "top_gainers", "stock_t1", "missed_stocks",
    "layer2_candidates", "holding_quotes",
)
_TURNOVER_INDEX_CODES = ("SH000001", "SZ399001")
_EVENING_INDEX_CODES = (*_TURNOVER_INDEX_CODES, "SZ399006")
_EVENING_INDEX_SOURCES = ("index_sina", "index_tencent", "index_em")


def _complete_evening_indices(index_data: object) -> bool:
    if not isinstance(index_data, Mapping) or (finite_number(index_data.get("turnover_total")) or 0) <= 0:
        return False
    rows = index_data.get("indices")
    if not isinstance(rows, Mapping) or any(
        not isinstance(row := rows.get(code), Mapping) or (finite_number(row.get("price"), text=True) or 0) <= 0
        for code in _EVENING_INDEX_CODES
    ):
        return False
    # An archive can retain only the aggregate. When it includes the underlying amounts, both markets must be valid.
    turnover_rows = [rows[code] for code in _TURNOVER_INDEX_CODES]
    return not any("amount" in row for row in turnover_rows) or all(
        (finite_number(row.get("amount")) or 0) > 0 for row in turnover_rows
    )


def _missing_evening_index_evidence(record: Mapping) -> bool:
    if all(key in record for key in ("date", "concepts", "spot_data")):
        spot = record["spot_data"]
        spot_source = spot.get("source") if isinstance(spot, Mapping) else None
        if "index_data" in record or (
            isinstance(spot_source, str) and (spot_source in ("spot_em", "spot_tencent") or spot_source.startswith("spot_provider_"))
        ):
            return not _complete_evening_indices(record.get("index_data"))
    rows = record.get("indices")
    if (record.get("source") in _EVENING_INDEX_SOURCES and ("indices" in record or "turnover_total" in record)) or (
        "turnover_total" in record and isinstance(rows, Mapping) and any(code in rows for code in _EVENING_INDEX_CODES)
    ):
        return not _complete_evening_indices(record)
    return False


def is_defensive(*records: Mapping | None) -> bool:
    """A negative mark in any actual evidence survives normal surrounding records."""
    pending = list(records)
    seen = set()
    while pending:
        record = pending.pop()
        if not isinstance(record, Mapping) or id(record) in seen:
            continue
        seen.add(id(record))
        data_quality = record.get("data_quality")
        data_quality = data_quality if isinstance(data_quality, Mapping) else {}
        accepted_sources = (record.get("source"), record.get("_source"), data_quality.get("accepted_source"))
        if (
            record.get("eval_eligible") is False
            or record.get("quality_gate_passed") is False
            or any(record.get(key) is True for key in ("stale", "_stale", "degraded_mode"))
            or any(isinstance(value := record.get(key), str) and value.strip().upper() in _BLOCKED
                   for key in _STATUS_FIELDS)
            or record.get("source") in ("cache", "spot_provider_cache")
            or any(source in ("sina_hqnode", "sina_tencent_merged") for source in accepted_sources)
            or record.get("provider") == "cache"
            or any(key in record and not record[key] for key in ("index_data", "indices"))
            or ("turnover_total" in record and record["turnover_total"] is None)
            or _missing_evening_index_evidence(record)
        ):
            return True
        quality = record.get("domain_quality")
        if isinstance(quality, Mapping) and (
            any(quality.get(domain) == "none" for domain in ("index", "spot"))
            or any(isinstance(value, str) and value.upper() in _BLOCKED for value in quality.values())
        ):
            return True
        for attempts in (record.get("_source_attempts"), data_quality.get("source_attempts")):
            if not isinstance(attempts, list):
                continue
            for attempt in attempts:
                if (
                    isinstance(attempt, Mapping) and attempt.get("quality_gate_passed") is True
                    and attempt.get("source") and attempt["source"] in accepted_sources
                ):
                    if attempt.get("gate_profile") == "degraded":
                        return True
                    pending.append(attempt)
        pending.extend(record.get(key) for key in _EVIDENCE_FIELDS if key in record)
        for key in _ROW_FIELDS:
            rows = record.get(key)
            if isinstance(rows, Mapping):
                pending.extend(rows.values())
            elif isinstance(rows, (list, tuple)):
                pending.extend(rows)
    return False


def has_model_veto(text: str) -> bool:
    """A complete veto member survives a truncated object or a later duplicate key."""
    decoder = json.JSONDecoder()
    for match in _JSON_MEMBER.finditer(text):
        try:
            key = json.loads(match[1])
            if key not in ("eval_eligible", "run_quality"):
                continue
            value, end = decoder.raw_decode(text, match.end())
        except json.JSONDecodeError:
            continue
        if (end == len(text) or text[end].isspace() or text[end] in ",}]") and is_defensive({key: value}):
            return True
    return False
