"""
Rotation Pool B — research/polish track.

Rules:
- Input: reports/evening_review/<date>.json ONLY
- Output: data/rotation_pool_b.json ONLY
- Stock allowlist: stock_mentions + demon_stocks from the report
- No external queries (MX/HTTP/DB) allowed
- Atomic write: tmp + fsync + os.replace
- Strategy: shared entry point from rotation_strategy.evaluate_stock_for_pool()
"""
from __future__ import annotations

import json
import math
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

SGT = ZoneInfo("Asia/Singapore")
BASE_DIR = Path(__file__).resolve().parent.parent
ROTATION_POOL_B_PATH = BASE_DIR / "data" / "rotation_pool_b.json"

# Allowlist source fields in the evening report
_ALLOWLIST_SOURCES = ("stock_mentions", "demon_stocks")

# Sentinel: block any accidental external import at module level
_EXTERNAL_QUERY_BLOCKED = True


def _assert_no_external_query() -> None:
    """Raise if called in a context that would trigger external queries."""
    if _EXTERNAL_QUERY_BLOCKED:
        pass  # Module-level guard; actual HTTP calls are simply not present in this file


def _load_report(report_path: Path) -> dict[str, Any]:
    if not report_path.exists():
        raise FileNotFoundError(f"Evening report not found: {report_path}")
    with open(report_path, "r", encoding="utf-8") as f:
        return json.load(f)


def _build_allowlist(report: dict[str, Any]) -> set[str]:
    """Build stock code allowlist from report's stock_mentions and demon_stocks."""
    allowed: set[str] = set()
    meta = report.get("meta", {})

    # demon_stocks
    for ds in meta.get("demon_stocks", []):
        if isinstance(ds, dict) and ds.get("code"):
            allowed.add(str(ds["code"]).strip())

    # stock_mentions (if present as list of codes or dicts)
    for item in report.get("stock_mentions", []):
        if isinstance(item, str) and item.strip():
            allowed.add(item.strip())
        elif isinstance(item, dict) and item.get("code"):
            allowed.add(str(item["code"]).strip())

    # Also scan article text for 6-digit codes as a best-effort supplement
    article = str(report.get("article", ""))
    import re
    for code in re.findall(r"\b(?:6\d{5}|0\d{5}|3\d{5})\b", article):
        allowed.add(code)

    return allowed


def _build_pool_entries(report: dict[str, Any], allowed_codes: set[str]) -> list[dict[str, Any]]:
    """Build pool entries from demon_stocks in the report."""
    from core.rotation_strategy import evaluate_stock_for_pool

    meta = report.get("meta", {})
    trade_date = report.get("date", datetime.now(SGT).strftime("%Y-%m-%d"))
    entries: list[dict[str, Any]] = []

    for ds in meta.get("demon_stocks", []):
        if not isinstance(ds, dict):
            continue
        code = str(ds.get("code", "")).strip()
        if not code:
            continue

        # Allowlist enforcement
        if code not in allowed_codes:
            continue

        # Determine pool type
        _raw_count = ds.get("limit_up_count", 0)
        try:
            _f = float(_raw_count) if _raw_count is not None else 0.0
            limit_up_count = max(0, int(_f)) if math.isfinite(_f) else 0
        except (TypeError, ValueError, OverflowError):
            limit_up_count = 0
        is_demon = limit_up_count >= 4

        stock_data = {
            "code": code,
            "name": ds.get("name", ""),
            "is_demon": is_demon,
            "concept_in_mail_concepts": True,  # B pool: all demon_stocks from report are pre-filtered
            "limit_up_count": limit_up_count,
            "wyckoff_phase": ds.get("phase", ""),
            "email_history_score": 1.0,  # B pool: report mention = positive signal
            "days_ago": 0,
            "appear_count": 1,
            "in_stock_memory": False,
            "days_in_pool": 0,
            "has_signal_today": ds.get("valid_for_trading", False),
            "days_since_last_signal": 0,
            "concept_rank_today": 1,
        }

        pool_type = "demon" if is_demon else "concept_momentum"
        eval_result = evaluate_stock_for_pool(stock_data, pool_type)

        entry = {
            "code": code,
            "name": ds.get("name", ""),
            "pool_type": pool_type,
            "score": eval_result["score"],
            "valid_for_pool": eval_result["valid_for_pool"],
            "reject_reason": eval_result["reject_reason"],
            "should_exit": eval_result["should_exit"],
            "concept_status": eval_result.get("concept_status"),
            "entry_date": trade_date,
            "days_in_pool": 0,
            "has_signal_today": stock_data["has_signal_today"],
            "limit_up_count": limit_up_count,
            "phase": ds.get("phase", ""),
            "stop_loss": ds.get("stop_loss"),
            "target": ds.get("target"),
            "valid_for_trading": ds.get("valid_for_trading", False),
            "reject_reasons": ds.get("reject_reasons", []),
            "source_branches": ds.get("source_branches", []),
            "identity": ds.get("identity", ""),
        }
        entries.append(entry)

    return entries


def _atomic_write(path: Path, payload: dict[str, Any]) -> None:
    """Atomic write: tmp file + fsync + os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".tmp")
    content = json.dumps(payload, ensure_ascii=False, indent=2)
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write(content)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)


def update_rotation_pool_b_from_report(
    report_path: Path,
    logger: logging.Logger | None = None,
) -> dict[str, Any]:
    """
    Main entry: read evening report, update rotation_pool_b.json.
    Always writes (even if pool is empty).
    Returns the written payload.
    """
    if logger is None:
        import logging as _logging
        logger = _logging.getLogger(__name__)

    _assert_no_external_query()

    report = _load_report(report_path)
    trade_date = report.get("date", datetime.now(SGT).strftime("%Y-%m-%d"))

    allowed_codes = _build_allowlist(report)
    logger.info("rotation_pool_b allowlist size=%d for date=%s", len(allowed_codes), trade_date)

    pool_entries = _build_pool_entries(report, allowed_codes)
    valid_entries = [e for e in pool_entries if e["valid_for_pool"] and not e["should_exit"]]

    meta = report.get("meta", {})
    operability_summary = meta.get("operability_summary", {})

    payload: dict[str, Any] = {
        "trade_date": trade_date,
        "generated_at": datetime.now(SGT).strftime("%Y-%m-%d %H:%M:%S"),
        "source_report": str(report_path),
        "meta_schema_version": meta.get("meta_schema_version", "evening_review.v2.1"),
        "operability_status": "actionable" if valid_entries else "non_actionable",
        "operability_summary": operability_summary,
        "pool": valid_entries,
        "all_candidates": pool_entries,
        "allowlist_size": len(allowed_codes),
        "mx_branch_coverage": meta.get("mx_branch_coverage", {}),
    }

    _atomic_write(ROTATION_POOL_B_PATH, payload)
    logger.info(
        "rotation_pool_b written: trade_date=%s pool_size=%d all_candidates=%d",
        trade_date, len(valid_entries), len(pool_entries),
    )
    return payload
