"""Build Rotation Pool B solely from the local evening report."""
from __future__ import annotations

import json
import logging
import math
from datetime import datetime
from itertools import chain
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from core.evening_candidate_book import normalize_code, sanitize_text
from core.evening_candidate_params import MAX_REASON_ITEMS, MAX_SOURCE_BRANCH_ITEMS, ROLE_KEYS
from core.rotation_strategy import evaluate_stock_for_pool
from core.run_quality import DEFENSE_FIELDS, is_defensive
from core.stock_symbol import is_a_share
from utils import float_or, write_json_atomic

SGT = ZoneInfo("Asia/Singapore")
BASE_DIR = Path(__file__).resolve().parent.parent
ROTATION_POOL_B_PATH = BASE_DIR / "data" / "rotation_pool_b.json"
_ALLOWLIST_SOURCES = ("stock_mentions", "demon_stocks", "stock_roles", "mainline_candidate_book")


def _load_report(report_path: Path) -> dict[str, Any]:
    if not report_path.exists():
        raise FileNotFoundError(f"Evening report not found: {report_path}")
    with open(report_path, "r", encoding="utf-8") as f:
        return json.load(f)


def _iter_role_items(container: Any):
    if not isinstance(container, dict):
        return
    for role in ROLE_KEYS:
        items = container.get(role)
        if not isinstance(items, list):
            continue
        for item in items:
            if isinstance(item, dict):
                yield role, item


def _mainline_book(report: dict[str, Any]) -> dict[str, Any]:
    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
    market_data = report.get("market_data") if isinstance(report.get("market_data"), dict) else {}
    book = market_data.get("mainline_candidate_book") or meta.get("mainline_candidate_book")
    return book if isinstance(book, dict) else {}


def _build_allowlist(report: dict[str, Any]) -> set[str]:
    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
    book = _mainline_book(report)
    items = chain(
        report.get("stock_mentions", []),
        (item for item in meta.get("demon_stocks", []) if isinstance(item, dict)),
        (item for _, item in _iter_role_items(meta.get("stock_roles"))),
        (item for _, item in _iter_role_items(book.get("all_stock_roles"))),
    )
    return {
        code for item in items
        if is_a_share(code := normalize_code(item.get("code") if isinstance(item, dict) else item))
    }


def _safe_limit_count(raw: Any) -> int:
    try:
        parsed = float_or(raw)
        return max(0, int(parsed)) if math.isfinite(parsed) else 0
    except OverflowError:
        return 0


def _list_text(value: Any, limit: int) -> list[str]:
    if not isinstance(value, list):
        return []
    return list(filter(None, map(sanitize_text, value[:limit])))


def _entry_from_item(report_date: str, item: dict[str, Any], role: str, allowed_codes: set[str]) -> dict[str, Any] | None:
    code = normalize_code(item.get("code"))
    if not code or code not in allowed_codes or role == "avoid_late_stage":
        return None
    limit_up_count = _safe_limit_count(item.get("limit_up_count"))
    is_demon = role == "emotion_dragon" and limit_up_count >= 4
    pool_type = "demon" if is_demon else "concept_momentum"
    features = item.get("features") if isinstance(item.get("features"), dict) else {}
    eval_result = evaluate_stock_for_pool({
        "is_demon": is_demon,
        "concept_in_source_concepts": True,
        "limit_up_count": limit_up_count,
        "has_signal_today": True,
        "concept_rank_today": int(features.get("theme_rank") or 1),
    }, pool_type)
    return {
        "code": code,
        "name": sanitize_text(item.get("name")),
        "pool_type": pool_type,
        "role": role,
        "score": eval_result["score"],
        "valid_for_pool": eval_result["valid_for_pool"],
        "reject_reason": eval_result["reject_reason"],
        "should_exit": eval_result["should_exit"],
        "concept_status": eval_result.get("concept_status"),
        "entry_date": report_date,
        "days_in_pool": 0,
        "has_signal_today": True,
        "limit_up_count": limit_up_count,
        "phase": sanitize_text(item.get("phase") or role),
        "stop_loss": item.get("stop_loss"),
        "target": item.get("target"),
        "valid_for_trading": bool(item.get("valid_for_trading", True)),
        "reject_reasons": _list_text(item.get("reject_reasons") or item.get("reasons"), MAX_REASON_ITEMS),
        "source_branches": _list_text(item.get("source_branches"), MAX_SOURCE_BRANCH_ITEMS),
        "identity": sanitize_text(item.get("identity") or role),
        "theme": sanitize_text(item.get("theme") or item.get("concept")),
    }


def _build_pool_entries(report: dict[str, Any], trade_date: str, allowed_codes: set[str]) -> list[dict[str, Any]]:
    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
    book = _mainline_book(report)
    items = chain(
        (("emotion_dragon", item) for item in meta.get("demon_stocks", []) if isinstance(item, dict)),
        _iter_role_items(book.get("all_stock_roles")),
    )
    entries: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for role, item in items:
        entry = _entry_from_item(trade_date, item, role, allowed_codes)
        if entry:
            key = (entry["code"], entry["role"])
            if key not in seen:
                entries.append(entry)
                seen.add(key)

    return entries


def update_rotation_pool_b_from_report(
    report_path: Path,
    logger: logging.Logger | None = None,
) -> dict[str, Any]:
    if logger is None:
        logger = logging.getLogger(__name__)

    report = _load_report(report_path)
    trade_date = report.get("date", datetime.now(SGT).strftime("%Y-%m-%d"))
    if is_defensive(report):
        logger.info("rotation_pool_b defense: trade_date=%s", trade_date)
        return {**DEFENSE_FIELDS, "trade_date": trade_date, "operability_status": "non_actionable", "pool": []}

    allowed_codes = _build_allowlist(report)
    logger.info("rotation_pool_b allowlist size=%d for date=%s sources=%s", len(allowed_codes), trade_date, _ALLOWLIST_SOURCES)

    pool_entries = _build_pool_entries(report, str(trade_date), allowed_codes)
    valid_entries = [e for e in pool_entries if e["valid_for_pool"] and not e["should_exit"]]

    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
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
        "allowlist_sources": list(_ALLOWLIST_SOURCES),
        "mx_branch_coverage": meta.get("mx_branch_coverage", {}),
    }

    write_json_atomic(ROTATION_POOL_B_PATH, payload)
    logger.info(
        "rotation_pool_b written: trade_date=%s pool_size=%d all_candidates=%d",
        trade_date, len(valid_entries), len(pool_entries),
    )
    return payload
