"""
Shared rotation pool strategy for Pool A (production) and Pool B (research).

Both pools call evaluate_stock_for_pool() as the single entry point.
Pool A data may come from historical concept memory.
Pool B data comes from evening_review JSON output.
"""
from __future__ import annotations

import math
from typing import Any

# ── Sub-pool configuration ──
POOL_CONFIG: dict[str, dict[str, Any]] = {
    "low_buy": {
        "max_days": 7,
        "decay_base": 0.85,
        "memory_boost": 1.3,
        "entry_phases": ["C", "D"],
    },
    "demon": {
        "max_days": 5,
    },
    "concept_momentum": {
        "max_days": 10,
        "fading_weight": 0.5,
        "fading_signal_gap_days": 3,
    },
}


def _should_exit(entry: dict[str, Any], pool_type: str) -> bool:
    """Exit rule: days_in_pool > max_days AND has_signal_today == False."""
    max_days = POOL_CONFIG.get(pool_type, {}).get("max_days", 7)
    days_in_pool = int(entry.get("days_in_pool", 0))
    has_signal_today = bool(entry.get("has_signal_today", False))
    if days_in_pool > max_days and not has_signal_today:
        return True
    return False


def _score_low_buy(stock_data: dict[str, Any], config: dict[str, Any]) -> float:
    """score = decay_base^days_ago * appear_count_weight * memory_boost?"""
    decay_base = config.get("decay_base", 0.85)
    memory_boost = config.get("memory_boost", 1.3)
    days_ago = int(stock_data.get("days_ago", 0))
    appear_count = int(stock_data.get("appear_count", 1))
    in_memory = bool(stock_data.get("in_stock_memory", False))

    score = (decay_base ** days_ago) * math.log1p(appear_count)
    if in_memory:
        score *= memory_boost
    return round(score, 6)


def _score_demon(stock_data: dict[str, Any]) -> float:
    limit_up_count = int(stock_data.get("limit_up_count", 0))
    return round(1.0 + limit_up_count * 0.2, 6)


def _score_concept_momentum(stock_data: dict[str, Any], config: dict[str, Any]) -> float:
    fading_weight = config.get("fading_weight", 0.5)
    concept_status = stock_data.get("concept_status", "ACTIVE")
    concept_rank = int(stock_data.get("concept_rank_today", 99))
    base = max(0.1, 1.0 - concept_rank * 0.02)
    if concept_status == "FADING":
        base *= fading_weight
    return round(base, 6)


def _update_concept_status(entry: dict[str, Any], config: dict[str, Any]) -> str:
    """Compute concept lifecycle status: ENTER / ACTIVE / FADING / EXIT."""
    days_in_pool = int(entry.get("days_in_pool", 0))
    max_days = config.get("max_days", 10)
    has_signal_today = bool(entry.get("has_signal_today", False))
    days_since_signal = int(entry.get("days_since_last_signal", 0))
    fading_gap = config.get("fading_signal_gap_days", 3)

    if days_in_pool == 0:
        return "ENTER"
    if days_in_pool > max_days and not has_signal_today:
        return "EXIT"
    if days_since_signal >= fading_gap:
        return "FADING"
    return "ACTIVE"


def evaluate_stock_for_pool(
    stock_data: dict[str, Any],
    pool_type: str,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Unified entry point for both Pool A and Pool B.

    Returns evaluation result:
    {
        pool_type, score, should_exit, concept_status (for concept_momentum),
        valid_for_pool, reject_reason
    }
    """
    if config is None:
        config = POOL_CONFIG.get(pool_type, {})

    result: dict[str, Any] = {
        "pool_type": pool_type,
        "score": 0.0,
        "should_exit": False,
        "valid_for_pool": True,
        "reject_reason": None,
        "concept_status": None,
    }

    # Exit check
    result["should_exit"] = _should_exit(stock_data, pool_type)

    if pool_type == "low_buy":
        wyckoff_phase = str(stock_data.get("wyckoff_phase", "")).upper()
        entry_phases = config.get("entry_phases", ["C", "D"])
        source_score = float(stock_data.get("source_history_score", stock_data.get("email_history_score", 0)))
        if wyckoff_phase not in entry_phases:
            result["valid_for_pool"] = False
            result["reject_reason"] = f"wyckoff_phase={wyckoff_phase} not in {entry_phases}"
        elif source_score <= 0:
            result["valid_for_pool"] = False
            result["reject_reason"] = "source_history_score <= 0"
        else:
            result["score"] = _score_low_buy(stock_data, config)

    elif pool_type == "demon":
        is_demon = bool(stock_data.get("is_demon", False))
        concept_match = bool(
            stock_data.get("concept_in_source_concepts", stock_data.get("concept_in_mail_concepts", False))
        )
        if not is_demon:
            result["valid_for_pool"] = False
            result["reject_reason"] = "is_demon=False"
        elif not concept_match:
            result["valid_for_pool"] = False
            result["reject_reason"] = "concept not in source_concepts"
        else:
            result["score"] = _score_demon(stock_data)

    elif pool_type == "concept_momentum":
        concept_rank = int(stock_data.get("concept_rank_today", 99))
        status = _update_concept_status(stock_data, config)
        result["concept_status"] = status
        if status == "EXIT":
            result["should_exit"] = True
        result["score"] = _score_concept_momentum(stock_data, config)

    else:
        result["valid_for_pool"] = False
        result["reject_reason"] = f"unknown pool_type={pool_type}"

    return result
