"""
Rotation pool builder for low-buy strategy.

Input:
- historical source history (legacy file: data/email_history.json)
- data/stock_memory.json

Output:
- data/rotation_pool.json
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional, Set
from zoneinfo import ZoneInfo

SGT = ZoneInfo("Asia/Singapore")
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"

SOURCE_HISTORY_PATH = DATA_DIR / "email_history.json"
STOCK_MEMORY_PATH = DATA_DIR / "stock_memory.json"
ROTATION_POOL_PATH = DATA_DIR / "rotation_pool.json"
CONCEPT_DB_PATH = BASE_DIR / "concept_db.json"

# Wyckoff phase whitelist: C/D=low-buy, E=demon high-level pullback (R5.1)
VALID_PHASES = {"C", "D", "E"}

# Tag-based score multipliers (R5.2)
TAG_BOOSTS: Dict[str, float] = {
    "independent_alpha": 1.5,
    "low_buy_responsive": 1.3,
    "oversold_repair_only": 1.2,
    "early_panic_reversal": 1.1,
    "trap_prone": 0.7,
    "high_open_pulse_fade": 0.85,
    "pressure_rejection_no_chase": 0.9,
}


def _load_wyckoff_phases() -> Dict[str, str]:
    """Load {code: wyckoff_phase} from active report context (R5.1)."""
    try:
        from core.report_context_store import load_report_context

        ctx = load_report_context()
        latest = ctx.get("latest", {})
        phases: Dict[str, str] = {}
        for report_type in ("evening_stock", "watchlist"):
            stocks = ((latest.get(report_type) or {}).get("stocks")) or {}
            for code, data in stocks.items():
                phase = str(data.get("wyckoff_phase", "")).upper().strip()
                if phase:
                    phases[str(code).strip()] = phase
        return phases
    except Exception:
        return {}


def _load_json(path: Path, default: Any) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def _safe_date(date_str: str):
    try:
        return datetime.strptime(date_str, "%Y-%m-%d")
    except Exception:
        return None


def build_rotation_pool(
    lookback_days: int = 5,
    max_pool_size: int = 10,
    decay_base: float = 0.7,
    memory_boost: float = 1.3,
    exclude_codes: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    """
    score = Σ(decay_base ** days_ago)
    if code in stock_memory: score *= memory_boost
    """
    if exclude_codes is None:
        exclude_codes = set()

    history = _load_json(SOURCE_HISTORY_PATH, [])
    stock_memory = _load_json(STOCK_MEMORY_PATH, {})
    concept_db = _load_json(CONCEPT_DB_PATH, {})

    now = datetime.now(SGT)

    if not isinstance(history, list) or not history:
        payload = {
            "trade_date": now.strftime("%Y-%m-%d"),
            "generated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
            "lookback_days": lookback_days,
            "selected_codes": [],
            "scores": {},
            "rotation_meta": [],
            "meta": {"reason": "empty_history"},
        }
        ROTATION_POOL_PATH.parent.mkdir(parents=True, exist_ok=True)
        ROTATION_POOL_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        return payload

    scores: Dict[str, float] = {}
    first_seen_days: Dict[str, int] = {}
    appear_count: Dict[str, int] = {}

    for day in history:
        if not isinstance(day, dict):
            continue

        day_date = _safe_date(str(day.get("date", "")))
        if not day_date:
            continue

        days_ago = (now.date() - day_date.date()).days
        if days_ago < 0 or days_ago > lookback_days:
            continue

        day_weight = decay_base ** days_ago
        for code in day.get("codes", []):
            code = str(code).strip()
            if not code or code in exclude_codes:
                continue
            scores[code] = scores.get(code, 0.0) + day_weight
            appear_count[code] = appear_count.get(code, 0) + 1
            if code not in first_seen_days or days_ago < first_seen_days[code]:
                first_seen_days[code] = days_ago

    # [R5.2] Tag-based memory boost (replaces simple memory_boost)
    if isinstance(stock_memory, dict):
        for code in list(scores.keys()):
            mem = stock_memory.get(code)
            if not mem:
                continue
            tags = mem.get("tags", [])
            tag_weights = mem.get("tag_weights", {})
            multiplier = 1.0
            for tag in tags:
                effective_weight = tag_weights.get(tag, 1.0)
                boost = TAG_BOOSTS.get(tag, 1.0)
                # Apply boost proportionally to tag weight (weight=1.0 full, weight=0.5 half)
                multiplier *= (1.0 + (boost - 1.0) * effective_weight)
            scores[code] *= multiplier

    # [R5.1] Wyckoff phase filter: only keep C/D/E or no-phase-record stocks
    wyckoff_phases = _load_wyckoff_phases()
    filtered_scores: Dict[str, float] = {}
    for code, score in scores.items():
        phase = wyckoff_phases.get(code, "")
        if not phase or phase in VALID_PHASES:
            filtered_scores[code] = score
    scores = filtered_scores

    sorted_codes = sorted(scores.items(), key=lambda x: x[1], reverse=True)
    selected = [code for code, _ in sorted_codes[:max_pool_size]]

    rotation_meta = []
    for code in selected:
        concept = ""
        if isinstance(concept_db, dict):
            c = concept_db.get(code, [])
            if isinstance(c, list):
                concept = "/".join(str(x).strip() for x in c[:3] if str(x).strip())
            elif isinstance(c, str):
                concept = c.strip()

        rotation_meta.append(
            {
                "code": code,
                "score": round(scores.get(code, 0.0), 6),
                "days_ago": first_seen_days.get(code, -1),
                "appear_count": appear_count.get(code, 0),
                "concept": concept,
            }
        )

    payload = {
        "trade_date": now.strftime("%Y-%m-%d"),
        "generated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "lookback_days": lookback_days,
        "selected_codes": selected,
        "scores": {k: round(v, 6) for k, v in sorted_codes},
        "rotation_meta": rotation_meta,
        "meta": {
            "input_history_days": len(history),
            "excluded_count": len(exclude_codes),
            "max_pool_size": max_pool_size,
        },
    }

    ROTATION_POOL_PATH.parent.mkdir(parents=True, exist_ok=True)
    ROTATION_POOL_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return payload


# ─────────────────────────────────────────────────────────────────────────────
# Three-sub-pool state machine (added for REQ5)
# ─────────────────────────────────────────────────────────────────────────────

POOL_STATE_PATH = DATA_DIR / "rotation_pool_state.json"


def _load_pool_state() -> dict:
    try:
        with open(POOL_STATE_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"entries": {}, "updated_at": ""}


def _save_pool_state(state: dict) -> None:
    POOL_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = POOL_STATE_PATH.with_suffix(".tmp")
    import os
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    with open(tmp, "rb") as f:
        os.fsync(f.fileno())
    os.replace(tmp, POOL_STATE_PATH)


def update_pool_from_analysis(results: list, mail_concepts: list) -> dict:
    """
    Called by main_fusion after analysis loop.
    Updates rotation_pool_state.json with wyckoff_phase, is_demon,
    has_signal_today, last_signal_date for each analyzed stock.
    Also runs exit-rule pruning on existing entries.
    """
    from core.rotation_strategy import evaluate_stock_for_pool, POOL_CONFIG

    state = _load_pool_state()
    entries: dict = state.get("entries", {})
    now = datetime.now(SGT)
    today_str = now.strftime("%Y-%m-%d")
    mail_concept_set = set(str(c).strip() for c in mail_concepts if c)

    # Update entries from analysis results
    for item in results:
        if not isinstance(item, dict) or item.get("is_error"):
            continue
        code = str(item.get("code", "")).strip()
        if not code:
            continue

        wyckoff_phase = str(item.get("wyckoff_phase") or item.get("phase") or "").upper()
        is_demon = bool(item.get("is_demon", False))
        limit_up_count = int(item.get("limit_up_count_6d") or item.get("limit_up_count") or 0)
        thresholds = item.get("thresholds") or item.get("dynamic_thresholds") or {}
        last_decision = item.get("decision") or item.get("action") or ""
        concept_tags = item.get("concept_tags") or item.get("concepts") or []
        concept_in_mail = bool(mail_concept_set & set(str(c) for c in concept_tags))

        has_signal = bool(item.get("has_signal") or last_decision in ("BUY", "WATCH", "buy", "watch"))

        if code not in entries:
            # Determine pool type for new entry
            if is_demon and concept_in_mail:
                pool_type = "demon"
            elif wyckoff_phase in ("C", "D"):
                pool_type = "low_buy"
            else:
                pool_type = "concept_momentum"

            entries[code] = {
                "code": code,
                "name": item.get("name", code),
                "pool_type": pool_type,
                "entry_date": today_str,
                "days_in_pool": 0,
            }
        else:
            # Increment days_in_pool
            entry_date = entries[code].get("entry_date", today_str)
            try:
                delta = (now.date() - datetime.strptime(entry_date, "%Y-%m-%d").date()).days
            except Exception:
                delta = entries[code].get("days_in_pool", 0)
            entries[code]["days_in_pool"] = delta

        entries[code].update({
            "wyckoff_phase": wyckoff_phase,
            "is_demon": is_demon,
            "limit_up_count": limit_up_count,
            "thresholds": thresholds,
            "last_decision": last_decision,
            "has_signal_today": has_signal,
            "last_signal_date": today_str if has_signal else entries[code].get("last_signal_date", ""),
            "concept_in_mail_concepts": concept_in_mail,
            "updated_at": today_str,
        })

    # Prune entries that should exit
    to_remove = []
    for code, entry in entries.items():
        pool_type = entry.get("pool_type", "low_buy")
        eval_result = evaluate_stock_for_pool(entry, pool_type)
        if eval_result["should_exit"]:
            to_remove.append(code)

    for code in to_remove:
        del entries[code]

    state["entries"] = entries
    state["updated_at"] = today_str
    _save_pool_state(state)
    return state
