"""
Rotation pool builder for low-buy strategy.

Input:
- data/email_history.json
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

EMAIL_HISTORY_PATH = DATA_DIR / "email_history.json"
STOCK_MEMORY_PATH = DATA_DIR / "stock_memory.json"
ROTATION_POOL_PATH = DATA_DIR / "rotation_pool.json"
CONCEPT_DB_PATH = BASE_DIR / "concept_db.json"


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

    history = _load_json(EMAIL_HISTORY_PATH, [])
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

    if isinstance(stock_memory, dict):
        for code in list(scores.keys()):
            if code in stock_memory:
                scores[code] *= memory_boost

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
