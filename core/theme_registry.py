"""跨日主线账本：加载、更新、注入 prompt 块。"""
from __future__ import annotations

import json
import logging
import pickle
import re
import shutil
from functools import lru_cache
from pathlib import Path
from typing import Any

from core.theme_labels import INDUSTRY_FALLBACK_SOURCE, is_pseudo_theme
from utils import float_or as _to_float
from utils import local_data_path, write_json_atomic

REGISTRY_PATH = local_data_path("theme_registry.json")

THEME_TOP_RANK = 15
# Growth and peak thresholds are uncalibrated. Absence thresholds are user-confirmed.
THEME_GROWING_MIN_DAYS = 3
THEME_GROWING_MIN_PCT = 2.0
THEME_PEAK_GROWING_MIN_DAYS = 5
THEME_PEAK_TOP_N = 3
THEME_DECLINING_ABSENT = 2
THEME_DORMANT_ABSENT = 4
THEME_MIN_CHANGE_PCT = 0.5
THEME_INJECT_MAX = 10
THEME_CANDIDATE_POOL_SIZE = THEME_TOP_RANK
THEME_HISTORY_MAX_DAYS = 120
THEME_CONTINUITY_MAX_BONUS = 0.35
THEME_CONTINUITY_WINDOWS = (
    (5, 0.35),
    (10, 0.25),
    (20, 0.20),
    (60, 0.12),
    (120, 0.08),
)
THEME_STATE_SCORE_ADJUST = {
    "peak": 0.04,
    "growing": 0.06,
    "emerging": 0.02,
    "declining": -0.08,
    "dormant": -0.16,
}

_SAFE_TEXT_RE = re.compile(r"[^\u4e00-\u9fffA-Za-z0-9\-_/（）\(\)]")


def _sanitize(s: str, maxlen: int = 60) -> str:
    return " ".join(_SAFE_TEXT_RE.sub(" ", str(s)).split())[:maxlen].strip()


def _empty_theme(today: str) -> dict[str, Any]:
    return {
        "state": "emerging",
        "day_count": 0,
        "total_day_count": 0,
        "absent_days": 0,
        "anchor_stocks": [],
        "anchor_count": {},
        "peak_note": "",
        "phase_note": "",
        "last_seen_date": today,
        "first_seen_date": today,
        "recent_change_pcts": [],
        "top15_history": [],
    }


def _valid_themes(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        return {}
    return {
        name: theme for name, theme in value.items()
        if isinstance(name, str) and name.strip() and not is_pseudo_theme(name) and isinstance(theme, dict)
        and theme.get("source") != INDUSTRY_FALLBACK_SOURCE
    }


@lru_cache(maxsize=4)
def _registry_snapshot(resolved_path: Path, mtime_ns: int, size: int) -> bytes:
    # Only JSON read here is serialized in memory for independent, fast copies.
    registry = json.loads(resolved_path.read_text(encoding="utf-8"))
    return pickle.dumps(
        {**registry, "themes": _valid_themes(registry.get("themes"))}, protocol=pickle.HIGHEST_PROTOCOL
    )


def load(path: Path = REGISTRY_PATH, logger: logging.Logger | None = None) -> dict[str, Any]:
    try:
        resolved = path.resolve()
        info = resolved.stat()
        return pickle.loads(_registry_snapshot(resolved, info.st_mtime_ns, info.st_size))
    except FileNotFoundError:
        pass
    except Exception as exc:
        if logger:
            logger.warning("theme_registry corrupt, resetting: %s", exc)
        try:
            shutil.copy2(path, path.with_suffix(".corrupt.json"))
        except OSError:
            pass
    return {"updated_date": "", "themes": {}}


def _transition(theme: dict, rank: int, change_pct: float) -> None:
    state = theme["state"]
    dc = theme["day_count"]
    rec = theme.get("recent_change_pcts", [])[-4:]

    avg_pct = sum(rec) / len(rec) if rec else change_pct

    if state == "emerging":
        if dc >= THEME_GROWING_MIN_DAYS and avg_pct >= THEME_GROWING_MIN_PCT:
            theme["state"] = "growing"
            theme["day_count"] = 1
    elif state == "growing":
        if rank <= THEME_PEAK_TOP_N and dc >= THEME_PEAK_GROWING_MIN_DAYS:
            theme["state"] = "peak"
            theme["day_count"] = 1
    elif state == "declining":
        if theme["absent_days"] == 0 and avg_pct >= THEME_GROWING_MIN_PCT:
            theme["state"] = "emerging"
            theme["day_count"] = 1
    elif state == "dormant":
        theme["state"] = "emerging"
        theme["day_count"] = 1


def _to_int(value: Any, default: int = 999) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _rank_strength(rank: int) -> float:
    if rank <= 0 or rank > THEME_TOP_RANK:
        return 0.0
    return (THEME_TOP_RANK - rank + 1) / THEME_TOP_RANK


def _append_top15_history(theme: dict[str, Any], today: str, present: bool, rank: int | None, change_pct: float | None) -> None:
    history = theme.get("top15_history")
    if not isinstance(history, list):
        history = []

    entry: dict[str, Any] = {"date": today, "present": bool(present)}
    if present:
        entry["rank"] = int(rank or THEME_TOP_RANK)
        entry["change_pct"] = round(float(change_pct or 0.0), 4)

    if history and isinstance(history[-1], dict) and history[-1].get("date") == today:
        history[-1] = entry
    else:
        history.append(entry)
    theme["top15_history"] = history[-THEME_HISTORY_MAX_DAYS:]


def _has_history_for_today(theme: dict[str, Any], today: str, present: bool | None = None) -> bool:
    history = theme.get("top15_history")
    if not isinstance(history, list):
        return False
    for item in reversed(history):
        if not isinstance(item, dict):
            continue
        if item.get("date") != today:
            return False
        if present is None or bool(item.get("present")) == present:
            return True
    return False


def _history_window_score(history: list[dict[str, Any]], window: int) -> float:
    if not history:
        return 0.0
    recent = [item for item in history[-window:] if isinstance(item, dict)]
    if not recent:
        return 0.0
    present = [item for item in recent if item.get("present")]
    if not present:
        return 0.0
    frequency = len(present) / len(recent)
    rank_avg = sum(_rank_strength(_to_int(item.get("rank"))) for item in present) / len(present)
    return frequency * (0.65 + 0.35 * rank_avg)


def _legacy_continuity_score(theme: dict[str, Any]) -> float:
    """Compatibility score for registries created before top15_history existed."""
    rec = theme.get("recent_change_pcts")
    recent_count = len(rec) if isinstance(rec, list) else 0
    total_count = max(0, _to_int(theme.get("total_day_count"), default=0))
    recent_score = min(recent_count, 7) / 7 if recent_count else 0.0
    total_score = min(total_count, 20) / 20 if total_count else 0.0
    return min(1.0, 0.7 * recent_score + 0.3 * total_score)


def _continuity_signal(theme: dict[str, Any], virtual_entry: dict[str, Any]) -> tuple[float, dict[str, float]]:
    history = theme.get("top15_history")
    if isinstance(history, list) and history:
        working_history = [item for item in history if isinstance(item, dict)]
        if working_history and working_history[-1].get("date") == virtual_entry.get("date"):
            working_history[-1] = virtual_entry
        else:
            working_history.append(virtual_entry)
        working_history = working_history[-THEME_HISTORY_MAX_DAYS:]
        windows = {
            str(window): round(_history_window_score(working_history, window), 4)
            for window, _weight in THEME_CONTINUITY_WINDOWS
        }
        signal = sum(windows[str(window)] * weight for window, weight in THEME_CONTINUITY_WINDOWS)
        return min(1.0, signal), windows

    legacy = _legacy_continuity_score(theme)
    windows = {str(window): round(legacy, 4) for window, _weight in THEME_CONTINUITY_WINDOWS}
    return legacy, windows


def _continuity_bonus(theme: dict[str, Any], raw_rank: int, change_pct: float, today_str: str) -> tuple[float, dict[str, Any]]:
    virtual_entry = {
        "date": today_str or "",
        "present": raw_rank <= THEME_TOP_RANK and change_pct >= THEME_MIN_CHANGE_PCT,
        "rank": raw_rank,
        "change_pct": round(change_pct, 4),
    }
    signal, windows = _continuity_signal(theme, virtual_entry)
    state = str(theme.get("state") or "")
    absent_days = max(0, _to_int(theme.get("absent_days"), default=0))
    if state == "dormant" or absent_days >= THEME_DORMANT_ABSENT:
        adjusted_signal = 0.0
    else:
        adjusted_signal = signal + THEME_STATE_SCORE_ADJUST.get(state, 0.0) - min(0.20, absent_days * 0.04)
    adjusted_signal = max(0.0, min(1.0, adjusted_signal))
    bonus = min(THEME_CONTINUITY_MAX_BONUS, adjusted_signal * THEME_CONTINUITY_MAX_BONUS)
    return bonus, {
        "continuity_signal": round(signal, 4),
        "adjusted_signal": round(adjusted_signal, 4),
        "windows": windows,
        "state": state,
        "absent_days": absent_days,
    }


def review_boards(concepts: Any) -> list[dict[str, Any]]:
    """Keep usable board names before any slot limit, including on cache hits."""
    if not isinstance(concepts, list):
        return []
    boards = []
    for item in concepts:
        raw = item.get("name") if isinstance(item, dict) else None
        if not isinstance(raw, str) or is_pseudo_theme(raw):
            continue
        name = _sanitize(raw)
        if not name or is_pseudo_theme(name):
            continue
        if item.get("source") == INDUSTRY_FALLBACK_SOURCE and item.get("theme_heat") is not None:
            item = {**item, "theme_heat": None}
        boards.append(item)
    return boards


def rank_boards_by_change(concepts: list[dict[str, Any]], limit: int = THEME_TOP_RANK) -> list[dict[str, Any]]:
    """Rank distinct eligible boards before applying any continuity bonus."""
    raw_sorted = sorted(
        review_boards(concepts),
        key=lambda item: _to_float(item.get("change_pct"), default=-999.0),
        reverse=True,
    )
    ranked = []
    seen: set[str] = set()
    for item in raw_sorted:
        if len(ranked) >= limit:
            break
        name = _sanitize(item["name"])
        if name in seen:
            continue
        seen.add(name)
        ranked.append({**item, "source_rank": len(seen)})
    return ranked


def rank_concepts_by_theme_heat(
    concepts: list[dict[str, Any]],
    registry: dict[str, Any] | None,
    today_str: str = "",
    limit: int = THEME_TOP_RANK,
    candidate_pool_size: int = THEME_CANDIDATE_POOL_SIZE,
) -> list[dict[str, Any]]:
    """Reorder the eligible Top15 by a bounded continuity bonus."""
    themes = _valid_themes(registry.get("themes")) if isinstance(registry, dict) else {}
    scored = rank_boards_by_change(concepts, min(candidate_pool_size, THEME_TOP_RANK))
    for item in scored:
        if item.get("source") == INDUSTRY_FALLBACK_SOURCE:
            continue
        change_pct = _to_float(item.get("change_pct"), default=0.0)
        theme = themes.get(_sanitize(item["name"]), {})
        bonus, detail = _continuity_bonus(theme, item["source_rank"], change_pct, today_str)
        adjusted = change_pct * (1.0 + bonus) if change_pct > 0 else change_pct
        item["theme_heat"] = {
            "raw_change_pct": round(change_pct, 4),
            "continuity_bonus": round(bonus, 4),
            "adjusted_change_pct": round(adjusted, 4),
            **detail,
        }

    scored.sort(
        key=lambda item: (
            _to_float((item.get("theme_heat") or {}).get("adjusted_change_pct", item.get("change_pct")), default=-999.0),
            -_to_int(item.get("source_rank")),
        ),
        reverse=True,
    )
    return scored[:limit]


def _observed_themes(concepts: list[dict]) -> dict[str, tuple[int, float, list]] | None:
    """Read today's evidence without advancing the ledger. None means no concept observation."""
    today_map: dict[str, tuple[int, float, list]] = {}
    observed = False
    for i, c in enumerate(concepts, start=1):
        if not isinstance(c, dict):
            continue
        raw_name = c.get("name")
        if not isinstance(raw_name, str) or not raw_name.strip() or is_pseudo_theme(raw_name):
            continue
        if c.get("source") == INDUSTRY_FALLBACK_SOURCE:
            continue
        name = _sanitize(raw_name.strip())
        if not name or is_pseudo_theme(name):
            continue
        observed = True
        source_rank = _to_int(c.get("source_rank"), default=i)
        if source_rank > THEME_TOP_RANK:
            continue
        pct = _to_float(c.get("change_pct"))
        if pct >= THEME_MIN_CHANGE_PCT:
            today_map[name] = (source_rank, pct, c.get("top_gainers") or [])
    return today_map if observed else None


def update(
    registry: dict[str, Any],
    today_str: str,
    concepts: list[dict],
    logger: logging.Logger | None = None,
) -> dict[str, Any]:
    themes = registry["themes"] = _valid_themes(registry.get("themes"))
    today_map = _observed_themes(concepts)
    # A missing or industry-only concept board says nothing about theme absence.
    if today_map is None:
        return registry

    for name, th in themes.items():
        if name not in today_map:
            already_recorded_today = _has_history_for_today(th, today_str, present=False)
            _append_top15_history(th, today_str, present=False, rank=None, change_pct=None)
            if not already_recorded_today:
                th["absent_days"] = th.get("absent_days", 0) + 1
            if th["absent_days"] >= THEME_DORMANT_ABSENT:
                th["state"] = "dormant"
            elif th["absent_days"] >= THEME_DECLINING_ABSENT and th["state"] not in ("declining", "dormant"):
                th["state"] = "declining"

    for name, (rank, pct, gainers) in today_map.items():
        is_new_theme = name not in themes
        if is_new_theme:
            themes[name] = _empty_theme(today_str)
        th = themes[name]
        already_recorded_today = not is_new_theme and (
            _has_history_for_today(th, today_str, present=True) or th.get("last_seen_date") == today_str
        )
        th["absent_days"] = 0
        th["last_seen_date"] = today_str
        _append_top15_history(th, today_str, present=True, rank=rank, change_pct=pct)
        if already_recorded_today:
            continue

        th["day_count"] = th.get("day_count", 0) + 1
        th["total_day_count"] = th.get("total_day_count", 0) + 1
        rec = th.get("recent_change_pcts", [])
        rec.append(pct)
        th["recent_change_pcts"] = rec[-7:]

        counts: dict[str, int] = th.get("anchor_count", {})
        for g in gainers[:3]:
            gname = _sanitize((g.get("name") or "").strip())
            if gname:
                counts[gname] = counts.get(gname, 0) + 1
        th["anchor_count"] = counts
        th["anchor_stocks"] = sorted(counts, key=counts.get, reverse=True)[:2]

        _transition(th, rank, pct)

    registry["updated_date"] = today_str
    return registry


def save(registry: dict[str, Any], path: Path = REGISTRY_PATH) -> None:
    write_json_atomic(path, {**registry, "themes": _valid_themes(registry.get("themes"))})
    _registry_snapshot.cache_clear()


def to_prompt_block(registry: dict[str, Any], concepts: list[dict] | None = None) -> str:
    themes = _valid_themes(registry.get("themes"))
    order = {"peak": 0, "growing": 1, "declining": 2, "emerging": 3}
    active = [
        (name, th) for name, th in themes.items()
        if th.get("state") != "dormant"
    ]
    active.sort(key=lambda x: (order.get(x[1].get("state"), 99), -x[1].get("total_day_count", x[1].get("day_count", 0))))
    if not active:
        return ""

    visible = active[:THEME_INJECT_MAX]
    # Refill only declining slots. Keep every other visible theme in its original position.
    slots = [i for i, (_, th) in enumerate(visible) if th.get("state") == "declining"]
    if slots and (current := _observed_themes(concepts or [])):
        returning = [
            (name, th) for name, th in active[THEME_INJECT_MAX:]
            if th.get("state") == "emerging" and name in current
        ]
        declining = [visible[i] for i in slots]
        for i, item in zip(slots, returning + declining):
            visible[i] = item

    lines = ["【主线账本（跨日记忆）】"]
    state_label = {"emerging": "观察期", "growing": "强势延续", "peak": "加速顶", "declining": "弱化中"}
    for name, th in visible:
        state = th.get("state", "")
        dc = th.get("total_day_count") or th.get("day_count", 0)
        anchors = "/".join(th.get("anchor_stocks", [])[:2]) or "暂无"
        note = _sanitize(th.get("phase_note") or th.get("peak_note") or "")
        label = state_label.get(state, state)
        line = f"- {name}：{label}，累计{dc}天，锚定股：{anchors}"
        if note:
            line += f"，当前：{note}"
        lines.append(line)
    return "\n".join(lines)
