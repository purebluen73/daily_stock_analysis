"""跨日主线账本：加载、更新、注入 prompt 块。"""
from __future__ import annotations

import json
import logging
import re
import shutil
from pathlib import Path
from typing import Any

REGISTRY_PATH = Path("/opt/daily_stock_analysis/data/theme_registry.json")

# ── 状态机阈值 ────────────────────────────────────────────
THEME_TOP_RANK = 15              # 只跟踪概念日排名 ≤ 15 的板块
THEME_GROWING_MIN_DAYS = 3       # emerging → growing 所需连续天数  # UNCALIBRATED
THEME_GROWING_MIN_PCT = 2.0      # growing 要求日均涨幅 > 2%  # UNCALIBRATED
THEME_PEAK_GROWING_MIN_DAYS = 5  # growing → peak 所需连续 growing 天数  # UNCALIBRATED
THEME_PEAK_TOP_N = 3             # peak 要求当日位列概念前 N  # UNCALIBRATED
THEME_DECLINING_ABSENT = 2       # absent_days ≥ 2 → declining  # user-confirmed
THEME_DORMANT_ABSENT = 4         # absent_days ≥ 4 → dormant  # user-confirmed
THEME_MIN_CHANGE_PCT = 0.5       # 涨幅 < 0.5% 视为"未出现"
THEME_INJECT_MAX = 10            # prompt 注入最多 N 条（非 dormant）
THEME_CANDIDATE_POOL_SIZE = THEME_TOP_RANK  # 不扩池，只在原始 Top15 内做持续热度加权
THEME_HISTORY_MAX_DAYS = 120     # Top15 出现/缺席历史上限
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
    """Remove non-safe chars, collapse spaces, truncate to prevent prompt injection."""
    cleaned = _SAFE_TEXT_RE.sub(" ", str(s))
    collapsed = " ".join(cleaned.split())
    return collapsed[:maxlen].strip()


def _empty_theme(name: str, today: str) -> dict[str, Any]:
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


def load(path: Path = REGISTRY_PATH, logger: logging.Logger | None = None) -> dict[str, Any]:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            if logger:
                logger.warning("theme_registry corrupt, resetting: %s", exc)
            backup = path.with_suffix(".corrupt.json")
            try:
                shutil.copy2(path, backup)
            except Exception:
                pass
    return {"updated_date": "", "themes": {}}


def _transition(theme: dict, rank: int, change_pct: float) -> dict:
    """单条主线状态跃迁（确定性规则）。"""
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
    elif state == "peak":
        pass
    elif state == "declining":
        if theme["absent_days"] == 0 and avg_pct >= THEME_GROWING_MIN_PCT:
            theme["state"] = "emerging"
            theme["day_count"] = 1
    elif state == "dormant":
        theme["state"] = "emerging"
        theme["day_count"] = 1
    return theme


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _to_int(value: Any, default: int = 999) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _rank_strength(rank: int) -> float:
    if rank <= 0 or rank > THEME_TOP_RANK:
        return 0.0
    return max(0.0, (THEME_TOP_RANK - rank + 1) / THEME_TOP_RANK)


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


def rank_concepts_by_theme_heat(
    concepts: list[dict[str, Any]],
    registry: dict[str, Any] | None,
    today_str: str = "",
    limit: int = THEME_TOP_RANK,
    candidate_pool_size: int = THEME_CANDIDATE_POOL_SIZE,
) -> list[dict[str, Any]]:
    """Rank today's concept pool by board change plus bounded continuity bonus.

    The candidate pool is still today's board-change leaderboard. Historical heat
    can reorder close candidates, but it cannot revive a theme outside the pool.
    """
    if not isinstance(concepts, list) or not concepts:
        return []

    themes = (registry or {}).get("themes", {}) if isinstance(registry, dict) else {}
    raw_sorted = sorted(
        [
            {**item, "source_rank": _to_int(item.get("source_rank"), idx)}
            for idx, item in enumerate(concepts, start=1)
            if isinstance(item, dict)
        ],
        key=lambda item: _to_float(item.get("change_pct"), default=-999.0),
        reverse=True,
    )

    scored: list[dict[str, Any]] = []
    for raw_rank, item in enumerate(raw_sorted[:candidate_pool_size], start=1):
        name = _sanitize((item.get("name") or "").strip())
        change_pct = _to_float(item.get("change_pct"), default=0.0)
        theme = themes.get(name, {}) if isinstance(themes, dict) else {}
        bonus, detail = _continuity_bonus(theme if isinstance(theme, dict) else {}, raw_rank, change_pct, today_str)
        adjusted = change_pct * (1.0 + bonus) if change_pct > 0 else change_pct
        scored.append(
            {
                **item,
                "source_rank": raw_rank,
                "theme_heat": {
                    "raw_change_pct": round(change_pct, 4),
                    "continuity_bonus": round(bonus, 4),
                    "adjusted_change_pct": round(adjusted, 4),
                    **detail,
                },
            }
        )

    scored.sort(
        key=lambda item: (
            _to_float((item.get("theme_heat") or {}).get("adjusted_change_pct"), default=-999.0),
            -_to_int(item.get("source_rank")),
        ),
        reverse=True,
    )
    return scored[:limit]


def update(
    registry: dict[str, Any],
    today_str: str,
    concepts: list[dict],
    logger: logging.Logger | None = None,
) -> dict[str, Any]:
    """
    concepts: list of {name, change_pct, top_gainers:[{name,code,change_pct}]}
    只处理 rank ≤ THEME_TOP_RANK 且涨幅 ≥ THEME_MIN_CHANGE_PCT 的概念。
    """
    themes = registry.setdefault("themes", {})

    today_map: dict[str, tuple[int, float, list]] = {}
    for i, c in enumerate(concepts, start=1):
        source_rank = _to_int(c.get("source_rank"), default=i)
        if source_rank > THEME_TOP_RANK:
            continue
        name = _sanitize((c.get("name") or "").strip())
        try:
            pct = float(c.get("change_pct") or 0)
        except (ValueError, TypeError):
            pct = 0.0
        if name and pct >= THEME_MIN_CHANGE_PCT:
            today_map[name] = (source_rank, pct, c.get("top_gainers") or [])

    for name, th in list(themes.items()):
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
            themes[name] = _empty_theme(name, today_str)
        th = themes[name]
        already_recorded_today = (
            False if is_new_theme else _has_history_for_today(th, today_str, present=True) or th.get("last_seen_date") == today_str
        )
        th["absent_days"] = 0
        if not already_recorded_today:
            th["day_count"] = th.get("day_count", 0) + 1
            th["total_day_count"] = th.get("total_day_count", 0) + 1
        th["last_seen_date"] = today_str
        _append_top15_history(th, today_str, present=True, rank=rank, change_pct=pct)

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

        th = _transition(th, rank, pct)
        themes[name] = th

    registry["updated_date"] = today_str
    return registry


def save(registry: dict[str, Any], path: Path = REGISTRY_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp.json")
    tmp.write_text(json.dumps(registry, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.rename(path)


def to_prompt_block(registry: dict[str, Any]) -> str:
    """生成 prompt 注入块，仅含非 dormant 条目，按 state 优先级排序。"""
    themes = registry.get("themes", {})
    ORDER = {"peak": 0, "growing": 1, "declining": 2, "emerging": 3, "dormant": 99}
    active = [
        (name, th) for name, th in themes.items()
        if th.get("state") != "dormant"
    ]
    active.sort(key=lambda x: (ORDER.get(x[1].get("state", "dormant"), 99), -x[1].get("total_day_count", x[1].get("day_count", 0))))
    active = active[:THEME_INJECT_MAX]

    if not active:
        return ""

    lines = ["【主线账本（跨日记忆）】"]
    state_label = {"emerging": "观察期", "growing": "强势延续", "peak": "加速顶", "declining": "弱化中"}
    for name, th in active:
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
