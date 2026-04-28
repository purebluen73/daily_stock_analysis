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
        if i > THEME_TOP_RANK:
            break
        name = _sanitize((c.get("name") or "").strip())
        try:
            pct = float(c.get("change_pct") or 0)
        except (ValueError, TypeError):
            pct = 0.0
        if name and pct >= THEME_MIN_CHANGE_PCT:
            today_map[name] = (i, pct, c.get("top_gainers") or [])

    for name, th in list(themes.items()):
        if name not in today_map:
            th["absent_days"] = th.get("absent_days", 0) + 1
            if th["absent_days"] >= THEME_DORMANT_ABSENT:
                th["state"] = "dormant"
            elif th["absent_days"] >= THEME_DECLINING_ABSENT and th["state"] not in ("declining", "dormant"):
                th["state"] = "declining"

    for name, (rank, pct, gainers) in today_map.items():
        if name not in themes:
            themes[name] = _empty_theme(name, today_str)
        th = themes[name]
        th["absent_days"] = 0
        th["day_count"] = th.get("day_count", 0) + 1
        th["total_day_count"] = th.get("total_day_count", 0) + 1
        th["last_seen_date"] = today_str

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
