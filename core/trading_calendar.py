"""
A-share Trading Calendar — CN market holiday awareness.

Pure data module. Provides is_cn_trading_day() and date navigation utilities.
NO guard/runner logic here — that belongs in task_runner.py.

Update CN_MARKET_HOLIDAYS annually when CSRC publishes the next year's calendar
(typically late December). Only weekday holidays need to be listed.
"""
from __future__ import annotations

import datetime as dt
import logging

logger = logging.getLogger(__name__)

MARKET_TZ = dt.timezone(dt.timedelta(hours=8))

# Only list weekday holidays (weekends already excluded by weekday check).
# Source: SSE 2024-12-23 notice (2025) / SSE 2025-12-22 notice (2026) / SSE 2026-12-23 notice (2027).
CN_MARKET_HOLIDAYS: set[dt.date] = {
    # ---- 2025 ----
    dt.date(2025, 1, 1),                                                    # 元旦
    dt.date(2025, 1, 28), dt.date(2025, 1, 29), dt.date(2025, 1, 30),      # 春节
    dt.date(2025, 1, 31), dt.date(2025, 2, 3), dt.date(2025, 2, 4),
    dt.date(2025, 4, 4),                                                    # 清明
    dt.date(2025, 5, 1), dt.date(2025, 5, 2), dt.date(2025, 5, 5),         # 劳动节
    dt.date(2025, 6, 2),                                                    # 端午
    dt.date(2025, 10, 1), dt.date(2025, 10, 2), dt.date(2025, 10, 3),      # 国庆+中秋
    dt.date(2025, 10, 6), dt.date(2025, 10, 7), dt.date(2025, 10, 8),

    # ---- 2026 ----
    dt.date(2026, 1, 1), dt.date(2026, 1, 2),                              # 元旦
    dt.date(2026, 2, 16), dt.date(2026, 2, 17), dt.date(2026, 2, 18),      # 春节
    dt.date(2026, 2, 19), dt.date(2026, 2, 20), dt.date(2026, 2, 23),
    dt.date(2026, 4, 6),                                                    # 清明
    dt.date(2026, 5, 1), dt.date(2026, 5, 4), dt.date(2026, 5, 5),         # 劳动节
    dt.date(2026, 6, 19),                                                   # 端午
    dt.date(2026, 9, 25),                                                   # 中秋
    dt.date(2026, 10, 1), dt.date(2026, 10, 2),                            # 国庆
    dt.date(2026, 10, 5), dt.date(2026, 10, 6), dt.date(2026, 10, 7),

    # ---- 2027 ----
    dt.date(2027, 1, 1),                                                    # 元旦
    dt.date(2027, 2, 5), dt.date(2027, 2, 8), dt.date(2027, 2, 9),         # 春节
    dt.date(2027, 2, 10), dt.date(2027, 2, 11), dt.date(2027, 2, 12),
    dt.date(2027, 4, 5),                                                    # 清明
    dt.date(2027, 5, 3), dt.date(2027, 5, 4), dt.date(2027, 5, 5),         # 劳动节
    dt.date(2027, 6, 9),                                                    # 端午
    dt.date(2027, 9, 15),                                                   # 中秋
    dt.date(2027, 10, 1), dt.date(2027, 10, 4), dt.date(2027, 10, 5),      # 国庆
    dt.date(2027, 10, 6), dt.date(2027, 10, 7),
}

# Auto-derive from holiday data — single source of truth.
_KNOWN_YEARS: set[int] = {d.year for d in CN_MARKET_HOLIDAYS}
_MAX_SEARCH_DAYS = 400
_warned_unknown_years: set[int] = set()


class CalendarYearUnsupported(Exception):
    """Raised when search cannot find a trading day within the supported range."""
    pass


def supported_years() -> list[int]:
    return sorted(_KNOWN_YEARS)


def is_supported_year(year: int) -> bool:
    return year in _KNOWN_YEARS


def is_cn_trading_day(d: dt.date | None = None) -> bool:
    """Weekend -> False. Unknown year -> False (fail-closed, once-per-process warning)."""
    if d is None:
        d = dt.datetime.now(MARKET_TZ).date()
    if d.weekday() >= 5:
        return False
    if d.year not in _KNOWN_YEARS:
        if d.year not in _warned_unknown_years:
            _warned_unknown_years.add(d.year)
            logger.warning(
                "trading_calendar: year %d not in known set %s. "
                "Fail-closed. Update CN_MARKET_HOLIDAYS.",
                d.year, sorted(_KNOWN_YEARS),
            )
        return False
    return d not in CN_MARKET_HOLIDAYS


def prev_cn_trading_days(ref_date: dt.date, count: int, inclusive: bool = False) -> list[dt.date]:
    if count <= 0:
        raise ValueError(f"count must be > 0, got {count}")
    result: list[dt.date] = []
    d = ref_date if inclusive else ref_date - dt.timedelta(days=1)
    searched = 0
    while len(result) < count:
        if searched >= _MAX_SEARCH_DAYS:
            raise CalendarYearUnsupported(
                f"Cannot find {count} trading days from {ref_date} within {_MAX_SEARCH_DAYS} days."
            )
        if is_cn_trading_day(d):
            result.append(d)
        d -= dt.timedelta(days=1)
        searched += 1
    return result


def next_cn_trading_day(d: dt.date) -> dt.date:
    nd = d + dt.timedelta(days=1)
    searched = 0
    while not is_cn_trading_day(nd):
        searched += 1
        if searched >= _MAX_SEARCH_DAYS:
            raise CalendarYearUnsupported(
                f"Cannot find next trading day after {d} within {_MAX_SEARCH_DAYS} days."
            )
        nd += dt.timedelta(days=1)
    return nd
