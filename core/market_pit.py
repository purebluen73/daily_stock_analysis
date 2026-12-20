"""Shanghai market time and point-in-time boundaries for provider data."""
import re
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from numbers import Integral

import pandas as pd

from core.trading_calendar import MARKET_TZ, is_cn_trading_day, supported_years

MARKET_CLOSE = time(15)
_CALENDAR_DATE = r"(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{4}/[0-9]{2}/[0-9]{2}|[0-9]{8})"
_FULL_TIMESTAMP = re.compile(
    rf"{_CALENDAR_DATE}[Tt ][0-9]{{2}}:[0-9]{{2}}(?::[0-9]{{2}}(?:[.,][0-9]{{1,9}})?)?"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3])(?::?[0-5][0-9])?)?"
)
_COMPACT_TIMESTAMP = re.compile(r"([0-9]{8})([0-9]{2})([0-9]{2})([0-9]{2})?")
_EPOCH_UNITS = {10: "s", 13: "ms"}


def as_market_time(value: datetime) -> datetime:
    if value.tzinfo == MARKET_TZ:
        return value
    return value.replace(tzinfo=MARKET_TZ) if value.tzinfo is None else value.astimezone(MARKET_TZ)


def market_timestamp(value: object) -> pd.Timestamp | None:
    """Parse a complete wall clock, compact feed timestamp or Unix timestamp."""
    try:
        if isinstance(value, pd.Timestamp):
            return as_market_time(value)
        if isinstance(value, datetime):
            return None if pd.isna(value) else as_market_time(pd.Timestamp(value))
        if isinstance(value, bool) or not isinstance(value, (str, Integral)):
            return None
        raw = str(value).strip()
        if match := _COMPACT_TIMESTAMP.fullmatch(raw):
            day, hour, minute, second = match.groups()
            raw = f"{day}T{hour}:{minute}:{second or '00'}"
        if _FULL_TIMESTAMP.fullmatch(raw):
            return as_market_time(pd.Timestamp(raw.replace("/", "-").replace(",", ".")))
        if raw.isascii() and raw.isdigit() and len(raw) in _EPOCH_UNITS:
            return pd.Timestamp(int(raw), unit=_EPOCH_UNITS[len(raw)], tz=MARKET_TZ)
    except (ValueError, OverflowError):
        pass
    return None


def session_date(value: object) -> date | None:
    """Parse a calendar label without assigning it a time of day."""
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if not isinstance(value, (str, Integral)) or isinstance(value, bool):
        return None
    raw = str(value).strip()
    if re.fullmatch(_CALENDAR_DATE, raw):
        try:
            return date.fromisoformat(raw.replace("/", "-"))
        except ValueError:
            return None
    return None


def market_day(value: object) -> date | None:
    """Parse a daily session label or the Shanghai date of a full timestamp."""
    day = session_date(value)
    if day is not None:
        return day
    stamp = market_timestamp(value)
    return stamp.date() if stamp is not None else None


@dataclass(frozen=True)
class PITCutoff:
    """Observation clock and inclusive visibility limit, normalized to Shanghai."""

    checked_at: datetime
    requested_at: datetime | None = None
    until: pd.Timestamp = field(init=False)

    def __post_init__(self):
        checked = market_timestamp(self.checked_at)
        requested = checked if self.requested_at is None else market_timestamp(self.requested_at)
        if checked is None or requested is None:
            raise ValueError("PIT cutoff requires valid clocks")
        object.__setattr__(self, "checked_at", checked)
        object.__setattr__(self, "until", min(checked, requested))


def timestamp_at_cutoff(
    value: object, cutoff: PITCutoff | datetime, *, after: datetime | None = None,
) -> pd.Timestamp | None:
    """Admit a source clock in (after, until], without truncating fractional time."""
    if isinstance(cutoff, datetime):
        cutoff = PITCutoff(cutoff)
    stamp = market_timestamp(value)
    if stamp is None or stamp > cutoff.until or (after is not None and stamp <= after):
        return None
    return stamp


@lru_cache(maxsize=1024)
def session_close(day: date) -> pd.Timestamp:
    return pd.Timestamp(datetime.combine(day, MARKET_CLOSE, MARKET_TZ))


@lru_cache(maxsize=1)
def _historical_sessions() -> frozenset[date]:
    # AkShare ships the Sina historical exchange calendar as package data.
    from akshare.futures.cons import get_calendar

    return frozenset(date.fromisoformat(value) for value in get_calendar())


def is_daily_trading_session(day: date) -> bool:
    if day.year < supported_years()[0]:
        return day in _historical_sessions()
    return is_cn_trading_day(day)


def daily_session_at_cutoff(value: object, cutoff: PITCutoff) -> date | None:
    """A trading session becomes visible at close, or at its own later source clock."""
    day = session_date(value)
    if day is None:
        stamp = timestamp_at_cutoff(value, cutoff)
        if stamp is None:
            return None
        day = stamp.date()
    return day if session_close(day) <= cutoff.until and is_daily_trading_session(day) else None


def last_closed_day(cutoff: PITCutoff) -> date:
    """Return a calendar upper bound for daily requests, including at close."""
    day = cutoff.until.date()
    return day if session_close(day) <= cutoff.until else day - timedelta(days=1)
