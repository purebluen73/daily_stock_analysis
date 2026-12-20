"""Availability contracts for time-bearing inputs consumed by the intraday daemon."""

import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from enum import Enum, auto

from core.ledger_pit import HERD_USABLE_QUOTE, MarketTimestamp, herd_row_quote, rolling_final_visible
from core.trading_calendar import (
    MARKET_TZ, CalendarYearUnsupported, is_cn_trading_day, prev_cn_trading_days,
)


class PITSource(Enum):
    EVENING = auto()
    HERD = auto()
    HOTSPOTS = auto()
    SPOT = auto()
    DAILY_BAR = auto()
    REPORT = auto()
    RANK = auto()
    FEEDBACK = auto()


@dataclass(frozen=True)
class PITCutoff:
    at: datetime

    def __post_init__(self):
        if self.at.utcoffset() is None:
            raise ValueError("PIT cutoff requires an aware datetime")
        object.__setattr__(self, "at", self.at.astimezone(MARKET_TZ))


@dataclass(frozen=True)
class SpotClocks:
    requested_at: datetime
    as_of: object
    max_age: timedelta
    row_times: tuple[object, ...] = ()


_FULL_CLOCK = re.compile(
    r"(?P<wall>[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}(?::[0-9]{2})?)"
    r"(?:[.,](?P<fraction>[0-9]{1,9}))?(?P<offset>Z|[+-][0-9]{2}(?::?[0-9]{2})?)?"
)
_SESSION_DATE = re.compile(r"[0-9]{4}(?:-[0-9]{2}-[0-9]{2}|[0-9]{4})")
_HOTSPOT_DATE = re.compile(r"[0-9]{4}-[0-9]{1,2}-[0-9]{1,2}")
HERD_CLOCK_FIELDS = ("quote_time", "snapshot_time", "generated_at")
_Instant = tuple[datetime, int]  # The second member preserves digits below a microsecond.


def _market_instant(stamp: datetime) -> _Instant:
    local = stamp.replace(tzinfo=MARKET_TZ) if stamp.utcoffset() is None else stamp.astimezone(MARKET_TZ)
    return local, getattr(stamp, "nanosecond", 0)


def _clock(value: object) -> _Instant | None:
    match = _FULL_CLOCK.fullmatch(value.strip()) if isinstance(value, str) else None
    if not match:
        return None
    wall, fraction, offset = match.groups()
    if fraction and len(wall) != 19:
        return None
    if offset not in (None, "Z") and len(offset) > 3 and int(offset[-2:]) >= 60:
        return None
    digits = (fraction or "").ljust(9, "0")
    try:
        stamp = datetime.fromisoformat(f"{wall}.{digits[:6]}{offset or ''}" if fraction else value.strip())
        return _market_instant(stamp)[0], int(digits[6:])
    except (ValueError, OverflowError):
        return None


def _session(value: object, *, hotspot: bool = False) -> date | None:
    if not isinstance(value, str):
        return None
    raw = value.strip()
    try:
        if _SESSION_DATE.fullmatch(raw):
            return date.fromisoformat(raw)
        if hotspot and _HOTSPOT_DATE.fullmatch(raw):
            return date(*map(int, raw.split("-")))
    except ValueError:
        pass
    return None


def _evening_clocks(payload: dict, today: date) -> tuple[_Instant, ...] | None:
    day = _session(payload.get("source_date"))
    if day is None or day > today or not is_cn_trading_day(day):
        return None
    if day != today:
        try:
            if day != prev_cn_trading_days(today, 1)[0]:
                return None
        except CalendarYearUnsupported:
            return None
    extracted = _clock(payload.get("generated_at"))
    if extracted is None or extracted[0].date() < day:
        return None
    raw_published = payload.get("evening_review_generated_at")
    if raw_published is None:
        return (extracted,)
    published = _clock(raw_published)
    if published is None or published[0].date() < day:
        return None
    if published > extracted:
        # Legacy local materialization clocks were truncated to whole seconds.
        raw_extracted = payload["generated_at"].strip()
        if raw_extracted != extracted[0].strftime("%Y-%m-%d %H:%M:%S") or (
            published[0].replace(microsecond=0) != extracted[0]
        ):
            return None
    return extracted, published


def _herd_clocks(payload: dict, cutoff: PITCutoff) -> tuple[_Instant, ...] | None:
    day = _session(payload.get("trading_day", payload.get("date")))
    if (day is None or not is_cn_trading_day(day)
            or ("date" in payload and _session(payload["date"]) != day)):
        return None
    clocks = []
    for field in HERD_CLOCK_FIELDS:
        stamp = _clock(payload.get(field))
        if stamp is None or stamp[0].date() < day or (clocks and stamp < clocks[-1]):
            return None
        if field != "generated_at" and stamp[0].date() != day:
            return None
        clocks.append(stamp)
    observed = MarketTimestamp(*clocks[1])
    if (herd_row_quote(payload, observed).status not in HERD_USABLE_QUOTE
            or not rolling_final_visible(payload, MarketTimestamp(*_market_instant(cutoff.at)))):
        return None
    return tuple(clocks)


def _hotspot_clocks(payload: dict, today: date) -> tuple[_Instant, ...] | None:
    label = payload.get("date")
    publication = _clock(label)
    session = publication[0].date() if publication is not None else _session(label, hotspot=True)
    if session != today or not is_cn_trading_day(today):
        return None
    clocks = [publication] if publication is not None else []
    for field in ("generated_at", "published_at", "snapshot_time", "quote_time", "as_of", "updated_at", "timestamp"):
        if field in payload:
            stamp = _clock(payload[field])
            if stamp is None or stamp[0].date() != today:
                return None
            clocks.append(stamp)
    return tuple(clocks)


def _spot_clocks(value: object, cutoff: PITCutoff) -> tuple[_Instant, ...] | None:
    if not isinstance(value, SpotClocks):
        return None
    requested = _market_instant(value.requested_at)
    today = cutoff.at.date()
    if requested[0].date() != today or not is_cn_trading_day(today):
        return None
    earliest = (cutoff.at - value.max_age, getattr(cutoff.at, "nanosecond", 0))
    if requested <= earliest:
        return None
    quotes = []
    for raw in (value.as_of, *value.row_times):
        stamp = _clock(raw)
        if stamp is None or stamp[0].date() != today or stamp[0].time() < time(9, 15) or stamp <= earliest:
            return None
        quotes.append(stamp)
    return (requested, *quotes)


def _feedback_clock(value: object) -> _Instant | None:
    day = _session(value)
    if day is not None and day < date.max:
        # A date-only feedback record can have been produced at any point that day.
        return datetime.combine(day + timedelta(days=1), time.min, MARKET_TZ), 0
    return _clock(value)


def visible_at(source: PITSource, value: object, cutoff: PITCutoff) -> bool:
    """Apply source-specific clock semantics and one inclusive knowledge cutoff."""
    today = cutoff.at.date()
    if source is PITSource.SPOT:
        clocks = _spot_clocks(value, cutoff)
    elif source is PITSource.DAILY_BAR:
        day = _session(value)
        clocks = ((datetime.combine(day, time(15), MARKET_TZ), 0),) if day and is_cn_trading_day(day) else None
    elif source is PITSource.FEEDBACK:
        stamp = _feedback_clock(value)
        clocks = (stamp,) if stamp else None
    elif not isinstance(value, dict):
        return False
    elif source is PITSource.EVENING:
        clocks = _evening_clocks(value, today)
    elif source is PITSource.HERD:
        clocks = _herd_clocks(value, cutoff)
    elif source is PITSource.HOTSPOTS:
        clocks = _hotspot_clocks(value, today)
    elif source is PITSource.REPORT:
        stamp = _clock(value.get("generated_at"))
        clocks = (stamp,) if stamp else None
    elif source is PITSource.RANK:
        stamp = _clock(value.get("timestamp"))
        clocks = (stamp,) if stamp and stamp[0].date() == today and is_cn_trading_day(today) else None
    else:
        return False
    latest = _market_instant(cutoff.at)
    return clocks is not None and all(stamp <= latest for stamp in clocks)


def observation_second(value: object) -> datetime | None:
    """Canonical key component for the existing second-resolution simulation rows."""
    stamp = _clock(value)
    return stamp[0].replace(microsecond=0) if stamp else None
