"""Point-in-time checks for materialized evening-review sources."""

import re
from dataclasses import dataclass
from datetime import date, datetime

from pandas import Timestamp

from core.trading_calendar import (
    MARKET_TZ,
    CalendarYearUnsupported,
    is_cn_trading_day,
    is_supported_year,
    prev_cn_trading_days,
)

_DATE = re.compile(r"[0-9]{4}(?:-[0-9]{2}-[0-9]{2}|[0-9]{4})")
_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ](?:[01][0-9]|2[0-3]):[0-5][0-9]"
    r"(?::[0-5][0-9](?:[.,][0-9]{1,9})?)?(?:Z|[+-](?:[01][0-9]|2[0-3])(?::?[0-5][0-9])?)?"
)


def market_now() -> datetime:
    return datetime.now(MARKET_TZ)


@dataclass(frozen=True, slots=True)
class PITCutoff:
    as_of: datetime
    report_day: date | None = None

    def __post_init__(self):
        if not isinstance(self.as_of, datetime) or self.as_of.utcoffset() is None:
            raise ValueError("PIT cutoff requires a time zone")
        if self.report_day is not None and type(self.report_day) is not date:
            raise ValueError("PIT cutoff requires a market date")
        object.__setattr__(self, "as_of", self.as_of.astimezone(MARKET_TZ))

    @property
    def day(self) -> date:
        return self.report_day or self.as_of.date()


def parse_report_day(value) -> date | None:
    if type(value) is date:
        return value
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not _DATE.fullmatch(value):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def source_day(payload) -> date | None:
    return parse_report_day(payload.get("source_date")) if isinstance(payload, dict) else None


def validate_pit(value, cutoff: PITCutoff, *, earliest_day: date | None = None,
                 require_zone: bool = False) -> Timestamp | None:
    """Return a proven visible market timestamp, with inclusive nanosecond bounds."""
    if isinstance(value, str):
        value = value.strip()
        if not _TIMESTAMP.fullmatch(value):
            return None
        value = value.replace(",", ".")
    elif not isinstance(value, datetime):
        return None
    try:
        stamp = Timestamp(value)
        if stamp.tzinfo is None:
            if require_zone:
                return None
            stamp = stamp.tz_localize(MARKET_TZ)
        else:
            stamp = stamp.tz_convert(MARKET_TZ)
        day = stamp.date()
        if stamp <= cutoff.as_of and day <= cutoff.day and (earliest_day is None or day >= earliest_day):
            return stamp
    except (ValueError, OverflowError):
        pass
    return None


def _evening_available_at(payload, cutoff: PITCutoff) -> Timestamp | None:
    day = source_day(payload)
    if day is None or payload.get("source_type", "evening_review") != "evening_review":
        return None
    version = payload.get("schema_version", 1)
    if type(version) is not int or version != 1:
        return None
    raw_extracted = payload.get("generated_at")
    extracted = validate_pit(raw_extracted, cutoff, earliest_day=day)
    if extracted is None:
        return None

    raw_published = payload.get("evening_review_generated_at")
    if raw_published is None:
        return extracted
    published = validate_pit(raw_published, cutoff, earliest_day=day)
    if published is None:
        return None
    if published <= extracted:
        return extracted

    # The old writer truncated local materialization timestamps to whole seconds.
    if (isinstance(raw_extracted, str) and raw_extracted.strip() == extracted.strftime("%Y-%m-%d %H:%M:%S")
            and published.floor("s") == extracted):
        return published
    return None


def evening_report_available_at(payload, cutoff: PITCutoff) -> Timestamp | None:
    """Check the allowed sessions and return when the source was available."""
    day = source_day(payload)
    if day is None or day > min(cutoff.as_of.date(), cutoff.day) or not is_cn_trading_day(day):
        return None
    for anchor in {cutoff.as_of.date(), cutoff.day}:
        if not is_supported_year(anchor.year):
            return None
        if day != anchor:
            try:
                if day != prev_cn_trading_days(anchor, 1)[0]:
                    return None
            except CalendarYearUnsupported:
                return None
    return _evening_available_at(payload, cutoff)


def evening_source_visible_at(payload, cutoff: datetime) -> bool:
    """Source-only gate used by consumers with their own session window."""
    try:
        pit = PITCutoff(cutoff)
    except (ValueError, OverflowError):
        return False
    return _evening_available_at(payload, pit) is not None


def evening_source_for_report(payload, report_day: date, now: datetime) -> bool:
    try:
        pit = PITCutoff(now, report_day)
    except (ValueError, OverflowError):
        return False
    return evening_report_available_at(payload, pit) is not None
