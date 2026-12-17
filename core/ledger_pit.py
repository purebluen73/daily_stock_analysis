"""Parse and gate dated evidence used by ledger recovery and reconciliation."""
from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Literal, NamedTuple, overload

from core.risk_control import _unique_json_object
from core.trading_calendar import MARKET_TZ, is_cn_trading_day

_DAY = r"(?:[0-9]{8}|[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{4}/[0-9]{2}/[0-9]{2})"
_CLOCK = r"(?:[0-9]{2}:[0-9]{2}(?::[0-9]{2})?|[0-9]{4}(?:[0-9]{2})?)"
_CLOCK_WITH_ZONE = (
    rf"(?P<clock>{_CLOCK})(?P<fraction>[.,][0-9]{{1,9}}0*)?"
    r"(?P<zone>[Zz]|[+-][0-9]{2}(?::?[0-5][0-9])?)?"
)
_DATE_TIME = re.compile(rf"(?P<day>{_DAY})[Tt ]{_CLOCK_WITH_ZONE}")
_ANCHORED_CLOCK = re.compile(_CLOCK_WITH_ZONE)
_EPOCH = re.compile(r"(?P<whole>[0-9]{10}|[0-9]{13})(?:\.[0-9]{1,12})?")
_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
HERD_QUOTE_CLOCK_FIELDS = (
    "quote_time_raw", "f124", "quote_time", "ticktime", "time", "trade_time", "update_time", "datetime",
    "tencent_timestamp",
)
HERD_QUOTE_DAY_FIELDS = ("trading_day", "trade_date", "date")
HERD_USABLE_QUOTE = frozenset({"OK", "WARN"})


class MarketTimestamp(NamedTuple):
    # datetime keeps microseconds. SDK Timestamp.isoformat() can keep three more digits.
    instant: datetime
    extra_nanoseconds: int = 0

    def date(self) -> date:
        return self.instant.date()

    def local_text(self) -> str:
        seconds = self.instant.strftime("%Y-%m-%d %H:%M:%S")
        nanos = self.instant.microsecond * 1000 + self.extra_nanoseconds
        return f"{seconds}.{nanos:09d}".rstrip("0") if nanos else seconds


def _session_date(value: object) -> date | None:
    """Parse a day label without assigning it an availability time."""
    if type(value) is int and 10_000_000 <= value < 100_000_000:
        value = str(value)
    if not isinstance(value, str) or not re.fullmatch(_DAY, value.strip()):
        return None
    try:
        return date.fromisoformat(value.strip().replace("/", "-"))
    except ValueError:
        return None


def _market_timestamp(value: object, clock_day: date | None = None) -> MarketTimestamp | None:
    """Normalize a full timestamp to Shanghai without losing broker precision."""
    if isinstance(value, MarketTimestamp):
        return value
    if isinstance(value, datetime):
        local = value.replace(tzinfo=MARKET_TZ) if value.tzinfo is None else value.astimezone(MARKET_TZ)
        return MarketTimestamp(local)
    if type(value) not in (str, int, float):
        return None
    try:
        raw = str(value).strip()
        extra_nanoseconds = 0
        match = _DATE_TIME.fullmatch(raw)
        if match is None and clock_day is not None:
            match = _ANCHORED_CLOCK.fullmatch(raw)
        if match is not None:
            clock = match["clock"]
            fraction = match["fraction"] or ""
            if fraction and len(clock.replace(":", "")) != 6:
                return None
            zone = (match["zone"] or "").upper()
            day = date.fromisoformat(match["day"].replace("/", "-")) if match.re is _DATE_TIME else clock_day
            extra_nanoseconds = int(fraction[7:10].ljust(3, "0"))
            stamp = datetime.combine(day, time.fromisoformat(clock + fraction[:7] + zone))
        elif raw.isascii() and raw.isdigit() and len(raw) in (12, 14):
            stamp = datetime.combine(date.fromisoformat(raw[:8]), time.fromisoformat(raw[8:]))
        elif match := _EPOCH.fullmatch(raw):
            nanos = Decimal(raw).scaleb(9 if len(match["whole"]) == 10 else 6)
            if nanos != nanos.to_integral_value():
                return None
            micros, extra_nanoseconds = divmod(int(nanos), 1000)
            utc = _UNIX_EPOCH + timedelta(microseconds=micros)
            return MarketTimestamp(utc.astimezone(MARKET_TZ), extra_nanoseconds)
        else:
            return None
        local = stamp.replace(tzinfo=MARKET_TZ) if stamp.tzinfo is None else stamp.astimezone(MARKET_TZ)
        return MarketTimestamp(local, extra_nanoseconds)
    except (OverflowError, ValueError):
        return None


@dataclass(frozen=True, init=False)
class PITCutoff:
    instant: MarketTimestamp

    def __init__(self, observed_at: datetime | MarketTimestamp):
        stamp = _market_timestamp(observed_at)
        if stamp is None:
            raise ValueError("A PIT cutoff requires a valid observation instant")
        object.__setattr__(self, "instant", stamp)

    @property
    def day(self) -> date:
        return self.instant.date()

    @overload
    def check(self, value: object, *, day: date | None = None, date_label: Literal[False] = False,
              clock_day: date | None = None) -> MarketTimestamp | None: ...

    @overload
    def check(self, value: object, *, day: date | None = None, date_label: Literal[True]) -> date | None: ...

    def check(self, value: object, *, day: date | None = None, date_label: bool = False,
              clock_day: date | None = None) -> date | MarketTimestamp | None:
        """Parse the declared time format and enforce inclusive Shanghai visibility."""
        if date_label:
            label = _session_date(value)
            return label if label is not None and label <= self.day and (day is None or label == day) else None
        stamp = _market_timestamp(value, clock_day)
        return stamp if stamp is not None and stamp <= self.instant and (day is None or stamp.date() == day) else None


class HerdQuote(NamedTuple):
    stamp: MarketTimestamp | None
    field: str | None
    status: str


def _missing_clock(value: object) -> bool:
    return value is None or type(value) in (str, int, float) and str(value).strip().casefold() in {
        "", "-", "--", "none", "null", "0", "0.0",
    }


@lru_cache(maxsize=128, typed=True)
def _herd_clock(value: str | int | float, clock_day: date | None) -> MarketTimestamp | None:
    return _market_timestamp(value, clock_day)


def _intraday_quote_session(stamp: MarketTimestamp) -> bool:
    clock = stamp.instant.time()
    return (time(9, 15) <= clock < time(11, 30) or time(13) <= clock < time(15)
            or clock == time(11, 30) and stamp.extra_nanoseconds == 0)


def herd_quote_status(quote: object, snapshot: object) -> str:
    if _missing_clock(quote):
        return "UNKNOWN"
    stamp = _market_timestamp(quote)
    observed = snapshot.instant if isinstance(snapshot, PITCutoff) else _market_timestamp(snapshot)
    if stamp is None or observed is None or stamp.date() != observed.date() or stamp > observed:
        return "STALE"
    if not is_cn_trading_day(observed.date()):
        return "STALE"
    if observed.instant.time() >= time(15):
        start = MarketTimestamp(datetime.combine(stamp.date(), time(14, 55), MARKET_TZ))
        end = MarketTimestamp(datetime.combine(stamp.date(), time(15, 5), MARKET_TZ))
        return "OK" if start <= stamp <= end else "STALE"
    if not _intraday_quote_session(stamp) or not _intraday_quote_session(observed):
        return "STALE"
    for seconds, status in ((120, "OK"), (300, "WARN")):
        boundary = MarketTimestamp(observed.instant - timedelta(seconds=seconds), observed.extra_nanoseconds)
        if boundary <= stamp:
            return status
    return "STALE"


def herd_row_quote(row: dict, snapshot: object) -> HerdQuote:
    """Validate all row-local clocks against the same Shanghai observation."""
    day = stamp = source = None
    for field in HERD_QUOTE_DAY_FIELDS:
        raw = row.get(field)
        if _missing_clock(raw):
            continue
        label = _session_date(raw)
        if label is None or day is not None and label != day:
            return HerdQuote(None, field, "STALE")
        day = label
    for field in HERD_QUOTE_CLOCK_FIELDS:
        raw = row.get(field)
        if _missing_clock(raw):
            continue
        clock = _herd_clock(raw, day) if type(raw) in (str, int, float) else _market_timestamp(raw)
        if clock is None or day is not None and clock.date() != day or stamp is not None and clock != stamp:
            return HerdQuote(None, field, "STALE")
        stamp, source = clock, source or field
    status = herd_quote_status(stamp, snapshot)
    repairs = row.get("repair_quote_times", ())
    if not isinstance(repairs, (list, tuple)) or any(herd_quote_status(clock, snapshot) not in HERD_USABLE_QUOTE for clock in repairs):
        status = "STALE"
    return HerdQuote(stamp, source, status)


class _JsonFloat(float):
    def __new__(cls, token: str):
        value = super().__new__(cls, token)
        if not math.isfinite(value):
            raise ValueError("Non-finite JSON number")
        value.token = token
        return value


def _invalid_constant(token: str):
    raise ValueError(f"Invalid JSON constant {token}")


def _pit_json_options(clock_fields: tuple[str, ...]):
    def object_hook(pairs):
        row = _unique_json_object(pairs)
        for field in clock_fields:
            if isinstance(value := row.get(field), _JsonFloat):
                row[field] = value.token
        return row

    return dict(object_pairs_hook=object_hook, parse_float=_JsonFloat, parse_constant=_invalid_constant)


def loads_pit_json(content: bytes, clock_fields: tuple[str, ...]):
    """Keep exact numeric time tokens before JSON can round them to binary floats."""
    return json.loads(content, **_pit_json_options(clock_fields))


def read_pit_json(path: Path, clock_fields: tuple[str, ...]):
    try:
        with path.open(encoding="utf-8") as stream:
            return json.load(stream, **_pit_json_options(clock_fields))
    except (OSError, ValueError, RecursionError):
        return None
