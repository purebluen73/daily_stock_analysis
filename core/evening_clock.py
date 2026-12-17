"""Source timestamps and point-in-time cutoffs for evening reports."""
from __future__ import annotations

import datetime as dt
import re

import pandas as pd

from core.trading_calendar import MARKET_TZ


_DATED_TIME = re.compile(
    r"(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{4}/[0-9]{2}/[0-9]{2}|[0-9]{8})"
    r"[Tt ](?:[01][0-9]|2[0-3]):?[0-5][0-9](?::?[0-5][0-9](?:[.,][0-9]{1,9})?)?"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3]):?[0-5][0-9])?"
)


def parse_source_timestamp(value: object, *, naive_tz: dt.tzinfo = MARKET_TZ) -> pd.Timestamp | None:
    """Parse a dated ISO or compact quote clock and normalize it to Shanghai time."""
    text = str(value).strip()
    if len(text) in (12, 14) and text.isascii() and text.isdecimal():
        text = f"{text[:8]}T{text[8:]}"
    if not _DATED_TIME.fullmatch(text):
        return None
    try:
        stamp = pd.Timestamp(text.replace("/", "-").replace(",", "."))
        if stamp.tzinfo is None:
            stamp = stamp.tz_localize(naive_tz)
        return stamp.tz_convert(MARKET_TZ)
    except (ValueError, OverflowError):
        return None


def evening_pit_cutoff(day: dt.date, checked: dt.datetime) -> dt.datetime:
    checked = checked.astimezone(MARKET_TZ)
    if day < checked.date():
        return dt.datetime.combine(day, dt.time(21), MARKET_TZ)
    return checked
