"""Explicit schemas for market tables. Unknown columns cannot supply a signal."""
import re
from decimal import Decimal
from math import isfinite
from numbers import Real
from unicodedata import normalize

import numpy as np
import pandas as pd

OHLC = {"open": ("开盘",), "high": ("最高",), "low": ("最低",), "close": ("收盘",)}
DAILY_FIELDS = {
    "date": ("日期",),
    **OHLC,
    "volume": ("成交量",),
    "pct_chg": ("涨跌幅",),
    "turnover": ("换手率", "换手率(%)", "turnover_pct"),
    "adj_factor": (),
}
SHARES_PER_LOT = 100
_NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


def _label(text: str) -> str:
    return normalize("NFKC", text).strip().casefold()


def feed_columns(
    frame: pd.DataFrame, schema: dict[str, tuple[str, ...]], required: tuple[str, ...],
) -> dict[str, str] | None:
    """Bind each field to one column by name. Reject missing or ambiguous bindings."""
    if not isinstance(frame, pd.DataFrame):
        return None
    aliases = {alias: field for field, names in schema.items() for alias in (field, *names)}
    columns = {}
    for col in frame.columns:
        field = aliases.get(_label(col)) if isinstance(col, str) else None
        if field is None:
            continue
        if field in columns:
            return None
        columns[field] = col
    return columns if all(field in columns for field in required) else None


def finite_number(value: object) -> float | None:
    if isinstance(value, str):
        value = value.strip()
        if not _NUMBER.fullmatch(value):
            return None
    elif not isinstance(value, (Real, Decimal)):
        return None
    if pd.api.types.is_bool(value):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if isfinite(number) else None


def numeric_column(series: pd.Series) -> pd.Series:
    if series.dtype.kind in "iuf":
        return series.where(np.isfinite(series))
    valid = series.map(lambda value: finite_number(value) is not None)
    return pd.to_numeric(series.where(valid), errors="coerce")


def _turnover_points(value: object, multiplier: int) -> float | None:
    if isinstance(value, str):
        value = _label(value)
        if value.endswith("%"):
            value, multiplier = value[:-1], 1
    number = finite_number(value)
    return finite_number(number * multiplier) if number is not None and number >= 0 else None


def normalize_daily_frame(frame: pd.DataFrame, source: str) -> pd.DataFrame:
    """Return recognized daily fields in lots and percentage points."""
    columns = feed_columns(frame, DAILY_FIELDS, ("date", "close"))
    if columns is None:
        return pd.DataFrame()
    normalized = frame.rename(columns={col: field for field, col in columns.items()})
    for field in columns.keys() - {"date", "turnover"}:
        normalized[field] = numeric_column(normalized[field])
    if "volume" in columns and source == "sina":
        normalized["volume"] /= SHARES_PER_LOT
    if "turnover" in columns:
        # AkShare Sina's bare turnover is volume / outstanding_share.
        # Eastmoney kline f61 and explicitly percent-labeled columns are in points.
        multiplier = 100 if source == "sina" and _label(columns["turnover"]) == "turnover" else 1
        normalized["turnover"] = normalized["turnover"].map(lambda value: _turnover_points(value, multiplier))
    prices = [field for field in OHLC if field in columns]
    valid = normalized[prices].gt(0).fillna(False).all(axis=1)
    if "volume" in columns:
        valid &= normalized["volume"].ge(0)
    return normalized.loc[valid]


def unique_rows(frame: pd.DataFrame, key: str, fields: list[str]) -> pd.DataFrame:
    """Collapse replays of a row and omit identities carrying conflicting values."""
    if frame[key].is_unique:
        return frame
    distinct = frame.drop_duplicates(subset=fields)
    return distinct.loc[~distinct[key].duplicated(keep=False)]
