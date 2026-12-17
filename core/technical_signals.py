"""Missing 1H evidence is neutral."""

from __future__ import annotations

from datetime import datetime
from math import isfinite
from typing import Any

import numpy as np
import pandas as pd

from core.data_provider import get_provider
from core.feed_schema import OHLC, feed_columns, numeric_column, unique_rows
from core.market_pit import PITCutoff, market_timestamp, session_date, timestamp_at_cutoff
from core.trading_calendar import MARKET_TZ
from utils import float_or

MAX_1H_BARS = 900
RECENT_TRIGGER_BARS = 12
RECENT_SCAN_BARS = 80


def normalize_1h_bars(df: pd.DataFrame, *, cutoff: datetime | None = None) -> pd.DataFrame:
    """Normalize akshare/Sina 60m bars into datetime/open/high/low/close."""
    if df is None or df.empty:
        return pd.DataFrame()

    schema = {"datetime": ("day", "时间"), "date": ("日期",), **OHLC}
    columns = feed_columns(df, schema, tuple(OHLC))
    requested = market_timestamp(cutoff) if cutoff is not None else None
    if columns is None or (cutoff is not None and requested is None):
        return pd.DataFrame()

    clock_col = columns.get("datetime", columns.get("date"))
    if clock_col is None:
        return pd.DataFrame()
    window = PITCutoff(datetime.now(MARKET_TZ), requested)
    timestamps = df[clock_col].map(lambda value: timestamp_at_cutoff(value, window))
    if "date" in columns and clock_col != columns["date"]:
        days = df[columns["date"]].map(session_date)
        timestamps = timestamps.where(timestamps.map(lambda stamp: stamp.date() if pd.notna(stamp) else None).eq(days))
    timestamps = pd.to_datetime(timestamps, utc=True).dt.tz_convert(MARKET_TZ).dt.tz_localize(None)
    out = pd.DataFrame({
        "datetime": timestamps,
        **{field: numeric_column(df[columns[field]]) for field in OHLC},
    }).dropna()
    valid = np.ones(len(out), dtype=bool)
    for field in ("open", "high", "low", "close"):
        valid &= out[field].gt(0).to_numpy(dtype=bool, na_value=False)
    out = unique_rows(out.loc[valid], "datetime", list(out.columns))
    if not out["datetime"].is_monotonic_increasing:
        out = out.sort_values("datetime")
    return out.tail(MAX_1H_BARS).reset_index(drop=True)


def _round_float(value: Any, ndigits: int = 3) -> float | None:
    val = float_or(value, None)
    return round(val, ndigits) if val is not None and isfinite(val) else None


def _add_ma_fields(df: pd.DataFrame) -> pd.DataFrame:
    close = df["close"]
    # Preserve the rolling and EMA kernels at exact comparison boundaries.
    values = {
        "ma30": close.rolling(30).mean().to_numpy(),
        "ma120": close.rolling(120).mean().to_numpy(),
        "ema144": close.ewm(span=144, adjust=False, min_periods=144).mean().to_numpy(),
        "ema169": close.ewm(span=169, adjust=False, min_periods=169).mean().to_numpy(),
    }
    slopes = {}
    with np.errstate(divide="ignore", invalid="ignore"):
        for name, series in values.items():
            slope = np.full(len(series), np.nan)
            slope[5:] = (series[5:] - series[:-5]) / series[:-5] * 100
            slopes[f"{name}_slope5_pct"] = slope
    return df.assign(**values, **slopes)


def _detect_double_inside(df: pd.DataFrame) -> dict[str, Any]:
    if len(df) < 6:
        return {"state": "none", "reason": "insufficient_bars"}

    last_index = len(df) - 1
    start = max(2, last_index - RECENT_SCAN_BARS)
    highs = df["high"].to_numpy(dtype=float)
    lows = df["low"].to_numpy(dtype=float)
    times = df["datetime"]
    mother_highs = highs[start - 2:-2]
    mother_lows = lows[start - 2:-2]
    setups = np.flatnonzero(
        (highs[start - 1:-1] <= mother_highs) & (highs[start:] <= mother_highs)
        & (lows[start - 1:-1] >= mother_lows) & (lows[start:] >= mother_lows)
    )

    latest_candidate = {"state": "none"}
    latest_triggered = None
    trigger_index = failure_index = -1
    for i in setups.tolist():
        i += start
        mother_high, mother_low = highs[i - 2], lows[i - 2]
        latest_candidate = {
            "state": "expired",
            "mother_high": _round_float(mother_high),
            "mother_low": _round_float(mother_low),
            "inside_end_time": str(times.iat[i]),
        }
        for j in range(i + 1, min(last_index, i + 3) + 1):
            bars_since = last_index - j
            recent = bars_since <= RECENT_TRIGGER_BARS
            # The first break wins. A bar breaking both levels counts as an up break.
            if highs[j] > mother_high:
                latest_candidate.update(trigger_time=str(times.iat[j]), bars_since_trigger=bars_since)
                if recent:
                    latest_candidate["state"] = "triggered"
                    latest_triggered, trigger_index = latest_candidate, j
                break
            if lows[j] < mother_low:
                latest_candidate.update(failed_time=str(times.iat[j]), bars_since_failure=bars_since)
                if recent:
                    latest_candidate["state"] = "failed"
                    failure_index = j
                break
        else:
            if last_index - i <= 3:
                latest_candidate.update(state="active_setup", bars_since_setup=last_index - i)

    if latest_triggered is not None and trigger_index >= failure_index:
        return latest_triggered
    return latest_candidate


def build_technical_signals_from_1h_df(code: str, df: pd.DataFrame, *, cutoff: datetime | None = None) -> dict[str, Any]:
    """Build 1H double-inside and MA evidence from normalized/raw 1H bars."""
    bars = normalize_1h_bars(df, cutoff=cutoff)
    if len(bars) < 170:
        return {
            "schema_version": 1,
            "status": "unavailable",
            "code": str(code),
            "reason": f"insufficient_1h_bars:{len(bars)}",
            "evidence": {
                "attack": [],
                "trend": [],
                "risk": [],
                "neutral": ["1H技术指标数据不足；不得因此扣分或降级"],
            },
        }

    bars = _add_ma_fields(bars)
    latest = bars.iloc[-1]
    fields = ("ma30", "ma120", "ema144", "ema169")
    ma = {field: _round_float(latest[field]) for field in ("close", *fields)}
    ma.update({f"close_above_{field}": bool(latest["close"] > latest[field]) for field in fields})
    ma.update({field: _round_float(latest[field]) for field in ("ma30_slope5_pct", "ema144_slope5_pct", "ema169_slope5_pct")})
    slope = ma["ma30_slope5_pct"] or 0.0
    ma["ma30_slope"] = "up" if slope > 0 else "down" if slope < 0 else "flat"

    double_inside = _detect_double_inside(bars)
    attack: list[str] = []
    trend: list[str] = []
    risk: list[str] = []
    neutral: list[str] = []

    if double_inside.get("state") == "triggered":
        attack.append("1H双孕线上破")
    elif double_inside.get("state") == "active_setup":
        neutral.append("1H双孕线压缩中，等待上破确认")
    elif double_inside.get("state") == "failed":
        risk.append("1H双孕线下破失败")
    else:
        neutral.append("1H双孕线未触发；不得因此扣分或降级")

    if ma["close_above_ma30"]:
        trend.append("1H收盘站上MA30")
        if ma["ma30_slope"] == "up":
            trend.append("1H MA30上行")
    else:
        neutral.append("1H未站上MA30；仅表示缺少该项进攻增强，不得单独降级")

    triggered_above_ma30 = double_inside.get("state") == "triggered" and ma["close_above_ma30"]
    if triggered_above_ma30:
        attack.append("1H双孕线上破+站上MA30共振")

    if double_inside.get("state") == "triggered" and not ma["close_above_ma30"]:
        risk.append("1H双孕线上破后未站稳MA30")

    score_hint = 0
    if double_inside.get("state") == "triggered":
        score_hint += 7
    if triggered_above_ma30:
        score_hint += 5
    if triggered_above_ma30 and ma["ma30_slope"] == "up":
        score_hint += 1
    if double_inside.get("state") == "failed":
        score_hint -= 4

    return {
        "schema_version": 1,
        "status": "ready",
        "code": str(code),
        "timeframe": "1h",
        "as_of": str(latest["datetime"]),
        "double_inside_1h": double_inside,
        "ma_1h": ma,
        "triggered_above_ma30": bool(triggered_above_ma30),
        "score_hint": score_hint,
        "evidence": {
            "attack": attack,
            "trend": trend,
            "risk": risk,
            "neutral": neutral,
        },
    }


def collect_technical_signals(code: str, *, cutoff: datetime | None = None) -> dict[str, Any]:
    """Fetch and compute technical signals for a stock code."""
    result = get_provider().fetch_intraday_minute(str(code), period="60", adjust="qfq")
    if not result.ok:
        return {
            "schema_version": 1,
            "status": "unavailable",
            "code": str(code),
            "reason": result.error_code or "DATA_UNAVAILABLE",
            "provider": result.provider,
            "evidence": {
                "attack": [],
                "trend": [],
                "risk": [],
                "neutral": ["1H技术指标源不可用；不得因此扣分或降级"],
            },
        }
    payload = build_technical_signals_from_1h_df(str(code), result.data, cutoff=cutoff)
    payload["provider"] = result.provider
    return payload
