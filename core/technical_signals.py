"""Shared technical signal collector for stock-analysis reports.

The signals in this module are evidence, not gates. Missing data must not
downgrade a stock; only explicit failed structures should be risk evidence.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from core.data_provider import get_provider

MAX_1H_BARS = 900
RECENT_TRIGGER_BARS = 12
RECENT_SCAN_BARS = 80


def _pick_column(df: pd.DataFrame, candidates: list[str]) -> str | None:
    if df is None or df.empty:
        return None
    lower_map = {str(col).strip().lower(): col for col in df.columns}
    for candidate in candidates:
        col = lower_map.get(candidate.lower())
        if col is not None:
            return col
    return None


def normalize_1h_bars(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize akshare/Sina 60m bars into datetime/open/high/low/close."""
    if df is None or df.empty:
        return pd.DataFrame()

    date_col = _pick_column(df, ["datetime", "date", "day", "日期", "时间"])
    open_col = _pick_column(df, ["open", "开盘"])
    high_col = _pick_column(df, ["high", "最高"])
    low_col = _pick_column(df, ["low", "最低"])
    close_col = _pick_column(df, ["close", "收盘"])
    if not all([date_col, open_col, high_col, low_col, close_col]):
        return pd.DataFrame()

    out = pd.DataFrame(
        {
            "datetime": pd.to_datetime(df[date_col], errors="coerce"),
            "open": pd.to_numeric(df[open_col], errors="coerce"),
            "high": pd.to_numeric(df[high_col], errors="coerce"),
            "low": pd.to_numeric(df[low_col], errors="coerce"),
            "close": pd.to_numeric(df[close_col], errors="coerce"),
        }
    )
    out = out.dropna(subset=["datetime", "open", "high", "low", "close"])
    out = out.sort_values("datetime")
    out = out[(out["open"] > 0) & (out["high"] > 0) & (out["low"] > 0) & (out["close"] > 0)]
    return out.tail(MAX_1H_BARS).reset_index(drop=True)


def _round_float(value: Any, ndigits: int = 3) -> float | None:
    try:
        val = float(value)
        if np.isfinite(val):
            return round(val, ndigits)
    except (TypeError, ValueError):
        pass
    return None


def _is_inside(row: pd.Series, mother: pd.Series) -> bool:
    return float(row["high"]) <= float(mother["high"]) and float(row["low"]) >= float(mother["low"])


def _add_ma_fields(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["ma30"] = out["close"].rolling(30, min_periods=30).mean()
    out["ma120"] = out["close"].rolling(120, min_periods=120).mean()
    out["ema144"] = out["close"].ewm(span=144, adjust=False, min_periods=144).mean()
    out["ema169"] = out["close"].ewm(span=169, adjust=False, min_periods=169).mean()
    for col in ["ma30", "ma120", "ema144", "ema169"]:
        out[f"{col}_slope5_pct"] = (out[col] - out[col].shift(5)) / out[col].shift(5) * 100
    return out


def _detect_double_inside(df: pd.DataFrame) -> dict[str, Any]:
    if len(df) < 6:
        return {"state": "none", "reason": "insufficient_bars"}

    last_index = len(df) - 1
    start = max(2, last_index - RECENT_SCAN_BARS)
    latest_candidate: dict[str, Any] | None = None
    latest_triggered: dict[str, Any] | None = None
    latest_failed: dict[str, Any] | None = None

    for i in range(start, last_index + 1):
        mother = df.iloc[i - 2]
        first = df.iloc[i - 1]
        second = df.iloc[i]
        if not (_is_inside(first, mother) and _is_inside(second, mother)):
            continue

        mother_high = float(mother["high"])
        mother_low = float(mother["low"])
        end = min(last_index, i + 3)
        trigger_index = None
        fail_index = None
        for j in range(i + 1, end + 1):
            row = df.iloc[j]
            if trigger_index is None and float(row["high"]) > mother_high:
                trigger_index = j
            if fail_index is None and float(row["low"]) < mother_low:
                fail_index = j

        if trigger_index is not None and (fail_index is None or trigger_index <= fail_index):
            bars_since = last_index - trigger_index
            state = "triggered" if bars_since <= RECENT_TRIGGER_BARS else "expired"
            latest_candidate = {
                "state": state,
                "mother_high": _round_float(mother_high),
                "mother_low": _round_float(mother_low),
                "inside_end_time": str(second["datetime"]),
                "trigger_time": str(df.iloc[trigger_index]["datetime"]),
                "bars_since_trigger": int(bars_since),
                "_event_index": int(trigger_index),
            }
            if state == "triggered":
                latest_triggered = latest_candidate
        elif fail_index is not None:
            bars_since = last_index - fail_index
            state = "failed" if bars_since <= RECENT_TRIGGER_BARS else "expired"
            latest_candidate = {
                "state": state,
                "mother_high": _round_float(mother_high),
                "mother_low": _round_float(mother_low),
                "inside_end_time": str(second["datetime"]),
                "failed_time": str(df.iloc[fail_index]["datetime"]),
                "bars_since_failure": int(bars_since),
                "_event_index": int(fail_index),
            }
            if state == "failed":
                latest_failed = latest_candidate
        elif last_index - i <= 3:
            latest_candidate = {
                "state": "active_setup",
                "mother_high": _round_float(mother_high),
                "mother_low": _round_float(mother_low),
                "inside_end_time": str(second["datetime"]),
                "bars_since_setup": int(last_index - i),
                "_event_index": int(i),
            }
        else:
            latest_candidate = {
                "state": "expired",
                "mother_high": _round_float(mother_high),
                "mother_low": _round_float(mother_low),
                "inside_end_time": str(second["datetime"]),
                "_event_index": int(i),
            }

    if latest_triggered and (
        not latest_failed
        or int(latest_triggered.get("_event_index", -1)) >= int(latest_failed.get("_event_index", -1))
    ):
        latest_triggered.pop("_event_index", None)
        return latest_triggered

    if latest_candidate is None:
        return {"state": "none"}
    latest_candidate.pop("_event_index", None)
    return latest_candidate


def build_technical_signals_from_1h_df(code: str, df: pd.DataFrame) -> dict[str, Any]:
    """Build 1H double-inside and MA evidence from normalized/raw 1H bars."""
    bars = normalize_1h_bars(df)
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
    ma = {
        "close": _round_float(latest["close"]),
        "ma30": _round_float(latest["ma30"]),
        "ma120": _round_float(latest["ma120"]),
        "ema144": _round_float(latest["ema144"]),
        "ema169": _round_float(latest["ema169"]),
        "close_above_ma30": bool(latest["close"] > latest["ma30"]) if pd.notna(latest["ma30"]) else False,
        "close_above_ma120": bool(latest["close"] > latest["ma120"]) if pd.notna(latest["ma120"]) else False,
        "close_above_ema144": bool(latest["close"] > latest["ema144"]) if pd.notna(latest["ema144"]) else False,
        "close_above_ema169": bool(latest["close"] > latest["ema169"]) if pd.notna(latest["ema169"]) else False,
        "ma30_slope5_pct": _round_float(latest["ma30_slope5_pct"]),
        "ema144_slope5_pct": _round_float(latest["ema144_slope5_pct"]),
        "ema169_slope5_pct": _round_float(latest["ema169_slope5_pct"]),
    }
    ma["ma30_slope"] = (
        "up"
        if (ma["ma30_slope5_pct"] is not None and ma["ma30_slope5_pct"] > 0)
        else ("down" if ma["ma30_slope5_pct"] is not None and ma["ma30_slope5_pct"] < 0 else "flat")
    )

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


def collect_technical_signals(code: str) -> dict[str, Any]:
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
    payload = build_technical_signals_from_1h_df(str(code), result.data)
    payload["provider"] = result.provider
    return payload
