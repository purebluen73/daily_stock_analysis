import datetime as dt
import math
from dataclasses import dataclass, field
from enum import Enum
from typing import Any
from unicodedata import normalize

import numpy as np
import pandas as pd

from core.price_limit import DEFAULT_LIMIT_TOLERANCE_PCT, get_price_limit_pct, is_st_stock_name, normalize_stock_code
from core.trading_calendar import is_cn_trading_day, is_supported_year


class TrendStatus(Enum):
    STRONG_BULL = "强势多头"
    BULL = "多头排列"
    WEAK_BULL = "弱势多头"
    CONSOLIDATION = "盘整"
    WEAK_BEAR = "弱势空头"
    BEAR = "空头排列"
    STRONG_BEAR = "强势空头"


class VolumeStatus(Enum):
    HEAVY_VOLUME_UP = "放量上涨"
    HEAVY_VOLUME_DOWN = "放量下跌"
    SHRINK_VOLUME_UP = "缩量上涨"
    SHRINK_VOLUME_DOWN = "缩量回调"
    NORMAL = "量能正常"


class BuySignal(Enum):
    STRONG_BUY = "强烈买入"
    BUY = "买入"
    HOLD = "锁仓(妖股)"
    WAIT = "观望"
    SELL = "卖出"
    STRONG_SELL = "强烈卖出"


@dataclass
class TrendAnalysisResult:
    code: str
    trend_status: TrendStatus = TrendStatus.CONSOLIDATION
    ma_alignment: str = ""
    trend_strength: float = 0.0
    ma5: float = 0.0
    ma10: float = 0.0
    ma20: float = 0.0
    current_price: float = 0.0
    bias_ma5: float = 0.0
    volume_status: VolumeStatus = VolumeStatus.NORMAL
    volume_ratio_5d: float = 0.0
    support_levels: list[float] = field(default_factory=list)
    resistance_levels: list[float] = field(default_factory=list)
    buy_signal: BuySignal = BuySignal.WAIT
    signal_score: int = 0
    signal_reasons: list[str] = field(default_factory=list)
    limit_up_count_6d: int = 0
    is_demon: bool = False
    is_shrink_drop: bool = False
    semantic_tags: dict[str, Any] = field(default_factory=dict)
    vwap_data: dict[str, Any] = field(default_factory=dict)
    technical_signals: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            'code': self.code,
            'trend_status': self.trend_status.value,
            'ma_alignment': self.ma_alignment,
            'signal_score': self.signal_score,
            'buy_signal': self.buy_signal.value,
            'current_price': self.current_price,
            'bias_ma5': self.bias_ma5,
            'volume_ratio': self.volume_ratio_5d,
            'volume_status': self.volume_status.value,
            'limit_up_count': self.limit_up_count_6d,
            'limit_up_count_6d': self.limit_up_count_6d,
            'is_demon': self.is_demon,
            'is_shrink_drop': self.is_shrink_drop,
            'support': [round(x, 2) for x in self.support_levels],
            'resistance': [round(x, 2) for x in self.resistance_levels],
            'support_levels': [round(x, 2) for x in self.support_levels],
            'resistance_levels': [round(x, 2) for x in self.resistance_levels],
            'reasons': self.signal_reasons,
            'semantic_tags': self.semantic_tags,
            'vwap_data': self.vwap_data,
            'technical_signals': self.technical_signals,
        }


VWAP_PERIODS = (5, 10, 20, 60, 120)
_DAILY_COLUMNS = ("close", "high", "low", "open", "volume", "amount", "pct_chg")
_DEMON_WINDOW_SESSIONS = 6


def _coerce_trade_date(value: Any) -> dt.date | None:
    if value is None or pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.date()
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    text = str(value).strip()
    if not text:
        return None
    try:
        return dt.date.fromisoformat(text[:10])
    except ValueError:
        parsed = pd.to_datetime(text, errors="coerce")
        return None if pd.isna(parsed) else parsed.date()


def _is_exchange_trading_day(day: dt.date) -> bool:
    if is_supported_year(day.year):
        return is_cn_trading_day(day)
    return day.weekday() < 5


def _exchange_window_start(last_day: dt.date, sessions: int = _DEMON_WINDOW_SESSIONS) -> dt.date:
    count = 0
    cursor = last_day
    while True:
        if _is_exchange_trading_day(cursor):
            count += 1
            if count >= sessions:
                return cursor
        if cursor == dt.date.min:
            return cursor
        cursor -= dt.timedelta(days=1)


def _daily_values(df, column, order):
    series = df.get(column)
    if series is None:
        return None
    if isinstance(series.dtype, np.dtype) and series.dtype.kind in "biuf":
        values = series.to_numpy(dtype=np.float64)
    else:
        values = pd.to_numeric(series, errors="coerce").to_numpy(dtype=np.float64, na_value=np.nan)
    return values if order is None else values[order]


def _bounded_levels(levels, price, support):
    valid = [
        round(float(level), 2) for level in levels
        if math.isfinite(level) and (0 < level <= price if support else level >= price)
    ]
    if support:
        fallback = min(round(price * 0.95, 2), price) or price * 0.95
        return [min(level, price) for level in valid if level > 0] or [fallback]
    return [max(level, price) for level in valid] or [max(round(price * 1.05, 2), price)]


def _near_level(values, price, support):
    values = values[np.isfinite(values)][-10:]
    if support:
        candidates = values[(values > 0) & (values < price)]
        return candidates.max(initial=0.0)
    candidates = values[values > price]
    return candidates.min(initial=np.inf)


def _vwap_series(close, high, low, volume, price):
    # Preserve the close-weighted typical price and volume units of daily bars.
    window = slice(-VWAP_PERIODS[-1], None)
    typical_price = (high[window] + low[window] + 2 * close[window]) / 4
    weighted = np.cumsum((typical_price * volume[window])[::-1])
    total_volume = np.cumsum(volume[window][::-1])
    entries = {}
    available = []
    above_count = 0
    for period in VWAP_PERIODS:
        value = price
        valid = False
        if period <= len(close) and total_volume[period - 1] > 0:
            candidate = float(weighted[period - 1] / total_volume[period - 1])
            if math.isfinite(candidate) and candidate > 0:
                value = candidate
                valid = True
                available.append(period)
        position = 'above' if price > value * 1.005 else 'below' if price < value * 0.995 else 'at'
        above_count += valid and position != 'below'
        entries[period] = {
            'value': round(value, 2), 'position': position, 'available': valid,
            'bias_pct': round((price - value) / value * 100, 1),
        }
    if len(available) < 3:
        alignment = 'insufficient_data'
    elif above_count == len(available):
        alignment = '强多头VWAP排列'
    elif above_count >= math.ceil(len(available) * 0.6):
        alignment = '多头VWAP排列'
    else:
        alignment = '空头VWAP排列' if above_count else '强空头VWAP排列'
    return entries, available, above_count, alignment


class StockTrendAnalyzer:
    def analyze(self, df: pd.DataFrame, code: str, *, name: str = "") -> TrendAnalysisResult:
        result = TrendAnalysisResult(code=code)
        if df is None or len(df) == 0 or 'close' not in df:
            return result
        dates = df.get('date')
        order = None
        if dates is not None and not dates.is_monotonic_increasing:
            order = dates.reset_index(drop=True).sort_values(kind='stable').index.to_numpy()

        columns = {key: _daily_values(df, key, order) for key in _DAILY_COLUMNS}
        close = columns['close']
        if not math.isfinite(close[-1]) or close[-1] <= 0:
            valid = np.flatnonzero(np.isfinite(close) & (close > 0))
            if not valid.size:
                return result
            columns = {key: values[:valid[-1] + 1] if values is not None else None
                       for key, values in columns.items()}
            close = columns['close']

        price = result.current_price = float(close[-1])
        bars = len(close)
        high, low, open_ = (close if columns[key] is None else columns[key] for key in ('high', 'low', 'open'))
        volume = columns['volume'] if columns['volume'] is not None else np.full(bars, np.nan)
        pct = columns['pct_chg']
        if pct is None:
            pct = np.full(bars, np.nan)
            np.divide(close[1:], close[:-1], out=pct[1:], where=close[:-1] > 0)
            pct = (pct - 1) * 100
        normalized_code = normalize_stock_code(code)
        normalized_name = normalize("NFKC", str(name)) if name else ""
        recent = slice(max(0, bars - _DEMON_WINDOW_SESSIONS), bars)
        recent_pct = pct[recent]
        in_window = np.ones(len(recent_pct), dtype=bool)
        parsed_recent_dates: list[dt.date | None] | None = None
        if dates is not None:
            recent_dates = dates.iloc[recent] if order is None else dates.iloc[order[recent]]
            parsed_recent_dates = [_coerce_trade_date(day) for day in recent_dates]
            last_day = parsed_recent_dates[-1] if parsed_recent_dates else None
            if last_day is not None:
                window_start = _exchange_window_start(last_day, _DEMON_WINDOW_SESSIONS)
                in_window = np.array(
                    [day is not None and window_start <= day <= last_day for day in parsed_recent_dates],
                    dtype=bool,
                )
        limits = limit_pct = previous_limit_pct = get_price_limit_pct(normalized_code, normalized_name)
        if normalized_name and parsed_recent_dates is not None and is_st_stock_name(normalized_name):
            limits = np.array([
                get_price_limit_pct(normalized_code, normalized_name, day)
                for day in parsed_recent_dates
            ])
            limit_pct, previous_limit_pct = float(limits[-1]), float(limits[max(0, len(limits) - 2)])
        limit_hits = in_window & np.isfinite(recent_pct) & (recent_pct >= limits - DEFAULT_LIMIT_TOLERANCE_PCT)
        result.limit_up_count_6d = int(np.count_nonzero(limit_hits))
        result.is_demon = result.limit_up_count_6d >= 4

        short = bars < 20
        ma_prices = close[np.isfinite(close)] if short else close
        for period in (5, 10, 20):
            # Averaging offsets preserves equality on flat windows.
            average = price + float((ma_prices[-period:] - price).mean())
            setattr(result, f'ma{period}', average if math.isfinite(average) else price)
        if result.ma5:
            result.bias_ma5 = (price - result.ma5) / result.ma5 * 100

        ratio_volumes = volume[np.isfinite(volume)] if short else volume[-6:]
        preceding = ratio_volumes[:-1][-5:]
        preceding = preceding[np.isfinite(preceding)]
        avg_volume = float(preceding.mean()) if preceding.size else 0
        last_volume = float(ratio_volumes[-1]) if ratio_volumes.size else 0
        ratio = last_volume / avg_volume if avg_volume > 0 and math.isfinite(last_volume) else 1.0
        result.volume_ratio_5d = ratio
        if ratio > 1.5:
            result.volume_status = VolumeStatus.HEAVY_VOLUME_UP
        elif ratio < 0.8:
            result.volume_status = VolumeStatus.SHRINK_VOLUME_DOWN

        if short:
            return self._analyze_short_history(result, close, high, low)

        if result.is_demon:
            result.signal_reasons.append("🔥妖股模式(High Momentum)")
        if pct[-1] < -2.0 and volume[-1] < volume[-2] * 0.8:
            result.is_shrink_drop = True
            result.signal_reasons.append("🎣缩量急跌(Volume Shrink)")

        ma5, ma10, ma20 = result.ma5, result.ma10, result.ma20
        if ma5 > ma10 > ma20:
            result.trend_status = TrendStatus.BULL
            result.ma_alignment = "多头排列 (MA5>10>20)"
            result.signal_score = 40
        elif ma5 < ma10 < ma20:
            result.trend_status = TrendStatus.BEAR
            result.ma_alignment = "空头排列"
        else:
            result.ma_alignment = "震荡/纠缠"

        latest_limit_up = bool(limit_hits[-1])
        if result.is_demon:
            if latest_limit_up or pct[-1] > 7.0:
                result.buy_signal = BuySignal.HOLD
            elif result.is_shrink_drop:
                result.buy_signal = BuySignal.BUY
        elif result.trend_status is TrendStatus.BULL and result.bias_ma5 < 10:
            result.buy_signal = BuySignal.BUY

        vwaps, periods, above_count, alignment = _vwap_series(close, high, low, volume, price)
        ma_support = next((ma for ma in (ma20, ma10, ma5) if 0 < ma < price), price * 0.95)
        vwap_resistance = []
        if result.is_demon:
            role = 'context_only'
            role_reason = '妖股情绪驱动，VWAP乖离无约束意义，仅供主力成本参考'
            supports = [ma5, ma10]
        elif result.limit_up_count_6d >= 2:
            role = 'soft_reference'
            role_reason = '情绪连板，VWAP5为本周游资成本软支撑，中长周期VWAP乖离不作约束'
            supports = [ma5, ma10]
            if vwaps[5]['value'] < price:
                supports.append(vwaps[5]['value'])
        else:
            role = 'primary'
            role_reason = '趋势股，VWAP为机构资金成本，主导支撑压力判断'
            supports = sorted(
                (vwaps[n]['value'] for n in periods if vwaps[n]['position'] != 'below' and vwaps[n]['value'] < price),
                reverse=True,
            )[:2] or [ma_support]
            vwap_resistance = sorted(
                vwaps[n]['value'] for n in periods if vwaps[n]['position'] == 'below' and vwaps[n]['value'] > price
            )[:1]

        high20 = float(np.fmax.reduce(high[-20:]))
        high60 = float(np.fmax.reduce(high[-60:])) if bars >= 60 else high20
        is_breakout = math.isfinite(high60) and price >= high60 * 0.99
        if price >= high20 * 0.99:
            if is_breakout and result.is_demon:
                first_limit = round(price * (1 + limit_pct / 100), 2)
                resistances = [first_limit, round(first_limit * (1 + limit_pct / 100), 2)]
                result.signal_reasons.append("🚀妖股真空区，压力看涨停链")
            elif is_breakout:
                spread = high[-20:] - low[-20:]
                spread = spread[np.isfinite(spread)]
                atr = float(spread.mean()) if spread.size else 0.0
                swing = price - float(np.fmin.reduce(low[-20:]))
                resistances = sorted((price + swing * 0.618, price + 1.5 * atr))
                result.signal_reasons.append("🚀突破60日新高，进入真空区")
            else:
                resistances = [high60]
                result.signal_reasons.append("📈站上20日高点，压力看60日")
        else:
            resistances = [high20]

        result.support_levels = _bounded_levels(supports, price, support=True)
        resistances = _bounded_levels(vwap_resistance + resistances, price, support=False)
        if vwap_resistance:
            deduped = []
            for level in resistances:
                if all(abs(level - prior) / max(prior, 0.01) >= 0.01 for prior in deduped):
                    deduped.append(level)
            resistances = deduped
        result.resistance_levels = resistances

        stop_vwap = vwaps[20 if result.trend_status is TrendStatus.BULL else 60]['value']
        stop = ma5 if role != 'primary' else (stop_vwap if 0 < stop_vwap < price else ma_support)
        prev_close = float(close[-2])
        prev_limit = round(float(close[-3]) * (1 + (previous_limit_pct - DEFAULT_LIMIT_TOLERANCE_PCT) / 100), 2)
        was_broken = bool(high[-2] >= prev_limit * 0.99 and prev_close < high[-2] * 0.99)
        prev_status = 'NORMAL (常态)'
        if was_broken:
            prev_status = 'BROKEN_BOARD (昨日炸板)'
        elif latest_limit_up:
            prev_status = 'LIMIT_UP (涨停连板)'
        elif result.limit_up_count_6d:
            prev_status = 'DISCONNECT (断板震荡)'
        turnover = _daily_values(df, 'turnover', order)
        turnover_rate = 5.0 if turnover is None else turnover[bars - 1]
        if not math.isfinite(turnover_rate):
            turnover_rate = 0.0
        result.semantic_tags = {
            'is_huge_vol': ratio > 2.5,
            'is_breakout': is_breakout,
            'is_impulse': bool(price > open_[-1] * 1.05 and price >= high[-1] * 0.99
                               and math.isfinite(turnover_rate) and turnover_rate > 3),
            'turn_red_price': round(prev_close if math.isfinite(prev_close) else price, 2),
            'platform_pad': round(float(np.fmin.reduce(close[-5:])), 2),
            'stop_loss_price': round(stop, 2),
            'is_broken_limit': was_broken,
            'prev_status': prev_status,
        }
        adj = df.get('adj_factor')
        warning = None
        if adj is not None:
            if order is not None:
                adj = adj.iloc[order]
            if adj.iloc[max(0, bars - 120):bars].nunique() > 1:
                warning = 'price_adjusted_volume_raw: VWAP may be biased (adj_factor changed in window)'
        result.vwap_data = {
            'role': role,
            'role_reason': role_reason,
            **{f'vwap{n}': entry for n, entry in vwaps.items()},
            'above_count': above_count,
            'available_periods': periods,
            'alignment': alignment,
            'vwap5_extended': abs(vwaps[5]['bias_pct']) > 8.0,
            'vwap20_extended': abs(vwaps[20]['bias_pct']) > 15.0,
            'vwap60_extended': abs(vwaps[60]['bias_pct']) > 25.0,
            'vwap_error': None,
            'consistency_warning': warning,
        }
        return result

    def _analyze_short_history(self, result, close, high, low):
        bars = len(close)
        price = result.current_price
        result.ma_alignment = f"短历史不足20日({bars}日)，仅作近端结构判断"
        result.support_levels = _bounded_levels([_near_level(low, price, support=True)], price, support=True)
        result.resistance_levels = _bounded_levels([_near_level(high, price, support=False)], price, support=False)
        prev = float(close[-2]) if bars > 1 else price
        result.semantic_tags = {
            'data_history': {'status': 'short_history', 'bars': bars},
            'turn_red_price': round(prev if math.isfinite(prev) else price, 2),
            'platform_pad': round(float(close[np.isfinite(close)][-5:].min()), 2),
            'stop_loss_price': round(result.support_levels[0], 2),
            'prev_status': 'SHORT_HISTORY (短历史样本)',
        }
        result.vwap_data = {
            'role': 'insufficient_history',
            'role_reason': '日线历史不足20日，VWAP/中周期均线不作为约束',
            'available_periods': [],
            'alignment': 'insufficient_data',
            'vwap_error': 'short_history',
        }
        result.signal_reasons.append(f"短历史样本({bars}日)，已使用近端高低点生成支撑/压力")
        return result

    def calculate_realtime_metrics(self, df_history, realtime_data):
        """
        [V8.0] 专为盘中静默模拟服务的轻量级计算
        :param df_history: 历史日线 DataFrame (需含 close, volume 列)
        :param realtime_data: 实时快照 dict {current_price, volume, time}
        :return: dict {vol_ratio, bias, current_price, minutes_elapsed}
        """
        current_price = realtime_data['current_price']
        current_vol = realtime_data['volume']
        current_time_str = realtime_data['time']

        # MA5 成交量 (日均)
        ma5_vol = df_history['volume'].iloc[-5:].mean()
        if ma5_vol == 0:
            ma5_vol = 1

        # 量比 = 当前累计成交量 / (MA5日均量/240分钟 × 已开盘分钟数)
        minutes_elapsed = self._get_minutes_from_open(current_time_str)
        if minutes_elapsed < 1:
            minutes_elapsed = 1

        theoretical_vol = (ma5_vol / 240) * minutes_elapsed
        vol_ratio_raw = round(current_vol / theoretical_vol, 2) if theoretical_vol > 0 else 1.0
        vol_ratio = min(vol_ratio_raw, 20.0)

        # 乖离率 = (现价 - MA5) / MA5 × 100
        ma5_price = df_history['close'].iloc[-5:].mean()
        bias = round(((current_price - ma5_price) / ma5_price) * 100, 2) if ma5_price > 0 else 0.0

        return {
            "vol_ratio": vol_ratio,
            "vol_ratio_raw": vol_ratio_raw,
            "bias": bias,
            "current_price": current_price,
            "minutes_elapsed": minutes_elapsed
        }

    def _get_minutes_from_open(self, time_str):
        """Trading minutes elapsed across the two Beijing sessions."""
        try:
            parts = time_str.split(":")
            minute = int(parts[0]) * 60 + int(parts[1])
        except (AttributeError, IndexError, TypeError, ValueError):
            return 120
        morning = min(120, max(0, minute - (9 * 60 + 30)))
        afternoon = min(120, max(0, minute - 13 * 60))
        return morning + afternoon
