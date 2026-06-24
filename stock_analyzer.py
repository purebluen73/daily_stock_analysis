import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Dict, Any
import pandas as pd
import math
import numpy as np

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
    support_levels: List[float] = field(default_factory=list)
    resistance_levels: List[float] = field(default_factory=list)
    buy_signal: BuySignal = BuySignal.WAIT
    signal_score: int = 0
    signal_reasons: List[str] = field(default_factory=list)
    limit_up_count_6d: int = 0
    is_demon: bool = False
    is_shrink_drop: bool = False
    semantic_tags: Dict[str, Any] = field(default_factory=dict)  # [V7.0] 身份核验与博弈边界
    vwap_data: Dict[str, Any] = field(default_factory=dict)  # [V9.0] 多周期VWAP
    technical_signals: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            'code': self.code,
            'trend_status': self.trend_status.value,
            'ma_alignment': self.ma_alignment,
            'signal_score': self.signal_score,
            'buy_signal': self.buy_signal.value,
            'current_price': self.current_price,  # [Fix Ver 6.5]
            'bias_ma5': self.bias_ma5,
            'volume_ratio': self.volume_ratio_5d,
            'volume_status': self.volume_status.value,
            'limit_up_count': self.limit_up_count_6d,
            'limit_up_count_6d': self.limit_up_count_6d,
            'is_demon': self.is_demon,
            'is_shrink_drop': self.is_shrink_drop,
            'support': [round(x, 2) for x in self.support_levels],  # [Fix Ver 6.11] 防止浮点精度问题
            'resistance': [round(x, 2) for x in self.resistance_levels],
            'support_levels': [round(x, 2) for x in self.support_levels],
            'resistance_levels': [round(x, 2) for x in self.resistance_levels],
            'reasons': self.signal_reasons,
            'semantic_tags': self.semantic_tags,  # [V7.0] 身份核验与博弈边界
            'vwap_data': self.vwap_data,  # [V9.0]
            'technical_signals': self.technical_signals,
        }

class StockTrendAnalyzer:
    def _safe_float(self, value, default: float = 0.0) -> float:
        try:
            number = float(value)
            return number if np.isfinite(number) else default
        except (TypeError, ValueError):
            return default

    def _tail_mean(self, series: pd.Series, window: int, default: float) -> float:
        numeric = pd.to_numeric(series, errors='coerce').dropna()
        if numeric.empty:
            return default
        value = numeric.tail(min(window, len(numeric))).mean()
        return self._safe_float(value, default)

    def _ensure_price_levels(self, result: TrendAnalysisResult, df: pd.DataFrame | None = None) -> TrendAnalysisResult:
        price = self._safe_float(result.current_price, 0.0)
        if price <= 0 and df is not None and 'close' in df.columns and len(df) > 0:
            price = self._safe_float(pd.to_numeric(df['close'], errors='coerce').dropna().iloc[-1], 0.0)
            result.current_price = price
        if price <= 0:
            return result

        def _valid_levels(levels):
            out = []
            for level in levels or []:
                value = self._safe_float(level, 0.0)
                if value > 0:
                    out.append(round(value, 2))
            return out

        supports = _valid_levels(result.support_levels)
        resistances = _valid_levels(result.resistance_levels)

        if not supports:
            supports = [round(price * 0.95, 2)]
        if not resistances:
            resistances = [round(price * 1.05, 2)]

        result.support_levels = supports
        result.resistance_levels = resistances
        return result

    def _analyze_short_history(self, df: pd.DataFrame, code: str, result: TrendAnalysisResult) -> TrendAnalysisResult:
        """Produce stable technical levels for new/short-history stocks."""
        df = df.copy()
        for col in ('close', 'high', 'low', 'volume', 'pct_chg'):
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')

        close = pd.to_numeric(df.get('close'), errors='coerce').dropna()
        if close.empty:
            return result

        latest = df.iloc[-1]
        prev = df.iloc[-2] if len(df) > 1 else latest
        result.current_price = self._safe_float(latest.get('close'), float(close.iloc[-1]))
        result.ma5 = self._tail_mean(df['close'], 5, result.current_price)
        result.ma10 = self._tail_mean(df['close'], 10, result.ma5)
        result.ma20 = self._tail_mean(df['close'], 20, result.ma10)
        result.ma_alignment = f"短历史不足20日({len(df)}日)，仅作近端结构判断"
        if result.ma5 > 0:
            result.bias_ma5 = (result.current_price - result.ma5) / result.ma5 * 100

        if 'pct_chg' in df.columns:
            pct_chg = df['pct_chg'].copy()
        else:
            pct_chg = df['close'].pct_change() * 100
        limit_threshold = 19.5 if (code.startswith('30') or code.startswith('68')) else 9.5
        result.limit_up_count_6d = int((pct_chg.tail(6) > limit_threshold).sum())
        result.is_demon = bool(result.limit_up_count_6d >= 4)

        if 'volume' in df.columns:
            vol = pd.to_numeric(df['volume'], errors='coerce').dropna()
            if len(vol) >= 2:
                base = vol.iloc[:-1].tail(5).mean()
                result.volume_ratio_5d = self._safe_float(vol.iloc[-1] / base if base > 0 else 1.0, 1.0)
            else:
                result.volume_ratio_5d = 1.0
        else:
            result.volume_ratio_5d = 1.0
        if result.volume_ratio_5d > 1.5:
            result.volume_status = VolumeStatus.HEAVY_VOLUME_UP
        elif result.volume_ratio_5d < 0.8:
            result.volume_status = VolumeStatus.SHRINK_VOLUME_DOWN

        lows = pd.to_numeric(df.get('low', df['close']), errors='coerce').dropna().tail(min(10, len(df)))
        highs = pd.to_numeric(df.get('high', df['close']), errors='coerce').dropna().tail(min(10, len(df)))
        below = lows[lows < result.current_price]
        above = highs[highs > result.current_price]
        support = self._safe_float(below.max() if not below.empty else None, result.current_price * 0.95)
        resistance = self._safe_float(above.min() if not above.empty else None, result.current_price * 1.05)
        result.support_levels = [round(support, 2)]
        result.resistance_levels = [round(resistance, 2)]

        prev_close = self._safe_float(prev.get('close'), result.current_price)
        result.semantic_tags = {
            'data_history': {'status': 'short_history', 'bars': int(len(df))},
            'turn_red_price': round(prev_close, 2),
            'platform_pad': round(float(close.tail(min(5, len(close))).min()), 2),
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
        result.signal_reasons.append(f"短历史样本({len(df)}日)，已使用近端高低点生成支撑/压力")
        return self._ensure_price_levels(result, df)

    def analyze(self, df: pd.DataFrame, code: str) -> TrendAnalysisResult:
        result = TrendAnalysisResult(code=code)
        if df is None or len(df) == 0:
            return result

        df = df.sort_values('date')
        if len(df) < 20:
            return self._analyze_short_history(df, code, result)

        if 'pct_chg' not in df.columns:
            df['pct_chg'] = df['close'].pct_change() * 100
        
        df['MA5'] = df['close'].rolling(5).mean()
        df['MA10'] = df['close'].rolling(10).mean()
        df['MA20'] = df['close'].rolling(20).mean()
        
        # 适配创业板/科创板 20% 涨停
        limit_threshold = 19.5 if (code.startswith('30') or code.startswith('68')) else 9.5
        df['is_limit_up'] = df['pct_chg'] > limit_threshold
        
        latest = df.iloc[-1]
        prev = df.iloc[-2] if len(df) > 1 else latest
        
        result.current_price = float(latest['close'])
        result.ma5 = float(latest['MA5']) if pd.notna(latest['MA5']) else result.current_price
        result.ma10 = float(latest['MA10']) if pd.notna(latest['MA10']) else result.current_price
        result.ma20 = float(latest['MA20']) if pd.notna(latest['MA20']) else result.current_price
             
        recent_6 = df.tail(6)
        result.limit_up_count_6d = int(recent_6['is_limit_up'].sum())
        
        # 妖股判定：6天4板
        if result.limit_up_count_6d >= 4:
            result.is_demon = True
            result.signal_reasons.append("🔥妖股模式(High Momentum)")

        if latest['pct_chg'] < -2.0 and latest['volume'] < prev['volume'] * 0.8:
            result.is_shrink_drop = True
            result.signal_reasons.append("🎣缩量急跌(Volume Shrink)")

        if result.ma5 > result.ma10 > result.ma20:
            result.trend_status = TrendStatus.BULL
            result.ma_alignment = "多头排列 (MA5>10>20)"
            result.signal_score += 40
        elif result.ma5 < result.ma10 < result.ma20:
            result.trend_status = TrendStatus.BEAR
            result.ma_alignment = "空头排列"
        else:
            result.ma_alignment = "震荡/纠缠"

        if result.ma5 != 0:
            result.bias_ma5 = (result.current_price - result.ma5) / result.ma5 * 100
        
        vol_avg = df['volume'].iloc[-6:-1].mean()
        result.volume_ratio_5d = float(latest['volume']) / vol_avg if vol_avg > 0 else 1.0
        
        if result.volume_ratio_5d > 1.5: result.volume_status = VolumeStatus.HEAVY_VOLUME_UP
        elif result.volume_ratio_5d < 0.8: result.volume_status = VolumeStatus.SHRINK_VOLUME_DOWN
        
        # ==================== [V9.0] 多周期 VWAP ====================
        # 典型价：(H+L+2C)/4，A股收盘价加权（局部Series，不写入df）
        _tp = (df['high'] + df['low'] + 2 * df['close']) / 4
        _tp_vol = _tp * df['volume']  # 局部Series，不写入df

        _vwap_periods = [5, 10, 20, 60, 120]
        _vwap_vals = {}
        _available_periods = []
        _created_cols = []  # 白名单：本函数实际创建的列
        _vwap_error = None  # 异常诊断字段
        # 复权一致性检测：检查最大窗口内adj_factor是否发生变化
        _consistency_warning = None
        if 'adj_factor' in df.columns:
            _adj_window = df['adj_factor'].iloc[-120:] if len(df) >= 120 else df['adj_factor']
            if _adj_window.nunique() > 1:
                _consistency_warning = 'price_adjusted_volume_raw: VWAP may be biased (adj_factor changed in window)'

        try:
            for _n in _vwap_periods:
                _col = f'_VWAP{_n}'
                if len(df) >= _n:
                    _vol_sum = df['volume'].rolling(_n).sum().replace(0, np.nan)
                    _vwap_series = _tp_vol.rolling(_n).sum() / _vol_sum
                    df[_col] = _vwap_series
                    _created_cols.append(_col)
                    _v_raw = df[_col].iat[-1]
                    # 有效性：必须是有限值且 > 0
                    _is_valid = bool(np.isfinite(_v_raw) and _v_raw > 0)
                    _v = float(_v_raw) if _is_valid else result.current_price
                    if _is_valid:
                        _available_periods.append(_n)
                else:
                    _v = result.current_price
                    _is_valid = False

                # position语义：above = price > VWAP = VWAP在价格下方 = 支撑
                #               below = price < VWAP = VWAP在价格上方 = 压力
                _bias = round((result.current_price - _v) / _v * 100, 1) if _v > 0 else 0.0
                if result.current_price > _v * 1.005:
                    _pos = 'above'
                elif result.current_price < _v * 0.995:
                    _pos = 'below'
                else:
                    _pos = 'at'
                _vwap_vals[_n] = {
                    'value': round(_v, 2),
                    'bias_pct': _bias,
                    'position': _pos,
                    'available': _is_valid,
                }

            # 仅用有效周期计算排列，避免数据不足产生伪信号
            _valid_positions = [_vwap_vals[_n]['position'] for _n in _available_periods]
            _above_count = sum(1 for _p in _valid_positions if _p in ('above', 'at'))
            _total_valid = len(_available_periods)

            if _total_valid < 3:
                _alignment = 'insufficient_data'
            elif _above_count == _total_valid:
                _alignment = '强多头VWAP排列'
            elif _above_count >= math.ceil(_total_valid * 0.6):
                _alignment = '多头VWAP排列'
            elif _above_count == 0:
                _alignment = '强空头VWAP排列'
            else:
                _alignment = '空头VWAP排列'

        except Exception as _vwap_exc:
            # 计算失败时强制重置全部周期，避免半成功状态污染
            _fallback_entry = {'value': result.current_price, 'bias_pct': 0.0, 'position': 'at', 'available': False}
            for _n in _vwap_periods:
                _vwap_vals[_n] = _fallback_entry.copy()
            _above_count = 0
            _alignment = 'insufficient_data'
            _available_periods = []
            _vwap_error = type(_vwap_exc).__name__

        finally:
            # 只清理本函数实际创建的列（白名单驱动）
            df.drop(columns=[c for c in _created_cols if c in df.columns], inplace=True, errors='ignore')
        # ==================== [V9.0 VWAP计算结束] ====================

        # [V9.0] 按股票类型分层设置支撑位
        if result.is_demon:
            # 妖股：完全保持原逻辑，VWAP不介入
            _vwap_role = 'context_only'
            _vwap_role_reason = '妖股情绪驱动，VWAP乖离无约束意义，仅供主力成本参考'
            result.support_levels = [result.ma5, result.ma10]  # 原逻辑不变
            _vwap_resist_extra = []
        elif 2 <= result.limit_up_count_6d <= 3:
            # 情绪连板：追加VWAP5作软支撑，保留MA5/MA10
            _vwap_role = 'soft_reference'
            _vwap_role_reason = '情绪连板，VWAP5为本周游资成本软支撑，中长周期VWAP乖离不作约束'
            _v5 = _vwap_vals[5]['value']
            if _v5 < result.current_price:
                result.support_levels = [result.ma5, result.ma10, _v5]
            else:
                result.support_levels = [result.ma5, result.ma10]
            _vwap_resist_extra = []
        elif result.limit_up_count_6d >= 4:
            # 高板情绪股（4板+，非妖股）：同soft_reference
            _vwap_role = 'soft_reference'
            _vwap_role_reason = '高板情绪股，VWAP5为本周游资成本软支撑，中长周期VWAP乖离不作约束'
            _v5 = _vwap_vals[5]['value']
            if _v5 < result.current_price:
                result.support_levels = [result.ma5, result.ma10, _v5]
            else:
                result.support_levels = [result.ma5, result.ma10]
            _vwap_resist_extra = []
        else:
            # 趋势/普通股：VWAP替换MA作为支撑压力主依据
            _vwap_role = 'primary'
            _vwap_role_reason = '趋势股，VWAP为机构资金成本，主导支撑压力判断'
            # above/at → VWAP在价格下方 → 支撑，取最近2个（严格要求 < current_price）
            _supports = sorted(
                [_vwap_vals[_n]['value'] for _n in _available_periods
                 if _vwap_vals[_n]['position'] in ('above', 'at')
                 and _vwap_vals[_n]['value'] < result.current_price],
                reverse=True
            )[:2]
            # fallback链：VWAP无效 → MA20 → MA10 → MA5，取第一个 < current_price 的
            if not _supports:
                for _fb in [result.ma20, result.ma10, result.ma5]:
                    if isinstance(_fb, float) and np.isfinite(_fb) and _fb < result.current_price:
                        _supports = [_fb]
                        break
            result.support_levels = _supports if _supports else [round(result.current_price * 0.95, 2)]
            # below → VWAP在价格上方 → 压力，严格要求 > current_price
            _vwap_resist_extra = sorted(
                [_vwap_vals[_n]['value'] for _n in _available_periods
                 if _vwap_vals[_n]['position'] == 'below'
                 and _vwap_vals[_n]['value'] > result.current_price]
            )[:1]

        # === [Ver 6.8] 智能压力位计算 v2.0 (威科夫 + 涨停链 + ATR) ===
        high_20d = df["high"].tail(20).max()
        high_60d = df["high"].tail(60).max() if len(df) >= 60 else high_20d
        
        limit_pct = 0.20 if (code.startswith("30") or code.startswith("68")) else 0.10
        atr = (df["high"] - df["low"]).tail(20).mean()
        spring_low = df["low"].tail(20).min()
        wave_height = result.current_price - spring_low
        
        if result.current_price >= high_20d * 0.99:
            if result.current_price >= high_60d * 0.99:  # 真空区
                if result.is_demon:
                    # 【妖股】涨停链逻辑
                    limit_1 = round(result.current_price * (1 + limit_pct), 2)
                    limit_2 = round(limit_1 * (1 + limit_pct), 2)
                    result.resistance_levels = [limit_1, limit_2]
                    result.signal_reasons.append("🚀妖股真空区，压力看涨停链")
                else:
                    # 【趋势股】威科夫等幅 + ATR
                    wyckoff_target = round(result.current_price + wave_height * 0.618, 2)
                    atr_target = round(result.current_price + 1.5 * atr, 2)
                    result.resistance_levels = [min(wyckoff_target, atr_target), max(wyckoff_target, atr_target)]
                    result.signal_reasons.append("🚀突破60日新高，进入真空区")
            else:
                result.resistance_levels = [round(float(high_60d), 2)]
                result.signal_reasons.append("📈站上20日高点，压力看60日")
        else:
            result.resistance_levels = [round(float(high_20d), 2)]
        
        # [V9.0] 趋势股：将 VWAP 压力位合并到 resistance_levels 前端
        if _vwap_role == 'primary' and _vwap_resist_extra:
            _merged = _vwap_resist_extra + result.resistance_levels
            _deduped = []
            for _rv in _merged:
                if not any(abs(_rv - _x) / max(_x, 0.01) < 0.01 for _x in _deduped):
                    _deduped.append(round(_rv, 2))
            result.resistance_levels = _deduped

        if result.is_demon:
            if latest['is_limit_up'] or latest['pct_chg'] > 7.0:
                result.buy_signal = BuySignal.HOLD 
            elif result.is_shrink_drop:
                result.buy_signal = BuySignal.BUY
        else:
            if result.trend_status == TrendStatus.BULL and result.bias_ma5 < 10:
                result.buy_signal = BuySignal.BUY
        
        # ==================== [V7.0 核心增量] 身份特征与博弈边界 ====================
        tags = {}
        
        # 1. 【野龙特征】(Wild Dragon Features)
        # 特征A: 倍量 (Huge Volume) - 相比5日均量放大2.5倍
        tags['is_huge_vol'] = bool(result.volume_ratio_5d > 2.5)
        
        # 特征B: 突破新高 (Breakout) - 创60日新高
        tags['is_breakout'] = bool(result.current_price >= high_60d * 0.99)
        
        # 特征C: 脉冲波/直线波 (Impulse Wave)
        # 实体长阳(>5%) + 光头(收盘接近最高)
        day_open = float(latest['open'])
        day_close = float(latest['close'])
        day_high = float(latest['high'])
        is_solid_bull = (day_close > day_open * 1.05)  # 实体涨幅>5%
        is_strong_close = (day_close >= day_high * 0.99)  # 收盘接近最高
        # 换手率验证：若数据源有turnover列则使用，否则跳过
        turnover_rate = float(latest.get('turnover', 5.0))  # 默认5%，不影响判断
        is_valid_turnover = (turnover_rate > 3.0)  # 防止无量空涨
        tags['is_impulse'] = bool(is_solid_bull and is_strong_close and is_valid_turnover)
        
        # 2. 【博弈边界】(Game Levels)
        # 翻红价 (Turn Red Price) - 昨日收盘价
        tags['turn_red_price'] = round(float(prev['close']), 2)
        
        # 平台底 (Platform Pad) - 近5日最低收盘
        tags['platform_pad'] = round(float(df['close'].tail(5).min()), 2)
        
        # 熔断价 (Stop Loss) - 妖股/连板用MA5，趋势股用VWAP（含显式倒挂 fallback）
        if result.is_demon or result.limit_up_count_6d >= 2:
            tags['stop_loss_price'] = round(result.ma5, 2)
        elif _vwap_role == 'primary':
            # [V9.0] 趋势股止损价升级为 VWAP（含显式倒挂 fallback）
            _sl_vwap = (
                _vwap_vals[20]['value']
                if result.trend_status == TrendStatus.BULL
                else _vwap_vals[60]['value']
            )
            if _sl_vwap < result.current_price and np.isfinite(_sl_vwap):
                tags['stop_loss_price'] = round(_sl_vwap, 2)
            else:
                # VWAP倒挂或无效，fallback链：MA20 → MA10 → MA5 → current_price*0.95
                _set_sl = False
                for _fb_sl in [result.ma20, result.ma10, result.ma5]:
                    if isinstance(_fb_sl, float) and np.isfinite(_fb_sl) and _fb_sl < result.current_price:
                        tags['stop_loss_price'] = round(_fb_sl, 2)
                        _set_sl = True
                        break
                if not _set_sl:
                    tags['stop_loss_price'] = round(result.current_price * 0.95, 2)
        else:
            tags['stop_loss_price'] = round(result.ma20, 2)
        
        # 3. 昨日状态描述 (Previous Day Status)
        # 估算昨日涨停价
        if len(df) >= 3:
            prev_limit_approx = round(float(df.iloc[-3]['close']) * (1 + limit_threshold/100), 2)
            is_broken = (prev['high'] >= prev_limit_approx * 0.99) and (prev['close'] < prev['high'] * 0.99)
        else:
            is_broken = False
        tags['is_broken_limit'] = is_broken
        
        if is_broken:
            tags['prev_status'] = "BROKEN_BOARD (昨日炸板)"
        elif result.limit_up_count_6d >= 1 and not latest['is_limit_up']:
            tags['prev_status'] = "DISCONNECT (断板震荡)"
        elif latest['is_limit_up']:
            tags['prev_status'] = "LIMIT_UP (涨停连板)"
        else:
            tags['prev_status'] = "NORMAL (常态)"
        
        result.semantic_tags = tags

        # [V9.0] 填充 vwap_data
        result.vwap_data = {
            'role': _vwap_role,
            'role_reason': _vwap_role_reason,
            'vwap5':   _vwap_vals[5],
            'vwap10':  _vwap_vals[10],
            'vwap20':  _vwap_vals[20],
            'vwap60':  _vwap_vals[60],
            'vwap120': _vwap_vals[120],
            'above_count': _above_count,
            'available_periods': _available_periods,
            'alignment': _alignment,
            'vwap5_extended':  abs(_vwap_vals[5]['bias_pct'])  > 8.0,
            'vwap20_extended': abs(_vwap_vals[20]['bias_pct']) > 15.0,
            'vwap60_extended': abs(_vwap_vals[60]['bias_pct']) > 25.0,
            'vwap_error': _vwap_error,
            'consistency_warning': _consistency_warning,
        }
        # ==================== [V7.0 增量结束] ====================
        
        return self._ensure_price_levels(result, df)

    # ==================== [V8.0 新增] 盘中实时指标计算 ====================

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
        """
        辅助: 计算当前距 9:30 已过多少交易分钟
        处理 11:30-13:00 午休 (不计入交易时间)
        全天交易 = 240 分钟
        """
        try:
            parts = time_str.split(":")
            hour, minute = int(parts[0]), int(parts[1])
            t = hour * 60 + minute
            open_t = 9 * 60 + 30       # 09:30
            lunch_start = 11 * 60 + 30  # 11:30
            lunch_end = 13 * 60         # 13:00

            if t <= open_t:
                return 0
            elif t <= lunch_start:
                return t - open_t          # 上午: 直接减
            elif t < lunch_end:
                return lunch_start - open_t  # 午休: 定格120分钟
            else:
                return t - open_t - 90     # 下午: 减去90分钟午休
        except Exception:
            return 120  # 异常时返回半天
