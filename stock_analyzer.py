import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Dict, Any
import pandas as pd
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
            'semantic_tags': self.semantic_tags  # [V7.0] 身份核验与博弈边界
        }

class StockTrendAnalyzer:
    def analyze(self, df: pd.DataFrame, code: str) -> TrendAnalysisResult:
        result = TrendAnalysisResult(code=code)
        if df is None or len(df) < 20: return result
        
        df = df.sort_values('date')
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
        
        result.support_levels = [result.ma5, result.ma10]
        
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
        
        # 熔断价 (Stop Loss) - 妖股/连板用MA5，趋势股用MA20
        if result.is_demon or result.limit_up_count_6d >= 2:
            tags['stop_loss_price'] = round(result.ma5, 2)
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
        # ==================== [V7.0 增量结束] ====================
        
        return result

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

