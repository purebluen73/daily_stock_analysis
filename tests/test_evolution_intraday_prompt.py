import unittest
from datetime import datetime

import pandas as pd

from evolution_daemon import (
    INTRADAY_PROMPT,
    _apply_intraday_discipline,
    _quote_metrics,
    _repair_veto,
    _simulation_quotes,
)
from stock_analyzer import StockTrendAnalyzer


class IntradayPromptDisciplineTests(unittest.TestCase):
    def test_prompt_keeps_judgment_that_requires_context(self):
        for phrase in (
            "R 对齐与追高纠偏", "只写“量比放大/翻红/修复”不够",
            "已远离确认价/追高性价比不足", "主线/情绪核心强确认再评估",
            "妖股、情绪龙、连板高度票", "独立高度辨识度", "重新切到副剧本小仓 BUY",
            "不能只用“远离确认价/乖离过大”一票否决", "不能沿用早盘“首波探路不追”的理由全天 WAIT",
            "普通非主线股只有在低位或回踩确认价附近满足确认时", "非主线杂毛（不含妖股/情绪龙/连板高度票）",
            "高乖离、急拉、量比回落时继续 WAIT",
        ):
            with self.subTest(phrase=phrase):
                self.assertIn(phrase, INTRADAY_PROMPT)
        self.assertNotIn("默认 WAIT/HOLD", INTRADAY_PROMPT)
        self.assertNotIn("非主线股放量越关键价位后，乖离约束同样降权", INTRADAY_PROMPT)

    def test_follow_through_permits_core_and_rejects_unsupported_chase(self):
        report = {"final_decision": "WAIT", "dynamic_thresholds": {"reclaim_price": 10.0}}
        metrics = {"current_price": 10.8, "vol_ratio": 2.1, "vol_ratio_reliable": True,
                   "bias": 8.0, "pct_change": 5.0, "minutes_elapsed": 25}
        prior = [{"simulated_decision": "WAIT", "snapshot": {"price": 10.1, "vol_ratio": 2.0}}]
        self.assertTrue(_repair_veto(metrics, report, [], True, False, {}))
        self.assertFalse(_repair_veto(metrics, report, prior, True, False, {}))
        self.assertTrue(_repair_veto(metrics, report, prior, False, False, {}))
        self.assertFalse(_repair_veto({**metrics, "current_price": 10.03}, report, prior, False, False, {}))
        self.assertFalse(_repair_veto(metrics, report, [], True, True, {}))

    def test_prior_buy_repair_failure_cannot_be_upgraded(self):
        report = {"final_decision": "WAIT", "dynamic_thresholds": {"reclaim_price": 10.0}}
        prior = [{"simulated_decision": "BUY", "snapshot": {"price": 10.1, "vol_ratio": 2.0}}]
        metrics = {"current_price": 10.05, "vol_ratio": 1.2, "vol_ratio_reliable": True,
                   "bias": 1.0, "pct_change": 2.0, "minutes_elapsed": 150}
        veto = _repair_veto(metrics, report, prior, True, False, {})
        self.assertIn("前次 BUY", veto)
        for action in ("BUY", "WAIT"):
            result = _apply_intraday_discipline(
                {"action": action, "confidence": 75, "reason": "继续观察"},
                identity="主线核心", repair_veto=veto, breakout_confirmed=True, pattern_warnings="",
                config={"BREAKOUT_FORCE_UPGRADE": True},
            )
            self.assertEqual(result["action"], "WAIT")

    def test_canonical_quote_volume_is_already_in_lots(self):
        frame = pd.DataFrame({"代码": ["600001"], "最新价": [10.0], "涨跌幅": [1.0], "成交量": [600]})
        history = pd.DataFrame({"close": [10.0] * 5, "volume": [2400] * 5})
        quotes = _simulation_quotes(frame)
        metrics = _quote_metrics(StockTrendAnalyzer(), quotes["600001"], history, datetime(2026, 7, 2, 10))
        self.assertEqual(metrics["vol_ratio"], 2.0)
        self.assertEqual(_simulation_quotes(frame.rename(columns={"成交量": "volume"})), {})
