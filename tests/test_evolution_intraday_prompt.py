from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class IntradayPromptDisciplineTests(unittest.TestCase):
    def test_intraday_prompt_contains_report_alignment_discipline(self) -> None:
        source = (ROOT / "evolution_daemon.py").read_text(encoding="utf-8")

        self.assertIn("R 对齐与追高纠偏", source)
        self.assertIn("已远离确认价/追高性价比不足", source)
        self.assertIn("只写“量比放大/翻红/修复”不够", source)
        self.assertNotIn("默认 WAIT/HOLD", source)

    def test_intraday_prompt_rebalances_strong_mainline_confirmations(self) -> None:
        source = (ROOT / "evolution_daemon.py").read_text(encoding="utf-8")

        self.assertIn("主线/情绪核心强确认再评估", source)
        self.assertIn("不能只用“远离确认价/乖离过大”一票否决", source)
        self.assertIn("妖股、情绪龙、连板高度票", source)
        self.assertIn("独立高度辨识度", source)
        self.assertIn("重新切到副剧本小仓 BUY", source)
        self.assertIn("不能沿用早盘“首波探路不追”的理由全天 WAIT", source)

    def test_intraday_prompt_no_longer_blanket_downgrades_bias_for_non_main_stocks(self) -> None:
        source = (ROOT / "evolution_daemon.py").read_text(encoding="utf-8")

        self.assertNotIn("非主线股放量越关键价位后，乖离约束同样降权", source)
        self.assertIn("普通非主线股只有在低位或回踩确认价附近满足确认时", source)
        self.assertIn("非主线杂毛（不含妖股/情绪龙/连板高度票）", source)
        self.assertIn("高乖离、急拉、量比回落时继续 WAIT", source)

    def test_intraday_daemon_exits_at_market_close_boundary(self) -> None:
        source = (ROOT / "evolution_daemon.py").read_text(encoding="utf-8")

        self.assertIn("if t >= 15 * 60:", source)
        self.assertNotIn("if t > 15 * 60:", source)
        self.assertIn("seconds_to_close", source)
        self.assertIn("Do not sleep past the market close boundary", source)

    def test_intraday_daemon_consumes_canonical_spot_contract(self) -> None:
        source = (ROOT / "evolution_daemon.py").read_text(encoding="utf-8")

        self.assertNotIn("'volume': '成交量'", source)
        self.assertNotIn("realtime_df = realtime_df.rename(columns=col_map)", source)
        self.assertIn("matched_quotes += 1", source)
        self.assertIn("evaluated_stocks += 1", source)
        self.assertIn("只行情匹配", source)
        self.assertIn("只完成计算", source)


if __name__ == "__main__":
    unittest.main()
