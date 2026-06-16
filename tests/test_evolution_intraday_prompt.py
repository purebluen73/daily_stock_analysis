from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class IntradayPromptDisciplineTests(unittest.TestCase):
    def test_intraday_prompt_contains_report_alignment_discipline(self) -> None:
        source = (ROOT / "evolution_daemon.py").read_text(encoding="utf-8")

        self.assertIn("R 对齐与追高纠偏", source)
        self.assertIn("已远离确认价/追高性价比不足", source)
        self.assertIn("只写“量比放大/翻红/修复”不够", source)

    def test_intraday_prompt_no_longer_blanket_downgrades_bias_for_non_main_stocks(self) -> None:
        source = (ROOT / "evolution_daemon.py").read_text(encoding="utf-8")

        self.assertNotIn("非主线股放量越关键价位后，乖离约束同样降权", source)
        self.assertIn("非主线股只有在低位或回踩确认价附近满足确认时", source)
        self.assertIn("高乖离、急拉、量比回落时继续 WAIT", source)


if __name__ == "__main__":
    unittest.main()
