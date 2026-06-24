import unittest

import pandas as pd

from stock_analyzer import StockTrendAnalyzer


class StockAnalyzerShortHistoryTests(unittest.TestCase):
    def test_short_history_stock_gets_stable_price_levels(self):
        df = pd.DataFrame(
            {
                "date": pd.date_range("2026-06-15", periods=8, freq="D"),
                "open": [10.0, 10.2, 10.5, 10.4, 10.8, 11.2, 11.0, 11.6],
                "high": [10.4, 10.8, 10.9, 11.0, 11.5, 11.6, 11.8, 12.2],
                "low": [9.8, 10.0, 10.2, 10.1, 10.5, 10.8, 10.7, 11.3],
                "close": [10.2, 10.5, 10.4, 10.8, 11.2, 11.0, 11.6, 12.0],
                "volume": [1000, 1200, 1100, 1300, 1800, 1700, 2200, 2400],
            }
        )

        result = StockTrendAnalyzer().analyze(df, "688797")

        self.assertEqual(result.current_price, 12.0)
        self.assertGreater(result.ma5, 0)
        self.assertGreater(result.volume_ratio_5d, 0)
        self.assertTrue(result.support_levels)
        self.assertTrue(result.resistance_levels)
        self.assertGreater(result.support_levels[0], 0)
        self.assertGreater(result.resistance_levels[0], 0)
        self.assertEqual(result.semantic_tags["data_history"]["status"], "short_history")
        self.assertEqual(result.semantic_tags["data_history"]["bars"], 8)


if __name__ == "__main__":
    unittest.main()
