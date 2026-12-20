import unittest

import pandas as pd

from core.technical_signals import build_technical_signals_from_1h_df


def _bars(count=190):
    rows = []
    start = pd.Timestamp("2026-01-01 10:30:00")
    for i in range(count):
        close = 10.0 + i * 0.02
        rows.append(
            {
                "datetime": start + pd.Timedelta(hours=i),
                "open": close - 0.03,
                "high": close + 0.08,
                "low": close - 0.08,
                "close": close,
            }
        )
    return pd.DataFrame(rows)


class TechnicalSignalTests(unittest.TestCase):
    def test_1h_double_inside_breakout_above_ma30_is_attack_evidence(self):
        df = _bars()
        mother_idx = 181
        mother_high = 14.2
        mother_low = 13.7
        df.loc[mother_idx, ["open", "high", "low", "close"]] = [13.9, mother_high, mother_low, 14.0]
        df.loc[mother_idx + 1, ["open", "high", "low", "close"]] = [13.95, 14.12, 13.82, 14.03]
        df.loc[mother_idx + 2, ["open", "high", "low", "close"]] = [14.02, 14.15, 13.88, 14.08]
        df.loc[mother_idx + 3, ["open", "high", "low", "close"]] = [14.1, 14.42, 14.03, 14.35]
        df.loc[mother_idx + 4 :, "close"] = 14.4
        df.loc[mother_idx + 4 :, "high"] = 14.5
        df.loc[mother_idx + 4 :, "low"] = 14.2
        df.loc[mother_idx + 4 :, "open"] = 14.3

        result = build_technical_signals_from_1h_df("000001", df)

        self.assertEqual(result["status"], "ready")
        self.assertEqual(result["double_inside_1h"]["state"], "triggered")
        self.assertTrue(result["triggered_above_ma30"])
        self.assertIn("1H双孕线上破+站上MA30共振", result["evidence"]["attack"])
        self.assertGreater(result["score_hint"], 0)

    def test_missing_1h_history_is_neutral_not_risk(self):
        result = build_technical_signals_from_1h_df("000001", _bars(20))

        self.assertEqual(result["status"], "unavailable")
        self.assertEqual(result["evidence"]["risk"], [])
        self.assertIn("不得因此扣分或降级", result["evidence"]["neutral"][0])


if __name__ == "__main__":
    unittest.main()
