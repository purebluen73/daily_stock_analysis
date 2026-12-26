import unittest
from datetime import date

import numpy as np
import pandas as pd

from stock_analyzer import BuySignal, StockTrendAnalyzer


def _make_daily_df(dates, pcts, *, base_close=10.0, volume=1000.0):
    n = len(dates)
    closes = [float(base_close)] * n
    return pd.DataFrame(
        {
            "date": list(dates),
            "open": closes,
            "high": closes,
            "low": closes,
            "close": closes,
            "volume": [float(volume)] * n,
            "pct_chg": list(pcts),
        }
    )


class Demon6d4bTests(unittest.TestCase):
    def setUp(self):
        self.analyzer = StockTrendAnalyzer()

    def test_suspension_expires_stale_limit_ups_outside_six_exchange_sessions(self):
        # 2026-05-11 (Mon) back 6 CN trading days: Apr 29, Apr 30, May 6, May 7, May 8, May 11
        # (May 1, 4, 5 are Labor Day holidays).
        # Stock is suspended on May 7 & May 8, so Apr 27 & Apr 28 fall outside the 6-session window.
        prior_dates = [
            "2026-04-01", "2026-04-02", "2026-04-03", "2026-04-07", "2026-04-08",
            "2026-04-09", "2026-04-10", "2026-04-13", "2026-04-14", "2026-04-15",
            "2026-04-16", "2026-04-17", "2026-04-20", "2026-04-21", "2026-04-22",
            "2026-04-23", "2026-04-24",
        ]
        recent_dates = [
            "2026-04-27", "2026-04-28", "2026-04-29", "2026-04-30",
            "2026-05-06", "2026-05-11",
        ]
        pcts = [0.0] * len(prior_dates) + [10.0, 10.0, 10.0, 10.0, 1.0, 0.5]
        df = _make_daily_df(prior_dates + recent_dates, pcts)
        snapshot = df.copy(deep=True)

        result = self.analyzer.analyze(df, "000001", name="平安样本")
        pd.testing.assert_frame_equal(df, snapshot)
        # Only Apr 29 & Apr 30 remain inside [2026-04-29, 2026-05-11]; Apr 27 & Apr 28 expired.
        self.assertEqual(result.limit_up_count_6d, 2)
        self.assertFalse(result.is_demon)

    def test_single_suspension_day_still_allows_four_boards_within_six_sessions(self):
        # 6 CN sessions ending 2026-05-15 (Fri): May 8, 11, 12, 13, 14, 15.
        # Suspended on May 12 (counts as 0 boards, occupies 1 slot); 4 boards on May 8, 11, 13, 14 + flat May 15.
        dates = [
            "2026-04-10", "2026-04-13", "2026-04-14", "2026-04-15", "2026-04-16",
            "2026-04-17", "2026-04-20", "2026-04-21", "2026-04-22", "2026-04-23",
            "2026-04-24", "2026-04-27", "2026-04-28", "2026-04-29", "2026-04-30",
            "2026-05-06", "2026-05-07",
            "2026-05-08", "2026-05-11", "2026-05-13", "2026-05-14", "2026-05-15",
        ]
        pcts = [0.0] * 17 + [10.0, 10.0, 10.0, 10.0, 0.5]
        df = _make_daily_df(dates, pcts)

        result = self.analyzer.analyze(df, "600001", name="非连续样本")
        self.assertEqual(result.limit_up_count_6d, 4)
        self.assertTrue(result.is_demon)
        self.assertEqual(result.buy_signal, BuySignal.WAIT)
        self.assertEqual(result.semantic_tags["stop_loss_price"], round(result.ma5, 2))

    def test_long_suspension_clears_all_old_boards_and_disconnect_status(self):
        # 4 boards in March, suspended > 10 sessions, resumes flat on 2026-04-20.
        dates = [
            "2026-03-02", "2026-03-03", "2026-03-04", "2026-03-05", "2026-03-06",
            "2026-03-09", "2026-03-10", "2026-03-11", "2026-03-12", "2026-03-13",
            "2026-03-16", "2026-03-17", "2026-03-18", "2026-03-19", "2026-03-20",
            "2026-03-23", "2026-03-24", "2026-03-25", "2026-03-26", "2026-03-27",
            "2026-04-20",
        ]
        pcts = [0.0] * 16 + [10.0, 10.0, 10.0, 10.0, 0.2]
        df = _make_daily_df(dates, pcts)

        result = self.analyzer.analyze(df, "000002", name="停牌复牌")
        self.assertEqual(result.limit_up_count_6d, 0)
        self.assertFalse(result.is_demon)
        self.assertEqual(result.semantic_tags["prev_status"], "NORMAL (常态)")

    def test_cn_holidays_do_not_shrink_six_exchange_session_window(self):
        # Across 2026 Spring Festival (Feb 16..Feb 23 are CN holidays).
        # 6 CN sessions ending 2026-02-25: Feb 10, 11, 12, 13, 24, 25.
        dates = [
            "2026-02-10", "2026-02-11", "2026-02-12", "2026-02-13",
            "2026-02-24", "2026-02-25",
        ]
        df = _make_daily_df(dates, [10.0, 10.0, 10.0, 10.0, -1.0, 2.0])
        result = self.analyzer.analyze(df, "600123", name="跨春节样本")
        self.assertEqual(result.limit_up_count_6d, 4)
        self.assertTrue(result.is_demon)

        # Across 2025 National Day (Oct 1..Oct 8 are CN holidays).
        # 6 CN sessions ending 2025-10-10: Sep 25, 26, 29, 30, Oct 9, 10.
        oct_dates = [
            "2025-09-25", "2025-09-26", "2025-09-29", "2025-09-30",
            "2025-10-09", "2025-10-10",
        ]
        df_oct = _make_daily_df(oct_dates, [10.0, 0.0, 10.0, 10.0, 0.0, 10.0])
        res_oct = self.analyzer.analyze(df_oct, "600123", name="跨国庆样本")
        self.assertEqual(res_oct.limit_up_count_6d, 4)
        self.assertTrue(res_oct.is_demon)

    def test_unsupported_years_2024_and_2028_never_raise_and_fallback_to_weekdays(self):
        # Cross 2024 -> 2025 boundary (2025-01-01 is holiday; 2024 uses weekday < 5 fallback).
        # 6 sessions ending 2025-01-03: Dec 26, 27, 30, 31, Jan 2, Jan 3.
        cross_dates = [
            "2024-12-26", "2024-12-27", "2024-12-30", "2024-12-31",
            "2025-01-02", "2025-01-03",
        ]
        res_cross = self.analyzer.analyze(
            _make_daily_df(cross_dates, [10.0, 10.0, 10.0, 10.0, 0.0, 1.0]),
            "000001",
        )
        self.assertEqual(res_cross.limit_up_count_6d, 4)
        self.assertTrue(res_cross.is_demon)

        # Pure 2024 with 2-weekday suspension (Jun 18 & Jun 19 skipped).
        # 6 weekdays ending 2024-06-21 (Fri): Jun 14, 17, 18, 19, 20, 21.
        d2024 = ["2024-06-12", "2024-06-13", "2024-06-14", "2024-06-17", "2024-06-20", "2024-06-21"]
        res_2024 = self.analyzer.analyze(
            _make_daily_df(d2024, [10.0, 10.0, 10.0, 10.0, 0.0, 0.0]),
            "000001",
        )
        self.assertEqual(res_2024.limit_up_count_6d, 2)
        self.assertFalse(res_2024.is_demon)

        # Pure 2028 with a two-weekday suspension (Jan 11 & Jan 12 skipped).
        # 6 weekdays ending 2028-01-14 (Fri): Jan 7, 10, 11, 12, 13, 14.
        d2028 = ["2028-01-05", "2028-01-06", "2028-01-07", "2028-01-10", "2028-01-13", "2028-01-14"]
        res_2028 = self.analyzer.analyze(
            _make_daily_df(d2028, [10.0, 10.0, 10.0, 10.0, 0.0, 0.0]),
            "000001",
        )
        self.assertEqual(res_2028.limit_up_count_6d, 2)
        self.assertFalse(res_2028.is_demon)

    def test_st_20260706_switch_with_suspension_and_unsorted_dates(self):
        # 6 CN sessions ending 2026-07-09 (Thu): Jul 2, 3, 6, 7, 8, 9.
        # Suspended on Jul 7 -> Jul 1 is expired; Jul 2 & 3 use 5% limit; Jul 6, 8, 9 use 10% limit.
        dates = [
            date(2026, 7, 1), date(2026, 7, 2), date(2026, 7, 3),
            date(2026, 7, 6), date(2026, 7, 8), date(2026, 7, 9),
        ]
        # Jul 1 (5% hit, EXPIRED), Jul 2 (5% hit), Jul 3 (5% hit), Jul 6 (6% < 9.5%), Jul 8 (9.8% hit), Jul 9 (9.8% hit)
        pcts = [5.0, 5.0, 5.0, 6.0, 9.8, 9.8]
        df = _make_daily_df(dates, pcts)

        res_asc = self.analyzer.analyze(df, "600001", name="*ST转型")
        res_desc = self.analyzer.analyze(df.iloc[::-1], "600001", name="*ST转型")
        self.assertEqual(res_asc.limit_up_count_6d, 4)
        self.assertTrue(res_asc.is_demon)
        self.assertEqual(res_desc.limit_up_count_6d, 4)
        self.assertTrue(res_desc.is_demon)

        # If Jul 8 is only 6.0% (not 10% limit), total drops to 3 -> not demon.
        df2 = _make_daily_df(dates, [5.0, 5.0, 5.0, 6.0, 6.0, 9.8])
        res2 = self.analyzer.analyze(df2, "600001", name="*ST转型")
        self.assertEqual(res2.limit_up_count_6d, 3)
        self.assertFalse(res2.is_demon)

    def test_qfq_2dp_close_derived_pct_preserves_low_price_limit_ups(self):
        # Simulates data_fetcher.py Tencent/Sina qfq DataFrame (no pct_chg column, 2-decimal rounded closes).
        # 2.04 -> 2.24 (+9.80%) -> 2.46 (+9.82%) -> 2.71 (+10.16%) -> 2.98 (+9.96%) -> 2.95 (-1.01%)
        dates = pd.bdate_range("2026-05-11", periods=25)
        closes = [2.04] * 20 + [2.24, 2.46, 2.71, 2.98, 2.95]
        df = pd.DataFrame(
            {
                "date": dates,
                "open": closes,
                "high": closes,
                "low": closes,
                "close": closes,
                "volume": [10000.0] * 25,
            }
        )
        result = self.analyzer.analyze(df, "002269", name="低价前复权")
        self.assertEqual(result.limit_up_count_6d, 4)
        self.assertTrue(result.is_demon)

    def test_dateless_and_unparseable_dates_and_trailing_nan_fallback(self):
        # 1. Dateless DataFrame retains [-6:] behavior.
        df_nodate = pd.DataFrame({"close": [10.0] * 10, "pct_chg": [0.0] * 6 + [10.0] * 4})
        res_nodate = self.analyzer.analyze(df_nodate, "000001")
        self.assertEqual(res_nodate.limit_up_count_6d, 4)
        self.assertTrue(res_nodate.is_demon)

        # 2. Unparseable dates fall back safely to [-6:] without crashing.
        df_bad = _make_daily_df(["bad"] * 6, [10.0, 10.0, 10.0, 10.0, 0.0, 0.0])
        res_bad = self.analyzer.analyze(df_bad, "000001")
        self.assertEqual(res_bad.limit_up_count_6d, 4)
        self.assertTrue(res_bad.is_demon)

        # 3. Trailing NaN close rows are trimmed before anchoring last_day.
        dates = [
            "2026-05-11", "2026-05-12", "2026-05-13", "2026-05-14",
            "2026-05-15", "2026-05-18", "2026-05-29",
        ]
        df_nan = pd.DataFrame(
            {
                "date": dates,
                "close": [10.0, 11.0, 12.1, 13.31, 14.64, 14.5, np.nan],
                "pct_chg": [0.0, 10.0, 10.0, 10.0, 10.0, -0.96, np.nan],
            }
        )
        res_nan = self.analyzer.analyze(df_nan, "000001")
        # Anchor is 2026-05-18 (last valid close), NOT 2026-05-29 (NaN close).
        self.assertEqual(res_nan.limit_up_count_6d, 4)
        self.assertTrue(res_nan.is_demon)

    def test_demon_buy_signal_thresholds_preserved(self):
        # Verify production HOLD / BUY(shrink_drop) / WAIT thresholds remain unchanged.
        dates = pd.bdate_range("2026-05-06", periods=25)
        vols = [1000.0] * 25
        pcts = [0.0] * 19 + [10.0, 10.0, 10.0, 10.0, 0.0, 10.0]
        df_hold = _make_daily_df(dates, pcts)
        df_hold["volume"] = vols
        self.assertEqual(self.analyzer.analyze(df_hold, "000001").buy_signal, BuySignal.HOLD)

        pcts_buy = [0.0] * 19 + [10.0, 10.0, 10.0, 10.0, 0.0, -3.0]
        df_buy = _make_daily_df(dates, pcts_buy)
        df_buy["volume"] = [1000.0] * 24 + [700.0]
        res_buy = self.analyzer.analyze(df_buy, "000001")
        self.assertTrue(res_buy.is_demon)
        self.assertTrue(res_buy.is_shrink_drop)
        self.assertEqual(res_buy.buy_signal, BuySignal.BUY)


if __name__ == "__main__":
    unittest.main()
