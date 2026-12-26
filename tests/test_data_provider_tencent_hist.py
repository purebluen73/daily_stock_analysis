import math
import signal
import time
import unittest
from unittest.mock import patch

import httpx
import pandas as pd

from core.data_provider import (
    DataProviderManager,
    _call_with_retry,
    _normalize_sina_hqnode_item,
)


class FakeResponse:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self):
        return self._payload


class DataProviderTencentHistTests(unittest.TestCase):
    def test_retry_does_not_swallow_total_budget_timeout(self) -> None:
        attempts = 0

        def exceed_total_budget():
            nonlocal attempts
            attempts += 1
            raise TimeoutError("source budget exhausted")

        with (
            patch("core.data_provider.time.sleep"),
            patch("core.data_provider.random.uniform", return_value=0.0),
            self.assertRaisesRegex(TimeoutError, "source budget exhausted"),
        ):
            _call_with_retry(exceed_total_budget, retries=3)

        self.assertEqual(attempts, 1)

    def test_retry_honors_deadline_when_transport_wraps_timeout(self) -> None:
        attempts = 0
        old_handler = signal.getsignal(signal.SIGALRM)
        old_timer = signal.getitimer(signal.ITIMER_REAL)

        def raise_timeout(_signum, _frame):
            raise TimeoutError("outer deadline")

        def wrapped_timeout():
            nonlocal attempts
            attempts += 1
            try:
                time.sleep(1.0)
            except TimeoutError as exc:
                raise RuntimeError("transport wrapped timeout") from exc

        try:
            signal.signal(signal.SIGALRM, raise_timeout)
            signal.setitimer(signal.ITIMER_REAL, 0.05)
            started = time.monotonic()
            with (
                patch("core.data_provider.random.uniform", return_value=0.0),
                self.assertRaisesRegex(TimeoutError, "caller deadline"),
            ):
                _call_with_retry(wrapped_timeout, retries=3)
            elapsed = time.monotonic() - started
        finally:
            signal.setitimer(signal.ITIMER_REAL, *old_timer)
            signal.signal(signal.SIGALRM, old_handler)

        self.assertEqual(attempts, 1)
        self.assertLess(elapsed, 0.5)

    def test_spot_snapshot_uses_bounded_hqnode_path(self) -> None:
        manager = DataProviderManager(primary="sina", fallback="eastmoney")
        rows = [
            {
                "code": "600000",
                "name": "浦发银行",
                "latest_price": 12.3,
                "change_pct": 1.5,
                "turnover_rate": 0.8,
                "float_cap": 3200.0,
                "turnover_amount": 18.0,
                "volume_lots": 28505.71,
                "open_price": 12.1,
            }
        ]

        with (
            patch.object(manager, "_fetch_sina_hqnode", return_value=rows) as fetch_hqnode,
            patch("core.data_provider.ak.stock_zh_a_spot", side_effect=AssertionError("unbounded AkShare path")),
        ):
            result = manager.get_spot_snapshot()

        self.assertTrue(result.ok)
        self.assertEqual(result.provider, "sina")
        fetch_hqnode.assert_called_once_with(include_spot_fields=True)
        self.assertEqual(result.data.loc[0, "代码"], "600000")
        self.assertEqual(float(result.data.loc[0, "涨跌幅"]), 1.5)
        self.assertEqual(float(result.data.loc[0, "成交量"]), 28505.71)
        self.assertEqual(float(result.data.loc[0, "今开"]), 12.1)

    def test_hqnode_spot_fields_are_opt_in_and_volume_is_lots(self) -> None:
        raw = {
            "code": "920000",
            "symbol": "bj920000",
            "name": "样本股票",
            "trade": "14.62",
            "changepercent": "1.39",
            "turnoverratio": "2.4",
            "nmc": "250000000",
            "amount": "41989090",
            "volume": "2850571",
            "open": "14.50",
        }
        default = _normalize_sina_hqnode_item(raw)
        spot = _normalize_sina_hqnode_item(raw, include_spot_fields=True)

        self.assertIsNotNone(default)
        self.assertIsNotNone(spot)
        self.assertEqual(
            list(default),
            [
                "code",
                "name",
                "symbol",
                "latest_price",
                "change_pct",
                "turnover_rate",
                "float_cap",
                "turnover_amount",
                "volume_ratio",
            ],
        )
        self.assertEqual({key: spot[key] for key in default}, default)
        self.assertAlmostEqual(spot["volume_lots"], 28505.71)
        self.assertAlmostEqual(spot["open_price"], 14.5)

    def test_hqnode_snapshot_enforces_whole_request_budget(self) -> None:
        manager = DataProviderManager(primary="sina", fallback="eastmoney")

        with (
            patch("core.data_provider.SPOT_SINA_TOTAL_TIMEOUT_SEC", 0.0),
            self.assertRaisesRegex(TimeoutError, "HQNode snapshot timed out"),
        ):
            manager._fetch_sina_hqnode()

    def test_index_parser_preserves_input_order_duplicates_and_numeric_defaults(self) -> None:
        manager = DataProviderManager()
        table = pd.DataFrame({
            "代码": [" sz399006 ", "sh000688", "sh000001", "sz399006", None],
            "最新价": ["2.5", 8, "invalid", 3, 1],
        })
        self.assertEqual(manager._parse_index_spot(table), [
            {"name": "创业板指", "close": 2.5, "change_pct": 0.0},
            {"name": "上证指数", "close": 0.0, "change_pct": 0.0},
            {"name": "创业板指", "close": 3.0, "change_pct": 0.0},
        ])
        self.assertEqual(manager._parse_index_spot(table.drop(columns="代码")), [])

    def test_index_parser_preserves_nullable_string_and_mixed_numeric_rows(self) -> None:
        table = pd.DataFrame({
            "代码": ["sh000001", "sz399001"],
            "最新价": pd.Series([None, None], dtype=object),
            "涨跌幅": pd.Series(["1.2", 2.5], dtype=object),
        })
        string_row, numeric_row = DataProviderManager()._parse_index_spot(table)
        self.assertTrue(math.isnan(string_row["close"]))
        self.assertEqual(numeric_row["close"], 0.0)

    def test_fetch_hist_prefers_tencent_qfq_daily(self) -> None:
        payload = {
            "code": 0,
            "data": {
                "sh600000": {
                    "qfqday": [
                        ["2026-06-28", "8.10", "8.20", "8.30", "8.00", "1000"],
                        ["2026-06-29", "8.20", "8.40", "8.50", "8.10", "1200"],
                        ["2026-07-01", "8.40", "8.60", "8.70", "8.30", "1500"],
                    ]
                }
            },
        }
        manager = DataProviderManager(primary="sina", fallback="eastmoney")

        with (
            patch("core.data_provider.httpx.get", return_value=FakeResponse(payload)),
            patch.object(manager, "_fetch_hist_sina", side_effect=AssertionError("sina should not be called")),
            patch.object(manager, "_fetch_hist_eastmoney", side_effect=AssertionError("em should not be called")),
        ):
            result = manager.fetch_hist("600000", "2026-06-01", "2026-07-01")

        self.assertTrue(result.ok)
        self.assertEqual(result.provider, "tencent")
        self.assertEqual(list(result.data.columns), ["date", "open", "close", "high", "low", "volume"])
        self.assertEqual(float(result.data["close"].iloc[-1]), 8.6)
        self.assertEqual(result.as_of, "2026-07-01")

    def test_fetch_hist_accepts_complete_tencent_day_only_history(self) -> None:
        dates = pd.bdate_range("2025-07-03", periods=260)
        rows = [[date.strftime("%Y-%m-%d"), "10", "11", "12", "9", "123"] for date in dates]
        for node in ({"day": rows}, {"qfqday": [], "day": rows}):
            with (
                self.subTest(has_qfqday="qfqday" in node),
                patch("core.data_provider.httpx.get", return_value=FakeResponse({"data": {"sh688981": node}})),
                patch.object(DataProviderManager, "_fetch_hist_sina", side_effect=RuntimeError),
                patch.object(DataProviderManager, "_fetch_hist_eastmoney", side_effect=RuntimeError),
            ):
                result = DataProviderManager().fetch_hist("688981", "2025-07-03", "2026-07-02")

            self.assertTrue(result.ok)
            self.assertEqual(result.provider, "tencent")
            self.assertEqual(len(result.data), 260)
            self.assertEqual(result.data["close"].iloc[-1], 11)
            self.assertEqual(result.as_of, dates[-1].strftime("%Y-%m-%d"))

    def test_tencent_rejects_unadjusted_day_for_beijing_and_truncated_long_windows(self) -> None:
        rows = [[f"2026-06-{day:02d}", "10", "11", "12", "9", "123"] for day in range(1, 7)]
        cases = (
            ("920000", "bj920000", rows[:1], "2026-06-01", "2026-06-01"),
            ("920000", "bj920000", rows, "2026-06-01", "2026-06-06"),
            ("688981", "sh688981", rows, "2026-06-03", "2026-07-03"),
        )
        for code, symbol, bars, start, end in cases:
            with (
                self.subTest(symbol=symbol, start=start, end=end),
                patch(
                    "core.data_provider.httpx.get",
                    return_value=FakeResponse({"data": {symbol: {"day": bars}}}),
                ),
                self.assertRaisesRegex(ValueError, "^incomplete Tencent unadjusted day history$"),
            ):
                DataProviderManager()._fetch_hist_tencent(code, start, end)

    def test_tencent_accepts_unadjusted_day_for_short_non_beijing_windows(self) -> None:
        payload = {"data": {"sh688981": {"day": [["2026-06-01", "10", "11", "12", "9", "123"]]}}}
        with patch("core.data_provider.httpx.get", return_value=FakeResponse(payload)):
            result = DataProviderManager()._fetch_hist_tencent("688981", "2026-06-01", "2026-06-02")

        self.assertEqual(len(result), 1)

    def test_fetch_hist_falls_back_after_tencent_failure(self) -> None:
        manager = DataProviderManager(primary="sina", fallback="eastmoney")
        sina_df = pd.DataFrame(
            [
                {"date": "2026-06-30", "close": 8.5, "high": 8.6},
                {"date": "2026-07-01", "close": 8.7, "high": 8.8},
            ]
        )

        with (
            patch("core.data_provider.httpx.get", side_effect=RuntimeError("tencent unavailable")),
            patch.object(manager, "_fetch_hist_sina", return_value=sina_df),
            patch.object(manager, "_fetch_hist_eastmoney", side_effect=AssertionError("em should not be called")),
        ):
            result = manager.fetch_hist("600000", "2026-06-01", "2026-07-01")

        self.assertTrue(result.ok)
        self.assertEqual(result.provider, "sina")

    def test_fetch_hist_accepts_beijing_exchange_codes(self) -> None:
        payload = {
            "code": 0,
            "data": {
                "bj920000": {
                    "qfqday": [
                        ["2026-06-30", "10.00", "10.20", "10.30", "9.90", "1000"],
                        ["2026-07-01", "10.20", "10.40", "10.50", "10.10", "1100"],
                    ]
                }
            },
        }
        manager = DataProviderManager(primary="sina", fallback="eastmoney")

        with (
            patch("core.data_provider.httpx.get", return_value=FakeResponse(payload)),
            patch.object(manager, "_fetch_hist_sina", side_effect=RuntimeError),
            patch.object(manager, "_fetch_hist_eastmoney", side_effect=RuntimeError),
        ):
            result = manager.fetch_hist("920000", "2026-06-01", "2026-07-01")

        self.assertTrue(result.ok)
        self.assertEqual(result.provider, "tencent")

    def test_beijing_exchange_history_prefers_sina_before_configured_sources(self) -> None:
        manager = DataProviderManager(primary="tencent", fallback="eastmoney")
        sina_df = pd.DataFrame(
            [
                {"date": "2026-06-30", "close": 20.1, "high": 20.5},
                {"date": "2026-07-01", "close": 20.7, "high": 21.0},
            ]
        )

        with (
            patch("core.data_provider.httpx.get", side_effect=RuntimeError("tencent unavailable")) as get,
            patch.object(manager, "_fetch_hist_sina", return_value=sina_df) as fetch_sina,
            patch.object(manager, "_fetch_hist_eastmoney", side_effect=AssertionError("em should not be called")),
        ):
            result = manager.fetch_hist("920367", "2026-06-01", "2026-07-01")

        self.assertTrue(result.ok)
        self.assertEqual(result.provider, "sina")
        fetch_sina.assert_called_once_with("920367")
        get.assert_not_called()

    def test_sina_uses_bj_prefix_for_beijing_exchange_codes(self) -> None:
        manager = DataProviderManager(primary="sina", fallback="eastmoney")
        expected = pd.DataFrame([{"date": "2026-07-14", "close": 20.73, "volume": 192409008.0}])

        with (
            patch("core.data_provider.time.sleep"),
            patch("core.data_provider.random.uniform", return_value=0.0),
            patch("core.data_provider.ak.stock_zh_a_daily", return_value=expected) as fetch_daily,
        ):
            actual = manager._fetch_hist_sina("920821")

        # Sina volume is shares; canonical hist volume is lots.
        self.assertAlmostEqual(float(actual["volume"].iloc[0]), 1924090.08)
        fetch_daily.assert_called_once_with(symbol="bj920821", adjust="qfq")


class DataProviderTencentIndexTests(unittest.TestCase):
    QUOTES = (
        'v_s_sh000001="1~上证指数~000001~3000.00~24.00~0.80~1~40000000";',
        'v_s_sz399001="51~深证成指~399001~10000.00~120.00~1.20~1~60000000";',
        'v_s_sz399006="51~创业板指~399006~2000.00~-10.00~-0.50~1~10000000";',
    )

    @staticmethod
    def _response(lines):
        return httpx.Response(200, content="\n".join(lines).encode("gb18030"), request=httpx.Request("GET", "https://qt.gtimg.cn"))

    def test_index_prefers_complete_tencent_spot(self) -> None:
        with (
            patch("core.data_provider.httpx.get", return_value=self._response(self.QUOTES)) as get,
            patch("core.data_provider.ak.stock_zh_index_spot_sina", side_effect=RuntimeError) as sina_spot,
            patch("core.data_provider.ak.stock_zh_index_daily", side_effect=RuntimeError) as sina_daily,
            patch("core.data_provider.time.sleep"),
        ):
            result = DataProviderManager().get_index_data()

        self.assertTrue(result.ok)
        self.assertEqual((result.provider, result.granularity, result.stale), ("tencent_spot", "realtime", False))
        self.assertEqual(result.data, [
            {"name": "上证指数", "close": 3000.0, "change_pct": 0.8},
            {"name": "深证成指", "close": 10000.0, "change_pct": 1.2},
            {"name": "创业板指", "close": 2000.0, "change_pct": -0.5},
        ])
        self.assertEqual(get.call_args.args[0], "https://qt.gtimg.cn/q=s_sh000001,s_sz399001,s_sz399006")
        sina_spot.assert_not_called()
        sina_daily.assert_not_called()

    def test_index_rejects_partial_names_and_nonpositive_or_nonfinite_prices(self) -> None:
        cases = (
            self.QUOTES[:2],
            (*self.QUOTES[:2], self.QUOTES[2].replace("创业板指", "创业板综")),
            *((*self.QUOTES[:2], self.QUOTES[2].replace("~2000.00~", f"~{price}~"))
              for price in ("0", "-1", "nan", "inf")),
        )
        for rows in cases:
            calls = []

            def fetch_tencent(*args, **kwargs):
                calls.append("tencent_spot")
                return self._response(rows)

            def fetch_sina():
                calls.append("sina_spot")
                return pd.DataFrame({"代码": ["sh000001"], "最新价": [3000.0]})

            with (
                self.subTest(rows=rows),
                patch("core.data_provider.httpx.get", side_effect=fetch_tencent),
                patch("core.data_provider.ak.stock_zh_index_spot_sina", side_effect=fetch_sina),
                patch("core.data_provider.ak.stock_zh_index_daily") as daily,
                patch("core.data_provider.time.sleep"),
            ):
                result = DataProviderManager().get_index_data()

            self.assertEqual(calls, ["tencent_spot", "sina_spot"])
            self.assertTrue(result.ok)
            self.assertEqual(result.provider, "sina_spot")
            daily.assert_not_called()

    def test_index_uses_sina_daily_after_both_spot_sources_fail(self) -> None:
        calls = []

        def fetch_tencent(*args, **kwargs):
            calls.append("tencent_spot")
            raise RuntimeError("offline fixture")

        def fetch_sina():
            calls.append("sina_spot")
            return pd.DataFrame()

        def fetch_daily(symbol):
            calls.append(symbol)
            return pd.DataFrame({"open": [100.0], "close": [101.0]})

        with (
            patch("core.data_provider.httpx.get", side_effect=fetch_tencent),
            patch("core.data_provider.ak.stock_zh_index_spot_sina", side_effect=fetch_sina),
            patch("core.data_provider.ak.stock_zh_index_daily", side_effect=fetch_daily),
            patch("core.data_provider.time.sleep"),
        ):
            result = DataProviderManager().get_index_data()

        self.assertEqual(calls, ["tencent_spot", "sina_spot", "sh000001", "sz399001", "sz399006"])
        self.assertTrue(result.ok)
        self.assertEqual((result.provider, result.granularity, result.stale), ("sina_daily", "daily", True))


if __name__ == "__main__":
    unittest.main()
