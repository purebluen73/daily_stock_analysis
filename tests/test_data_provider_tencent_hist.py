import signal
import time
import unittest
from unittest.mock import patch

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

    def test_index_parser_preserves_raw_order_and_marks_missing_numbers(self) -> None:
        manager = DataProviderManager()
        table = pd.DataFrame({
            "代码": [" sz399006 ", "sh000688", "sh000001", "sz399006", None],
            "最新价": ["2.5", 8, "invalid", 3, 1],
        })
        self.assertEqual(manager._parse_index_spot(table), [
            {"name": "创业板指", "close": 2.5, "change_pct": None},
            {"name": "上证指数", "close": None, "change_pct": None},
            {"name": "创业板指", "close": 3.0, "change_pct": None},
        ])
        self.assertEqual(manager._parse_index_spot(table.drop(columns="代码")), [])

    def test_index_parser_preserves_nullable_string_and_mixed_numeric_rows(self) -> None:
        table = pd.DataFrame({
            "代码": ["sh000001", "sz399001"],
            "最新价": pd.Series([None, None], dtype=object),
            "涨跌幅": pd.Series(["1.2", 2.5], dtype=object),
        })
        string_row, numeric_row = DataProviderManager()._parse_index_spot(table)
        self.assertIsNone(string_row["close"])
        self.assertIsNone(numeric_row["close"])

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
        self.assertEqual(result.data["date"].dt.strftime("%Y-%m-%d").tolist(), ["2026-06-29", "2026-07-01"])
        self.assertEqual(float(result.data["close"].iloc[-1]), 8.6)
        self.assertEqual(result.as_of, "2026-07-01")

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

        with patch("core.data_provider.httpx.get", return_value=FakeResponse(payload)):
            result = manager.fetch_hist("920000", "2026-06-01", "2026-07-01")

        self.assertTrue(result.ok)
        self.assertEqual(result.provider, "tencent")

    def test_beijing_exchange_history_falls_back_to_sina_with_bj_prefix(self) -> None:
        manager = DataProviderManager(primary="sina", fallback="eastmoney")
        sina_df = pd.DataFrame(
            [
                {"date": "2026-06-30", "close": 20.1, "high": 20.5},
                {"date": "2026-07-01", "close": 20.7, "high": 21.0},
            ]
        )

        with (
            patch("core.data_provider.httpx.get", side_effect=RuntimeError("tencent unavailable")),
            patch.object(manager, "_fetch_hist_sina", return_value=sina_df) as fetch_sina,
            patch.object(manager, "_fetch_hist_eastmoney", side_effect=AssertionError("em should not be called")),
        ):
            result = manager.fetch_hist("920367", "2026-06-01", "2026-07-01")

        self.assertTrue(result.ok)
        self.assertEqual(result.provider, "sina")
        fetch_sina.assert_called_once_with("920367")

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


if __name__ == "__main__":
    unittest.main()
