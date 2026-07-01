import unittest
from unittest.mock import patch

import pandas as pd

from core.data_provider import DataProviderManager


class FakeResponse:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self):
        return self._payload


class DataProviderTencentHistTests(unittest.TestCase):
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

    def test_beijing_exchange_history_does_not_fall_back_to_sina_or_em(self) -> None:
        manager = DataProviderManager(primary="sina", fallback="eastmoney")

        with (
            patch("core.data_provider.httpx.get", side_effect=RuntimeError("tencent unavailable")),
            patch.object(manager, "_fetch_hist_sina", side_effect=AssertionError("sina should not be called")),
            patch.object(manager, "_fetch_hist_eastmoney", side_effect=AssertionError("em should not be called")),
        ):
            result = manager.fetch_hist("920367", "2026-06-01", "2026-07-01")

        self.assertFalse(result.ok)
        self.assertEqual(result.provider, "tencent")


if __name__ == "__main__":
    unittest.main()
