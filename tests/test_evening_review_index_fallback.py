import logging
import unittest
from unittest.mock import patch

import pandas as pd

import evening_review


class EveningReviewIndexFallbackTests(unittest.TestCase):
    @staticmethod
    def _tencent_quote_line(symbol: str, name: str, code: str, price: float, change: float, change_pct: float) -> str:
        fields = [""] * 45
        fields[0] = "51"
        fields[1] = name
        fields[2] = code
        fields[3] = str(price)
        fields[31] = str(change)
        fields[32] = str(change_pct)
        fields[37] = "123456"
        fields[38] = "6.78"
        fields[44] = "456.7"
        return f'v_{symbol}="' + "~".join(fields) + '";\n'

    def test_collect_index_data_prefers_tencent_with_turnover(self) -> None:
        calls: list[str] = []
        tencent_text = (
            'v_s_sh000001="1~上证指数~000001~3000.00~24.00~0.80~1~40000000~~0~ZS~";\n'
            'v_s_sz399001="51~深证成指~399001~10000.00~120.00~1.20~1~60000000~~0~ZS~";\n'
            'v_s_sz399006="51~创业板指~399006~2000.00~-10.00~-0.50~1~10000000~~0~ZS~";\n'
        )

        class FakeResponse:
            def __init__(self, text: str) -> None:
                self.content = text.encode("gb18030")

            def raise_for_status(self) -> None:
                return None

        def fake_retry_fetch(step, source, logger, fetcher, retries=2, timeout_seconds=None):
            calls.append(source)
            return fetcher()

        with (
            patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch),
            patch.object(evening_review.httpx, "get", return_value=FakeResponse(tencent_text)),
        ):
            result = evening_review.collect_index_data(logging.getLogger("test_index_fallback"))

        self.assertEqual(calls, ["index_tencent"])
        self.assertEqual(result["source"], "index_tencent")
        self.assertEqual(result["indices"]["SH000001"]["price"], 3000.0)
        self.assertEqual(result["indices"]["SH000001"]["amount"], 400000000000.0)
        self.assertEqual(result["turnover_total"], 1000000000000.0)

    def test_collect_index_data_uses_sina_then_em_after_tencent_failure(self) -> None:
        calls: list[str] = []
        em_df = pd.DataFrame(
            [
                {"代码": "000001", "名称": "上证指数", "最新价": 3000.0, "涨跌幅": 0.8, "涨跌额": 24.0, "成交额": 4000.0},
                {"代码": "399001", "名称": "深证成指", "最新价": 10000.0, "涨跌幅": 1.2, "涨跌额": 120.0, "成交额": 6000.0},
            ]
        )

        def fake_retry_fetch(step, source, logger, fetcher, retries=2, timeout_seconds=None):
            calls.append(source)
            if source == "index_sina":
                raise RuntimeError("sina unavailable")
            if source == "index_tencent":
                raise RuntimeError("tencent unavailable")
            return em_df

        with patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch):
            result = evening_review.collect_index_data(logging.getLogger("test_index_fallback"))

        self.assertEqual(calls, ["index_tencent", "index_sina", "index_em"])
        self.assertEqual(result["source"], "index_em")
        self.assertEqual(result["indices"]["SH000001"]["price"], 3000.0)
        self.assertEqual(result["turnover_total"], 10000.0)

    def test_collect_index_data_stops_at_sina_or_uses_cache_after_em(self) -> None:
        cached = {"indices": {
            "SH000001": {"price": 3000.0, "amount": 4000.0},
            "SZ399001": {"price": 10000.0, "amount": 6000.0},
        }}
        sina_df = pd.DataFrame([
            {"代码": "sh000001", "最新价": 3100.0},
            {"代码": "sz399001", "最新价": 10100.0},
        ])
        for sina_works in (True, False):
            calls = []

            def fetch(step, source, logger, fetcher):
                calls.append(source)
                if sina_works and source == "index_sina":
                    return sina_df
                raise RuntimeError("offline fixture")

            with (
                self.subTest(sina_works=sina_works),
                patch.object(evening_review, "retry_fetch", side_effect=fetch),
            ):
                result = evening_review.collect_index_data(logging.getLogger(__name__), cached=cached)

            if sina_works:
                self.assertEqual(calls, ["index_tencent", "index_sina"])
                self.assertEqual(result["source"], "index_sina")
                self.assertEqual(result["indices"]["SH000001"]["price"], 3100.0)
            else:
                self.assertEqual(calls, ["index_tencent", "index_sina", "index_em"])
                self.assertEqual(result["source"], "cache")
                self.assertEqual(result["indices"], cached["indices"])

    def test_collect_spot_data_switches_to_tencent_before_em_after_provider_failure(self) -> None:
        calls: list[str] = []
        tencent_text = (
            self._tencent_quote_line("sz000001", "平安银行", "000001", 10.14, 0.09, 0.90)
            + self._tencent_quote_line("sh600000", "浦发银行", "600000", 8.73, -0.12, -1.39)
        )
        cached = {
            "total": 2,
            "spot_lookup": {
                "000001": {"code": "000001", "name": "平安银行", "change_pct": 0.0},
                "600000": {"code": "600000", "name": "浦发银行", "change_pct": 0.0},
            },
        }

        class FakeResponse:
            def __init__(self, text: str) -> None:
                self.content = text.encode("gb18030")

            def raise_for_status(self) -> None:
                return None

        def fake_retry_fetch(step, source, logger, fetcher, retries=2, timeout_seconds=None):
            calls.append(source)
            if source == "spot_provider":
                raise RuntimeError("provider unavailable")
            if source == "spot_em":
                raise AssertionError("Eastmoney should not be used when Tencent spot works")
            return fetcher()

        with (
            patch.object(evening_review, "MIN_SPOT_TOTAL", 2),
            patch.object(evening_review, "MIN_TENCENT_SPOT_COVERAGE", 1.0),
            patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch),
            patch.object(evening_review.httpx, "get", return_value=FakeResponse(tencent_text)),
        ):
            result = evening_review.collect_spot_data(logging.getLogger("test_spot_fallback"), cached=cached)

        self.assertEqual(calls, ["spot_provider", "spot_tencent"])
        self.assertEqual(result["source"], "spot_tencent")
        self.assertEqual(result["total"], 2)
        self.assertEqual(result["advancers"], 1)
        self.assertEqual(result["decliners"], 1)
        self.assertEqual(result["spot_lookup"]["000001"]["change_pct"], 0.9)
        self.assertEqual(result["spot_lookup"]["000001"]["turnover_amount"], 12.3456)
        self.assertEqual(result["spot_lookup"]["000001"]["turnover_rate"], 6.78)
        self.assertEqual(result["spot_lookup"]["000001"]["float_cap"], 456.7)

    def test_index_report_requires_both_sh_and_sz_positive_finite_amounts(self) -> None:
        base = {
            "SH000001": {"name": "上证指数", "price": 3000.0, "amount": 500.0},
            "SZ399001": {"name": "深证成指", "price": 10000.0, "amount": None},
        }
        self.assertIsNone(evening_review._index_report(base, "test")["turnover_total"])
        for bad in (0, -10.0, float("nan"), float("inf"), True):
            case = {
                "SH000001": {"name": "上证指数", "price": 3000.0, "amount": 500.0},
                "SZ399001": {"name": "深证成指", "price": 10000.0, "amount": bad},
            }
            self.assertIsNone(evening_review._index_report(case, "test")["turnover_total"])

    def test_stale_spot_snapshot_is_rejected_across_provider_and_gates(self) -> None:
        stale_result = type("Res", (), {"ok": True, "data": pd.DataFrame([{"代码": "000001"}]), "stale": True, "provider": "sina", "error_message": ""})()
        with patch.object(evening_review, "get_provider", return_value=type("P", (), {"get_spot_snapshot": lambda self: stale_result})()):
            with self.assertRaisesRegex(RuntimeError, "stale provider snapshot"):
                evening_review.fetch_provider_spot_snapshot()

        cached = evening_review.normalize_cached_spot_data({"total": 5000, "advancers": 2500, "decliners": 2500, "flat": 0})
        self.assertTrue(cached["stale"])
        self.assertIsNone(evening_review._near_limits(cached))
        market = {
            "date": "2026-12-15",
            "index_data": {"indices": {"SH000001": {"price": 3000.0}, "SZ399001": {"price": 10000.0}}},
            "spot_data": cached,
            "concepts": [{"name": f"概念{i}", "change_pct": 1.0} for i in range(15)],
        }
        with self.assertRaisesRegex(RuntimeError, "stale spot snapshot"):
            evening_review.validate_market_data_quality(market)
        with self.assertRaisesRegex(ValueError, "stale spot snapshot"):
            evening_review.build_user_prompt(market)
        with self.assertRaisesRegex(ValueError, "stale spot snapshot"):
            evening_review._validate_breadth_consistency({}, cached, logging.getLogger("test_stale"))


if __name__ == "__main__":
    unittest.main()
