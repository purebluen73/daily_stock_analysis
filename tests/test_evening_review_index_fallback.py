import datetime as dt
import logging
import unittest
from unittest.mock import patch

import pandas as pd

import evening_review


LOGGER = logging.getLogger(__name__)
MARKET_DATE = "2026-12-15"
CURRENT_QUOTE = "20261215095959"
OLD_QUOTE = "20261214095959"


class QuoteClock(dt.datetime):
    instant = dt.datetime(2026, 12, 15, 10, tzinfo=evening_review.MARKET_TZ)

    @classmethod
    def now(cls, tz=None):
        return cls.instant.astimezone(tz) if tz else cls.instant.replace(tzinfo=None)


class EveningReviewIndexFallbackTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(dt, "datetime", QuoteClock))

    @staticmethod
    def _tencent_quote_line(symbol: str, name: str, code: str, price: float, change: float, change_pct: float,
                            *, stamp: str = CURRENT_QUOTE, amount: int = 123456) -> str:
        fields = [""] * 45
        fields[0] = "51"
        fields[1] = name
        fields[2] = code
        fields[3] = str(price)
        fields[30] = stamp
        fields[31] = str(change)
        fields[32] = str(change_pct)
        fields[37] = str(amount)
        fields[38] = "6.78"
        fields[44] = "456.7"
        return f'v_{symbol}="' + "~".join(fields) + '";\n'

    def test_index_direct_sources_require_provable_current_quotes(self):
        frame = pd.DataFrame({"代码": ["sh000001", "sz399001"], "最新价": [3100, 11000]})
        concepts = [{"name": f"概念{i}", "change_pct": 1} for i in range(evening_review.MIN_CONCEPT_COUNT)]
        spot = {"total": evening_review.MIN_SPOT_TOTAL, "advancers": 1, "decliners": 0, "quote_time": CURRENT_QUOTE}
        cases = (
            ({"日期": "2026-12-15", "时间": "09:59:59"}, True),
            ({"quote_time": "2026-12-15T01:59:59Z"}, True),
            ({"日期": "2026-12-14 09:59:59", "quote_time": "2026-12-14 09:59:59"}, False),
            ({"时间": "09:59:59"}, False),
            ({}, False),
            ({"quote_time": "2026-12-15 10:00:01"}, False),
            ({"quote_time": "2026-12-15 09:55:01"}, True),
            ({"quote_time": "2026-12-15 09:55:00"}, False),
            ({"quote_time": "2026-12-15 09:54:59"}, False),
        )
        for source in ("index_sina", "index_em"):
            for clocks, accepted in cases:
                with self.subTest(source=source, clocks=clocks):
                    snapshot = frame.assign(**clocks)
                    if accepted:
                        index = evening_review._index_from_frame(snapshot, source)
                        evening_review.validate_market_data_quality({
                            "date": MARKET_DATE, "index_data": index, "spot_data": spot, "concepts": concepts,
                        })
                    else:
                        with self.assertRaises(RuntimeError):
                            evening_review._index_from_frame(snapshot, source)

    def test_quality_gate_rejects_a_previous_session_index_row(self):
        market = {
            "date": MARKET_DATE,
            "index_data": {"indices": {
                "SH000001": {"price": 3100, "date": MARKET_DATE, "quote_time": CURRENT_QUOTE},
                "SZ399001": {"price": 11000, "date": MARKET_DATE, "quote_time": CURRENT_QUOTE},
            }},
            "spot_data": {"total": evening_review.MIN_SPOT_TOTAL, "advancers": 1, "decliners": 0,
                          "quote_time": CURRENT_QUOTE},
            "concepts": [{"name": f"概念{i}", "change_pct": 1} for i in range(evening_review.MIN_CONCEPT_COUNT)],
        }
        evening_review.validate_market_data_quality(market)
        market["index_data"]["indices"]["SH000001"]["date"] = "2026-12-14 09:59:59"
        with self.assertRaisesRegex(RuntimeError, "stale index snapshot"):
            evening_review.validate_market_data_quality(market)

    def test_tencent_index_quotes_require_the_full_wire_clock(self):
        for stamp in (CURRENT_QUOTE, OLD_QUOTE, "", "20261215100001"):
            with self.subTest(stamp=stamp):
                def quotes(symbols):
                    lines = []
                    for symbol, name, code, price in (
                        ("sh000001", "上证指数", "000001", 3000),
                        ("sz399001", "深证成指", "399001", 10000),
                    ):
                        if symbol in symbols:
                            lines.append(self._tencent_quote_line(symbol, name, code, price, 24, 0.8, stamp=stamp))
                        elif f"s_{symbol}" in symbols:
                            lines.append(f'v_s_{symbol}="1~{name}~{code}~{price}~24~0.8~1~123456~";\n')
                    return "".join(lines)

                with patch.object(evening_review, "_tencent_quotes", side_effect=quotes):
                    if stamp == CURRENT_QUOTE:
                        self.assertEqual(evening_review._index_from_tencent()["source"], "index_tencent")
                    else:
                        with self.assertRaises(RuntimeError):
                            evening_review._index_from_tencent()

    def test_tencent_spot_requires_fresh_rows_to_meet_coverage_and_report_gate(self):
        index = {"indices": {"SH000001": {"price": 3100}, "SZ399001": {"price": 11000}},
                 "quote_time": CURRENT_QUOTE}
        concepts = [{"name": f"概念{i}", "change_pct": 1} for i in range(evening_review.MIN_CONCEPT_COUNT)]
        cached = {"universe_updated_at": "2026-12-14T20:00:00+08:00",
                  "spot_lookup": {"600000": {"code": "600000", "name": "样本"}}}

        def fetch(step, source, logger, fetcher):
            if source != "spot_tencent":
                raise RuntimeError("source unavailable")
            return fetcher()

        with (
            patch.object(evening_review, "MIN_SPOT_TOTAL", 1),
            patch.object(evening_review, "retry_fetch", side_effect=fetch),
        ):
            for stamp in (CURRENT_QUOTE, OLD_QUOTE, "", "20261215100001"):
                with self.subTest(stamp=stamp):
                    quote = self._tencent_quote_line("sh600000", "样本", "600000", 10, 0.1, 1.0, stamp=stamp)
                    with patch.object(evening_review, "_tencent_quotes", return_value=quote):
                        spot = evening_review.collect_spot_data(LOGGER, cached=cached, trade_date=MARKET_DATE)
                    market = {"date": MARKET_DATE, "index_data": index, "spot_data": spot, "concepts": concepts}
                    if stamp == CURRENT_QUOTE:
                        self.assertEqual((spot["source"], spot["advancers"]), ("spot_tencent", 1))
                        evening_review.validate_market_data_quality(market)
                    else:
                        self.assertTrue(spot.get("stale"))
                        self.assertEqual(spot["quote_status"], "QUOTE_STALE_BLOCKED")
                        with self.assertRaisesRegex(RuntimeError, "stale spot snapshot"):
                            evening_review.validate_market_data_quality(market)

    def test_eastmoney_spot_fallback_requires_a_quote_clock(self):
        frame = pd.DataFrame({"代码": ["600000"], "最新价": [10], "涨跌幅": [1], "成交额": [1e10]})

        def fetch(step, source, logger, fetcher):
            if source == "spot_em":
                return fetcher()
            raise RuntimeError("source unavailable")

        with (
            patch.object(evening_review, "MIN_SPOT_TOTAL", 1),
            patch.object(evening_review, "retry_fetch", side_effect=fetch),
        ):
            cases = (({}, False), ({"日期": "2026-12-14", "时间": "09:59:59"}, False),
                     ({"quote_time": "2026-12-15 09:59:59"}, True))
            for columns, accepted in cases:
                with self.subTest(columns=columns):
                    with patch.object(evening_review.ak, "stock_zh_a_spot_em", return_value=frame.assign(**columns)):
                        spot = evening_review.collect_spot_data(LOGGER, trade_date=MARKET_DATE)
                    if accepted:
                        self.assertEqual((spot["source"], spot["advancers"]), ("spot_em", 1))
                        self.assertEqual(spot["spot_lookup"]["600000"]["turnover_amount"], 100)
                    else:
                        self.assertEqual(spot["source"], "cache")
                        self.assertIsNone(spot["advancers"])

    def test_tencent_spot_counts_only_current_rows_in_a_mixed_close_snapshot(self):
        cached = {"spot_lookup": {"600000": {"name": "样本甲"}, "600001": {"name": "样本乙"}}}
        old = self._tencent_quote_line("sh600001", "样本乙", "600001", 10, 0.2, 2.0, stamp="20261214161459")
        rolling = self._tencent_quote_line("sh600000", "样本甲", "600000", 10, 0.1, 1.0, stamp="20261215161459")
        close = self._tencent_quote_line("sh600000", "样本甲", "600000", 10, 0.1, 1.0, stamp="20261215150500")
        closed = dt.datetime(2026, 12, 15, 21, tzinfo=evening_review.MARKET_TZ)
        with (
            patch.object(QuoteClock, "instant", closed),
            patch.object(evening_review, "MIN_SPOT_TOTAL", 1),
            patch.object(evening_review, "MIN_TENCENT_SPOT_COVERAGE", 0.5),
            patch.object(evening_review, "_tencent_quotes", return_value=close + old) as fetch,
        ):
            frame, source = evening_review.fetch_tencent_spot_snapshot(cached)
            spot = evening_review.parse_spot_dataframe(frame, source, MARKET_DATE)
            self.assertEqual(frame.attrs["quote_status"], "QUOTE_STALE_BLOCKED")
            fetch.return_value = rolling + old
            with self.assertRaisesRegex(RuntimeError, "QUOTE_STALE_BLOCKED"):
                evening_review.fetch_tencent_spot_snapshot(cached)

        self.assertEqual((spot["total"], spot["advancers"]), (1, 1))
        self.assertEqual(list(spot["spot_lookup"]), ["600000"])

    def test_collect_index_data_switches_to_tencent_before_em_after_sina_failure(self) -> None:
        calls: list[str] = []
        tencent_text = (
            self._tencent_quote_line("sh000001", "上证指数", "000001", 3000, 24, 0.8, amount=40000000)
            + self._tencent_quote_line("sz399001", "深证成指", "399001", 10000, 120, 1.2, amount=60000000)
            + self._tencent_quote_line("sz399006", "创业板指", "399006", 2000, -10, -0.5, amount=10000000)
        )

        class FakeResponse:
            def __init__(self, text: str) -> None:
                self.content = text.encode("gb18030")

            def raise_for_status(self) -> None:
                return None

        def fake_retry_fetch(step, source, logger, fetcher, retries=2, timeout_seconds=None):
            calls.append(source)
            if source == "index_sina":
                raise RuntimeError("sina unavailable")
            return fetcher()

        with (
            patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch),
            patch.object(evening_review.httpx, "get", return_value=FakeResponse(tencent_text)),
        ):
            result = evening_review.collect_index_data(logging.getLogger("test_index_fallback"))

        self.assertEqual(calls, ["index_sina", "index_tencent"])
        self.assertEqual(result["source"], "index_tencent")
        self.assertEqual(result["indices"]["SH000001"]["price"], 3000.0)
        self.assertEqual(result["indices"]["SH000001"]["amount"], 400000000000.0)
        self.assertEqual(result["turnover_total"], 1000000000000.0)

    def test_collect_index_data_uses_em_only_after_tencent_failure(self) -> None:
        calls: list[str] = []
        em_df = pd.DataFrame(
            [
                {"代码": "000001", "名称": "上证指数", "最新价": 3000.0, "涨跌幅": 0.8, "涨跌额": 24.0, "成交额": 4000.0},
                {"代码": "399001", "名称": "深证成指", "最新价": 10000.0, "涨跌幅": 1.2, "涨跌额": 120.0, "成交额": 6000.0},
            ]
        ).assign(quote_time="2026-12-15T09:59:59")

        def fake_retry_fetch(step, source, logger, fetcher, retries=2, timeout_seconds=None):
            calls.append(source)
            if source == "index_sina":
                raise RuntimeError("sina unavailable")
            if source == "index_tencent":
                raise RuntimeError("tencent unavailable")
            return em_df

        with patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch):
            result = evening_review.collect_index_data(logging.getLogger("test_index_fallback"))

        self.assertEqual(calls, ["index_sina", "index_tencent", "index_em"])
        self.assertEqual(result["source"], "index_em")
        self.assertEqual(result["indices"]["SH000001"]["price"], 3000.0)
        self.assertEqual(result["turnover_total"], 10000.0)

    def test_partial_live_indices_cannot_borrow_cached_prices_to_pass(self):
        frame = pd.DataFrame({
            "代码": ["000001", "399001"], "最新价": [3000, 0], "quote_time": ["2026-12-15T09:59:59"] * 2,
        })
        cached = {"indices": {"SH000001": {"price": 3000}, "SZ399001": {"price": 10000}}}
        quotes = (
            self._tencent_quote_line("sh000001", "上证指数", "000001", 3000, 24, 0.8)
            + self._tencent_quote_line("sz399001", "深证成指", "399001", 10000, 120, 1.2)
        )

        def fetch(step, source, logger, fetcher):
            return frame if source == "index_sina" else fetcher()

        with (
            patch.object(evening_review, "retry_fetch", side_effect=fetch),
            patch.object(evening_review, "_tencent_quotes", return_value=quotes),
        ):
            result = evening_review.collect_index_data(LOGGER, cached=cached)

        self.assertEqual(result["source"], "index_tencent")

    def test_collect_spot_data_switches_to_tencent_before_em_after_provider_failure(self) -> None:
        calls: list[str] = []
        tencent_text = (
            self._tencent_quote_line("sz000001", "平安银行", "000001", 10.14, 0.09, 0.90)
            + self._tencent_quote_line("sh600000", "浦发银行", "600000", 8.73, -0.12, -1.39)
        )
        legacy_cache = {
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
            patch.object(evening_review.httpx, "get", return_value=FakeResponse(tencent_text)) as request,
        ):
            legacy = evening_review.collect_spot_data(LOGGER, cached=legacy_cache)
            self.assertEqual(calls, ["spot_provider", "spot_em"])
            self.assertTrue(legacy["stale"])
            self.assertFalse(legacy["spot_lookup"])
            request.assert_not_called()
            calls.clear()
            cached = {
                "universe_updated_at": "2026-12-14T21:00:00+08:00",
                "spot_lookup": {code: {"code": code, "name": row["name"]} for code, row in legacy_cache["spot_lookup"].items()},
            }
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
