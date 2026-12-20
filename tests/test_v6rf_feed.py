import unittest
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pandas as pd

import data_fetcher
from core import data_provider, technical_signals
from core.market_pit import is_daily_trading_session
from core.trading_calendar import MARKET_TZ


class MarketClock(datetime):
    instant = datetime(2026, 12, 15, 15, 30, tzinfo=MARKET_TZ)

    @classmethod
    def now(cls, tz=None):
        return cls.instant.astimezone(tz or MARKET_TZ).replace(tzinfo=tz)


class FeedTests(unittest.TestCase):
    def setUp(self):
        self.manager = data_provider.DataProviderManager()
        data_fetcher._get_csv_cache.cache_clear()
        self.addCleanup(data_fetcher._get_csv_cache.cache_clear)
        self.enterContext(patch.object(data_provider, "datetime", MarketClock, create=True))
        self.enterContext(patch.object(data_fetcher, "datetime", MarketClock))
        self.enterContext(patch.object(data_provider.time, "sleep"))
        self.enterContext(patch.multiple(data_fetcher, inc=lambda *args: None, observe_ms=lambda *args: None))

    def snapshot(self, method, *rows):
        spot = method == "get_spot_snapshot"
        normalized = [
            data_provider._normalize_sina_hqnode_item(
                {"code": str(600000 + i), "changepercent": "1.5", **row},
                include_spot_fields=spot,
            )
            for i, row in enumerate(rows)
        ]
        with patch.object(self.manager, "_fetch_sina_hqnode", return_value=normalized):
            return getattr(self.manager, method)()

    def test_previous_day_and_time_only_market_quotes_are_stale(self):
        for method in ("get_spot_snapshot", "get_market_snapshot"):
            for clocks in (
                {"quote_time": "2026-12-14 14:59:00"},
                {"ticktime": "14:59:00"},
            ):
                with self.subTest(method=method, clocks=clocks):
                    result = self.snapshot(method, {"trade": "10.5", **clocks})
                    self.assertTrue(result.ok)
                    self.assertTrue(result.stale)

    def test_market_snapshot_keeps_only_current_valid_prices(self):
        rows = [
            {"trade": "10.5", "quote_time": "2026-12-15T06:59:00Z"},
            {"trade": "11", "quote_time": "2026-12-14 14:59:00"},
            {"trade": "12", "quote_time": "2026-12-15 15:31:00"},
            *({"trade": value, "quote_time": "2026-12-15 14:59:00"}
              for value in (None, 0, float("nan"))),
        ]
        for method, code_col in (("get_spot_snapshot", "代码"), ("get_market_snapshot", "code")):
            with self.subTest(method=method):
                result = self.snapshot(method, *rows)
                self.assertTrue(result.ok)
                self.assertFalse(result.stale)
                records = result.data.to_dict("records") if isinstance(result.data, pd.DataFrame) else result.data
                self.assertEqual([row[code_col] for row in records], ["600000"])

    def test_no_price_or_future_only_is_not_a_realtime_snapshot(self):
        for method in ("get_spot_snapshot", "get_market_snapshot"):
            for raw_price, stamp in (
                (None, "2026-12-15 14:59:00"),
                (0, "2026-12-15 14:59:00"),
                (float("nan"), "2026-12-15 14:59:00"),
                (10, "2026-12-15 15:31:00"),
            ):
                with self.subTest(method=method, price=raw_price, stamp=stamp):
                    self.manager = data_provider.DataProviderManager()
                    result = self.snapshot(method, {"trade": raw_price, "quote_time": stamp})
                    self.assertFalse(result.ok)

    def test_same_day_market_quote_age_and_holiday(self):
        for now in (datetime(2026, 12, 15, 10, 30), datetime(2026, 10, 1, 10, 1)):
            with self.subTest(now=now), patch.object(MarketClock, "instant", now.replace(tzinfo=MARKET_TZ)):
                result = self.snapshot("get_market_snapshot", {"trade": 10, "quote_time": f"{now.date()} 10:00"})
                self.assertTrue(result.ok)
                self.assertTrue(result.stale)

    def test_index_snapshot_validates_date_and_price(self):
        spot = pd.DataFrame({
            "代码": ["sh000001", "sz399001", "sz399006", "sz399006", "sz399006"],
            "最新价": [3000, 12000, None, 0, float("nan")],
            "quote_time": ["2026-12-15 14:59", "2026-12-14 14:59", *["2026-12-15 14:59"] * 3],
        })
        with patch.object(data_provider.ak, "stock_zh_index_spot_sina", return_value=spot):
            result = self.manager.get_index_data()
        self.assertTrue(result.ok)
        self.assertFalse(result.stale)
        self.assertEqual([row["name"] for row in result.data], ["上证指数"])
        self.assertEqual(result.as_of, "2026-12-15T14:59:00+08:00")
        self.assertEqual(result.data[0]["quote_time"], result.as_of)

        with patch.object(data_provider.ak, "stock_zh_index_spot_sina", return_value=spot.iloc[1:]):
            result = self.manager.get_index_data()
        self.assertTrue(result.ok)
        self.assertTrue(result.stale)
        self.assertEqual([row["name"] for row in result.data], ["深证成指"])

    def test_missing_index_prices_use_daily_fallback(self):
        spot = pd.DataFrame({"代码": [code for code, _ in data_provider.MAJOR_INDICES], "最新价": [None, 0, float("nan")]})
        daily = pd.DataFrame({"date": ["2026-12-14"], "open": [3000], "close": [3050]})
        with patch.multiple(
            data_provider.ak,
            stock_zh_index_spot_sina=lambda: spot,
            stock_zh_index_daily=lambda *, symbol: daily,
        ):
            result = self.manager.get_index_data()
        self.assertTrue(result.ok)
        self.assertTrue(result.stale)
        self.assertEqual(result.provider, "sina_daily")
        self.assertEqual([row["close"] for row in result.data], [3050] * 3)

    def test_500_day_csv_respects_tencent_request_count(self):
        dates = [day for day in pd.date_range(end="2026-12-15", periods=800)
                 if is_daily_trading_session(day.date())]
        quotes = [[day.date().isoformat(), "8", "9", "10", "7", "1000"] for day in dates]

        def respond(_url, *, params, **_kwargs):
            symbol, period, _, end, count, adjustment = params["param"].split(",")
            self.assertEqual((symbol, period, adjustment), ("sh600000", "day", "qfq"))
            self.assertEqual(end, "2026-12-15")
            return SimpleNamespace(
                raise_for_status=lambda: None,
                json=lambda: {"data": {symbol: {"qfqday": quotes[-int(count):]}}},
            )

        with (
            patch.object(data_provider.httpx, "get", side_effect=respond),
            patch.multiple(data_fetcher, _PROVIDER=self.manager, get_stock_name=lambda _: "样本银行"),
        ):
            rows, csv, name = data_fetcher.get_500day_csv("600000")

        self.assertEqual((len(rows), len(csv.splitlines()), name), (500, 501, "样本银行"))
        self.assertTrue(rows["date"].is_monotonic_increasing and rows["date"].is_unique)

    def test_sina_daily_turnover_is_percentage_points(self):
        raw = pd.DataFrame({"date": ["2026-12-15"], "close": [10.5], "volume": [5000], "turnover": ["0.04"]})
        with (
            patch.object(data_provider.httpx, "get", side_effect=ValueError("Tencent offline fixture")),
            patch.object(data_provider.ak, "stock_zh_a_daily", return_value=raw),
        ):
            result = self.manager.fetch_hist("600000", "20261215", "20261215")
        self.assertTrue(result.ok)
        self.assertEqual(result.provider, "sina")
        self.assertEqual(result.data["turnover"].tolist(), [4.0])
        self.assertEqual(result.data["volume"].tolist(), [50.0])
        self.assertEqual(raw["turnover"].tolist(), ["0.04"])

    def test_news_filters_before_taking_three_and_applies_default_cutoff(self):
        news = pd.DataFrame({
            "发布时间": ["2026-12-15 21:01", "2026-12-16 09:00", "bad", "2026-12-15T13:00:00Z", "2026-12-15 20:59"],
            "新闻标题": ["late", "future", "invalid", "boundary", "timely"],
        })
        instant = datetime(2026, 12, 15, 21, 30, tzinfo=MARKET_TZ)
        with patch.object(MarketClock, "instant", instant), patch.object(data_fetcher.ak, "stock_news_em", return_value=news):
            result = data_fetcher.get_stock_news("600000")
        self.assertEqual(result, "- [12-15 21:00] boundary\n- [12-15 20:59] timely")

    def test_news_cutoff_is_bounded_by_wall_clock(self):
        news = pd.DataFrame({
            "发布时间": ["2026-12-15 16:00", "2026-12-15 14:45", "2026-12-15 14:00"],
            "新闻标题": ["future", "after requested cutoff", "timely"],
        })
        with patch.object(data_fetcher.ak, "stock_news_em", return_value=news):
            self.assertEqual(data_fetcher.get_stock_news("600000"), "- [12-15 14:45] after requested cutoff\n- [12-15 14:00] timely")
            self.assertEqual(
                data_fetcher.get_stock_news("600000", cutoff=datetime(2026, 12, 15, 14, 30)),
                "- [12-15 14:00] timely",
            )
            self.assertEqual(data_fetcher.get_stock_news("600000", cutoff="2026-12-15T16:30+08:00"),
                             "- [12-15 14:45] after requested cutoff\n- [12-15 14:00] timely")

    def test_quote_source_and_consumption_use_the_same_exclusive_300_second_limit(self):
        methods = ("get_spot_snapshot", "get_market_snapshot")
        for fetch_hour in (10, 14):
            fetched = datetime(2026, 12, 15, fetch_hour, tzinfo=MARKET_TZ)
            for age in (-1, 0, 1, 298, 299, 300, 301):
                stamp = fetched - timedelta(seconds=age)
                clocks = {
                    "local": {"quote_time": stamp.replace(tzinfo=None)},
                    "utc": {"datetime": stamp.astimezone(timezone.utc).isoformat()},
                    "compact": {"quote_time_raw": stamp.strftime("%Y%m%d%H%M%S")},
                    "slash": {"update_time": stamp.strftime("%Y/%m/%d %H:%M:%S")},
                    "split": {"trade_date": stamp.strftime("%Y%m%d"), "ticktime": stamp.time()},
                    "unix_ms": {"quote_time": int(stamp.timestamp() * 1000)},
                }
                for method in methods:
                    for encoding, fields in clocks.items():
                        with self.subTest(method=method, age=age, hour=fetch_hour, encoding=encoding):
                            self.manager = data_provider.DataProviderManager()
                            with patch.object(MarketClock, "instant", fetched):
                                result = self.snapshot(method, {"trade": 10, **fields})
                            self.assertEqual(result.ok, age >= 0)
                            if not result.ok:
                                continue
                            self.assertEqual(result.stale, age >= 300)
                            self.assertEqual(result.as_of, stamp.isoformat())
                            self.assertEqual(result.data[0]["quote_time"] if method == "get_market_snapshot"
                                             else result.data["quote_time"].iat[0], stamp.isoformat())
                            for delay in (0, 1, 2, 60):
                                consumed = fetched + timedelta(seconds=delay)
                                self.assertEqual(data_provider.is_fresh_quote_time(result.as_of, consumed),
                                                 age + delay < 300)

    def test_quote_clock_without_consistent_session_identity_is_never_live(self):
        for clocks in (
            {},
            {"ticktime": "14:59"},
            {"quote_time": "2026-12-15"},
            {"quote_time": "2026-12-15+14:59"},
            {"trade_date": "2026-13-15", "ticktime": "14:59"},
            {"trade_date": "20261214", "quote_time": "2026-12-15 14:59"},
            {"quote_time": "2026-12-15 14:59", "datetime": "2026-12-16 14:59"},
            {"trade_date": "20261215", "日期": "2026-12-14", "ticktime": "14:59"},
        ):
            with self.subTest(clocks=clocks):
                result = self.snapshot("get_spot_snapshot", {"trade": 10, **clocks})
                self.assertTrue(result.stale)
                self.assertEqual(result.as_of, "")
                self.assertFalse(data_provider.is_fresh_quote_time(result.as_of, MarketClock.instant))

    def test_aggregate_and_stale_cache_keep_the_oldest_retained_quote(self):
        now = datetime(2026, 12, 15, 10, tzinfo=MARKET_TZ)
        oldest = "2026-12-15T09:55:01+08:00"
        newest = "2026-12-15T10:00:00+08:00"
        for clocks in ((oldest, newest), (newest, oldest)):
            with self.subTest(clocks=clocks), patch.object(MarketClock, "instant", now):
                result = self.snapshot("get_spot_snapshot", *[
                    {"trade": 10, "quote_time": clock}
                    for clock in (*clocks, "2026-12-15T09:54:59+08:00", "2026-12-15T10:00:01+08:00")
                ])
                self.assertFalse(result.stale)
                self.assertEqual(result.as_of, oldest)
                self.assertEqual(result.data["quote_time"].tolist(), list(clocks))
                self.assertFalse(data_provider.is_fresh_quote_time(result.as_of, now + timedelta(seconds=1)))
                with patch.object(self.manager, "_fetch_sina_hqnode", side_effect=TimeoutError("offline")):
                    cached = self.manager.get_spot_snapshot()
                self.assertEqual((cached.provider, cached.stale, cached.as_of), ("cache", True, oldest))
                self.assertEqual(cached.data["quote_time"].tolist(), list(clocks))

    def test_quote_session_anchor_retains_final_tick_but_never_future_or_nontrading_rows(self):
        for checked, stamp, anchored, live in (
            ("2026-12-15 09:15", "2026-12-15 09:15", True, True),
            ("2026-12-15 09:15", "2026-12-15 09:14:59", False, False),
            ("2026-12-15 10:00", "2026-12-15 10:00:00.000000001", False, False),
            ("2026-12-15 10:00", "2026-12-15 09:55:00.000000001", True, True),
            ("2026-12-15 12:00", "2026-12-15 11:30", True, False),
            ("2026-12-15 12:00", "2026-12-15 11:25", False, False),
            ("2026-12-15 13:00", "2026-12-15 11:30", False, False),
            ("2026-12-15 21:00", "2026-12-15 15:00", True, False),
            ("2026-12-15 21:00", "2026-12-15 14:54:59.999999999", False, False),
            ("2026-12-15 21:00", "2026-12-15 14:55", True, False),
            ("2026-12-15 21:00", "2026-12-15 15:05", True, False),
            ("2026-12-15 21:00", "2026-12-15 15:05:00.000000001", False, False),
            ("2026-12-15 21:00", "2026-12-15 21:00:01", False, False),
            ("2026-12-16 09:15", "2026-12-15 15:00", False, False),
            ("2026-10-01 10:00", "2026-10-01 09:59", False, False),
            ("2026-12-19 10:00", "2026-12-19 09:59", False, False),
        ):
            with self.subTest(checked=checked, stamp=stamp):
                wall_clock = datetime.fromisoformat(checked)
                self.assertEqual(data_provider.is_fresh_quote_time(stamp, wall_clock), live)
                self.assertEqual(data_provider.is_fresh_quote_time(stamp, wall_clock, session_anchor=True), anchored)

    def test_all_history_sources_filter_dates_before_quant_and_csv(self):
        session = datetime(2026, 12, 15, 21, tzinfo=MARKET_TZ)
        raw_dates = [
            "2026-12-16", "2026-12-15T16:00:00Z", "2026-12-15", "bad",
            "20261214", "2026/12/11", date(2026, 12, 10), "2026-12-14T16:00:00Z",
        ]
        prices = list(range(10, 10 + len(raw_dates)))
        prices[2] = prices[-1]  # The same daily session encoded as a date and as a UTC clock.
        raw = pd.DataFrame({"date": raw_dates, "open": prices, "high": prices, "low": prices,
                            "close": prices, "volume": [1000] * len(raw_dates)})
        tencent_rows = raw[["date", "open", "close", "high", "low", "volume"]].values.tolist()
        em = {
            "data": {"code": "600000", "klines": [
                f"{day},{price},{price},{price},{price},1000,0,0,0,0,0" for day, price in zip(raw_dates, prices)
            ]}
        }
        for provider in ("tencent", "sina", "eastmoney"):
            with self.subTest(provider=provider):
                data_fetcher._get_csv_cache.cache_clear()
                self.manager = data_provider.DataProviderManager()
                transport = (
                    Mock(return_value=SimpleNamespace(
                        raise_for_status=lambda: None, json=lambda: {"data": {"sh600000": {"qfqday": tencent_rows}}},
                    )) if provider == "tencent" else Mock(side_effect=ValueError("offline"))
                )
                available = raw if provider == "sina" else pd.DataFrame()
                with (
                    patch.object(MarketClock, "instant", session + timedelta(days=1)),
                    patch.object(data_provider.httpx, "get", transport),
                    patch.object(data_provider.ak, "stock_zh_a_daily", return_value=available),
                    patch.object(data_provider.requests, "get",
                                 return_value=SimpleNamespace(json=lambda: em if provider == "eastmoney" else {})),
                    patch.multiple(data_fetcher, _PROVIDER=self.manager, get_stock_name=lambda _: "样本股"),
                ):
                    cutoff = data_fetcher.report_data_cutoff(session.date(), MarketClock.instant)
                    df, csv, _ = data_fetcher.get_500day_csv("600000", cutoff=cutoff)
                self.assertEqual(df["close"].tolist(), [16, 15, 14, 17])
                self.assertEqual(csv.splitlines()[-1].split(",")[:2], ["2026-12-15", "17"])
                self.assertTrue(df["date"].is_monotonic_increasing and df["date"].is_unique)

    def test_daily_cache_isolated_by_last_completed_session_in_either_request_order(self):
        midnight = datetime(2026, 12, 16, tzinfo=MARKET_TZ)
        dates = pd.date_range("2026-12-12", periods=6)
        raw = [[day.date().isoformat(), 10, 10, 10, 10, 100] for day in dates]
        closes = ("2026-12-14", "2026-12-15", "2026-12-15", "2026-12-16")
        requests = (
            (midnight - timedelta(hours=9, microseconds=1), midnight - timedelta(hours=9),
             midnight + timedelta(hours=15, microseconds=-1), midnight + timedelta(hours=15)),
            (midnight + timedelta(hours=15), midnight + timedelta(hours=15, microseconds=-1),
             midnight - timedelta(hours=9), midnight - timedelta(hours=9, microseconds=1)),
        )
        for position, cutoffs in enumerate(requests):
            data_fetcher._get_csv_cache.cache_clear()
            transport = Mock(return_value=SimpleNamespace(
                raise_for_status=lambda: None, json=lambda: {"data": {"sh600000": {"qfqday": raw}}},
            ))
            with (
                self.subTest(order=position),
                patch.object(MarketClock, "instant", midnight + timedelta(days=3)),
                patch.object(data_provider.httpx, "get", transport),
                patch.multiple(data_fetcher, _PROVIDER=self.manager, get_stock_name=lambda _: "样本股"),
                patch.object(data_fetcher.time, "time", return_value=12345),
            ):
                observed = []
                for cutoff in cutoffs:
                    rows, _, _ = data_fetcher.get_500day_csv("600000", cutoff=cutoff.astimezone(timezone.utc))
                    observed.append(rows["date"].iat[-1].date().isoformat())
                self.assertEqual(observed, list(closes if position == 0 else reversed(closes)))
                self.assertEqual(transport.call_count, len(cutoffs))
                self.assertEqual({call.kwargs["params"]["param"].split(",")[3] for call in transport.call_args_list},
                                 set(closes))

    def test_report_cutoff_is_shared_by_news_and_hourly_evidence(self):
        report_day = date(2026, 12, 15)
        now = datetime(2026, 12, 16, 16, tzinfo=MARKET_TZ)
        cutoff = data_fetcher.report_data_cutoff(report_day, now)
        clocks = ["2026-12-16 09:00", "2026-12-15T13:00:00.000000001Z",
                  "20261215210000", "2026/12/15 20:59:59", "2026-12-15", "21:00:00"]
        titles = ["next", "late", "equal", "before", "day_only", "time_only"]
        minutes = pd.date_range(end="2026-12-15 15:00", periods=170, freq="h").strftime("%Y-%m-%d %H:%M").tolist()
        dates = [date.fromisoformat(stamp[:10]) for stamp in minutes] + [report_day] * len(clocks)
        raw = pd.DataFrame({"day": [*minutes, *clocks], "date": dates,
                            **{field: [10] * 170 + [30] * len(clocks) for field in ("open", "high", "low", "close")}})
        provider = Mock()
        provider.fetch_intraday_minute.return_value = data_provider.ProviderResult(True, raw, "sina_minute")
        with (
            patch.object(MarketClock, "instant", now),
            patch.object(data_fetcher.ak, "stock_news_em",
                         return_value=pd.DataFrame({"发布时间": clocks, "新闻标题": titles})),
            patch.object(technical_signals, "get_provider", return_value=provider),
        ):
            self.assertEqual(data_fetcher.get_stock_news("600000", cutoff=cutoff),
                             "- [12-15 21:00] equal\n- [12-15 20:59] before")
            evidence = technical_signals.collect_technical_signals("600000", cutoff=cutoff)
        self.assertEqual(evidence["as_of"], "2026-12-15 21:00:00")
        self.assertEqual(evidence["ma_1h"]["close"], 30)

    def test_historical_market_summary_uses_only_source_concepts(self):
        now = datetime(2026, 12, 16, 16, tzinfo=MARKET_TZ)
        cutoff = data_fetcher.report_data_cutoff(date(2026, 12, 15), now)
        with (
            patch.object(MarketClock, "instant", now),
            patch.object(data_fetcher, "_fetch_live_concepts") as live_concepts,
            patch.object(data_fetcher._PROVIDER, "get_index_data") as live_indices,
            patch.object(data_fetcher, "get_provider") as live_spot,
        ):
            summary = data_fetcher.get_market_summary(["历史来源概念"], cutoff=cutoff)
        self.assertIn("历史来源概念", summary)
        live_concepts.assert_not_called()
        live_indices.assert_not_called()
        live_spot.assert_not_called()

    def test_market_summary_omits_stale_indices_and_turnover(self):
        quote_time = "2026-12-15T14:59:00+08:00"
        indices = [
            {"name": "上证指数", "close": 3100, "change_pct": 1, "quote_time": quote_time},
            {"name": "深证成指", "close": 11000, "change_pct": 2, "quote_time": quote_time},
        ]
        for index_stale, spot_stale in ((False, False), (False, True), (True, True)):
            with self.subTest(index_stale=index_stale, spot_stale=spot_stale):
                provider = SimpleNamespace(
                    get_index_data=lambda: data_provider.ProviderResult(True, indices, "sina", stale=index_stale),
                    get_spot_snapshot=lambda: data_provider.ProviderResult(
                        True, pd.DataFrame({"代码": ["600000"], "成交额": [100], "quote_time": [quote_time]}),
                        "sina", stale=spot_stale,
                    ),
                )
                with (
                    patch.multiple(data_fetcher, _PROVIDER=provider, get_provider=lambda: provider),
                    patch.object(data_fetcher, "_fetch_live_concepts", return_value=None),
                ):
                    summary = data_fetcher.get_market_summary()
                self.assertEqual("3100" in summary, not index_stale)
                self.assertEqual("100亿" in summary, not spot_stale)
                if index_stale:
                    self.assertIn("指数行情已过期", summary)
                elif spot_stale:
                    self.assertIn("成交额暂缺（行情已过期）", summary)
