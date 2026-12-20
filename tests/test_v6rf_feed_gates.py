"""Properties of the D03/S01 feed boundaries."""
import unittest
from datetime import datetime, timedelta, timezone
from itertools import permutations, product
from math import nextafter
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pandas as pd
import requests

import data_fetcher as feed
from core import data_provider as dp, technical_signals
from core.market_pit import PITCutoff, daily_session_at_cutoff, timestamp_at_cutoff
from core.trading_calendar import MARKET_TZ
from llm_strategy import FusionStrategy
from stock_analyzer import StockTrendAnalyzer


def _offset(minutes):
    return timezone(timedelta(minutes=minutes))


# The same instant, with the smallest tick that each source representation can carry.
_CLOCKS = (
    ("typed", "ns", lambda stamp: stamp),
    ("shanghai", "ns", lambda stamp: stamp.tz_localize(None).isoformat(sep=" ")),
    ("utc-z", "ns", lambda stamp: stamp.tz_convert(timezone.utc).isoformat().replace("+00:00", "Z")),
    ("negative-offset", "ns", lambda stamp: stamp.tz_convert(_offset(-210)).isoformat()),
    ("quarter-hour-offset", "ns", lambda stamp: stamp.tz_convert(_offset(345)).isoformat()),
    ("comma-nanoseconds", "ns", lambda stamp: stamp.tz_convert(_offset(525)).isoformat().replace(".", ",")),
    ("compact", "s", lambda stamp: stamp.strftime("%Y%m%d%H%M%S")),
    ("epoch-sec", "s", lambda stamp: stamp.value // 10**9),
    ("epoch-ms", "ms", lambda stamp: str(stamp.value // 10**6)),
    ("slash-minute", "min", lambda stamp: stamp.strftime("%Y/%m/%d %H:%M")),
)


class Clock(datetime):
    instant = datetime(2026, 12, 15, 10, tzinfo=MARKET_TZ)

    @classmethod
    def now(cls, tz=None):
        return cls.instant.astimezone(tz or MARKET_TZ).replace(tzinfo=tz)


class FeedGateProperties(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(dp, "datetime", Clock))
        self.enterContext(patch.object(feed, "datetime", Clock))
        self.enterContext(patch.object(technical_signals, "datetime", Clock))
        self.enterContext(patch.object(dp.time, "sleep"))
        self.enterContext(patch.multiple(feed, inc=lambda *args: None, observe_ms=lambda *args: None))
        feed._get_csv_cache.cache_clear()
        self.addCleanup(feed._get_csv_cache.cache_clear)

    def test_summary_validates_source_clocks_after_spot_fetch(self):
        start = datetime(2026, 12, 15, 10, tzinfo=MARKET_TZ)
        index_at = start - timedelta(seconds=299)
        for delay, spot_offsets in (
            (0, (0, 0)), (1, (0, 0)), (2, (0, 0)),
            (2, (-1, 1)), (2, (1, 1)),
        ):
            with self.subTest(delay=delay, spot_offsets=spot_offsets):
                Clock.instant = start
                manager = dp.DataProviderManager()
                index = pd.DataFrame({
                    "代码": ["sh000001", "sz399001"], "最新价": [3100, 11000],
                    "涨跌幅": [1, 2], "quote_time": [index_at.isoformat()] * 2,
                })
                rows = [
                    dp._normalize_sina_hqnode_item({
                        "code": str(600000 + i), "trade": 10, "amount": 5e9,
                        "quote_time": (start + timedelta(seconds=offset)).isoformat(),
                    }, include_spot_fields=True)
                    for i, offset in enumerate(spot_offsets)
                ]

                def fetch_spot(**_):
                    Clock.instant = start + timedelta(seconds=delay)
                    return rows

                with (
                    patch.object(dp.ak, "stock_zh_index_spot_sina", return_value=index),
                    patch.object(manager, "_fetch_sina_hqnode", side_effect=fetch_spot),
                    patch.multiple(feed, _PROVIDER=manager, get_provider=lambda: manager),
                    patch.object(feed.ak, "stock_board_concept_name_em") as concepts,
                ):
                    summary = feed.get_market_summary(cutoff=start)
                concepts.assert_not_called()
                self.assertEqual("3100" in summary, delay == 0)
                self.assertEqual("100亿" in summary, max(spot_offsets) <= 0)

    def test_eastmoney_and_sina_agree_on_impulse_and_model_metadata(self):
        Clock.instant = datetime(2026, 12, 15, 18, tzinfo=MARKET_TZ)
        days = pd.bdate_range(end="2026-12-15", periods=60).strftime("%Y-%m-%d").tolist()
        closes = [10.] * 59 + [10.6]
        analyzer = StockTrendAnalyzer()
        strategy = FusionStrategy.__new__(FusionStrategy)
        for rate in (1., 2.99, 3., 3.01, 4.):
            for source in ("eastmoney", "sina"):
                with self.subTest(rate=rate, source=source):
                    feed._get_csv_cache.cache_clear()
                    manager = dp.DataProviderManager(primary="eastmoney", fallback="sina")
                    lines = [
                        f"{day},10,{close},{close},9.98,1000,1000000,0.2,{6 if close > 10 else 0},0,{rate}"
                        for day, close in zip(days, closes)
                    ]
                    sina = pd.DataFrame(dict(
                        date=days, open=10., close=closes, high=closes,
                        low=9.98, volume=100000, turnover=rate / 100,
                    ))
                    with (
                        patch.object(dp.httpx, "get", side_effect=ValueError("fixture")),
                        patch.object(dp.ak, "stock_zh_a_daily", return_value=sina),
                        patch.object(requests, "get", return_value=SimpleNamespace(
                            json=lambda: {"data": {"code": "600000", "klines": lines} if source == "eastmoney" else None},
                        )),
                        patch.multiple(feed, _PROVIDER=manager, get_stock_name=lambda _: "样本股"),
                    ):
                        frame, csv, name = feed.get_500day_csv("600000")
                    quant = analyzer.analyze(frame, "600000", name=name)
                    anchors = strategy._build_dynamic_thresholds("600000", name, quant.to_dict(), csv)
                    self.assertEqual(quant.semantic_tags["is_impulse"], rate > 3)
                    self.assertEqual(anchors["_meta"]["is_impulse"], rate > 3)
                    self.assertAlmostEqual(frame["turnover"].iat[-1], rate)
                    self.assertEqual(frame["volume"].iat[-1], 1000)

    def test_cutoff_formats_agree_at_news_hourly_and_quote_boundaries(self):
        cutoff = pd.Timestamp("2026-12-15T10:00:00+08:00")
        Clock.instant = cutoff
        for (encoding, unit, encode), delta in product(_CLOCKS, (-1, 0, 1)):
            with self.subTest(encoding=encoding, delta=delta):
                event = cutoff + pd.Timedelta(delta, unit=unit)
                raw = encode(event)
                expected = event if delta <= 0 else None
                self.assertEqual(timestamp_at_cutoff(raw, PITCutoff(cutoff)), expected)
                self.assertEqual(dp.is_fresh_quote_time(raw, cutoff), delta <= 0)
                with patch.object(feed.ak, "stock_news_em", return_value=pd.DataFrame({
                    "发布时间": [raw], "新闻标题": ["边界新闻"],
                })):
                    self.assertEqual("边界新闻" in feed.get_stock_news("600000", cutoff=cutoff), delta <= 0)
                bar = pd.DataFrame({field: [10] for field in ("open", "close", "high", "low")})
                self.assertEqual(len(technical_signals.normalize_1h_bars(bar.assign(day=[raw]))), int(delta <= 0))

    def test_unknown_clocks_and_conflicting_quote_columns_fail_closed(self):
        Clock.instant = datetime(2026, 12, 15, 10, tzinfo=MARKET_TZ)
        window = PITCutoff(Clock.instant)
        valid = "2026-12-15 09:59:00"
        for bad in (
            None, True, 1.79729514e9, [], {}, pd.NaT, "09:59:00", "2026-12-15", "20261215",
            "2026-2-15 09:59", "2026-12-15 09:59+07:99", "2026-12-15 09:59+29",
            "2026-12-15 09:59:00.0000000000", "2026-12-15 09:59:00Z trailing",
        ):
            with self.subTest(raw=bad):
                self.assertIsNone(timestamp_at_cutoff(bad, window))
        for alias, bad in product(("quote_time_raw", "datetime", "update_time", "ticktime"), (
            "bad", "2026-12-15 09:59:00.000000001", "2026-12-15 10:00:01",
        )):
            with self.subTest(alias=alias, raw=bad):
                self.assertIsNone(dp._sina_quote_time({"quote_time": valid, alias: bad}))
        self.assertEqual(dp._sina_quote_time({"quote_time": valid, "ticktime": "09:59:00",
                                            "trade_date": "20261215"}), pd.Timestamp(valid, tz=MARKET_TZ))

    def test_render_ages_the_whole_index_pair_in_each_session(self):
        self.enterContext(patch.object(feed, "_fetch_live_concepts", return_value=None))
        for checked, anchor in (
            ("10:00", "10:00"), ("12:00", "11:30"), ("14:00", "14:00"), ("17:00", "15:00"),
        ):
            now = pd.Timestamp(f"2026-12-15T{checked}:00+08:00")
            age_anchor = pd.Timestamp(f"2026-12-15T{anchor}:00+08:00")
            for (encoding, unit, encode), delta, first in product(_CLOCKS, (-1, 0, 1), (0, 1)):
                if unit == "min":
                    continue
                with self.subTest(checked=checked, encoding=encoding, delta=delta, first=first):
                    Clock.instant = now
                    older = age_anchor - pd.Timedelta(seconds=300) + pd.Timedelta(delta, unit=unit)
                    later = age_anchor - pd.Timedelta(seconds=1)
                    clocks = [encode(older), encode(later)]
                    if first:
                        clocks.reverse()
                    index = pd.DataFrame({
                        "代码": ["sh000001", "sz399001"], "最新价": [3100, 11000],
                        "涨跌幅": [1, 2], "quote_time": clocks,
                    })
                    manager = dp.DataProviderManager()
                    provider = SimpleNamespace(
                        get_spot_snapshot=lambda: dp.ProviderResult(False, None, "fixture"),
                    )
                    with (
                        patch.multiple(dp.ak, stock_zh_index_spot_sina=lambda: index,
                                       stock_zh_index_daily=lambda **_: pd.DataFrame()),
                        patch.multiple(feed, _PROVIDER=manager, get_provider=lambda: provider),
                    ):
                        summary = feed.get_market_summary()
                    self.assertEqual("3100" in summary and "11000" in summary,
                                     delta > 0 or (anchor == "15:00" and delta == 0))

    def test_summary_rechecks_after_live_concept_fetch_and_deduplicates_rows(self):
        start = pd.Timestamp("2026-12-15T10:00:00+08:00")
        stamp = start - pd.Timedelta(seconds=299)
        index = pd.DataFrame({
            "代码": ["sh000001", "sz399001"], "最新价": [3100, 11000],
            "涨跌幅": [1, 2], "quote_time": [stamp, stamp],
        })
        for delay, copies, conflict in product((0, 1), (1, 3), (False, True)):
            with self.subTest(delay=delay, copies=copies, conflict=conflict):
                Clock.instant = start
                manager = dp.DataProviderManager()
                spot = {"code": "600000", "trade": 10, "amount": 1e10, "quote_time": start}
                raw = [spot] * copies + ([{**spot, "amount": 2e10}] if conflict else [])
                rows = [dp._normalize_sina_hqnode_item(row, include_spot_fields=True) for row in raw]

                def concepts():
                    Clock.instant = start + pd.Timedelta(seconds=delay)
                    return pd.DataFrame({"板块名称": ["源概念"], "涨跌幅": [3.]})

                with (
                    patch.object(dp.ak, "stock_zh_index_spot_sina", return_value=index),
                    patch.object(manager, "_fetch_sina_hqnode", return_value=rows),
                    patch.multiple(feed, _PROVIDER=manager, get_provider=lambda: manager),
                    patch.object(feed.ak, "stock_board_concept_name_em", side_effect=concepts),
                ):
                    summary = feed.get_market_summary()
                self.assertEqual("3100" in summary, delay == 0)
                self.assertEqual("100亿" in summary, not conflict)
                self.assertNotIn("300亿", summary)
                self.assertIn("源概念", summary)

    def test_summary_cutoff_is_a_cap_on_every_contributor(self):
        requested = pd.Timestamp("2026-12-15T10:00:00+08:00")
        Clock.instant = requested + pd.Timedelta(seconds=1)
        for delta, reverse, spot_unit in product((-1, 0, 1), (False, True), (50, "50亿")):
            with self.subTest(delta=delta, reverse=reverse, spot_unit=spot_unit):
                clocks = [requested - pd.Timedelta(seconds=1), requested + pd.Timedelta(delta, unit="ns")]
                if reverse:
                    clocks.reverse()
                table = pd.DataFrame({
                    "代码": ["sh000001", "sz399001"], "最新价": [3100, 11000],
                    "涨跌幅": [1, 2], "quote_time": clocks,
                })
                spot = dp.ProviderResult(True, pd.DataFrame({
                    "代码": ["600000", "600001"], "成交额": [50, spot_unit], "quote_time": clocks,
                }), "sina")
                manager = dp.DataProviderManager()
                with (
                    patch.object(dp.ak, "stock_zh_index_spot_sina", return_value=table),
                    patch.object(manager, "get_spot_snapshot", return_value=spot),
                    patch.multiple(feed, _PROVIDER=manager, get_provider=lambda: manager),
                ):
                    summary = feed.get_market_summary(cutoff=requested.tz_convert(_offset(345)).isoformat())
                self.assertEqual("3100" in summary and "11000" in summary, delta <= 0)
                self.assertEqual("100亿" in summary, delta <= 0 and spot_unit == 50)

    def test_turnover_format_matrix_does_not_infer_units_from_values(self):
        Clock.instant = datetime(2026, 12, 15, 18, tzinfo=MARKET_TZ)
        days = pd.bdate_range(end="2026-12-15", periods=30).date
        close = [10.] * 29 + [10.6]
        analyzer = StockTrendAnalyzer()
        for source, column, rate, representation in product(
            ("sina", "eastmoney"), (" TurnOver ", "换手率", "换手率（％）", "TURNOVER_PCT"),
            (0., nextafter(3., 0.), 3., nextafter(3., 4.), 4., 110.),
            ("numeric", "decimal", "explicit-percent"),
        ):
            with self.subTest(source=source, column=column, rate=rate, representation=representation):
                ratio_column = source == "sina" and column.strip().lower() == "turnover"
                raw = rate / 100 if ratio_column else rate
                if representation == "decimal":
                    raw = str(raw)
                elif representation == "explicit-percent":
                    raw = f" {rate}％ "
                frame = pd.DataFrame({
                    column: [raw] * len(days), "volume": 100000 if source == "sina" else 1000,
                    "low": 9.98, "high": close, "close": close, "open": 10., "date": days,
                })
                actual = self._daily_csv(frame, source)
                self.assertAlmostEqual(actual["turnover"].iat[-1], rate)
                self.assertEqual(actual["volume"].iat[-1], 1000)
                self.assertEqual(analyzer.analyze(actual, "600000").semantic_tags["is_impulse"], rate > 3)

    def _daily_csv(self, frame, source, cutoff=None):
        feed._get_csv_cache.cache_clear()
        manager = dp.DataProviderManager(primary=source)
        adapter = (
            patch.object(manager, "_fetch_hist_eastmoney", side_effect=lambda *_: dp.normalize_daily_frame(frame, source))
            if source == "eastmoney" else patch.object(dp.ak, "stock_zh_a_daily", return_value=frame)
        )
        with (
            patch.object(dp.httpx, "get", side_effect=ValueError("fixture")),
            adapter,
            patch.multiple(feed, _PROVIDER=manager, get_stock_name=lambda _: "样本股"),
        ):
            return feed.get_500day_csv("600000", cutoff=cutoff)[0]

    def test_missing_invalid_and_ambiguous_turnover_never_enables_impulse(self):
        Clock.instant = datetime(2026, 12, 15, 18, tzinfo=MARKET_TZ)
        days = pd.bdate_range(end="2026-12-15", periods=30).date
        closes = [10.] * 29 + [10.6]
        frame = pd.DataFrame(dict(date=days, open=10., close=closes, high=closes, low=9.98, volume=1000))
        analyzer = StockTrendAnalyzer()
        for fields in (
            {}, {"换手率(未知)": 5}, {"换手率": True}, {"换手率": float("inf")}, {"换手率": "5%%"},
            {"换手率": "5_0"}, {"换手率": None}, {"换手率": -5}, {"换手率": "比率:5"},
        ):
            with self.subTest(fields=fields):
                rows = self._daily_csv(frame.assign(**fields), "eastmoney")
                self.assertIsNotNone(rows)
                self.assertFalse(analyzer.analyze(rows, "600000").semantic_tags["is_impulse"])
        with patch.object(dp.ak, "stock_zh_a_daily", return_value=pd.DataFrame()):
            self.assertIsNone(self._daily_csv(frame.assign(turnover=5, 换手率=1), "eastmoney"))

    def test_daily_close_and_key_are_stable_under_encoding_and_replay_order(self):
        close = pd.Timestamp("2026-12-15T15:00:00+08:00")
        Clock.instant = close + pd.Timedelta(hours=1)
        previous = "2026-12-14"
        for raw, delta, conflict in product((
            "2026-12-15", "20261215", "2026/12/15", "2026-12-15T07:00:00Z", "20261215150000",
        ), (-1, 0, 1), (False, True)):
            with self.subTest(raw=raw, delta=delta, conflict=conflict):
                cutoff = close + pd.Timedelta(delta, unit="ns")
                expected = close.date() if delta >= 0 else None
                self.assertEqual(daily_session_at_cutoff(raw, PITCutoff(Clock.instant, cutoff)), expected)
                records = [(previous, 9), (raw, 10), ("2026-12-15T00:00:00+08:00", 11 if conflict else 10)]
                for order in permutations(records):
                    dates, prices = zip(*order)
                    frame = pd.DataFrame(dict(date=dates, open=prices, close=prices, high=prices, low=prices, volume=100))
                    actual = self._daily_csv(frame, "sina", cutoff=cutoff)
                    self.assertEqual(actual["close"].tolist(), [9] if conflict or delta < 0 else [9, 10])

    def test_article_and_hourly_identity_do_not_multiply_replays(self):
        Clock.instant = pd.Timestamp("2026-12-15T21:00:00+08:00")
        local, utc = "2026-12-15 15:00:00", "2026-12-15T07:00:00Z"
        for dup_clock, conflict, copies in product((local, utc), (False, True), (1, 2, 3)):
            with self.subTest(clock=dup_clock, conflict=conflict, copies=copies):
                news = pd.DataFrame({
                    "发布时间": [local] + [dup_clock] * copies,
                    "新闻标题": ["文章"] + ["冲突" if conflict else "文章"] * copies,
                    "新闻链接": ["https://example.invalid/article"] * (1 + copies),
                })
                with patch.object(feed.ak, "stock_news_em", return_value=news):
                    got = feed.get_stock_news("600000")
                self.assertEqual(len(got.splitlines()), 1)
                self.assertEqual("文章" in got, not conflict)
                prices = [10] + [11 if conflict else 10] * copies
                bars = pd.DataFrame({field: prices for field in ("open", "close", "high", "low")})
                bars["day"] = [local] + [dup_clock] * copies
                self.assertEqual(len(technical_signals.normalize_1h_bars(bars)), int(not conflict))

    def test_cache_keys_include_cutoff_even_with_same_last_session(self):
        Clock.instant = pd.Timestamp("2026-12-16T21:00:00+08:00")
        cutoff = pd.Timestamp("2026-12-15T15:00:00+08:00")
        manager = dp.DataProviderManager()
        for first, second in ((0, 1), (1, 0)):
            with self.subTest(order=(first, second)):
                feed._get_csv_cache.cache_clear()
                bars = [["2026-12-14", 9, 9, 9, 9, 100], ["2026-12-15T07:00:00.000000001Z", 10, 10, 10, 10, 100]]
                fetch = Mock(return_value=SimpleNamespace(
                    raise_for_status=lambda: None,
                    json=lambda: {"data": {"sh600000": {"qfqday": bars}}},
                ))
                with (
                    patch.object(dp.httpx, "get", fetch),
                    patch.multiple(feed, _PROVIDER=manager, get_stock_name=lambda _: "样本股"),
                    patch.object(feed.time, "time", return_value=12345),
                ):
                    for delta in (first, second):
                        as_of = cutoff + pd.Timedelta(delta, unit="ns")
                        rows, csv, _ = feed.get_500day_csv("600000", cutoff=as_of)
                        self.assertEqual(rows["close"].tolist(), [9, 10] if delta else [9])
                        rows.loc[0, "close"] = 999
                        repeated, same_csv, _ = feed.get_500day_csv(" 600000 ", cutoff=as_of.tz_convert(timezone.utc))
                        self.assertEqual(repeated["close"].iat[0], 9)
                        self.assertEqual(csv, same_csv)
                self.assertEqual(fetch.call_count, 2)

    def test_sina_name_requires_the_requested_stock_assignment(self):
        valid = 'var hq_str_sh600000="样本股,10.2";'
        for text, expected in (
            (valid, "样本股"), (" \n" + valid + "\n", "样本股"),
            (valid.replace("sh600000", "sh600001"), ""), (valid.rstrip(";"), ""),
            (valid + valid, ""), (valid.replace("var ", "prefix "), ""),
            ('var hq_str_sh600000="";', ""),
        ):
            with self.subTest(text=text), patch.object(feed.requests, "get", return_value=SimpleNamespace(
                text=text, raise_for_status=lambda: None,
            )):
                self.assertEqual(feed._get_stock_name_from_sina("600000"), expected)
