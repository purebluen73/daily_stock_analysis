import datetime as dt
import itertools
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd

import data_fetcher as feed
from core import data_provider as dp
from core.trading_calendar import MARKET_TZ


class FeedRoundFiveProperties(unittest.TestCase):
    def test_sina_quote_changes_distinguish_unknown_and_zero(self):
        missing = ({}, *({"changepercent": value} for value in (
            None, "", " ", "--", "-", "NaN", "inf", "-Infinity", float("nan"), float("inf"), True, [],
        )))
        cases = [(row, None) for row in missing]
        cases += [({"changepercent": raw}, expected) for raw, expected in (
            (0, 0), ("0.00", 0), ("-0", 0), ("2.5", 2.5), (-3, -3),
        )]
        manager = dp.DataProviderManager()
        clock = dt.datetime(2026, 12, 15, 10, tzinfo=MARKET_TZ)
        raw = [
            dict(fields, code=str(600000 + offset), name="样本", trade=10,
                 quote_time="20261215100000")
            for offset, (fields, _) in enumerate(cases)
        ]
        with (
            patch.object(dp, "datetime", wraps=dt.datetime) as wall,
            patch.object(manager, "_fetch_sina_hqnode", side_effect=lambda **kwargs: [
                dp._normalize_sina_hqnode_item(row, **kwargs) for row in raw
            ]),
        ):
            wall.now.return_value = clock
            spot = manager.get_spot_snapshot()
            market = manager.get_market_snapshot()
        self.assertTrue(spot.ok and not spot.stale)
        self.assertTrue(market.ok and not market.stale)
        for index, (_, expected) in enumerate(cases):
            with self.subTest(raw=cases[index][0]):
                actual = spot.data["涨跌幅"].iat[index]
                if expected is None:
                    self.assertTrue(pd.isna(actual))
                    self.assertIsNone(market.data[index]["change_pct"])
                else:
                    self.assertEqual(actual, expected)
                    self.assertEqual(market.data[index]["change_pct"], expected)

    def test_summary_discloses_only_eligible_index_moves_and_spot_turnover(self):
        checked = pd.Timestamp("2026-12-15T10:00:01+08:00")
        requested = checked - pd.Timedelta(seconds=1)
        exact = {"quote_time": requested}
        clocks = (
            ("exact", exact, True),
            ("old", {"quote_time": checked - pd.Timedelta(seconds=300)}, False),
            ("last-fresh", {"quote_time": checked - pd.Timedelta(seconds=300) + pd.Timedelta(1, "ns")}, True),
            ("after-cutoff", {"quote_time": requested + pd.Timedelta(1, "ns")}, False),
            ("future", {"quote_time": checked + pd.Timedelta(1, "ns")}, False),
            ("absent", {}, False),
            ("malformed", {"quote_time": "bad"}, False),
            ("conflict", {**exact, "update_time": requested - pd.Timedelta(1, "ns")}, False),
        )
        amounts = ((None, None), ("--", None), ("nan", None), (-1, None), (0, 0), (9e8, 9))
        for (case, quote, current), (amount, value), reverse in itertools.product(clocks, amounts, (False, True)):
            with self.subTest(clock=case, amount=amount, reverse=reverse):
                stocks = [
                    dict(exact, code="600000", trade=10, amount=4e8),
                    dict(quote, code="600001", trade=10, amount=amount),
                ]
                index = pd.DataFrame([
                    {"代码": "sh000001", "最新价": 3100, "涨跌幅": 0, **exact},
                    {"代码": "sz399001", "最新价": 11200, "涨跌幅": 2, **quote},
                ])
                if reverse:
                    stocks.reverse()
                    index = index.iloc[::-1, ::-1]
                manager = dp.DataProviderManager()
                with (
                    patch.object(dp, "datetime", wraps=dt.datetime) as provider_clock,
                    patch.object(feed, "datetime", wraps=dt.datetime) as render_clock,
                    patch.object(dp.time, "sleep", return_value=None),
                    patch.object(dp.ak, "stock_zh_index_spot_sina", return_value=index),
                    patch.object(manager, "_fetch_sina_hqnode", side_effect=lambda **options: [
                        dp._normalize_sina_hqnode_item(stock, **options) for stock in stocks
                    ]),
                    patch.multiple(feed, _PROVIDER=manager, get_provider=lambda: manager,
                                   observe_ms=lambda *_: None, inc=lambda *_: None),
                ):
                    provider_clock.now.return_value = render_clock.now.return_value = checked
                    summary = feed.get_market_summary(cutoff=requested)
                self.assertIn("3100.0 (0.0%)", summary)
                self.assertEqual("11200.0" in summary, current)
                expected = f"{4 + value}亿" if current and value is not None else "成交额暂缺，有效报价小计 4亿"
                self.assertIn(f"**两市成交**: {expected}\n", summary)

    def test_genuine_zero_turnover_survives_an_unavailable_index(self):
        checked = pd.Timestamp("2026-12-15T10:00:00+08:00")
        spot = dp.ProviderResult(True, pd.DataFrame({
            "代码": ["600000"], "成交额": [0], "quote_time": [checked],
        }), "sina")
        provider = SimpleNamespace(
            get_index_data=lambda: dp.ProviderResult(False, None, "fixture"),
            get_spot_snapshot=lambda: spot,
        )
        with (
            patch.object(feed, "datetime", wraps=dt.datetime) as clock,
            patch.multiple(feed, _PROVIDER=provider, get_provider=lambda: provider,
                           observe_ms=lambda *_: None, inc=lambda *_: None),
        ):
            clock.now.return_value = checked
            summary = feed.get_market_summary(cutoff=checked)
        self.assertIn("**两市成交**: 0亿\n", summary)

    def test_summary_discloses_missing_index_move_and_concept_inputs(self):
        checked = pd.Timestamp("2026-12-15T10:00:00+08:00")
        provider = SimpleNamespace(
            get_index_data=lambda: dp.ProviderResult(True, [
                {"name": "上证指数", "close": 3100, "change_pct": None, "quote_time": checked},
            ], "sina"),
            get_spot_snapshot=lambda: dp.ProviderResult(False, None, "fixture"),
        )
        boards = pd.DataFrame({"板块名称": ["样本"], "涨跌幅": ["0"]})
        with (
            patch.object(feed, "datetime", wraps=dt.datetime) as clock,
            patch.object(feed.ak, "stock_board_concept_name_em", return_value=boards),
            patch.object(feed.time, "sleep", return_value=None),
            patch.multiple(feed, _PROVIDER=provider, get_provider=lambda: provider,
                           observe_ms=lambda *_: None, inc=lambda *_: None),
        ):
            clock.now.return_value = checked
            summary = feed.get_market_summary()
        self.assertIn("3100.0 （涨跌幅暂缺）", summary)
        self.assertIn("| **样本** | +0% | 🔥🔥 | 暂缺 | 暂缺 |", summary)

    def test_anchored_quotes_never_cross_session_end(self):
        anchors = (
            ("2026-12-15 11:30", "2026-12-15 12:10", (True, True, False)),
            ("2026-12-15 15:00", "2026-12-15 21:00", (True, True, True)),
            ("2026-12-15 15:05", "2026-12-15 21:00", (True, True, False)),
        )
        for anchor, checked, outcomes in anchors:
            for offset, accepted in zip((-1, 0, 1), outcomes):
                with self.subTest(anchor=anchor, offset_ns=offset):
                    last = pd.Timestamp(anchor, tz=MARKET_TZ) + pd.Timedelta(offset, "ns")
                    self.assertEqual(dp.is_fresh_quote_time(last, pd.Timestamp(checked, tz=MARKET_TZ),
                                                             session_anchor=True), accepted)

    def test_eastmoney_preserves_wire_identity_and_time_through_csv(self):
        close = pd.Timestamp("2026-12-15T15:00:00+08:00")
        identities = (
            ("600000", 1, True), ("600001", 1, False), ("600000", 0, False), (None, 1, False),
        )
        for (code, market, matches), offset, reverse in itertools.product(identities, (-1, 0, 1), (False, True)):
            with self.subTest(wire_code=code, market=market, offset_ns=offset, reverse=reverse):
                written = (close + pd.Timedelta(offset, "ns")).tz_convert(dt.timezone.utc).isoformat()
                wire = [f"{day},{price},{price},{price},{price},1000,1000000,0,0,0,3"
                        for day, price in (("2026-12-14", 10), (written, 12))]
                if reverse:
                    wire.reverse()
                feed._get_csv_cache.cache_clear()
                with (
                    patch.object(dp, "datetime", wraps=dt.datetime) as provider_clock,
                    patch.object(feed, "datetime", wraps=dt.datetime) as csv_clock,
                    patch.object(dp.time, "sleep", return_value=None),
                    patch.object(dp.httpx, "get", side_effect=ValueError("no Tencent fixture")),
                    patch.object(dp.ak, "stock_zh_a_daily", return_value=pd.DataFrame()),
                    patch.object(dp.requests, "get", return_value=SimpleNamespace(json=lambda: {
                        "data": {"code": code, "market": market, "klines": wire},
                    })) as get,
                    patch.multiple(feed, _PROVIDER=dp.DataProviderManager(), get_stock_name=lambda _: "样本",
                                   observe_ms=lambda *_: None, inc=lambda *_: None),
                ):
                    provider_clock.now.return_value = csv_clock.now.return_value = close + pd.Timedelta(hours=1)
                    frame, csv_text, _ = feed.get_500day_csv("600000", cutoff=close)
                self.assertEqual(get.call_args.kwargs["params"]["secid"], "1.600000")
                if matches:
                    self.assertEqual(frame["close"].tolist(), [10, 12] if offset <= 0 else [10])
                    self.assertEqual(len(csv_text.splitlines()), 3 if offset <= 0 else 2)
                else:
                    self.assertIsNone(frame)
                    self.assertIsNone(csv_text)

    def test_daily_model_csv_is_invariant_to_closed_day_injection(self):
        closed_days = (
            "2024-10-05", "2024-10-07", "2025-01-01", "2025-10-08",
            "2026-09-25", "2026-10-01", "2026-10-02", "2026-10-03", "2026-10-04",
            "2026-10-05", "2026-10-06", "2026-10-07", "2026-12-12", "2026-12-13",
        )
        base_days = ["2024-10-08", "2024-12-31", "2026-09-30", "2026-10-08", "2026-12-11"]
        checked = pd.Timestamp("2026-12-15T18:00:00+08:00")
        cutoff = pd.Timestamp("2026-12-14T15:00:00+08:00")
        columns = ["date", "open", "close", "high", "low", "volume"]
        aliases = dict(zip(columns, ("日期", "开盘", "收盘", "最高", "最低", "成交量")))
        encodings = (
            ("date", str), ("compact", lambda day: day.replace("-", "")),
            ("utc", lambda day: f"{day}T07:00:00Z"),
        )
        for source, raw_day, (format_name, encode), offset, reverse in itertools.product(
            ("tencent", "sina", "eastmoney"), closed_days,
            encodings, (-1, 0, 1), (False, True),
        ):
            with self.subTest(source=source, day=raw_day, encoding=format_name,
                              cutoff_offset_ns=offset, reverse=reverse):
                manager = dp.DataProviderManager()
                injected = [[day, 10, 10, 10, 10, 1000] for day in base_days + ["2026-12-14"]]
                injected.append([encode(raw_day), 80, 80, 80, 80, 1000])
                if reverse:
                    injected.reverse()
                table = pd.DataFrame(injected, columns=columns)
                table = table.assign(unrelated=999)
                if reverse:
                    table = table.rename(columns=aliases)[["unrelated", *(aliases[field] for field in reversed(columns))]]
                tencent = {"data": {"sh600000": {"qfqday": injected}}}
                eastmoney = {"data": {
                    "code": "600000", "market": 1,
                    "klines": [",".join(map(str, [*row, 0, 0, 0, 0, 0])) for row in injected],
                }}
                feed._get_csv_cache.cache_clear()
                with (
                    patch.object(dp, "datetime", wraps=dt.datetime) as provider_clock,
                    patch.object(feed, "datetime", wraps=dt.datetime) as csv_clock,
                    patch.object(dp.time, "sleep", return_value=None),
                    patch.object(dp.httpx, "get", return_value=SimpleNamespace(
                        raise_for_status=lambda: None, json=lambda: tencent if source == "tencent" else {},
                    )),
                    patch.object(dp.ak, "stock_zh_a_daily", return_value=table if source == "sina" else pd.DataFrame()),
                    patch.object(dp.requests, "get", return_value=SimpleNamespace(
                        json=lambda: eastmoney if source == "eastmoney" else {},
                    )),
                    patch.multiple(feed, _PROVIDER=manager, get_stock_name=lambda _: "样本",
                                   observe_ms=lambda *_: None, inc=lambda *_: None),
                ):
                    provider_clock.now.return_value = csv_clock.now.return_value = checked
                    frame, csv_text, _ = feed.get_500day_csv(
                        "600000", cutoff=cutoff + pd.Timedelta(nanoseconds=offset),
                    )
                expected = base_days + (["2026-12-14"] if offset >= 0 else [])
                self.assertEqual(frame["date"].dt.strftime("%Y-%m-%d").tolist(), expected)
                self.assertEqual([line.split(",")[0] for line in csv_text.splitlines()[1:]], expected)
                self.assertTrue(frame["close"].eq(10).all())
