import datetime as dt
import fcntl
import io
import json
import math
import os
import random
import shutil
import subprocess
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import mock

import httpx

from core import data_provider
from core import herd_signal_loader as loader
from core.mq_signal_handler import MQSignalHandler
from core.price_limit import price_pattern
from core.trading_calendar import MARKET_TZ, is_cn_trading_day
from scripts import quant_herd_daily as daily
from scripts import quant_herd_pnl as pnl


ROOT = Path(__file__).resolve().parents[1]
DAY = "2026-12-15"
PREVIOUS_DAY = "2026-12-14"
CLOSE = dt.datetime(2026, 12, 15, 15, 30, 30, tzinfo=MARKET_TZ)
CURRENT_QUOTE = "20261215150000"
OLD_QUOTE = "20261214150000"
SOURCE = "tencent_qt_sina_universe"
REAL_CLIENT = httpx.Client
SEED = 20261215


class MarketClock(dt.datetime):
    instant = CLOSE

    @classmethod
    def now(cls, tz=None):
        return cls.instant.astimezone(tz or dt.timezone.utc).replace(tzinfo=tz)


def stock(code="600001", *, amount=120.0, price=12.0, cap=400.0, rate=20.0,
          ratio=3.0, change=6.0, stamp=CURRENT_QUOTE):
    market = "SH" if code.startswith("6") else "SZ"
    return {
        "code": code, "name": f"Stock {code}", "symbol": market + code, "market": market,
        "latest_price": price, "turnover_amount": amount, "turnover_rate": rate,
        "float_cap": cap, "volume_ratio": ratio, "change_pct": change,
        "quote_time_raw": stamp, "price_pattern": price_pattern(change, ratio, code),
    }


def market_rows(count=3000, **kwargs):
    return [stock(f"{i + 1:06d}", amount=2.0, **kwargs) for i in range(count)]


def quote_line(code="600001", *, name="样本", cap="400", total_cap="800",
               amount="1200000", ratio="3", change="6", price="12"):
    fields = [""] * 64
    for index, value in {
        1: name, 2: code, 3: price, 30: CURRENT_QUOTE, 32: change,
        37: amount, 38: "20", 44: cap, 45: total_cap, 49: ratio,
    }.items():
        fields[index] = str(value)
    market = "sh" if code.startswith("6") else "sz"
    return f'v_{market}{code}="' + "~".join(fields) + '"'


def use_transport(handler):
    return mock.patch.object(
        daily.httpx, "Client", side_effect=lambda **kwargs: REAL_CLIENT(transport=httpx.MockTransport(handler), **kwargs),
    )


def snapshot(rows, *, gate=True):
    source = SOURCE if rows else ""
    attempts = [{"source": SOURCE, "ok": bool(rows), "quality_gate_passed": bool(rows) and gate,
                 "row_count": len(rows), "error": "" if rows else "offline feed failure"}]
    return rows, source, attempts, None, {}


def dump(path, payload):
    path.write_text(json.dumps(payload), encoding="utf-8")


class HerdProperties(unittest.TestCase):
    def test_pt01_tencent_columns_units_and_missing_cap(self):
        rng = random.Random(SEED)
        for code in ("600001", "000002", "300003", "688004"):
            for cap, cap_points in (("--", 0), ("NaN", 0), ("inf", 0), ("-1", 0), ("0", 0),
                                    ("500", 25), ("500.01", 18), ("1000", 18), ("1000.01", 10)):
                with self.subTest(code=code, cap=cap):
                    amount, ratio = rng.randrange(30000, 2000000), rng.uniform(0.25, 4)
                    wire = quote_line(code, cap=cap, amount=amount, ratio=ratio)
                    first = daily._parse_tencent_quote_line(wire.encode("gbk").decode("gbk") + ";\n")
                    second = daily._parse_tencent_quote_line(quote_line(
                        code, cap=cap, amount=amount, ratio=ratio, total_cap=rng.randrange(1000, 5000),
                    ))
                    self.assertEqual(first, second)
                    self.assertEqual(first["float_cap"], float(cap) if cap_points else 0)
                    self.assertEqual(first["turnover_amount"], amount / 10000)
                    self.assertEqual(first["volume_ratio"], ratio)
                    self.assertEqual(daily.score_stock(first, {})["breakdown"]["float_cap"], cap_points)
        self.assertIsNone(daily._parse_tencent_quote_line(quote_line().replace("v_sh600001", "v_sh600002")))

    def test_pt02_uniqueness_uses_unrounded_ratios(self):
        rng = random.Random(SEED)
        self.assertEqual((daily.apply_uniqueness([])["status"], daily.apply_uniqueness([])["ratio"]),
                         ("no_candidates", None))
        single = dict(stock(), score=70)
        for name in ("A", "B|C"):
            single["name"] = name
            uniqueness = daily.apply_uniqueness([single])
            self.assertEqual((uniqueness["status"], uniqueness["ratio"]), ("single_candidate", None))
            for holding, expected in (([], "ENTRY"), ([single["code"]], "HOLD"), (["600099"], "SWITCH")):
                self.assertEqual(daily.determine_signal(uniqueness, [single], holding, "WAIT", {}, 10)[0], expected)
        for ratio, status in ((1.29999, "chaos"), (1.3, "normal"), (1.99999, "normal"), (2.0, "strong")):
            rows = [stock("600001", amount=100 * ratio), stock("600002", amount=100), stock("600003", amount=65)]
            for _ in range(6):
                rng.shuffle(rows)
                self.assertEqual(daily.apply_uniqueness(rows)["status"], status)

    def test_pt05_time_encodings_and_lag_boundaries(self):
        quote = CLOSE.replace(hour=15, minute=0, second=0)
        midnight = quote.replace(hour=0)
        for raw, expected in (
            ("20261215", midnight), ("202612151500", quote), ("20261215150000", quote),
            (int(quote.timestamp()), quote), (str(int(quote.timestamp() * 1000)), quote),
            (quote.astimezone(dt.timezone.utc).isoformat().replace("+00:00", "Z"), quote),
            ("2026/12/15 15:00:00", quote), ("15:00", quote),
            ("20260230150000", None), ("20261315", None), ("bad-time", None),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(daily._parse_quote_datetime(raw, CLOSE)[0], expected)
        for lag, status in ((120, "OK"), (121, "WARN"), (300, "WARN"), (301, "STALE")):
            self.assertEqual(daily.classify_lag(lag), status)
        for lag in (-1, 86400, 86401):
            with self.subTest(lag=lag):
                stamp = (CLOSE - dt.timedelta(seconds=lag)).isoformat()
                anchor, _, _ = daily.extract_quote_time([{"quote_time_raw": stamp}], CLOSE)
                self.assertEqual(anchor is not None, lag == 86400)
        close_stamps = ("20261215145500", CURRENT_QUOTE, "20261215150500", "20261215152930")
        for stamp in close_stamps:
            self.assertEqual(daily.build_freshness_metadata(SOURCE, [stock(stamp=stamp)], CLOSE)["freshness_status"], "OK")
        for minute, status in ((27, "OK"), (24, "WARN"), (22, "STALE")):
            snapshot_time = CLOSE.replace(hour=11, minute=28, second=30)
            stamp = snapshot_time.replace(minute=minute, second=30).isoformat()
            self.assertEqual(daily.build_freshness_metadata(SOURCE, [stock(stamp=stamp)], snapshot_time)["freshness_status"], status)

    def test_pt06_volume_ratio_bands_and_pattern_for_each_board(self):
        for ratio, points in ((None, 8), (0.799, 8), (0.8, 8), (1.499, 8), (1.5, 18),
                              (1.999, 18), (2.0, 24), (2.999, 24), (3, 30)):
            with self.subTest(ratio=ratio):
                score = daily.score_stock(dict(stock(), volume_ratio=ratio), {})
                self.assertEqual(score["breakdown"]["volume_ratio"], points)
                self.assertLessEqual(score["breakdown"]["base_score"], 90)
        for code, name in (("600001", "Stock"), ("300001", "Growth"), ("688001", "STAR"),
                           ("920001", "Beijing"), ("600002", "*ＳＴ 样本")):
            for change in (-29.5, -19.5, -9.5, -5, -4.5, -0.99, 0.99, 1.0, 4.49, 4.5, 5, 9.5, 19.5, 29.5):
                with self.subTest(code=code, change=change):
                    expected = price_pattern(change, 2.1, code, name)
                    parsed = daily._parse_tencent_quote_line(quote_line(code, name=name, change=change, ratio=2.1))
                    self.assertEqual(parsed["price_pattern"], expected)
        self.assertEqual(daily.SCORE_THRESHOLD, 50)

    def test_pt08_percentiles_against_interpolation_oracle(self):
        rng = random.Random(SEED)
        for size in (0, 1, 13, 120, 500):
            values = [0, -1, math.nan, math.inf] + [rng.uniform(0.1, 850) for _ in range(size)]
            rows = [{"code": f"{i:06d}", "turnover_amount": amount} for i, amount in enumerate(values)]
            for hs300 in (set(), {row["code"] for row in rows[::3]}, {row["code"] for row in rows}):
                with self.subTest(size=size, hs300=len(hs300)):
                    eligible = [row for row in rows if math.isfinite(row["turnover_amount"]) and row["turnover_amount"] > 0]
                    non_hs = [row for row in eligible if row["code"] not in hs300]
                    ordered = sorted(row["turnover_amount"] for row in non_hs or eligible)
                    total = math.fsum(row["turnover_amount"] for row in eligible)
                    percentiles = []
                    for pct in (0.99, 0.995, 0.998):
                        if not ordered:
                            percentiles.append(0.0)
                            continue
                        index, weight = divmod(pct * (len(ordered) - 1), 1)
                        lower = ordered[int(index)]
                        higher = ordered[min(int(index) + 1, len(ordered) - 1)]
                        percentiles.append(lower + weight * (higher - lower))
                    expected = round(min(180, max(60, 0.003 * total, percentiles[1])), 2)
                    rng.shuffle(rows)
                    out = daily.compute_market_context(rows, frozenset(hs300))
                    self.assertEqual(out["layer1_threshold_yi"], expected)
                    self.assertEqual(out["distribution_base"], "non_hs300" if non_hs else "all_stock_fallback")
                    self.assertEqual(
                        [out[key] for key in ("p99_turnover_yi", "p995_turnover_yi", "p998_turnover_yi")],
                        [round(value, 2) for value in percentiles],
                    )

    def test_pt09_score_overrides_switch_and_cooldown(self):
        leader = dict(stock("600001", amount=100), score=80)
        for score, amount, pattern, expected in (
            (75, 109.9, "放量大涨", "600001"), (75, 110, "放量大涨", "600002"),
            (74, 110.01, "放量大涨", "600001"), (65, 149.9, "放量大涨", "600001"),
            (65, 150, "放量大涨", "600002"), (65, 150, "跌停", "600001"),
        ):
            challenger = dict(stock("600002", amount=amount), score=score, price_pattern=pattern)
            with self.subTest(score=score, amount=amount, pattern=pattern):
                for rows in ([leader, challenger], [challenger, leader]):
                    self.assertEqual(daily.select_score_led_candidate(rows)["code"], expected)
        for gap, amount, age, in_pool in ((9, 120, 4, True), (10, 119.99, 4, True),
                                          (10, 120, 3, True), (10, 120, 4, True),
                                          (0, 100, 3, False), (0, 100, 4, False)):
            challenger = dict(stock("600002", amount=amount), score=80 + gap)
            rows = [leader, challenger] if in_pool else [challenger]
            eligible = age > 3 and (not in_pool or (gap >= 10 and amount >= 120))
            with self.subTest(gap=gap, amount=amount, age=age, in_pool=in_pool):
                self.assertEqual(
                    daily.determine_signal(daily.apply_uniqueness(rows), rows, ["600001"], "HOLD", {"600002": 10 - age}, 10),
                    ("SWITCH", ["600002"]) if eligible else ("HOLD", ["600001"]),
                )

    def test_pt10_core_memory_age_bands_and_repeat_fallback(self):
        lead = stock(amount=160)
        for age, points in ((0, 0), (1, 10), (5, 10), (6, 8), (10, 8), (11, 6), (15, 6), (16, 0)):
            memory = {"600001": {"last_seen_day_index": 20 - age, "last_seen_close": 10}}
            with self.subTest(age=age):
                score = daily.score_stock(lead, {"600001": 4}, core_memory=memory, day_index=20, layer1_threshold=100)
                self.assertEqual(score["breakdown"]["repeat_adjustment"], points)
        for price, change, expected in ((0, 6, 0), (9, -3, -10), (12, 6, 10)):
            memory = {"600001": {"last_seen_day_index": 19, "last_seen_close": 10}}
            score = daily.score_stock(dict(lead, latest_price=price, change_pct=change), {}, core_memory=memory,
                                      day_index=20, layer1_threshold=100)
            self.assertEqual(score["breakdown"]["repeat_adjustment"], expected)
        for repeats, points in ((0, 0), (2, -8), (4, -15)):
            score = daily.score_stock(lead, {"600001": repeats})
            self.assertEqual(score["breakdown"]["repeat_adjustment"], points)

    def test_pt11_eastmoney_timeout_budget_and_fallback_order(self):
        good_page = [
            {"f12": row["code"], "f14": row["name"], "f13": 0, "f2": 12, "f3": 0, "f8": 20,
             "f21": 400e8, "f6": 2e8, "f10": 2.5, "f124": CURRENT_QUOTE}
            for row in market_rows()
        ]
        for first_error, second_error, expected in (
            (httpx.ConnectTimeout, None, "eastmoney_push2_follow_redirects"),
            ("empty", None, "eastmoney_push2_follow_redirects"),
            (httpx.ConnectTimeout, httpx.ReadTimeout, ""),
        ):
            hosts = []
            clock = iter([2.0, 2.1, 3.0, 3.25, 4.0, 4.125, 5.0, 5.5])

            def respond(request):
                self.assertEqual(request.extensions["timeout"], {"connect": 5, "read": 10, "write": 5, "pool": 5})
                host = request.url.host
                hosts.append(host)
                error = first_error if host.startswith("push2delay") else second_error
                if isinstance(error, type):
                    raise error("offline fixture", request=request)
                diff = [] if error == "empty" or request.url.params["pn"] != "1" else good_page
                return httpx.Response(200, json={"data": {"diff": diff}})

            with (
                self.subTest(first=first_error, second=second_error),
                mock.patch.dict(os.environ, {"HITHINK_FINANCE_API_KEY": ""}, clear=False),
                mock.patch.object(daily, "fetch_today_universe_sina", return_value=[]),
                mock.patch.object(daily, "fetch_tencent_snapshot_from_universe", return_value=[]),
                mock.patch.object(daily, "time", SimpleNamespace(monotonic=lambda: next(clock, 6.0))),
                self.assertLogs(daily.log, level="WARNING"),
                use_transport(respond),
            ):
                rows, source, attempts, _, _ = daily.fetch_market_snapshot_with_fallback()
            self.assertEqual(source, expected)
            self.assertEqual(len(rows), 3000 if expected else 0)
            self.assertEqual(hosts[:2], ["push2delay.eastmoney.com", "push2.eastmoney.com"])
            self.assertTrue(all(a["elapsed_ms"] >= 0 for a in attempts))
            self.assertEqual(attempts[0]["source"], "sina_hqnode")
            self.assertFalse(attempts[0]["quality_gate_passed"])
            self.assertEqual([a["source"] for a in attempts[1:]], [
                "tencent_qt_generated_universe", "eastmoney_push2delay", "eastmoney_push2_follow_redirects",
            ])
            self.assertFalse(attempts[1]["quality_gate_passed"])
            self.assertFalse(attempts[2]["quality_gate_passed"])
            self.assertEqual(attempts[2]["error"], "offline fixture" if first_error != "empty" else "")
            self.assertEqual(attempts[-1]["quality_gate_passed"], bool(expected))
            if second_error:
                self.assertEqual(attempts[-1]["error"], "offline fixture")

    def test_quote_float_rejects_booleans_and_preserves_numeric_ones(self):
        for raw in (True, False):
            with self.subTest(raw=raw):
                self.assertEqual(daily.to_float(raw), 0.0)
                self.assertEqual(data_provider._to_float(raw), 0.0)
                self.assertEqual(data_provider._to_float(raw, 9.5), 9.5)
                self.assertIsNone(data_provider._to_float(raw, None))
        for raw in (1, 1.0, "1", "1.0"):
            with self.subTest(raw=raw):
                self.assertEqual(daily.to_float(raw), 1.0)
                self.assertEqual(data_provider._to_float(raw, None), 1.0)

    def test_sina_snapshots_reject_raw_boolean_prices_and_metrics(self):
        numeric = {
            "changepercent": "-2.5", "turnoverratio": 4, "nmc": "4000000",
            "amount": 12_000_000_000, "volume": 50_000, "open": "2.5",
        }
        samples = [
            dict(numeric, trade=True),
            dict(numeric, trade=False),
            dict(dict.fromkeys(numeric, True), trade=1),
            dict(dict.fromkeys(numeric, False), trade="1.0"),
        ]
        # Keep the real HQNode minimum universe size and page shape.
        payload = [dict(code=f"{i:06d}", name="Fixture") for i in range(1, 2501)]
        for row, sample in zip(payload, samples):
            row.update(sample)

        def respond(request):
            offset = (int(request.url.params["page"]) - 1) * 100
            return httpx.Response(200, json=payload[offset:offset + 100])

        provider = data_provider.DataProviderManager()
        with use_transport(respond):
            herd_rows = daily.fetch_today_universe_sina()
            market = provider.get_market_snapshot()
            spot = provider.get_spot_snapshot()
        self.assertTrue(market.ok, market.error_message)
        self.assertTrue(spot.ok, spot.error_message)

        expected = [
            ("000001", 0.0, -2.5, 4.0, 400.0, 120.0, 500.0, 2.5),
            ("000002", 0.0, -2.5, 4.0, 400.0, 120.0, 500.0, 2.5),
            ("000003", 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0),
            ("000004", 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0),
        ]
        fields = ("code", "latest_price", "change_pct", "turnover_rate", "float_cap", "turnover_amount")
        for source, rows in (("herd", herd_rows), ("market", market.data)):
            with self.subTest(source=source):
                self.assertEqual(
                    [tuple(row[field] for field in fields) for row in rows[:len(expected)]],
                    [row[:len(fields)] for row in expected],
                )
        spot_columns = ["代码", "最新价", "涨跌幅", "换手率", "流通市值", "成交额", "成交量", "今开"]
        self.assertEqual(
            list(spot.data[spot_columns].head(len(expected)).itertuples(index=False, name=None)),
            expected,
        )

    def test_eastmoney_snapshot_rejects_raw_boolean_prices_and_metrics(self):
        numeric = {"f3": "4.5", "f8": 8, "f21": 40_000_000_000, "f6": 12_000_000_000, "f10": 2.5}
        samples = [
            dict(numeric, f2=True),
            dict(numeric, f2=False),
            dict(dict.fromkeys(numeric, True), f2=10.5),
            dict(dict.fromkeys(numeric, False), f2=10.5),
        ]
        payload = [dict(f12=f"{i:06d}", f14="Fixture", f13=0, **sample) for i, sample in enumerate(samples, 1)]

        def respond(request):
            diff = payload if request.url.params["pn"] == "1" else []
            return httpx.Response(200, json={"data": {"diff": diff}})

        with REAL_CLIENT(transport=httpx.MockTransport(respond)) as client:
            rows, _ = daily._fetch_eastmoney_from_url(client, daily.EASTMONEY_URL_PUSH2, "test", False)
        fields = ("code", "latest_price", "change_pct", "turnover_rate", "float_cap", "turnover_amount", "volume_ratio")
        self.assertEqual(
            [tuple(row[field] for field in fields) for row in rows],
            [
                ("000001", 0.0, 4.5, 8.0, 400.0, 120.0, 2.5),
                ("000002", 0.0, 4.5, 8.0, 400.0, 120.0, 2.5),
                ("000003", 10.5, 0.0, 0.0, 0.0, 0.0, 0.0),
                ("000004", 10.5, 0.0, 0.0, 0.0, 0.0, 0.0),
            ],
        )

    def test_pt12_partial_pages_batches_and_unique_coverage(self):
        def sina_response(request):
            page = int(request.url.params["page"])
            if page == 2:
                raise httpx.ReadTimeout("offline page", request=request)
            rows = [
                {"code": f"{i + 1:06d}", "symbol": f"sz{i + 1:06d}", "name": "Shared name",
                 "trade": "12", "nmc": "4000000", "amount": "200000000", "changepercent": "0"}
                for i in range((page - 1) * 100, page * 100)
            ] if page <= 26 else []
            return httpx.Response(200, json=rows)

        with (
            use_transport(sina_response),
            mock.patch.object(daily, "time", SimpleNamespace(sleep=lambda _: None)),
            self.assertLogs(daily.log, level="WARNING"),
        ):
            rows = daily.fetch_today_universe_sina()
        self.assertEqual(len(rows), 2500)
        self.assertEqual(rows[0]["float_cap"], 400.0)
        self.assertEqual(rows[0]["turnover_amount"], 2.0)
        self.assertEqual(rows[0]["volume_ratio"], 0.0)
        self.assertNotIn("000101", {row["code"] for row in rows})

        def tencent_response(request):
            batch_codes = str(request.url).split("=", 1)[1].split(",")
            if "sz000003" in batch_codes:
                raise httpx.ReadTimeout("offline batch", request=request)
            lines = [quote_line(item[2:]) for item in reversed(batch_codes)]
            lines += [lines[0], quote_line("000099")]
            return httpx.Response(200, content=";\n".join(lines).encode("gbk"))

        with (
            use_transport(tencent_response),
            mock.patch.object(daily, "TENCENT_BATCH_SIZE", 2),
            mock.patch.object(daily, "time", SimpleNamespace(sleep=lambda _: None)),
            self.assertLogs(daily.log, level="WARNING"),
        ):
            universe = market_rows(4)
            self.assertEqual({row["code"] for row in daily.fetch_tencent_snapshot_from_universe(universe)},
                             {"000001", "000002"})
            with self.assertRaisesRegex(RuntimeError, "all batches failed"):
                daily.fetch_tencent_snapshot_from_universe(universe[2:])

        repeated = [dict(stock("000001", amount=2)) for _ in range(3000)]
        attempt = daily._build_source_attempt(SOURCE, True, "", repeated, "tencent")
        self.assertEqual((attempt["row_count"], attempt["total_turnover_yi"], attempt["quality_gate_passed"]),
                         (1, 2.0, False))
        repeated.append(dict(repeated[0], latest_price=9))
        self.assertEqual(daily._build_source_attempt(SOURCE, True, "", repeated, "tencent")["row_count"], 0)

    def test_pt12_targeted_and_repaired_source_thresholds(self):
        sina = market_rows(3200, ratio=0)
        for count, with_ratio, expected in (
            (3040, 2432, SOURCE), (3039, 2432, "sina_tencent_merged"),
            (3040, 2431, "sina_tencent_merged"), (3040, 270, "sina_tencent_merged"),
            (3040, 269, "sina_hqnode"),
        ):
            with self.subTest(count=count, with_ratio=with_ratio):
                tencent = [dict(row, volume_ratio=2 if i < with_ratio else 0) for i, row in enumerate(sina[:count])]
                tencent += [stock("009999", amount=2)] * 4
                with (
                    mock.patch.dict(os.environ, {"HITHINK_FINANCE_API_KEY": ""}, clear=False),
                    mock.patch.object(daily, "fetch_today_universe_sina", return_value=sina),
                    mock.patch.object(daily, "fetch_tencent_snapshot_from_universe", return_value=tencent),
                    mock.patch.object(daily.httpx, "Client", side_effect=AssertionError("Eastmoney should not be called when Sina passes gate")),
                    mock.patch.object(daily.log, "warning"),
                ):
                    rows, source, attempts, _, _ = daily.fetch_market_snapshot_with_fallback()
                self.assertEqual(source, expected)
                self.assertNotIn("009999", {row["code"] for row in rows})
                self.assertTrue(any(a["source"] == expected and a["quality_gate_passed"] for a in attempts))

    def test_pt13_sina_degraded_returns_before_eastmoney_when_tencent_fails(self):
        sina = market_rows(3200, ratio=0)
        with (
            mock.patch.dict(os.environ, {"HITHINK_FINANCE_API_KEY": ""}, clear=False),
            mock.patch.object(daily, "fetch_today_universe_sina", return_value=sina),
            mock.patch.object(daily, "fetch_tencent_snapshot_from_universe", side_effect=RuntimeError("tencent down")),
            mock.patch.object(daily.httpx, "Client", side_effect=AssertionError("Eastmoney should not be called after Sina gate")),
            mock.patch.object(daily.log, "warning"),
        ):
            rows, source, attempts, _, _ = daily.fetch_market_snapshot_with_fallback()
        self.assertEqual(source, "sina_hqnode")
        self.assertEqual(len(rows), 3200)
        self.assertEqual([a["source"] for a in attempts], ["sina_hqnode", "tencent_qt_sina_universe"])
        self.assertTrue(attempts[0]["quality_gate_passed"])
        self.assertFalse(attempts[1]["ok"])

    def test_pt14_sina_gate_failure_uses_generated_tencent_before_eastmoney(self):
        sina = market_rows(3200, ratio=0)
        for row in sina:
            row["turnover_amount"] = 0.0
        tencent = market_rows(3040, ratio=3)
        with (
            mock.patch.dict(os.environ, {"HITHINK_FINANCE_API_KEY": ""}, clear=False),
            mock.patch.object(daily, "fetch_today_universe_sina", return_value=sina),
            mock.patch.object(daily, "fetch_tencent_snapshot_from_universe", return_value=tencent),
            mock.patch.object(daily.httpx, "Client") as client,
            mock.patch.object(daily.log, "warning"),
        ):
            rows, source, attempts, _, _ = daily.fetch_market_snapshot_with_fallback()
        self.assertEqual(source, "tencent_qt_generated_universe")
        self.assertEqual(len(rows), 3040)
        self.assertFalse(attempts[0]["quality_gate_passed"])
        self.assertEqual([a["source"] for a in attempts], ["sina_hqnode", "tencent_qt_generated_universe"])
        client.assert_not_called()
        self.assertTrue(attempts[-1]["quality_gate_passed"])

    def test_pt15_ths_with_tencent_returns_ths_tencent_merged_without_sina_or_eastmoney(self):
        ths_rows = [
            dict(stock(f"{i + 1:06d}", amount=2.0, cap=0.0, rate=0.0, ratio=0.0, stamp=1798167397000), _field_sources=daily._THS_FIELD_SOURCES.copy())
            for i in range(3200)
        ]
        tencent_rows = [
            stock(f"{i + 1:06d}", amount=2.1, cap=320.0, rate=15.0, ratio=2.4 if i < 295 else 0.0, stamp=CURRENT_QUOTE)
            for i in range(3200)
        ]
        with (
            mock.patch.dict(os.environ, {"HITHINK_FINANCE_API_KEY": "sk-fuyao-test-key"}, clear=False),
            mock.patch.object(daily, "fetch_today_universe_ths", return_value=ths_rows) as ths_fetch,
            mock.patch.object(daily, "fetch_tencent_snapshot_from_universe", return_value=tencent_rows),
            mock.patch.object(daily, "fetch_today_universe_sina", side_effect=AssertionError("Sina should not be called")),
            mock.patch.object(daily.httpx, "Client", side_effect=AssertionError("Eastmoney should not be called")),
        ):
            rows, source, attempts, _, repair_counts = daily.fetch_market_snapshot_with_fallback()
        ths_fetch.assert_called_once_with("sk-fuyao-test-key")
        self.assertEqual(source, "ths_tencent_merged")
        self.assertEqual(len(rows), 3200)
        self.assertEqual(rows[0]["turnover_amount"], 2.0)
        self.assertEqual(rows[0]["turnover_rate"], 15.0)
        self.assertEqual(rows[0]["float_cap"], 320.0)
        self.assertEqual(rows[0]["volume_ratio"], 2.4)
        self.assertEqual(rows[0]["_field_sources"]["volume_ratio"], "tencent_repair")
        self.assertEqual(repair_counts["turnover_rate"], 3200)
        self.assertEqual(repair_counts["float_cap"], 3200)
        self.assertEqual(repair_counts["volume_ratio"], 295)
        self.assertEqual([a["source"] for a in attempts], ["ths_fuyao", "tencent_qt_ths_universe", "ths_tencent_merged"])
        self.assertGreaterEqual(attempts[-1]["top300_volume_ratio_coverage"], 0.90)
        self.assertTrue(attempts[-1]["quality_gate_passed"])

        with TemporaryDirectory() as directory:
            tmp = Path(directory)
            fake_signal = tmp / "quant_herd_signal.json"
            fake_state = tmp / "quant_herd_state.json"
            fake_lock = tmp / ".quant_herd.lock"
            fake_hs300 = tmp / "hs300.json"
            fake_memory = tmp / "stock_memory.json"
            fake_hs300.write_text("[]", encoding="utf-8")
            with (
                mock.patch.multiple(daily, DATA_DIR=tmp, SIGNAL_PATH=fake_signal, STATE_PATH=fake_state,
                                    LOCK_PATH=fake_lock, HS300_CACHE_PATH=fake_hs300, MEMORY_PATH=fake_memory),
                mock.patch.object(daily, "load_runtime_config", return_value={}),
                mock.patch.dict(os.environ, {"NO_NOTIFY": "1"}, clear=False),
                mock.patch.object(dt, "datetime", MarketClock),
                mock.patch.object(daily, "fetch_market_snapshot_with_fallback",
                                  return_value=(rows, "ths_tencent_merged", attempts, None, repair_counts)),
            ):
                result = daily.run_daily(snapshot_type="preview")
            self.assertFalse(result["data_quality"]["degraded_mode"])
            self.assertEqual(result["data_quality"]["accepted_source"], "ths_tencent_merged")

    def test_pt16_ths_failure_does_not_block_and_never_leaks_key(self):
        sentinel = "sk-fuyao-secret-sentinel-abc123"
        sina = market_rows(3200, ratio=0)
        tencent = market_rows(3200, ratio=2.0)
        with (
            mock.patch.dict(os.environ, {"HITHINK_FINANCE_API_KEY": sentinel}, clear=False),
            mock.patch.object(daily, "fetch_today_universe_ths", side_effect=RuntimeError(f"auth failed for {sentinel}")),
            mock.patch.object(daily, "fetch_today_universe_sina", return_value=sina),
            mock.patch.object(daily, "fetch_tencent_snapshot_from_universe", return_value=tencent),
            mock.patch.object(daily.httpx, "Client", side_effect=AssertionError("Eastmoney should not be called")),
            mock.patch.object(daily.log, "warning"),
        ):
            rows, source, attempts, _, _ = daily.fetch_market_snapshot_with_fallback()
        self.assertEqual(source, SOURCE)
        self.assertEqual(len(rows), 3200)
        self.assertEqual(attempts[0]["source"], "ths_fuyao")
        self.assertFalse(attempts[0]["ok"])
        for att in attempts:
            self.assertNotIn(sentinel, str(att.get("error", "")))

    def test_pt17_ths_standalone_rescues_when_tencent_and_sina_fail(self):
        ths_rows = [
            dict(stock(f"{i + 1:06d}", amount=2.0, cap=0.0, rate=0.0, ratio=0.0, stamp=1798167397000), _field_sources=daily._THS_FIELD_SOURCES.copy())
            for i in range(3200)
        ]
        with (
            mock.patch.dict(os.environ, {"HITHINK_FINANCE_API_KEY": "sk-fuyao-test-key"}, clear=False),
            mock.patch.object(daily, "fetch_today_universe_ths", return_value=ths_rows),
            mock.patch.object(daily, "fetch_tencent_snapshot_from_universe", side_effect=RuntimeError("tencent down")),
            mock.patch.object(daily, "fetch_today_universe_sina", side_effect=RuntimeError("sina down")),
            mock.patch.object(daily.httpx, "Client", side_effect=AssertionError("Eastmoney should not be called")),
            mock.patch.object(daily.log, "warning"),
        ):
            rows, source, attempts, _, _ = daily.fetch_market_snapshot_with_fallback()
        self.assertEqual(source, "ths_fuyao")
        self.assertEqual(len(rows), 3200)
        self.assertEqual([a["source"] for a in attempts], ["ths_fuyao", "tencent_qt_ths_universe", "sina_hqnode"])

    def test_pt18_ths_skipped_when_env_unset(self):
        sina = market_rows(3200, ratio=0)
        tencent = market_rows(3200, ratio=2.0)
        with (
            mock.patch.dict(os.environ, {"HITHINK_FINANCE_API_KEY": ""}, clear=False),
            mock.patch.object(daily, "fetch_today_universe_ths", side_effect=AssertionError("THS should not be called")),
            mock.patch.object(daily, "fetch_today_universe_sina", return_value=sina),
            mock.patch.object(daily, "fetch_tencent_snapshot_from_universe", return_value=tencent),
            mock.patch.object(daily.httpx, "Client", side_effect=AssertionError("Eastmoney should not be called")),
        ):
            _, source, attempts, _, _ = daily.fetch_market_snapshot_with_fallback()
        self.assertEqual(source, SOURCE)
        self.assertFalse(any(a["source"] == "ths_fuyao" for a in attempts))

    def test_pt13_repairs_preserve_zero_and_match_code_despite_names(self):
        base = dict(stock("000001", ratio=0, change=0, stamp=OLD_QUOTE), name="Shared")
        other = dict(stock("600001", ratio=0, change=0, stamp=None), name="Shared")
        repairs = [dict(other, volume_ratio=2.4, quote_time_raw=CURRENT_QUOTE),
                   dict(base, volume_ratio=1.6, quote_time_raw=CURRENT_QUOTE)]
        for rows in (repairs, list(reversed(repairs))):
            merged, counts, top_coverage = daily._merge_sina_with_tencent_repair([base, other], rows)
            self.assertEqual([row["volume_ratio"] for row in merged], [1.6, 2.4])
            self.assertEqual([row["quote_time_raw"] for row in merged], [OLD_QUOTE, CURRENT_QUOTE])
            self.assertEqual((counts["volume_ratio"], top_coverage), (2, 1.0))
        partial = {"000001": dict(base, change_pct=7, turnover_amount=999, volume_ratio=1.9)}
        repaired, counts = daily._repair_fallback_with_partial([base, other], partial)
        self.assertEqual((repaired[0]["change_pct"], repaired[0]["turnover_amount"], repaired[0]["volume_ratio"]),
                         (0, base["turnover_amount"], 1.9))
        self.assertEqual(repaired[1]["volume_ratio"], 0)
        self.assertEqual(repaired[0]["_field_sources"]["volume_ratio"], "eastmoney_partial_repair")
        self.assertEqual(counts["volume_ratio"], 1)

        def eastmoney_response(request):
            diff = [{"f12": "000001", "f14": "Shared", "f13": 0, "f2": 12, "f3": 0,
                     "f21": 400e8, "f6": 2e8}] if request.url.params["pn"] == "1" else []
            return httpx.Response(200, json={"data": {"diff": diff}})

        with REAL_CLIENT(transport=httpx.MockTransport(eastmoney_response)) as client:
            rows, _ = daily._fetch_eastmoney_from_url(client, daily.EASTMONEY_URL_PUSH2, "test", False)
        self.assertEqual((rows[0]["float_cap"], rows[0]["turnover_amount"], rows[0]["change_pct"]), (400, 2, 0))


class HerdFileProperties(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(mock.patch.object(MarketClock, "instant", CLOSE))
        self.enterContext(mock.patch.object(dt, "datetime", MarketClock))
        self.enterContext(mock.patch.object(loader.log, "warning"))
        paths = {
            "DATA_DIR": self.root, "LOCK_PATH": self.root / ".quant_herd.lock",
            "SIGNAL_PATH": self.root / "quant_herd_signal.json", "STATE_PATH": self.root / "quant_herd_state.json",
            "MEMORY_PATH": self.root / "stock_memory.json", "HS300_CACHE_PATH": self.root / "hs300_cache.json",
        }
        self.enterContext(mock.patch.multiple(daily, **paths))
        self.enterContext(mock.patch.object(daily, "load_runtime_config", return_value={}))
        self.enterContext(mock.patch.dict(os.environ, {"NO_NOTIFY": "1"}))

    def write_signal(self, **kwargs):
        payload = {
            "trading_day": DAY, "signal": "ENTRY", "schema_version": 3, "snapshot_type": "final",
            "holding": ["600001"], "prev_holding": ["600002"],
            "layer2_candidates": [{"code": "600001", "latest_price": 12, "breakdown": {"memory": {"days": [1]}}}],
        } | kwargs
        dump(daily.SIGNAL_PATH, payload)
        return payload

    def seed_state(self, **updates):
        state = {
            "last_updated": PREVIOUS_DAY, "holding": [], "prev_signal": "WAIT",
            "day_index": 7, "last_exit": {}, "recent_l2_history": [["600004"]],
            "core_memory": {},
        } | updates
        dump(daily.STATE_PATH, state)
        return state

    def archive_final(self, day, **updates):
        payload = {
            "schema_version": 3, "snapshot_type": "final", "signal": "ENTRY",
            "date": day, "trading_day": day, "snapshot_time": day + " 15:30:00",
            "quote_time": day + " 15:00:00", "freshness_status": "OK",
            "holding": ["600001"], "layer2_candidates": [{"code": "600001", "latest_price": 12, "score": 64}],
            "data_quality": {"quality_gate_passed": True},
        } | updates
        path = daily.DATA_DIR / "quant_herd" / "signals" / day / "latest.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        dump(path, payload)
        return path

    def assert_no_trade(self, payload):
        broker = mock.Mock()
        handler = MQSignalHandler({"HERD_MQ_AUTO_TRADE": True}, broker)
        handler.intended_positions["600002"] = {"target_weight": 0.1}
        handler.herd_signal_seen["seen-id"] = DAY
        positions = dict(handler.intended_positions)
        seen = dict(handler.herd_signal_seen)
        with mock.patch.object(handler, "_save_state") as save:
            self.assertEqual(handler.process_herd_signal(payload), [])
        self.assertEqual(handler.intended_positions, positions)
        self.assertEqual(handler.herd_signal_seen, seen)
        self.assertEqual(broker.mock_calls, [])
        save.assert_not_called()

    def test_pt14_schema_and_target_are_fail_closed(self):
        versions = (1, 2, 3, 0, 4, 999, True, 3.0, "3", None, [])
        for version in versions:
            with self.subTest(version=version):
                self.write_signal(schema_version=version, signal="sWiTcH", extra={"ignored": True})
                loaded = loader.load_herd_signal(path=daily.SIGNAL_PATH)
                expected = type(version) is int and 1 <= version <= 3
                self.assertEqual(loaded["active"], expected)
                self.assertEqual(loaded["signal"], "SWITCH" if expected else "WAIT")
                if not expected:
                    self.assertIn("unsupported_schema_version", loaded["meta"]["stale_reasons"])
        for edits, reason in (
            ({"snapshot_type": "PrEvIeW", "signal": "EXIT_ALL"}, "preview_snapshot_not_authoritative"),
            ({"signal": "GHOST"}, "invalid_signal"),
            ({"signal": ""}, "invalid_signal"),
            ({"signal": None}, "invalid_signal"),
            ({"_stale": False, "stale": True}, "source_stale_flag"),
            ({"_stale": True, "stale": False}, "source_stale_flag"),
            ({"data_quality": {"quality_gate_passed": False}}, "quality_gate_failed"),
            ({"data_quality": {"quality_gate_passed": "false"}}, "quality_gate_failed"),
            ({"data_quality": "invalid"}, "quality_gate_failed"),
            ({"freshness_status": "STALE"}, "stale_quote_time"),
            ({"freshness_status": "stale"}, "stale_quote_time"),
            ({"holding": "600001"}, "missing_valid_holding"),
            ({"holding": ["junk", "", "６００００１", "1234567"]}, "missing_valid_holding"),
            ({"layer2_candidates": ""}, "missing_or_invalid_target_candidate"),
            ({"layer2_candidates": [{"code": "600001", "score": 91}]}, "missing_or_invalid_target_candidate"),
            ({"layer2_candidates": [{"code": "600002", "latest_price": 1}]}, "missing_or_invalid_target_candidate"),
            ({"layer2_candidates": [{"code": "600001", "latest_price": 12, "score": math.inf}]}, "invalid_target_score"),
            ({"layer2_candidates": [
                {"code": "600001", "latest_price": 12}, {"code": "600001", "latest_price": 12.0001}
            ]}, "conflicting_duplicate_candidate"),
        ):
            with self.subTest(edits=edits):
                raw = self.write_signal(**edits)
                normalized = loader.load_herd_signal(path=daily.SIGNAL_PATH)
                self.assertFalse(loader.is_herd_active(normalized))
                self.assertEqual(normalized["signal"], "WAIT")
                self.assertIn(reason, normalized["meta"]["stale_reasons"])
                self.assertEqual(normalized["meta"]["signal_raw"], str(raw["signal"]).upper())
                self.assert_no_trade(normalized)
                dump(daily.SIGNAL_PATH, normalized)
                reread = loader.load_herd_signal(path=daily.SIGNAL_PATH)
                self.assertEqual((reread["active"], reread["signal"]), (False, "WAIT"))
        for price in (0, -1, None, True, math.nan, math.inf, "-inf"):
            with self.subTest(price=price):
                self.write_signal(layer2_candidates=[{"code": "600001", "latest_price": price}])
                self.assertEqual(loader.load_herd_signal(path=daily.SIGNAL_PATH)["signal"], "WAIT")

        self.write_signal(holding=["bad", "000001"], layer2_candidates=[
            {"code": "000001", "latest_price": None}, {"code": "000001", "latest_price": 12},
            {"code": "000001", "latest_price": 12},
        ])
        normalized = loader.load_herd_signal(path=daily.SIGNAL_PATH)
        self.assertEqual((normalized["active"], normalized["holding"]), (True, ["000001"]))
        self.assertEqual(len(normalized["layer2_candidates"]), 1)
        self.assertEqual(normalized["layer2_candidates"][0]["latest_price"], 12)

    def test_duplicate_snapshot_type_cannot_replace_preview_provenance(self):
        raw = json.dumps(self.write_signal(), ensure_ascii=False)
        canonical = '"snapshot_type": "final"'
        for duplicate in (
            '"snapshot_type": "preview", "snapshot_type": "final"',
            '"snapshot_type": "final", "snapshot_type": "preview"',
        ):
            with self.subTest(duplicate=duplicate):
                daily.SIGNAL_PATH.write_text(raw.replace(canonical, duplicate), encoding="utf-8")
                signal = loader.load_herd_signal(path=daily.SIGNAL_PATH)
                self.assertEqual((signal["signal"], signal["active"]), ("WAIT", False))
                self.assert_no_trade(signal)
        daily.SIGNAL_PATH.write_text(raw, encoding="utf-8")
        self.assertEqual(loader.load_herd_signal(path=daily.SIGNAL_PATH)["signal"], "ENTRY")

    def test_pt14_legacy_invalid_files_ages_and_market_calendar(self):
        self.assertIn("missing_signal_file", loader.load_herd_signal(path=daily.SIGNAL_PATH)["meta"]["stale_reasons"])
        for invalid in ("{", "[]", json.dumps({"signal": "ENTRY"})):
            daily.SIGNAL_PATH.write_text(invalid, encoding="utf-8")
            self.assertFalse(loader.load_herd_signal(path=daily.SIGNAL_PATH)["active"])
        dump(daily.SIGNAL_PATH, {"date": DAY, "signal": "ENTRY", "holding": ["600001"]})
        self.assertTrue(loader.load_herd_signal(path=daily.SIGNAL_PATH)["active"])
        for anchor, age, reason in (
            (DAY, 0, None), (PREVIOUS_DAY, 1, None), ("2026-12-11", 2, "exceed_max_staleness:2>1"),
            ("2026-12-16", None, "future_trading_day"), ("2024-12-31", None, "unsupported_calendar_year"),
            ("2026-12-13", 2, "non_trading_day"), ("2026-02-30", None, "missing_or_invalid_trading_day"),
        ):
            with self.subTest(anchor=anchor):
                self.write_signal(trading_day=anchor)
                data = loader.load_herd_signal(path=daily.SIGNAL_PATH)
                self.assertEqual(data["meta"]["trading_days_old"], age)
                self.assertEqual(data["active"], reason is None)
                if reason:
                    self.assertIn(reason, data["meta"]["stale_reasons"])
        for instant, anchor in ((dt.datetime(2026, 10, 8, 1, tzinfo=MARKET_TZ), "2026-09-30"),
                                (dt.datetime(2026, 2, 24, 1, tzinfo=MARKET_TZ), "2026-02-13")):
            self.write_signal(trading_day=anchor)
            with mock.patch.object(MarketClock, "instant", instant.astimezone(dt.timezone.utc)):
                result = loader.load_herd_signal(path=daily.SIGNAL_PATH)
            self.assertTrue(result["active"])
            self.assertEqual(result["meta"]["trading_days_old"], 1)
        with mock.patch.object(MarketClock, "instant", dt.datetime(2027, 1, 4, 9, tzinfo=MARKET_TZ)):
            self.write_signal(trading_day="2027-01-04")
            self.assertIn("unsupported_calendar_year", loader.load_herd_signal(path=daily.SIGNAL_PATH)["meta"]["stale_reasons"])

    def test_inv24_calendar_index_matches_daywise_oracle(self):
        rng = random.Random(SEED)
        first = dt.date(2025, 1, 1)
        for _ in range(75):
            start, end = sorted(first + dt.timedelta(days=rng.randrange(730)) for _ in range(2))
            expected = sum(is_cn_trading_day(start + dt.timedelta(days=offset))
                           for offset in range(1, (end - start).days + 1))
            self.assertEqual(loader.cn_trading_days_between(start, end), expected)
            if start < end:
                self.assertIsNone(loader.cn_trading_days_between(end, start))
        self.assertIsNone(loader.cn_trading_days_between(first, dt.date(2027, 1, 1)))

    def test_loader_cache_isolated_and_invalidated_by_path_file_age_and_clock(self):
        self.write_signal(trading_day=PREVIOUS_DAY, data_quality={"quality_gate_passed": True, "details": [{"ok": True}]})
        path = daily.SIGNAL_PATH
        with mock.patch.object(loader.json, "load", wraps=loader.json.load) as read:
            first = loader.load_herd_signal(path=path)
            first["holding"].append("bad")
            first["meta"]["stale_reasons"].append("bad")
            first["data_quality"]["details"][0]["ok"] = False
            first["layer2_candidates"][0]["breakdown"]["memory"]["days"].append(99)
            second = loader.load_herd_signal(path=str(path))
            self.assertEqual(second["holding"], ["600001"])
            self.assertEqual(second["meta"]["stale_reasons"], [])
            self.assertTrue(second["data_quality"]["details"][0]["ok"])
            self.assertEqual(second["layer2_candidates"][0]["breakdown"]["memory"]["days"], [1])
            self.assertEqual(read.call_count, 1)
            self.assertFalse(loader.load_herd_signal(0, path)["active"])
            with mock.patch.object(MarketClock, "instant", CLOSE + dt.timedelta(days=1)):
                self.assertFalse(loader.load_herd_signal(path=path)["active"])
            self.assertEqual(read.call_count, 3)

            stat = path.stat()
            replacement = path.with_name("replacement.json")
            replacement.write_text(path.read_text().replace("ENTRY", "WAIT "), encoding="utf-8")
            os.utime(replacement, ns=(stat.st_atime_ns, stat.st_mtime_ns))
            replacement.replace(path)
            self.assertEqual(loader.load_herd_signal(path=path)["signal"], "WAIT")
            self.assertEqual(read.call_count, 4)
            alias = path.with_name("alias.json")
            alias.symlink_to(path)
            self.assertEqual(loader.load_herd_signal(path=alias)["meta"]["path"], str(alias))
            self.assertEqual(read.call_count, 4)
            path.unlink()
            self.assertFalse(loader.load_herd_signal(path=alias)["meta"]["exists"])
            self.write_signal()
            self.assertEqual(loader.load_herd_signal(path=alias)["signal"], "ENTRY")
            self.assertEqual(read.call_count, 5)

    def test_pt03_and_inv23_chaos_warning_requires_distinct_valid_finals(self):
        held = "600001"
        before = self.seed_state(holding=[held], prev_signal="HOLD")
        chaos_rows = [stock(f"{600001 + i:06d}", amount=130 - i) for i in range(12)]
        with mock.patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=snapshot(market_rows() + chaos_rows)):
            first = daily.run_daily()
            self.assertEqual(first["signal"], "EXIT_WARNING")
            self.assertEqual(first["_state"]["_pre_day_state"], before)
            for profile, force in (("preview", False), ("final", True), ("preview", True), ("final", True)):
                with self.subTest(profile=profile, force=force):
                    replay = daily.run_daily(profile, force)
                    self.assertEqual(replay["_state"], first["_state"])
                    self.assertEqual(replay["signal"], "EXIT_WARNING" if profile == "final" else "WAIT")
            next_time = CLOSE + dt.timedelta(days=1)
            for row in chaos_rows:
                row["quote_time_raw"] = "20261216150000"
        with (
            mock.patch.object(MarketClock, "instant", next_time),
            mock.patch.object(daily, "fetch_market_snapshot_with_fallback",
                              return_value=snapshot(market_rows(stamp="20261216150000") + chaos_rows)),
        ):
            second = daily.run_daily()
        self.assertEqual(second["signal"], "EXIT_ALL")
        self.assertEqual((second["prev_holding"], second["holding"]), ([held], []))
        self.assertEqual(second["_state"]["last_exit"], {held: 9})
        self.assertEqual((second["_state"]["day_index"], len(second["_state"]["recent_l2_history"])), (9, 3))
        for count in (2, 3, 12):
            rows = [dict(row, score=80) for row in chaos_rows[:count]]
            uni = daily.apply_uniqueness(rows)
            for holding in ([], [held]):
                decision, _ = daily.determine_signal(uni, rows, holding, "HOLD", {}, 8)
                expected = ("EXIT_WARNING" if holding else "WAIT") if count >= 3 else ("HOLD" if holding else "ENTRY")
                self.assertEqual(decision, expected)

    def test_pt04_preview_then_final_cache_and_atomic_failure_replay(self):
        self.seed_state()
        data = snapshot([stock()])
        write = daily._atomic_write_json
        with mock.patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=data) as fetch:
            preview = daily.run_daily("preview", force=True)
            self.assertFalse(daily.SIGNAL_PATH.exists())
            self.assertEqual(json.loads(daily.STATE_PATH.read_text())["last_updated"], PREVIOUS_DAY)
            self.assert_no_trade(preview)
            archived = Path(preview["archive_path"])
            normalized = loader.load_herd_signal(path=archived)
            self.assert_no_trade(normalized)
            self.assertIn("preview_snapshot_not_authoritative", normalized["meta"]["stale_reasons"])
            self.assertIn("建仓 (ENTRY)", Path(preview["report_path"]).read_text())
            self.assertIn("不是收盘确认", Path(preview["report_path"]).read_text())
            good = daily.run_daily("final")
            saved_signal = daily.SIGNAL_PATH.read_bytes()
            saved_state = daily.STATE_PATH.read_bytes()
            self.assertEqual(daily.run_daily("preview")["_state"], good["_state"])
            self.assertEqual(daily.SIGNAL_PATH.read_bytes(), saved_signal)
            self.assertEqual(daily.STATE_PATH.read_bytes(), saved_state)
            self.assertEqual(daily.run_daily()["signal_id"], good["signal_id"])
            self.assertEqual(fetch.call_count, 3)

            for failing_path in (daily.SIGNAL_PATH, daily.STATE_PATH):
                def write_or_fail(path, payload):
                    if path == failing_path:
                        raise OSError("offline write failure")
                    return write(path, payload)

                with self.subTest(path=failing_path.name), mock.patch.object(daily, "_atomic_write_json", side_effect=write_or_fail):
                    with self.assertRaisesRegex(OSError, "offline write failure"):
                        daily.run_daily(force=True)
                if failing_path == daily.SIGNAL_PATH:
                    self.assertEqual(daily.SIGNAL_PATH.read_bytes(), saved_signal)
                recover = daily.run_daily()
                self.assertEqual(recover["_state"], good["_state"])
                self.assertEqual(json.loads(daily.STATE_PATH.read_text()), recover["_state"])
                self.assertEqual(json.loads(daily.SIGNAL_PATH.read_text())["_state"], recover["_state"])
            self.assertEqual(fetch.call_count, 5)

    def test_pt15_all_source_failure_and_stale_same_day_cache_retry(self):
        for previous_signal in ("ENTRY", "SWITCH", None):
            with self.subTest(previous_signal=previous_signal):
                daily.SIGNAL_PATH.unlink(missing_ok=True)
                daily.STATE_PATH.unlink(missing_ok=True)
                for path in (daily.DATA_DIR / "quant_herd" / "signals" / DAY).glob("*.json"):
                    path.unlink()
                prior = {"last_updated": ""}
                if previous_signal:
                    prior = self.seed_state(holding=["600002"], prev_signal=previous_signal)
                    self.write_signal(trading_day=PREVIOUS_DAY, signal=previous_signal, holding=["600002"], _state=prior)
                with mock.patch.object(daily, "fetch_market_snapshot_with_fallback",
                                       side_effect=[snapshot([]), snapshot([stock()])]) as fetch:
                    stale = daily.run_daily()
                    self.assertEqual(stale["signal"], "WAIT")
                    self.assertTrue(stale["_stale"])
                    self.assertEqual(stale["_state"], prior)
                    self.assertEqual(stale["_source_attempts"][0]["error"], "offline feed failure")
                    if previous_signal:
                        self.assertEqual(stale["prev_signal_before_stale"], previous_signal)
                    self.assert_no_trade(json.loads(daily.SIGNAL_PATH.read_text()))
                    self.assertFalse(daily.run_daily()["_stale"])
                    self.assertEqual(fetch.call_count, 2)
        previous = json.loads(daily.SIGNAL_PATH.read_text())
        for edits in (
            {"_stale": True}, {"stale": True}, {"data_quality": {"quality_gate_passed": False}},
            {"trading_day": PREVIOUS_DAY}, {"snapshot_type": "preview"},
        ):
            with self.subTest(edits=edits):
                dump(daily.SIGNAL_PATH, previous | edits)
                with mock.patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=snapshot([stock()])) as fetch:
                    self.assertFalse(daily.run_daily()["_stale"])
                fetch.assert_called_once()

    def test_legacy_dual_failure_and_legacy_same_day_warning_recover_without_advancing_twice(self):
        prior = self.seed_state(holding=["600001"], prev_signal="HOLD")
        self.write_signal(trading_day=PREVIOUS_DAY, _stale=True, _stale_reason="dual_source_failed",
                          _state=dict(prior, last_updated=DAY))
        self.assertEqual(daily.load_state_from_snapshot(), prior)
        rows = market_rows() + [stock(f"{600001 + i:06d}", amount=120 - i) for i in range(3)]
        with mock.patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=snapshot(rows)):
            first = daily.run_daily()
            self.assertEqual(first["signal"], "EXIT_WARNING")
            legacy = dict(first, _state={key: val for key, val in first["_state"].items() if key != "_pre_day_state"})
            dump(daily.SIGNAL_PATH, legacy)
            for _ in range(2):
                replay = daily.run_daily(force=True)
                self.assertEqual(replay["signal"], "EXIT_WARNING")
                self.assertEqual(replay["_state"]["day_index"], 8)
                self.assertEqual(len(replay["_state"]["recent_l2_history"]), 2)

    def test_inv25_stock_timestamp_and_batch_coverage_gate(self):
        feed = market_rows()
        lead = stock()
        for count, expected in ((2399, "STALE"), (2400, "OK"), (2401, "OK")):
            rows = [dict(row, quote_time_raw=CURRENT_QUOTE if i < count else OLD_QUOTE) for i, row in enumerate(feed)]
            fresh = daily.build_freshness_metadata(SOURCE, rows, CLOSE)
            self.assertEqual((fresh["freshness_status"], fresh["quote_time_same_day_rows"]), (expected, count))
            self.assertEqual(fresh["quote_time_valid_rows"], len(rows))
        prior = self.seed_state()
        rows = [dict(row, quote_time_raw=OLD_QUOTE) for row in feed[1:]] + [feed[0]]
        for quote, other_rows in ((OLD_QUOTE, rows), (OLD_QUOTE, feed), (None, feed),
                                  ("20261215153031", feed), ("20261215143800", feed)):
            with self.subTest(quote=quote, background_is_stale=other_rows is rows):
                with mock.patch.object(daily, "fetch_market_snapshot_with_fallback",
                                       return_value=snapshot([dict(lead, quote_time_raw=quote)] + other_rows)):
                    stale = daily.run_daily()
                self.assertEqual((stale["signal"], stale["_stale_reason"]), ("WAIT", "stale_quote_time"))
                self.assertEqual(stale["freshness_status"], "STALE")
                self.assertEqual(stale["_state"], prior)
                self.assert_no_trade(stale)
        with mock.patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=snapshot([lead] + feed)):
            final = daily.run_daily()
        self.assertEqual((final["signal"], final["freshness_status"]), ("ENTRY", "OK"))

    def test_inv24_market_midnight_for_failure_archives_and_loader(self):
        instant = dt.datetime(2026, 12, 14, 16, 30, tzinfo=dt.timezone.utc)
        self.assertEqual(instant.astimezone(MARKET_TZ).date().isoformat(), DAY)
        with (
            mock.patch.object(MarketClock, "instant", instant),
            mock.patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=snapshot([])),
        ):
            self.write_signal(trading_day="2026-12-11")
            self.assertEqual(loader.load_herd_signal(path=daily.SIGNAL_PATH)["meta"]["trading_days_old"], 2)
            daily.SIGNAL_PATH.unlink()
            stale = daily.run_daily()
        self.assertEqual(stale["date"], DAY)
        self.assertEqual(stale["generated_at"], DAY + " 00:30:00")
        self.assertEqual(Path(stale["archive_path"]).parent.name, DAY)

    def test_preopen_recovers_the_previous_final_without_mutating_strategy_state(self):
        with mock.patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=snapshot([stock()])):
            final = daily.run_daily()
        final_archive = Path(final["archive_path"])
        final_bytes = final_archive.read_bytes()
        state_bytes = daily.STATE_PATH.read_bytes()

        # A later stale run replaced the dated latest pointer. The immutable final still exists.
        stale = dict(final, signal="WAIT", _stale=True, freshness_status="STALE")
        dump(Path(final["latest_json_path"]), stale)
        dump(daily.SIGNAL_PATH, stale)
        next_morning = CLOSE.replace(hour=7) + dt.timedelta(days=1)
        with (
            mock.patch.object(MarketClock, "instant", next_morning),
            mock.patch.object(daily, "fetch_market_snapshot_with_fallback") as fetch,
            mock.patch.object(daily, "send_tg_document") as telegram,
            mock.patch.object(daily, "send_feishu_document") as feishu,
        ):
            result = daily.run_daily()
            fetch.assert_not_called()
            telegram.assert_not_called()
            feishu.assert_not_called()
        self.assertEqual((result["trading_day"], result["prev_signal_before_stale"]), (DAY, "ENTRY"))
        self.assertEqual((result["signal"], result["freshness_status"]), ("WAIT", "STALE"))
        self.assertEqual(result["_stale_reason"], "previous_trading_day_signal")
        self.assertEqual(result["quote_time"], final["quote_time"])
        self.assertEqual(result["layer2_candidates"], final["layer2_candidates"])
        self.assertEqual(daily.STATE_PATH.read_bytes(), state_bytes)
        self.assertEqual(final_archive.read_bytes(), final_bytes)
        self.assertEqual(Path(result["latest_json_path"]).parent.name, next_morning.date().isoformat())
        self.assertIn("归档信号: 建仓 (ENTRY)", Path(result["latest_report_path"]).read_text())
        self.assert_no_trade(json.loads(daily.SIGNAL_PATH.read_text()))

    def test_weekend_holiday_and_lunch_use_the_most_recent_completed_trading_day(self):
        cases = (
            (dt.datetime(2026, 12, 19, 10, tzinfo=MARKET_TZ), "2026-12-18"),
            (dt.datetime(2026, 10, 6, 15, 30, tzinfo=MARKET_TZ), "2026-09-30"),
            (dt.datetime(2026, 12, 16, 12, tzinfo=MARKET_TZ), DAY),
        )
        for instant, day in cases:
            path = self.archive_final(day)
            before = path.read_bytes()
            with (
                self.subTest(instant=instant),
                mock.patch.object(MarketClock, "instant", instant),
                mock.patch.object(daily, "fetch_market_snapshot_with_fallback") as fetch,
            ):
                result = daily.run_daily()
                self.assertEqual(result["trading_day"], day)
                self.assertEqual(result["layer2_candidates"][0]["score"], 64)
                self.assertEqual(result["_stale_reason"], "previous_trading_day_signal")
                self.assertEqual(path.read_bytes(), before)
                fetch.assert_not_called()

    def test_preopen_missing_or_invalid_latest_day_fails_closed(self):
        older = self.archive_final(PREVIOUS_DAY)
        dump(daily.SIGNAL_PATH, json.loads(older.read_text()))
        state = self.seed_state(holding=["600002"])
        for invalid in (
            None, {"_stale": True}, {"snapshot_type": "preview"},
            {"data_quality": {"quality_gate_passed": False}}, {"trading_day": PREVIOUS_DAY},
            {"quote_time": PREVIOUS_DAY + " 15:00:00"},
            {"layer2_candidates": [{"code": "600001", "latest_price": True, "score": 64}]},
            {"layer2_candidates": []},
        ):
            if invalid is not None:
                self.archive_final(DAY, **invalid)
            with (
                self.subTest(invalid=invalid),
                mock.patch.object(MarketClock, "instant", CLOSE.replace(hour=7) + dt.timedelta(days=1)),
                mock.patch.object(daily, "fetch_market_snapshot_with_fallback") as fetch,
            ):
                result = daily.run_daily()
                self.assertEqual((result["trading_day"], result["expected_trading_day"]), (None, DAY))
                self.assertEqual((result["signal"], result["freshness_status"]), ("WAIT", "STALE"))
                self.assertEqual(result["_stale_reason"], "missing_latest_trading_day_signal")
                self.assertEqual((result["layer2_candidates"], result["holding"]), ([], []))
                self.assertEqual(json.loads(daily.STATE_PATH.read_text()), state)
                normalized = loader.load_herd_signal(path=daily.SIGNAL_PATH)
                self.assertEqual(normalized["trading_day"], "")
                self.assertEqual(normalized["_stale_reason"], result["_stale_reason"])
                fetch.assert_not_called()

    def test_after_close_recovers_dated_archive_without_replacing_it(self):
        archive = self.archive_final(DAY)
        original = archive.read_bytes()
        for instant, fetch_count in ((CLOSE, 1), (CLOSE.replace(hour=20), 0)):
            with (
                self.subTest(instant=instant),
                mock.patch.object(MarketClock, "instant", instant),
                mock.patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=snapshot([])) as fetch,
            ):
                result = daily.run_daily()
                self.assertEqual(fetch.call_count, fetch_count)
                self.assertEqual(result["trading_day"], DAY)
                self.assertEqual(result["_stale_reason"], "closing_signal_reused")
                self.assertEqual(archive.read_bytes(), original)

    def test_unknown_calendar_year_cannot_infer_a_reference_session(self):
        with (
            mock.patch.object(MarketClock, "instant", dt.datetime(2027, 1, 4, 7, tzinfo=MARKET_TZ)),
            mock.patch.object(daily, "fetch_market_snapshot_with_fallback") as fetch,
        ):
            result = daily.run_daily()
            fetch.assert_not_called()
        self.assertIsNone(result["expected_trading_day"])
        self.assertEqual(result["_stale_reason"], "unsupported_calendar_year")
        self.assertEqual(result["layer2_candidates"], [])

    def test_live_session_uses_current_market_snapshot(self):
        self.archive_final(PREVIOUS_DAY)
        live = CLOSE.replace(hour=10, minute=0)
        with (
            mock.patch.object(MarketClock, "instant", live),
            mock.patch.object(daily, "fetch_market_snapshot_with_fallback",
                              return_value=snapshot([stock(stamp="20261215100000")])) as fetch,
        ):
            result = daily.run_daily()
            fetch.assert_called_once()
        self.assertEqual((result["trading_day"], result["signal"], result["freshness_status"]), (DAY, "ENTRY", "OK"))

    def test_inv14_layer2_watchlist_boundaries_and_hs300_cache(self):
        codes = [f"{600010 + i:06d}" for i in range(26)]
        watch = [stock(code, amount=51.01 + i * 0.01) for i, code in enumerate(codes)]
        under = stock("600099", amount=50.99)
        weak = stock("600098", amount=51, rate=0, cap=0, ratio=0, change=0)
        memory = {row["code"]: {"code": row["code"], "last_seen_day_index": 7, "last_seen_close": 11}
                  for row in [*watch, under, weak]}
        self.seed_state(core_memory=memory)
        dump(daily.HS300_CACHE_PATH, ["600002"])
        excluded = stock("600002", amount=155)
        invalid = [stock("600003", price=0), stock("600004", price=math.inf), stock("600005", amount=math.nan)]
        rows = market_rows() + [stock(), excluded, *watch, under, weak, *invalid]
        with (
            mock.patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=snapshot(rows)),
            mock.patch.object(daily, "_bootstrap_core_memory_from_signals") as bootstrap,
        ):
            output = daily.run_daily()
            random.Random(SEED).shuffle(rows)
            rerun = daily.run_daily(force=True)
        bootstrap.assert_not_called()
        for obj in (output, rerun):
            layer2 = obj["layer2_candidates"]
            watchlist = obj["core_watchlist"]
            self.assertEqual([row["code"] for row in layer2], ["600001"])
            self.assertEqual((obj["signal"], obj["holding"]), ("ENTRY", ["600001"]))
            self.assertTrue(all(row["score"] >= 50 for row in layer2))
            self.assertEqual(len(watchlist), 20)
            self.assertTrue(all(row["amount_ratio"] >= 0.85 and row["score"] >= 40 and row["code"] in codes
                                for row in watchlist))
        first = daily.load_hs300_codes()
        self.assertIs(first, daily.load_hs300_codes())
        dump(daily.HS300_CACHE_PATH, ["600004", "600005"])
        self.assertEqual(daily.load_hs300_codes(), frozenset({"600004", "600005"}))
        daily.HS300_CACHE_PATH.unlink()
        self.assertEqual(daily.load_hs300_codes(), frozenset())

    def test_pt16_archive_paths_and_final_status_for_same_second_and_id(self):
        cfg = {}
        statuses = [
            {"ok": True, "reason": "sent_document"},
            {"ok": False, "reason": "fixture_failure"},
            {"ok": True, "skipped": True, "reason": "env_no_notify"},
        ]
        with (
            mock.patch.object(daily, "send_tg_document", side_effect=statuses) as send,
            mock.patch.object(daily, "send_feishu_document", side_effect=RuntimeError("offline Feishu failure")),
        ):
            paths = set()
            for status, text in zip(statuses, ("成功", "失败（fixture_failure）", "未发送（NO_NOTIFY）")):
                candidates = [dict(stock(), name=f"A|B\x00{i}", repeat_adjustment=i, core_memory={"days": 2})
                              for i in range(1, 5)]
                report = daily._finalize_signal_outputs({
                    "date": DAY, "signal_id": "same/id", "signal": "WAIT", "layer2_candidates": candidates,
                    "core_watchlist": candidates, "_state": {"last_updated": DAY},
                }, cfg)
                archive = Path(report["archive_path"])
                rendered = Path(report["report_path"]).read_text()
                paths.update([archive, Path(report["report_path"])])
                self.assertEqual(json.loads(archive.read_text())["notify_status"], status)
                self.assertEqual(json.loads(Path(report["latest_json_path"]).read_text())["signal_id"], "same/id")
                self.assertEqual(Path(report["latest_report_path"]).read_text(), rendered)
                self.assertIn(f"Telegram发送状态: {text}", rendered)
                self.assertIn("A\\|B", rendered)
                self.assertNotIn("\x00", rendered)
                self.assertNotIn("Feishu", rendered)
                caption = daily._build_telegram_caption(report)
                for prefix in ("Adj: ", "Watch: "):
                    line = next(line for line in caption.splitlines() if line.startswith(prefix))
                    self.assertEqual(line.count(", "), 1)
            self.assertEqual(len(paths), 6)
            self.assertEqual(send.call_count, 3)


class HerdDeliveryAndOperationsProperties(unittest.TestCase):
    def test_pt07_pnl_prices_retry_budgets_and_stop_conditions(self):
        for invalid in ("6abcde", "920001", "600001\n"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                pnl._infer_secid(invalid)
        self.assertEqual([pnl._infer_secid(code) for code in ("600001", "000001", "300001")],
                         ["1.600001", "0.000001", "0.300001"])
        self.assertEqual(pnl._sanitize("a\x00\n\x7fb"), "ab")
        self.assertIsNone(pnl._parse_date("2026-02-30"))
        self.assertIsNone(pnl._parse_date("2026-12-11\n"))
        self.assertEqual(pnl._parse_retry_after("-2", 4), 0)
        self.assertEqual(pnl._parse_retry_after("200", 4), 60)
        self.assertEqual(pnl._parse_retry_after("malformed", 4), 4)
        cases = (
            ((400, 200), [], "HTTP 400"), ((429, 429, 429), [60, 60], "Rate limit exhausted"),
            ((503, 503, 503), [1, 2], "HTTP 503"), ((429, 503, 200), [60, 2], None),
        )
        for statuses, backoff, error in cases:
            requests = []
            codes = iter(statuses)

            def respond(request):
                requests.append(request.url)
                return httpx.Response(next(codes), headers={"Retry-After": "999"}, json={
                    "rc": 0, "data": {"klines": ["2026-12-11,3,12.5", "2026-12-12,3,NaN", "2026-12-13,3,inf",
                                                "2026-12-14,3,-3", "2026-12-15,3,0", "2026-02-30,3,99"]},
                })

            with (
                self.subTest(statuses=statuses),
                REAL_CLIENT(transport=httpx.MockTransport(respond)) as client,
                mock.patch.object(pnl, "time", SimpleNamespace(sleep=mock.Mock())) as virtual_time,
            ):
                if error:
                    with self.assertRaisesRegex(RuntimeError, error):
                        pnl.fetch_close(client, "600001", "2026-12-11", DAY)
                else:
                    self.assertEqual(pnl.fetch_close(client, "600001", "2026-12-11", DAY), {"2026-12-11": 12.5})
                self.assertEqual(virtual_time.sleep.call_args_list, [mock.call(seconds) for seconds in backoff])
                self.assertEqual(len(requests), len(backoff) + 1)
                self.assertEqual(requests[0].params["fqt"], "1")
        with REAL_CLIENT(transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"data": {"klines": None}}),
        )) as client:
            self.assertEqual(pnl.fetch_close(client, "600001", "2026-12-11", DAY), {})

    def test_pt07_bounded_directional_shifts_and_incomplete_denominator(self):
        target = dt.date(2026, 12, 12)
        for gap in (0, 1, 2, 3):
            with self.subTest(gap=gap):
                after = (target + dt.timedelta(days=gap)).isoformat()
                before = (target - dt.timedelta(days=gap)).isoformat()
                self.assertEqual(pnl._nearest_on_or_after({after: 10}, target.isoformat()),
                                 (10, after) if gap <= 2 else (None, None))
                self.assertEqual(pnl._nearest_on_or_before({before: 10}, target.isoformat()),
                                 (10, before) if gap <= 2 else (None, None))
        trades = [
            {"stock": "600001", "entry_date": "2026-12-11", "exit_date": DAY},
            {"stock": "600002", "entry_date": "2026-12-13", "exit_date": "2026-12-13"},
            {"stock": "600003", "entry_date": "2026-02-30", "exit_date": DAY},
        ]
        data = [{"2026-12-12": 10, PREVIOUS_DAY: 11}, {"2026-12-12": 10, PREVIOUS_DAY: 11}]
        with TemporaryDirectory() as folder:
            summary = Path(folder) / "summary.json"
            dump(summary, {"trades": trades})
            stdout = io.StringIO()
            with (
                mock.patch.object(pnl, "SUMMARY_PATH", summary),
                mock.patch.object(pnl.httpx, "Client"),
                mock.patch.object(pnl, "fetch_close", side_effect=data) as fetch,
                mock.patch.object(pnl, "time", SimpleNamespace(sleep=lambda _: None)),
                redirect_stdout(stdout),
            ):
                pnl.main()
        report = stdout.getvalue()
        self.assertIn("[entry shifted to 2026-12-12] [exit shifted to 2026-12-14]", report)
        self.assertIn("actual dates inverted after shift", report)
        self.assertIn("invalid date", report)
        self.assertIn("Valid trades:  1 / 3", report)
        self.assertIn("Theoretical only", report)
        self.assertEqual(fetch.call_count, 2)

    def test_pt17_feishu_skips_and_tries_each_failure_path_once(self):
        cfg = {"FEISHU_APP_ID": "test-app", "FEISHU_APP_SECRET": "test-secret", "HERD_FEISHU_RECEIVE_ID": "test-chat"}
        success = [
            {"code": 0, "tenant_access_token": "offline-token"},
            {"code": 0, "data": {"file_key": "offline-file"}},
            {"code": 0, "data": {"message_id": "offline-message"}},
        ]
        with (
            TemporaryDirectory() as folder,
            mock.patch.dict(os.environ, {"NO_NOTIFY": "0", "HERD_NO_NOTIFY": "0"}),
            mock.patch.object(daily.httpx, "Client") as client_factory,
        ):
            report = Path(folder) / "report.md"
            report.write_text("# Test report\n", encoding="utf-8")
            for changes, reason in (
                ({"HERD_FEISHU_AUTO_PUSH": "false"}, "auto_push_disabled"),
                ({"FEISHU_APP_SECRET": ""}, "missing_app_credentials"),
                ({"HERD_FEISHU_RECEIVE_ID": ""}, "missing_receive_id"),
                ({"HERD_FEISHU_RECEIVE_ID_TYPE": "bad"}, "invalid_receive_id_type"),
            ):
                status = daily.send_feishu_document({}, cfg | changes, report)
                self.assertEqual((status["reason"], status["attempts"]), (reason, 0))
            client_factory.assert_not_called()

            for index, reason in ((0, "tenant_token_api_not_ok"), (1, "file_upload_api_not_ok"),
                                  (2, "message_send_api_not_ok"), (3, None)):
                responses = list(success)
                if reason:
                    responses[index] = {"code": 123}
                client = client_factory.return_value.__enter__.return_value
                client.reset_mock()
                client.post.side_effect = [httpx.Response(200, json=body) for body in responses]
                with self.subTest(failure_stage=index):
                    status = daily.send_feishu_document({}, cfg, report)
                    self.assertEqual(status["attempts"], 1)
                    self.assertEqual(status["skipped"], bool(reason))
                    self.assertEqual(status.get("last_reason"), reason)
                    self.assertEqual(client.post.call_count, min(index + 1, 3))
            client.reset_mock()
            client.post.side_effect = httpx.ReadTimeout("offline Feishu")
            status = daily.send_feishu_document({}, cfg, report)
            self.assertEqual((status["reason"], status["attempts"]), ("best_effort_failed", 1))
            client.post.assert_called_once()

    @unittest.skipUnless(shutil.which("timeout") or shutil.which("gtimeout"), "GNU timeout unavailable")
    def test_wrapper_forwards_arguments_and_delegates_to_runner_lock(self):
        with TemporaryDirectory(prefix="herd runner ") as folder:
            base = Path(folder).resolve()
            (base / "task_runner.py").write_text(
                "import json, os, sys\nprint(json.dumps([os.getcwd(), *sys.argv[1:]]))\n", encoding="utf-8",
            )
            argv = ["--snapshot-type", "preview", "--force", "--extra", "space separated"]
            cmd = ["/bin/bash", str(ROOT / "ops" / "run_quant_herd.sh"), *argv]
            env = {"PATH": os.environ["PATH"], "STOCK_BASE_DIR": str(base), "PYTHON": sys.executable}
            result = subprocess.run(cmd, env=env, check=True, text=True, capture_output=True, timeout=10)
            self.assertEqual(json.loads(result.stdout), [str(base), "quant_herd", *argv])
            with (base / ".quant_herd.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                result = subprocess.run(cmd, env=env | {"QUANT_HERD_MAX_RUNTIME_SEC": "120"},
                                        check=True, text=True, capture_output=True, timeout=10)
            self.assertEqual(result.stdout, "")
            log = (base / "task_runner.log").read_text()
            self.assertIn("timeout=1800s", log)
            self.assertIn("timeout=120s", log)
            self.assertIn("SKIP task=quant_herd reason=lock_held", log)


if __name__ == "__main__":
    unittest.main()
