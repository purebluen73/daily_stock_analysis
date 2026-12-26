import datetime as dt
import json
import logging
import os
import random
import runpy
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

# pandas is the existing 1H DataFrame input type.
import pandas as pd

import concept_db
import data_fetcher
from core import data_provider, price_limit, technical_signals, theme_registry, trading_calendar


class PriceLimitProperties(unittest.TestCase):
    def test_board_ratios_and_historical_st_boundary(self):
        rng = random.Random(6207)
        boards = {"60": 10, "00": 10, "30": 20, "68": 20, "8": 30, "4": 30, "92": 30}
        effective = dt.date(2026, 7, 6)
        for prefix, expected in boards.items():
            suffix_digits = 6 - len(prefix)
            for _ in range(100):
                code = prefix + str(rng.randrange(10**suffix_digits)).zfill(suffix_digits)
                old_st_limit = 5 if expected == 10 else expected
                before = effective - dt.timedelta(days=rng.randint(1, 365))
                after = effective + dt.timedelta(days=rng.randint(0, 365))
                with self.subTest(code=code):
                    self.assertEqual(price_limit.get_price_limit_pct(code), expected)
                    for name in ("*ST样本", "＊ＳＴ测试", "ＳＴ测试"):
                        self.assertTrue(price_limit.is_st_stock_name(name))
                        self.assertEqual(price_limit.get_price_limit_pct(code, name, before.isoformat()), old_st_limit)
                        self.assertEqual(price_limit.get_price_limit_pct(code, name, after), expected)
        self.assertEqual(price_limit.get_price_limit_pct("921001", "北交921", "2026-12-15"), 30.0)
        for name in ("＊ＳＴ测试", "ＳＴ测试"):
            self.assertEqual(price_limit.get_price_limit_pct("600001", name, "2026-06-01"), 5.0)
        self.assertEqual(price_limit.get_price_limit_pct("600001", "ST样本", effective), 10)

    def test_normalizes_numeric_short_and_exchange_qualified_codes(self):
        for code in range(120):
            with self.subTest(code=code):
                expected = f"{code:06d}"
                self.assertEqual(price_limit.normalize_stock_code(code), expected)
                self.assertEqual(price_limit.normalize_stock_code(str(code)), expected)
                shanghai = str(600519 + code)
                self.assertEqual(price_limit.normalize_stock_code(f"{shanghai}.SH"), shanghai)
                self.assertEqual(price_limit.normalize_stock_code(f"sh{shanghai}"), shanghai)

    def test_missing_trade_date_uses_beijing_day_at_st_rule_boundary(self):
        boundary_utc = dt.datetime(2026, 7, 5, 16, tzinfo=dt.timezone.utc)
        instants = [boundary_utc + dt.timedelta(days=offset) for offset in range(-60, 121)]
        instants.append(dt.datetime(2026, 12, 15, tzinfo=dt.timezone.utc))
        with patch.object(price_limit, "datetime", wraps=dt.datetime) as clock:
            for instant in instants:
                clock.now.side_effect = lambda tz=None: instant.astimezone(tz or dt.timezone.utc)
                with self.subTest(utc=instant):
                    self.assertEqual(
                        price_limit.get_price_limit_pct("600001", "*ST测试"),
                        10.0 if instant >= boundary_utc else 5.0,
                    )
                    self.assertEqual(clock.now.call_args.args[0].key, "Asia/Shanghai")

    def test_price_pattern_thresholds_and_directional_monotonicity(self):
        rng = random.Random(4978)
        severity = {
            "跌停": -3, "放量大跌": -2, "大跌": -2, "震荡": 0, "缩量震荡": 0,
            "放量上攻": 1, "大涨": 2, "放量大涨": 2, "涨停": 3,
        }
        boards = [("600001", "", 10), ("300001", "", 20), ("688001", "", 20),
                  ("920001", "", 30), ("000001", "*ST样本", 5)]
        trade_date = "2026-06-01"
        for sample in range(150):
            code, name, limit = boards[sample % len(boards)]
            edge = limit - 0.5
            eps = rng.uniform(0.0001, 0.01)
            volume = rng.choice([None, 0.79, 0.8, 1.49, 1.5, 1.99, 2.0, 3.0])

            def classify(change, ratio=volume):
                return price_limit.price_pattern(change, ratio, code, name, trade_date)

            with self.subTest(code=code, volume=volume, sample=sample):
                self.assertEqual(classify(edge), "涨停")
                self.assertEqual(classify(-edge), "跌停")
                self.assertNotEqual(classify(edge - eps), "涨停")
                self.assertNotEqual(classify(-edge + eps), "跌停")
                for sign, check in ((1, price_limit.is_limit_up), (-1, price_limit.is_limit_down)):
                    self.assertTrue(check(sign * edge, code, name, trade_date=trade_date))
                    self.assertFalse(check(sign * (edge - eps), code, name, trade_date=trade_date))
                self.assertEqual(classify(1.0 - eps, 2), "震荡")
                self.assertEqual(classify(1.0, 2), "放量上攻")
                self.assertEqual(classify(0, 0.8 - eps), "缩量震荡")
                self.assertEqual(classify(0, 0.8), "震荡")
                if limit > 5:
                    self.assertEqual(classify(5 - eps, 1.5), "震荡")
                    self.assertEqual(classify(5, 1.5), "放量大涨")
                    self.assertEqual(classify(5, 1.5 - eps), "大涨")
                    self.assertEqual(classify(-5, 1.5), "放量大跌")
                    self.assertEqual(classify(-5, 1.5 - eps), "大跌")
                changes = sorted([rng.uniform(-35, 35) for _ in range(20)] + [-edge, 0, edge])
                strengths = [severity[classify(change)] for change in changes]
                self.assertEqual(strengths, sorted(strengths))


class ProviderProperties(unittest.TestCase):
    def test_beijing_symbols_agree_across_quote_and_history_routes(self):
        rng = random.Random(920001)
        codes = ["920001", "921001"]
        for prefix in ("4", "8", "92"):
            width = 6 - len(prefix)
            codes.extend(f"{prefix}{suffix:0{width}d}" for suffix in rng.sample(range(2, 10**width), 40))

        manager = data_provider.DataProviderManager(fallback="sina")
        bars = pd.DataFrame({"date": ["2026-12-15"], "close": [12.0]})
        quote = SimpleNamespace(raise_for_status=lambda: None, text='var sample="样本股,12";')
        with (
            patch.object(data_provider, "_call_with_retry", side_effect=lambda fn, retries: fn()),
            patch.object(data_provider.ak, "stock_zh_a_minute", return_value=bars) as minute,
            patch.object(data_provider.ak, "stock_zh_a_daily", return_value=bars) as daily,
            patch.object(data_provider.httpx, "get") as tencent,
            patch.object(data_fetcher.requests, "get", return_value=quote) as sina_quote,
        ):
            for code in codes:
                with self.subTest(code=code):
                    for raw_symbol in ("", f"SH{code}", f"sz{code}", f"bj{code}"):
                        row = data_provider._normalize_sina_hqnode_item({"code": code, "symbol": raw_symbol})
                        self.assertEqual(row["symbol"], f"BJ{code}")
                    symbol = f"bj{code}"
                    tencent.return_value.json.return_value = {
                        "data": {symbol: {"qfqday": [["2026-12-15", 12, 12, 13, 11, 1000]]}},
                    }
                    self.assertTrue(manager.fetch_intraday_minute(code).ok)
                    minute.assert_called_with(symbol=symbol, period="60", adjust="qfq")
                    tencent.reset_mock()
                    hist = manager.fetch_hist(code, "2026-12-01", "2026-12-15")
                    self.assertTrue(hist.ok)
                    self.assertEqual(hist.provider, "sina")
                    daily.assert_called_with(symbol=symbol, adjust="qfq")
                    tencent.assert_not_called()
                    with patch.object(manager, "_fetch_hist_sina", side_effect=RuntimeError("offline fixture")):
                        hist = manager.fetch_hist(code, "2026-12-01", "2026-12-15")
                    self.assertEqual(hist.provider, "tencent")
                    self.assertTrue(hist.ok)
                    self.assertEqual(tencent.call_args.kwargs["params"]["param"].split(",")[0], symbol)
                    self.assertEqual(data_fetcher._get_stock_name_from_sina(code), "样本股")
                    self.assertTrue(sina_quote.call_args.args[0].endswith(f"list={symbol}"))

    def test_worker_timeout_does_not_access_signal_or_wait_for_the_blocked_call(self):
        class ForbiddenSignals:
            def __getattr__(self, name):
                raise AssertionError(f"Worker accessed signal.{name}")

        def exercise(sample):
            label = f"worker {sample}"
            self.assertEqual(data_provider._call_with_timeout(label, 1.0, lambda: sample), sample)
            release, finished = Event(), Event()

            def blocked():
                release.wait(1)
                finished.set()

            try:
                with self.assertRaisesRegex(TimeoutError, f"{label} timed out") as caught:
                    data_provider._call_with_timeout(label, 0.02, blocked)
                self.assertFalse(finished.is_set(), label)
                self.assertEqual(
                    data_provider._normalize_error_code(caught.exception), data_provider.DataErrorCode.DATA_TIMEOUT,
                )
            finally:
                release.set()

        with patch.object(data_provider, "signal", ForbiddenSignals()), ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(exercise, range(100)))

    def test_data_fetcher_import_preserves_root_logger_level(self):
        root = logging.getLogger()
        self.addCleanup(root.setLevel, root.level)
        for level in range(1, 101):
            root.setLevel(level)
            with patch.object(data_fetcher.requests.Session, "request", data_fetcher.requests.Session.request):
                runpy.run_path(data_fetcher.__file__)
            self.assertEqual(root.level, level)

    def test_csv_history_uses_beijing_trade_date_before_utc_midnight(self):
        first_utc = dt.datetime(2026, 7, 5, 16, tzinfo=dt.timezone.utc)
        unavailable = data_provider.ProviderResult(ok=False, data=None, provider="mock")
        with (
            patch.object(data_fetcher, "datetime", wraps=dt.datetime) as clock,
            patch.object(data_fetcher._PROVIDER, "fetch_hist", return_value=unavailable) as fetch,
            patch.object(data_fetcher, "inc"),
            patch.object(data_fetcher, "observe_ms"),
        ):
            for offset in range(120):
                instant = first_utc + dt.timedelta(days=offset)
                market_date = dt.date(2026, 7, 6) + dt.timedelta(days=offset)
                clock.now.side_effect = lambda tz=None: instant.astimezone(tz or dt.timezone.utc)
                with self.subTest(utc=instant):
                    data_fetcher._get_csv_cache.__wrapped__("600001", 0)
                    fetch.assert_called_with(
                        symbol="600001",
                        start=(market_date - dt.timedelta(days=800)).strftime("%Y%m%d"),
                        end=market_date.strftime("%Y%m%d"),
                    )


class TradingCalendarProperties(unittest.TestCase):
    def test_weekends_and_supported_years(self):
        calendar = trading_calendar
        oldest = calendar.supported_years()[0]
        start = dt.date(oldest - 1, 1, 1)
        for offset in range(3 * 366):
            day = start + dt.timedelta(days=offset)
            if day.weekday() >= 5:
                self.assertFalse(calendar.is_cn_trading_day(day), day.isoformat())

    def test_date_format_and_navigation_across_new_year(self):
        calendar = trading_calendar
        boundary = dt.date(2026, 1, 1)
        one_day = dt.timedelta(days=1)
        for offset in range(-60, 61):
            day = boundary + offset * one_day
            with self.subTest(day=day):
                self.assertEqual(dt.date.fromisoformat(day.isoformat()), day)
                previous = calendar.prev_cn_trading_days(day, count=3)
                following = calendar.next_cn_trading_day(day)
                self.assertEqual(previous, sorted(set(previous), reverse=True))
                self.assertTrue(previous[0] < day < following)
                self.assertTrue(all(calendar.is_cn_trading_day(value) for value in (*previous, following)))
                self.assertEqual(calendar.prev_cn_trading_days(following, 1)[0],
                                 calendar.prev_cn_trading_days(day, 1, inclusive=True)[0])
        self.assertEqual(calendar.next_cn_trading_day(dt.date(2025, 12, 31)), dt.date(2026, 1, 5))
        self.assertEqual(calendar.prev_cn_trading_days(dt.date(2026, 1, 5), 1), [dt.date(2025, 12, 31)])
        latest = calendar.supported_years()[-1]
        with patch.object(calendar.logger, "warning"), patch.object(calendar, "_warned_unknown_years", set()):
            self.assertFalse(calendar.is_supported_year(latest + 1))
            with self.assertRaises(calendar.CalendarYearUnsupported):
                calendar.next_cn_trading_day(dt.date(latest, 12, 31))


class TechnicalSignalProperties(unittest.TestCase):
    def test_every_short_history_is_neutral(self):
        closes = [20 + i / 10 for i in range(169)]
        bars = pd.DataFrame({
            "datetime": pd.date_range("2026-06-01", periods=len(closes), freq="h"),
            "open": closes, "high": closes, "low": closes, "close": closes,
        })
        for count in range(170):
            with self.subTest(count=count):
                result = technical_signals.build_technical_signals_from_1h_df("600001", bars.iloc[:count])
                self.assertEqual(result["status"], "unavailable")
                self.assertEqual(result["reason"], f"insufficient_1h_bars:{count}")
                self.assertEqual(result["evidence"]["risk"], [])
                self.assertEqual(result.get("score_hint", 0), 0)

    def test_first_break_wins_and_events_expire_monotonically(self):
        rng = random.Random(40939)
        for sample in range(120):
            low = rng.uniform(20, 50)
            width = rng.uniform(0.5, 3)
            high = low + width
            inside = (high - width / 4, low + width / 4)
            # Rising prelude isolates the mother bar and its two inside bars.
            prior = [(low - 10 + i, low - 10 + i) for i in range(3)]
            setup = prior + [(high, low), inside, (high - width / 5, low + width / 3)]
            up = (high + width, inside[1] + width)
            down = (inside[0] - width, low - width)
            both = (up[0], down[1])
            sequences = (
                ((high, low), down, up, "failed"),
                (up, down, down, "triggered"),
                (down, up, up, "failed"),
                (both, up, (up[0] + width, up[1] + width), "triggered"),
            )
            a, b, c, expected = sequences[sample % len(sequences)]
            tail = [(high + i * width, high + i * width) for i in range(2, 16)]
            ranges = setup + [a, b, c] + tail
            bars = pd.DataFrame({
                "datetime": pd.date_range("2026-06-01", periods=len(ranges), freq="h"),
                "high": [pair[0] for pair in ranges], "low": [pair[1] for pair in ranges],
            })
            with self.subTest(sample=sample):
                pending = technical_signals._detect_double_inside(bars.iloc[:6])
                self.assertEqual(pending["state"], "active_setup")
                self.assertGreaterEqual(pending["mother_high"], pending["mother_low"])
                recent_key = "trigger_time" if expected == "triggered" else "failed_time"
                other_key = "failed_time" if expected == "triggered" else "trigger_time"
                age_key = "bars_since_trigger" if expected == "triggered" else "bars_since_failure"
                event = 7 if sample % len(sequences) == 0 else 6
                for age in (2, 12, 13):
                    result = technical_signals._detect_double_inside(bars.iloc[:event + age + 1])
                    self.assertEqual(result["state"], expected if age <= 12 else "expired")
                    self.assertGreaterEqual(result["mother_high"], result["mother_low"])
                    self.assertEqual(result[recent_key], str(bars["datetime"].iloc[event]))
                    self.assertEqual(result[age_key], age)
                    self.assertNotIn(other_key, result)


class ThemeRegistryProperties(unittest.TestCase):
    def test_same_day_update_is_idempotent(self):
        rng = random.Random(804)
        start = dt.date(2026, 7, 1)
        registry = {"themes": {}}
        for offset in range(120):
            today = (start + dt.timedelta(days=offset)).isoformat()
            concepts = [
                {"name": f"主线{i}", "source_rank": i + 1, "change_pct": rng.uniform(0, 7),
                 "top_gainers": [{"name": f"样本{rng.randrange(8)}"}]}
                for i in range(rng.randint(1, 5))
            ]
            if offset == 0:
                concepts = [{"name": "机器人", "change_pct": 3.5, "source_rank": 1, "top_gainers": [{"name": "龙头A"}]}]
            before = deepcopy(theme_registry.update(registry, today, concepts))
            with self.subTest(today=today), patch.object(theme_registry, "_transition") as transition:
                self.assertEqual(theme_registry.update(registry, today, concepts), before)
                transition.assert_not_called()
            if offset == 0:
                self.assertEqual(registry["themes"]["机器人"]["recent_change_pcts"], [3.5])
                self.assertEqual(registry["themes"]["机器人"]["anchor_count"], {"龙头A": 1})

    def test_heat_cannot_expand_the_raw_top15_pool(self):
        rng = random.Random(80415)
        for sample in range(120):
            concepts = [{"name": f"主线{i}", "change_pct": rng.uniform(-2, 8)} for i in range(rng.randint(16, 40))]
            ranked_raw = sorted(concepts, key=lambda item: item["change_pct"], reverse=True)
            former_leader = ranked_raw[-1]["name"]
            registry = {"themes": {former_leader: {"state": "growing", "total_day_count": 50, "recent_change_pcts": [5] * 7}}}
            rng.shuffle(concepts)
            with self.subTest(sample=sample):
                ranked = theme_registry.rank_concepts_by_theme_heat(
                    concepts, registry, limit=len(concepts), candidate_pool_size=len(concepts),
                )
                self.assertEqual(len(ranked), 15)
                self.assertEqual({item["name"] for item in ranked}, {item["name"] for item in ranked_raw[:15]})
                self.assertEqual({item["source_rank"] for item in ranked}, set(range(1, 16)))

    def test_deduplicates_cleaned_names_before_taking_raw_top15(self):
        rng = random.Random(80416)
        for sample in range(120):
            other_count = 14 if sample == 0 else rng.randint(14, 28)
            others = [{"name": f"题材{i}", "change_pct": rng.uniform(-2, 7)} for i in range(other_count)]
            duplicate = "AI" if sample % 2 == 0 else " ✨AI！ "
            strongest = {"name": "AI", "change_pct": 8.0}
            concepts = [strongest, {"name": duplicate, "change_pct": 7.9}, *others]
            expected = sorted([strongest, *others], key=lambda item: item["change_pct"], reverse=True)[:15]
            if sample:
                rng.shuffle(concepts)
            with self.subTest(sample=sample):
                ranked = theme_registry.rank_concepts_by_theme_heat(concepts, {})
                self.assertEqual(len(ranked), 15)
                self.assertEqual({item["name"] for item in ranked}, {item["name"] for item in expected})
                self.assertEqual(ranked[0]["theme_heat"]["raw_change_pct"], strongest["change_pct"])
                self.assertEqual({item["source_rank"] for item in ranked}, set(range(1, 16)))

    def test_weak_dormant_theme_gets_no_bonus_or_state_revive(self):
        rng = random.Random(80405)
        for sample in range(120):
            theme = {"state": "dormant", "absent_days": rng.randint(4, 30),
                     "total_day_count": rng.randint(25, 100), "recent_change_pcts": [5] * 7}
            registry = {"themes": {"旧主线": theme}}
            change = rng.randrange(-200, 50) / 100
            concepts = [{"name": "新主线", "change_pct": 3.0}, {"name": "旧主线", "change_pct": change}]
            with self.subTest(sample=sample):
                ranked = theme_registry.rank_concepts_by_theme_heat(concepts, registry, today_str="2026-07-01")
                self.assertEqual(ranked[1]["theme_heat"]["continuity_bonus"], 0.0)
                self.assertEqual(ranked[1]["theme_heat"]["adjusted_change_pct"], change)
                theme_registry.update(registry, "2026-07-01", ranked)
                self.assertEqual(theme["state"], "dormant")


class ConceptCacheProperties(unittest.TestCase):
    def test_update_is_immediately_visible_and_tags_are_capped(self):
        rng = random.Random(601)
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
            path = Path(tmp) / "concepts.json"
            with patch.object(concept_db, "CONCEPT_DB_FILE", path):
                for i in range(120):
                    code = 600000 + i
                    tags = rng.sample([f"题材{j}" for j in range(10)], rng.randint(1, 8))
                    with self.subTest(code=code):
                        self.assertEqual(concept_db.get_concept_tag(code), "")
                        returned = concept_db.update_concepts({code: " / ".join(tags + tags[:1])})
                        self.assertEqual(concept_db.get_concept_tag(code), "【" + "/".join(tags[:3]) + "】")
                        returned[str(code)].clear()
                        self.assertEqual(concept_db.load_concept_db()[str(code)], tags)
                        loaded = concept_db.load_concept_db()
                        loaded[str(code)].append("篡改")
                        self.assertEqual(concept_db.load_concept_db()[str(code)], tags)

    def test_external_rewrites_change_the_snapshot_key(self):
        rng = random.Random(653)
        code = "600001"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "concepts.json"
            other_path = Path(tmp) / "other.json"
            with patch.object(concept_db, "CONCEPT_DB_FILE", path):
                for sample in range(120):
                    tags = [f"{rng.randrange(10**6):06d}"]
                    payload = {code: tags}
                    path.write_text(json.dumps(payload), encoding="utf-8")
                    stamp = 1_720_000_000_000_000_000 + sample * 1_000_000_000
                    os.utime(path, ns=(stamp, stamp))
                    self.assertEqual(concept_db.get_concept_tag(code), f"【{tags[0]}】")
                    # Keep the timestamp fixed and vary the size.
                    tags.append("more")
                    path.write_text(json.dumps(payload), encoding="utf-8")
                    os.utime(path, ns=(stamp, stamp))
                    self.assertEqual(concept_db.load_concept_db(), payload)
                    self.assertEqual(concept_db.get_concept_tag(code), f"【{tags[0]}/more】")
                    other_path.write_text(json.dumps({code: ["others", "more"]}), encoding="utf-8")
                    os.utime(other_path, ns=(stamp, stamp))
                    with patch.object(concept_db, "CONCEPT_DB_FILE", other_path):
                        self.assertEqual(concept_db.get_concept_tag(code), "【others/more】")
                concept_db.save_concept_db({code: ["saved"]})
                self.assertEqual(concept_db.get_concept_tag(code), "【saved】")

    def test_concurrent_in_process_updates_keep_each_mapping(self):
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
            with patch.object(concept_db, "CONCEPT_DB_FILE", Path(tmp) / "concepts.json"):
                rows = {str(600000 + i): f"概念{i}" for i in range(100)}
                with ThreadPoolExecutor(max_workers=4) as pool:
                    list(pool.map(concept_db.update_concepts, ({code: tag} for code, tag in rows.items())))
                self.assertEqual(concept_db.load_concept_db(), {code: [tag] for code, tag in rows.items()})


if __name__ == "__main__":
    unittest.main()
