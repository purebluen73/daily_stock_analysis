import io
import json
import math
import random
import sys
import tempfile
import unittest
from contextlib import chdir, redirect_stdout
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from decimal import Decimal, ROUND_HALF_UP
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np
import pandas as pd

import llm_strategy
import main_fusion
import single_stock_analysis
from core.trading_calendar import CN_MARKET_HOLIDAYS, MARKET_TZ
from stock_analyzer import StockTrendAnalyzer, TrendAnalysisResult

BOARD_CASES = (
    ("600123", "主板", 10),
    ("300001", "*ST创业", 20),
    ("302001", "创业板", 20),
    ("SZ300750", "创业板", 20),
    ("688123", "科创板", 20),
    ("830123", "北交所", 30),
    ("920001", "北交所", 30),
    ("000123", "*ST样本", 5),
    ("600001", "＊ＳＴ样本", 5),
)
REPORT_TEXT = {
    "identity": "主线核心",
    "wyckoff_phase": "Phase D",
    "reason": "放量站稳才有延续",
    "main_force_analysis": "持续承接",
    "vpa_analysis": "缩量锁筹",
    "support_resistance_analysis": "回踩{support_price}后观察",
    "trade_style": "🦅空中加油",
    "final_decision": "BUY",
    "scenarios": {
        "primary": "放量站稳{breakout_confirm_price}",
        "secondary": "弱开{weak_open_pct}后收回{reclaim_price}",
        "circuit_breaker": "跌破{stop_loss_price}失效",
    },
}


def _band(price, limit):
    cents = Decimal("0.01")
    return tuple(float((Decimal(str(price)) * Decimal(100 + pct) / 100).quantize(cents, rounding=ROUND_HALF_UP))
                 for pct in (-limit, limit))


def _history(price, previous, amplitude):
    base = price * .99
    values = (base, base, previous, price)
    return "date,open,high,low,close\n" + "\n".join(
        f"2026-06-{8+i:02d},{value:.6f},{value*(1+amplitude):.6f},"
        f"{value*(1-amplitude):.6f},{value:.6f}"
        for i, value in enumerate(values)
    )


class StockTrendProperties(unittest.TestCase):
    def test_price_levels_and_vwap_for_histories_zero_through_250(self):
        rng = np.random.default_rng(7)
        analyzer = StockTrendAnalyzer()
        for bars in range(251):
            with self.subTest(bars=bars):
                close = (rng.uniform(1, 100) * rng.uniform(.75, 1.25, bars)).round(2)
                high = close * rng.uniform(1.0, 1.15, bars)
                low = close * rng.uniform(.85, 1.0, bars)
                volume = rng.integers(0, 1_000_000, bars).astype(float)
                pct = rng.uniform(-15, 25, bars)
                for series in (close, high, low, volume, pct):
                    series[rng.random(bars) < .18] = np.nan
                volume[rng.random(bars) < .3] = 0
                if bars % 9 == 0:
                    volume.fill(0)
                if bars % 11 == 0:
                    close.fill(np.nan)
                frame = pd.DataFrame({
                    "date": pd.date_range("2026-01-01", periods=bars),
                    "close": close, "open": close, "high": high, "low": low, "volume": volume,
                    "amount": close * volume * 100, "pct_chg": pct,
                })
                if bars % 5 == 0:
                    frame = frame.drop(columns=["pct_chg"])
                if bars % 6 == 0:
                    frame["close"] = frame["close"].astype("Float64").astype("string")
                if bars % 3 == 0:
                    frame = frame.iloc[::-1]

                snapshot = frame.copy(deep=True)
                result = analyzer.analyze(frame, BOARD_CASES[bars % len(BOARD_CASES)][0])
                pd.testing.assert_frame_equal(frame, snapshot)
                valid_close = np.flatnonzero(np.isfinite(close) & (close > 0))
                if not valid_close.size:
                    self.assertEqual(result.current_price, 0)
                    self.assertEqual(result.vwap_data, {})
                    continue

                end = valid_close[-1] + 1
                price = close[end - 1]
                self.assertEqual(result.current_price, price)
                self.assertTrue(result.support_levels)
                self.assertTrue(result.resistance_levels)
                self.assertGreater(min(result.support_levels), 0)
                self.assertLessEqual(max(result.support_levels), price)
                self.assertGreaterEqual(min(result.resistance_levels), price)
                if end < 20:
                    self.assertEqual(result.vwap_data["role"], "insufficient_history")
                    continue

                typical = (high[:end] + low[:end] + 2 * close[:end]) / 4
                available = []
                for period in (5, 10, 20, 60, 120):
                    expected = price
                    vol = volume[:end][-period:]
                    cost = typical[-period:]
                    valid = period <= end and np.isfinite(vol).all() and np.isfinite(cost).all() and vol.sum() > 0
                    if valid:
                        available.append(period)
                        expected = float(np.dot(cost, vol) / vol.sum())
                    entry = result.vwap_data[f"vwap{period}"]
                    self.assertEqual(entry["available"], valid)
                    self.assertAlmostEqual(entry["value"], round(expected, 2))
                self.assertEqual(result.vwap_data["available_periods"], available)
                self.assertLessEqual(result.vwap_data["above_count"], len(available))


    def test_normalized_board_limit_counts_and_demon_label(self):
        rng = np.random.default_rng(920001)
        analyzer = StockTrendAnalyzer()
        frame = pd.DataFrame({"date": pd.date_range("2026-05-01", periods=25), "close": np.full(25, 10.0)})
        for code, name, limit in BOARD_CASES:
            samples = [[0] + [15] * 5, [limit - .5] * 6]
            samples.extend(rng.uniform(0, 32, size=(120, 6)))
            for recent in samples:
                frame["pct_chg"] = [0] * 19 + list(recent)
                with self.subTest(code=code, recent=recent):
                    expected = sum(change >= limit - .5 for change in recent)
                    result = analyzer.analyze(frame, code, name=name)
                    self.assertEqual(result.limit_up_count_6d, expected)
                    self.assertEqual(result.is_demon, expected >= 4)
        frame["pct_chg"] = [0] * 20 + [15] * 5
        for code in ("920001", "SZ300750"):
            result = analyzer.analyze(frame, code)
            self.assertEqual(result.limit_up_count_6d, 0)
            self.assertFalse(result.is_demon)

    def test_st_limit_count_uses_each_bars_trade_date(self):
        frame = pd.DataFrame({
            "date": pd.bdate_range("2026-07-02", periods=6), "close": [10] * 6, "pct_chg": [6] * 6,
        })
        result = StockTrendAnalyzer().analyze(frame.iloc[::-1], "600001", name="＊ＳＴ样本")
        self.assertEqual(result.limit_up_count_6d, 2)
        self.assertFalse(result.is_demon)

    def test_empty_and_all_nan_frames_return_empty_result(self):
        expected = TrendAnalysisResult("600519")
        analyzer = StockTrendAnalyzer()
        self.assertEqual(analyzer.analyze(None, expected.code), expected)
        self.assertEqual(analyzer.analyze(pd.DataFrame(), expected.code), expected)
        for bars in (0, 1, 19, 20, 25, *range(150, 251)):
            for dtype in ("float64", "Float64", "string"):
                with self.subTest(bars=bars, dtype=dtype):
                    frame = pd.DataFrame(np.nan, index=range(bars), columns=(
                        "date", "close", "open", "high", "low", "volume", "amount", "pct_chg",
                    ))
                    frame["close"] = frame["close"].astype(dtype)
                    self.assertEqual(analyzer.analyze(frame, expected.code), expected)

    def test_trading_minutes_stop_at_the_beijing_close(self):
        analyzer = StockTrendAnalyzer()
        self.assertEqual(analyzer._get_minutes_from_open("15:30"), 240)
        sessions = ((9 * 60 + 30, 11 * 60 + 30), (13 * 60, 15 * 60))
        for minute in range(24 * 60):
            hhmm = f"{minute // 60:02d}:{minute % 60:02d}"
            expected = sum(max(0, min(end, minute) - start) for start, end in sessions)
            self.assertEqual(analyzer._get_minutes_from_open(hhmm), expected, hhmm)


class FusionProperties(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        with patch.object(llm_strategy, "OpenAI", return_value=self.client):
            self.strategy = llm_strategy.FusionStrategy(max_attempts=1)

    def _model_answer(self, body):
        self.client.chat.completions.create.return_value = SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(body)))]
        )

    def test_shared_board_helper_normalizes_code_and_fullwidth_st(self):
        before, after = date(2026, 7, 3), date(2026, 7, 6)
        for code, name, limit in BOARD_CASES:
            with self.subTest(code=code, name=name):
                self.assertEqual(self.strategy._get_price_limit_pct(code, name, before), limit)
                self.assertEqual(self.strategy._get_price_limit_pct(code, name, after), 10 if limit == 5 else limit)

    def test_nonfinite_close_returns_finite_thresholds_without_model_call(self):
        for price in (float("nan"), float("inf"), float("-inf"), "NaN", "Infinity", None):
            with self.subTest(price=price):
                quant = {
                    "current_price": price, "resistance_levels": [float("inf")],
                    "semantic_tags": {"turn_red_price": float("nan"), "stop_loss_price": float("inf")},
                }
                self.assertEqual(self.strategy._safe_float(price), 0.0)
                thresholds = self.strategy._build_dynamic_thresholds("600519", "样本", quant, "")
                result = self.strategy.analyze("600519", "样本", quant, "", "", [])
                self.assertEqual(result["final_decision"], "ERROR")
                self.assertEqual(result["dynamic_thresholds"], thresholds)
                self.assertTrue(math.isfinite(thresholds["reclaim_price"]))
                self.assertTrue(math.isfinite(thresholds["stop_loss_price"]))
                json.dumps(result, allow_nan=False)
        self.client.chat.completions.create.assert_not_called()

    def test_stop_is_strict_even_at_the_minimum_tick(self):
        for code, name, limit in BOARD_CASES:
            for price in (.01, .03, .05, .10, .15, .99, 10.50):
                with self.subTest(code=code, price=price):
                    quant = {"current_price": price, "is_demon": True,
                             "semantic_tags": {"stop_loss_price": price + .7}}
                    history = _history(price, price, .05)
                    self._model_answer(dict(REPORT_TEXT, stop_loss_price=999, next_day_stop_loss_price=999))
                    thresholds = self.strategy._build_dynamic_thresholds(code, name, quant, history)
                    result = self.strategy.analyze(code, name, quant, history, "", [])
                    self.assertEqual(result["final_decision"], "BUY")
                    self.assertEqual(result["stop_loss_price"], thresholds["stop_loss_price"])
                    for stop in (result["stop_loss_price"], result["next_day_stop_loss_price"]):
                        self.assertLess(0, stop)
                        self.assertLess(stop, price)
                    low, _ = _band(price, limit)
                    if 0 < low < price:
                        self.assertLessEqual(low, result["stop_loss_price"])
                    rendered = llm_strategy.format_price_anchor(result["stop_loss_price"])
                    self.assertLess(float(rendered), price)
                    self.assertIn(rendered, result["scenarios"]["circuit_breaker"])

    def test_today_and_next_day_anchors_stay_within_board_bands(self):
        rng = random.Random(512024)
        for code, name, limit in BOARD_CASES:
            for sample in range(120):
                price = round(rng.uniform(.05, 1200), 2)
                previous = round(price * rng.uniform(.85, 1.16), 2)
                today, tomorrow = _band(previous, limit), _band(price, limit)
                with self.subTest(code=code, sample=sample):
                    proposed = price * rng.uniform(-20, 50)
                    body = dict(REPORT_TEXT, target_price=proposed, today_target_price=proposed,
                                entry_price=proposed, stop_loss_price=proposed, reclaim_price=1e12,
                                breakout_confirm_price=1e12, next_day_stop_loss_price=1e12,
                                next_day_chase_price=proposed, today_stop_loss_price=proposed,
                                next_day_resistance_price=proposed, dynamic_thresholds={
                                    "reclaim_price": 1e12, "breakout_confirm_price": 1e12, "stop_loss_price": -1,
                                    "weak_open_pct": -100, "panic_gap_pct": 999, "board_limit_pct": 999,
                                })
                    self._model_answer(body)
                    quant = {
                        "current_price": price, "resistance_levels": [price * 10],
                        "support_levels": [proposed], "is_demon": sample % 2 == 0,
                        "semantic_tags": {"turn_red_price": previous, "stop_loss_price": proposed},
                    }
                    history = _history(price, previous, .05)
                    initial = self.strategy._build_dynamic_thresholds(code, name, quant, history)
                    result = self.strategy.analyze(code, name, quant, history, "", [])
                    self.assertEqual(result["final_decision"], "BUY")
                    self.assertEqual(result["target_price"], min(max(round(proposed, 2), tomorrow[0]), tomorrow[1]))
                    for anchor in ("entry_price", "next_day_chase_price", "next_day_resistance_price",
                                   "reclaim_price", "breakout_confirm_price"):
                        self.assertLessEqual(tomorrow[0], result[anchor])
                        self.assertLessEqual(result[anchor], tomorrow[1])
                    self.assertLessEqual(today[0], result["today_target_price"])
                    self.assertLessEqual(result["today_target_price"], today[1])
                    if today[0] < price:
                        self.assertLessEqual(today[0], result["today_stop_loss_price"])
                        self.assertLessEqual(result["today_stop_loss_price"], today[1])
                        self.assertLess(result["today_stop_loss_price"], price)
                    else:
                        self.assertNotIn("today_stop_loss_price", result)

                    thresholds = result["dynamic_thresholds"]
                    self.assertEqual(thresholds, initial)
                    for values in (initial, thresholds):
                        for anchor in ("reclaim_price", "breakout_confirm_price", "resistance_price"):
                            self.assertLessEqual(tomorrow[0], values[anchor])
                            self.assertLessEqual(values[anchor], tomorrow[1])
                        self.assertEqual(values["breakout_confirm_price"], tomorrow[1])
                        self.assertLessEqual(tomorrow[0], values["stop_loss_price"])
                        self.assertLess(values["stop_loss_price"], price)
                        self.assertLessEqual(.8, values["weak_open_pct"])
                        self.assertLess(values["weak_open_pct"], values["panic_gap_pct"])
                        self.assertLessEqual(values["panic_gap_pct"], limit)
                    self.assertEqual(result["stop_loss_price"], thresholds["stop_loss_price"])
                    self.assertLess(result["next_day_stop_loss_price"], price)

    def test_gap_thresholds_are_ordered_bounded_and_monotone_with_range(self):
        rng = random.Random(6226)
        for code, name, limit in BOARD_CASES:
            for sample in range(120):
                price = round(rng.uniform(2, 240), 2)
                amplitude = rng.uniform(.015, .40)
                quant = {
                    "current_price": price, "is_demon": bool(rng.getrandbits(1)),
                    "volume_ratio": rng.uniform(.2, 2.5), "semantic_tags": {"is_impulse": bool(rng.getrandbits(1))},
                }
                narrow = self.strategy._build_dynamic_thresholds(code, name, quant, _history(price, price, amplitude))
                wide = self.strategy._build_dynamic_thresholds(code, name, quant, _history(price, price, amplitude * 1.6))
                fallback = self.strategy._build_dynamic_thresholds(code, name, quant, "")
                with self.subTest(code=code, sample=sample):
                    for values in (narrow, wide, fallback):
                        weak, panic = values["weak_open_pct"], values["panic_gap_pct"]
                        self.assertGreaterEqual(weak, .8)
                        self.assertGreaterEqual(round(panic - weak, 2), .8)
                        self.assertLessEqual(panic, values["board_limit_pct"])
                    self.assertEqual(narrow["board_limit_pct"], limit)
                    self.assertLessEqual(narrow["weak_open_pct"], wide["weak_open_pct"])
                    self.assertLessEqual(narrow["panic_gap_pct"], wide["panic_gap_pct"])
                    self.assertTrue(fallback["_meta"]["used_fallback"])


class EveningSourceProperties(unittest.TestCase):
    def test_freshness_uses_market_sessions_and_rejects_future_dates(self):
        rng = random.Random(1215)
        days = [date(2026, 10, 7), date(2026, 12, 14)]
        days.extend(date(2026, 2, 1) + timedelta(days=rng.randrange(300)) for _ in range(160))
        for today in days:
            recent_sessions = [
                today - timedelta(days=age) for age in range(15)
                if (today - timedelta(days=age)).weekday() < 5
                and (today - timedelta(days=age)) not in CN_MARKET_HOLIDAYS
            ]
            previous = next(day for day in recent_sessions if day < today)
            for age in (-1, 0, 1, 2, 3, 7, 14, (today - previous).days):
                source = today - timedelta(days=age)
                with self.subTest(today=today, source=source):
                    expected = source == previous or (source == today and today in recent_sessions)
                    now = datetime.fromisoformat(f"{today}T23:59:00+08:00")
                    payload = {"source_date": str(source), "generated_at": f"{source}T23:30:00+08:00"}
                    self.assertEqual(main_fusion.report_pit.evening_source_for_report(payload, today, now), expected)
        day = date(2026, 12, 14)
        now = datetime.fromisoformat("2026-12-14T23:59:00+08:00")
        for payload in ({}, {"source_date": "invalid"}, [], None):
            self.assertFalse(main_fusion.report_pit.evening_source_for_report(payload, day, now))
        future = datetime.fromisoformat("2027-01-02T09:00:00+08:00")
        payload = {"source_date": "2026-12-31", "generated_at": "2026-12-31T23:30:00+08:00"}
        self.assertFalse(main_fusion.report_pit.evening_source_for_report(payload, future.date(), future))

    def test_required_evening_source_rejects_two_week_old_snapshot_before_fetch(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "evening_review_stocks.json"
            source.write_text(json.dumps({"source_date": "2026-12-01", "codes": ["000001"],
                                          "generated_at": "2026-12-01T23:30:00+08:00"}), encoding="utf-8")
            with (
                patch.object(main_fusion.report_pit, "market_now", return_value=datetime(2026, 12, 15, 16, tzinfo=MARKET_TZ)),
                patch.object(main_fusion, "inc"),
                patch.object(main_fusion, "get_market_summary") as fetch_market,
                patch.object(main_fusion, "get_500day_csv") as fetch_stock,
                redirect_stdout(io.StringIO()),
                self.assertRaisesRegex(ValueError, "晚间解盘股票源日期无效或过期"),
            ):
                main_fusion.run(str(source), regenerate_source=False, report_date="2026-12-01")
            fetch_market.assert_not_called()
            fetch_stock.assert_not_called()

    def test_single_stock_and_watchlist_ignore_stale_context_on_a_utc_host(self):
        instant = datetime(2026, 12, 13, 16, 5, tzinfo=timezone.utc)
        clock = Mock(side_effect=instant.astimezone)

        class FixedClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return cls.fromtimestamp(clock(tz).timestamp(), tz)

        quote = StockTrendAnalyzer().analyze(pd.DataFrame({"close": [10, 11]}), "000001")
        item = {"code": "000001", "name": "样本股", "is_error": False, "quant": quote,
                "wyckoff": dict(REPORT_TEXT, stop_loss_price=10), "news": ""}
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder).resolve()
            evening, watchlist = root / "evening_review_stocks.json", root / "target_stocks.json"
            evening.write_text(json.dumps({
                "source_date": "2026-11-30", "source_concepts": ["旧概念"],
                "market_sentiment": "旧情绪", "source_article": "旧原文",
            }), encoding="utf-8")
            watchlist.write_text(json.dumps(["000001"]), encoding="utf-8")
            with (
                chdir(root),
                patch.object(main_fusion.report_pit, "datetime", FixedClock),
                patch.object(main_fusion, "BASE_DIR", root),
                patch.object(main_fusion, "EVENING_STOCK_SOURCE_PATH", evening),
                patch.object(main_fusion, "FusionStrategy"),
                patch.object(main_fusion, "process_single_stock", return_value=item) as analyze,
                patch.object(main_fusion, "get_market_summary", return_value="市场摘要"),
                patch.multiple(main_fusion, inc=Mock(), update_heartbeat=Mock(), observe_ms=Mock(), mark_success=Mock(),
                               push_telegram=Mock(), write_report_context=Mock(return_value={
                                   "path": "fixture", "status": "valid", "upgraded_latest": True,
                                   "is_duplicate": False, "valid_stock_count": 1,
                               })),
                redirect_stdout(io.StringIO()),
                self.assertLogs(main_fusion.LOGGER, level="WARNING"),
            ):
                self.assertEqual(single_stock_analysis.main(["000001"]), 0)
                self.assertEqual(main_fusion.run(str(watchlist), report_type="watchlist"), "12月14日自选股报告.md")
                self.assertEqual(main_fusion._resolve_report_day(), date(2026, 12, 14))
                clock.assert_called_with(MARKET_TZ)
            self.assertEqual(analyze.call_count, 2)
            for call in analyze.call_args_list:
                self.assertEqual(call.args[3:], ([], "无", ""))
            self.assertIn("日期: 2026-12-14", (root / "000001.md").read_text(encoding="utf-8"))


class BrokenPipeProperties(unittest.TestCase):
    def test_stdout_write_and_flush_failures_do_not_stop_processing(self):
        rng = random.Random(193)
        for sample in range(160):
            marker = "TASK_RESULT_" + str(rng.getrandbits(64))

            class BrokenStream(io.StringIO):
                def write(self, text):
                    if sample % 2 == 0:
                        raise BrokenPipeError
                    return super().write(text)

                def flush(self):
                    raise BrokenPipeError

            with self.subTest(sample=sample), redirect_stdout(BrokenStream()) as initial:
                try:
                    main_fusion._safe_print(marker, flush=bool(sample % 3) or sample % 2 != 0)
                    self.assertIsNot(sys.stdout, initial)
                    main_fusion._safe_print(marker, flush=True)
                finally:
                    if sys.stdout is not initial:
                        sys.stdout.close()


if __name__ == "__main__":
    unittest.main()
