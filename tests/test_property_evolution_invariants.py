import copy
import json
import os
import random
import subprocess
import sys
import unittest
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import pandas as pd

import evolution_daemon as evolution
import review_boost as boost
import self_reflection as reflection
from stock_analyzer import StockTrendAnalyzer


ROOT = Path(__file__).resolve().parents[1]
SESSION = date(2026, 7, 2)
CLOCK = reflection.market_time(datetime.combine(SESSION, time.min))
CODE = "600001"


def reflection_payload():
    return {
        "verdict": "CORRECT", "report_verdict": "ALIGNED", "execution_alignment": "ALIGNED",
        "consistency": "符合", "profit_if_acted": "0%", "root_cause": "样本归因", "lesson": "等待承接",
        "report_error_reason": "none", "execution_error_reason": "none",
        "pattern_update": {"should_update": False, "pattern_key": ""},
        "memory_update": {"should_update": False, "tag": "", "note": ""},
    }


class TradingInvariants(unittest.TestCase):
    def test_random_market_times_and_exact_boundaries(self):
        rng = random.Random(985497)
        boundaries = (9.5 * 3600, 11.5 * 3600, 13 * 3600, 15 * 3600)
        offsets = [rng.randrange(86400000) / 1000 for _ in range(2000)]
        offsets += [edge + epsilon for edge in boundaries for epsilon in (-0.001, 0, 0.001)]
        for offset in offsets:
            shanghai = CLOCK + timedelta(seconds=offset)
            utc = shanghai.astimezone(timezone.utc)
            exchange_open = boundaries[0] <= offset < boundaries[1] or boundaries[2] <= offset < boundaries[3]
            self.assertEqual(evolution.is_trading_time(utc), exchange_open, utc)
            self.assertEqual(evolution.is_trading_time(shanghai.replace(tzinfo=None)), exchange_open, shanghai)
            close_budget = evolution.seconds_to_close(utc)
            self.assertAlmostEqual(close_budget, max(0, 54000 - offset), places=5)
            self.assertLessEqual(evolution.get_polling_interval({}, utc), close_budget)
        self.assertFalse(evolution.is_trading_time(CLOCK + timedelta(days=2, hours=10)))  # Saturday
        self.assertFalse(evolution.is_trading_time(datetime(2026, 10, 1, 10)))  # SSE holiday

    def test_utc_host_defaults_to_beijing_for_polling_and_session(self):
        settings = {"sleep_settings": {"base_interval": 300, "closing_interval": 180, "jitter_range": [0, 0]}}
        for instant, trading, sleep in (
            (datetime(2026, 12, 15, 6, 58, tzinfo=timezone.utc), True, 120.0),
            (datetime(2026, 12, 15, 6, 59, 59, 750000, tzinfo=timezone.utc), True, 0.25),
            (datetime(2026, 12, 15, 7, tzinfo=timezone.utc), False, 0.0),
            (datetime(2026, 10, 1, 2, tzinfo=timezone.utc), False, 180.0),
        ):
            with (
                self.subTest(instant=instant),
                patch.object(evolution, "datetime") as clock,
                patch.object(evolution.trading_calendar, "is_cn_trading_day",
                             wraps=evolution.trading_calendar.is_cn_trading_day) as calendar,
            ):
                clock.now.side_effect = lambda tz=None: instant.astimezone(tz) if tz else instant.replace(tzinfo=None)
                self.assertEqual(evolution.get_polling_interval(settings), sleep)
                clock.now.assert_called_once_with(tz=evolution._TZ_SH)
                self.assertEqual(evolution.is_trading_time(), trading)
                calendar.assert_called_once_with(reflection.market_time(instant).date())

    def test_daemon_does_not_initialize_at_close(self):
        with (
            patch.object(evolution, "market_time", return_value=CLOCK + timedelta(hours=15)),
            patch.object(evolution, "configure_logging"),
            patch.object(evolution, "load_runtime_config") as config,
            patch.object(evolution, "create_llm_client") as client,
            patch.object(evolution, "_start_mq") as mq,
        ):
            evolution.run_daemon()
        for dependency in (config, client, mq):
            dependency.assert_not_called()

    def test_inflight_result_cannot_start_new_close_dispatch(self):
        frame = pd.DataFrame({"代码": [CODE], "最新价": [10.0], "涨跌幅": [2.0], "成交量": [2400]})
        history = {CODE: pd.DataFrame({"close": [10.0] * 5, "volume": [2400] * 5})}
        context = {"source_concepts": [], "battle_plan": "", "temperature": "", "sentiment": ""}
        for stage in ("quotes", "rank", "llm"):
            with self.subTest(stage=stage):
                now = CLOCK + timedelta(hours=14, minutes=59, seconds=59)
                as_of = now.isoformat()

                def cross_close():
                    nonlocal now
                    now = CLOCK + timedelta(hours=15)

                def fetch():
                    if stage == "quotes":
                        cross_close()
                    return SimpleNamespace(ok=True, stale=False, data=frame, provider="sina",
                                           granularity="realtime", as_of=as_of)

                def rank(*args, **kwargs):
                    if stage == "rank":
                        cross_close()
                    return {"hold_assessments": [{"code": CODE}]}

                def think(*args, **kwargs):
                    cross_close()
                    return {"action": "BUY", "confidence": 99, "reason": "fixture", "identity": "fixture"}

                handler = Mock(intended_positions={})
                handler.process_herd_signal.return_value = []
                with (
                    patch.object(evolution, "market_time", side_effect=lambda value=None: now if value is None else reflection.market_time(value)),
                    patch.object(evolution, "get_provider", return_value=Mock(get_spot_snapshot=Mock(side_effect=fetch))),
                    patch.object(evolution, "load_json", return_value={}),
                    patch.object(evolution, "save_json") as save,
                    patch.object(evolution, "check_awakening", return_value=(True, ["急拉"])),
                    patch.object(evolution, "_load_herd_signal", return_value={}),
                    patch.object(evolution, "llm_intraday_think", side_effect=think) as llm,
                ):
                    evolution._run_cycles(
                        Mock(), "model", {}, {}, context, {}, [CODE], history, history, StockTrendAnalyzer(),
                        handler, Mock(rank=Mock(side_effect=rank)), lambda: evolution.is_trading_time(now),
                        lambda: evolution.seconds_to_close(now) > 0, lambda: evolution.seconds_to_close(now),
                    )
                if stage != "llm":
                    llm.assert_not_called()
                else:
                    llm.assert_called_once()
                if stage == "rank":
                    handler.process_hold_assessments.assert_not_called()
                handler.process_signal.assert_not_called()
                handler.check_auto_exit.assert_not_called()
                handler.flush_pending_signals.assert_not_called()
                save.assert_not_called()

    def test_mq_ignores_cached_and_expired_quotes_but_evaluates_holding_timeout(self):
        frame = pd.DataFrame({"代码": [CODE], "最新价": [5.0]})
        for stale, elapsed, quotes, expected in (
            (True, 0, frame, {}), (False, 301, frame, {}), (False, 10, frame, {CODE: 5.0}),
            (False, 0, frame.assign(最新价=0), {}), (False, 0, frame.assign(最新价=True), {}),
            (False, 0, frame.assign(代码="000010"), {}), (False, 0, None, {}),
        ):
            with self.subTest(stale=stale, elapsed=elapsed, expected=expected):
                now = CLOCK + timedelta(hours=10)
                seen = []
                flush_permissions = []
                provider = SimpleNamespace(ok=True, stale=stale, data=quotes,
                                           provider="cache" if stale else "sina", granularity="realtime",
                                           as_of=now.isoformat())

                def herd(_snapshot):
                    nonlocal now
                    now += timedelta(seconds=elapsed)
                    return []

                def auto_exit(fetch_prices):
                    seen.append(fetch_prices([CODE]))
                    return []

                handler = Mock(intended_positions={CODE: {}})
                handler.process_herd_signal.side_effect = herd
                handler.check_auto_exit.side_effect = auto_exit
                handler.flush_pending_signals.side_effect = lambda *, quote_check: flush_permissions.append(quote_check(CODE))
                with (patch.object(evolution, "market_time", side_effect=lambda value=None: now if value is None else value),
                      patch.object(evolution, "get_provider", return_value=Mock(get_spot_snapshot=Mock(return_value=provider))),
                      patch.object(evolution, "load_json", return_value={}),
                      patch.object(evolution, "_load_herd_signal", return_value={}),
                      patch.object(evolution.time, "sleep"),
                      patch.object(evolution, "_update_mq_ranks") as rank):
                    evolution._run_cycles(
                        Mock(), "model", {}, {}, {}, {}, [], {}, {}, Mock(),
                        handler, Mock(), lambda: True, Mock(side_effect=[True, False]), lambda: 60,
                    )
                self.assertEqual(seen, [expected])
                self.assertEqual(flush_permissions, [bool(expected)])
                self.assertEqual(rank.call_count, int(not stale and quotes is not None))
                handler.flush_pending_signals.assert_called_once()

    def test_rank_hold_actions_require_an_observed_price_for_each_holding(self):
        valid, unknown = CODE, "000010"
        handler = Mock(intended_positions={valid: {}, unknown: {}})
        ranker = Mock()
        ranker.rank.return_value = {
            "cycle_id": "open", "buy_candidates": [],
            "hold_assessments": [{"code": valid, "action": "REDUCE"}, {"code": unknown, "action": "EXIT"}],
        }
        now = CLOCK + timedelta(hours=10)
        frame = pd.DataFrame({"代码": [valid, unknown], "最新价": [5.0, 0.0]})
        with patch.object(evolution, "load_json", return_value={}):
            result = evolution._update_mq_ranks(
                handler, ranker, set(), None, now, lambda: True, [],
                frame, {}, {"battle_plan": "fixture", "source_concepts": []},
            )
        self.assertEqual(result["hold_assessments"], [{"code": valid, "action": "REDUCE"}])
        handler.process_hold_assessments.assert_called_once_with(result)

    def test_canonical_spot_and_daily_slices_preserve_lots(self):
        rng = random.Random(69237)
        for _ in range(100):
            minutes = rng.randint(1, 119)
            daily_lots = rng.randint(2000, 80000)
            ratio = rng.uniform(0.5, 6.0)
            cumulative_lots = daily_lots * minutes / 240 * ratio
            frame = pd.DataFrame({
                "代码": [CODE], "名称": ["样本"], "最新价": [10.0],
                "成交量": [cumulative_lots], "涨跌幅": [1.0],
            })
            quote = evolution._simulation_quotes(frame)[CODE]
            history = pd.DataFrame({"close": [10.0] * 5, "volume": [daily_lots] * 5})
            metrics = evolution._quote_metrics(StockTrendAnalyzer(), quote, history,
                                              CLOCK + timedelta(hours=9, minutes=30 + minutes))
            self.assertEqual(metrics["vol_ratio_raw"], round(ratio, 2))
            self.assertEqual(metrics["vol_ratio"], 1.0 if minutes < 5 else round(ratio, 2))
            self.assertEqual(metrics["vol_ratio_reliable"], minutes >= 5)
            self.assertIsNone(evolution._quote_metrics(StockTrendAnalyzer(), {**quote, "成交量": float("nan")}, history, CLOCK))
        self.assertEqual(evolution._recent_days_from_hist(pd.DataFrame({"pct_chg": [1.0, -2.0, 3.0, -4.0]})), [
            {"pct_chg": -2.0, "vol_ratio": 1.0}, {"pct_chg": 3.0, "vol_ratio": 1.0}, {"pct_chg": -4.0, "vol_ratio": 1.0},
        ])

    def test_prompt_and_triggers_share_effective_runtime_thresholds(self):
        runtime = json.loads((ROOT / "data" / "evolution_config.json").read_text(encoding="utf-8"))
        changed = copy.deepcopy(runtime)
        for rule, threshold in (("rule_1_volume_attack", 3.4), ("rule_2_volume_decay", 0.31),
                                ("rule_3_surge", 5.3), ("rule_4_crash", -5.2)):
            changed["awakening_rules"][rule]["threshold"] = threshold
        history = pd.DataFrame({"close": [10.0]})
        metrics = {"current_price": 10.0, "today_open": 10.0, "bias": 0, "pct_change": 0,
                   "vol_ratio": 1, "vol_ratio_reliable": True, "minutes_elapsed": 30, "triggers": [],
                   "breakout": {"score": 0, "confirmed": False, "detail": ""}}
        for hour, minute, matching, cfg, expected in (
            (10, 15, False, runtime, (2.2, 0.5, 4.0, -4.0)),
            (13, 30, False, changed, (3.4, 0.31, 5.3, -5.2)),
            (9, 35, True, changed, (1.3, 0.7, 2.0, -2.0)),
            (14, 45, False, changed, (3.4, 0.31, 1.5, -1.5)),
        ):
            now = CLOCK.replace(hour=hour, minute=minute)
            attack, decay, surge, crash = expected
            context = {"source_concepts": ["样本主题"], "concept_db": {CODE: ["样本主题"]} if matching else {}}
            payload = SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(
                content='{"action":"WAIT","reason":"观察 {承接}","confidence":70.0,"evidence":{"price":{"held":true}}}',
            ))])
            client = Mock()
            client.chat.completions.create.return_value = payload
            with self.subTest(now=now, matching=matching), patch.object(evolution, "_active_herd_for_awakening", return_value={}):
                def triggers(ratio, pct):
                    return " ".join(evolution.check_awakening(
                        CODE, "样本", ratio, 0, pct, metrics, history, cfg, context, context["source_concepts"], now,
                    )[1])

                self.assertIn("倍量攻击", triggers(attack, surge))
                self.assertIn("急拉", triggers(attack, surge))
                self.assertIn("严重缩量", triggers(decay, crash))
                self.assertIn("急跌", triggers(decay, crash))
                self.assertEqual(triggers((attack + decay) / 2, (surge + crash) / 2), "")
                with patch.object(evolution, "_herd_prompt_label", return_value=""):
                    decision = evolution.llm_intraday_think(client, "model", context, metrics, {}, CODE, "样本",
                                                           [], {}, "", {}, cfg, now, lambda: 60)
                prompt = client.chat.completions.create.call_args.kwargs["messages"][0]["content"]
                self.assertIn(f"量比≥{attack:g}/≤{decay:g} 涨跌幅≥{surge:g}%/≤{crash:g}%", prompt)
                client.chat.completions.create.assert_called_once()
                self.assertEqual((decision["reason"], decision["confidence"]), ("观察 {承接}", 70))

    def test_evening_intel_scopes_watch_list_to_current_or_previous_session(self):
        cases = (
            (date(2026, 12, 15), "2026-12-01", False),  # H0: 14 days old
            (date(2026, 12, 15), "2026-12-14", True),
            (date(2026, 12, 15), "20261215", True),
            (date(2026, 12, 15), "2026-12-16", False),
            (date(2026, 12, 15), None, False),
            (date(2026, 12, 15), "2026-02-30", False),
            (date(2026, 10, 1), "2026-10-01", False),
            (date(2026, 10, 8), "2026-09-30", True),  # Previous session across National Day
            (date(2026, 10, 8), "2026-09-29", False),
        )
        with TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "evening_review_stocks.json"
            reflection.save_json(root / "target_stocks.json", ["600002"])
            with (
                patch.object(evolution, "BASE_DIR", root),
                patch.object(evolution, "DATA_DIR", root / "data"),
                patch.object(evolution, "EVENING_STOCKS_PATH", source),
                patch.object(evolution, "_active_herd_for_awakening", return_value={}),
            ):
                for session, source_date, valid in cases:
                    with self.subTest(session=session, source_date=source_date):
                        cutoff = datetime.combine(session, time(10), reflection.MARKET_TZ)
                        reflection.save_json(source, {"source_date": source_date, "codes": [CODE],
                                                      "generated_at": (cutoff - timedelta(minutes=1)).isoformat(),
                                                      "market_sentiment": "样本方针", "source_concepts": ["样本主题"]})
                        intel = evolution._load_evening_intel(cutoff)
                        self.assertEqual(intel.get("source_concepts"), ["样本主题"] if valid else None)
                        with patch.object(evolution, "market_time", return_value=cutoff):
                            self.assertEqual(evolution.get_watch_list(), [CODE, "600002"] if valid else ["600002"])


class SourceDateInvariants(unittest.TestCase):
    def test_market_date_and_history_match_for_random_slices(self):
        rng = random.Random(7_893)
        for _ in range(180):
            day = SESSION + timedelta(days=rng.randrange(-500, 150))
            session = day.isoformat()
            midnight = datetime.combine(day, time(1), tzinfo=reflection.MARKET_TZ)
            for raw in (day, f"{day:%Y%m%d}", f"{day.year}-{day.month}-{day.day}", midnight.astimezone(timezone.utc)):
                self.assertEqual(reflection.normalize_market_date(raw), session)
            before, after = (day - timedelta(days=1)).isoformat(), (day + timedelta(days=1)).isoformat()
            rows = [(after, 900.0), (session, 10.5), (before, 10.0), ("not-a-date", 42.0)]
            rng.shuffle(rows)
            frame = pd.DataFrame(rows, columns=["日期", "收盘"])
            actual = reflection.close_on_date(frame, session)
            self.assertAlmostEqual(actual["pct_change"], 5)
            self.assertEqual(actual["date"], session)
            self.assertIsNone(reflection.close_on_date(frame[frame["日期"] != session], session))
            self.assertFalse(boost.date_matches({"date": session, "as_of": before}, session))
        for bad_date in (None, [], {}, True, "2026-02-30", "2026-W26-4", "2026-07-02x12:00"):
            self.assertIsNone(reflection.normalize_market_date(bad_date))

    def test_legacy_report_and_live_tier_are_scoped_to_session(self):
        previous = (SESSION - timedelta(days=1)).isoformat()
        session = SESSION.isoformat()
        historical = {"name": "样本", "change_pct": 1.0, "source": "akshare_historical"}
        with TemporaryDirectory() as temp:
            root = Path(temp)
            primary = root / "reports" / "evening_review"
            with (
                patch.object(boost, "BASE_DIR", root),
                patch.object(boost, "EVENING_REVIEW_REPORTS_DIR", primary),
                patch.object(boost, "_load_same_day_market_data") as live,
                patch.object(boost, "_fetch_concept_hist", return_value=[historical]) as history,
            ):
                reflection.save_json(primary / f"{previous}.json", {
                    "date": session, "market_data": {"date": session, "concepts": [{"name": "错位"}]},
                })
                actual, source, _ = boost.load_next_day_market_data(previous, now=CLOCK + timedelta(hours=18))
                self.assertEqual(source, "akshare_historical")
                self.assertEqual(actual["date"], previous)
                self.assertNotIn("错位", str(actual))
                live.assert_not_called()
                history.assert_called_once_with(previous)

                reflection.save_json(root / "data" / f"evening_review_{previous}.json", {
                    "market_data": {"date": previous, "concepts": [{"name": "同日"}, {"date": session, "name": "错位"}]},
                })
                actual, source, _ = boost.load_next_day_market_data(previous, now=CLOCK + timedelta(hours=18))
                self.assertEqual(source, "evening_review_report")
                self.assertEqual([concept["name"] for concept in actual["concepts"]], ["同日"])
                self.assertIsNone(boost.load_next_day_market_data(session, now=CLOCK + timedelta(hours=14))[0])
                live.assert_not_called()
                live.return_value = {"date": session, "index_data": {}, "spot_data": {}, "concepts": [historical]}
                self.assertEqual(boost.load_next_day_market_data(session, now=CLOCK + timedelta(hours=15))[1],
                                 "same_day_evening_sources")

    def test_same_day_collectors_quarantine_conflicting_or_stale_payloads(self):
        session = SESSION.isoformat()
        with (
            patch("evening_review.collect_index_data", return_value={"date": "2026-07-01", "indices": {"IDX": {"price": 1}}}),
            patch("evening_review.collect_spot_data", return_value={"source": "spot_provider_cache", "total": 100}),
            patch("evening_review.collect_concepts", return_value=[
                {"name": "样本", "date": session, "source": "mx_concept_boards"},
                {"name": "错位", "date": "2026-07-01", "source": "mx_concept_boards"},
            ]) as concepts,
        ):
            actual = boost._load_same_day_market_data(session, "dummy")
        self.assertEqual(actual["index_data"], {})
        self.assertEqual(actual["spot_data"], {})
        self.assertEqual([concept["name"] for concept in actual["concepts"]], ["样本"])
        self.assertEqual(concepts.call_args.kwargs["spot_lookup"], {})
        self.assertEqual(concepts.call_args.kwargs["market_date"], session)

    def test_historical_tier_three_never_queries_live_index(self):
        target = "2026-12-10"
        data = pd.DataFrame({"日期": ["2026-12-15", target], "涨跌幅": [99.0, 2.5]})
        provider = Mock()
        provider.get_index_data.return_value = SimpleNamespace(ok=True, data=[{"name": "实时指数"}])
        with (
            patch.object(boost, "get_provider", return_value=provider) as get_provider,
            patch.object(boost, "load_evening_review", return_value=None),
            patch.object(boost, "_load_same_day_market_data") as live,
            patch("akshare.stock_board_concept_name_em", return_value=pd.DataFrame({"板块名称": ["样本概念"]})),
            patch("akshare.stock_board_concept_hist_em", return_value=data) as concept_history,
        ):
            actual, source, quality = boost.load_next_day_market_data(target, now=datetime(2026, 12, 15, 19))
        live.assert_not_called()
        get_provider.assert_not_called()
        provider.get_index_data.assert_not_called()
        self.assertEqual((source, actual["date"], actual["index_data"], quality["index"]),
                         ("akshare_historical", target, {}, "none"))
        self.assertEqual(actual["concepts"][0]["change_pct"], 2.5)
        self.assertEqual(concept_history.call_args.kwargs["start_date"], "20261210")
        self.assertEqual(concept_history.call_args.kwargs["end_date"], "20261210")

    def test_review_extraction_covers_beijing_codes(self):
        self.assertEqual(boost.extract_mentioned_stocks("今日看 920821 则成电子", []), {"920821"})
        article = "留意430001和830001、921234、000001、300001、600001，排除0920821和9208210"
        concepts = [{"top_gainers": [{"code": "920822"}, {"code": "9208210"}]}]
        self.assertEqual(boost.extract_mentioned_stocks(article, concepts),
                         {"430001", "830001", "921234", "920822", "000001", "300001", "600001"})

    def test_report_uses_requested_date_and_marks_method_feedback(self):
        session = SESSION.isoformat()
        pair = {"review_date": "2026-07-01", "next_date": session, "domain_quality": {"concept": "high"}}
        eval_data = {"evaluation_date": "2026-07-03", "pairs_evaluated": 1, "overall_accuracy_score": 70,
                     "bias_patterns": ["确认承接后再判断延续"]}
        with TemporaryDirectory() as temp, patch.object(boost, "REVIEW_BOOST_REPORTS_DIR", Path(temp)):
            json_path, md_path = boost.save_review_boost("20260702", eval_data, "# 解盘能力提升报告 — 2026-07-03\n正文",
                                                        "fixture", [pair], True)
            report = json.loads(json_path.read_text(encoding="utf-8"))
            markdown = md_path.read_text(encoding="utf-8")
        self.assertTrue(report["valid"])
        self.assertEqual(report["date"], session)
        self.assertEqual(report["evaluation"]["evaluation_date"], session)
        self.assertEqual(report["feedback_scope"], reflection.FEEDBACK_SCOPE)
        self.assertTrue(markdown.startswith(f"# 解盘能力提升报告 — {session}\n"))
        self.assertNotIn("2026-07-03", markdown)
        self.assertIn("T+1 方法修正反馈", markdown)

    def test_boost_validity_rejects_rows_for_another_session(self):
        session = SESSION.isoformat()
        pair = {"review_date": "2026-07-01", "next_date": session, "domain_quality": {"concept": "high"}}
        payload = {"evaluation_date": session, "pairs_evaluated": 1, "overall_accuracy_score": 75, "bias_patterns": []}
        row = {"date": session, "theme": "样本", "actual_change_pct": 2.0, "reason_missed": "漏看承接"}
        for offset in (-2, -1, 0, 1, 2):
            row["date"] = (SESSION + timedelta(days=offset)).isoformat()
            raw = "```json\n" + json.dumps({**payload, "theme_misses": [row]}) + "\n```\n# 解盘能力提升报告"
            result, _, valid = boost.extract_eval_parts(raw, [pair])
            self.assertEqual(valid, offset == 0)
        with TemporaryDirectory() as temp, patch.object(boost, "REVIEW_BOOST_REPORTS_DIR", Path(temp)):
            path, markdown = boost.save_review_boost(session, result, "# stale", raw, [pair], True)
            saved = reflection.load_json(path, {})
            self.assertFalse(saved["valid"])
            self.assertNotIn("theme_misses", saved["evaluation"])
            self.assertNotIn("# stale", markdown.read_text(encoding="utf-8"))


class ReflectionInvariants(unittest.TestCase):
    def test_malformed_or_incomplete_json_never_yields_a_reflection(self):
        rng = random.Random(83068)
        valid = reflection_payload()
        for _ in range(220):
            payload = copy.deepcopy(valid)
            parent = rng.choice((payload, payload["pattern_update"], payload["memory_update"]))
            key = rng.choice(list(parent))
            if rng.getrandbits(1):
                parent.pop(key)
            else:
                parent[key] = rng.choice((None, [], {}, 0, float("nan"), float("inf")))
            raw = json.dumps(payload)
            self.assertIsNone(reflection._normalize_reflection_payload(reflection.parse_llm_object(raw)), raw)
        for raw in ('{"x": 2, "x": 3}', '{"x": 1e999}', '{} {}', '{"x": {"y": 2}', '[]', 'x {}', None):
            self.assertIsNone(reflection.parse_llm_object(raw), raw)
        raw = json.dumps(valid, ensure_ascii=False)
        fenced = '```json\n' + raw + '\n```'
        self.assertEqual(reflection._normalize_reflection_payload(reflection.parse_llm_object(fenced)), valid)
        self.assertIsNone(reflection._normalize_reflection_payload({**valid, "verdict": "MAJOR_MISS"}))

    def test_invalid_outputs_stay_out_of_learning_state(self):
        response = SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content='{"verdict": "CORRECT"}'))])
        client = Mock()
        client.chat.completions.create.return_value = response
        with patch.object(reflection.time, "sleep"):
            output = reflection.call_llm_json(
                client, "model", "prompt", reflection._normalize_reflection_payload,
                options={"timeout": 1}, temperature=0.3, attempts=3, retry_delay=2, label="fixture",
            )
        self.assertIsNone(output)
        self.assertEqual(client.chat.completions.create.call_count, 3)
        actual = {"date": SESSION.isoformat(), "close": 10.0, "pct_change": -5.0}
        record = {"timestamp": f"{SESSION} 10:00:00", "code": CODE, "name": "样本", "simulated_decision": "BUY"}
        for sample, attempts in ((record, 0), ({**record, "snapshot": {"price": 8.0}}, 3)):
            with self.subTest(attempts=attempts), TemporaryDirectory() as temp:
                root = Path(temp)
                data = root / "data"
                simulation = data / "intraday_simulation.json"
                reflection.save_json(simulation, [sample])
                original = simulation.read_bytes()
                client.reset_mock()
                manager = MagicMock()
                manager.__enter__.return_value = client
                with (
                    patch.multiple(reflection, BASE_DIR=root, DATA_DIR=data),
                    patch.object(reflection, "configure_logging"),
                    patch.object(reflection, "market_time", return_value=CLOCK + timedelta(hours=16)),
                    patch.object(reflection, "load_runtime_config", return_value={
                        "EVOLUTION_MEMORY_WRITE_FROZEN": False, "REFLECTION_LLM_MAX_RETRIES": 2,
                    }),
                    patch.object(reflection, "load_report_context", return_value={}),
                    patch("core.herd_signal_loader.load_herd_signal", return_value={}),
                    patch.object(reflection, "create_llm_client", return_value=manager),
                    patch.object(reflection, "get_provider"),
                    patch.object(reflection, "twin_dynamic_sleep"),
                    patch.object(reflection.time, "sleep"),
                    patch.object(reflection, "fetch_session_close", return_value=actual),
                ):
                    reflection.judge_day()
                self.assertEqual(client.chat.completions.create.call_count, attempts)
                self.assertEqual(reflection.load_json(simulation, []), [sample])
                self.assertEqual(simulation.read_bytes(), original)
                self.assertEqual({path.name for path in data.iterdir()},
                                 {"intraday_simulation.json", "settlement_ledger.json"})
                ledger = reflection.load_json(data / "settlement_ledger.json", {})
                self.assertEqual(set(ledger), {f"{SESSION}:{CODE}"})
                row = ledger[f"{SESSION}:{CODE}"]
                self.assertNotIn("verdict", row)
                self.assertEqual(row["t0"]["close"], actual["close"])
                if "snapshot" in sample:
                    self.assertIs(row["eval_eligible"], True)
                    self.assertEqual(row["t0"]["status"], "OK")
                    self.assertAlmostEqual(row["t0"]["return_pct"], 25.0)
                else:
                    self.assertIs(row["eval_eligible"], False)
                    self.assertEqual(row["t0"]["status"], "MISSING_OBSERVATION")
                    self.assertIsNone(row["t0"]["return_pct"])
                report = root / "reports" / "training_report" / f"training_report_{SESSION}.md"
                text = report.read_text(encoding="utf-8")
                self.assertIn("复盘成功: 0", text)
                self.assertNotIn("原始准确率", text)

    def test_verdict_override_severity_is_board_aware_and_bounded(self):
        rng = random.Random(83068)
        payload = reflection_payload()
        boards = (("600001", "A", 10), ("300001", "B", 20), ("920001", "C", 30), ("600001", "ST样本", 5))
        for _ in range(700):
            code, name, limit = rng.choice(boards)
            action, multiplier = rng.choice((("WAIT", 1.0), ("SELL", 1.5), ("BUY", -1.0), ("HOLD", -0.75)))
            change = rng.uniform(-1.5, 1.5) * limit
            ratio = change / limit * multiplier
            grade = "MAJOR" if ratio >= 0.8 else "CLEAR" if ratio >= 0.5 else "MILD" if ratio >= 0.3 else None
            suffix = "MISS" if change > 0 else "WRONG"
            result = reflection._apply_verdict_override(payload, action, change, code, name, date(2026, 7, 1))
            self.assertEqual(result["verdict"], f"{grade}_{suffix}" if grade else payload["verdict"])
            self.assertEqual(result["llm_verdict"], payload["verdict"])
            self.assertIn(result["verdict"], reflection.ALL_VERDICTS)
        for value in (None, True, "N/A", float("nan"), float("inf"), float("-inf")):
            self.assertIsNone(reflection._apply_verdict_override(payload, "WAIT", value, CODE))
        self.assertIsNone(reflection._apply_verdict_override({}, "WAIT", 9, CODE))
        self.assertEqual(payload["verdict"], "CORRECT")
        self.assertEqual(reflection._apply_verdict_override(payload, "WAIT", 3.0, CODE)["verdict"], "MILD_MISS")
        self.assertEqual(reflection._apply_verdict_override(payload, "HOLD", -4.0, CODE)["verdict"], "MILD_WRONG")

    def test_limit_uses_shared_board_rules_and_normalizes_fullwidth_st(self):
        pre_change = "2026-07-05T15:59:59+00:00"
        post_change = "2026-07-05T16:00:00+00:00"
        for code, name, expected in (
            ("920821", "样本", 30), ("830001", "样本", 30), ("430001", "样本", 30),
            ("300001", "*ST创业", 20), ("688001", "＊ＳＴ科创", 20), (CODE, "ＳＴ测试", 5), (CODE, "样本", 10),
        ):
            with self.subTest(code=code, name=name):
                self.assertEqual(reflection._get_limit_pct(code, name, pre_change), expected)
        with patch.object(reflection, "get_price_limit_pct", wraps=reflection.get_price_limit_pct) as shared:
            self.assertEqual(reflection._get_limit_pct(CODE, "＊ＳＴ测试", post_change), 10)
            shared.assert_called_once_with(CODE, "*ST测试", "2026-07-06")
        self.assertEqual(reflection._apply_verdict_override(reflection_payload(), "WAIT", 2, CODE, "ＳＴ测试",
                                                            pre_change)["verdict"], "MILD_MISS")

    def test_calibration_rerun_counts_each_beijing_observation_once(self):
        utc_after_midnight = datetime(2026, 7, 1, 16, 1, tzinfo=timezone.utc)
        earlier = {"timestamp": "2026-07-01 10:00:00", "code": CODE, "simulated_decision": "WAIT", "confidence": 60}
        today = {"timestamp": "2026-07-02 10:00:00", "code": CODE, "simulated_decision": "BUY", "confidence": 80}
        session = reflection.market_time(utc_after_midnight).date().isoformat()
        self.assertEqual(session, "2026-07-02")
        self.assertEqual(reflection._reflection_groups([earlier, today], utc_after_midnight), {CODE: [earlier]})
        with TemporaryDirectory() as temp:
            root = Path(temp)
            data = root / "data"
            reflection.save_json(data / f"simulation_archive_{session}.json", [earlier, today])
            with patch.object(reflection, "BASE_DIR", root), patch.object(reflection, "DATA_DIR", data):
                for pending in ([today], [today, today.copy()], []):
                    reflection.generate_report(session, {}, {}, pending)
                    calibration = reflection.load_json(data / "llm_calibration.json", {})
                    self.assertEqual(calibration["updated"], session)
                    self.assertEqual(calibration["stats"], {"total": 2, "avg_conf": 70.0, "dist": {
                        "BUY": 1, "HOLD": 0, "WAIT": 1, "SELL": 0,
                    }})

    def test_pattern_updates_use_final_verdict_and_preserve_legacy_metadata(self):
        payload = reflection_payload()
        for key in ("__v81_migrated__", "vol_spike_breakout" + "a" * 81, "vol_spike\n_breakout"):
            payload["pattern_update"] = {"should_update": True, "pattern_key": key}
            self.assertIsNone(reflection._normalize_reflection_payload(payload))
        payload["pattern_update"]["pattern_key"] = "vol_spike_breakout"
        normalized = reflection._normalize_reflection_payload(payload)
        actual = reflection._apply_verdict_override(normalized, "WAIT", 10, CODE)
        sim = {"timestamp": f"{SESSION} 10:00:00", "code": CODE, "simulated_decision": "WAIT"}
        with TemporaryDirectory() as temp, patch.object(reflection, "DATA_DIR", Path(temp)):
            path = Path(temp) / "pattern_library.json"
            reflection.save_json(path, {"__v81_migrated__": {"origin": "legacy"}})
            reflection.update_pattern_library(actual, sim)
            reflection.update_pattern_library(actual, sim)
            stored = reflection.load_json(path, {})
            self.assertEqual(stored["__v81_migrated__"], {"origin": "legacy"})
            entry = stored["vol_spike_breakout"]
            self.assertEqual((entry["total_calls"], entry["success_calls"]), (1, 0))
            self.assertEqual(entry["examples"][0]["raw_verdict"], "MAJOR_MISS")
            self.assertEqual(entry["feedback_scope"], reflection.FEEDBACK_SCOPE)
            path.write_text("{broken", encoding="utf-8")
            with self.assertRaises(ValueError):
                reflection.update_pattern_library(actual, sim)
            self.assertEqual(path.read_text(encoding="utf-8"), "{broken")

    def test_archive_keeps_other_sessions_and_survives_repeated_run(self):
        earlier = {"code": CODE, "timestamp": "2026-07-01 10:00:00"}
        completed = {"code": CODE, "timestamp": "2026-07-02 10:00:00"}
        later = {"code": CODE, "timestamp": "2026-07-03 10:00:00"}
        other = {"code": "600002", "timestamp": "2026-07-02 10:30:00"}
        with TemporaryDirectory() as temp, patch.object(reflection, "DATA_DIR", Path(temp)):
            source = Path(temp) / "intraday_simulation.json"
            source.write_text(json.dumps([earlier, {**completed, "snapshot": {"today_open": float("nan")}}, later, other]),
                              encoding="utf-8")
            expected = {**completed, "snapshot": {"today_open": None}}
            for _ in range(2):
                reflection._archive_reflections(source, SESSION.isoformat(), {CODE: ({}, {"date": SESSION.isoformat()})})
            self.assertEqual(reflection.load_json(source, []), [earlier, later, other])
            self.assertEqual(reflection.load_json(Path(temp) / f"simulation_archive_{SESSION.isoformat()}.json", []), [expected])

    def test_invalid_intraday_output_cannot_force_upgrade(self):
        for payload in (None, {}, {"action": "WAIT", "reason": "foo", "confidence": True},
                        {"action": "NOT BUY", "reason": "foo", "confidence": 80},
                        {"action": "BUY", "reason": "foo", "confidence": 101}):
            result = evolution._apply_intraday_discipline(
                evolution._intraday_response(payload), identity="fixture", repair_veto="", breakout_confirmed=True,
                pattern_warnings="", config={"BREAKOUT_FORCE_UPGRADE": True},
            )
            self.assertEqual((result["action"], result["confidence"]), ("WAIT", 0))

    def test_intraday_nonfinite_confidence_is_rejected_before_int_conversion(self):
        for raw in (float("nan"), float("inf"), float("-inf"), "NaN", 10**400, 70.5):
            with self.subTest(raw=raw):
                self.assertIsNone(evolution._intraday_response({"action": "BUY", "reason": "样本", "confidence": raw}))
        for literal in ("NaN", "Infinity", "-Infinity", "1e999"):
            text = f'{{"action":"BUY","reason":"样本","confidence":{literal},"evidence":{{"nested":true}}}}'
            self.assertIsNone(reflection.parse_llm_object(text))


class ImportInvariants(unittest.TestCase):
    def test_fresh_import_writes_no_files_or_logs(self):
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            base, cwd = directory / "base", directory / "cwd"
            base.mkdir()
            cwd.mkdir()
            probe = """
import logging, requests, sys
request = requests.Session.request
handlers = logging.getLogger().handlers[:]
import review_boost, self_reflection, evolution_daemon
assert requests.Session.request is request
assert logging.getLogger().handlers == handlers
assert 'core.myquant_bridge' not in sys.modules
assert 'core.mq_signal_handler' not in sys.modules
"""
            before = set(ROOT.rglob("*.log"))
            env = {**os.environ, "PYTHONPATH": str(ROOT), "STOCK_BASE_DIR": str(base), "PYTHONDONTWRITEBYTECODE": "1"}
            result = subprocess.run([sys.executable, "-B", "-c", probe], cwd=cwd, env=env,
                                    capture_output=True, text=True, timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((result.stdout, result.stderr), ("", ""))
            self.assertEqual(list(base.iterdir()), [])
            self.assertEqual(list(cwd.iterdir()), [])
            self.assertEqual(set(ROOT.rglob("*.log")), before)
