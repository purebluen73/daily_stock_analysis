import json
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

import review_boost as boost
import self_reflection as reflection
from core import mq_stock_ranker
from core.memory_guard import validate_pattern_library, validate_stock_memory


SESSION = date(2026, 8, 18)
CLOCK = reflection.market_time(datetime.combine(SESSION, datetime.min.time()))


def _valid_reflection(verdict="CORRECT", pattern_key="resistance_breakout", tag="independent_alpha"):
    return {
        "verdict": verdict,
        "report_verdict": "ALIGNED",
        "execution_alignment": "ALIGNED",
        "consistency": "一致",
        "profit_if_acted": "0%",
        "root_cause": "观察点后走势",
        "lesson": "按观察后走势归因",
        "report_error_reason": "none",
        "execution_error_reason": "none",
        "pattern_update": {"should_update": bool(pattern_key), "pattern_key": pattern_key},
        "memory_update": {"should_update": bool(tag), "tag": tag, "note": "测试备注" if tag else ""},
    }


class EvolutionFreezeTests(unittest.TestCase):
    def test_freeze_flag_defaults_true_and_respects_explicit_override(self):
        with patch.dict("os.environ", {}, clear=True):
            self.assertTrue(reflection.EVOLUTION_MEMORY_WRITE_FROZEN)
            self.assertTrue(reflection.is_evolution_memory_write_frozen())
            self.assertTrue(reflection.is_evolution_memory_write_frozen({}))
            self.assertTrue(reflection.is_evolution_memory_write_frozen({"EVOLUTION_MEMORY_WRITE_FROZEN": "invalid"}))
            self.assertFalse(reflection.is_evolution_memory_write_frozen({"EVOLUTION_MEMORY_WRITE_FROZEN": "false"}))
            self.assertFalse(reflection.is_evolution_memory_write_frozen({"EVOLUTION_MEMORY_WRITE_FROZEN": "0"}))
            self.assertFalse(reflection.is_evolution_memory_write_frozen({"EVOLUTION_MEMORY_WRITE_FROZEN": False}))
            self.assertTrue(reflection.is_evolution_memory_write_frozen({"EVOLUTION_MEMORY_WRITE_FROZEN": "true"}))
        with patch.dict("os.environ", {"EVOLUTION_MEMORY_WRITE_FROZEN": "false"}, clear=True):
            self.assertFalse(reflection.is_evolution_memory_write_frozen({}))

    def test_judge_day_freezes_long_term_memory_by_default_and_writes_report(self):
        sims = [{
            "timestamp": "2026-08-18 10:30:00",
            "code": "603773",
            "name": "样本A",
            "simulated_decision": "WAIT",
            "confidence": 75,
            "snapshot": {"price": 20.0, "vol_ratio": 1.2},
        }]
        actual = {"date": "2026-08-18", "close": 19.488, "pct_change": 7.19}
        for freeze_cfg, expect_written in (({}, False), ({"EVOLUTION_MEMORY_WRITE_FROZEN": "false"}, True)):
            with self.subTest(freeze_cfg=freeze_cfg), TemporaryDirectory() as temp:
                root = Path(temp)
                data_dir = root / "data"
                data_dir.mkdir()
                sim_path = data_dir / "intraday_simulation.json"
                reflection.save_json(sim_path, sims)
                with (
                    patch.object(reflection, "BASE_DIR", root),
                    patch.object(reflection, "DATA_DIR", data_dir),
                    patch.object(reflection, "configure_logging"),
                    patch.object(reflection, "market_time", return_value=CLOCK + timedelta(hours=23)),
                    patch.object(reflection, "load_runtime_config", return_value=freeze_cfg),
                    patch.object(reflection, "create_llm_client", return_value=MagicMock()),
                    patch.object(reflection, "get_provider"),
                    patch.object(reflection, "load_report_context", return_value={}),
                    patch.object(reflection, "twin_dynamic_sleep"),
                    patch.object(reflection, "fetch_session_close", return_value=actual),
                    patch.object(reflection, "llm_reflect_trajectory", return_value=_valid_reflection()),
                    patch.dict("os.environ", {}, clear=True),
                ):
                    reflection.judge_day()

                self.assertEqual((data_dir / "pattern_library.json").exists(), expect_written)
                self.assertEqual((data_dir / "stock_memory.json").exists(), expect_written)
                self.assertEqual((data_dir / "llm_calibration.json").exists(), expect_written)
                report_path = root / "reports" / "training_report" / "training_report_2026-08-18.md"
                self.assertTrue(report_path.is_file())
                report_text = report_path.read_text(encoding="utf-8")
                self.assertIn("603773", report_text)
                self.assertIn("判定: CORRECT", report_text)
                if expect_written:
                    self.assertIn("长期记忆写入状态**: 已启用", report_text)
                else:
                    self.assertIn("已冻结 [S2-D REVERSIBLE]", report_text)
                self.assertEqual(reflection.load_json(sim_path, []), [])
                archive_path = data_dir / "simulation_archive_2026-08-18.json"
                self.assertEqual(len(reflection.load_json(archive_path, [])), 1)

    def test_direct_helpers_respect_explicit_freeze_and_env(self):
        ref = _valid_reflection()
        sim = {"timestamp": "2026-08-18 10:30:00", "code": "600001", "name": "样本", "simulated_decision": "BUY", "confidence": 80}
        actual = {"date": "2026-08-18", "close": 10.5, "pct_change": 5.0}
        with TemporaryDirectory() as temp, patch.object(reflection, "DATA_DIR", Path(temp)):
            reflection.update_pattern_library(ref, sim, frozen=True)
            reflection.update_stock_memory(ref, sim, actual, frozen=True)
            self.assertFalse((Path(temp) / "pattern_library.json").exists())
            self.assertFalse((Path(temp) / "stock_memory.json").exists())
            with patch.dict("os.environ", {"EVOLUTION_MEMORY_WRITE_FROZEN": "true"}):
                reflection.update_pattern_library(ref, sim)
                reflection.update_stock_memory(ref, sim, actual)
                self.assertFalse((Path(temp) / "pattern_library.json").exists())
                self.assertFalse((Path(temp) / "stock_memory.json").exists())


class ReflectionDefectFixTests(unittest.TestCase):
    def test_f01_post_observation_override_fixes_wait_false_penalties(self):
        base = _valid_reflection(verdict="CORRECT")
        # 2026-08-18 603773: prior close -> close +7.19%, 10:30 -> close -2.56%
        legacy_603773 = reflection._apply_verdict_override(base, "WAIT", 7.18729, "603773", "", "2026-08-18")
        fixed_603773 = reflection._apply_verdict_override(
            base, "WAIT", 7.18729, "603773", "", "2026-08-18", obs_price=10.2647, close_price=10.0021
        )
        self.assertEqual(legacy_603773["verdict"], "CLEAR_MISS")
        self.assertEqual(fixed_603773["verdict"], "CORRECT")

        # 2026-08-19 600313: prior close -> close +5.16%, 10:30 -> close -4.42%
        legacy_600313 = reflection._apply_verdict_override(base, "WAIT", 5.16224, "600313", "", "2026-08-19")
        fixed_600313 = reflection._apply_verdict_override(
            base, "WAIT", 5.16224, "600313", "", "2026-08-19", obs_price=10.4628, close_price=10.0
        )
        self.assertEqual(legacy_600313["verdict"], "CLEAR_MISS")
        self.assertEqual(fixed_600313["verdict"], "CORRECT")

        # Post-obs BUY reversal that still closed slightly positive vs prior close
        buy_fade = reflection._apply_verdict_override(
            base, "BUY", 0.17, "600001", "", "2026-08-19", obs_price=10.60, close_price=10.017
        )
        self.assertEqual(buy_fade["verdict"], "CLEAR_WRONG")

        # Invalid obs_price falls back safely to pct_change
        fallback = reflection._apply_verdict_override(
            base, "WAIT", 7.18729, "603773", "", "2026-08-18", obs_price=0.0, close_price=10.0
        )
        self.assertEqual(fallback["verdict"], "CLEAR_MISS")

    def test_f02_pattern_library_idempotent_past_ten_observations(self):
        key = "resistance_breakout"
        sample = _valid_reflection(verdict="CORRECT", pattern_key=key, tag="")
        sims = [
            {
                "code": "600000",
                "timestamp": (CLOCK + timedelta(hours=10, minutes=i)).isoformat(),
                "simulated_decision": "BUY",
                "confidence": 80,
            }
            for i in range(15)
        ]
        with TemporaryDirectory() as temp, patch.object(reflection, "DATA_DIR", Path(temp)):
            path = Path(temp) / "pattern_library.json"
            for sim in [*sims, sims[0], sims[3], sims[14]]:
                reflection.update_pattern_library(sample, sim, frozen=False)
            lib = reflection.load_json(path, {})
            valid, reason = validate_pattern_library(lib)
            self.assertTrue(valid, reason)
            self.assertEqual(lib[key]["total_calls"], 15)
            self.assertEqual(lib[key]["success_calls"], 15)
            self.assertEqual(len(lib[key]["examples"]), 10)
            self.assertLessEqual(len(lib[key]["seen_keys"]), reflection.PATTERN_DEDUP_CAP)

    def test_f03_calibration_schema_matches_mq_ranker_without_fabricating_accuracy(self):
        sims = [{"timestamp": "2026-08-18 10:30:00", "code": "600001", "simulated_decision": "WAIT", "confidence": 65}]
        with TemporaryDirectory() as temp:
            root = Path(temp)
            data_dir = root / "data"
            data_dir.mkdir()
            with patch.object(reflection, "BASE_DIR", root), patch.object(reflection, "DATA_DIR", data_dir):
                reflection.generate_report("2026-08-18", {}, {}, sims, frozen=False)
            cal_path = data_dir / "llm_calibration.json"
            payload = reflection.load_json(cal_path, {})
            for field in ("buy_accuracy", "sell_accuracy", "recent_buy_accuracy"):
                self.assertIn(field, payload)
                self.assertIsNone(payload[field])
            stats = mq_stock_ranker._load_calibration_stats(cal_path)
            self.assertEqual(stats["total"], 1)
            self.assertEqual(stats["avg_conf"], 65.0)
            self.assertIsNone(stats["buy_accuracy"])
            self.assertEqual(mq_stock_ranker._percent(stats["buy_accuracy"]), "N/A")
            self.assertEqual(mq_stock_ranker._percent(stats["sell_accuracy"]), "N/A")
            self.assertEqual(mq_stock_ranker._percent(stats["recent_buy_accuracy"]), "N/A")


class ReviewBoostFixTests(unittest.TestCase):
    def test_b01_article_stocks_prioritized_and_empty_article_isolated(self):
        self.assertEqual(boost.extract_mentioned_stocks("", [{"top_gainers": [{"code": "600000"}]}]), set())
        self.assertEqual(boost.extract_mentioned_stocks("  \n ", [{"top_gainers": [{"code": "600000"}]}]), set())

        def market(session, concepts=()):
            return {
                "date": session, "concepts": list(concepts), "spot_data": {"source": "spot_em", "total": 4000},
                "index_data": {"source": "index_sina", "turnover_total": 100, "indices": {
                    "SH000001": {"price": 3000, "amount": 40}, "SZ399001": {"price": 10000, "amount": 60},
                    "SZ399006": {"price": 2000},
                }},
            }

        def actual(session, _):
            return market(session), "test", {"index": "high", "spot": "high"}

        # Case 1: 33 codes in article (30 000xxx + 600519/688981/920001)
        collection = [str(1 + i).zfill(6) for i in range(30)] + ["600519", "688981", "920001"]
        body = " ".join(collection)
        with (
            patch.object(boost, "load_evening_review", lambda d: {"article": body, "meta": {}, "market_data": market(d)}),
            patch.object(boost, "load_next_day_market_data", actual),
            patch.object(boost, "_stock_evidence", lambda a, codes, deadline: {code: {"change_pct": 1.0} for code in codes}),
        ):
            pairs = boost.build_eval_pairs(date(2026, 10, 8))
        self.assertEqual(len(pairs), 3)
        self.assertTrue(all(p["next_date"] <= "2026-10-08" for p in pairs))
        self.assertEqual(len(pairs[0]["prediction"]["mentioned_stocks"]), 33)
        for code in ("600519", "688981", "920001"):
            self.assertIn(code, pairs[0]["stock_t1"])

        # Case 2: 3 article stocks (600519/688981/920001) + 30 000xxx board gainers
        board_gainers = [{"code": str(1 + i).zfill(6), "name": f"样本{i}"} for i in range(30)]
        boards = [{"name": "AI", "top_gainers": board_gainers}]
        with (
            patch.object(
                boost,
                "load_evening_review",
                lambda d: {
                    "article": "重点关注 600519、688981 和 920001。",
                    "meta": {},
                    "market_data": market(d, boards),
                },
            ),
            patch.object(boost, "load_next_day_market_data", actual),
            patch.object(boost, "_stock_evidence", lambda a, codes, deadline: {code: {"change_pct": 1.0} for code in codes}),
        ):
            pairs = boost.build_eval_pairs(date(2026, 7, 2))
        pred = pairs[0]["prediction"]
        self.assertEqual(pred["mentioned_stocks"], ["600519", "688981", "920001"])
        self.assertEqual(len(pred["board_stocks"]), 27)
        self.assertEqual(len(pairs[0]["stock_t1"]), 30)
        for code in ("600519", "688981", "920001"):
            self.assertIn(code, pairs[0]["stock_t1"])

        # Case 3: Empty article must not leak board gainers into stock_t1 or mentioned_stocks
        with (
            patch.object(
                boost,
                "load_evening_review",
                lambda d: {"article": "", "meta": {}, "market_data": market(d, boards)},
            ),
            patch.object(boost, "load_next_day_market_data", actual),
            patch.object(boost, "_stock_evidence", lambda a, codes, deadline: {code: {"change_pct": 1.0} for code in codes}),
        ):
            empty_pairs = boost.build_eval_pairs(date(2026, 7, 2))
        self.assertEqual(empty_pairs[0]["prediction"]["mentioned_stocks"], [])
        self.assertEqual(empty_pairs[0]["prediction"]["board_stocks"], [])
        self.assertEqual(empty_pairs[0]["stock_t1"], {})

    def test_b02_rejects_ungrounded_perfect_and_zero_hit_high_scores(self):
        pair = {
            "review_date": "2026-07-01",
            "next_date": "2026-07-02",
            "domain_quality": {"index": "high", "spot": "high", "concept": "high", "stock": "high"},
            "stock_t1": {"600519": {"change_pct": 2.0}},
            "missed_stocks": {},
        }
        base = {"evaluation_date": "2026-07-02", "pairs_evaluated": 1, "bias_patterns": []}
        # Exact B02 counterexample: 100 score with zero detail rows
        self.assertFalse(boost.validate_eval_data({**base, "overall_accuracy_score": 100}, [pair]))
        # 100 score with a False hit row
        self.assertFalse(boost.validate_eval_data({
            **base,
            "overall_accuracy_score": 100,
            "theme_hits": [{"date": "2026-07-01", "theme": "AI", "predicted_direction": "延续", "actual_change_pct": -1.0, "hit": False}],
        }, [pair]))
        # 100 score with a True hit row AND a theme miss
        self.assertFalse(boost.validate_eval_data({
            **base,
            "overall_accuracy_score": 100,
            "theme_hits": [{"date": "2026-07-01", "theme": "AI", "predicted_direction": "延续", "actual_change_pct": 2.0, "hit": True}],
            "theme_misses": [{"date": "2026-07-02", "theme": "芯片", "actual_change_pct": 3.0, "reason_missed": "漏判"}],
        }, [pair]))
        # 85 score when all supplied rows are False
        self.assertFalse(boost.validate_eval_data({
            **base,
            "overall_accuracy_score": 85,
            "stock_hits": [{"date": "2026-07-01", "code": "600519", "name": "茅台", "actual_change_pct": -2.0, "hit": False}],
        }, [pair]))
        # Valid 100 score with positive hit row and no misses
        self.assertTrue(boost.validate_eval_data({
            **base,
            "overall_accuracy_score": 100,
            "theme_hits": [{"date": "2026-07-01", "theme": "AI", "predicted_direction": "延续", "actual_change_pct": 2.0, "hit": True}],
        }, [pair]))


if __name__ == "__main__":
    unittest.main()
