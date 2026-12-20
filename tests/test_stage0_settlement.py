"""Offline settlement through judge_day, with isolated storage and synthetic clocks."""

import json
import unittest
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd

import self_reflection as sr


def sim(day="2026-09-30", code="600001", price=10, clock="10:00", action="WAIT", **fields):
    return {"timestamp": f"{day} {clock}:00", "code": code, "simulated_decision": action,
            "snapshot": {"price": price}, **fields}


def report(**changes):
    stock = {"code": "600001", "final_decision": "WAIT", "trade_style": "test", "reason": "ok",
             "wyckoff_phase": "A", "scenarios": {"primary": "a", "secondary": "b", "circuit_breaker": "c"}}
    return {"trade_date": "2026-10-08", "generated_at": "2026-09-30T20:00:00+08:00",
            "status": "valid", "report_type": "watchlist", "stocks": {"600001": stock}, **changes}


class SettlementTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.data = self.root / "data"
        self.pending = self.data / "intraday_simulation.json"
        self.path = self.data / "settlement_ledger.json"
        self.context = {}
        self.config = {}
        self.now = datetime(2026, 9, 30, 16, tzinfo=sr.MARKET_TZ)
        self.prices = {}
        self.enterContext(patch.multiple(sr, BASE_DIR=self.root, DATA_DIR=self.data))
        for name in ("configure_logging", "twin_dynamic_sleep", "send_telegram_document"):
            self.enterContext(patch.object(sr, name))
        self.enterContext(patch.object(sr, "load_runtime_config", return_value=self.config))
        self.enterContext(patch.object(sr, "load_report_context", return_value=self.context))
        self.enterContext(patch.object(sr, "market_time", side_effect=lambda value=None: self.now if value is None
                                       else value.astimezone(sr.MARKET_TZ) if value.tzinfo
                                       else value.replace(tzinfo=sr.MARKET_TZ)))
        self.client = self.enterContext(patch.object(sr, "create_llm_client", return_value=MagicMock()))
        self.real_trajectory = sr.llm_reflect_trajectory
        self.llm = self.enterContext(patch.object(sr, "llm_reflect_trajectory", return_value={
            **dict.fromkeys(sr.REFLECTION_TEXT, "none"), "verdict": "CORRECT", "report_verdict": "ALIGNED",
            "execution_alignment": "ALIGNED", "eval_eligible": True,
            "pattern_update": {"should_update": True, "pattern_key": "resistance_breakout"},
            "memory_update": {"should_update": True, "tag": "independent_alpha", "note": "ok"},
        }))
        self.provider = self.enterContext(patch.object(sr, "get_provider")).return_value
        self.provider.fetch_hist.side_effect = self.history

    def history(self, code, start, end, *, adjust="qfq"):
        frame = pd.DataFrame([{"date": day, "close": price, "pct_chg": 9, "volume": 1}
                              for day, price in self.prices.items()])
        return SimpleNamespace(ok=True, stale=False, data=frame)

    def run_day(self, day="2026-09-30", hour=16):
        self.now = datetime.fromisoformat(day).replace(hour=hour, tzinfo=sr.MARKET_TZ)
        sr.judge_day()
        return sr.load_json(self.path, {})

    def text(self, day="2026-09-30"):
        return (self.root / "reports" / "training_report" / f"training_report_{day}.md").read_text()

    def assert_no_learning(self):
        for name in ("stock_memory", "pattern_library", "llm_calibration"):
            self.assertFalse((self.data / f"{name}.json").exists(), name)

    def test_same_symbol_multiple_sessions_representative_and_missing_r(self):
        sr.save_json(self.pending, [sim("2026-10-08"), sim(price=12, clock="11:00"),
                                    sim(action="BUY", price=7, clock="09:45"), sim(), sim()])
        self.prices.update({"2026-09-30": 9, "2026-10-08": 11})
        rows = self.run_day("2026-10-08")
        self.assertEqual(set(rows), {"2026-09-30:600001", "2026-10-08:600001"})
        first, second = rows["2026-09-30:600001"], rows["2026-10-08:600001"]
        self.assertTrue(first["first_day"] and first["eval_eligible"])
        self.assertAlmostEqual(first["t0"]["return_pct"], -10)
        self.assertEqual(first["t0"]["obs_price"], 10)
        self.assertEqual(first["report_verdict"], "MISSING")
        self.assertFalse(second["first_day"] or second["eval_eligible"])
        self.assertEqual(second["report_verdict"], "MISSING")
        self.assertIn("复盘成功: 1", self.text("2026-10-08"))
        self.assertEqual(rows, self.run_day("2026-10-08"))

    def test_no_llm_and_no_pending_still_backfills_exact_sessions(self):
        self.client.side_effect = RuntimeError("offline")
        sr.save_json(self.pending, [sim()])
        self.prices.update({"2026-09-30": 9, "2026-10-09": 99, "2026-10-14": 14})
        key = "2026-09-30:600001"
        row = self.run_day()[key]
        self.assertAlmostEqual(row["t0"]["return_pct"], -10)
        self.assertEqual(row["t1"]["date"], "2026-10-08")
        self.assertEqual(row["t5"]["date"], "2026-10-14")
        self.assertIsNone(row["t5"]["close"])
        self.pending.unlink(missing_ok=True)
        self.assertIsNone(self.run_day("2026-10-14", 14)[key]["t5"]["close"])
        row = self.run_day("2026-10-14")[key]
        self.assertIsNone(row["t1"]["close"])
        self.assertEqual(row["t5"]["close"], 14)
        self.prices["2026-10-08"] = 12
        self.assertEqual(self.run_day("2026-10-15")[key]["t1"]["close"], 12)

    def test_missing_close_retry_and_uncomputable_observation(self):
        sr.save_json(self.pending, [sim(), sim(code="600002", price=None)])
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        rows = self.run_day()
        self.assertFalse(rows["2026-09-30:600001"]["eval_eligible"])
        self.assert_no_learning()
        self.prices["2026-09-30"] = 11
        rows = self.run_day()
        self.assertTrue(rows["2026-09-30:600001"]["eval_eligible"])
        bad = rows["2026-09-30:600002"]
        self.assertFalse(bad["eval_eligible"])
        self.assertIsNone(bad["t0"]["return_pct"])
        self.assertEqual(bad["t0"]["status"], "MISSING_OBSERVATION")
        self.assertIn("复盘成功: 1", self.text())
        self.assertEqual(set(sr.load_json(self.data / "stock_memory.json", {})), {"600001"})

    def test_report_target_and_generation_are_distinct(self):
        sr.save_json(self.data / "simulation_archive_2026-09-30.json", [sim(code="600099")])
        self.prices["2026-10-08"] = 10
        for i, (item, valid) in enumerate([
            (report(), True), (report(trade_date="2026-09-30"), True),
            (report(trade_date="2026-10-09"), False), (report(trade_date="2026-09-29"), False),
            (report(generated_at="2026-09-29 18:00:00"), False),
            (report(generated_at="2026-10-08 10:01:00"), False),
            (report(generated_at="2026-09-30"), False), (report(status="invalid"), False),
            (report(stocks={"600001": {"code": "600002"}}), False),
            (report(stocks={"600002": {"code": "600002"}}), False),
            (report(stocks={}), False), (None, False),
        ]):
            with self.subTest(i=i):
                self.path.unlink(missing_ok=True)
                self.context.update(latest={"watchlist": item}, history={"watchlist": [
                    {"report_id": "2026-10-08_watchlist_digest", "status": "valid",
                     "generated_at": "2026-09-30 20:00:00"}]})
                sr.save_json(self.pending, [sim("2026-10-08")])
                row = self.run_day("2026-10-08")["2026-10-08:600001"]
                self.assertEqual(row["eval_eligible"], valid)
                self.assertEqual(row["report_verdict"], "ALIGNED" if valid else "MISSING")

    def test_defense_is_sticky_and_never_learns(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.prices["2026-09-30"] = 10
        sr.save_json(self.pending, [sim(eval_eligible=False), sim(code="600002", run_quality="DEGRADED_DEFENSE"),
                                    sim(code="600003", run_quality="STALE")])
        rows = self.run_day()
        self.assertEqual(len(rows), 3)
        self.assertTrue(all(not row["eval_eligible"] for row in rows.values()))
        self.assertIn("RUN_QUALITY=DEGRADED_DEFENSE", self.text())
        self.assertNotIn("原始准确率", self.text())
        sr.save_json(self.pending, [sim(eval_eligible=True)])
        self.assertFalse(self.run_day()["2026-09-30:600001"]["eval_eligible"])
        self.assert_no_learning()

    def test_nested_defense_and_mixed_calibration(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.prices["2026-09-30"] = 10
        bad = [
            {"snapshot": {"price": 10, "eval_eligible": False}},
            {"context_fingerprint": {"run_quality": "DEGRADED"}},
            {"report_context_fingerprint": {"quote_status": "QUOTE_STALE_BLOCKED"}},
            {"index_data": {}}, {"meta": {"stale": True}},
            {"market_data": {"eval_eligible": False}}, {"quality_gate_passed": False},
            {"meta": {"run_quality": "DEGRADED_DEFENSE"}},
            {"market_data": {"index_data": {"indices": {}}}},
            {"actual": {"spot_data": {"stale": True}}}, {"prediction": {"eval_eligible": False}},
            {"data_quality": {"degraded_mode": True, "quality_gate_passed": True}},
            {"freshness_status": "STALE"}, {"run_state": "DEGRADED"},
            {"quote_status": "QUOTE_STALE_BLOCKED"}, {"domain_quality": {"index": "none", "stock": "high"}},
        ]
        sr.save_json(self.pending, [sim()] + [sim(code=f"{600010+i:06d}", **fields) for i, fields in enumerate(bad)])
        rows = self.run_day()
        self.assertEqual([key for key in rows if rows[key]["eval_eligible"]], ["2026-09-30:600001"])
        self.assertEqual(self.llm.call_count, 1)
        self.assertEqual(sr.load_json(self.data / "llm_calibration.json", {})["stats"]["total"], 1)
        self.assertEqual(set(sr.load_json(self.data / "stock_memory.json", {})), {"600001"})

    def test_reject_wrong_stale_and_suspended_closes(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        day = "2026-09-30"
        sr.save_json(self.pending, [sim()])
        for changes in ({"code": "600002"}, {"volume": 0}, {"date": "2026-09-29"}, {"date": "2026-10-08"},
                        {"close": True}, {"close": float("nan")}, {"close": -1}, {"eval_eligible": False}):
            with self.subTest(changes=changes):
                self.path.unlink(missing_ok=True)
                sr.save_json(self.pending, [sim()])
                frame = pd.DataFrame([{"date": day, "close": 11, "volume": 1, **changes}])
                self.provider.fetch_hist.side_effect = None
                self.provider.fetch_hist.return_value = SimpleNamespace(ok=True, stale=False, data=frame)
                row = self.run_day()[f"{day}:600001"]
                self.assertIsNone(row["t0"]["close"])
                self.assertFalse(row["eval_eligible"])
                self.assert_no_learning()
        self.provider.fetch_hist.side_effect = self.history
        self.prices[day] = 10
        self.assertFalse(self.run_day()[f"{day}:600001"]["eval_eligible"])
        self.assert_no_learning()

    def test_archive_backfill_and_concurrent_merge(self):
        self.prices.update({"2026-09-30": 11, "2026-10-08": 12, "2026-10-14": 14})
        sr.save_json(self.pending, [sim()])
        first = self.run_day()
        self.assertEqual(sr.load_json(self.pending, []), [])
        self.assertEqual(self.run_day(), first)
        self.assertEqual(self.llm.call_count, 1)

        def other_writer(code, start, end, *, adjust):
            # A concurrent writer commits between the first read and the price merge.
            with sr.lock_data_directory(self.data):
                state = sr.load_json(self.path, {})
                state["2026-09-30:600002"] = state["2026-09-30:600001"]
                sr.save_json(self.path, state)
            return self.history(code, start, end, adjust=adjust)

        self.provider.fetch_hist.side_effect = other_writer
        rows = self.run_day("2026-10-14")
        self.assertEqual(set(rows), {"2026-09-30:600001", "2026-09-30:600002"})
        self.assertEqual(rows["2026-09-30:600001"]["t5"]["close"], 14)
        self.assertIsNone(rows["2026-09-30:600002"]["t5"]["close"])
        self.assertEqual(self.llm.call_count, 1)

    def test_unknown_first_day_and_future_are_not_eligible(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.prices["2026-09-30"] = 10
        sr.save_json(self.pending, [sim(), sim("2026-10-01"), sim("2026-10-08"), sim(clock="15:01")])
        (self.data / "simulation_archive_2026-09-29.json").write_text("[")
        self.assertEqual(self.run_day(hour=14), {})
        rows = self.run_day()
        self.assertEqual(set(rows), {"2026-09-30:600001"})
        self.assertFalse(rows["2026-09-30:600001"]["first_day"])
        self.assertFalse(rows["2026-09-30:600001"]["eval_eligible"])
        self.assert_no_learning()

    def test_report_defense_even_on_first_day_and_missing_snapshot(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.context["latest"] = {"watchlist": report(eval_eligible=False)}
        self.prices["2026-10-08"] = 10
        missing = sim("2026-10-08", code="600002")
        del missing["snapshot"]
        sr.save_json(self.pending, [sim("2026-10-08"), missing])
        rows = self.run_day("2026-10-08")
        self.assertFalse(rows["2026-10-08:600001"]["eval_eligible"])
        self.assertEqual(rows["2026-10-08:600001"]["report_verdict"], "MISSING")
        self.assertIn("600002 F01=MISSING_OBSERVATION", self.text("2026-10-08"))
        self.assert_no_learning()

    def test_bad_llm_cannot_remove_or_invent_evidence(self):
        self.llm.side_effect = RuntimeError("offline")
        self.prices["2026-09-30"] = 11
        sr.save_json(self.pending, [sim()])
        rows = self.run_day()
        row = rows["2026-09-30:600001"]
        self.assertAlmostEqual(row["t0"]["return_pct"], 10)
        self.assertNotIn("verdict", row)
        self.assertEqual(row["report_verdict"], "MISSING")
        self.assert_no_learning()

    def test_pending_changed_during_reflection_cannot_be_scored(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.prices["2026-09-30"] = 11
        sr.save_json(self.pending, [sim()])

        def concurrent_change(*args):
            with sr.lock_data_directory(self.data):
                sr.save_json(self.pending, [sim(eval_eligible=False)])
            return self.llm.return_value

        self.llm.side_effect = concurrent_change
        row = self.run_day()["2026-09-30:600001"]
        self.assertFalse(row["eval_eligible"])
        self.assertNotIn("verdict", row)
        self.assert_no_learning()
        self.assertEqual(sr.load_json(self.pending, []), [sim(eval_eligible=False)])

    def test_stable_report_and_no_calendar_guess(self):
        self.prices["2026-12-31"] = 11
        sr.save_json(self.pending, [sim("2026-12-31")])
        row = self.run_day("2026-12-31")["2026-12-31:600001"]
        self.assertIsNone(row["t1"]["date"])
        self.assertIsNone(row["t5"]["date"])
        original = self.text("2026-12-31")
        self.run_day("2026-12-31")
        self.assertEqual(original, self.text("2026-12-31"))

    def test_missing_report_after_prior_session_blocks_even_if_llm_would_approve(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        sr.save_json(self.data / "simulation_archive_2026-09-30.json", [sim()])
        sr.save_json(self.pending, [sim("2026-10-08")])
        self.prices["2026-10-08"] = 11
        row = self.run_day("2026-10-08")["2026-10-08:600001"]
        self.assertFalse(row["eval_eligible"])
        self.assertEqual(row["report_verdict"], "MISSING")
        self.llm.assert_not_called()
        self.assert_no_learning()

    def test_defensive_single_symbol_and_stale_provider(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.prices["2026-09-30"] = 11
        sr.save_json(self.pending, [sim(code="900901", eval_eligible=False), sim(run_quality="DEGRADED_DEFENSE"),
                                    sim(code="600003")])
        self.provider.fetch_hist.side_effect = lambda code, start, end, *, adjust: SimpleNamespace(
            ok=True, stale=code == "600003", data=self.history(code, start, end, adjust=adjust).data)
        rows = self.run_day()
        self.assertEqual(len(rows), 3)
        self.assertTrue(all(row["eval_eligible"] is False for row in rows.values()))
        self.assertIsNone(rows["2026-09-30:600003"]["t0"]["close"])
        self.assert_no_learning()
        self.llm.assert_not_called()

    def test_t0_retry_without_simulation_or_llm(self):
        sr.save_json(self.pending, [sim()])
        self.assertFalse(self.run_day()["2026-09-30:600001"]["eval_eligible"])
        self.pending.unlink()
        self.prices["2026-09-30"] = 10.5
        self.prices["2026-10-08"] = 11
        row = self.run_day("2026-10-08")["2026-09-30:600001"]
        self.assertAlmostEqual(row["t0"]["return_pct"], 5)
        self.assertEqual(row["t1"]["close"], 11)
        self.assertTrue(row["eval_eligible"])
        self.assert_no_learning()
        self.llm.assert_not_called()

    def test_mixed_snapshot_keeps_real_observation_and_locks_stale(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.prices["2026-09-30"] = 11
        stale = sim(clock="09:31", run_quality="STALE")
        del stale["snapshot"]
        good = sim(action="BUY")
        sr.save_json(self.pending, [stale, good])
        key = "2026-09-30:600001"
        row = self.run_day()[key]
        self.assertEqual(row["t0"]["observed_at"], good["timestamp"])
        self.assertAlmostEqual(row["t0"]["return_pct"], 10)
        self.assertEqual(row["run_quality"], "DEGRADED_DEFENSE")
        self.assertFalse(row["eval_eligible"])
        self.assertEqual(sr.load_json(self.pending, []), [stale, good])
        sr.save_json(self.pending, [good])
        self.assertEqual(self.run_day()[key], row)
        self.llm.assert_not_called()
        self.assert_no_learning()

    def test_late_stale_without_snapshot_revokes_existing_score(self):
        self.prices["2026-09-30"] = 11
        sr.save_json(self.pending, [sim(), sim(code="600002")])
        previous = self.run_day()
        self.assertTrue(all(row["eval_eligible"] and row["verdict"] for row in previous.values()))
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.llm.reset_mock()
        stale = sim(clock="10:30", freshness_status="STALE", snapshot=None)
        sr.save_json(self.pending, [sim(), stale, {**stale, "code": "600002"}])
        rows = self.run_day()
        for key, row in rows.items():
            self.assertEqual(row["t0"], previous[key]["t0"])
            self.assertFalse(row["eval_eligible"])
            self.assertNotIn("verdict", row)
        sr.save_json(self.pending, [sim(), sim(code="600002")])
        self.assertEqual(self.run_day(), rows)
        self.llm.assert_not_called()
        self.assert_no_learning()

    def test_malformed_sibling_stays_pending_after_valid_archive(self):
        self.prices["2026-09-30"] = 11
        missing = sim(clock="09:40", snapshot="invalid")
        sr.save_json(self.pending, [missing, sim()])
        row = self.run_day()["2026-09-30:600001"]
        self.assertAlmostEqual(row["t0"]["return_pct"], 10)
        self.assertEqual(sr.load_json(self.pending, []), [missing])
        self.assertEqual(sr.load_json(self.data / "simulation_archive_2026-09-30.json", []), [sim()])
        self.assertEqual(self.llm.call_args.args[2], [sim()])

    def test_only_daemon_sessions_can_anchor_first_day(self):
        from evolution_daemon import is_trading_time

        for clock in ("00:01:00", "09:29:59", "09:30:00", "11:29:59.999999", "11:30:00",
                      "12:00:00", "12:59:59", "13:00:00", "14:59:59.999999", "15:00:00",
                      "01:30:00+00:00", "03:30:00+00:00"):
            with self.subTest(clock=clock):
                stamp = f"2026-09-30T{clock}"
                self.assertEqual(bool(sr.observation_day(sim(timestamp=stamp))),
                                 is_trading_time(datetime.fromisoformat(stamp)))
        outside = [sim(clock=t) for t in ("01:00", "09:29", "11:30", "12:20", "15:00")]
        self.prices.update({"2026-09-30": 11, "2026-10-08": 12})
        sr.save_json(self.pending, outside + [sim("2026-10-08")])
        rows = self.run_day("2026-10-08")
        self.assertEqual(list(rows), ["2026-10-08:600001"])
        self.assertTrue(rows["2026-10-08:600001"]["first_day"])
        self.assertEqual(sr.load_json(self.pending, []), outside)
        self.assertEqual(self.llm.call_count, 1)

    def test_out_of_hours_archive_does_not_decide_first_day(self):
        sr.save_json(self.data / "simulation_archive_2026-09-29.json", [sim("2026-09-29", clock="12:00")])
        sr.save_json(self.pending, [sim()])
        self.prices["2026-09-30"] = 11
        row = self.run_day()["2026-09-30:600001"]
        self.assertTrue(row["first_day"])
        self.assertTrue(row["eval_eligible"])

    def test_only_late_malformed_stale_is_persisted_without_new_evidence(self):
        self.prices["2026-09-30"] = 11
        sr.save_json(self.pending, [sim()])
        self.run_day()
        late = sim(clock="13:10", snapshot=None, run_quality="STALE")
        sr.save_json(self.pending, [late])
        row = self.run_day()["2026-09-30:600001"]
        self.assertFalse(row["eval_eligible"])
        self.assertNotIn("verdict", row)
        self.assertEqual(sr.load_json(self.pending, []), [late])
        self.assertEqual(self.llm.call_count, 1)

    def test_first_missing_snapshot_is_recorded_and_only_clean_evidence_can_recover(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.prices.update({"2026-09-30": 11, "2026-10-08": 12})
        missing = sim(code="600002")
        del missing["snapshot"]
        records = [sim(snapshot=None, run_quality="STALE"), missing, sim("2026-10-08")]
        sr.save_json(self.pending, records)
        rows = self.run_day("2026-10-08")
        stale, clean = "2026-09-30:600001", "2026-09-30:600002"
        for key in (stale, clean):
            self.assertTrue(rows[key]["first_day"])
            self.assertEqual(rows[key]["t0"]["status"], "MISSING_OBSERVATION")
            self.assertIsNone(rows[key]["t0"]["return_pct"])
            self.assertEqual(rows[key]["t0"]["close"], 11)
            self.assertFalse(rows[key]["eval_eligible"])
        self.assertEqual(rows[stale]["run_quality"], "DEGRADED_DEFENSE")
        self.assertFalse(rows["2026-10-08:600001"]["first_day"])
        self.assertFalse(rows["2026-10-08:600001"]["eval_eligible"])
        self.assertEqual(sr.load_json(self.pending, []), records)
        self.assert_no_learning()
        self.llm.assert_not_called()
        sr.save_json(self.pending, [sim(), sim(code="600002")])
        rows = self.run_day("2026-10-08")
        self.assertFalse(rows[stale]["eval_eligible"])
        self.assertNotIn("verdict", rows[stale])
        self.assertTrue(rows[clean]["eval_eligible"])
        self.assertAlmostEqual(rows[clean]["t0"]["return_pct"], 10)
        self.assertEqual(set(sr.load_json(self.data / "stock_memory.json", {})), {"600002"})
        self.assertEqual(sr.load_json(self.data / "llm_calibration.json", {})["stats"]["total"], 1)

    def test_first_stale_missing_snapshot_alone_survives_clean_replay(self):
        self.config["EVOLUTION_MEMORY_WRITE_FROZEN"] = False
        self.prices["2026-09-30"] = 11
        sr.save_json(self.pending, [sim(snapshot=None, run_quality="STALE")])
        self.assertEqual(self.run_day()["2026-09-30:600001"]["t0"]["status"], "MISSING_OBSERVATION")
        sr.save_json(self.pending, [sim(eval_eligible=True)])
        row = self.run_day()["2026-09-30:600001"]
        self.assertFalse(row["eval_eligible"])
        self.assertEqual(row["run_quality"], "DEGRADED_DEFENSE")
        self.llm.assert_not_called()
        self.assertNotIn("原始准确率", self.text())
        self.assert_no_learning()

    def model_responses(self, *payloads):
        self.config.update(EVOLUTION_MEMORY_WRITE_FROZEN=False, REFLECTION_LLM_MAX_RETRIES=2)
        self.prices["2026-09-30"] = 11
        self.enterContext(patch.object(sr, "llm_reflect_trajectory", self.real_trajectory))
        self.enterContext(patch("core.herd_signal_loader.load_herd_signal", return_value={}))
        self.enterContext(patch.object(sr.time, "sleep"))
        create = self.client.return_value.__enter__.return_value.chat.completions.create
        texts = (p if isinstance(p, str) else json.dumps(p) for p in payloads)
        create.side_effect = [SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=text))])
                              for text in texts]
        return create

    def test_malformed_model_veto_cannot_be_retried_away(self):
        for raw in ('{"eval_eligible":false,"verdict":', '{"run_quality":"STALE"',
                    '{"eval_eligible":false,"eval_eligible":true}',
                    '{"run_quality":"DEGRADED_DEFENSE","run_quality":"NORMAL"}'):
            with self.subTest(raw=raw):
                self.path.unlink(missing_ok=True)
                create = self.model_responses(raw, self.llm.return_value)
                create.reset_mock()
                sr.save_json(self.pending, [sim()])
                rows = self.run_day()
                create.assert_called_once()
                row = rows["2026-09-30:600001"]
                self.assertIs(row["eval_eligible"], False)
                self.assertEqual(row["run_quality"], "DEGRADED_DEFENSE")
                self.assertNotIn("verdict", row)
                self.assertAlmostEqual(row["t0"]["return_pct"], 10)
                self.assertNotIn("原始准确率", self.text())
                self.assertEqual(self.run_day(), rows)
                create.assert_called_once()
                self.assert_no_learning()

    def test_malformed_model_without_veto_can_retry(self):
        create = self.model_responses('{"verdict":', '{"verdict":"WRONG","verdict":"CORRECT"}',
                                      self.llm.return_value)
        sr.save_json(self.pending, [sim()])
        row = self.run_day()["2026-09-30:600001"]
        self.assertEqual(create.call_count, 3)
        self.assertIs(row["eval_eligible"], True)
        self.assertIn("verdict", row)
        self.assertIn("复盘成功: 1", self.text())

    def test_raw_model_defense_stops_retry_before_projection_and_persists(self):
        good = self.llm.return_value
        bad = [{**good, "eval_eligible": False}, {**good, "run_quality": "STALE"},
               {"eval_eligible": False}, {**good, "meta": {"run_quality": "DEGRADED_DEFENSE"}}]
        create = self.model_responses(*bad, good)
        sr.save_json(self.pending, [sim(code=f"60000{i}") for i in range(1, len(bad) + 1)])
        rows = self.run_day()
        self.assertEqual(create.call_count, len(bad))
        self.assertEqual(len(rows), len(bad))
        for row in rows.values():
            self.assertEqual(row["run_quality"], "DEGRADED_DEFENSE")
            self.assertFalse(row["eval_eligible"])
            self.assertNotIn("verdict", row)
            self.assertAlmostEqual(row["t0"]["return_pct"], 10)
        self.assertIn("RUN_QUALITY=DEGRADED_DEFENSE", self.text())
        self.assertNotIn("原始准确率", self.text())
        self.assertEqual(self.run_day(), rows)
        self.assertEqual(create.call_count, len(bad))
        self.assert_no_learning()

    def test_raw_model_mixed_denominator_and_normal_retry(self):
        good = self.llm.return_value
        create = self.model_responses({**good, "run_quality": "STALE"}, {"verdict": "CORRECT"}, good)
        sr.save_json(self.pending, [sim(), sim(code="600002")])
        rows = self.run_day()
        self.assertEqual(create.call_count, 3)
        self.assertFalse(rows["2026-09-30:600001"]["eval_eligible"])
        self.assertIn("verdict", rows["2026-09-30:600002"])
        self.assertIn("复盘成功: 1", self.text())
        self.assertEqual(set(sr.load_json(self.data / "stock_memory.json", {})), {"600002"})
        self.assertEqual(sr.load_json(self.data / "pattern_library.json", {})["resistance_breakout"]["total_calls"], 1)
        calibration = sr.load_json(self.data / "llm_calibration.json", {})
        self.assertEqual(calibration["verified_session_outcomes"], 1)
        self.assertEqual(calibration["stats"]["total"], 1)

    def test_all_horizons_request_unadjusted_daily_prices(self):
        raw = {"2026-09-30": 11, "2026-10-08": 12, "2026-10-14": 13}
        def daily(code, start, end, *, adjust="qfq"):
            self.prices[end] = raw[end] if adjust == "" else raw[end] / 2
            return self.history(code, start, end, adjust=adjust)

        self.provider.fetch_hist.side_effect = daily
        sr.save_json(self.pending, [sim()])
        self.run_day()
        row = self.run_day("2026-10-14")["2026-09-30:600001"]
        self.assertEqual([(call.args[2], call.kwargs) for call in self.provider.fetch_hist.call_args_list],
                         [(day, {"adjust": ""}) for day in raw])
        self.assertEqual([row[h]["close"] for h in ("t0", "t1", "t5")], [11, 12, 13])
        self.assertAlmostEqual(row["t0"]["return_pct"], 10)
