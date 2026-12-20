from __future__ import annotations

import sys
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core import mq_signal_handler as handler_module, risk_control
from core.herd_signal_loader import _normalize_signal
from core.mq_signal_handler import MQSignalHandler


class _BridgeTimeout:
    last_stale_orders = [
        {
            "order_id": "o-timeout-1",
            "code": "600519",
            "submit_ts": "2026-03-18 10:00:00",
            "elapsed_sec": 60,
        }
    ]

    def rebalance(self, target_weights):
        raise TimeoutError("poll settlement timeout")

    def pull_positions(self):
        return {}


class _BridgeSuccess:
    def __init__(self):
        self.rebalanced = False

    def rebalance(self, target_weights):
        self.rebalanced = True
        return []

    def pull_positions(self):
        return {"600519": 0.2}


class _NoIOHandler(MQSignalHandler):
    def _save_state(self):
        return


class TestSignalHandlerFlush(unittest.TestCase):
    def test_flush_timeout_keeps_dirty_and_records_stale(self):
        handler = _NoIOHandler({"MQ_MAX_POSITIONS": "8"}, _BridgeTimeout())
        handler.intended_positions = {
            "600519": {"target_weight": 0.2, "phase": "full", "decision_price": 100, "entry_date": "2026-03-18"}
        }
        handler._dirty = True

        handler.flush_pending_signals()

        self.assertTrue(handler._dirty)
        self.assertEqual(len(handler.stale_orders), 1)
        self.assertEqual(handler.stale_orders[0]["order_id"], "o-timeout-1")

    def test_flush_success_clears_dirty(self):
        bridge = _BridgeSuccess()
        handler = _NoIOHandler({"MQ_MAX_POSITIONS": "8"}, bridge)
        handler.intended_positions = {
            "600519": {"target_weight": 0.2, "phase": "full", "decision_price": 100, "entry_date": "2026-03-18"}
        }
        handler._dirty = True

        handler.flush_pending_signals()

        self.assertFalse(handler._dirty)
        self.assertTrue(bridge.rebalanced)


class TestSignalHandlerState(unittest.TestCase):
    def setUp(self):
        self.data = Path(self.enterContext(tempfile.TemporaryDirectory())) / "data"
        self.today = date(2026, 12, 15)
        self.clock = self.enterContext(patch.object(handler_module, "market_date", side_effect=lambda: self.today))
        self.bridge = Mock(dry_run=True, _live_unavailable=False)
        self.config = {"MQ_DRY_RUN": True, "HERD_MQ_AUTO_TRADE": True, "MQ_RANK_EXEMPT_CONFIDENCE": 70}
        self.handler = self.new_handler()

    def new_handler(self):
        return MQSignalHandler(self.config, self.bridge, data_dir=self.data)

    def herd(self, **changes):
        return {
            "trading_day": self.today.isoformat(), "strategy_version": "fixture",
            "snapshot_type": "final", "signal": "ENTRY", "holding": ["600001"],
            "layer2_candidates": [{"code": "600001", "score": 85, "latest_price": 10}],
        } | changes

    def test_cooldown_survives_legacy_state_on_same_day_and_clears_next_session(self):
        self.assertTrue(self.handler.process_signal("SHSE.600001", "BUY", 90, 10))
        self.assertTrue(self.handler.process_signal("SHSE.600001", "SELL", 0, 0))
        path = self.handler._state_path
        saved = json.loads(path.read_bytes())
        del saved["cooldown_date"]
        saved["last_updated"] = self.today.isoformat() + " 10:00:00"
        path.write_text(json.dumps(saved))

        same_day = self.new_handler()
        same_day.load_state()
        self.assertFalse(same_day.process_signal("600001", "BUY", 90, 10))
        self.today = date(2026, 12, 16)
        self.assertTrue(same_day.process_signal("600001", "BUY", 90, 10))
        self.assertEqual(json.loads(path.read_bytes())["exit_cooldown_set"], [])

    def test_herd_atomic_retry_and_idempotency_after_restart(self):
        path = self.handler._state_path
        signal = self.herd()
        with patch.object(risk_control.os, "replace", side_effect=OSError("fixture disk error")):
            with self.assertRaises(OSError):
                self.handler.process_herd_signal(signal)
        self.assertFalse(path.exists())
        self.assertEqual(self.handler.intended_positions, {})
        self.assertEqual(list(path.parent.iterdir()), [])
        with patch.object(self.handler, "_save_state", wraps=self.handler._save_state) as save:
            self.assertEqual(len(self.handler.process_herd_signal(signal)), 1)
            save.assert_called_once()
        state = json.loads(path.read_bytes())
        self.assertEqual(len(state["herd_signal_seen"]), 1)
        restored = self.new_handler()
        restored.load_state()
        self.assertEqual(restored.process_herd_signal(signal | {"layer2_candidates": [
            {"code": "600002", "latest_price": 1}, *signal["layer2_candidates"],
        ]}), [])
        self.assertEqual(restored.intended_positions["600001"]["phase"], "probe")
        self.assertTrue(restored._dirty)

    def test_direct_herd_consumer_obeys_shared_validation(self):
        for changes in (
            {"schema_version": 999},
            {"data_quality": {"quality_gate_passed": False}},
            {"data_quality": {"quality_gate_passed": "false"}},
            {"freshness_status": "stale"},
        ):
            with self.subTest(changes=changes):
                self.assertEqual(self.handler.process_herd_signal(self.herd(**changes)), [])
        self.assertEqual(self.handler.intended_positions, {})
        self.assertFalse(self.handler._state_path.exists())

    def test_live_herd_requires_explicit_final_and_consistent_target_in_both_paths(self):
        config = self.config | {"MQ_DRY_RUN": False, "MQ_ACCOUNT_ID": "fixture"}
        bridge = Mock(dry_run=False, _live_unavailable=False)
        handler = MQSignalHandler(config, bridge, data_dir=self.data)
        raw = self.herd(schema_version=3)
        no_type = {key: value for key, value in raw.items() if key != "snapshot_type"}
        conflicting = raw | {"layer2_candidates": [*raw["layer2_candidates"], {
            "code": "600001", "score": 85, "latest_price": 12,
        }]}
        with patch.object(handler, "_increase_blocked", return_value=False):
            for bad in (no_type, raw | {"snapshot_type": False}, conflicting):
                for signal in (bad, _normalize_signal(bad, self.today, 1, True)):
                    self.assertEqual(handler.process_herd_signal(signal), [])
                    self.assertEqual(handler.intended_positions, {})
                    self.assertFalse(handler._state_path.exists())
            self.assertTrue(handler.process_herd_signal(raw))
        bridge.rebalance.assert_not_called()

    def test_live_flush_freezes_queued_increase_when_quotes_are_stale(self):
        bridge = Mock(dry_run=False, _live_unavailable=False)
        handler = MQSignalHandler(self.config | {"MQ_DRY_RUN": False, "MQ_ACCOUNT_ID": "fixture"},
                                  bridge, data_dir=self.data)
        with patch.object(handler, "_increase_blocked", return_value=False):
            self.assertTrue(handler.process_signal("600001", "BUY", 90, 10))
            bridge.pull_positions.return_value = {}
            handler.flush_pending_signals(quote_check=lambda code: False)
            bridge.rebalance.assert_not_called()
            self.assertTrue(handler._dirty)

            self.assertTrue(handler.process_signal("600001", "SELL", 0, 0))
            bridge.pull_positions.side_effect = [{"600001": 0.1}, {}]
            bridge.rebalance.return_value = []
            handler.flush_pending_signals(quote_check=lambda code: False)
            bridge.rebalance.assert_called_once_with({})
            self.assertFalse(handler._dirty)

    def test_implicit_herd_identity_matches_between_direct_and_normalized_snapshots(self):
        raw = self.herd()
        del raw["strategy_version"]
        self.assertTrue(self.handler.process_herd_signal(raw))
        restored = self.new_handler()
        restored.load_state()
        self.assertEqual(restored.process_herd_signal(_normalize_signal(raw, self.today, 1, True)), [])
        self.assertEqual(len(restored.herd_signal_seen), 1)
        self.assertEqual(restored.intended_positions["600001"]["phase"], "probe")

    def test_duplicate_state_keys_cannot_erase_a_persisted_unknown_ack(self):
        bridge = Mock(dry_run=False, _live_unavailable=False)
        config = self.config | {"MQ_DRY_RUN": False, "MQ_ACCOUNT_ID": "fixture"}
        handler = MQSignalHandler(config, bridge, data_dir=self.data)
        with patch.object(handler, "_increase_blocked", return_value=False):
            self.assertTrue(handler.process_signal("600001", "BUY", 90, 10))
        clean = handler._state_path.read_text(encoding="utf-8")
        corrupted = clean.replace('"stale_orders":[]',
                                  '"stale_orders":[{"order_id":"","reason":"unknown"}],"stale_orders":[]')
        self.assertNotEqual(corrupted, clean)
        handler._state_path.write_text(corrupted, encoding="utf-8")
        restored = MQSignalHandler(config, bridge, data_dir=self.data)
        restored.load_state()
        restored.flush_pending_signals()
        self.assertTrue(restored._state_unavailable)
        bridge.rebalance.assert_not_called()
        self.assertEqual(restored._state_path.read_text(encoding="utf-8"), corrupted)

    def test_switch_preflights_target_and_can_reuse_the_released_slot(self):
        self.config.update(MQ_MAX_POSITIONS=1, MQ_RANK_EXEMPT_CONFIDENCE=85)
        self.handler = self.new_handler()
        self.assertTrue(self.handler.process_signal("000002", "BUY", 90, 10))
        signal = self.herd(signal="SWITCH", prev_holding=["000002"])
        self.assertEqual(self.handler.process_herd_signal(signal), [])
        self.assertEqual(set(self.handler.intended_positions), {"000002"})
        self.handler.process_hold_assessments({"buy_candidates": [{"code": "600001", "rank": 1}]})
        for changes in ({"snapshot_type": "preview"}, {"trading_day": "2026-12-16"}, {"trading_day": None},
                        {"layer2_candidates": [{"code": "600001", "score": 85, "latest_price": True}]}):
            self.assertEqual(self.handler.process_herd_signal(signal | changes), [])
            self.assertEqual(set(self.handler.intended_positions), {"000002"})
        self.assertEqual(len(self.handler.process_herd_signal(signal)), 2)
        self.assertEqual(set(self.handler.intended_positions), {"600001"})

    def test_reconciliation_preserves_unknown_snapshot_and_blocks_untracked_liquidation(self):
        bridge = Mock(dry_run=False, _live_unavailable=False, last_stale_orders=[])
        handler = MQSignalHandler({"MQ_DRY_RUN": False}, bridge, data_dir=self.data)
        bridge.pull_positions.return_value = {"600001": 0.2}
        self.assertEqual(handler.reconcile(), "LOCAL_STALE")
        handler._dirty = True
        handler.flush_pending_signals()
        self.assertEqual(handler.untracked_broker_positions, {"600001"})
        bridge.rebalance.assert_not_called()
        bridge.pull_positions.return_value = None
        self.assertEqual(handler.reconcile(), "PULL_FAILED")
        self.assertEqual(handler.broker_snapshot, {"600001": 0.2})
        self.assertEqual(json.loads(handler._state_path.read_bytes())["untracked_broker_positions"], ["600001"])

    def test_rejected_order_leaves_dirty_intent_on_disk(self):
        bridge = Mock(dry_run=True, _live_unavailable=False, last_stale_orders=[])
        bridge.rebalance.return_value = [{"order_id": "fixture-rejected", "status": "rejected"}]
        handler = MQSignalHandler(self.config, bridge, data_dir=self.data)
        self.assertTrue(handler.process_signal("600001", "BUY", 90, 10))
        handler.flush_pending_signals()
        self.assertTrue(handler._dirty)
        self.assertTrue(json.loads(handler._state_path.read_bytes())["_dirty"])
        self.assertEqual(handler._last_uploaded_weights, {})
        bridge.rebalance.assert_called_once()

    def test_exit_confirmation_requires_adjacent_sessions_and_reduce_cannot_increase(self):
        self.today = date(2026, 9, 24)
        self.assertTrue(self.handler.process_signal("600001", "BUY", 90, 10))

        def assess(cycle, action):
            self.handler.process_hold_assessments(
                {"cycle_id": cycle, "hold_assessments": [{"code": "600001", "action": action}]},
            )

        assess("open", "EXIT")
        half = self.handler.build_target_portfolio()
        assess("open", "EXIT")
        self.assertEqual(self.handler.build_target_portfolio(), half)
        assess("open", "REDUCE")
        self.assertEqual(self.handler.build_target_portfolio(), half)
        assess("pm", "EXIT")
        self.today = date(2026, 9, 28)
        assess("open", "EXIT")
        self.assertEqual(self.handler.build_target_portfolio(), {})
        self.today = date(2026, 9, 29)
        self.assertTrue(self.handler.process_signal("600001", "BUY", 90, 10))
        assess("open", "EXIT")
        self.today = date(2026, 10, 9)
        assess("pm", "EXIT")
        self.assertEqual(self.handler.intended_positions["600001"]["exit_signal_streak"], 1)


if __name__ == "__main__":
    unittest.main()
