from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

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


if __name__ == "__main__":
    unittest.main()
