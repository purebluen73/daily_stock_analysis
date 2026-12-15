from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.myquant_bridge import MyQuantBridge, from_mq_code, to_mq_code


class TestMyQuantCodeConversion(unittest.TestCase):
    def test_to_mq_code_basic(self):
        self.assertEqual(to_mq_code("600519"), "SHSE.600519")
        self.assertEqual(to_mq_code("000001"), "SZSE.000001")

    def test_to_mq_code_star_disabled(self):
        with self.assertRaises(ValueError):
            to_mq_code("688001", allow_star_market=False)

    def test_from_mq_code(self):
        self.assertEqual(from_mq_code("SHSE.600519"), "600519")


class _PollingBridge(MyQuantBridge):
    def __init__(self):
        super().__init__({"MQ_DRY_RUN": "false"})
        # Startup health check fail-closes to dry_run when the gmtrade
        # worker is absent (e.g. CI); polling logic is under test here.
        self.dry_run = False

    def connect(self) -> bool:
        self._connected = True
        return True

    def get_orders(self):
        return [{"order_id": "o1", "status": "pending"}]

    def get_execution_reports(self):
        return []


class TestPolling(unittest.TestCase):
    def test_poll_timeout_sets_stale_orders(self):
        bridge = _PollingBridge()
        with self.assertRaises(TimeoutError):
            bridge._poll_settlement(
                [{"order_id": "o1", "code": "600519", "submit_ts": "2026-03-18 10:00:00"}],
                timeout_sec=1,
                interval_sec=1,
            )
        self.assertTrue(len(bridge.last_stale_orders) == 1)
        self.assertEqual(bridge.last_stale_orders[0]["order_id"], "o1")


if __name__ == "__main__":
    unittest.main()
