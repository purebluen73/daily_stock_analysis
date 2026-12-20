from __future__ import annotations

import fcntl
import io
import json
import math
import os
import random
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import evolution_daemon
import mq_data_report
import mq_sync
from core import config_loader, data_provider, mq_signal_handler, mq_stock_ranker, myquant_bridge, risk_control
from core.mq_signal_handler import MQSignalHandler
from core.myquant_bridge import MyQuantBridge
from test_mq_bridge import LIVE, fake_native, worker_frame

BASE = Path(__file__).resolve().parents[1]
DAY = date(2026, 12, 15)
BAD_NUMBERS = (True, False, math.nan, math.inf, -math.inf, -0.1)
REQUIRED = dict.fromkeys(("LLM_BASE_URL", "LLM_API_KEY", "LLM_MODEL", "TG_BOT_TOKEN", "TG_CHAT_ID"), "fixture")


class MQProperties(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="mq offline ")))
        self.data = self.root / "data"
        self.data.mkdir()
        self.nav_state = self.root / ".nav_state.json"
        self.clock = datetime(2026, 12, 15, 10, 30, tzinfo=risk_control.MARKET_TZ)
        self.account_id = LIVE["MQ_ACCOUNT_ID"]
        self.nav = {"status": "ok", "date": DAY.isoformat(), "account_id": self.account_id,
                    "nav": 1000, "prev_nav": 1000, "cum_inout": 0, "prev_cum_inout": 0,
                    "timestamp": self.clock.isoformat()}
        self.enterContext(patch.multiple(myquant_bridge, BASE_DIR=self.root, market_date=lambda: DAY))
        self.enterContext(patch.multiple(mq_signal_handler, market_date=lambda: DAY, market_now=lambda: self.clock))
        self.enterContext(patch.object(risk_control, "market_now", side_effect=lambda: self.clock))
        self.enterContext(patch.multiple(mq_sync, DATA_DIR=self.data, market_now=lambda: self.clock))
        self.write(self.nav_state, self.nav)

    def write(self, path, value):
        path.write_text(json.dumps(value), encoding="utf-8")

    def native(self, api):
        return patch.multiple(myquant_bridge, HAS_MYQUANT=True, gmtrade_api=api)

    def test_positions_equivalent_dtos_and_unknown_snapshot_write_barrier(self):
        class Table:
            def to_dict(self, orient):
                if orient == "records":
                    return [{"market_value": 125, "symbol": "SHSE.600001"}]
                raise ValueError

        class Proto:
            def ListFields(self):
                return [(SimpleNamespace(name="weight"), 0.125), (SimpleNamespace(name="code"), "600001")]

        rows = (Table(), Proto(), [{"weight": 0.125, "symbol": "SHSE.600001"}],
                (SimpleNamespace(symbol="SHSE.600001", market_value=125), ))
        api = fake_native()
        with self.native(api):
            bridge = MyQuantBridge(LIVE)
            for dto in rows:
                with self.subTest(dto=type(dto).__name__):
                    api.get_positions.return_value = dto
                    self.assertEqual(bridge.pull_positions(), {"600001": 0.125})

            invalid = [
                None, True, "positions", [None], [{}],
                [{"symbol": "SZSE.600001", "weight": 0.1}],
                [{"symbol": "SHSE.600001", "code": "000001", "weight": 0.1}],
                [{"symbol": "SHSE.600001", "weight": 0.1, "account_id": "another-fixture"}],
                [{"code": "600001", "weight": 0.3}, {"symbol": "SHSE.600001", "weight": 0.1}],
                [{"symbol": "SHSE.600001", "amount": 125}],
                *([{"code": "600001", "weight": weight}] for weight in BAD_NUMBERS),
            ]
            for dto in invalid:
                with self.subTest(dto=dto):
                    api.get_positions.return_value = dto
                    self.assertIsNone(bridge.pull_positions())
                    with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                        bridge.rebalance({"000001": 0.1})
            api.get_positions.side_effect = TimeoutError("offline position timeout")
            with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                bridge.rebalance({"600001": 0.1})
            api.order_target_percent.assert_not_called()
            api.get_positions.side_effect = None
            api.get_positions.return_value = []
            self.assertEqual(bridge.pull_positions(), {})
            self.assertEqual(len(bridge.rebalance({"600001": 0.1})), 1)
            api.order_target_percent.assert_called_once()

    def test_nav_weight_scale_invariance_and_invalid_amounts(self):
        bridge = MyQuantBridge({"MQ_DRY_RUN": True})
        rng = random.Random(41019)
        for _ in range(64):
            nav = rng.uniform(100.0, 1e9)
            portion = rng.uniform(0.0, 1.0)
            factor = rng.uniform(0.1, 20.0)
            for scale in (1, factor):
                with patch.object(bridge, "get_nav", return_value=nav * scale):
                    weight = bridge._positions_to_weights([{"code": "600001", "market_value": nav * portion * scale}])
                    self.assertAlmostEqual(weight["600001"], portion)
        for nav in (None, 0, *BAD_NUMBERS):
            with patch.object(bridge, "get_nav", return_value=nav), self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                bridge._positions_to_weights([{"symbol": "SHSE.600001", "market_value": 125}])
        for amount in (None, *BAD_NUMBERS):
            with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                bridge._positions_to_weights([{"symbol": "SHSE.600001", "market_value": amount}])

    def test_write_ack_failures_are_never_retried_or_resent_before_reconciliation(self):
        for error in (RuntimeError("ack lost"), TimeoutError("ack late"), TypeError("hazardous signature")):
            for delegated in (False, True):
                with self.subTest(error=type(error).__name__, delegated=delegated):
                    target = Mock(side_effect=error)
                    api = fake_native(order_target_percent=target)

                    def delegate(**request):
                        if request["cmd"] == "order_target_percent":
                            return target(*request["args"], account=request["account_id"])
                        return []

                    with (self.native(None if delegated else api),
                          patch.object(myquant_bridge, "_subprocess_sdk_call", side_effect=delegate)):
                        bridge = MyQuantBridge(dict(LIVE, MQ_GMTRADE_PYTHON=sys.executable))
                        with self.assertRaises(myquant_bridge._MQWriteNonRetryableError):
                            bridge.rebalance({"600001": 0.1})
                        self.assertEqual(bridge.last_stale_orders[0]["code"], "600001")
                        with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                            bridge.rebalance({"600001": 0.1})
                        target.assert_called_once()
                        self.assertEqual(target.call_args.kwargs["account"], LIVE["MQ_ACCOUNT_ID"])

    def test_worker_parameter_domains_are_fail_closed(self):
        cases = {
            "order_target_percent": (*BAD_NUMBERS, 1.01),
            "order_percent": (True, math.nan, math.inf, -1.01, 1.01),
            "order_volume": (*BAD_NUMBERS, 0, 1.5),
            "order_value": (*BAD_NUMBERS, 0),
        }
        for command, invalid in cases.items():
            for value in invalid:
                with self.subTest(command=command, value=value):
                    response, _ = worker_frame({"cmd": command, "args": ["SHSE.600001", value]})
                    self.assertFalse(response["ok"])
                    self.assertIn("Invalid parameters", response["error"])
        for invalid in ("", " \t", None, True):
            response, _ = worker_frame({"cmd": "order_cancel", "args": [invalid]})
            self.assertFalse(response["ok"])
            self.assertIn("Invalid parameters", response["error"])
        for command, value in (("order_percent", -0.1), ("order_volume", 1), ("order_volume", 100), ("order_value", 1.5)):
            submit = Mock(return_value=[])
            frame, _ = worker_frame({"cmd": command, "args": ["SZSE.000001", value]}, **{command: submit})
            self.assertTrue(frame["ok"])
            submit.assert_called_once_with("SZSE.000001", value)

    def test_cancellation_is_scoped_to_a_confirmed_order_account(self):
        cancel = Mock(return_value={})
        lookup = Mock(return_value=[])
        api = fake_native(get_orders=lookup, order_cancel=cancel)
        matching = {"cl_ord_id": "fixture-order", "account_id": self.account_id}
        unowned = ([], [{"cl_ord_id": "fixture-order"}],
                   [matching | {"account_id": "other"}], [matching, matching | {"account_id": "other"}])
        request = {"cmd": "order_cancel", "args": [" fixture-order "]}
        with self.native(api):
            bridge = MyQuantBridge(dict(LIVE))
            self.assertTrue(bridge.connect())
            for orders in unowned:
                lookup.return_value = orders
                answer, _ = worker_frame(request, get_orders=lookup, order_cancel=cancel)
                self.assertFalse(answer["ok"])
                with self.assertRaises(myquant_bridge._MQWriteNonRetryableError):
                    bridge._sdk_or_subprocess("order_cancel", "fixture-order")
            cancel.assert_not_called()

            lookup.return_value = [matching]
            answer, _ = worker_frame(request | {"kwargs": {"order_id": "other"}}, get_orders=lookup, order_cancel=cancel)
            self.assertFalse(answer["ok"])
            cancel.assert_not_called()
            answer, _ = worker_frame(request, get_orders=lookup, order_cancel=cancel)
            self.assertTrue(answer["ok"])
            bridge._sdk_or_subprocess("order_cancel", " fixture-order ")
            self.assertEqual([item.args for item in cancel.call_args_list], [("fixture-order",)] * 2)

    def test_terminal_state_survives_unknown_execs_and_remaining_shares_block_completion(self):
        rng = random.Random(41143)
        for _ in range(48):
            volume = rng.randint(2, 500)
            filled = rng.randint(1, volume - 1)
            for enum, terminal in ((3, "filled"), ("5", "canceled"), (8, "rejected"), (9, "suspended"), (12, "expired")):
                events = [{"order_id": "o1", "exec_type": event} for event in (15, 3, "unknown", "partially_filled")]
                rng.shuffle(events)
                states = myquant_bridge._build_order_state_map(
                    [{"order_id": "o1", "status": enum, "volume": volume, "filled_volume": volume}], events)
                self.assertEqual(states["o1"], terminal)
            for event in (15, "filled"):
                self.assertEqual(myquant_bridge._build_order_state_map(
                    [{"order_id": "o1", "status": 2, "volume": volume, "filled_volume": filled}],
                    [{"order_id": "o1", "exec_type": event}]), {"o1": "partially_filled"})
            self.assertEqual(myquant_bridge._build_order_state_map(
                [{"order_id": "o1", "status": "submitted", "volume": volume, "filled_volume": volume}],
                [{"order_id": "o1", "exec_type": 15}]), {"o1": "filled"})
        self.assertEqual(myquant_bridge._build_order_state_map(
            [{"order_id": "o1", "status": "submitted"}],
            [{"order_id": "o1", "exec_type": "filled"}]), {"o1": "filled"})
        self.assertEqual(myquant_bridge._build_order_state_map(
            [{"order_id": "broker-o1", "cl_ord_id": "client-o1", "status": "submitted"}],
            [{"cl_ord_id": "client-o1", "exec_type": "filled"}]),
            {"broker-o1": "filled", "client-o1": "filled"})

    def test_unknown_order_and_dirty_survive_restart_until_confirmed(self):
        target = Mock(return_value={"order_id": "o1", "status": 1})
        api = fake_native(order_target_percent=target)

        def orders(_account):
            return [{"order_id": "o1", "status": 2, "volume": 200, "filled_volume": 100}] if target.called else []

        api.get_orders.side_effect = orders
        config = dict(LIVE, MQ_REBALANCE_TIMEOUT_SEC=5, MQ_ORDER_SETTLEMENT_TIMEOUT_SEC=2)
        tick = [1.0]

        def advance(seconds):
            tick[0] += seconds

        with self.native(api), patch.multiple(myquant_bridge.time, monotonic=lambda: tick[0], sleep=advance):
            bridge = MyQuantBridge(config)
            handler = MQSignalHandler(config, bridge, data_dir=self.data)
            self.assertTrue(handler.process_signal("600001", "BUY", 95, 10))
            handler.flush_pending_signals()
            self.assertTrue(handler._dirty)
            self.assertEqual(handler.stale_orders[0]["order_id"], "o1")
            handler.flush_pending_signals()
            restarted = MQSignalHandler(config, MyQuantBridge(config), data_dir=self.data)
            restarted.load_state()
            restarted.flush_pending_signals()
            self.assertTrue(restarted._dirty)
            self.assertEqual(restarted.stale_orders[0]["order_id"], "o1")
            target.assert_called_once()
            api.get_orders.side_effect = None
            api.get_orders.return_value = [{"order_id": "o1", "status": 3}]
            api.get_positions.return_value = [{"symbol": "SHSE.600001", "weight": 0.0625}]
            self.assertEqual(restarted.reconcile(), "MATCH")
            self.assertEqual(restarted.stale_orders, [])
            restarted.flush_pending_signals()
            self.assertFalse(restarted._dirty)
            target.assert_called_once()

    def test_contradictory_sell_snapshot_preserves_order_barrier_on_restart(self):
        holdings = [{"symbol": "SHSE.600001", "weight": 0.10, "market_value": 100, "volume": 10}]
        api = fake_native(get_positions=Mock(return_value=holdings))

        def acknowledge(symbol, weight, **_kwargs):
            if symbol == "SHSE.600001":
                holdings[0] = holdings[0] | {"weight": 0}
            else:
                holdings.append({"symbol": symbol, "weight": weight})
            return {"order_id": symbol, "status": "filled"}

        api.order_target_percent.side_effect = acknowledge
        config = dict(LIVE, MQ_MAX_POSITIONS=1)
        with self.native(api):
            first = MQSignalHandler(config, MyQuantBridge(config), data_dir=self.data)
            first.intended_positions = {"600001": {"target_weight": 0.10}}
            self.assertTrue(first.process_signal("600001", "SELL", 95, 10))
            self.assertTrue(first.process_signal("600002", "BUY", 95, 10))
            first.flush_pending_signals()
            persisted = json.loads(first._state_path.read_bytes())
            self.assertEqual(persisted["stale_orders"][0]["order_id"], "SHSE.600001")
            self.assertEqual(persisted["last_upload_time"], 0.0)
            api.order_target_percent.assert_called_once()

            restarted = MQSignalHandler(config, MyQuantBridge(config), data_dir=self.data)
            restarted.load_state()
            self.assertEqual(restarted.reconcile(), "PULL_FAILED")
            restarted.flush_pending_signals()
            self.assertEqual(restarted.stale_orders, persisted["stale_orders"])
            api.order_target_percent.assert_called_once()
            holdings.clear()
            restarted.flush_pending_signals()
            self.assertEqual([call.args[0] for call in api.order_target_percent.call_args_list],
                             ["SHSE.600001", "SHSE.600002"])
            self.assertFalse(restarted._dirty)

    def test_snapshot_mismatch_and_sync_contention_preserve_write_barrier(self):
        api = fake_native()
        with self.native(api):
            handler = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=self.data)
            parallel = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=self.data)

            def simulate_ack(*_args, **_kwargs):
                persisted = json.loads(handler._state_path.read_bytes())
                self.assertEqual(persisted["stale_orders"][0]["order_id"], "")
                with patch.object(mq_sync, "sample_nav", return_value=True):
                    self.assertFalse(mq_sync.cmd_pull(LIVE))
                with self.assertRaises(BlockingIOError):
                    parallel.flush_pending_signals()
                self.assertEqual(persisted, json.loads(handler._state_path.read_bytes()))
                return {"order_id": "fixture-filled", "status": "filled"}

            api.order_target_percent.side_effect = simulate_ack
            self.assertTrue(handler.process_signal("600001", "BUY", 95, 10))
            handler.flush_pending_signals()
            self.assertTrue(handler._dirty)
            self.assertEqual(handler._last_upload_time, 0)
            self.assertEqual(handler._last_uploaded_weights, {})
            self.assertEqual(handler.stale_orders[0]["expected_weights"], {"600001": 0.0625})
            parallel.reconcile()
            parallel.flush_pending_signals()
            api.get_positions.return_value = [{"symbol": "SHSE.600001", "weight": 0.03}]
            parallel.reconcile()
            parallel.flush_pending_signals()
            self.assertTrue(parallel._dirty)
            api.order_target_percent.assert_called_once()

            api.get_positions.return_value = [{"symbol": "SHSE.600001", "weight": 0.061}]
            self.assertEqual(parallel.reconcile(), "MATCH")
            self.assertEqual(parallel.stale_orders, [])
            self.assertEqual(handler.reconcile(), "MATCH")
            self.assertEqual(handler.stale_orders, [])
            handler.flush_pending_signals()
            self.assertFalse(handler._dirty)
            api.order_target_percent.assert_called_once()

    def test_post_submit_disk_error_reloads_persisted_unknown_ack_before_retry(self):
        api = fake_native()
        with self.native(api):
            handler = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=self.data)
            self.assertTrue(handler.process_signal("600001", "BUY", 95, 10))
            writes = 0

            def write(path, state, **kw):
                nonlocal writes
                writes += 1
                if writes == 2:
                    raise OSError("fixture failed to persist broker snapshot")
                risk_control.write_json_snapshot(path, state, **kw)

            with patch.object(mq_signal_handler, "write_json_snapshot", side_effect=write):
                with self.assertRaises(OSError):
                    handler.flush_pending_signals()

            handler.flush_pending_signals()
            self.assertTrue(handler._dirty)
            self.assertEqual(handler.stale_orders, json.loads(handler._state_path.read_bytes())["stale_orders"])
            self.assertNotIn("expected_weights", handler.stale_orders[0])
            api.order_target_percent.assert_called_once()

    def test_settled_targets_require_the_submission_endpoint_even_after_restart(self):
        primary = LIVE["MQ_ENDPOINT"]
        backup = LIVE["MQ_ENDPOINT_CANDIDATES"]
        for action in ("BUY", "SELL"):
            for submission in (primary, backup):
                with self.subTest(action=action, submission=submission):
                    data = self.root / f"{action}-{submission}" / "data"
                    data.mkdir(parents=True)
                    self.write(data.parent / ".nav_state.json", self.nav)
                    api = fake_native()
                    current = None
                    recovering = False
                    holding = [{"symbol": "SHSE.600001", "weight": 0.0625, "account_id": self.account_id}]
                    before, target = ([], holding) if action == "BUY" else (holding, [])
                    target_weights = {"600001": 0.0625} if action == "BUY" else {}

                    def bind(endpoint):
                        nonlocal current
                        current = endpoint

                    def positions(*_args, **_kwargs):
                        if not api.order_target_percent.called:
                            if current != submission:
                                raise TimeoutError("submission route fixture")
                            return before
                        if current == submission and not recovering:
                            raise TimeoutError("confirmation fixture")
                        return target

                    api.set_endpoint.side_effect = bind
                    api.get_positions.side_effect = positions
                    with self.native(api):
                        handler = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=data)
                        if action == "SELL":
                            self.assertTrue(handler.process_signal("600001", "BUY", 95, 10))
                        self.assertTrue(handler.process_signal("600001", action, 95, 10))
                        handler.flush_pending_signals()
                        self.assertTrue(handler._dirty)
                        self.assertEqual(handler._last_upload_time, 0)
                        self.assertEqual(handler._last_uploaded_weights, {})
                        pending, = handler.stale_orders
                        self.assertEqual(pending["route_key"], handler.bridge._route_key(submission))
                        self.assertEqual(pending["expected_weights"], target_weights)
                        # A general query can get the matching alternate snapshot.
                        self.assertEqual(handler.bridge.pull_positions(), target_weights)
                        self.assertNotEqual(current, submission)
                        self.assertEqual(handler.stale_orders, [pending])

                        restarted = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=data)
                        self.assertEqual(restarted.reconcile(), "PULL_FAILED")
                        restarted.flush_pending_signals()
                        self.assertEqual(restarted.stale_orders, [pending])
                        self.assertEqual(restarted._last_upload_time, 0)
                        api.order_target_percent.assert_called_once()

                        recovering = True
                        restarted.flush_pending_signals()
                        self.assertEqual(current, submission)
                        self.assertEqual(restarted.stale_orders, [])
                        self.assertEqual(restarted._last_uploaded_weights, target_weights)
                        self.assertGreater(restarted._last_upload_time, 0)
                        self.assertFalse(restarted._dirty)
                        api.order_target_percent.assert_called_once()

    def test_legacy_snapshot_cannot_be_confirmed_without_submission_route(self):
        api = fake_native(get_positions=Mock(return_value=[{"symbol": "SHSE.600001", "weight": 0.0625}]))
        with self.native(api):
            handler = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=self.data)
            self.assertTrue(handler.process_signal("600001", "BUY", 95, 10))
            state = json.loads(handler._state_path.read_bytes())
            pending = {"order_id": "", "expected_weights": {"600001": 0.0625}}
            self.write(handler._state_path, state | {"stale_orders": [pending]})
            self.assertEqual(handler.reconcile(), "LOCAL_STALE")
            handler.flush_pending_signals()
            self.assertEqual(handler.stale_orders, [pending])
            self.assertEqual(handler._last_upload_time, 0)
            api.order_target_percent.assert_not_called()

    def test_legacy_order_with_unmapped_route_preserves_write_barrier(self):
        weights = {"600001": 0.0625}
        filled = {"order_id": "legacy-1", "status": "filled"}
        for route in ({}, {"route_key": ""}, {"route_key": "   "}, {"route_key": "0" * 64}):
            for endpoint in (LIVE["MQ_ENDPOINT"], LIVE["MQ_ENDPOINT_CANDIDATES"]):
                with self.subTest(route=route, endpoint=endpoint):
                    def bind(candidate):
                        if candidate != endpoint:
                            raise TimeoutError("offline fixture endpoint")

                    api = fake_native(
                        set_endpoint=Mock(side_effect=bind), get_orders=Mock(return_value=[filled]),
                        get_positions=Mock(return_value=[{"symbol": "SHSE.600001", "weight": weights["600001"]}]),
                    )
                    pending = {"order_id": "legacy-1", "code": "600001", "target_percent": weights["600001"]} | route
                    with self.native(api):
                        handler = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=self.data)
                        handler.intended_positions = {"600001": {"target_weight": weights["600001"]}}
                        handler.stale_orders = [pending]
                        handler._save_state()

                        restarted = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=self.data)
                        if route:
                            self.assertIsNone(restarted.bridge.pull_positions(route_key=route["route_key"]))
                        self.assertEqual(restarted.reconcile(), "PULL_FAILED" if route else "LOCAL_STALE")
                        restarted.flush_pending_signals()
                        self.assertEqual(restarted.broker_snapshot, {} if route else weights)
                        if route:
                            api.set_endpoint.assert_not_called()
                            api.get_positions.assert_not_called()
                        else:
                            self.assertEqual(restarted.bridge._active_endpoint, endpoint)
                        self.assertEqual(restarted.stale_orders, [pending])
                        self.assertEqual(json.loads(restarted._state_path.read_bytes())["stale_orders"], [pending])
                        api.order_target_percent.assert_not_called()

    def test_settlement_timeout_orders_require_the_submission_endpoint_after_restart(self):
        primary, backup = LIVE["MQ_ENDPOINT"], LIVE["MQ_ENDPOINT_CANDIDATES"]
        config = dict(LIVE, MQ_ORDER_SETTLEMENT_TIMEOUT_SEC=2)
        for action in ("BUY", "SELL"):
            for submission in (primary, backup):
                with self.subTest(action=action, submission=submission):
                    data = self.root / f"settlement-{action}-{submission}" / "data"
                    data.mkdir(parents=True)
                    self.write(data.parent / ".nav_state.json", self.nav)
                    holding = [{"symbol": "SHSE.600001", "weight": 0.0625, "account_id": self.account_id}]
                    before, target = ([], holding) if action == "BUY" else (holding, [])
                    target_weights = {"600001": 0.0625} if action == "BUY" else {}
                    pending_ack = {"order_id": "pending-1", "status": "pending"}
                    filled = dict(pending_ack, status="filled")
                    unavailable = {primary} if submission == backup else set()
                    current = None
                    settling = True
                    submission_matches = False
                    tick = 1.0
                    api = fake_native()

                    def bind(endpoint):
                        nonlocal current
                        current = endpoint

                    def orders(*_args, **_kwargs):
                        if current in unavailable:
                            raise TimeoutError("offline order fixture")
                        return [pending_ack if settling else filled] if api.order_target_percent.called else []

                    def positions(*_args, **_kwargs):
                        if current in unavailable:
                            raise TimeoutError("offline position fixture")
                        return before if settling or current == submission and not submission_matches else target

                    def submit(symbol, weight, **_kwargs):
                        self.assertEqual(current, submission)
                        self.assertEqual((symbol, weight), ("SHSE.600001", target_weights.get("600001", 0)))
                        return pending_ack

                    def advance(seconds):
                        nonlocal tick
                        tick += seconds

                    api.set_endpoint.side_effect = bind
                    api.get_orders.side_effect = orders
                    api.get_positions.side_effect = positions
                    api.order_target_percent.side_effect = submit
                    with self.native(api), patch.multiple(myquant_bridge.time, monotonic=lambda: tick, sleep=advance):
                        handler = MQSignalHandler(config, MyQuantBridge(config), data_dir=data)
                        if action == "SELL":
                            self.assertTrue(handler.process_signal("600001", "BUY", 95, 10))
                        self.assertTrue(handler.process_signal("600001", action, 95, 10))
                        handler.flush_pending_signals()
                        saved = json.loads(handler._state_path.read_bytes())
                        stale = saved["stale_orders"]
                        [pending] = stale
                        self.assertEqual(stale, handler.stale_orders)
                        self.assertEqual(pending["order_id"], pending_ack["order_id"])
                        self.assertEqual(pending["status"], "pending")
                        self.assertEqual(pending["elapsed_sec"], config["MQ_ORDER_SETTLEMENT_TIMEOUT_SEC"])
                        self.assertEqual(pending["route_key"], handler.bridge._route_key(submission))
                        self.assertNotIn("expected_weights", pending)
                        self.assertEqual(saved["last_upload_time"], 0)
                        api.order_target_percent.assert_called_once()

                        settling = False
                        unavailable = {submission}
                        alternate = MyQuantBridge(config)
                        self.assertEqual(alternate.pull_positions(), target_weights)
                        self.assertEqual(alternate.get_orders(), [filled])
                        self.assertNotEqual(alternate._active_endpoint, submission)

                        restarted = MQSignalHandler(config, MyQuantBridge(config), data_dir=data)
                        self.assertEqual(restarted.reconcile(), "PULL_FAILED")
                        restarted.flush_pending_signals()
                        self.assertEqual(restarted.stale_orders, stale)
                        self.assertEqual(json.loads(restarted._state_path.read_bytes())["stale_orders"], stale)

                        api.set_endpoint.reset_mock()
                        direct = MyQuantBridge(config)
                        self.assertEqual(direct.unresolved_orders(stale, positions=target_weights), stale)
                        self.assertEqual(direct.last_stale_orders, stale)
                        api.set_endpoint.assert_called_once_with(submission)
                        api.order_target_percent.assert_called_once()

                        unavailable.clear()
                        self.assertEqual(alternate.unresolved_orders(stale, positions=target_weights), stale)
                        self.assertEqual(alternate._active_endpoint, submission)
                        submission_matches = True
                        api.set_endpoint.reset_mock()
                        direct = MyQuantBridge(config)
                        self.assertEqual(direct.unresolved_orders(stale, positions=target_weights), [])
                        self.assertEqual(direct.last_stale_orders, [])
                        api.set_endpoint.assert_called_once_with(submission)

                        self.assertEqual(restarted.reconcile(), "MATCH")
                        self.assertEqual(restarted.stale_orders, [])
                        restarted.flush_pending_signals()
                        self.assertEqual(restarted._last_uploaded_weights, target_weights)
                        self.assertFalse(restarted._dirty)
                        api.order_target_percent.assert_called_once()

    def test_unmapped_acknowledgement_routes_skip_broker_probes(self):
        api = fake_native()
        with self.native(api):
            bridge = MyQuantBridge(LIVE)
            legacy = {"order_id": "legacy-1"}
            invalid = [legacy, *(dict(legacy, route_key=key) for key in ("", None, 5, []))]
            for orders in (invalid, [dict(legacy, route_key="0" * 64)]):
                self.assertIs(bridge.unresolved_orders(orders), orders)
                self.assertEqual(bridge.last_stale_orders, orders)
        api.set_endpoint.assert_not_called()
        api.get_orders.assert_not_called()

    def test_mixed_acknowledgement_routes_resolve_only_the_active_route(self):
        filled = [{"order_id": order_id, "status": "filled"} for order_id in ("primary", "backup", "legacy")]
        api = fake_native(get_orders=Mock(return_value=filled))
        with self.native(api):
            bridge = MyQuantBridge(LIVE)
            primary = dict(filled[0], status="pending", route_key=bridge._route_key(LIVE["MQ_ENDPOINT"]))
            backup = dict(filled[1], status="pending", route_key=bridge._route_key(LIVE["MQ_ENDPOINT_CANDIDATES"]))
            legacy = dict(filled[2], status="pending")
            self.assertEqual(bridge.unresolved_orders([backup, primary, legacy]), [backup, legacy])
            self.assertEqual(bridge.last_stale_orders, [backup, legacy])
        api.set_endpoint.assert_called_once_with(LIVE["MQ_ENDPOINT"])

    def test_raw_sina_boolean_price_cannot_authorize_live_buy_or_stop_loss(self):
        for held in (False, True):
            for index, raw_price in enumerate((True, False, None, 1, "1.0")):
                with self.subTest(held=held, raw_price=raw_price):
                    data = self.root / f"quote-{held}-{index}" / "data"
                    data.mkdir(parents=True)
                    self.write(data.parent / ".nav_state.json", self.nav)
                    api = fake_native()
                    if held:
                        api.get_positions.return_value = [{"symbol": "SHSE.600001", "weight": 0.0625}]
                    provider = data_provider.DataProviderManager()

                    def fixture(*, include_spot_fields):
                        return [data_provider._normalize_sina_hqnode_item({
                            "code": "600001", "trade": raw_price, "quote_time": self.clock.isoformat(),
                        }, include_spot_fields=include_spot_fields)]

                    with (
                        self.native(api),
                        patch.object(provider, "_fetch_sina_hqnode", side_effect=fixture),
                        patch.object(data_provider, "datetime", Mock(wraps=datetime, now=lambda tz: self.clock), create=True),
                    ):
                        handler = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=data)
                        self.assertTrue(handler.process_signal("600001", "BUY", 95, 10 if held else 1))
                        snapshot = provider.get_spot_snapshot()
                        usable = snapshot.ok and not snapshot.stale
                        prices = evolution_daemon._extract_latest_prices(snapshot.data, ["600001"]) if usable else {}
                        evolution_daemon._finish_mq_cycle(handler, snapshot.data, lambda: True, lambda: usable)

                    if raw_price is None or isinstance(raw_price, bool):
                        self.assertEqual(prices, {})
                        api.order_target_percent.assert_not_called()
                        self.assertIn("600001", handler.intended_positions)
                    else:
                        self.assertEqual(prices, {"600001": 1.0})
                        expected = 0.0 if held else 0.0625
                        self.assertEqual(api.order_target_percent.call_args.args[:2], ("SHSE.600001", expected))
                        api.order_target_percent.assert_called_once()

    def test_live_state_reloads_under_lock_and_simulation_uses_separate_portfolio(self):
        with self.native(fake_native()):
            first = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=self.data)
            second = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=self.data)
            second.load_state()
            self.assertTrue(first.process_signal("600001", "BUY", 95, 10))
            self.assertTrue(second.process_signal("000001", "BUY", 95, 10))
            self.assertEqual(set(second.intended_positions), {"600001", "000001"})
            before = first._state_path.read_bytes()
            self.assertNotIn(self.account_id.encode(), before)
            self.assertEqual(len(json.loads(before)["account_key"]), 64)
            dry = MQSignalHandler({}, MyQuantBridge({}), data_dir=self.data)
            dry.load_state()
            self.assertEqual(dry.intended_positions, {})
            self.assertTrue(dry.process_signal("600002", "BUY", 95, 10))
            self.assertEqual(first._state_path.read_bytes(), before)

            other = dict(LIVE, MQ_ACCOUNT_ID="offline-other")
            displaced = MQSignalHandler(other, MyQuantBridge(other), data_dir=self.data)
            displaced.load_state()
            self.assertFalse(displaced.process_signal("000002", "BUY", 95, 10))
            self.assertEqual(first._state_path.read_bytes(), before)

    def test_daily_loss_rejects_unknown_or_incomparable_account_snapshots(self):
        for changes in ({"account_id": "offline-other"}, {"account_id": ""},
                        {"status": "fail", "consecutive_failures": 1},
                        {"cum_inout": None}, {"cum_inout": 200},
                        {"prev_cum_inout": None}, {"nav": None}):
            with self.subTest(changes=changes):
                self.assertTrue(risk_control.evaluate_daily_loss_guard(
                    LIVE, self.nav | changes, False, today=DAY))
        base = {"date": "2026-12-14", "nav": 1000, "account_id": self.account_id,
                "timestamp": "2026-12-14T15:10:00+08:00", "cum_inout": 2}
        prior = risk_control.previous_close_nav_sample([
            base,
            base | {"timestamp": "2026-12-14T14:59:59+08:00", "nav": 1100},
            base | {"account_id": "offline-other", "nav": 1200},
            base | {"timestamp": "2026-12-14T15:10:00", "nav": 1300},
        ], DAY, self.account_id)
        self.assertEqual(prior, base)

    def test_non_trading_days_cannot_sample_nav_or_authorize_buys(self):
        api = fake_native(get_cash=Mock(return_value={"nav": 1000, "cum_inout": 0}))
        history = self.data / "mq_nav_history.json"
        self.write(history, [self.nav])
        before_history = history.read_bytes()
        with self.native(api):
            bridge = MyQuantBridge(LIVE)
            for year, month, day in ((2026, 12, 19), (2026, 10, 1), (2030, 1, 3)):
                with self.subTest(day=(year, month, day)):
                    self.clock = datetime(year, month, day, 10, 30, tzinfo=risk_control.MARKET_TZ)
                    sample = self.nav | {"date": self.clock.date().isoformat(), "timestamp": self.clock.isoformat()}
                    self.write(self.nav_state, sample)
                    before_state = self.nav_state.read_bytes()

                    self.assertFalse(mq_sync.cmd_nav(LIVE))
                    self.assertFalse(risk_control.nav_sample_is_fresh(sample, self.account_id, self.clock))
                    self.assertTrue(risk_control.daily_loss_blocked(LIVE, self.data, False, today=self.clock.date()))
                    with patch.object(myquant_bridge, "market_date", return_value=self.clock.date()):
                        with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                            bridge.rebalance({"600001": 0.1})
                    self.assertEqual(self.nav_state.read_bytes(), before_state)

        self.assertEqual(history.read_bytes(), before_history)
        api.get_cash.assert_not_called()
        api.order_target_percent.assert_not_called()

    def test_intraday_nav_refresh_fails_closed_with_comparable_close_required(self):
        self.nav_state.unlink()
        self.write(self.data / "mq_nav_history.json", [
            {"date": "2026-12-14", "nav": 1000, "account_id": self.account_id,
             "timestamp": "2026-12-14T15:10:00+08:00", "cum_inout": 0},
        ])
        api = fake_native(get_cash=Mock(return_value={"nav": 1000, "cum_inout": 0}))
        with self.native(api):
            handler = MQSignalHandler(LIVE, MyQuantBridge(LIVE), data_dir=self.data)
            self.assertTrue(handler.process_signal("600001", "BUY", 95, 10))
            self.assertEqual(api.get_cash.call_count, 1)
            self.clock += timedelta(seconds=299)
            self.assertTrue(handler.process_signal("000001", "BUY", 95, 10))
            self.assertEqual(api.get_cash.call_count, 1)
            self.clock += timedelta(seconds=1)
            api.get_cash.return_value = None
            self.assertFalse(handler.process_signal("600002", "BUY", 95, 10))
            self.assertEqual(api.get_cash.call_count, 2)
            self.assertEqual(json.loads(self.nav_state.read_bytes())["status"], "fail")
            self.assertFalse(handler.process_signal("600002", "BUY", 95, 10))
            self.assertEqual(api.get_cash.call_count, 2)
            self.clock += timedelta(seconds=300)
            api.get_cash.return_value = {"nav": 1000, "cum_inout": 3}
            self.assertFalse(handler.process_signal("600002", "BUY", 95, 10))
            api.order_target_percent.assert_not_called()

    def test_caps_money_conservation_and_dry_run_write_isolation(self):
        rng = random.Random(41092)
        with patch.object(myquant_bridge, "_subprocess_sdk_call") as sdk:
            for _ in range(32):
                risk_pct = rng.uniform(0.01, 25)
                mq_cap = rng.uniform(0.001, 0.30)
                config = {"MQ_DRY_RUN": True, "MQ_SINGLE_POSITION_CAP": mq_cap,
                          "RISK_MAX_POSITION_PCT": risk_pct, "MQ_MAX_POSITIONS": 30}
                bridge = MyQuantBridge(config)
                handler = MQSignalHandler(config, bridge, data_dir=self.data)
                for index in range(10):
                    code = f"6{index:05}"
                    self.assertTrue(handler.process_signal(code, "BUY", 95, 10))
                    self.assertTrue(handler.process_signal(code, "BUY", 95, 10))
                    self.assertLessEqual(handler.intended_positions[code]["target_weight"], min(mq_cap, risk_pct / 100))
                for index, bad in enumerate(BAD_NUMBERS):
                    handler.intended_positions[f"00001{index}"] = {"target_weight": bad}
                weights = handler.build_target_portfolio()
                self.assertEqual(len(weights), 10)
                self.assertLessEqual(sum(weights.values()), 1 + 1e-9)
                self.assertTrue(all(0 <= value <= min(mq_cap, risk_pct / 100) for value in weights.values()))
                self.assertTrue(all(order["dry_run"] for order in bridge.rebalance(weights)))
            sdk.assert_not_called()

    def test_invalid_targets_preflight_before_first_sell(self):
        api = fake_native(get_positions=Mock(return_value=[{"code": "600001", "weight": 0.15}]))
        with self.native(api):
            bridge = MyQuantBridge(dict(LIVE, MQ_MAX_POSITIONS=10, MQ_SINGLE_POSITION_CAP=0.30,
                                        RISK_MAX_POSITION_PCT=30))
            invalid = [
                {"688001": 0.10}, {"SZSE.600001": 0.1},
                {"600002": 0.01, "SHSE.600002": 0.01},
                {f"6{i:05}": 0.01 for i in range(11)},
                {f"6{i:05}": 0.21 for i in range(5)},
                *({"000001": value} for value in (*BAD_NUMBERS, 0.301)),
            ]
            for weights in invalid:
                with self.subTest(weights=weights), self.assertRaises(ValueError):
                    bridge.rebalance(weights)
            api.order_target_percent.assert_not_called()

    def test_black_swan_and_daily_loss_only_allow_verified_reduction(self):
        for reason in ("black_swan", "daily_loss", "unknown"):
            with self.subTest(reason=reason):
                data = self.root / reason / "data"
                data.mkdir(parents=True)
                nav_state = data.parent / ".nav_state.json"
                self.write(nav_state, self.nav)
                config = dict(LIVE)
                api = fake_native()
                api.get_positions.side_effect = lambda *_: [] if api.order_target_percent.called else [
                    {"code": "600001", "weight": 0.1},
                ]
                with self.native(api):
                    handler = MQSignalHandler(config, MyQuantBridge(config), data_dir=data)
                    self.assertTrue(handler.process_signal("600001", "BUY", 90, 10))
                    self.assertTrue(handler.process_signal("000001", "BUY", 90, 10))
                    self.assertTrue(handler.process_signal("600001", "SELL", 0, 0))
                    if reason == "black_swan":
                        config["RISK_BLACK_SWAN_SWITCH"] = "yes"
                    if reason == "daily_loss":
                        self.write(nav_state, self.nav | {"nav": 970, "daily_return_pct": -3})
                    if reason == "unknown":
                        nav_state.unlink()

                    self.assertFalse(handler.process_signal("000001", "BUY", 95, 10))
                    self.assertFalse(handler.process_signal("600005", "BUY", 95, 10))
                    handler.flush_pending_signals()
                    api.order_target_percent.assert_called_once()
                    self.assertEqual(api.order_target_percent.call_args.args[:2], ("SHSE.600001", 0.0))
                    self.assertTrue(handler._dirty)

    def test_nav_boundaries_and_black_swan_switch_domain(self):
        for token in ("on", " TRUE ", 1, "yes"):
            cfg = {"RISK_BLACK_SWAN_SWITCH": token}
            self.assertTrue(risk_control.is_black_swan_active(cfg, dry_run=True))
            for action in ("HOLD", "BUY", "SELL", "WAIT"):
                result = risk_control.apply_risk_policy({"final_decision": action}, {}, cfg)
                self.assertEqual(result["final_decision"], "WAIT" if action in {"HOLD", "BUY"} else action)
        for mode, demon in (("conservative", False), ("conservative", True), ("normal", False)):
            result = risk_control.apply_risk_policy({"final_decision": "BUY"}, {"is_demon": demon}, {"RISK_MODE": mode})
            self.assertEqual(result["final_decision"], "WAIT" if mode == "conservative" and not demon else "BUY")
        self.assertTrue(risk_control.is_black_swan_active({"RISK_BLACK_SWAN_SWITCH": "unknown"}))

        evaluate = risk_control.evaluate_daily_loss_guard
        for loss, blocked in ((2.999, False), (3.0, True), (3.001, True)):
            for dry in (False, True):
                state = self.nav | {"nav": 1000 - loss * 10}
                self.assertIs(evaluate(LIVE, state, dry, today=DAY), blocked)
        for state in (None, {}, {"status": "unknown"}, self.nav | {"date": "2026-12-14"},
                      self.nav | {"status": "fail", "consecutive_failures": 3}):
            self.assertTrue(evaluate(LIVE, state, False, today=DAY))
        self.assertFalse(evaluate({}, None, True, today=DAY))
        self.assertTrue(evaluate(LIVE, self.nav | {"status": "fail", "consecutive_failures": 2}, False, today=DAY))
        self.assertTrue(evaluate({}, {"status": "fail", "consecutive_failures": 3}, True, today=DAY))
        self.assertTrue(evaluate(LIVE, self.nav | {"prev_nav": None, "nav": 960}, False, today=DAY))

    def test_invalid_quotes_confidence_and_symbols_never_create_price_based_orders(self):
        bridge = Mock(dry_run=True, _live_unavailable=False)
        handler = MQSignalHandler({}, bridge, data_dir=self.data)
        invalid = (None, 0, "10", *BAD_NUMBERS)
        for value in invalid:
            self.assertFalse(handler.process_signal("600001", "BUY", 90, value))
            if value != "10":
                self.assertFalse(handler.process_signal("600001", "BUY", value, 10))
        for code in ("", "SHSE.000001", "SZSE.600001", "688001", "６００００１", "999999"):
            self.assertFalse(handler.process_signal(code, "BUY", 90, 10))
        self.assertTrue(handler.process_signal("600001", "BUY", 90, 10))
        for value in invalid:
            self.assertEqual(handler.check_auto_exit(lambda _: {"600001": value}), [])
            self.assertEqual(set(handler.intended_positions), {"600001"})
        bridge.rebalance.assert_not_called()

    def test_nav_guard_reuses_json_until_metadata_changes(self):
        bridge = Mock(dry_run=True, _live_unavailable=False)
        handler = MQSignalHandler({}, bridge, data_dir=self.data)
        with patch.object(Path, "read_bytes", autospec=True, side_effect=Path.read_bytes) as read:
            self.assertEqual(handler._read_nav_state(), self.nav)
            self.assertEqual(handler._read_nav_state(), self.nav)
            self.assertEqual(read.call_count, 1)
            changed = self.nav | {"daily_return_pct": -6.0}
            self.write(self.nav_state, changed)
            self.assertEqual(handler._read_nav_state(), changed)
            self.assertEqual(read.call_count, 2)
        self.assertFalse(handler.process_signal("600001", "BUY", 95, 10))

    def test_herd_calendar_freshness_and_repeat_without_id(self):
        config = {"HERD_MQ_AUTO_TRADE": True, "MQ_RANK_EXEMPT_CONFIDENCE": 70}
        bridge = Mock(dry_run=True, _live_unavailable=False)
        base = {"signal": "ENTRY", "holding": ["600001"], "snapshot_type": "final",
                "strategy_version": "fixture", "prev_holding": [],
                "layer2_candidates": [{"code": "600001", "latest_price": 10, "score": 90}]}
        with patch.object(mq_signal_handler, "market_date", return_value=date(2026, 10, 8)):
            for session, allowed in ((None, False), ("2040-10-08", False), ("2026-10-09", False),
                                     ("2026-10-02", False), ("2026-09-29", False), ("2026-09-30", True)):
                handler = MQSignalHandler(config, bridge, data_dir=self.data)
                signal = base | {"trading_day": session}
                self.assertEqual(bool(handler.process_herd_signal(signal)), allowed)
                self.assertEqual(handler.process_herd_signal(signal), [])
                if allowed:
                    self.assertEqual(handler.intended_positions["600001"]["phase"], "probe")

    def test_fills_are_order_independent_and_enrich_only_today_selected_buys(self):
        buy = {"symbol": "SHSE.600001", "side": 1, "created_at": "2026-12-15T02:00:00+00:00",
               "order_id": "o1", "exec_type": 15, "account_id": LIVE["MQ_ACCOUNT_ID"]}
        part = buy | {"exec_id": "e1", "price": 10, "volume": 100}
        other = buy | {"exec_id": "e2", "price": 12, "volume": 300}
        trades = [
            part, other, dict(part), dict(other), buy | {"status": "filled", "exec_type": None, "volume": 400, "price": 11.5},
            buy | {"side": "SELL", "exec_id": "e3", "price": 8, "volume": 400},
            buy | {"created_at": "2026-12-14", "exec_id": "e4", "price": 9, "volume": 100},
            buy | {"trading_day": "2026-12-14", "exec_id": "conflicting-day", "price": 9, "volume": 100},
            buy | {"account_id": "another-account", "exec_id": "e5", "price": 9, "volume": 100},
            buy | {"exec_type": None, "exec_id": "e6", "price": 9, "volume": 100},
        ]
        rng = random.Random(41035)
        for _ in range(24):
            rng.shuffle(trades)
            fills = myquant_bridge.confirmed_buy_fills(trades, DAY, LIVE["MQ_ACCOUNT_ID"], as_of=self.clock)
            self.assertEqual(fills["600001"]["avg_price"], 11.5)
            self.assertEqual(fills["600001"]["filled_quantity"], 400)

        unrelated = part | {"order_id": "other-order", "exec_id": "other-exec", "price": 8}
        unidentified = part | {"account_id": None, "exec_id": "unknown-owner", "price": 9}
        self.assertEqual(myquant_bridge.confirmed_buy_fills([*trades, unrelated], DAY, self.account_id, as_of=self.clock), {})
        explicit = myquant_bridge.confirmed_buy_fills(
            [*trades, unrelated, unidentified], DAY, self.account_id, order_id="o1", as_of=self.clock,
        )
        self.assertEqual(explicit["600001"]["avg_price"], 11.5)

        handler = MQSignalHandler(dict(LIVE), Mock(dry_run=False), data_dir=self.data)
        handler.intended_positions["600001"] = {"entry_date": DAY.isoformat(), "target_weight": 0.1}
        handler.backfill_execution_prices(trades, day=DAY)
        self.assertEqual(handler.intended_positions["600001"]["execution_price"], 11.5)

        simulation = self.data / "intraday_simulation.json"
        today_buy = {"code": "600001", "timestamp": "2026-12-15 09:59:00", "mq_selected": True,
                     "simulated_decision": "BUY"}
        self.write(simulation, [today_buy, today_buy | {"simulated_decision": "SELL"},
                                today_buy | {"timestamp": "2026-12-14 10:01:00"}])
        self.write(self.data / "mq_execution_report.json", {
            "trades": trades, "date": DAY.isoformat(), "pull_time": "2026-12-15T15:10:00+08:00",
        })
        with patch.object(mq_sync, "market_now", return_value=self.clock.replace(hour=15, minute=10)):
            self.assertTrue(mq_sync.cmd_enrich(LIVE))
        today, sell, yesterday = json.loads(simulation.read_bytes())
        self.assertEqual(today["mq_execution"]["avg_price"], 11.5)
        self.assertNotIn("mq_execution", sell)
        self.assertNotIn("mq_execution", yesterday)

    def test_sync_unknown_partial_and_dry_runs_preserve_real_snapshots(self):
        execution = self.data / "mq_execution_report.json"
        history = self.data / "mq_nav_history.json"
        portfolio = self.data / "mq_portfolio_state.json"
        self.write(execution, {"trades": [{"code": "600001"}]})
        self.write(history, [{"date": "2026-12-14", "nav": 1000, "account_id": self.account_id,
                              "timestamp": "2026-12-14T15:10:00+08:00", "cum_inout": 0}])
        self.write(portfolio, {"broker_snapshot": {"600001": 0.2}})
        originals = {path: path.read_bytes() for path in (execution, history, portfolio, self.nav_state)}
        dry_config = dict(LIVE, MQ_DRY_RUN=True)
        self.assertTrue(mq_sync.cmd_pull(dry_config))
        self.assertTrue(mq_sync.cmd_nav(dry_config))
        self.assertEqual({path: path.read_bytes() for path in originals}, originals)

        bridge = Mock(dry_run=False, _live_unavailable=False, _endpoint_candidates=["fixture.invalid"],
                      _active_endpoint="fixture.invalid", _position_query_timeout_sec=2)
        bridge.connect.return_value = True
        bridge.pull_trades.return_value = []
        bridge.pull_positions.return_value = None
        bridge.get_nav_sample.return_value = None
        with patch.object(mq_sync, "MyQuantBridge", return_value=bridge), patch("sys.stdout", io.StringIO()):
            self.assertFalse(mq_sync.cmd_pull(LIVE))
            self.assertFalse(mq_sync.cmd_probe(LIVE))
            self.assertFalse(mq_sync.cmd_nav(LIVE))
            self.assertFalse(mq_sync.cmd_nav(LIVE))
            self.assertEqual(json.loads(self.nav_state.read_bytes())["consecutive_failures"], 3)
            self.assertEqual({path: path.read_bytes() for path in (execution, history, portfolio)},
                             {path: originals[path] for path in (execution, history, portfolio)})
            bridge.pull_positions.return_value = {}
            self.assertFalse(mq_sync.cmd_pull(LIVE))
            self.assertEqual(json.loads(self.nav_state.read_bytes())["consecutive_failures"], 4)
            bridge.get_nav_sample.return_value = {"nav": 960, "cum_inout": 0}
            self.assertTrue(mq_sync.cmd_pull(LIVE))
        state = json.loads(self.nav_state.read_bytes())
        self.assertEqual((state["status"], state["daily_return_pct"], state["consecutive_failures"]), ("ok", -4.0, 0))

    def test_ranker_filters_before_cache_and_calibration_cache_invalidates(self):
        rng = random.Random(41201)
        positions = {"000010": {}}
        codes = [f"6{i:05}" for i in range(8)]
        for _ in range(32):
            allowed = set(rng.sample(codes, rng.randint(1, len(codes))))
            candidates = [{"code": code, "weight_tier": "unsafe"} for code in [*codes, *codes, "000010"]]
            rng.shuffle(candidates)
            slots = rng.randint(0, 5)
            result = mq_stock_ranker.validate_rank_response(
                {"buy_candidates": [None, *candidates], "hold_assessments": [
                    {"code": "000010", "action": "DUMP"}, {"code": "000010", "action": "HOLD", "conviction": 200},
                    {"code": "000010", "action": "EXIT"}, {"code": "600001", "action": "EXIT"},
                ]}, allowed, positions, 1 + slots,
            )
            codes_out = [row["code"] for row in result["buy_candidates"]]
            self.assertEqual(len(codes_out), len(set(codes_out)))
            self.assertTrue(set(codes_out) <= allowed)
            self.assertLessEqual(len(codes_out), slots)
            self.assertEqual([row["rank"] for row in result["buy_candidates"]], list(range(1, len(codes_out) + 1)))
            self.assertTrue(all(row["weight_tier"] == "normal" for row in result["buy_candidates"]))
            self.assertEqual(result["hold_assessments"], [{"code": "000010", "action": "HOLD", "conviction": 100, "reason": ""}])

        calibration = self.data / "llm_calibration.json"
        self.assertEqual(mq_stock_ranker._load_calibration_stats(calibration)["buy_accuracy"], "N/A")
        self.write(calibration, {"buy_accuracy": 70})
        self.assertEqual(mq_stock_ranker._load_calibration_stats(calibration)["buy_accuracy"], 70)
        self.write(calibration, {"buy_accuracy": 72.5})
        self.assertEqual(mq_stock_ranker._load_calibration_stats(calibration)["buy_accuracy"], 72.5)
        ranker = mq_stock_ranker.MQStockRanker({}, None, "offline")
        herd = {"signal": "ENTRY", "holding": ["600001", "000001", "300001", "688001"]}
        shrink = {"recent_days": [{"pct_chg": -1, "vol_ratio": 0.5}] * 3}
        pool = ["600001", "000001", "300001", "688001", "SZSE.600001"]
        stock_data = {
            "600001": {"current_price": 10, "suspended": True},
            "000001": {"current_price": 10, "limit_down": True},
            "300001": {"current_price": 10, **shrink},
            "688001": {"current_price": 10},
            "SZSE.600001": {"current_price": 10},
        }
        self.assertEqual(ranker._prefilter(pool, stock_data, herd=herd), ["300001"])

    def test_ranker_degrades_empty_model_answers_and_keeps_atomic_cache(self):
        client = Mock()
        model = client.chat.completions.create
        rank_path = self.data / "mq_rank_result.json"
        stock_data = {"600001": {"current_price": 10}}
        with (patch.multiple(mq_stock_ranker, DATA_DIR=self.data, RANK_CACHE_PATH=rank_path),
              patch.object(mq_stock_ranker, "load_herd_signal", return_value={}) as load):
            for content, finish_reason, settings, expected in (
                (None, "length", {}, 8000), ("", "stop", {"MQ_RANKER_MAX_COMPLETION_TOKENS": 100}, 8000),
                ("invalid!!!", "stop", {"MQ_RANKER_MAX_COMPLETION_TOKENS": 16000}, 16000),
                (["unusable"], "stop", {"MQ_RANKER_MAX_COMPLETION_TOKENS": 999999}, 32000),
            ):
                model.return_value = SimpleNamespace(choices=[
                    SimpleNamespace(message=SimpleNamespace(content=content), finish_reason=finish_reason),
                ])
                ranker = mq_stock_ranker.MQStockRanker(settings, client, "offline")
                result = ranker.rank(["600001"], stock_data, {}, {}, "context" * 100)
                self.assertTrue(result["degraded"])
                self.assertEqual(result["buy_candidates"], [])
                self.assertEqual(model.call_args.kwargs["max_completion_tokens"], expected)
                self.assertNotIn("max_tokens", model.call_args.kwargs)
                prompt = model.call_args.kwargs["messages"][0]["content"]
                self.assertIn(("context" * 100)[:500], prompt)
                self.assertNotIn(("context" * 100)[:501], prompt)
                self.assertNotIn("N/A%", prompt)
            self.assertEqual(load.call_count, 4)
            self.assertFalse(rank_path.exists())

            payload = '{"buy_candidates":[{"code":"600001"},{"code":"000001"}],"hold_assessments":[]}'
            model.return_value = SimpleNamespace(choices=[SimpleNamespace(
                message=SimpleNamespace(content=[{"text": payload[:30]}, {"text": payload[30:]}]),
            )])
            ranker = mq_stock_ranker.MQStockRanker({}, client, "offline")
            result = ranker.rank(["600001"], stock_data, {}, {}, "")
            self.assertEqual([row["code"] for row in result["buy_candidates"]], ["600001"])
            old = rank_path.read_bytes()
            with patch.object(risk_control.os, "replace", side_effect=OSError("offline fault")):
                ranker._cache_result(result | {"cycle_id": "pm"})
            self.assertEqual(rank_path.read_bytes(), old)
            self.assertEqual(list(self.data.glob("*.tmp")), [])

    def test_rank_cache_requires_a_current_market_timestamp_and_known_cycle(self):
        rank_path = self.data / "mq_rank_result.json"
        with (patch.object(mq_stock_ranker, "RANK_CACHE_PATH", rank_path),
              patch.object(mq_stock_ranker, "datetime", wraps=datetime) as clock):
            clock.now.return_value = self.clock.replace(hour=13, minute=40)
            for timestamp, cycle, valid in (
                ("2026-12-15 09:35:00", "open", True),
                ("2026-12-15T05:10:00+00:00", "pm", True),
                ("2026-12-14T05:10:00+00:00", "pm", False),
                ("2026-12-15 13:41:00", "pm", False),
                ("2026-12-15 09:35:00", "overnight", False),
                ("2026-12-15", "open", False),
            ):
                with self.subTest(timestamp=timestamp, cycle=cycle):
                    payload = {"timestamp": timestamp, "cycle_id": cycle}
                    self.write(rank_path, payload)
                    result = mq_stock_ranker.MQStockRanker.load_cached_rank()
                    self.assertEqual(result, payload if valid else None)

    def test_runtime_risk_domains_and_default_precedence(self):
        safe = {"MQ_ENABLED": False, "MQ_DRY_RUN": True, "HERD_MQ_AUTO_TRADE": False}
        bounds = {
            "RISK_MAX_POSITION_PCT": (100, 100.1), "RISK_MAX_DAILY_LOSS_PCT": (99.9, 100),
            "MQ_SINGLE_POSITION_CAP": (0.3, 0.31), "MQ_STOP_LOSS_PCT": (0.99, 1),
            "MQ_TAKE_PROFIT_PCT": (5, 5.01),
        }
        for key, (valid, invalid) in bounds.items():
            self.assertEqual(config_loader.validate_config(REQUIRED | {key: valid}), (True, "ok"))
            for value in (0, invalid, None, *BAD_NUMBERS):
                with self.subTest(key=key, value=value):
                    self.assertFalse(config_loader.validate_config(REQUIRED | {key: value})[0])
        for key, invalid in (("RISK_BLACK_SWAN_SWITCH", "maybe"), ("RISK_MODE", "aggressive")):
            self.assertFalse(config_loader.validate_config(REQUIRED | {key: invalid})[0])
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual({key: config_loader.load_runtime_config()[key] for key in safe}, safe)
            dry = config_loader.load_runtime_config("dryrun")
            self.assertEqual({key: dry[key] for key in safe}, safe | {"MQ_ENABLED": True})
            for path in ("config.example.toml", ".env.example"):
                values = config_loader._read_file(BASE / path)
                self.assertEqual({key: str(values[key]).lower() for key in safe},
                                 {key: str(value).lower() for key, value in safe.items()})

        (self.root / "config").mkdir()
        (self.root / "config/default.toml").write_text('MQ_ENABLED = false\nMQ_DRY_RUN = "bad" # note\n')
        (self.root / "config.toml").write_text('MQ_ENABLED = true\n')
        (self.root / ".env").write_text('MQ_TOKEN="fixture#tag" # note\nMQ_ENABLED=false\n')
        (self.root / "config/dryrun.toml").write_text('MQ_ENABLED = true\n')
        with (patch.multiple(config_loader, BASE_DIR=self.root, tomllib=None),
              patch.dict(os.environ, {"MQ_ENABLED": "invalid", "APP_ENV": "dryrun"}, clear=True)):
            cfg = config_loader.load_runtime_config()
            self.assertEqual({key: cfg[key] for key in safe}, safe)
            self.assertEqual(cfg["MQ_TOKEN"], "fixture#tag")

    @unittest.skipUnless(shutil.which("timeout") or shutil.which("gtimeout"), "GNU timeout unavailable")
    def test_shell_wrappers_forward_arguments_and_use_runner_lock_and_timeout(self):
        (self.root / "task_runner.py").write_text(
            "import json, os, sys\nprint(json.dumps([os.getcwd(), *sys.argv[1:]]))\n"
            "sys.exit(int(os.environ.get('FIXTURE_EXIT', '0')))\n",
        )
        env = {"PATH": os.environ["PATH"], "STOCK_BASE_DIR": str(self.root), "PYTHON": sys.executable,
               "PYTHONDONTWRITEBYTECODE": "1", "TMPDIR": str(self.root), "FIXTURE_EXIT": "7"}
        shim_dir = self.root / "bin"
        shim_dir.mkdir()
        shim = shim_dir / "timeout"
        shim.write_text(f"#!{sys.executable}\nimport json, sys\nprint(json.dumps(sys.argv[1:]))\nsys.exit(124)\n")
        shim.chmod(0o700)
        for wrapper, task, timeout in (("run_mq_sync.sh", "mq_sync", 1800), ("run_mq_data_push.sh", "mq_data_push", 1200)):
            args = ["/bin/bash", str(BASE / "ops" / wrapper), "--source", "offline fixture", "literal $()"]
            result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=15)
            self.assertEqual(result.returncode, 7)
            self.assertEqual(json.loads(result.stdout), [str(self.root.resolve()), task, *args[2:]])
            with (self.root / f".{task}.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=15)
            self.assertEqual((result.returncode, result.stdout), (0, ""))
            log = (self.root / "task_runner.log").read_text()
            self.assertIn(f"timeout={timeout}s", log)
            self.assertIn(f"SKIP task={task} reason=lock_held", log)
            budget = subprocess.run(args, env=env | {"PATH": f"{shim_dir}:{env['PATH']}"},
                                    capture_output=True, text=True, timeout=15)
            self.assertEqual(budget.returncode, 124)
            self.assertEqual(json.loads(budget.stdout), ["--signal=TERM", "--kill-after=30s", str(timeout),
                                                         sys.executable, str(self.root / "task_runner.py"), task, *args[2:]])
            self.assertIn(f"END task={task} rc=124 reason=timeout", (self.root / "task_runner.log").read_text())

    def test_report_distinguishes_missing_snapshot_from_confirmed_empty(self):
        with patch.multiple(mq_data_report, MQ_EXECUTION_REPORT=self.data / "exec.json",
                            MQ_NAV_HISTORY=self.data / "nav.json", MQ_PORTFOLIO_STATE=self.data / "portfolio.json"):
            unknown = mq_data_report._build_report_text({}, [], {})
            empty = mq_data_report._build_report_text({"trades": []}, [], {"broker_snapshot": {}})
        self.assertEqual(sum(line.startswith("#") for line in unknown.splitlines()), 5)
        self.assertIn("broker_positions_count: N/A", unknown)
        self.assertIn("broker_positions_count: 0", empty)
        self.assertNotIn(str(self.data), empty)


if __name__ == "__main__":
    unittest.main()
