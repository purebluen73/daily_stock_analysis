from __future__ import annotations

import io
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core import _mq_subprocess_worker as worker
from core import myquant_bridge as mq
from core.myquant_bridge import MyQuantBridge, from_mq_code, to_mq_code


LIVE = {
    "MQ_ENABLED": True, "MQ_DRY_RUN": False, "MQ_TOKEN": "fixture-token",
    "MQ_ACCOUNT_ID": "fixture-account", "MQ_ENDPOINT": "first.invalid:9000",
    "MQ_ENDPOINT_CANDIDATES": "second.invalid:9000",
}


def fake_native(**changes):
    return SimpleNamespace(**({
        "__name__": "gmtrade.api", "OrderType_Market": 2, "PositionSide_Long": 1,
        "set_token": Mock(return_value=None), "set_option": Mock(return_value=None),
        "set_endpoint": Mock(return_value=None), "set_account_id": Mock(return_value=None),
        "get_positions": Mock(return_value=[]), "get_orders": Mock(return_value=[]),
        "get_execution_reports": Mock(return_value=[]), "get_cash": Mock(return_value={"nav": 1000}),
        "order_target_percent": Mock(return_value={"order_id": "fixture-1", "status": 3}),
    } | changes))


def worker_frame(overrides=None, **api_changes):
    request = {
        "v": 1, "cmd": "order_target_percent", "args": ["SHSE.600001", 0.1],
        "token": LIVE["MQ_TOKEN"], "account_id": LIVE["MQ_ACCOUNT_ID"], "endpoint": LIVE["MQ_ENDPOINT"],
    } | (overrides or {})
    api = fake_native(**api_changes)
    output = io.StringIO()
    with (patch.dict(sys.modules, {"gmtrade": SimpleNamespace(api=api)}),
          patch.object(sys, "stdin", io.StringIO(json.dumps(request))), patch.object(sys, "stdout", output)):
        worker.main()
    return json.loads(mq._parse_framed_stdout(output.getvalue())), api


class TestMyQuantCodeConversion(unittest.TestCase):
    def test_to_mq_code_basic(self):
        self.assertEqual(to_mq_code("600519"), "SHSE.600519")
        self.assertEqual(to_mq_code("000001"), "SZSE.000001")

    def test_to_mq_code_star_disabled(self):
        with self.assertRaises(ValueError):
            to_mq_code("688001", allow_star_market=False)
        self.assertEqual(to_mq_code("shse.688001", allow_star_market=True), "SHSE.688001")

    def test_from_mq_code(self):
        self.assertEqual(from_mq_code("SHSE.600519"), "600519")
        self.assertEqual(from_mq_code("SHSE.688001", allow_star_market=True), "688001")
        for code in ("SZSE.600001", "SHSE.000002", "SHSE.999999", "SHSE.６００００１"):
            with self.subTest(code=code), self.assertRaises(ValueError):
                from_mq_code(code)
            with self.assertRaises(ValueError):
                to_mq_code(code)


class _PollingBridge(MyQuantBridge):
    def __init__(self):
        super().__init__({"MQ_DRY_RUN": True})
        self.dry_run = False

    def get_orders(self):
        return [{"order_id": "o1", "status": "pending"}]

    def get_execution_reports(self):
        return []


class TestPolling(unittest.TestCase):
    def test_poll_timeout_sets_stale_orders(self):
        bridge = _PollingBridge()
        tick = [0]

        def sleep(duration):
            tick[0] += duration

        with patch.multiple(mq.time, monotonic=lambda: tick[0], sleep=sleep), self.assertRaises(TimeoutError):
            bridge._poll_settlement(
                [{"order_id": "o1", "code": "600519", "submit_ts": "2026-03-18 10:00:00"}],
                timeout_sec=1, interval_sec=1,
            )
        self.assertEqual([row["order_id"] for row in bridge.last_stale_orders], ["o1"])

    def test_late_order_query_cannot_confirm_settlement(self):
        bridge = _PollingBridge()
        self.addCleanup(setattr, bridge, "_deadline", None)
        bridge._deadline = 3
        tick = [0]

        def late():
            tick[0] = 5
            return [{"order_id": "o1", "status": 3}]

        with (patch.object(mq.time, "monotonic", side_effect=lambda: tick[0]),
              patch.object(bridge, "get_orders", side_effect=late),
              patch.object(bridge, "get_execution_reports") as reports,
              self.assertRaises(TimeoutError)):
            bridge._poll_settlement([{"order_id": "o1"}], 2, 1)
        reports.assert_not_called()
        self.assertEqual(bridge.last_stale_orders[0]["order_id"], "o1")


class TestBrokerRoute(unittest.TestCase):
    def test_worker_warmup_reconnect_and_structured_failover(self):
        for research in (None, SimpleNamespace(__name__="gm.api", get_orders=Mock())):
            with self.subTest(research=research is not None):
                with (patch.multiple(mq, HAS_MYQUANT=research is not None, gmtrade_api=research),
                      patch.object(mq, "_subprocess_sdk_call", side_effect=[
                          [], RuntimeError('{"status":1010,"message":"fixture"}'), [], [], [],
                      ]) as sdk):
                    bridge = MyQuantBridge(dict(LIVE, MQ_GMTRADE_PYTHON=sys.executable))
                    self.assertTrue(bridge.connect())
                    self.assertEqual(bridge.pull_positions(), {})
                    self.assertTrue(bridge.reconnect())
                    self.assertEqual(bridge._active_endpoint, "second.invalid:9000")
                    self.assertEqual([(call.kwargs["cmd"], call.kwargs["endpoint"]) for call in sdk.call_args_list],
                                     [("get_orders", "first.invalid:9000"), ("get_positions", "first.invalid:9000"),
                                      ("get_orders", "second.invalid:9000"), ("get_positions", "second.invalid:9000"),
                                      ("get_orders", "second.invalid:9000")])
                if research:
                    research.get_orders.assert_not_called()

    def test_missing_worker_cannot_appear_to_be_simulation(self):
        with patch.multiple(mq, HAS_MYQUANT=False, gmtrade_api=None):
            bridge = MyQuantBridge(dict(LIVE, MQ_GMTRADE_PYTHON=str(ROOT / "fixture-missing-python")))
            self.assertTrue(bridge.dry_run)
            self.assertTrue(bridge._live_unavailable)
            self.assertFalse(bridge.connect())
            self.assertIsNone(bridge.get_nav())
            self.assertIsNone(bridge.pull_positions())
            self.assertIsNone(bridge.pull_trades())
            with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                bridge.rebalance({})
            dry = MyQuantBridge({"MQ_DRY_RUN": True})
            self.assertTrue(dry.connect())
            self.assertEqual(dry.get_nav(), 1_000_000.0)
            self.assertEqual(dry.pull_positions(), {})
            self.assertEqual(dry.pull_trades(), [])

    def test_native_bind_failures_stop_before_orders_probe(self):
        for setter in ("set_endpoint", "set_account_id"):
            for failure in (Mock(side_effect=RuntimeError("binding failed")), Mock(return_value=False)):
                with self.subTest(setter=setter), patch.multiple(
                    mq, HAS_MYQUANT=True, gmtrade_api=(api := fake_native(**{setter: failure})),
                ):
                    bridge = MyQuantBridge(LIVE)
                    self.assertFalse(bridge.connect())
                    api.get_orders.assert_not_called()
                    api.order_target_percent.assert_not_called()

    def test_native_rebinds_process_global_context_before_a_write(self):
        bound = {}
        target = Mock(side_effect=lambda *_, **kwargs: {
            "order_id": "fixture-1", "status": 3, "account_id": bound["account"],
        })
        api = fake_native(set_endpoint=lambda endpoint: bound.update(endpoint=endpoint),
                          set_account_id=lambda account: bound.update(account=account),
                          order_target_percent=target)
        with patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api):
            first = MyQuantBridge(LIVE)
            second = MyQuantBridge(dict(LIVE, MQ_ACCOUNT_ID="another-fixture", MQ_ENDPOINT="third.invalid"))
            self.assertTrue(first.connect())
            self.assertTrue(second.connect())
            self.assertEqual(bound["account"], "another-fixture")
            order = first._order_target_percent("600001", 0.10)
        self.assertEqual(bound, {"account": LIVE["MQ_ACCOUNT_ID"], "endpoint": LIVE["MQ_ENDPOINT"]})
        self.assertEqual(order["status"], "filled")
        target.assert_called_once()

    def test_nav_uses_total_assets_and_never_falls_back_to_cash_on_bad_positions(self):
        api = fake_native(get_cash=Mock(return_value=SimpleNamespace(nav=1000)))
        with patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api):
            bridge = MyQuantBridge(LIVE)
            self.assertIsNone(bridge.get_cash())
            self.assertEqual(bridge.get_nav(), 1000)
            api.get_positions.assert_not_called()
            api.get_cash.return_value = {"available": 600}
            api.get_positions.return_value = [
                {"symbol": "SHSE.600001", "market_value": 400},
                {"symbol": "SHSE.600001", "market_value": 400},
            ]
            self.assertEqual(bridge.get_nav(), 1000)
            self.assertEqual(bridge.pull_positions(), {"600001": 0.4})
            api.get_positions.side_effect = TimeoutError("fixture query error")
            self.assertIsNone(bridge.get_nav())

    def test_zero_position_weight_cannot_mask_a_positive_value_or_quantity(self):
        api = fake_native()
        row = {"symbol": "SHSE.600001", "weight": 0}
        with patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api):
            bridge = MyQuantBridge(LIVE)
            for fields in ({"market_value": 100}, {"volume": "10"},
                           {"market_value": 100, "volume": 10}):
                with self.subTest(fields=fields):
                    api.get_positions.return_value = [
                        {"symbol": "SHSE.600002", "weight": 0.1}, row | fields,
                    ]
                    self.assertIsNone(bridge.pull_positions())
            for valid in (row, row | {"market_value": "0", "volume": 0},
                          row | {"weight": 0.1, "market_value": 100, "volume": 10}):
                with self.subTest(valid=valid):
                    api.get_positions.return_value = [valid]
                    self.assertEqual(bridge.pull_positions(), {"600001": valid["weight"]})
            api.get_cash.assert_not_called()

    def test_derived_weight_rejects_real_exposure_that_would_become_zero(self):
        api = fake_native()
        symbol = "SHSE.600001"
        with patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api):
            bridge = MyQuantBridge(LIVE)
            api.get_positions.return_value = [{"symbol": symbol, "market_value": 0, "volume": 10}]
            self.assertIsNone(bridge.pull_positions())
            api.get_cash.assert_not_called()

            api.get_cash.return_value = {"nav": 1e308}
            api.get_positions.return_value = [{"symbol": symbol, "market_value": 5e-324}]
            self.assertIsNone(bridge.pull_positions())
            api.get_cash.assert_called_once()

            api.get_cash.return_value = {"nav": 1000}
            for position, weight in (({"market_value": 0, "volume": 0}, 0.0),
                                     ({"market_value": 100, "volume": 10}, 0.1),
                                     ({"weight": 0.1, "volume": 10}, 0.1)):
                with self.subTest(position=position):
                    api.get_positions.return_value = [{"symbol": symbol, **position}]
                    self.assertEqual(bridge.pull_positions(), {"600001": weight})

    def test_position_weights_cannot_mix_cash_from_another_broker_endpoint(self):
        api = fake_native(get_positions=Mock(return_value=[{"symbol": "SHSE.600001", "market_value": 400}]))
        with patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api):
            bridge = MyQuantBridge(LIVE)

            def cash(*_args, **_kwargs):
                bridge._active_endpoint = LIVE["MQ_ENDPOINT_CANDIDATES"]
                return {"nav": 1000}

            api.get_cash.side_effect = cash
            self.assertIsNone(bridge.pull_positions())
            api.order_target_percent.assert_not_called()

    def test_legacy_target_binding_does_not_shift_side_into_order_type(self):
        called = []

        def target(symbol, percent, order_type, price=0, *, account_id):
            called.append((symbol, percent, order_type, price, account_id))
            return {"order_id": "fixture-1", "status": 3}

        with patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=fake_native(order_target_percent=target)):
            bridge = MyQuantBridge(LIVE)
            self.assertTrue(bridge.connect())
            bridge._order_target_percent("600001", 0.1)
        self.assertEqual(called, [("SHSE.600001", 0.1, 2, 0, LIVE["MQ_ACCOUNT_ID"])])

    def test_sell_settlement_precedes_buy_and_rejection_stops_later_legs(self):
        for failed in (False, True):
            activity = []
            holding = [{"symbol": "SHSE.600001", "weight": 0.1}]

            def target(symbol, _weight, **_):
                activity.append(symbol)
                return {"order_id": symbol}

            def orders(_account):
                activity.append("poll")
                if not failed and activity[-2] == "SHSE.600001":
                    holding.clear()
                return [{"order_id": activity[-2], "status": 8 if failed else 3}]

            api = fake_native(order_target_percent=target, get_positions=Mock(return_value=holding),
                              get_orders=Mock(side_effect=[[], *[None] * 2]))
            with (patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api),
                  patch.object(MyQuantBridge, "_risk_blocks_buys", return_value=False)):
                bridge = MyQuantBridge(LIVE)
                self.assertTrue(bridge.connect())
                api.get_orders.side_effect = orders
                if failed:
                    with self.assertRaisesRegex(MyQuantBridge.OrderSettlementFailed, "rejected"):
                        bridge.rebalance({"000001": 0.1}, managed_codes={"000001", "600001"})
                    self.assertEqual(activity, ["SHSE.600001", "poll"])
                    self.assertEqual(bridge.last_stale_orders, [])
                else:
                    self.assertEqual(len(bridge.rebalance({"000001": 0.1}, managed_codes={"000001", "600001"})), 2)
                    self.assertEqual(activity, ["SHSE.600001", "poll", "SZSE.000001", "poll"])

    def test_direct_targets_cannot_liquidate_unmanaged_positions(self):
        api = fake_native(get_positions=Mock(return_value=[{"symbol": "SHSE.600001", "weight": 0.1}]))
        with patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api):
            bridge = MyQuantBridge(LIVE)
            for targets in ({}, {"000001": 0.1}):
                with self.subTest(targets=targets), self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                    bridge.rebalance(targets)
            api.order_target_percent.assert_not_called()
            quote_check = Mock(return_value=False)
            bridge.rebalance({}, managed_codes={"600001"}, quote_check=quote_check)
            quote_check.assert_not_called()
            self.assertEqual(api.get_positions.call_count, 3)
            api.order_target_percent.assert_called_once()
            self.assertEqual(api.order_target_percent.call_args.args[:2], ("SHSE.600001", 0.0))

    def test_confirmed_sell_survives_later_leg_failure_until_positions_match(self):
        account_positions = [{"symbol": "SHSE.600001", "weight": 0.1}]
        api = fake_native(get_positions=Mock(side_effect=(account_positions, [])))
        with (patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api),
              patch.object(MyQuantBridge, "_risk_blocks_buys", side_effect=(False, True))):
            bridge = MyQuantBridge(LIVE)
            with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                bridge.rebalance({"000001": 0.1}, managed_codes={"600001", "000001"})
            self.assertEqual(len(bridge.last_stale_orders), 1)
            self.assertEqual(bridge.last_stale_orders[0]["target_percent"], 0)
            self.assertEqual(len(bridge.unresolved_orders(bridge.last_stale_orders, positions={"600001": 0.1})), 1)
            self.assertEqual(bridge.unresolved_orders(bridge.last_stale_orders, positions={}), [])
            api.order_target_percent.assert_called_once()

    def test_unconfirmed_sell_snapshot_blocks_buy_for_every_failure_shape(self):
        holding = [{"symbol": "SHSE.600001", "weight": 0.1}]
        for snapshot in (holding, None,
                         [{"symbol": "SHSE.600001", "market_value": 0, "volume": 10}],
                         [{"symbol": "SHSE.600002", "weight": 0.1}],
                         [{"symbol": "SZSE.000001", "weight": 0.0, "account_id": "offline-other"}]):
            with self.subTest(snapshot=snapshot):
                api = fake_native(get_positions=Mock(side_effect=(holding, snapshot)))
                with (patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api),
                      patch.object(MyQuantBridge, "_risk_blocks_buys", return_value=False)):
                    bridge = MyQuantBridge(LIVE)
                    with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                        bridge.rebalance({"000001": 0.1}, managed_codes={"600001", "000001"})
                    [sale] = bridge.last_stale_orders
                    self.assertEqual((sale["order_id"], sale["target_percent"]), ("fixture-1", 0.0))
                    api.order_target_percent.assert_called_once()
                    self.assertEqual(api.order_target_percent.call_args.args[:2], ("SHSE.600001", 0.0))

    def test_sell_confirmation_cannot_fail_over_to_another_route(self):
        holding = [{"symbol": "SHSE.600001", "weight": 0.1}]
        api = fake_native(get_positions=Mock(side_effect=(holding, TimeoutError("offline route"), [])))
        with (patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api),
              patch.object(MyQuantBridge, "_risk_blocks_buys", return_value=False)):
            bridge = MyQuantBridge(LIVE)
            with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                bridge.rebalance({"000001": 0.1}, managed_codes={"600001", "000001"})
            self.assertEqual(bridge._active_endpoint, LIVE["MQ_ENDPOINT_CANDIDATES"])
            [sale] = bridge.last_stale_orders
            self.assertEqual(bridge.unresolved_orders([sale], positions={}), [sale])
            api.order_target_percent.assert_called_once()

    def test_mixed_basket_requires_a_quote_for_each_planned_buy(self):
        holding = [{"symbol": "SHSE.600001", "weight": 0.1}]
        api = fake_native(get_positions=Mock(return_value=holding))
        quote_check = Mock(side_effect=lambda code: code == "000001")
        with (patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api),
              patch.object(MyQuantBridge, "_risk_blocks_buys", return_value=False)):
            bridge = MyQuantBridge(LIVE)
            with self.assertRaisesRegex(MyQuantBridge.BrokerStateUnavailable, "blocks increasing"):
                bridge.rebalance({"000001": 0.1, "000002": 0.1},
                                 managed_codes={"600001", "000001", "000002"}, quote_check=quote_check)
            self.assertEqual(quote_check.call_args_list, [call("000001"), call("000002")])
            self.assertEqual(bridge.last_stale_orders, [])
            api.order_target_percent.assert_not_called()

    def test_buy_quote_guard_is_rechecked_after_sell_confirmation(self):
        holding = [{"symbol": "SHSE.600001", "weight": 0.1}]
        api = fake_native(get_positions=Mock(side_effect=(holding, [])))
        api.order_target_percent.side_effect = lambda symbol, *_args, **_kwargs: {
            "order_id": symbol, "status": "filled",
        }
        quote_status = {"000001": iter((True, True)), "000002": iter((True, False))}
        quote_check = Mock(side_effect=lambda code: next(quote_status[code]))
        with (patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api),
              patch.object(MyQuantBridge, "_risk_blocks_buys", return_value=False)):
            bridge = MyQuantBridge(LIVE)
            with self.assertRaisesRegex(MyQuantBridge.BrokerStateUnavailable, "blocks increasing"):
                bridge.rebalance({"000001": 0.1, "000002": 0.1},
                                 managed_codes={"600001", "000001", "000002"}, quote_check=quote_check)
            self.assertEqual(quote_check.call_args_list, [call("000001"), call("000002")] * 2)
            self.assertEqual(api.get_positions.call_count, 2)
            self.assertEqual([order["order_id"] for order in bridge.last_stale_orders],
                             ["SHSE.600001", "SZSE.000001"])
            self.assertEqual([order.args[:2] for order in api.order_target_percent.call_args_list],
                             [("SHSE.600001", 0.0), ("SZSE.000001", 0.1)])

    def test_dry_run_does_not_consume_live_quote_predicate(self):
        quote_check = Mock(return_value=False)
        with patch.object(MyQuantBridge, "_risk_blocks_buys", return_value=False):
            [order] = MyQuantBridge({}).rebalance({"600001": 0.1}, quote_check=quote_check)
        self.assertTrue(order["dry_run"])
        quote_check.assert_not_called()

    def test_late_ack_keeps_order_id_and_blocks_next_submission(self):
        tick = [0]

        def submit(*args, **kwargs):
            tick[0] = 5
            return {"order_id": "late-o1", "status": "filled"}

        api = fake_native(order_target_percent=Mock(side_effect=submit))
        with (patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api),
              patch.object(mq.time, "monotonic", side_effect=lambda: tick[0]),
              patch.object(MyQuantBridge, "_risk_blocks_buys", return_value=False)):
            bridge = MyQuantBridge(dict(LIVE, MQ_REBALANCE_TIMEOUT_SEC=3, MQ_ORDER_SETTLEMENT_TIMEOUT_SEC=2))
            with self.assertRaises(TimeoutError):
                bridge.rebalance({"000001": 0.1, "600001": 0.1})
        self.assertEqual([order["order_id"] for order in bridge.last_stale_orders], ["late-o1"])
        api.order_target_percent.assert_called_once()

    def test_risk_change_between_buys_stops_following_orders(self):
        api = fake_native()
        config = dict(LIVE)

        def submit(*args, **kwargs):
            config["RISK_BLACK_SWAN_SWITCH"] = "on"
            return {"order_id": "confirmed-o1", "status": 3}

        api.order_target_percent.side_effect = submit
        with (patch.multiple(mq, HAS_MYQUANT=True, gmtrade_api=api),
              patch.object(mq, "daily_loss_blocked", return_value=False)):
            bridge = MyQuantBridge(config)
            with self.assertRaises(MyQuantBridge.BrokerStateUnavailable):
                bridge.rebalance({"000001": 0.1, "600001": 0.1})
        api.order_target_percent.assert_called_once()


class TestWorkerProtocol(unittest.TestCase):
    def test_parent_requires_v1_boolean_frames_and_redacts_noise(self):
        payloads = [
            ({"v": 1, "ok": True, "data": []}, 0, True),
            ({"v": 2, "ok": True, "data": []}, 0, False),
            ({"v": 1, "ok": "false", "data": []}, 0, False),
            ({"v": True, "ok": True, "data": []}, 0, False),
            ({"v": 1, "ok": True}, 0, False),
            ({"v": 1, "ok": True, "data": []}, 1, False),
        ]
        for payload, code, accepted in payloads:
            with self.subTest(payload=payload, code=code):
                output = "\n".join(("SDK noise", "__MQ_RESULT__{}", "more noise",
                                    "__MQ_RESULT__" + json.dumps(payload), "trailing noise"))
                process = SimpleNamespace(returncode=code, communicate=Mock(return_value=(
                    output, LIVE["MQ_TOKEN"] + ": " + "0" * 24,
                )))
                with patch.object(mq._sp, "Popen", return_value=process):
                    if accepted:
                        self.assertEqual(mq._subprocess_sdk_call("get_positions", LIVE["MQ_TOKEN"],
                                                                LIVE["MQ_ACCOUNT_ID"], "", gmtrade_python=sys.executable), [])
                    else:
                        with self.assertRaises(RuntimeError) as error:
                            mq._subprocess_sdk_call("get_positions", LIVE["MQ_TOKEN"], LIVE["MQ_ACCOUNT_ID"], "",
                                                    gmtrade_python=sys.executable)
                        self.assertNotIn(LIVE["MQ_TOKEN"], str(error.exception))
                        self.assertNotIn("0" * 24, str(error.exception))

    def test_worker_rejects_invalid_arguments_and_unbound_context(self):
        for request, changes in [
            ({"cmd": "unknown"}, {}), ({"v": True}, {}),
            ({"args": ["SHSE.600001", True]}, {}),
            ({"args": ["SZSE.600001", 0.1]}, {}),
            ({"args": ["SHSE.600001", 0.1, 1, 2]}, {}),
            ({"account_id": ""}, {}), ({"endpoint": ""}, {}),
            ({}, {"set_endpoint": Mock(side_effect=RuntimeError("fixture"))}),
            ({}, {"set_account_id": None}),
        ]:
            with self.subTest(request=request, changes=changes):
                response, api = worker_frame(request, **changes)
                self.assertIs(response["ok"], False)
                api.order_target_percent.assert_not_called()

    def test_worker_keeps_execution_quantities_and_failure_status(self):
        sample = SimpleNamespace(symbol="SHSE.600001", order_id="o1", filled_volume=20, volume=30)
        response, api = worker_frame({"cmd": "get_orders", "args": []}, get_orders=Mock(return_value=[sample]))
        self.assertIs(response["ok"], True)
        self.assertEqual(response["data"][0]["filled_volume"], 20)
        self.assertIsNone(response["data"][0]["status"])
        api.get_orders.assert_called_once()
        response, _ = worker_frame({"cmd": "get_positions", "args": []},
                                   get_positions=Mock(side_effect=RuntimeError('{"status":1010}')))
        self.assertFalse(response["ok"])
        self.assertEqual(response["status"], 1010)

    def test_worker_never_uses_token_only_login_as_account_binding(self):
        calls = []

        def login(token):
            calls.append(token)

        frame, api = worker_frame({"cmd": "get_orders", "args": [LIVE["MQ_ACCOUNT_ID"]]},
                                  set_account_id=None, login=login)
        self.assertFalse(frame["ok"])
        self.assertEqual(calls, [])
        api.get_orders.assert_not_called()


if __name__ == "__main__":
    unittest.main()
