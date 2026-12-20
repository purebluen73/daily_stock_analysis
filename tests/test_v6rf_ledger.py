from __future__ import annotations

import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from itertools import combinations, permutations, product
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import Mock, patch

import mq_sync
import task_runner
from core import risk_control
from core.ledger_pit import HERD_QUOTE_CLOCK_FIELDS, PITCutoff, herd_quote_status, herd_row_quote
from core.mq_signal_handler import MQSignalHandler
from scripts import quant_herd_daily


DAY = date(2026, 12, 15)
DATE = DAY.isoformat()
TZ = quant_herd_daily.MARKET_TZ
EXECUTED = datetime(2026, 12, 15, 14, 1, tzinfo=TZ)
NOW = EXECUTED.replace(hour=15, minute=30)
SECOND = timedelta(seconds=1)
TICK = timedelta(microseconds=1)
CONFIG = {"MQ_ACCOUNT_ID": "fixture"}
BUY = {"code": "600000", "date": DATE, "action": "BUY", "mq_selected": True}
FILL = {
    "date": DATE, "execution_time": f"{DATE} 14:01:00", "side": "buy", "symbol": "SHSE.600000",
    "account_id": CONFIG["MQ_ACCOUNT_ID"], "order_id": "a", "exec_id": "f", "volume": 100,
    "price": 10, "exec_type": "trade",
}


def write_json(path, payload):
    path.write_text(json.dumps(payload), encoding="utf-8")


def stamp_formats(instant):
    return {
        "shanghai": instant.replace(tzinfo=None).isoformat(" "),
        "utc": instant.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "offset": instant.astimezone(timezone(-timedelta(hours=3, minutes=30))).isoformat(),
        "slash": instant.strftime("%Y/%m/%d %H:%M:%S"),
        "compact": instant.strftime("%Y%m%d%H%M%S"),
        "epoch": int(instant.timestamp()),
        "epoch_ms": str(int(instant.timestamp()) * 1000),
    }


def nanosecond_formats(instant, offset):
    seconds, nanos = divmod(offset, 10**9)
    base = instant + timedelta(seconds=seconds)
    epoch = int(base.timestamp())
    west = timezone(-timedelta(hours=3, minutes=30))
    return {
        "local": f"{base:%Y-%m-%d %H:%M:%S}.{nanos:09d}",
        "utc": f"{base.astimezone(timezone.utc):%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z",
        "offset": f"{base.astimezone(west):%Y-%m-%dT%H:%M:%S},{nanos:09d}-0330",
        "east offset": f"{base.astimezone(timezone(timedelta(hours=5, minutes=45))):%Y-%m-%dT%H:%M:%S}.{nanos:09d}+05:45",
        "cross date": f"{base.astimezone(timezone(timedelta(hours=14))):%Y-%m-%dT%H:%M:%S}.{nanos:09d}+14:00",
        "slash": f"{base:%Y/%m/%d %H:%M:%S}.{nanos:09d}+08:00",
        "epoch seconds": f"{epoch}.{nanos:09d}",
        "epoch milliseconds": f"{epoch * 1000 + nanos // 10**6}.{nanos % 10**6:06d}",
    }


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.data = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.simulation = self.data / "intraday_simulation.json"
        self.report = self.data / "mq_execution_report.json"
        self.clock = NOW
        test = self

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return test.clock.astimezone(tz)

        self.enterContext(patch.object(risk_control, "datetime", Clock))
        self.enterContext(patch.object(mq_sync, "DATA_DIR", self.data))

    def reconcile(self, signals, trades, pull=EXECUTED + SECOND):
        write_json(self.simulation, signals)
        write_json(self.report, {"date": DATE, "trades": trades,
                                 "pull_time": pull.isoformat() if isinstance(pull, datetime) else pull})
        before = self.simulation.read_bytes()
        mq_sync.cmd_enrich(CONFIG)
        after = self.simulation.read_bytes()
        feedback = [item.get("mq_execution", {}) for item in json.loads(after)]
        return before, after, [item.get("filled_quantity") for item in feedback]

    def test_m09_requires_snapshot_at_or_after_a_proven_fill_clock(self):
        no_clock = {key: value for key, value in FILL.items() if key != "execution_time"}
        cases = (
            ("one second early", {"pull_time": f"{DATE} 14:00:59"}, [FILL], False),
            ("missing pull clock", {}, [FILL], False),
            ("date-only pull clock", {"pull_time": DATE}, [FILL], False),
            ("missing execution clock", {"pull_time": f"{DATE} 15:10:00"}, [no_clock], False),
            ("date-only execution clock", {"pull_time": f"{DATE} 15:10:00"},
             [FILL | {"execution_time": DATE}], False),
            ("future fill fragment", {"pull_time": f"{DATE} 14:01:00"},
             [FILL, FILL | {"exec_id": "later", "execution_time": f"{DATE} 14:01:01"}], False),
            ("exact boundary in UTC", {"pull_time": f"{DATE} 06:01:00+00:00"}, [FILL], True),
        )
        for case, clock, trades, should_enrich in cases:
            with self.subTest(case=case):
                write_json(self.simulation, [BUY])
                write_json(self.report, {"date": DATE, "trades": trades, **clock})
                original = self.simulation.read_bytes()
                result = mq_sync.cmd_enrich(CONFIG)
                if should_enrich:
                    self.assertTrue(result)
                    execution = json.loads(self.simulation.read_bytes())[0]["mq_execution"]
                    self.assertEqual((execution["filled_quantity"], execution["avg_price"]), (100, 10))
                else:
                    self.assertEqual(self.simulation.read_bytes(), original)

    def test_m09_process_pull_and_fill_are_ordered_at_every_boundary(self):
        for fill_delta, wall_delta in product((-TICK, timedelta(), TICK), repeat=2):
            with self.subTest(fill_delta=fill_delta, wall_delta=wall_delta):
                self.clock = EXECUTED + wall_delta
                before, after, quantities = self.reconcile(
                    [BUY], [FILL | {"execution_time": (EXECUTED + fill_delta).isoformat()}], pull=EXECUTED,
                )
                expected = fill_delta <= timedelta() <= wall_delta
                self.assertEqual(quantities, [100 if expected else None])
                self.assertEqual(after != before, expected)

    def test_m09_execution_clock_forms_have_the_same_cutoff(self):
        for field, offset in product(("execution_time", "trade_time", "timestamp", "created_at"),
                                     (-SECOND, timedelta(), SECOND)):
            for form, stamp in stamp_formats(EXECUTED + offset).items():
                with self.subTest(field=field, offset=offset, form=form):
                    row = {key: value for key, value in FILL.items() if key != "execution_time"}
                    before, after, quantities = self.reconcile([BUY], [row | {field: stamp}], pull=EXECUTED)
                    self.assertEqual(quantities, [100 if offset <= timedelta() else None])
                    self.assertEqual(after != before, offset <= timedelta())
        for form, stamp in stamp_formats(EXECUTED).items():
            with self.subTest(pull=form):
                self.assertEqual(self.reconcile([BUY], [FILL], pull=stamp)[2], [100])

    def test_m09_execution_identity_includes_normalized_occurrence_time(self):
        pristine = FILL | {"execution_time": EXECUTED.isoformat()}
        cases = (
            ("equivalent clock alias", {"execution_time": None, "trade_time": stamp_formats(EXECUTED)["utc"]}, 100),
            ("equivalent secondary clock", {"created_at": (EXECUTED + TICK).isoformat()}, 100),
            ("contradiction before pull", {"execution_time": (EXECUTED - TICK).isoformat()}, None),
            ("contradiction after pull", {"execution_time": (EXECUTED + SECOND + TICK).isoformat()}, None),
            ("contradiction across markets days", {"execution_time": (EXECUTED + timedelta(days=1)).isoformat()}, None),
            ("duplicate declares different day", {"date": "2026-12-16",
                                                  "execution_time": (EXECUTED + timedelta(days=1)).isoformat()}, None),
            ("conflicting occurrence aliases", {"trade_time": (EXECUTED - TICK).isoformat()}, None),
            ("secondary future clock", {"created_at": (EXECUTED + SECOND + TICK).isoformat()}, None),
            ("future status clock", {"updated_at": (EXECUTED + SECOND + TICK).isoformat()}, None),
            ("past equivalent orphan", {"order_id": None}, 100),
            ("future orphan", {"order_id": None, "execution_time": (EXECUTED + SECOND + TICK).isoformat()}, None),
            ("future incomplete duplicate", {"price": None, "execution_time": (EXECUTED + SECOND + TICK).isoformat()}, None),
            ("missing duplicate clock", {"execution_time": None}, None),
            ("sub-microsecond conflict", {"execution_time": f"{DATE}T14:01:00.0000001+08:00"}, None),
        )
        for name, variant, expected in cases:
            for rows, signal in product(permutations((pristine, pristine | variant)), (BUY, BUY | {"mq_order_id": "a"})):
                with self.subTest(case=name, first=rows[0], explicit="mq_order_id" in signal):
                    before, after, quantities = self.reconcile([signal], rows)
                    self.assertEqual(quantities, [expected])
                    if expected is None:
                        self.assertEqual(after, before)

    def test_m09_sdk_nanoseconds_remain_ordered_at_a_microsecond_cutoff(self):
        self.clock = EXECUTED
        utc_epoch = int(EXECUTED.timestamp())
        for form, before, exact, after in (
            ("iso", f"{DATE}T06:00:59.999999999Z", f"{DATE}T06:01:00.000000000Z", f"{DATE}T06:01:00.000000001Z"),
            ("epoch seconds", f"{utc_epoch - 1}.999999999", str(utc_epoch), f"{utc_epoch}.000000001"),
            ("epoch milliseconds", f"{utc_epoch * 1000 - 1}.999999", str(utc_epoch * 1000), f"{utc_epoch * 1000}.000001"),
        ):
            for fill, eligible in ((before, True), (exact, True), (after, False)):
                with self.subTest(form=form, execution=fill):
                    self.assertEqual(self.reconcile([BUY], [FILL | {"execution_time": fill}], pull=exact)[2],
                                     [100 if eligible else None])
            with self.subTest(form=form, pull=after):
                self.assertEqual(self.reconcile([BUY], [FILL], pull=after)[2], [None])
                self.clock = EXECUTED + TICK
                self.assertEqual(self.reconcile([BUY], [FILL | {"execution_time": after}], pull=after)[2], [100])
                self.clock = EXECUTED

    def test_m09_pull_and_position_feedback_share_the_broker_observation_instant(self):
        config = CONFIG | {"MQ_DRY_RUN": False}
        bridge = Mock(dry_run=False, _live_unavailable=False)
        bridge.pull_trades.return_value = [FILL]
        handler = MQSignalHandler(config, bridge, data_dir=self.data)
        position = {"entry_date": DATE, "target_weight": 0.1}
        handler.intended_positions[BUY["code"]] = position

        # Persistence may take time after the broker response has been observed.
        def save():
            self.clock += 4 * SECOND

        observed = EXECUTED - TICK
        self.clock = observed
        with (
            patch.object(mq_sync, "MyQuantBridge", return_value=bridge),
            patch.object(mq_sync, "MQSignalHandler", return_value=handler),
            patch.object(mq_sync, "sample_nav", return_value=True),
            patch.object(handler, "_pull_reconciliation_positions", return_value={}),
            patch.object(handler, "_save_state", side_effect=save),
        ):
            self.assertTrue(mq_sync.cmd_pull(config))
        self.assertNotIn("execution_price", position)
        self.assertEqual(json.loads(self.report.read_bytes())["pull_time"], observed.isoformat(sep=" "))
        write_json(self.simulation, [BUY])
        self.assertTrue(mq_sync.cmd_enrich(config))
        self.assertNotIn("mq_execution", json.loads(self.simulation.read_bytes())[0])

        handler.backfill_execution_prices([FILL], day=DAY)
        self.assertEqual(position["execution_price"], 10)

    def test_m09_one_physical_order_has_at_most_one_signal_owner(self):
        order = FILL | {"order_id": 701, "cl_ord_id": "client-A", "entrust_no": "route-A"}
        other_order = FILL | {"order_id": 702, "exec_id": "g", "price": 12}
        first = BUY | {"mq_order_id": " 701 ", "timestamp": f"{DATE} 13:59:00"}
        same = BUY | {"order_id": 701, "timestamp": f"{DATE} 14:00:00"}
        other = BUY | {"mq_order_id": "702", "timestamp": f"{DATE} 14:00:30"}
        existing = {"avg_price": 10, "filled_quantity": 100, "commission": None, "status": "filled"}
        cases = (
            ("same reference", [first, same], [order], [None, None]),
            ("same order via client reference", [first, same | {"order_id": "client-A"}], [order], [None, None]),
            ("same order via broker reference", [first, same | {"order_id": "route-A"}], [order], [None, None]),
            ("mismatched code also claims order", [first, same | {"code": "600001"}], [order], [None, None]),
            ("contradictory signal reference", [first | {"order_id": "702"}], [order, other_order], [None]),
            ("two independent orders", [first, other], [order, other_order], [100, 100]),
            ("two implicit signals", [BUY, BUY], [order], [None, None]),
            ("one implicit signal two orders", [BUY], [order, other_order], [None]),
            ("invalid other order still ambiguous", [BUY], [order, other_order | {"execution_time": None}], [None]),
            ("existing explicit claim", [first | {"mq_execution": existing}, same], [order], [100, None]),
            ("legacy existing implicit claim", [BUY | {"mq_execution": existing}, same], [order], [100, None]),
        )
        for name, signals, rows, expected in cases:
            for order_of_signals, order_of_rows in product(permutations(range(len(signals))), permutations(rows)):
                with self.subTest(case=name, signal_order=order_of_signals, first=order_of_rows[0]):
                    before, after, quantities = self.reconcile([signals[i] for i in order_of_signals], order_of_rows)
                    self.assertEqual(quantities, [expected[i] for i in order_of_signals])
                    if not any(expected[i] and "mq_execution" not in signals[i] for i in order_of_signals):
                        self.assertEqual(after, before)

    def test_m09_existing_implicit_feedback_reserves_the_proven_order_across_pulls(self):
        order = FILL | {"cl_ord_id": "client-A"}
        other_order = FILL | {"order_id": "b", "exec_id": "g", "price": 12}
        initial = self.reconcile([BUY], [order])[1]
        implicit = json.loads(initial)[0]
        duplicate = BUY | {"mq_order_id": "client-A", "timestamp": f"{DATE} 14:00:00"}
        independent = BUY | {"mq_order_id": "b", "timestamp": f"{DATE} 14:00:00"}
        _, after, quantities = self.reconcile([implicit, duplicate, independent], [order, other_order])
        self.assertEqual(quantities, [100, None, 100])
        self.assertEqual(json.loads(after)[0], implicit)
        _, after, quantities = self.reconcile([implicit, independent], [other_order])
        self.assertEqual(quantities, [100, 100])
        self.assertEqual(json.loads(after)[0], implicit)

    def test_m09_every_first_subset_and_final_permutation_converges_without_replay_writes(self):
        fills = [FILL | {"exec_id": f"fill-{index}", "price": price,
                         "execution_time": (EXECUTED + index * SECOND).isoformat()}
                 for index, price in enumerate((10, 12, 14))]
        explicit = BUY | {"mq_order_id": "a"}
        for signal, mask, final_order in product((BUY, explicit), range(8), permutations(fills)):
            first = [fill for index, fill in enumerate(fills) if mask & (1 << index)]
            with self.subTest(explicit=signal is explicit, mask=mask, order=[row["exec_id"] for row in final_order]):
                self.reconcile([signal], first, EXECUTED + 4 * SECOND)
                write_json(self.report, {"date": DATE, "trades": final_order,
                                         "pull_time": (EXECUTED + 5 * SECOND).isoformat()})
                self.assertTrue(mq_sync.cmd_enrich(CONFIG))
                contents = self.simulation.read_bytes()
                feedback = json.loads(contents)[0]["mq_execution"]
                self.assertEqual((feedback["filled_quantity"], feedback["avg_price"]), (300, 12))
                self.assertEqual(feedback["broker_order"]["executions"], sorted(fill["exec_id"] for fill in fills))
                stat = self.simulation.stat()
                for _ in range(3):
                    self.assertTrue(mq_sync.cmd_enrich(CONFIG))
                self.assertEqual(self.simulation.read_bytes(), contents)
                self.assertEqual((self.simulation.stat().st_ino, self.simulation.stat().st_mtime_ns),
                                 (stat.st_ino, stat.st_mtime_ns))

    def test_m09_disjoint_pages_preserve_evidence_and_reject_conflicting_replays(self):
        extra = FILL | {"exec_id": "g", "price": 14, "commission": 2}
        first = FILL | {"commission": 1}
        for initial, increment in permutations((first, extra)):
            with self.subTest(first=initial["exec_id"]):
                self.reconcile([BUY], [initial])
                for trades in ([increment], [initial], [initial | {"price": 99}, increment]):
                    write_json(self.report, {"date": DATE, "trades": trades, "pull_time": NOW.isoformat()})
                    self.assertTrue(mq_sync.cmd_enrich(CONFIG))
                    result = json.loads(self.simulation.read_bytes())[0]["mq_execution"]
                    self.assertEqual((result["filled_quantity"], result["avg_price"], result["commission"]), (200, 12, 3))

    def test_m09_increment_never_adds_cumulative_or_changes_order_owner(self):
        self.reconcile([BUY], [FILL])
        initial = self.simulation.read_bytes()
        increment = FILL | {"exec_id": "g", "price": 14}
        cumulative = FILL | {"exec_type": None, "exec_id": "summary", "status": "filled",
                             "filled_volume": 200, "avg_price": 12}
        for bad in (cumulative, increment | {"order_id": "b"}, increment | {"account_id": "other"},
                    increment | {"symbol": "SHSE.600001"}, increment | {"execution_time": "2026-12-14 14:01:00"}):
            with self.subTest(bad=bad):
                write_json(self.report, {"date": DATE, "trades": [bad], "pull_time": NOW.isoformat()})
                self.assertTrue(mq_sync.cmd_enrich(CONFIG))
                self.assertEqual(self.simulation.read_bytes(), initial)
        for trades in permutations((FILL, increment, cumulative)):
            with self.subTest(trades=trades):
                write_json(self.report, {"date": DATE, "trades": trades, "pull_time": NOW.isoformat()})
                self.assertTrue(mq_sync.cmd_enrich(CONFIG))
                result = json.loads(self.simulation.read_bytes())[0]["mq_execution"]
                self.assertEqual((result["filled_quantity"], result["avg_price"], result["commission"]), (200, 12, None))
                self.assertEqual(set(result["broker_order"]["fills"]), {"f", "g"})

    def test_m09_legacy_ownership_upgrades_only_with_atomically_reproducible_old_fills(self):
        self.reconcile([BUY], [FILL])
        baseline = json.loads(self.simulation.read_bytes())
        owner = baseline[0]["mq_execution"]["broker_order"]
        owner.pop("fills")
        owner.pop("code")
        increment = FILL | {"exec_id": "g", "price": 14}
        for trades, expected in (([increment], 100), ([FILL | {"price": 11}, increment], 100), ([FILL, increment], 200)):
            with self.subTest(trades=trades):
                self.assertEqual(self.reconcile(baseline, trades)[2], [expected])

    def test_m09_closed_sessions_cannot_create_feedback(self):
        for day in ("2026-12-13", "2026-10-06", "2027-01-04"):
            with self.subTest(day=day):
                self.clock = datetime.fromisoformat(f"{day} 15:30:00+08:00")
                before, after, quantities = self.reconcile([BUY | {"date": day}], [
                    FILL | {"date": day, "execution_time": f"{day} 14:01:00"},
                ], self.clock)
                self.assertEqual(quantities, [None])
                self.assertEqual(before, after)

    def test_x03_parallel_enrichment_preserves_split_quantities_and_writes_once(self):
        split = FILL | {"exec_id": "g", "execution_time": (EXECUTED + TICK).isoformat(), "price": 12}
        write_json(self.simulation, [BUY])
        write_json(self.report, {"date": DATE, "trades": [FILL, split, FILL],
                                 "pull_time": (EXECUTED + SECOND).isoformat()})
        barrier = Barrier(8, timeout=10)

        def reconcile(_):
            barrier.wait()
            return mq_sync.cmd_enrich(CONFIG)

        with patch.object(mq_sync, "write_json_snapshot", wraps=mq_sync.write_json_snapshot) as write:
            with ThreadPoolExecutor(max_workers=8) as pool:
                self.assertTrue(all(pool.map(reconcile, range(8))))
            original = self.simulation.read_bytes()
            original_inode = self.simulation.stat().st_ino
            self.assertTrue(mq_sync.cmd_enrich(CONFIG))
            write.assert_called_once()
        fill = json.loads(original)[0]["mq_execution"]
        self.assertEqual((fill["filled_quantity"], fill["avg_price"]), (200, 11))
        self.assertEqual(self.simulation.read_bytes(), original)
        self.assertEqual(self.simulation.stat().st_ino, original_inode)

    def test_x03_two_reflection_tasks_write_the_day_ledger_once(self):
        write_json(self.simulation, [BUY])
        write_json(self.report, {"date": DATE, "pull_time": f"{DATE} 15:10:00", "trades": [FILL]})

        def execute(command, **options):
            script = Path(command[1]).name
            if script == "mq_sync.py":
                self.assertEqual(command[2:], ["enrich"])
                return SimpleNamespace(returncode=int(not mq_sync.cmd_enrich(CONFIG)))
            self.assertEqual(script, "self_reflection.py")
            return SimpleNamespace(returncode=0)

        task = "self_reflection"
        with (
            patch.object(task_runner.subprocess, "run", side_effect=execute),
            patch.object(task_runner, "run_post_check", return_value=(True, "fixture")),
            patch.object(mq_sync, "write_json_snapshot", wraps=mq_sync.write_json_snapshot) as write,
        ):
            self.assertEqual(task_runner.run_task(task, task_runner.TASK_REGISTRY[task], []), 0)
            original = self.simulation.read_bytes()
            self.assertEqual(json.loads(original)[0]["mq_execution"]["avg_price"], 10)
            self.assertEqual(task_runner.run_task(task, task_runner.TASK_REGISTRY[task], []), 0)
            self.assertEqual(self.simulation.read_bytes(), original)
            write.assert_called_once()

    def test_x03_preserves_valid_feedback_when_a_later_report_changes(self):
        existing = {"avg_price": 9, "filled_quantity": 100, "commission": None, "status": "filled"}
        other_buy = BUY | {"code": "600001", "mq_execution": {"status": "filled"}}
        other_fill = FILL | {"symbol": "SHSE.600001", "order_id": "b", "exec_id": "g"}
        write_json(self.simulation, [BUY | {"mq_execution": existing}, other_buy])
        write_json(self.report, {"date": DATE, "pull_time": f"{DATE} 15:10:00", "trades": [FILL, other_fill]})

        self.assertTrue(mq_sync.cmd_enrich(CONFIG))
        protected, repaired = json.loads(self.simulation.read_bytes())
        self.assertEqual(protected["mq_execution"], existing)
        self.assertEqual(repaired["mq_execution"]["avg_price"], 10)

    def test_h03_rejects_future_generated_at_with_a_valid_day_index(self):
        archive = self.data / "quant_herd" / "signals" / DATE / "latest.json"
        archive.parent.mkdir(parents=True)
        signal = {
            "date": DATE, "_state": {"day_index": 20},
            "layer2_candidates": [{"code": BUY["code"], "latest_price": 10, "score": 90}],
        }
        market_tz = quant_herd_daily.MARKET_TZ
        cases = (
            (f"{DATE} 15:00:00", f"{DATE} 15:00:00", True),
            (f"{DATE} 07:00:00+00:00", f"{DATE} 15:00:00", True),
            (f"{DATE} 15:00:01", f"{DATE} 15:00:00", False),
            ("2026-12-16 15:00:00", "2026-12-17 15:00:00", False),
            (None, f"{DATE} 15:00:00", True),
        )
        for generated, current, accepted in cases:
            with self.subTest(generated_at=generated, current=current):
                payload = signal if generated is None else signal | {"generated_at": generated}
                write_json(archive, payload)
                instant = datetime.fromisoformat(current).replace(tzinfo=market_tz)

                class Clock(datetime):
                    @classmethod
                    def now(cls, tz=None):
                        return instant.astimezone(tz)

                with (
                    patch.object(quant_herd_daily, "DATA_DIR", self.data),
                    patch.object(quant_herd_daily.dt, "datetime", Clock),
                ):
                    memory = quant_herd_daily._bootstrap_core_memory_from_signals(20)
                self.assertEqual(BUY["code"] in memory, accepted)

    def test_h03_checks_archive_and_body_dates_before_restoring_core_memory(self):
        next_day = "2026-12-16"
        previous_day = "2026-12-14"
        generated = {"generated_at": f"{DATE} 15:00:00"}
        cases = (
            ("future archive without clock", next_day, {"date": next_day}, None),
            ("future archive with valid clock", next_day, {"date": next_day, **generated}, None),
            ("future directory only", next_day, {"date": DATE, **generated}, None),
            ("future date only", DATE, {"date": next_day, **generated}, None),
            ("future trading day only", DATE, {"trading_day": next_day}, None),
            ("future trading day masked by date", DATE, {"date": DATE, "trading_day": next_day}, None),
            ("body newer than archive", previous_day, {"date": DATE}, None),
            ("same-day legacy", DATE, {"date": DATE}, DATE),
            ("legacy trading day", previous_day, {"trading_day": previous_day}, previous_day),
            ("legacy directory fallback", DATE, {}, DATE),
        )

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime(2026, 12, 15, 15, 30, tzinfo=quant_herd_daily.MARKET_TZ).astimezone(tz)

        for case, folder, dates, expected_date in cases:
            with self.subTest(case=case):
                data = self.data / case
                archive = data / "quant_herd" / "signals" / folder / "latest.json"
                archive.parent.mkdir(parents=True)
                write_json(archive, {
                    **dates,
                    "_state": {"day_index": 20},
                    "layer2_candidates": [{"code": BUY["code"], "latest_price": 10, "score": 90}],
                })
                with (
                    patch.object(quant_herd_daily, "DATA_DIR", data),
                    patch.object(quant_herd_daily.dt, "datetime", Clock),
                ):
                    memory = quant_herd_daily._bootstrap_core_memory_from_signals(20)
                if expected_date is None:
                    self.assertEqual(memory, {})
                else:
                    self.assertEqual(memory[BUY["code"]]["last_seen_date"], expected_date)

    def test_h03_every_archive_clock_uses_the_same_pit_boundary_and_score(self):
        for field, offset in product(("generated_at", "snapshot_time", "quote_time"),
                                     (-SECOND, timedelta(), SECOND, timedelta(days=1))):
            boundary = NOW.replace(minute=5) if field == "quote_time" else NOW
            for form, stamp in stamp_formats(boundary + offset).items():
                with self.subTest(field=field, offset=offset, form=form):
                    self.assertEqual(self.memory_score({field: stamp}), 10 if offset <= timedelta() else 0)

    def test_h03_missing_clocks_are_legacy_but_contradictory_evidence_cannot_score(self):
        cases = (
            ("legacy", {}, 10),
            ("null quote with known snapshot", {"quote_time": None, "snapshot_time": NOW.isoformat()}, 10),
            ("malformed snapshot with valid generation", {"snapshot_time": DATE, "generated_at": NOW.isoformat()}, 0),
            ("invalid generation", {"generated_at": None}, 0),
            ("stale status", {"freshness_status": " stale "}, 0),
            ("stale flag", {"stale": True}, 0),
            ("preview", {"snapshot_type": " PREVIEW "}, 0),
            ("quality rejected", {"data_quality": {"quality_gate_passed": False}}, 0),
            ("quote after snapshot", {"quote_time": NOW.isoformat(), "snapshot_time": (NOW - TICK).isoformat()}, 0),
            ("snapshot after generation", {"snapshot_time": NOW.isoformat(),
                                           "generated_at": (NOW - TICK).isoformat()}, 0),
            ("quote from preceding day", {"quote_time": (NOW - timedelta(days=1)).isoformat(),
                                          "snapshot_time": NOW.isoformat()}, 0),
            ("future state day", {"_state": {"day_index": 20, "last_updated": "2026-12-16"}}, 0),
            ("fractional counter", {"_state": {"day_index": 20.9}}, 0),
            ("older than window", {"_state": {"day_index": 4}}, 0),
            ("future counter", {"_state": {"day_index": 21}}, 0),
            ("valid closing quote", {"quote_time": NOW.replace(minute=0).isoformat(),
                                     "snapshot_time": NOW.isoformat()}, 10),
            ("nanosecond before cutoff", {"snapshot_time": f"{DATE} 15:29:59.999999999"}, 10),
            ("nanosecond after cutoff", {"snapshot_time": f"{DATE} 15:30:00.000000001"}, 0),
        )
        for name, extra, score in cases:
            with self.subTest(case=name):
                self.assertEqual(self.memory_score(extra), score)

    def memory_score(self, extra):
        archive = self.data / "quant_herd" / "signals" / DATE / "latest.json"
        archive.parent.mkdir(parents=True, exist_ok=True)
        write_json(archive, self.herd_archive(**extra))
        with (
            patch.object(quant_herd_daily, "DATA_DIR", self.data),
            patch.object(quant_herd_daily.dt, "datetime", risk_control.datetime),
        ):
            memory = quant_herd_daily._bootstrap_core_memory_from_signals(20)
        stock = {"code": BUY["code"], "latest_price": 10.8, "change_pct": 8, "turnover_amount": 120}
        score = quant_herd_daily.score_stock(stock, {}, core_memory=memory, day_index=21)
        return score["breakdown"]["repeat_adjustment"]

    def herd_archive(self, **extra):
        return {
            "date": DATE, "trading_day": DATE, "_state": {"day_index": 20},
            "layer2_candidates": [{"code": BUY["code"], "latest_price": 10, "score": 90, "turnover_amount": 120}],
            **extra,
        }

    def test_h03_future_latest_cannot_replace_earlier_visible_memory(self):
        directory = self.data / "quant_herd" / "signals" / DATE
        directory.mkdir(parents=True)
        write_json(directory / "152959_valid.json", self.herd_archive(generated_at=(NOW - SECOND).isoformat()))
        future = (NOW + SECOND).isoformat()
        write_json(directory / "153001_future.json", self.herd_archive(generated_at=future))
        self.assertEqual(self.memory_score({"generated_at": future}), 10)

    def test_h03_resolves_utc_midnight_and_preserves_microsecond_order(self):
        self.clock = NOW.replace(hour=0, minute=0)
        for offset in (-TICK, timedelta(), TICK):
            for field in ("quote_time", "snapshot_time", "generated_at"):
                stamp = (self.clock + offset).astimezone(timezone.utc).isoformat()
                with self.subTest(field=field, offset=offset):
                    self.assertEqual(self.memory_score({field: stamp}), 10 if not offset and field != "quote_time" else 0)

    def test_h03_daily_run_freezes_the_cutoff_before_market_fetch(self):
        daily = quant_herd_daily
        signal_path = self.data / "quant_herd_signal.json"
        state_path = self.data / "quant_herd_state.json"
        archive = self.data / "quant_herd" / "signals" / DATE / "latest.json"
        archive.parent.mkdir(parents=True)
        future = (NOW + SECOND).isoformat()
        write_json(archive, self.herd_archive(snapshot_time=future))
        future_state = {"last_updated": DATE, "day_index": 21, "core_memory": {
            BUY["code"]: {"last_seen_date": DATE, "last_seen_day_index": 20, "last_seen_close": 10},
        }}
        write_json(signal_path, self.herd_archive(generated_at=future, _state=future_state))
        write_json(state_path, {"last_updated": "2026-12-14", "day_index": 20})
        live_stock = {
            "code": BUY["code"], "latest_price": 10.8, "change_pct": 8, "turnover_amount": 120,
            "turnover_rate": 18, "float_cap": 160, "volume_ratio": 5, "price_pattern": "大涨",
            "quote_time_raw": NOW.replace(minute=0).isoformat(),
        }
        source = "eastmoney_push2delay"

        def fetch():
            self.clock = NOW + 2 * SECOND
            return [live_stock], source, [{"source": source, "quality_gate_passed": True}], None, {}

        with (
            patch.object(daily.dt, "datetime", risk_control.datetime),
            patch.multiple(daily, DATA_DIR=self.data, SIGNAL_PATH=signal_path, STATE_PATH=state_path,
                           LOCK_PATH=self.data / ".lock", HS300_CACHE_PATH=self.data / "no-hs300.json"),
            patch.object(daily, "load_runtime_config", return_value={}),
            patch.object(daily, "fetch_market_snapshot_with_fallback", side_effect=fetch) as market,
            patch.object(daily, "_finalize_signal_outputs", side_effect=lambda signal, *_args, **_kw: signal),
        ):
            report = daily.run_daily()
            market.assert_called_once()
            self.assertEqual(report["layer2_candidates"][0]["repeat_adjustment"], 0)

            source = "sina_hqnode"
            self.clock = NOW
            market.reset_mock()
            with (
                patch.object(daily, "score_stock", wraps=daily.score_stock) as score,
                patch.object(daily, "_remember_core_event", wraps=daily._remember_core_event) as remember,
                patch.object(daily, "_bootstrap_core_memory_from_signals",
                             wraps=daily._bootstrap_core_memory_from_signals) as bootstrap,
            ):
                defensive = daily.run_daily()
            market.assert_called_once()
            self.assertEqual(defensive["_stale_reason"], "degraded_source")
            score.assert_not_called()
            remember.assert_not_called()
            bootstrap.assert_not_called()

    def test_h03_schema_matrix_rejects_unknown_formats_before_scoring(self):
        rows = self.herd_archive()["layer2_candidates"]
        cases = {
            "schema_version": ((1, 2, 3), (True, "3", 4, None)),
            "signal": (("ENTRY", " hold "), (None, "unknown", [])),
            "snapshot_type": ((" final ", "FINAL"), (None, "", "preview", "PREVIEW", [], "new-format")),
            "freshness_status": (("OK", " Warn "), (None, [], "new-format", " stale ", "UNKNOWN")),
            "_stale": ((False,), (True, "false", 0, None)),
            "data_quality": (({"quality_gate_passed": True},),
                             (None, [], "ok", {}, {"quality_gate_passed": False}, {"quality_gate_passed": 1})),
            "holding": (([], [BUY["code"]]), (None, BUY["code"], [600000], [BUY["code"]] * 2)),
            "uniqueness": (({}, {"top1": BUY["code"], "top2": None}),
                           ([], {"top1": {"code": BUY["code"]}}, {"top1": "ABC"})),
            "layer2_candidates": (
                (rows, [rows[0] | {"score": "90"}]),
                ({"a": rows[0]}, [*rows, False], rows * 2, [rows[0] | {"latest_price": True}],
                 *([rows[0] | {"score": value}] for value in (None, True, [], {}, "unknown", "inf", 2.5))),
            ),
            "market_context": (({}, {"layer1_threshold_yi": 60}), ([], {"layer1_threshold_yi": "bad"})),
        }
        for field, (known, unknown) in cases.items():
            for values, expected in ((known, 10), (unknown, 0)):
                for value in values:
                    with self.subTest(field=field, value=value):
                        evidence = {}
                        if field == "schema_version" and value == 3:
                            evidence = {"quote_time": f"{DATE} 15:00:00", "snapshot_time": NOW.isoformat(),
                                        "layer2_candidates": [rows[0] | {"quote_time": f"{DATE} 15:00:00"}]}
                        self.assertEqual(self.memory_score(evidence | {field: value}), expected)

    def test_h03_archive_time_matrix_uses_every_clock_at_nanosecond_precision(self):
        for field, offset in product(("quote_time", "snapshot_time", "generated_at"),
                                     (-10**9, -1000, -1, 0, 1, 1000, 10**9)):
            boundary = NOW.replace(minute=5) if field == "quote_time" else NOW
            for form, stamp in nanosecond_formats(boundary, offset).items():
                with self.subTest(field=field, offset=offset, form=form):
                    self.assertEqual(self.memory_score({field: stamp}), 10 if offset <= 0 else 0)

    def test_h03_immutable_filename_is_an_availability_clock(self):
        directory = self.data / "quant_herd" / "signals" / DATE
        directory.mkdir(parents=True)
        for filename, expected in (("152959_old.json", True), ("153000_equal.json", True),
                                   ("153001_future.json", False), ("246000_invalid.json", False),
                                   ("1_unknown.json", False)):
            for latest in (False, True):
                path = directory / ("latest.json" if latest else filename)
                payload = self.herd_archive()
                if latest:
                    payload["archive_path"] = str(directory / filename)
                write_json(path, payload)
                with self.subTest(filename=filename, latest=latest), patch.object(quant_herd_daily, "DATA_DIR", self.data):
                    memory = quant_herd_daily._bootstrap_core_memory_from_signals(20, as_of=NOW)
                    self.assertEqual(bool(memory), expected)
                path.unlink()

    def test_h03_future_clock_cannot_round_down_in_json_or_hide_in_state(self):
        archive = self.data / "quant_herd" / "signals" / DATE / "latest.json"
        archive.parent.mkdir(parents=True)
        encoded_epoch = nanosecond_formats(NOW, 1)["epoch seconds"]
        for payload in (
            self.herd_archive(generated_at="numeric token"),
            self.herd_archive(_state={"day_index": 20, "last_updated": DATE, "updated_at": "numeric token"}),
        ):
            with self.subTest(payload=payload), patch.object(quant_herd_daily, "DATA_DIR", self.data):
                archive.write_text(json.dumps(payload).replace('"numeric token"', encoded_epoch))
                self.assertEqual(quant_herd_daily._bootstrap_core_memory_from_signals(20, as_of=NOW), {})

    def test_h03_state_and_source_attempts_cannot_postdate_the_snapshot(self):
        published = NOW - SECOND
        for offset in (-1, 0, 1):
            for form, stamp in nanosecond_formats(published, offset).items():
                for evidence in (
                    {"_state": {"day_index": 20, "last_updated": DATE, "updated_at": stamp}},
                    {"_source_attempts": [{"snapshot_time": stamp}]},
                    {"data_quality": {"quality_gate_passed": True, "source_attempts": [{"snapshot_time": stamp}]}},
                ):
                    with self.subTest(offset=offset, form=form, evidence=evidence):
                        self.assertEqual(self.memory_score(evidence | {"generated_at": published.isoformat()}),
                                         10 if offset <= 0 else 0)

    def test_h03_rejects_stale_age_and_closing_quote_conflicts(self):
        daily = quant_herd_daily
        for date_shift in (-30, -1, 0, 1):
            day = (DAY + timedelta(days=date_shift)).isoformat()
            archive = self.data / "quant_herd" / "signals" / day / "latest.json"
            archive.parent.mkdir(parents=True)
            write_json(archive, self.herd_archive(date=day, trading_day=day))
            with self.subTest(day=day), patch.object(daily, "DATA_DIR", self.data):
                self.assertEqual(bool(daily._bootstrap_core_memory_from_signals(20, as_of=NOW)), -1 <= date_shift <= 0)
            archive.unlink()

        intraday = NOW.replace(hour=11)
        for delta in (-1, 0, 1):
            quote = nanosecond_formats(intraday - timedelta(minutes=5), delta)["utc"]
            snapshot = {"snapshot_time": intraday.isoformat(), "quote_time": quote}
            for evidence in (snapshot, {"_source_attempts": [snapshot]},
                             {"data_quality": {"quality_gate_passed": True, "source_attempts": [snapshot]}}):
                with self.subTest(delta=delta, evidence=evidence):
                    self.assertEqual(self.memory_score(evidence), 10 if delta >= 0 else 0)

        close_end = NOW.replace(hour=15, minute=5)
        for delta in (-1, 0, 1):
            for form, quote in nanosecond_formats(close_end, delta).items():
                with self.subTest(delta=delta, form=form):
                    self.assertEqual(self.memory_score({"snapshot_time": NOW.isoformat(), "quote_time": quote}),
                                     10 if delta <= 0 else 0)

    def test_h03_invalid_state_mirror_cannot_reintroduce_memory(self):
        signal_path = self.data / "quant_herd_signal.json"
        state_path = self.data / "quant_herd_state.json"
        old_day = DAY - timedelta(days=1)
        state = {"last_updated": old_day.isoformat(), "day_index": 20, "core_memory": {
            BUY["code"]: {"last_seen_date": old_day.isoformat(), "last_seen_day_index": 20, "last_seen_close": 10},
        }}
        write_json(state_path, state)
        daily = quant_herd_daily
        for fields in ({"freshness_status": "STALE"}, {"generated_at": (NOW + TICK).isoformat()},
                       {"layer2_candidates": [{"code": BUY["code"], "latest_price": []}]},
                       {"date": old_day.isoformat(), "trading_day": old_day.isoformat(),
                        "generated_at": f"{old_day} 15:30:00"}):
            with self.subTest(fields=fields), patch.multiple(daily, SIGNAL_PATH=signal_path, STATE_PATH=state_path):
                embedded = state | {"updated_at": f"{old_day} 15:30:01"}
                write_json(signal_path, self.herd_archive(_state=embedded, **fields))
                cached, recovered = daily._load_snapshot_and_state(PITCutoff(NOW))
                self.assertEqual(cached, {})
                self.assertEqual(recovered["day_index"], 20)
                self.assertEqual(recovered["core_memory"], {})

    def test_h03_state_memory_uses_its_own_observation_clock(self):
        daily = quant_herd_daily
        signal_path = self.data / "quant_herd_signal.json"
        state_path = self.data / "quant_herd_state.json"
        observed = NOW - SECOND
        for offset in (-1, 0, 1):
            for form, stamp in nanosecond_formats(observed, offset).items():
                for embedded in (False, True):
                    state = {"last_updated": DATE, "day_index": 20, "updated_at": observed.isoformat(),
                             "core_memory": {BUY["code"]: {"last_seen_date": DATE, "last_seen_at": stamp,
                                                            "quote_time": f"{DATE} 15:00:00",
                                                            "last_seen_day_index": 20, "last_seen_close": 10}}}
                    with self.subTest(offset=offset, form=form, embedded=embedded), patch.multiple(
                        daily, SIGNAL_PATH=signal_path, STATE_PATH=state_path,
                    ):
                        signal_path.unlink(missing_ok=True)
                        state_path.unlink(missing_ok=True)
                        if embedded:
                            write_json(signal_path, self.herd_archive(_state=state, generated_at=NOW.isoformat()))
                        else:
                            write_json(state_path, state)
                        _, recovered = daily._load_snapshot_and_state(PITCutoff(NOW))
                        self.assertEqual(bool(recovered["core_memory"]), offset <= 0)

    def test_h03_source_quote_clock_uses_the_same_cutoff_before_serialization(self):
        daily = quant_herd_daily
        snapshot_at = NOW.replace(minute=5)
        for nanos in (-1, 0, 1):
            for form, stamp in nanosecond_formats(snapshot_at, nanos).items():
                with self.subTest(nanos=nanos, form=form):
                    snapshot = daily.build_freshness_metadata("fixture", [{"quote_time_raw": stamp}], snapshot_at)
                    if nanos > 0:
                        self.assertIsNone(snapshot["quote_time"])
                        self.assertEqual(snapshot["freshness_status"], "STALE")
                    else:
                        self.assertEqual(snapshot["quote_time"], f"{DATE} 15:04:59.999999999" if nanos else f"{DATE} 15:05:00")

    def test_h03_unusable_row_never_reaches_scoring_memory_or_disclosure(self):
        daily = quant_herd_daily
        self.clock = NOW.replace(minute=5)
        leader = {"code": "600002", "name": "Leader", "latest_price": 10, "change_pct": 8,
                  "turnover_amount": 300, "turnover_rate": 20, "float_cap": 200,
                  "volume_ratio": 3, "price_pattern": "放量大涨", "quote_time_raw": f"{DATE} 15:00:00"}
        bad = leader | {"code": BUY["code"], "name": "UNVERIFIED", "turnover_amount": 120}
        cases = (
            ({"quote_time_raw": f"{DATE} 14:54:59.999999999"}, "invalid_or_stale_clock"),
            ({"quote_time_raw": f"{DATE} 15:05:00.000000001"}, "invalid_or_stale_clock"),
            ({"quote_time_raw": "2026-12-13 15:00:00"}, "invalid_or_stale_clock"),
            ({"quote_time_raw": "15:00:00"}, "invalid_or_stale_clock"),
            ({"tencent_timestamp": f"{DATE} 15:00:01"}, "invalid_or_stale_clock"),
            ({"quote_time_raw": None}, "missing_clock"),
            ({"change_pct": None}, "change_pct"),
        )
        sources = ("eastmoney_push2delay", "sina_hqnode")
        for (changes, reason), held, profile, source in product(cases, (False, True), ("final", "preview"), sources):
            with (
                self.subTest(changes=changes, held=held, profile=profile, source=source),
                tempfile.TemporaryDirectory(dir=self.data) as directory,
            ):
                folder = Path(directory)
                state = {"last_updated": "2026-12-14", "day_index": 20, "holding": [BUY["code"]] if held else []}
                state_path = folder / "state.json"
                write_json(state_path, state)
                state_before = state_path.read_bytes()
                rows = [leader, bad | changes]
                with (
                    patch.object(daily.dt, "datetime", risk_control.datetime),
                    patch.multiple(daily, DATA_DIR=folder, SIGNAL_PATH=folder / "signal.json", STATE_PATH=state_path,
                                   LOCK_PATH=folder / "lock", load_hs300_codes=set),
                    patch.object(daily, "load_runtime_config", return_value={}),
                    patch.object(daily, "fetch_market_snapshot_with_fallback",
                                 return_value=(rows, source, [{"source": source, "quality_gate_passed": True}], None, {})),
                    patch.object(daily, "send_tg_document", return_value={"ok": True, "skipped": True}),
                    patch.object(daily, "send_feishu_document"),
                    patch.object(daily, "score_stock", wraps=daily.score_stock) as score,
                    patch.object(daily, "_remember_core_event", wraps=daily._remember_core_event) as remember,
                    patch.object(daily, "_bootstrap_core_memory_from_signals",
                                 wraps=daily._bootstrap_core_memory_from_signals) as bootstrap,
                ):
                    result = daily.run_daily(profile)
                    if source == "sina_hqnode":
                        self.assertEqual(result["_stale_reason"], "degraded_source")
                        self.assertIs(result["data_quality"]["quality_gate_passed"], True)
                        self.assertIs(result["eval_eligible"], False)
                        score.assert_not_called()
                        remember.assert_not_called()
                        bootstrap.assert_not_called()
                        self.assertEqual(state_path.read_bytes(), state_before)
                        continue
                    self.assertNotIn(BUY["code"], {args.args[0]["code"] for args in score.call_args_list})
                    self.assertNotIn(BUY["code"], daily._bootstrap_core_memory_from_signals(21))
                self.assertIn(reason, result["quote_exclusions"] | result["missing_quote_fields"])
                for key in ("layer2_candidates", "core_watchlist", "holding_quotes"):
                    self.assertNotIn(BUY["code"], {row["code"] for row in result.get(key, [])})
                self.assertNotIn("UNVERIFIED", Path(result["report_path"]).read_text())
                if held:
                    self.assertEqual((result["signal"], result["holding"], result["_state"]), ("WAIT", state["holding"], state))
                else:
                    self.assertEqual(result["layer2_candidates"][0]["quote_time"], f"{DATE} 15:00:00")

    def test_h03_archive_candidate_must_prove_its_own_clock_as_of_snapshot(self):
        observed = f"{DATE} 15:05:00"
        candidate = self.herd_archive()["layer2_candidates"][0]
        for field, (stamp, score) in product(
            ("quote_time", "quote_time_raw", "tencent_timestamp"),
            ((f"{DATE} 14:54:59.999999999", 0), (f"{DATE} 14:55:00", 10),
             (observed, 10), (observed + ".000000001", 0), (None, 0)),
        ):
            with self.subTest(field=field, stamp=stamp):
                self.assertEqual(self.memory_score({"schema_version": 3, "snapshot_time": observed,
                                                   "quote_time": f"{DATE} 15:00:00",
                                                   "layer2_candidates": [candidate | {field: stamp}]}), score)

    def test_h03_each_alias_agrees_at_every_window_boundary_and_key_order(self):
        intraday = NOW.replace(hour=14, minute=0)
        close = NOW.replace(minute=5)
        boundaries = (
            (intraday, intraday, ("OK", "OK", "STALE")),
            (intraday, intraday - timedelta(minutes=2), ("WARN", "OK", "OK")),
            (intraday, intraday - timedelta(minutes=5), ("STALE", "WARN", "WARN")),
            (close, close - timedelta(minutes=10), ("STALE", "OK", "OK")),
            (close, close, ("OK", "OK", "STALE")),
            (NOW, close, ("OK", "OK", "STALE")),
        )
        for field, (snapshot, boundary, expected) in product(HERD_QUOTE_CLOCK_FIELDS, boundaries):
            for nano, status in zip((-1, 0, 1), expected):
                for encoding, clock in nanosecond_formats(boundary, nano).items():
                    with self.subTest(field=field, snapshot=snapshot, boundary=boundary, nano=nano, encoding=encoding):
                        self.assertEqual(herd_quote_status(clock, snapshot), status)
                        self.assertEqual(herd_row_quote({field: clock}, snapshot).status, status)
        for (left, right), nanos, reverse in product(combinations(HERD_QUOTE_CLOCK_FIELDS, 2), (0, 1), (False, True)):
            base = close - timedelta(minutes=5)
            fields = [(left, base.isoformat()), (right, nanosecond_formats(base, nanos)["epoch milliseconds"])]
            with self.subTest(left=left, right=right, nanos=nanos, reverse=reverse):
                self.assertEqual(herd_row_quote(dict(fields[::-1] if reverse else fields), close).status,
                                 "STALE" if nanos else "OK")

    def test_h03_placeholders_and_local_clock_need_an_explicit_source_session(self):
        for field, day in product(HERD_QUOTE_CLOCK_FIELDS,
                                  ({}, {"date": DATE}, {"trade_date": "20261215"}, {"trading_day": "2026/12/15"},
                                   {"date": "2026-12-14"}, {"trading_day": DATE, "trade_date": "2026-12-14"})):
            with self.subTest(field=field, day=day):
                expected = "OK" if len(day) == 1 and next(iter(day.values())).replace("-", "").replace("/", "") == "20261215" else "STALE"
                self.assertEqual(herd_row_quote(day | {field: "15:00:00"}, NOW).status, expected)
        for field, absent in product(HERD_QUOTE_CLOCK_FIELDS, (None, "", "--", "null", " 0.0 ", 0)):
            with self.subTest(field=field, absent=absent):
                self.assertEqual(herd_row_quote({field: absent}, NOW).status, "UNKNOWN")
        for day, hour, expected in ((DATE, "15:00:00", "OK"), (DATE, "11:30:00", "OK"),
                                      (DATE, "11:30:00.000000001", "STALE"), (DATE, "12:05:00", "STALE"),
                                      (DATE, "08:55:00", "STALE"), ("2026-12-13", "15:00:00", "STALE"),
                                      ("2026-10-06", "15:00:00", "STALE"), ("2027-01-04", "15:00:00", "STALE")):
            with self.subTest(day=day, hour=hour):
                stamp = f"{day} {hour}"
                self.assertEqual(herd_quote_status(stamp, stamp), expected)

    def test_h03_valid_holding_below_l2_is_archived_and_consumed_as_holding_only(self):
        daily = quant_herd_daily
        held_stock = {"code": BUY["code"], "name": "Held", "latest_price": 10, "change_pct": 6,
                      "turnover_amount": 20, "turnover_rate": 20, "float_cap": 200, "volume_ratio": 3,
                      "quote_time_raw": f"{DATE} 15:00:00"}
        leader = held_stock | {"code": "600002", "name": "Leader", "turnover_amount": 120}
        state = self.data / "state.json"
        write_json(state, {"last_updated": "2026-12-14", "day_index": 20, "holding": [BUY["code"]],
                           "prev_signal": "HOLD", "last_exit": {"600002": 20}})
        bridge = Mock(dry_run=True)
        source = "tencent_qt_sina_universe"
        with (
            patch.object(daily.dt, "datetime", risk_control.datetime),
            patch.multiple(daily, DATA_DIR=self.data, SIGNAL_PATH=self.data / "signal.json", STATE_PATH=state,
                           LOCK_PATH=self.data / "lock", load_hs300_codes=set),
            patch.object(daily, "load_runtime_config", return_value={}),
            patch.object(daily, "fetch_market_snapshot_with_fallback", return_value=(
                [held_stock, leader], source, [{"source": source, "quality_gate_passed": True}], None, {},
            )),
            patch.object(daily, "send_tg_document", return_value={"ok": True, "skipped": True}),
            patch.object(daily, "send_feishu_document"),
        ):
            result = daily.run_daily()
            self.assertEqual((result["signal"], result["holding"]), ("HOLD", [BUY["code"]]))
            self.assertEqual([row["code"] for row in result["layer2_candidates"]], [leader["code"]])
            holding_quote, = result["holding_quotes"]
            self.assertEqual((holding_quote["code"], holding_quote["quote_time"]), (BUY["code"], f"{DATE} 15:00:00"))
            self.assertEqual(daily._bootstrap_core_memory_from_signals(21)[BUY["code"]]["last_seen_role"], "holding")
            handler = MQSignalHandler({}, bridge, data_dir=self.data)
            self.assertEqual(handler.process_herd_signal(result), [f"HERD_HOLD: {BUY['code']} conf=75 score=89 price=10.0"])
            self.assertEqual(handler.process_herd_signal(result | {
                "signal_id": "degraded", "data_quality": result["data_quality"] | {"degraded_mode": True},
            }), [])
            for changes in ({"quote_time": None}, {"quote_time": f"{DATE} 15:05:00.000000001"}, {"score": None}):
                self.assertEqual(handler.process_herd_signal(result | {"signal_id": "bad", "holding_quotes": [holding_quote | changes]}), [])
        bridge.assert_not_called()

    def test_m09_selection_fill_pull_wall_boundary_matrix(self):
        for signal_offset, fill_offset in product((-1, 0, 1), repeat=2):
            for form, stamp in nanosecond_formats(EXECUTED, signal_offset).items():
                for pull_offset in (-1, 0, 1):
                    for wall_offset in (0, 1000):
                        with self.subTest(form=form, signal=signal_offset, fill=fill_offset,
                                          pull=pull_offset, wall=wall_offset):
                            self.clock = EXECUTED + timedelta(microseconds=wall_offset // 1000)
                            pull = nanosecond_formats(EXECUTED, pull_offset)[form]
                            fill = nanosecond_formats(EXECUTED, fill_offset)[form]
                            expected = signal_offset <= fill_offset <= pull_offset <= wall_offset
                            before, after, quantities = self.reconcile(
                                [BUY | {"timestamp": stamp}], [FILL | {"execution_time": fill}], pull=pull,
                            )
                            self.assertEqual(quantities, [100 if expected else None])
                            self.assertEqual(before != after, expected)

    def test_m09_unquoted_json_and_sdk_clocks_retain_nanoseconds(self):
        from core._mq_subprocess_worker import _plain_value

        class SdkTimestamp:
            def ToDatetime(self, tzinfo):
                return EXECUTED.astimezone(tzinfo)

            def ToJsonString(self):
                return nanosecond_formats(EXECUTED, 1)["utc"]

        self.assertEqual(_plain_value(SdkTimestamp()), SdkTimestamp().ToJsonString())
        self.clock = EXECUTED
        for offsets in ((0, 0), (1, 0), (0, 1)):
            fill, pull = [nanosecond_formats(EXECUTED, offset)["epoch seconds"] for offset in offsets]
            write_json(self.simulation, [BUY])
            self.report.write_text(json.dumps({"date": DATE, "trades": [FILL | {"execution_time": "fill clock"}],
                                               "pull_time": "pull clock"})
                                   .replace('"fill clock"', fill).replace('"pull clock"', pull))
            with self.subTest(offsets=offsets):
                mq_sync.cmd_enrich(CONFIG)
                self.assertEqual("mq_execution" in json.loads(self.simulation.read_bytes())[0], offsets == (0, 0))

    def test_m09_unique_execution_key_cannot_fund_two_orders(self):
        first = BUY | {"mq_order_id": "a"}
        second = BUY | {"mq_order_id": "b"}
        for first_field, second_field, orders, signals in product(
            ("exec_id", "execution_id"), ("exec_id", "execution_id"), (False, True), (False, True),
        ):
            with self.subTest(first=first_field, second=second_field, orders=orders, signals=signals):
                row = {key: value for key, value in FILL.items() if key != "exec_id"}
                claims = [first, second]
                fills = [row | {first_field: "unique-fill"}, row | {"order_id": "b", second_field: "unique-fill"}]
                before, after, quantities = self.reconcile(claims[::(-1 if signals else 1)], fills[::(-1 if orders else 1)])
                self.assertEqual(quantities, [None, None])
                self.assertEqual(after, before)

    def test_m09_complementary_order_aliases_share_one_execution_key(self):
        left = FILL
        right = (FILL | {"cl_ord_id": "client"}).copy()
        del right["order_id"]
        for rows, alias in product(permutations((left, right)), ("a", "client")):
            with self.subTest(rows=rows, alias=alias):
                self.assertEqual(self.reconcile([BUY | {"mq_order_id": alias}], rows)[2], [100])
                self.assertEqual(self.reconcile([BUY | {"mq_order_id": "a"}, BUY | {"mq_order_id": "client"}], rows)[2],
                                 [None, None])

    def test_m09_persisted_ownership_survives_alias_only_reports(self):
        aliases = {"order_id": "a", "cl_ord_id": "client", "entrust_no": "route"}
        for alias, exec_id, code in product(aliases.values(), ("f", "later"), (BUY["code"], "600001")):
            with self.subTest(alias=alias, execution=exec_id, code=code):
                initial = self.reconcile([BUY], [FILL | aliases])[1]
                existing = json.loads(initial)[0]
                current = FILL | {"symbol": "SHSE." + code, "order_id": alias, "exec_id": exec_id}
                claim = BUY | {"code": code, "mq_order_id": alias}
                before, after, quantities = self.reconcile([existing, claim], [current])
                self.assertEqual(quantities, [100, None])
                self.assertEqual(after, before)

    def test_m09_malformed_fragment_cannot_be_hidden_by_a_valid_duplicate(self):
        variants = (
            {"execution_id": "conflicting"}, {"side": "SELL"}, {"side": []},
            {"order_id": []}, {"updated_at": " "}, {"exec_type": "unknown"},
        )
        for edit in variants:
            for rows in permutations((FILL, FILL | edit)):
                with self.subTest(edit=edit, first=rows[0]):
                    before, after, quantities = self.reconcile([BUY], rows)
                    self.assertEqual(quantities, [None])
                    self.assertEqual(after, before)

    def test_m09_malformed_cumulative_values_cannot_fall_back_to_order_volume(self):
        summary = FILL | {"status": "filled", "exec_type": None, "exec_id": None}
        for field in ("filled_quantity", "filled_volume", "filled_qty", "quantity", "commission"):
            for value in (None, 100, True, [], "unknown", "inf"):
                with self.subTest(field=field, value=value):
                    before, after, quantities = self.reconcile([BUY], [summary | {field: value}])
                    valid = value is None or type(value) is int
                    self.assertEqual(quantities, [100 if valid else None])
                    self.assertEqual(before != after, valid)

    def test_m09_rejects_unrecognized_ledger_shapes_without_writing(self):
        report = {"date": DATE, "pull_time": EXECUTED.isoformat(), "trades": [FILL]}
        bad_reports = (report | {"date": []}, report | {"dry_run": 0}, report | {"trades": [FILL, "unknown"]},
                       report | {"schema_version": 21}, report | {"account_id": "another"})
        for bad_report in bad_reports:
            with self.subTest(report=bad_report):
                write_json(self.simulation, [BUY])
                write_json(self.report, bad_report)
                before = self.simulation.read_bytes()
                self.assertFalse(mq_sync.cmd_enrich(CONFIG))
                self.assertEqual(self.simulation.read_bytes(), before)

        for token in ('"mq_selected": false, "mq_selected": true', '"metric": NaN'):
            write_json(self.report, report)
            self.simulation.write_text(json.dumps([BUY]).replace('"mq_selected": true', '"mq_selected": true, ' + token))
            before = self.simulation.read_bytes()
            with self.subTest(token=token):
                self.assertFalse(mq_sync.cmd_enrich(CONFIG))
                self.assertEqual(self.simulation.read_bytes(), before)
