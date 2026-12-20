import fcntl
import json
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from threading import Event
from unittest import mock

from core import report_context_store as context_store
from core import report_pit
from core.report_context_store import get_report_context_for_stock


def _stock(name, decision="WAIT"):
    return {
        "code": "600487",
        "name": name,
        "final_decision": decision,
        "trade_style": "👀观望",
        "reason": name,
        "wyckoff_phase": "Phase E",
        "scenarios": {
            "primary": f"{name} primary",
            "secondary": f"{name} secondary",
            "circuit_breaker": f"{name} circuit",
        },
    }


class ReportContextSelectionTests(unittest.TestCase):
    def test_newer_evening_stock_overrides_stale_watchlist_for_same_stock(self):
        store = {
            "latest": {
                "evening_stock": {
                    "status": "valid",
                    "trade_date": "2026-06-17",
                    "generated_at": "2026-06-17 23:45:07",
                    "stocks": {"600487": _stock("fresh evening", "HOLD")},
                },
                "watchlist": {
                    "status": "valid",
                    "trade_date": "2026-05-24",
                    "generated_at": "2026-05-24 05:31:26",
                    "stocks": {"600487": _stock("stale watchlist")},
                },
            }
        }

        ctx = get_report_context_for_stock(store, "600487", today="2026-06-18")

        self.assertEqual(ctx["selected_type"], "evening_stock")
        self.assertEqual(ctx["selected"]["name"], "fresh evening")

    def test_same_freshness_prefers_watchlist_focus_report(self):
        store = {
            "latest": {
                "evening_stock": {
                    "status": "valid",
                    "trade_date": "2026-06-17",
                    "generated_at": "2026-06-17 23:45:07",
                    "stocks": {"600487": _stock("evening")},
                },
                "watchlist": {
                    "status": "valid",
                    "trade_date": "2026-06-17",
                    "generated_at": "2026-06-17 23:45:07",
                    "stocks": {"600487": _stock("watchlist")},
                },
            }
        }

        ctx = get_report_context_for_stock(store, "600487", today="2026-06-18")

        self.assertEqual(ctx["selected_type"], "watchlist")
        self.assertEqual(ctx["selected"]["name"], "watchlist")


    def test_stale_watchlist_only_is_not_selected_as_last_night(self):
        store = {
            "latest": {
                "evening_stock": None,
                "watchlist": {
                    "status": "valid",
                    "trade_date": "2026-05-24",
                    "generated_at": "2026-05-24 05:31:26",
                    "stocks": {"600487": _stock("stale watchlist")},
                },
            }
        }

        ctx = get_report_context_for_stock(store, "600487", today="2026-12-11")

        self.assertEqual(ctx["selected_type"], "")
        self.assertEqual(ctx["selected"], {})
        self.assertEqual(ctx["watchlist"], {})

    def test_pre_holiday_report_within_age_window_still_selected(self):
        store = {
            "latest": {
                "evening_stock": {
                    "status": "valid",
                    "trade_date": "2026-06-17",
                    "generated_at": "2026-06-17 23:45:07",
                    "stocks": {"600487": _stock("pre-holiday evening", "HOLD")},
                },
                "watchlist": None,
            }
        }

        ctx = get_report_context_for_stock(store, "600487", today="2026-06-26")

        self.assertEqual(ctx["selected_type"], "evening_stock")


class ReportContextCacheTests(unittest.TestCase):
    def setUp(self):
        self.file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "context.json"
        self.enterContext(mock.patch.object(context_store, "REPORT_CONTEXT_PATH", self.file))

    def test_cache_reuses_reads_and_returns_independent_snapshots(self):
        context_store.save_report_context({
            "latest": {"email": {"legacy": True}, "watchlist": {"stocks": {"600487": _stock("original")}}},
            "history": {"email": [{"legacy": True}], "watchlist": [{"hash": "original"}]},
        })
        with mock.patch.object(context_store.json, "load", wraps=json.load) as load:
            first = context_store.load_report_context()
            first["latest"]["watchlist"]["stocks"]["600487"]["scenarios"]["primary"] = "mutated"
            first["history"]["watchlist"][0]["hash"] = "mutated"
            second = context_store.load_report_context()
            self.assertEqual(second["latest"]["watchlist"]["stocks"]["600487"]["scenarios"]["primary"], "original primary")
            self.assertEqual(second["history"]["watchlist"][0]["hash"], "original")
            self.assertNotIn("email", second["latest"])
            self.assertNotIn("email", second["history"])
            load.assert_called_once()

    def test_each_file_identity_component_invalidates_the_snapshot(self):
        def write(file, label, mtime_ns):
            file.write_text(json.dumps({"latest": {}, "history": {}, "updated_at": label}), encoding="utf-8")
            os.utime(file, ns=(mtime_ns, mtime_ns))

        original_time = 1_700_000_000_000_000_000
        write(self.file, "aa", original_time)
        self.assertEqual(context_store.load_report_context()["updated_at"], "aa")

        write(self.file, "bb", original_time + 1_000_000)
        self.assertEqual(context_store.load_report_context()["updated_at"], "bb")
        write(self.file, "ccc", original_time + 1_000_000)
        self.assertEqual(context_store.load_report_context()["updated_at"], "ccc")

        second_path = self.file.with_name("alternate.json")
        write(second_path, "ddd", original_time + 1_000_000)
        with mock.patch.object(context_store, "REPORT_CONTEXT_PATH", second_path):
            self.assertEqual(context_store.load_report_context()["updated_at"], "ddd")
        self.file.unlink()
        self.assertEqual(context_store.load_report_context()["updated_at"], "")

    def test_backfill_cannot_replace_latest_trade_date(self):
        recent = {"trade_date": "2026-06-18", "generated_at": "2026-06-18 11:00:00"}
        context_store.save_report_context({"latest": {"watchlist": recent}, "history": {}})
        with mock.patch.object(report_pit, "market_now", return_value=datetime.fromisoformat("2026-06-20T08:00:00+08:00")):
            outcome = context_store.write_report_context(
                [{"code": "600487", "wyckoff": _stock("backfill")}], "watchlist", "", None, [],
                trade_date="2026-06-17",
            )
        self.assertEqual(outcome["reason"], "older_than_latest")
        self.assertEqual(context_store.load_report_context()["latest"]["watchlist"], recent)

    def test_simultaneous_reports_preserve_both_latest_types(self):
        saving, release = Event(), Event()
        real_save = context_store.save_report_context

        def pause_first_save(payload):
            if payload["latest"]["evening_stock"] is None:
                saving.set()
                if not release.wait(3):
                    raise TimeoutError("waiting to release first report")
            real_save(payload)

        def write(kind):
            return context_store.write_report_context(
                [{"code": "600487", "wyckoff": _stock(kind)}], kind, "", None, [], trade_date="2026-06-18",
            )

        with mock.patch.object(context_store, "save_report_context", side_effect=pause_first_save):
            with ThreadPoolExecutor(max_workers=2) as executor:
                first = executor.submit(write, "watchlist")
                try:
                    self.assertTrue(saving.wait(3))
                    with self.file.with_suffix(".lock").open("a") as lock:
                        with self.assertRaises(BlockingIOError):
                            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    second = executor.submit(write, "evening_stock")
                finally:
                    release.set()
                self.assertTrue(first.result(timeout=3)["upgraded_latest"])
                self.assertTrue(second.result(timeout=3)["upgraded_latest"])

        store = context_store.load_report_context()
        for kind in ("watchlist", "evening_stock"):
            self.assertEqual(store["latest"][kind]["stocks"]["600487"]["reason"], kind)
            self.assertEqual(len(store["history"][kind]), 1)


if __name__ == "__main__":
    unittest.main()
