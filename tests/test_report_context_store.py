import unittest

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
                    "trade_date": "2026-06-17",
                    "generated_at": "2026-06-17 23:45:07",
                    "stocks": {"600487": _stock("fresh evening", "HOLD")},
                },
                "watchlist": {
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
                    "trade_date": "2026-06-17",
                    "generated_at": "2026-06-17 23:45:07",
                    "stocks": {"600487": _stock("evening")},
                },
                "watchlist": {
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
                    "trade_date": "2026-06-17",
                    "generated_at": "2026-06-17 23:45:07",
                    "stocks": {"600487": _stock("pre-holiday evening", "HOLD")},
                },
                "watchlist": None,
            }
        }

        ctx = get_report_context_for_stock(store, "600487", today="2026-06-26")

        self.assertEqual(ctx["selected_type"], "evening_stock")


if __name__ == "__main__":
    unittest.main()
