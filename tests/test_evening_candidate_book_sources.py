import logging
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pandas as pd

from core import report_context_store
from core.evening_candidate_book import build_mainline_candidate_book, build_mainline_prompt_block
from core.data_provider import ProviderResult
from core.theme_labels import INDUSTRY_FALLBACK_SOURCE


class FakeHistProvider:
    def __init__(self) -> None:
        self.hist_calls: list[str] = []

    def fetch_hist(self, symbol: str, start: str, end: str) -> ProviderResult:
        self.hist_calls.append(symbol)
        closes = [10 + i * 0.1 for i in range(45)]
        df = pd.DataFrame(
            {
                "date": pd.date_range("2026-05-01", periods=45, freq="D"),
                "close": closes,
                "high": [value + 0.1 for value in closes],
            }
        )
        return ProviderResult(ok=True, data=df, provider="fake", granularity="daily")


class CandidateBookSourceTests(unittest.TestCase):
    def test_filter_before_candidate_budget_keeps_legacy_leaders_and_demon_branch(self):
        provider = FakeHistProvider()
        boards = [{"name": "昨日炸板", "top_gainers": [{"code": "600099"}]}]
        boards.extend({"name": f"方向{i}", "top_gainers": [{"code": f"6000{i:02d}"}]} for i in range(15))
        with patch.object(report_context_store, "load_report_context", return_value={}):
            book = build_mainline_candidate_book(
                market_date="2026-07-01", concepts=boards, demon_stocks=[{"code": "600014.SH"}],
                spot_lookup={}, logger=None, provider=provider,
            )
        self.assertEqual(provider.hist_calls, [f"6000{i:02d}" for i in range(15)])
        dragon, = book["all_stock_roles"]["emotion_dragon"]
        self.assertEqual(dragon["theme"], "方向14")
        self.assertEqual(dragon["source_branches"], ["concept_top_gainer", "demon_stocks"])

    def test_industry_keeps_ordinal_and_capacity_without_borrowing_a_concept(self):
        # Flat history gives a high position but no prior run. Borrowed age would add two roles.
        provider = SimpleNamespace(fetch_hist=lambda *args: SimpleNamespace(
            ok=True, data=pd.DataFrame({"close": [10.0] * 45}),
        ))
        boards = [{"name": "首板块", "source": INDUSTRY_FALLBACK_SOURCE, "top_gainers": {"code": "600002"}},
                  {"name": "电机", "source": INDUSTRY_FALLBACK_SOURCE,
                   "top_gainers": [{"code": "600001", "change_pct": 6.0}]}]
        with (
            patch.object(report_context_store, "load_report_context", return_value={}),
            patch("core.evening_candidate_book._theme_registry_lookup",
                  return_value={"电机": {"state": "growing", "total_day_count": 9}}) as history,
        ):
            book = build_mainline_candidate_book(
                market_date="2026-07-01", concepts=boards, demon_stocks=[],
                spot_lookup={"600001": {"turnover_amount": 14.81}}, logger=None, provider=provider,
            )
        history.assert_not_called()
        roles = book["all_stock_roles"]
        capacity, = roles["capacity_core"]
        self.assertEqual(capacity["features"]["theme_rank"], 2)
        self.assertNotIn("theme_day_count", capacity["features"])
        self.assertEqual(capacity["theme"], "")
        self.assertEqual(capacity["source_branches"], [INDUSTRY_FALLBACK_SOURCE])
        self.assertEqual(book["theme_roles"], [])
        self.assertFalse(roles["elastic_leader"] or roles["second_wave"])
        self.assertIn("行业降级", build_mainline_prompt_block(book))

    def test_each_build_reads_one_context_snapshot_for_all_stocks(self):
        with patch.object(report_context_store, "load_report_context", return_value={}) as load:
            build_mainline_candidate_book(
                market_date="2026-07-01",
                concepts=[{"name": "测试主线", "top_gainers": [{"code": "600001"}, {"code": "600002"}]}],
                demon_stocks=[{"code": "920001"}],
                spot_lookup={},
                logger=logging.getLogger(__name__),
                provider=FakeHistProvider(),
            )
        load.assert_called_once_with()

    def test_uses_spot_lookup_as_market_snapshot_without_hqnode(self) -> None:
        provider = FakeHistProvider()
        concepts = [
            {
                "name": "AI算力",
                "top_gainers": [
                    {"code": "600000", "name": "样本A", "change_pct": 5.5},
                ],
            },
            {
                "name": "数据中心",
                "top_gainers": [
                    {"code": "600000", "name": "样本A", "change_pct": 5.5},
                ],
            }
        ]
        spot_lookup = {
            "600000": {
                "code": "600000",
                "name": "样本A",
                "change_pct": 5.5,
                "turnover_amount": 72.0,
                "turnover_rate": 8.8,
                "float_cap": 520.0,
            }
        }

        book = build_mainline_candidate_book(
            market_date="2026-07-01",
            concepts=concepts,
            demon_stocks=[],
            spot_lookup=spot_lookup,
            logger=logging.getLogger("candidate-book-test"),
            provider=provider,
            runtime_cfg={},
        )

        diagnostics = book["diagnostics"]
        self.assertEqual(diagnostics["market_snapshot_source"], "spot_lookup")
        self.assertEqual(diagnostics["market_snapshot_rows"], 1)
        self.assertEqual(diagnostics["history_success_count"], 1)
        self.assertEqual(provider.hist_calls, ["600000"])
        roles = book["all_stock_roles"]
        flattened = [item for items in roles.values() for item in items]
        self.assertTrue(any(item["features"].get("turnover_amount") == 72.0 for item in flattened))


if __name__ == "__main__":
    unittest.main()
