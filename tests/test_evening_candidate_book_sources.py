import logging
import unittest
from unittest.mock import patch

import pandas as pd

from core import report_context_store
from core.evening_candidate_book import build_mainline_candidate_book
from core.data_provider import ProviderResult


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
