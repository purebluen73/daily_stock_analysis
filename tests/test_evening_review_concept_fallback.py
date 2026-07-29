import logging
import unittest
from unittest.mock import patch

import pandas as pd

import evening_review
from core.data_provider import ProviderResult
from core.evening_candidate_book import build_mainline_candidate_book


class _NoHistoryProvider:
    def fetch_hist(self, symbol, start, end):
        return ProviderResult(
            ok=False,
            data=None,
            provider="test",
            granularity="daily",
            error="history disabled",
        )


def _industry_rows(leader_name):
    return pd.DataFrame(
        [
            {
                "板块": f"行业{index:02d}",
                "涨跌幅": 4.0 - index * 0.1,
                "领涨股": leader_name,
                "领涨股-涨跌幅": 7.1,
            }
            for index in range(15)
        ]
    )


class EveningReviewConceptFallbackTests(unittest.TestCase):
    def test_industry_leader_resolves_to_same_day_spot_code(self):
        spot_lookup = {
            "600001": {
                "code": "600001",
                "name": "样本股份",
                "change_pct": 7.1,
            }
        }

        concepts = evening_review.parse_concepts_from_industry_summary(
            _industry_rows(" 样本股份 "),
            spot_lookup=spot_lookup,
            theme_registry_snapshot={},
            market_date="2026-07-29",
            logger=logging.getLogger("test_evening_review_concept_fallback"),
        )

        self.assertEqual(concepts[0]["top_gainers"][0]["code"], "600001")
        book = build_mainline_candidate_book(
            market_date="2026-07-29",
            concepts=concepts,
            demon_stocks=[],
            spot_lookup=spot_lookup,
            logger=logging.getLogger("test_evening_review_concept_fallback"),
            provider=_NoHistoryProvider(),
            runtime_cfg={"EVENING_CANDIDATE_HISTORY_BUDGET_SEC": "1"},
        )
        self.assertEqual(book["diagnostics"]["candidate_count"], 1)
        self.assertEqual(book["diagnostics"]["history_attempt_count"], 1)
        self.assertEqual(book["observe_only"][0]["code"], "600001")

    def test_ambiguous_spot_name_is_not_substituted(self):
        spot_lookup = {
            "600001": {"code": "600001", "name": "同名股份"},
            "000001": {"code": "000001", "name": "同名股份"},
        }

        with self.assertRaisesRegex(RuntimeError, "resolved_leader_count=0"):
            evening_review.parse_concepts_from_industry_summary(
                _industry_rows("同名股份"),
                spot_lookup=spot_lookup,
                theme_registry_snapshot={},
                market_date="2026-07-29",
            )

    def test_unresolved_leaders_reject_live_source(self):
        with self.assertRaisesRegex(RuntimeError, "resolved_leader_count=0"):
            evening_review.parse_concepts_from_industry_summary(
                _industry_rows("不存在股份"),
                spot_lookup={},
                theme_registry_snapshot={},
                market_date="2026-07-29",
            )

    def test_unresolved_live_sources_continue_to_existing_cache(self):
        cached = [
            {
                "name": f"缓存概念{index:02d}",
                "change_pct": 2.0,
                "top_gainers": [
                    {
                        "code": f"600{index:03d}",
                        "name": f"缓存股票{index:02d}",
                        "change_pct": 3.0,
                    }
                ],
            }
            for index in range(15)
        ]

        def fake_retry_fetch(step, source, logger, fetcher, retries=2, timeout_seconds=None):
            if source == "industry_summary_ths":
                return _industry_rows("不存在股份")
            raise RuntimeError(f"{source} unavailable")

        with patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch):
            result = evening_review.collect_concepts(
                {},
                logging.getLogger("test_evening_review_concept_fallback"),
                cached=cached,
                market_date="2026-07-29",
            )

        self.assertEqual(result, cached)


if __name__ == "__main__":
    unittest.main()
