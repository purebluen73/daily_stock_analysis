import logging
import unittest
from unittest.mock import patch

import pandas as pd

import evening_review
from core.data_provider import ProviderResult
from core.evening_candidate_book import build_mainline_candidate_book
from core.theme_labels import INDUSTRY_FALLBACK_SOURCE


LOGGER = logging.getLogger(__name__)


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
    def test_prompt_uses_only_preexisting_memory_for_returning_emerging_boards(self):
        history = {"updated_date": "2026-07-08", "themes": {
            **{f"旧题材{i}": {"state": "declining", "total_day_count": 8} for i in range(10)},
            "中芯概念": {"state": "emerging", "total_day_count": 1},
        }}
        market = {"date": "2026-07-09", "concepts": [{"name": "中芯概念", "change_pct": 2.0}]}
        with (
            patch.object(evening_review.theme_registry, "load", return_value=history),
            patch.object(evening_review.theme_registry, "update") as update,
        ):
            prompt, _ = evening_review.build_user_prompt(market)
        self.assertIn("- 中芯概念：观察期，累计1天", prompt)
        self.assertNotIn("- 旧题材9", prompt)
        update.assert_not_called()

    def test_mx_removes_screens_before_both_limits_and_requests_only_selected_boards(self):
        rows = [{"name": "昨日首板", "change_pct": 9.8}]
        rows.extend({"name": f"方向{i}", "change_pct": 5.0} for i in range(30))
        data = {"allResults": {"result": {"dataList": rows}}}
        with (
            patch.object(evening_review, "_mx_request", return_value=data),
            patch.object(evening_review, "fetch_mx_concept_stocks", return_value=[]) as stocks,
            patch.object(evening_review.theme_registry, "load", return_value={}),
        ):
            self.assertEqual(evening_review.fetch_mx_concept_boards(LOGGER)[-1]["name"], "方向29")
            boards = evening_review.collect_concepts({}, LOGGER, market_date="2026-07-29")
        expected = [f"方向{i}" for i in range(15)]
        self.assertEqual([b["name"] for b in boards], expected)
        self.assertEqual([call.args[0] for call in stocks.call_args_list], expected)
        self.assertTrue(all(not b["top_gainers"] for b in boards))

    def test_em_full_fixture_and_partial_rows_remain_limited_without_coverage_evidence(self):
        boards = pd.DataFrame([{"板块名称": "昨日首板", "涨跌幅": 8.0}] + [
            {"板块名称": f"方向{i}", "涨跌幅": 5.0} for i in range(15)
        ])
        members = pd.DataFrame([
            {"代码": f"60000{i}", "名称": f"样本{i}", "涨跌幅": 6.0} for i in range(6)
        ])
        seen = []

        def fetch(step, source, logger, fetcher, **kwargs):
            seen.append(source)
            if source == "mx_concept_boards":
                return [{"name": "ST股", "change_pct": 9.0}] + [
                    {"name": f"不足{i}", "change_pct": 2.0} for i in range(9)
                ]
            if source in {"stock_board_concept_name_ths", "industry_summary_ths"}:
                raise RuntimeError("offline fixture")
            if source == "concept_em":
                self.assertEqual(kwargs.get("retries"), 1)
                return boards
            if source == "concept_cons_em:方向0":
                return members
            if source == "concept_cons_em:方向1":
                return members.iloc[:2]
            return members.drop(columns="代码")

        spot = {"600005": {"name": "样本5", "change_pct": 8.0}, "600099": {"change_pct": 20.0}}
        with (
            patch.object(evening_review, "retry_fetch", side_effect=fetch),
            patch.object(evening_review.theme_registry, "load", return_value={}),
        ):
            result = evening_review.collect_concepts(spot, LOGGER, market_date="2026-07-29")
        self.assertEqual(seen, [
            "mx_concept_boards", "stock_board_concept_name_ths", "industry_summary_ths", "concept_em",
            *(f"concept_cons_em:方向{i}" for i in range(15)),
        ])
        self.assertEqual([r["code"] for r in result[0]["top_gainers"]],
                         ["600005", "600000", "600001", "600002", "600003"])
        self.assertEqual([r["code"] for r in result[1]["top_gainers"]], ["600000", "600001"])
        self.assertEqual(result[2]["top_gainers"], [])

    def test_live_ths_concepts_and_industries_take_priority_over_eastmoney(self):
        concepts = pd.DataFrame([{"概念名称": f"方向{i}", "涨跌幅": 3.0} for i in range(15)])
        spot = {"600001": {"name": "样本股份", "change_pct": 7.1}}
        for ths_concepts_work in (True, False):
            seen = []

            def fetch(step, source, logger, fetcher, retries=2, timeout_seconds=None):
                seen.append(source)
                if source == "stock_board_concept_name_ths":
                    self.assertEqual(retries, 1)
                    if ths_concepts_work:
                        return concepts
                if source == "industry_summary_ths":
                    return _industry_rows("样本股份")
                raise RuntimeError("offline fixture")

            with (
                self.subTest(ths_concepts_work=ths_concepts_work),
                patch.object(evening_review, "retry_fetch", side_effect=fetch),
                patch.object(evening_review.theme_registry, "load", return_value={}),
            ):
                result = evening_review.collect_concepts(spot, LOGGER)

            expected = ["mx_concept_boards", "stock_board_concept_name_ths"]
            if not ths_concepts_work:
                expected.append("industry_summary_ths")
            self.assertEqual(seen, expected)
            self.assertTrue(result)
            self.assertTrue(all(row["source"] == expected[-1] for row in result))
            if not ths_concepts_work:
                self.assertTrue(all(row["theme_heat"] is None for row in result))

    def test_rank_error_ths_and_cache_filter_before_truncation_and_quality_gate(self):
        rows = [{"name": "2026年一季报预增", "change_pct": 9.0}]
        rows.extend({"name": f"题材{i}", "change_pct": 4.0} for i in range(15))
        with patch.object(evening_review.theme_registry, "rank_concepts_by_theme_heat", side_effect=ValueError):
            ranked = evening_review.rank_concepts_for_review(rows, {})
        self.assertEqual([r["name"] for r in ranked], [r["name"] for r in rows[1:]])
        ths = pd.DataFrame(rows).rename(columns={"name": "概念名称", "change_pct": "涨跌幅"})
        parsed = evening_review.parse_concepts_from_ths(ths)
        self.assertEqual([r["name"] for r in parsed], [r["name"] for r in ranked])
        with (
            patch.object(evening_review.theme_registry, "load", return_value={}),
            patch.object(evening_review, "retry_fetch", side_effect=RuntimeError),
        ):
            self.assertEqual(evening_review.collect_concepts({}, LOGGER, cached=rows), rows[1:])
            cached = evening_review.collect_concepts({}, LOGGER, cached=rows[:10])
        self.assertEqual(len(cached), 9)
        with self.assertRaisesRegex(RuntimeError, "concept valid_change_count=9"):
            evening_review.validate_market_data_quality({"concepts": rows[:10]})

    def test_industry_downgrade_allows_mainline_but_does_not_inherit_heat_or_disable_risk_gate(self):
        history = {"themes": {"行业01": {"state": "growing", "total_day_count": 9, "recent_change_pcts": [3] * 7}}}
        spot = {"600001": {"name": "样本股份", "change_pct": 7.1}}
        frame = _industry_rows("样本股份")
        frame.loc[1, "涨跌幅"] = frame.loc[0, "涨跌幅"]
        boards = evening_review.parse_concepts_from_industry_summary(frame, spot, history)
        self.assertEqual(boards[0]["name"], "行业00")
        self.assertTrue(all(row["source"] == INDUSTRY_FALLBACK_SOURCE and row["theme_heat"] is None for row in boards))
        cached = [{**row, "theme_heat": {"continuity_bonus": 0.3}} for row in reversed(boards)]
        market = {"date": "2026-07-29", "spot_data": {
            "advancers": 2400, "decliners": 2600, "flat": 0,
            "profit_effect_metrics": {"method": "board_normalized_v1", "profiled_count": 5000,
                                      "actual_limit_up_count": 30, "actual_limit_down_count": 35},
        }}
        with (
            patch.object(evening_review.theme_registry, "load", return_value=history),
            patch.object(evening_review, "retry_fetch", side_effect=RuntimeError),
        ):
            market["concepts"] = evening_review.collect_concepts(spot, LOGGER, cached=cached)
            prompt, names = evening_review.build_user_prompt(market)
        self.assertEqual(market["concepts"], boards)
        self.assertIsNotNone(cached[0]["theme_heat"])
        self.assertEqual(names[0], "行业00")
        self.assertIn("行业降级", prompt)
        self.assertNotIn("主线账本", prompt)
        outlook = {"direction": "行业01", "role": "主线", "outlook": "延续", "thesis": "板块有承接",
                   "confirmation": "前排回流", "invalidation": "板块走弱"}
        raw = {"emotion": "正常", "emotion_phase": "稳定", "bias": "条件做多", "position_pct": 25,
               "index_sentiment": "中", "local_profit_effect": "中", "mainline_outlook": [outlook]}
        article = ("## 盘面定调\n市场分歧。\n## 题材强度\n有承接。\n"
                   "## 明日观察\n- [ ] 等待回流。\n## 应对策略\n仓位控制在25%。")
        meta, _ = evening_review.finalize_review(market, raw, article, {"methods": []}, "OFF", LOGGER, spot)
        self.assertEqual(meta["mainline_outlook"], [outlook])
        self.assertEqual(meta["bias"], "观望")
        self.assertIn("near_limit_risk", meta)

    def test_unpriced_name_catalog_and_missing_board_names_cannot_pass_the_gate(self):
        names = [f"方向{i}" for i in range(9)] + [float("nan"), None]
        with self.assertRaisesRegex(RuntimeError, "valid_change_count=9"):
            evening_review.parse_concepts_from_ths(pd.DataFrame({"概念名称": names, "涨跌幅": 2.0}))
        with self.assertRaisesRegex((KeyError, RuntimeError), "missing required columns|valid_change_count=0"):
            evening_review.parse_concepts_from_ths(pd.DataFrame({"name": names, "code": "100001"}))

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

        with patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch) as fetch:
            result = evening_review.collect_concepts(
                {},
                logging.getLogger("test_evening_review_concept_fallback"),
                cached=cached,
                market_date="2026-07-29",
            )

        self.assertEqual([call.args[1] for call in fetch.call_args_list], [
            "mx_concept_boards", "stock_board_concept_name_ths", "industry_summary_ths", "concept_em",
        ])
        self.assertEqual(result, cached)


if __name__ == "__main__":
    unittest.main()
