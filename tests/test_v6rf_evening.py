import datetime as dt
import json
import logging
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pandas as pd

import evening_review as review
from core import gem_anchor_weights as gem_weights
from test_evening_time_boundaries import Clock, DAY, at


LOGGER = logging.getLogger(__name__)


class EveningSnapshotTests(unittest.TestCase):
    def test_breadth_and_profit_effect_require_a_valid_price(self):
        frame = pd.DataFrame(
            {
                "代码": [f"60000{i}" for i in range(7)],
                "最新价": pd.Series([10, 10, 10, None, 0, float("nan"), 10], dtype=object),
                "涨跌幅": [1, -1, 0, 9.8, 9.8, 9.8, None],
            }
        )
        with patch.object(review, "MIN_SPOT_TOTAL", 3):
            spot = review.parse_spot_dataframe(frame, "spot_em")

        self.assertEqual((spot["total"], spot["advancers"], spot["decliners"], spot["flat"]), (3, 1, 1, 1))
        self.assertEqual(spot["profit_effect_metrics"]["profiled_count"], 3)
        self.assertEqual(spot["limit_up"], 0)
        self.assertIsNone(spot["spot_lookup"]["600003"]["change_pct"])
        self.assertIsNone(spot["spot_lookup"]["600004"]["change_pct"])
        self.assertIsNone(spot["spot_lookup"]["600005"]["change_pct"])

    def test_invalid_prices_do_not_satisfy_minimum_spot_coverage(self):
        frame = pd.DataFrame({"代码": ["600000", "600001"], "最新价": [0, 10], "涨跌幅": [9.8, 1]})
        with patch.object(review, "MIN_SPOT_TOTAL", 2):
            with self.assertRaisesRegex(RuntimeError, "total=1"):
                review.parse_spot_dataframe(frame, "spot_em")

    def test_bad_index_prices_fail_both_gates(self):
        self.enterContext(patch.object(review.dt, "datetime", Clock))
        self.enterContext(patch.object(Clock, "instant", at(21, 0)))
        spot = {"total": review.MIN_SPOT_TOTAL, "advancers": 1, "decliners": 0}
        concepts = [{"name": f"概念{i}", "change_pct": 1} for i in range(review.MIN_CONCEPT_COUNT)]
        for price in (None, 0, float("nan"), float("inf"), True):
            indices = {"SH000001": {"price": 3000}, "SZ399001": {"price": price}}
            with self.subTest(price=price, gate="source"):
                with self.assertRaisesRegex(RuntimeError, "priced_count=1"):
                    review._index_report(indices, "index_sina")
            with self.subTest(price=price, gate="report"):
                with self.assertRaisesRegex(RuntimeError, "priced_count=1"):
                    review.validate_market_data_quality({
                        "index_data": {"indices": indices}, "spot_data": spot, "concepts": concepts,
                    })

    def test_cached_indices_cannot_pass_as_live(self):
        self.enterContext(patch.object(review.dt, "datetime", Clock))
        self.enterContext(patch.object(Clock, "instant", at(21, 0) + dt.timedelta(days=1)))
        day = DAY
        close = dt.datetime.combine(day, dt.time(15), review.MARKET_TZ).isoformat()
        indices = {"SH000001": {"price": 3000}, "SZ399001": {"price": 10000}}
        market = {
            "date": day.isoformat(),
            "index_data": {"indices": indices, "source": "index_sina", "quote_time": close},
            "spot_data": {"total": review.MIN_SPOT_TOTAL, "advancers": 1, "decliners": 0, "quote_time": close},
            "concepts": [{"name": f"概念{i}", "change_pct": 1} for i in range(review.MIN_CONCEPT_COUNT)],
        }
        review.validate_market_data_quality(market)
        for provenance in ({"source": "cache"}, {"stale": True}):
            with self.subTest(provenance=provenance):
                with self.assertRaisesRegex(RuntimeError, "stale index snapshot"):
                    review.validate_market_data_quality({
                        **market, "index_data": {**market["index_data"], **provenance},
                    })


class EveningAttributionTests(unittest.TestCase):
    def test_historical_prompt_uses_the_report_date_for_weights(self):
        provider = Mock()
        provider.get_gem_anchor_weights.return_value = SimpleNamespace(ok=True, data={"weights": {"300001": 10}})
        market = {"date": "2026-12-15", "index_data": {"indices": {"SZ399006": {"change_pct": 1}}}}
        with patch.object(review, "get_provider", return_value=provider):
            prompt, _ = review.build_user_prompt(market, {"300001": {"change_pct": 5}}, LOGGER)

        self.assertIn("创业板权重股贡献", prompt)
        self.assertEqual(provider.get_gem_anchor_weights.call_args.kwargs.get("today"), dt.date(2026, 12, 15))

    def test_missing_weight_and_signed_residual_are_reported_separately(self):
        provider = SimpleNamespace(get_gem_anchor_weights=lambda **_: SimpleNamespace(
            ok=True, data={"weights": {"300001": 20, "300002": 5, "300003": 10}},
        ))
        lookup = {"300001": {"change_pct": 5}, "300002": {"change_pct": float("nan")},
                  "300003": {"change_pct": 0}}
        with patch.object(review, "get_provider", return_value=provider):
            positive = review._identify_gem_anchors(lookup, 1.5, LOGGER)
            negative = review._identify_gem_anchors(lookup, 0.5, LOGGER)
            zero = review._identify_gem_anchors(lookup, 0, LOGGER)
            unavailable = review._identify_gem_anchors({}, None, LOGGER)

        self.assertEqual(positive["合计贡献pct"], 1)
        self.assertEqual(positive["缺失权重%"], 5)
        self.assertEqual(positive["残差pp"], 0.5)
        self.assertEqual(negative["残差pp"], -0.5)
        self.assertEqual(zero["残差pp"], -1)
        self.assertEqual(unavailable["缺失权重%"], 35)
        self.assertIsNone(unavailable["残差pp"])

    def test_future_fetch_timestamp_invalidates_constituent_cache(self):
        path = Path(__file__).resolve().parents[1] / "data" / "gem_anchor_weights.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
        today = dt.date(2026, 12, 17)

        valid = gem_weights._derive_payload_from_constituents(payload, index_code="399006", top_n=30, today=today)
        self.assertTrue(valid.ok, valid.error)
        for fetched_at in ("2027-01-01T09:00:00+08:00", "2026-12-17T16:00:00Z"):
            with self.subTest(fetched_at=fetched_at):
                payload["source_proof"]["fetched_at"] = fetched_at
                future = gem_weights._derive_payload_from_constituents(
                    payload, index_code="399006", top_n=30, today=today,
                )
                self.assertFalse(future.ok)
                self.assertIn("fetched_at is in the future", future.error)
