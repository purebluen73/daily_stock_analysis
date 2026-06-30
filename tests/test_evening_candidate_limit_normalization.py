import unittest

from core.evening_candidate_book import (
    CandidateFeatures,
    _assign_roles,
    _item_from_feature,
    build_mainline_prompt_block,
)


class EveningCandidateLimitNormalizationTests(unittest.TestCase):
    def test_main_board_limit_up_is_elastic_leader(self):
        feature = CandidateFeatures(
            code="600001",
            name="主板强势",
            theme="测试主线",
            pre20_pct=2.0,
            pos40_pct=70.0,
            change_pct=9.96,
            theme_state="active",
        )

        roles = _assign_roles(feature, demon_codes=set())

        self.assertTrue(any(role == "elastic_leader" for role, _ in roles))

    def test_prompt_exposes_limit_normalized_strength(self):
        feature = CandidateFeatures(
            code="600001",
            name="主板强势",
            theme="测试主线",
            pre20_pct=2.0,
            pos40_pct=70.0,
            change_pct=9.96,
            theme_state="active",
        )
        item = _item_from_feature(feature, "elastic_leader", ["limit_up_confirmed"])
        block = build_mainline_prompt_block(
            {
                "all_stock_roles": {
                    "elastic_leader": [item],
                }
            }
        )

        self.assertIn("limit_pct、limit_up、涨幅/涨停是连续比较维度", block)
        self.assertIn("limit_pct=10.0", block)
        self.assertIn("limit_up=True", block)
        self.assertIn("涨幅/涨停=", block)
        self.assertNotIn("涨7%", block)
        self.assertNotIn("涨11%", block)
        self.assertIn("不得把20cm未涨停的大涨票按绝对涨幅压过更接近自身涨停极限的10cm大涨", block)

    def test_normalized_strength_is_continuous_not_fixed_example(self):
        lower_limit_progress = 0.73
        higher_limit_progress = lower_limit_progress - 0.08
        lower_limit_move = 10.0 * lower_limit_progress
        higher_limit_move = 20.0 * higher_limit_progress
        ten_cm_feature = CandidateFeatures(
            code="600002",
            name="主板相对强度",
            theme="测试主线",
            pre20_pct=12.0,
            pos40_pct=72.0,
            change_pct=lower_limit_move,
            theme_state="active",
        )
        twenty_cm_feature = CandidateFeatures(
            code="300002",
            name="创业板绝对涨幅",
            theme="测试主线",
            pre20_pct=12.0,
            pos40_pct=72.0,
            change_pct=higher_limit_move,
            theme_state="active",
        )
        ten_cm_item = _item_from_feature(ten_cm_feature, "elastic_leader", ["test"])
        twenty_cm_item = _item_from_feature(twenty_cm_feature, "elastic_leader", ["test"])

        ten_cm_roles = _assign_roles(ten_cm_feature, demon_codes=set())
        twenty_cm_roles = _assign_roles(twenty_cm_feature, demon_codes=set())

        self.assertLess(ten_cm_item["features"]["change_pct"], twenty_cm_item["features"]["change_pct"])
        self.assertGreater(
            ten_cm_item["features"]["normalized_change_to_limit"],
            twenty_cm_item["features"]["normalized_change_to_limit"],
        )
        self.assertTrue(any(role == "elastic_leader" for role, _ in ten_cm_roles))
        self.assertTrue(any(role == "elastic_leader" for role, _ in twenty_cm_roles))


if __name__ == "__main__":
    unittest.main()
