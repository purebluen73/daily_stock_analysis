import json
import logging
import unittest

import evening_review
import review_boost


class EveningMainlineOutlookTests(unittest.TestCase):
    def _market_data(self):
        return {
            "date": "2026-07-09",
            "index_data": {"indices": {}, "turnover_total": 0},
            "spot_data": {
                "total": 5000,
                "advancers": 2500,
                "decliners": 2500,
                "flat": 0,
                "limit_up": 80,
                "limit_down": 20,
            },
            "concepts": [
                {"name": "当日最强概念", "change_pct": 8.0, "top_gainers": []},
                {"name": "持续容量主线", "change_pct": 5.0, "top_gainers": []},
            ],
        }

    def test_boost_theme_misses_are_retrospective_evidence(self):
        boost = json.dumps(
            {
                "overall_accuracy_score": 60,
                "bias_patterns": ["把前一日强方向线性外推"],
                "theme_misses": [
                    {"theme": "当日最强概念", "reason_missed": "前一日晚评未覆盖"}
                ],
                "stock_misses": [],
                "emotion_accuracy": [],
            },
            ensure_ascii=False,
        )

        prompt, concept_names = evening_review.build_user_prompt(
            self._market_data(),
            review_boost_context=boost,
            logger=logging.getLogger("test_evening_mainline_outlook"),
        )

        self.assertEqual(concept_names, ["当日最强概念", "持续容量主线"])
        self.assertIn("[RETROSPECTIVE_THEME_MISS_DATA_START]", prompt)
        self.assertIn("not a recommendation for the next forecast", prompt)
        self.assertIn("不得因为某方向是今日复盘遗漏项", prompt)
        self.assertNotIn("You MUST explicitly analyze any today sector signal", prompt)

    def test_mainline_outlook_is_preserved_by_meta_normalization(self):
        outlook = [
            {
                "direction": "持续容量主线",
                "role": "主线",
                "outlook": "分歧承接",
                "thesis": "容量核心保持承接",
                "confirmation": "前排分歧后回流",
                "invalidation": "容量核心放量走弱",
            }
        ]
        normalized = evening_review.normalize_review_meta(
            {
                "index_sentiment": "中",
                "local_profit_effect": "强",
                "mainline_outlook": outlook,
            },
            logging.getLogger("test_evening_mainline_outlook"),
            "unit-test",
        )

        self.assertEqual(normalized["mainline_outlook"], outlook)
        self.assertEqual(normalized["rotation_candidates"], [])

    def test_prompts_separate_same_day_strength_from_forward_outlook(self):
        self.assertIn("概念Top15只是当日强弱候选集，不是次日主线答案", evening_review.SYSTEM_PROMPT)
        self.assertIn("不得按概念Top15顺序逐项照抄", evening_review.SYSTEM_PROMPT)
        self.assertIn("mainline_outlook", evening_review.build_meta_schema_prompt_block())
        self.assertIn("not a recommendation engine", review_boost.EVAL_SYSTEM_PROMPT)
        self.assertIn("not direct T+2 recommendations", review_boost.build_eval_prompt([]))


if __name__ == "__main__":
    unittest.main()
