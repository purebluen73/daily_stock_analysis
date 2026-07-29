import unittest

import evening_review
import review_boost


class ModuleLlmModelRoutingTests(unittest.TestCase):
    def test_module_specific_models_override_global_model(self):
        cfg = {
            "LLM_MODEL": "global-model",
            "EVENING_REVIEW_LLM_MODEL": "evening-xhigh",
            "REVIEW_BOOST_LLM_MODEL": "boost-xhigh",
        }

        self.assertEqual(
            evening_review.resolve_evening_llm_model(cfg),
            "evening-xhigh",
        )
        self.assertEqual(
            review_boost.resolve_review_boost_llm_model(cfg),
            "boost-xhigh",
        )

    def test_global_model_remains_backward_compatible_fallback(self):
        cfg = {
            "LLM_MODEL": "global-model",
            "EVENING_REVIEW_LLM_MODEL": "",
            "REVIEW_BOOST_LLM_MODEL": "",
        }

        self.assertEqual(
            evening_review.resolve_evening_llm_model(cfg),
            "global-model",
        )
        self.assertEqual(
            review_boost.resolve_review_boost_llm_model(cfg),
            "global-model",
        )


if __name__ == "__main__":
    unittest.main()
