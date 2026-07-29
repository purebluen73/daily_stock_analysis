import unittest
from pathlib import Path

from task_runner import TASK_REGISTRY


class TaskRunnerRegistryTests(unittest.TestCase):
    def test_evening_review_outer_timeout_matches_calibrated_budget(self):
        wrapper = Path(__file__).resolve().parents[1] / "ops" / "task_runner.sh"
        text = wrapper.read_text(encoding="utf-8")

        self.assertIn(
            'evening_review)   LEGACY_TIMEOUT="${EVENING_MAX_RUNTIME_SEC:-12600}"',
            text,
        )

    def test_manual_evening_stock_replays_materialized_source(self):
        cfg = TASK_REGISTRY["evening_stock_analysis_manual"]

        self.assertEqual(
            cfg["default_args"],
            ["--mode", "evening_review", "--source-file", "evening_review_stocks.json"],
        )
        self.assertNotIn("pre_steps", cfg)


if __name__ == "__main__":
    unittest.main()
