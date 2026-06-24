import unittest

from task_runner import TASK_REGISTRY


class TaskRunnerRegistryTests(unittest.TestCase):
    def test_manual_evening_stock_replays_materialized_source(self):
        cfg = TASK_REGISTRY["evening_stock_analysis_manual"]

        self.assertEqual(
            cfg["default_args"],
            ["--mode", "evening_review", "--source-file", "evening_review_stocks.json"],
        )
        self.assertNotIn("pre_steps", cfg)


if __name__ == "__main__":
    unittest.main()
