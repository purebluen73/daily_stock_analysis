import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

import task_runner
from core import report_pit


class TaskRunnerArtifactRetryTests(unittest.TestCase):
    def test_evening_review_registry_retries_and_checks_artifact(self) -> None:
        cfg = task_runner.TASK_REGISTRY["evening_review"]

        self.assertEqual(cfg["max_attempts"], 2)
        self.assertEqual(cfg["post_run_check"], "evening_review_report")

    def test_evening_stock_runner_reuses_materialized_source(self) -> None:
        cfg = task_runner.TASK_REGISTRY["evening_stock_analysis"]

        self.assertIn("--source-file", cfg["default_args"])
        flag_index = cfg["default_args"].index("--source-file")
        self.assertEqual(cfg["default_args"][flag_index + 1], "evening_review_stocks.json")

    def test_report_tasks_have_retry_and_post_checks(self) -> None:
        expected = {
            "review_boost": "review_boost_report",
            "self_reflection": "training_report",
            "mq_data_push": "mq_data_report",
        }

        for task_name, check_name in expected.items():
            with self.subTest(task_name=task_name):
                cfg = task_runner.TASK_REGISTRY[task_name]
                self.assertEqual(cfg["max_attempts"], 2)
                self.assertEqual(cfg["post_run_check"], check_name)

    def test_evening_review_post_check_requires_dated_outputs(self) -> None:
        old_base_dir = task_runner.BASE_DIR
        try:
            with tempfile.TemporaryDirectory() as tmp:
                base_dir = Path(tmp)
                task_runner.BASE_DIR = base_dir
                report_dir = base_dir / "reports" / "evening_review"
                report_dir.mkdir(parents=True)
                (report_dir / "2026-07-01.json").write_text(
                    json.dumps({"date": "2026-07-01"}, ensure_ascii=False),
                    encoding="utf-8",
                )
                (report_dir / "evening_review_2026-07-01.md").write_text("# title\n" + "x" * 240, encoding="utf-8")

                ok, message = task_runner.check_evening_review_report(["--date", "2026-07-01"])
        finally:
            task_runner.BASE_DIR = old_base_dir
        self.assertTrue(ok, message)

    def test_evening_stock_post_check_requires_source_and_report(self) -> None:
        old_base_dir = task_runner.BASE_DIR
        try:
            with tempfile.TemporaryDirectory() as tmp:
                base_dir = Path(tmp)
                task_runner.BASE_DIR = base_dir
                (base_dir / "evening_review_stocks.json").write_text(
                    json.dumps({"source_date": "2026-07-01", "codes": ["600000"],
                                "generated_at": "2026-07-01T22:00:00+08:00"}, ensure_ascii=False),
                    encoding="utf-8",
                )
                (base_dir / "7月1日分析.md").write_text(
                    "# 📅 A股晚间解盘股票分析日报 (2026-07-01)\n⏱ 耗时: 1s | 分析: 1只 | 成功: 1只\n\n"
                    "## 浦发银行 (600000)\n\n" + "x" * 600,
                    encoding="utf-8",
                )

                now = datetime.fromisoformat("2026-07-01T22:10:00+08:00")
                with mock.patch.object(report_pit, "market_now", return_value=now):
                    ok, message = task_runner.check_evening_stock_report(["--date", "2026-07-01"])
        finally:
            task_runner.BASE_DIR = old_base_dir
        self.assertTrue(ok, message)

    def test_review_boost_post_check_requires_json_and_markdown(self) -> None:
        old_base_dir = task_runner.BASE_DIR
        try:
            with tempfile.TemporaryDirectory() as tmp:
                base_dir = Path(tmp)
                task_runner.BASE_DIR = base_dir
                report_dir = base_dir / "reports" / "review_boost"
                report_dir.mkdir(parents=True)
                (report_dir / "2026-07-01.json").write_text(
                    json.dumps({"date": "2026-07-01"}, ensure_ascii=False),
                    encoding="utf-8",
                )
                (report_dir / "review_boost_2026-07-01.md").write_text("# review\n" + "x" * 240, encoding="utf-8")

                ok, message = task_runner.check_review_boost_report(["--date", "2026-07-01"])
        finally:
            task_runner.BASE_DIR = old_base_dir
        self.assertTrue(ok, message)

    def test_training_report_post_check_requires_markdown(self) -> None:
        old_base_dir = task_runner.BASE_DIR
        try:
            with tempfile.TemporaryDirectory() as tmp:
                base_dir = Path(tmp)
                task_runner.BASE_DIR = base_dir
                report_dir = base_dir / "reports" / "training_report"
                report_dir.mkdir(parents=True)
                (report_dir / "training_report_2026-07-01.md").write_text("# training\n" + "x" * 80, encoding="utf-8")

                ok, message = task_runner.check_training_report(["--date", "2026-07-01"])
        finally:
            task_runner.BASE_DIR = old_base_dir
        self.assertTrue(ok, message)

    def test_post_run_date_matches_last_cli_override(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            base_dir = Path(directory)
            reports = base_dir / "reports" / "training_report"
            reports.mkdir(parents=True)
            (reports / "training_report_2026-07-02.md").write_text("x" * 60, encoding="utf-8")
            with mock.patch.object(task_runner, "BASE_DIR", base_dir):
                ok, message = task_runner.check_training_report(["--date", "2026-07-01", "--date=2026-07-02"])
        self.assertTrue(ok, message)

    def test_mq_data_report_post_check_accepts_timestamped_report(self) -> None:
        old_base_dir = task_runner.BASE_DIR
        try:
            with tempfile.TemporaryDirectory() as tmp:
                base_dir = Path(tmp)
                task_runner.BASE_DIR = base_dir
                report_dir = base_dir / "reports" / "mq_data"
                report_dir.mkdir(parents=True)
                (report_dir / "mq_data_report_20260701_160001.md").write_text("# mq\n" + "x" * 120, encoding="utf-8")

                ok, message = task_runner.check_mq_data_report(["--date", "2026-07-01"])
        finally:
            task_runner.BASE_DIR = old_base_dir
        self.assertTrue(ok, message)


if __name__ == "__main__":
    unittest.main()
