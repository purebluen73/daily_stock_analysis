import fcntl
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import task_runner
from task_runner import TASK_REGISTRY


_ROOT = Path(__file__).resolve().parent.parent


class TaskRunnerRegistryTests(unittest.TestCase):
    def test_evening_review_outer_timeout_matches_calibrated_budget(self):
        wrapper = _ROOT / "ops" / "task_runner.sh"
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

    def test_frozen_task_names_scripts_and_args(self):
        commands = (
            ("quant_herd", "scripts/quant_herd_daily.py", [], ["--snapshot-type", "preview"], None),
            ("quant_herd", "scripts/quant_herd_daily.py", [], ["--snapshot-type", "final"], None),
            ("mq_sync", "mq_sync.py", ["pull"], [], task_runner.PY_BIN_MQ310),
            ("mq_data_push", "mq_data_report.py", [], ["--source", "auto-1600"], None),
        )
        for name, script, defaults, extra, preferred in commands:
            with (
                self.subTest(task=name, args=extra),
                mock.patch.object(task_runner, "resolve_py_bin", return_value=sys.executable) as resolve,
                mock.patch.object(task_runner.subprocess, "run", return_value=mock.Mock(returncode=0)) as run,
            ):
                cfg = TASK_REGISTRY[name]
                self.assertIs(cfg["requires_trading_day"], name != "quant_herd")
                self.assertIs(cfg["allow_force"], False)
                self.assertEqual(task_runner.run_task_once(name, cfg, extra), 0)
                resolve.assert_called_once_with(preferred)
                args, kwargs = run.call_args
                self.assertEqual(args, ([sys.executable, str(task_runner.BASE_DIR / script), *defaults, *extra],))
                self.assertEqual(kwargs["cwd"], str(task_runner.BASE_DIR))
                if name == "quant_herd":
                    self.assertEqual(kwargs["env"]["PYTHONPATH"], str(task_runner.BASE_DIR))

    @unittest.skipUnless(shutil.which("timeout") or shutil.which("gtimeout"), "GNU timeout unavailable")
    def test_shell_wrappers_delegate_and_share_the_same_lock(self):
        with tempfile.TemporaryDirectory(prefix="infra runner ") as directory:
            base_dir = Path(directory)
            (base_dir / "task_runner.py").write_text(
                "import json, os, sys\nprint(json.dumps([os.getcwd(), *sys.argv[1:]]))\n",
                encoding="utf-8",
            )
            env = {"PATH": os.environ["PATH"], "STOCK_BASE_DIR": directory, "PYTHON": sys.executable}
            entries = (
                ("ops/run_evening_review.sh", "evening_review", 5400),
                ("ops/run_review_boost.sh", "review_boost", 3600),
                ("run_reflection.sh", "self_reflection", 5400),
            )
            for wrapper, task, limit in entries:
                with self.subTest(wrapper=wrapper):
                    args = ["bash", str(_ROOT / wrapper), "--date", "2026-06-18"]
                    result = subprocess.run(args, env=env, check=True, text=True, capture_output=True, timeout=10)
                    self.assertEqual(json.loads(result.stdout), [str(base_dir.resolve()), task, "--date", "2026-06-18"])
                    with (base_dir / f".{task}.lock").open("a") as lock:
                        fcntl.flock(lock, fcntl.LOCK_EX)
                        result = subprocess.run(args, env=env, check=True, text=True, capture_output=True, timeout=10)
                    self.assertEqual(result.stdout, "")
                    log = (base_dir / "task_runner.log").read_text(encoding="utf-8")
                    self.assertIn(f"timeout={limit}s", log)
                    self.assertIn(f"SKIP task={task} reason=lock_held", log)


if __name__ == "__main__":
    unittest.main()
