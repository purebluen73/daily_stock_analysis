#!/usr/bin/env python3
"""Tests for evening_review_quality_gate.py."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from tools.evening_review_quality_gate import load_config


ROOT = Path(__file__).resolve().parents[1]
TOOLS_DIR = ROOT / "tools"
SCRIPT = TOOLS_DIR / "evening_review_quality_gate.py"
DEFAULT_CONFIG = TOOLS_DIR / "evening_review_quality_gate.config.json"
FIXTURES = Path(__file__).resolve().parent / "fixtures"


def run_gate(*args: object) -> subprocess.CompletedProcess[str]:
    cmd = [sys.executable, str(SCRIPT), *[str(arg) for arg in args]]
    return subprocess.run(cmd, capture_output=True, text=True, check=False)


class EveningReviewQualityGateTests(unittest.TestCase):
    def test_pass_case_returns_zero(self) -> None:
        result = run_gate(FIXTURES / "pass_case.md")
        self.assertEqual(result.returncode, 0, msg=result.stdout + result.stderr)
        self.assertIn("[PASS]", result.stdout)

    def test_fail_case_returns_two(self) -> None:
        result = run_gate(FIXTURES / "fail_case.md")
        self.assertEqual(result.returncode, 2, msg=result.stdout + result.stderr)
        self.assertIn("[FAIL]", result.stdout)

    def test_dry_run_returns_zero_on_fail(self) -> None:
        result = run_gate(FIXTURES / "fail_case.md", "--dry-run")
        self.assertEqual(result.returncode, 0, msg=result.stdout + result.stderr)
        self.assertIn("[DRY-RUN FAIL]", result.stdout)
        self.assertIn("exit code forced to 0", result.stdout)

    def test_non_stock_upper_token_filter(self) -> None:
        result = run_gate(FIXTURES / "non_stock_upper_case.md", "--json")
        self.assertEqual(result.returncode, 0, msg=result.stdout + result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["unique_stock_count"], 2)
        self.assertEqual(report["question_count"], 0)

    def test_config_override_banned_phrase(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "custom_config.json"
            config = {
                "banned_phrases": ["盘面平稳"],
                "weak_market_markers": ["冰点"],
                "non_stock_upper_tokens": ["ETF", "GDP"],
                "stock_whitelist": [],
            }
            config_path.write_text(
                json.dumps(config, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            result = run_gate(
                FIXTURES / "pass_case.md",
                "--config",
                config_path,
                "--json",
            )
            self.assertEqual(result.returncode, 2, msg=result.stdout + result.stderr)
            report = json.loads(result.stdout)
            self.assertIn("存在禁用短语", " ".join(report["failures"]))

    def test_legacy_config_path_uses_authoritative_config(self) -> None:
        self.assertEqual(load_config(DEFAULT_CONFIG), load_config(ROOT / DEFAULT_CONFIG.name))
        result = run_gate(FIXTURES / "pass_case.md", "--config", ROOT / DEFAULT_CONFIG.name)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_config_cache_refreshes_after_edit_and_defends_cached_lists(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "custom_config.json"
            path.write_text('{"banned_phrases": ["甲"]}', encoding="utf-8")
            config = load_config(path)
            config["banned_phrases"].append("修改副本")
            self.assertEqual(load_config(path)["banned_phrases"], ["甲"])

            stat = path.stat()
            path.write_text('{"banned_phrases": ["乙"]}', encoding="utf-8")
            os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
            self.assertEqual(load_config(path)["banned_phrases"], ["乙"])

    def test_replay_7d_fixtures_dry_run(self) -> None:
        replay_dir = FIXTURES / "replay_7d"
        for day_file in sorted(replay_dir.glob("day*.md")):
            result = run_gate(
                day_file,
                "--config",
                DEFAULT_CONFIG,
                "--dry-run",
                "--json",
            )
            self.assertEqual(
                result.returncode,
                0,
                msg=f"{day_file.name}\n{result.stdout}\n{result.stderr}",
            )
            report = json.loads(result.stdout)
            self.assertTrue(report["dry_run"])
            self.assertIn("config_path", report)


if __name__ == "__main__":
    unittest.main()
