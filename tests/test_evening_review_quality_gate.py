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

from tools.evening_review_quality_gate import (
    REQUIRED_SECTIONS,
    WEAK_MARKET_MAX_STOCKS,
    analyze_text,
    clean_article,
    load_config,
)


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

    def test_cross_section_names_preserved_and_empty_sections_rejected(self) -> None:
        cfg = load_config(DEFAULT_CONFIG)
        items = ["贵州茅台", "宁德时代", "比亚迪", "中国平安", "招商银行"]
        names = dict(zip(items, ["600519", "300750", "002594", "601318", "600036"]))
        article = "\n".join(f"## {sec}\n" + "、".join(items) + "今日观察。" for sec in REQUIRED_SECTIONS)
        cleaned = clean_article(article, cfg, stock_codes_by_name=names, weak_market=True)
        self.assertEqual(sum(cleaned.count(name) for name in items), 20)
        self.assertNotIn("相关个股", cleaned)

        empty_titles = "\n".join(f"## {sec}" for sec in REQUIRED_SECTIONS)
        empty_report = analyze_text(
            empty_titles, list(REQUIRED_SECTIONS), WEAK_MARKET_MAX_STOCKS,
            cfg["banned_phrases"], cfg["weak_market_markers"],
            set(cfg["non_stock_upper_tokens"]), set(cfg["stock_whitelist"]),
        )
        self.assertFalse(empty_report["passed"])
        self.assertTrue(any("必须章节为空" in item for item in empty_report["failures"]))

    def test_weak_market_does_not_misfire_on_retrospective_prose_or_headings(self) -> None:
        cfg = load_config(DEFAULT_CONFIG)
        rows = "\n".join(f"| 弹性先锋 | 样本{i:02d}股(6000{i:02d}) | 承接 |" for i in range(20))
        article = (
            "## 盘面定调\n今日走出昨日冰点，情绪强修复。\n"
            f"## 题材强度\n{rows}\n"
            "## 明日观察\n观察主线延续。\n"
            "## 应对策略\n若明日再回冰点则减仓。"
        )
        cleaned = clean_article(article, cfg)
        report = analyze_text(
            cleaned, list(REQUIRED_SECTIONS), WEAK_MARKET_MAX_STOCKS,
            cfg["banned_phrases"], cfg["weak_market_markers"],
            set(cfg["non_stock_upper_tokens"]), set(cfg["stock_whitelist"]),
        )
        self.assertFalse(report["weak_market"])
        self.assertTrue(report["passed"], report["failures"])
        self.assertEqual(report["unique_stock_count"], 20)

        # Structured report header overrides prose markers in either direction.
        with_strong_header = "# 2026-12-16 晚间解盘\n\n## 修复\n\n- 情绪：正常\n- 情绪阶段：转暖\n\n---\n\n" + article.replace("走出昨日冰点", "回顾冰点")
        hdr_report = analyze_text(
            with_strong_header, list(REQUIRED_SECTIONS), WEAK_MARKET_MAX_STOCKS,
            cfg["banned_phrases"], cfg["weak_market_markers"],
            set(cfg["non_stock_upper_tokens"]), set(cfg["stock_whitelist"]),
        )
        self.assertFalse(hdr_report["weak_market"])
        self.assertTrue(hdr_report["passed"], hdr_report["failures"])

        # Explicit weak_market=False from structured meta is never overridden by body prose.
        explicit = analyze_text(
            article.replace("走出昨日冰点", "极度恐慌"), list(REQUIRED_SECTIONS), WEAK_MARKET_MAX_STOCKS,
            cfg["banned_phrases"], cfg["weak_market_markers"],
            set(cfg["non_stock_upper_tokens"]), set(cfg["stock_whitelist"]),
            weak_market=False,
        )
        self.assertFalse(explicit["weak_market"])
        self.assertTrue(explicit["passed"], explicit["failures"])

        # Numbered headings (e.g. '## 一、盘面定调', '### 1. 先进封装') are not counted as stocks.
        headed = (
            "## 一、盘面定调\n冰点。\n"
            "## 二、题材强度\n### 1. 先进封装\n| 容量核心 | 样本01股(600001) | 承接 |\n"
            "## 三、明日观察\n观察。\n## 四、应对策略\n控制仓位。"
        )
        headed_report = analyze_text(
            headed, ["一、盘面定调", "二、题材强度", "三、明日观察", "四、应对策略"],
            WEAK_MARKET_MAX_STOCKS, cfg["banned_phrases"], cfg["weak_market_markers"],
            set(cfg["non_stock_upper_tokens"]), set(cfg["stock_whitelist"]),
            weak_market=True,
        )
        self.assertEqual(headed_report["unique_stock_count"], 1)


if __name__ == "__main__":
    unittest.main()
