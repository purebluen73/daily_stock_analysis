#!/usr/bin/env python3
"""Focused tests for dynamic price-threshold guardrails."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import llm_strategy  # noqa: E402
from llm_strategy import FusionStrategy  # noqa: E402


class LlmRuntimeTests(unittest.TestCase):
    def test_client_uses_configured_timeout_without_sdk_retries(self) -> None:
        fake_client = object()
        with (
            patch.dict(
                llm_strategy.CFG,
                {
                    "LLM_MODEL": "gpt-5.6-sol",
                    "STOCK_ANALYSIS_LLM_MODEL": "gpt-5.6-sol-xhigh",
                    "STOCK_ANALYSIS_LLM_TIMEOUT_SEC": "1800",
                    "STOCK_ANALYSIS_LLM_MAX_ATTEMPTS": "2",
                },
            ),
            patch.object(llm_strategy, "OpenAI", return_value=fake_client) as openai_ctor,
        ):
            strategy = FusionStrategy()

        kwargs = openai_ctor.call_args.kwargs
        self.assertEqual(kwargs["timeout"], 1800.0)
        self.assertEqual(kwargs["max_retries"], 0)
        self.assertEqual(strategy.model, "gpt-5.6-sol-xhigh")
        self.assertEqual(strategy.max_attempts, 2)

    def test_stock_model_falls_back_to_global_model(self) -> None:
        with (
            patch.dict(
                llm_strategy.CFG,
                {
                    "LLM_MODEL": "gpt-5.6-sol",
                    "STOCK_ANALYSIS_LLM_MODEL": "",
                },
            ),
            patch.object(llm_strategy, "OpenAI", return_value=object()),
        ):
            strategy = FusionStrategy()

        self.assertEqual(strategy.model, "gpt-5.6-sol")

    def test_batch_caller_can_own_retry_count(self) -> None:
        with patch.object(llm_strategy, "OpenAI", return_value=object()):
            strategy = FusionStrategy(request_timeout_sec=900, max_attempts=1)

        self.assertEqual(strategy.request_timeout_sec, 900.0)
        self.assertEqual(strategy.max_attempts, 1)


class DynamicThresholdTests(unittest.TestCase):
    def setUp(self) -> None:
        self.strategy = FusionStrategy()
        self.history_csv = "\n".join(
            [
                "date,open,high,low,close",
                "2026-06-08,80.00,82.00,77.20,79.50",
                "2026-06-09,79.50,83.40,78.10,80.00",
                "2026-06-10,80.00,82.80,77.90,80.22",
            ]
        )

    def test_breakout_confirm_price_is_capped_at_next_limit_up(self) -> None:
        thresholds = self.strategy._build_dynamic_thresholds(
            "002428",
            "云南锗业",
            {
                "current_price": 80.22,
                "support_levels": [76.00],
                "resistance_levels": [90.24],
                "semantic_tags": {},
                "is_demon": False,
                "volume_ratio": 1.0,
                "volume_ratio_5d": 1.0,
            },
            self.history_csv,
        )

        self.assertEqual(thresholds["breakout_confirm_price"], 88.24)
        self.assertTrue(thresholds["_meta"]["price_anchor_capped"])
        self.assertGreater(thresholds["_meta"]["raw_breakout_confirm_price"], 88.24)
        self.assertIn("涨停上限88.24", thresholds["price_anchor_note"])

    def test_breakout_confirm_price_is_not_capped_inside_next_limit_up(self) -> None:
        thresholds = self.strategy._build_dynamic_thresholds(
            "002428",
            "云南锗业",
            {
                "current_price": 80.22,
                "support_levels": [76.00],
                "resistance_levels": [84.00],
                "semantic_tags": {},
                "is_demon": False,
                "volume_ratio": 1.0,
                "volume_ratio_5d": 1.0,
            },
            self.history_csv,
        )

        self.assertFalse(thresholds["_meta"]["price_anchor_capped"])
        self.assertGreater(thresholds["breakout_confirm_price"], 84.0)
        self.assertLess(thresholds["breakout_confirm_price"], 88.24)
        self.assertEqual(thresholds["price_anchor_note"], "无")


class PromptDisciplineTests(unittest.TestCase):
    def test_strong_index_repair_discipline_is_present(self) -> None:
        prompt_source = (ROOT / "llm_strategy.py").read_text(encoding="utf-8")

        self.assertIn("强指数科技修复纠偏", prompt_source)
        self.assertIn("站上4000", prompt_source)
        self.assertIn("科技硬件、通信、半导体、PCB、MLCC/被动元件", prompt_source)
        self.assertIn("量比温和但价格承接稳定，不得简单判为量能不足", prompt_source)
        self.assertIn("这不是追高许可", prompt_source)

    def test_candidate_demon_attack_discipline_is_present(self) -> None:
        prompt_source = (ROOT / "llm_strategy.py").read_text(encoding="utf-8")

        self.assertIn("候选视角与妖股进攻纪律", prompt_source)
        self.assertIn("晚间解盘股票分析是候选机会报告", prompt_source)
        self.assertIn("不得因为 Phase E、妖股认证、缩量新高或锁仓链条而自动给 HOLD", prompt_source)
        self.assertIn("必须优先评估 BUY", prompt_source)
        self.assertIn("不能让 `trade_style=🛡️趋势防守` 淹没候选机会", prompt_source)
        self.assertNotIn("Phase E + 妖股 = 锁仓 (HOLD)", prompt_source)
        self.assertNotIn("邮件股票分析", prompt_source)

    def test_technical_signal_discipline_is_present(self) -> None:
        prompt_source = (ROOT / "llm_strategy.py").read_text(encoding="utf-8")

        self.assertIn("1H技术信号证据层", prompt_source)
        self.assertIn("1H双孕线上破 + 1H站上MA30", prompt_source)
        self.assertIn("不得单独扣分、不得把股票机械降级为观望/趋势防守", prompt_source)
        self.assertIn("不得新增操作风格枚举", prompt_source)
        self.assertIn("市场regime必须作为先验", prompt_source)

    def test_evening_review_article_is_primary_prompt_context(self) -> None:
        prompt_source = (ROOT / "llm_strategy.py").read_text(encoding="utf-8")

        self.assertIn("evening_article", prompt_source)
        self.assertIn("完整晚间解盘正文（最高语义事实）", prompt_source)
        self.assertIn("必须先在完整晚间解盘正文中定位该股及其上下文", prompt_source)
        self.assertIn("不得凭隐藏字段或候选书角色给它贴回避标签", prompt_source)


if __name__ == "__main__":
    unittest.main()
