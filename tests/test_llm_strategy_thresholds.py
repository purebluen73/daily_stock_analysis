#!/usr/bin/env python3
"""Focused tests for dynamic price-threshold guardrails."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, mock_open, patch

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import llm_strategy  # noqa: E402
import main_fusion  # noqa: E402
from llm_strategy import FusionStrategy  # noqa: E402


class LlmRuntimeTests(unittest.TestCase):
    def test_client_uses_configured_timeout_without_sdk_retries(self) -> None:
        fake_client = object()
        with (
            patch.dict(
                llm_strategy.CFG,
                {
                    "LLM_MODEL": "gpt-5.6-luna",
                    "STOCK_ANALYSIS_LLM_MODEL": "gpt-5.6-luna",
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
        self.assertEqual(strategy.model, "gpt-5.6-luna")
        self.assertEqual(strategy.max_attempts, 2)

    def test_stock_model_falls_back_to_global_model(self) -> None:
        with (
            patch.dict(
                llm_strategy.CFG,
                {
                    "LLM_MODEL": "gpt-5.6-luna",
                    "STOCK_ANALYSIS_LLM_MODEL": "",
                },
            ),
            patch.object(llm_strategy, "OpenAI", return_value=object()),
        ):
            strategy = FusionStrategy()

        self.assertEqual(strategy.model, "gpt-5.6-luna")

    def test_batch_caller_can_own_retry_count(self) -> None:
        with patch.object(llm_strategy, "OpenAI", return_value=object()):
            strategy = FusionStrategy(request_timeout_sec=900, max_attempts=1)

        self.assertEqual(strategy.request_timeout_sec, 900.0)
        self.assertEqual(strategy.max_attempts, 1)


class DynamicThresholdTests(unittest.TestCase):
    def setUp(self) -> None:
        with patch.object(llm_strategy, "OpenAI", return_value=object()):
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


class LegacyReportTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        with patch.object(llm_strategy, "OpenAI", return_value=self.client):
            self.strategy = FusionStrategy(max_attempts=1)
        self.quant = {
            "current_price": 10.25, "support_levels": [8], "resistance_levels": [30],
            "semantic_tags": {"turn_red_price": 10, "stop_loss_price": 7},
        }
        self.history = (
            "date,open,high,low,close\n"
            "2026-07-01,9.80,10.50,9.60,9.85\n"
            "2026-07-02,9.80,10.50,9.60,10.00\n"
            "2026-07-03,10.00,10.50,9.60,10.25"
        )
        self.payload = dict(
            identity="核心趋势", wyckoff_phase="Phase D", reason="量比约0.64，等待确认",
            main_force_analysis="缩量锁筹", vpa_analysis="承接稳定", support_resistance_analysis="按压力位观察",
            final_decision="BUY", trade_style="🦅空中加油", confidence=500,
            checklist={"C1": "MET", "C2": "partial", "C3": "bad", "C4": "met"},
            scenarios={"open": "站稳11.28后跟随", "intraday": "低开后观察承接", "close": "跌破9.23失效"},
        )

    def _response(self, content):
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content))])

    def _analyze(self, content=None, **kwargs):
        self.client.chat.completions.create.return_value = self._response(
            json.dumps(self.payload) if content is None else content
        )
        return self.strategy.analyze("600123", "*ST样本", self.quant, self.history, "样本新闻",
                                     ["科技"], "强修复", **kwargs)

    def _prompt(self):
        return self.client.chat.completions.create.call_args.kwargs["messages"][0]["content"]

    def test_legacy_prompt_structure_and_observed_evidence(self):
        self.quant.update(
            vwap_data={"role": "soft_reference", "available_periods": [5],
                       "vwap5": {"available": True, "value": 9.9, "bias_pct": 3.5, "position": "above"}},
            technical_signals={"status": "ready", "double_inside_1h": {"state": "failed"},
                               "evidence": {"risk": ["1H双孕线下破失败"]}},
        )
        memory = mock_open(read_data=json.dumps({"样本形态": {"win_rate": 0.2, "total_calls": 5}}))
        with patch.object(llm_strategy.os.path, "exists", return_value=True), patch("builtins.open", memory):
            self._analyze(evening_article="原文关注样本：确认后跟随")
        prompt = self._prompt()
        for text in ("顶级游资操盘手 & 威科夫大师", "情绪否决权", "VWAP",
                     "1H双孕线下破失败", "历史强烈反对：模式[样本形态]", "原文关注样本：确认后跟随"):
            self.assertIn(text, prompt)
        for layer in ("第零层", "第一层", "第二层", "第三层"):
            self.assertIn(layer, prompt)
        definitions = prompt.split("第六层：交易风格入场条件验证", 1)[1]
        for style in ("弱转强博弈", "空中加油", "超跌低吸", "趋势防守", "核按钮"):
            section = definitions.split(f" {style} ", 1)[1].split("\n        **", 1)[0]
            for key in ("C1:", "C2:", "C3:", "C4:"):
                self.assertIn(key, section)
        self.assertIn("👀 观望 说明", prompt)
        self.assertIn("其他5种风格为何不满足条件", prompt)

    def test_fenced_json_and_main_fusion_rendering(self):
        self.payload.update(dynamic_thresholds={"panic_gap_pct": 999, "breakout_confirm_price": 999},
                            stop_loss_price=-9, target_price=999, today_entry_price=999,
                            today_limit_down_price=-100, next_day_chase_price=999)
        result = self._analyze("模型说明\n```json\n" + json.dumps(self.payload) + "\n```")
        self.assertEqual(result["final_decision"], "BUY")
        self.assertEqual(result["confidence"], 76)
        self.assertEqual(result["today_entry_price"], 10.50)
        self.assertEqual(result["today_limit_down_price"], 9.50)
        self.assertEqual(result["dynamic_thresholds"]["board_limit_pct"], 10)
        self.assertEqual(result["dynamic_thresholds"]["breakout_confirm_price"], 11.28)
        self.assertEqual(result["target_price"], 11.28)
        self.assertEqual(result["next_day_chase_price"], 11.28)
        self.assertEqual(result["stop_loss_price"], 9.23)
        self.assertFalse(main_fusion.has_quality_issue({"wyckoff": result}))
        scenarios = main_fusion._scenario_text(result)
        self.assertEqual(scenarios["primary"], "站稳11.28后跟随")
        self.assertIn(main_fusion.format_price_anchor(result["stop_loss_price"]), scenarios["circuit_breaker"])
        quant = main_fusion.StockTrendAnalyzer().analyze(pd.DataFrame(), "600123")
        item = {"code": "600123", "name": "样本", "quant": quant, "wyckoff": result}
        with patch.object(main_fusion, "get_concept_tag", return_value=""):
            rendered = main_fusion._render_stock_card(item, include_source=False)
        for text in (*scenarios.values(), "9.23", result["reason"]):
            self.assertIn(text, rendered)

    def test_deepseek_flash_uses_shared_runtime_and_segmented_final_content(self):
        content = json.dumps(self.payload)
        self.client.chat.completions.create.return_value = self._response(
            [{"text": content[:20]}, {"text": content[20:]}]
        )
        with (
            patch.dict(llm_strategy.CFG, {"STOCK_ANALYSIS_LLM_MODEL": "deepseek-v4.1-flash",
                                          "STOCK_ANALYSIS_LLM_REASONING_EFFORT": "high"}),
            patch.object(llm_strategy, "OpenAI", return_value=self.client),
        ):
            strategy = FusionStrategy(max_attempts=1)
            result = strategy.analyze("600123", "*ST样本", self.quant, self.history, "", [])
        call = self.client.chat.completions.create.call_args.kwargs
        self.assertEqual(call["model"], "deepseek-v4.1-flash")
        self.assertEqual(call["reasoning_effort"], "high")
        self.assertGreaterEqual(call["max_completion_tokens"], 16000)
        self.assertEqual(result["final_decision"], "BUY")

    def test_normalize_trade_style_preserves_legacy_decision_rules(self):
        for decision, style, expected, expected_style in (
            ("BUY", "🛡️趋势防守", "WAIT", "👀观望"),
            ("SELL", "👀观望", "SELL", "❌核按钮"),
            ("HOLD", "❌核按钮", "HOLD", "🛡️趋势防守"),
            ("WAIT", "🦅空中加油", "WAIT", "👀观望"),
        ):
            with self.subTest(decision=decision):
                result = llm_strategy.normalize_trade_style(dict(final_decision=decision, trade_style=style))
                self.assertEqual(result["final_decision"], expected)
                self.assertEqual(result["trade_style"], expected_style)
                self.assertTrue(result["_trade_style_corrected"])
                self.assertEqual(result["confidence"], 40)

    def test_unparseable_model_response_returns_error(self):
        for content in ("无 JSON", "[]", "{}"):
            with self.subTest(content=content):
                result = self._analyze(content)
                self.assertEqual(result["final_decision"], "ERROR")
                self.assertEqual(result["confidence"], 0)

    def test_retry_recovers_from_empty_final_content(self):
        self.strategy.max_attempts = 2
        self.client.chat.completions.create.side_effect = [
            self._response(""), self._response("模型结论：" + json.dumps(self.payload))
        ]
        with patch.object(llm_strategy.time, "sleep") as sleep, self.assertLogs(llm_strategy.LOGGER, level="WARNING"):
            result = self.strategy.analyze("600123", "样本", self.quant, self.history, "", [])
        self.assertEqual(result["final_decision"], "BUY")
        self.assertEqual(self.client.chat.completions.create.call_count, 2)
        sleep.assert_called_once_with(2)

    def test_missing_intraday_input_is_neutral(self):
        baseline = self._analyze()
        baseline_prompt = self._prompt()
        self.quant["technical_signals"] = {
            "status": "unavailable", "triggered_above_ma30": True, "score_hint": -12,
            "double_inside_1h": {"state": "failed"}, "evidence": {"risk": ["伪造的1H风险"]},
        }
        self.assertEqual(self._analyze(), baseline)
        self.assertEqual(self._prompt(), baseline_prompt)
        self.assertEqual(main_fusion.ready_technical_signals(self.quant["technical_signals"]), {})
        self.assertEqual(main_fusion.format_price_anchor(float("inf")), "N/A")


if __name__ == "__main__":
    unittest.main()
