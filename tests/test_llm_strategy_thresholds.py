#!/usr/bin/env python3
"""Focused tests for dynamic price-threshold guardrails."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch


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
                    "LLM_MODEL": "your-model-name",
                    "STOCK_ANALYSIS_LLM_MODEL": "your-model-name",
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
        self.assertEqual(strategy.model, "your-model-name")
        self.assertEqual(strategy.max_attempts, 2)

    def test_stock_model_falls_back_to_global_model(self) -> None:
        with (
            patch.dict(
                llm_strategy.CFG,
                {
                    "LLM_MODEL": "your-model-name",
                    "STOCK_ANALYSIS_LLM_MODEL": "",
                },
            ),
            patch.object(llm_strategy, "OpenAI", return_value=object()),
        ):
            strategy = FusionStrategy()

        self.assertEqual(strategy.model, "your-model-name")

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


class ResponseValidationTests(unittest.TestCase):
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
        self.payload = {
            "identity": "核心趋势",
            "wyckoff_phase": "Phase D",
            "reason": "主线强势，等待量价确认",
            "main_force_analysis": "缩量锁筹",
            "vpa_analysis": "低开回收后承接稳定",
            "support_resistance_analysis": "放量站回{resistance_price}",
            "final_decision": " buy ",
            "trade_style": " 🦅空中加油 ",
            "confidence": 500,
            "checklist": {"C1": "MET", "C2": "partial", "C3": ["bad"], "C4": "met"},
            "scenarios": {
                "primary": "概率70%，放量站稳{breakout_confirm_price}",
                "secondary": "低开不超过{weak_open_pct}，等待站回{reclaim_price}",
                "circuit_breaker": "跌破{stop_loss_price}失效",
            },
        }

    def _response(self, payload):
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(payload)))])

    def _analyze(self, payload, **kwargs):
        self.client.chat.completions.create.return_value = self._response(payload)
        return self.strategy.analyze("600123", "*ST样本", self.quant, self.history, "样本新闻",
                                     ["科技"], "强修复", **kwargs)

    def test_canonical_schema_uses_computed_values_and_market_date(self):
        self.payload.update(dynamic_thresholds={"panic_gap_pct": 999, "breakout_confirm_price": 999},
                            stop_loss_price=-9, target_price=999, today_entry_price=999,
                            today_limit_down_price=-100, next_day_chase_price=999)
        result = self._analyze(self.payload, evening_article="原文关注样本：确认后跟随")

        self.assertEqual(result["final_decision"], "BUY")
        self.assertEqual(result["trade_style"], "🦅空中加油")
        self.assertEqual(result["checklist"]["C3"], "insufficient")
        self.assertEqual(result["confidence"], 76)
        self.assertEqual(result["today_entry_price"], 10.50)
        self.assertEqual(result["today_limit_down_price"], 9.50)
        self.assertEqual(result["dynamic_thresholds"]["board_limit_pct"], 10)
        self.assertEqual(result["dynamic_thresholds"]["breakout_confirm_price"], 11.28)
        self.assertEqual(result["target_price"], 11.28)
        self.assertEqual(result["next_day_chase_price"], 11.28)
        self.assertEqual(result["stop_loss_price"], 9.23)
        self.assertIn("11.28", result["scenarios"]["primary"])
        self.assertIn("9.23", result["scenarios"]["circuit_breaker"])

        text = self.client.chat.completions.create.call_args.kwargs["messages"][0]["content"]
        self.assertIn("原文关注样本：确认后跟随", text)
        self.assertIn("叙述省略股票代码", text)
        self.assertIn("{key} 引用 1H_evidence", text)
        self.assertIn("{stop_loss_price}", text)
        self.assertNotIn("风格核对项", text)
        schema = json.loads(text.split("JSON 结构 ", 1)[1].split("\n\n", 1)[0])
        self.assertEqual(tuple(schema["checklist"]), llm_strategy.CHECKLIST_KEYS)
        self.assertEqual(tuple(schema["scenarios"]), tuple(llm_strategy.SCENARIO_FIELDS))
        self.assertEqual(text.count('"anchors"'), 1)
        self.assertNotIn("valid_tr_days", text)

    def test_invalid_schema_fails_closed(self):
        invalid = (
            [], {"final_decision": "BUY"},
            dict(self.payload, final_decision="N/A"),
            dict(self.payload, reason="N/A"),
            dict(self.payload, identity="样本600123"),
            dict(self.payload, vpa_analysis=[]),
            dict(self.payload, scenarios={"primary": [], "secondary": "震荡", "circuit_breaker": "跌破"}),
            dict(self.payload, scenarios=dict(self.payload["scenarios"], primary="放量站稳999元")),
            dict(self.payload, scenarios=dict(self.payload["scenarios"], secondary="低开31%")),
            dict(self.payload, scenarios=dict(self.payload["scenarios"], primary="站稳{today_limit_up_price}")),
            dict(self.payload, scenarios=dict(self.payload["scenarios"], circuit_breaker="跌破{reclaim_price}")),
        )
        with self.assertLogs(llm_strategy.LOGGER, level="WARNING"):
            for response in invalid:
                with self.subTest(response=response):
                    result = self._analyze(response)
                    self.assertEqual(result["final_decision"], "ERROR")
                    self.assertEqual(result["confidence"], 0)

    def test_real_chat_responses_accept_observed_numbers_and_missing_intraday_evidence(self):
        # Final content from two baseline requests and a follow-up on the same HTTP route.
        responses = Path(__file__).with_name("fixtures") / "single_stock_llm_response.jsonl"
        self.history = self.history.replace("07-01", "12-11").replace("07-02", "12-14").replace("07-03", "12-15")
        self.quant.update(volume_ratio=0.6397, limit_up_count_6d=0, bias_ma5=-0.983)
        samples = responses.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(samples), 3)
        for index, content in enumerate(samples):
            with self.subTest(response=index):
                self.client.chat.completions.create.return_value = SimpleNamespace(
                    choices=[SimpleNamespace(message=SimpleNamespace(content=content))]
                )
                result = self.strategy.analyze("600123", "样本银行", self.quant, self.history, "", [])
                self.assertEqual(result["final_decision"], "WAIT")
                self.assertEqual(result["trade_style"], "👀观望")
                self.assertIn("量比", result["reason"])
                self.assertNotIn("1H_evidence", result["reason"])
                self.assertIn(f"{result['stop_loss_price']:.2f}", result["scenarios"]["circuit_breaker"])
                self.assertNotIn("{", result["scenarios"]["primary"])

    def test_factual_number_compatibility_rejects_invented_values_and_prices(self):
        self.quant.update(volume_ratio=0.6397, limit_up_count_6d=0, bias_ma5=-0.983)
        with self.assertLogs(llm_strategy.LOGGER, level="WARNING"):
            for text in (
                "量比约0.63", "量比为0.64元", "量比约0.64，跌到9.99进场",
                "7月4日曾放量", "涨停次数为1", "缺少1H_evidence，1H收盘站上MA30",
                "MA5偏离约-1.98%", "MA5偏离约-0.98元", "量比约0.64%",
            ):
                with self.subTest(text=text):
                    self.assertEqual(self._analyze(dict(self.payload, reason=text))["final_decision"], "ERROR")

    def test_invalid_close_fails_before_any_model_call(self):
        for price in (0, -1, None, True, float("nan"), float("inf")):
            with self.subTest(price=price):
                self.quant["current_price"] = price
                result = self._analyze(self.payload)
                self.assertEqual(result["final_decision"], "ERROR")
        self.client.chat.completions.create.assert_not_called()

    def test_invalid_buy_style_falls_back_to_wait_and_confidence_is_finite(self):
        result = self._analyze(dict(self.payload, trade_style=["追涨"], confidence=float("inf")))
        self.assertEqual(result["final_decision"], "WAIT")
        self.assertEqual(result["trade_style"], "👀观望")
        self.assertEqual(result["confidence"], 40)
        self.assertTrue(result["_trade_style_corrected"])

    def test_missing_checklist_gets_no_points_and_legacy_scenario_keys_are_accepted(self):
        self.payload.pop("checklist")
        self.payload["scenarios"] = {alias: self.payload["scenarios"][key]
                                     for key, alias in llm_strategy.SCENARIO_FIELDS.items()}
        result = self._analyze(self.payload)
        self.assertEqual(result["confidence"], 40)
        self.assertEqual(set(result["checklist"].values()), {"insufficient"})
        self.assertEqual(set(result["scenarios"]), {"primary", "secondary", "circuit_breaker"})

    def test_retry_recovers_from_invalid_schema(self):
        self.strategy.max_attempts = 2
        self.client.chat.completions.create.side_effect = [self._response([]), self._response(self.payload)]
        with patch.object(llm_strategy.time, "sleep") as sleep, self.assertLogs(llm_strategy.LOGGER, level="WARNING"):
            result = self.strategy.analyze("600123", "样本", self.quant, self.history, "", [])
        self.assertEqual(result["final_decision"], "BUY")
        self.assertEqual(self.client.chat.completions.create.call_count, 2)
        first, second = self.client.chat.completions.create.call_args_list
        self.assertNotIn(llm_strategy.RETRY_GUIDANCE, first.kwargs["messages"][0]["content"])
        self.assertTrue(second.kwargs["messages"][0]["content"].endswith(llm_strategy.RETRY_GUIDANCE))
        sleep.assert_called_once_with(2)

    def test_missing_intraday_input_is_neutral(self):
        baseline = self._analyze(self.payload)
        self.quant["technical_signals"] = {
            "status": "unavailable", "triggered_above_ma30": True, "score_hint": -12,
            "double_inside_1h": {"state": "failed"}, "evidence": {"risk": ["伪造的1H风险"]},
        }
        result = self._analyze(self.payload)
        self.assertEqual(result, baseline)
        text = self.client.chat.completions.create.call_args.kwargs["messages"][0]["content"]
        self.assertNotIn("伪造的1H风险", text)
        self.assertNotIn('"1H_evidence"', text)
        with self.assertLogs(llm_strategy.LOGGER, level="WARNING"):
            result = self._analyze(dict(self.payload, reason="缺少1H信号因此扣分"))
        self.assertEqual(result["final_decision"], "ERROR")

    def test_only_ready_observed_1h_failure_enters_prompt(self):
        self.quant["technical_signals"] = {
            "status": "ready", "double_inside_1h": {"state": "none"},
            "evidence": {"attack": [], "trend": ["1H收盘站上MA30"], "risk": ["无上破风险"]},
        }
        result = self._analyze(dict(self.payload, reason="{intraday_trend}，承接有力"))
        self.assertEqual(result["final_decision"], "BUY")
        call = self.client.chat.completions.create.call_args.kwargs
        self.assertIn("1H收盘站上MA30", call["messages"][0]["content"])
        self.assertNotIn("无上破风险", call["messages"][0]["content"])
        self.assertIn("1H收盘站上MA30", result["reason"])
        with self.assertLogs(llm_strategy.LOGGER, level="WARNING"):
            unsupported = self._analyze(dict(self.payload, reason="{intraday_risk}因此扣分"))
        self.assertEqual(unsupported["final_decision"], "ERROR")

        self.quant["technical_signals"]["double_inside_1h"]["state"] = "failed"
        self.quant["technical_signals"]["evidence"]["risk"] = ["1H双孕线下破失败"]
        result = self._analyze(dict(self.payload, reason="{intraday_risk}，等待结构修复"))
        call = self.client.chat.completions.create.call_args.kwargs
        self.assertIn("1H双孕线下破失败", call["messages"][0]["content"])
        self.assertIn("1H双孕线下破失败", result["reason"])


if __name__ == "__main__":
    unittest.main()
