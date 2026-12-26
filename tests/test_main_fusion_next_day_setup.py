import datetime
import io
import json
import sys
import tempfile
import unittest
from contextlib import chdir, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pandas as pd

import evening_stock_feed
import main_fusion
import single_stock_analysis

from main_fusion import build_next_day_setup_section, generate_report, infer_next_day_setup, _resolve_report_day


def _item(
    code="000001",
    decision="WAIT",
    reason="[身份] 科技抱团容量核心，弱转强条件明确",
    scenarios=None,
    is_demon=False,
    limit_up_count=0,
    technical_signals=None,
):
    if scenarios is None:
        scenarios = {
            "primary": "明日放量站稳续强确认价 12.80 后小仓右侧。",
            "secondary": "低开不失控且站回 12.10，确认弱转强。",
            "circuit_breaker": "跌破 10.80 失效。",
        }
    return {
        "is_error": False,
        "code": code,
        "name": "样本股",
        "source": "evening_review",
        "quant": SimpleNamespace(
            is_demon=is_demon,
            limit_up_count_6d=limit_up_count,
            trend_status=SimpleNamespace(value="多头排列"),
            volume_ratio_5d=1.25,
            bias_ma5=6.2,
            support_levels=[10.8],
            resistance_levels=[12.8],
            is_shrink_drop=False,
            technical_signals=technical_signals or {},
        ),
        "wyckoff": {
            "final_decision": decision,
            "trade_style": "👀观望",
            "reason": reason,
            "wyckoff_phase": "Phase E",
            "main_force_analysis": "主力承接正常",
            "vpa_analysis": "量价结构正常",
            "support_resistance_analysis": "支撑压力清晰",
            "stop_loss_price": 10.80,
            "dynamic_thresholds": {
                "reclaim_price": 12.10,
                "breakout_confirm_price": 12.80,
                "stop_loss_price": 10.80,
            },
            "scenarios": scenarios,
        },
        "news": "样本新闻",
    }


class StockBatchWorkerTests(unittest.TestCase):
    def test_batch_uses_positive_configured_workers_capped_at_batch_size(self):
        cases = (("6", 8, 6), ("6", 2, 2), ("1", 8, 1),
                 (None, 8, 5), ("", 8, 5), ("6.5", 8, 5),
                 ("invalid", 8, 5), ("0", 8, 5), ("-2", 8, 5))
        for setting, count, workers in cases:
            config = {} if setting is None else {"STOCK_ANALYSIS_MAX_WORKERS": setting}
            codes = [f"{i:06d}" for i in range(count)]
            with (
                self.subTest(setting=setting, count=count),
                patch.object(main_fusion, "CFG", config),
                patch.object(main_fusion, "ThreadPoolExecutor", wraps=main_fusion.ThreadPoolExecutor) as executor,
                patch.object(main_fusion, "process_single_stock", side_effect=lambda code, *args: {"code": code}),
                patch.object(main_fusion, "update_heartbeat"),
            ):
                results = main_fusion.run_stock_batch(codes, None, None, [], "", "", "sample")

            executor.assert_called_once_with(max_workers=workers)
            self.assertCountEqual(results, [{"code": code, "source": "sample"} for code in codes])


class NextDaySetupTests(unittest.TestCase):
    def test_report_day_uses_evening_stock_source_date(self):
        self.assertEqual(
            _resolve_report_day({"source_date": "2026-06-24"}),
            datetime.date(2026, 6, 24),
        )

    def test_explicit_report_date_overrides_source_date(self):
        self.assertEqual(
            _resolve_report_day({"source_date": "2026-06-24"}, "2026-06-23"),
            datetime.date(2026, 6, 23),
        )

    def test_waiting_mainline_core_still_surfaces_as_conditional_attack(self):
        setup = infer_next_day_setup(
            _item(),
            source_concepts=["科技抱团"],
            sentiment="指数震荡上行，科技抱团主导，分歧低吸为主",
        )

        self.assertIsNotNone(setup)
        self.assertEqual(setup["tier"], "主线核心条件进攻")
        self.assertIn("弱转强≥12.10", setup["trigger"])
        self.assertIn("续强≥12.80", setup["trigger"])

    def test_plain_non_mainline_wait_does_not_enter_attack_radar(self):
        setup = infer_next_day_setup(
            _item(
                reason="[身份] 非主线跟风杂毛，压力测试不追",
                scenarios={
                    "primary": "明日大概率继续压力消化。",
                    "secondary": "没有明确买点。",
                    "circuit_breaker": "跌破支撑失效。",
                },
            ),
            source_concepts=["半导体"],
            sentiment="分歧低吸",
        )

        self.assertIsNone(setup)

    def test_report_section_front_loads_setup_table(self):
        section = build_next_day_setup_section(
            [_item(code="000002")],
            source_concepts=["科技抱团"],
            sentiment="科技抱团主导",
        )

        self.assertIn("次日进攻雷达", section)
        self.assertIn("样本股(000002)", section)
        self.assertIn("条件触发", section)

    def test_technical_signal_adds_attack_basis_without_new_style(self):
        setup = infer_next_day_setup(
            _item(
                technical_signals={
                    "status": "ready",
                    "triggered_above_ma30": True,
                    "double_inside_1h": {"state": "triggered"},
                    "evidence": {
                        "attack": ["1H双孕线上破+站上MA30共振"],
                        "trend": ["1H收盘站上MA30"],
                        "risk": [],
                        "neutral": [],
                    },
                }
            ),
            source_concepts=["科技抱团"],
            sentiment="强修复，科技主线强化，条件做多",
        )

        self.assertIsNotNone(setup)
        self.assertIn("1H双孕线上破+MA30", setup["basis"])
        self.assertEqual(setup["trade_style"], "👀观望")

    def test_unavailable_technical_evidence_keeps_baseline_ranking(self):
        missing = {
            "status": "unavailable", "triggered_above_ma30": True,
            "double_inside_1h": {"state": "triggered"}, "score_hint": -100,
        }
        self.assertEqual(infer_next_day_setup(_item(technical_signals=missing)), infer_next_day_setup(_item()))

    def test_report_generation_tolerates_missing_support_resistance_levels(self):
        item = _item()
        item["quant"].support_levels = []
        item["quant"].resistance_levels = []

        report = generate_report(
            [item],
            market_sum="市场摘要",
            duration=1.2,
            sentiment="强分歧，轻仓参与强方向",
            source_concepts=["科技抱团"],
        )

        self.assertIn("样本股 (000001)", report)
        self.assertIn("* **点位**: 🟢支撑 N/A | 🔴压力 N/A", report)

    def test_report_heading_uses_resolved_report_day(self):
        report = generate_report(
            [],
            market_sum="市场摘要",
            duration=1.2,
            sentiment="条件做多",
            report_day=datetime.date(2026, 7, 24),
        )

        self.assertIn("A股晚间解盘股票分析日报 (2026-07-24)", report)



class RunnerCompatibilityTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.directory = Path(temp).resolve()
        self.source = self.directory / "evening_review_stocks.json"
        self.payload = {
            "codes": ["000001"], "source_date": "2026-06-24", "source_concepts": ["科技抱团"],
            "market_sentiment": "强修复", "source_article": "样本股观察连续承接",
        }
        self.source.write_text(json.dumps(self.payload), encoding="utf-8")
        self.enterContext(patch.object(main_fusion, "_beijing_today", return_value=datetime.date(2026, 6, 24)))
        self.enterContext(patch.object(main_fusion, "BASE_DIR", self.directory))
        self.enterContext(patch.object(main_fusion, "EVENING_STOCK_SOURCE_PATH", self.source))
        frame = pd.DataFrame({"date": ["2026-06-23", "2026-06-24"], "close": [10, 12]})
        self.fetch = self.enterContext(patch.object(
            main_fusion, "get_500day_csv", return_value=(frame, "样本CSV", "样本股"),
        ))
        self.enterContext(patch.object(main_fusion, "get_stock_news", return_value="样本新闻"))
        self.enterContext(patch.object(main_fusion, "get_market_summary", return_value="市场摘要"))
        self.enterContext(patch.object(main_fusion, "collect_technical_signals", return_value={"status": "unavailable"}))
        self.enterContext(patch.object(main_fusion, "CFG", {}))
        self.brain = Mock()
        self.brain.analyze.return_value = _item()["wyckoff"]
        self.strategy = self.enterContext(patch.object(main_fusion, "FusionStrategy", return_value=self.brain))
        self.push = self.enterContext(patch.object(main_fusion, "push_telegram"))
        self.save_context = self.enterContext(patch.object(main_fusion, "write_report_context", return_value={
            "path": "fixture", "status": "latest", "upgraded_latest": True, "is_duplicate": False,
            "valid_stock_count": 1,
        }))
        for call in ("inc", "observe_ms", "mark_success", "update_heartbeat"):
            self.enterContext(patch.object(main_fusion, call))

    def test_single_stock_cli_emits_artifact_and_runner_markers(self):
        with redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(single_stock_analysis.main(["000001"]), 0)
        report = self.directory / "000001.md"
        self.assertIn(f"TASK_RESULT_REPORT={report}", stdout.getvalue())
        self.assertIn("TASK_RESULT_NAME=样本股", stdout.getvalue())
        self.assertRegex(stdout.getvalue(), r"TASK_RESULT_ELAPSED=\d+")
        self.assertIn("乖离: 9.09%", report.read_text(encoding="utf-8"))
        self.assertEqual(self.brain.analyze.call_args.kwargs["evening_article"], self.payload["source_article"])
        self.assertEqual(self.brain.analyze.call_args.args[2]["technical_signals"]["status"], "unavailable")
        self.push.assert_not_called()
        self.save_context.assert_not_called()

    def test_single_stock_cli_keeps_usage_error_and_closes_on_invalid_analysis(self):
        with redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(single_stock_analysis.main(["123"]), 2)
        self.assertIn("TASK_ERROR=INVALID_STOCK_CODE", stdout.getvalue())
        self.fetch.assert_not_called()

        self.brain.analyze.return_value = {"final_decision": "ERROR", "reason": "AI 分析未通过校验"}
        with redirect_stdout(io.StringIO()) as stdout, self.assertLogs(main_fusion.LOGGER, level="ERROR"):
            self.assertEqual(single_stock_analysis.main(["000001"]), 1)
        self.assertIn("TASK_ERROR=SINGLE_STOCK_ANALYSIS_FAILED", stdout.getvalue())
        self.assertFalse((self.directory / "000001.md").exists())

    def test_materialized_batch_retries_only_failed_stocks(self):
        self.brain.analyze.side_effect = [{"final_decision": "ERROR"}, _item()["wyckoff"]]
        with (
            chdir(self.directory),
            patch.object(sys, "argv", ["main_fusion.py", "--mode", "evening_review", "--source-file", str(self.source),
                                       "--report-date", "2026-06-25", "--legacy-extra"]),
            patch.object(main_fusion, "write_evening_stock_source") as materialize,
            redirect_stdout(io.StringIO()) as stdout,
        ):
            self.assertEqual(main_fusion.main(), "6月25日分析.md")
        materialize.assert_not_called()
        self.strategy.assert_called_once_with(max_attempts=1)
        self.assertEqual(self.fetch.call_count, 2)
        self.assertTrue(self.save_context.call_args.kwargs["quality_passed"])
        self.assertEqual(self.save_context.call_args.kwargs["trade_date"], "2026-06-25")
        self.push.assert_called_once_with("6月25日分析.md", datetime.date(2026, 6, 25))
        self.assertIn(f"TASK_RESULT_REPORT={self.directory / '6月25日分析.md'}", stdout.getvalue())
        self.assertIn("**🧭 来源**: ", (self.directory / "6月25日分析.md").read_text(encoding="utf-8"))

    def test_invalid_batch_keeps_error_card_without_push(self):
        self.brain.analyze.return_value = {"final_decision": "ERROR", "reason": "AI 分析未通过校验"}
        with chdir(self.directory), redirect_stdout(io.StringIO()):
            report_name = main_fusion.run(str(self.source), regenerate_source=False)
        self.assertEqual(self.brain.analyze.call_count, 3)
        self.assertFalse(self.save_context.call_args.kwargs["quality_passed"])
        self.push.assert_not_called()
        self.assertIn("质量审核失败", (self.directory / report_name).read_text(encoding="utf-8"))

    def test_evening_feed_cli_materializes_explicit_source_and_keeps_markers(self):
        report = self.directory / "evening.json"
        report.write_text(json.dumps({
            "date": "2026-06-24", "article": self.payload["source_article"],
            "market_data": {"mainline_candidate_book": {"all_stock_roles": {
                "capacity_core": [{"code": "000001", "name": "样本股", "theme": "科技抱团"}],
            }}},
        }), encoding="utf-8")
        with redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(evening_stock_feed.main(["--report-path", str(report), "--output", str(self.source)]), 0)
        self.assertEqual(json.loads(self.source.read_text(encoding="utf-8"))["codes"], ["000001"])
        self.assertIn(f"TASK_RESULT_SOURCE={report}", stdout.getvalue())
        self.assertIn(f"TASK_RESULT_OUTPUT={self.source}", stdout.getvalue())
        self.assertIn("TASK_RESULT_COUNT=1", stdout.getvalue())
        self.assertIn('TASK_RESULT_CODES=["000001"]', stdout.getvalue())


if __name__ == "__main__":
    unittest.main()
