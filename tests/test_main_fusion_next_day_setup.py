import unittest
import datetime
from types import SimpleNamespace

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


if __name__ == "__main__":
    unittest.main()
