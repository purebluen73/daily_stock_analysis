import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from scripts.quant_herd_daily import (
    _parse_tencent_quote_line,
    apply_uniqueness,
    build_markdown_report,
    determine_signal,
    send_feishu_document,
)


class QuantHerdSignalTests(unittest.TestCase):
    def test_tencent_parser_uses_circulating_market_cap_field(self):
        fields = [""] * 50
        fields[1] = "华虹宏力"
        fields[2] = "688347"
        fields[3] = "205.50"
        fields[30] = "20261124113000"
        fields[32] = "8.31"
        fields[37] = "552499"
        fields[38] = "6.73"
        fields[44] = "837.93"
        fields[45] = "3963.06"
        fields[49] = "1.46"
        line = 'v_sh688347="' + "~".join(fields) + '";\n'

        parsed = _parse_tencent_quote_line(line)

        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["float_cap"], 837.93)
        self.assertNotEqual(parsed["float_cap"], 3963.06)

    def test_uniqueness_candidate_count_boundaries(self):
        no_candidates = apply_uniqueness([])
        self.assertEqual(no_candidates["status"], "no_candidates")
        self.assertIsNone(no_candidates["ratio"])

        single = apply_uniqueness(
            [{"code": "000001", "name": "Single", "turnover_amount": 100.0}]
        )
        self.assertEqual(single["status"], "single_candidate")
        self.assertIsNone(single["ratio"])
        self.assertEqual(single["passed_count"], 1)

        two_candidates = apply_uniqueness(
            [
                {"code": "000001", "name": "First", "turnover_amount": 200.0},
                {"code": "000002", "name": "Second", "turnover_amount": 100.0},
            ]
        )
        self.assertEqual(two_candidates["status"], "strong")
        self.assertEqual(two_candidates["ratio"], 2.0)

    def test_single_candidate_status_preserves_signal_decisions(self):
        candidate = {"code": "000001", "score": 60, "turnover_amount": 100.0}
        cases = [
            ([], {}, 10, ("ENTRY", ["000001"])),
            (["000001"], {}, 10, ("HOLD", ["000001"])),
            (["000002"], {}, 10, ("SWITCH", ["000001"])),
            (["000002"], {"000001": 8}, 10, ("HOLD", ["000002"])),
        ]

        for holding, last_exit, day_index, expected in cases:
            with self.subTest(holding=holding, last_exit=last_exit):
                legacy = determine_signal(
                    {"status": "strong", "passed_count": 1},
                    [candidate],
                    holding,
                    "HOLD",
                    last_exit,
                    day_index,
                )
                repaired = determine_signal(
                    {"status": "single_candidate", "passed_count": 1},
                    [candidate],
                    holding,
                    "HOLD",
                    last_exit,
                    day_index,
                )
                self.assertEqual(legacy, expected)
                self.assertEqual(repaired, legacy)

    def test_markdown_report_labels_single_candidate(self):
        md = build_markdown_report(
            {
                "date": "2026-10-12",
                "signal": "ENTRY",
                "holding": ["000001"],
                "uniqueness": {
                    "status": "single_candidate",
                    "ratio": None,
                    "top1": "000001",
                    "top1_name": "Single",
                    "top1_amount": 100.0,
                },
            }
        )

        self.assertIn("唯一性状态: 单候选/无可比对象", md)

    def test_repeated_chaos_exit_warning_clears_sticky_holding(self):
        uni = {
            "status": "chaos",
            "passed_count": 12,
            "top1": "688525",
        }

        signal, holding = determine_signal(
            uni,
            scored=[{"code": "688525", "score": 55, "turnover_amount": 224.71}],
            holding=["300666"],
            prev_signal="EXIT_WARNING",
            last_exit={},
            day_index=62,
            cooldown_days=3,
        )

        self.assertEqual(signal, "EXIT_ALL")
        self.assertEqual(holding, [])

    def test_first_chaos_with_holding_keeps_exit_warning(self):
        uni = {
            "status": "chaos",
            "passed_count": 12,
            "top1": "688525",
        }

        signal, holding = determine_signal(
            uni,
            scored=[{"code": "688525", "score": 55, "turnover_amount": 224.71}],
            holding=["300666"],
            prev_signal="HOLD",
            last_exit={},
            day_index=62,
            cooldown_days=3,
        )

        self.assertEqual(signal, "EXIT_WARNING")
        self.assertEqual(holding, ["300666"])

    def test_chaos_without_holding_waits(self):
        uni = {
            "status": "chaos",
            "passed_count": 12,
            "top1": "688525",
        }

        signal, holding = determine_signal(
            uni,
            scored=[{"code": "688525", "score": 55, "turnover_amount": 224.71}],
            holding=[],
            prev_signal="WAIT",
            last_exit={},
            day_index=62,
            cooldown_days=3,
        )

        self.assertEqual(signal, "WAIT")
        self.assertEqual(holding, [])

    def test_feishu_document_skips_without_receive_id(self):
        with TemporaryDirectory() as tmp:
            report_path = Path(tmp) / "herd.md"
            report_path.write_text("# herd\n", encoding="utf-8")
            status = send_feishu_document(
                {"signal": "WAIT"},
                {"FEISHU_APP_ID": "cli_test", "FEISHU_APP_SECRET": "secret"},
                report_path,
            )

        self.assertTrue(status["ok"])
        self.assertTrue(status["skipped"])
        self.assertEqual(status["reason"], "missing_receive_id")

    def test_feishu_document_failure_is_quiet_best_effort(self):
        with TemporaryDirectory() as tmp:
            report_path = Path(tmp) / "herd.md"
            report_path.write_text("# herd\n", encoding="utf-8")
            with mock.patch("scripts.quant_herd_daily.httpx.Client", side_effect=RuntimeError("down")):
                with mock.patch("scripts.quant_herd_daily.log.warning") as warning:
                    status = send_feishu_document(
                        {"signal": "WAIT"},
                        {
                            "FEISHU_APP_ID": "cli_test",
                            "FEISHU_APP_SECRET": "secret",
                            "HERD_FEISHU_RECEIVE_ID": "oc_test",
                        },
                        report_path,
                    )

        self.assertTrue(status["ok"])
        self.assertTrue(status["skipped"])
        self.assertEqual(status["reason"], "best_effort_failed")
        self.assertEqual(status["attempts"], 1)
        warning.assert_not_called()

    def test_markdown_report_hides_feishu_status(self):
        md = build_markdown_report(
            {
                "date": "2026-06-29",
                "signal": "WAIT",
                "holding": [],
                "notify_status": {"ok": True, "skipped": False, "reason": "sent_document"},
                "feishu_notify_status": {"ok": True, "skipped": True, "reason": "missing_receive_id"},
            }
        )

        self.assertIn("Telegram发送状态: 成功", md)
        self.assertNotIn("Feishu发送状态", md)
        self.assertNotIn("缺少接收对象", md)


if __name__ == "__main__":
    unittest.main()
