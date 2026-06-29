import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from scripts.quant_herd_daily import build_markdown_report, determine_signal, send_feishu_document


class QuantHerdSignalTests(unittest.TestCase):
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
