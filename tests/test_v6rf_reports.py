import datetime
import hashlib
import json
import subprocess
import tempfile
import unittest
from collections import deque
from contextlib import chdir
from pathlib import Path
from unittest.mock import Mock, call, patch

import pandas as pd

import main_fusion as fusion
import single_stock_analysis
import tg_bot as bot
from core import report_pit
from core.trading_calendar import MARKET_TZ


TODAY = datetime.date(2026, 12, 15)
PREVIOUS_SESSION = TODAY - datetime.timedelta(days=1)
STALE = datetime.date(2026, 12, 10)
BATCH_NOW = datetime.datetime.combine(TODAY, datetime.time(23, 45), MARKET_TZ)
OK, LLM_ERROR, TIMEOUT = "600000", "600001", "600002"


class FrozenClock(datetime.datetime):
    @classmethod
    def now(cls, tz=None):
        instant = cls(2026, 12, 14, 16, tzinfo=datetime.timezone.utc)
        return instant.astimezone(tz)


def update(command, update_id, chat_id=1):
    return {"update_id": update_id, "message": {"chat": {"id": chat_id}, "text": command}}


class FusionReportsTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(chdir(self.folder))
        self.evening = self.folder / "evening_review_stocks.json"
        self.watchlist = self.folder / "target_stocks.json"
        self.frame = pd.DataFrame({"date": ["2026-12-14", "2026-12-15"], "close": [10, 12]})
        self.fetch = Mock(side_effect=self.fetch_stock)
        self.brain = Mock()
        self.brain.analyze.side_effect = self.analyze
        self.push = Mock()
        self.store = Mock(return_value={
            "path": "fixture", "status": "invalid", "upgraded_latest": False,
            "is_duplicate": False, "valid_stock_count": 1,
        })
        self.concept_update = Mock(return_value={})
        self.enterContext(patch.object(report_pit, "market_now", return_value=BATCH_NOW))
        self.enterContext(patch.multiple(
            fusion, BASE_DIR=self.folder, EVENING_STOCK_SOURCE_PATH=self.evening, CFG={},
            get_500day_csv=self.fetch,
            get_stock_news=Mock(return_value="样本新闻"),
            get_market_summary=Mock(return_value="市场摘要"), collect_technical_signals=Mock(return_value={}),
            FusionStrategy=Mock(return_value=self.brain), load_concept_db=Mock(return_value={}),
            push_telegram=self.push, write_report_context=self.store, update_concepts=self.concept_update,
            inc=Mock(), observe_ms=Mock(), mark_success=Mock(), update_heartbeat=Mock(),
        ))

    def fetch_stock(self, code, *, cutoff):
        if code == TIMEOUT:
            raise TimeoutError("synthetic data timeout")
        return self.frame, "样本CSV", "样本股"

    @staticmethod
    def analyze(code, *_args, **_kwargs):
        if code == LLM_ERROR:
            return {"final_decision": "ERROR", "reason": "synthetic analysis error"}
        fields = dict.fromkeys(fusion.REPORT_TEXT_FIELDS, "样本证据")
        return dict(fields, final_decision="WAIT", trade_style="观望",
                    scenarios=dict.fromkeys(fusion.SCENARIO_FIELDS, "样本条件"))

    @staticmethod
    def write_source(path, day, codes, **context):
        path.write_text(json.dumps(dict(source_date=day.isoformat(), codes=codes,
                                       generated_at=f"{day}T23:30:00+08:00", **context)), encoding="utf-8")

    def assert_batch_report(self, name):
        report = (self.folder / name).read_text(encoding="utf-8")
        self.assertIn("分析: 3只 | 成功: 1只", report)
        self.assertIn("质量审核失败: 2只", report)
        self.assertIn(f"样本股 ({OK})", report)
        for code in (LLM_ERROR, TIMEOUT):
            self.assertNotIn(code, report)
        self.assertNotIn("## ❌", report)
        result = self.store.call_args.kwargs
        self.assertFalse(result["quality_passed"])
        self.assertCountEqual([(item["code"], item["is_error"]) for item in result["results"]],
                              [(OK, False), (LLM_ERROR, True), (TIMEOUT, True)])
        cutoff = BATCH_NOW.replace(hour=21, minute=0)
        self.assertCountEqual(self.fetch.call_args_list,
                              [call(OK, cutoff=cutoff), *([call(LLM_ERROR, cutoff=cutoff), call(TIMEOUT, cutoff=cutoff)] * 3)])
        self.push.assert_not_called()

    def test_evening_batch_counts_errors_and_timeouts_without_rendering_them(self):
        self.write_source(self.evening, TODAY, [OK, LLM_ERROR, TIMEOUT])
        name = fusion.run(str(self.evening), regenerate_source=False)
        self.assert_batch_report(name)

    def test_watchlist_batch_counts_errors_and_uses_fresh_evening_context(self):
        self.write_source(self.watchlist, STALE, [OK, LLM_ERROR, TIMEOUT],
                          source_article="STALE_ARTICLE", stock_concepts={OK: ["过期概念"]})
        self.write_source(self.evening, PREVIOUS_SESSION, [OK],
                          source_article="FRESH_ARTICLE", source_concepts=["新概念"], market_sentiment="新方针")
        name = fusion.run_watchlist()
        self.assertEqual(name, "12月15日自选股报告.md")
        self.assert_batch_report(name)
        for invocation in self.brain.analyze.call_args_list:
            self.assertEqual(invocation.args[-2:], (["新概念"], "新方针"))
            self.assertEqual(invocation.kwargs["evening_article"], "FRESH_ARTICLE")
        self.concept_update.assert_not_called()

    def test_stale_watchlist_and_evening_context_stay_out_of_all_three_attempts(self):
        stale_context = dict(source_article="STALE_ARTICLE", source_concepts=["过期概念"], market_sentiment="过期方针")
        self.write_source(self.watchlist, STALE, [LLM_ERROR], **stale_context)
        self.write_source(self.evening, STALE, [LLM_ERROR], **stale_context)
        fusion.run_watchlist()
        self.assertEqual(self.brain.analyze.call_count, 3)
        for invocation in self.brain.analyze.call_args_list:
            self.assertEqual(invocation.kwargs["evening_article"], "")
            self.assertEqual(invocation.args[-2:], ([], "无"))

    def test_single_stock_cli_rejects_error_and_timeout_with_stale_context(self):
        self.write_source(self.evening, STALE, [LLM_ERROR], source_article="STALE_ARTICLE")
        for code in (LLM_ERROR, TIMEOUT):
            with self.subTest(code=code), self.assertLogs(fusion.LOGGER, level="ERROR"):
                self.assertEqual(single_stock_analysis.main([code]), 1)
                self.assertFalse((self.folder / f"{code}.md").exists())
        self.assertEqual(self.brain.analyze.call_args.kwargs["evening_article"], "")


class TelegramReportsTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.queue = deque()
        self.reply = Mock()
        self.upload = Mock()
        self.run = Mock()
        self.report = self.folder / "result.md"
        for filename in ("target_stocks.json", "evening_review_stocks.json"):
            (self.folder / filename).write_text(json.dumps({
                "codes": [OK, LLM_ERROR], "source_date": PREVIOUS_SESSION.isoformat(),
                "generated_at": f"{PREVIOUS_SESSION}T23:30:00+08:00",
            }), encoding="utf-8")
        self.enterContext(patch.object(report_pit, "market_now", return_value=FrozenClock.now(MARKET_TZ)))
        self.enterContext(patch.multiple(
            bot, BASE_DIR=self.folder, pending_jobs=self.queue, active_job=None,
            runtime_config=Mock(return_value={"TG_CHAT_ID": "1"}),
            datetime=Mock(datetime=FrozenClock, date=datetime.date),
            _worker_alive=Mock(return_value=True), send_message=self.reply, send_document=self.upload,
            _run_script=self.run, inc=Mock(), observe_ms=Mock(), mark_success=Mock(),
        ))

    def succeed(self, _script, _task, *_args, stdout, **_kwargs):
        stdout.write(f"TASK_RESULT_REPORT={self.report.name}\n")
        stdout.write(f"TASK_RESULT_REPORT_SHA256={hashlib.sha256(self.report.read_bytes()).hexdigest()}\n")
        return subprocess.CompletedProcess([], 0)

    def write_report(self, kind, day, codes, *, title_code=OK):
        if kind == "analyze":
            lines = [f"# 📅 样本股 ({title_code}) 威科夫深度分析报告", f"日期: {day}"]
        else:
            lines = [f"# 📅 A股晚间解盘股票分析日报 ({day})",
                     f"⏱️ 耗时: 1.0s | 分析: 2只 | 成功: {len(codes)}只"]
            if len(codes) < 2:
                lines[-1] += f" | 质量审核失败: {2 - len(codes)}只"
        lines.extend(f"## ⚪ 样本股 ({code}) " for code in codes)
        self.report.write_text("\n".join(lines), encoding="utf-8")

    def test_all_commands_reject_foreign_chat_before_dispatch(self):
        handlers = {name: (label, Mock(), usage) for name, (label, _, usage) in bot.COMMANDS.items()}
        with patch.object(bot, "COMMANDS", handlers):
            for update_id, (name, (_, _, usage)) in enumerate(handlers.items(), 1):
                bot.handle_message(update(f"/{name}{usage}", update_id, chat_id=2))
        for _, handler, _ in handlers.values():
            handler.assert_not_called()
        self.reply.assert_not_called()

    def test_duplicate_command_is_suppressed_while_pending_or_active(self):
        bot.handle_message(update(f"/analyze {OK}", 1))
        bot.handle_message(update(f" /ANALYZE\t{OK}", 2))
        self.assertEqual(len(self.queue), 1)
        kind, chat, args, _ = self.queue.popleft()
        with patch.object(bot, "active_job", {"key": (kind, chat, args)}):
            bot.handle_message(update(f"/analyze {OK}", 3))
            self.assertFalse(self.queue)
            bot.handle_message(update(f"/analyze {LLM_ERROR}", 4))
            self.assertEqual(len(self.queue), 1)
        bot.handle_message(update(f"/analyze {OK}", 5))
        self.assertEqual(len(self.queue), 2)

    def test_report_date_and_codes_must_match_registered_task_scope(self):
        self.run.side_effect = self.succeed
        for kind, day in (("analyze", TODAY), ("run", PREVIOUS_SESSION), ("watchlist", TODAY)):
            args = (OK,) if kind == "analyze" else ()
            task = bot.ANALYSES[kind][0]
            for actual_day, actual_codes in ((STALE, (OK,)), (day, (TIMEOUT,)), (day, (OK,))):
                with self.subTest(kind=kind, day=actual_day, codes=actual_codes):
                    self.write_report(kind, actual_day, actual_codes)
                    rc, _, artifact = bot._run_registered_task(task, args)
                    valid = actual_day == day and actual_codes == (OK,)
                    self.assertEqual(rc == 0, valid)
                    self.assertEqual(artifact is not None, valid)

    def test_wrong_single_stock_title_blocks_telegram_upload(self):
        self.run.side_effect = self.succeed
        self.write_report("analyze", TODAY, (OK,), title_code=LLM_ERROR)
        bot._analysis_job(1, "analyze", (OK,))
        self.upload.assert_not_called()
        self.assertIn("失败", self.reply.call_args.args[0])
