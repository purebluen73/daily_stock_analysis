import contextlib
import datetime
import hashlib
import io
import json
import math
import os
import random
import signal
import stat
import subprocess
import sys
import tempfile
import unittest
from collections import deque
from itertools import product
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import DEFAULT, call, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import emergency_watcher as watcher
import mq_data_report
import tg_bot as bot
from core import daemon_pit, http_client, report_pit
from core.trading_calendar import MARKET_TZ

RUN_PYTHON = subprocess.run
ADMIN = -100501
CONFIG = {"TG_BOT_TOKEN": "offline-test", "TG_CHAT_ID": str(ADMIN)}
BEIJING_MIDNIGHT = datetime.datetime(2026, 12, 14, 16, 0, tzinfo=datetime.timezone.utc)
HERD_NOW = datetime.datetime(2026, 12, 15, 15, 10, tzinfo=MARKET_TZ)


def response(body=None, status=200, text=""):
    return http_client.HttpPostResult(status == 200, status, 1, 0, response_json=body, response_text=text)


def update(text, chat_id=ADMIN, update_id=0):
    return {"message": {"text": text, "chat": {"id": chat_id}}, "update_id": update_id}


def inline_thread(target, args=(), **_):
    return SimpleNamespace(start=lambda: target(*args))


def timed_herd_payload():
    quote = "2026-12-15T15:00:00+08:00"
    return {
        "date": "2026-12-15", "trading_day": "2026-12-15", "quote_time": quote,
        "snapshot_time": "2026-12-15T15:05:00+08:00",
        "generated_at": "2026-12-15T15:06:00+08:00", "schema_version": 3, "snapshot_type": "final",
        "freshness_status": "OK", "data_quality": {"quality_gate_passed": True},
        "signal": "ENTRY", "_source": "fixture", "holding": ["600000"],
        "_source_attempts": [{"source": "fixture", "ok": True}],
        "uniqueness": {"status": "PASS", "ratio": 1.25, "top1": "600000", "top2": "000001",
                       "top1_amount": 12.5, "top2_amount": 10.0},
        "layer2_candidates": [
            {"code": "600000", "name": "示例", "score": 91, "turnover_amount": 12.5,
             "latest_price": 12.0, "quote_time": quote},
            {"code": "000001", "name": "对照", "score": 82, "turnover_amount": 10.0,
             "latest_price": 10.0, "quote_time": quote},
        ],
    }


class MidnightClock(datetime.datetime):
    @classmethod
    def now(cls, tz=None):
        if tz is None:
            return BEIJING_MIDNIGHT.replace(tzinfo=None)
        return BEIJING_MIDNIGHT.astimezone(tz)


class OfflineTestCase(unittest.TestCase):
    def setUp(self):
        self.base = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        for target in ("socket.getaddrinfo", "socket.socket.connect", "socket.socket.connect_ex"):
            guard = self.enterContext(patch(target, side_effect=AssertionError("unexpected network access")))
            self.addCleanup(guard.assert_not_called)
        self.run_script = self.enterContext(patch("subprocess.run", side_effect=AssertionError("unexpected subprocess")))
        self.enterContext(patch.multiple(bot, BASE_DIR=self.base, OFFSET_FILE=self.base / "bot_offset.json"))
        self.enterContext(patch.object(bot, "runtime_config", return_value=CONFIG))
        self.post = self.enterContext(patch.object(http_client, "post_json_with_retry", return_value=response()))
        self.get = self.enterContext(patch.object(http_client, "get_with_retry"))
        self.upload = self.enterContext(patch.object(http_client, "post_file_with_retry", return_value=response()))

    def messages(self):
        return [
            entry.kwargs["json_body"]["text"]
            for entry in self.post.call_args_list if entry.args[0].endswith("/sendMessage")
        ]


class TelegramTests(OfflineTestCase):
    def test_chunking_property(self):
        rng = random.Random(51)
        lengths = [0, 1, 3999, 4000, 4001, 4095, 4096, 4097, 7999, 8000, 8001, 20000]
        lengths.extend(rng.randrange(20001) for _ in range(200))
        alphabet = "沪深北🥬🙂aé\u0301\n\r\t *_[链接]()\x60"
        for size in lengths:
            text = "".join(rng.choices(alphabet, k=size))
            for limit in (4000, 4096, rng.randrange(1, 800)):
                with self.subTest(size=size, limit=limit):
                    parts = bot.chunk_message(text, limit)
                    self.assertTrue(all(0 < len(part) <= limit for part in parts))
                    self.assertEqual(text, "".join(parts))
        with self.assertRaises(ValueError):
            bot.chunk_message("text", 0)

    def test_long_markdown_uses_plain_chunks(self):
        text = "\x60\x60\x60md\n" + "*_上海🙂\n" * 2100 + "\x60\x60\x60"
        bot.send_message(text, ADMIN)
        payloads = [entry.kwargs["json_body"] for entry in self.post.call_args_list]
        self.assertTrue(all("parse_mode" not in payload for payload in payloads))
        self.assertEqual("".join(self.messages()), text)

    def test_markdown_entity_errors_retry_the_original_message_as_plain_text(self):
        description = "Bad Request: can't parse entities: Can't find end of the entity at byte offset 24"
        cases = [
            ("✅ *分析完成* 示例_股票", response(status=400, text=description)),
            ("❌ *分析失败* 未闭合*标记", response({"description": description}, status=400)),
            ("❌ *执行失败* [行情缺失", response({"description": description}, status=400)),
        ]
        for text, failure in cases:
            with self.subTest(text=text):
                self.post.reset_mock()
                self.post.side_effect = [failure, response()]
                bot.send_message(text, ADMIN)
                self.assertEqual(
                    [entry.kwargs["json_body"] for entry in self.post.call_args_list],
                    [{"chat_id": ADMIN, "text": text, "parse_mode": "Markdown"}, {"chat_id": ADMIN, "text": text}],
                )

    def test_markdown_fallback_is_specific_to_entity_parse_errors(self):
        cases = [
            (True, response()),
            (True, response(status=400, text="Bad Request: chat not found")),
            (False, response(status=400, text="Bad Request: can't parse entities")),
        ]
        for markdown, result in cases:
            with self.subTest(markdown=markdown, result=result):
                self.post.reset_mock()
                self.post.side_effect = [result]
                bot.send_message("测试消息", ADMIN, markdown=markdown)
                self.post.assert_called_once()

    def test_stock_code_allowlist_property_at_subprocess_boundary(self):
        rng = random.Random(52)
        forbidden = ";|&()/$\x60\x00\n😺０９١²"
        runner = bot.ANALYSES["analyze"][0]
        for _ in range(200):
            code = f"{rng.randrange(1_000_000):06}"
            position = rng.randrange(6)
            bad_code = code[:position] + rng.choice(forbidden) + code[position + 1:]
            with self.subTest(code=code, bad=bad_code):
                self.assertEqual(bot.parse_stock_code(f" \t{code}\t "), code)
                for invalid in (bad_code, code[:-1], code + "0", f"{code} 000001"):
                    self.assertIsNone(bot.parse_stock_code(invalid))
                    rc, markers, artifact = bot._run_registered_task(runner, (invalid,))
                    self.assertEqual((rc, markers["TASK_ERROR"], artifact), (1, "INVALID_STOCK_CODE", None))
        self.assertIsNone(bot.parse_stock_code(600519))
        self.assertEqual(bot._run_registered_task("unregistered")[1]["TASK_ERROR"], "TASK_NOT_ALLOWED")
        self.run_script.assert_not_called()

    def test_queued_command_routing_property(self):
        rng = random.Random(53)
        (self.base / "target_stocks.json").write_text('{"codes":["600519"]}', encoding="utf-8")
        queue = deque()
        commands = ("analyze", "run", "watchlist", "market", "add", "invalid_code", "bad_arity", "oversize")
        with patch.object(bot, "pending_jobs", queue), patch.object(bot, "_worker_alive", return_value=True):
            for _ in range(160):
                command = rng.choice(commands)
                code = f"{rng.randrange(1_000_000):06}"
                text, expected = {
                    "analyze": (f"/ANALYZE\t{code}", ("analyze", ADMIN, (code,), 1)),
                    "run": ("/run", ("run", ADMIN, (), 0)),
                    "watchlist": ("/watchlist", ("watchlist", ADMIN, (), 1)),
                    "market": ("/market", ("market", ADMIN, (), 1)),
                    "add": (f"/add {code} 600519", ("add_batch", ADMIN, (code, "600519"), 2)),
                    "invalid_code": (f"/analyze {code}+", None),
                    "bad_arity": (f"/analyze {code} extra", None),
                    "oversize": ("/analyze " + "0" * 4096, None),
                }[command]
                bot.handle_message(update(text))
                if expected is None:
                    self.assertFalse(queue)
                else:
                    self.assertEqual(queue.popleft(), expected)
        self.run_script.assert_not_called()

    def test_admin_cancels_active_job_and_drains_only_pending_jobs(self):
        queue = deque()
        cancelled = bot.threading.Event()
        with (
            patch.multiple(bot, pending_jobs=queue, cancel_event=cancelled, active_job={"type": "analyze"}),
            patch.object(bot, "_worker_alive", return_value=True),
        ):
            for index in range(bot.MAX_JOB_QUEUE_SIZE):
                bot.handle_message(update(f"/analyze {600500 + index}"))
            bot.handle_message(update("/run"))
            self.assertEqual(len(queue), bot.MAX_JOB_QUEUE_SIZE)
            self.assertIn("任务队列已满", self.messages()[-1])
            bot.handle_message(update("/kill", chat_id=181))
            self.assertFalse(cancelled.is_set())
            self.assertEqual(len(queue), bot.MAX_JOB_QUEUE_SIZE)
            bot.handle_message(update("/kill"))
            self.assertFalse(queue)
            self.assertTrue(cancelled.is_set())

    def test_watchlist_keeps_existing_schema_and_skips_invalid_codes(self):
        path = self.base / "target_stocks.json"
        path.write_text('{"codes":["000001"],"custom":true}', encoding="utf-8")
        path.chmod(0o640)
        with patch.object(bot, "_stock_name", return_value="示例股票") as lookup:
            bot.handle_message(update("/add 600519"))
            bot._add_codes(ADMIN, ["０００００１", "123456;", "600519"], batch=True)
            bot.handle_message(update("/list"))
            bot.handle_message(update("/remove 000001 ;"))
            self.assertEqual(lookup.call_args_list, [call("600519"), call("000001"), call("600519")])
        self.assertEqual(json.loads(path.read_text()), {"codes": ["600519"], "custom": True})
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o640)
        self.assertTrue(any("600519 - 示例股票" in message for message in self.messages()))
        self.assertEqual(list(self.base.iterdir()), [path])

    def test_watchlist_atomically_replaces_a_sibling_file_for_readers(self):
        path = self.base / "target_stocks.json"
        before = {"codes": ["000001"], "custom": True}
        after = {"codes": ["000001", "600519"], "custom": True}
        path.write_text(json.dumps(before), encoding="utf-8")
        real_replace = os.replace

        def replace(source, destination):
            temporary = Path(source)
            self.assertEqual(temporary.parent, path.parent)
            self.assertNotEqual(temporary, path)
            self.assertEqual(Path(destination), path)
            self.assertEqual(json.loads(path.read_text()), before)
            self.assertEqual(json.loads(temporary.read_text()), after)
            real_replace(source, destination)

        with (
            path.open(encoding="utf-8") as reader,
            patch.object(bot.os, "replace", side_effect=replace) as install,
            patch.object(bot, "_stock_name", return_value="示例股票"),
        ):
            bot.handle_message(update("/add 600519"))
            install.assert_called_once()
            self.assertEqual(json.load(reader), before)
            self.assertEqual(json.loads(path.read_text()), after)
        self.assertEqual(list(self.base.iterdir()), [path])

    def test_watchlist_cleans_temporary_file_on_replace_failure(self):
        path = self.base / "target_stocks.json"
        content = '{"codes":["600519"]}'
        path.write_text(content, encoding="utf-8")
        with patch.object(bot.os, "replace", side_effect=OSError("injected replace failure")):
            with self.assertRaisesRegex(OSError, "injected replace failure"):
                bot.cmd_remove(ADMIN, ["600519"])
        self.assertEqual(path.read_text(), content)
        self.assertEqual(list(self.base.iterdir()), [path])

    def test_registered_analysis_runs_argv_and_validates_report_before_upload(self):
        report = self.base / "analysis.md"
        day = MidnightClock.now(MARKET_TZ).date()
        report.write_text(
            f"# 📅 示例股票 (600519) 威科夫深度分析报告\n日期: {day}\n\n## ⚪ 示例股票 (600519)\n",
            encoding="utf-8",
        )

        def runner(argv, **options):
            self.assertEqual(
                argv[:-1], ["/usr/bin/env", "bash", str(self.base / "ops/task_runner.sh"),
                            "single_stock_analysis_manual", "600519", "--report-request"],
            )
            self.assertEqual(json.loads(Path(argv[-1]).read_text()), {
                "as_of": MidnightClock.now(MARKET_TZ).isoformat(), "source": {"codes": ["600519"]},
            })
            self.assertEqual(options["cwd"], self.base)
            self.assertFalse(options.get("shell"))
            options["stdout"].write("TASK_RESULT_REPORT=analysis.md\nTASK_RESULT_NAME=示例股票\n")
            options["stdout"].write(f"TASK_RESULT_REPORT_SHA256={hashlib.sha256(report.read_bytes()).hexdigest()}\n")
            return subprocess.CompletedProcess(argv, 0)

        self.run_script.side_effect = runner
        with (
            patch.object(report_pit, "market_now", return_value=MidnightClock.now(MARKET_TZ)),
            patch.multiple(bot, inc=DEFAULT, observe_ms=DEFAULT, mark_success=DEFAULT),
        ):
            bot._run_job("analyze", ADMIN, ("600519",))
        self.assertIn("分析完成", self.messages()[-1])
        self.assertEqual(self.upload.call_args.kwargs["file_path"], str(report))

        _, report_stat = bot._report_artifact(report)
        report.write_text("# next report", encoding="utf-8")
        os.utime(report, ns=(report_stat.st_atime_ns, report_stat.st_mtime_ns + 1_000_000_000))
        with self.assertRaisesRegex(RuntimeError, "changed before upload"):
            bot.send_document(report, ADMIN, "updated", report_stat)
        self.upload.assert_called_once()

        link = self.base / "link.md"
        link.symlink_to(report)
        self.assertIsNone(bot._report_artifact(link))
        with tempfile.TemporaryDirectory() as outside:
            external = Path(outside) / "outside.md"
            external.write_text("# outside", encoding="utf-8")
            self.assertIsNone(bot._report_artifact(external))

    def test_script_commands_deduplicate_until_completion(self):
        commands = ("force_review", "evening_review", "review_boost", "mq_data")
        started = []

        def defer_thread(target, args=(), **_):
            return SimpleNamespace(start=lambda: started.append((target, args)))

        self.run_script.side_effect = None
        self.run_script.return_value = subprocess.CompletedProcess([], 0, "", "")
        with patch.object(bot.threading, "Thread", side_effect=defer_thread):
            for update_id, command in enumerate(commands, 1):
                with self.subTest(command=command):
                    before = len(started)
                    bot.handle_message(update(f"/{command}", update_id=2 * update_id - 1))
                    bot.handle_message(update(f"/{command}", update_id=2 * update_id))
                    self.assertEqual(len(started) - before, 1)
                    self.assertIn("相同任务", self.messages()[-1])
            self.run_script.assert_not_called()
            for target, args in started:
                target(*args)
            started.clear()

            for update_id, command in enumerate(commands, 2 * len(commands) + 1):
                with self.subTest(command=command, retry=True):
                    before = len(started)
                    bot.handle_message(update(f"/{command}", update_id=update_id))
                    self.assertEqual(len(started) - before, 1)
            for target, args in started:
                target(*args)

    def test_script_command_can_retry_after_start_failure_and_timeout(self):
        with patch.object(bot.threading, "Thread") as thread:
            thread.return_value.start.side_effect = RuntimeError("thread start failed")
            bot.handle_message(update("/review_boost", update_id=1))
            thread.return_value.start.assert_called_once()
        self.run_script.assert_not_called()

        self.run_script.side_effect = [
            subprocess.TimeoutExpired([], 1),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        with patch.object(bot.threading, "Thread", side_effect=inline_thread):
            bot.handle_message(update("/review_boost", update_id=2))
            self.assertIn("解盘能力提升超时", self.messages()[-1])
            bot.handle_message(update("/review_boost", update_id=3))
            self.assertIn("解盘能力提升已生成并发送", self.messages()[-1])
        self.assertEqual(self.run_script.call_count, 2)

    def test_legacy_review_trigger_and_timeout_receipts(self):
        self.run_script.side_effect = [
            subprocess.CompletedProcess([], 0, "", ""),
            subprocess.TimeoutExpired([], 1),
        ]
        with patch.object(bot.threading, "Thread", side_effect=inline_thread):
            bot.handle_message(update("/evening_review"))
            bot.handle_message(update("/review_boost"))
        self.assertIn("晚间解盘已生成并发送", "\n".join(self.messages()))
        self.assertIn("解盘能力提升超时", self.messages()[-1])
        for invocation, script in zip(self.run_script.call_args_list, ("run_evening_review.sh", "run_review_boost.sh")):
            self.assertEqual(invocation.args[0][-1], str(self.base / "ops" / script))
            self.assertGreater(invocation.kwargs["timeout"], 3600)

    def test_force_review_uses_beijing_date_when_utc_is_still_previous_day(self):
        directory = self.base / "reports" / "training_report"
        directory.mkdir(parents=True)
        report = directory / "training_report_2026-12-15.md"
        report.write_text("# report in Beijing time", encoding="utf-8")
        (directory / "training_report_2026-12-14.md").write_text("# previous day", encoding="utf-8")
        self.run_script.side_effect = None
        self.run_script.return_value = subprocess.CompletedProcess([], 0, "", "")
        with (
            patch.object(bot, "datetime", SimpleNamespace(datetime=MidnightClock)),
            patch.object(bot.threading, "Thread", side_effect=inline_thread),
        ):
            bot.handle_message(update("/force_review"))
        self.upload.assert_called_once()
        self.assertEqual(self.upload.call_args.kwargs["file_path"], str(report))
        self.assertEqual(self.run_script.call_args.kwargs["env"]["TZ"], "Asia/Shanghai")

    def test_status_and_poll_timestamps_show_beijing_time_on_utc_host(self):
        self.get.side_effect = [response({"ok": True, "result": [update("/help", update_id=1)]}), KeyboardInterrupt]
        with (
            patch.multiple(
                bot, datetime=SimpleNamespace(datetime=MidnightClock), current_offset=0,
                last_poll_success_time=None, last_update_processed_time=None,
                start_time=datetime.datetime(2026, 12, 14, 23, 59, tzinfo=datetime.timezone(datetime.timedelta(hours=8))),
            ),
            patch.object(bot, "get_snapshot", return_value={}),
        ):
            with self.assertRaises(KeyboardInterrupt):
                bot.poll()
            bot.cmd_status(ADMIN)
        message = self.messages()[-1]
        self.assertIn("运行时长: 0:01:00", message)
        self.assertIn("启动时间: 2026-12-14 23:59:00+08:00", message)
        self.assertIn("last_poll_success: 2026-12-15 00:00:00+08:00", message)
        self.assertIn("last_update_processed: 2026-12-15 00:00:00+08:00", message)

    def test_menu_and_clear_skip_updates_already_in_flight(self):
        bot.register_commands()
        commands = self.post.call_args.kwargs["json_body"]["commands"]
        self.assertEqual({entry["command"] for entry in commands}, set(bot.COMMANDS))
        bot.save_offset(5)
        status = update("/status", update_id=6)
        self.get.side_effect = [
            response({"ok": True, "result": [update("/clear", update_id=5), status]}),
            response({"ok": True, "result": [update("/status", update_id=7)]}),
            KeyboardInterrupt,
        ]
        with patch.multiple(bot, current_offset=0, last_poll_success_time=None, last_update_processed_time=None):
            with self.assertRaises(KeyboardInterrupt):
                bot.poll()
            self.assertEqual(bot.current_offset, 8)
        self.assertEqual(bot.OFFSET_FILE.read_text(), "8")
        self.assertEqual(self.get.call_args_list[-1].kwargs["params"]["offset"], 8)
        self.assertIn("Offset 更新至: 8", self.messages()[-1])

    def test_herd_frozen_loader_rendering_property_and_readonly_access(self):
        path = self.base / "data" / "quant_herd_signal.json"
        path.parent.mkdir()
        with (
            patch.object(bot, "load_herd_signal", wraps=bot.load_herd_signal) as loader,
            patch.object(report_pit, "market_now", return_value=HERD_NOW),
            patch("core.herd_signal_loader.log.warning"),
        ):
            bot.handle_message(update("/herd", chat_id=181))
            loader.assert_not_called()
            self.assertEqual(self.messages(), [])

            bot.handle_message(update("/herd"))
            self.assertIn(str(self.base / "ops/run_quant_herd.sh"), self.messages()[-1])
            for stale, ratio, symbol in product((True, False), (1.25, 1.5, 2.0), range(600000, 600020)):
                with self.subTest(stale=stale, ratio=ratio, symbol=symbol):
                    code = str(symbol)
                    payload = timed_herd_payload()
                    payload.update(_stale=stale, holding=[code])
                    payload["uniqueness"].update(ratio=ratio, top1=code, top2_amount=12.5 / ratio)
                    payload["layer2_candidates"][0]["code"] = code
                    payload["layer2_candidates"][1]["turnover_amount"] = 12.5 / ratio
                    before = json.dumps(payload).encode()
                    path.write_bytes(before)
                    mtime = path.stat().st_mtime_ns
                    bot.handle_message(update("/herd"))
                    text = self.messages()[-1]
                    self.assertIn("Signal: N/A" if stale else "Signal: ENTRY", text)
                    self.assertIn("Stale: YES" if stale else "Stale: NO", text)
                    self.assertIn("Attempts: fixture:ok", text)
                    if stale:
                        self.assertNotIn("Holding:", text)
                        self.assertNotIn("score=", text)
                    else:
                        self.assertIn(f"Holding: {code}", text)
                        self.assertIn(f"Uniqueness: PASS | ratio: {ratio:.2f}", text)
                        self.assertIn(f"示例({code}) score=91 amount=12.5亿 tr=N/A% vr=N/A", text)
                    self.assertEqual((path.read_bytes(), path.stat().st_mtime_ns), (before, mtime))
            loader.assert_called_with(max_staleness_days=1, path=path, cutoff=daemon_pit.PITCutoff(HERD_NOW))
        self.run_script.assert_not_called()

    def test_herd_real_loader_disclosure_requires_top_level_and_row_clocks(self):
        path = self.base / "data" / "quant_herd_signal.json"
        path.parent.mkdir()
        row_roles = ("held_l2", "unheld_l2", "independent_holding")
        top_clocks = ("timed", "legacy", "holiday", "future")
        row_clocks = ("2026-12-15T15:00:00+08:00", None, "2026-12-15T10:00:00+08:00",
                      "2026-12-15T15:09:00+08:00")
        with (
            patch.object(report_pit, "market_now", return_value=HERD_NOW),
            patch("core.herd_signal_loader.log.warning"),
        ):
            for signal, role, top_clock, row_clock in product(("ENTRY", "HOLD", "WAIT"), row_roles, top_clocks, row_clocks):
                with self.subTest(signal=signal, role=role, top=top_clock, row=row_clock):
                    payload = timed_herd_payload()
                    payload["signal"] = signal
                    first, second = payload["layer2_candidates"]
                    subject = first if role == "held_l2" else second
                    if role == "independent_holding":
                        subject = {**first, "code": "600002", "name": "独立持仓"}
                        payload["holding"] = [subject["code"]]
                        payload["holding_quotes"] = [subject]
                    if row_clock is None:
                        del subject["quote_time"]
                    else:
                        subject["quote_time"] = row_clock
                    if top_clock == "legacy":
                        del payload["quote_time"], payload["snapshot_time"]
                    elif top_clock == "holiday":
                        for key in ("date", "trading_day", "quote_time", "snapshot_time", "generated_at"):
                            payload[key] = payload[key].replace("12-15", "12-13")
                        for row in (first, second, subject):
                            if "quote_time" in row:
                                row["quote_time"] = row["quote_time"].replace("12-15", "12-13")
                    elif top_clock == "future":
                        payload["generated_at"] = "2026-12-15T15:10:00.000000001+08:00"

                    path.write_text(json.dumps(payload))
                    self.post.reset_mock()
                    bot.handle_message(update("/herd"))
                    text, = self.messages()
                    if top_clock != "timed":
                        self.assertIn("Signal: N/A", text)
                        self.assertIn("Stale: YES", text)
                        reason = " missing_snapshot_quote_time" if top_clock == "legacy" else ""
                        self.assertIn(f"Stale reason:{reason}", text)
                        for value in ("600000", "000001", "600002", "Holding:", "L2 candidates:", "Generated:",
                                      "Excluded candidates:", "Top1:", "Top2:", "score=", "amount=", "ratio:"):
                            self.assertNotIn(value, text)
                        continue

                    code = subject["code"]
                    if row_clock == row_clocks[0]:
                        self.assertIn(f"Signal: {signal}", text)
                        self.assertIn(f"Holding: {payload['holding'][0]}", text)
                        self.assertIn("L2 candidates: 2", text)
                        self.assertIn("Top1:", text)
                        self.assertIn("Top2:", text)
                        self.assertNotIn("Excluded candidates:", text)
                    else:
                        self.assertIn(f"Excluded candidates: {code}: ", text)
                        self.assertNotIn(f"({code})", text)
                        self.assertNotIn(f"Holding: {code}", text)
                        self.assertNotIn("Top1:", text)
                        self.assertNotIn("Top2:", text)
                        self.assertNotIn("ratio: 1.25", text)
                        if role == "unheld_l2":
                            self.assertIn(f"Signal: {signal}", text)
                            self.assertIn("Holding: 600000", text)
                            self.assertIn("L2 candidates: 1", text)
                        else:
                            self.assertIn("Signal: N/A", text)
                            self.assertIn("Stale: YES", text)
                            self.assertNotIn("L2 candidates:", text)
                    if role == "independent_holding":
                        self.assertNotIn(f"({code})", text)
        self.run_script.assert_not_called()

    def test_herd_discloses_missing_metrics_and_loader_exclusions(self):
        omitted = object()
        excluded = {"000003": "stale_quote_time", "000004": "missing_quote_time"}
        columns = ("turnover_amount", "turnover_rate", "volume_ratio", "top1_amount", "top2_amount")
        states = (omitted, None, 0, 12.5)
        signal = {
            "date": "2026-12-15", "generated_at": "2026-12-15T15:05:00+08:00", "signal": "HOLD",
            "_source": "fixture", "stale": False, "_source_attempts": [], "holding": ["600000"],
        }
        with patch.object(bot, "load_herd_signal", return_value=signal):
            for values in product(states, repeat=len(columns)):
                with self.subTest(values=values):
                    metrics = {key: value for key, value in zip(columns, values) if value is not omitted}
                    signal["meta"] = {"exists": True, "excluded_candidates": excluded}
                    signal["uniqueness"] = {"top1": "600000", "top2": "600001",
                                            **{key: value for key, value in metrics.items() if key.startswith("top")}}
                    signal["layer2_candidates"] = [{"code": "600000", "name": "有效样本", "score": 88, **metrics}]
                    self.post.reset_mock()
                    bot.handle_message(update("/herd"))
                    text, = self.messages()
                    amount, rate, volume, top1, top2 = ("N/A" if value is omitted or value is None else f"{value:.1f}"
                                                         for value in values)
                    self.assertIn(f"有效样本(600000) score=88 amount={amount}亿 tr={rate}% vr={volume}", text)
                    self.assertIn(f"Top1: (600000) {top1}亿", text)
                    self.assertIn(f"Top2: (600001) {top2}亿", text)
                    self.assertIn("Excluded candidates: 000003: stale_quote_time | 000004: missing_quote_time", text)
                    self.assertIn("Holding: 600000\n", text)
                    self.assertIn("L2 candidates: 1\n", text)

    def test_mq_data_delegates_only_the_frozen_report_and_does_not_touch_state(self):
        inputs = {
            "MQ_PORTFOLIO_STATE": ("mq_portfolio_state.json", {"broker_snapshot": {"600519": 0.13}}),
            "MQ_EXECUTION_REPORT": ("mq_execution_report.json", {"trades": [{"code": "600519", "side": "BUY"}]}),
            "MQ_NAV_HISTORY": ("mq_nav_history.json", [{"date": "2026-12-15", "nav": 1.02}]),
        }
        data = self.base / "data"
        data.mkdir()
        paths = {key: data / filename for key, (filename, _) in inputs.items()}
        for key, (_, value) in inputs.items():
            paths[key].write_text(json.dumps(value), encoding="utf-8")
        before = {path: (path.read_bytes(), path.stat().st_mtime_ns) for path in paths.values()}

        def run_frozen_report(argv, **_):
            with patch.object(sys, "argv", ["mq_data_report.py", *argv[3:]]):
                return subprocess.CompletedProcess(argv, mq_data_report.main(), "", "")

        self.run_script.side_effect = run_frozen_report
        with (
            patch.object(bot.threading, "Thread", side_effect=inline_thread),
            patch.multiple(mq_data_report, REPORT_DIR=self.base / "reports", **paths),
            patch.object(mq_data_report, "load_runtime_config", return_value=CONFIG),
            patch.object(mq_data_report, "_send_document") as publish,
        ):
            bot.handle_message(update("/mq_data", chat_id=181))
            self.run_script.assert_not_called()
            bot.handle_message(update("/mq_data"))
        publish.assert_called_once()
        report = publish.call_args.args[2].read_text()
        for fragment in ("broker_positions_count: 1", "600519: 0.13", "trades_count: 1", "latest_nav: 1.02"):
            self.assertIn(fragment, report)

        invocation = self.run_script.call_args
        self.assertEqual(invocation.args[0], [
            "/usr/bin/env", "bash", str(self.base / "ops/run_mq_data_push.sh"), "--chat-id", str(ADMIN), "--source", "manual-tg",
        ])
        self.assertEqual(invocation.kwargs["cwd"], self.base)
        self.assertIn("MQ 模拟盘数据文档已生成并发送", self.messages()[-1])
        self.assertEqual({path: (path.read_bytes(), path.stat().st_mtime_ns) for path in paths.values()}, before)
        self.upload.assert_not_called()

    def test_fresh_import_has_no_writes_or_network_and_resolves_override(self):
        code = """
import os
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, sys.argv[1])
violations = []
def guard(event, args):
    if event.startswith("socket.") or (
        event == "open" and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC)
    ):
        violations.append(event)
        raise AssertionError(event)
sys.addaudithook(guard)
import tg_bot
import emergency_watcher
assert tg_bot.BASE_DIR == emergency_watcher.BASE_DIR == Path(os.environ["STOCK_BASE_DIR"]).resolve()
assert tg_bot.start_time.utcoffset() == timedelta(hours=8)
assert not {"data_fetcher", "stock_analyzer", "akshare", "openai", "requests"} & sys.modules.keys()
assert not violations, violations
"""
        result = RUN_PYTHON(
            [sys.executable, "-B", "-c", code, str(ROOT)],
            cwd=self.base, env={**os.environ, "STOCK_BASE_DIR": str(self.base)}, capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(list(self.base.iterdir()), [])


class WatcherTests(OfflineTestCase):
    def test_heartbeat_age_and_startup_grace_property(self):
        rng = random.Random(55)
        for _ in range(300):
            age_delta = rng.choice([-1, 0, 1]) * rng.uniform(0.01, 90)
            grace_delta = rng.choice([-1, 0, 1]) * rng.uniform(0.01, 90)
            cooldown_delta = rng.choice([-1, 0, 1]) * rng.uniform(0.01, 90)
            expected = min(age_delta, grace_delta, cooldown_delta) > 0
            self.assertEqual(watcher.should_restart(
                watcher.HEARTBEAT_STALE_SEC + age_delta,
                watcher.STARTUP_GRACE_SEC + grace_delta,
                watcher.RESTART_COOLDOWN_SEC + cooldown_delta,
            ), expected)
        self.assertFalse(watcher.should_restart(math.inf, watcher.STARTUP_GRACE_SEC, math.inf))
        self.assertTrue(watcher.should_restart(math.inf, watcher.STARTUP_GRACE_SEC + 1, math.inf))

    def test_missing_or_future_heartbeat(self):
        path = self.base / ".heartbeat"
        with patch.object(watcher, "HEARTBEAT_FILE", path), patch.object(watcher.time, "time", return_value=200):
            self.assertEqual(watcher.heartbeat_age_sec(), math.inf)
            path.touch()
            os.utime(path, (201, 201))
            self.assertEqual(watcher.heartbeat_age_sec(), 0)
            os.utime(path, (70, 70))
            self.assertEqual(watcher.heartbeat_age_sec(), 130)

    def test_matches_only_this_worktrees_absolute_python_script(self):
        script = self.base / "clone with spaces" / "tg_bot.py"
        lines = [
            f"202 python3 /opt/venv/bin/python3 {script}",
            f"203 Python /path with spaces/venv/bin/python3.12 {script}",
            f"204 python3 python3 /another/clone/tg_bot.py",
            f"205 python3 python3 /another/wrapper.py {script}",
            f"206 bash bash {script}",
            "207 python3 python3 tg_bot.py",
            f"1 python3 python3 {script}",
        ]
        self.run_script.side_effect = None
        self.run_script.return_value = subprocess.CompletedProcess([], 0, "\n".join(lines), "")
        with patch.object(watcher, "BOT_SCRIPT", script):
            self.assertEqual(watcher.list_bot_pids(), {202, 203})
        self.assertEqual(self.run_script.call_args.kwargs["timeout"], 5)

    def test_rechecks_heartbeat_and_rate_limits_failed_recovery_after_pid_change(self):
        ticks = iter([
            (0, {101}, math.inf), (120, {101}, math.inf), (121, {202}, math.inf),
            (242, {202}, math.inf), (243, {202}, math.inf), (542, {202}, math.inf),
            (543, {202}, math.inf), (844, {202}, 1),
        ])
        tick = next(ticks)

        def advance(_):
            nonlocal tick
            try:
                tick = next(ticks)
            except StopIteration:
                raise KeyboardInterrupt from None

        with (
            patch.object(watcher, "load_runtime_config", return_value=CONFIG),
            patch.object(watcher, "list_bot_pids", side_effect=lambda: tick[1]),
            patch.object(watcher, "heartbeat_age_sec", side_effect=lambda: tick[2]),
            patch.object(watcher.time, "monotonic", side_effect=lambda: tick[0]),
            patch.object(watcher.time, "sleep", side_effect=advance) as sleep,
            patch.object(watcher, "_recover", side_effect=[OSError("unavailable"), None]) as recover,
        ):
            with self.assertRaises(KeyboardInterrupt):
                watcher.watch()
        self.assertEqual(recover.call_args_list, [call({202}, math.inf, CONFIG)] * 2)
        self.assertEqual(sleep.call_args_list[3], call(2 * watcher.CHECK_INTERVAL_SEC))

    def test_process_failures_are_isolated_and_single_alert_is_mocked(self):
        marker = self.base / ".force_restart"
        with (
            patch.object(watcher, "FORCE_RESTART_FILE", marker),
            patch.object(watcher.os, "kill", side_effect=[ProcessLookupError, PermissionError, None]) as kill,
            patch.object(http_client, "post_form_with_retry", return_value=response()) as post,
        ):
            watcher._recover({201, 202, 203}, math.inf, CONFIG)
        self.assertEqual(kill.call_args_list, [call(pid, signal.SIGKILL) for pid in (201, 202, 203)])
        self.assertIn("|source=watcher|reason=heartbeat_stale", marker.read_text())
        post.assert_called_once()
        self.assertIn("文件缺失", post.call_args.kwargs["data"]["text"])
        self.assertIn("失败 1 个", post.call_args.kwargs["data"]["text"])

    def test_exit_restores_signal_handler(self):
        with (
            patch.object(watcher.signal, "signal", return_value=signal.SIG_DFL) as install,
            patch.object(watcher, "watch", side_effect=KeyboardInterrupt),
        ):
            watcher.main()
        self.assertEqual(install.call_count, 2)
        self.assertEqual(install.call_args, call(signal.SIGTERM, signal.SIG_DFL))


if __name__ == "__main__":
    unittest.main()
