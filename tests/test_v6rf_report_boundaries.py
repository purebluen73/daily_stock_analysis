import datetime as dt
import hashlib
import io
import json
import sys
import tempfile
import unittest
from collections import deque
from contextlib import chdir, redirect_stdout
from html import unescape
from itertools import product
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pandas as pd
from markdown_it import MarkdownIt

import concept_db
import data_fetcher
import main_fusion as fusion
import single_stock_analysis
import task_runner
import tg_bot as bot
from core import http_client, report_context_store, report_pit
from core.report_delivery import validated_card_count
from core.trading_calendar import MARKET_TZ


DAY = dt.date(2026, 12, 16)
NOW = dt.datetime.combine(DAY, dt.time(10), MARKET_TZ)
A, B, C = "600000", "600001", "000001"


class MarketClock(dt.datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW.astimezone(tz)


class ReportBoundariesTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(chdir(self.root))
        self.watchlist = self.root / "target_stocks.json"
        self.evening = self.root / "evening_review_stocks.json"
        self.reply = Mock()
        self.brain = Mock()
        self.good = dict.fromkeys(fusion.REPORT_TEXT_FIELDS, "样本证据")
        self.good.update(final_decision="WAIT", trade_style="观望",
                         scenarios=dict.fromkeys(fusion.SCENARIO_FIELDS, "样本条件"))
        self.brain.analyze.return_value = self.good
        self.store = Mock(return_value=dict(path="fixture", status="valid", upgraded_latest=True,
                                           is_duplicate=False, valid_stock_count=1))
        self.ack = SimpleNamespace(ok=True, attempts=1)
        self.document = Mock(side_effect=self.capture_document)
        self._real_transport = http_client.post_file_with_retry
        self.events = []
        self.clock = self.enterContext(patch.object(report_pit, "market_now", return_value=NOW))
        self.concept_file = self.root / "concepts.json"
        self.enterContext(patch.object(concept_db, "CONCEPT_DB_FILE", self.concept_file))
        prices = pd.DataFrame({"date": ["2026-12-14", "2026-12-15"], "close": [10, 12]})
        self.enterContext(patch.multiple(
            fusion, CFG={"TG_BOT_TOKEN": "test", "TG_CHAT_ID": "1"}, BASE_DIR=self.root,
            EVENING_STOCK_SOURCE_PATH=self.evening, _beijing_today=Mock(return_value=DAY),
            get_500day_csv=Mock(return_value=(prices, "样本CSV", "样本股")),
            get_stock_news=Mock(return_value=""), collect_technical_signals=Mock(return_value={}),
            get_market_summary=Mock(return_value="市场摘要"), FusionStrategy=Mock(return_value=self.brain),
            write_report_context=self.store,
            post_form_with_retry=Mock(return_value=self.ack), post_file_with_retry=self.document,
            update_heartbeat=Mock(), inc=Mock(), observe_ms=Mock(), mark_success=Mock(),
        ))
        self.enterContext(patch.object(http_client, "post_file_with_retry", self.document))
        self.enterContext(patch.multiple(
            bot, BASE_DIR=self.root, pending_jobs=deque(), active_job=None,
            datetime=SimpleNamespace(datetime=MarketClock), _worker_alive=Mock(return_value=True),
            runtime_config=Mock(return_value={"TG_CHAT_ID": "1"}), send_message=self.reply,
            _stock_name=Mock(return_value="样本股"), inc=Mock(), observe_ms=Mock(), mark_success=Mock(),
        ))
        self.enterContext(redirect_stdout(io.StringIO()))

    def capture_document(self, _url, *, file_path, file_bytes=None, **_kwargs):
        content = Path(file_path).read_bytes() if file_bytes is None else file_bytes
        self.events.append(("send", content.decode("utf-8")))
        return self.ack

    @staticmethod
    def write(path, value):
        path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")

    def source(self, day, generated, published=None):
        return {
            "codes": [A], "source_date": day.isoformat(), "generated_at": generated,
            "evening_review_generated_at": published, "source_article": "样本晚评正文",
            "source_concepts": ["样本概念"], "market_sentiment": "样本方针",
            "stock_concepts": {A: ["样本标签"]},
        }

    def test_clock_spellings_and_boundaries_apply_to_all_watchlist_retries(self):
        encodings = (
            lambda stamp: stamp.isoformat(),
            lambda stamp: stamp.isoformat(sep=" "),
            lambda stamp: stamp.astimezone(dt.timezone.utc).isoformat().replace("+00:00", "Z"),
            lambda stamp: stamp.astimezone(dt.timezone(dt.timedelta(hours=-5))).isoformat(),
            lambda stamp: stamp.replace(tzinfo=None).isoformat(sep=" "),
        )
        for target in (self.watchlist, self.evening):
            other = self.evening if target == self.watchlist else self.watchlist
            for encode in encodings:
                for offset in (-1, 0, 1):
                    with self.subTest(target=target.name, encoding=encode(NOW), offset=offset):
                        self.write(other, {"codes": [A]})
                        generated = NOW + dt.timedelta(microseconds=offset)
                        self.write(target, self.source(DAY, encode(generated), encode(generated)))
                        self.brain.analyze.reset_mock()
                        self.brain.analyze.side_effect = [dict(final_decision="ERROR")] * 2 + [self.good]
                        fusion.run_watchlist()
                        self.assertEqual(self.brain.analyze.call_count, 3)
                        for invocation in self.brain.analyze.call_args_list:
                            expected = (["样本概念"], "样本方针", "样本晚评正文") if offset <= 0 else ([], "无", "")
                            self.assertEqual((*invocation.args[-2:], invocation.kwargs["evening_article"]), expected)

    def test_historical_report_rejects_a_source_from_later_than_its_label(self):
        previous = DAY - dt.timedelta(days=1)
        self.write(self.evening, self.source(DAY, "2026-12-16T09:00:00+08:00"))
        with self.assertRaisesRegex(ValueError, "晚间解盘股票源"):
            fusion.run(str(self.evening), regenerate_source=False, report_date=previous.isoformat())
        self.brain.analyze.assert_not_called()
        self.document.assert_not_called()

    def test_source_gate_applies_both_clocks_and_preserves_legacy_second_precision(self):
        base = "2026-12-16T09:59:59.500000+08:00"
        edge = NOW.isoformat()
        future = (NOW + dt.timedelta(microseconds=1)).isoformat()
        invalid = (None, "", "2026-12-16", "09:59:59", "2026-02-30T10:00:00Z",
                   "2026-12-16T10:00:00.000000001+08:00", True)
        rows = [
            (edge, None, True), (edge, base, True), (edge, edge, True), (edge, future, False),
            (base, edge, False), (future, base, False),
            (edge, "2026-12-15T15:59:59.999999Z", False),
            ("2026-12-16 09:59:59", base, True),
            ("2026-12-16T09:59:59+08:00", base, False),
            ("2026-12-16 10:00:00", future, False),
            *((generated, base, False) for generated in invalid),
            *((edge, published, False) for published in invalid if published is not None),
        ]
        for day_format in ("2026-12-16", "20261216"):
            for generated, published, visible in rows:
                with self.subTest(date=day_format, generated=generated, published=published):
                    source = self.source(DAY, generated, published)
                    source["source_date"] = day_format
                    self.assertEqual(report_pit.evening_source_visible_at(source, NOW), visible)

    def test_historical_watchlist_uses_its_own_day_and_keeps_prior_evening(self):
        self.write(self.watchlist, {"codes": [A]})
        previous = DAY - dt.timedelta(days=1)
        day_boundary = dt.datetime.combine(DAY, dt.time.min, MARKET_TZ)
        cases = (
            (previous, day_boundary - dt.timedelta(microseconds=1), True),
            (previous, day_boundary, False),
            (DAY, day_boundary, False),
        )
        for source_day, generated, visible in cases:
            with self.subTest(source_day=source_day, generated=generated):
                self.write(self.evening, self.source(source_day, generated.isoformat()))
                argv = ["main_fusion.py", "--mode", "watchlist", "--report-date", previous.isoformat()]
                with patch.object(sys, "argv", argv):
                    self.assertEqual(fusion.main(), "12月15日自选股报告.md")
                article = self.brain.analyze.call_args.kwargs["evening_article"]
                self.assertEqual(article, "样本晚评正文" if visible else "")

    def test_batch_and_single_stock_share_one_data_cutoff(self):
        previous = DAY - dt.timedelta(days=1)
        self.write(self.watchlist, {"codes": [A]})
        self.write(self.evening, self.source(previous, f"{previous}T23:30:00+08:00"))
        data_receivers = (fusion.get_500day_csv, fusion.get_stock_news, fusion.collect_technical_signals,
                          fusion.get_market_summary)
        for mode in ("historical", "watchlist", "single"):
            with self.subTest(mode=mode):
                self.clock.reset_mock()
                for receiver in data_receivers:
                    receiver.reset_mock()
                self.brain.analyze.side_effect = None if mode == "single" else [dict(final_decision="ERROR"), self.good]
                if mode == "single":
                    self.assertEqual(single_stock_analysis.main([A]), 0)
                elif mode == "watchlist":
                    fusion.run_watchlist()
                else:
                    fusion.run(str(self.evening), regenerate_source=False)
                self.clock.assert_called_once_with()
                expected = dt.datetime.combine(previous, dt.time(21), MARKET_TZ) if mode == "historical" else NOW
                actual = [call.kwargs["cutoff"] for receiver in data_receivers for call in receiver.call_args_list]
                self.assertEqual(len(actual), 4 if mode == "single" else 7)
                self.assertTrue(all(item is actual[0] for item in actual))
                self.assertEqual(actual[0], expected)

    def test_later_jobs_do_not_change_historical_cards_or_scores(self):
        historical_day = DAY - dt.timedelta(days=1)
        prior = self.source(historical_day, f"{historical_day}T23:30:00+08:00")
        prior["source_concepts"] = ["光模块"]
        prior["stock_concepts"] = {}
        following = self.source(DAY, NOW.isoformat())
        following["source_concepts"] = ["光模块"]
        following["stock_concepts"] = {A: ["光模块"]}
        self.write(self.watchlist, [A])
        self.write(self.evening, prior)
        original = self.evening.read_bytes()
        self.write(self.concept_file, {A: ["光模块", "无时钟旧概念"]})
        self.brain.analyze.return_value = {**self.good, "final_decision": "HOLD"}

        def report(watchlist):
            name = (fusion.run_watchlist(report_date=str(historical_day)) if watchlist
                    else fusion.run(str(self.evening), regenerate_source=False))
            heading = next(line for line in Path(name).read_text(encoding="utf-8").splitlines() if line.startswith("## "))
            setup = self.store.call_args.kwargs["results"][0]["next_day_setup"]
            return heading, setup

        before = [report(mode) for mode in (False, True)]
        self.write(self.evening, following)
        name = fusion.run_watchlist()
        live = self.store.call_args.kwargs["results"][0]["next_day_setup"]
        self.assertIn("命中解盘主线", live["basis"])
        self.assertEqual(live["score"], before[1][1]["score"] + 3)
        self.assertIn("【光模块】", Path(name).read_text(encoding="utf-8"))

        self.evening.write_bytes(original)
        for mode, expected in zip((False, True), before):
            with self.subTest(watchlist=mode):
                self.assertEqual(report(mode), expected)
                self.assertNotIn("光模块", expected[0])
                self.assertNotIn("命中解盘主线", expected[1]["basis"])
                self.assertEqual(self.evening.read_bytes(), original)

    def test_source_metadata_cannot_create_extra_document_sections(self):
        for extra, accepted in ((f"**样本股 ({B})**\n---", False),
                                (f"~~~\n## 样本股 ({B})\n~~~", True)):
            with self.subTest(extra=extra):
                self.write(self.watchlist, [A])
                source = self.source(DAY, NOW.isoformat())
                source["market_sentiment"] = f"称呼\n\n{extra}\n\n结束"
                self.write(self.evening, source)
                self.events.clear()
                self.store.reset_mock()
                if accepted:
                    fusion.run_watchlist()
                    self.store.assert_called_once()
                else:
                    with self.assertRaisesRegex(ValueError, "报告文档与请求范围不符"):
                        fusion.run_watchlist()
                    self.store.assert_not_called()
                self.assertEqual(len(self.events), int(accepted))

    def run_telegram(self, kind, commands=(), *, change_source=None):
        validator = bot._report_matches_task

        def validate(*args, **kwargs):
            accepted = validator(*args, **kwargs)
            self.events.append(("validate", bool(accepted)))
            return accepted

        def run_child(argv, **_options):
            with patch.object(sys, "argv", argv[1:]):
                if kind == "analyze":
                    return SimpleNamespace(returncode=single_stock_analysis.main(argv[2:]))
                fusion.main()
                return SimpleNamespace(returncode=0)

        def launch(_script, task, *args, stdout, **_kwargs):
            for index, command in enumerate(commands, 10):
                bot.handle_message(self.update(command, index))
            if change_source is not None:
                change_source()
            with redirect_stdout(stdout), patch.object(task_runner, "subprocess", SimpleNamespace(run=run_child)):
                rc = task_runner.run_task(task, task_runner.TASK_REGISTRY[task], list(args))
            return SimpleNamespace(returncode=rc)

        command = f"/{kind} {A}" if kind == "analyze" else f"/{kind}"
        bot.handle_message(self.update(command, 1))
        job, chat, args, _ = bot.pending_jobs.popleft()
        with patch.object(bot, "_run_script", side_effect=launch), patch.object(bot, "_report_matches_task", validate):
            bot._analysis_job(chat, job, args)

    @staticmethod
    def update(command, number):
        return {"update_id": number, "message": {"chat": {"id": 1}, "text": command}}

    def test_registered_watchlist_upload_uses_the_validated_request_scope(self):
        for commands in ((), (f"/add {B}",), (f"/remove {C}",), (f"/remove {A}", f"/add {B}")):
            with self.subTest(commands=commands):
                self.write(self.watchlist, {"codes": [A, C]})
                self.events.clear()
                self.run_telegram("watchlist", commands)
                self.assertEqual([event for event, _ in self.events], ["validate", "send"])
                self.assertTrue(self.events[0][1])
                self.assertIn(f"样本股 ({A})", self.events[1][1])
                self.assertIn(f"样本股 ({C})", self.events[1][1])
                self.assertNotIn(f"样本股 ({B})", self.events[1][1])

    def test_other_registered_modes_keep_the_frozen_day_and_document_scope(self):
        previous = DAY - dt.timedelta(days=1)
        for kind in ("run", "analyze"):
            with self.subTest(kind=kind):
                self.write(self.evening, self.source(previous, f"{previous}T23:30:00+08:00"))
                self.events.clear()
                self.clock.reset_mock()
                self.clock.side_effect = [NOW, NOW + dt.timedelta(days=1)]

                def replace_source():
                    self.write(self.evening, {"codes": [B], "source_date": DAY.isoformat(),
                                               "generated_at": f"{DAY}T23:30:00+08:00"})

                self.run_telegram(kind, change_source=replace_source)
                self.assertEqual(self.clock.call_count, 2)
                self.assertEqual([event for event, _ in self.events], ["validate", "send"])
                self.assertIn(f"样本股 ({A})", self.events[1][1])
                self.assertNotIn(f"样本股 ({B})", self.events[1][1])
                self.assertIn(str(previous if kind == "run" else DAY), self.events[1][1])

    def assert_report_name(self, mode, expected):
        source = self.source(DAY, NOW.isoformat())
        source["codes"] = [A, C]
        self.write(self.evening, source)
        self.write(self.watchlist, {"codes": source["codes"]})
        self.good["final_decision"] = "HOLD"
        self.brain.analyze.reset_mock()
        self.store.reset_mock()
        self.store.side_effect = report_context_store.write_report_context
        self.events.clear()
        single = mode.endswith("analyze")
        evening = mode.endswith("run")
        codes = (A,) if single else (A, C)
        filename = f"{A}.md" if single else f"{DAY.month}月{DAY.day}日{'分析' if evening else '自选股报告'}.md"
        path = self.root / filename
        context_path = self.root / "data" / "report_strategy_context.json"
        path.unlink(missing_ok=True)
        context_path.unlink(missing_ok=True)
        with patch.object(report_context_store, "REPORT_CONTEXT_PATH", context_path):
            if mode.startswith("tg-"):
                self.run_telegram(mode.removeprefix("tg-"))
                self.assertEqual([event for event, _ in self.events], ["validate", "send"])
                self.assertEqual(self.events[-1][1], path.read_text(encoding="utf-8"))
            elif single:
                with redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(single_stock_analysis.main([A]), 0)
                self.assertIn(f"TASK_RESULT_NAME={expected}\n", output.getvalue())
            elif evening:
                self.assertEqual(fusion.run(str(self.evening), regenerate_source=False), filename)
                with patch.object(task_runner, "BASE_DIR", self.root):
                    ok, detail = task_runner.check_evening_stock_report([])
                self.assertTrue(ok, detail)
            else:
                self.assertEqual(fusion.run_watchlist(), filename)

        content = path.read_bytes()
        self.assertEqual(validated_card_count(content, DAY, codes, single=single), len(codes))
        rendered = unescape(MarkdownIt("commonmark").enable("table").render(content.decode()))
        headings = [line for line in rendered.splitlines() if line.startswith(("<h1>", "<h2>"))]
        self.assertEqual(sum(f" {expected} ({A})" in line for line in headings), 2 if single else 1)
        self.assertCountEqual([call.args[0] for call in self.brain.analyze.call_args_list], codes)
        if single:
            self.store.assert_not_called()
        else:
            self.assertIn(f"{expected}({A})", rendered)
            report_type = "evening_stock" if evening else "watchlist"
            saved = json.loads(context_path.read_text(encoding="utf-8"))["latest"][report_type]
            self.assertEqual(saved["status"], "valid")
            archive = saved["stocks"]
            self.assertEqual(set(archive), set(codes))
            self.assertEqual(archive[A]["name"], expected)
            self.assertEqual(archive[A]["next_day_setup"]["name"], expected)
            self.assertEqual(archive[A]["next_day_setup"]["score"], archive[C]["next_day_setup"]["score"])

    def test_name_sources_are_optional_across_report_routes(self):
        modes = ("run", "watchlist", "analyze", "tg-run", "tg-watchlist", "tg-analyze")
        unavailable = ("", None, "N/A", A, TimeoutError("离线样本"))
        primary = ("样本主源", *unavailable)
        secondary = ("样本备用", *unavailable)
        prices, csv_text, _ = fusion.get_500day_csv.return_value
        fusion.get_500day_csv.side_effect = lambda code, *, cutoff: (prices, csv_text, data_fetcher.get_stock_name(code))
        self.addCleanup(data_fetcher._get_stock_name_cache.cache_clear)

        def provider(code, value):
            if code != A:
                return "对照股"
            if isinstance(value, Exception):
                raise value
            return value

        for mode, first, second in product(modes, primary, secondary):
            with (self.subTest(mode=mode, sina=first, eastmoney=second),
                  patch.object(data_fetcher, "_get_stock_name_from_sina", side_effect=lambda code: provider(code, first)),
                  patch.object(data_fetcher, "_get_stock_name_from_individual_info", side_effect=lambda code: provider(code, second))):
                data_fetcher._get_stock_name_cache.cache_clear()
                expected = first if first == primary[0] else second if second == secondary[0] else "简称不可用"
                self.assert_report_name(mode, expected)

    def test_report_names_are_text_not_additional_stock_identities(self):
        names = (
            (A, "简称不可用"), ("（６０００００）", "简称不可用"),
            ("标的600000", "标的600000"), ("样本（６０００００） (600000)", "样本"),
            ("样本 (600001)", "简称不可用"), ("样本\u202e", "简称不可用"),
            ("NaN", "简称不可用"), (None, "简称不可用"),
            ("*ST样本[备注]|<b>", "*ST样本[备注]|<b>"),
        )
        prices, csv_text, _ = fusion.get_500day_csv.return_value
        for mode, (raw, expected) in product(("run", "watchlist", "analyze"), names):
            with self.subTest(mode=mode, name=raw):
                fusion.get_500day_csv.side_effect = lambda code, *, cutoff: (prices, csv_text, raw if code == A else "对照股")
                self.assert_report_name(mode, expected)
                self.assertIs(next(call.args[1] for call in self.brain.analyze.call_args_list if call.args[0] == A), raw)

    def test_markdown_variants_are_checked_before_any_upload(self):
        self.write(self.watchlist, [A])
        path = self.root / "report.md"
        title = f"📅 A股晚间解盘股票分析日报 （{DAY}）"
        summary = "⏱ 耗时： 1.0 s ｜ 分析：1只 ｜ 成功：1只"
        authorized = f"⚪ 样本股 （{A}）"
        wrong = f"⚪ 样本股 ({B})"
        cases = (
            (f"  ##\t{authorized} ##", "", True),
            (f"{authorized}\n---", "", True),
            (f"## {authorized}", f"\n```\n## {wrong}\n```", True),
            (f" ##\t{wrong} #", "", False),
            (f"## {authorized}", f"\n  ##\t{wrong}", False),
            (f"## {authorized}", f"\n### {wrong}", False),
            (f"## {authorized}", f"\n> - ## {wrong}", False),
            (f"## {authorized}", f"\n{wrong}\n---", False),
            (f"## {authorized}", f"\n> {wrong}\n> ---", False),
            (f"## {authorized}", f"\n<h2>{wrong}</h2>", False),
            (f"## {authorized}", f"\n## {authorized}", False),
            (f"## {authorized}", "\n```\n", False),
        )
        for heading, appended, accepted in cases:
            for newline in ("\n", "\r\n"):
                with self.subTest(heading=heading, appended=appended, newline=newline):
                    body = f"\ufeff\n # {title} #\n\n{summary}\n\n{heading}{appended}".replace("\n", newline).encode()
                    path.write_bytes(body)
                    self.events.clear()

                    def launch(_script, _task, *_args, stdout, **_kwargs):
                        stdout.write(f"TASK_RESULT_REPORT={path}\nTASK_RESULT_REPORT_SHA256={hashlib.sha256(body).hexdigest()}\n")
                        return SimpleNamespace(returncode=0)

                    with patch.object(bot, "_run_script", side_effect=launch):
                        bot._analysis_job(1, "watchlist", ())
                    self.assertEqual(len(self.events), int(accepted))

    def test_document_replacement_during_delivery_cannot_change_validated_bytes(self):
        self.write(self.watchlist, {"codes": [A]})
        payloads = []
        next_body = f"## ⚪ 样本股 ({B})\n".encode()

        def transport(_method, _url, *, files, **_kwargs):
            name, body = files["document"]
            payloads.append(body)
            (self.root / name).write_bytes(next_body)
            return SimpleNamespace(status_code=503 if len(payloads) == 1 else 200, headers={},
                                   json=lambda: {"ok": len(payloads) == 2}, text="")

        with (
            patch.object(http_client, "post_file_with_retry", wraps=self._real_transport),
            patch.object(http_client.requests, "request", side_effect=transport),
            patch.object(http_client.time, "sleep"),
        ):
            self.run_telegram("watchlist")
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[0], payloads[1])
        self.assertIn(A.encode(), payloads[0])
        self.assertNotIn(B.encode(), payloads[0])

    def test_report_replacement_before_validation_and_partial_coverage_do_not_send(self):
        self.write(self.watchlist, {"codes": [A, B]})
        path = self.root / "report.md"
        report = (f"# 📅 A股晚间解盘股票分析日报 ({DAY})\n"
                  f"⏱️ 耗时: 1.0s | 分析: 2只 | 成功: 1只 | 质量审核失败: 1只\n"
                  f"\n## ⚪ 样本股 ({A})\n").encode()
        for replace in (False, True):
            with self.subTest(replace=replace):
                path.write_bytes(report + (b"altered\n" if replace else b""))

                def launch(_script, _task, *_args, stdout, **_kwargs):
                    stdout.write(f"TASK_RESULT_REPORT={path}\nTASK_RESULT_REPORT_SHA256={hashlib.sha256(report).hexdigest()}\n")
                    return SimpleNamespace(returncode=0)

                with patch.object(bot, "_run_script", side_effect=launch):
                    bot._analysis_job(1, "watchlist", ())
                self.assertFalse(self.events)
                self.assertIn("失败" if replace else "1 只通过质量审核", self.reply.call_args.args[0])
