import datetime as dt
import itertools
import json
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import pandas as pd

import concept_db
from core import report_context_store, report_pit
from core.report_delivery import read_report_request, validated_card_count
from core.report_scope import read_report_json, report_codes
from core.trading_calendar import MARKET_TZ

A, B = "600000", "600001"
DAY = dt.date(2026, 12, 16)
NOW = dt.datetime.combine(DAY, dt.time(10), MARKET_TZ)
STEPS = (-1_000_000_000, -1_000, -1, 0, 1, 1_000, 1_000_000_000)
TITLE = f"# 📅 A股晚间解盘股票分析日报 ({DAY})"
SUMMARY = "⏱ 耗时: 1s | 分析: 1只 | 成功: 1只"
CARD = f"## ⚪ 样本股 ({A})"
WRAPPERS = (
    lambda value: value,
    lambda value: f"**{value}**",
    lambda value: f"_{value}_",
    lambda value: f"***{value}***",
    lambda value: f"\x60{value}\x60",
    lambda value: f"[{value}](https://example.invalid)",
    lambda value: value.replace("(", "（").replace(")", "）"),
    lambda value: value.replace("(", "&#40;").replace(")", "&#41;"),
    lambda value: value.replace("(", r"\(").replace(")", r"\)"),
)


def render_outline(*blocks, newline="\n"):
    return "\n\n".join((TITLE, SUMMARY, *blocks)).replace("\n", newline).encode("utf-8")


def nest(block, prefix="", continuation=None):
    lines = block.split("\n")
    continuation = prefix if continuation is None else continuation
    return "\n".join((prefix + lines[0], *(continuation + line for line in lines[1:])))


def source_clocks(extracted, published):
    return {"source_date": str(DAY), "generated_at": extracted, "evening_review_generated_at": published}


def encode_clock(stamp, form):
    if form == "market":
        return stamp.isoformat()
    if form == "old-local":
        return stamp.tz_localize(None).isoformat(sep=" ")
    if form == "UTC-Z":
        return stamp.tz_convert("UTC").isoformat().replace("+00:00", "Z")
    if form == "positive-offset":
        return stamp.tz_convert(dt.timezone(dt.timedelta(hours=5, minutes=45))).isoformat().replace("+05:45", "+0545")
    if form == "negative-offset":
        return stamp.tz_convert(dt.timezone(-dt.timedelta(hours=3, minutes=30))).isoformat().replace(".", ",")
    return stamp


FORMS = ("market", "old-local", "UTC-Z", "positive-offset", "negative-offset", "timestamp")


class ReportFormatProperties(unittest.TestCase):
    def test_heading_scope_is_independent_of_markdown_spelling(self):
        headings = (
            *(lambda value, level=level: f"{'#' * level}\t{value} ###" for level in range(1, 7)),
            lambda value: f"{value}\n===",
            lambda value: f"{value}\n---",
            lambda value: f"标的\n{value}\n---",
        )
        containers = (("", ""), ("   ", "   "), ("> ", "> "), ("> > ", "> > "),
                      ("- ", "  "), ("1. ", "   "), ("> - ", ">   "))
        for heading, wrap, (prefix, continuation), newline in itertools.product(
            headings, WRAPPERS, containers, ("\n", "\r\n", "\r"),
        ):
            additional = nest(heading(wrap(f"样本股 ({B})")), prefix, continuation)
            with self.subTest(markup=additional, newline=newline):
                body = render_outline(additional, CARD, newline=newline)
                self.assertIsNone(validated_card_count(body, DAY, (A,), single=False))

    def test_known_cards_and_literal_examples_survive_formatting(self):
        for wrap, delimiter, (prefix, continuation), newline in itertools.product(
            WRAPPERS, ("\x60\x60\x60", "\x60\x60\x60\x60", "~~~", "~~~~"),
            (("", ""), ("> ", "> "), ("- ", "  ")), ("\n", "\r\n", "\r"),
        ):
            heading = f"{wrap(f'样本股 ({A})')}\n---"
            # Delimiters inside a literal example must not escape its enclosing fence.
            example = nest(f"{delimiter}md\n## 样本股 ({B})\n{B}\n===\n{delimiter}", prefix, continuation)
            with self.subTest(heading=heading, fence=delimiter, prefix=prefix, newline=newline):
                body = render_outline(example, heading, newline=newline)
                self.assertEqual(validated_card_count(body, DAY, (A,), single=False), 1)

    def test_unknown_or_ambiguous_document_structure_fails_closed(self):
        extra = (
            f"<H2 class='sample'>样本股 ({B})</H2>", f"文本 <h2>({B})</h2>", f"<!-- ## ({B}) -->",
            f"### 📊 指数获取失败: 样本股 ({B})", "#### 额外栏目",
            f"## 样本股 ({A}) 与 {B}", f"## 样本股 ({A})【{B}】", CARD,
            f"## 样本股 ({A}) 未声明格式", f"样本\u2028## 样本股 ({B})",
            f"> {'> ' * 25}## 样本股 ({B})", "\x60\x60\x60\n未闭合",
            "样本\n\n[未使用]: https://example.invalid",
        )
        for fragment, prepend in itertools.product(extra, (False, True)):
            with self.subTest(fragment=fragment, prepend=prepend):
                body = render_outline(fragment, CARD) if prepend else render_outline(CARD, fragment)
                self.assertIsNone(validated_card_count(body, DAY, (A,), single=False))

    def test_identity_is_the_single_structured_code_not_a_name_substring(self):
        cases = (
            ("样本", A, True), (f"标的{A}", A, True), (f"标的{A}或{B}", A, False),
            (f"标的{B}", A, False), (f"标的 ({A})", A, False), ("样本", B, False),
        )
        for (label, identity, allowed), wrap, mode in itertools.product(cases, WRAPPERS, ("batch", "card", "title", "both")):
            with self.subTest(label=label, identity=identity, wrap=wrap, mode=mode):
                heading = wrap(f"{label} ({identity})")
                if mode == "batch":
                    content = render_outline(f"## {heading}")
                else:
                    title = heading if mode in ("title", "both") else f"样本 ({A})"
                    card = f"## {heading}" if mode in ("card", "both") else CARD
                    content = f"# 📅 {title} 威科夫深度分析报告\n日期: {DAY}\n\n{card}\n".encode()
                self.assertEqual(validated_card_count(content, DAY, (A,), single=mode != "batch"), 1 if allowed else None)

    def test_table_boundaries_must_have_the_same_heading_structure(self):
        for wrap, underline, table_row, separator, newline in itertools.product(
            WRAPPERS, ("---", "==="), (False, True), ("\n", "\n\n"), ("\n", "\r\n"),
        ):
            row = wrap(f"样本股 ({B})")
            row = f"| {row} |" if table_row else row
            with self.subTest(row=row, underline=underline, separator=separator, newline=newline):
                table = f"| 标的 |\n|---|\n{row}{separator}{underline}"
                body = render_outline(table, CARD, newline=newline)
                self.assertEqual(validated_card_count(body, DAY, (A,), single=False),
                                 1 if separator == "\n\n" else None)

    def test_code_lists_preserve_valid_order_and_reject_ambiguous_identities(self):
        invalid = (None, True, 600000, "６０００００", "SH600000", "600000.SH", "600000\n", {}, [A])
        lists = (([], ()), ([A, B], (A, B)), ([B, A], (B, A)), ([f"\t{A} ", B], (A, B)),
                 ([A, A], None), ([A, f" {A}"], None), *(([A, raw], None) for raw in invalid))
        containers = (lambda values: values, lambda values: {"codes": values},
                      lambda values: {"schema_version": 1, "codes": values})
        for (values, expected), contain in itertools.product(lists, containers):
            with self.subTest(value=contain(values)):
                self.assertEqual(report_codes(contain(values)), expected)
        for value in ({"codes": A}, {"stocks": [A]}, {"codes": [A], "schema_version": 2},
                      {"codes": [A], "schema_version": True}, {"codes": [A], "schema_version": "1"}):
            with self.subTest(value=value):
                self.assertIsNone(report_codes(value))
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "list.json"
            path.write_text(f'{{"codes":["{A}"],"codes":["{B}"]}}', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Duplicate JSON"):
                read_report_json(path)
            path.write_text(f'{{"codes":["{A}"],"meta":NaN}}', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Invalid JSON constant"):
                read_report_json(path)


class ReportPITProperties(unittest.TestCase):
    def test_cutoff_and_midnight_use_exact_market_time(self):
        midnight = dt.datetime.combine(DAY, dt.time(), MARKET_TZ)
        edges = (
            (NOW, report_pit.PITCutoff(NOW), None, lambda step: step <= 0),
            (midnight, report_pit.PITCutoff(NOW, DAY - dt.timedelta(days=1)), None, lambda step: step < 0),
            (midnight, report_pit.PITCutoff(NOW), DAY, lambda step: step >= 0),
        )
        for (edge, cutoff, earliest, accepts), step, form in itertools.product(edges, STEPS, FORMS):
            stamp = pd.Timestamp(edge) + pd.Timedelta(step, unit="ns")
            with self.subTest(edge=edge, step=step, form=form):
                actual = report_pit.validate_pit(encode_clock(stamp, form), cutoff, earliest_day=earliest)
                self.assertEqual(actual, stamp if accepts(step) else None)

    def test_both_evening_clocks_are_required_to_respect_cutoff_and_causal_order(self):
        cutoff = report_pit.PITCutoff(NOW)
        for extract, publish, extraction_form, publication_form in itertools.product(
            (-1, 0, 1), (-1, 0, 1), FORMS, FORMS,
        ):
            extraction_time = pd.Timestamp(NOW) + pd.Timedelta(extract, unit="ns")
            publication_time = pd.Timestamp(NOW) + pd.Timedelta(publish, unit="ns")
            source = source_clocks(encode_clock(extraction_time, extraction_form),
                                   encode_clock(publication_time, publication_form))
            with self.subTest(source=source):
                actual = report_pit.evening_report_available_at(source, cutoff)
                self.assertEqual(actual, extraction_time if publish <= extract <= 0 else None)

    def test_unknown_timestamps_and_future_requests_fail_closed(self):
        malformed = (None, False, 1, DAY, "2026-12-16", "10:00:00", "2026-02-30T01:00:00Z",
                     "2026-12-16T02:60:00Z", "2026-12-16T02:00:00+12:60",
                     "2026-12-16T10:00:00.0000000001+08:00", "2026-12-16T02:00:00Z future")
        cutoff = report_pit.PITCutoff(NOW)
        with tempfile.TemporaryDirectory() as folder, patch.object(report_pit, "market_now", return_value=NOW):
            path = Path(folder) / "request.json"
            for raw in malformed:
                with self.subTest(timestamp=raw):
                    self.assertIsNone(report_pit.validate_pit(raw, cutoff))
            for step, form in itertools.product(STEPS, FORMS[:-1]):
                stamp = pd.Timestamp(NOW) + pd.Timedelta(step, unit="ns")
                path.write_text(json.dumps({"as_of": encode_clock(stamp, form), "source": {"codes": [A]}}), encoding="utf-8")
                with self.subTest(request=path.read_text()):
                    if step <= 0 and form != "old-local":
                        self.assertEqual(read_report_request(path).as_of, stamp)
                    else:
                        with self.assertRaises(ValueError):
                            read_report_request(path)

    def test_strategy_context_uses_availability_and_keeps_next_session_labels(self):
        current_session = DAY + dt.timedelta(days=1)
        with patch.object(report_pit, "market_now", return_value=NOW):
            for step, form, kind in itertools.product(STEPS, FORMS[:-1], ("watchlist", "evening_stock")):
                stamp = pd.Timestamp(NOW) + pd.Timedelta(step, unit="ns")
                report = {"status": "valid", "trade_date": str(current_session), "generated_at": encode_clock(stamp, form),
                          "stocks": {A: {"code": A}}}
                with self.subTest(report=report, kind=kind):
                    result = report_context_store.get_report_context_for_stock({"latest": {kind: report}}, A, today=DAY)
                    self.assertEqual(result["selected_type"], kind if step <= 0 else "")
            for raw in (None, "", "09:59:59", "2026-12-16"):
                with self.subTest(unproven=raw):
                    report = {"status": "valid", "trade_date": str(DAY), "generated_at": raw,
                              "stocks": {A: {"code": A}}}
                    result = report_context_store.get_report_context_for_stock({"latest": {"watchlist": report}}, A)
                    self.assertEqual(result["selected"], {})


class ReportIdentityProperties(unittest.TestCase):
    def test_first_seen_keys_are_unique_under_process_retries_and_backfill(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "concept.json"
            path.write_text(json.dumps({A: ["无时间旧标签"]}), encoding="utf-8")
            program = """
import sys
from pandas import Timestamp
import concept_db
from core import report_pit
concept_db.CONCEPT_DB_FILE = sys.argv[1]
stamp = Timestamp(sys.argv[2])
concept_db.update_concepts({'600000': ['样本主题', '样本主题'], sys.argv[3]: ['额外关系']},
                           observed_at=stamp, cutoff=report_pit.PITCutoff(stamp))
"""
            def write(job):
                stamp = NOW + dt.timedelta(seconds=job % 3)
                code = str(600010 + job % 4)
                subprocess.run([sys.executable, "-B", "-c", program, str(path), stamp.isoformat(), code],
                               timeout=15, check=True, capture_output=True)

            with ThreadPoolExecutor(max_workers=4) as workers:
                list(workers.map(write, range(12)))

            raw = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(raw["first_seen"][A], {"样本主题": NOW.isoformat()})
            self.assertEqual(sum(map(len, raw["first_seen"].values())), 5)
            with patch.object(concept_db, "CONCEPT_DB_FILE", path):
                cutoff = report_pit.PITCutoff(NOW)
                self.assertEqual(concept_db.load_concept_db(cutoff)[A], ["样本主题"])
                prior = report_pit.PITCutoff(NOW - dt.timedelta(microseconds=1))
                self.assertNotIn(A, concept_db.load_concept_db(prior))
                before = path.stat()
                content = path.read_bytes()
                for form in FORMS[::2]:
                    concept_db.update_concepts({A: ["样本主题"]}, observed_at=encode_clock(pd.Timestamp(NOW), form),
                                               cutoff=cutoff)
                    self.assertEqual(path.read_bytes(), content)
                    self.assertTrue(path.stat().st_ino == before.st_ino and path.stat().st_mtime_ns == before.st_mtime_ns)

    def test_report_key_prevents_duplicates_after_concurrency_and_history_trimming(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "reports.json"
            with (patch.object(report_context_store, "REPORT_CONTEXT_PATH", path),
                  patch.object(report_pit, "market_now", return_value=NOW)):
                def write(note):
                    stock = {"final_decision": "HOLD", "trade_style": "观察", "reason": "证据",
                             "wyckoff_phase": "E", "scenarios": {"primary": "甲", "secondary": "乙", "circuit_breaker": "丙"}}
                    return report_context_store.write_report_context(
                        [{"code": A, "wyckoff": stock}], "watchlist", "", note, [],
                        trade_date="20261216",
                    )

                with ThreadPoolExecutor(max_workers=6) as workers:
                    outcomes = list(workers.map(write, ["初次"] * 18))
                self.assertEqual(sum(not row["is_duplicate"] for row in outcomes), 1)
                for note in range(21):
                    self.assertFalse(write(str(note))["is_duplicate"])
                before = path.stat()
                stored = path.read_bytes()
                self.assertEqual(len(report_context_store.load_report_context()["history"]["watchlist"]), 20)
                self.assertTrue(write("初次")["is_duplicate"])
                self.assertEqual(path.read_bytes(), stored)
                self.assertEqual(path.stat().st_ino, before.st_ino)


if __name__ == "__main__":
    unittest.main()
