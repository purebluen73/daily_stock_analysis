import json
import multiprocessing
import unittest
from datetime import datetime, timedelta, timezone
from itertools import permutations, product
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import pandas as pd

import evolution_daemon as daemon
from core import evening_stock_source, herd_signal_loader
from core.daemon_pit import PITCutoff, PITSource, SpotClocks, visible_at
from core.evening_stock_source import evening_buy_policy
from core.mq_stock_ranker import MQStockRanker
from core.trading_calendar import MARKET_TZ


NOW = datetime(2026, 12, 16, 10, tzinfo=MARKET_TZ)
YESTERDAY, TODAY = "2026-12-15", "2026-12-16"
A, B, C = "600000", "600001", "600002"
NAMES = {A: "样本银行", B: "样本科技", C: "样本金属"}
BOOK = {"all_stock_roles": {"capacity_core": [{"code": code, "name": name} for code, name in NAMES.items()]}}
END = "\n### 可跟踪\n样本金属 600002，放量可跟踪。"
MARKET_OFFSETS = (None, 0, 345, -210, 525, 840)
NANO_OFFSETS = (-1000, -1, 0, 1, 1000)


def clock(delta_ns, offset, decimal="."):
    seconds, fraction = divmod(delta_ns, 1_000_000_000)
    instant = NOW + timedelta(seconds=seconds)
    if offset is None:
        return instant.strftime("%Y-%m-%d %H:%M:%S") + f"{decimal}{fraction:09}"
    local = instant.astimezone(timezone(timedelta(minutes=offset)))
    suffix = "Z" if not offset else local.strftime("%z")
    return local.strftime("%Y-%m-%dT%H:%M:%S") + f"{decimal}{fraction:09}" + suffix


def _insert_concurrently(root, worker, start):
    start.wait(10)
    path = root / "intraday_simulation.json"
    for spelling in (NOW.isoformat(), clock(0, -210), clock(0, 0)):
        daemon._insert_simulation(path, {"code": A, "timestamp": spelling}, lambda: True)
    code = f"{600010 + worker:06d}"
    daemon._insert_simulation(path, {"code": code, "timestamp": NOW.isoformat()}, lambda: True)


class GateProperties(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def write(self, name, value):
        path = self.root / name
        path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
        return path

    def settings(self, *, herd_enabled=False):
        return (
            patch.multiple(daemon, DATA_DIR=self.root, BASE_DIR=self.root,
                           EVENING_STOCKS_PATH=self.root / "evening_review_stocks.json"),
            patch.object(daemon, "market_time", return_value=NOW),
            patch.object(daemon, "load_runtime_config", return_value={"HERD_AWAKENING_ENABLED": herd_enabled}),
        )

    def materialize(self, article, book=BOOK):
        source = self.write("report.json", {
            "date": YESTERDAY, "generated_at": YESTERDAY + " 21:00:00", "article": article,
            "market_data": {"mainline_candidate_book": book},
        })
        with patch.object(evening_stock_source, "datetime", wraps=datetime) as mocked:
            mocked.now.return_value = NOW - timedelta(minutes=1)
            return evening_stock_source.write_evening_stock_source(
                source, self.root / "evening_review_stocks.json", expected_date=YESTERDAY,
            )

    def nominee(self):
        ranker = MQStockRanker({}, None, "offline")
        self.enterContext(patch.object(ranker, "_llm_rank", return_value={
            "buy_candidates": [{"code": code} for code in (A, B, C)],
        }))
        self.enterContext(patch.object(ranker, "_cache_result"))
        return ranker

    def assert_buy_pool(self, ranker, artifact, expected):
        frame = pd.DataFrame({"代码": [A, B, C], "最新价": [10.0, 10.0, 10.0]})
        self.assertEqual(daemon.get_watch_list(artifact), [A, B, C])
        legacy = {key: value for key, value in artifact.items() if key != "no_buy_policy_complete"}
        for version in (artifact, legacy | {"no_buy_codes": []}):
            policy = evening_buy_policy(version)
            data = daemon._build_rank_stock_data([A, B, C], frame, {}, policy)
            result = ranker.rank([A, B, C], data, {}, {}, "", cutoff=PITCutoff(NOW))
            self.assertEqual([row["code"] for row in result["buy_candidates"]], expected)

    def test_e11_table_schema_invariant_under_column_permutations(self):
        for ctx in self.settings():
            self.enterContext(ctx)
        self.enterContext(patch.object(herd_signal_loader, "SIGNAL_PATH", self.root / "missing"))
        ranker = self.nominee()
        for label, order, style, scope in product(
            ("股票", "观察对象", "证券（代码）", "个股名称及代码", "跟踪标的（名称及代码）"),
            permutations(range(3)), ("outer", "inline", "fullwidth"), ("heading", "caption", "postfix"),
        ):
            with self.subTest(label=label, order=order, style=style, scope=scope):
                def row(values):
                    ordered = [values[i] for i in order]
                    match style:
                        case "outer":
                            return "| " + " | ".join(ordered) + " |"
                        case "inline":
                            return " | ".join(ordered)
                        case _:
                            return "｜" + "｜".join(ordered) + "｜"

                table = "\n".join((
                    row(["序号", "理由", f"**{label}**"]),
                    row([":---", "---", "---:"]),
                    row(["1", "对比样本金属 600002", f"{NAMES[A]} ({A})"]),
                    row(["2", r"震荡 \| 波动", f"{NAMES[B]} ({B})"]),
                ))
                prefix = {"heading": "### 仅观察，禁止买入\n", "caption": "**禁止买入名单**\n\n", "postfix": ""}[scope]
                postfix = "\n以上标的仅观察，禁止买入。" if scope == "postfix" else ""
                self.assert_buy_pool(ranker, self.materialize(prefix + table + postfix + END), [C])

    def test_e11_note_subject_is_independent_of_column_labels_and_positions(self):
        for ctx in self.settings():
            self.enterContext(ctx)
        self.enterContext(patch.object(herd_signal_loader, "SIGNAL_PATH", self.root / "missing"))
        ranker = self.nominee()
        for headers, order, directive in product(
            (("股票", "标的"), ("股票", "备注"), ("备注", "备注"), ("甲", "乙"), ("", "")),
            permutations(range(2)), ("", "，仅观察，禁止买入", "，可跟踪，**禁止** 买入"),
        ):
            with self.subTest(headers=headers, order=order, directive=directive):
                rows = (headers, ("---", "---"), (f"{NAMES[A]} {A}", f"{NAMES[B]} {B}{directive}"))
                table = "\n".join("| " + " | ".join(row[index] for index in order) + " |" for row in rows)
                artifact = self.materialize("### 候选说明\n" + table + END)
                policy = evening_buy_policy(artifact)
                self.assertTrue(policy.complete)
                self.assertEqual(policy.blocked, {B} if directive else set())
                self.assert_buy_pool(ranker, artifact, [A, C] if directive else [A, B, C])

    def test_e11_scope_is_invariant_under_list_and_sentence_boundaries(self):
        for ctx in self.settings():
            self.enterContext(ctx)
        self.enterContext(patch.object(herd_signal_loader, "SIGNAL_PATH", self.root / "missing"))
        ranker = self.nominee()
        for identity, separator, shape, ending in product(
            ("name", "code", "markup"), ("、", "；", ";", "。", "\n", "\n- "),
            ("heading", "caption", "prefix", "postfix"), (END, "\n样本金属 600002，放量可跟踪。"),
        ):
            with self.subTest(identity=identity, separator=separator, shape=shape, ending=ending):
                def show(code):
                    if identity == "name":
                        return NAMES[code]
                    if identity == "code":
                        return f"SH.{code}"
                    fullwidth = code.translate(str.maketrans("0123456789", "０１２３４５６７８９"))
                    return f"**{NAMES[code]}**（{fullwidth}）"

                first, second = show(A), show(B)
                entries = ("- " if separator == "\n- " else "") + first + separator + second
                body = {
                    "heading": "### 只看不买\n" + entries,
                    "caption": "【仅供观察】\n\n" + entries,
                    "prefix": "禁止买入：" + entries,
                    "postfix": entries + "\n以上标的禁止开仓。",
                }[shape]
                self.assert_buy_pool(ranker, self.materialize(body + ending), [C])

    def test_e11_unknown_or_unresolved_formats_keep_observation_and_close_buy_gate(self):
        for ctx in self.settings():
            self.enterContext(ctx)
        self.write("target_stocks.json", {"codes": [A, B, C]})
        self.enterContext(patch.object(herd_signal_loader, "SIGNAL_PATH", self.root / "missing"))
        ranker = self.nominee()
        for layout, introduction in product(
            (
                "<dl><dd>样本银行 600000，禁止买入</dd></dl>",
                "| 备注 | 对象编号 | 决策 |\n| --- | --- | --- |\n| 1 | 无法解析的简称 | 禁买 |",
                "| 股票 | 理由 |\n| --- | --- |\n| 样本银行 600000 | 波动 | 意外列 |",
                "- 无法解析的简称\n- 样本银行 600000",
                "~~~text\n禁止买入 样本科技 600001\n~~~",
                "- 样本银行、无法解析的简称",
                "- 样本银行；无法解析的简称",
                "- 样本银行 / 无法解析的简称",
            ),
            ("### 仅观察\n", "**禁买名单**\n"),
        ):
            with self.subTest(layout=layout, introduction=introduction):
                self.assert_buy_pool(ranker, self.materialize(introduction + layout + END), [])

    def test_e11_nested_sections_bind_members_and_accept_annotation_lines(self):
        for ctx in self.settings():
            self.enterContext(ctx)
        self.enterContext(patch.object(herd_signal_loader, "SIGNAL_PATH", self.root / "missing"))
        ranker = self.nominee()
        article = ("## 以下标的仅观察\n风险提示如下。\n"
                   "### 样本银行 600000\n### 波动较大\n- 样本科技 600001，建议跟踪。\n"
                   "## 独立方向\n" + END)
        self.assert_buy_pool(ranker, self.materialize(article), [C])
        article = "### 以下两只均禁止买入\n样本银行 600000，可跟踪。\n样本科技 600001，可跟踪。\n" + END
        self.assert_buy_pool(ranker, self.materialize(article), [C])

    def test_e11_restriction_aliases_survive_candidate_removal_and_name_collisions(self):
        for ctx in self.settings():
            self.enterContext(ctx)
        self.write("target_stocks.json", [A, B])
        self.enterContext(patch.object(herd_signal_loader, "SIGNAL_PATH", self.root / "missing"))
        ranker = self.nominee()
        removed = self.materialize("| 股票 | 风险 |\n| --- | --- |\n| 样本银行 | 坚决回避 |" + END)
        self.assertEqual(removed["codes"], [C])
        self.assertEqual(removed["no_buy_aliases"], {NAMES[A]: [A]})
        self.assert_buy_pool(ranker, removed, [B, C])

        namesake_book = {"all_stock_roles": {"capacity_core": [
            {"code": code, "name": NAMES[A] if code == B else name} for code, name in NAMES.items()
        ]}}
        ambiguous = self.materialize("样本银行，仅观察。" + END, namesake_book)
        self.assertEqual(ambiguous["no_buy_codes"], [A, B])
        self.assertEqual(ambiguous["no_buy_aliases"], {NAMES[A]: [B]})
        self.assert_buy_pool(ranker, ambiguous, [C])
        self.assert_buy_pool(ranker, ambiguous | {"no_buy_aliases": {NAMES[A]: B}}, [])

    def test_json_unknown_list_shapes_are_atomic_fail_closed(self):
        for ctx in self.settings():
            self.enterContext(ctx)
        target = {"codes": [C]}
        self.write("target_stocks.json", target)
        for shape in ("600000", {A: True}, [A, {"code": B}], [A, True], [A, 600001], [A, "６００００１"]):
            for field in ("target", "hot_stocks", "evening"):
                with self.subTest(shape=shape, field=field):
                    if field == "target":
                        self.write("target_stocks.json", {"codes": shape})
                        self.assertEqual(daemon.get_watch_list({}), [])
                        self.write("target_stocks.json", target)
                    elif field == "hot_stocks":
                        self.write("market_sentiment.json", {"date": TODAY, "hot_stocks": shape})
                        self.assertEqual(daemon.get_watch_list({}), [C])
                        self.write("market_sentiment.json", {})
                    else:
                        source = {"source_date": TODAY, "generated_at": NOW.isoformat(), "codes": shape}
                        self.assertEqual(daemon.get_watch_list(source), [C])
                        self.assertFalse(evening_buy_policy(source).permits(C))
        for tokens in ([C, A, " " + A], {"codes": [C, A, " " + A]}):
            self.write("target_stocks.json", tokens)
            self.assertEqual(daemon.get_watch_list({}), [A, C])

        self.write("target_stocks.json", target)
        legacy = {"codes": [A], "source_date": TODAY, "generated_at": NOW.isoformat(), "no_buy_codes": []}
        self.assertEqual(daemon.get_watch_list(legacy), [A, C])
        self.assertFalse(evening_buy_policy(legacy).permits(A))
        for version in (2, True, "1", None):
            with self.subTest(version=version):
                unknown = legacy | {"schema_version": version}
                self.assertEqual(daemon.get_watch_list(unknown), [C])
                self.assertFalse(evening_buy_policy(unknown).permits(A))
        destination = self.root / "evening_review_stocks.json"
        for document in ('{"codes":["600000"],"codes":[]}', "[]", "{"):
            with self.subTest(document=document):
                destination.write_text(document, encoding="utf-8")
                current = daemon._load_evening_intel(NOW)
                self.assertEqual(daemon.get_watch_list(), [C])
                self.assertFalse(evening_buy_policy(current).permits(C))

    def herd_payload(self):
        return {
            "signal": "ENTRY", "date": TODAY, "trading_day": TODAY, "schema_version": 3,
            "snapshot_type": "final", "freshness_status": "OK", "data_quality": {"quality_gate_passed": True},
            "holding": [A], "layer2_candidates": [{
                "code": A, "latest_price": 10, "score": 90, "quote_time": TODAY + " 09:59:59",
            }],
        }

    def test_i01_herd_cartesian_clock_matrix_filters_the_actual_watch_pool(self):
        for ctx in self.settings(herd_enabled=True):
            self.enterContext(ctx)
        self.write("target_stocks.json", [C])
        self.enterContext(patch.object(herd_signal_loader, "SIGNAL_PATH", self.root / "herd.json"))
        for offset, (quote, captured, published) in product(MARKET_OFFSETS, product(NANO_OFFSETS, repeat=3)):
            with self.subTest(offset=offset, quote=quote, captured=captured, published=published):
                payload = self.herd_payload() | {
                    "quote_time": clock(quote, offset), "snapshot_time": clock(captured, offset, ","),
                    "generated_at": clock(published, offset),
                }
                self.write("herd.json", payload)
                expected = quote <= captured <= published <= 0
                self.assertEqual(daemon.get_watch_list(), [A, C] if expected else [C])

    def test_i01_within_day_cache_rechecks_same_signal_at_each_cutoff(self):
        payload = self.herd_payload() | {
            "quote_time": TODAY + " 09:59:59", "snapshot_time": clock(0, 0),
            "generated_at": clock(1, 525),
        }
        path = self.write("herd.json", payload)
        with patch.object(herd_signal_loader.json, "load", wraps=json.load) as read:
            for when, expected in ((NOW, False), (NOW + timedelta(microseconds=1), True), (NOW, False)):
                with self.subTest(when=when):
                    result = herd_signal_loader.load_herd_signal(path=path, cutoff=PITCutoff(when))
                    self.assertEqual(result["active"], expected)
            read.assert_called_once()

        shrink = {A: {"recent_days": [{"pct_chg": -1, "vol_ratio": 0.5}] * 3}}
        ranker = self.nominee()
        with patch.object(herd_signal_loader, "SIGNAL_PATH", path):
            self.assertEqual(ranker.rank([A], shrink, {}, {}, "", cutoff=PITCutoff(NOW))["buy_candidates"], [])
            self.assertEqual(
                [row["code"] for row in ranker.rank(
                    [A], shrink, {}, {}, "", cutoff=PITCutoff(NOW + timedelta(microseconds=1)),
                )["buy_candidates"]], [A],
            )

    def test_i01_herd_unknown_conflicting_and_future_inputs_are_closed(self):
        cutoff = PITCutoff(NOW)
        good = self.herd_payload() | {
            "generated_at": clock(0, 0), "snapshot_time": clock(0, 0), "quote_time": clock(0, 0),
        }
        bad_clocks = (None, "", "10:00:00", TODAY, TODAY + "T09:15:00+08:60", True, [clock(0, 0)])
        invalid_payloads = [
            good | {field: stamp}
            for field, stamp in product(("generated_at", "snapshot_time", "quote_time"), bad_clocks)
        ]
        invalid_payloads += [
            self.herd_payload(),
            self.herd_payload() | {"quote_time": clock(0, 0)},
            {key: value for key, value in good.items() if key != "generated_at"},
            good | {field: TODAY + " 14:50:00" for field in ("generated_at", "snapshot_time", "quote_time")},
            good | {"date": YESTERDAY},
            good | {"holding": [A, None]},
            good | {"layer2_candidates": good["layer2_candidates"] + [B]},
            good | {"snapshot_type": "PREVIEW"},
            good | {"freshness_status": "stale"},
            good | {"freshness_status": "UNKNOWN"},
            good | {"data_quality": {"quality_gate_passed": False}},
            good | {"trading_day": YESTERDAY, "date": YESTERDAY, "generated_at": clock(1, 0),
                    "snapshot_time": YESTERDAY + " 15:00:00", "quote_time": YESTERDAY + " 15:00:00"},
        ]
        for payload in invalid_payloads:
            with self.subTest(payload=payload):
                path = self.write("herd.json", payload)
                self.assertFalse(herd_signal_loader.load_herd_signal(path=path, cutoff=cutoff)["active"])
        path = self.write("herd.json", good)
        self.assertTrue(herd_signal_loader.load_herd_signal(path=path, cutoff=cutoff)["active"])

    def test_i01_row_provenance_matrix_cannot_displace_the_fortieth_valid_name(self):
        for ctx in self.settings(herd_enabled=True):
            self.enterContext(ctx)
        fixed = [A, *(str(601000 + index) for index in range(38))]
        self.write("target_stocks.json", fixed)
        self.write("market_sentiment.json", {"date": TODAY, "hot_stocks": [C]})
        self.enterContext(patch.object(herd_signal_loader, "SIGNAL_PATH", self.root / "herd.json"))
        stale, missing = "stale_candidate_quote_time", "missing_candidate_quote_time"
        archive_clock = YESTERDAY + " 15:00:00"
        close = YESTERDAY + " 15:05:01"
        cases = [
            (YESTERDAY, close, archive_clock, {"quote_time": YESTERDAY + " " + clock_text}, reason)
            for clock_text, reason in (
                ("14:54:59.999999999", stale), ("14:55:00", ""), ("14:55:00.000000001", ""),
                ("15:04:59.999999999", ""), ("15:05:00", ""), ("15:05:00.000000001", stale),
            )
        ] + [
            (TODAY, clock(0, None), clock(-1, None), {"quote_time": TODAY + " " + clock_text}, reason)
            for clock_text, reason in (
                ("09:54:59.999999999", stale), ("09:55:00", ""), ("09:55:00.000000001", ""),
                ("09:57:59.999999999", ""), ("09:58:00", ""), ("09:58:00.000000001", ""),
                ("10:00:00", ""), ("10:00:00.000000001", stale),
            )
        ] + [
            (YESTERDAY, close, archive_clock, edits, reason)
            for edits, reason in (
                ({}, missing), ({"quote_time": None}, missing), ({"quote_time": "15:00:00"}, stale),
                ({"trading_day": YESTERDAY, "ticktime": "15:00:00"}, ""),
                ({"quote_time": TODAY + " 15:00:00"}, stale),
                ({"quote_time": "2026-12-13 15:00:00"}, stale),
                ({"quote_time": archive_clock, "time": YESTERDAY + " 14:59:59"}, stale),
                ({"quote_time": archive_clock, "repair_quote_times": [archive_clock, YESTERDAY + " 14:55:00"]}, ""),
                ({"quote_time": archive_clock, "repair_quote_times": [archive_clock, close]}, stale),
                ({"quote_time": archive_clock, "repair_quote_times": [None]}, "invalid_candidate_provenance"),
                ({"quote_time": archive_clock, "score": None}, "missing_or_invalid_candidate_metrics"),
                ({"quote_time": archive_clock, "latest_price": False}, "missing_or_invalid_candidate_metrics"),
            )
        ]
        for role, (day, captured, aggregate, edits, reason) in product(("candidate", "held", "held_only"), cases):
            with self.subTest(role=role, captured=captured, edits=edits):
                good = {"code": A, "latest_price": 10, "score": 90, "quote_time": aggregate}
                subject = {"code": B, "latest_price": 20, "score": 99, "turnover_rate": 0} | edits
                payload = self.herd_payload() | {
                    "date": day, "trading_day": day, "quote_time": aggregate,
                    "snapshot_time": captured, "generated_at": captured, "holding": [A if role == "candidate" else B],
                    "layer2_candidates": [good, subject] if role != "held_only" else [good],
                    "holding_quotes": [subject] if role == "held_only" else [],
                    "uniqueness": {"top1": A if role == "held_only" else B, "ratio": 1.1},
                }
                self.write("herd.json", payload)
                loaded = daemon._load_herd_signal(NOW)
                self.assertEqual(loaded["meta"].get("excluded_candidates", {}), {B: reason} if reason else {})
                self.assertEqual(loaded["active"], not reason or role == "candidate")
                self.assertEqual(bool(loaded["uniqueness"]), not reason)
                self.assertEqual(set(daemon.get_watch_list()), set(fixed) | {C if reason else B})
                label = daemon._herd_prompt_label(B, NOW, loaded)
                if reason:
                    self.assertIn(reason, label)
                    self.assertNotIn("score=", label)
                else:
                    projected = daemon._herd_candidate(loaded, B)
                    self.assertIsNone(projected["turnover_amount"])
                    self.assertEqual(projected["turnover_rate"], 0)
                    self.assertEqual(projected["score"], 99)
                    self.assertEqual(projected.get("repair_quote_times"), edits.get("repair_quote_times"))
                    self.assertEqual(len(loaded.get("holding_quotes", [])), int(role == "held_only"))
                    if role != "candidate":
                        self.assertIn("score=99 amount=N/A tr=0.0% vr=N/A", label)

    def test_i01_unverified_legacy_or_closed_session_does_not_disclose_values(self):
        row = {"code": A, "latest_price": 10, "score": 90}
        cutoff = PITCutoff(NOW)
        path = self.write("herd.json", self.herd_payload() | {"layer2_candidates": [row]})
        with patch.object(herd_signal_loader.dt, "datetime", wraps=datetime) as wall:
            wall.now.return_value = NOW
            self.assertTrue(herd_signal_loader.load_herd_signal(path=path)["active"])
        for day in (None, "2026-10-01", "2026-12-13"):
            for role in ("layer2_candidates", "holding_quotes"):
                with self.subTest(day=day, role=role):
                    payload = self.herd_payload() | {"layer2_candidates": [], role: [row], "uniqueness": {"top1": A}}
                    if day is not None:
                        quote = day + " 15:00:00"
                        payload |= {"date": day, "trading_day": day, role: [row | {"quote_time": quote}]}
                        payload |= {field: quote for field in ("quote_time", "snapshot_time", "generated_at")}
                    self.write("herd.json", payload)
                    loaded = herd_signal_loader.load_herd_signal(path=path, cutoff=cutoff)
                    self.assertFalse(loaded["active"])
                    self.assertEqual((loaded["holding"], loaded["layer2_candidates"], loaded["uniqueness"]), ([], [], {}))
                    self.assertNotIn("holding_quotes", loaded)
                    if day is not None:
                        self.assertIn("non_trading_day", loaded["meta"]["stale_reasons"])

        with patch.object(herd_signal_loader.dt, "datetime", wraps=datetime) as wall:
            wall.now.return_value = NOW
            self.write("herd.json", self.herd_payload())
            self.assertFalse(herd_signal_loader.load_herd_signal(path=path)["active"])

    def test_i01_declared_stale_reason_survives_without_exposing_unverified_rows(self):
        reason = "missing_latest_trading_day_signal"
        base = self.herd_payload() | {
            "generated_at": NOW.isoformat(), "layer2_candidates": [],
            "holding_quotes": [{"code": A, "latest_price": 10, "score": 90}],
            "uniqueness": {"top1": A}, "_stale_reason": reason,
        }
        clocks = {"quote_time": NOW.isoformat(), "snapshot_time": NOW.isoformat()}
        with patch.object(herd_signal_loader.dt, "datetime", wraps=datetime) as wall:
            wall.now.return_value = NOW
            for marker, times, cutoff in product(
                ({"_stale": True}, {"stale": True}, {"freshness_status": "STALE"}),
                ({}, clocks), (None, PITCutoff(NOW)),
            ):
                with self.subTest(marker=marker, times=times, cutoff=cutoff):
                    path = self.write("herd.json", base | marker | times)
                    signal = herd_signal_loader.load_herd_signal(path=path, cutoff=cutoff)
                    self.assertEqual((signal["active"], signal["signal"], signal["_stale_reason"]), (False, "WAIT", reason))
                    self.assertEqual((signal["holding"], signal["layer2_candidates"], signal["uniqueness"]), ([], [], {}))
                    self.assertNotIn("holding_quotes", signal)
                    self.assertNotIn("excluded_candidates", signal["meta"])

    def test_i01_quote_time_json_keeps_a_single_nanosecond_and_rank_discloses_no_fake_score(self):
        cutoff = PITCutoff(NOW)
        snapshot = clock(0, None)
        held = self.herd_payload()["layer2_candidates"][0]
        candidate = {"code": B, "latest_price": 20, "score": 91, "f124": "STAMP"}
        payload = self.herd_payload() | {
            "snapshot_time": snapshot, "generated_at": snapshot, "quote_time": snapshot,
            "layer2_candidates": [held, candidate], "uniqueness": {"top1": B, "top2": A, "ratio": 1.01},
        }
        path = self.root / "herd.json"
        clock_seconds = int(NOW.timestamp())
        ranker = MQStockRanker({}, Mock(), "offline")
        for quote_token, allowed in ((f"{clock_seconds}.000000000", True), (f"{clock_seconds}.000000001", False)):
            with self.subTest(quote_token=quote_token):
                path.write_text(json.dumps(payload).replace('"STAMP"', quote_token), encoding="utf-8")
                loaded = herd_signal_loader.load_herd_signal(path=path, cutoff=cutoff)
                self.assertEqual([row["code"] for row in loaded["layer2_candidates"]], [A, B] if allowed else [A])
                self.assertEqual(bool(loaded["uniqueness"]), allowed)
                ranker._llm_rank([A], {}, {}, {}, "", "open", herd=loaded, cutoff=cutoff)
                text = ranker.client.chat.completions.create.call_args.kwargs["messages"][0]["content"]
                self.assertIn("score=91" if allowed else "top1: N/A score=N/A 唯一性比=N/A", text)
                if not allowed:
                    self.assertNotIn("score=91", text)

    def test_other_temporal_sources_share_the_nanosecond_cutoff(self):
        cutoff = PITCutoff(NOW)
        for source, offset, delta in product(
            (PITSource.EVENING, PITSource.HOTSPOTS, PITSource.REPORT, PITSource.RANK, PITSource.SPOT, PITSource.FEEDBACK),
            MARKET_OFFSETS, NANO_OFFSETS,
        ):
            with self.subTest(source=source, offset=offset, delta=delta):
                stamp = clock(delta, offset, ",")
                value = {
                    PITSource.EVENING: {"source_date": YESTERDAY, "generated_at": stamp},
                    PITSource.HOTSPOTS: {"date": TODAY, "generated_at": stamp},
                    PITSource.REPORT: {"trade_date": "2026-12-17", "generated_at": stamp},
                    PITSource.RANK: {"timestamp": stamp},
                    PITSource.SPOT: SpotClocks(NOW, clock(-1000, 0), timedelta(seconds=300), (stamp,)),
                    PITSource.FEEDBACK: stamp,
                }[source]
                self.assertEqual(visible_at(source, value, cutoff), delta <= 0)
        self.assertFalse(visible_at(PITSource.DAILY_BAR, TODAY, cutoff))
        self.assertTrue(visible_at(PITSource.DAILY_BAR, YESTERDAY, cutoff))
        self.assertFalse(visible_at(PITSource.FEEDBACK, TODAY, cutoff))

    def test_provider_and_feedback_use_the_same_cutoff_before_ranking(self):
        cutoff = PITCutoff(NOW)
        days = ["2026-12-14", YESTERDAY, TODAY, "2026-12-17"]
        prices = [5, 10, 20, 40]
        frame = pd.DataFrame({"日期": days, "收盘": prices, "开盘": prices, "最高": prices,
                              "最低": prices, "成交量": prices})
        provider = Mock()
        provider.fetch_hist.return_value = Mock(ok=True, data=frame)
        with (
            patch.object(daemon, "get_provider", return_value=provider),
            patch.object(daemon, "seconds_to_close", return_value=0),
        ):
            result = daemon.fetch_history_batch([A], cutoff, lambda: True)[A]
        self.assertEqual(provider.fetch_hist.call_args.args[2], YESTERDAY)
        self.assertEqual(result["date"].tolist(), days[:2])
        self.assertEqual(result["pct_chg"].iloc[-1], 100)

        entry = {"last_updated": YESTERDAY, "last_calls": [{"date": YESTERDAY}]}
        self.assertEqual(daemon._known_feedback({
            A: entry, B: entry | {"last_updated": TODAY}, C: entry | {"last_calls": [{"date": clock(1, 525)}]},
        }, "last_calls", cutoff), {A: entry})

    def test_observation_key_is_unique_across_processes_and_equivalent_clocks(self):
        context = multiprocessing.get_context("fork")
        start = context.Event()
        processes = [context.Process(target=_insert_concurrently, args=(self.root, worker, start)) for worker in range(6)]
        try:
            for process in processes:
                process.start()
            start.set()
            for process in processes:
                process.join(timeout=10)
                self.assertEqual(process.exitcode, 0)
        finally:
            for process in processes:
                if process.is_alive():
                    process.kill()
                    process.join(timeout=2)
        path = self.root / "intraday_simulation.json"
        before = path.read_bytes(), path.stat().st_ino
        records = json.loads(before[0])
        self.assertCountEqual([row["code"] for row in records], [A, *(f"{600010 + i:06d}" for i in range(6))])
        self.assertFalse(daemon._insert_simulation(path, {"code": A, "timestamp": clock(0, 525)}, lambda: True))
        self.assertEqual((path.read_bytes(), path.stat().st_ino), before)
        later = {"code": A, "timestamp": clock(1_000_000_000, 0)}
        self.assertTrue(daemon._insert_simulation(path, later, lambda: True))

    def test_legacy_observation_with_execution_feedback_keeps_unique_key(self):
        legacy = {"code": A, "timestamp": TODAY + " 10:00:00", "mq_execution": {"filled_quantity": 100}}
        path = self.write("intraday_simulation.json", [legacy])
        self.assertFalse(daemon._insert_simulation(path, {"code": A, "timestamp": clock(0, 0)}, lambda: True))
        self.assertEqual(json.loads(path.read_bytes()), [legacy])

    def test_observation_retry_after_commit_preserves_existing_payload(self):
        path = self.root / "intraday_simulation.json"
        record = {"code": A, "timestamp": NOW.isoformat(), "simulated_decision": "WAIT"}
        save = daemon.save_json

        def failure(after_replace):
            def interrupted(target, values):
                if after_replace:
                    save(target, values)
                raise OSError("fixture")
            return interrupted

        for after_replace in (False, True):
            path.unlink(missing_ok=True)
            with self.subTest(after_replace=after_replace):
                with patch.object(daemon, "save_json", side_effect=failure(after_replace)), self.assertRaises(OSError):
                    daemon._insert_simulation(path, record, lambda: True)
                self.assertEqual(daemon._insert_simulation(path, record, lambda: True), not after_replace)
                self.assertEqual(json.loads(path.read_bytes()), [record])

    def test_materialization_retries_keep_the_first_availability_time(self):
        first = self.materialize("样本银行 600000，仅观察。")
        path = self.root / "evening_review_stocks.json"
        before = path.read_bytes(), path.stat().st_ino
        with patch.object(evening_stock_source, "datetime", wraps=datetime) as mocked:
            mocked.now.return_value = NOW
            retry = evening_stock_source.write_evening_stock_source(self.root / "report.json", path, YESTERDAY)
        self.assertEqual(retry, first)
        self.assertEqual((path.read_bytes(), path.stat().st_ino), before)
