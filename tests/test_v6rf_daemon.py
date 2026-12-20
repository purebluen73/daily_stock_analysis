import json
import unittest
from datetime import datetime, timedelta, timezone
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import pandas as pd

import evolution_daemon as daemon
from core import evening_stock_source
from core.data_provider import DataErrorCode, ProviderResult, SPOT_CACHE_MAX_AGE_SEC
from core.evening_stock_source import build_evening_stock_source, evening_no_buy_codes
from core.evening_stock_policy import BuyPolicy
from core.mq_stock_ranker import MQStockRanker
from core.trading_calendar import MARKET_TZ
from stock_analyzer import StockTrendAnalyzer


NOW = datetime(2026, 12, 16, 10, tzinfo=MARKET_TZ)
BANK, TECH = "600000", "600001"
METAL = "600002"
REVIEW_BOOK = {"all_stock_roles": {"capacity_core": [
    {"code": BANK, "name": "样本银行"}, {"code": TECH, "name": "样本科技"},
    {"code": METAL, "name": "样本金属"},
]}}


def realtime(data, **kwargs):
    return ProviderResult(ok=True, data=data, **({
        "provider": "sina", "granularity": "realtime", "as_of": NOW.isoformat(),
    } | kwargs))


def quote_frame(codes=(BANK, TECH), prices=(10.0, 11.0)):
    return pd.DataFrame({"代码": codes, "最新价": prices, "成交量": 2400, "涨跌幅": 2.0})


class DaemonRepairTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def write(self, name, payload):
        path = self.root / name
        path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        return path

    def evening_fixture(self, article, *, day="2026-12-15", published="2026-12-15 21:00:00",
                        created=NOW - timedelta(minutes=1)):
        source = self.write("report.json", {
            "date": day, "generated_at": published, "article": article,
            "market_data": {"mainline_candidate_book": REVIEW_BOOK},
        })
        with patch.object(evening_stock_source, "datetime", wraps=datetime) as clock:
            clock.now.return_value = created
            return evening_stock_source.write_evening_stock_source(
                source, self.root / "evening_review_stocks.json", expected_date=day,
            )

    def run_cycles(self, snapshots, *, stocks=(BANK, TECH), now=NOW, handler=None, ranker=None, fetch_delay=0):
        clock = now
        remaining_rounds = len(snapshots)
        history = {code: pd.DataFrame({"close": [10.0] * 5, "volume": [2400] * 5}) for code in stocks}
        metrics = Mock(return_value=None)
        take_snapshot = Mock(side_effect=snapshots)

        def fetch():
            nonlocal clock
            clock += timedelta(seconds=fetch_delay)
            return take_snapshot()

        def sleep(seconds):
            nonlocal clock, remaining_rounds
            clock += timedelta(seconds=seconds)
            remaining_rounds -= 1

        with (
            patch.object(daemon, "market_time", side_effect=lambda value=None: clock if value is None else value.astimezone(MARKET_TZ)),
            patch.object(daemon, "get_provider", return_value=Mock(get_spot_snapshot=fetch)),
            patch.object(daemon, "load_json", return_value={}),
            patch.object(daemon, "_load_herd_signal", return_value={}),
            patch.object(daemon, "_quote_metrics", metrics),
            patch.object(daemon, "get_polling_interval", return_value=60),
            patch.object(daemon.time, "sleep", side_effect=sleep),
            self.assertLogs(daemon.logger, level="INFO") as log,
        ):
            daemon._run_cycles(
                None, "offline", {}, {}, {"battle_plan": "", "source_concepts": []}, {}, list(stocks),
                history, history, Mock(), handler, ranker, lambda: daemon.is_trading_time(clock),
                lambda: remaining_rounds > 0, lambda: 60,
            )
        return log.output, metrics

    def test_e11_observe_and_no_buy_survive_watch_list_and_model_nomination(self):
        source = self.write("report.json", {
            "date": "2026-12-15",
            "article": "仅观察样本银行 600000，禁止买入。\n| 角色 | 股票 | 执行方针 |\n"
                       "| 观察 | 样本金属 600002 | 不得买入 |\n样本科技 600001，放量可跟踪。",
            "market_data": {"mainline_candidate_book": {"all_stock_roles": {"capacity_core": [
                {"code": BANK, "name": "样本银行"}, {"code": TECH, "name": "样本科技"},
            ]}}},
        })
        with patch.object(evening_stock_source, "datetime", wraps=datetime) as clock:
            clock.now.return_value = NOW - timedelta(minutes=1)
            intel = build_evening_stock_source(source)
        source_path = self.write("evening_review_stocks.json", intel)
        self.write("target_stocks.json", [BANK, "600002"])
        handler = Mock(intended_positions={})
        ranker = MQStockRanker({}, None, "offline")
        frame = quote_frame((BANK, TECH, "600002"), (10.0, 11.0, 12.0))
        result = {}
        expected_pool = [BANK, TECH, "600002"]

        def run(_client, _model, _settings, _config, context, _reports, stocks, history, *_args):
            self.assertEqual(stocks, expected_pool)
            result.update(daemon._update_mq_ranks(
                handler, ranker, set(), None, NOW, lambda: True, stocks, frame, history, context,
            ))

        with (
            patch.multiple(daemon, BASE_DIR=self.root, DATA_DIR=self.root, EVENING_STOCKS_PATH=source_path),
            patch.object(daemon, "configure_logging"),
            patch.object(daemon, "market_time", return_value=NOW),
            patch.object(daemon, "twin_dynamic_sleep"),
            patch.object(daemon, "_active_herd_for_awakening", return_value={}),
            patch.object(daemon, "load_runtime_config", return_value={}),
            patch.object(daemon, "create_llm_client"),
            patch.object(daemon, "load_report_context", return_value={}),
            patch.object(daemon, "fetch_history_batch", return_value={}),
            patch.object(daemon, "_start_mq", return_value=(handler, ranker)),
            patch.object(daemon, "_run_cycles", side_effect=run),
            patch("core.mq_stock_ranker.load_herd_signal", return_value={}),
            patch.object(ranker, "_cache_result"),
            patch.object(ranker, "_llm_rank", return_value={"buy_candidates": [
                {"code": BANK}, {"code": "600002"}, {"code": TECH},
            ]}) as model,
        ):
            for payload in (intel, {key: value for key, value in intel.items() if key != "no_buy_codes"}):
                with self.subTest(has_policy="no_buy_codes" in payload):
                    self.write(source_path.name, payload)
                    daemon.run_daemon()
                    self.assertEqual([row["code"] for row in result["buy_candidates"]], [TECH])
                    self.assertEqual(model.call_args.args[0], [TECH])
        self.assertEqual(intel.get("no_buy_codes"), [BANK, "600002"])

    def test_e11_group_restrictions_keep_observation_stocks_out_of_the_buy_pool(self):
        metal = "600002"
        book = {"all_stock_roles": {"capacity_core": [
            {"code": BANK, "name": "样本银行"}, {"code": TECH, "name": "样本科技"},
            {"code": metal, "name": "样本金属"},
        ]}}
        cases = (
            ("仅观察：样本银行 600000，样本科技 600001。", [BANK, TECH], [], [BANK]),
            ("样本银行 600000，样本科技 600001，均禁止买入。", [BANK, TECH], [], [TECH]),
            ("异名银行 600000，异名科技 600001，均禁止买入。", [BANK, TECH], [], [TECH]),
            ("以下标的仅观察，禁止买入：\n- 样本银行 600000\n- 样本科技 600001", [BANK, TECH], [], []),
            ("以下标的仅观察，禁止买入：\n- 样本银行\n- 样本科技\n样本金属 600002，放量可跟踪。",
             [BANK, TECH, metal], [metal], []),
            ("**仅观察名单：**\n\n样本银行（600000）\n样本科技（600001）\n样本金属 600002，放量可跟踪。",
             [BANK, TECH, metal], [metal], []),
            ("### 仅观察名单\n- 样本银行\n- 样本科技\n### 可跟踪\n- 样本金属",
             [BANK, TECH, metal], [metal], []),
            ("样本银行 600000，仅观察。样本科技 600001，放量可跟踪。", [BANK, TECH], [TECH], [BANK]),
            ("样本银行仅观察，样本科技可跟踪。", [BANK, TECH], [TECH], [BANK]),
            ("仅观察：样本银行 600000，样本科技放量可跟踪（600001）。", [BANK, TECH], [TECH], [BANK]),
        )
        ranker = MQStockRanker({}, None, "offline")
        with (
            patch.multiple(daemon, BASE_DIR=self.root, DATA_DIR=self.root),
            patch.object(daemon, "market_time", return_value=NOW),
            patch.object(daemon, "_active_herd_for_awakening", return_value={}),
            patch("core.mq_stock_ranker.load_herd_signal", return_value={}),
            patch.object(ranker, "_cache_result"),
            patch.object(ranker, "_llm_rank") as model,
        ):
            for article, watch_codes, buy_codes, old_policy in cases:
                path = self.write("report.json", {
                    "date": "2026-12-15", "article": article,
                    "market_data": {"mainline_candidate_book": book},
                })
                with patch.object(evening_stock_source, "datetime", wraps=datetime) as clock:
                    clock.now.return_value = NOW - timedelta(minutes=1)
                    intel = build_evening_stock_source(path, expected_date="2026-12-15")
                for source, payload in (("current", intel), ("legacy", intel | {"no_buy_codes": old_policy})):
                    with self.subTest(article=article, source=source):
                        pool = daemon.get_watch_list(payload)
                        self.assertEqual(pool, watch_codes)
                        model.reset_mock()
                        model.return_value = {"buy_candidates": [{"code": code} for code in pool]}
                        data = daemon._build_rank_stock_data(
                            pool, quote_frame(pool, [10.0] * len(pool)), {}, evening_no_buy_codes(payload),
                        )
                        result = ranker.rank(pool, data, {}, {}, "")
                        self.assertEqual([row["code"] for row in result["buy_candidates"]], buy_codes)
                        if buy_codes:
                            self.assertEqual(model.call_args.args[0], buy_codes)
                        else:
                            model.assert_not_called()

    def test_e11_restriction_scope_survives_equivalent_block_layouts(self):
        headings = (
            "以下标的仅观察，禁止买入",
            "以下标的仅观察，禁止买入。",
            "以下标的仅观察，禁止买入：",
            "**仅观察名单**",
            "【禁止买入】",
            "## 仅观察 ##",
            "## 仅观察\n### 高位组",
            "仅观察\n--------",
        )
        layouts = (
            "- 样本银行\n- 样本科技",
            "1. 样本银行 (600000)\n２、`样本科技`（６００００１）",
            "样本银行（600000）\n样本科技（600001）",
            "样本银行（600000）：高位\n样本科技 — 波动偏大",
            "样本银行、样本科技",
            "600000、600001",
            "600000.SH\nSH.600001",
            "| 股票 | 风险 |\n| --- | --- |\n| 样本银行 | 相对样本金属位置较高 |\n| 样本科技 | 波动 |",
            "| 股票 |\n| --- |\n| 样本银行 |\n| 样本科技 |",
            "风险 | **证券简称** | **证券代码**\n:--- | --- | ---:\n"
            "高位 \\| 震荡 | 样本银行 | `600000`\n波动 | 样本科技 | 600001",
            "｜角色｜标的｜观察点｜\n｜观察｜样本银行｜高位｜\n｜观察｜样本科技｜波动｜",
        )
        endings = ("\n## 可跟踪\n- 样本金属", "\n样本金属 600002，放量可跟踪。")
        ranker = MQStockRanker({}, None, "offline")
        with (
            patch.multiple(daemon, BASE_DIR=self.root, DATA_DIR=self.root,
                           EVENING_STOCKS_PATH=self.root / "evening_review_stocks.json"),
            patch.object(daemon, "market_time", return_value=NOW),
            patch.object(daemon, "_active_herd_for_awakening", return_value={}),
            patch("core.mq_stock_ranker.load_herd_signal", return_value={}),
            patch.object(ranker, "_cache_result"),
            patch.object(ranker, "_llm_rank", return_value={
                "buy_candidates": [{"code": code} for code in (BANK, TECH, METAL)],
            }),
        ):
            for heading, layout, ending, gap in product(headings, layouts, endings, ("\n", "\n\n")):
                with self.subTest(heading=heading, layout=layout, ending=ending, gap=gap):
                    payload = self.evening_fixture(heading + gap + layout + ending)
                    pool = daemon.get_watch_list()
                    self.assertEqual(pool, [BANK, TECH, METAL])
                    self.assertEqual(payload["no_buy_codes"], [BANK, TECH])
                    for stored_policy in ([], [BANK], payload["no_buy_codes"]):
                        blocked = evening_no_buy_codes(payload | {"no_buy_codes": stored_policy})
                        data = daemon._build_rank_stock_data(pool, quote_frame(pool, (10, 11, 12)), {}, blocked)
                        result = ranker.rank(pool, data, {}, {}, "")
                        self.assertEqual([row["code"] for row in result["buy_candidates"]], [METAL])

    def test_e11_suffix_restriction_binds_all_members_across_reason_clauses(self):
        for separator, reason, directive in product(
            ("、", "，", ",", " / "),
            ("", "因波动过大，", "走势背离，风险升温，"),
            ("仅供观察", "均不得买入", "一律禁止买入"),
        ):
            with self.subTest(separator=separator, reason=reason, directive=directive):
                payload = self.evening_fixture(
                    f"样本银行（600000）{separator}样本科技（600001），{reason}{directive}；"
                    "样本金属（600002），放量可跟踪。",
                )
                self.assertEqual(payload["no_buy_codes"], [BANK, TECH])
                self.assertEqual(evening_no_buy_codes(payload | {"no_buy_codes": []}), {BANK, TECH})

    def test_e11_directive_in_table_header_expires_at_the_next_table(self):
        payload = self.evening_fixture(
            "风险 | 股票（仅观察） | 说明\n--- | --- | ---\n高位 | 样本银行、样本科技 | 参考样本金属\n\n"
            "股票 | 风险\n--- | ---\n样本金属 | 波动",
        )
        self.assertEqual(payload["no_buy_codes"], [BANK, TECH])
        self.assertEqual(evening_no_buy_codes(payload | {"no_buy_codes": []}), {BANK, TECH})

    def test_i01_evening_payload_requires_both_known_clocks_to_be_visible(self):
        self.write("target_stocks.json", [METAL])
        available_day = "2026-12-16"
        formats = (
            lambda stamp: stamp.isoformat(),
            lambda stamp: stamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            lambda stamp: stamp.replace(tzinfo=None).isoformat(sep=" "),
        )
        offsets = (-1_000_001, -1, 0, 1, 1_000_001)
        with (
            patch.multiple(daemon, BASE_DIR=self.root, DATA_DIR=self.root,
                           EVENING_STOCKS_PATH=self.root / "evening_review_stocks.json"),
            patch.object(daemon, "market_time", return_value=NOW.astimezone(timezone.utc)),
            patch.object(daemon, "_active_herd_for_awakening", return_value={}),
        ):
            for day, render, published_delta, created_delta in product(
                ("2026-12-14", "2026-12-15", available_day, "2026-12-17"), formats, offsets, offsets,
            ):
                with self.subTest(day=day, render=formats.index(render), published=published_delta, created=created_delta):
                    published = NOW + timedelta(microseconds=published_delta)
                    created = NOW + timedelta(microseconds=created_delta)
                    payload = self.evening_fixture(
                        "样本银行 600000，放量可跟踪。", day=day, published=render(published), created=created,
                    )
                    payload["generated_at"] = render(created)
                    self.write("evening_review_stocks.json", payload)
                    allowed = day in ("2026-12-15", available_day) and published_delta <= created_delta <= 0
                    expected = [BANK, METAL] if allowed else [METAL]
                    self.assertEqual(daemon.get_watch_list(), expected)
                    self.assertEqual(daemon.get_watch_list(payload), expected)

    def test_i01_missing_or_ambiguous_materialization_clock_fails_closed(self):
        self.write("target_stocks.json", [METAL])
        payload = self.evening_fixture("样本银行 600000。")
        invalid = (None, "", "09:59:59", "2026-12-16", "2026-12-32T09:59:59+08:00", True, ["2026-12-16"])
        with (
            patch.multiple(daemon, BASE_DIR=self.root, DATA_DIR=self.root,
                           EVENING_STOCKS_PATH=self.root / "evening_review_stocks.json"),
            patch.object(daemon, "market_time", return_value=NOW),
            patch.object(daemon, "_active_herd_for_awakening", return_value={}),
        ):
            for field, stamp in product(("generated_at", "evening_review_generated_at"), invalid):
                with self.subTest(field=field, stamp=stamp):
                    changed = payload | {field: stamp}
                    self.write("evening_review_stocks.json", changed)
                    expected = [BANK, METAL] if field == "evening_review_generated_at" and stamp is None else [METAL]
                    self.assertEqual(daemon.get_watch_list(), expected)
                    self.assertEqual(daemon.get_watch_list(changed), expected)

    def test_i01_real_writer_preserves_microseconds_and_legacy_second_precision(self):
        created = NOW - timedelta(microseconds=1)
        published = created - timedelta(microseconds=1)
        payload = self.evening_fixture("样本银行 600000。", published=published.isoformat(), created=created)
        self.assertEqual(payload["generated_at"], created.isoformat(timespec="microseconds"))
        legacy = payload | {"generated_at": created.strftime("%Y-%m-%d %H:%M:%S")}
        with (
            patch.multiple(daemon, BASE_DIR=self.root, DATA_DIR=self.root),
            patch.object(daemon, "_active_herd_for_awakening", return_value={}),
            patch.object(daemon, "market_time") as clock,
        ):
            for cutoff, new, old in (
                (published - timedelta(microseconds=1), [], []), (published, [], [BANK]),
                (created, [BANK], [BANK]),
            ):
                with self.subTest(cutoff=cutoff):
                    clock.return_value = cutoff
                    self.assertEqual(daemon.get_watch_list(payload), new)
                    self.assertEqual(daemon.get_watch_list(legacy), old)

    def test_i01_future_evening_artifact_contributes_no_daemon_context(self):
        self.write("target_stocks.json", [BANK])
        self.evening_fixture(
            "样本银行 600000，仅观察。", day="2026-12-16", published="2026-12-16 21:00:00",
            created=NOW.replace(hour=23, minute=30),
        )
        with (
            patch.multiple(daemon, BASE_DIR=self.root, DATA_DIR=self.root,
                           EVENING_STOCKS_PATH=self.root / "evening_review_stocks.json"),
            patch.object(daemon, "market_time", return_value=NOW),
            patch.object(daemon, "_active_herd_for_awakening", return_value={}),
            patch.object(daemon, "configure_logging"),
            patch.object(daemon, "twin_dynamic_sleep"),
            patch.object(daemon, "load_runtime_config", return_value={"ENABLE_REPORT_CONTEXT_FOR_INTRADAY": False}),
            patch.object(daemon, "create_llm_client"),
            patch.object(daemon, "fetch_history_batch", return_value={}),
            patch.object(daemon, "_run_cycles") as loop,
        ):
            daemon.run_daemon()
        loop.assert_called_once()
        context = loop.call_args.args[4]
        self.assertEqual(loop.call_args.args[6], [BANK])
        self.assertEqual(context["battle_plan"], "")
        self.assertEqual(context["evening_codes"], [])
        self.assertEqual(context["buy_policy"], BuyPolicy())

    def test_i01_legacy_hot_stocks_require_current_shanghai_session(self):
        self.write("target_stocks.json", [TECH])
        for raw, allowed in (
            ("2026-01-01", False), ("2026-12-15", False), (None, False), ("2026-02-30", False),
            ("2026-12-17", False), ("2026-12-16", True), ("2026-12-16T01:59:00+00:00", True),
            ("2026-12-16T02:01:00+00:00", False),
        ):
            with (
                self.subTest(date=raw),
                patch.multiple(daemon, BASE_DIR=self.root, DATA_DIR=self.root),
                patch.object(daemon, "market_time", return_value=NOW.astimezone(timezone.utc)),
                patch.object(daemon, "_active_herd_for_awakening", return_value={}),
            ):
                self.write("market_sentiment.json", {"date": raw, "hot_stocks": [BANK]})
                self.assertEqual(daemon.get_watch_list({}), [BANK, TECH] if allowed else [TECH])

    def test_e11_simulation_and_herd_cannot_dispatch_a_no_buy_stock_as_buy(self):
        history = pd.DataFrame({"close": [10.0] * 5, "volume": [2400] * 5})
        frame = quote_frame((BANK,), (10.0,))
        context = {"source_concepts": [], "battle_plan": "", "temperature": "", "sentiment": "",
                   "buy_policy": BuyPolicy(frozenset({BANK}))}
        handler = Mock(intended_positions={})
        handler.process_herd_signal.return_value = []
        handler.check_auto_exit.return_value = []
        with (
            patch.object(daemon, "DATA_DIR", self.root),
            patch.object(daemon, "market_time", return_value=NOW),
            patch.object(daemon, "get_provider", return_value=Mock(get_spot_snapshot=Mock(return_value=realtime(frame)))),
            patch.object(daemon, "_load_herd_signal", return_value={"signal": "ENTRY", "holding": [BANK]}),
            patch.object(daemon, "check_awakening", return_value=(True, ["放量"])),
            patch.object(daemon, "llm_intraday_think", return_value={
                "action": "BUY", "confidence": 99, "reason": "样本", "identity": "样本",
            }),
        ):
            daemon._run_cycles(
                None, "offline", {}, {}, context, {}, [BANK], {BANK: history}, {BANK: history},
                StockTrendAnalyzer(), handler, None, lambda: True, Mock(side_effect=[True, False]), lambda: 0,
            )
        self.assertEqual(handler.process_signal.call_args.kwargs["action"], "WAIT")
        handler.process_herd_signal.assert_not_called()
        self.assertFalse(handler.flush_pending_signals.call_args.kwargs["quote_check"](BANK))
        records = json.loads((self.root / "intraday_simulation.json").read_text(encoding="utf-8"))
        self.assertEqual(records[0]["simulated_decision"], "WAIT")

    def test_d03_rank_gates_absent_and_nonpositive_or_nonfinite_prices(self):
        invalid = [BANK, "600002", "600003", "600004", "600005", "600006"]
        frame = quote_frame([*invalid[:-1], TECH], [None, 0, float("nan"), float("inf"), True, 11])
        stocks = [*invalid, TECH]
        data = daemon._build_rank_stock_data(stocks, frame, {})
        ranker = MQStockRanker({}, None, "offline")
        self.assertEqual(ranker._prefilter(stocks, data, herd={}), [TECH])
        self.assertEqual(ranker._prefilter(stocks, {TECH: {"current_price": 11}}, herd={}), [TECH])
        self.assertEqual(ranker._prefilter(stocks, {TECH: {"current_price": 11, "stale": True}}, herd={}), [])
        self.assertEqual(daemon._extract_latest_prices(frame, stocks), {TECH: 11})
        self.assertTrue(all(data[code]["current_price"] is None for code in invalid))
        for unavailable in (None, frame.iloc[:0], frame.drop(columns="代码"), frame.drop(columns="最新价")):
            with self.subTest(columns=None if unavailable is None else list(unavailable)):
                data = daemon._build_rank_stock_data(stocks, unavailable, {})
                self.assertEqual(ranker._prefilter(stocks, data, herd={}), [])

    def test_d03_observations_and_mq_share_snapshot_freshness(self):
        frame = quote_frame()
        for metadata, fresh in (
            ({"stale": True, "provider": "cache"}, False),
            ({"as_of": ""}, False),
            ({"as_of": "2026-12-16"}, False),
            ({"as_of": "10:00:00"}, False),
            ({"as_of": "invalid"}, False),
            ({"as_of": "2026-12-15 14:59:00"}, False),
            ({"as_of": (NOW - timedelta(seconds=SPOT_CACHE_MAX_AGE_SEC)).isoformat()}, False),
            ({"as_of": (NOW + timedelta(seconds=1)).isoformat()}, False),
            ({"granularity": "daily"}, False),
            ({"as_of": (NOW - timedelta(seconds=1)).isoformat()}, True),
            ({}, True),
        ):
            with self.subTest(metadata=metadata):
                handler = Mock(intended_positions={BANK: {}})
                handler.process_herd_signal.return_value = []
                held_prices = []

                def auto_exit(fetch_prices):
                    held_prices.append(fetch_prices([BANK]))
                    return []

                handler.check_auto_exit.side_effect = auto_exit
                ranker = Mock()
                ranker.rank.return_value = {"buy_candidates": [], "hold_assessments": []}
                _, metrics = self.run_cycles([realtime(frame, **metadata)], handler=handler, ranker=ranker)
                self.assertEqual((metrics.call_count, ranker.rank.call_count), (2, 1) if fresh else (0, 0))
                self.assertEqual(held_prices, [{BANK: 10} if fresh else {}])

    def test_d03_fetch_latency_counts_against_source_quote_at_every_consumer(self):
        for source_age, latency in product((None, -1, 0, 298, 299, 299.999999, 300, 301), (0, 1, 2, 300)):
            with self.subTest(source_age=source_age, latency=latency):
                stamp = "" if source_age is None else (NOW - timedelta(seconds=source_age)).isoformat()
                handler = Mock(intended_positions={BANK: {}})
                handler.process_herd_signal.return_value = []
                exit_prices = []

                def auto_exit(fetch_prices):
                    exit_prices.append(fetch_prices([BANK]))
                    return []

                handler.check_auto_exit.side_effect = auto_exit
                ranker = Mock()
                ranker.rank.return_value = {"buy_candidates": [], "hold_assessments": []}
                _, metrics = self.run_cycles(
                    [realtime(quote_frame(), as_of=stamp)], handler=handler, ranker=ranker, fetch_delay=latency,
                )
                fresh = source_age is not None and 0 <= source_age + latency < 300 and latency < 300
                self.assertEqual((metrics.call_count, ranker.rank.call_count), (2, 1) if fresh else (0, 0))
                self.assertEqual(exit_prices, [{BANK: 10} if fresh else {}])

    def test_x03_timeout_and_recovery_each_have_one_service_summary(self):
        unavailable = ProviderResult(False, None, "sina", error_code=DataErrorCode.DATA_TIMEOUT)
        logs, _ = self.run_cycles([TimeoutError("offline timeout"), unavailable, realtime(quote_frame(prices=(0, 11)))])
        rounds = [line.split("轮询 #", 1)[1] for line in logs if "轮询 #" in line]
        self.assertEqual(len(rounds), 3)
        for index in (0, 1):
            self.assertTrue(rounds[index].startswith(f"{index + 1}: 2 只监控, 0 只行情匹配, 0 只完成计算"))
            self.assertIn("DATA_TIMEOUT", rounds[index])
        self.assertTrue(rounds[2].startswith("3: 2 只监控, 1 只行情匹配"))


if __name__ == "__main__":
    unittest.main()
