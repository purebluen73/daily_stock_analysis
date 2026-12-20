import datetime as dt
import io
import json
import logging
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from itertools import permutations, product
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd

import evening_review as review
from core.data_provider import ProviderResult
from core.trading_calendar import CN_MARKET_HOLIDAYS, MARKET_TZ, supported_years
from test_evening_time_boundaries import Clock


LOGGER = logging.getLogger(__name__)
DAY = dt.date(2026, 12, 15)
CLOSE = f"{DAY}T15:00:00+08:00"
EVENING = dt.datetime.combine(DAY, dt.time(21), MARKET_TZ)
ANCHORS = tuple(f"30000{index}" for index in range(1, 6))
CONTROL = "300006"
ATTRIBUTION = "创业板权重股贡献"


def make_spots(moves, columns=("代码", "最新价", "涨跌幅", "换手率")):
    return pd.DataFrame(
        [(code, 10, move, 7) for code, move in moves.items()], columns=columns, dtype=object,
    )


def tencent_quote(symbol, move, stamp="20261215150000"):
    fields = [""] * 45
    fields[1], fields[2], fields[3], fields[30], fields[32] = "样本", symbol[-6:], "10", stamp, str(move)
    return f'v_{symbol}="' + "~".join(fields) + '";'


class EveningRoundFiveProperties(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(review.dt, "datetime", Clock))
        self.enterContext(patch.object(Clock, "instant", EVENING))
        self.enterContext(patch.object(review, "MIN_SPOT_TOTAL", 1))
        self.enterContext(patch.object(review.theme_registry, "load", return_value={}))
        self.provider = self.enterContext(patch.object(review, "get_provider")).return_value
        self.provider.get_gem_anchor_weights.return_value = SimpleNamespace(
            ok=True, data={"weights": dict.fromkeys((*ANCHORS, CONTROL), 1.0)},
        )

    def test_every_subset_of_five_components_discloses_exact_missing_weight(self):
        for source, moves in product(
            ("spot_provider_sina", "spot_tencent", "spot_em"), product((None, 0), repeat=len(ANCHORS)),
        ):
            with self.subTest(source=source, moves=moves):
                known_zeros = moves.count(0)
                frame = make_spots(dict(zip(ANCHORS, moves)) | {CONTROL: 3})
                spot = review.parse_spot_dataframe(frame, source, DAY)
                result = review._identify_gem_anchors(spot["spot_lookup"], 1, LOGGER, today=DAY)
                self.assertEqual((spot["flat"], spot["total"]), (known_zeros, known_zeros + 1))
                self.assertEqual(result["缺失权重%"], len(ANCHORS) - known_zeros)
                self.assertEqual((result["合计贡献pct"], result["残差pp"]), (0.03, 0.97))

    def test_snapshot_fields_follow_semantics_across_every_column_order(self):
        schemas = (
            ("代码", "最新价", "涨跌幅", "换手率"),
            ("证券代码", "最新价格", "涨跌幅(%)", "换手率%"),
            ("code", "latest_price", " CHANGE_PCT ", "turnover_rate"),
        )
        missing = (None, pd.NA, float("nan"), float("inf"), "", "  ", "--", "N/A", False, np.bool_(True))
        cases = [(value, None) for value in missing] + [(0, 0), ("0.0", 0), ("-1.2", -1.2), ("4.5", 4.5)]
        for columns, (value, expected) in product(schemas, cases):
            frame = make_spots({ANCHORS[0]: value, CONTROL: 3}, columns)
            for order in permutations(columns):
                with self.subTest(value=value, order=order):
                    spot = review.parse_spot_dataframe(frame[list(order)], "spot_em", DAY)
                    self.assertEqual(spot["spot_lookup"][ANCHORS[0]]["change_pct"], expected)
                    self.assertEqual(spot["flat"], int(expected == 0))
        with self.assertRaises(KeyError):
            review.parse_spot_dataframe(make_spots({CONTROL: 3}).rename(columns={"涨跌幅": "备注"}), "spot_em", DAY)

    def test_tencent_keeps_unavailable_moves_out_of_coverage_and_expired_rows_out_of_evidence(self):
        codes = [f"3000{number:02d}" for number in range(1, 11)]
        universe = {code: {"name": "样本"} for code in codes}
        for absent_move, obsolete in product((False, True), (None, "20261215145459", "20261215210001")):
            def quotes(symbols):
                return "\n".join(tencent_quote(
                    symbol, "--" if absent_move and symbol.endswith(codes[0]) else "0",
                    obsolete if obsolete and symbol.endswith(codes[1]) else "20261215150000",
                ) for symbol in symbols)

            with self.subTest(absent_move=absent_move, obsolete=obsolete), patch.object(review, "_tencent_quotes", quotes):
                if absent_move and obsolete:
                    with self.assertRaisesRegex(RuntimeError, "coverage too low"):
                        review.fetch_tencent_spot_snapshot({"spot_lookup": universe}, DAY)
                    continue
                frame, source = review.fetch_tencent_spot_snapshot({"spot_lookup": universe}, DAY)
                spot = review.parse_spot_dataframe(frame, source, DAY)
                self.assertEqual(spot["flat"], 10 - int(absent_move) - int(bool(obsolete)))
                self.assertEqual(codes[0] in spot["spot_lookup"], not absent_move)
                self.assertEqual(codes[1] in spot["spot_lookup"], obsolete is None)
                self.provider.get_gem_anchor_weights.return_value.data = {"weights": dict.fromkeys(codes, 1.0)}
                anchors = review._identify_gem_anchors(spot["spot_lookup"], 0, LOGGER, today=DAY)
                self.assertEqual(anchors["缺失权重%"], int(absent_move) + int(bool(obsolete)))

    def test_calendar_uses_all_supported_days_and_rejects_future_or_unsupported_date(self):
        for year in supported_years():
            first = dt.date(year, 1, 1)
            day_count = (dt.date(year + 1, 1, 1) - first).days
            for offset in range(day_count):
                day = first + dt.timedelta(days=offset)
                checked = dt.datetime.combine(day, dt.time(21), MARKET_TZ)
                with self.subTest(day=day):
                    if day.weekday() >= 5 or day in CN_MARKET_HOLIDAYS:
                        with self.assertRaises(RuntimeError):
                            review._quote_window(day, checked)
                    else:
                        self.assertEqual(review._quote_window(day, checked)[0].date(), day)
        unsupported = dt.date(max(supported_years()) + 1, 1, 4)
        with self.assertRaises(RuntimeError):
            review._quote_window(unsupported, dt.datetime.combine(unsupported, dt.time(21), MARKET_TZ))
        for day in (dt.date(2026, 10, 1), dt.date(2026, 12, 13), dt.date(2026, 12, 16), dt.date(2027, 1, 4)):
            with (
                self.subTest(cli_day=day),
                patch.object(sys, "argv", ["evening_review.py", "--dry-run", "--date", str(day)]),
                patch.object(review, "setup_logger", return_value=LOGGER) as logger,
                patch.object(review, "load_runtime_config", side_effect=AssertionError("closed session")) as config,
            ):
                self.assertEqual(review.main(), 1)
                config.assert_not_called()
                logger.assert_not_called()
                with self.assertRaises(RuntimeError):
                    review.build_user_prompt({"date": str(day)}, {}, LOGGER)

    def test_no_component_observation_has_no_contribution_or_residual(self):
        for index_move in (None, 0, 1, -1):
            with self.subTest(index_move=index_move):
                result = review._identify_gem_anchors({}, index_move, LOGGER, today=DAY)
                self.assertEqual(result["缺失权重%"], 6)
                self.assertIsNone(result["合计贡献pct"])
                self.assertIsNone(result["残差pp"])
                self.assertNotIn("解释度%", result)
        self.provider.get_gem_anchor_weights.return_value.data["weights"] = {ANCHORS[0]: 0.001, CONTROL: 1}
        result = review._identify_gem_anchors({CONTROL: {"change_pct": 0}}, 1, LOGGER, today=DAY)
        self.assertEqual(result["缺失权重%"], 0.001)
        self.assertEqual(result["合计贡献pct"], 0)

    def test_cli_discloses_the_same_evidence_in_prompt_archive_and_markdown(self):
        report = (
            '{"title":"盘面分歧","emotion":"分歧","emotion_phase":"稳定","bias":"观望","position_pct":25}\n'
            "## 盘面定调\n成交额缩量，日内分歧。\n\n## 题材强度\n前排有承接，板块仍需确认。\n\n"
            "## 明日观察\n- [ ] 观察缩量后的承接。\n\n## 应对策略\n**仓位**：25%。承接失败时缩仓。"
        )
        index = {"quote_time": CLOSE, "turnover_total": 300, "indices": {
            "SH000001": {"price": 3100, "amount": 100}, "SZ399001": {"price": 11000, "amount": 200},
            "SZ399006": {"price": 2000, "change_pct": 1},
        }}
        concepts = [{"name": f"样本方向{number}", "change_pct": 1} for number in range(review.MIN_CONCEPT_COUNT)]
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with (
                patch.multiple(review, CACHE_FILE=root / "cache.json", EVENING_REVIEW_REPORTS_DIR=root),
                patch.object(sys, "argv", ["evening_review.py", "--dry-run", "--date", str(DAY), "--quality-gate-mode", "OFF"]),
                patch.object(review, "setup_logger", return_value=LOGGER),
                patch.object(review, "load_runtime_config", return_value={
                    "LLM_BASE_URL": "https://example.invalid", "LLM_API_KEY": "test", "LLM_MODEL": "fixture",
                }),
                patch.object(review, "collect_index_data", return_value=index),
                patch.object(review, "collect_concept_snapshot", return_value=review.ConceptSnapshot(pd.Timestamp(EVENING), concepts)),
                patch.object(review, "fetch_mx_demon_stocks", return_value=([], {})),
                patch.object(review, "retry_fetch", side_effect=lambda step, source, logger, fetcher: fetcher()),
                patch.object(review, "build_mainline_candidate_book", return_value={}) as score,
                patch.object(review, "load_review_boost_context", return_value=""),
                patch.object(review, "OpenAI"),
                patch.object(review, "call_llm", return_value=report) as model,
                patch.object(review.theme_registry, "save"),
                patch("core.rotation_pool_b.update_rotation_pool_b_from_report", return_value={}) as pool,
                redirect_stdout(io.StringIO()),
            ):
                weights = self.provider.get_gem_anchor_weights
                for mode, missing, message in (
                    ("partial", 5, "样本内缺失权重 5%"), ("all", 6, "无有效成分涨跌幅"),
                    ("flat", 0, "样本内缺失权重 0%"), ("no index move", 5, "创业板指涨跌幅暂缺"),
                    ("no index", None, "RUN_QUALITY=DEGRADED_DEFENSE"),
                    ("no turnover", None, "RUN_QUALITY=DEGRADED_DEFENSE"),
                    ("no weights", None, "权重数据暂缺"),
                ):
                    with self.subTest(mode=mode), patch.dict(index["indices"]):
                        frame = make_spots(dict.fromkeys(ANCHORS, 0 if mode == "flat" else None) | {
                            CONTROL: None if mode == "all" else 3, "600001": 1,
                        }).assign(quote_time=CLOSE)
                        self.provider.get_spot_snapshot.return_value = ProviderResult(True, frame, "sina")
                        if mode == "no weights":
                            weights.return_value = SimpleNamespace(ok=False, error_code="DATA_EMPTY", data=None)
                        if mode == "no index":
                            del index["indices"]["SZ399006"]
                        elif mode == "no turnover":
                            index["indices"]["SZ399001"] = {"price": 11000}
                        elif mode == "no index move":
                            index["indices"]["SZ399006"] = {"price": 2000}
                        weights.reset_mock()
                        model.reset_mock()
                        score.reset_mock()
                        pool.reset_mock()
                        cache_before = review.CACHE_FILE.read_bytes() if mode in {"no index", "no turnover"} else None
                        self.assertEqual(review.main(), 0)
                        artifact = json.loads((root / f"{DAY}.json").read_bytes())
                        markdown = (root / f"evening_review_{DAY}.md").read_text(encoding="utf-8")
                        if cache_before is not None:
                            self.assertIs(artifact["eval_eligible"], False)
                            self.assertEqual(artifact["meta"]["position_pct"], 0)
                            self.assertIn(message, markdown)
                            self.assertEqual(review.CACHE_FILE.read_bytes(), cache_before)
                            for consumer in (weights, model, score, pool):
                                consumer.assert_not_called()
                            continue
                        weights.assert_called_once()
                        evidence = json.JSONDecoder().raw_decode(model.call_args.args[2])[0]
                        attribution = artifact["market_data"]["gem_anchor_attribution"]
                        self.assertEqual(attribution, evidence.get(ATTRIBUTION))
                        if missing is not None:
                            self.assertEqual(attribution["缺失权重%"], missing)
                        else:
                            self.assertIn("权重数据暂缺", json.dumps(evidence, ensure_ascii=False))
                        self.assertIn(message, markdown)
                        self.assertNotIn("样本内缺失权重", artifact["article"])

                before = {path.name: path.read_bytes() for path in root.iterdir() if path.is_file()}
                index["quote_time"] = "2026-12-16T15:00:00+08:00"
                model.reset_mock()
                score.reset_mock()
                weights.reset_mock()
                self.assertEqual(review.main(), 1)
                model.assert_not_called()
                score.assert_not_called()
                weights.assert_not_called()
                self.assertEqual({path.name: path.read_bytes() for path in root.iterdir() if path.is_file()}, before)

                Clock.instant = dt.datetime.combine(DAY, dt.time(14), MARKET_TZ)
                index["quote_time"] = "2026-12-15T13:55:01+08:00"
                self.provider.get_spot_snapshot.return_value = ProviderResult(
                    True, make_spots({CONTROL: 3}).assign(quote_time=index["quote_time"]), "sina",
                )

                def cross_cutoff(**_):
                    Clock.instant += dt.timedelta(seconds=1)
                    return {}

                score.side_effect = cross_cutoff
                self.assertEqual(review.main(), 1)
                score.assert_called_once()
                model.assert_not_called()
                self.assertEqual({path.name: path.read_bytes() for path in root.iterdir() if path.is_file()}, before)
