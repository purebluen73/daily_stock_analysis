"""Seeded, offline regression properties for the evening review pipeline."""

import datetime as dt
import io
import json
import logging
import math
import os
import random
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd

import evening_review as review
from core import evening_candidate_book as candidate_book
from core import evening_stock_source as stock_source
from core.evening_candidate_book import CandidateFeatures, _item_from_feature, normalize_code
from core.evening_candidate_params import FEATURE_TURNOVER_YI_MIN, MAX_HISTORY_CODES, MAX_PROMPT_ROLE_ITEMS
from core.price_limit import is_limit_down, is_limit_up
from tools.evening_review_quality_gate import (
    REQUIRED_SECTIONS,
    WEAK_MARKET_MAX_STOCKS,
    analyze_text,
    clean_article,
    load_config,
)


LOGGER = logging.getLogger(__name__)
LOGGER.addHandler(logging.NullHandler())
LOGGER.propagate = False
CONFIG = load_config()
ROUNDS = 128
SECTIONS = {
    "盘面定调": "成交额缩量，日内分歧。",
    "题材强度": "前排有承接，板块仍需确认。",
    "明日观察": "- [ ] 观察缩量后的承接。",
    "应对策略": "**仓位**：25%。承接失败时缩仓。",
}


def report(sections=SECTIONS):
    return "\n\n".join(f"## {title}\n{body}" for title, body in sections.items())


def inspect(text, **kwargs):
    return analyze_text(
        text, list(REQUIRED_SECTIONS), WEAK_MARKET_MAX_STOCKS, CONFIG["banned_phrases"],
        CONFIG["weak_market_markers"], set(CONFIG["non_stock_upper_tokens"]), set(CONFIG["stock_whitelist"]),
        **kwargs,
    )


def stock_rows(codes):
    return "\n".join(f"| 弹性先锋 | 样本{code}股({code}) | 承接确认 |" for code in codes)


class EveningInvariantTests(unittest.TestCase):
    def test_code_idempotence_and_board_limit_boundaries(self):
        # 8b2989b: compare each stock against its board's own calibrated limit.
        rng = random.Random(82989)
        boards = ((("000", "002", "600", "603"), 10.0), (("300", "301", "302", "688", "689"), 20.0),
                  (("430", "830", "920"), 30.0))
        wrappers = ("{}", " sh{} ", "\tsz{} ", " BJ{} ", " {}.SZ ", "{}.SH", "{}.bj")
        normalizers = (review.norm_code, normalize_code, stock_source.normalize_code)
        for raw, expected in (("600519.SH", "600519"), ("SH600519", "600519"), ("bj920001", "920001")):
            for normalize in normalizers:
                self.assertEqual(normalize(raw), expected)
        for sample in range(ROUNDS):
            self.assertTrue(candidate_book._is_20cm_capable(f" 92{rng.randrange(10000):04d}.BJ "))
            self.assertTrue(candidate_book._is_20cm_capable(f"sz302{rng.randrange(1000):03d}"))
            for prefixes, limit in boards:
                code = rng.choice(prefixes) + f"{rng.randrange(1000):03d}"
                with self.subTest(sample=sample, code=code):
                    for normalize in normalizers:
                        for pattern in wrappers:
                            self.assertEqual(normalize(pattern.format(code)), code)
                            self.assertEqual(normalize(normalize(pattern.format(code))), code)
                        self.assertEqual(normalize(f"X{code}X"), "")
                    self.assertEqual(candidate_book._is_20cm_capable(code), limit >= 20)
                    boundary = limit - 0.5
                    for move, expected in ((boundary, True), (math.nextafter(boundary, 0.0), False)):
                        self.assertEqual(is_limit_up(move, code, "样本"), expected)
                        self.assertEqual(is_limit_down(-move, code, "样本"), expected)
                        features = _item_from_feature(
                            CandidateFeatures(code, "样本", "主题", change_pct=move), "elastic_leader", [],
                        )["features"]
                        self.assertEqual(features["limit_pct"], limit)
                        self.assertEqual(features["limit_up"], expected)
                        self.assertEqual(features["normalized_change_to_limit"], round(move / limit, 4))

    def test_quality_gate_rejects_every_single_mutation(self):
        rng = random.Random(73452)
        for sample in range(ROUNDS):
            sections = {**SECTIONS, "盘面定调": f"成交额{rng.randrange(200, 9000)}亿元，红盘占比回升。"}
            clean = report(sections)
            with self.subTest(sample=sample):
                self.assertTrue(inspect(clean)["passed"])
                for phrase in CONFIG["banned_phrases"]:
                    result = inspect(f"{clean}\n{phrase}")
                    self.assertFalse(result["passed"])
                    self.assertIn(phrase, result["banned_phrase_hits"])
                for title in ("明日观察", "明天怎么看"):
                    for question in ("?", "？"):
                        text = clean.replace("## 明日观察", f"## {title}{question}")
                        result = inspect(text)
                        self.assertFalse(result["passed"])
                        self.assertEqual(result["question_count"], 1)
                        self.assertEqual(result["missing_sections"], [])
                        self.assertIn("明日观察", result["seen_sections"])
                        self.assertTrue(inspect(clean_article(text, CONFIG))["passed"])
                for title in REQUIRED_SECTIONS:
                    result = inspect(clean.replace(f"## {title}\n", "", 1))
                    self.assertFalse(result["passed"])
                    self.assertEqual(result["missing_sections"], [title])
                codes = rng.sample(range(600000, 610000), rng.randrange(19, 29))
                weak = {**sections, "盘面定调": rng.choice(CONFIG["weak_market_markers"]),
                        "题材强度": stock_rows(codes)}
                self.assertFalse(inspect(report(weak))["passed"])
                weak["题材强度"] = stock_rows(codes[:18])
                self.assertTrue(inspect(report(weak))["passed"])

    def test_candidate_budget_and_compatibility_dedup_share_the_stock_identity(self):
        rng = random.Random(920302)
        provider = SimpleNamespace(fetch_hist=lambda *args: SimpleNamespace(ok=False))
        with (
            patch.object(candidate_book, "_theme_registry_lookup", return_value={}),
            patch.object(candidate_book.report_context_store, "load_report_context", return_value={}),
        ):
            for sample in range(ROUNDS):
                cap = MAX_HISTORY_CODES if sample == 0 else rng.randrange(2, 12)
                codes = [str(code) for code in rng.sample(range(600000, 610000), cap + 3)]
                leader, first = codes[:2]
                spot = {
                    f"SH{code}": {"turnover_amount": 17.5, "float_cap": 88, "turnover_rate": 12.3}
                    for code in (leader, first)
                }
                demons = [{"code": f"{first}.SH", "source_branches": ["limit_up_streak"]}]
                demons.extend({"code": f"sh{code}"} for code in codes[2:])
                demons.extend((
                    {"code": f"SH{first}", "source_branches": ["recent_limit_up", "limit_up_streak"]},
                    {"code": f"{leader}.SH"},
                ))
                with self.subTest(sample=sample, cap=cap), patch.object(candidate_book, "MAX_HISTORY_CODES", cap):
                    book = candidate_book.build_mainline_candidate_book(
                        market_date="2026-07-28",
                        concepts=[{"name": "主题", "top_gainers": [{"code": f"{leader}.SH"}]}],
                        demon_stocks=demons, spot_lookup=spot, logger=LOGGER, provider=provider,
                    )
                    self.assertEqual(book["diagnostics"]["candidate_count"], cap)
                    self.assertEqual(book["diagnostics"]["demon_count"], cap)
                    self.assertEqual(book["diagnostics"]["market_snapshot_rows"], 2)
                    compatibility = book["compatibility"]["demon_stocks"]
                    self.assertEqual(
                        [row["code"] for row in compatibility], (codes[1:cap] + [leader])[:MAX_PROMPT_ROLE_ITEMS],
                    )
                    self.assertEqual(compatibility[0]["source_branches"], ["limit_up_streak", "recent_limit_up"])
                    features = {row["code"]: row["features"] for row in book["all_stock_roles"]["emotion_dragon"]}
                    for code in (leader, first):
                        self.assertEqual(features[code]["turnover_amount"], 17.5)
                        self.assertEqual(features[code]["float_cap"], 88)
                        self.assertEqual(features[code]["turnover_rate"], 12.3)

    def test_spot_turnover_uses_provider_units_at_the_capacity_threshold(self):
        rng = random.Random(1481)
        threshold = round(FEATURE_TURNOVER_YI_MIN * 100_000_000)
        amounts = [0, 990_000, threshold - 1, threshold, threshold + 1]
        amounts.extend(rng.randrange(4_000_000_000) for _ in range(ROUNDS - len(amounts)))
        rows = [
            {"代码": f"{600000 + i}.SH", "名称": "样本", "最新价": 10.3, "涨跌幅": 3.0, "成交额": yuan}
            for i, yuan in enumerate(amounts)
        ]
        with patch.object(review, "MIN_SPOT_TOTAL", 1):
            eastmoney = review.parse_spot_dataframe(pd.DataFrame(rows), "spot_em")["spot_lookup"]
            normalized = pd.DataFrame([{**row, "成交额": row["成交额"] / 1e8} for row in rows])
            sina = review.parse_spot_dataframe(normalized, "spot_provider_sina")["spot_lookup"]
            tencent = review.parse_spot_dataframe(normalized, "spot_tencent")["spot_lookup"]
        for i, yuan in enumerate(amounts):
            code = str(600000 + i)
            with self.subTest(code=code, yuan=yuan):
                turnover = eastmoney[code]["turnover_amount"]
                self.assertEqual(turnover, yuan / 1e8)
                self.assertEqual(turnover, sina[code]["turnover_amount"])
                self.assertEqual(turnover, tencent[code]["turnover_amount"])
                roles = candidate_book._assign_roles(
                    CandidateFeatures(code, "样本", "主题", pos40_pct=80, turnover_amount=turnover), set(),
                )
                self.assertEqual(any(role == "capacity_core" for role, _ in roles), yuan >= threshold)

    def test_mx_branch_coverage_keeps_json_object_type_and_actual_source(self):
        rng = random.Random(910)
        self.assertEqual(review.REVIEW_META_SCHEMA["mx_branch_coverage"]["type"], "dict")
        raw_meta = {"emotion": "正常", "emotion_phase": "稳定", "bias": "观望", "position_pct": 25}
        boost = review._parse_boost_context("")
        for sample in range(ROUNDS):
            coverage = {
                "limit_up_streak": {"executed": True, "row_count": rng.randrange(100), "error": None},
                "recent_limit_up": {"executed": False, "row_count": 0, "error": f"样本{sample}"},
            }
            with self.subTest(sample=sample):
                candidate = {"mx_branch_coverage": coverage}
                normalized = review.normalize_review_meta(candidate, LOGGER, "property", False)
                self.assertEqual(normalized, candidate)
                self.assertEqual(json.loads(json.dumps(normalized)), candidate)
                invalid = {"mx_branch_coverage": repr(coverage)}
                self.assertNotIn("mx_branch_coverage", review.normalize_review_meta(invalid, LOGGER, "property", False))
                final, _ = review.finalize_review(
                    {"mx_branch_coverage": coverage}, {**raw_meta, "mx_branch_coverage": {}},
                    report(), boost, "OFF", LOGGER, {},
                )
                self.assertEqual(final["mx_branch_coverage"], coverage)

    def test_output_cleaner_converges_and_is_idempotent(self):
        # 13e44ea: leakage, heading discipline, cross-section aliases, and visible demon prices.
        rng = random.Random(1344)
        for sample in range(ROUNDS):
            codes = rng.sample(range(600000, 610000), rng.randrange(19, 28))
            repeated = codes[0]
            sections = {
                **SECTIONS,
                "盘面定调": f"{rng.choice(CONFIG['weak_market_markers'])}，{rng.choice(CONFIG['banned_phrases'])}？",
                "题材强度": stock_rows(codes),
                "明日观察": f"- 样本{repeated}股、sh{repeated}\n系统提供的数据注入？",
                "应对策略": f"| 妖股 | 样本{repeated}股 | entry=8.25；止损价：7.90 |",
            }
            missing = rng.choice(REQUIRED_SECTIONS)
            del sections[missing]
            noisy = report(sections)
            with self.subTest(sample=sample, missing=missing):
                self.assertFalse(inspect(noisy)["passed"])
                result = clean_article(noisy, CONFIG, section_fallbacks=SECTIONS, weak_market=True)
                inspection = inspect(result, weak_market=True)
                self.assertTrue(inspection["passed"], inspection["failures"])
                self.assertLessEqual(inspection["unique_stock_count"], WEAK_MARKET_MAX_STOCKS)
                self.assertNotIn("entry", result)
                self.assertNotIn("止损价", result)
                self.assertNotIn("数据注入", result)
                self.assertEqual(clean_article(result, CONFIG, section_fallbacks=SECTIONS, weak_market=True), result)

    def test_freshness_and_cross_source_identity(self):
        # 2e6bf88 / b2b87d9: touching an old report cannot replace the current handoff.
        rng = random.Random(268879)
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for sample in range(ROUNDS):
                current = dt.date(2026, 1, 1) + dt.timedelta(days=sample * 3)
                earlier = current - dt.timedelta(days=rng.randrange(1, 3))
                codes = [f"{code:06d}" for code in rng.sample(range(600000, 690000), 4)]
                rows = [{"name": f"样本{idx}股", "code": code} for idx, code in enumerate(codes)]
                duplicate = {**rows[0], "code": " sh" + codes[0] + " "}
                payload = {
                    "date": current.isoformat(),
                    "meta": {"demon_stocks": [duplicate]},
                    "market_data": {"mainline_candidate_book": {"all_stock_roles": {
                        "capacity_core": rows, "elastic_leader": [{**duplicate, "code": f"{codes[0]}.SH"}],
                    }}},
                }
                old_path = root / f"{earlier}.json"
                latest_path = root / f"{current}.json"
                destination = root / "stocks.json"
                latest_path.write_text(json.dumps(payload), encoding="utf-8")
                old_path.write_text(json.dumps({**payload, "date": earlier.isoformat()}), encoding="utf-8")
                mtime = latest_path.stat().st_mtime_ns + 1_000_000_000
                os.utime(old_path, ns=(mtime, mtime))
                with self.subTest(sample=sample):
                    self.assertEqual(stock_source.latest_evening_review_path(root), latest_path)
                    with self.assertRaisesRegex(ValueError, "source_date mismatch"):
                        stock_source.write_evening_stock_source(old_path, destination, current.isoformat())
                    self.assertFalse(destination.exists())
                    with patch.object(stock_source, "latest_evening_review_path", return_value=latest_path), \
                         patch.object(stock_source, "_today_str", return_value=current.isoformat()):
                        result = stock_source.build_evening_stock_source()
                    self.assertEqual(result["codes"], codes)
                    self.assertEqual(list(result["stock_roles"]), codes)
                    self.assertEqual(
                        [item["role"] for item in result["stock_roles"][codes[0]]["additional_roles"]],
                        ["elastic_leader", "emotion_dragon"],
                    )
                    payload["article"] = f"| 容量核心 | {rows[0]['name']} | 延续 |\n| 情绪龙 | {rows[0]['name']} | 承接 |"
                    latest_path.write_text(json.dumps(payload), encoding="utf-8")
                    self.assertEqual(stock_source.build_evening_stock_source(latest_path)["codes"], codes[:1])
                    payload["article"] = f"- 代码：{codes[1]}.SH"
                    latest_path.write_text(json.dumps(payload), encoding="utf-8")
                    self.assertEqual(stock_source.build_evening_stock_source(latest_path)["codes"], codes[1:2])
                latest_path.unlink()
                old_path.unlink()

    def test_explicit_table_avoidance_cannot_enter_next_day_stock_source(self):
        rng = random.Random(2906)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "2026-07-28.json"
            for sample in range(ROUNDS):
                avoided, watched, reserve = map(str, rng.sample(range(600000, 610000), 3))
                phrase = ("坚决回避", "回避不看", "退潮回避")[sample % 3]
                watched_name = "样本科技"
                avoided_name = "样本科技集团"
                stock_cell = (f"{avoided_name}({avoided}.SH)", f"SH{avoided}", avoided_name)[(sample // 3) % 3]
                header = "| 角色 | 股票 | 观察点 | 风险/熔断 |"
                avoid_row = f"| 观察 | {stock_cell} | 缩量 | **{phrase}** |"
                keep_row = f"| 观察 | {watched_name} | 跟随修复 | 后排优先回避 |"
                if sample % 4 == 0:
                    header = "| 股票 | 观察点 | 风险/熔断 |"
                    avoid_row = f"| {stock_cell} | 缩量 | **{phrase}** |"
                    keep_row = f"| {watched_name} | 跟随修复 | 后排优先回避 |"
                payload = {
                    "date": path.stem,
                    "article": "\n".join((header, avoid_row, keep_row, f"{avoided_name}与{watched_name}的强度对比。")),
                    "meta": {"demon_stocks": [{"code": f"sh{avoided}", "name": avoided_name}]},
                    "market_data": {
                        "spot_data": {"spot_lookup": {watched: {"name": watched_name}, avoided: {"name": avoided_name}}},
                        "mainline_candidate_book": {"all_stock_roles": {"capacity_core": [
                            {"code": f"{avoided}.SH", "name": avoided_name},
                            {"code": reserve, "name": "未提及样本"},
                        ]}},
                    },
                }
                with self.subTest(sample=sample, phrase=phrase):
                    path.write_text(json.dumps(payload), encoding="utf-8")
                    result = stock_source.build_evening_stock_source(path)
                    self.assertEqual(result["codes"], [watched])
                    self.assertEqual(set(result["stock_roles"]), {watched})
                    payload["article"] = "\n".join((header, avoid_row))
                    path.write_text(json.dumps(payload), encoding="utf-8")
                    excluded = stock_source.build_evening_stock_source(path)
                    self.assertEqual(excluded["codes"], [])
                    self.assertEqual(excluded["meta"]["candidate_scope"], "article_text_mentions")

    def test_retrospective_labels_never_enter_forward_prompt_or_outlook(self):
        # 98cbc11: keep outcome labels and method corrections on different paths.
        rng = random.Random(9811)
        market = {"date": "2026-07-28", "concepts": [{"name": "当日方向"}]}
        template = {
            "direction": "当日方向", "role": "主线", "outlook": "延续", "thesis": "当前成交与梯队支持延续",
            "confirmation": "首排回流", "invalidation": "板块走弱",
        }
        meta = {"emotion": "正常", "emotion_phase": "稳定", "bias": "观望", "position_pct": 25,
                "mainline_outlook": [template]}
        for sample in range(ROUNDS):
            label = f"回顾专用{rng.randrange(10**8, 10**9)}"
            context = json.dumps({"theme_hits": [{"theme": label}], "theme_misses": [{"theme": label}],
                                  "bias_patterns": [f"{label} 承接"]})
            with self.subTest(sample=sample):
                prompt, _ = review.build_user_prompt(market, review_boost_context=context, logger=LOGGER)
                self.assertNotIn(label, prompt)
                boost = review._parse_boost_context(context)
                self.assertEqual(boost["methods"], [review.BOOST_METHODS[1][1]])
                clean, _ = review.finalize_review(market, meta, report(), boost, "OFF", LOGGER, {})
                self.assertEqual(clean["mainline_outlook"], [template])
                with self.assertRaisesRegex(ValueError, "valid current-market direction"):
                    review.finalize_review(
                        market, {**meta, "mainline_outlook": [{**template, "thesis": "由T+1遗漏自动晋级"}]},
                        report(), boost, "OFF", LOGGER, {},
                    )

    def test_mx_demon_count_uses_latest_dated_column_and_discards_trade_fields(self):
        # d5793b3: supplier date wins over legacy count, and model prices never survive.
        rng = random.Random(5793)
        for sample in range(ROUNDS):
            limit = rng.randrange(10)
            row = {"LIMIT_UP_DAYS{2026-07-01}": 29, "LIMIT_UP_DAYS{2026-07-02}": str(limit), "连板数": 36}
            with self.subTest(sample=sample):
                self.assertEqual(review._pick_limit_up_count(row, LOGGER), limit)
                row["LIMIT_UP_DAYS{2026-07-02}"] = "无数据"
                self.assertEqual(review._pick_limit_up_count(row, LOGGER), 36)
                source = {"code": "920123", "name": "样本妖股", "limit_up_count": limit}
                model = {
                    "code": "920123.BJ", "limit_up_count": limit + 2, "phase": "E", "current_height": f"{limit}板",
                    "entry": 15.20, "stop_loss": 14.60, "stop_loss_price": 14.60,
                    "target": "板块前排换手延续", "circuit_breaker_line": "板块失去前排承接",
                }
                items, summary = review._demon_meta([model], [source], CONFIG["banned_phrases"])
                self.assertEqual(items[0]["limit_up_count"], limit)
                self.assertTrue(items[0]["valid_for_trading"])
                self.assertFalse({"entry", "stop_loss", "stop_loss_price"} & items[0].keys())
                self.assertEqual(summary["tradable_count"], 1)

    def test_import_respects_base_override_without_creating_files(self):
        with tempfile.TemporaryDirectory() as folder:
            repo = Path(review.__file__).resolve().parent
            for override in (None, str(Path(folder) / "stock_base")):
                env = {**os.environ, "PYTHONPATH": str(repo), "PYTHONDONTWRITEBYTECODE": "1"}
                env.pop("STOCK_BASE_DIR", None)
                if override:
                    env["STOCK_BASE_DIR"] = override
                command = [sys.executable, "-B", "-c", "import evening_review as e; print(e.BASE_DIR)"]
                output = subprocess.check_output(command, cwd=folder, env=env, text=True, timeout=20)
                self.assertEqual(output.strip(), override or str(repo))
                self.assertFalse(list(Path(folder).iterdir()))

    def test_rotation_mode_keeps_strict_2_plus_1_validation(self):
        market = {"date": "2026-07-28", "concepts": [{"name": name} for name in ("机器人", "机器人分支")]}
        candidates = [
            {"direction": name, "upgrade_condition": "板块回流", "downgrade_condition": "承接减弱"}
            for name in ("机器人", "机器人分支")
        ]
        meta = {"emotion": "正常", "emotion_phase": "稳定", "bias": "观望", "position_pct": 25,
                "rotation_candidates": candidates}
        article = report() + "\n\n## 次日轮动候选"
        for i, row in enumerate(candidates):
            article += (
                f"\n### {i+1}. {row['direction']}\n"
                f"| 辨识度龙头 | 60000{i} |\n| 弹性先锋 | 68800{i} |\n"
                "| 备选补位 | 暂缺 |\n| 晋级条件 | 板块回流 |\n| 降级条件 | 承接减弱 |"
            )
        boost = review._parse_boost_context("")
        self.assertEqual(review.finalize_review(market, meta, article, boost, "B", LOGGER, {})[0]["rotation_candidates"], candidates)
        invalid = article.replace("688001", "688000")
        with self.assertRaisesRegex(ValueError, "弹性先锋"):
            review.finalize_review(market, meta, invalid, boost, "B", LOGGER, {})

    def test_cli_writes_only_validated_artifacts(self):
        # b2b87d9: artifact readiness depends on validation, even in dry-run.
        from contextlib import ExitStack

        from test_evening_time_boundaries import Clock

        market_date = "2026-07-28"
        day = dt.date.fromisoformat(market_date)
        checked = dt.datetime.combine(day, dt.time(21), review.MARKET_TZ)
        close = f"{market_date}T15:00:00+08:00"
        market = {
            "indices": {
                "SH000001": {"price": 3100, "amount": 1e10},
                "SZ399001": {"price": 9700, "amount": 2e10},
                "SZ399006": {"price": 2000},
            },
            "concepts": [{"name": f"方向{idx}", "change_pct": 1.0} for idx in range(15)],
        }
        session_index = review._index_report(market["indices"], "index_fixture") | {
            "date": market_date, "quote_time": close, "quote_observed_at": checked.isoformat(),
        }
        size = review.MIN_SPOT_TOTAL
        old_names = {f"{600001 + idx:06d}": f"旧盘样本{idx}" for idx in range(size)}
        old_spot = {"total": size, "spot_lookup": {code: {"code": code, "name": name} for code, name in old_names.items()}}
        current_spots = pd.DataFrame({
            "代码": [f"{300001 + idx:06d}" for idx in range(size)], "名称": [f"当日样本{idx}" for idx in range(size)],
            "最新价": 10, "涨跌幅": [1 if idx % 2 else -1 for idx in range(size)], "quote_time": close,
        })
        meta = {"title": "盘面分歧", "emotion": "分歧", "emotion_phase": "稳定", "bias": "观望", "position_pct": 25}
        lead = json.dumps(meta, ensure_ascii=False)
        config = {"LLM_BASE_URL": "https://example.invalid", "LLM_API_KEY": "test", "LLM_MODEL": "fixture"}
        argv = ["evening_review.py", "--dry-run", "--date", market_date, "--quality-gate-mode", "OFF"]
        with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
            root = Path(folder)
            stack.enter_context(patch.object(sys, "argv", argv))
            stack.enter_context(patch.object(review.dt, "datetime", Clock))
            stack.enter_context(patch.object(Clock, "instant", checked))
            stack.enter_context(patch.object(review, "fetch_provider_spot_snapshot", side_effect=RuntimeError("offline source unavailable")))
            stack.enter_context(patch.object(review, "retry_fetch", side_effect=lambda step, source, logger, fetch: fetch()))
            tencent = stack.enter_context(patch.object(review, "_tencent_quotes"))
            scan = stack.enter_context(patch.object(review.ak, "stock_zh_a_spot_em", return_value=current_spots))
            with (
                patch.multiple(review, EVENING_REVIEW_REPORTS_DIR=root, CACHE_FILE=root / "cache.json"),
                patch.object(review, "setup_logger", return_value=LOGGER),
                patch.object(review, "load_runtime_config", return_value=config),
                patch.object(review, "load_market_cache", return_value={
                    "date": "2026-07-27", "index_data": {"old": True}, "concepts": [{"name": "昨日方向"}],
                    "spot_data": old_spot,
                }),
                patch.object(review, "collect_index_data", return_value=session_index) as indices,
                patch.object(review, "collect_spot_data", wraps=review.collect_spot_data) as spot,
                patch.object(review, "collect_concept_snapshot", return_value=review.ConceptSnapshot(
                    pd.Timestamp(f"{market_date}T21:00:00+08:00"), market["concepts"],
                )) as concepts,
                patch.object(review, "fetch_mx_demon_stocks", return_value=([], {})),
                patch.object(review, "build_mainline_candidate_book", return_value={}),
                patch.object(review, "get_provider"),
                patch.object(review, "load_review_boost_context", return_value=""),
                patch.object(review, "OpenAI"),
                patch.object(review, "call_llm", side_effect=[lead + "\n## 明日观察\n无主题证据", lead + "\n" + report()]),
                patch.object(review.theme_registry, "save"),
                patch("core.rotation_pool_b.update_rotation_pool_b_from_report") as pool,
                redirect_stdout(io.StringIO()) as stdout,
            ):
                self.assertEqual(review.main(), 1)
                self.assertFalse(list(root.iterdir()))
                pool.assert_not_called()
                self.assertEqual(review.main(), 0)
                pool.assert_called_once()
                self.assertIsNone(indices.call_args.kwargs["cached"])
                self.assertEqual(concepts.call_args.kwargs["market_date"], market_date)
                self.assertEqual(concepts.call_args.kwargs["cached"]["date"], "2026-07-27")
                cached = spot.call_args.kwargs["cached"]
                self.assertEqual(cached, old_spot)
                self.assertEqual(review._cached_universe(cached, day, checked), {})
                scanned_at = "2026-07-27T21:00:00+08:00"
                self.assertEqual(review._cached_universe(cached | {"universe_updated_at": scanned_at}, day, checked),
                                 {"universe": old_names, "universe_updated_at": scanned_at})
                tencent.assert_not_called()
                self.assertEqual(scan.call_count, 2)
            record = json.loads((root / f"{market_date}.json").read_text(encoding="utf-8"))
            markdown = (root / f"evening_review_{market_date}.md").read_text(encoding="utf-8")
            self.assertEqual(record["date"], market_date)
            self.assertIs(record["eval_eligible"], True)
            self.assertEqual(record["market_data"]["spot_data"]["source"], "spot_em")
            self.assertTrue(inspect(markdown)["passed"])
            self.assertIn(record["article"], markdown)
            self.assertEqual(stdout.getvalue(), markdown)


if __name__ == "__main__":
    unittest.main()
