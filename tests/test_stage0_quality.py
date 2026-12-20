import json
import sys
import unittest
from contextlib import chdir
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType, SimpleNamespace
from unittest.mock import Mock, patch


DAY = "2026-12-15"
CODE = "600001"


def _evening_archive(day):
    return {
        "date": day, "article": "观察", "market_data": {
            "date": day,
            "index_data": {
                "source": "index_sina", "turnover_total": 10,
                "indices": {
                    "SH000001": {"price": 3000, "amount": 4, "date": day},
                    "SZ399001": {"price": 10000, "amount": 6, "date": day},
                    "SZ399006": {"price": 2000, "date": day},
                },
            },
            "spot_data": {"source": "spot_em", "total": 4000}, "concepts": [],
        },
    }


class RunQualityTests(unittest.TestCase):
    def test_defense_survives_normal_peers_and_nested_projection(self):
        from core.run_quality import is_defensive

        normal = {"run_quality": "NORMAL", "eval_eligible": True}
        for bad in (
            {"meta": {"run_quality": "DEGRADED_DEFENSE"}},
            {"market_data": {"index_data": {"indices": {}}}},
            {"actual": {"spot_data": {"stale": True}}},
            {"prediction": {"eval_eligible": False}},
            {"data_quality": {"degraded_mode": True, "quality_gate_passed": True}},
            {"freshness_status": "STALE"},
            {"run_state": "DEGRADED"},
            {"quote_status": "QUOTE_STALE_BLOCKED"},
            {"domain_quality": {"index": "none", "stock": "high"}},
            {"market_data": {"index_data": {"indices": {"SH000001": {}}, "turnover_total": None}}},
        ):
            with self.subTest(bad=bad):
                self.assertTrue(is_defensive(normal, MappingProxyType(bad)))
                self.assertTrue(is_defensive(bad, normal))

    def test_partial_records_and_audited_source_attempts_are_not_market_inputs(self):
        from core.run_quality import is_defensive

        self.assertFalse(is_defensive(None, {}))
        self.assertFalse(is_defensive({
            "eval_eligible": True,
            "meta": {"position_pct": 0},
            "domain_quality": {"concept": "high", "stock": "none"},
            "_source_attempts": [{"error_code": "QUOTE_STALE_BLOCKED"}],
        }, {"change_pct": 0.0}))
        self.assertFalse(is_defensive({"index_data": {"turnover_total": 10}}))
        self.assertFalse(is_defensive({"indices": {"SH000001": {"price": 3000}}}))
        self.assertFalse(is_defensive({"source": "index_sina", "price": 3000}))

    def test_selected_source_provenance_keeps_cycle_detection(self):
        from core.run_quality import is_defensive

        source = "eastmoney_push2delay"
        attempt = {"source": source, "quality_gate_passed": True}
        raw = {"_source": source, "_source_attempts": [attempt]}
        attempt["meta"] = raw
        self.assertFalse(is_defensive(raw))
        attempt["eval_eligible"] = False
        self.assertTrue(is_defensive(raw))


class ReviewBoostQualityTests(unittest.TestCase):
    def test_only_eligible_pairs_can_supply_rows_and_denominator(self):
        import review_boost as boost

        good = {"review_date": "2026-12-14", "next_date": DAY, "domain_quality": {"concept": "high"}}
        bad = {**good, "review_date": DAY, "next_date": "2026-12-16", "prediction": {"eval_eligible": False}}
        result = {"evaluation_date": "2026-12-16", "pairs_evaluated": 1, "overall_accuracy_score": 70,
                  "bias_patterns": []}
        row = {"date": DAY, "theme": "样本", "predicted_direction": "延续", "actual_change_pct": 1, "hit": True}
        self.assertTrue(boost.validate_eval_data(result, [good, bad]))
        self.assertFalse(boost.validate_eval_data({**result, "pairs_evaluated": 2}, [good, bad]))
        self.assertFalse(boost.validate_eval_data({**result, "theme_hits": [row]}, [good, bad]))
        self.assertFalse(boost.validate_eval_data({**result, "eval_eligible": False}, [good]))
        with TemporaryDirectory() as directory, patch.object(boost, "REVIEW_BOOST_REPORTS_DIR", Path(directory)):
            with self.assertRaises(ValueError):
                boost.save_review_boost(DAY, result, "", "", [bad], True)
            self.assertEqual(list(Path(directory).iterdir()), [])
            path, markdown = boost.save_review_boost(DAY, result, "样本", "", [good, bad], True)
            saved = json.loads(path.read_text())
            self.assertTrue(saved["valid"])
            self.assertEqual(saved["evaluation"]["high_quality_pairs"], 1)
            self.assertEqual(saved["evaluation"]["pairs_evaluated"], 1)
            previous = path.read_bytes(), markdown.read_bytes()
            self.assertEqual(boost.save_review_boost(DAY, {**result, "theme_hits": [row]}, "", "", [good, bad], True),
                             (None, None))
            self.assertEqual((path.read_bytes(), markdown.read_bytes()), previous)

    def test_all_defensive_pairs_skip_model_and_report_writes(self):
        import review_boost as boost

        bad = {"actual": {"quote_status": "QUOTE_STALE_BLOCKED"}, "domain_quality": {"concept": "high"}}
        config = {"LLM_BASE_URL": "https://example.invalid", "LLM_API_KEY": "fixture", "LLM_MODEL": "fixture"}
        with (
            patch.object(sys, "argv", ["review_boost.py", "--date", DAY]),
            patch.object(boost, "configure_logging"),
            patch.object(boost, "load_runtime_config", return_value=config),
            patch.object(boost, "build_eval_pairs", return_value=[bad]),
            patch.object(boost, "create_llm_client") as model,
            patch.object(boost, "save_review_boost") as save,
        ):
            self.assertEqual(boost.main(), 0)
        model.assert_not_called()
        save.assert_not_called()

    def test_pair_builder_filters_both_inputs_before_fetching_stock_evidence(self):
        import review_boost as boost

        days = ("2026-12-11", "2026-12-14", DAY)

        def forecast(session):
            review = {**_evening_archive(session), "article": CODE}
            return {**review, "meta": {"eval_eligible": False}} if session == days[1] else review

        def actual(session, _):
            quality = {"index": "high", "spot": "high"}
            data = {**_evening_archive(session)["market_data"], "eval_eligible": session != "2026-12-16"}
            return data, "fixture", quality

        with (
            patch.object(boost, "load_evening_review", side_effect=forecast),
            patch.object(boost, "load_next_day_market_data", side_effect=actual) as fetch,
            patch.object(boost, "_stock_evidence", return_value={}) as stock,
        ):
            pairs = boost.build_eval_pairs(date(2026, 12, 16))
        self.assertEqual([pair["review_date"] for pair in pairs], [days[0]])
        self.assertEqual({call.args[0] for call in fetch.call_args_list}, {"2026-12-14", "2026-12-16"})
        stock.assert_called_once()

    def test_archived_explicit_defense_survives_fresh_actual_and_projection(self):
        import review_boost as boost
        from core.run_quality import is_defensive

        data = {"date": DAY, "index_data": {"source": "index_sina", "indices": {"SH000001": {"price": 10}}},
                "spot_data": {"source": "spot_em", "total": 3000}, "concepts": []}
        with (
            patch.object(boost, "load_evening_review", return_value={"date": DAY, "market_data": data,
                                                                      "meta": {"eval_eligible": False}}),
            patch.object(boost, "_load_same_day_market_data", return_value=data) as live,
        ):
            actual, source, _ = boost.load_next_day_market_data(DAY, now=datetime(2026, 12, 15, 19))
        self.assertEqual(source, "evening_review_report")
        self.assertTrue(is_defensive(actual))
        live.assert_not_called()

    def test_real_close_interface_keeps_blocked_quotes_and_missing_moves_out(self):
        import pandas as pd
        import review_boost as boost
        from core.data_provider import ProviderResult

        session = "2026-12-16"
        for code, stale, frame, eligible, move in (
            (CODE, True, pd.DataFrame([{"date": session, "close": 11}]), False, None),
            ("900001", False, pd.DataFrame(), False, None),
            (CODE, False, pd.DataFrame([{"date": session, "close": 11}]), True, None),
            (CODE, False, pd.DataFrame([{"date": session, "close": 11, "pct_chg": 2}]), True, 2),
        ):
            result = ProviderResult(True, frame, "fixture", as_of=session, stale=stale)
            provider = Mock(fetch_hist=Mock(return_value=result))
            with (
                self.subTest(code=code, stale=stale, expected_move=move),
                patch.object(boost, "load_evening_review", side_effect=lambda day: (
                    {**_evening_archive(day), "article": code} if day == DAY else None)),
                patch.object(boost, "load_next_day_market_data", return_value=(
                    _evening_archive(session)["market_data"], "fixture", {"index": "high", "spot": "high"})),
                patch.object(boost, "get_provider", return_value=provider),
            ):
                pairs = boost.build_eval_pairs(date.fromisoformat(session))
                self.assertEqual(len(pairs), int(eligible))
                provider.fetch_hist.assert_called_once()
                if eligible:
                    self.assertEqual(pairs[0]["stock_t1"].get(code, {}).get("change_pct"), move)
                    self.assertEqual(pairs[0]["domain_quality"]["stock"], "none" if move is None else "high")


class ReviewBoostArchiveQualityTests(unittest.TestCase):
    def test_concepts_only_archive_stays_out_of_mixed_feedback_and_all_bad_writes(self):
        import review_boost as boost
        from core.trading_calendar import MARKET_TZ

        first, second, last = "2026-12-11", "2026-12-14", "2026-12-16"
        observed = datetime(2026, 12, 18, 18, tzinfo=MARKET_TZ)
        reports = {day: _evening_archive(day) for day in (first, second, DAY, last)}
        reports[DAY]["market_data"] = {"concepts": []}
        result = {"evaluation_date": last, "pairs_evaluated": 1, "overall_accuracy_score": 70, "bias_patterns": []}
        config = {"LLM_BASE_URL": "https://example.invalid", "LLM_API_KEY": "fixture", "LLM_MODEL": "fixture"}

        with (
            TemporaryDirectory() as directory,
            patch.object(boost, "load_evening_review", side_effect=reports.get),
            patch.object(boost, "market_time", return_value=observed),
            patch.object(boost, "REVIEW_BOOST_REPORTS_DIR", Path(directory)),
            patch.object(boost, "_fetch_concept_hist") as fallback,
        ):
            pairs = boost.build_eval_pairs(date.fromisoformat(last))
            self.assertEqual([(pair["review_date"], pair["next_date"]) for pair in pairs], [(first, second)])
            self.assertFalse(boost.validate_eval_data({**result, "pairs_evaluated": 2}, pairs))
            path, markdown = boost.save_review_boost(last, result, "样本", "", pairs, True)
            saved = json.loads(path.read_text())
            self.assertTrue(saved["valid"])
            self.assertEqual(saved["evaluation"]["pairs_evaluated"], 1)
            prior = path.read_bytes(), markdown.read_bytes()

            del reports[first], reports[second]
            with (
                patch.object(sys, "argv", ["review_boost.py", "--date", last]),
                patch.object(boost, "configure_logging"),
                patch.object(boost, "load_runtime_config", return_value=config),
                patch.object(boost, "create_llm_client") as model,
            ):
                self.assertEqual(boost.main(), 0)
                model.assert_not_called()
            fallback.assert_not_called()
            self.assertEqual((path.read_bytes(), markdown.read_bytes()), prior)

    def test_reproduced_single_index_archives_skip_model_and_feedback_artifacts(self):
        import review_boost as boost
        from core.trading_calendar import MARKET_TZ

        evaluation_day = date(2026, 12, 16)
        observed = datetime(2026, 12, 18, 18, tzinfo=MARKET_TZ)
        config = {"LLM_BASE_URL": "https://example.invalid", "LLM_API_KEY": "fixture", "LLM_MODEL": "fixture"}

        def archive(day):
            report = _evening_archive(day)
            report["market_data"]["index_data"]["indices"] = {"SH000001": {"price": 3000}}
            return report

        with (
            TemporaryDirectory() as directory,
            patch.object(boost, "load_evening_review", side_effect=archive),
            patch.object(boost, "market_time", return_value=observed),
            patch.object(sys, "argv", ["review_boost.py", "--date", evaluation_day.isoformat()]),
            patch.object(boost, "configure_logging"),
            patch.object(boost, "load_runtime_config", return_value=config),
            patch.object(boost, "REVIEW_BOOST_REPORTS_DIR", Path(directory)),
            patch.object(boost, "create_llm_client") as model,
            patch.object(boost, "_fetch_concept_hist") as fallback,
        ):
            self.assertEqual(boost._scorable_pairs(boost.build_eval_pairs(evaluation_day)), [])
            self.assertEqual(boost.main(), 0)
            model.assert_not_called()
            fallback.assert_not_called()
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_complete_archive_control_and_each_side_of_one_pair(self):
        import review_boost as boost
        from core.trading_calendar import MARKET_TZ

        def remove_index_metadata(market):
            market["index_data"].pop("source")
            market["index_data"].pop("turnover_total")
            market["spot_data"].pop("source")

        def remove_legacy_index_domain(market):
            market.pop("index_data")
            market["spot_data"].pop("source")

        session = "2026-12-16"
        observed = datetime(2026, 12, 18, 18, tzinfo=MARKET_TZ)
        cases = (
            ("complete", lambda market: None, 1),
            ("missing domain", lambda market: market.pop("index_data"), 0),
            ("missing index", lambda market: market["index_data"]["indices"].pop("SZ399006"), 0),
            ("invalid price", lambda market: market["index_data"]["indices"]["SZ399006"].update(price=True), 0),
            ("filtered index", lambda market: market["index_data"]["indices"]["SZ399006"].update(date="2026-12-11"), 0),
            ("missing turnover", lambda market: market["index_data"].pop("turnover_total"), 0),
            ("missing legacy metadata", remove_index_metadata, 0),
            ("missing legacy domain", remove_legacy_index_domain, 0),
            ("nonfinite turnover", lambda market: market["index_data"].update(turnover_total=float("inf")), 0),
            ("zero turnover", lambda market: market["index_data"].update(turnover_total=0), 0),
            ("invalid turnover row", lambda market: market["index_data"]["indices"]["SZ399001"].update(amount=0), 0),
            ("explicit defense", lambda market: market.update(eval_eligible=False), 0),
        )
        for side in (DAY, session):
            for label, change, expected in cases:
                reports = {day: _evening_archive(day) for day in (DAY, session)}
                change(reports[side]["market_data"])
                with (
                    self.subTest(side=side, change=label),
                    patch.object(boost, "load_evening_review", side_effect=reports.get),
                    patch.object(boost, "market_time", return_value=observed),
                    patch.object(boost, "_fetch_concept_hist") as fallback,
                ):
                    pairs = boost._scorable_pairs(boost.build_eval_pairs(date.fromisoformat(session)))
                    self.assertEqual(len(pairs), expected)
                    fallback.assert_not_called()
                    if pairs:
                        self.assertEqual(pairs[0]["domain_quality"]["index"], "high")

    def test_filtered_archive_cannot_be_replaced_by_normal_same_day_collection(self):
        import review_boost as boost
        from core.run_quality import is_defensive

        archive = _evening_archive(DAY)
        archive["market_data"]["index_data"]["indices"]["SZ399001"]["date"] = "2026-12-14"
        with (
            patch.object(boost, "load_evening_review", return_value=archive),
            patch.object(boost, "_load_same_day_market_data", return_value=_evening_archive(DAY)["market_data"]) as live,
        ):
            actual, source, _ = boost.load_next_day_market_data(DAY, now=datetime(2026, 12, 15, 19))
        self.assertEqual(source, "evening_review_report")
        self.assertTrue(is_defensive(actual))
        live.assert_not_called()

    def test_directed_b_share_timeout_or_failure_removes_otherwise_eligible_pair(self):
        import review_boost as boost
        from core.trading_calendar import MARKET_TZ

        session = "2026-12-16"
        reports = {day: _evening_archive(day) for day in (DAY, session)}
        reports[DAY]["article"] = "观察 900001"
        observed = datetime(2026, 12, 18, 18, tzinfo=MARKET_TZ)
        for error in (TimeoutError("fixture"), RuntimeError("fixture")):
            provider = Mock(fetch_hist=Mock(side_effect=error))
            with (
                self.subTest(error=type(error).__name__),
                patch.object(boost, "load_evening_review", side_effect=reports.get),
                patch.object(boost, "market_time", return_value=observed),
                patch.object(boost, "get_provider", return_value=provider),
            ):
                pairs = boost._scorable_pairs(boost.build_eval_pairs(date.fromisoformat(session)))
                self.assertEqual(pairs, [])
                provider.fetch_hist.assert_called_once()

    def test_stock_budget_cannot_skip_an_unverified_directed_b_share(self):
        import review_boost as boost
        from core.run_quality import is_defensive

        with patch.object(boost.time, "monotonic", return_value=71), patch.object(boost, "get_provider") as provider:
            evidence = boost._stock_evidence({"date": DAY}, [CODE, "900001"], deadline=100)
        self.assertTrue(is_defensive(evidence["900001"]))
        provider.assert_not_called()


class ReportQualityTests(unittest.TestCase):
    def test_full_market_summary_keeps_structured_index_and_turnover_quality(self):
        import data_fetcher as feed
        import pandas as pd
        from core.data_provider import ProviderResult
        from core.run_quality import is_defensive
        from core.trading_calendar import MARKET_TZ

        now = datetime(2026, 12, 15, 15, tzinfo=MARKET_TZ)
        indices = {name: {"close": 10, "change_pct": 0, "quote_time": now.isoformat()}
                   for name in ("上证指数", "深证成指")}
        frame = pd.DataFrame([{"代码": CODE, "成交额": 20, "quote_time": now.isoformat()}])
        for index_data, partial, expected in ((indices, False, False),
                                             ({"上证指数": indices["上证指数"]}, False, True),
                                             (indices, True, True)):
            with (
                self.subTest(index_data=index_data, partial=partial),
                patch.object(feed, "datetime", wraps=datetime) as clock,
                patch.object(feed, "_get_index_summary", return_value=index_data),
                patch.object(feed, "get_provider", return_value=Mock(get_spot_snapshot=Mock(
                    return_value=ProviderResult(True, frame, "sina", partial=partial)))),
                patch.object(feed, "inc"), patch.object(feed, "observe_ms"),
            ):
                clock.now.return_value = now
                summary = feed.get_market_summary(cutoff=now)
                self.assertIsInstance(summary, str)
                self.assertEqual(is_defensive(summary.quality), expected)

    def test_derived_source_preserves_defense_and_does_not_replace_pool(self):
        from core import evening_stock_source, rotation_pool_b
        from core.run_quality import is_defensive

        with TemporaryDirectory() as directory:
            root = Path(directory)
            report = root / "report.json"
            output = root / "source.json"
            pool = root / "pool.json"
            report.write_text(json.dumps({
                "date": DAY, "generated_at": f"{DAY}T18:00:00+08:00", "article": f"样本 {CODE}。",
                "meta": {"position_pct": 60, "run_quality": "NORMAL"},
                "market_data": {"eval_eligible": False, "mainline_candidate_book": {
                    "all_stock_roles": {"capacity_core": [{"code": CODE, "name": "样本"}]},
                }},
            }))
            pool.write_bytes(b'{"pool":["prior"]}\n')
            source = evening_stock_source.write_evening_stock_source(report, output, expected_date=DAY)
            self.assertTrue(is_defensive(json.loads(output.read_text())))
            self.assertEqual(source["meta"]["position_pct"], 0)
            self.assertFalse(evening_stock_source.evening_buy_policy(source).permits(CODE))
            with patch.object(rotation_pool_b, "ROTATION_POOL_B_PATH", pool):
                result = rotation_pool_b.update_rotation_pool_b_from_report(report)
            self.assertTrue(is_defensive(result))
            self.assertEqual(pool.read_bytes(), b'{"pool":["prior"]}\n')

    def test_normal_rotation_pool_scores_and_persists_only_a_shares(self):
        from core import rotation_pool_b

        report = _evening_archive(DAY)
        report["stock_mentions"] = ["900001", "200001", CODE]
        report["meta"] = {"demon_stocks": [{"code": "900001", "name": "沪 B 样本", "limit_up_count": 4}]}
        report["market_data"]["mainline_candidate_book"] = {"all_stock_roles": {"capacity_core": [
            {"code": "200001", "name": "深 B 样本", "limit_up_count": 4},
            {"code": CODE, "name": "沪 A 样本"},
            {"code": "920001", "name": "北交所样本"},
        ]}}

        with TemporaryDirectory() as directory:
            report_path = Path(directory) / "review.json"
            pool_path = Path(directory) / "pool.json"
            report_path.write_text(json.dumps(report))
            with (
                patch.object(rotation_pool_b, "ROTATION_POOL_B_PATH", pool_path),
                patch.object(rotation_pool_b, "evaluate_stock_for_pool", wraps=rotation_pool_b.evaluate_stock_for_pool) as score,
            ):
                result = rotation_pool_b.update_rotation_pool_b_from_report(report_path)
            self.assertEqual(score.call_count, 2)
            self.assertEqual(result["allowlist_size"], 2)
            self.assertEqual(result["operability_status"], "actionable")
            self.assertEqual(json.loads(pool_path.read_text()), result)
            for field in ("pool", "all_candidates"):
                self.assertCountEqual([entry["code"] for entry in result[field]], [CODE, "920001"])

    def test_defensive_report_context_rejects_legacy_valid_label_and_skips_disk(self):
        from core import report_context_store as store
        from core.trading_calendar import MARKET_TZ

        now = datetime(2026, 12, 15, 19, tzinfo=MARKET_TZ)
        stock = {"code": CODE, "name": "样本", "wyckoff": {
            "final_decision": "BUY", "trade_style": "趋势", "reason": "样本", "wyckoff_phase": "D",
            "scenarios": {key: "样本" for key in ("primary", "secondary", "circuit_breaker")},
        }}
        with TemporaryDirectory() as directory:
            path = Path(directory) / "context.json"
            with patch.object(store, "REPORT_CONTEXT_PATH", path), patch.object(store.report_pit, "market_now", return_value=now):
                first = store.write_report_context([stock], "evening_stock", "fixture", "样本", [], trade_date=DAY)
                self.assertTrue(first["upgraded_latest"])
                files = {item.name: item.read_bytes() for item in path.parent.iterdir()}
                bad = {**stock, "wyckoff": {**stock["wyckoff"], "eval_eligible": False}}
                outcome = store.write_report_context([bad], "evening_stock", "fixture", "样本", [], trade_date=DAY)
                self.assertFalse(outcome["upgraded_latest"])
                self.assertFalse(outcome["eval_eligible"])
                self.assertEqual({item.name: item.read_bytes() for item in path.parent.iterdir()}, files)
                legacy = store.load_report_context()
                legacy["latest"]["evening_stock"]["eval_eligible"] = False
                self.assertEqual(store.get_report_context_for_stock(legacy, CODE, today=DAY)["selected"], {})

    def test_fusion_keeps_zero_position_and_hides_model_buy_text(self):
        import main_fusion as fusion

        item = {"code": CODE, "name": "样本", "quant": Mock(is_demon=False, bias_ma5=1.0),
                "wyckoff": {"eval_eligible": False, "final_decision": "BUY", "reason": "加仓至80%"}}
        report = fusion.generate_report([item], "市场摘要", 0, "仓位80%", report_day=DAY)
        self.assertIn("RUN_QUALITY=DEGRADED_DEFENSE", report)
        self.assertIn("0%", report)
        self.assertNotIn("80%", report)
        self.assertNotIn("BUY", report)

    def test_empty_directed_b_share_is_a_defensive_result(self):
        import main_fusion as fusion
        from core.run_quality import is_defensive

        with patch.object(fusion, "get_500day_csv", return_value=(None, None, None)):
            self.assertTrue(is_defensive(fusion.process_single_stock("900001", None, None, [], "", cutoff=None)))

    def test_watchlist_run_keeps_manual_file_and_existing_context_on_defense(self):
        import data_fetcher as feed
        import main_fusion as fusion
        from core import report_context_store as store
        from core.data_provider import ProviderResult
        from core.trading_calendar import MARKET_TZ

        now = datetime(2026, 12, 15, 19, tzinfo=MARKET_TZ)
        source = {"codes": ["900008"], "stock_concepts": {"900008": ["样本"]}}
        for blocked_market in (True, False):
            with self.subTest(blocked_market=blocked_market), TemporaryDirectory() as directory, chdir(directory):
                watchlist = Path("target_stocks.json")
                watchlist.write_text(json.dumps(source))
                context = Path(directory) / "context.json"
                context.write_text('{"latest": {}, "history": {}, "updated_at": "prior"}')
                prior = watchlist.read_bytes(), context.read_bytes()
                market = feed._MarketSummary("### 📊 市场复盘", defensive=blocked_market)
                with (
                    patch.object(fusion.report_pit, "market_now", return_value=now),
                    patch.object(fusion, "_load_evening_context", return_value=(source, now)),
                    patch.object(fusion, "get_market_summary", return_value=market),
                    patch.object(fusion, "FusionStrategy") as model,
                    patch.object(fusion, "update_heartbeat"),
                    patch.object(fusion, "update_concepts") as learn,
                    patch.object(fusion, "push_telegram") as push,
                    patch.object(store, "REPORT_CONTEXT_PATH", context),
                    patch.object(feed._PROVIDER, "fetch_hist", return_value=ProviderResult(
                        False, None, "fixture", error_code="DATA_EMPTY")) as fetch,
                ):
                    report = Path(fusion.run_watchlist()).read_text()
                self.assertIn("RUN_QUALITY=DEGRADED_DEFENSE", report)
                self.assertIn("**仓位** 0%", report)
                self.assertEqual((watchlist.read_bytes(), context.read_bytes()), prior)
                self.assertFalse(context.with_suffix(".lock").exists())
                self.assertEqual(fetch.call_count, int(not blocked_market))
                model.return_value.analyze.assert_not_called()
                learn.assert_not_called()
                push.assert_not_called()


class RawStockModelQualityTests(unittest.TestCase):
    def setUp(self):
        import pandas as pd
        import llm_strategy as strategy

        self.strategy = strategy
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.client = Mock()
        self.enterContext(patch.object(strategy, "OpenAI", return_value=self.client))
        self.enterContext(patch.object(strategy, "DATA_DIR", self.root))
        self.enterContext(patch.object(strategy.time, "sleep"))
        self.frame = pd.DataFrame({
            "date": ["2026-12-11", "2026-12-14", DAY], "open": [10, 10, 10], "high": [10.5, 10.5, 10.5],
            "low": [9.8, 9.8, 9.8], "close": [10, 10.1, 10.2], "volume": [1000, 1200, 1300],
        })
        self.csv = self.frame.to_csv(index=False)
        self.good = {
            **dict.fromkeys(strategy.REPORT_TEXT_FIELDS, "样本证据"),
            "final_decision": "WAIT", "trade_style": "👀观望", "confidence": 60,
            "scenarios": {"primary": "站稳{breakout_confirm_price}", "secondary": "等待确认",
                          "circuit_breaker": "跌破{stop_loss_price}失效"},
        }

    def set_responses(self, *contents):
        create = self.client.chat.completions.create
        create.reset_mock()
        create.side_effect = [SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content))])
                              for content in contents]
        return create

    def test_raw_quality_veto_survives_validator_and_internal_model_retry(self):
        brain = self.strategy.FusionStrategy(max_attempts=3)
        normal = json.dumps(self.good)
        duplicate = '{"eval_eligible": false, "eval_eligible": true, ' + normal[1:]
        cases = (("duplicate", (), duplicate), ("invalid array", (), '[{"eval_eligible": false}]'),
                 ("retry", ("[]",), json.dumps({"meta": {"run_quality": "STALE"}})))
        for label, first, blocked in cases:
            with self.subTest(label=label):
                create = self.set_responses(*first, blocked, normal)
                result = brain.analyze(CODE, "样本", {"current_price": 10.2}, self.csv, "", [])
                self.assertEqual(result["run_quality"], "DEGRADED_DEFENSE")
                self.assertIs(result["eval_eligible"], False)
                self.assertEqual(create.call_count, len(first) + 1)

    def test_stock_report_model_quality_veto_blocks_batch_retry_and_learning_writes(self):
        import concept_db
        import main_fusion as fusion
        from core import report_context_store as store
        from core.trading_calendar import MARKET_TZ

        now = datetime(2026, 12, 15, 19, tzinfo=MARKET_TZ)
        request = SimpleNamespace(as_of=now, source={"codes": [CODE]})
        source = {"codes": [CODE], "stock_concepts": {CODE: ["样本主题"]}}
        concept_path, context_path = self.root / "concepts.json", self.root / "context.json"
        normal = json.dumps(self.good | {"reason": '样本原文包含 "eval_eligible": false 字样'})
        cases = (
            ("normal", [normal], False, 1),
            ("valid marked", [json.dumps(self.good | {"eval_eligible": False}), normal], True, 1),
            ("invalid marked", ["[]", '{"run_quality": "STALE"}', normal], True, 2),
            ("truncated marked", ['{"eval_eligible": false, "scenarios":', normal], True, 1),
        )
        with (
            chdir(self.root),
            patch.object(fusion.report_pit, "market_now", return_value=now),
            patch.object(fusion, "_load_evening_context", return_value=(source, now)),
            patch.object(fusion, "get_market_summary", return_value="### 📊 市场复盘"),
            patch.object(fusion, "get_500day_csv", return_value=(self.frame, self.csv, "样本")),
            patch.object(fusion, "get_stock_news", return_value=""),
            patch.object(fusion, "collect_technical_signals", return_value={}),
            patch.object(fusion, "push_telegram") as push,
            patch.object(fusion, "update_heartbeat"),
            patch.object(concept_db, "CONCEPT_DB_FILE", str(concept_path)),
            patch.object(fusion, "update_concepts", wraps=fusion.update_concepts) as learn,
            patch.object(store, "REPORT_CONTEXT_PATH", context_path),
            patch.object(store, "save_report_context", wraps=store.save_report_context) as save_context,
        ):
            prior = None
            for label, contents, defensive, attempts in cases:
                with self.subTest(label=label):
                    create = self.set_responses(*contents)
                    learn.reset_mock()
                    save_context.reset_mock()
                    report = Path(fusion.run_watchlist(report_request=request)).read_text()
                    self.assertEqual(create.call_count, attempts)
                    self.assertEqual("RUN_QUALITY=DEGRADED_DEFENSE" in report, defensive)
                    current = concept_path.read_bytes(), context_path.read_bytes()
                    if defensive:
                        self.assertIn("**仓位** 0%", report)
                        learn.assert_not_called()
                        save_context.assert_not_called()
                        self.assertEqual(current, prior)
                    else:
                        learn.assert_called_once()
                        save_context.assert_called_once()
                        self.assertEqual(json.loads(current[1])["latest"]["watchlist"]["status"], "valid")
                        prior = current

            create = self.set_responses(json.dumps(self.good | {"run_quality": "STALE"}), normal)
            learn.reset_mock()
            save_context.reset_mock()
            with patch.object(fusion, "BASE_DIR", self.root):
                self.assertEqual(fusion.run_single_stock_cli([CODE]), 0)
            self.assertIn("RUN_QUALITY=DEGRADED_DEFENSE", (self.root / f"{CODE}.md").read_text())
            create.assert_called_once()
            learn.assert_not_called()
            save_context.assert_not_called()
            self.assertEqual((concept_path.read_bytes(), context_path.read_bytes()), prior)
            push.assert_not_called()


class IntradayQualityTests(unittest.TestCase):
    def test_independent_loader_blocks_only_accepted_degraded_archive_sources(self):
        from core import herd_signal_loader as loader
        from core.daemon_pit import PITCutoff
        from core.trading_calendar import MARKET_TZ

        source = "tencent_qt_generated_universe"
        quality = {"quality_gate_passed": True, "degraded_mode": False}
        degraded = {"source": source, "quality_gate_passed": True, "gate_profile": "degraded"}
        attempts = [
            {"source": "eastmoney_push2delay", "quality_gate_passed": False, "quote_status": "QUOTE_STALE_BLOCKED"},
            {"source": "sina_hqnode", "quality_gate_passed": True, "gate_profile": "degraded"},
            {**degraded, "quality_gate_passed": False, "eval_eligible": False},
            {"source": source, "quality_gate_passed": True, "gate_profile": "tencent"},
        ]
        cases = (
            ("legacy merged", {"_source": "sina_tencent_merged"}, False),
            ("legacy sina", {"source": "sina_hqnode"}, False),
            ("accepted source in quality", {"data_quality": quality | {"accepted_source": "sina_tencent_merged"}}, False),
            ("accepted degraded gate", {"data_quality": quality | {
                "accepted_source": source, "source_attempts": [degraded],
            }}, False),
            ("accepted attempt veto", {"_source": source, "_source_attempts": [
                {**attempts[-1], "eval_eligible": False},
            ]}, False),
            ("healthy fallback", {"_source": source, "_source_attempts": attempts,
                                  "data_quality": quality | {"accepted_source": source, "source_attempts": attempts}}, True),
        )
        cutoff = PITCutoff(datetime(2026, 12, 16, 10, tzinfo=MARKET_TZ))
        raw = {
            "date": DAY, "trading_day": DAY, "schema_version": 2, "snapshot_type": "final", "signal": "ENTRY",
            "quote_time": f"{DAY} 15:00:00", "snapshot_time": f"{DAY} 15:00:01", "generated_at": f"{DAY} 15:00:02",
            "data_quality": quality, "holding": [CODE], "layer2_candidates": [
                {"code": CODE, "latest_price": 10, "score": 80, "quote_time": f"{DAY} 15:00:00"},
            ],
        }
        with TemporaryDirectory() as directory:
            for index, (label, evidence, active) in enumerate(cases):
                with self.subTest(case=label):
                    path = Path(directory) / f"herd-{index}.json"
                    content = json.dumps(raw | evidence).encode()
                    path.write_bytes(content)
                    result = loader.load_herd_signal(path=path, cutoff=cutoff)
                    self.assertIs(result["active"], active)
                    self.assertEqual(loader.is_herd_active(result), active)
                    self.assertEqual(result["signal"], "ENTRY" if active else "WAIT")
                    self.assertEqual(result["holding"], [CODE] if active else [])
                    if not active:
                        self.assertEqual(result["run_quality"], "DEGRADED_DEFENSE")
                        self.assertIs(result["eval_eligible"], False)
                        self.assertIn("defensive_run_quality", result["meta"]["stale_reasons"])
                        self.assertEqual(result["layer2_candidates"], [])
                    self.assertEqual(path.read_bytes(), content)

    def test_rolling_final_proof_is_forwarded_to_pit_and_retained_for_each_row(self):
        from core import herd_signal_loader as loader, ledger_pit
        from core.daemon_pit import PITCutoff, PITSource
        from core.trading_calendar import MARKET_TZ

        wire = f"{DAY} 15:20:00"
        snapshot = f"{DAY} 15:20:03"
        cutoff = PITCutoff(datetime(2026, 12, 15, 15, 21, tzinfo=MARKET_TZ))
        accepted = ledger_pit.HerdQuote(ledger_pit.MarketTimestamp(datetime.fromisoformat(wire).replace(tzinfo=MARKET_TZ)),
                                        "quote_time", "OK")
        for source in ("tencent_qt_sina_universe", "tencent_qt_generated_universe"):
            evidence = {"quote_observed_at": f"{DAY}T15:20:02+08:00", "quote_response_at": f"{DAY}T15:20:01+08:00",
                        "quote_source": source}
            top = {**evidence, "quote_time": wire}
            candidate = {**top, "code": CODE, "latest_price": 10, "score": 80}
            held = {**candidate, "code": "600002"}
            raw = {**top, "date": DAY, "trading_day": DAY, "snapshot_type": "final", "signal": "ENTRY",
                   "freshness_status": "OK", "snapshot_time": snapshot, "generated_at": f"{DAY} 15:20:04",
                   "holding": [CODE, "600002"], "layer2_candidates": [candidate], "holding_quotes": [held]}
            with self.subTest(source=source), TemporaryDirectory() as directory:
                path = Path(directory) / "herd.json"
                path.write_text(json.dumps(raw))
                with (
                    patch.object(ledger_pit, "herd_row_quote", return_value=accepted) as validate,
                    patch.object(loader, "visible_at", return_value=True) as visible,
                ):
                    result = loader.load_herd_signal(path=path, cutoff=cutoff)
                self.assertEqual([call.args for call in validate.call_args_list],
                                 [(raw, snapshot), (candidate, snapshot), (held, snapshot)])
                source_type, clocks, actual_cutoff = visible.call_args.args
                self.assertEqual((source_type, actual_cutoff), (PITSource.HERD, cutoff))
                self.assertTrue(loader.is_herd_active(result))
                for record in (clocks, result, result["layer2_candidates"][0], result["holding_quotes"][0]):
                    self.assertEqual({key: record[key] for key in top}, top)

    def test_legacy_timed_final_is_readable_and_rolling_without_binding_is_defensive(self):
        from core import herd_signal_loader as loader
        from core.daemon_pit import PITCutoff
        from core.run_quality import is_defensive
        from core.trading_calendar import MARKET_TZ

        cutoff = PITCutoff(datetime(2026, 12, 15, 15, 30, tzinfo=MARKET_TZ))
        with TemporaryDirectory() as directory:
            for minute, valid in (("00", True), ("20", False)):
                quote = f"{DAY} 15:{minute}:00"
                raw = {"date": DAY, "trading_day": DAY, "snapshot_type": "final", "signal": "ENTRY",
                       "snapshot_time": quote, "generated_at": f"{DAY} 15:{minute}:01", "quote_time": quote,
                       "holding": [CODE], "layer2_candidates": [
                           {"code": CODE, "latest_price": 10, "score": 80, "quote_time": quote},
                       ]}
                if not valid:
                    raw.update(quote_observed_at=quote, quote_source="tencent_qt_sina_universe")
                path = Path(directory) / f"herd-{minute}.json"
                path.write_text(json.dumps(raw))
                result = loader.load_herd_signal(path=path, cutoff=cutoff)
                self.assertEqual(loader.is_herd_active(result), valid)
                self.assertEqual(is_defensive(result), not valid)
                self.assertNotIn("quote_response_at", result)
                if not valid:
                    self.assertEqual(result["layer2_candidates"], [])

    def test_herd_normalization_cannot_reactivate_a_defensive_entry(self):
        from core import herd_signal_loader as loader
        from core.run_quality import is_defensive

        raw = {"date": DAY, "signal": "ENTRY", "holding": [CODE], "data_quality": {"degraded_mode": True}}
        day = date.fromisoformat(DAY)
        normalized = loader._normalize_signal(raw, day, 1, True)
        self.assertFalse(loader.is_herd_active(raw))
        self.assertFalse(loader.is_herd_active(normalized))
        self.assertTrue(is_defensive(normalized))
        self.assertEqual(normalized["signal"], "WAIT")
        healthy = {**raw, "data_quality": {"quality_gate_passed": True}}
        self.assertTrue(loader.is_herd_active(loader._normalize_signal(healthy, day, 1, True)))

    def test_simulation_defense_cannot_create_learning_input(self):
        import evolution_daemon as daemon

        record = {"code": CODE, "timestamp": f"{DAY}T10:00:00+08:00", "eval_eligible": False}
        with TemporaryDirectory() as directory:
            path = Path(directory) / "simulations.json"
            self.assertFalse(daemon._insert_simulation(path, record, lambda: True))
            self.assertEqual(list(path.parent.iterdir()), [])
            self.assertTrue(daemon._insert_simulation(path, {**record, "eval_eligible": True}, lambda: True))
            self.assertEqual(len(json.loads(path.read_text())), 1)

    def test_visible_defensive_evening_stops_startup_even_with_a_manual_watchlist(self):
        import evolution_daemon as daemon
        from core.trading_calendar import MARKET_TZ

        now = datetime(2026, 12, 15, 10, tzinfo=MARKET_TZ)
        data = {"source_date": "2026-12-14", "evening_review_generated_at": "2026-12-14T20:00:00+08:00",
                "generated_at": "2026-12-15T08:00:00+08:00", "codes": ["600002"], "eval_eligible": False}
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "evening_review_stocks.json"
            source.write_text(json.dumps(data))
            manual = root / "target_stocks.json"
            manual.write_text(json.dumps({"codes": [CODE]}))
            prior = manual.read_bytes()
            with (
                patch.multiple(daemon, BASE_DIR=root, DATA_DIR=root, EVENING_STOCKS_PATH=source),
                patch.object(daemon, "market_time", return_value=now),
                patch.object(daemon, "configure_logging"),
                patch.object(daemon, "twin_dynamic_sleep"),
                patch.object(daemon, "_active_herd_for_awakening", return_value={}),
                patch.object(daemon, "create_llm_client") as model,
                patch.object(daemon, "_start_mq") as mq,
                patch.object(daemon, "_run_cycles") as cycles,
            ):
                self.assertEqual(daemon.get_watch_list(), [CODE])
                daemon.run_daemon()
            self.assertEqual(manual.read_bytes(), prior)
            model.assert_not_called()
            mq.assert_not_called()
            cycles.assert_not_called()
