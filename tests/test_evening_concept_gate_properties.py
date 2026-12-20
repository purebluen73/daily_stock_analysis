import datetime as dt
import io
import itertools
import json
import logging
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

import pandas as pd

import evening_review as review
from core.trading_calendar import MARKET_TZ


DAY = "2026-12-15"
TODAY = pd.Timestamp(f"{DAY}T21:00:00+08:00")
MIDNIGHT = TODAY.normalize() + pd.Timedelta(days=1)
NS = pd.Timedelta(nanoseconds=1)
LOGGER = logging.getLogger(__name__)
LOGGER.addHandler(logging.NullHandler())
LOGGER.propagate = False


class Clock(dt.datetime):
    instant = TODAY

    @classmethod
    def now(cls, tz=None):
        return cls.instant.tz_convert(tz) if tz is not None else cls.instant.tz_localize(None)


def encode(stamp, offset):
    if offset is None:
        return stamp.isoformat(sep=" ").split("+")[0].replace(".", ",")
    zone = dt.timezone(dt.timedelta(minutes=offset))
    text = stamp.tz_convert(zone).isoformat()
    return text.replace("+00:00", "Z") if offset == 0 else text


def cache(boards, written=TODAY, observed=None):
    payload = {"date": DAY, "updated_at": written.isoformat(), "concepts": boards}
    if observed is not None:
        payload["concepts_observed_at"] = observed.isoformat()
    return payload


class EveningConceptGateProperties(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(review.dt, "datetime", Clock))
        self.enterContext(patch.object(Clock, "instant", TODAY))

    def test_cache_visibility_matrix(self):
        boards = [{"name": "光模块", "change_pct": 3.0}]
        offsets = (-210, 0, 345, 480, 840, None)
        with patch.object(review, "retry_fetch", side_effect=RuntimeError("fixture unavailable")):
            for checked, anchor, steps, zone in itertools.product(
                (TODAY, MIDNIGHT + NS), (TODAY, MIDNIGHT), itertools.product((-1, 0, 1), repeat=2), offsets,
            ):
                Clock.instant = checked
                observed, written = (anchor + step * NS for step in steps)
                payload = cache(boards) | {
                    "updated_at": encode(written, zone),
                    "concepts_observed_at": encode(observed, zone),
                }
                visible = observed.normalize() == written.normalize() == TODAY.normalize() and observed <= written <= checked
                with self.subTest(checked=checked, anchor=anchor, steps=steps, zone=zone):
                    self.assertEqual(review.collect_concepts({}, LOGGER, cached=payload, market_date=DAY),
                                     boards if visible else [])

    def test_unknown_clock_payload_and_rows_fail_closed(self):
        boards = [{"name": "光模块", "change_pct": 3.0, "top_gainers": [{"code": "600000", "name": "样本股"}]}]
        good = cache(boards)
        next_day = "2026-12-16T00:00:00+08:00"
        invalid_times = (None, False, 1797349200, DAY, "21:00:00", "2026-02-30T21:00:00+08:00",
                         f"{DAY}T20:00:00+07:60", f"{DAY}T21:00:00.0000000001+08:00", next_day)
        invalid_shapes = (
            boards, {"date": DAY, "concepts": boards}, good | {"date": "2026-12-16"},
            good | {"schema_version": 2}, good | {"schema_version": True},
            good | {"trade_date": "2026-12-16"},
            good | {"concepts": {"光模块": boards}}, good | {"concepts": boards + [None]},
            good | {"concepts": [boards[0] | {"name": 123}]},
            good | {"concepts": [boards[0] | {"top_gainers": {"600000": "样本股"}}]},
            good | {"concepts": [boards[0] | {"top_gainers": ["600000"]}]},
            good | {"concepts": [boards[0] | {"top_gainers": [{"code": "６０００００", "name": "样本股"}]}]},
            good | {"concepts": [boards[0] | {"date": "2026-12-16"}]},
            good | {"concepts": [boards[0] | {"top_gainers": [boards[0]["top_gainers"][0] | {"as_of": next_day}]}]},
        )
        malformed = [*invalid_shapes, *(good | {field: value} for field, value in itertools.product(
            ("updated_at", "concepts_observed_at"), invalid_times,
        ))]
        with patch.object(review, "retry_fetch", side_effect=RuntimeError("fixture unavailable")):
            for variant in malformed:
                with self.subTest(variant=variant):
                    self.assertEqual(review.collect_concepts({}, LOGGER, cached=variant, market_date=DAY), [])
            self.assertEqual(review.collect_concepts({}, LOGGER, cached=good, market_date=DAY), boards)

    def test_today_providers_only_supply_their_own_session(self):
        source = [{"name": f"方向{i}", "change_pct": 3.0} for i in range(review.MIN_CONCEPT_COUNT)]
        source[0]["leader"] = {"code": "600000", "name": "样本股", "change_pct": 5.0}
        for day, started, completed in itertools.product(
            ("2026-12-14", DAY, "2026-12-16"), (TODAY, MIDNIGHT - NS), (MIDNIGHT - NS, MIDNIGHT, MIDNIGHT + NS),
        ):
            Clock.instant = started

            def fetch(*args, **kwargs):
                Clock.instant = completed
                return source

            with (
                self.subTest(day=day, started=started, completed=completed),
                patch.object(review, "retry_fetch", side_effect=fetch) as request,
                patch.object(review, "fetch_mx_concept_stocks", return_value=[]),
            ):
                result = review.collect_concepts({}, LOGGER, market_date=day)
                self.assertEqual(bool(result), day == DAY and completed < MIDNIGHT)
                if day != DAY:
                    request.assert_not_called()
                elif result:
                    self.assertEqual(result[0]["top_gainers"][0]["code"], "600000")

    def test_canonical_relation_keys_are_idempotent_and_conflicts_fail_closed(self):
        rows = [
            {"name": " 光模块 ", "change_pct": 3.0, "top_gainers": [{"code": code, "name": "样本股"}]}
            for code in ("600000", " SH600000 ", "600000.SH")
        ]
        canonical = {"name": "光模块", "change_pct": 3.0, "top_gainers": [{"code": "600000", "name": "样本股"}]}
        with patch.object(review, "retry_fetch", side_effect=RuntimeError("fixture unavailable")):
            for order, conflict in itertools.product(itertools.permutations(rows), (False, True)):
                members = [row["top_gainers"][0] for row in order]
                boards = [order[0] | {"top_gainers": members}, order[1]]
                if conflict:
                    boards[1] = boards[1] | {"top_gainers": [{"code": "600001", "name": "另一样本"}]}
                with self.subTest(order=order, conflict=conflict):
                    self.assertEqual(review.collect_concepts({}, LOGGER, cached=cache(boards), market_date=DAY),
                                     [] if conflict else [canonical])

    def test_retry_preserves_first_clock_and_atomic_cache_identity(self):
        boards = [{"name": "光模块", "change_pct": 3.0}]
        initial = cache(boards, observed=TODAY)
        with tempfile.TemporaryDirectory() as folder, patch.object(review, "CACHE_FILE", Path(folder) / "cache.json"):
            review.save_market_cache(initial, LOGGER)
            before = review.CACHE_FILE.read_bytes()
            metadata = review.CACHE_FILE.stat()
            Clock.instant = TODAY + pd.Timedelta(seconds=60)
            retries = [cache(boards, written=TODAY + pd.Timedelta(seconds=i), observed=TODAY)
                       for i in range(1, 13)]
            with ThreadPoolExecutor(max_workers=4) as workers:
                list(workers.map(lambda payload: review.save_market_cache(payload, LOGGER), retries))
            self.assertEqual(review.CACHE_FILE.read_bytes(), before)
            after = review.CACHE_FILE.stat()
            self.assertEqual((after.st_ino, after.st_mtime_ns), (metadata.st_ino, metadata.st_mtime_ns))
            self.assertEqual(list(review.CACHE_FILE.parent.iterdir()), [review.CACHE_FILE])

            legacy = json.dumps(cache(boards)).encode("utf-8")
            review.CACHE_FILE.write_bytes(legacy)
            review.save_market_cache(retries[-1], LOGGER)
            self.assertEqual(review.CACHE_FILE.read_bytes(), legacy)

            newer = cache([{"name": "储能", "change_pct": 1.5}], written=Clock.instant, observed=Clock.instant)
            review.save_market_cache(newer, LOGGER)
            newer_bytes = review.CACHE_FILE.read_bytes()
            for candidate in (initial, initial | {"concepts_observed_at": Clock.instant.isoformat(),
                                                  "updated_at": Clock.instant.isoformat()}):
                review.save_market_cache(candidate, LOGGER)
                self.assertEqual(review.CACHE_FILE.read_bytes(), newer_bytes)
            self.assertEqual(json.loads(newer_bytes)["concepts"], newer["concepts"])

    def test_cli_stops_next_session_concepts_before_prompt_and_writes(self):
        meta = {"title": "盘面分歧", "emotion": "分歧", "emotion_phase": "稳定", "bias": "观望", "position_pct": 25}
        article = (
            "## 盘面定调\n成交额缩量，日内分歧。\n\n## 题材强度\n前排有承接，板块仍需确认。\n\n"
            "## 明日观察\n- [ ] 观察缩量后的承接。\n\n## 应对策略\n**仓位**：25%。承接失败时缩仓。"
        )
        response = json.dumps(meta, ensure_ascii=False) + "\n" + article
        close_clock = f"{DAY}T15:00:00+08:00"
        index = {"indices": {
            "SH000001": {"price": 3100, "amount": 100}, "SZ399001": {"price": 9700, "amount": 200},
            "SZ399006": {"price": 2000},
        }, "quote_time": close_clock, "turnover_total": 300}
        spot = {"total": 1000, "advancers": 500, "decliners": 500, "quote_time": close_clock}
        config = {"LLM_BASE_URL": "https://example.invalid", "LLM_API_KEY": "fixture", "LLM_MODEL": "fixture"}
        boards = [{"name": f"历史方向{i}", "change_pct": 3.0} for i in range(review.MIN_CONCEPT_COUNT)]
        argv = ["evening_review.py", "--dry-run", "--date", DAY, "--quality-gate-mode", "OFF"]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            with (
                patch.object(sys, "argv", argv),
                patch.multiple(review, CACHE_FILE=path / "cache.json", EVENING_REVIEW_REPORTS_DIR=path),
                patch.object(review, "setup_logger", return_value=LOGGER),
                patch.object(review, "load_runtime_config", return_value=config),
                patch.object(review, "collect_index_data", return_value=index),
                patch.object(review, "collect_spot_data", return_value=spot),
                patch.object(review, "retry_fetch", return_value=boards) as fetch,
                patch.object(review, "fetch_mx_concept_stocks", return_value=[]),
                patch.object(review, "fetch_mx_demon_stocks", return_value=([], {})) as demons,
                patch.object(review, "get_provider"),
                patch.object(review, "build_mainline_candidate_book", return_value={}),
                patch.object(review, "load_review_boost_context", return_value=""),
                patch.object(review, "OpenAI"),
                patch.object(review, "call_llm", return_value=response) as prompt,
                patch.object(review.theme_registry, "load", return_value={}),
                patch.object(review.theme_registry, "save"),
                patch("core.rotation_pool_b.update_rotation_pool_b_from_report", return_value={}) as pool,
                redirect_stdout(io.StringIO()),
            ):
                self.assertEqual(review.main(), 0)
                report_path = path / f"{DAY}.json"
                report_bytes = report_path.read_bytes()
                self.assertEqual(json.loads(report_bytes)["market_data"]["concepts"][0]["name"], "历史方向0")
                self.assertEqual(json.loads(review.CACHE_FILE.read_bytes())["concepts_observed_at"], TODAY.isoformat())

                Clock.instant = MIDNIGHT + pd.Timedelta(hours=21)
                future = Clock.instant.isoformat()
                next_boards = [row | {"name": row["name"].replace("历史", "次日")} for row in boards]
                fetch.reset_mock(return_value=True)
                fetch.return_value = next_boards
                demons.reset_mock()
                for candidate in (
                    cache(next_boards, written=Clock.instant),
                    cache(next_boards) | {"concepts_observed_at": future},
                ):
                    with self.subTest(cache=candidate):
                        source_bytes = json.dumps(candidate, ensure_ascii=False).encode("utf-8")
                        review.CACHE_FILE.write_bytes(source_bytes)
                        self.assertEqual(review.main(), 1)
                        self.assertEqual(report_path.read_bytes(), report_bytes)
                        self.assertEqual(review.CACHE_FILE.read_bytes(), source_bytes)
                fetch.assert_not_called()
                demons.assert_not_called()
                prompt.assert_called_once()
                pool.assert_called_once()

    def test_duplicate_json_fields_fail_closed_in_cache_ingress(self):
        row = '{"name":"历史方向","name":"次日方向","change_pct":3}'
        payload = f'{{"date":"{DAY}","updated_at":"{TODAY.isoformat()}","concepts":[{row}]}}'
        with tempfile.TemporaryDirectory() as folder, patch.object(review, "CACHE_FILE", Path(folder) / "cache.json"):
            for data in (payload, payload.replace('"date":', '"date":"2026-12-16","date":'), "[]", '{"concepts":NaN}'):
                with self.subTest(data=data):
                    review.CACHE_FILE.write_text(data, encoding="utf-8")
                    self.assertEqual(review.load_market_cache(LOGGER), {})


if __name__ == "__main__":
    unittest.main()
