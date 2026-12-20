import datetime as dt
import json
import logging
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd

import evening_review as review
from core.data_provider import DataProviderManager, ProviderResult
from core.trading_calendar import MARKET_TZ
from test_gem_anchor_weights_provider import FakeAk, _cni_df


DAY = dt.date(2026, 12, 15)
LOGGER = logging.getLogger(__name__)
MICROSECOND = dt.timedelta(microseconds=1)


def at(hour, minute, second=0):
    return dt.datetime.combine(DAY, dt.time(hour, minute, second), MARKET_TZ)


class Clock(dt.datetime):
    instant = at(10, 0)

    @classmethod
    def now(cls, tz=None):
        return cls.instant.astimezone(tz) if tz else cls.instant.replace(tzinfo=None)


def market(index_clock, spot_clock):
    return {
        "date": DAY.isoformat(),
        "index_data": {"indices": {
            "SH000001": {"price": 3100, **index_clock},
            "SZ399001": {"price": 11000, **index_clock},
        }},
        "spot_data": {"total": 1, "advancers": 1, "decliners": 0, **spot_clock},
        "concepts": [{"name": f"概念{i}", "change_pct": 1} for i in range(review.MIN_CONCEPT_COUNT)],
    }


class EveningQuoteBoundariesTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(dt, "datetime", Clock))
        self.enterContext(patch.object(Clock, "instant", at(10, 0)))
        self.enterContext(patch.object(review, "MIN_SPOT_TOTAL", 1))

    def assert_quote_quality(self, data, accepted, stale_kind):
        if accepted:
            review.validate_market_data_quality(data)
        else:
            with self.assertRaisesRegex(RuntimeError, f"stale {stale_kind} snapshot"):
                review.validate_market_data_quality(data)

    def test_index_and_breadth_share_the_consumption_window(self):
        for checked, anchor in ((at(10, 0), at(10, 0)), (at(12, 0), at(11, 30)), (at(21, 0), at(15, 0))):
            Clock.instant = checked
            lower = pd.Timestamp(anchor) - pd.Timedelta(seconds=300)
            checked_ns = pd.Timestamp(checked)
            closing = anchor.hour == 15
            upper = pd.Timestamp(at(15, 5)) if closing else checked_ns
            ns = pd.Timedelta(nanoseconds=1)
            fresh = {"quote_time": anchor.isoformat()}
            for stamp, accepted in (
                (lower - ns, False), (lower, closing), (lower + ns, True),
                (upper - ns, True), (upper, True), (upper + ns, False),
                (checked_ns, not closing), (checked_ns + ns, False),
                (anchor - dt.timedelta(days=1), False), (anchor + dt.timedelta(days=1), False),
            ):
                for field in ("quote_time", "as_of", "date"):
                    for tz in (MARKET_TZ, dt.timezone.utc, dt.timezone(dt.timedelta(hours=-5))):
                        clocks = {field: stamp.astimezone(tz).isoformat()}
                        with self.subTest(checked=checked, field=field, clock=clocks):
                            self.assert_quote_quality(market(clocks, fresh), accepted, "index")
                            self.assert_quote_quality(market(fresh, clocks), accepted, "spot")

    def test_timestamp_shape_and_missing_or_conflicting_bounds(self):
        fresh = {"quote_time": "20261215095959"}
        for clocks, accepted in (
            (fresh, True), ({"quote_time": "09:59:59", "trade_date": DAY.isoformat()}, True),
            ({"quote_time": "20261215T015959Z"}, True),
            ({"quote_time": "09:59:59", "日期": "2026/12/15"}, True),
            ({}, False), ({"date": DAY.isoformat()}, False), ({"quote_time": "09:59:59"}, False),
            ({"quote_time": "2026-12-15T09:59:59+29:00"}, False),
            (fresh | {"date": "2026-12-14"}, False),
            (fresh | {"as_of": "2026-12-15T09:54:59"}, False),
            (fresh | {"latest_quote_time": "2026-12-15T10:00:01"}, False),
        ):
            with self.subTest(clocks=clocks):
                self.assert_quote_quality(market(clocks, fresh), accepted, "index")
                self.assert_quote_quality(market(fresh, clocks), accepted, "spot")

    def test_session_open_and_lunch_resume_use_the_current_segment(self):
        for checked, stamp, accepted in (
            (at(9, 14, 59), at(9, 14, 59), False), (at(9, 15), at(9, 15), True),
            (at(9, 16), at(9, 15) - MICROSECOND, False), (at(9, 20), at(9, 15), False),
            (at(12, 59, 59), at(11, 30), True), (at(13, 0), at(11, 30), False),
            (at(13, 0), at(13, 0), True),
        ):
            Clock.instant = checked
            with self.subTest(checked=checked, stamp=stamp):
                clocks = {"quote_time": stamp.isoformat()}
                self.assert_quote_quality(market(clocks, clocks), accepted, "index")

    def test_quote_evidence_survives_real_collection_until_report_gate(self):
        source_time = at(9, 55, 1)
        indices = pd.DataFrame({"代码": ["sh000001", "sz399001"], "最新价": [3100, 11000],
                                "quote_time": [source_time.isoformat(), at(9, 59).isoformat()]})
        spots = pd.DataFrame({"代码": ["600000", "600001"], "最新价": [10, 20], "涨跌幅": [1, -1],
                              "quote_time": [source_time.isoformat(), at(9, 59).isoformat()]})
        provider = SimpleNamespace(get_spot_snapshot=lambda: ProviderResult(True, spots, "sina"))
        with (
            patch.object(review, "get_provider", return_value=provider),
            patch.object(review, "retry_fetch", side_effect=lambda step, source, logger, fetch: fetch()),
            patch.object(review.ak, "stock_zh_index_spot_sina", return_value=indices),
        ):
            index = review.collect_index_data(LOGGER, trade_date=DAY)
            spot = review.collect_spot_data(LOGGER, trade_date=DAY)
        data = market({}, {}) | {"index_data": index, "spot_data": spot}
        self.assertEqual(spot["total"], 2)
        review.validate_market_data_quality(data)
        Clock.instant = source_time + dt.timedelta(seconds=300) - MICROSECOND
        review.validate_market_data_quality(data)
        for delay in (dt.timedelta(0), MICROSECOND, dt.timedelta(seconds=1)):
            Clock.instant = source_time + dt.timedelta(seconds=300) + delay
            with self.subTest(delay=delay):
                with self.assertRaisesRegex(RuntimeError, "stale index snapshot.*stale spot snapshot"):
                    review.validate_market_data_quality(data)

    def test_provider_clock_does_not_default_to_fetch_time_or_row_date(self):
        frame = pd.DataFrame({"代码": ["600000"], "最新价": [10], "涨跌幅": [1]})
        for stamp, accepted in ((None, False), (DAY.isoformat(), False), (at(9, 59).isoformat(), True),
                                (at(9, 55).isoformat(), False), (at(10, 0, 1).isoformat(), False)):
            with self.subTest(stamp=stamp):
                provider = SimpleNamespace(get_spot_snapshot=lambda: ProviderResult(True, frame, "sina", as_of=stamp))
                with patch.object(review, "get_provider", return_value=provider):
                    if accepted:
                        fresh, _ = review.fetch_provider_spot_snapshot(DAY)
                        self.assertEqual(len(fresh), 1)
                    else:
                        with self.assertRaises(RuntimeError):
                            review.fetch_provider_spot_snapshot(DAY)


class GemAttributionCutoffTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(dt, "datetime", Clock))
        self.enterContext(patch.object(Clock, "instant", at(20, 59, 59)))
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "gem_weights.json"
        self.provider = DataProviderManager()
        self.api = FakeAk(cni=_cni_df(sample_date="2026-11-30"))

    def load_weights(self, ttl=30):
        return self.provider.get_gem_anchor_weights(cache_path=self.path, today=DAY, ttl_days=ttl, ak_module=self.api)

    def prompt_has_weights(self):
        data = {"date": DAY.isoformat(), "index_data": {"indices": {"SZ399006": {"change_pct": 1}}}}
        with (
            patch.object(review, "get_provider", return_value=self.provider),
            patch.object(review, "GEM_ANCHOR_WEIGHTS_PATH", self.path),
        ):
            prompt, _ = review.build_user_prompt(data, {"300001": {"change_pct": 5}}, LOGGER)
        return "创业板权重股贡献" in prompt

    def test_cutoff_under_equivalent_utc_offsets_and_timestamp_precision(self):
        initial = self.load_weights()
        self.assertTrue(initial.ok, initial.error_message)
        payload = json.loads(self.path.read_bytes())
        cutoff = pd.Timestamp(at(21, 0))
        Clock.instant = at(21, 0) + dt.timedelta(days=2)
        for offset in (-12, -1, 0, 1, 12):
            for scale in (pd.Timedelta(nanoseconds=1), MICROSECOND, dt.timedelta(seconds=1), dt.timedelta(hours=1)):
                for shift in (-1, 0, 1):
                    stamp = cutoff + shift * scale
                    zone = dt.timezone(dt.timedelta(hours=offset))
                    text = stamp.astimezone(zone).isoformat()
                    if offset == 0:
                        text = text.replace("+00:00", "Z")
                    payload["source_proof"]["fetched_at"] = text
                    self.path.write_text(json.dumps(payload), encoding="utf-8")
                    with self.subTest(fetched_at=text, shift=shift, scale=scale):
                        self.assertEqual(self.load_weights().ok, shift <= 0)
                        self.assertEqual(self.prompt_has_weights(), shift <= 0)

    def test_missing_and_non_timestamp_proof_cannot_enter_historical_prompt(self):
        self.assertTrue(self.load_weights().ok)
        payload = json.loads(self.path.read_bytes())
        Clock.instant = at(21, 0) + dt.timedelta(days=1)
        proof = payload["source_proof"]
        for value in (None, "", "bad", "21:00:00", "2026-12-14", "2026-12-15T21:00:00.0000000001+08:00",
                      "2026-11-29T12:00:00Z"):
            proof["fetched_at"] = value
            self.path.write_text(json.dumps(payload), encoding="utf-8")
            with self.subTest(value=value):
                self.assertFalse(self.load_weights().ok)
                self.assertFalse(self.prompt_has_weights())
        del proof["fetched_at"]
        self.path.write_text(json.dumps(payload), encoding="utf-8")
        self.assertFalse(self.load_weights().ok)
        self.assertFalse(self.prompt_has_weights())

    def test_actual_live_refresh_and_stale_replay_apply_their_own_cutoffs(self):
        for stamp, historical_ok in ((at(21, 0), True), (at(21, 0) + MICROSECOND, False), (at(23, 59, 59), False)):
            with self.subTest(fetched_at=stamp):
                self.path.unlink(missing_ok=True)
                Clock.instant = stamp
                fresh = self.load_weights()
                self.assertTrue(fresh.ok, fresh.error_message)
                self.assertTrue(self.prompt_has_weights())
                content = self.path.read_bytes()
                Clock.instant = at(21, 0) + dt.timedelta(days=3)
                with patch.object(self.api, "index_detail_cni", wraps=self.api.index_detail_cni) as fetch:
                    fallback = self.load_weights(ttl=0)
                    self.assertEqual(fallback.ok, historical_ok)
                    self.assertEqual(fallback.stale, historical_ok)
                    self.assertEqual(self.prompt_has_weights(), historical_ok)
                    fetch.assert_not_called()
                self.assertEqual(self.path.read_bytes(), content)

    def test_late_cache_cannot_become_a_historical_fallback_during_refresh(self):
        Clock.instant = at(23, 59, 59)
        self.assertTrue(self.load_weights().ok)
        disk = self.path.read_bytes()

        def cross_midnight(symbol):
            Clock.instant += dt.timedelta(seconds=2)
            return self.api.cni.copy()

        with patch.object(self.api, "index_detail_cni", side_effect=cross_midnight):
            fallback = self.load_weights(ttl=0)
        self.assertFalse(fallback.ok)
        self.assertEqual(self.path.read_bytes(), disk)
