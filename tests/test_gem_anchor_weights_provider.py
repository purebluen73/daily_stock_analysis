#!/usr/bin/env python3
from __future__ import annotations

import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from core.data_provider import DataProviderManager
from core.gem_anchor_weights import load_gem_anchor_weights
from core.trading_calendar import MARKET_TZ

TODAY = dt.date(2026, 5, 29)
SAMPLE_DATE = "2026-04-30"


class WeightClock(dt.datetime):
    instant = dt.datetime(2026, 12, 17, 0, 5, tzinfo=MARKET_TZ)

    @classmethod
    def now(cls, tz=None):
        return cls.instant.astimezone(tz) if tz else cls.instant.replace(tzinfo=None)


def _codes(count: int = 100, start: int = 300001) -> list[str]:
    return [f"{start + i:06d}" for i in range(count)]


def _cni_df(codes: list[str] | None = None, total_weight: float = 99.99, sample_date: str = SAMPLE_DATE) -> pd.DataFrame:
    codes = codes or _codes()
    weight = total_weight / len(codes)
    return pd.DataFrame(
        {
            "日期": [sample_date] * len(codes),
            "样本代码": codes,
            "样本简称": [f"样本{i}" for i in range(len(codes))],
            "所属行业": ["信息技术"] * len(codes),
            "总市值": [100.0] * len(codes),
            "权重": [weight] * len(codes),
        }
    )


def _sina_df(codes: list[str] | None = None) -> pd.DataFrame:
    codes = codes or _codes()
    return pd.DataFrame({"code": codes, "name": [f"样本{i}" for i in range(len(codes))]})


def _stock_cons_df(codes: list[str] | None = None) -> pd.DataFrame:
    codes = codes or _codes()
    return pd.DataFrame({"品种代码": codes, "品种名称": [f"样本{i}" for i in range(len(codes))], "纳入日期": ["2025-01-01"] * len(codes)})


class FakeAk:
    __version__ = "test-akshare"

    def __init__(
        self,
        cni=None,
        csindex=None,
        sina=None,
        stock_cons=None,
        cni_exc: Exception | None = None,
        csindex_exc: Exception | None = None,
        sina_exc: Exception | None = None,
        stock_cons_exc: Exception | None = None,
    ):
        self.cni = cni if cni is not None else _cni_df()
        self.csindex = csindex
        self.sina = sina if sina is not None else _sina_df()
        self.stock_cons = stock_cons if stock_cons is not None else _stock_cons_df()
        self.cni_exc = cni_exc
        self.csindex_exc = csindex_exc or RuntimeError("csindex unavailable")
        self.sina_exc = sina_exc
        self.stock_cons_exc = stock_cons_exc

    def index_detail_cni(self, symbol: str):  # noqa: ARG002
        if self.cni_exc:
            raise self.cni_exc
        return self.cni.copy()

    def index_stock_cons_weight_csindex(self, symbol: str):  # noqa: ARG002
        if self.csindex_exc:
            raise self.csindex_exc
        return self.csindex.copy()

    def index_stock_cons_sina(self, symbol: str):  # noqa: ARG002
        if self.sina_exc:
            raise self.sina_exc
        return self.sina.copy()

    def index_stock_cons(self, symbol: str):  # noqa: ARG002
        if self.stock_cons_exc:
            raise self.stock_cons_exc
        return self.stock_cons.copy()


class GemAnchorWeightsReferenceDateTest(unittest.TestCase):
    def test_historical_reference_does_not_return_or_write_live_weights(self):
        provider = DataProviderManager()
        history = dt.date(2026, 12, 15)
        api = FakeAk(cni=_cni_df(sample_date="2026-11-30"))
        with tempfile.TemporaryDirectory() as tmp, patch.object(dt, "datetime", WeightClock):
            path = Path(tmp) / "gem_anchor_weights.json"
            with patch.object(api, "index_detail_cni", wraps=api.index_detail_cni) as fetch:
                rejected = provider.get_gem_anchor_weights(cache_path=path, ak_module=api, today=history)
                self.assertFalse(rejected.ok)
                self.assertFalse(path.exists())
                fetch.assert_not_called()

                current = WeightClock.instant.date()
                fresh = provider.get_gem_anchor_weights(cache_path=path, ak_module=api, today=current)
                self.assertTrue(fresh.ok, fresh.error_message)
                self.assertEqual(fresh.as_of, "2026-11-30")
                self.assertEqual(fresh.data["source_proof"]["fetched_at"], WeightClock.now(dt.timezone.utc).isoformat())
                disk = path.read_bytes()
                self.assertEqual(fresh.data, json.loads(disk))
                cached = provider.get_gem_anchor_weights(cache_path=path, ak_module=api, today=current)
                self.assertTrue(cached.ok, cached.error_message)
                self.assertEqual(cached.data, fresh.data)

                rejected = provider.get_gem_anchor_weights(cache_path=path, ak_module=api, today=history)
                self.assertFalse(rejected.ok)
                self.assertEqual(path.read_bytes(), disk)
                fetch.assert_called_once()

    def test_historical_reference_reuses_provable_stale_cache(self):
        provider = DataProviderManager()
        api = FakeAk(cni=_cni_df(sample_date="2026-11-30"))
        with tempfile.TemporaryDirectory() as tmp, patch.object(dt, "datetime", WeightClock):
            path = Path(tmp) / "gem_anchor_weights.json"
            cached_at = dt.datetime(2026, 12, 2, 10, tzinfo=MARKET_TZ)
            with patch.object(WeightClock, "instant", cached_at):
                original = provider.get_gem_anchor_weights(cache_path=path, ak_module=api, today=cached_at.date())
            self.assertTrue(original.ok, original.error_message)
            disk = path.read_bytes()
            result = provider.get_gem_anchor_weights(
                cache_path=path, ttl_days=7, ak_module=api, today=dt.date(2026, 12, 15),
            )
            self.assertTrue(result.ok, result.error_message)
            self.assertTrue(result.stale)
            self.assertEqual(result.data, original.data)
            self.assertEqual(path.read_bytes(), disk)

    def test_refresh_crossing_shanghai_midnight_does_not_publish_future_proof(self):
        api = FakeAk(cni=_cni_df(sample_date="2026-11-30"))
        current = WeightClock.instant
        before_midnight = current - dt.timedelta(minutes=6)

        def fetch(symbol):
            WeightClock.instant = current
            return api.cni.copy()

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(dt, "datetime", WeightClock),
            patch.object(WeightClock, "instant", before_midnight),
            patch.object(api, "index_detail_cni", side_effect=fetch),
        ):
            path = Path(tmp) / "gem_anchor_weights.json"
            result = DataProviderManager().get_gem_anchor_weights(
                cache_path=path, ak_module=api, today=before_midnight.date(),
            )
            self.assertFalse(result.ok)
            self.assertIn("fetched_at is in the future", result.error_message)
            self.assertFalse(path.exists())


class GemAnchorWeightsProviderTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(dt, "datetime", WeightClock))
        self.enterContext(patch.object(WeightClock, "instant", dt.datetime.combine(TODAY, dt.time(15), MARKET_TZ)))

    def _cache_path(self, tmp: str) -> Path:
        return Path(tmp) / "gem_anchor_weights.json"

    def _seed_early_cache(self, path: Path):
        early = dt.datetime(2026, 5, 1, 15, tzinfo=MARKET_TZ)
        with patch.object(WeightClock, "instant", early):
            return load_gem_anchor_weights("399006", path, 30, 30, ak_module=FakeAk(), today=early.date())

    def test_cni_success_writes_schema2_cache(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._cache_path(tmp)
            res = load_gem_anchor_weights("399006", path, 30, 30, ak_module=FakeAk(), today=TODAY)
            self.assertTrue(res.ok, res.error_message)
            self.assertEqual(res.provider, "cni.index_detail_cni")
            self.assertFalse(res.stale)
            self.assertEqual(len(res.data["weights"]), 30)
            self.assertEqual(len(res.data["constituents"]), 100)
            self.assertTrue(path.exists())
            cached = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(cached["schema_version"], 2)
            self.assertEqual(cached["source_proof"]["selected_source"], "cni.index_detail_cni")
            self.assertEqual(cached["source_proof"]["row_count"], 100)
            self.assertAlmostEqual(cached["source_proof"]["full_weight_sum"], 99.99, places=6)
            self.assertIn("code_set_sha256", cached["source_proof"])

    def test_provider_entry_wraps_helper_result(self):
        with tempfile.TemporaryDirectory() as tmp:
            res = DataProviderManager().get_gem_anchor_weights(
                index_code="399006",
                cache_path=self._cache_path(tmp),
                ttl_days=30,
                top_n=30,
                ak_module=FakeAk(),
                today=TODAY,
            )
            self.assertTrue(res.ok, res.error_message)
            self.assertEqual(res.provider, "cni.index_detail_cni")
            self.assertEqual(len(res.data["weights"]), 30)

    def test_default_provider_path_reads_the_checkout_cache(self):
        repo = Path(__file__).resolve().parents[1]
        path = repo / "data" / "gem_anchor_weights.json"
        cached = json.loads(path.read_text(encoding="utf-8"))
        today = dt.date.fromisoformat(cached["updated_date"])
        written = dt.datetime.fromisoformat(cached["source_proof"]["fetched_at"])
        with (
            patch.dict("os.environ", {"STOCK_BASE_DIR": str(repo)}),
            patch.object(WeightClock, "instant", written),
            patch("core.gem_anchor_weights._refresh_live", side_effect=AssertionError("expected local cache")),
        ):
            result = DataProviderManager().get_gem_anchor_weights(today=today)
        self.assertTrue(result.ok, result.error_message)
        self.assertEqual(result.as_of, cached["source_proof"]["sample_date"])

    def test_csindex_failure_does_not_block_cni_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake = FakeAk(csindex_exc=ValueError("Excel file format cannot be determined"))
            res = load_gem_anchor_weights("399006", self._cache_path(tmp), 30, 30, ak_module=fake, today=TODAY)
            self.assertTrue(res.ok, res.error_message)
            self.assertEqual(res.provider, "cni.index_detail_cni")

    def test_all_weight_sources_fail_without_cache(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake = FakeAk(cni_exc=RuntimeError("cni down"), csindex_exc=RuntimeError("csindex down"))
            res = load_gem_anchor_weights("399006", self._cache_path(tmp), 30, 30, ak_module=fake, today=TODAY)
            self.assertFalse(res.ok)
            self.assertIn("live_error", res.error_message)

    def test_weight_sum_out_of_range_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake = FakeAk(cni=_cni_df(total_weight=80.0))
            res = load_gem_anchor_weights("399006", self._cache_path(tmp), 30, 30, ak_module=fake, today=TODAY)
            self.assertFalse(res.ok)
            self.assertIn("weight_sum", res.error_message)

    def test_row_count_out_of_range_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake = FakeAk(cni=_cni_df(codes=_codes(50)))
            res = load_gem_anchor_weights("399006", self._cache_path(tmp), 30, 30, ak_module=fake, today=TODAY)
            self.assertFalse(res.ok)
            self.assertIn("row_count", res.error_message)

    def test_stale_cache_used_when_live_refresh_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._cache_path(tmp)
            ok = self._seed_early_cache(path)
            self.assertTrue(ok.ok, ok.error_message)
            payload = json.loads(path.read_text(encoding="utf-8"))
            payload["updated_date"] = "2026-04-20"
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            fake = FakeAk(cni_exc=RuntimeError("cni down"), csindex_exc=RuntimeError("csindex down"))
            res = load_gem_anchor_weights("399006", path, 30, 30, ak_module=fake, today=TODAY)
            self.assertTrue(res.ok, res.error_message)
            self.assertTrue(res.stale)

    def test_expired_cache_rejected_when_live_refresh_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._cache_path(tmp)
            ok = self._seed_early_cache(path)
            self.assertTrue(ok.ok, ok.error_message)
            payload = json.loads(path.read_text(encoding="utf-8"))
            payload["updated_date"] = "2026-02-01"
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            fake = FakeAk(cni_exc=RuntimeError("cni down"), csindex_exc=RuntimeError("csindex down"))
            res = load_gem_anchor_weights("399006", path, 30, 30, ak_module=fake, today=TODAY)
            self.assertFalse(res.ok)

    def test_crosscheck_mismatch_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake = FakeAk(sina=_sina_df(_codes(100, 600001)), stock_cons=_stock_cons_df(_codes(100, 600001)))
            res = load_gem_anchor_weights("399006", self._cache_path(tmp), 30, 30, ak_module=fake, today=TODAY)
            self.assertFalse(res.ok)
            self.assertIn("overlap", res.error_message)

    def test_old_or_forged_cache_without_constituents_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._cache_path(tmp)
            forged = {
                "schema_version": 2,
                "updated_date": TODAY.isoformat(),
                "index_code": "399006",
                "index_name": "创业板指",
                "weights": {"300001": 1.0},
                "names": {"300001": "样本0"},
                "source_proof": {
                    "selected_source": "cni.index_detail_cni",
                    "sample_date": SAMPLE_DATE,
                    "row_count": 100,
                    "valid_row_count": 100,
                    "selected_top_n": 30,
                    "full_weight_sum": 99.99,
                    "top_weight_sum": 30.0,
                    "code_set_sha256": "fake",
                    "validation": {"sample_date_ok": True},
                },
            }
            path.write_text(json.dumps(forged, ensure_ascii=False), encoding="utf-8")
            fake = FakeAk(cni_exc=RuntimeError("cni down"), csindex_exc=RuntimeError("csindex down"))
            res = load_gem_anchor_weights("399006", path, 30, 30, ak_module=fake, today=TODAY)
            self.assertFalse(res.ok)
            self.assertIn("constituents", res.error_message)

    def test_cache_top_weights_are_derived_from_full_constituents(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._cache_path(tmp)
            ok = load_gem_anchor_weights("399006", path, 30, 30, ak_module=FakeAk(), today=TODAY)
            self.assertTrue(ok.ok, ok.error_message)
            payload = json.loads(path.read_text(encoding="utf-8"))
            payload["weights"] = {"600001": 99.0}
            payload["names"] = {"600001": "伪造"}
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            fake = FakeAk(cni_exc=RuntimeError("cni down"), csindex_exc=RuntimeError("csindex down"))
            res = load_gem_anchor_weights("399006", path, 30, 30, ak_module=fake, today=TODAY)
            self.assertTrue(res.ok, res.error_message)
            self.assertNotIn("600001", res.data["weights"])
            self.assertEqual(len(res.data["weights"]), 30)

    def test_tampered_full_universe_hash_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._cache_path(tmp)
            ok = load_gem_anchor_weights("399006", path, 30, 30, ak_module=FakeAk(), today=TODAY)
            self.assertTrue(ok.ok, ok.error_message)
            payload = json.loads(path.read_text(encoding="utf-8"))
            payload["constituents"][0]["code"] = "600001"
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            fake = FakeAk(cni_exc=RuntimeError("cni down"), csindex_exc=RuntimeError("csindex down"))
            res = load_gem_anchor_weights("399006", path, 30, 30, ak_module=fake, today=TODAY)
            self.assertFalse(res.ok)
            self.assertIn("proof mismatch", res.error_message)


if __name__ == "__main__":
    unittest.main()
