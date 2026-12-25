"""Offline unit tests for the credential-safe THS REST client and normalizer."""
from __future__ import annotations

import unittest
from unittest import mock

import httpx

from core import ths_client
from scripts import quant_herd_daily as daily

SENTINEL_KEY = "sk-fuyao-sentinel-must-never-leak-987654321"


def _make_client(handler):
    return httpx.Client(transport=httpx.MockTransport(handler), timeout=ths_client.THS_HTTP_TIMEOUT)


class ThsClientTests(unittest.TestCase):
    def test_get_api_key_from_env_trims_and_defaults_empty(self):
        self.assertEqual(ths_client.get_api_key_from_env({}), "")
        self.assertEqual(
            ths_client.get_api_key_from_env({ths_client.THS_API_KEY_ENV: f"  {SENTINEL_KEY}\n"}),
            SENTINEL_KEY,
        )

    def test_missing_or_blank_key_fails_before_network(self):
        called = []

        def handler(request):
            called.append(request)
            return httpx.Response(200, json={"code": 0, "data": {"item": []}})

        with _make_client(handler) as client:
            for bad_key in ("", "   ", None):
                with self.assertRaises(ValueError):
                    ths_client.fetch_a_share_ticker_names(api_key=bad_key, client=client)
                with self.assertRaises(ValueError):
                    ths_client.fetch_a_share_prices_snapshot(api_key=bad_key, client=client)
        self.assertEqual(called, [])

    def test_key_sent_only_in_header_and_scrubbed_from_all_errors(self):
        seen = []

        def ok_handler(request):
            seen.append(request)
            if request.url.path.endswith("/tickers/list"):
                return httpx.Response(200, json={
                    "code": 0,
                    "data": {"item": [{"ticker": "600519", "thscode": "600519.SH", "name": "贵州茅台"}]},
                })
            return httpx.Response(200, json={
                "code": 0,
                "data": {"timestamp": 1798167397000, "total": 1, "item": [{"thscode": "600519.SH", "ticker": "600519"}]},
            })

        with _make_client(ok_handler) as client:
            names = ths_client.fetch_a_share_ticker_names(api_key=SENTINEL_KEY, client=client)
            items, ts = ths_client.fetch_a_share_prices_snapshot(api_key=SENTINEL_KEY, client=client)
        self.assertEqual(names, {"600519": "贵州茅台"})
        self.assertEqual(len(items), 1)
        self.assertEqual(ts, 1798167397000)
        for req in seen:
            self.assertEqual(req.headers.get("X-api-key"), SENTINEL_KEY)
            self.assertNotIn(SENTINEL_KEY, str(req.url))

        error_cases = [
            lambda req: httpx.Response(401, json={"code": 2001, "message": f"bad key {SENTINEL_KEY}"}),
            lambda req: httpx.Response(403, json={"code": 2003, "message": f"forbidden {SENTINEL_KEY}"}),
            lambda req: httpx.Response(429, json={"code": 4001, "message": f"daily_limited {SENTINEL_KEY}"}),
            lambda req: httpx.Response(500, text=f"server error {SENTINEL_KEY}"),
            lambda req: httpx.Response(200, json={"code": 2001, "message": f"invalid {SENTINEL_KEY}"}),
            lambda req: httpx.Response(200, json={"code": 2003, "message": f"missing {SENTINEL_KEY}"}),
            lambda req: httpx.Response(200, json={"code": 4001, "message": f"daily_limited {SENTINEL_KEY}"}),
            lambda req: httpx.Response(200, text=f"not json {SENTINEL_KEY}"),
            lambda req: (_ for _ in ()).throw(httpx.ConnectTimeout(f"timeout {SENTINEL_KEY}", request=req)),
        ]
        with mock.patch.object(ths_client.time, "sleep"):
            for idx, handler in enumerate(error_cases):
                with self.subTest(case=idx), _make_client(handler) as client:
                    with self.assertRaises(ths_client.ThsClientError) as ctx:
                        ths_client.fetch_a_share_prices_snapshot(api_key=SENTINEL_KEY, client=client)
                    self.assertNotIn(SENTINEL_KEY, str(ctx.exception))
                    self.assertNotIn(SENTINEL_KEY, repr(ctx.exception.args))

    def test_rate_limited_retries_while_daily_limited_fails_fast(self):
        attempts = []

        def rate_limit_then_ok(request):
            attempts.append(1)
            if len(attempts) == 1:
                return httpx.Response(429, json={"code": 4001, "message": "rate_limited"})
            return httpx.Response(200, json={"code": 0, "data": {"timestamp": 1234567890000, "total": 1, "item": [{"ticker": "000001"}]}})

        with mock.patch.object(ths_client.time, "sleep") as sleep_mock, _make_client(rate_limit_then_ok) as client:
            items, ts = ths_client.fetch_a_share_prices_snapshot(api_key=SENTINEL_KEY, client=client)
        self.assertEqual(len(attempts), 2)
        self.assertEqual(len(items), 1)
        self.assertEqual(ts, 1234567890000)
        sleep_mock.assert_called_once()

        daily_calls = []

        def daily_limit(request):
            daily_calls.append(1)
            return httpx.Response(429, json={"code": 4001, "message": "daily_limited"})

        with mock.patch.object(ths_client.time, "sleep") as sleep_mock, _make_client(daily_limit) as client:
            with self.assertRaisesRegex(ths_client.ThsClientError, "daily_limited"):
                ths_client.fetch_a_share_prices_snapshot(api_key=SENTINEL_KEY, client=client)
        self.assertEqual(len(daily_calls), 1)
        sleep_mock.assert_not_called()

    def test_biz_rate_limited_retries_and_recovers(self):
        calls = []

        def handler(request):
            calls.append(1)
            if len(calls) == 1:
                return httpx.Response(200, json={"code": 4001, "message": "rate_limited"})
            return httpx.Response(200, json={"code": 0, "data": {"timestamp": 1798167397000, "total": 0, "item": []}})

        with mock.patch.object(ths_client.time, "sleep") as sleep_mock, _make_client(handler) as client:
            items, ts = ths_client.fetch_a_share_prices_snapshot(api_key=SENTINEL_KEY, client=client)
        self.assertEqual(len(calls), 2)
        self.assertEqual(items, [])
        self.assertEqual(ts, 1798167397000)
        sleep_mock.assert_called_once()

    def test_pagination_total_stop_and_boolean_rejection(self):
        offsets_tickers = []
        offsets_snap = []

        def handler(request):
            offset = int(request.url.params["offset"])
            if request.url.path.endswith("/tickers/list"):
                offsets_tickers.append(offset)
                if offset == 0:
                    return httpx.Response(200, json={"code": 0, "data": {"item": [
                        {"ticker": "600000", "thscode": "600000.SH", "name": "浦发银行"},
                        {"ticker": "000001", "thscode": "000001.SZ", "name": "平安银行"},
                    ]}})
                return httpx.Response(200, json={"code": 0, "data": {"item": [
                    {"thscode": "830001.BJ", "name": "北交样本"},
                ]}})
            offsets_snap.append(offset)
            if offset == 0:
                return httpx.Response(200, json={"code": 0, "data": {
                    "timestamp": True,
                    "total": 4,
                    "item": [
                        {"thscode": "600000.SH", "ticker": "600000", "last_price": 10.5, "price_change_ratio_pct": 1.2, "turnover": 250_000_000},
                        {"thscode": "000001.SZ", "ticker": "000001", "last_price": True, "price_change_ratio_pct": False, "turnover": True},
                    ],
                }})
            return httpx.Response(200, json={"code": 0, "data": {
                "timestamp": 1798167399000,
                "total": 4,
                "item": [
                    {"thscode": "830001.BJ", "ticker": "830001", "last_price": 8.0, "price_change_ratio_pct": -0.5, "turnover": 50_000_000},
                    {"thscode": "600001.SH", "ticker": "600001", "last_price": 5.0, "price_change_ratio_pct": 0.0, "turnover": 100_000_000},
                ],
            }})

        with _make_client(handler) as client:
            names = ths_client.fetch_a_share_ticker_names(api_key=SENTINEL_KEY, client=client, page_size=2)
            items, ts = ths_client.fetch_a_share_prices_snapshot(api_key=SENTINEL_KEY, client=client, page_size=2)

        self.assertEqual(offsets_tickers, [0, 2])
        self.assertEqual(offsets_snap, [0, 2])
        self.assertEqual(names, {"600000": "浦发银行", "000001": "平安银行", "830001": "北交样本"})
        self.assertEqual(ts, 1798167399000)
        self.assertEqual(len(items), 4)

    def test_fetch_today_universe_ths_normalizes_turnover_to_yi_and_rejects_booleans(self):
        raw_items = [
            {
                "thscode": f"{i + 1:06d}.{'SH' if i >= 1500 else 'SZ'}",
                "ticker": f"{i + 1:06d}",
                "last_price": 12.0 if i else True,
                "price_change_ratio_pct": 2.5 if i else False,
                "turnover": 200_000_000 if i else True,
            }
            for i in range(2600)
        ]
        names = {f"{i + 1:06d}": f"Stock {i + 1}" for i in range(2600)}
        with (
            mock.patch.object(daily, "fetch_a_share_ticker_names", return_value=names),
            mock.patch.object(daily, "fetch_a_share_prices_snapshot", return_value=(raw_items, 1798167397000)),
        ):
            rows = daily.fetch_today_universe_ths(SENTINEL_KEY)
        self.assertEqual(len(rows), 2600)
        by_code = {r["code"]: r for r in rows}
        self.assertEqual(by_code["000001"]["latest_price"], 0.0)
        self.assertEqual(by_code["000001"]["change_pct"], 0.0)
        self.assertEqual(by_code["000001"]["turnover_amount"], 0.0)
        self.assertAlmostEqual(by_code["000002"]["turnover_amount"], 2.0)
        self.assertEqual(by_code["000002"]["quote_time_raw"], 1798167397000)
        self.assertEqual(by_code["000002"]["market"], "SZ")
        self.assertEqual(by_code["002000"]["market"], "SH")


if __name__ == "__main__":
    unittest.main()
