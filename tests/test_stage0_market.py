import datetime as dt
import json
import logging
import sys
from contextlib import nullcontext
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import httpx
import pytest

import evening_review as review
from core import data_provider, evening_candidate_book
from core.trading_calendar import MARKET_TZ
from scripts import quant_herd_daily as daily
from scripts import quant_herd_pnl as pnl


DAY = dt.date(2026, 12, 14)
LOGGER = logging.getLogger(__name__)
HTTP_CLIENT = httpx.Client


def at(hour, minute=0):
    return dt.datetime.combine(DAY, dt.time(hour, minute), MARKET_TZ)


class Clock(dt.datetime):
    instant = at(21)

    @classmethod
    def now(cls, tz=None):
        return cls.instant.astimezone(tz) if tz else cls.instant.replace(tzinfo=None)


@pytest.fixture
def evening(monkeypatch):
    monkeypatch.setattr(review.dt, "datetime", Clock)
    monkeypatch.setattr(Clock, "instant", at(21))
    monkeypatch.setattr(review, "MIN_SPOT_TOTAL", 1)
    monkeypatch.setattr(review, "MIN_TENCENT_SPOT_COVERAGE", 0.5)
    monkeypatch.setattr(review, "retry_fetch", lambda _step, _source, _logger, fetch, **_options: fetch())


def wire(symbol, stamp, *, code=None, price=10, move=1, turnover=20000, volume_ratio=3):
    fields = [""] * 50
    fields[1], fields[2], fields[3], fields[30], fields[32] = (
        "样本", code or symbol[2:], str(price), stamp, str(move),
    )
    fields[37], fields[38], fields[44], fields[49] = str(turnover), "20", "400", str(volume_ratio)
    return f'v_{symbol}="' + "~".join(fields) + '";'


def spots(stamp):
    return pd.DataFrame({"代码": ["600001", "900001", "200001"], "名称": ["甲", "乙", "丙"],
                         "最新价": [10, 20, 30], "涨跌幅": [1, 2, 3], "quote_time": [stamp] * 3})


@pytest.mark.parametrize(("provider", "raw"), [
    ("tencent", False), ("sina", False), ("eastmoney", False),
    ("tencent", True), ("sina", True), ("eastmoney", True), (None, True),
])
def test_history_adjustment_stays_fixed_across_providers(monkeypatch, provider, raw):
    monkeypatch.setattr(data_provider, "datetime", Clock)
    monkeypatch.setattr(Clock, "instant", at(21))
    day = DAY.isoformat()
    price = 20 if raw else 10
    raw_bar = [day, "20", "20", "21", "19", "1000"]
    qfq_bar = [day, "10", "10", "11", "9", "1000"]
    tencent_bars = {"day": [raw_bar], "qfqday": [qfq_bar]}
    if provider != "tencent":
        del tencent_bars["day" if raw else "qfqday"]
    tencent = Mock(return_value=httpx.Response(200, request=httpx.Request("GET", "https://synthetic.invalid"),
                                              json={"data": {"sh600001": tencent_bars}}))
    sina = Mock(return_value=pd.DataFrame([{"date": day, "close": price}])
                if provider == "sina" else pd.DataFrame())
    em_data = {"code": "600001", "market": 1, "klines": [f"{day},{price},{price},{price},{price},1000,20000,0,0,0,0"]}
    eastmoney = Mock(return_value=SimpleNamespace(json=lambda: {"data": em_data if provider == "eastmoney" else None}))
    monkeypatch.setattr(data_provider.httpx, "get", tencent)
    monkeypatch.setattr(data_provider.ak, "stock_zh_a_daily", sina)
    monkeypatch.setattr(data_provider.requests, "get", eastmoney)

    manager = data_provider.DataProviderManager(failure_threshold=1)
    result = manager.fetch_hist("600001", day, day, **({"adjust": ""} if raw else {}))

    assert tencent.call_args.kwargs["params"]["param"].rsplit(",", 1)[1] == ("" if raw else "qfq")
    if provider != "tencent":
        sina.assert_called_once_with(symbol="sh600001", adjust="" if raw else "qfq")
    if provider in ("eastmoney", None):
        assert eastmoney.call_args.kwargs["params"]["fqt"] == ("0" if raw else "1")
    if provider is None:
        assert result.ok is False and result.data is None
        default = manager.fetch_hist("600001", day, day)
        assert default.ok and default.provider == "tencent"
        assert default.data["close"].tolist() == [10]
    else:
        assert result.ok and result.provider == provider
        assert result.data["close"].tolist() == [price]


@pytest.mark.parametrize(
    ("code", "exchange", "in_a_pool"),
    [
        ("920001", "bj", True),
        ("830001", "bj", True),
        ("430001", "bj", True),
        ("900001", "sh", False),
        ("200001", "sz", False),
        ("600001", "sh", True),
        ("000001", "sz", True),
        ("300001", "sz", True),
        ("600001x", "", False),
    ],
)
def test_exchange_prefix_and_a_share_universe(code, exchange, in_a_pool):
    from core.stock_symbol import exchange_prefix, is_a_share

    assert exchange_prefix(code) == exchange
    assert is_a_share(code) is in_a_pool


def test_prefix_routing_and_b_share_filter(evening):
    for code, exchange in (("920001", "bj"), ("900001", "sh"), ("200001", "sz")):
        symbol = exchange + code
        assert data_provider._validate_code(code)
        assert data_provider._exchange_prefixed_symbol(code) == symbol
        assert review.tencent_symbol_from_code(code) == symbol
        assert daily._tencent_symbol_from_stock({"code": code}) == symbol
        assert daily._parse_tencent_quote_line(wire(symbol, at(15).isoformat()))["symbol"] == symbol.upper()
    assert list(review.parse_spot_dataframe(spots(at(15)), "spot_em", DAY)["spot_lookup"]) == ["600001"]


@pytest.mark.parametrize("origin", ("demon", "mx_constituents", "em_constituents", "mx_leader"))
def test_evening_candidate_producers_keep_only_a_shares(evening, monkeypatch, origin):
    rows = [{"代码": code, "名称": code, "涨跌幅": 8, "连板数": 2}
            for code in ("900001.SH", "200001.SZ", "920001.BJ")]
    monkeypatch.setattr(review, "_mx_request", lambda *args: {"allResults": {"result": {"dataList": rows}}})
    if origin == "demon":
        stocks, _ = review.fetch_mx_demon_stocks([], LOGGER)
    elif origin == "mx_constituents":
        stocks = review.fetch_mx_concept_stocks("样本概念", LOGGER, api_key="fixture", top_n=1)
    elif origin == "em_constituents":
        monkeypatch.setattr(review.ak, "stock_board_concept_cons_em", lambda **kwargs: pd.DataFrame(rows))
        stocks = review.collect_concept_constituents("样本概念", {}, LOGGER)
    else:
        monkeypatch.setattr(review, "MIN_CONCEPT_COUNT", 1)
        concepts = review.parse_concepts_from_mx([
            {"name": f"样本概念{index}", "change_pct": 8, "leader": {"code": row["代码"], "name": row["名称"]}}
            for index, row in enumerate(rows)
        ])
        stocks = [stock for concept in concepts for stock in concept["top_gainers"]]
    assert [stock["code"] for stock in stocks] == ["920001"]


def test_candidate_book_rejects_b_shares_before_enrichment_or_role_assignment(monkeypatch):
    rows = [{"code": code, "name": code, "limit_up_count": 2} for code in ("900001.SH", "200001.SZ", "920001.BJ")]
    provider = SimpleNamespace(fetch_hist=Mock(return_value=SimpleNamespace(ok=False)))
    monkeypatch.setattr(evening_candidate_book.report_context_store, "load_report_context", dict)
    monkeypatch.setattr(evening_candidate_book, "_theme_registry_lookup", lambda _: {})
    book = evening_candidate_book.build_mainline_candidate_book(
        market_date=DAY.isoformat(), concepts=[{"name": "样本概念", "top_gainers": rows}],
        demon_stocks=rows, spot_lookup={}, logger=None, provider=provider,
    )
    assert [call.args[0] for call in provider.fetch_hist.call_args_list] == ["920001"]
    assert book["diagnostics"]["candidate_count"] == 1
    assert [row["code"] for row in book["all_stock_roles"]["emotion_dragon"]] == ["920001"]
    assert [row["code"] for row in book["compatibility"]["demon_stocks"]] == ["920001"]


@pytest.mark.parametrize("complete", (False, True))
def test_sina_scan_collects_identity_before_quote_filters(evening, monkeypatch, complete):
    manager = data_provider.DataProviderManager()
    row = {"latest_price": 10, "change_pct": 1, "quote_time": at(15).isoformat()}
    scan = data_provider._SinaRows([
        row | {"code": "600001", "name": "甲"},
        row | {"code": "600002", "name": "乙", "quote_time": None},
        row | {"code": "900001", "name": "沪B"},
    ], complete=complete)
    with monkeypatch.context() as patched:
        patched.setattr(data_provider, "datetime", Clock)
        patched.setattr(manager, "_fetch_sina_hqnode", lambda **kwargs: scan)
        result = manager.get_spot_snapshot()
    assert result.ok and result.partial
    assert result.data["代码"].tolist() == ["600001"]
    assert result.universe == ({"600001": "甲", "600002": "乙"} if complete else None)
    assert result.universe_updated_at == (at(21).isoformat() if complete else "")


def test_pnl_directed_eastmoney_ids_keep_the_b_share_exchange():
    assert pnl._infer_secid("900001") == "1.900001"
    assert pnl._infer_secid("200001") == "0.200001"
    with pytest.raises(ValueError):
        pnl._infer_secid("920001")


@pytest.mark.parametrize(("scanned", "usable"), [
    ("2026-12-11T18:30:00+08:00", True),
    ("2026-12-10T18:30:00+08:00", False),
    ("2026-12-13T18:30:00+08:00", False),
    ("2026-12-14T21:00:00.000000001+08:00", False),
    ("2026-12-14", False),
    ("17:00:00", False),
    (None, False),
])
def test_universe_ttl_and_full_rescan(evening, monkeypatch, scanned, usable):
    cached = {"universe": {"600001": "样本"}, "universe_updated_at": scanned,
              "spot_lookup": {"600001": {"name": "旧数据", "price": 99, "change_pct": 99}}}
    quote = Mock(return_value=wire("sh600001", at(15).isoformat(), move=1))
    full_scan = Mock(return_value=spots(at(15).isoformat()))
    monkeypatch.setattr(review, "fetch_provider_spot_snapshot", Mock(side_effect=RuntimeError("offline source unavailable")))
    monkeypatch.setattr(review, "_tencent_quotes", quote)
    monkeypatch.setattr(review.ak, "stock_zh_a_spot_em", full_scan)
    spot = review.collect_spot_data(LOGGER, cached=cached, trade_date=DAY)
    if usable:
        quote.assert_called_once_with(["sh600001"])
        full_scan.assert_not_called()
        assert spot["universe_updated_at"] == scanned
    else:
        quote.assert_not_called()
        full_scan.assert_called_once_with()
        assert spot["universe_updated_at"] == at(21).isoformat()
    assert spot["universe"] == {"600001": "样本" if usable else "甲"}
    assert spot["spot_lookup"]["600001"]["change_pct"] == 1
    assert spot["spot_lookup"]["600001"]["price"] == 10


def test_universe_ages_by_trading_sessions_on_holidays(evening, monkeypatch):
    clock = dt.datetime(2026, 10, 8, 21, tzinfo=MARKET_TZ)
    monkeypatch.setattr(Clock, "instant", clock)
    quotes = Mock(return_value=wire("sh600001", "20261008150000"))
    monkeypatch.setattr(review, "fetch_provider_spot_snapshot", Mock(side_effect=RuntimeError("offline source unavailable")))
    monkeypatch.setattr(review.ak, "stock_zh_a_spot_em", Mock(side_effect=RuntimeError("offline source unavailable")))
    monkeypatch.setattr(review, "_tencent_quotes", quotes)
    spot = review.collect_spot_data(LOGGER, cached={
        "universe": {"600001": "样本"}, "universe_updated_at": "2026-09-30T18:00:00+08:00",
    }, trade_date=clock.date())
    quotes.assert_called_once_with(["sh600001"])
    assert spot["source"] == "spot_tencent"


def test_market_cache_persists_universe_separate_from_display(evening, monkeypatch, tmp_path):
    path = tmp_path / "cache.json"
    scanned = "2026-12-11T21:00:00+08:00"
    monkeypatch.setattr(review, "CACHE_FILE", path)
    monkeypatch.setattr(review, "_collect_live_concepts", lambda *args: None)
    observation = at(21).isoformat()
    report_cache = {"date": DAY.isoformat(), "updated_at": observation, "concepts_observed_at": observation,
                    "concepts": [{"name": "样本", "change_pct": 1}], "index_data": {"turnover_total": 100}}
    spot = {"universe": {"600001": "样本"}, "universe_updated_at": scanned, "advancers": 5,
            "spot_lookup": {"600001": {"name": "样本", "price": 99, "change_pct": 99}}}
    review.save_market_cache(report_cache | {"spot_data": spot}, LOGGER)
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["spot_data"] == {
        "spot_lookup": {"600001": {"code": "600001", "name": "样本"}},
        "universe_updated_at": scanned, "advancers": 5,
    }
    assert review._cached_universe(saved["spot_data"], DAY, at(21))["universe"] == {"600001": "样本"}
    assert review.collect_concepts({}, LOGGER, cached=saved, market_date=DAY.isoformat()) == saved["concepts"]


@pytest.mark.parametrize(("observed_hour", "stamp", "accepted"), [
    (10, "2026-12-14T09:55:00+08:00", True),
    (10, "2026-12-14T09:54:59.999999999+08:00", False),
    (10, "2026-12-14T10:00:00.000000001+08:00", False),
    (21, "2026-12-14T14:55:00+08:00", True),
    (21, "2026-12-14T15:05:00+08:00", True),
    (21, "2026-12-14T15:05:00.000000001+08:00", False),
    (21, "2026-12-14T14:54:59.999999999+08:00", False),
    (21, "2026-12-14T16:14:59+08:00", False),
    (21, "2026-12-11T15:00:00+08:00", False),
    (21, "", False),
])
def test_tencent_does_not_mask_a_blocked_row(evening, monkeypatch, observed_hour, stamp, accepted):
    instant = at(observed_hour)
    baseline = at(15) if observed_hour >= 15 else instant
    monkeypatch.setattr(Clock, "instant", instant)
    monkeypatch.setattr(review, "_tencent_quotes", lambda _: "\n".join((
        wire("sh600001", stamp), wire("sh600002", baseline.isoformat()),
    )))
    frame, _ = review.fetch_tencent_spot_snapshot({"spot_lookup": {"600001": {}, "600002": {}}}, DAY)
    assert ("600001" in set(frame["代码"])) is accepted
    assert frame.attrs.get("quote_status") == (None if accepted else "QUOTE_STALE_BLOCKED")


def test_directed_b_share_empty_is_a_quality_block_even_with_fresh_a_share(evening, monkeypatch):
    quotes = Mock(return_value=wire("sh600001", at(15).isoformat()))
    monkeypatch.setattr(review, "_tencent_quotes", quotes)
    frame, _ = review.fetch_tencent_spot_snapshot({"spot_lookup": {"600001": {}, "900001": {}}}, DAY)
    quotes.assert_called_once_with(["sh600001", "sh900001"])
    assert frame.attrs["quote_status"] == "QUOTE_STALE_BLOCKED"


def test_tencent_wrong_identity_and_future_by_batch_observation(evening, monkeypatch):
    monkeypatch.setattr(Clock, "instant", at(15, 2))
    monkeypatch.setattr(review, "TENCENT_SPOT_CHUNK_SIZE", 1)

    def quotes(symbols):
        if symbols == ["sh600001"]:
            return wire("sh600001", at(15, 4).isoformat())
        monkeypatch.setattr(Clock, "instant", at(15, 5))
        return "\n".join((wire("sh600002", at(15).isoformat(), code="600001"),
                          wire("sh600002", at(15).isoformat()), wire("sh600003", at(15).isoformat())))

    monkeypatch.setattr(review, "_tencent_quotes", quotes)
    with pytest.raises(RuntimeError, match="QUOTE_STALE_BLOCKED"):
        review.fetch_tencent_spot_snapshot({"spot_lookup": {"600001": {}, "600002": {}}}, DAY)


def test_tencent_negative_survives_full_market_fallback(evening, monkeypatch):
    from core.run_quality import is_defensive

    monkeypatch.setattr(review, "fetch_provider_spot_snapshot", Mock(side_effect=RuntimeError("offline source unavailable")))
    monkeypatch.setattr(review, "_tencent_quotes", lambda _: wire("sh600001", at(16).isoformat()))
    monkeypatch.setattr(review.ak, "stock_zh_a_spot_em", lambda: spots(at(15).isoformat()))
    spot = review.collect_spot_data(LOGGER, cached={
        "universe": {"600001": "样本"}, "universe_updated_at": at(15).isoformat(),
    }, trade_date=DAY)
    assert spot["source"] == "spot_em"
    assert spot["quote_status"] == "QUOTE_STALE_BLOCKED"
    assert is_defensive(spot)


@pytest.mark.parametrize(("first_capture", "accepted"), ((at(14, 59), False), (at(15), True), (at(15, 2), False)))
def test_tencent_spot_batches_cannot_relabel_a_preclose_capture(evening, monkeypatch, first_capture, accepted):
    from core.run_quality import is_defensive

    monkeypatch.setattr(Clock, "instant", first_capture)
    monkeypatch.setattr(review, "TENCENT_SPOT_CHUNK_SIZE", 1)
    monkeypatch.setattr(review, "fetch_provider_spot_snapshot", Mock(side_effect=RuntimeError("offline source unavailable")))
    monkeypatch.setattr(review.ak, "stock_zh_a_spot_em", lambda: spots(at(15).isoformat()))
    captures = iter((first_capture, at(15, 1)))

    def quotes(symbols):
        Clock.instant = next(captures)
        return wire(symbols[0], Clock.instant.isoformat())

    monkeypatch.setattr(review, "_tencent_quotes", quotes)
    spot = review.collect_spot_data(LOGGER, cached={
        "universe": {"600001": "甲", "600002": "乙"}, "universe_updated_at": at(14, 58).isoformat(),
    }, trade_date=DAY)
    if not accepted:
        assert spot["source"] == "spot_em"
        assert spot["quote_status"] == "QUOTE_STALE_BLOCKED" and is_defensive(spot)
    else:
        assert spot["source"] == "spot_tencent" and not is_defensive(spot)
        assert spot["quote_observed_at"] == at(15, 1).isoformat()
        assert set(spot["spot_lookup"]) == {"600001", "600002"}


def test_original_final_uses_the_close_and_its_observation(evening):
    from core.daemon_pit import PITCutoff, PITSource, visible_at

    observed = at(15, 30)
    close = {"date": DAY.isoformat(), "snapshot_time": observed.isoformat(), "generated_at": observed.isoformat()}
    for stamp, allowed in ((at(14, 55), True), (at(15, 5), True), (at(15, 29), False)):
        metadata = daily.build_freshness_metadata("fixture", [{"quote_time_raw": stamp.isoformat()}], observed)
        assert (metadata["freshness_status"] == "OK") is allowed
        assert visible_at(PITSource.HERD, close | {"quote_time": stamp.isoformat()}, PITCutoff(at(21))) is allowed
    assert not visible_at(PITSource.HERD, close | {
        "quote_time": at(15, 5).isoformat(), "snapshot_time": at(15, 4).isoformat(),
    }, PITCutoff(at(21)))
    pre_close = {"quote_time_raw": at(14, 55).isoformat(), "quote_observed_at": at(14, 58).isoformat()}
    assert daily.build_freshness_metadata("fixture", [pre_close], observed)["quote_status"] == "QUOTE_STALE_BLOCKED"


def test_provider_and_evening_use_the_same_closed_window_and_pit(evening):
    from core.market_pit import PITCutoff

    ns = pd.Timedelta(nanoseconds=1)
    start, end = pd.Timestamp(at(14, 55)), pd.Timestamp(at(15, 5))
    for stamp, allowed in ((start - ns, False), (start, True), (end, True), (end + ns, False), (at(21), False)):
        assert data_provider.is_fresh_quote_time(stamp, at(21), session_anchor=True) is allowed
        assert review._quote_in_window(stamp, review._quote_window(DAY, at(21))) is allowed
    cutoff = PITCutoff(at(21), end - ns)
    assert data_provider.is_fresh_quote_time(end - ns, cutoff, session_anchor=True)
    assert not data_provider.is_fresh_quote_time(end, cutoff, session_anchor=True)
    assert not review._quote_in_window(end, review._quote_window(DAY, end - ns))


def test_evening_cannot_relabel_a_preclose_observation_as_a_close(evening):
    market = {
        "date": DAY.isoformat(),
        "index_data": {"source": "index_tencent", "quote_time": at(14, 55).isoformat(),
                       "quote_observed_at": at(14, 58).isoformat(),
                       "indices": {"SH000001": {"price": 3000}, "SZ399001": {"price": 9000}}},
        "spot_data": {"total": 1, "advancers": 1, "decliners": 0, "quote_time": at(15).isoformat()},
        "concepts": [{"name": f"样本{i}", "change_pct": 1} for i in range(review.MIN_CONCEPT_COUNT)],
    }
    with pytest.raises(RuntimeError, match="stale index snapshot"):
        review.validate_market_data_quality(market)
    market["index_data"]["quote_observed_at"] = at(15).isoformat()
    review.validate_market_data_quality(market)


def test_historical_report_checks_when_the_frozen_close_was_observed(evening, monkeypatch):
    monkeypatch.setattr(Clock, "instant", at(21) + dt.timedelta(days=1))
    market = {
        "date": DAY.isoformat(),
        "index_data": {"indices": {"SH000001": {"price": 3000}, "SZ399001": {"price": 9000}},
                       "quote_time": at(15, 5).isoformat(), "quote_observed_at": at(21).isoformat()},
        "spot_data": {"total": 1, "advancers": 1, "decliners": 0, "quote_time": at(14, 55).isoformat(),
                      "quote_observed_at": at(21).isoformat()},
        "concepts": [{"name": f"样本{i}", "change_pct": 1} for i in range(review.MIN_CONCEPT_COUNT)],
    }
    review.validate_market_data_quality(market)
    late = (pd.Timestamp(at(21)) + pd.Timedelta(nanoseconds=1)).isoformat()
    for domain, detail in (("index_data", "index"), ("spot_data", "spot")):
        invalid = market | {domain: market[domain] | {"quote_observed_at": late}}
        with pytest.raises(RuntimeError, match=f"stale {detail} snapshot"):
            review.validate_market_data_quality(invalid)


def test_1530_final_for_qualified_source_keeps_holding_only_observation(evening, monkeypatch, tmp_path):
    from core import risk_control
    from core.mq_signal_handler import MQSignalHandler

    monkeypatch.setattr(Clock, "instant", at(15, 30))
    monkeypatch.setattr(risk_control, "datetime", Clock)
    monkeypatch.setattr(daily, "load_runtime_config", lambda: {})
    monkeypatch.setattr(daily, "load_hs300_codes", set)
    monkeypatch.setattr(daily, "DATA_DIR", tmp_path)
    monkeypatch.setattr(daily, "STATE_PATH", tmp_path / "state.json")
    monkeypatch.setattr(daily, "SIGNAL_PATH", tmp_path / "signal.json")
    monkeypatch.setattr(daily, "LOCK_PATH", tmp_path / "run.lock")
    monkeypatch.setattr(daily, "send_tg_document", lambda *args: {"ok": True, "skipped": True})
    monkeypatch.setattr(daily, "send_feishu_document", lambda *args: {"ok": True, "skipped": True})
    daily.STATE_PATH.write_text(json.dumps({
        "last_updated": "2026-12-11", "day_index": 20, "holding": ["600001"],
        "prev_signal": "HOLD", "last_exit": {"600002": 20},
    }), encoding="utf-8")
    holding = {"code": "600001", "name": "甲", "latest_price": 10, "change_pct": 6,
               "turnover_amount": 20, "turnover_rate": 20, "float_cap": 200, "volume_ratio": 3,
               "quote_time_raw": at(15).isoformat(), "quote_observed_at": at(15, 29).isoformat()}
    leader = holding | {"code": "600002", "name": "乙", "turnover_amount": 120}
    source = "tencent_qt_sina_universe"
    monkeypatch.setattr(daily, "fetch_market_snapshot_with_fallback", lambda: (
        [holding, leader], source, [{"source": source, "quality_gate_passed": True}], None, {},
    ))
    signal = daily.run_daily()
    assert signal["signal"] == "HOLD"
    quote, = signal["holding_quotes"]
    assert quote["quote_time"] == f"{DAY} 15:00:00"
    assert quote["quote_observed_at"] == holding["quote_observed_at"]
    bridge = Mock(dry_run=True)
    assert MQSignalHandler({}, bridge, data_dir=tmp_path).process_herd_signal(signal) == [
        "HERD_HOLD: 600001 conf=75 score=89 price=10.0",
    ]
    bridge.assert_not_called()


@pytest.fixture
def final_runtime(evening, monkeypatch, tmp_path):
    from core import risk_control

    monkeypatch.setattr(risk_control, "datetime", Clock)
    monkeypatch.setattr(daily, "load_runtime_config", lambda: {})
    monkeypatch.setattr(daily, "load_hs300_codes", set)
    monkeypatch.setattr(daily, "DATA_DIR", tmp_path)
    monkeypatch.setattr(daily, "STATE_PATH", tmp_path / "state.json")
    monkeypatch.setattr(daily, "SIGNAL_PATH", tmp_path / "signal.json")
    monkeypatch.setattr(daily, "LOCK_PATH", tmp_path / "run.lock")
    monkeypatch.setattr(daily, "MEMORY_PATH", tmp_path / "memory.json")
    monkeypatch.setattr(daily, "send_tg_document", lambda *args: {"ok": True, "skipped": True})
    monkeypatch.setattr(daily, "send_feishu_document", lambda *args: {"ok": True, "skipped": True})
    daily.STATE_PATH.write_text(json.dumps({
        "last_updated": "2026-12-11", "day_index": 20, "holding": ["600001"],
        "prev_signal": "HOLD", "last_exit": {"000001": 20},
    }), encoding="utf-8")


def assert_defensive_herd_run(result, before, write, score, remember, bootstrap):
    assert result["signal"] == "WAIT"
    assert result["run_quality"] == "DEGRADED_DEFENSE"
    assert result["eval_eligible"] is False and result["position_pct"] == 0
    assert result["layer2_candidates"] == result["core_watchlist"] == result["holding_quotes"] == []
    assert result["_state"]["recent_l2_history"] == json.loads(before)["recent_l2_history"]
    assert result["_state"]["core_memory"] == json.loads(before)["core_memory"]
    assert daily.STATE_PATH.read_bytes() == before
    assert daily.STATE_PATH not in {call.args[0] for call in write.call_args_list}
    score.assert_not_called()
    remember.assert_not_called()
    bootstrap.assert_not_called()
    archive = json.loads(Path(result["archive_path"]).read_bytes())
    assert archive["run_quality"] == "DEGRADED_DEFENSE"
    assert archive["eval_eligible"] is False and archive["position_pct"] == 0
    assert "RUN_QUALITY=DEGRADED_DEFENSE" in Path(result["report_path"]).read_text(encoding="utf-8")


@pytest.fixture
def herd_learning_spies(final_runtime, monkeypatch):
    monkeypatch.setattr(Clock, "instant", at(15, 30))
    state = json.loads(daily.STATE_PATH.read_bytes())
    prior_day = state["last_updated"]
    state.update(recent_l2_history=[["600003"]], core_memory={"600003": {
        "code": "600003", "last_seen_date": prior_day, "last_seen_day_index": state["day_index"],
        "last_seen_role": "candidate", "last_seen_close": 10,
        "last_seen_at": f"{prior_day} 15:30:00", "quote_time": f"{prior_day} 15:00:00",
    }})
    daily.STATE_PATH.write_text(json.dumps(state, indent=2), encoding="utf-8")
    methods = (
        "_atomic_write_json", "score_stock", "_remember_core_event", "_bootstrap_core_memory_from_signals",
    )
    spies = [Mock(wraps=getattr(daily, method)) for method in methods]
    for method, spy in zip(methods, spies):
        monkeypatch.setattr(daily, method, spy)
    return (daily.STATE_PATH.read_bytes(), *spies)


def test_real_sina_hqnode_fallback_can_pass_quote_gate_without_learning(herd_learning_spies, monkeypatch):
    def respond(request):
        if request.url.host == "vip.stock.finance.sina.com.cn":
            first = (int(request.url.params["page"]) - 1) * 100
            return httpx.Response(200, json=[{
                "code": f"{600001 + index:06d}", "name": f"样本{index}", "trade": 10, "changepercent": 8,
                "turnoverratio": 20, "nmc": 4_000_000, "amount": {0: 2e9, 1: 12e9}.get(index, 2e8),
                "quote_time": at(15).isoformat(),
            } for index in range(first, min(first + 100, 2500))])
        if request.url.host == "qt.gtimg.cn":
            return httpx.Response(200, content=b"")
        assert request.url.host in {"push2.eastmoney.com", "push2delay.eastmoney.com"}
        repair = [{"f12": code, "f13": 1, "f14": "样本", "f10": 3, "f124": at(15).isoformat()}
                  for code in ("600001", "600002")]
        return httpx.Response(200, json={"data": {"diff": repair if request.url.params["pn"] == "1" else []}})

    monkeypatch.setattr(daily.httpx, "Client", lambda **kwargs: HTTP_CLIENT(transport=httpx.MockTransport(respond), **kwargs))
    result = daily.run_daily()
    assert result["data_quality"]["accepted_source"] == "sina_hqnode"
    assert result["data_quality"]["quality_gate_passed"] is True
    assert result["data_quality"]["degraded_mode"] is True
    assert result["data_quality"]["field_repair_counts"]["volume_ratio"] == 2
    assert_defensive_herd_run(result, *herd_learning_spies)


def final_herd_rows():
    held = {"code": "600001", "name": "持仓样本", "latest_price": 10, "change_pct": 8, "turnover_amount": 20,
            "turnover_rate": 20, "float_cap": 400, "volume_ratio": 3, "quote_time_raw": at(15).isoformat()}
    return [held, held | {"code": "600002", "name": "候选样本", "turnover_amount": 120}]


@pytest.mark.parametrize("ratios", (270, 2432), ids=("degraded-merge", "qualified-directed"))
def test_real_sina_tencent_source_quality_controls_herd_learning(herd_learning_spies, monkeypatch, ratios):
    codes = ["600001", "600002", *(f"{number:06d}" for number in range(1, 3199))]
    covered = set(codes[:3040])
    with_ratio = set(codes[:ratios])
    stamp = at(15).isoformat()

    def respond(request):
        if request.url.host == "vip.stock.finance.sina.com.cn":
            first = (int(request.url.params["page"]) - 1) * 100
            return httpx.Response(200, json=[{
                "code": code, "name": f"样本{code}", "trade": 10, "changepercent": 8,
                "turnoverratio": 20, "nmc": 4_000_000,
                "amount": {"600001": 2e9, "600002": 12e9}.get(code, 3e8 if index < 300 else 2e8),
                "quote_time": stamp,
            } for index, code in enumerate(codes[first:first + 100], first)])
        assert request.url.host == "qt.gtimg.cn"
        symbols = request.url.path.removeprefix("/q=").split(",")
        return httpx.Response(200, content="\n".join(
            wire(symbol, stamp, move=8, turnover={"sh600001": 200000, "sh600002": 1200000}.get(symbol, 20000),
                 volume_ratio=3 if symbol[2:] in with_ratio else 0)
            for symbol in symbols if symbol[2:] in covered
        ).encode("gbk"))

    monkeypatch.setattr(daily.httpx, "Client", lambda **kwargs: HTTP_CLIENT(transport=httpx.MockTransport(respond), **kwargs))
    signal = daily.run_daily()
    quality = signal["data_quality"]
    if ratios == 270:
        assert quality["accepted_source"] == "sina_tencent_merged"
        assert quality["quality_gate_passed"] is True
        selected = next(attempt for attempt in quality["source_attempts"] if attempt["source"] == "sina_tencent_merged")
        assert selected["gate_profile"] == "degraded" and selected["top300_volume_ratio_coverage"] == 0.90
        assert quality["degraded_mode"] is True
        assert_defensive_herd_run(signal, *herd_learning_spies)
    else:
        before, write, score, remember, _ = herd_learning_spies
        assert quality["accepted_source"] == daily.TENCENT_DIRECTED_SOURCE
        assert quality["quality_gate_passed"] is True and quality["degraded_mode"] is False
        assert score.called and remember.called
        assert daily.STATE_PATH.read_bytes() != before
        assert sum(call.args[0] == daily.STATE_PATH for call in write.call_args_list) == 1


def test_herd_degraded_attempt_blocks_a_normally_qualified_source(herd_learning_spies, monkeypatch):
    rows = final_herd_rows()
    rows.extend(rows[0] | {"code": f"{number:06d}", "symbol": f"SZ{number:06d}", "turnover_amount": 2}
                for number in range(1, 2499))
    source = "eastmoney_push2delay"
    attempt = daily._build_source_attempt(source, True, "", rows, "degraded")
    assert attempt["quality_gate_passed"] is True
    monkeypatch.setattr(daily, "fetch_market_snapshot_with_fallback", lambda: (rows, source, [attempt], None, {}))
    result = daily.run_daily()
    assert result["data_quality"]["accepted_source"] == source
    assert result["data_quality"]["quality_gate_passed"] is True
    assert result["data_quality"]["degraded_mode"] is True
    assert_defensive_herd_run(result, *herd_learning_spies)


def test_sina_tencent_repair_preserves_the_beijing_market(evening, monkeypatch):
    monkeypatch.setattr(Clock, "instant", at(15, 30))
    sina = final_herd_rows()[0] | {"code": "920001", "symbol": "BJ920001", "volume_ratio": None}
    tencent = daily._parse_tencent_quote_line(wire("bj920001", at(15).isoformat()))
    (repaired,), counts, coverage = daily._merge_sina_with_tencent_repair([sina], [tencent])
    assert repaired["market"] == "BJ" and repaired["symbol"] == "BJ920001"
    assert repaired["volume_ratio"] == 3 and counts == {"volume_ratio": 1} and coverage == 1


@pytest.mark.parametrize("case", ("holding_quote_unavailable", "stale_quote_time", "source_failure", "defensive_source"))
def test_stale_final_keeps_existing_state_and_has_no_learning(herd_learning_spies, monkeypatch, case):
    rows = final_herd_rows()
    source = daily.TENCENT_DIRECTED_SOURCE
    if case == "holding_quote_unavailable":
        rows[0]["quote_time_raw"] = at(14, 50).isoformat()
    elif case == "stale_quote_time":
        rows = [row | {"quote_time_raw": at(14, 50).isoformat()} for row in rows]
    elif case == "source_failure":
        rows, source = [], ""
    attempts = [{"source": source, "quality_gate_passed": bool(rows)}]
    if case == "defensive_source":
        attempts[0]["freshness_status"] = "STALE"
    monkeypatch.setattr(daily, "fetch_market_snapshot_with_fallback", lambda: (rows, source, attempts, None, {}))
    result = daily.run_daily()
    assert result["freshness_status"] == "STALE"
    if case != "source_failure":
        assert result["_stale_reason"] == case
    assert_defensive_herd_run(result, *herd_learning_spies)


def test_final_learns_once_and_off_session_replays_the_approved_archive(herd_learning_spies, monkeypatch):
    before, write, score, remember, _ = herd_learning_spies
    rows = final_herd_rows()
    source = daily.TENCENT_DIRECTED_SOURCE
    fetch = Mock(return_value=(rows, source, [{"source": source, "quality_gate_passed": True}], None, {}))
    monkeypatch.setattr(daily, "fetch_market_snapshot_with_fallback", fetch)
    final = daily.run_daily()
    assert final["signal"] == "SWITCH" and final["freshness_status"] == "OK"
    assert final["_state"]["recent_l2_history"] == [["600003"], ["600002"]]
    assert set(final["_state"]["core_memory"]) == {"600002", "600003"}
    remember.assert_called_once()
    assert sum(call.args[0] == daily.STATE_PATH for call in write.call_args_list) == 1
    saved = daily.STATE_PATH.read_bytes()
    assert saved != before
    archive = Path(final["archive_path"])
    archive_before = archive.read_bytes()
    for spy in (write, score, remember, fetch):
        spy.reset_mock()
    monkeypatch.setattr(Clock, "instant", at(20))
    replay = daily.run_daily()
    assert replay["_stale_reason"] == "closing_signal_reused"
    assert replay["prev_signal_before_stale"] == "SWITCH"
    assert replay["layer2_candidates"] == final["layer2_candidates"]
    assert replay["run_quality"] == "DEGRADED_DEFENSE"
    assert replay["eval_eligible"] is False and replay["position_pct"] == 0
    assert archive.read_bytes() == archive_before and daily.STATE_PATH.read_bytes() == saved
    assert daily.STATE_PATH not in {call.args[0] for call in write.call_args_list}
    for spy in (score, remember, fetch):
        spy.assert_not_called()


def test_bootstrap_excludes_legacy_degraded_and_explicitly_ineligible_archives(final_runtime, monkeypatch):
    monkeypatch.setattr(Clock, "instant", at(15, 30))
    source = daily.TENCENT_DIRECTED_SOURCE
    monkeypatch.setattr(daily, "fetch_market_snapshot_with_fallback", lambda: (
        final_herd_rows(), source, [{"source": source, "quality_gate_passed": True}], None, {},
    ))
    approved = daily.run_daily()
    paths = [Path(approved[key]) for key in ("archive_path", "latest_json_path")]
    assert set(daily._bootstrap_core_memory_from_signals(21, as_of=at(20))) == {"600002"}
    for blocked in (
        {"source": "sina_hqnode", "_source": "sina_hqnode", "data_quality": approved["data_quality"] | {"degraded_mode": True}},
        {"source": "sina_tencent_merged", "_source": "sina_tencent_merged", "data_quality": approved["data_quality"] | {
            "accepted_source": "sina_tencent_merged", "degraded_mode": False,
        }},
        {"data_quality": approved["data_quality"] | {"source_attempts": [
            {"source": source, "quality_gate_passed": True, "gate_profile": "degraded"},
        ]}},
        {"eval_eligible": False},
        {"freshness_status": "STALE"},
    ):
        archive = approved | blocked
        for path in paths:
            path.write_text(json.dumps(archive), encoding="utf-8")
        assert daily._bootstrap_core_memory_from_signals(21, as_of=at(20)) == {}


@pytest.mark.parametrize("close_available", (False, True))
def test_intraday_final_cache_cannot_replace_the_closing_fetch(herd_learning_spies, monkeypatch, close_available):
    _, write, score, remember, bootstrap = herd_learning_spies
    source = "eastmoney_push2delay"

    def snapshot():
        stamp = at(15) if close_available and Clock.instant >= at(15) else at(10)
        rows = [row | {"quote_time_raw": stamp.isoformat()} for row in final_herd_rows()]
        return rows, source, [{"source": source, "quality_gate_passed": True}], None, {}

    fetch = Mock(side_effect=snapshot)
    monkeypatch.setattr(daily, "fetch_market_snapshot_with_fallback", fetch)
    monkeypatch.setattr(Clock, "instant", at(10))
    intraday = daily.run_daily()
    assert intraday["freshness_status"] == "OK"
    assert daily.run_daily()["signal_id"] == intraday["signal_id"]
    fetch.assert_called_once()
    before = daily.STATE_PATH.read_bytes()
    for spy in (fetch, write, score, remember, bootstrap):
        spy.reset_mock()

    monkeypatch.setattr(Clock, "instant", at(15, 30))
    close = daily.run_daily()
    fetch.assert_called_once()
    if not close_available:
        assert close["_stale_reason"] == "stale_quote_time"
        assert_defensive_herd_run(close, before, write, score, remember, bootstrap)
        return

    assert close["signal_id"] != intraday["signal_id"]
    assert close["snapshot_time"] == f"{DAY} 15:30:00" and close["quote_time"] == f"{DAY} 15:00:00"
    assert close["_state"]["day_index"] == intraday["_state"]["day_index"]
    assert close["_state"]["recent_l2_history"] == intraday["_state"]["recent_l2_history"]
    saved = daily.STATE_PATH.read_bytes()
    assert daily.run_daily()["signal_id"] == close["signal_id"]
    fetch.assert_called_once()
    assert daily.STATE_PATH.read_bytes() == saved


@pytest.mark.parametrize(("normal", "future", "total"), ((20_000, 900_000_000, 6116.0), (9_000, 2_000_000, 2818.2)))
def test_directed_future_row_blocks_both_turnover_gate_cases(herd_learning_spies, monkeypatch, normal, future, total):
    monkeypatch.setattr(Clock, "instant", at(15, 5))
    codes = ["600001", *(f"{number:06d}" for number in range(1, 3000))]
    monkeypatch.setattr(daily, "fetch_today_universe_sina", lambda: [{"code": code, "name": code} for code in codes])

    def respond(request):
        assert request.url.host == "qt.gtimg.cn"
        symbols = request.url.path.removeprefix("/q=").split(",")
        return httpx.Response(200, content="\n".join(
            wire(symbol, f"{DAY} 15:05:00.000000001" if symbol == "sz002999" else at(15).isoformat(), move=8,
                 turnover={"sz000001": 1_200_000, "sz002999": future}.get(symbol, normal))
            for symbol in symbols
        ).encode("gbk"))

    monkeypatch.setattr(daily.httpx, "Client", lambda **kwargs: HTTP_CLIENT(transport=httpx.MockTransport(respond), **kwargs))
    result = daily.run_daily()
    attempt = next(item for item in result["_source_attempts"] if item["source"] == daily.TENCENT_DIRECTED_SOURCE)
    assert attempt["quote_exclusions"] == {"invalid_or_stale_clock": 1}
    assert (attempt["row_count"], attempt["usable_quote_rows"], attempt["total_turnover_yi"]) == (3000, 2999, total)
    assert attempt["quote_status"] == result["quote_status"] == "QUOTE_STALE_BLOCKED"
    assert attempt["quality_gate_passed"] is False
    assert_defensive_herd_run(result, *herd_learning_spies)


@pytest.mark.parametrize(("directed", "polluted"), ((False, False), (True, False), (True, True)),
                         ids=("generated-universe", "directed", "directed-future-row"))
def test_rolling_final_from_real_tencent_paths_to_consumers(final_runtime, monkeypatch, tmp_path, directed, polluted):
    from core.daemon_pit import PITCutoff
    from core.herd_signal_loader import load_herd_signal
    from core.ledger_pit import herd_quote_status
    from core.mq_signal_handler import MQSignalHandler

    source_at = at(15, 30) + dt.timedelta(seconds=27)
    response_at = source_at + dt.timedelta(seconds=1)
    received_at = response_at + dt.timedelta(seconds=2, microseconds=1)
    snapshot_at = received_at + dt.timedelta(seconds=1)
    monkeypatch.setattr(Clock, "instant", received_at)
    codes = ["600001", *(f"{number:06d}" for number in range(1, 3000))]
    monkeypatch.setattr(daily, "TENCENT_SYMBOL_RANGES", (("sh", 600001, 600001), ("sz", 1, 2999)))
    monkeypatch.setattr(daily, "_fetch_eastmoney_from_url", lambda *args: ([], None))
    monkeypatch.setattr(daily, "fetch_today_universe_sina", lambda: [
        {"code": code, "name": "样本"} for code in codes
    ] if directed else [])
    observed_symbols = []
    before = daily.STATE_PATH.read_bytes()

    def response(request):
        assert request.url.host == "qt.gtimg.cn"
        assert request.headers["Cache-Control"] == "no-cache"
        symbols = request.url.path.removeprefix("/q=").split(",")
        observed_symbols.extend(symbols)
        data = ";\n".join(wire(
            symbol, (snapshot_at if polluted and symbol == "sz002999" else source_at).isoformat(),
            move=6, turnover={"sh600001": 200000, "sz000001": 1200000}.get(symbol, 20000),
        ) for symbol in symbols)
        return httpx.Response(200, content=data.encode("gbk"), headers={
            "Date": format_datetime(response_at.astimezone(dt.timezone.utc), usegmt=True),
        })

    monkeypatch.setattr(daily.httpx, "Client", lambda **kwargs: HTTP_CLIENT(transport=httpx.MockTransport(response), **kwargs))
    fetch = daily.fetch_market_snapshot_with_fallback

    def collect_then_advance_clock():
        result = fetch()
        Clock.instant = snapshot_at
        return result

    monkeypatch.setattr(daily, "fetch_market_snapshot_with_fallback", collect_then_advance_clock)
    signal = daily.run_daily()
    assert len(observed_symbols) == len(set(observed_symbols)) == 3000
    if polluted:
        assert signal["signal"] == "WAIT"
        assert signal["quote_status"] == "QUOTE_STALE_BLOCKED"
        assert signal["eval_eligible"] is False and signal["position_pct"] == 0
        assert daily.STATE_PATH.read_bytes() == before
        assert not load_herd_signal(path=daily.SIGNAL_PATH, cutoff=PITCutoff(snapshot_at))["active"]
        return
    assert signal["source"] == ("tencent_qt_sina_universe" if directed else "tencent_qt_generated_universe")
    assert signal["quote_time"] == f"{DAY} 15:30:27"
    assert signal["quote_observed_at"] == f"{DAY} 15:30:30.000001"
    assert signal["quote_response_at"] == f"{DAY} 15:30:28"
    assert signal["snapshot_time"] == f"{DAY} 15:30:31.000001"
    assert signal["signal"] == "HOLD"
    assert herd_quote_status(signal["quote_time"], signal["snapshot_time"]) == "STALE"
    loaded = load_herd_signal(path=daily.SIGNAL_PATH, cutoff=PITCutoff(snapshot_at))
    assert loaded["active"]
    for field in ("quote_time", "quote_observed_at", "quote_response_at", "quote_source"):
        assert loaded[field] == signal[field]
        assert loaded["holding_quotes"][0][field] == signal["holding_quotes"][0][field]
    bridge = Mock(dry_run=True)
    assert MQSignalHandler({}, bridge, data_dir=tmp_path).process_herd_signal(loaded)[0].startswith("HERD_HOLD:")
    bridge.assert_not_called()
    assert not load_herd_signal(path=daily.SIGNAL_PATH, cutoff=PITCutoff(pd.Timestamp(snapshot_at) - pd.Timedelta(nanoseconds=1)))["active"]
    assert not load_herd_signal(path=daily.SIGNAL_PATH, cutoff=PITCutoff(snapshot_at + dt.timedelta(minutes=6)))["active"]
    assert not load_herd_signal(path=daily.SIGNAL_PATH, cutoff=PITCutoff(snapshot_at + dt.timedelta(days=1)))["active"]
    for change in ({"quote_observed_at": None}, {"quote_response_at": None}, {"_source": "cache"}):
        path = tmp_path / "untrusted.json"
        path.write_text(json.dumps(signal | change), encoding="utf-8")
        assert not load_herd_signal(path=path, cutoff=PITCutoff(snapshot_at))["active"]


@pytest.mark.parametrize(("source_clock", "response_clock", "age", "allowed"), [
    ("15:25:00", "15:30:00", None, True),
    ("15:24:59.999999999", "15:30:00", None, False),
    ("15:30:00.000000001", "15:30:00", None, False),
    ("15:29:59", "15:30:01", None, False),
    ("15:29:59", "15:30:00", "1", False),
    ("15:29:59", None, None, False),
    ("15:29:59", "15:24:59", None, False),
    ("2026-12-11 15:29:59", "15:30:00", None, False),
])
def test_directed_rolling_clock_checks_response_and_observation(evening, monkeypatch, source_clock, response_clock, age, allowed):
    monkeypatch.setattr(Clock, "instant", at(15, 30))
    source_at = source_clock if " " in source_clock else f"{DAY} {source_clock}"
    headers = {}
    if age is not None:
        headers["Age"] = age
    if response_clock is not None:
        header = dt.datetime.fromisoformat(f"{DAY}T{response_clock}+08:00").astimezone(dt.timezone.utc)
        headers["Date"] = format_datetime(header, usegmt=True)

    def response(request):
        body = "\n".join((wire("sh600001", source_at), wire("sh600002", at(15).isoformat())))
        return httpx.Response(200, content=body.encode("gbk"), headers=headers)

    monkeypatch.setattr(daily.httpx, "Client", lambda **kwargs: HTTP_CLIENT(transport=httpx.MockTransport(response), **kwargs))
    rows = daily.fetch_tencent_snapshot_from_universe([{"code": "600001"}, {"code": "600002"}])
    meta, usable = daily._quote_snapshot(rows, at(15, 30))
    assert ("600001" in {row["code"] for row in usable}) is allowed
    assert meta.get("quote_status") == (None if allowed else "QUOTE_STALE_BLOCKED")


def test_final_cannot_publish_rolling_evidence_from_a_cache_source(final_runtime, monkeypatch):
    monkeypatch.setattr(Clock, "instant", at(15, 30))
    before = daily.STATE_PATH.read_bytes()
    rows = [{"code": "600001", "name": "甲", "latest_price": 10, "change_pct": 6,
             "turnover_amount": 20, "turnover_rate": 20, "float_cap": 200, "volume_ratio": 3,
             "quote_time_raw": f"{DAY} 15:29:57", "quote_observed_at": f"{DAY} 15:29:59",
             "quote_response_at": f"{DAY} 15:29:58", "quote_source": "tencent_qt_sina_universe"}]
    monkeypatch.setattr(daily, "fetch_market_snapshot_with_fallback", lambda: (
        rows, "cache", [{"source": "cache", "quality_gate_passed": True}], None, {},
    ))
    result = daily.run_daily()
    assert result["signal"] == "WAIT" and result["quote_status"] == "QUOTE_STALE_BLOCKED"
    assert daily.STATE_PATH.read_bytes() == before


def test_herd_directed_quote_keeps_its_original_observation(evening, monkeypatch):
    monkeypatch.setattr(Clock, "instant", at(15, 2))
    monkeypatch.setattr(daily, "_get_with_retry", lambda *args: SimpleNamespace(content=";\n".join((
        wire("sh600001", at(15, 4).isoformat()), wire("sh600002", at(15).isoformat()),
    )).encode("gbk")))
    rows = daily.fetch_tencent_snapshot_from_universe([{"code": "600001"}, {"code": "600002"}])
    metadata, usable = daily._quote_snapshot(rows, at(15, 30))
    assert [row["code"] for row in usable] == ["600002"]
    assert metadata["quote_status"] == "QUOTE_STALE_BLOCKED"
    assert metadata["freshness_status"] == "STALE"


def test_blocked_final_does_not_reuse_historical_signal_or_update_state(evening, monkeypatch, tmp_path):
    baseline = tmp_path / "state.json"
    cached = tmp_path / "signal.json"
    lock = tmp_path / "run.lock"
    monkeypatch.setattr(Clock, "instant", at(15, 30))
    monkeypatch.setattr(daily, "load_runtime_config", lambda: {})
    monkeypatch.setattr(daily, "_load_snapshot_and_state", lambda _cutoff: ({}, {}))
    monkeypatch.setattr(daily, "DATA_DIR", tmp_path)
    monkeypatch.setattr(daily, "STATE_PATH", baseline)
    monkeypatch.setattr(daily, "SIGNAL_PATH", cached)
    monkeypatch.setattr(daily, "LOCK_PATH", lock)
    monkeypatch.setattr(daily, "send_tg_document", lambda *args: {"ok": True, "skipped": True})
    monkeypatch.setattr(daily, "send_feishu_document", lambda *args: {"ok": True, "skipped": True})
    old = Mock(side_effect=AssertionError("quote block must survive a cached final"))
    monkeypatch.setattr(daily, "_latest_final_signal", old)
    attempt = {"source": "tencent_qt_sina_universe", "quote_status": "QUOTE_STALE_BLOCKED"}
    monkeypatch.setattr(daily, "fetch_market_snapshot_with_fallback", lambda: ([], "", [attempt], None, {}))
    baseline.write_text('{"fixture": true}', encoding="utf-8")
    result = daily.run_daily()
    assert result["signal"] == "WAIT"
    assert result["quote_status"] == "QUOTE_STALE_BLOCKED"
    assert result["eval_eligible"] is False
    assert result["position_pct"] == 0
    assert "RUN_QUALITY=DEGRADED_DEFENSE" in Path(result["report_path"]).read_text(encoding="utf-8")
    assert baseline.read_text(encoding="utf-8") == '{"fixture": true}'
    old.assert_not_called()


@pytest.mark.parametrize("case", ("core_missing", "amount_missing", "unmarked_partial", "unmarked_amount", "cached", "qualified"))
def test_report_binds_original_market_quality(evening, monkeypatch, tmp_path, case):
    from core import rotation_pool_b

    indices = {
        "SH000001": {"price": 3000, "amount": 100, "quote_time": at(15).isoformat()},
        "SZ399001": {"price": 9000, "amount": 200, "quote_time": at(15).isoformat()},
    }
    if case not in {"core_missing", "unmarked_partial"}:
        indices["SZ399006"] = {"price": 2000, "quote_time": at(15).isoformat()}
    if case in {"amount_missing", "unmarked_amount"}:
        del indices["SZ399001"]["amount"]
    index = review._index_report(indices, "cache" if case == "cached" else "fixture")
    if case in {"unmarked_partial", "unmarked_amount"}:
        index = {"indices": indices, "source": "fixture", "turnover_total": 300, "eval_eligible": True}
    spot = {"date": DAY.isoformat(), "total": 1, "advancers": 1, "decliners": 0,
            "quote_time": at(15).isoformat()}
    boards = [{"name": f"样本{i}", "change_pct": 1} for i in range(review.MIN_CONCEPT_COUNT)]
    monkeypatch.setattr(sys, "argv", ["evening_review.py", "--dry-run", "--date", DAY.isoformat()])
    monkeypatch.setattr(review, "load_runtime_config", lambda: {
        "LLM_BASE_URL": "https://example.invalid", "LLM_API_KEY": "mock", "LLM_MODEL": "mock",
    })
    monkeypatch.setattr(review, "setup_logger", lambda: LOGGER)
    monkeypatch.setattr(review, "EVENING_REVIEW_REPORTS_DIR", tmp_path)
    monkeypatch.setattr(review, "CACHE_FILE", tmp_path / "cache.json")
    monkeypatch.setattr(review, "collect_index_data", lambda *args, **kwargs: index)
    monkeypatch.setattr(review, "collect_spot_data", lambda *args, **kwargs: spot)
    monkeypatch.setattr(review, "collect_concept_snapshot", lambda *args, **kwargs: review.ConceptSnapshot(pd.Timestamp(at(21)), boards))
    monkeypatch.setattr(review, "fetch_mx_demon_stocks", lambda *args: ([], {}))
    no_effect = Mock(side_effect=AssertionError("defensive run cannot invoke the model or write learning/pools"))
    monkeypatch.setattr(review, "OpenAI", no_effect)
    monkeypatch.setattr(review, "build_mainline_candidate_book", no_effect)
    monkeypatch.setattr(review.theme_registry, "save", no_effect)
    monkeypatch.setattr(rotation_pool_b, "update_rotation_pool_b_from_report", no_effect)
    monkeypatch.setattr(review, "get_provider", lambda: SimpleNamespace())
    if case == "cached":
        assert review.main() == 1
        no_effect.assert_not_called()
        assert not list(tmp_path.iterdir())
        return
    if case == "qualified":
        model = Mock(return_value=(
            '{"title":"盘面分歧","emotion":"分歧","emotion_phase":"稳定","bias":"观望","position_pct":25}\n'
            "## 盘面定调\n成交额缩量，日内分歧。\n\n## 题材强度\n前排有承接，板块仍需确认。\n\n"
            "## 明日观察\n- [ ] 观察缩量后的承接。\n\n## 应对策略\n**仓位**：25%。承接失败时缩仓。"
        ))
        pool = Mock(return_value={})
        monkeypatch.setattr(review, "OpenAI", lambda **kwargs: nullcontext())
        monkeypatch.setattr(review, "call_llm", model)
        monkeypatch.setattr(review, "build_mainline_candidate_book", lambda **kwargs: {})
        monkeypatch.setattr(review, "_gem_anchor_evidence", lambda *args: None)
        monkeypatch.setattr(review.theme_registry, "save", Mock())
        monkeypatch.setattr(rotation_pool_b, "update_rotation_pool_b_from_report", pool)
        assert review.main() == 0
        model.assert_called_once()
        pool.assert_called_once()
        report = json.loads((tmp_path / f"{DAY}.json").read_text(encoding="utf-8"))
        assert report["eval_eligible"] is True and report["meta"]["position_pct"] == 25
        return
    assert review.main() == 0
    no_effect.assert_not_called()
    report = json.loads((tmp_path / f"{DAY}.json").read_text(encoding="utf-8"))
    assert report["run_quality"] == report["meta"]["run_quality"] == "DEGRADED_DEFENSE"
    assert report["eval_eligible"] is report["meta"]["eval_eligible"] is False
    assert report["meta"]["position_pct"] == 0
    assert "RUN_QUALITY=DEGRADED_DEFENSE" in (tmp_path / f"evening_review_{DAY}.md").read_text(encoding="utf-8")
    assert not (tmp_path / "cache.json").exists()


@pytest.mark.parametrize("case", ("normal", "duplicate", "truncated", "truncated_only", "stale"))
def test_evening_model_veto_precedes_learning_and_pool_writes(evening, monkeypatch, tmp_path, case):
    from core import rotation_pool_b

    normal = (
        '{"eval_eligible":true,"run_quality":"NORMAL","title":"盘面分歧","emotion":"分歧",'
        '"emotion_phase":"稳定","bias":"观望","position_pct":25}\n'
        "## 盘面定调\n成交额缩量，日内分歧。\n\n## 题材强度\n前排有承接，板块仍需确认。\n\n"
        "## 明日观察\n- [ ] 观察缩量后的承接。\n\n## 应对策略\n**仓位**：25%。承接失败时缩仓。"
    )
    raw = {
        "normal": normal,
        "duplicate": '{"eval_eligible":false,' + normal[1:],
        "truncated": normal + '\n{"eval_eligible":false',
        "truncated_only": '{"eval_eligible":false,',
        "stale": '{"run_quality":"STALE",' + normal[1:],
    }[case]
    create = Mock(return_value=SimpleNamespace(choices=[SimpleNamespace(
        message=SimpleNamespace(content=raw), finish_reason="length" if case.startswith("truncated") else "stop",
    )]))
    client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)))
    monkeypatch.setattr(review, "OpenAI", lambda **kwargs: nullcontext(client))
    monkeypatch.setattr(sys, "argv", ["evening_review.py", "--dry-run", "--date", DAY.isoformat()])
    monkeypatch.setattr(review, "load_runtime_config", lambda: {
        "LLM_BASE_URL": "https://example.invalid", "LLM_API_KEY": "mock", "LLM_MODEL": "mock",
    })
    monkeypatch.setattr(review, "setup_logger", lambda: LOGGER)
    monkeypatch.setattr(review, "EVENING_REVIEW_REPORTS_DIR", tmp_path)
    stamp = at(15).isoformat()
    indices = review._index_report({
        "SH000001": {"price": 3000, "amount": 100, "quote_time": stamp},
        "SZ399001": {"price": 9000, "amount": 200, "quote_time": stamp},
        "SZ399006": {"price": 2000, "quote_time": stamp},
    }, "index_sina")
    spot = {"date": DAY.isoformat(), "total": 1, "advancers": 1, "decliners": 0, "quote_time": stamp}
    boards = [{"name": f"样本方向{i}", "change_pct": 1} for i in range(review.MIN_CONCEPT_COUNT)]
    monkeypatch.setattr(review, "collect_index_data", lambda *args, **kwargs: indices)
    monkeypatch.setattr(review, "collect_spot_data", lambda *args, **kwargs: spot)
    monkeypatch.setattr(review, "collect_concept_snapshot", lambda *args, **kwargs: review.ConceptSnapshot(pd.Timestamp(at(21)), boards))
    monkeypatch.setattr(review, "fetch_mx_demon_stocks", lambda *args: ([], {}))
    monkeypatch.setattr(review, "build_mainline_candidate_book", lambda **kwargs: {})
    monkeypatch.setattr(review, "get_provider", SimpleNamespace)
    monkeypatch.setattr(review, "_gem_anchor_evidence", lambda *args: None)
    monkeypatch.setattr(review, "load_review_boost_context", lambda *args: "")

    cache = tmp_path / "cache.json"
    registry = tmp_path / "theme_registry.json"
    pool = tmp_path / "rotation_pool.json"
    monkeypatch.setattr(review, "CACHE_FILE", cache)
    monkeypatch.setattr(review, "THEME_REGISTRY_PATH", registry)
    monkeypatch.setattr(rotation_pool_b, "ROTATION_POOL_B_PATH", pool)
    before = {
        cache: b'{"date":"2026-12-11"}',
        registry: b'{"updated_date":"2026-12-11","themes":{}}',
        pool: b'{"trade_date":"2026-12-11","pool":[{"code":"600001"}]}',
    }
    for path, content in before.items():
        path.write_bytes(content)
    effects = []
    for module, method in (
        (review.theme_registry, "update"), (review.theme_registry, "save"),
        (review, "save_market_cache"), (rotation_pool_b, "update_rotation_pool_b_from_report"),
    ):
        spy = Mock(wraps=getattr(module, method))
        monkeypatch.setattr(module, method, spy)
        effects.append(spy)

    assert review.main() == 0
    create.assert_called_once()
    report = json.loads((tmp_path / f"{DAY}.json").read_text(encoding="utf-8"))
    eligible = case == "normal"
    for record in (report, report["meta"], report["market_data"]):
        assert record["eval_eligible"] is eligible
        assert record["run_quality"] == ("NORMAL" if eligible else "DEGRADED_DEFENSE")
    assert report["meta"]["position_pct"] == (25 if eligible else 0)
    if eligible:
        for spy in effects:
            spy.assert_called_once()
        assert json.loads(registry.read_bytes())["updated_date"] == DAY.isoformat()
        assert json.loads(cache.read_bytes())["date"] == DAY.isoformat()
        assert json.loads(pool.read_bytes())["trade_date"] == DAY.isoformat()
    else:
        for spy in effects:
            spy.assert_not_called()
        assert {path: path.read_bytes() for path in before} == before
        assert "RUN_QUALITY=DEGRADED_DEFENSE" in (tmp_path / f"evening_review_{DAY}.md").read_text(encoding="utf-8")


def test_core_index_collector_only_qualifies_complete_live_evidence(evening, monkeypatch):
    from core.run_quality import is_defensive

    frame = pd.DataFrame({
        "代码": ["sh000001", "sz399001", "sz399006"], "最新价": [3000, 9000, 2000],
        "成交额": [100, 200, None], "quote_time": [at(15).isoformat()] * 3,
    })
    monkeypatch.setattr(review.ak, "stock_zh_index_spot_sina", lambda: frame)
    current = review.collect_index_data(LOGGER, trade_date=DAY)
    assert current["turnover_total"] == 300
    assert not is_defensive(current)
    monkeypatch.setattr(review.ak, "stock_zh_index_spot_sina", lambda: frame.iloc[:2])
    assert is_defensive(review.collect_index_data(LOGGER, trade_date=DAY))
    monkeypatch.setattr(review.ak, "stock_zh_index_spot_sina", lambda: frame.assign(成交额=[None, 200, None]))
    assert is_defensive(review.collect_index_data(LOGGER, trade_date=DAY))
    monkeypatch.setattr(review, "retry_fetch", Mock(side_effect=RuntimeError("offline source unavailable")))
    fallback = review.collect_index_data(LOGGER, cached=current, trade_date=DAY)
    assert fallback["source"] == "cache"
    assert is_defensive(fallback)


@pytest.mark.parametrize(("quality", "evaluation_quality", "eligible"), [
    ({}, {}, True),
    ({"eval_eligible": True}, {"run_quality": "NORMAL"}, True),
    ({"eval_eligible": False}, {"eval_eligible": True}, False),
    ({"eval_eligible": True}, {"eval_eligible": False}, False),
    ({}, {"data_quality": {"run_quality": "DEGRADED_DEFENSE"}}, False),
])
def test_only_eligible_boost_history_supplies_methods(monkeypatch, tmp_path, quality, evaluation_quality, eligible):
    monkeypatch.setattr(review, "REVIEW_BOOST_REPORTS_DIR", tmp_path)
    payload = {"valid": True, "evaluation": {"bias_patterns": ["宽度"], **evaluation_quality}, **quality}
    (tmp_path / f"{DAY}.json").write_text(json.dumps(payload), encoding="utf-8")
    context = review.load_review_boost_context(DAY.isoformat(), LOGGER)
    if eligible:
        methods = json.loads(context)["methods"]
        assert methods == ["分别复核全市场风险和局部机会。"]
    else:
        assert context == ""


def test_duplicate_boost_flags_cannot_overwrite_a_negative(monkeypatch, tmp_path):
    monkeypatch.setattr(review, "REVIEW_BOOST_REPORTS_DIR", tmp_path)
    (tmp_path / f"{DAY}.json").write_text(
        '{"valid":true,"eval_eligible":false,"eval_eligible":true,"evaluation":{"bias_patterns":["宽度"]}}',
        encoding="utf-8",
    )
    assert review.load_review_boost_context(DAY.isoformat(), LOGGER) == ""
