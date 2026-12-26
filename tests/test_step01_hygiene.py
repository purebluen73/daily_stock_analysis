import datetime as dt
import fcntl
import json
import logging
import multiprocessing
import sys
from concurrent.futures import ProcessPoolExecutor
from time import monotonic
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import pandas as pd
import pytest

import data_fetcher
import evening_review
import evolution_daemon
import main_fusion
from core import data_provider, prediction_ledger, trading_calendar
from core.llm_runtime import LLMResponseError, extract_chat_message_text
from scripts import quant_herd_daily
from stock_analyzer import StockTrendAnalyzer, TrendAnalysisResult

DAY = "2027-01-04"
CODE = "000001"


def test_2027_trading_calendar():
    holidays = {
        dt.date(2027, month, day)
        for month, days in (
            (1, (1,)), (2, (5, 8, 9, 10, 11, 12)), (4, (5,)), (5, (3, 4, 5)),
            (6, (9,)), (9, (15,)), (10, (1, 4, 5, 6, 7)),
        )
        for day in days
    }
    first = dt.date(2027, 1, 1)
    dates = (first + dt.timedelta(days=offset) for offset in range(365))
    assert {day for day in dates if day.weekday() < 5 and not trading_calendar.is_cn_trading_day(day)} == holidays
    assert len(holidays) == 18
    for month, day in ((1, 4), (2, 15), (4, 6), (5, 6), (6, 10), (9, 16), (10, 8)):
        assert trading_calendar.is_cn_trading_day(dt.date(2027, month, day))

    previous = dt.date(2026, 12, 31)
    reopen = dt.date(2027, 1, 4)
    assert trading_calendar.next_cn_trading_day(previous) == reopen
    assert trading_calendar.prev_cn_trading_days(reopen, 1) == [previous]
    assert not trading_calendar.is_supported_year(2028)
    assert not trading_calendar.is_cn_trading_day(dt.date(2028, 1, 4))


@pytest.fixture
def impulse_history():
    return pd.DataFrame({
        "date": pd.bdate_range(end=DAY, periods=20),
        "open": [10.0] * 20,
        "high": [10.0] * 19 + [10.7],
        "low": [9.9] * 20,
        "close": [10.0] * 19 + [10.7],
        "volume": [10_000] * 20,
    })


@pytest.mark.parametrize(("fraction", "percent", "impulse"), [("0.05", 5.0, True), ("0.02", 2.0, False)])
def test_sina_turnover_reaches_impulse_rule(impulse_history, fraction, percent, impulse):
    raw = impulse_history.assign(turnover=fraction)
    with patch.object(data_provider.ak, "stock_zh_a_daily", return_value=raw):
        normalized = data_provider.DataProviderManager()._fetch_hist_sina(CODE)
    assert normalized["turnover"].iloc[-1] == percent
    assert normalized["volume"].iloc[-1] == 100
    assert raw["turnover"].iloc[-1] == fraction
    assert StockTrendAnalyzer().analyze(normalized, CODE).semantic_tags["is_impulse"] is impulse


def test_eastmoney_turnover_survives_csv_cache(impulse_history):
    raw = impulse_history.rename(columns={
        "date": "日期", "open": "开盘", "close": "收盘", "high": "最高", "low": "最低", "volume": "成交量",
    }).assign(换手率=5.0)
    response = data_provider.ProviderResult(ok=True, data=raw, provider="eastmoney")
    with (
        patch.object(data_fetcher._PROVIDER, "fetch_hist", return_value=response),
        patch.object(data_fetcher, "get_stock_name", return_value="样本股"),
    ):
        frame, csv_text, _ = data_fetcher._get_csv_cache.__wrapped__(CODE, 0)
    assert frame["turnover"].iloc[-1] == 5.0
    assert csv_text.splitlines()[0] == "date,open,high,low,close,volume"
    assert StockTrendAnalyzer().analyze(frame, CODE).semantic_tags["is_impulse"] is True


@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), float("-inf")])
def test_invalid_turnover_disables_impulse_but_missing_column_keeps_default(impulse_history, invalid):
    analyzer = StockTrendAnalyzer()
    assert analyzer.analyze(impulse_history, CODE).semantic_tags["is_impulse"] is True
    history = impulse_history.assign(turnover=[5.0] * 19 + [invalid])
    assert analyzer.analyze(history, CODE).semantic_tags["is_impulse"] is False


@pytest.mark.parametrize("content", ['{"decision":"BUY"}', ""])
def test_truncated_chat_content_is_rejected(content):
    response = SimpleNamespace(choices=[
        SimpleNamespace(message=SimpleNamespace(content=content), finish_reason="length"),
    ])
    message = rf"^LLM final content truncated \(finish_reason=length, chars={len(content)}\)$"
    with pytest.raises(LLMResponseError, match=message):
        extract_chat_message_text(response)


@pytest.mark.parametrize("finish_reason", [None, "stop"])
def test_chat_completion_accepts_nonempty_final_text(finish_reason):
    response = SimpleNamespace(choices=[
        SimpleNamespace(message=SimpleNamespace(content=" final "), finish_reason=finish_reason),
    ])
    assert extract_chat_message_text(response) == "final"


@pytest.mark.parametrize(("today_open", "high_open", "weak_to_strong"), [
    (10.0, False, False), (10.25, True, False), (0, False, False), (-1, False, False),
    (float("nan"), False, False), (9.85, False, True),
])
def test_awakening_uses_opening_price(today_open, high_open, weak_to_strong):
    with patch.object(evolution_daemon, "_active_herd_for_awakening", return_value={}):
        _, triggers = evolution_daemon.check_awakening(
            CODE, "样本股", 1, 0, 3.0, {"current_price": 10.3, "today_open": today_open},
            pd.DataFrame({"close": [10.0]}), {}, {},
            now=dt.datetime(2027, 1, 4, 9, 35, tzinfo=trading_calendar.MARKET_TZ),
        )
    assert any(trigger.startswith("🚀急拉") for trigger in triggers)
    assert any(trigger.startswith("⏫高开") for trigger in triggers) is high_open
    assert any(trigger.startswith("⏫") for trigger in triggers) is high_open
    assert any(trigger.startswith("⚡弱转强") for trigger in triggers) is weak_to_strong


@pytest.fixture
def ledger_path(tmp_path, monkeypatch):
    path = tmp_path / "data" / "prediction_ledger.jsonl"
    monkeypatch.setattr(prediction_ledger, "DEFAULT_LEDGER_PATH", path)
    return path


def test_ledger_round_trip_and_invalid_lines(ledger_path):
    assert prediction_ledger.read_ledger() == []
    prediction_ledger.record_evening_review(
        trade_date=DAY,
        meta={"bias": "观望", "emotion_phase": "分歧", "mainline_outlook": [{"direction": "样本主线"}, None]},
        market_data={
            "index_data": {"turnover_total": 1234.5},
            "demon_stocks": [{"code": CODE}],
            "mainline_candidate_book": {"all_stock_roles": {
                "capacity_core": [{"code": "000002"}, {"code": CODE}],
                "emotion_dragon": [{"code": CODE}],
            }},
        },
        path=ledger_path,
    )
    with ledger_path.open("ab") as stream:
        stream.write(b'broken json\n"not a record"\n\xff')

    prediction_ledger.record_stock_analysis(
        trade_date=DAY, source="watchlist", model="fixture-model", results=[
            {"code": CODE, "name": "样本股", "quant": TrendAnalysisResult(code=CODE, current_price=12.5, is_demon=True),
             "wyckoff": {"final_decision": "WAIT", "trade_style": "观察",
                         "stop_loss_price": 11, "dynamic_thresholds": {"stop_loss_price": 11.5}}},
            {"code": "000002", "is_error": True},
        ],
    )
    prediction_ledger.record_quant_herd(signal_data={
        "trading_day": DAY, "signal": "HOLD", "holding": [CODE],
        "uniqueness": {"top1": CODE, "top1_amount": 120.0, "top2": "000002", "top2_amount": 80.0,
                       "status": "normal", "ratio": 1.5, "passed_count": 2},
        "market_context": {"total_turnover_yi": 9000.0, "layer1_threshold_yi": 60.0},
    })
    records = prediction_ledger.read_ledger(ledger_path)
    for record in records:
        assert record.pop("schema_version") == 1
        assert record.pop("trade_date") == DAY
        assert dt.datetime.fromisoformat(record.pop("recorded_at")).utcoffset() == dt.timedelta()
    assert records == [
        {"kind": "evening_review", "bias": "观望", "regime": "分歧", "mainlines": ["样本主线"],
         "demon_codes": [CODE], "candidate_codes": ["000002", CODE], "turnover_total": 1234.5},
        {"kind": "stock_analysis", "source": "watchlist", "code": CODE, "name": "样本股", "decision": "WAIT",
         "trade_style": "观察", "current_price": 12.5, "stop_loss": 11.5, "is_demon": True, "model": "fixture-model"},
        {"kind": "quant_herd", "signal": "HOLD", "holding": [CODE], "top1": CODE, "top1_amount": 120.0,
         "top2": "000002", "top2_amount": 80.0, "uniqueness_status": "normal", "uniqueness_ratio": 1.5,
         "total_turnover_yi": 9000.0, "layer1_threshold_yi": 60.0, "passed_count": 2},
    ]
    assert "样本股".encode() in ledger_path.read_bytes()


def test_ledger_lock_contention_leaves_existing_records_intact(ledger_path):
    assert prediction_ledger.append_ledger_record({"kind": "first"}) == ledger_path
    with ledger_path.open("a") as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        start = monotonic()
        with pytest.raises(BlockingIOError):
            prediction_ledger.append_ledger_record({"kind": "second"})
        assert monotonic() - start >= 1.0
    assert prediction_ledger.read_ledger() == [{"kind": "first"}]


def _append_batch(path, worker):
    for index in range(25):
        prediction_ledger.append_ledger_record({"worker": worker, "index": index}, path)


def _reject_json_constant(value):
    raise ValueError(f"Nonstandard JSON constant: {value}")


def test_ledger_concurrent_processes_preserve_every_record(ledger_path):
    context = multiprocessing.get_context("fork")
    start = context.Barrier(8)
    with ProcessPoolExecutor(8, mp_context=context, initializer=start.wait, initargs=(10,)) as pool:
        list(pool.map(_append_batch, [ledger_path] * 8, range(8), timeout=20))
    with ledger_path.open(encoding="utf-8") as stream:
        records = [json.loads(line, parse_constant=_reject_json_constant) for line in stream]
    assert sorted((record["worker"], record["index"]) for record in records) == [
        (worker, index) for worker in range(8) for index in range(25)
    ]


def test_ledger_serializes_nonfinite_floats_as_null(ledger_path):
    record = {"value": float("nan"), "nested": [{"upper": float("inf")}, [float("-inf"), 12.5]]}
    prediction_ledger.append_ledger_record(record)
    assert json.loads(ledger_path.read_text(encoding="utf-8"), parse_constant=_reject_json_constant) == {
        "value": None, "nested": [{"upper": None}, [None, 12.5]],
    }


@pytest.mark.parametrize(("dry_run", "write_fails"), [(True, False), (False, False), (False, True)])
def test_evening_ledger_hook(dry_run, write_fails, ledger_path, tmp_path, monkeypatch, caplog):
    argv = ["evening_review.py", "--date", DAY] + (["--dry-run"] if dry_run else [])
    monkeypatch.setattr(sys, "argv", argv)
    data_dir = tmp_path / "evening_data"
    monkeypatch.setattr(evening_review, "DATA_DIR", data_dir)
    if write_fails:
        monkeypatch.setattr(prediction_ledger, "append_ledger_record", Mock(side_effect=OSError))
    with (
        patch.multiple(
            evening_review, EVENING_REVIEW_REPORTS_DIR=tmp_path, setup_logger=Mock(return_value=logging.getLogger("evening-fixture")),
            load_runtime_config=Mock(return_value={}), cfg_get=Mock(side_effect=lambda cfg, key, default="fixture": default),
            load_market_cache=Mock(return_value={}), collect_index_data=Mock(return_value={}),
            collect_spot_data=Mock(return_value={}), collect_concepts=Mock(return_value=[]),
            fetch_mx_demon_stocks=Mock(return_value=([], {})), build_mainline_candidate_book=Mock(return_value={}),
            validate_market_data_quality=Mock(), load_review_boost_context=Mock(return_value=""),
            build_user_prompt=Mock(return_value=("", None)), OpenAI=MagicMock(),
            call_llm=Mock(), extract_response_parts=Mock(return_value=({}, "")),
            finalize_review=Mock(return_value=({"title": "样本", "emotion": "分歧", "emotion_phase": "轮动",
                                               "confidence": "中", "position_pct": 0, "bias": "观望"}, "样本正文")),
            save_market_cache=Mock(),
        ),
        patch.multiple(evening_review.theme_registry, load=Mock(), update=Mock(), save=Mock()),
        patch("core.rotation_pool_b.update_rotation_pool_b_from_report", return_value={}),
        patch.object(evening_review, "send_telegram_document") as send,
    ):
        assert evening_review.main() == 0
    assert (tmp_path / f"{DAY}.json").is_file()
    assert send.call_count == int(not dry_run)
    actual_path = data_dir / ledger_path.name
    assert not ledger_path.exists()
    assert actual_path.exists() is (not dry_run and not write_fails)
    if actual_path.exists():
        assert prediction_ledger.read_ledger(actual_path)[0]["trade_date"] == DAY
    if write_fails:
        assert "Evening prediction ledger write failed: OSError" in caplog.text


@pytest.mark.parametrize(("profile", "changes", "write_fails", "expected"), [
    ("final", {}, False, True),
    ("preview", {}, False, False),
    ("final", {"_stale": True}, False, False),
    ("final", {"stale": True}, False, False),
    ("final", {"freshness_status": "STALE"}, False, False),
    ("final", {"trading_day": ""}, False, False),
    ("final", {}, True, False),
])
def test_quant_herd_ledger_hook(profile, changes, write_fails, expected, ledger_path, tmp_path, monkeypatch, caplog):
    signal_dir = tmp_path / "signal_state"
    monkeypatch.setattr(quant_herd_daily, "DATA_DIR", tmp_path / "archives")
    monkeypatch.setattr(quant_herd_daily, "SIGNAL_PATH", signal_dir / "signal.json")
    monkeypatch.setattr(quant_herd_daily, "STATE_PATH", signal_dir / "state.json")
    if write_fails:
        monkeypatch.setattr(prediction_ledger, "append_ledger_record", Mock(side_effect=OSError))
    signal = {"trading_day": DAY, "signal": "WAIT", "freshness_status": "OK",
              "snapshot_time": f"{DAY} 15:00:00", "signal_id": "fixture", **changes}
    with (
        patch.object(quant_herd_daily, "send_tg_document", return_value={"ok": True}) as send,
        patch.object(quant_herd_daily, "send_feishu_document"),
    ):
        result = quant_herd_daily._finalize_signal_outputs(signal, {}, output_profile=profile)
    send.assert_called_once()
    assert result["notify_status"]["ok"] is True
    assert quant_herd_daily.SIGNAL_PATH.exists() is (profile == "final")
    actual_path = signal_dir / ledger_path.name
    assert not ledger_path.exists()
    assert not (quant_herd_daily.DATA_DIR / ledger_path.name).exists()
    assert actual_path.exists() is expected
    if expected:
        assert prediction_ledger.read_ledger(actual_path)[0]["trade_date"] == DAY
    if write_fails:
        assert "Quant Herd prediction ledger write failed: OSError" in caplog.text


@pytest.mark.parametrize("write_fails", [False, True])
def test_stock_ledger_runs_after_context_and_keeps_push(write_fails, ledger_path, tmp_path, monkeypatch, caplog):
    monkeypatch.chdir(tmp_path)
    base_dir = tmp_path / "stock_runtime"
    monkeypatch.setattr(main_fusion, "BASE_DIR", base_dir)
    if write_fails:
        monkeypatch.setattr(prediction_ledger, "append_ledger_record", Mock(side_effect=OSError))
    item = {"code": CODE, "name": "样本股", "quant": TrendAnalysisResult(code=CODE, current_price=12.5),
            "wyckoff": {"final_decision": "WAIT", "trade_style": "观察", "stop_loss_price": 11.5}}
    report_context = {"path": "fixture", "status": "valid", "upgraded_latest": True,
                      "is_duplicate": False, "valid_stock_count": 1}
    calls = Mock()
    calls.context.return_value = report_context
    calls.ledger.side_effect = prediction_ledger.record_stock_analysis
    with (
        patch.multiple(
            main_fusion, _load_stock_source=Mock(return_value=[CODE]), _load_evening_context=Mock(return_value={}),
            FusionStrategy=Mock(return_value=SimpleNamespace(model="fixture-model")),
            get_market_summary=Mock(return_value="样本摘要"), update_heartbeat=Mock(),
            run_stock_batch=Mock(return_value=[item]), has_quality_issue=Mock(return_value=False),
            generate_report=Mock(return_value="样本报告"), write_report_context=calls.context,
            push_telegram=calls.push,
        ),
        patch.object(prediction_ledger, "record_stock_analysis", calls.ledger),
    ):
        filename = main_fusion.run(report_type="watchlist", report_date=DAY)
    assert [call[0] for call in calls.mock_calls] == ["context", "ledger", "push"]
    assert (tmp_path / filename).read_text() == "样本报告"
    actual_path = base_dir / "data" / ledger_path.name
    assert not ledger_path.exists()
    assert actual_path.exists() is (not write_fails)
    if write_fails:
        assert "Stock prediction ledger write failed: OSError" in caplog.text
    else:
        assert prediction_ledger.read_ledger(actual_path)[0]["model"] == "fixture-model"
