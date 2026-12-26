from __future__ import annotations

import fcntl
import json
from datetime import datetime, timezone
from math import isfinite
from pathlib import Path
from time import monotonic, sleep
from typing import Any, Iterable

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_LEDGER_PATH = BASE_DIR / "data" / "prediction_ledger.jsonl"
_LOCK_TIMEOUT_SECONDS = 1.0
_LOCK_RETRY_SECONDS = 0.01


def _json_safe(value: Any) -> Any:
    if isinstance(value, float) and not isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return value


def append_ledger_record(record: dict[str, Any], path: str | Path | None = None) -> Path:
    target = DEFAULT_LEDGER_PATH if path is None else Path(path)
    line = (json.dumps(_json_safe(record), ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("a+b") as stream:
        deadline = monotonic() + _LOCK_TIMEOUT_SECONDS
        while True:
            try:
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise
                sleep(min(_LOCK_RETRY_SECONDS, remaining))
        if stream.seek(0, 2):
            stream.seek(-1, 2)
            if stream.read(1) != b"\n":
                line = b"\n" + line
        stream.write(line)
        stream.flush()
    return target


def _record_header(kind: str, trade_date: str | None) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "kind": kind,
        "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "trade_date": trade_date,
    }


def _mapping(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _row_values(rows: Any, field: str) -> list[str]:
    if not isinstance(rows, list):
        return []
    return [
        value.strip() for row in rows
        if isinstance((value := _mapping(row).get(field)), str) and value.strip()
    ]


def record_evening_review(
    *, trade_date: str, meta: dict, market_data: dict, path: str | Path | None = None,
) -> None:
    book = _mapping(market_data.get("mainline_candidate_book"))
    roles = _mapping(book.get("all_stock_roles"))
    demons = meta.get("demon_stocks", market_data.get("demon_stocks"))
    append_ledger_record({
        **_record_header("evening_review", trade_date),
        "bias": meta.get("bias"),
        "regime": meta.get("emotion_phase"),
        "mainlines": _row_values(meta.get("mainline_outlook"), "direction"),
        "demon_codes": _row_values(demons, "code"),
        "candidate_codes": list(dict.fromkeys(code for rows in roles.values() for code in _row_values(rows, "code"))),
        "turnover_total": _mapping(market_data.get("index_data")).get("turnover_total"),
    }, path)


def record_stock_analysis(
    *, trade_date: str, source: str, results: Iterable[dict], model: str = "", path: str | Path | None = None,
) -> None:
    header = _record_header("stock_analysis", trade_date)
    for item in results:
        if item.get("is_error"):
            continue
        quant = item.get("quant")
        wyckoff = _mapping(item.get("wyckoff"))
        stop_loss = _mapping(wyckoff.get("dynamic_thresholds")).get("stop_loss_price") or wyckoff.get("stop_loss_price")
        append_ledger_record({
            **header,
            "source": source,
            "code": item.get("code"),
            "name": item.get("name"),
            "decision": wyckoff.get("final_decision"),
            "trade_style": wyckoff.get("trade_style"),
            "current_price": getattr(quant, "current_price", None),
            "stop_loss": stop_loss,
            "is_demon": bool(getattr(quant, "is_demon", False)),
            "model": model if isinstance(model, str) else "",
        }, path)


def record_quant_herd(*, signal_data: dict, path: str | Path | None = None) -> None:
    uniqueness = _mapping(signal_data.get("uniqueness"))
    market = _mapping(signal_data.get("market_context"))
    append_ledger_record({
        **_record_header("quant_herd", signal_data.get("trading_day")),
        "signal": signal_data.get("signal"),
        "holding": signal_data.get("holding"),
        "top1": uniqueness.get("top1"),
        "top1_amount": uniqueness.get("top1_amount"),
        "top2": uniqueness.get("top2"),
        "top2_amount": uniqueness.get("top2_amount"),
        "uniqueness_status": uniqueness.get("status"),
        "uniqueness_ratio": uniqueness.get("ratio"),
        "total_turnover_yi": market.get("total_turnover_yi"),
        "layer1_threshold_yi": market.get("layer1_threshold_yi"),
        "passed_count": uniqueness.get("passed_count"),
    }, path)


def read_ledger(path: str | Path | None = None) -> list[dict[str, Any]]:
    target = DEFAULT_LEDGER_PATH if path is None else Path(path)
    records = []
    try:
        with target.open("rb") as stream:
            for line in stream:
                try:
                    record = json.loads(line.decode("utf-8"))
                except (ValueError, RecursionError):
                    continue
                if isinstance(record, dict):
                    records.append(record)
    except FileNotFoundError:
        pass
    return records
