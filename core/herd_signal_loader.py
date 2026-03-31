"""
Unified Quant Herd signal loader.

Goals:
- single read入口 for all consumers
- safe schema normalization
- stale/fresh判断 with trading-day-safe default
- stale signal downgrading to block risky ENTRY/SWITCH actions
"""
from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
SIGNAL_PATH = DATA_DIR / "quant_herd_signal.json"


def _safe_read_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def _safe_text(v: Any, default: str = "") -> str:
    s = str(v or "").strip()
    return s if s else default


def _safe_float(v: Any, default: float = 0.0) -> float:
    try:
        return float(v)
    except Exception:
        return float(default)


def _safe_int(v: Any, default: int = 0) -> int:
    try:
        return int(v)
    except Exception:
        return int(default)


def _safe_code_list(v: Any) -> list[str]:
    if not isinstance(v, list):
        return []
    out: list[str] = []
    for item in v:
        code = _safe_text(item, "")
        if code:
            out.append(code)
    return out


def _safe_source_attempts(v: Any) -> list[dict[str, Any]]:
    if not isinstance(v, list):
        return []
    out: list[dict[str, Any]] = []
    for item in v:
        if not isinstance(item, dict):
            continue
        out.append(
            {
                "source": _safe_text(item.get("source"), ""),
                "ok": bool(item.get("ok", False)),
                "error": _safe_text(item.get("error"), ""),
            }
        )
    return out


def _safe_layer2(v: Any) -> list[dict[str, Any]]:
    if not isinstance(v, list):
        return []
    out: list[dict[str, Any]] = []
    for item in v:
        if not isinstance(item, dict):
            continue
        out.append(
            {
                "code": _safe_text(item.get("code"), ""),
                "name": _safe_text(item.get("name"), ""),
                "latest_price": round(_safe_float(item.get("latest_price"), 0.0), 3),
                "turnover_amount": round(_safe_float(item.get("turnover_amount"), 0.0), 2),
                "turnover_rate": round(_safe_float(item.get("turnover_rate"), 0.0), 2),
                "float_cap": round(_safe_float(item.get("float_cap"), 0.0), 2),
                "volume_ratio": round(_safe_float(item.get("volume_ratio"), 0.0), 2),
                "change_pct": round(_safe_float(item.get("change_pct"), 0.0), 2),
                "price_pattern": _safe_text(item.get("price_pattern"), ""),
                "score": _safe_int(item.get("score"), 0),
                "breakdown": item.get("breakdown", {}) if isinstance(item.get("breakdown"), dict) else {},
            }
        )
    return out


def _parse_date_ymd(s: str) -> date | None:
    if not s:
        return None
    try:
        return datetime.strptime(s, "%Y-%m-%d").date()
    except Exception:
        return None


def _trading_days_between(start_day: date, end_day: date) -> int:
    """Count elapsed trading days (Mon-Fri) from start_day(exclusive) to end_day(inclusive)."""
    if end_day <= start_day:
        return 0
    count = 0
    cur = start_day
    while cur < end_day:
        cur = cur + timedelta(days=1)
        if cur.weekday() < 5:
            count += 1
    return count


def load_herd_signal(max_staleness_days: int = 1, path: str | Path | None = None) -> dict[str, Any]:
    """
    Load and normalize herd signal payload.

    Returned keys are stable for all consumers:
    - active/stale/signal/holding/layer2_candidates/uniqueness
    - _stale/_source/_source_attempts and meta block
    """
    signal_path = Path(path) if path is not None else SIGNAL_PATH
    exists = signal_path.exists()
    raw = _safe_read_json(signal_path, {})
    if not isinstance(raw, dict):
        raw = {}

    date_text = _safe_text(raw.get("date"), "")
    trading_day = _safe_text(raw.get("trading_day"), date_text)
    signal_raw = _safe_text(raw.get("signal"), "WAIT").upper()
    source_stale = bool(raw.get("_stale", False))

    stale_reasons: list[str] = []
    trading_days_old: int | None = None

    if not exists:
        stale_reasons.append("missing_signal_file")
    if source_stale:
        stale_reasons.append("source_stale_flag")

    td = _parse_date_ymd(trading_day)
    if td is None:
        stale_reasons.append("missing_or_invalid_trading_day")
    else:
        trading_days_old = _trading_days_between(td, date.today())
        if trading_days_old > int(max_staleness_days):
            stale_reasons.append(f"exceed_max_staleness:{trading_days_old}>{int(max_staleness_days)}")

    stale = bool(stale_reasons)
    signal = signal_raw
    stale_signal_downgraded = False
    if stale and signal in {"ENTRY", "SWITCH"}:
        signal = "WAIT"
        stale_signal_downgraded = True

    result: dict[str, Any] = {
        "date": date_text,
        "trading_day": trading_day,
        "generated_at": _safe_text(raw.get("generated_at"), ""),
        "signal_id": _safe_text(raw.get("signal_id"), ""),
        "signal": signal,
        "holding": _safe_code_list(raw.get("holding")),
        "prev_holding": _safe_code_list(raw.get("prev_holding")),
        "layer2_candidates": _safe_layer2(raw.get("layer2_candidates")),
        "uniqueness": raw.get("uniqueness", {}) if isinstance(raw.get("uniqueness"), dict) else {},
        "prev_signal": _safe_text(raw.get("prev_signal"), "WAIT"),
        "strategy_version": _safe_text(raw.get("strategy_version"), "V3"),
        "_source": _safe_text(raw.get("_source"), "unknown"),
        "_source_attempts": _safe_source_attempts(raw.get("_source_attempts")),
        "_stale": stale,
        "_stale_reason": _safe_text(raw.get("_stale_reason"), ";".join(stale_reasons)),
        "_stale_at": _safe_text(raw.get("_stale_at"), ""),
        "stale": stale,
        "active": (not stale) and signal not in {"", "WAIT"},
        "meta": {
            "path": str(signal_path),
            "exists": exists,
            "max_staleness_days": int(max_staleness_days),
            "trading_days_old": trading_days_old,
            "stale_reasons": stale_reasons,
            "signal_raw": signal_raw,
            "stale_signal_downgraded": stale_signal_downgraded,
        },
    }

    if stale:
        log.warning(
            "herd_signal_stale: signal=%s reasons=%s",
            signal_raw,
            ",".join(stale_reasons) if stale_reasons else "unknown",
        )

    return result


def is_herd_active(herd_signal: Any) -> bool:
    """Active means usable, non-stale, and not WAIT."""
    if not isinstance(herd_signal, dict):
        return False
    if bool(herd_signal.get("stale")) or bool(herd_signal.get("_stale")):
        return False
    sig = _safe_text(herd_signal.get("signal"), "WAIT").upper()
    return sig not in {"", "WAIT"}

