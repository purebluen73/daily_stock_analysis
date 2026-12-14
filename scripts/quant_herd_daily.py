#!/usr/bin/env python3
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import logging
import math
import os
import re
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
from core.data_provider import get_provider
from core.price_limit import get_price_limit_pct, price_pattern

from core.config_loader import load_runtime_config

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
SIGNAL_PATH = DATA_DIR / "quant_herd_signal.json"
STATE_PATH = DATA_DIR / "quant_herd_state.json"
LOCK_PATH = DATA_DIR / ".quant_herd.lock"
HS300_CACHE_PATH = DATA_DIR / "quant_herd" / "hs300_cache.json"
MEMORY_PATH = DATA_DIR / "stock_memory.json"

EASTMONEY_HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Referer": "https://quote.eastmoney.com/center/gridlist.html",
    "Accept": "application/json, text/plain, */*",
}
EASTMONEY_URL_PUSH2_DELAY = "https://push2delay.eastmoney.com/api/qt/clist/get"
EASTMONEY_URL_PUSH2 = "https://push2.eastmoney.com/api/qt/clist/get"
SINA_HQNODE_URL = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData"
TENCENT_QT_URL = "https://qt.gtimg.cn/q="
EASTMONEY_FIELDS = "f12,f14,f13,f2,f3,f8,f21,f6,f10,f124"
EASTMONEY_HTTP_TIMEOUT = httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0)
TENCENT_BATCH_SIZE = 120
TENCENT_HTTP_TIMEOUT = httpx.Timeout(connect=5.0, read=15.0, write=5.0, pool=5.0)
FEISHU_API_BASE = "https://open.feishu.cn/open-apis"
FEISHU_HTTP_TIMEOUT = httpx.Timeout(connect=2.0, read=5.0, write=5.0, pool=2.0)
FEISHU_MAX_ATTEMPTS = 1
TENCENT_SYMBOL_RANGES = (
    ("sh", 600000, 609999),
    ("sh", 688000, 689999),
    ("sz", 0, 3999),
    ("sz", 300000, 309999),
)

SCORE_THRESHOLD = 50
UNIQUENESS_RATIO = 1.3
CHAOS_MIN_COUNT = 3
SWITCH_SCORE_ADVANTAGE = 10
SWITCH_TURNOVER_RATIO = 1.20
SCORE_TIE_GAP = 5
TIE_TURNOVER_RATIO = 1.10
EXTREME_TURNOVER_RATIO = 1.50
WEAK_PRICE_PATTERNS = {"大跌", "放量大跌", "跌停"}
CORE_MEMORY_WINDOW_DAYS = 15
CORE_WATCH_MIN_AMOUNT_RATIO = 0.85
CORE_WATCH_MIN_SCORE = 40
SCHEMA_VERSION = 3

log = logging.getLogger("quant_herd_daily")


def _safe_error_text(exc: Exception, limit: int = 200) -> str:
    txt = str(exc).strip() or exc.__class__.__name__
    txt = " ".join(txt.split())
    return txt[:limit]


def to_float(v: Any) -> float:
    if v is None:
        return 0.0
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace(",", "").replace("%", "")
    if s in {"", "-", "--", "None", "null"}:
        return 0.0
    try:
        return float(s)
    except Exception:
        return 0.0




def _parse_quote_datetime(value: Any, snapshot_dt: datetime) -> tuple[datetime | None, str]:
    if value is None:
        return None, "missing"
    raw = str(value).strip()
    if raw in {"", "-", "--", "None", "null", "0"}:
        return None, "missing"

    compact_digit_formats = {
        14: "%Y%m%d%H%M%S",
        12: "%Y%m%d%H%M",
        8: "%Y%m%d",
    }
    if raw.isdigit() and len(raw) in compact_digit_formats:
        try:
            return datetime.strptime(raw, compact_digit_formats[len(raw)]), "parsed_compact"
        except Exception:
            pass

    try:
        if isinstance(value, (int, float)) or raw.isdigit():
            number = float(raw)
            if number > 0:
                if number > 10_000_000_000:
                    number = number / 1000.0
                return datetime.fromtimestamp(number), "epoch"
    except Exception:
        pass

    normalized = raw.replace("T", " ").replace("/", "-")
    if normalized.endswith("Z"):
        normalized = normalized[:-1]
    normalized = normalized.split(".", 1)[0]
    formats = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y%m%d %H:%M:%S",
        "%Y%m%d%H%M%S",
        "%H:%M:%S",
        "%H:%M",
    ]
    for fmt in formats:
        try:
            parsed = datetime.strptime(normalized, fmt)
            if fmt in {"%H:%M:%S", "%H:%M"}:
                parsed = snapshot_dt.replace(hour=parsed.hour, minute=parsed.minute, second=parsed.second, microsecond=0)
            return parsed, "parsed"
        except Exception:
            continue
    return None, "unparseable"


def extract_quote_time(rows: list[dict[str, Any]], snapshot_dt: datetime) -> tuple[datetime | None, str | None, str]:
    fields = ["f124", "quote_time", "quote_time_raw", "ticktime", "time", "trade_time", "update_time", "datetime"]
    best_dt: datetime | None = None
    best_field: str | None = None
    invalid_reasons: list[str] = []
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        for field in fields:
            if field not in row:
                continue
            parsed, reason = _parse_quote_datetime(row.get(field), snapshot_dt)
            if parsed is None:
                if reason not in {"missing", "unparseable"}:
                    invalid_reasons.append(f"{field}:{reason}")
                continue
            lag = int((snapshot_dt - parsed).total_seconds())
            if lag < 0:
                invalid_reasons.append(f"{field}:future_quote_time")
                continue
            if lag > 86400:
                invalid_reasons.append(f"{field}:lag_over_one_trading_day")
                continue
            if best_dt is None or parsed > best_dt:
                best_dt = parsed
                best_field = field
    if best_dt is None:
        note = "quote_time_unavailable"
        if invalid_reasons:
            note = "quote_time_invalid:" + ",".join(invalid_reasons[:5])
        return None, None, note
    return best_dt, best_field, "quote_time_ok"


def classify_lag(lag: int | None) -> str:
    if lag is None:
        return "UNKNOWN"
    if lag <= 120:
        return "OK"
    if lag <= 300:
        return "WARN"
    return "STALE"


def build_freshness_metadata(source_name: str, rows: list[dict[str, Any]], snapshot_dt: datetime) -> dict[str, Any]:
    quote_dt, field, note = extract_quote_time(rows, snapshot_dt)
    lag = int((snapshot_dt - quote_dt).total_seconds()) if quote_dt else None
    return {
        "snapshot_time": snapshot_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "source": source_name or "snapshot_fallback",
        "quote_time": quote_dt.strftime("%Y-%m-%d %H:%M:%S") if quote_dt else None,
        "quote_lag_sec": lag,
        "freshness_status": classify_lag(lag),
        "freshness_note": note,
        "quote_time_field": field,
    }


def _attach_freshness_to_attempts(attempts: list[dict[str, Any]], source_name: str, freshness: dict[str, Any]) -> list[dict[str, Any]]:
    for attempt in attempts:
        if attempt.get("source") == source_name and attempt.get("quality_gate_passed"):
            attempt.update({
                "snapshot_time": freshness.get("snapshot_time"),
                "quote_time": freshness.get("quote_time"),
                "quote_lag_sec": freshness.get("quote_lag_sec"),
                "freshness_status": freshness.get("freshness_status"),
                "quote_time_field": freshness.get("quote_time_field"),
                "freshness_note": freshness.get("freshness_note"),
            })
    return attempts


def _snapshot_label(snapshot_type: str) -> str:
    return "尾盘快照，不是收盘确认" if snapshot_type == "preview" else "收盘确认"

def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=str(path.parent), suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, str(path))
        dir_fd = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def _safe_read_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=str(path.parent), suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, str(path))
        dir_fd = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def _next_available_path(path: Path) -> Path:
    if not path.exists():
        return path
    stem = path.stem
    suffix = path.suffix
    for i in range(1, 1000):
        candidate = path.with_name(f"{stem}_{i}{suffix}")
        if not candidate.exists():
            return candidate
    return path.with_name(f"{stem}_{uuid.uuid4().hex[:8]}{suffix}")


def _exclusive_write_json(path: Path, data: dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    final_path = _next_available_path(path)
    payload = json.dumps(data, ensure_ascii=False, indent=2)
    fd = os.open(str(final_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(payload)
        f.flush()
        os.fsync(f.fileno())
    dir_fd = os.open(str(final_path.parent), os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return final_path


def _exclusive_write_text(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    final_path = _next_available_path(path)
    fd = os.open(str(final_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(content)
        f.flush()
        os.fsync(f.fileno())
    dir_fd = os.open(str(final_path.parent), os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return final_path


def load_state_from_snapshot() -> dict[str, Any]:
    raw = _safe_read_json(SIGNAL_PATH, {})
    if isinstance(raw, dict):
        state = raw.get("_state")
        if isinstance(state, dict):
            return state
    state = _safe_read_json(STATE_PATH, {})
    return state if isinstance(state, dict) else {}


def load_hs300_codes() -> set[str]:
    raw = _safe_read_json(HS300_CACHE_PATH, [])
    if isinstance(raw, list):
        return {str(x).strip() for x in raw if str(x).strip()}
    return set()


def _safe_float_vr(v: Any) -> float:
    try:
        f = float(v)
        if f != f:
            return 0.0
        return max(0.0, f)
    except (TypeError, ValueError):
        return 0.0


def _stock_price_limit_pct(code: Any = "", name: Any = "") -> float:
    return get_price_limit_pct(code, name)


def _price_pattern(change_pct: float, code: Any = "", name: Any = "") -> str:
    return price_pattern(change_pct, code=code, name=name)


def _price_pattern_v2(change_pct: float, volume_ratio: Any, code: Any = "", name: Any = "") -> str:
    return price_pattern(change_pct, volume_ratio, code, name)


def _safe_market_from_f13(raw_f13: Any) -> str:
    s = "" if raw_f13 is None else str(raw_f13).strip()
    if s in {"0", "1"}:
        return s
    return ""


def _build_source_attempt(source: str, ok: bool, error: str, rows: list[dict[str, Any]] | None, gate_type: str, elapsed_ms: float | None = None) -> dict[str, Any]:
    row_count = len(rows or [])
    missing_code_or_name = 0
    positive_turnover_count = 0
    positive_volume_ratio_count = 0
    total_turnover_yi = 0.0
    shenzhen_rows = 0
    for s in rows or []:
        code = str(s.get("code") or "").strip()
        name = str(s.get("name") or "").strip()
        if not code or not name:
            missing_code_or_name += 1
        ta = float(s.get("turnover_amount", 0.0) or 0.0)
        if ta > 0:
            positive_turnover_count += 1
        if float(s.get("volume_ratio", 0.0) or 0.0) > 0:
            positive_volume_ratio_count += 1
        total_turnover_yi += max(0.0, ta)
        symbol = str(s.get("symbol") or "")
        if symbol.startswith("SZ"):
            shenzhen_rows += 1

    missing_rate = (missing_code_or_name / row_count) if row_count else 1.0
    coverage = (positive_turnover_count / row_count) if row_count else 0.0
    volume_ratio_coverage = (positive_volume_ratio_count / row_count) if row_count else 0.0

    gate_pass = False
    if gate_type in {"eastmoney", "tencent"}:
        gate_pass = (
            row_count >= 3000
            and missing_rate == 0.0
            and coverage >= 0.90
            and 3000.0 <= total_turnover_yi <= 80000.0
            and shenzhen_rows > 0
        )
        if gate_type == "tencent":
            gate_pass = gate_pass and volume_ratio_coverage >= 0.80
    elif gate_type == "degraded":
        gate_pass = (
            row_count >= 2500
            and missing_rate == 0.0
            and coverage >= 0.80
            and 3000.0 <= total_turnover_yi <= 80000.0
        )

    attempt = {
        "source": str(source),
        "ok": bool(ok),
        "error": str(error or ""),
        "row_count": row_count,
        "total_turnover_yi": round(total_turnover_yi, 2),
        "critical_missing": {
            "code_or_name_missing_count": missing_code_or_name,
            "code_or_name_missing_rate": round(missing_rate, 6),
        },
        "positive_turnover_coverage": round(coverage, 6),
        "positive_volume_ratio_coverage": round(volume_ratio_coverage, 6),
        "shenzhen_rows": shenzhen_rows,
        "quality_gate_passed": bool(gate_pass),
        "gate_profile": gate_type,
    }
    if elapsed_ms is not None:
        attempt["elapsed_ms"] = round(max(0.0, float(elapsed_ms)), 1)
    return attempt


def _fetch_eastmoney_from_url(client: httpx.Client, url: str, source_name: str, follow_redirects: bool) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    fs = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    partial_map: dict[str, dict[str, Any]] = {}
    page = 1
    while True:
        params = {
            "pn": str(page),
            "pz": "5000",
            "po": "1",
            "np": "1",
            "fltt": "2",
            "invt": "2",
            "fid": "f12",
            "fs": fs,
            "fields": EASTMONEY_FIELDS,
        }
        r = client.get(url, params=params, follow_redirects=follow_redirects)
        r.raise_for_status()
        body = r.json()
        data = body.get("data", {}) if isinstance(body, dict) else {}
        diff = data.get("diff", []) if isinstance(data, dict) else []
        if not diff:
            break
        for item in diff:
            if not isinstance(item, dict):
                continue
            code = str(item.get("f12") or "").strip()
            name = str(item.get("f14") or "").strip()
            market = _safe_market_from_f13(item.get("f13"))
            if not code or market not in {"0", "1"}:
                continue
            latest_price = to_float(item.get("f2"))
            change_pct = to_float(item.get("f3"))
            turnover_rate = to_float(item.get("f8"))
            float_cap = to_float(item.get("f21")) / 1e8
            turnover_amount = to_float(item.get("f6")) / 1e8
            volume_ratio = to_float(item.get("f10"))
            symbol = ("SH" if market == "1" else "SZ") + code

            base = {
                "code": code,
                "name": name,
                "symbol": symbol,
                "latest_price": latest_price,
                "change_pct": change_pct,
                "turnover_rate": turnover_rate,
                "float_cap": max(float_cap, 0.0),
                "turnover_amount": max(turnover_amount, 0.0),
                "volume_ratio": max(volume_ratio, 0.0),
                "price_pattern": _price_pattern_v2(change_pct, volume_ratio, code, name),
                "f124": item.get("f124"),
                "quote_time_raw": item.get("f124"),
            }
            partial_map[code] = base

            if code in seen:
                continue
            seen.add(code)
            out.append(base)
        page += 1
    return out, {"source": source_name, "map": partial_map}


def _get_with_retry(client: httpx.Client, url: str, *, params: dict[str, Any] | None = None, attempts: int = 3) -> httpx.Response:
    last_exc: Exception | None = None
    for i in range(attempts):
        try:
            r = client.get(url, params=params)
            r.raise_for_status()
            return r
        except Exception as exc:  # noqa: BLE001 - retry any transport/HTTP failure
            last_exc = exc
            if i + 1 < attempts:
                time.sleep(0.8 * (i + 1))
    assert last_exc is not None
    raise last_exc


def fetch_today_universe_sina() -> list[dict[str, Any]]:
    """Sina HQNode full universe. Pages are fetched in parallel with
    per-page retries; a single slow/failed page no longer kills the
    whole snapshot (2026-12-13 stability fix)."""
    headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"}

    def fetch_page(page: int) -> list[dict[str, Any]]:
        params = {
            "page": str(page), "num": "100", "sort": "symbol", "asc": "1",
            "node": "hs_a", "symbol": "", "_s_r_a": "init",
        }
        with httpx.Client(timeout=30.0, headers=headers) as client:
            body = _get_with_retry(client, SINA_HQNODE_URL, params=params).json()
        return body if isinstance(body, list) else []

    # A-share universe is ~5.6k rows = ~56 pages of 100. Fetch 1..64 in
    # parallel; empty pages beyond the end are ignored.
    pages: dict[int, list[dict[str, Any]]] = {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(fetch_page, pg): pg for pg in range(1, 65)}
        for fut in as_completed(futures):
            pg = futures[fut]
            try:
                pages[pg] = fut.result()
            except Exception as exc:  # noqa: BLE001
                log.warning("sina_page_failed page=%d error=%s", pg, _safe_error_text(exc))
                pages[pg] = []

    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for page in sorted(pages):
        for item in pages[page]:
            if not isinstance(item, dict):
                continue
            code = str(item.get("code") or "").strip()
            symbol_raw = str(item.get("symbol") or "").strip().lower()
            name = str(item.get("name") or "").strip()
            if not code or len(code) != 6 or code in seen:
                continue
            if symbol_raw.startswith("sh"):
                symbol = f"SH{code}"
            elif symbol_raw.startswith("sz"):
                symbol = f"SZ{code}"
            elif symbol_raw.startswith("bj"):
                symbol = f"BJ{code}"
            else:
                symbol = ("SH" if code.startswith(("6", "9")) else "SZ") + code
            seen.add(code)
            latest_price = to_float(item.get("trade"))
            change_pct = to_float(item.get("changepercent"))
            turnover_rate = to_float(item.get("turnoverratio"))
            float_cap = to_float(item.get("nmc")) / 10000.0
            turnover_amount = to_float(item.get("amount")) / 1e8
            out.append(
                {
                    "code": code,
                    "name": name,
                    "symbol": symbol,
                    "latest_price": latest_price,
                    "change_pct": change_pct,
                    "turnover_rate": turnover_rate,
                    "float_cap": max(float_cap, 0.0),
                    "turnover_amount": max(turnover_amount, 0.0),
                    "volume_ratio": 0.0,
                    "price_pattern": _price_pattern(change_pct, code, name),
                    "quote_time_raw": item.get("ticktime") or item.get("time") or item.get("update_time"),
                    "ticktime": item.get("ticktime"),
                }
            )
    if len(out) < 2500:
        raise RuntimeError(f"sina universe too small: {len(out)} rows")
    return out


def _tencent_symbol_from_stock(row: dict[str, Any]) -> str:
    code = str(row.get("code") or "").strip()
    symbol = str(row.get("symbol") or "").strip()
    if not code or len(code) != 6:
        return ""
    if symbol.startswith("SH"):
        return f"sh{code}"
    if symbol.startswith("SZ"):
        return f"sz{code}"
    if code.startswith(("6", "9")):
        return f"sh{code}"
    if code.startswith(("0", "3")):
        return f"sz{code}"
    return ""


def _parse_tencent_quote_line(line: str) -> dict[str, Any] | None:
    text = str(line or "").strip().rstrip(";")
    if not text.startswith("v_") or "=\"" not in text:
        return None
    symbol_key = text.split("=", 1)[0][2:].strip().lower()
    raw = text.split("=\"", 1)[1].rsplit("\"", 1)[0]
    fields = raw.split("~")
    if len(fields) < 50:
        return None
    code = str(fields[2] or "").strip()
    name = str(fields[1] or "").strip()
    if not code or len(code) != 6 or not name:
        return None
    if symbol_key.startswith("sh"):
        symbol = f"SH{code}"
        market = "SH"
    elif symbol_key.startswith("sz"):
        symbol = f"SZ{code}"
        market = "SZ"
    else:
        return None

    latest_price = to_float(fields[3])
    change_pct = to_float(fields[32])
    turnover_rate = to_float(fields[38])
    turnover_amount = to_float(fields[37]) / 10000.0  # Tencent field 37 is turnover amount in 10k CNY.
    # Tencent field 44 is circulating market cap in 100-million CNY; field 45 is total market cap.
    float_cap = to_float(fields[44])
    volume_ratio = to_float(fields[49])

    return {
        "code": code,
        "name": name,
        "symbol": symbol,
        "market": market,
        "latest_price": latest_price,
        "change_pct": change_pct,
        "turnover_rate": max(turnover_rate, 0.0),
        "float_cap": max(float_cap, 0.0),
        "turnover_amount": max(turnover_amount, 0.0),
        "volume_ratio": max(volume_ratio, 0.0),
        "price_pattern": _price_pattern_v2(change_pct, volume_ratio, code, name),
        "quote_time_raw": fields[30],
        "tencent_timestamp": fields[30],
        "_field_sources": {
            "code": "tencent_qt",
            "name": "tencent_qt",
            "symbol": "tencent_qt",
            "market": "tencent_qt",
            "latest_price": "tencent_qt",
            "change_pct": "tencent_qt",
            "turnover_rate": "tencent_qt",
            "float_cap": "tencent_qt",
            "turnover_amount": "tencent_qt",
            "volume_ratio": "tencent_qt",
            "price_pattern": "derived",
        },
    }


def _generate_tencent_symbol_universe() -> list[str]:
    symbols: list[str] = []
    for prefix, start, end in TENCENT_SYMBOL_RANGES:
        for n in range(start, end + 1):
            symbols.append(f"{prefix}{n:06d}")
    return symbols


def fetch_tencent_snapshot_from_universe(universe_rows: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """Tencent qt snapshot. Batches run in parallel with per-batch
    retries and partial salvage: one timed-out batch no longer discards
    the whole snapshot (2026-12-11 final-run failure mode). When a
    universe is given, symbols are ordered by turnover descending so
    the candidates that matter are repaired first."""
    seen: set[str] = set()
    symbols: list[str] = []
    if universe_rows is None:
        raw_symbols = _generate_tencent_symbol_universe()
        for symbol in raw_symbols:
            if symbol not in seen:
                seen.add(symbol)
                symbols.append(symbol)
    else:
        ordered = sorted(
            universe_rows,
            key=lambda r: float(r.get("turnover_amount", 0.0) or 0.0),
            reverse=True,
        )
        for row in ordered:
            if not isinstance(row, dict):
                continue
            symbol = _tencent_symbol_from_stock(row)
            if not symbol or symbol in seen:
                continue
            seen.add(symbol)
            symbols.append(symbol)

    batches = [symbols[i:i + TENCENT_BATCH_SIZE] for i in range(0, len(symbols), TENCENT_BATCH_SIZE)]
    headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://stockapp.finance.qq.com/"}

    def fetch_batch(batch: list[str]) -> list[dict[str, Any]]:
        with httpx.Client(timeout=TENCENT_HTTP_TIMEOUT, headers=headers) as client:
            r = _get_with_retry(client, TENCENT_QT_URL + ",".join(batch))
        text = r.content.decode("gbk", errors="replace")
        rows = []
        for part in text.split(";\n"):
            item = _parse_tencent_quote_line(part)
            if item:
                rows.append(item)
        return rows

    out: list[dict[str, Any]] = []
    failed_batches = 0
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(fetch_batch, b) for b in batches if b]
        for fut in as_completed(futures):
            try:
                out.extend(fut.result())
            except Exception as exc:  # noqa: BLE001
                failed_batches += 1
                log.warning("tencent_batch_failed error=%s", _safe_error_text(exc))
    if failed_batches:
        log.warning("tencent_partial: failed_batches=%d/%d rows=%d", failed_batches, len(batches), len(out))
    if not out:
        raise RuntimeError("tencent snapshot empty (all batches failed)")
    return out


def _merge_sina_with_tencent_repair(
    sina_rows: list[dict[str, Any]],
    tencent_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, int], float]:
    """Sina base (complete universe, no volume_ratio) repaired with
    Tencent fields. Returns (rows, repair_counts, top300_vr_coverage)."""
    tmap = {str(r.get("code") or ""): r for r in tencent_rows}
    counts = {"volume_ratio": 0, "price_pattern": 0, "quote_time_raw": 0}
    out: list[dict[str, Any]] = []
    for row in sina_rows:
        item = dict(row)
        code = str(item.get("code") or "")
        symbol = str(item.get("symbol") or "")
        item["market"] = "SH" if symbol.startswith("SH") else ("SZ" if symbol.startswith("SZ") else "")
        field_sources = {k: "sina_hqnode" for k in ["code", "name", "symbol", "latest_price", "change_pct", "turnover_rate", "float_cap", "turnover_amount", "volume_ratio", "price_pattern", "market"]}
        t = tmap.get(code)
        if t:
            vr = float(t.get("volume_ratio", 0.0) or 0.0)
            if vr > 0:
                item["volume_ratio"] = vr
                field_sources["volume_ratio"] = "tencent_repair"
                counts["volume_ratio"] += 1
            if t.get("price_pattern"):
                item["price_pattern"] = t["price_pattern"]
                field_sources["price_pattern"] = "tencent_repair"
                counts["price_pattern"] += 1
            if t.get("quote_time_raw"):
                item["quote_time_raw"] = t["quote_time_raw"]
                counts["quote_time_raw"] += 1
        item["_field_sources"] = field_sources
        out.append(item)
    top = sorted(out, key=lambda r: float(r.get("turnover_amount", 0.0) or 0.0), reverse=True)[:300]
    top_vr = (sum(1 for r in top if float(r.get("volume_ratio", 0.0) or 0.0) > 0) / len(top)) if top else 0.0
    return out, {k: v for k, v in counts.items() if v > 0}, top_vr


def _is_valid_field_value(field: str, value: Any) -> bool:
    if field in {"name", "market"}:
        return isinstance(value, str) and bool(value.strip())
    if field == "volume_ratio":
        return float(value or 0.0) > 0.0
    if field in {"turnover_amount", "turnover_rate", "float_cap", "latest_price", "change_pct"}:
        return float(value or 0.0) != 0.0
    return value is not None


def _repair_fallback_with_partial(
    fallback_rows: list[dict[str, Any]],
    eastmoney_partial_map: dict[str, dict[str, Any]] | None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    if not eastmoney_partial_map:
        return fallback_rows, {}

    repair_fields = [
        "volume_ratio",
        "market",
        "turnover_amount",
        "turnover_rate",
        "float_cap",
        "latest_price",
        "change_pct",
        "name",
    ]
    counts: dict[str, int] = {k: 0 for k in repair_fields}
    out: list[dict[str, Any]] = []
    for row in fallback_rows:
        item = dict(row)
        code = str(item.get("code") or "").strip()
        partial = eastmoney_partial_map.get(code) if code else None
        field_sources = dict(item.get("_field_sources", {}))
        if not field_sources:
            for k in ["code", "name", "symbol", "latest_price", "change_pct", "turnover_rate", "float_cap", "turnover_amount", "volume_ratio", "price_pattern", "market"]:
                if k in item:
                    field_sources[k] = "fallback"

        if partial:
            partial_market = "SH" if str(partial.get("symbol", "")).startswith("SH") else ("SZ" if str(partial.get("symbol", "")).startswith("SZ") else "")
            partial_aug = dict(partial)
            partial_aug["market"] = partial_market
            for field in repair_fields:
                cur = item.get(field)
                if _is_valid_field_value(field, cur):
                    continue
                pv = partial_aug.get(field)
                if not _is_valid_field_value(field, pv):
                    continue
                item[field] = pv
                field_sources[field] = "eastmoney_partial_repair"
                counts[field] = counts.get(field, 0) + 1

        cp = float(item.get("change_pct", 0.0) or 0.0)
        vr = float(item.get("volume_ratio", 0.0) or 0.0)
        item["price_pattern"] = _price_pattern_v2(cp, vr, item.get("code", ""), item.get("name", ""))
        field_sources["price_pattern"] = field_sources.get("price_pattern", "derived")
        item["_field_sources"] = field_sources
        out.append(item)
    return out, {k: v for k, v in counts.items() if v > 0}


def fetch_market_snapshot_with_fallback() -> tuple[list[dict[str, Any]], str, list[dict[str, Any]], dict[str, Any] | None, dict[str, int]]:
    """Stable multi-source snapshot (2026-12-13 rework).

    Order, designed so no single source failure degrades scoring:
    1. Sina HQNode universe (parallel pages + retries) as the base.
    2. Tencent qt targeted at that universe (parallel batches +
       retries + partial salvage, turnover-priority order).
       - Tencent coverage >=95% of universe and volume-ratio
         coverage >=80%  -> pure Tencent snapshot (NORMAL).
       - Otherwise merge: Sina base + Tencent repair of
         volume_ratio/price_pattern/quote_time. If the top-300 by
         turnover have >=90% volume-ratio coverage, candidate
         scoring is complete -> merged snapshot (NORMAL).
    3. Eastmoney push2/push2delay (currently 502 via local egress;
       kept as an extra repair source if it recovers).
    4. Sina alone (DEGRADED: no volume_ratio).
    5. Tencent generated-universe sweep (last resort, no Sina base).
    6. Empty -> caller emits stale WAIT fallback (no trading signal).
    """
    attempts: list[dict[str, Any]] = []
    eastmoney_partial: dict[str, Any] | None = None
    sina_rows: list[dict[str, Any]] = []

    # 1) Sina base universe
    started = time.monotonic()
    try:
        sina_rows = fetch_today_universe_sina()
        elapsed_ms = (time.monotonic() - started) * 1000.0
        attempt = _build_source_attempt("sina_hqnode", True, "", sina_rows, "degraded", elapsed_ms=elapsed_ms)
        attempts.append(attempt)
        log.info("herd_sina_universe count=%d gate=%s", len(sina_rows), attempt["quality_gate_passed"])
        if not attempt["quality_gate_passed"]:
            sina_rows = []
    except Exception as exc:  # noqa: BLE001
        elapsed_ms = (time.monotonic() - started) * 1000.0
        attempts.append(_build_source_attempt("sina_hqnode", False, _safe_error_text(exc), [], "degraded", elapsed_ms=elapsed_ms))
        log.warning("herd_sina_universe_failed error=%s", _safe_error_text(exc))

    # 2) Tencent targeted at the Sina universe
    if sina_rows:
        started = time.monotonic()
        try:
            tencent_rows = fetch_tencent_snapshot_from_universe(sina_rows)
            elapsed_ms = (time.monotonic() - started) * 1000.0
            attempt = _build_source_attempt("tencent_qt_sina_universe", True, "", tencent_rows, "tencent", elapsed_ms=elapsed_ms)
            attempts.append(attempt)
            coverage = len(tencent_rows) / len(sina_rows) if sina_rows else 0.0
            if attempt["quality_gate_passed"] and coverage >= 0.95:
                log.info("herd_source=tencent_qt_sina_universe count=%d coverage=%.3f", len(tencent_rows), coverage)
                return tencent_rows, "tencent_qt_sina_universe", attempts, eastmoney_partial, {}
            merged, repair_counts, top_vr = _merge_sina_with_tencent_repair(sina_rows, tencent_rows)
            merged_attempt = _build_source_attempt("sina_tencent_merged", True, "", merged, "degraded", elapsed_ms=elapsed_ms)
            merged_attempt["top300_volume_ratio_coverage"] = round(top_vr, 6)
            attempts.append(merged_attempt)
            if merged_attempt["quality_gate_passed"] and top_vr >= 0.90:
                log.info(
                    "herd_source=sina_tencent_merged count=%d vr_repaired=%d top300_vr=%.3f",
                    len(merged), repair_counts.get("volume_ratio", 0), top_vr,
                )
                return merged, "sina_tencent_merged", attempts, eastmoney_partial, repair_counts
            log.warning("herd_merged_gate_failed top300_vr=%.3f coverage=%.3f", top_vr, coverage)
            sina_rows = merged  # keep repairs for later fallbacks
        except Exception as exc:  # noqa: BLE001
            elapsed_ms = (time.monotonic() - started) * 1000.0
            attempts.append(_build_source_attempt("tencent_qt_sina_universe", False, _safe_error_text(exc), [], "tencent", elapsed_ms=elapsed_ms))
            log.warning("herd_tencent_targeted_failed error=%s", _safe_error_text(exc))

    # 3) Eastmoney (extra source / repair)
    with httpx.Client(timeout=EASTMONEY_HTTP_TIMEOUT, headers=EASTMONEY_HEADERS) as client:
        ordered = [
            ("eastmoney_push2delay", EASTMONEY_URL_PUSH2_DELAY, False),
            ("eastmoney_push2_follow_redirects", EASTMONEY_URL_PUSH2, True),
        ]
        for source_name, url, follow_redirects in ordered:
            started = time.monotonic()
            try:
                stocks, partial = _fetch_eastmoney_from_url(client, url, source_name, follow_redirects)
                elapsed_ms = (time.monotonic() - started) * 1000.0
                if partial:
                    eastmoney_partial = partial
                attempt = _build_source_attempt(source_name, True, "", stocks, "eastmoney", elapsed_ms=elapsed_ms)
                attempts.append(attempt)
                if attempt["quality_gate_passed"]:
                    for s in stocks:
                        s["market"] = "SH" if str(s.get("symbol", "")).startswith("SH") else "SZ"
                        s["_field_sources"] = {k: source_name for k in ["code", "name", "symbol", "latest_price", "change_pct", "turnover_rate", "float_cap", "turnover_amount", "volume_ratio", "price_pattern", "market"]}
                    log.info("herd_source=%s count=%d", source_name, len(stocks))
                    return stocks, source_name, attempts, eastmoney_partial, {}
                log.warning("herd_source_gate_failed: source=%s row_count=%s", source_name, attempt.get("row_count"))
            except Exception as exc:  # noqa: BLE001
                elapsed_ms = (time.monotonic() - started) * 1000.0
                err = _safe_error_text(exc)
                attempts.append(_build_source_attempt(source_name, False, err, [], "eastmoney", elapsed_ms=elapsed_ms))
                log.warning("herd_source_exception: source=%s elapsed_ms=%.0f error=%s", source_name, elapsed_ms, err)

    # 4) Sina base alone (possibly with partial Tencent repairs)
    if sina_rows:
        repaired, repair_counts = _repair_fallback_with_partial(
            sina_rows, (eastmoney_partial or {}).get("map") if eastmoney_partial else None
        )
        for s in repaired:
            symbol = str(s.get("symbol") or "")
            if not s.get("market"):
                s["market"] = "SH" if symbol.startswith("SH") else ("SZ" if symbol.startswith("SZ") else "")
            s.setdefault("_field_sources", {k: "fallback" for k in ["code", "name", "symbol", "latest_price", "change_pct", "turnover_rate", "float_cap", "turnover_amount", "volume_ratio", "price_pattern", "market"] if k in s})
        attempt = _build_source_attempt("sina_hqnode", True, "", repaired, "degraded")
        attempts.append(attempt)
        if attempt["quality_gate_passed"]:
            log.warning("herd_source=sina_hqnode degraded_fallback count=%d", len(repaired))
            return repaired, "sina_hqnode", attempts, eastmoney_partial, repair_counts

    # 5) Tencent generated-universe sweep (no Sina base available)
    started = time.monotonic()
    try:
        tencent_rows = fetch_tencent_snapshot_from_universe()
        elapsed_ms = (time.monotonic() - started) * 1000.0
        attempt = _build_source_attempt("tencent_qt_generated_universe", True, "", tencent_rows, "tencent", elapsed_ms=elapsed_ms)
        attempts.append(attempt)
        if attempt["quality_gate_passed"]:
            log.info("herd_source=tencent_qt_generated_universe count=%d", len(tencent_rows))
            return tencent_rows, "tencent_qt_generated_universe", attempts, eastmoney_partial, {}
        log.warning("herd_source_gate_failed: source=tencent_qt_generated_universe row_count=%s", attempt.get("row_count"))
    except Exception as exc:  # noqa: BLE001
        elapsed_ms = (time.monotonic() - started) * 1000.0
        attempts.append(_build_source_attempt("tencent_qt_generated_universe", False, _safe_error_text(exc), [], "tencent", elapsed_ms=elapsed_ms))
        log.warning("herd_tencent_generated_failed error=%s", _safe_error_text(exc))

    return [], "", attempts, eastmoney_partial, {}


def _percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    x = sorted(float(v) for v in values if math.isfinite(float(v)))
    if not x:
        return 0.0
    q = min(100.0, max(0.0, q))
    if len(x) == 1:
        return x[0]
    pos = (len(x) - 1) * (q / 100.0)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return x[lo]
    return x[lo] * (hi - pos) + x[hi] * (pos - lo)


def compute_market_context(all_stocks: list[dict[str, Any]], hs300_codes: set[str]) -> dict[str, Any]:
    turnover_all = [float(s.get("turnover_amount", 0.0) or 0.0) for s in all_stocks]
    total_turnover_yi = sum(max(0.0, x) for x in turnover_all)

    non_hs = [float(s.get("turnover_amount", 0.0) or 0.0) for s in all_stocks if str(s.get("code") or "") not in hs300_codes]
    base = non_hs if non_hs else turnover_all

    p99 = _percentile(base, 99.0)
    p995 = _percentile(base, 99.5)
    p998 = _percentile(base, 99.8)

    layer1_threshold = max(60.0, min(180.0, max(total_turnover_yi * 0.003, p995)))

    return {
        "total_turnover_yi": round(total_turnover_yi, 2),
        "p99_turnover_yi": round(p99, 2),
        "p995_turnover_yi": round(p995, 2),
        "p998_turnover_yi": round(p998, 2),
        "layer1_threshold_yi": round(layer1_threshold, 2),
        "distribution_base": "non_hs300" if non_hs else "all_stock_fallback",
    }


def build_dual_failure_fallback(
    today: str,
    state_out: dict[str, Any],
    source_attempts: list[dict[str, Any]],
    data_quality: dict[str, Any],
) -> dict[str, Any]:
    stale_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    prev = _safe_read_json(SIGNAL_PATH, {})

    if isinstance(prev, dict) and prev:
        fallback = dict(prev)
        fallback["_stale"] = True
        fallback["_stale_reason"] = "dual_source_failed"
        fallback["_stale_at"] = stale_at
        fallback["_source"] = "snapshot_fallback"
        fallback["_source_attempts"] = source_attempts
        fallback["generated_at"] = stale_at
        fallback["date"] = str(fallback.get("date", today) or today)
        fallback["trading_day"] = str(fallback.get("trading_day", today) or today)
        fallback["_state"] = state_out
        fallback["data_quality"] = data_quality
        fallback.setdefault("market_context", {
            "total_turnover_yi": 0.0,
            "p99_turnover_yi": 0.0,
            "p995_turnover_yi": 0.0,
            "p998_turnover_yi": 0.0,
            "layer1_threshold_yi": 60.0,
            "distribution_base": "all_stock_fallback",
        })
        return fallback

    return {
        "schema_version": SCHEMA_VERSION,
        "date": today,
        "trading_day": today,
        "signal_id": str(uuid.uuid4())[:8],
        "generated_at": stale_at,
        "signal": "WAIT",
        "holding": [],
        "prev_holding": [],
        "layer2_candidates": [],
        "uniqueness": {
            "status": "no_candidates",
            "ratio": None,
            "top1": None,
            "top1_name": "",
            "top1_amount": 0.0,
            "top2": None,
            "top2_name": "",
            "top2_amount": 0.0,
            "passed_count": 0,
        },
        "prev_signal": "WAIT",
        "strategy_version": "V3",
        "_stale": True,
        "_stale_reason": "dual_source_failed_no_snapshot",
        "_stale_at": stale_at,
        "_source": "snapshot_fallback",
        "_source_attempts": source_attempts,
        "_state": state_out,
        "market_context": {
            "total_turnover_yi": 0.0,
            "p99_turnover_yi": 0.0,
            "p995_turnover_yi": 0.0,
            "p998_turnover_yi": 0.0,
            "layer1_threshold_yi": 60.0,
            "distribution_base": "all_stock_fallback",
        },
        "data_quality": data_quality,
    }


def _core_memory_age_band(age: int) -> str:
    if age <= 5:
        return "0-5"
    if age <= 10:
        return "6-10"
    return "11-15"


def _age_weighted_value(age: int, early: int, middle: int, late: int) -> int:
    if age <= 5:
        return early
    if age <= 10:
        return middle
    return late


def _normalize_core_memory(raw: Any, current_day_index: int) -> dict[str, dict[str, Any]]:
    if not isinstance(raw, dict):
        return {}
    out: dict[str, dict[str, Any]] = {}
    for code, item in raw.items():
        if not isinstance(item, dict):
            continue
        code_s = str(item.get("code") or code or "").strip()
        if not code_s:
            continue
        try:
            last_seen_day = int(item.get("last_seen_day_index"))
        except (TypeError, ValueError):
            continue
        if current_day_index > 0 and current_day_index - last_seen_day > CORE_MEMORY_WINDOW_DAYS:
            continue
        out[code_s] = dict(item, code=code_s, last_seen_day_index=last_seen_day)
    return out


def _memory_event_priority(role: Any) -> int:
    return {
        "holding": 4,
        "top1": 3,
        "top2": 2,
        "candidate": 1,
    }.get(str(role or ""), 0)


def _remember_core_event(
    memory: dict[str, dict[str, Any]],
    stock: dict[str, Any],
    *,
    role: str,
    today: str,
    day_index: int,
    layer1_threshold: float,
) -> None:
    code = str(stock.get("code") or "").strip()
    if not code:
        return
    existing = memory.get(code)
    if (
        isinstance(existing, dict)
        and int(existing.get("last_seen_day_index", -9999) or -9999) == day_index
        and _memory_event_priority(existing.get("last_seen_role")) > _memory_event_priority(role)
    ):
        return

    latest_price = float(stock.get("latest_price", 0.0) or 0.0)
    turnover_amount = float(stock.get("turnover_amount", 0.0) or 0.0)
    amount_ratio = turnover_amount / layer1_threshold if layer1_threshold > 0 else 0.0
    memory[code] = {
        "code": code,
        "name": str(stock.get("name") or ""),
        "last_seen_date": today,
        "last_seen_day_index": day_index,
        "last_seen_role": role,
        "last_seen_close": round(latest_price, 3),
        "last_score": int(stock.get("score", 0) or 0),
        "last_turnover_amount": round(turnover_amount, 2),
        "last_amount_ratio": round(amount_ratio, 4),
        "last_change_pct": round(float(stock.get("change_pct", 0.0) or 0.0), 2),
    }


def _bootstrap_core_memory_from_signals(current_day_index: int) -> dict[str, dict[str, Any]]:
    memory: dict[str, dict[str, Any]] = {}
    signal_dir = DATA_DIR / "quant_herd" / "signals"
    if not signal_dir.exists():
        return memory

    for path in sorted(signal_dir.glob("*/latest.json"), key=lambda p: p.parent.name):
        raw = _safe_read_json(path, {})
        if not isinstance(raw, dict):
            continue
        state = raw.get("_state") if isinstance(raw.get("_state"), dict) else {}
        try:
            signal_day_index = int(state.get("day_index"))
        except (TypeError, ValueError):
            continue
        if current_day_index > 0 and signal_day_index > current_day_index:
            continue
        if current_day_index > 0 and current_day_index - signal_day_index > CORE_MEMORY_WINDOW_DAYS:
            continue
        today = str(raw.get("date") or raw.get("trading_day") or path.parent.name)
        market_context = raw.get("market_context") if isinstance(raw.get("market_context"), dict) else {}
        layer1_threshold = float(market_context.get("layer1_threshold_yi", 60.0) or 60.0)
        uni = raw.get("uniqueness") if isinstance(raw.get("uniqueness"), dict) else {}
        holding = {str(x).strip() for x in raw.get("holding", []) if str(x).strip()}
        for item in raw.get("layer2_candidates", []) or []:
            if not isinstance(item, dict):
                continue
            code = str(item.get("code") or "").strip()
            if not code:
                continue
            role = "candidate"
            if code in holding:
                role = "holding"
            elif code == str(uni.get("top1") or ""):
                role = "top1"
            elif code == str(uni.get("top2") or ""):
                role = "top2"
            _remember_core_event(
                memory,
                item,
                role=role,
                today=today,
                day_index=signal_day_index,
                layer1_threshold=layer1_threshold,
            )
    return _normalize_core_memory(memory, current_day_index)


def _core_memory_adjustment(
    stock: dict[str, Any],
    memory_item: dict[str, Any] | None,
    *,
    day_index: int,
    layer1_threshold: float,
) -> dict[str, Any]:
    if not isinstance(memory_item, dict):
        return {"adjustment": 0, "reason": "new_no_memory", "memory": None}

    try:
        last_seen_day = int(memory_item.get("last_seen_day_index"))
    except (TypeError, ValueError):
        return {"adjustment": 0, "reason": "invalid_memory", "memory": None}

    age = day_index - last_seen_day
    if age <= 0 or age > CORE_MEMORY_WINDOW_DAYS:
        return {"adjustment": 0, "reason": "memory_out_of_window", "memory": None}

    latest_price = float(stock.get("latest_price", 0.0) or 0.0)
    last_close = float(memory_item.get("last_seen_close", 0.0) or 0.0)
    since_memory_ret = None
    if latest_price > 0 and last_close > 0:
        since_memory_ret = (latest_price / last_close - 1.0) * 100.0

    change_pct = float(stock.get("change_pct", 0.0) or 0.0)
    turnover_amount = float(stock.get("turnover_amount", 0.0) or 0.0)
    amount_ratio = turnover_amount / layer1_threshold if layer1_threshold > 0 else 0.0
    band = _core_memory_age_band(age)

    adjustment = 0
    reason = "memory_neutral"
    if since_memory_ret is None:
        reason = "memory_missing_price"
    elif since_memory_ret <= -3.0 and change_pct <= 0.0:
        adjustment = -10
        reason = "failed_memory"
    elif change_pct <= -2.0 and amount_ratio < 1.0:
        adjustment = -6
        reason = "weak_below_bar"
    elif amount_ratio >= 1.50 and change_pct >= 5.0 and since_memory_ret >= 5.0:
        adjustment = _age_weighted_value(age, 10, 8, 6)
        reason = "strong_main_core"
    elif amount_ratio >= 1.25 and change_pct >= 2.0 and since_memory_ret >= 3.0:
        adjustment = _age_weighted_value(age, 6, 5, 4)
        reason = "main_core_continue"
    elif amount_ratio >= 0.90 and change_pct >= 5.0 and since_memory_ret >= 5.0:
        adjustment = _age_weighted_value(age, 4, 3, 2)
        reason = "second_wave_core"
    elif amount_ratio >= 0.85 and change_pct >= 3.0 and since_memory_ret > 0.0:
        adjustment = 1
        reason = "watch_core"

    return {
        "adjustment": adjustment,
        "reason": reason,
        "memory": {
            "last_seen_date": memory_item.get("last_seen_date", ""),
            "last_seen_day_index": last_seen_day,
            "age_days": age,
            "age_band": band,
            "last_seen_role": memory_item.get("last_seen_role", ""),
            "last_seen_close": round(last_close, 3),
            "since_memory_return_pct": None if since_memory_ret is None else round(since_memory_ret, 2),
            "amount_ratio": round(amount_ratio, 4),
        },
    }


def score_stock(
    stock: dict[str, Any],
    recent_l2_counts: dict[str, int],
    *,
    core_memory: dict[str, dict[str, Any]] | None = None,
    day_index: int = 0,
    layer1_threshold: float = 60.0,
) -> dict[str, Any]:
    code = stock.get("code", "")
    tr = float(stock.get("turnover_rate", 0.0) or 0.0)
    cap = float(stock.get("float_cap", 0.0) or 0.0)
    vr = float(stock.get("volume_ratio", 0.0) or 0.0)
    pattern = stock.get("price_pattern", "震荡")

    tr_score = 30 if tr >= 20 else (24 if tr >= 10 else (18 if tr >= 5 else 8))
    cap_score = 25 if cap <= 500 else (18 if cap <= 1000 else 10)
    vr_score = 30 if vr >= 3 else (24 if vr >= 2 else (18 if vr >= 1.5 else 8))
    pp_score = {
        "涨停": 5,
        "放量大涨": 4,
        "放量上攻": 4,
        "大涨": 3,
        "震荡": 2,
        "缩量震荡": 1,
        "大跌": 1,
        "放量大跌": 1,
        "跌停": 1,
    }.get(pattern, 2)

    memory_adjustment = _core_memory_adjustment(
        stock,
        (core_memory or {}).get(str(code).strip()),
        day_index=day_index,
        layer1_threshold=layer1_threshold,
    )
    adjustment = int(memory_adjustment.get("adjustment", 0) or 0)
    if memory_adjustment.get("reason") == "new_no_memory":
        repeat = int(recent_l2_counts.get(code, 0))
        adjustment = -15 if repeat >= 4 else (-8 if repeat >= 2 else 0)
        if adjustment:
            memory_adjustment["reason"] = "legacy_repeat_penalty"

    base_score = tr_score + cap_score + vr_score + pp_score
    total = base_score + adjustment
    out = dict(stock)
    out["score"] = int(total)
    out["breakdown"] = {
        "turnover_rate": tr_score,
        "float_cap": cap_score,
        "volume_ratio": vr_score,
        "price_pattern": pp_score,
        "base_score": base_score,
        "repeat_penalty": adjustment,
        "repeat_adjustment": adjustment,
        "repeat_reason": memory_adjustment.get("reason", ""),
        "core_memory": memory_adjustment.get("memory"),
    }
    return out


def _serialize_signal_stock(stock: dict[str, Any]) -> dict[str, Any]:
    breakdown = stock.get("breakdown") if isinstance(stock.get("breakdown"), dict) else {}
    memory = breakdown.get("core_memory") if isinstance(breakdown.get("core_memory"), dict) else None
    return {
        "code": stock.get("code", ""),
        "name": stock.get("name", ""),
        "latest_price": round(float(stock.get("latest_price", 0.0) or 0.0), 3),
        "turnover_amount": round(float(stock.get("turnover_amount", 0.0) or 0.0), 2),
        "turnover_rate": round(float(stock.get("turnover_rate", 0.0) or 0.0), 2),
        "float_cap": round(float(stock.get("float_cap", 0.0) or 0.0), 2),
        "volume_ratio": round(float(stock.get("volume_ratio", 0.0) or 0.0), 2),
        "change_pct": round(float(stock.get("change_pct", 0.0) or 0.0), 2),
        "price_pattern": stock.get("price_pattern", ""),
        "market": stock.get("market", ""),
        "score": int(stock.get("score", 0) or 0),
        "repeat_adjustment": int(breakdown.get("repeat_adjustment", 0) or 0),
        "repeat_reason": str(breakdown.get("repeat_reason", "")),
        "amount_ratio": round(float((memory or {}).get("amount_ratio", 0.0) or 0.0), 4),
        "core_memory": memory,
        "breakdown": breakdown,
        "_field_sources": stock.get("_field_sources", {}),
    }


def apply_uniqueness(scored: list[dict[str, Any]]) -> dict[str, Any]:
    if not scored:
        return {
            "status": "no_candidates",
            "ratio": None,
            "top1": None,
            "top1_name": "",
            "top1_amount": 0.0,
            "top2": None,
            "top2_name": "",
            "top2_amount": 0.0,
            "passed_count": 0,
        }

    ranked = sorted(scored, key=lambda x: x.get("turnover_amount", 0.0), reverse=True)
    top1 = ranked[0]
    top2 = ranked[1] if len(ranked) > 1 else None
    a1 = float(top1.get("turnover_amount", 0.0) or 0.0)
    a2 = float(top2.get("turnover_amount", 0.0) or 0.0) if top2 else 0.0

    ratio = None
    if a2 > 0:
        ratio = a1 / a2

    if top2 is None:
        status = "single_candidate"
    elif ratio is None:
        status = "strong"
    elif ratio >= 2.0:
        status = "strong"
    elif ratio >= UNIQUENESS_RATIO:
        status = "normal"
    else:
        status = "chaos"

    return {
        "status": status,
        "ratio": round(ratio, 4) if isinstance(ratio, float) and math.isfinite(ratio) else None,
        "top1": top1.get("code"),
        "top1_name": top1.get("name", ""),
        "top1_amount": round(a1, 2),
        "top2": top2.get("code") if top2 else None,
        "top2_name": top2.get("name", "") if top2 else "",
        "top2_amount": round(a2, 2),
        "passed_count": len(scored),
    }


def _finite_number(value: Any) -> float:
    number = to_float(value)
    if not math.isfinite(number):
        return 0.0
    return number


def _candidate_score(stock: dict[str, Any]) -> int:
    return int(_finite_number(stock.get("score", 0)))


def _candidate_turnover(stock: dict[str, Any]) -> float:
    return _finite_number(stock.get("turnover_amount", 0.0))


def _is_weak_price_pattern(stock: dict[str, Any]) -> bool:
    return str(stock.get("price_pattern", "")).strip() in WEAK_PRICE_PATTERNS


def select_score_led_candidate(scored: list[dict[str, Any]]) -> dict[str, Any] | None:
    if not scored:
        return None

    by_score = sorted(scored, key=lambda x: (_candidate_score(x), _candidate_turnover(x)), reverse=True)
    selected = by_score[0]
    selected_score = _candidate_score(selected)
    selected_turnover = _candidate_turnover(selected)

    near_score = [s for s in by_score if selected_score - _candidate_score(s) <= SCORE_TIE_GAP]
    turnover_leader = max(near_score, key=_candidate_turnover)
    if turnover_leader is not selected:
        leader_turnover = _candidate_turnover(turnover_leader)
        if selected_turnover > 0 and leader_turnover >= selected_turnover * TIE_TURNOVER_RATIO:
            selected = turnover_leader
            selected_score = _candidate_score(selected)
            selected_turnover = _candidate_turnover(selected)

    amount_leader = max(scored, key=_candidate_turnover)
    amount_turnover = _candidate_turnover(amount_leader)
    if (
        amount_leader is not selected
        and selected_turnover > 0
        and amount_turnover >= selected_turnover * EXTREME_TURNOVER_RATIO
        and _candidate_score(amount_leader) >= SCORE_THRESHOLD
        and not _is_weak_price_pattern(amount_leader)
    ):
        selected = amount_leader

    return selected


def determine_signal(
    uni: dict[str, Any],
    scored: list[dict[str, Any]],
    holding: list[str],
    prev_signal: str,
    last_exit: dict[str, int],
    day_index: int,
    cooldown_days: int = 3,
) -> tuple[str, list[str]]:
    selected = select_score_led_candidate(scored)
    selected_code = str(selected.get("code") or "").strip() if selected else ""
    status = uni.get("status", "no_candidates")

    if not selected_code:
        if holding:
            return "EXIT_ALL", []
        return "WAIT", []

    if status == "chaos" and int(uni.get("passed_count", 0) or 0) >= CHAOS_MIN_COUNT:
        if holding:
            if prev_signal == "EXIT_WARNING":
                return "EXIT_ALL", []
            return "EXIT_WARNING", holding
        return "WAIT", []

    if not holding:
        return "ENTRY", [selected_code]

    candidates_by_code = {str(s.get("code") or "").strip(): s for s in scored if str(s.get("code") or "").strip()}
    current = holding[0]
    current_candidate = candidates_by_code.get(current)

    if current_candidate is not None:
        if selected_code == current:
            return "HOLD", holding

        selected_score = _candidate_score(selected)
        current_score = _candidate_score(current_candidate)
        selected_turnover = _candidate_turnover(selected)
        current_turnover = _candidate_turnover(current_candidate)
        can_switch = (
            selected_score >= current_score + SWITCH_SCORE_ADVANTAGE
            and current_turnover > 0
            and selected_turnover >= current_turnover * SWITCH_TURNOVER_RATIO
        )
        if not can_switch:
            return "HOLD", holding

        if day_index - int(last_exit.get(selected_code, -9999)) <= cooldown_days:
            return "HOLD", holding
        return "SWITCH", [selected_code]

    if day_index - int(last_exit.get(selected_code, -9999)) <= cooldown_days:
        return "HOLD", holding
    return "SWITCH", [selected_code]


def _sanitize_token_for_filename(token: str) -> str:
    t = re.sub(r"[^A-Za-z0-9._-]", "_", str(token or "").strip())
    t = re.sub(r"_+", "_", t).strip("._-")
    if t:
        return t
    return hashlib.sha1(str(uuid.uuid4()).encode("utf-8")).hexdigest()[:8]


def _escape_md_cell(s: Any, max_len: int = 120) -> str:
    text = str(s if s is not None else "")
    text = re.sub(r"[\x00-\x1f\x7f]", " ", text)
    text = text.replace("\n", " ").replace("\r", " ")
    text = text.replace("|", "\\|")
    text = " ".join(text.split())
    if len(text) > max_len:
        return text[: max_len - 3] + "..."
    return text


def _build_md_table(headers: list[str], rows: list[list[Any]]) -> str:
    out = []
    out.append("| " + " | ".join(_escape_md_cell(h) for h in headers) + " |")
    out.append("| " + " | ".join(["---"] * len(headers)) + " |")
    for row in rows:
        out.append("| " + " | ".join(_escape_md_cell(v) for v in row) + " |")
    return "\n".join(out)


def _load_memory_cautions(codes: list[str]) -> list[dict[str, Any]]:
    raw = _safe_read_json(MEMORY_PATH, {})
    if not isinstance(raw, dict):
        return []
    wanted = {str(c).strip() for c in codes if str(c).strip()}
    out: list[dict[str, Any]] = []
    for code in wanted:
        item = raw.get(code)
        if not isinstance(item, dict):
            continue
        tags = item.get("tags") if isinstance(item.get("tags"), list) else []
        traps = item.get("trap_history") if isinstance(item.get("trap_history"), list) else []
        note_parts = []
        if tags:
            note_parts.append("tags=" + ",".join(str(x) for x in tags[:6]))
        if traps:
            note_parts.append(f"trap_history_count={len(traps)}")
        if note_parts:
            out.append({"code": code, "name": str(item.get("name") or ""), "note": "; ".join(note_parts)})
    cautions = raw.get("cautions")
    if isinstance(cautions, list):
        for x in cautions:
            if isinstance(x, dict) and str(x.get("code") or "") in wanted:
                out.append({"code": str(x.get("code") or ""), "name": str(x.get("name") or ""), "note": str(x.get("note") or "")})
    return out[:20]


def build_markdown_report(signal_data: dict[str, Any]) -> str:
    def _zh_bool(value: Any) -> str:
        return "是" if bool(value) else "否"

    def _zh_signal(value: Any) -> str:
        raw = str(value or "WAIT")
        return {
            "BUY": "买入",
            "HOLD": "持有",
            "WAIT": "等待",
            "SELL": "卖出",
            "EXIT_WARNING": "退出预警",
            "ENTER_WARNING": "进入预警",
        }.get(raw, raw)

    def _zh_uniqueness(value: Any) -> str:
        raw = str(value or "")
        return {
            "chaos": "分散/混沌",
            "single_candidate": "单候选/无可比对象",
            "unique": "单一龙头突出",
            "normal": "正常",
            "none": "无",
        }.get(raw, raw)

    def _zh_note(value: Any) -> str:
        return str(value or "").replace("tags=", "标签=").replace("trap_history_count=", "陷阱历史次数=")

    def _zh_notify_status(value: Any) -> str:
        status = value if isinstance(value, dict) else {}
        if status.get("skipped"):
            reason = str(status.get("reason") or "skipped")
            if reason == "env_no_notify":
                return "未发送（NO_NOTIFY）"
            if reason == "missing_app_credentials":
                return "未发送（缺少应用凭证）"
            if reason == "missing_receive_id":
                return "未发送（缺少接收对象）"
            if reason == "auto_push_disabled":
                return "未发送（自动推送关闭）"
            return f"未发送（{reason}）"
        if status.get("ok") is True:
            return "成功"
        reason = str(status.get("reason") or "")
        if reason in {"", "not_attempted", "not_sent_yet"}:
            return "待发送"
        return f"失败（{reason}）"

    top20 = list(signal_data.get("layer2_candidates", []))[:20]
    attempts = list(signal_data.get("_source_attempts", []))
    mc = dict(signal_data.get("market_context", {}))
    dq = dict(signal_data.get("data_quality", {}))
    selected_codes = [str(signal_data.get("uniqueness", {}).get("top1") or "")]
    selected_codes.extend(str(x.get("code") or "") for x in top20[:5] if isinstance(x, dict))
    cautions = _load_memory_cautions(selected_codes)

    stale = bool(signal_data.get("_stale"))
    degraded = bool(dq.get("degraded_mode"))
    run_state = "STALE" if stale else ("DEGRADED" if degraded else "NORMAL")
    run_state_cn = {"NORMAL": "正常", "DEGRADED": "降级", "STALE": "过期"}.get(run_state, run_state)
    signal_raw = str(signal_data.get("signal", "WAIT"))

    snapshot_type = str(signal_data.get("snapshot_type") or "final")
    snapshot_label = str(signal_data.get("snapshot_label") or _snapshot_label(snapshot_type))
    source_display = signal_data.get("source") or signal_data.get("_source") or ""

    lines: list[str] = []
    if snapshot_type == "preview":
        lines.append(f"# 抱团信号尾盘快照 - {signal_data.get('date', '')}（不是收盘确认）")
    else:
        lines.append(f"# 抱团信号收盘确认 - {signal_data.get('date', '')}")
    lines.append("")
    lines.append("## 摘要")
    lines.append(f"- 快照类型: {snapshot_label}")
    lines.append(f"- 运行状态: {run_state_cn} ({run_state})")
    lines.append(f"- 信号: {_zh_signal(signal_raw)} ({signal_raw})")
    lines.append(f"- 当前持仓: {', '.join(signal_data.get('holding', []) or []) or '无'}")
    lines.append(f"- 数据源: {source_display}")
    if snapshot_type == "preview":
        lines.append("- 注意: 这是尾盘快照，不是收盘确认；人工决策需结合最后10分钟盘口。")
    lines.append("")

    lines.append("## 数据新鲜度")
    lines.append(f"- 快照标签 snapshot_label: {snapshot_label}")
    lines.append(f"- 程序抓取时间 snapshot_time: {signal_data.get('snapshot_time', '')}")
    lines.append(f"- 数据源 source: {source_display}")
    lines.append(f"- 行情源时间 quote_time: {signal_data.get('quote_time') or 'UNKNOWN'}")
    lines.append(f"- 行情延迟 quote_lag_sec: {signal_data.get('quote_lag_sec') if signal_data.get('quote_lag_sec') is not None else 'UNKNOWN'}")
    lines.append(f"- 新鲜度状态 freshness_status: {signal_data.get('freshness_status', 'UNKNOWN')}")
    lines.append(f"- 新鲜度说明 freshness_note: {signal_data.get('freshness_note', '')}")
    lines.append("")

    lines.append("## 市场环境")
    lines.append(_build_md_table(
        ["总成交额(亿)", "P99", "P99.5", "P99.8", "一层阈值(亿)", "分布基准"],
        [[
            mc.get("total_turnover_yi", 0.0),
            mc.get("p99_turnover_yi", 0.0),
            mc.get("p995_turnover_yi", 0.0),
            mc.get("p998_turnover_yi", 0.0),
            mc.get("layer1_threshold_yi", 60.0),
            mc.get("distribution_base", ""),
        ]],
    ))
    lines.append("")

    lines.append("## 数据源尝试")
    rows = []
    for a in attempts:
        rows.append([
            a.get("source", ""),
            _zh_bool(a.get("ok", False)),
            _zh_bool(a.get("quality_gate_passed", False)),
            a.get("row_count", 0),
            a.get("total_turnover_yi", 0.0),
            (a.get("critical_missing") or {}).get("code_or_name_missing_rate", 1.0),
            a.get("positive_turnover_coverage", 0.0),
            a.get("positive_volume_ratio_coverage", 0.0),
            round(float(a.get("elapsed_ms", 0.0) or 0.0) / 1000.0, 2),
            a.get("error", ""),
        ])
    lines.append(_build_md_table(
        ["数据源", "成功", "质量门", "行数", "成交额(亿)", "代码/名称缺失率", "正成交额覆盖率", "量比覆盖率", "耗时(s)", "错误"],
        rows,
    ))
    lines.append("")

    lines.append("## Top 20 候选股")
    cand_rows = []
    for s in top20:
        breakdown = s.get("breakdown") if isinstance(s.get("breakdown"), dict) else {}
        memory = breakdown.get("core_memory") if isinstance(breakdown.get("core_memory"), dict) else {}
        memory_note = ""
        if memory:
            memory_note = f"{memory.get('last_seen_role', '')}@{memory.get('age_days', '')}d"
        cand_rows.append([
            s.get("code", ""),
            s.get("name", ""),
            s.get("turnover_amount", 0.0),
            s.get("turnover_rate", 0.0),
            s.get("volume_ratio", 0.0),
            s.get("change_pct", 0.0),
            s.get("score", 0),
            breakdown.get("repeat_adjustment", 0),
            memory_note,
            s.get("price_pattern", ""),
        ])
    lines.append(_build_md_table(
        ["代码", "名称", "成交额(亿)", "换手率", "量比", "涨跌幅", "分数", "加减分", "核心记忆", "价格形态"],
        cand_rows,
    ))
    lines.append("")

    core_watchlist = list(signal_data.get("core_watchlist", []))
    lines.append("## 核心记忆观察")
    if core_watchlist:
        watch_rows = []
        for s in core_watchlist[:10]:
            memory = s.get("core_memory") if isinstance(s.get("core_memory"), dict) else {}
            watch_rows.append([
                s.get("code", ""),
                s.get("name", ""),
                s.get("score", 0),
                s.get("repeat_adjustment", 0),
                s.get("amount_ratio", 0.0),
                s.get("change_pct", 0.0),
                f"{memory.get('last_seen_role', '')}@{memory.get('age_days', '')}d",
                s.get("repeat_reason", ""),
            ])
        lines.append(_build_md_table(
            ["代码", "名称", "观察分", "加减分", "成交额/阈值", "涨跌幅", "核心记忆", "原因"],
            watch_rows,
        ))
    else:
        lines.append("- 暂无二线核心观察。")
    lines.append("")

    lines.append("## 选择说明")
    uni = dict(signal_data.get("uniqueness", {}))
    lines.append(f"- 唯一性状态: {_zh_uniqueness(uni.get('status', ''))}")
    lines.append(f"- 第一候选: {uni.get('top1_name', '')}({uni.get('top1', '')}) 成交额={uni.get('top1_amount', 0.0)}亿")
    lines.append(f"- 集中度比例: {uni.get('ratio', 'N/A')}")
    lines.append("")

    lines.append("## 记忆风险提示")
    if cautions:
        lines.append(_build_md_table(
            ["代码", "名称", "提示"],
            [[x.get("code", ""), x.get("name", ""), _zh_note(x.get("note", ""))] for x in cautions],
        ))
    else:
        lines.append("- 暂无记忆风险提示。")
    lines.append("")

    lines.append("## 运维元数据")
    lines.append(f"- 数据结构版本: {signal_data.get('schema_version', SCHEMA_VERSION)}")
    lines.append(f"- 生成时间: {signal_data.get('generated_at', '')}")
    lines.append(f"- 信号ID: {signal_data.get('signal_id', '')}")
    lines.append(f"- JSON归档路径: {signal_data.get('archive_path', '')}")
    lines.append(f"- 报告归档路径: {signal_data.get('report_path', '')}")
    lines.append(f"- latest JSON路径: {signal_data.get('latest_json_path', '')}")
    lines.append(f"- latest 报告路径: {signal_data.get('latest_report_path', '')}")
    lines.append(f"- Telegram发送状态: {_zh_notify_status(signal_data.get('notify_status'))}")

    return "\n".join(lines).strip() + "\n"


def _build_telegram_caption(signal_data: dict[str, Any]) -> str:
    sig = str(signal_data.get("signal", "WAIT"))
    snapshot_type = str(signal_data.get("snapshot_type") or "final").upper()
    snapshot_label = str(signal_data.get("snapshot_label") or _snapshot_label(str(signal_data.get("snapshot_type") or "final")))
    freshness_status = str(signal_data.get("freshness_status") or "UNKNOWN")
    lag = signal_data.get("quote_lag_sec")
    lag_text = f"lag={lag}s {freshness_status}" if lag is not None else f"lag=UNKNOWN {freshness_status}"
    run_flags = []
    if signal_data.get("_stale"):
        run_flags.append("STALE")
    if (signal_data.get("data_quality") or {}).get("degraded_mode"):
        run_flags.append("DEGRADED")
    flag_text = f" [{' '.join(run_flags)}]" if run_flags else ""
    uni = signal_data.get("uniqueness", {}) or {}
    ratio = uni.get("ratio")
    ratio_text = "N/A" if ratio is None else f"{float(ratio):.2f}"
    adjusted = []
    for s in list(signal_data.get("layer2_candidates", []))[:8]:
        if not isinstance(s, dict):
            continue
        adj = int(s.get("repeat_adjustment", 0) or 0)
        memory = s.get("core_memory") if isinstance(s.get("core_memory"), dict) else {}
        if adj or memory:
            sign = "+" if adj > 0 else ""
            adjusted.append(f"{s.get('name', '')}{sign}{adj}")
        if len(adjusted) >= 2:
            break
    watched = []
    for s in list(signal_data.get("core_watchlist", []))[:2]:
        if isinstance(s, dict):
            watched.append(f"{s.get('name', '')}{s.get('score', 0)}")

    extra_lines = []
    if adjusted:
        extra_lines.append("Adj: " + ", ".join(adjusted))
    if watched:
        extra_lines.append("Watch: " + ", ".join(watched))
    extra_text = ("\n" + "\n".join(extra_lines)) if extra_lines else ""
    return (
        f"[Quant Herd {snapshot_type}]{flag_text} {sig} | {signal_data.get('date', '')}\n"
        f"{snapshot_label} | {lag_text}\n"
        f"Top1: {uni.get('top1_name', '')}({uni.get('top1', '')})\n"
        f"Amount: {float(uni.get('top1_amount', 0.0) or 0.0):.1f}亿 | Ratio: {ratio_text}"
        f"{extra_text}"
    )


def send_tg_document(signal_data: dict[str, Any], cfg: dict[str, Any], report_path: Path) -> dict[str, Any]:
    no_notify = str(os.environ.get("NO_NOTIFY", "")).strip() == "1" or str(os.environ.get("HERD_NO_NOTIFY", "")).strip() == "1"
    if no_notify:
        return {"ok": True, "skipped": True, "reason": "env_no_notify", "attempts": 0}

    auto_push = str(cfg.get("HERD_TG_AUTO_PUSH", "true")).strip().lower() in {"1", "true", "yes", "on"}
    if not auto_push:
        return {"ok": True, "skipped": True, "reason": "auto_push_disabled", "attempts": 0}

    token = str(cfg.get("TG_BOT_TOKEN", "")).strip()
    chat_id = str(cfg.get("TG_CHAT_ID", "")).strip()
    if not token or not chat_id:
        return {"ok": True, "skipped": True, "reason": "missing_token_or_chat", "attempts": 0}

    url = f"https://api.telegram.org/bot{token}/sendDocument"
    caption = _build_telegram_caption(signal_data)
    last_status: dict[str, Any] = {"reason": "not_attempted"}
    for attempt in range(1, 4):
        try:
            with report_path.open("rb") as fp:
                with httpx.Client(timeout=20.0) as client:
                    resp = client.post(
                        url,
                        data={"chat_id": chat_id, "caption": caption},
                        files={"document": (report_path.name, fp, "text/markdown")},
                    )
            if resp.status_code != 200:
                last_status = {
                    "reason": "http_status_non_200",
                    "http_status": resp.status_code,
                    "response_excerpt": resp.text[:200],
                }
            else:
                body = resp.json()
                if isinstance(body, dict) and body.get("ok", False):
                    result = body.get("result") if isinstance(body.get("result"), dict) else {}
                    return {
                        "ok": True,
                        "skipped": False,
                        "reason": "sent_document",
                        "attempts": attempt,
                        "message_id": result.get("message_id"),
                    }
                last_status = {"reason": "telegram_api_not_ok", "response_excerpt": str(body)[:200]}
        except Exception as exc:
            last_status = {"reason": type(exc).__name__, "error": _safe_error_text(exc)}
        log.warning("herd_tg_send_document_failed attempt=%d reason=%s", attempt, last_status.get("reason"))
    out = {"ok": False, "skipped": False, "attempts": 3}
    out.update(last_status)
    return out


def _cfg_bool(cfg: dict[str, Any], key: str, default: str = "true") -> bool:
    return str(cfg.get(key, default)).strip().lower() in {"1", "true", "yes", "on"}


def _feishu_error_status(reason: str, resp: httpx.Response | None = None, body: Any | None = None) -> dict[str, Any]:
    status: dict[str, Any] = {"reason": reason}
    if resp is not None:
        status["http_status"] = resp.status_code
    if isinstance(body, dict):
        status["api_code"] = body.get("code")
        status["api_msg"] = str(body.get("msg") or "")[:200]
    elif body is not None:
        status["response_excerpt"] = str(body)[:200]
    return status


def _get_feishu_tenant_access_token(client: httpx.Client, app_id: str, app_secret: str) -> tuple[str | None, dict[str, Any]]:
    try:
        resp = client.post(
            f"{FEISHU_API_BASE}/auth/v3/tenant_access_token/internal",
            json={"app_id": app_id, "app_secret": app_secret},
        )
        body = resp.json()
    except Exception as exc:
        return None, {"reason": type(exc).__name__, "error": _safe_error_text(exc)}
    if resp.status_code != 200:
        return None, _feishu_error_status("tenant_token_http_status_non_200", resp, body)
    if not isinstance(body, dict) or body.get("code") != 0:
        return None, _feishu_error_status("tenant_token_api_not_ok", resp, body)
    token = str(body.get("tenant_access_token") or "").strip()
    if not token:
        return None, _feishu_error_status("tenant_token_missing", resp, body)
    return token, {"reason": "tenant_token_ok"}


def send_feishu_document(signal_data: dict[str, Any], cfg: dict[str, Any], report_path: Path) -> dict[str, Any]:
    no_notify = str(os.environ.get("NO_NOTIFY", "")).strip() == "1" or str(os.environ.get("HERD_NO_NOTIFY", "")).strip() == "1"
    if no_notify:
        return {"ok": True, "skipped": True, "reason": "env_no_notify", "attempts": 0}

    if not _cfg_bool(cfg, "HERD_FEISHU_AUTO_PUSH", "true"):
        return {"ok": True, "skipped": True, "reason": "auto_push_disabled", "attempts": 0}

    app_id = str(cfg.get("FEISHU_APP_ID", "") or cfg.get("LARK_APP_ID", "")).strip()
    app_secret = str(cfg.get("FEISHU_APP_SECRET", "") or cfg.get("LARK_APP_SECRET", "")).strip()
    if not app_id or not app_secret:
        return {"ok": True, "skipped": True, "reason": "missing_app_credentials", "attempts": 0}

    receive_id = str(cfg.get("HERD_FEISHU_RECEIVE_ID", "") or cfg.get("FEISHU_RECEIVE_ID", "")).strip()
    receive_id_type = str(cfg.get("HERD_FEISHU_RECEIVE_ID_TYPE", "") or cfg.get("FEISHU_RECEIVE_ID_TYPE", "chat_id")).strip()
    if not receive_id:
        return {"ok": True, "skipped": True, "reason": "missing_receive_id", "attempts": 0}
    if receive_id_type not in {"open_id", "user_id", "union_id", "email", "chat_id"}:
        return {"ok": True, "skipped": True, "reason": "invalid_receive_id_type", "attempts": 0}

    last_status: dict[str, Any] = {"reason": "not_attempted"}
    for attempt in range(1, FEISHU_MAX_ATTEMPTS + 1):
        try:
            with httpx.Client(timeout=FEISHU_HTTP_TIMEOUT) as client:
                token, token_status = _get_feishu_tenant_access_token(client, app_id, app_secret)
                if not token:
                    last_status = token_status
                    continue

                headers = {"Authorization": f"Bearer {token}"}
                with report_path.open("rb") as fp:
                    upload_resp = client.post(
                        f"{FEISHU_API_BASE}/im/v1/files",
                        headers=headers,
                        data={"file_type": "stream", "file_name": report_path.name},
                        files={"file": (report_path.name, fp, "text/markdown")},
                    )
                upload_body = upload_resp.json()
                if upload_resp.status_code != 200:
                    last_status = _feishu_error_status("file_upload_http_status_non_200", upload_resp, upload_body)
                    continue
                if not isinstance(upload_body, dict) or upload_body.get("code") != 0:
                    last_status = _feishu_error_status("file_upload_api_not_ok", upload_resp, upload_body)
                    continue

                upload_data = upload_body.get("data") if isinstance(upload_body.get("data"), dict) else {}
                file_key = str(upload_data.get("file_key") or "").strip()
                if not file_key:
                    last_status = _feishu_error_status("file_key_missing", upload_resp, upload_body)
                    continue

                send_resp = client.post(
                    f"{FEISHU_API_BASE}/im/v1/messages",
                    params={"receive_id_type": receive_id_type},
                    headers=headers,
                    json={
                        "receive_id": receive_id,
                        "msg_type": "file",
                        "content": json.dumps({"file_key": file_key}, ensure_ascii=False),
                    },
                )
                send_body = send_resp.json()
                if send_resp.status_code != 200:
                    last_status = _feishu_error_status("message_send_http_status_non_200", send_resp, send_body)
                elif isinstance(send_body, dict) and send_body.get("code") == 0:
                    data = send_body.get("data") if isinstance(send_body.get("data"), dict) else {}
                    return {
                        "ok": True,
                        "skipped": False,
                        "reason": "sent_document",
                        "attempts": attempt,
                        "message_id": data.get("message_id"),
                        "receive_id_type": receive_id_type,
                    }
                else:
                    last_status = _feishu_error_status("message_send_api_not_ok", send_resp, send_body)
        except Exception as exc:
            last_status = {"reason": type(exc).__name__, "error": _safe_error_text(exc)}
    return {
        "ok": True,
        "skipped": True,
        "reason": "best_effort_failed",
        "attempts": FEISHU_MAX_ATTEMPTS,
        "last_reason": str(last_status.get("reason") or "unknown")[:120],
    }


def _finalize_signal_outputs(signal_data: dict[str, Any], cfg: dict[str, Any], output_profile: str = "final") -> dict[str, Any]:
    if output_profile not in {"preview", "final"}:
        raise ValueError(f"invalid output_profile={output_profile}")

    now = datetime.now()
    day = now.strftime("%Y-%m-%d")
    hhmmss = now.strftime("%H%M%S")
    safe_id = _sanitize_token_for_filename(str(signal_data.get("signal_id") or ""))

    if output_profile == "preview":
        signal_archive_dir = DATA_DIR / "quant_herd" / "preview_signals" / day
        report_archive_dir = DATA_DIR / "quant_herd" / "preview_reports" / day
    else:
        signal_archive_dir = DATA_DIR / "quant_herd" / "signals" / day
        report_archive_dir = DATA_DIR / "quant_herd" / "reports" / day

    if output_profile == "preview" and (signal_archive_dir.parts[-2] != "preview_signals" or report_archive_dir.parts[-2] != "preview_reports"):
        raise RuntimeError("preview output profile resolved to authoritative final paths")

    signal_archive_path = _next_available_path(signal_archive_dir / f"{hhmmss}_{safe_id}.json")
    report_archive_path = _next_available_path(report_archive_dir / f"{hhmmss}_{safe_id}.md")

    signal_data["archive_path"] = str(signal_archive_path)
    signal_data["latest_json_path"] = str(signal_archive_dir / "latest.json")
    signal_data["latest_report_path"] = str(report_archive_dir / "latest.md")

    signal_data["report_path"] = str(report_archive_path)
    report_md = build_markdown_report(signal_data)
    final_report_path = _exclusive_write_text(report_archive_path, report_md)
    signal_data["report_path"] = str(final_report_path)

    notify_status = send_tg_document(signal_data, cfg, final_report_path)
    signal_data["notify_status"] = notify_status
    try:
        send_feishu_document(signal_data, cfg, final_report_path)
    except Exception:
        pass
    report_md = build_markdown_report(signal_data)
    _atomic_write_text(final_report_path, report_md)

    signal_data["archive_path"] = str(signal_archive_path)
    final_signal_path = _exclusive_write_json(signal_archive_path, signal_data)
    signal_data["archive_path"] = str(final_signal_path)

    _atomic_write_json(Path(signal_data["latest_json_path"]), signal_data)
    _atomic_write_text(Path(signal_data["latest_report_path"]), report_md)

    if output_profile == "final":
        _atomic_write_json(SIGNAL_PATH, signal_data)
        _atomic_write_json(STATE_PATH, signal_data.get("_state", {}))
    return signal_data


def run_daily(snapshot_type: str = "final", force: bool = False) -> dict[str, Any]:
    if snapshot_type not in {"preview", "final"}:
        raise ValueError(f"invalid snapshot_type={snapshot_type}")
    cfg = load_runtime_config()
    today = datetime.now().strftime("%Y-%m-%d")

    with open(LOCK_PATH, "w", encoding="utf-8") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)

        state = load_state_from_snapshot()
        if snapshot_type == "final" and not force and state.get("last_updated") == today and SIGNAL_PATH.exists():
            return _safe_read_json(SIGNAL_PATH, {})

        holding = list(state.get("holding", [])) if isinstance(state.get("holding"), list) else []
        prev_signal = str(state.get("prev_signal", "WAIT"))
        last_exit = dict(state.get("last_exit", {})) if isinstance(state.get("last_exit"), dict) else {}
        recent_l2_history = state.get("recent_l2_history", [])
        if not isinstance(recent_l2_history, list):
            recent_l2_history = []
        day_index_raw = int(state.get("day_index", 0) or 0)
        day_index = day_index_raw + 1
        core_memory = _bootstrap_core_memory_from_signals(day_index_raw)
        core_memory.update(_normalize_core_memory(state.get("core_memory"), day_index_raw))

        all_stocks, source_name, source_attempts, eastmoney_partial, repair_counts = fetch_market_snapshot_with_fallback()
        snapshot_dt = datetime.now()
        freshness_metadata = build_freshness_metadata(source_name or "snapshot_fallback", all_stocks, snapshot_dt)
        source_attempts = _attach_freshness_to_attempts(source_attempts, source_name, freshness_metadata)
        snapshot_fields = {
            "snapshot_type": snapshot_type,
            "snapshot_label": _snapshot_label(snapshot_type),
            **freshness_metadata,
        }

        accepted_attempt = next(
            (a for a in source_attempts if a.get("source") == source_name and a.get("quality_gate_passed")),
            {},
        )
        data_quality = {
            "accepted_source": source_name or "snapshot_fallback",
            "quality_gate_passed": bool(accepted_attempt),
            "row_count": int(accepted_attempt.get("row_count", 0) or 0),
            "total_turnover_yi": float(accepted_attempt.get("total_turnover_yi", 0.0) or 0.0),
            "positive_turnover_coverage": float(accepted_attempt.get("positive_turnover_coverage", 0.0) or 0.0),
            "source_attempts": source_attempts,
            "field_repair_counts": repair_counts,
            "degraded_mode": source_name not in {"tencent_qt_generated_universe", "tencent_qt_sina_universe", "sina_tencent_merged", "eastmoney_push2delay", "eastmoney_push2_follow_redirects"},
            "eastmoney_partial_available": bool(eastmoney_partial and eastmoney_partial.get("map")),
        }

        stale_state = {
            "last_updated": today,
            "holding": holding,
            "prev_signal": prev_signal,
            "last_exit": last_exit,
            "recent_l2_history": recent_l2_history,
            "day_index": day_index_raw,
            "core_memory": core_memory,
        }

        if not all_stocks:
            signal_data = build_dual_failure_fallback(today=today, state_out=stale_state, source_attempts=source_attempts, data_quality=data_quality)
            signal_data["schema_version"] = SCHEMA_VERSION
            signal_data.update(snapshot_fields)
            signal_data["notify_status"] = {"ok": False, "skipped": False, "reason": "not_sent_yet"}
            return _finalize_signal_outputs(signal_data, cfg, output_profile=snapshot_type)

        hs300_codes = load_hs300_codes()
        market_context = compute_market_context(all_stocks, hs300_codes)
        layer1_threshold = float(market_context.get("layer1_threshold_yi", 60.0) or 60.0)
        all_stocks_by_code = {str(s.get("code") or "").strip(): s for s in all_stocks if str(s.get("code") or "").strip()}

        layer1 = [
            s for s in all_stocks
            if float(s.get("turnover_amount", 0.0) or 0.0) >= layer1_threshold and s.get("code") not in hs300_codes
        ]

        recent_l2_counts: dict[str, int] = {}
        for day_codes in recent_l2_history[-10:]:
            if not isinstance(day_codes, list):
                continue
            for code in day_codes:
                code_str = str(code).strip()
                if code_str:
                    recent_l2_counts[code_str] = recent_l2_counts.get(code_str, 0) + 1

        scored = []
        for s in layer1:
            rs = score_stock(
                s,
                recent_l2_counts,
                core_memory=core_memory,
                day_index=day_index,
                layer1_threshold=layer1_threshold,
            )
            if rs["score"] >= SCORE_THRESHOLD:
                scored.append(rs)

        uni = apply_uniqueness(scored)
        scored_codes = {str(s.get("code") or "").strip() for s in scored if str(s.get("code") or "").strip()}
        core_watchlist = []
        for s in all_stocks:
            code = str(s.get("code") or "").strip()
            if not code or code in scored_codes or code in hs300_codes or code not in core_memory:
                continue
            turnover_amount = float(s.get("turnover_amount", 0.0) or 0.0)
            amount_ratio = turnover_amount / layer1_threshold if layer1_threshold > 0 else 0.0
            if amount_ratio < CORE_WATCH_MIN_AMOUNT_RATIO:
                continue
            watched = score_stock(
                s,
                recent_l2_counts,
                core_memory=core_memory,
                day_index=day_index,
                layer1_threshold=layer1_threshold,
            )
            if int(watched.get("score", 0) or 0) >= CORE_WATCH_MIN_SCORE:
                core_watchlist.append(watched)
        core_watchlist = sorted(
            core_watchlist,
            key=lambda x: (int(x.get("score", 0) or 0), float(x.get("turnover_amount", 0.0) or 0.0)),
            reverse=True,
        )

        old_holding = list(holding)
        signal, holding = determine_signal(uni, scored, holding, prev_signal, last_exit, day_index, cooldown_days=3)

        if signal == "SWITCH" and not holding:
            signal = "EXIT_ALL"
            holding = []

        if signal in {"EXIT_ALL", "SWITCH"} and old_holding:
            for code in old_holding:
                if code not in holding:
                    last_exit[code] = day_index

        day_l2_codes = [s.get("code", "") for s in scored if s.get("code")]
        recent_l2_history.append(day_l2_codes)
        if len(recent_l2_history) > 15:
            recent_l2_history = recent_l2_history[-15:]

        top1_code = str(uni.get("top1") or "")
        top2_code = str(uni.get("top2") or "")
        holding_set = {str(x).strip() for x in holding if str(x).strip()}
        for s in scored:
            code = str(s.get("code") or "").strip()
            role = "candidate"
            if code in holding_set:
                role = "holding"
            elif code == top1_code:
                role = "top1"
            elif code == top2_code:
                role = "top2"
            _remember_core_event(
                core_memory,
                s,
                role=role,
                today=today,
                day_index=day_index,
                layer1_threshold=layer1_threshold,
            )
        for code in holding_set:
            if code in scored_codes:
                continue
            stock = all_stocks_by_code.get(code)
            if not stock:
                continue
            held_score = score_stock(
                stock,
                recent_l2_counts,
                core_memory=core_memory,
                day_index=day_index,
                layer1_threshold=layer1_threshold,
            )
            _remember_core_event(
                core_memory,
                held_score,
                role="holding",
                today=today,
                day_index=day_index,
                layer1_threshold=layer1_threshold,
            )
        core_memory = _normalize_core_memory(core_memory, day_index)

        state_out = {
            "last_updated": today,
            "holding": holding,
            "prev_signal": signal,
            "last_exit": last_exit,
            "recent_l2_history": recent_l2_history,
            "core_memory": core_memory,
            "day_index": day_index,
        }

        layer2_for_signal = sorted(scored, key=lambda x: x.get("turnover_amount", 0.0), reverse=True)
        signal_data = {
            "schema_version": SCHEMA_VERSION,
            **snapshot_fields,
            "date": today,
            "trading_day": today,
            "signal_id": str(uuid.uuid4())[:8],
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "signal": signal,
            "holding": holding,
            "prev_holding": old_holding,
            "layer2_candidates": [_serialize_signal_stock(s) for s in layer2_for_signal],
            "core_watchlist": [_serialize_signal_stock(s) for s in core_watchlist[:20]],
            "uniqueness": uni,
            "prev_signal": prev_signal,
            "strategy_version": "V4-core-memory",
            "_source": source_name,
            "_source_attempts": source_attempts,
            "_stale": False,
            "_state": state_out,
            "market_context": market_context,
            "data_quality": data_quality,
            "notify_status": {"ok": False, "skipped": False, "reason": "not_sent_yet"},
        }

        return _finalize_signal_outputs(signal_data, cfg, output_profile=snapshot_type)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Quant Herd daily signal generation.")
    parser.add_argument("--snapshot-type", choices=["preview", "final"], default="final")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Recompute today's final snapshot even when the cached signal already exists.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    args = parse_args()
    try:
        result = run_daily(snapshot_type=args.snapshot_type, force=args.force)
        print("Snapshot: %s | Signal: %s | Holding: %s | L2: %d" % (result.get("snapshot_type", args.snapshot_type), result.get("signal", "WAIT"), result.get("holding", []), len(result.get("layer2_candidates", []))))
        raise SystemExit(0)
    except Exception as exc:
        log.exception("quant_herd_daily failed: %s", exc)
        raise SystemExit(1)
