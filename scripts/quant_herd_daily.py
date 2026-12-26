#!/usr/bin/env python3
from __future__ import annotations

import argparse
import datetime as dt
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
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from functools import lru_cache
from heapq import nlargest
from pathlib import Path
from typing import Any

import httpx

from core.config_loader import load_runtime_config
from core.herd_signal_loader import _normalize_signal
from core.price_limit import DEFAULT_LIMIT_TOLERANCE_PCT, price_pattern
from core.risk_control import _unique_json_object
from core.ths_client import (
    THS_HTTP_TIMEOUT,
    fetch_a_share_prices_snapshot,
    fetch_a_share_ticker_names,
    get_api_key_from_env,
)
from core.trading_calendar import CalendarYearUnsupported, MARKET_TZ, is_cn_trading_day, is_supported_year, prev_cn_trading_days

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
_TENCENT_FIELD_TURNOVER_WAN = 37
_TENCENT_FIELD_FLOAT_CAP_YI = 44
_QUOTE_FIELDS = ("code", "name", "symbol", "latest_price", "change_pct", "turnover_rate",
                 "float_cap", "turnover_amount", "volume_ratio", "price_pattern", "market")
_TENCENT_FIELD_SOURCES = dict.fromkeys(_QUOTE_FIELDS, "tencent_qt") | {"price_pattern": "derived"}
_THS_FIELD_SOURCES = dict.fromkeys(_QUOTE_FIELDS, "ths_fuyao") | {"price_pattern": "derived"}
_COMPACT_TIME_FORMATS = {14: "%Y%m%d%H%M%S", 12: "%Y%m%d%H%M", 8: "%Y%m%d"}
_QUOTE_TIME_FIELDS = ("quote_time_raw", "f124", "quote_time", "ticktime", "time", "trade_time", "update_time", "datetime")
_CLOSE_QUOTE_START = dt.time(14, 55)
_CLOSE_QUOTE_END = dt.time(15, 5)
_MARKET_OPEN = dt.time(9, 15)
_LUNCH_START = dt.time(11, 30)
_LUNCH_END = dt.time(13)
_MARKET_CLOSE = dt.time(15)
# The 15:30 final job has a 30-minute runner budget.
_FINAL_WINDOW_END = dt.time(16)
_MIN_LIMIT_TRIGGER = 5.0 - DEFAULT_LIMIT_TOLERANCE_PCT

log = logging.getLogger("quant_herd_daily")


def _safe_error_text(exc: Exception, limit: int = 200) -> str:
    txt = str(exc).strip() or exc.__class__.__name__
    txt = " ".join(txt.split())
    return txt[:limit]


def to_float(v: Any) -> float:
    if isinstance(v, bool):
        return 0.0
    try:
        number = float(v)
    except (TypeError, ValueError, OverflowError):
        if not isinstance(v, str):
            return 0.0
        try:
            number = float(v.replace(",", "").replace("%", ""))
        except ValueError:
            return 0.0
    return number if math.isfinite(number) else 0.0


def _market_datetime(value: dt.datetime) -> dt.datetime:
    return value.replace(tzinfo=MARKET_TZ) if value.tzinfo is None else value.astimezone(MARKET_TZ)


def _parse_quote_datetime(value: Any, snapshot_dt: dt.datetime) -> tuple[dt.datetime | None, str]:
    raw = str(value).strip()
    if raw in {"", "-", "--", "None", "null", "0"}:
        return None, "missing"

    if raw.isdigit() and len(raw) in _COMPACT_TIME_FORMATS:
        try:
            parsed = dt.datetime.strptime(raw, _COMPACT_TIME_FORMATS[len(raw)])
            if parsed.strftime(_COMPACT_TIME_FORMATS[len(raw)]) == raw:
                return parsed.replace(tzinfo=MARKET_TZ), "parsed_compact"
        except ValueError:
            pass
        return None, "unparseable"

    if isinstance(value, (int, float)) or raw.isdigit():
        try:
            number = float(raw)
            if math.isfinite(number) and number > 0:
                seconds = number / 1000 if number > 10_000_000_000 else number
                return dt.datetime.fromtimestamp(seconds, MARKET_TZ), "epoch"
        except (OSError, OverflowError, ValueError):
            pass
        return None, "unparseable"

    try:
        return _market_datetime(dt.datetime.fromisoformat(raw.replace("/", "-"))), "parsed"
    except ValueError:
        try:
            tick = dt.time.fromisoformat(raw)
            local = _market_datetime(snapshot_dt)
            return _market_datetime(dt.datetime.combine(local.date(), tick, tick.tzinfo or MARKET_TZ)), "parsed"
        except ValueError:
            return None, "unparseable"


def _row_quote_time(
    row: dict[str, Any], parse: Callable[[Any], tuple[dt.datetime | None, str]],
) -> tuple[dt.datetime | None, str | None]:
    for field in _QUOTE_TIME_FIELDS:
        value = row.get(field)
        if isinstance(value, (str, int, float)) and value:
            quote_dt, _ = parse(value)
            if quote_dt is not None:
                return quote_dt, field
    return None, None


def _quote_time_summary(
    rows: list[dict[str, Any]], snapshot_dt: dt.datetime,
) -> tuple[dt.datetime | None, str | None, str, int, int]:
    @lru_cache(maxsize=64)
    def parse(value):
        return _parse_quote_datetime(value, snapshot_dt)

    best_dt = best_field = None
    valid_rows = same_day_rows = 0
    market_day = snapshot_dt.date()
    oldest_anchor = snapshot_dt - dt.timedelta(days=1)
    invalid_note = ""
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        quote_dt, field = _row_quote_time(row, parse)
        if quote_dt is None:
            continue
        if quote_dt > snapshot_dt:
            invalid_note = invalid_note or f"{field}:future_quote_time"
            continue
        valid_rows += 1
        same_day_rows += quote_dt.date() == market_day
        if quote_dt < oldest_anchor:
            invalid_note = invalid_note or f"{field}:lag_over_one_trading_day"
        elif best_dt is None or quote_dt > best_dt:
            best_dt, best_field = quote_dt, field
    if best_dt is not None:
        note = "quote_time_ok"
    else:
        note = f"quote_time_invalid:{invalid_note}" if invalid_note else "quote_time_unavailable"
    return best_dt, best_field, note, same_day_rows, valid_rows


def extract_quote_time(rows: list[dict[str, Any]], snapshot_dt: dt.datetime) -> tuple[dt.datetime | None, str | None, str]:
    quote_dt, field, note, _, _ = _quote_time_summary(rows, _market_datetime(snapshot_dt))
    return quote_dt, field, note


def classify_lag(lag: int | None) -> str:
    if lag is None or lag < 0:
        return "UNKNOWN"
    if lag <= 120:
        return "OK"
    if lag <= 300:
        return "WARN"
    return "STALE"


def _quote_freshness(quote_dt: dt.datetime | None, snapshot_dt: dt.datetime) -> str:
    if quote_dt is None:
        return "UNKNOWN"
    if quote_dt > snapshot_dt or quote_dt.date() != snapshot_dt.date():
        return "STALE"
    if snapshot_dt.time() >= _MARKET_CLOSE and _CLOSE_QUOTE_START <= quote_dt.time() <= _CLOSE_QUOTE_END:
        return "OK"
    return classify_lag(int((snapshot_dt - quote_dt).total_seconds()))


def build_freshness_metadata(source_name: str, rows: list[dict[str, Any]], snapshot_dt: dt.datetime) -> dict[str, Any]:
    snapshot_dt = _market_datetime(snapshot_dt)
    quote_dt, field, note, same_day_rows, valid_rows = _quote_time_summary(rows, snapshot_dt)
    freshness = _quote_freshness(quote_dt, snapshot_dt)
    if same_day_rows * 5 < valid_rows * 4:
        freshness, note = "STALE", "low_same_day_quote_coverage"
    return {
        "snapshot_time": snapshot_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "source": source_name or "snapshot_fallback",
        "quote_time": quote_dt.strftime("%Y-%m-%d %H:%M:%S") if quote_dt else None,
        "quote_lag_sec": int((snapshot_dt - quote_dt).total_seconds()) if quote_dt else None,
        "freshness_status": freshness,
        "freshness_note": note,
        "quote_time_field": field,
        "quote_time_same_day_rows": same_day_rows,
        "quote_time_valid_rows": valid_rows,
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
    _atomic_write_text(path, json.dumps(data, ensure_ascii=False, indent=2))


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
        _sync_parent(path)
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def _sync_parent(path: Path) -> None:
    dir_fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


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
    return _exclusive_write_text(path, json.dumps(data, ensure_ascii=False, indent=2))


def _exclusive_write_text(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    final_path = _next_available_path(path)
    fd = os.open(str(final_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        _sync_parent(final_path)
    except Exception:
        final_path.unlink(missing_ok=True)
        raise
    return final_path


def _snapshot_state(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        state = raw.get("_state")
        if isinstance(state, dict):
            snapshot_day = raw.get("trading_day")
            updated = state.get("last_updated")
            if (
                raw.get("_stale_reason") == "dual_source_failed"
                and not isinstance(state.get("_pre_day_state"), dict)
                and isinstance(snapshot_day, str) and isinstance(updated, str)
                and snapshot_day and snapshot_day < updated
            ):
                return dict(state, last_updated=snapshot_day)
            return state
    state = _safe_read_json(STATE_PATH, {})
    return state if isinstance(state, dict) else {}


def load_state_from_snapshot() -> dict[str, Any]:
    return _snapshot_state(_safe_read_json(SIGNAL_PATH, {}))


@lru_cache(maxsize=8)
def _read_hs300_codes(path: Path, mtime_ns: int, size: int) -> frozenset[str]:
    raw = _safe_read_json(path, [])
    return frozenset(code for x in raw if (code := str(x).strip())) if isinstance(raw, list) else frozenset()


def load_hs300_codes() -> frozenset[str]:
    try:
        stat = HS300_CACHE_PATH.stat()
    except OSError:
        return frozenset()
    return _read_hs300_codes(HS300_CACHE_PATH, stat.st_mtime_ns, stat.st_size)


def _price_pattern(change_pct: float, code: Any = "", name: Any = "") -> str:
    return price_pattern(change_pct, code=code, name=name)


def _price_pattern_v2(change_pct: float, volume_ratio: Any, code: Any = "", name: Any = "") -> str:
    return price_pattern(change_pct, volume_ratio, code, name)


def _safe_market_from_f13(raw_f13: Any) -> str:
    s = "" if raw_f13 is None else str(raw_f13).strip()
    if s in {"0", "1"}:
        return s
    return ""


def _quotes_by_code(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    by_code = {}
    conflicts = set()
    for row in rows:
        code = row.get("code", "")
        previous = by_code.setdefault(code, row)
        if previous is not row and previous != row:
            conflicts.add(code)
    for code in conflicts:
        del by_code[code]
    return by_code


def _build_source_attempt(source: str, ok: bool, error: str, rows: list[dict[str, Any]] | None, gate_type: str, elapsed_ms: float | None = None) -> dict[str, Any]:
    unique = _quotes_by_code(rows or [])
    row_count = len(unique)
    missing_code_or_name = 0
    positive_turnover_count = 0
    positive_volume_ratio_count = 0
    total_turnover_yi = 0.0
    shenzhen_rows = 0
    for key, s in unique.items():
        code = str(key or "").strip()
        name = str(s.get("name") or "").strip()
        if len(code) != 6 or not code.isascii() or not code.isdigit() or not name:
            missing_code_or_name += 1
        ta = to_float(s.get("turnover_amount"))
        if ta > 0:
            positive_turnover_count += 1
        if to_float(s.get("volume_ratio")) > 0:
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
        "quality_gate_passed": bool(ok and gate_pass),
        "gate_profile": gate_type,
    }
    if elapsed_ms is not None:
        attempt["elapsed_ms"] = round(max(0.0, float(elapsed_ms)), 1)
    return attempt


def _fetch_eastmoney_from_url(client: httpx.Client, url: str, source_name: str, follow_redirects: bool) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    fs = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
    out: list[dict[str, Any]] = []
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
            out.append(base)
        page += 1
    partial_map = _quotes_by_code(out)
    return list(partial_map.values()), {"source": source_name, "map": partial_map}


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
    headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"}

    def fetch_page(page: int) -> list[dict[str, Any]]:
        params = {
            "page": str(page), "num": "100", "sort": "symbol", "asc": "1",
            "node": "hs_a", "symbol": "", "_s_r_a": "init",
        }
        with httpx.Client(timeout=30.0, headers=headers) as client:
            body = _get_with_retry(client, SINA_HQNODE_URL, params=params).json()
        return body if isinstance(body, list) else []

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
    for page in sorted(pages):
        for item in pages[page]:
            if not isinstance(item, dict):
                continue
            code = str(item.get("code") or "").strip()
            symbol_raw = str(item.get("symbol") or "").strip().lower()
            name = str(item.get("name") or "").strip()
            if len(code) != 6 or not code.isascii() or not code.isdigit():
                continue
            if symbol_raw.startswith("sh"):
                symbol = f"SH{code}"
            elif symbol_raw.startswith("sz"):
                symbol = f"SZ{code}"
            elif symbol_raw.startswith("bj"):
                symbol = f"BJ{code}"
            else:
                symbol = ("SH" if code.startswith(("6", "9")) else "SZ") + code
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
    unique = _quotes_by_code(out)
    if len(unique) < 2500:
        raise RuntimeError(f"sina universe too small: {len(unique)} rows")
    return list(unique.values())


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
    text = str(line or "").lstrip()
    if not text.startswith("v_"):
        return None
    start = text.find('"')
    end = text.rfind('"')
    if start <= 2 or end <= start or text[start - 1] != "=":
        return None
    fields = text[start + 1:end].split("~", 50)
    if len(fields) < 50:
        return None
    code, name = fields[2].strip(), fields[1].strip()
    if len(code) != 6 or not code.isascii() or not code.isdigit() or not name:
        return None
    market = text[2:4].upper()
    if market not in ("SH", "SZ") or text[4:start - 1].strip() != code:
        return None

    price_text, change_text, amount_text = fields[3], fields[32], fields[_TENCENT_FIELD_TURNOVER_WAN]
    rate_text, cap_text, ratio_text = fields[38], fields[_TENCENT_FIELD_FLOAT_CAP_YI], fields[49]
    try:
        price, change, amount = float(price_text), float(change_text), float(amount_text)
        rate, cap, ratio = float(rate_text), float(cap_text), float(ratio_text)
    except ValueError:
        price, change, amount = to_float(price_text), to_float(change_text), to_float(amount_text)
        rate, cap, ratio = to_float(rate_text), to_float(cap_text), to_float(ratio_text)
    else:
        if not math.isfinite(price + change + amount + rate + cap + ratio):
            price, change, amount, rate, cap, ratio = (
                number if math.isfinite(number) else 0.0
                for number in (price, change, amount, rate, cap, ratio)
            )

    if abs(change) >= _MIN_LIMIT_TRIGGER:
        pattern = price_pattern(change, ratio, code, name)
    elif change >= 1.0 and ratio >= 2.0:
        pattern = "放量上攻"
    elif abs(change) < 1.0 and ratio < 0.8:
        pattern = "缩量震荡"
    else:
        pattern = "震荡"

    return {
        "code": code,
        "name": name,
        "symbol": market + code,
        "market": market,
        "latest_price": price,
        "change_pct": change,
        "turnover_rate": rate if rate > 0 else 0.0,
        "float_cap": cap if cap > 0 else 0.0,
        "turnover_amount": amount / 10000.0 if amount > 0 else 0.0,
        "volume_ratio": ratio if ratio > 0 else 0.0,
        "price_pattern": pattern,
        "quote_time_raw": fields[30],
        "tencent_timestamp": fields[30],
        "_field_sources": _TENCENT_FIELD_SOURCES.copy(),
    }


def _generate_tencent_symbol_universe() -> list[str]:
    symbols: list[str] = []
    for prefix, start, end in TENCENT_SYMBOL_RANGES:
        for n in range(start, end + 1):
            symbols.append(f"{prefix}{n:06d}")
    return symbols


def fetch_tencent_snapshot_from_universe(universe_rows: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    if universe_rows is None:
        symbols = _generate_tencent_symbol_universe()
    else:
        ordered = sorted(
            (row for row in universe_rows if isinstance(row, dict)),
            key=lambda row: to_float(row.get("turnover_amount")),
            reverse=True,
        )
        symbols = list(dict.fromkeys(symbol for row in ordered if (symbol := _tencent_symbol_from_stock(row))))

    batches = [symbols[i:i + TENCENT_BATCH_SIZE] for i in range(0, len(symbols), TENCENT_BATCH_SIZE)]
    headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://stockapp.finance.qq.com/"}

    def fetch_batch(batch: list[str]) -> list[dict[str, Any]]:
        with httpx.Client(timeout=TENCENT_HTTP_TIMEOUT, headers=headers) as client:
            r = _get_with_retry(client, TENCENT_QT_URL + ",".join(batch))
        text = r.content.decode("gbk", errors="replace")
        requested = set(batch)
        rows = []
        for part in text.split(";\n"):
            item = _parse_tencent_quote_line(part)
            if item and item["symbol"].lower() in requested:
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
    unique = _quotes_by_code(out)
    if failed_batches:
        log.warning("tencent_partial: failed_batches=%d/%d rows=%d", failed_batches, len(batches), len(unique))
    if not unique:
        raise RuntimeError("tencent snapshot empty (all batches failed)")
    return list(unique.values())


def _merge_sina_with_tencent_repair(
    sina_rows: list[dict[str, Any]],
    tencent_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, int], float]:
    tmap = _quotes_by_code(tencent_rows)
    counts = {"volume_ratio": 0, "price_pattern": 0, "quote_time_raw": 0}
    out: list[dict[str, Any]] = []
    for row in sina_rows:
        item = dict(row)
        code = str(item.get("code") or "")
        symbol = str(item.get("symbol") or "")
        item["market"] = "SH" if symbol.startswith("SH") else ("SZ" if symbol.startswith("SZ") else "")
        field_sources = dict.fromkeys(_QUOTE_FIELDS, "sina_hqnode")
        t = tmap.get(code)
        if t:
            vr = float(t.get("volume_ratio", 0.0) or 0.0)
            if vr > 0 and to_float(item.get("volume_ratio")) <= 0:
                item["volume_ratio"] = vr
                field_sources["volume_ratio"] = "tencent_repair"
                counts["volume_ratio"] += 1
            if t.get("price_pattern"):
                item["price_pattern"] = t["price_pattern"]
                field_sources["price_pattern"] = "tencent_repair"
                counts["price_pattern"] += 1
            if t.get("quote_time_raw") and not item.get("quote_time_raw"):
                item["quote_time_raw"] = t["quote_time_raw"]
                field_sources["quote_time_raw"] = "tencent_repair"
                counts["quote_time_raw"] += 1
        item["_field_sources"] = field_sources
        out.append(item)
    top = sorted(out, key=lambda r: float(r.get("turnover_amount", 0.0) or 0.0), reverse=True)[:300]
    top_vr = (sum(1 for r in top if float(r.get("volume_ratio", 0.0) or 0.0) > 0) / len(top)) if top else 0.0
    return out, {k: v for k, v in counts.items() if v > 0}, top_vr


def _is_valid_field_value(field: str, value: Any) -> bool:
    if field in {"name", "market"}:
        return isinstance(value, str) and bool(value.strip())
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return False
    return math.isfinite(number) and (field == "change_pct" or number > 0)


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
        field_sources = dict(item.get("_field_sources") or {key: "fallback" for key in _QUOTE_FIELDS if key in item})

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


def fetch_today_universe_ths(api_key: str) -> list[dict[str, Any]]:
    with httpx.Client(timeout=THS_HTTP_TIMEOUT) as client:
        name_map = fetch_a_share_ticker_names(api_key=api_key, client=client)
        raw_items, snapshot_ts = fetch_a_share_prices_snapshot(api_key=api_key, client=client)

    quote_time_raw = (
        snapshot_ts
        if not isinstance(snapshot_ts, bool)
        and isinstance(snapshot_ts, (int, float))
        and math.isfinite(snapshot_ts)
        and snapshot_ts > 0
        else None
    )
    out: list[dict[str, Any]] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        thscode = str(item.get("thscode") or "").strip().upper()
        raw_ticker = str(item.get("ticker") or "").strip()
        code = raw_ticker or (thscode.split(".", 1)[0].strip() if "." in thscode else "")
        if len(code) != 6 or not code.isascii() or not code.isdigit():
            continue
        suffix = thscode.split(".", 1)[1].strip() if "." in thscode else ""
        if suffix in {"SH", "SZ", "BJ"}:
            exchange = suffix
        else:
            exchange = "SH" if code.startswith(("6", "9")) else "SZ"
        symbol = f"{exchange}{code}"
        market = exchange if exchange in {"SH", "SZ"} else ""
        name = name_map.get(code, "")
        change_pct = to_float(item.get("price_change_ratio_pct"))
        out.append(
            {
                "code": code,
                "name": name,
                "symbol": symbol,
                "market": market,
                "latest_price": to_float(item.get("last_price")),
                "change_pct": change_pct,
                "turnover_rate": 0.0,
                "float_cap": 0.0,
                "turnover_amount": max(to_float(item.get("turnover")) / 1e8, 0.0),
                "volume_ratio": 0.0,
                "price_pattern": _price_pattern(change_pct, code, name),
                "quote_time_raw": quote_time_raw,
                "_field_sources": _THS_FIELD_SOURCES.copy(),
            }
        )
    unique = _quotes_by_code(out)
    if len(unique) < 2500:
        raise RuntimeError(f"ths universe too small: {len(unique)} rows")
    return list(unique.values())


def _merge_ths_with_tencent_repair(
    ths_rows: list[dict[str, Any]],
    tencent_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, int], float]:
    tmap = _quotes_by_code(tencent_rows)
    repair_fields = ("turnover_rate", "float_cap", "volume_ratio")
    counts = {field: 0 for field in (*repair_fields, "price_pattern", "quote_time_raw", "name")}
    out: list[dict[str, Any]] = []
    for row in ths_rows:
        item = dict(row)
        code = str(item.get("code") or "")
        field_sources = dict(item.get("_field_sources") or _THS_FIELD_SOURCES)
        t = tmap.get(code)
        if t:
            if not str(item.get("name") or "").strip() and str(t.get("name") or "").strip():
                item["name"] = str(t["name"]).strip()
                field_sources["name"] = "tencent_repair"
                counts["name"] += 1
            for field in repair_fields:
                tv = to_float(t.get(field))
                if tv > 0 and to_float(item.get(field)) <= 0:
                    item[field] = tv
                    field_sources[field] = "tencent_repair"
                    counts[field] += 1
            if t.get("price_pattern"):
                item["price_pattern"] = t["price_pattern"]
                field_sources["price_pattern"] = "tencent_repair"
                counts["price_pattern"] += 1
            if t.get("quote_time_raw") and not item.get("quote_time_raw"):
                item["quote_time_raw"] = t["quote_time_raw"]
                field_sources["quote_time_raw"] = "tencent_repair"
                counts["quote_time_raw"] += 1
        item["_field_sources"] = field_sources
        out.append(item)
    top = sorted(out, key=lambda r: float(r.get("turnover_amount", 0.0) or 0.0), reverse=True)[:300]
    top_vr = (sum(1 for r in top if float(r.get("volume_ratio", 0.0) or 0.0) > 0) / len(top)) if top else 0.0
    return out, {k: v for k, v in counts.items() if v > 0}, top_vr


def fetch_market_snapshot_with_fallback() -> tuple[list[dict[str, Any]], str, list[dict[str, Any]], dict[str, Any] | None, dict[str, int]]:
    attempts: list[dict[str, Any]] = []
    eastmoney_partial: dict[str, Any] | None = None
    ths_fallback_rows: list[dict[str, Any]] = []
    sina_rows: list[dict[str, Any]] = []
    tencent_targeted_failed = False

    ths_api_key = get_api_key_from_env()
    if ths_api_key:
        started = time.monotonic()
        try:
            ths_rows = fetch_today_universe_ths(ths_api_key)
            elapsed_ms = (time.monotonic() - started) * 1000.0
            ths_attempt = _build_source_attempt("ths_fuyao", True, "", ths_rows, "degraded", elapsed_ms=elapsed_ms)
            attempts.append(ths_attempt)
            log.info("herd_ths_universe count=%d gate=%s", len(ths_rows), ths_attempt["quality_gate_passed"])
            if ths_attempt["quality_gate_passed"]:
                ths_fallback_rows = ths_rows
                ths_codes = {row["code"] for row in ths_rows}
                tx_started = time.monotonic()
                try:
                    tencent_rows = [
                        row for code, row in _quotes_by_code(fetch_tencent_snapshot_from_universe(ths_rows)).items()
                        if code in ths_codes
                    ]
                    tx_elapsed_ms = (time.monotonic() - tx_started) * 1000.0
                    tx_attempt = _build_source_attempt(
                        "tencent_qt_ths_universe", True, "", tencent_rows, "tencent", elapsed_ms=tx_elapsed_ms,
                    )
                    attempts.append(tx_attempt)
                    merged, repair_counts, top_vr = _merge_ths_with_tencent_repair(ths_rows, tencent_rows)
                    merged_attempt = _build_source_attempt(
                        "ths_tencent_merged", True, "", merged, "degraded", elapsed_ms=elapsed_ms + tx_elapsed_ms,
                    )
                    merged_attempt["top300_volume_ratio_coverage"] = round(top_vr, 6)
                    attempts.append(merged_attempt)
                    if merged_attempt["quality_gate_passed"] and top_vr >= 0.90:
                        log.info(
                            "herd_source=ths_tencent_merged count=%d vr_repaired=%d top300_vr=%.3f",
                            len(merged), repair_counts.get("volume_ratio", 0), top_vr,
                        )
                        return merged, "ths_tencent_merged", attempts, eastmoney_partial, repair_counts
                    log.warning("herd_ths_merged_gate_failed top300_vr=%.3f", top_vr)
                    ths_fallback_rows = merged
                except Exception as exc:  # noqa: BLE001
                    tx_elapsed_ms = (time.monotonic() - tx_started) * 1000.0
                    err = _safe_error_text(exc).replace(ths_api_key, "[REDACTED]")
                    attempts.append(_build_source_attempt(
                        "tencent_qt_ths_universe", False, err, [], "tencent", elapsed_ms=tx_elapsed_ms,
                    ))
                    tencent_targeted_failed = True
                    log.warning("herd_tencent_ths_targeted_failed error=%s", err)
        except Exception as exc:  # noqa: BLE001
            elapsed_ms = (time.monotonic() - started) * 1000.0
            err = _safe_error_text(exc).replace(ths_api_key, "[REDACTED]")
            attempts.append(_build_source_attempt("ths_fuyao", False, err, [], "degraded", elapsed_ms=elapsed_ms))
            log.warning("herd_ths_universe_failed error=%s", err)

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

    if sina_rows:
        if not tencent_targeted_failed:
            started = time.monotonic()
            try:
                sina_codes = {row["code"] for row in sina_rows}
                tencent_rows = [
                    row for code, row in _quotes_by_code(fetch_tencent_snapshot_from_universe(sina_rows)).items()
                    if code in sina_codes
                ]
                elapsed_ms = (time.monotonic() - started) * 1000.0
                attempt = _build_source_attempt("tencent_qt_sina_universe", True, "", tencent_rows, "tencent", elapsed_ms=elapsed_ms)
                attempts.append(attempt)
                coverage = len(tencent_rows) / len(sina_codes)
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
                sina_rows = merged  # keep repairs for degraded fallback
            except Exception as exc:  # noqa: BLE001
                elapsed_ms = (time.monotonic() - started) * 1000.0
                attempts.append(_build_source_attempt("tencent_qt_sina_universe", False, _safe_error_text(exc), [], "tencent", elapsed_ms=elapsed_ms))
                log.warning("herd_tencent_targeted_failed error=%s", _safe_error_text(exc))

        for s in sina_rows:
            symbol = str(s.get("symbol") or "")
            if not s.get("market"):
                s["market"] = "SH" if symbol.startswith("SH") else ("SZ" if symbol.startswith("SZ") else "")
            if "_field_sources" not in s:
                s["_field_sources"] = {key: "fallback" for key in _QUOTE_FIELDS if key in s}
        log.warning("herd_source=sina_hqnode degraded_fallback count=%d", len(sina_rows))
        return sina_rows, "sina_hqnode", attempts, eastmoney_partial, {}

    if ths_fallback_rows:
        log.warning("herd_source=ths_fuyao degraded_fallback count=%d", len(ths_fallback_rows))
        return ths_fallback_rows, "ths_fuyao", attempts, eastmoney_partial, {}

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
                        s["_field_sources"] = dict.fromkeys(_QUOTE_FIELDS, source_name)
                    log.info("herd_source=%s count=%d", source_name, len(stocks))
                    return stocks, source_name, attempts, eastmoney_partial, {}
                log.warning("herd_source_gate_failed: source=%s row_count=%s", source_name, attempt.get("row_count"))
            except Exception as exc:  # noqa: BLE001
                elapsed_ms = (time.monotonic() - started) * 1000.0
                err = _safe_error_text(exc)
                attempts.append(_build_source_attempt(source_name, False, err, [], "eastmoney", elapsed_ms=elapsed_ms))
                log.warning("herd_source_exception: source=%s elapsed_ms=%.0f error=%s", source_name, elapsed_ms, err)

    if sina_rows:
        repaired, repair_counts = _repair_fallback_with_partial(
            sina_rows, (eastmoney_partial or {}).get("map") if eastmoney_partial else None
        )
        for s in repaired:
            symbol = str(s.get("symbol") or "")
            if not s.get("market"):
                s["market"] = "SH" if symbol.startswith("SH") else ("SZ" if symbol.startswith("SZ") else "")
            if "_field_sources" not in s:
                s["_field_sources"] = {key: "fallback" for key in _QUOTE_FIELDS if key in s}
        attempt = _build_source_attempt("sina_hqnode", True, "", repaired, "degraded")
        attempts.append(attempt)
        if attempt["quality_gate_passed"]:
            log.warning("herd_source=sina_hqnode degraded_fallback count=%d", len(repaired))
            return repaired, "sina_hqnode", attempts, eastmoney_partial, repair_counts

    return [], "", attempts, eastmoney_partial, {}


def _percentile(ordered: list[float], q: float) -> float:
    if not ordered:
        return 0.0
    pos = (len(ordered) - 1) * (q / 100.0)
    lo = int(pos)
    fraction = pos - lo
    if not fraction:
        return ordered[lo]
    return ordered[lo] * (1 - fraction) + ordered[lo + 1] * fraction


def compute_market_context(all_stocks: list[dict[str, Any]], hs300_codes: set[str] | frozenset[str]) -> dict[str, Any]:
    turnover_all = []
    non_hs = []
    for stock in all_stocks:
        amount = to_float(stock.get("turnover_amount"))
        if amount > 0:
            turnover_all.append(amount)
            if stock.get("code") not in hs300_codes:
                non_hs.append(amount)
    total_turnover_yi = sum(turnover_all)
    base = non_hs or turnover_all
    base.sort()
    p99, p995, p998 = (_percentile(base, q) for q in (99.0, 99.5, 99.8))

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
    stale_at = dt.datetime.now(MARKET_TZ).strftime("%Y-%m-%d %H:%M:%S")
    prev = _safe_read_json(SIGNAL_PATH, {})

    market_context = {
        "total_turnover_yi": 0.0,
        "p99_turnover_yi": 0.0,
        "p995_turnover_yi": 0.0,
        "p998_turnover_yi": 0.0,
        "layer1_threshold_yi": 60.0,
        "distribution_base": "all_stock_fallback",
    }
    if isinstance(prev, dict) and prev:
        fallback = dict(prev)
        fallback.setdefault("prev_signal_before_stale", fallback.get("signal", "WAIT"))
        fallback["date"] = str(fallback.get("date", today) or today)
        fallback["trading_day"] = str(fallback.get("trading_day", today) or today)
    else:
        fallback = {
            "date": today,
            "trading_day": today,
            "signal_id": str(uuid.uuid4())[:8],
            "holding": [],
            "prev_holding": [],
            "layer2_candidates": [],
            "uniqueness": apply_uniqueness([]),
            "prev_signal": "WAIT",
            "strategy_version": "V3",
        }
    fallback.setdefault("market_context", market_context)
    fallback.update(
        schema_version=SCHEMA_VERSION,
        generated_at=stale_at,
        signal="WAIT",
        _stale=True,
        _stale_reason="dual_source_failed" if prev and isinstance(prev, dict) else "dual_source_failed_no_snapshot",
        _stale_at=stale_at,
        _source="snapshot_fallback",
        _source_attempts=source_attempts,
        _state=state_out,
        data_quality=data_quality,
    )
    return fallback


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
        except (TypeError, ValueError, OverflowError):
            continue
        if not 0 <= current_day_index - last_seen_day <= CORE_MEMORY_WINDOW_DAYS:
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

    latest_price = to_float(stock.get("latest_price"))
    turnover_amount = to_float(stock.get("turnover_amount"))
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
        "last_change_pct": round(to_float(stock.get("change_pct")), 2),
    }


def _bootstrap_core_memory_from_signals(current_day_index: int) -> dict[str, dict[str, Any]]:
    memory: dict[str, dict[str, Any]] = {}
    signal_dir = DATA_DIR / "quant_herd" / "signals"
    if not signal_dir.exists():
        return memory

    for path in sorted(signal_dir.glob("*/latest.json"), key=lambda p: p.parent.name):
        raw = _safe_read_json(path, {})
        if not isinstance(raw, dict) or raw.get("_stale") or raw.get("stale") or raw.get("snapshot_type") == "preview":
            continue
        state = raw.get("_state") if isinstance(raw.get("_state"), dict) else {}
        try:
            signal_day_index = int(state.get("day_index"))
        except (TypeError, ValueError):
            continue
        if signal_day_index > current_day_index:
            continue
        if current_day_index - signal_day_index > CORE_MEMORY_WINDOW_DAYS:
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

    latest_price = to_float(stock.get("latest_price"))
    last_close = to_float(memory_item.get("last_seen_close"))
    since_memory_ret = None
    if latest_price > 0 and last_close > 0:
        since_memory_ret = (latest_price / last_close - 1.0) * 100.0

    change_pct = to_float(stock.get("change_pct"))
    turnover_amount = to_float(stock.get("turnover_amount"))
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
    tr = to_float(stock.get("turnover_rate"))
    cap = to_float(stock.get("float_cap"))
    vr = to_float(stock.get("volume_ratio"))
    pattern = stock.get("price_pattern", "震荡")

    tr_score = 30 if tr >= 20 else (24 if tr >= 10 else (18 if tr >= 5 else 8))
    cap_score = 0 if cap <= 0 else (25 if cap <= 500 else (18 if cap <= 1000 else 10))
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
        "latest_price": round(to_float(stock.get("latest_price")), 3),
        "turnover_amount": round(to_float(stock.get("turnover_amount")), 2),
        "turnover_rate": round(to_float(stock.get("turnover_rate")), 2),
        "float_cap": round(to_float(stock.get("float_cap")), 2),
        "volume_ratio": round(to_float(stock.get("volume_ratio")), 2),
        "change_pct": round(to_float(stock.get("change_pct")), 2),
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

    ranked = nlargest(2, scored, key=_candidate_turnover)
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


def _candidate_score(stock: dict[str, Any]) -> int:
    return int(to_float(stock.get("score")))


def _candidate_turnover(stock: dict[str, Any]) -> float:
    return to_float(stock.get("turnover_amount"))


def _is_weak_price_pattern(stock: dict[str, Any]) -> bool:
    return str(stock.get("price_pattern", "")).strip() in WEAK_PRICE_PATTERNS


def select_score_led_candidate(scored: list[dict[str, Any]]) -> dict[str, Any] | None:
    if not scored:
        return None

    ranks = [(stock, _candidate_score(stock), _candidate_turnover(stock)) for stock in scored]
    selected, selected_score, selected_turnover = max(ranks, key=lambda row: (row[1], row[2]))

    near_score = (row for row in ranks if selected_score - row[1] <= SCORE_TIE_GAP)
    turnover_leader, _, leader_turnover = max(near_score, key=lambda row: (row[2], row[1]))
    if selected_turnover > 0 and leader_turnover / selected_turnover >= TIE_TURNOVER_RATIO:
        selected, selected_turnover = turnover_leader, leader_turnover

    amount_leader, amount_score, amount_turnover = max(ranks, key=lambda row: row[2])
    if (
        amount_leader is not selected
        and selected_turnover > 0
        and amount_turnover / selected_turnover >= EXTREME_TURNOVER_RATIO
        and amount_score >= SCORE_THRESHOLD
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

    current = holding[0]
    current_candidate = next((stock for stock in reversed(scored) if str(stock.get("code") or "").strip() == current), None)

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
            and selected_turnover / current_turnover >= SWITCH_TURNOVER_RATIO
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


def _display_signal(signal_data: dict[str, Any]) -> str:
    if signal_data.get("snapshot_type") == "preview" and not signal_data.get("_stale"):
        state = signal_data.get("_state")
        if isinstance(state, dict) and state.get("prev_signal"):
            return str(state["prev_signal"])
    return str(signal_data.get("signal", "WAIT"))


def build_markdown_report(signal_data: dict[str, Any]) -> str:
    def _zh_bool(value: Any) -> str:
        return "是" if bool(value) else "否"

    def _zh_signal(value: Any) -> str:
        raw = str(value or "WAIT")
        return {
            "BUY": "买入",
            "ENTRY": "建仓",
            "HOLD": "持有",
            "WAIT": "等待",
            "SELL": "卖出",
            "SWITCH": "换仓",
            "EXIT_ALL": "清仓",
            "EXIT_WARNING": "退出预警",
            "ENTER_WARNING": "进入预警",
        }.get(raw, raw)

    def _zh_uniqueness(value: Any) -> str:
        raw = str(value or "")
        return {
            "chaos": "分散/混沌",
            "single_candidate": "单候选/无可比对象",
            "unique": "单一龙头突出",
            "strong": "强集中",
            "normal": "正常",
            "no_candidates": "无候选",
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
            if reason == "outside_trading_session":
                return "未发送（非交易时段）"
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
    historical = stale and signal_data.get("_stale_reason") in {"previous_trading_day_signal", "closing_signal_reused"}
    degraded = bool(dq.get("degraded_mode"))
    run_state = "STALE" if stale else ("DEGRADED" if degraded else "NORMAL")
    run_state_cn = {"NORMAL": "正常", "DEGRADED": "降级", "STALE": "过期"}.get(run_state, run_state)
    signal_raw = _display_signal(signal_data)

    snapshot_type = str(signal_data.get("snapshot_type") or "final")
    snapshot_label = str(signal_data.get("snapshot_label") or _snapshot_label(snapshot_type))
    source_display = signal_data.get("source") or signal_data.get("_source") or ""

    lines: list[str] = []
    if historical:
        lines.append(f"# 抱团信号归档回看 - {signal_data['trading_day']}")
    elif "expected_trading_day" in signal_data:
        lines.append(f"# 抱团信号不可用 - {signal_data['date']}")
    elif snapshot_type == "preview":
        lines.append(f"# 抱团信号尾盘快照 - {signal_data.get('date', '')}（不是收盘确认）")
    else:
        lines.append(f"# 抱团信号收盘确认 - {signal_data.get('date', '')}")
    lines.append("")
    lines.append("## 摘要")
    lines.append(f"- 快照类型: {snapshot_label}")
    lines.append(f"- 运行状态: {run_state_cn} ({run_state})")
    lines.append(f"- 信号: {_zh_signal(signal_raw)} ({signal_raw})")
    if stale:
        lines.append(f"- STALE 原因: {signal_data.get('_stale_reason', '')}")
        if signal_data.get("trading_day") and signal_data.get("prev_signal_before_stale"):
            prior_signal = signal_data["prev_signal_before_stale"]
            lines.append(f"- 归档信号: {_zh_signal(prior_signal)} ({prior_signal})")
        if signal_data.get("expected_trading_day"):
            lines.append(f"- 待核对交易日: {signal_data['expected_trading_day']}")
    holding_label = "归档持仓" if historical else "当前持仓"
    lines.append(f"- {holding_label}: {', '.join(signal_data.get('holding', []) or []) or '无'}")
    lines.append(f"- 数据源: {source_display}")
    if snapshot_type == "preview" and not stale:
        lines.append("- 注意: 人工决策需结合最后10分钟盘口。")
    lines.append("")

    lines.append("## 数据新鲜度")
    lines.append(f"- 快照标签 snapshot_label: {snapshot_label}")
    lines.append(f"- 程序抓取时间 snapshot_time: {signal_data.get('snapshot_time', '')}")
    lines.append(f"- 数据源 source: {source_display}")
    lines.append(f"- 行情源时间 quote_time: {signal_data.get('quote_time') or 'UNKNOWN'}")
    lines.append(f"- 行情延迟 quote_lag_sec: {signal_data.get('quote_lag_sec') if signal_data.get('quote_lag_sec') is not None else 'UNKNOWN'}")
    lines.append(f"- 新鲜度状态 freshness_status: {signal_data.get('freshness_status', 'UNKNOWN')}")
    lines.append(f"- 新鲜度说明 freshness_note: {signal_data.get('freshness_note', '')}")
    if "quote_time_valid_rows" in signal_data:
        lines.append(f"- 当日/有效报价时间: {signal_data.get('quote_time_same_day_rows', 0)}/{signal_data['quote_time_valid_rows']}")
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
    ratio = uni.get("ratio")
    lines.append(f"- 集中度比例: {ratio if ratio is not None else 'N/A'}")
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
    sig = _display_signal(signal_data)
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


def _finalize_signal_outputs(
    signal_data: dict[str, Any], cfg: dict[str, Any], output_profile: str = "final", *, off_session: bool = False,
) -> dict[str, Any]:
    if output_profile not in {"preview", "final"}:
        raise ValueError(f"invalid output_profile={output_profile}")

    now = dt.datetime.now(MARKET_TZ)
    stamp = signal_data.get("generated_at" if off_session else "snapshot_time")
    day = str(stamp or now.date().isoformat())[:10]
    hhmmss = now.strftime("%H%M%S")
    safe_id = _sanitize_token_for_filename(str(signal_data.get("signal_id") or ""))

    if off_session:
        signal_archive_dir = report_archive_dir = DATA_DIR / "quant_herd" / "off_session" / output_profile / day
    elif output_profile == "preview":
        signal_archive_dir = DATA_DIR / "quant_herd" / "preview_signals" / day
        report_archive_dir = DATA_DIR / "quant_herd" / "preview_reports" / day
    else:
        signal_archive_dir = DATA_DIR / "quant_herd" / "signals" / day
        report_archive_dir = DATA_DIR / "quant_herd" / "reports" / day

    if output_profile == "preview" and not off_session and (
        signal_archive_dir.parts[-2] != "preview_signals" or report_archive_dir.parts[-2] != "preview_reports"
    ):
        raise RuntimeError("preview output profile resolved to authoritative final paths")

    signal_archive_path = _next_available_path(signal_archive_dir / f"{hhmmss}_{safe_id}.json")
    report_archive_path = _next_available_path(report_archive_dir / f"{hhmmss}_{safe_id}.md")

    signal_data["archive_path"] = str(signal_archive_path)
    signal_data["latest_json_path"] = str(signal_archive_dir / "latest.json")
    signal_data["latest_report_path"] = str(report_archive_dir / "latest.md")

    signal_data["report_path"] = str(report_archive_path)
    if off_session:
        signal_data["notify_status"] = {"ok": True, "skipped": True, "reason": "outside_trading_session", "attempts": 0}
    report_md = build_markdown_report(signal_data)
    final_report_path = _exclusive_write_text(report_archive_path, report_md)
    signal_data["report_path"] = str(final_report_path)

    if not off_session:
        signal_data["notify_status"] = send_tg_document(signal_data, cfg, final_report_path)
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
        if not off_session:
            _atomic_write_json(STATE_PATH, signal_data.get("_state", {}))

        if (
            signal_data.get("trading_day")
            and not signal_data.get("_stale")
            and not signal_data.get("stale")
            and signal_data.get("freshness_status") != "STALE"
        ):
            try:
                from core.prediction_ledger import record_quant_herd

                record_quant_herd(signal_data=signal_data, path=SIGNAL_PATH.parent / "prediction_ledger.jsonl")
            except Exception as exc:
                log.warning("Quant Herd prediction ledger write failed: %s", type(exc).__name__)
    return signal_data


def _latest_final_signal(trading_day: dt.date, now: dt.datetime) -> dict[str, Any] | None:
    day = trading_day.isoformat()
    archive = DATA_DIR / "quant_herd" / "signals" / day
    # A failed rerun can replace latest.json while the valid immutable archive remains.
    paths = [archive / "latest.json", SIGNAL_PATH, *sorted(archive.glob("[0-9]*_*.json"), reverse=True)]
    for path in paths:
        try:
            raw = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_object)
            if not isinstance(raw, dict) or raw.get("trading_day", raw.get("date")) != day or raw.get("date", day) != day:
                continue
            if raw.get("snapshot_type", "final") != "final" or raw.get("freshness_status") not in {"OK", "WARN"}:
                continue
            if not isinstance(raw.get("data_quality"), dict) or raw["data_quality"].get("quality_gate_passed") is not True:
                continue
            snapshot_dt = _market_datetime(dt.datetime.fromisoformat(raw["snapshot_time"]))
            quote_dt = _market_datetime(dt.datetime.fromisoformat(raw["quote_time"]))
        except (OSError, KeyError, TypeError, ValueError, RecursionError):
            continue
        if snapshot_dt.date() != trading_day or snapshot_dt.time() < _MARKET_CLOSE or snapshot_dt > now:
            continue
        if quote_dt.time() < _CLOSE_QUOTE_START or _quote_freshness(quote_dt, snapshot_dt) not in {"OK", "WARN"}:
            continue
        signal = _normalize_signal(raw, trading_day, 0, True)
        candidates = signal["layer2_candidates"]
        if signal["_stale"] or signal["signal"] != raw.get("signal") or not isinstance(raw.get("layer2_candidates"), list):
            continue
        if len(candidates) != len(raw["layer2_candidates"]) or any(
            candidate["latest_price"] <= 0 or type(item.get("score")) is not int
            for candidate, item in zip(candidates, raw["layer2_candidates"])
        ):
            continue
        if signal["signal"] in {"ENTRY", "SWITCH"} and not candidates:
            continue
        if any(signal[key] != raw.get(key, []) for key in ("holding", "prev_holding")):
            continue
        if any(not isinstance(raw.get(key, {}), dict) for key in ("market_context", "uniqueness")):
            continue
        if any(
            not isinstance(raw.get(key, []), list) or any(not isinstance(item, dict) for item in raw.get(key, []))
            for key in ("core_watchlist", "_source_attempts")
        ):
            continue
        return raw
    return None


def _finish_off_session(
    now: dt.datetime, trading_day: dt.date | None, historical: dict[str, Any] | None,
    state: dict[str, Any], cfg: dict[str, Any], snapshot_type: str,
) -> dict[str, Any]:
    generated_at = now.strftime("%Y-%m-%d %H:%M:%S")
    if historical:
        day = trading_day.isoformat()
        reason = "previous_trading_day_signal" if trading_day < now.date() else "closing_signal_reused"
        result = dict(historical, date=day, trading_day=day, prev_signal_before_stale=historical["signal"])
    else:
        reason = "missing_latest_trading_day_signal" if trading_day else "unsupported_calendar_year"
        result = {
            "date": now.date().isoformat(),
            "trading_day": None,
            "expected_trading_day": trading_day.isoformat() if trading_day else None,
            "signal_id": str(uuid.uuid4())[:8],
            "holding": [],
            "prev_holding": [],
            "layer2_candidates": [],
            "core_watchlist": [],
            "uniqueness": apply_uniqueness([]),
            "_source": "snapshot_fallback",
            "data_quality": {"quality_gate_passed": False},
        }
    result.update(
        schema_version=SCHEMA_VERSION,
        snapshot_type=snapshot_type,
        snapshot_label="历史收盘信号" if historical else "缺少有效收盘信号",
        signal="WAIT",
        generated_at=generated_at,
        freshness_status="STALE",
        _stale=True,
        _stale_reason=reason,
        _stale_at=generated_at,
        _state=state,
    )
    return _finalize_signal_outputs(result, cfg, output_profile=snapshot_type, off_session=True)


def _day_baseline(state: dict[str, Any], cached: dict[str, Any], today: str) -> dict[str, Any]:
    if state.get("last_updated") != today:
        return state
    day_index = int(state.get("day_index", 0) or 0)
    before = state.get("_pre_day_state")
    required_types = {
        "last_updated": str, "holding": list, "prev_signal": str, "last_exit": dict,
        "recent_l2_history": list, "day_index": int, "core_memory": dict,
    }
    if (
        isinstance(before, dict)
        and all(isinstance(before.get(key), kind) for key, kind in required_types.items())
        and before["last_updated"] < today
        and before["day_index"] == day_index - 1
    ):
        return before

    # Legacy same-day snapshots can recover the prior holding and warning, but may have replaced prior memory events.
    history = state.get("recent_l2_history")
    last_exit = state.get("last_exit")
    return {
        "last_updated": "",
        "holding": cached.get("prev_holding", state.get("holding")),
        "prev_signal": cached.get("prev_signal", "HOLD"),
        "last_exit": {code: index for code, index in last_exit.items() if to_float(index) < day_index}
        if isinstance(last_exit, dict) else {},
        "recent_l2_history": history[:-1] if isinstance(history, list) else [],
        "day_index": max(0, day_index - 1),
        "core_memory": state.get("core_memory"),
    }


def run_daily(snapshot_type: str = "final", force: bool = False) -> dict[str, Any]:
    if snapshot_type not in {"preview", "final"}:
        raise ValueError(f"invalid snapshot_type={snapshot_type}")
    cfg = load_runtime_config()
    with open(LOCK_PATH, "w", encoding="utf-8") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)

        started_at = dt.datetime.now(MARKET_TZ)
        run_day = started_at.date()
        today = run_day.isoformat()
        cached = _safe_read_json(SIGNAL_PATH, {})
        if not isinstance(cached, dict):
            cached = {}
        state = _snapshot_state(cached)
        clock = started_at.time()
        trading_day = is_cn_trading_day(run_day)
        if trading_day and clock >= _FINAL_WINDOW_END and not force:
            historical = _latest_final_signal(run_day, started_at)
            return _finish_off_session(started_at, run_day, historical, state, cfg, snapshot_type)
        if not trading_day or clock < _MARKET_OPEN or _LUNCH_START < clock < _LUNCH_END:
            try:
                previous_day = prev_cn_trading_days(run_day, 1)[0] if is_supported_year(run_day.year) else None
            except CalendarYearUnsupported:
                previous_day = None
            historical = _latest_final_signal(previous_day, started_at) if previous_day else None
            return _finish_off_session(started_at, previous_day, historical, state, cfg, snapshot_type)

        closing_run = clock >= _MARKET_CLOSE
        cached_quality = cached.get("data_quality", {})
        if (
            snapshot_type == "final" and not force and state.get("last_updated") == today
            and cached.get("snapshot_type", "final") == "final"
            and cached.get("trading_day") == today
            and not (cached.get("_stale") or cached.get("stale"))
            and cached.get("freshness_status") != "STALE"
            and isinstance(cached_quality, dict) and cached_quality.get("quality_gate_passed", True)
        ):
            if _safe_read_json(STATE_PATH, None) != state:
                _atomic_write_json(STATE_PATH, state)
            return cached
        all_stocks, source_name, source_attempts, eastmoney_partial, repair_counts = fetch_market_snapshot_with_fallback()
        snapshot_dt = dt.datetime.now(MARKET_TZ)
        today = snapshot_dt.date().isoformat()
        all_stocks_by_code = _quotes_by_code(all_stocks)
        if len(all_stocks_by_code) != len(all_stocks):
            all_stocks = list(all_stocks_by_code.values())
        freshness_metadata = build_freshness_metadata(source_name or "snapshot_fallback", all_stocks, snapshot_dt)
        source_attempts = _attach_freshness_to_attempts(source_attempts, source_name, freshness_metadata)
        snapshot_fields = {
            "snapshot_type": snapshot_type,
            "snapshot_label": _snapshot_label(snapshot_type),
            **freshness_metadata,
        }

        accepted_attempt = next(
            (a for a in reversed(source_attempts) if a.get("source") == source_name and a.get("quality_gate_passed")),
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
            "degraded_mode": source_name not in {"ths_tencent_merged", "tencent_qt_generated_universe", "tencent_qt_sina_universe", "sina_tencent_merged", "eastmoney_push2delay", "eastmoney_push2_follow_redirects"},
            "eastmoney_partial_available": bool(eastmoney_partial and eastmoney_partial.get("map")),
        }

        notify_pending = {"ok": False, "skipped": False, "reason": "not_sent_yet"}

        def finish_fallback(reason: str | None = None) -> dict[str, Any]:
            if closing_run and not force:
                historical = _latest_final_signal(snapshot_dt.date(), snapshot_dt)
                if historical:
                    return _finish_off_session(snapshot_dt, snapshot_dt.date(), historical, state, cfg, snapshot_type)
            stale_state = dict(state, last_updated=str(state.get("last_updated", "")))
            fallback = build_dual_failure_fallback(today, stale_state, source_attempts, data_quality)
            fallback.update(snapshot_fields, notify_status=notify_pending)
            if reason:
                fallback["_stale_reason"] = reason
            if closing_run:
                fallback.update(
                    date=today, trading_day=None, expected_trading_day=today, freshness_status="STALE",
                    holding=[], prev_holding=[], layer2_candidates=[], core_watchlist=[], uniqueness=apply_uniqueness([]),
                    market_context={},
                )
            return _finalize_signal_outputs(fallback, cfg, output_profile=snapshot_type)

        if not all_stocks or not accepted_attempt:
            return finish_fallback()
        if snapshot_fields["freshness_status"] == "STALE":
            return finish_fallback("stale_quote_time")

        baseline = _day_baseline(state, cached, today)
        holding = list(baseline["holding"]) if isinstance(baseline.get("holding"), list) else []
        prev_signal = str(baseline.get("prev_signal", "WAIT"))
        last_exit = baseline.get("last_exit")
        last_exit = dict(last_exit) if isinstance(last_exit, dict) else {}
        recent_l2_history = baseline.get("recent_l2_history")
        if not isinstance(recent_l2_history, list):
            recent_l2_history = []
        day_index_raw = int(baseline.get("day_index", 0) or 0)
        day_index = day_index_raw + 1
        core_memory = _normalize_core_memory(baseline.get("core_memory"), day_index_raw)
        if not core_memory and baseline is not state.get("_pre_day_state"):
            core_memory = _bootstrap_core_memory_from_signals(day_index_raw)
        pre_day_state = {
            "last_updated": str(baseline.get("last_updated", "") or ""),
            "holding": holding,
            "prev_signal": prev_signal,
            "last_exit": last_exit.copy(),
            "recent_l2_history": recent_l2_history,
            "day_index": day_index_raw,
            "core_memory": core_memory.copy(),
        }

        hs300_codes = load_hs300_codes()
        market_context = compute_market_context(all_stocks, hs300_codes)
        layer1_threshold = float(market_context.get("layer1_threshold_yi", 60.0) or 60.0)
        layer1 = [
            s for s in all_stocks
            if to_float(s.get("turnover_amount")) >= layer1_threshold
            and s.get("code") not in hs300_codes and to_float(s.get("latest_price")) > 0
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
        scored_codes = {s["code"] for s in scored}
        core_watchlist = []
        for code in core_memory:
            if code in scored_codes or code in hs300_codes:
                continue
            stock = all_stocks_by_code.get(code)
            if stock is None or to_float(stock.get("latest_price")) <= 0:
                continue
            turnover_amount = to_float(stock.get("turnover_amount"))
            amount_ratio = turnover_amount / layer1_threshold if layer1_threshold > 0 else 0.0
            if amount_ratio < CORE_WATCH_MIN_AMOUNT_RATIO:
                continue
            watched = score_stock(
                stock,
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

        if holding:
            target = all_stocks_by_code.get(holding[0], {})
            quote_dt, _ = _row_quote_time(target, lambda raw: _parse_quote_datetime(raw, snapshot_dt))
            target_freshness = _quote_freshness(quote_dt, snapshot_dt)
            if target_freshness == "STALE" or (target_freshness == "UNKNOWN" and signal in {"ENTRY", "SWITCH"}):
                snapshot_fields.update(freshness_status="STALE", freshness_note=f"selected_quote_time_{target_freshness.lower()}")
                _attach_freshness_to_attempts(source_attempts, source_name, snapshot_fields)
                return finish_fallback("stale_quote_time")

        if signal in {"EXIT_ALL", "SWITCH"} and old_holding:
            for code in old_holding:
                if code not in holding:
                    last_exit[code] = day_index

        day_l2_codes = [s.get("code", "") for s in scored if s.get("code")]
        recent_l2_history = recent_l2_history[-14:] + [day_l2_codes]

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
            if not stock or to_float(stock.get("latest_price")) <= 0:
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
            "_pre_day_state": pre_day_state,
        }

        layer2_for_signal = sorted(scored, key=lambda x: x.get("turnover_amount", 0.0), reverse=True)
        signal_data = {
            "schema_version": SCHEMA_VERSION,
            **snapshot_fields,
            "date": today,
            "trading_day": today,
            "signal_id": str(uuid.uuid4())[:8],
            "generated_at": snapshot_fields["snapshot_time"],
            "signal": "WAIT" if snapshot_type == "preview" else signal,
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
            "notify_status": notify_pending,
        }

        return _finalize_signal_outputs(signal_data, cfg, output_profile=snapshot_type)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot-type", choices=["preview", "final"], default="final")
    parser.add_argument("--force", action="store_true")
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    args = parse_args()
    try:
        result = run_daily(snapshot_type=args.snapshot_type, force=args.force)
        status = "STALE" if result.get("_stale") else result.get("freshness_status", "UNKNOWN")
        print(
            f"Snapshot: {result.get('snapshot_type', args.snapshot_type)} | Status: {status}"
            f" | Signal date: {result.get('trading_day') or 'none'} | Signal: {_display_signal(result)}"
            f" | Holding: {result.get('holding', [])} | L2: {len(result.get('layer2_candidates', []))}"
        )
        if result.get("_stale"):
            print(f"STALE reason: {result.get('_stale_reason')}")
        if result.get("trading_day") and result.get("prev_signal_before_stale"):
            print(f"Archived signal: {result['prev_signal_before_stale']}")
        if "expected_trading_day" in result:
            print(f"Expected trading day: {result['expected_trading_day'] or 'unknown'}")
            raise SystemExit(1)
        raise SystemExit(0)
    except Exception as exc:
        log.exception("quant_herd_daily failed: %s", exc)
        raise SystemExit(1)
