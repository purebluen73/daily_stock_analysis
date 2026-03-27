#!/usr/bin/env python3
"""
Quant Herd Backtest: backtest the "capacity uniqueness" strategy
described in ymj0418's article "量化也是能收割的".

Strategy logic:
  Layer 1: Daily turnover >= 10B RMB, exclude HS300 constituents
  Layer 2: Speculative scoring (turnover_rate, float_cap, volume_ratio, price_pattern)
  Layer 3: Uniqueness check (top1/top2 ratio)
  State machine: ENTRY / HOLD / SWITCH / EXIT_WARNING / EXIT_ALL

Usage:
  python quant_herd_backtest.py
  python quant_herd_backtest.py --resume
  python quant_herd_backtest.py --start 2026-01-01 --end 2026-01-10
  python quant_herd_backtest.py --summary-only
"""

import argparse
import json
import logging
import os
import re
import sys
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
BACKTEST_START = "2025-09-25"
BACKTEST_END = "2026-03-25"

MX_API_URL = "https://ai-saas.eastmoney.com/proxy/b/mcp/tool/selectSecurity"
API_DELAY_SEC = 1.5

SCORE_THRESHOLD = 60
UNIQUENESS_RATIO = 1.3
CHAOS_MIN_COUNT = 3

SCORE_WEIGHTS = {
    "turnover_rate": 45,
    "float_cap": 25,
    "volume_ratio": 15,
    "price_pattern": 15,
}

# Data dirs (relative to project root /opt/daily_stock_analysis/)
DATA_ROOT = Path("data/quant_herd")
CACHE_DIR = DATA_ROOT / "cache"
SIGNALS_DIR = DATA_ROOT / "signals"

# ---------------------------------------------------------------------------
# A-share holidays 2025-09 ~ 2026-03
# ---------------------------------------------------------------------------
CN_HOLIDAYS = {
    # 2025 National Day
    "2025-10-01", "2025-10-02", "2025-10-03", "2025-10-04",
    "2025-10-05", "2025-10-06", "2025-10-07",
    # 2025 Mid-Autumn (if Sep 25 range)
    # 2026 New Year
    "2026-01-01", "2026-01-02",
    # 2026 Spring Festival
    "2026-01-26", "2026-01-27", "2026-01-28", "2026-01-29",
    "2026-01-30", "2026-02-01", "2026-02-02",
    # 2026 Qingming
    "2026-04-05", "2026-04-06", "2026-04-07",
    # 2026 May Day
    "2026-05-01", "2026-05-02", "2026-05-03", "2026-05-04", "2026-05-05",
    # Weekend makeup days that are trading days (remove from holidays if added)
    # 2025-09-28 (Sun) makeup for National Day -> trading day
    # 2025-10-11 (Sat) makeup for National Day -> trading day
    # 2026-01-24 (Sat) makeup for Spring Festival -> trading day
    # 2026-02-08 (Sun) makeup for Spring Festival -> trading day
}

# Makeup trading days (weekends that are actually trading days)
MAKEUP_TRADING_DAYS = {
    "2025-09-28",  # Sun, makeup for National Day
    "2025-10-11",  # Sat, makeup for National Day
    "2026-01-24",  # Sat, makeup for Spring Festival
    "2026-02-08",  # Sun, makeup for Spring Festival
}

log = logging.getLogger("quant_herd")


# ---------------------------------------------------------------------------
# Trading calendar
# ---------------------------------------------------------------------------
def get_trading_days(start: str, end: str) -> list[str]:
    """Return sorted list of trading day strings between start and end (inclusive)."""
    d = datetime.strptime(start, "%Y-%m-%d")
    end_d = datetime.strptime(end, "%Y-%m-%d")
    days: list[str] = []
    while d <= end_d:
        ds = d.strftime("%Y-%m-%d")
        is_weekend = d.weekday() >= 5
        if ds in MAKEUP_TRADING_DAYS:
            days.append(ds)
        elif not is_weekend and ds not in CN_HOLIDAYS:
            days.append(ds)
        d += timedelta(days=1)
    return days


# ---------------------------------------------------------------------------
# MX API helpers
# ---------------------------------------------------------------------------
class ApiKeyPool:
    """Round-robin API key pool with automatic failover on quota exhaustion."""

    def __init__(self):
        self._keys: list[str] = []
        self._exhausted: set[str] = set()
        self._idx = 0

    def load(self):
        # 1. From env (comma-separated)
        env_keys = os.environ.get("EM_API_KEY", "").strip()
        if env_keys:
            for k in env_keys.split(","):
                k = k.strip()
                if k and k not in self._keys:
                    self._keys.append(k)
        # 2. From config.toml
        cfg_path = Path("config.toml")
        if cfg_path.exists():
            for line in cfg_path.read_text().splitlines():
                if "EM_API_KEY" in line and "=" in line:
                    val = line.split("=", 1)[1].strip().strip('"').strip("'")
                    if val and val not in self._keys:
                        self._keys.append(val)
        if not self._keys:
            raise RuntimeError("No EM_API_KEY found in env or config.toml")
        log.info("API key pool: %d keys loaded", len(self._keys))

    def get(self) -> str:
        available = [k for k in self._keys if k not in self._exhausted]
        if not available:
            raise RuntimeError("All API keys exhausted")
        key = available[self._idx % len(available)]
        return key

    def advance(self):
        """Move to next key (round-robin)."""
        self._idx += 1

    def mark_exhausted(self, key: str):
        self._exhausted.add(key)
        remaining = len(self._keys) - len(self._exhausted)
        log.warning("API key ...%s exhausted, %d keys remaining", key[-6:], remaining)

    @property
    def remaining(self) -> int:
        return len(self._keys) - len(self._exhausted)


_key_pool = ApiKeyPool()


def _mx_query(client: httpx.Client, query: str, select_type: str = "A股") -> dict:
    """Send a query to MX API with automatic key rotation on 403."""
    while True:
        api_key = _key_pool.get()
        payload = {
            "query": query,
            "selectType": select_type,
            "toolContext": {
                "callId": str(uuid.uuid4()),
                "userInfo": {"userId": api_key},
            },
        }
        headers = {
            "Content-Type": "application/json",
            "em_api_key": api_key,
        }
        resp = client.post(MX_API_URL, headers=headers, json=payload, timeout=60.0)
        resp.raise_for_status()
        body = resp.json()
        if isinstance(body, dict):
            code = body.get("code")
            if code in (403, "403") or body.get("status") == -1:
                _key_pool.mark_exhausted(api_key)
                if _key_pool.remaining > 0:
                    log.info("Retrying with next key...")
                    continue
                raise RuntimeError(f"All API keys exhausted. Last error: {body.get('message', '')}")
        _key_pool.advance()
        return body


def _parse_mx_response(body: dict) -> list[dict[str, Any]]:
    """Extract rows from MX API response. Try dataList first, fallback to partialResults."""
    data = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data, dict):
        return []

    # Try structured dataList
    result_node = {}
    all_results = data.get("allResults")
    if isinstance(all_results, dict):
        result = all_results.get("result")
        if isinstance(result, dict):
            result_node = result

    data_list = result_node.get("dataList", [])
    columns = result_node.get("columns", [])

    if isinstance(data_list, list) and data_list and isinstance(columns, list) and columns:
        col_map = _build_column_map(columns)
        rows = []
        for row in data_list:
            if isinstance(row, dict):
                mapped = {}
                for k, v in row.items():
                    mapped[col_map.get(str(k).strip(), str(k).strip())] = v
                rows.append(mapped)
        return rows

    # Fallback: parse markdown table from partialResults
    partial = str(data.get("partialResults") or "")
    return _parse_markdown_table(partial)


def _build_column_map(columns: list[dict]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for col in columns:
        if not isinstance(col, dict):
            continue
        field = str(col.get("field") or col.get("name") or col.get("key") or "").strip()
        display = str(col.get("displayName") or col.get("title") or col.get("label") or field).strip()
        date_msg = str(col.get("dateMsg") or "").strip()
        if date_msg:
            display = f"{display} {date_msg}"
        if field:
            mapping[field] = display
    return mapping


def _parse_markdown_table(md: str) -> list[dict[str, str]]:
    if not md or not md.strip():
        return []
    lines = [ln.strip() for ln in md.strip().splitlines() if ln.strip()]
    if not lines:
        return []

    def split_cells(line: str) -> list[str]:
        cells = [c.strip() for c in line.split("|") if c.strip() != ""]
        return cells

    headers = split_cells(lines[0])
    if not headers:
        return []
    start = 1
    if start < len(lines) and re.fullmatch(r"[\s\|\-:]+", lines[start]):
        start += 1
    rows = []
    for line in lines[start:]:
        cells = split_cells(line)
        if not cells:
            continue
        if len(cells) < len(headers):
            cells.extend([""] * (len(headers) - len(cells)))
        elif len(cells) > len(headers):
            cells = cells[:len(headers)]
        rows.append(dict(zip(headers, cells)))
    return rows


def _pick(row: dict, candidates: tuple[str, ...]) -> Any:
    """Pick value from row by fuzzy key matching (exact first, then prefix)."""
    key_map = {str(k).strip().lower(): k for k in row.keys()}
    for c in candidates:
        k = key_map.get(c.strip().lower())
        if k is not None:
            return row[k]
    for c in candidates:
        cl = c.strip().lower()
        for ml, ok in key_map.items():
            if ml.startswith(cl) and ml != cl:
                return row[ok]
    return None


def _to_float(val: Any) -> float:
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip().replace(",", "").replace("%", "").replace("亿", "").replace("万", "")
    try:
        return float(s)
    except (ValueError, TypeError):
        return 0.0


# ---------------------------------------------------------------------------
# HS300 constituents
# ---------------------------------------------------------------------------
def load_hs300_codes(client: httpx.Client, cache_path: Path) -> set[str]:
    if cache_path.exists():
        cached = json.loads(cache_path.read_text())
        if isinstance(cached, list) and cached:
            log.info("Loaded %d HS300 codes from cache", len(cached))
            return set(cached)

    body = _mx_query(client, "沪深300成分股，显示代码和名称", "A股")
    rows = _parse_mx_response(body)
    codes = set()
    for row in rows:
        code = str(_pick(row, ("代码", "股票代码", "证券代码", "code")) or "").strip()
        if code:
            codes.add(code)
    if codes:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(json.dumps(sorted(codes), ensure_ascii=False, indent=2))
        log.info("Fetched and cached %d HS300 codes", len(codes))
    else:
        log.warning("Failed to fetch HS300 codes, got 0 results")
    return codes


# ---------------------------------------------------------------------------
# Daily data fetching (single combined query per day)
# ---------------------------------------------------------------------------
def fetch_day_all(client: httpx.Client, date: str) -> tuple[list[dict], dict[str, dict]]:
    """Combined Q1+Q2: fetch all needed fields in one API call."""
    query = (
        f"{date}成交额超过100亿的A股，"
        f"显示代码、名称、成交额、换手率、量比、涨跌幅、流通市值、收盘价、最高价、炸板次数、连续涨停天数"
    )
    body = _mx_query(client, query, "A股")
    rows = _parse_mx_response(body)

    stocks = []
    patterns: dict[str, dict] = {}
    for row in rows:
        code = str(_pick(row, ("代码", "股票代码", "证券代码", "code")) or "").strip()
        if not code:
            continue
        name = str(_pick(row, ("名称", "股票名称", "简称", "name")) or "").strip()

        turnover_raw = _pick(row, ("成交额", "成交额(元)", "turnover_amount"))
        turnover_amount = _to_float(turnover_raw)
        if turnover_amount > 1e8:
            turnover_amount = turnover_amount / 1e8

        stocks.append({
            "code": code,
            "name": name,
            "turnover_amount": turnover_amount,
            "turnover_rate": _to_float(_pick(row, ("换手率", "换手率(%)", "turnover_rate"))),
            "volume_ratio": _to_float(_pick(row, ("量比", "volume_ratio"))),
            "change_pct": _to_float(_pick(row, ("涨跌幅", "涨跌幅(%)", "涨跌幅%", "change_pct"))),
            "float_cap": _to_float(_pick(row, ("流通市值", "流通市值(元)", "float_cap"))),
            "close": _to_float(_pick(row, ("收盘价", "最新价", "close"))),
            "high": _to_float(_pick(row, ("最高价", "high"))),
        })

        # Extract pattern fields from the same row
        broken = _to_float(_pick(row, ("炸板次数", "炸板", "broken_board")))
        limit_days = _to_float(_pick(row, ("连续涨停天数", "连续涨停", "涨停天数", "limit_up_days")))
        if broken > 0 or limit_days > 0:
            patterns[code] = {"broken_board": broken, "limit_up_days": limit_days}

    return stocks, patterns


# ---------------------------------------------------------------------------
# Scoring
# ---------------------------------------------------------------------------
def score_stock(stock: dict, pattern: dict | None, prev_day_cache: list[dict] | None) -> dict:
    """Score a stock on 4 dimensions. Returns score dict with breakdown."""
    breakdown: dict[str, int] = {}

    # 1. Turnover rate (weight 45)
    tr = stock.get("turnover_rate", 0)
    if tr >= 20:
        breakdown["turnover_rate"] = 45
    elif tr >= 8:
        breakdown["turnover_rate"] = 22
    else:
        breakdown["turnover_rate"] = 0

    # 2. Float cap (weight 25) - unit: 亿
    fc = stock.get("float_cap", 0)
    # Normalize: if > 1e8, it's in yuan
    if fc > 1e6:
        fc = fc / 1e8
    elif fc > 1e4:
        fc = fc / 1e4  # 万 -> 亿

    if fc > 0 and fc < 500:
        breakdown["float_cap"] = 25
    elif fc <= 1500:
        breakdown["float_cap"] = 12
    else:
        breakdown["float_cap"] = 0

    # 3. Volume ratio (weight 15)
    vr = stock.get("volume_ratio", 0)
    if vr >= 2.5:
        breakdown["volume_ratio"] = 15
    elif vr >= 1.5:
        breakdown["volume_ratio"] = 7
    else:
        breakdown["volume_ratio"] = 0

    # 4. Price pattern (weight 15)
    pat = pattern or {}
    has_limit_up = pat.get("limit_up_days", 0) > 0
    has_broken = pat.get("broken_board", 0) > 0
    change_pct = stock.get("change_pct", 0)

    # Check reverse-wrap (反包): prev day down, today up with high > prev high
    is_reverse_wrap = False
    if prev_day_cache:
        code = stock.get("code", "")
        for prev in prev_day_cache:
            if prev.get("code") == code:
                prev_chg = prev.get("change_pct", 0)
                prev_high = prev.get("high", 0)
                today_close = stock.get("close", 0)
                if prev_chg < 0 and change_pct > 3 and today_close > prev_high and prev_high > 0:
                    is_reverse_wrap = True
                break

    price_pattern_label = ""
    if has_limit_up:
        breakdown["price_pattern"] = 15
        price_pattern_label = "涨停"
    elif has_broken:
        breakdown["price_pattern"] = 15
        price_pattern_label = "炸板"
    elif is_reverse_wrap:
        breakdown["price_pattern"] = 15
        price_pattern_label = "反包"
    elif change_pct >= 5:
        breakdown["price_pattern"] = 7
        price_pattern_label = f"涨幅{change_pct:.1f}%"
    else:
        breakdown["price_pattern"] = 0
        price_pattern_label = f"涨幅{change_pct:.1f}%"

    total = sum(breakdown.values())

    return {
        **stock,
        "price_pattern": price_pattern_label,
        "score": total,
        "breakdown": breakdown,
        "float_cap_normalized": round(fc, 2),
    }


# ---------------------------------------------------------------------------
# Uniqueness judgment (Layer 3)
# ---------------------------------------------------------------------------
def apply_uniqueness(candidates: list[dict]) -> dict:
    """Determine uniqueness from sorted candidates (by turnover_amount desc)."""
    if not candidates:
        return {"status": "no_candidates", "ratio": 0, "top1": None, "top2": None}

    sorted_c = sorted(candidates, key=lambda x: x.get("turnover_amount", 0), reverse=True)
    top1 = sorted_c[0]

    if len(sorted_c) == 1:
        return {
            "status": "strong",
            "ratio": float("inf"),
            "top1": top1["code"],
            "top1_name": top1.get("name", ""),
            "top1_amount": top1.get("turnover_amount", 0),
            "top2": None,
            "top2_name": "",
            "top2_amount": 0,
        }

    top2 = sorted_c[1]
    t1 = top1.get("turnover_amount", 0)
    t2 = top2.get("turnover_amount", 0)
    ratio = t1 / t2 if t2 > 0 else float("inf")

    passed_count = len(sorted_c)

    if passed_count >= CHAOS_MIN_COUNT and ratio <= UNIQUENESS_RATIO:
        status = "chaos"
    elif ratio > UNIQUENESS_RATIO:
        status = "strong"
    else:
        status = "competitor"

    return {
        "status": status,
        "ratio": round(ratio, 3),
        "top1": top1["code"],
        "top1_name": top1.get("name", ""),
        "top1_amount": round(t1, 2),
        "top2": top2["code"],
        "top2_name": top2.get("name", ""),
        "top2_amount": round(t2, 2),
        "passed_count": passed_count,
    }


# ---------------------------------------------------------------------------
# State machine
# ---------------------------------------------------------------------------
def determine_signal(
    uniqueness: dict,
    holding: list[str],
    prev_signal: str,
) -> tuple[str, list[str]]:
    """
    State machine transitions.
    Returns (signal_name, new_holding_list).
    """
    status = uniqueness.get("status", "no_candidates")
    top1 = uniqueness.get("top1")

    if not holding:
        # EMPTY state
        if status == "strong" and top1:
            return "ENTRY", [top1]
        return "WAIT", []

    # HOLDING state
    if status == "no_candidates":
        return "EXIT_ALL", []

    if status == "chaos":
        return "EXIT_ALL", []

    if status == "strong":
        if top1 in holding:
            return "HOLD", holding
        else:
            return "SWITCH", [top1] if top1 else []

    if status == "competitor":
        if prev_signal == "EXIT_WARNING":
            return "EXIT_ALL", []
        return "EXIT_WARNING", holding

    return "EXIT_ALL", []


# ---------------------------------------------------------------------------
# Main backtest loop
# ---------------------------------------------------------------------------
def run_backtest(start: str, end: str, resume: bool = False) -> None:
    _key_pool.load()
    trading_days = get_trading_days(start, end)
    log.info("Trading days: %d (%s ~ %s)", len(trading_days), trading_days[0], trading_days[-1])

    # Ensure dirs
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    SIGNALS_DIR.mkdir(parents=True, exist_ok=True)

    # Resume support
    progress_path = DATA_ROOT / "progress.json"
    completed_dates: set[str] = set()
    holding: list[str] = []
    prev_signal = "WAIT"

    if resume and progress_path.exists():
        prog = json.loads(progress_path.read_text())
        completed_dates = set(prog.get("completed_dates", []))
        holding = prog.get("holding", [])
        prev_signal = prog.get("prev_signal", "WAIT")
        log.info("Resuming: %d days completed, holding=%s, prev_signal=%s",
                 len(completed_dates), holding, prev_signal)

    with httpx.Client() as client:
        # Load HS300
        hs300 = load_hs300_codes(client, DATA_ROOT / "hs300_cache.json")
        time.sleep(API_DELAY_SEC)

        prev_day_cache: list[dict] | None = None

        # If resuming, try to load prev day cache
        if completed_dates:
            last_completed = sorted(completed_dates)[-1]
            cache_file = CACHE_DIR / f"{last_completed}.json"
            if cache_file.exists():
                prev_day_cache = json.loads(cache_file.read_text())

        for i, date in enumerate(trading_days):
            if date in completed_dates:
                # Load cache for prev_day reference
                cache_file = CACHE_DIR / f"{date}.json"
                if cache_file.exists():
                    prev_day_cache = json.loads(cache_file.read_text())
                continue

            log.info("[%d/%d] Processing %s ...", i + 1, len(trading_days), date)

            # Single combined query per day
            stocks, patterns = fetch_day_all(client, date)
            time.sleep(API_DELAY_SEC)

            # Cache raw stocks for next-day reverse-wrap detection
            cache_file = CACHE_DIR / f"{date}.json"
            cache_file.write_text(json.dumps(stocks, ensure_ascii=False, indent=2))

            # Layer 1: hard threshold + HS300 filter
            layer1 = [s for s in stocks if s["code"] not in hs300]
            layer1_count = len(layer1)

            # Layer 2: scoring
            scored = []
            for s in layer1:
                pat = patterns.get(s["code"])
                result = score_stock(s, pat, prev_day_cache)
                if result["score"] >= SCORE_THRESHOLD:
                    scored.append(result)

            # Layer 3: uniqueness
            uniqueness = apply_uniqueness(scored)

            # State machine
            signal, holding = determine_signal(uniqueness, holding, prev_signal)
            prev_signal = signal

            # Build signal output
            signal_data = {
                "date": date,
                "layer1_count": layer1_count,
                "layer2_candidates": [
                    {
                        "code": s["code"],
                        "name": s.get("name", ""),
                        "turnover_amount": round(s.get("turnover_amount", 0), 2),
                        "turnover_rate": round(s.get("turnover_rate", 0), 2),
                        "float_cap": round(s.get("float_cap_normalized", 0), 2),
                        "volume_ratio": round(s.get("volume_ratio", 0), 2),
                        "price_pattern": s.get("price_pattern", ""),
                        "change_pct": round(s.get("change_pct", 0), 2),
                        "score": s["score"],
                        "breakdown": s["breakdown"],
                    }
                    for s in sorted(scored, key=lambda x: x["turnover_amount"], reverse=True)
                ],
                "uniqueness": uniqueness,
                "signal": signal,
                "holding": holding,
            }

            signal_file = SIGNALS_DIR / f"{date}.json"
            signal_file.write_text(json.dumps(signal_data, ensure_ascii=False, indent=2))

            # Update progress
            completed_dates.add(date)
            progress_path.write_text(json.dumps({
                "completed_dates": sorted(completed_dates),
                "holding": holding,
                "prev_signal": prev_signal,
                "last_update": datetime.now().isoformat(),
            }, ensure_ascii=False, indent=2))

            prev_day_cache = stocks

            log.info("  -> L1=%d, L2=%d, uniqueness=%s, signal=%s, holding=%s",
                     layer1_count, len(scored), uniqueness.get("status"), signal, holding)

    log.info("Backtest complete. Generating summary...")
    summary = generate_summary(SIGNALS_DIR)
    summary_path = DATA_ROOT / "summary.json"
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    log.info("Summary saved to %s", summary_path)
    _print_summary(summary)


# ---------------------------------------------------------------------------
# Summary generation
# ---------------------------------------------------------------------------
def generate_summary(signals_dir: Path) -> dict:
    files = sorted(signals_dir.glob("*.json"))
    if not files:
        return {"error": "No signal files found"}

    total_days = len(files)
    signal_counts: dict[str, int] = {}
    trades: list[dict] = []
    current_trade: dict | None = None

    for f in files:
        sig = json.loads(f.read_text())
        signal = sig.get("signal", "WAIT")
        signal_counts[signal] = signal_counts.get(signal, 0) + 1
        date = sig.get("date", "")
        holding = sig.get("holding", [])

        if signal == "ENTRY":
            current_trade = {
                "entry_date": date,
                "stock": holding[0] if holding else "",
                "stock_name": sig.get("uniqueness", {}).get("top1_name", ""),
            }
        elif signal == "SWITCH":
            if current_trade:
                current_trade["exit_date"] = date
                current_trade["exit_reason"] = "SWITCH"
                current_trade["holding_days"] = _count_days(current_trade["entry_date"], date, files)
                trades.append(current_trade)
            current_trade = {
                "entry_date": date,
                "stock": holding[0] if holding else "",
                "stock_name": sig.get("uniqueness", {}).get("top1_name", ""),
            }
        elif signal in ("EXIT_ALL",):
            if current_trade:
                current_trade["exit_date"] = date
                current_trade["exit_reason"] = signal
                current_trade["holding_days"] = _count_days(current_trade["entry_date"], date, files)
                trades.append(current_trade)
                current_trade = None
        elif signal == "EXIT_WARNING":
            pass  # Continue holding, just a warning

    # Close any open trade
    if current_trade and files:
        last_date = json.loads(files[-1].read_text()).get("date", "")
        current_trade["exit_date"] = last_date
        current_trade["exit_reason"] = "BACKTEST_END"
        current_trade["holding_days"] = _count_days(current_trade["entry_date"], last_date, files)
        trades.append(current_trade)

    # Known article trades for comparison
    known_trades = [
        {"stock": "蓝色光标", "code": "300058", "period": "2026-01 ~ 2026-02"},
        {"stock": "网宿科技", "code": "300017", "period": "2026-02"},
        {"stock": "华胜天成", "code": "600410", "period": "2026-03"},
        {"stock": "中国能建", "code": "601868", "note": "should be filtered by HS300"},
        {"stock": "中国电建", "code": "601669", "note": "should be filtered by HS300"},
    ]

    return {
        "backtest_period": {
            "start": json.loads(files[0].read_text()).get("date", ""),
            "end": json.loads(files[-1].read_text()).get("date", ""),
        },
        "total_trading_days": total_days,
        "signal_distribution": signal_counts,
        "trades": trades,
        "total_trades": len(trades),
        "known_article_trades": known_trades,
    }


def _count_days(start: str, end: str, files: list[Path]) -> int:
    dates = [json.loads(f.read_text()).get("date", "") for f in files]
    try:
        si = dates.index(start)
        ei = dates.index(end)
        return ei - si
    except ValueError:
        return 0


def _print_summary(summary: dict) -> None:
    print("\n" + "=" * 60)
    print("QUANT HERD BACKTEST SUMMARY")
    print("=" * 60)
    period = summary.get("backtest_period", {})
    print(f"Period: {period.get('start')} ~ {period.get('end')}")
    print(f"Trading days: {summary.get('total_trading_days')}")
    print(f"\nSignal distribution:")
    for sig, cnt in sorted(summary.get("signal_distribution", {}).items()):
        print(f"  {sig}: {cnt}")
    print(f"\nTotal trades: {summary.get('total_trades')}")
    for t in summary.get("trades", []):
        print(f"  [{t.get('entry_date')} ~ {t.get('exit_date')}] "
              f"{t.get('stock_name', '')}({t.get('stock', '')}) "
              f"hold={t.get('holding_days')}d exit={t.get('exit_reason', '')}")
    print("\nKnown article trades (for comparison):")
    for kt in summary.get("known_article_trades", []):
        note = kt.get("note", kt.get("period", ""))
        print(f"  {kt['stock']}({kt['code']}) - {note}")
    print("=" * 60)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Quant Herd Backtest")
    parser.add_argument("--start", default=BACKTEST_START, help="Backtest start date (YYYY-MM-DD)")
    parser.add_argument("--end", default=BACKTEST_END, help="Backtest end date (YYYY-MM-DD)")
    parser.add_argument("--resume", action="store_true", help="Resume from last checkpoint")
    parser.add_argument("--summary-only", action="store_true", help="Only print summary from existing signals")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    if args.summary_only:
        if not SIGNALS_DIR.exists():
            print("No signals directory found. Run backtest first.")
            sys.exit(1)
        summary = generate_summary(SIGNALS_DIR)
        summary_path = DATA_ROOT / "summary.json"
        summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2))
        _print_summary(summary)
        return

    run_backtest(args.start, args.end, args.resume)


if __name__ == "__main__":
    main()
