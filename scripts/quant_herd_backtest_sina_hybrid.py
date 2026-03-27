#!/usr/bin/env python3
"""
Hybrid backtest for quant herd strategy.
Primary historical source: Sina K-line API.
Supplement metadata source: Eastmoney public spot list (no API key).

This script intentionally avoids paid MX endpoints to bypass quota blockers.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import statistics
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx

BACKTEST_START = "2025-09-25"
BACKTEST_END = "2026-03-25"

SINA_KLINE_URL = "https://quotes.sina.cn/cn/api/openapi.php/CN_MarketDataService.getKLineData"
EASTMONEY_CLIST_URL = "https://push2.eastmoney.com/api/qt/clist/get"
EASTMONEY_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"

SCORE_THRESHOLD = 60
UNIQUENESS_RATIO = 1.3
CHAOS_MIN_COUNT = 3

DATA_ROOT = Path("data/quant_herd_sina_hybrid")
CACHE_DIR = DATA_ROOT / "cache"
SIGNALS_DIR = DATA_ROOT / "signals"
PROGRESS_PATH = DATA_ROOT / "progress.json"
SUMMARY_PATH = DATA_ROOT / "summary.json"

SINA_HEADERS = {
    "Referer": "https://finance.sina.com.cn",
    "User-Agent": "Mozilla/5.0",
}

CN_HOLIDAYS = {
    "2025-10-01", "2025-10-02", "2025-10-03", "2025-10-04", "2025-10-05", "2025-10-06", "2025-10-07",
    "2026-01-01", "2026-01-02",
    "2026-01-26", "2026-01-27", "2026-01-28", "2026-01-29", "2026-01-30", "2026-02-01", "2026-02-02",
}
MAKEUP_TRADING_DAYS = {"2025-09-28", "2025-10-11", "2026-01-24", "2026-02-08"}

log = logging.getLogger("quant_herd_sina_hybrid")


@dataclass
class StockMeta:
    code: str
    name: str
    symbol: str
    latest_price: float
    float_cap: float  # yuan
    float_shares: float  # shares


def to_float(v: Any) -> float:
    if v is None:
        return 0.0
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace(",", "").replace("%", "").replace("亿", "")
    if s in {"", "-", "--", "None", "null"}:
        return 0.0
    try:
        return float(s)
    except ValueError:
        return 0.0


def get_trading_days(start: str, end: str) -> list[str]:
    d = datetime.strptime(start, "%Y-%m-%d")
    e = datetime.strptime(end, "%Y-%m-%d")
    out: list[str] = []
    while d <= e:
        ds = d.strftime("%Y-%m-%d")
        if ds in MAKEUP_TRADING_DAYS:
            out.append(ds)
        elif d.weekday() < 5 and ds not in CN_HOLIDAYS:
            out.append(ds)
        d += timedelta(days=1)
    return out


def load_hs300_codes(path: Path) -> set[str]:
    if path.exists():
        try:
            raw = json.loads(path.read_text())
            if isinstance(raw, list):
                return {str(x).strip() for x in raw if str(x).strip()}
        except Exception:
            pass
    return set()


def fetch_universe() -> list[StockMeta]:
    """Fetch A-share universe from Eastmoney public quote list."""
    fs = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
    fields = "f12,f14,f13,f2,f21"
    page_size = 5000
    out: list[StockMeta] = []
    seen_codes: set[str] = set()

    max_retries = 5
    for outer_attempt in range(max_retries):
        out.clear()
        seen_codes.clear()
        try:
            with httpx.Client(timeout=30.0, headers={"User-Agent": "Mozilla/5.0"}) as client:
                page = 1
                total = 0
                max_pages: int | None = None
                while True:
                    params = {
                        "pn": str(page),
                        "pz": str(page_size),
                        "po": "1",
                        "np": "1",
                        "fltt": "2",
                        "invt": "2",
                        "fid": "f12",
                        "fs": fs,
                        "fields": fields,
                    }
                    r = client.get(EASTMONEY_CLIST_URL, params=params)
                    r.raise_for_status()
                    body = r.json()
                    data = body.get("data", {}) if isinstance(body, dict) else {}
                    diff = data.get("diff", []) if isinstance(data, dict) else []
                    total = int(to_float(data.get("total"))) if isinstance(data, dict) else 0
                    if max_pages is None and total > 0:
                        effective_page_size = len(diff) if len(diff) > 0 else 100
                        max_pages = max(1, math.ceil(total / max(1, effective_page_size)))
                        log.info(
                            "Universe pagination resolved: requested_pz=%d effective_page_size=%d total=%d max_pages=%d",
                            page_size,
                            effective_page_size,
                            total,
                            max_pages,
                        )
                    if not diff:
                        if max_pages is not None and page < max_pages:
                            log.warning("Universe page %d empty before max_pages=%d; continue paging", page, max_pages)
                            page += 1
                            continue
                        break

                    for item in diff:
                        if not isinstance(item, dict):
                            continue
                        code = str(item.get("f12") or "").strip()
                        name = str(item.get("f14") or "").strip()
                        market_raw = item.get("f13")
                        market = "" if market_raw is None else str(market_raw).strip()
                        latest_price = to_float(item.get("f2"))
                        float_cap = to_float(item.get("f21"))
                        if not code or market not in {"0", "1"}:
                            continue
                        if code in seen_codes:
                            continue
                        if latest_price <= 0 or float_cap <= 0:
                            continue
                        symbol = ("sh" if market == "1" else "sz") + code
                        float_shares = float_cap / latest_price if latest_price > 0 else 0.0
                        if float_shares <= 0:
                            continue
                        seen_codes.add(code)
                        out.append(
                            StockMeta(
                                code=code,
                                name=name,
                                symbol=symbol,
                                latest_price=latest_price,
                                float_cap=float_cap,
                                float_shares=float_shares,
                            )
                        )

                    log.info("Universe page %d fetched, cumulative %d, total=%d", page, len(out), total)
                    if max_pages is not None and page >= max_pages:
                        break
                    page += 1

            log.info("Universe final size: %d (attempt %d)", len(out), outer_attempt + 1)
            return out
        except (httpx.RemoteProtocolError, httpx.ConnectError, httpx.ReadTimeout) as exc:
            log.warning("Universe fetch attempt %d/%d failed: %s", outer_attempt + 1, max_retries, exc)
            if outer_attempt < max_retries - 1:
                time.sleep(5 * (outer_attempt + 1))
            else:
                raise

    log.info("Universe final size: %d", len(out))
    return out


async def fetch_sina_kline(client: httpx.AsyncClient, symbol: str, datalen: int) -> list[dict[str, Any]]:
    params = {
        "symbol": symbol,
        "scale": "240",
        "ma": "no",
        "datalen": str(datalen),
    }
    r = await client.get(SINA_KLINE_URL, params=params, headers=SINA_HEADERS)
    r.raise_for_status()
    body = r.json()
    result = body.get("result", {}) if isinstance(body, dict) else {}
    status = result.get("status", {}) if isinstance(result, dict) else {}
    if isinstance(status, dict) and status.get("code") not in (0, "0", None):
        return []
    data = result.get("data", []) if isinstance(result, dict) else []
    return data if isinstance(data, list) else []


async def fetch_eastmoney_kline(
    client: httpx.AsyncClient,
    code: str,
    start: str,
    end: str,
) -> list[dict[str, Any]]:
    if code.startswith("6"):
        secid = f"1.{code}"
    else:
        secid = f"0.{code}"

    params = {
        "secid": secid,
        "klt": "101",  # daily
        "fqt": "1",
        "beg": start.replace("-", ""),
        "end": end.replace("-", ""),
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
    }
    r = await client.get(EASTMONEY_KLINE_URL, params=params)
    r.raise_for_status()
    body = r.json()
    data = body.get("data", {}) if isinstance(body, dict) else {}
    klines = data.get("klines", []) if isinstance(data, dict) else []
    if not isinstance(klines, list):
        return []

    out: list[dict[str, Any]] = []
    for item in klines:
        if not isinstance(item, str):
            continue
        parts = item.split(",")
        if len(parts) < 6:
            continue
        out.append(
            {
                "day": parts[0],
                "open": parts[1],
                "close": parts[2],
                "high": parts[3],
                "low": parts[4],
                "volume": parts[5],
                "amount": parts[6] if len(parts) > 6 else "0",
                "turnover_rate": parts[10] if len(parts) > 10 else "0",
            }
        )
    return out


async def probe_sina_access(client: httpx.AsyncClient) -> bool:
    params = {
        "symbol": "sh600519",
        "scale": "240",
        "ma": "no",
        "datalen": "5",
    }
    try:
        r = await client.get(SINA_KLINE_URL, params=params, headers=SINA_HEADERS)
    except Exception:
        return False

    if r.status_code == 456:
        return False
    if "拒绝访问" in r.text[:300]:
        return False

    try:
        body = r.json()
    except Exception:
        return False

    result = body.get("result", {}) if isinstance(body, dict) else {}
    data = result.get("data", []) if isinstance(result, dict) else []
    return isinstance(data, list)


async def build_day_map(
    universe: list[StockMeta],
    trading_days: set[str],
    start: str,
    end: str,
    max_concurrency: int,
    datalen: int,
) -> dict[str, list[dict[str, Any]]]:
    sem = asyncio.Semaphore(max_concurrency)
    day_map: dict[str, list[dict[str, Any]]] = defaultdict(list)

    async with httpx.AsyncClient(timeout=20.0) as client:
        sina_enabled = await probe_sina_access(client)
        if sina_enabled:
            log.info("Sina K-line probe: available")
        else:
            log.warning("Sina K-line probe: blocked/unavailable, fallback to Eastmoney history")

        async def worker(meta: StockMeta) -> tuple[str, list[dict[str, Any]]]:
            rows: list[dict[str, Any]] = []
            if sina_enabled:
                async with sem:
                    try:
                        rows = await fetch_sina_kline(client, meta.symbol, datalen)
                    except Exception:
                        rows = []

            if not rows:
                async with sem:
                    try:
                        rows = await fetch_eastmoney_kline(client, meta.code, start, end)
                    except Exception:
                        rows = []

            parsed: list[dict[str, Any]] = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                day = str(row.get("day") or "").strip()
                if not day or day < start or day > end or day not in trading_days:
                    continue

                amount_direct = 0.0
                for key in ("amount", "turnover_amount", "turnoverAmount", "f57"):
                    amount_direct = to_float(row.get(key))
                    if amount_direct > 0:
                        break

                turnover_direct = 0.0
                for key in ("turnover_rate", "turnoverRate", "turnoverratio", "turnoverRatio", "turnover", "f61"):
                    turnover_direct = to_float(row.get(key))
                    if turnover_direct > 0:
                        break

                parsed.append(
                    {
                        "date": day,
                        "open": to_float(row.get("open")),
                        "high": to_float(row.get("high")),
                        "low": to_float(row.get("low")),
                        "close": to_float(row.get("close")),
                        "volume": to_float(row.get("volume")),
                        "amount": amount_direct,
                        "turnover_rate": turnover_direct,
                    }
                )

            parsed.sort(key=lambda x: x["date"])
            enriched: list[dict[str, Any]] = []
            prev_vols: list[float] = []
            prev_close = 0.0
            prev_change = 0.0
            prev_high = 0.0

            for rec in parsed:
                close = rec["close"]
                high = rec["high"]
                volume = rec["volume"]
                amount_direct = to_float(rec.get("amount"))
                turnover_direct = to_float(rec.get("turnover_rate"))

                if amount_direct > 0:
                    amount_yi = amount_direct / 1e8
                else:
                    amount_yi = (volume * close) / 1e8 if volume > 0 and close > 0 else 0.0

                if turnover_direct > 0:
                    turnover_rate = turnover_direct
                else:
                    turnover_rate = (volume / meta.float_shares) * 100 if meta.float_shares > 0 else 0.0

                if prev_close > 0:
                    change_pct = ((close - prev_close) / prev_close) * 100
                else:
                    change_pct = 0.0

                avg_prev5 = statistics.mean(prev_vols[-5:]) if prev_vols else 0.0
                volume_ratio = (volume / avg_prev5) if avg_prev5 > 0 else 0.0

                limit_pct = 19.0 if meta.code.startswith(("300", "688")) else 9.5
                limit_price = prev_close * (1 + limit_pct / 100) if prev_close > 0 else 0.0
                has_limit_up = 1 if (prev_close > 0 and change_pct >= limit_pct) else 0
                has_broken = 1 if (prev_close > 0 and high >= limit_price and close < limit_price) else 0
                is_reverse_wrap = 1 if (prev_close > 0 and prev_change < 0 and change_pct > 3 and close > prev_high) else 0

                enriched.append(
                    {
                        "date": rec["date"],
                        "code": meta.code,
                        "name": meta.name,
                        "turnover_amount": amount_yi,
                        "turnover_rate": turnover_rate,
                        "volume_ratio": volume_ratio,
                        "change_pct": change_pct,
                        "float_cap": meta.float_cap / 1e8,
                        "close": close,
                        "high": high,
                        "broken_board": has_broken,
                        "limit_up_days": has_limit_up,
                        "reverse_wrap": is_reverse_wrap,
                    }
                )

                prev_vols.append(volume)
                prev_close = close
                prev_change = change_pct
                prev_high = high

            return meta.code, enriched

        tasks = [asyncio.create_task(worker(m)) for m in universe]
        done = 0
        total = len(tasks)

        for fut in asyncio.as_completed(tasks):
            _, rows = await fut
            for row in rows:
                day_map[row["date"]].append(row)
            done += 1
            if done % 300 == 0 or done == total:
                log.info("Sina history fetched: %d/%d", done, total)

    return day_map


def score_stock(stock: dict[str, Any], prev_day_map: dict[str, dict[str, Any]], recent_l2_counts: dict[str, int] | None = None) -> dict[str, Any]:
    breakdown: dict[str, int] = {}

    tr = stock.get("turnover_rate", 0.0)
    if tr >= 20:
        breakdown["turnover_rate"] = 30
    elif tr >= 8:
        breakdown["turnover_rate"] = 15
    else:
        breakdown["turnover_rate"] = 0

    fc = stock.get("float_cap", 0.0)
    if fc > 0 and fc < 500:
        # Opt 4: borderline zone penalty (400-600亿 gets half score)
        if 400 <= fc <= 600:
            breakdown["float_cap"] = 12
        else:
            breakdown["float_cap"] = 25
    elif fc <= 1500:
        breakdown["float_cap"] = 12
    else:
        breakdown["float_cap"] = 0

    vr = stock.get("volume_ratio", 0.0)
    if vr >= 2.5:
        breakdown["volume_ratio"] = 30
    elif vr >= 1.5:
        breakdown["volume_ratio"] = 15
    else:
        breakdown["volume_ratio"] = 0

    change_pct = stock.get("change_pct", 0.0)
    has_limit_up = stock.get("limit_up_days", 0) > 0
    has_broken = stock.get("broken_board", 0) > 0
    is_reverse_wrap = stock.get("reverse_wrap", 0) > 0

    if not is_reverse_wrap:
        prev = prev_day_map.get(stock.get("code", ""), {})
        if prev:
            prev_chg = prev.get("change_pct", 0.0)
            prev_high = prev.get("high", 0.0)
            if prev_chg < 0 and change_pct > 3 and stock.get("close", 0.0) > prev_high and prev_high > 0:
                is_reverse_wrap = True

    if has_limit_up:
        breakdown["price_pattern"] = 15
        label = "涨停"
    elif has_broken:
        breakdown["price_pattern"] = 15
        label = "炸板"
    elif is_reverse_wrap:
        breakdown["price_pattern"] = 15
        label = "反包"
    elif change_pct >= 5:
        breakdown["price_pattern"] = 7
        label = f"涨幅{change_pct:.1f}%"
    else:
        breakdown["price_pattern"] = 0
        label = f"涨幅{change_pct:.1f}%"

    total = sum(breakdown.values())
    # Opt 5: repeat appearance penalty (-3 per recent L2 appearance, max -15)
    if recent_l2_counts:
        repeat_count = recent_l2_counts.get(stock.get("code", ""), 0)
        repeat_penalty = min(repeat_count * 3, 15)
        total -= repeat_penalty
        breakdown["repeat_penalty"] = -repeat_penalty
    return {
        **stock,
        "price_pattern": label,
        "score": total,
        "breakdown": breakdown,
    }


def apply_uniqueness(candidates: list[dict[str, Any]]) -> dict[str, Any]:
    if not candidates:
        return {"status": "no_candidates", "ratio": 0, "top1": None, "top2": None}

    c = sorted(candidates, key=lambda x: x.get("turnover_amount", 0.0), reverse=True)
    top1 = c[0]
    # Opt 1: single candidate needs score >= 70 for "strong", otherwise "insufficient"
    if len(c) == 1:
        solo_status = "strong" if top1.get("score", 0) >= 70 else "insufficient"
        return {
            "status": solo_status,
            "ratio": float("inf"),
            "top1": top1["code"],
            "top1_name": top1.get("name", ""),
            "top1_amount": top1.get("turnover_amount", 0.0),
            "top2": None,
            "top2_name": "",
            "top2_amount": 0,
            "passed_count": 1,
        }

    top2 = c[1]
    t1 = top1.get("turnover_amount", 0.0)
    t2 = top2.get("turnover_amount", 0.0)
    ratio = t1 / t2 if t2 > 0 else float("inf")

    if len(c) >= CHAOS_MIN_COUNT and ratio <= UNIQUENESS_RATIO:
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
        "passed_count": len(c),
    }


def determine_signal(
    uniqueness: dict[str, Any],
    holding: list[str],
    prev_signal: str,
    last_exit: dict[str, int] | None = None,
    current_day_idx: int = 0,
    cooldown_days: int = 3,
) -> tuple[str, list[str]]:
    status = uniqueness.get("status", "no_candidates")
    top1 = uniqueness.get("top1")

    # Opt 1: treat "insufficient" as no real signal
    if status == "insufficient":
        if holding:
            return "EXIT_ALL", []
        return "WAIT", []

    # Opt 2: cooldown check helper
    def _in_cooldown(code: str) -> bool:
        if not last_exit or not code:
            return False
        exit_idx = last_exit.get(code)
        if exit_idx is None:
            return False
        return (current_day_idx - exit_idx) <= cooldown_days

    if not holding:
        if status == "strong" and top1:
            if _in_cooldown(top1):
                # Try top2 if available
                top2 = uniqueness.get("top2")
                if top2 and not _in_cooldown(top2):
                    return "ENTRY", [top2]
                return "WAIT", []
            return "ENTRY", [top1]
        return "WAIT", []

    if status == "no_candidates":
        return "EXIT_ALL", []
    if status == "chaos":
        return "EXIT_ALL", []
    if status == "strong":
        if top1 in holding:
            return "HOLD", holding
        if _in_cooldown(top1):
            top2 = uniqueness.get("top2")
            if top2 and not _in_cooldown(top2):
                return "SWITCH", [top2]
            return "EXIT_ALL", []
        return "SWITCH", [top1] if top1 else []
    if status == "competitor":
        if prev_signal == "EXIT_WARNING":
            return "EXIT_ALL", []
        return "EXIT_WARNING", holding
    return "EXIT_ALL", []


def _count_days(start: str, end: str, files: list[Path]) -> int:
    dates = [json.loads(f.read_text()).get("date", "") for f in files]
    try:
        si = dates.index(start)
        ei = dates.index(end)
        return max(0, ei - si + 1)
    except ValueError:
        return 0


def generate_summary(signals_dir: Path) -> dict[str, Any]:
    files = sorted(signals_dir.glob("*.json"))
    if not files:
        return {"error": "No signal files found"}

    signal_counts: dict[str, int] = {}
    trades: list[dict[str, Any]] = []
    current_trade: dict[str, Any] | None = None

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
        elif signal == "EXIT_ALL":
            if current_trade:
                current_trade["exit_date"] = date
                current_trade["exit_reason"] = "EXIT_ALL"
                current_trade["holding_days"] = _count_days(current_trade["entry_date"], date, files)
                trades.append(current_trade)
                current_trade = None

    if current_trade and files:
        last_date = json.loads(files[-1].read_text()).get("date", "")
        current_trade["exit_date"] = last_date
        current_trade["exit_reason"] = "BACKTEST_END"
        current_trade["holding_days"] = _count_days(current_trade["entry_date"], last_date, files)
        trades.append(current_trade)

    return {
        "backtest_period": {
            "start": json.loads(files[0].read_text()).get("date", ""),
            "end": json.loads(files[-1].read_text()).get("date", ""),
        },
        "total_trading_days": len(files),
        "signal_distribution": signal_counts,
        "trades": trades,
        "total_trades": len(trades),
        "known_article_trades": [
            {"stock": "蓝色光标", "code": "300058", "period": "2026-01 ~ 2026-02"},
            {"stock": "网宿科技", "code": "300017", "period": "2026-02"},
            {"stock": "华胜天成", "code": "600410", "period": "2026-03"},
            {"stock": "中国能建", "code": "601868", "note": "should be filtered by HS300"},
            {"stock": "中国电建", "code": "601669", "note": "should be filtered by HS300"},
        ],
    }


def print_summary(summary: dict[str, Any]) -> None:
    if "error" in summary:
        print(summary["error"])
        return
    print("=" * 80)
    print("Sina Hybrid Backtest Summary")
    print("=" * 80)
    period = summary.get("backtest_period", {})
    print(f"Period: {period.get('start', '')} ~ {period.get('end', '')}")
    print(f"Trading days: {summary.get('total_trading_days', 0)}")
    print(f"Total trades: {summary.get('total_trades', 0)}")
    print("Signal distribution:")
    for k, v in summary.get("signal_distribution", {}).items():
        print(f"  {k}: {v}")
    print("=" * 80)


def run_backtest(args: argparse.Namespace) -> None:
    DATA_ROOT.mkdir(parents=True, exist_ok=True)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    SIGNALS_DIR.mkdir(parents=True, exist_ok=True)

    trading_days = get_trading_days(args.start, args.end)
    trading_set = set(trading_days)
    log.info("Trading days: %d (%s ~ %s)", len(trading_days), trading_days[0], trading_days[-1])

    hs300_codes = load_hs300_codes(Path(args.hs300_cache))
    log.info("HS300 codes loaded: %d", len(hs300_codes))

    if args.summary_only:
        summary = generate_summary(SIGNALS_DIR)
        SUMMARY_PATH.write_text(json.dumps(summary, ensure_ascii=False, indent=2))
        print_summary(summary)
        return

    # Replay mode: load from existing cache files instead of fetching
    if getattr(args, "replay_cache", False):
        log.info("Replay mode: loading from cache files in %s", CACHE_DIR)
        day_map: dict[str, list[dict[str, Any]]] = {}
        for date in trading_days:
            cache_file = CACHE_DIR / f"{date}.json"
            if cache_file.exists():
                day_map[date] = json.loads(cache_file.read_text())
            else:
                day_map[date] = []
        log.info("Loaded %d days from cache", sum(1 for v in day_map.values() if v))
    else:
        universe = fetch_universe()
        day_map = asyncio.run(
            build_day_map(
                universe=universe,
                trading_days=trading_set,
                start=args.start,
                end=args.end,
                max_concurrency=args.max_concurrency,
                datalen=args.datalen,
            )
        )

    log.info("Days with available stocks: %d", len(day_map))

    holding: list[str] = []
    prev_signal = "WAIT"
    completed_dates: list[str] = []
    prev_day_map: dict[str, dict[str, Any]] = {}
    # Opt 2: track last exit day index per stock for cooldown
    last_exit: dict[str, int] = {}
    # Opt 5: rolling window of L2 candidate codes per day (last 10 days)
    recent_l2_history: list[set[str]] = []

    for idx, date in enumerate(trading_days, start=1):
        stocks = day_map.get(date, [])
        (CACHE_DIR / f"{date}.json").write_text(json.dumps(stocks, ensure_ascii=False, indent=2))

        layer1 = [s for s in stocks if s.get("turnover_amount", 0.0) >= 100 and s.get("code") not in hs300_codes]

        # Opt 5: compute recent L2 appearance counts from last 10 days
        recent_l2_counts: dict[str, int] = {}
        for day_codes in recent_l2_history[-10:]:
            for code in day_codes:
                recent_l2_counts[code] = recent_l2_counts.get(code, 0) + 1

        scored = []
        for s in layer1:
            rs = score_stock(s, prev_day_map, recent_l2_counts)
            if rs["score"] >= SCORE_THRESHOLD:
                scored.append(rs)

        uni = apply_uniqueness(scored)

        # Opt 2: pass cooldown state to determine_signal
        old_holding = list(holding)
        signal, holding = determine_signal(uni, holding, prev_signal, last_exit, idx, cooldown_days=3)

        # Opt 2: update last_exit on EXIT_ALL or SWITCH
        if signal in ("EXIT_ALL", "SWITCH") and old_holding:
            for code in old_holding:
                if code not in holding:
                    last_exit[code] = idx

        prev_signal = signal

        # Opt 5: record this day's L2 codes for future penalty calc
        day_l2_codes = {s["code"] for s in scored}
        recent_l2_history.append(day_l2_codes)

        signal_data = {
            "date": date,
            "layer1_count": len(layer1),
            "layer2_candidates": [
                {
                    "code": s["code"],
                    "name": s.get("name", ""),
                    "turnover_amount": round(s.get("turnover_amount", 0.0), 2),
                    "turnover_rate": round(s.get("turnover_rate", 0.0), 2),
                    "float_cap": round(s.get("float_cap", 0.0), 2),
                    "volume_ratio": round(s.get("volume_ratio", 0.0), 2),
                    "price_pattern": s.get("price_pattern", ""),
                    "change_pct": round(s.get("change_pct", 0.0), 2),
                    "score": s.get("score", 0),
                    "breakdown": s.get("breakdown", {}),
                }
                for s in sorted(scored, key=lambda x: x.get("turnover_amount", 0.0), reverse=True)
            ],
            "uniqueness": uni,
            "signal": signal,
            "holding": holding,
        }
        (SIGNALS_DIR / f"{date}.json").write_text(json.dumps(signal_data, ensure_ascii=False, indent=2))

        completed_dates.append(date)
        PROGRESS_PATH.write_text(
            json.dumps(
                {
                    "completed_dates": completed_dates,
                    "holding": holding,
                    "prev_signal": prev_signal,
                    "last_update": datetime.now().isoformat(),
                },
                ensure_ascii=False,
                indent=2,
            )
        )

        prev_day_map = {s["code"]: s for s in stocks}

        if idx % 10 == 0 or idx == len(trading_days):
            log.info(
                "[%d/%d] %s: raw=%d, L1=%d, L2=%d, signal=%s",
                idx,
                len(trading_days),
                date,
                len(stocks),
                len(layer1),
                len(scored),
                signal,
            )

    summary = generate_summary(SIGNALS_DIR)
    SUMMARY_PATH.write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    print_summary(summary)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Sina Hybrid quant herd backtest")
    p.add_argument("--start", default=BACKTEST_START)
    p.add_argument("--end", default=BACKTEST_END)
    p.add_argument("--summary-only", action="store_true")
    p.add_argument("--replay-cache", action="store_true", help="Replay from existing cache files, skip data fetching")
    p.add_argument("--max-concurrency", type=int, default=30)
    p.add_argument("--datalen", type=int, default=420)
    p.add_argument(
        "--hs300-cache",
        default="data/quant_herd/hs300_cache.json",
        help="Path to HS300 code cache (json list)",
    )
    return p


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    # Reduce third-party request noise; keep strategy logs readable.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    args = build_parser().parse_args()
    started = time.time()
    try:
        run_backtest(args)
        log.info("Done in %.2fs", time.time() - started)
        return 0
    except KeyboardInterrupt:
        log.warning("Interrupted")
        return 130
    except Exception:
        log.exception("Backtest failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
