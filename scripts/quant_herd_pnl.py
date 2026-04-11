#!/usr/bin/env python3
"""
quant_herd P&L calculator

Reads trades from data/quant_herd_sina_hybrid/summary.json,
fetches close prices from Eastmoney K-line API (fqt=1, forward-adjusted),
and prints a P&L report.

NOTE: Entry price = signal-day close. In live trading this is NOT executable
(signal is generated after close). This is a theoretical backtest only.

Usage:
  cd /opt/daily_stock_analysis
  python3 scripts/quant_herd_pnl.py
"""
from __future__ import annotations

import json
import math
import re
import time
from datetime import datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import httpx

BASE_DIR = Path(__file__).resolve().parent.parent
SUMMARY_PATH = BASE_DIR / "data" / "quant_herd_sina_hybrid" / "summary.json"
EASTMONEY_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
_MAX_RETRIES = 3
_MAX_SHIFT_DAYS = 2
_MAX_RETRY_AFTER = 60  # cap Retry-After at 60s
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_CODE_RE = re.compile(r"^\d{6}$")


def _infer_secid(code: str) -> str:
    """Map A-share code to Eastmoney secid prefix.
    6xxxxx -> Shanghai (1.), 0xxxxx/3xxxxx -> Shenzhen (0.).
    Raises ValueError for unsupported prefixes to prevent silent wrong-market lookup.
    """
    if code.startswith("6"):
        return f"1.{code}"
    if code.startswith(("0", "3")):
        return f"0.{code}"
    raise ValueError(f"unsupported code prefix: {code!r} (expected 6/0/3)")


def _sanitize(s: object) -> str:
    """Strip control characters from external-sourced values before printing."""
    return re.sub(r"[\x00-\x1f\x7f]", "", str(s))


def _parse_close(s: str) -> float | None:
    try:
        v = float(s.strip())
        return v if v > 0 and math.isfinite(v) else None
    except (ValueError, AttributeError):
        return None


def _parse_date(s: str) -> datetime | None:
    """Validate both format and calendar correctness."""
    if not _DATE_RE.match(s):
        return None
    try:
        return datetime.strptime(s, "%Y-%m-%d")
    except ValueError:
        return None


def _parse_retry_after(header_val: str, fallback: int) -> int:
    """Parse Retry-After header (seconds int or HTTP-date). Returns capped seconds."""
    try:
        secs = max(0, int(header_val))
    except ValueError:
        try:
            dt = parsedate_to_datetime(header_val)
            secs = max(0, int((dt - datetime.now(dt.tzinfo)).total_seconds()))
        except Exception:
            secs = fallback
    return min(secs, _MAX_RETRY_AFTER)


def fetch_close(client: httpx.Client, code: str, date_from: str, date_to: str) -> dict[str, float]:
    """Fetch daily close prices (fqt=1, forward-adjusted). Returns {YYYY-MM-DD: close_price}."""
    try:
        secid = _infer_secid(code)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    params = {
        "secid": secid, "klt": "101", "fqt": "1",
        "beg": date_from.replace("-", ""), "end": date_to.replace("-", ""),
        "fields1": "f1,f2,f3,f4,f5,f6", "fields2": "f51,f52,f53,f54,f55,f56",
    }
    body: dict[str, Any] = {}
    for attempt in range(_MAX_RETRIES):
        try:
            r = client.get(EASTMONEY_KLINE_URL, params=params)
            r.raise_for_status()
            try:
                body = r.json()
            except ValueError as exc:
                raise RuntimeError(f"JSON decode error: {exc}") from exc
            break
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code
            if status_code == 429:
                wait = _parse_retry_after(
                    exc.response.headers.get("Retry-After", ""), 2 ** attempt
                )
                time.sleep(wait)
                if attempt == _MAX_RETRIES - 1:
                    raise RuntimeError(f"Rate limit exhausted after {_MAX_RETRIES} retries") from exc
            elif status_code >= 500:
                if attempt == _MAX_RETRIES - 1:
                    raise RuntimeError(f"HTTP {status_code}") from exc
                time.sleep(2 ** attempt)
            else:
                # 4xx (non-429): deterministic client error, fail-fast
                raise RuntimeError(f"HTTP {status_code}") from exc
        except httpx.RequestError as exc:
            if attempt == _MAX_RETRIES - 1:
                raise RuntimeError(f"Network error: {exc}") from exc
            time.sleep(2 ** attempt)

    if not isinstance(body, dict):
        raise RuntimeError("API returned non-dict response")
    rc = body.get("rc")
    if rc is not None and rc != 0:
        raise RuntimeError(f"API business error: rc={rc}")
    data = body.get("data")
    if not isinstance(data, dict):
        raise RuntimeError(f"API data field missing or invalid: {body.get('data')!r}")
    klines = data.get("klines")
    if klines is None:
        # Eastmoney returns klines=null for suspended stocks or date ranges with no data.
        return {}
    if not isinstance(klines, list):
        raise RuntimeError(f"API klines field invalid: {klines!r}")

    result: dict[str, float] = {}
    for item in klines:
        if not isinstance(item, str):
            continue
        parts = item.split(",")
        if len(parts) < 3:
            continue
        close = _parse_close(parts[2])
        if close is not None:
            result[parts[0]] = close
    return result


def _nearest_on_or_after(
    prices: dict[str, float], target: str, max_shift: int = _MAX_SHIFT_DAYS
) -> tuple[float | None, str | None]:
    for best in sorted(d for d in prices if d >= target):
        try:
            diff = (datetime.strptime(best, "%Y-%m-%d") - datetime.strptime(target, "%Y-%m-%d")).days
        except ValueError:
            continue
        if diff > max_shift:
            break
        return prices[best], best
    return None, None


def _nearest_on_or_before(
    prices: dict[str, float], target: str, max_shift: int = _MAX_SHIFT_DAYS
) -> tuple[float | None, str | None]:
    for best in sorted((d for d in prices if d <= target), reverse=True):
        try:
            diff = (datetime.strptime(target, "%Y-%m-%d") - datetime.strptime(best, "%Y-%m-%d")).days
        except ValueError:
            continue
        if diff > max_shift:
            break
        return prices[best], best
    return None, None


def main() -> None:
    try:
        raw_text = SUMMARY_PATH.read_text(encoding="utf-8")
    except (FileNotFoundError, PermissionError) as exc:
        raise SystemExit(f"Cannot read summary.json: {exc}") from exc
    try:
        raw = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"summary.json parse error: {exc}") from exc
    if not isinstance(raw, dict):
        raise SystemExit(f"summary.json schema error: expected dict, got {type(raw).__name__}")
    period_raw = raw.get("backtest_period")
    period = period_raw if isinstance(period_raw, dict) else {}
    trades = raw.get("trades")
    if not isinstance(trades, list):
        raise SystemExit(f"summary.json schema error: 'trades' must be a list, got {type(trades).__name__}")
    if not trades:
        print("No trades found in summary.json")
        return

    print(f"\n{'='*65}")
    print("QUANT HERD P&L REPORT")
    print(f"Period: {_sanitize(period.get('start', '?'))} ~ {_sanitize(period.get('end', '?'))}")
    print(f"Price: Eastmoney K-line, fqt=1 (forward-adjusted close)")
    print(f"NOTE: Entry=signal-day close. Theoretical only -- not live-executable.")
    print(f"Total trades: {len(trades)}")
    print(f"{'='*65}\n")

    results: list[dict[str, Any]] = []

    with httpx.Client(timeout=15.0, headers={"User-Agent": "Mozilla/5.0"}) as client:
        for t in trades:
            if not isinstance(t, dict):
                results.append({"status": "INCOMPLETE", "reason": "non-dict trade entry"})
                continue
            code = str(t.get("stock") or "").strip()
            name = _sanitize(str(t.get("stock_name") or "")).strip()
            entry_date = str(t.get("entry_date") or "").strip()
            exit_date = str(t.get("exit_date") or "").strip()
            exit_reason = _sanitize(str(t.get("exit_reason") or "")).strip()
            try:
                holding_days = int(t.get("holding_days") or 0)
            except (ValueError, TypeError):
                holding_days = 0

            if not _CODE_RE.match(code):
                results.append({"code": code, "name": name, "status": "INCOMPLETE",
                                 "reason": f"invalid code: {code!r}"})
                print(f"  [INCOMPLETE] {_sanitize(name)}({_sanitize(code)}) -- invalid code")
                continue
            if not code.startswith(("6", "0", "3")):
                results.append({"code": code, "name": name, "status": "INCOMPLETE",
                                 "reason": f"unsupported market prefix: {code!r} (expected 6/0/3)"})
                print(f"  [INCOMPLETE] {_sanitize(name)}({_sanitize(code)}) -- unsupported market prefix")
                continue
            if _parse_date(entry_date) is None or _parse_date(exit_date) is None:
                results.append({"code": code, "name": name, "status": "INCOMPLETE",
                                 "reason": f"invalid date entry={entry_date!r} exit={exit_date!r}"})
                print(f"  [INCOMPLETE] {name}({code}) -- invalid date")
                continue
            if entry_date > exit_date:
                results.append({"code": code, "name": name, "status": "INCOMPLETE",
                                 "reason": f"entry_date > exit_date: {entry_date} > {exit_date}"})
                print(f"  [INCOMPLETE] {name}({code}) -- entry_date > exit_date")
                continue

            try:
                prices = fetch_close(client, code, entry_date, exit_date)
            except RuntimeError as exc:
                results.append({"code": code, "name": name, "entry_date": entry_date,
                                 "exit_date": exit_date, "status": "INCOMPLETE", "reason": str(exc)})
                print(f"  [INCOMPLETE] {_sanitize(name)}({_sanitize(code)}) {entry_date}~{exit_date} -- {_sanitize(str(exc))}")
                time.sleep(1.0)
                continue

            time.sleep(1.0)

            if entry_date in prices:
                entry_close, actual_entry = prices[entry_date], entry_date
            else:
                entry_close, actual_entry = _nearest_on_or_after(prices, entry_date)

            if exit_date in prices:
                exit_close, actual_exit = prices[exit_date], exit_date
            else:
                exit_close, actual_exit = _nearest_on_or_before(prices, exit_date)

            if entry_close and exit_close and entry_close > 0:
                # Post-shift consistency check: actual dates must still be ordered
                if actual_entry is not None and actual_exit is not None and actual_entry > actual_exit:
                    ret: float | None = None
                    status = "INCOMPLETE"
                    reason = f"actual dates inverted after shift: entry={actual_entry} > exit={actual_exit}"
                else:
                    ret = (exit_close - entry_close) / entry_close * 100.0
                    status = "OK"
                    reason = ""
            else:
                ret = None
                status = "INCOMPLETE"
                reason = (f"price missing or shift>{_MAX_SHIFT_DAYS}d: "
                          f"entry={entry_close}@{actual_entry} exit={exit_close}@{actual_exit}")

            results.append({
                "code": code, "name": name,
                "entry_date": entry_date, "exit_date": exit_date,
                "actual_entry_date": actual_entry, "actual_exit_date": actual_exit,
                "exit_reason": exit_reason, "holding_days": holding_days,
                "entry_close": entry_close, "exit_close": exit_close,
                "return_pct": ret, "status": status, "reason": reason,
            })

            if status == "OK":
                tag = "WIN" if ret > 0 else ("FLAT" if abs(ret) < 1e-9 else "LOSS")
                shift_note = f" [entry shifted to {actual_entry}]" if actual_entry != entry_date else ""
                print(
                    f"  [{entry_date}~{exit_date}] {_sanitize(name)}({_sanitize(code)})"
                    f"  hold={holding_days}d  exit={_sanitize(exit_reason)}"
                    f"  entry={entry_close:.2f}  exit={exit_close:.2f}"
                    f"  return={ret:+.2f}%  [{tag}]{shift_note}"
                )
            else:
                print(f"  [INCOMPLETE] {_sanitize(name)}({_sanitize(code)}) {entry_date}~{exit_date} -- {_sanitize(reason)}")

    ok = [r for r in results if r["status"] == "OK"]
    incomplete = [r for r in results if r["status"] == "INCOMPLETE"]

    print(f"\n{'='*65}")
    if incomplete:
        incomplete_ratio = len(incomplete) / len(trades) * 100
        warn = " [WARNING: >50% incomplete, stats may be unreliable]" if incomplete_ratio > 50 else ""
        print(f"INCOMPLETE ({len(incomplete)} excluded from stats, {incomplete_ratio:.0f}%){warn}:")
        for r in incomplete:
            print(f"  {_sanitize(r.get('name', ''))}({_sanitize(r.get('code', ''))}) -- {_sanitize(r.get('reason', ''))}")

    if ok:
        returns = [r["return_pct"] for r in ok]
        wins = [r for r in ok if r["return_pct"] > 0]
        flats = [r for r in ok if abs(r["return_pct"]) < 1e-9]
        avg_ret = sum(returns) / len(returns)
        win_rate = len(wins) / len(ok) * 100
        print(f"\nValid trades:  {len(ok)} / {len(trades)}")
        print(f"Win rate:      {win_rate:.1f}%  ({len(wins)} WIN / {len(flats)} FLAT / {len(ok)-len(wins)-len(flats)} LOSS)")
        print(f"Avg return:    {avg_ret:+.2f}%  per trade (equal-weight, no compounding)")
        print(f"Max gain:      {max(returns):+.2f}%")
        print(f"Max loss:      {min(returns):+.2f}%")
    else:
        print("No valid P&L data.")
    print(f"{'='*65}\n")


if __name__ == "__main__":
    main()
