#!/usr/bin/env python3
from __future__ import annotations

import json
import math
import re
import sys
import time
from datetime import datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import httpx

BASE_DIR = Path(__file__).resolve().parent.parent
if not __package__:
    sys.path.insert(0, str(BASE_DIR))

from core.stock_symbol import exchange_prefix

SUMMARY_PATH = BASE_DIR / "data" / "quant_herd_sina_hybrid" / "summary.json"
EASTMONEY_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
_MAX_RETRIES = 3
_MAX_SHIFT_DAYS = 2
_MAX_RETRY_AFTER = 60
_DATE_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_CODE_RE = re.compile(r"[0-9]{6}")


def _infer_secid(code: str) -> str:
    if not _CODE_RE.fullmatch(code):
        raise ValueError(f"invalid six-digit code: {code!r}")
    exchange = exchange_prefix(code)
    if exchange == "sh" and code.startswith(("6", "900")):
        return f"1.{code}"
    if exchange == "sz" and code.startswith(("0", "3", "200")):
        return f"0.{code}"
    raise ValueError(f"unsupported Eastmoney secid for {code!r}")


def _sanitize(s: object) -> str:
    return re.sub(r"[\x00-\x1f\x7f]", "", str(s))


def _parse_close(s: str) -> float | None:
    try:
        v = float(s.strip())
        return v if v > 0 and math.isfinite(v) else None
    except (ValueError, AttributeError):
        return None


def _parse_date(s: str) -> datetime | None:
    if not _DATE_RE.fullmatch(s):
        return None
    try:
        return datetime.strptime(s, "%Y-%m-%d")
    except ValueError:
        return None


def _parse_retry_after(header_val: str, fallback: int) -> int:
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
                if attempt == _MAX_RETRIES - 1:
                    raise RuntimeError(f"Rate limit exhausted after {_MAX_RETRIES} attempts") from exc
                wait = _parse_retry_after(
                    exc.response.headers.get("Retry-After", ""), 2 ** attempt
                )
                time.sleep(wait)
            elif status_code >= 500:
                if attempt == _MAX_RETRIES - 1:
                    raise RuntimeError(f"HTTP {status_code}") from exc
                time.sleep(2 ** attempt)
            else:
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
        if close is not None and _parse_date(parts[0]) is not None:
            result[parts[0]] = close
    return result


def _nearest_close(
    prices: dict[str, float], target: str, max_shift: int, direction: int,
) -> tuple[float | None, str | None]:
    target_day = _parse_date(target)
    if target_day is None:
        return None, None
    best_price = best_day = None
    best_gap = max_shift + 1
    for day, price in prices.items():
        actual_day = _parse_date(day)
        if actual_day is None or not (price > 0 and math.isfinite(price)):
            continue
        gap = (actual_day - target_day).days * direction
        if 0 <= gap < best_gap:
            best_price, best_day, best_gap = price, day, gap
            if gap == 0:
                break
    return best_price, best_day


def _nearest_on_or_after(
    prices: dict[str, float], target: str, max_shift: int = _MAX_SHIFT_DAYS
) -> tuple[float | None, str | None]:
    return _nearest_close(prices, target, max_shift, 1)


def _nearest_on_or_before(
    prices: dict[str, float], target: str, max_shift: int = _MAX_SHIFT_DAYS
) -> tuple[float | None, str | None]:
    return _nearest_close(prices, target, max_shift, -1)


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

            if not _CODE_RE.fullmatch(code):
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

            entry_close, actual_entry = _nearest_on_or_after(prices, entry_date)
            exit_close, actual_exit = _nearest_on_or_before(prices, exit_date)

            if entry_close is None or exit_close is None:
                reason = (f"price missing or shift>{_MAX_SHIFT_DAYS}d: "
                          f"entry={entry_close}@{actual_entry} exit={exit_close}@{actual_exit}")
            elif actual_entry > actual_exit:
                reason = f"actual dates inverted after shift: entry={actual_entry} > exit={actual_exit}"
            else:
                reason = ""

            if not reason:
                ret = (exit_close - entry_close) / entry_close * 100.0
                results.append({"status": "OK", "return_pct": ret})
                tag = "WIN" if ret > 0 else ("FLAT" if abs(ret) < 1e-9 else "LOSS")
                shift_note = "".join(
                    f" [{side} shifted to {actual}]"
                    for side, planned, actual in (
                        ("entry", entry_date, actual_entry), ("exit", exit_date, actual_exit),
                    )
                    if planned != actual
                )
                print(
                    f"  [{entry_date}~{exit_date}] {_sanitize(name)}({_sanitize(code)})"
                    f"  hold={holding_days}d  exit={_sanitize(exit_reason)}"
                    f"  entry={entry_close:.2f}  exit={exit_close:.2f}"
                    f"  return={ret:+.2f}%  [{tag}]{shift_note}"
                )
            else:
                results.append({"code": code, "name": name, "status": "INCOMPLETE", "reason": reason})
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
