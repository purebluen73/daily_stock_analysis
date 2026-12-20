"""A-share provider selection, normalization and circuit breakers."""
import logging
import math
import os
import random
import re
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor as _ThreadPoolExecutor
from concurrent.futures import as_completed as _as_completed
from concurrent.futures import wait as _wait_futures
from dataclasses import dataclass, replace
from datetime import datetime, time as wall_time, timedelta
from typing import Any, Callable, Dict, List, Optional
from uuid import uuid4

import akshare as ak
import httpx
import pandas as pd
import requests

from core.feed_schema import (
    DAILY_FIELDS, SHARES_PER_LOT, feed_columns, finite_number, normalize_daily_frame, numeric_column, unique_rows,
)
from core.ledger_pit import closing_quote_bounds
from core.market_pit import (
    MARKET_CLOSE, PITCutoff, daily_session_at_cutoff, last_closed_day,
    market_day, market_timestamp, session_date, timestamp_at_cutoff,
)
from core.stock_symbol import exchange_prefix, is_a_share
from core.trading_calendar import MARKET_TZ, is_cn_trading_day
from utils import float_or, local_data_path

logger = logging.getLogger(__name__)

SINA_HQNODE_URL = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData"
EM_MCP_URL = "https://ai-saas.eastmoney.com/proxy/b/mcp/tool/selectSecurity"
TENCENT_KLINE_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
EASTMONEY_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
_EASTMONEY_DAILY_FIELDS = {
    "f51": "date", "f52": "open", "f53": "close", "f54": "high", "f55": "low", "f56": "volume",
    "f57": "成交额", "f58": "振幅", "f59": "pct_chg", "f60": "涨跌额", "f61": "turnover",
}

_CODE_RE = re.compile(r"(?:[034689][0-9]{5}|200[0-9]{3})")
_SENSITIVE_RE = re.compile(
    r"(token|key|password|secret|bearer|authorization|/root/|/home/|sk-)[\w=.-]*",
    re.I,
)

GLOBAL_TIMEOUT_SEC = 300
FETCH_HIST_PROVIDER_TIMEOUT_SEC = {
    "tencent": 8.0,
    "sina": 12.0,
    "eastmoney": 12.0,
}
MAX_CODES_PER_REQUEST = 100
MIN_COVERAGE = 0.5
SPOT_CACHE_MAX_AGE_SEC = 300
SPOT_SINA_TOTAL_TIMEOUT_SEC = 165.0
_QUOTE_OPEN = wall_time(9, 15)
_MORNING_CLOSE = wall_time(11, 30)
_AFTERNOON_OPEN = wall_time(13)

# Major indices
MAJOR_INDICES = [
    ("sh000001", "上证指数"),
    ("sz399001", "深证成指"),
    ("sz399006", "创业板指"),
]


class DataErrorCode:
    DATA_TIMEOUT = "DATA_TIMEOUT"
    DATA_DECODE_ERROR = "DATA_DECODE_ERROR"
    DATA_EMPTY = "DATA_EMPTY"
    DATA_UPSTREAM_BLOCKED = "DATA_UPSTREAM_BLOCKED"
    INVALID_INPUT = "INVALID_INPUT"
    ALL_BREAKERS_OPEN = "ALL_BREAKERS_OPEN"
    LOW_COVERAGE = "LOW_COVERAGE"
    STALE_EXPIRED = "STALE_EXPIRED"


@dataclass
class ProviderResult:
    """Unified return type for all data provider methods.

    data types per method:
      - fetch_hist       → pd.DataFrame
      - fetch_intraday_minute → pd.DataFrame
      - get_spot_snapshot → pd.DataFrame
      - get_index_data   → list[dict]  ({name, close, change_pct})
      - get_stock_t1     → dict[str, dict]  ({code: {close, change_pct, volume}})
      - get_market_snapshot → list[dict]  (per-stock snapshot dicts)
      - get_gem_anchor_weights → dict  (schema-2 GEM anchor weight payload)
    """
    ok: bool
    data: Any
    provider: str
    error_code: str = ""
    error_message: str = ""
    as_of: str = ""  # Realtime: oldest contributing source clock. Daily: latest session.
    stale: bool = False
    granularity: str = ""  # "realtime" | "daily"
    partial: bool = False  # Some received spot identities were excluded by the provider.
    universe: dict[str, str] | None = None  # Identity data from a completed full scan.
    universe_updated_at: str = ""


class _SinaRows(list):
    def __init__(self, rows: list[dict], complete: bool):
        super().__init__(rows)
        self.complete = complete


def _validate_code(code: str) -> bool:
    return isinstance(code, str) and _CODE_RE.fullmatch(code) is not None


def _exchange_prefixed_symbol(symbol: str) -> str:
    return exchange_prefix(symbol) + symbol


def _sanitize_error(e: Exception) -> str:
    msg = str(e)
    msg = "".join(c for c in msg if c.isprintable())
    msg = _SENSITIVE_RE.sub("[REDACTED]", msg)
    msg = re.sub(r"https?://\S+", "[URL]", msg)
    msg = re.sub(r"/[\w/.+-]{10,}", "[PATH]", msg)
    return msg[:100]


def _normalize_error_code(exc: Exception) -> str:
    txt = str(exc).lower()
    if isinstance(exc, TimeoutError) or "timeout" in txt:
        return DataErrorCode.DATA_TIMEOUT
    if "decode" in txt or "json" in txt or "character" in txt:
        return DataErrorCode.DATA_DECODE_ERROR
    if "forbidden" in txt or "429" in txt or "blocked" in txt:
        return DataErrorCode.DATA_UPSTREAM_BLOCKED
    return DataErrorCode.DATA_EMPTY


def _filter_hist_dates(df: pd.DataFrame, start: pd.Timestamp, cutoff: PITCutoff) -> pd.DataFrame:
    days = df["date"].map(lambda value: daily_session_at_cutoff(value, cutoff))
    dates = pd.to_datetime(days, errors="coerce")
    selected = df.assign(date=dates).loc[dates.ge(start)]
    fields = [name for name in DAILY_FIELDS if name in selected]
    return unique_rows(selected, "date", fields).sort_values("date").reset_index(drop=True)


def _to_float(value: Any, default: float | None = 0.0) -> float | None:
    if pd.api.types.is_bool(value):
        return default
    return float_or(value, default)


def _sina_quote_time(row: Any) -> datetime | None:
    def present_fields(names):
        for field in names:
            value = row.get(field)
            if isinstance(value, str) and not value.strip():
                continue
            if not pd.api.types.is_scalar(value) or not pd.isna(value):
                yield value

    days = {session_date(value) for value in present_fields(("trade_date", "date", "交易日期", "日期"))}
    if None in days or len(days) > 1:
        return None
    day = next(iter(days), None)
    stamps = set()
    for value in present_fields(("quote_time", "quote_time_raw", "datetime", "update_time", "ticktime", "time", "时间")):
        stamp = market_timestamp(value)
        if stamp is None and day is not None and isinstance(value, (str, wall_time)):
            stamp = market_timestamp(f"{day}T{str(value).strip()}")
        if stamp is None or (day is not None and stamp.date() != day):
            return None
        stamps.add(stamp)
    return next(iter(stamps)) if len(stamps) == 1 else None


def _valid_quote_price(value: Any) -> bool:
    price = _to_float(value)
    return math.isfinite(price) and price > 0


def is_fresh_quote_time(
    value: object, checked: datetime | PITCutoff, *, session_anchor: bool = False,
) -> bool:
    """Validate source time when consumed. Session summaries may use the closing tick."""
    cutoff = checked if isinstance(checked, PITCutoff) else PITCutoff(checked)
    day = cutoff.checked_at.date()
    if not is_cn_trading_day(day):
        return False
    reference = cutoff.checked_at
    if session_anchor:
        clock = reference.time()
        if _MORNING_CLOSE <= clock < _AFTERNOON_OPEN:
            reference = datetime.combine(day, _MORNING_CLOSE, MARKET_TZ)
        elif clock >= MARKET_CLOSE:
            stamp = timestamp_at_cutoff(value, cutoff)
            start, end = closing_quote_bounds(day)
            return stamp is not None and start <= stamp <= end
    stamp = timestamp_at_cutoff(value, cutoff, after=reference - timedelta(seconds=SPOT_CACHE_MAX_AGE_SEC))
    return stamp is not None and stamp <= reference and stamp.date() == day and stamp.time() >= _QUOTE_OPEN


def _select_snapshot_rows(
    rows: List[dict], price_field: str, identity_field: str,
) -> tuple[List[dict], bool, str, bool]:
    cutoff = PITCutoff(datetime.now(MARKET_TZ))
    keyed = {}
    for row in rows:
        key = row[identity_field]
        prior = keyed.setdefault(key, row)
        if prior != row:
            keyed[key] = None
    fresh, stale = [], []
    fresh_times, stale_times = [], []
    for row in keyed.values():
        if row is None or not _valid_quote_price(row.get(price_field)):
            continue
        raw = row.get("quote_time")
        stamp = timestamp_at_cutoff(raw, cutoff)
        if raw is not None and stamp is None:
            continue
        if stamp is not None:
            row = {**row, "quote_time": stamp.isoformat()}
        if stamp is not None and is_fresh_quote_time(stamp, cutoff, session_anchor=True):
            fresh.append(row)
            fresh_times.append(stamp)
        else:
            stale.append(row)
            if stamp is not None:
                stale_times.append(stamp)
    if fresh:
        return fresh, False, min(fresh_times).isoformat(), len(fresh) < len(keyed)
    as_of = min(stale_times).isoformat() if stale_times and len(stale_times) == len(stale) else ""
    return stale, True, as_of, len(stale) < len(keyed)


def _normalize_sina_hqnode_item(
    item: Any,
    *,
    include_spot_fields: bool = False,
) -> Optional[Dict[str, Any]]:
    """Normalize one HQNode row while preserving the default row contract."""
    if not isinstance(item, dict):
        return None

    code = str(item.get("code") or "").strip()
    name = str(item.get("name") or "").strip()
    if not _validate_code(code):
        return None

    symbol = _exchange_prefixed_symbol(code)

    amount = finite_number(item.get("amount"))
    amount_yi = amount / 1e8 if amount is not None and amount >= 0 else None
    normalized: Dict[str, Any] = {
        "code": code,
        "name": name,
        "symbol": symbol[:2].upper() + code,
        "latest_price": _to_float(item.get("trade")),
        "change_pct": finite_number(item.get("changepercent")),
        "turnover_rate": _to_float(item.get("turnoverratio")),
        "float_cap": max(_to_float(item.get("nmc")) / 10000.0, 0.0),
        "turnover_amount": amount_yi if include_spot_fields else (amount_yi or 0.0),
        "volume_ratio": 0.0,
    }
    if quote_time := _sina_quote_time(item):
        normalized["quote_time"] = quote_time.isoformat()
    if include_spot_fields:
        normalized["volume_lots"] = max(
            _to_float(item.get("volume")) / SHARES_PER_LOT,
            0.0,
        )
        normalized["open_price"] = max(_to_float(item.get("open")), 0.0)
    return normalized


def _call_with_retry(fn: Callable[[], Any], retries: int = 3) -> Any:
    last = None
    outer_deadline = 0.0
    if threading.current_thread() is threading.main_thread() and hasattr(signal, "getitimer"):
        try:
            alarm_delay, _alarm_interval = signal.getitimer(signal.ITIMER_REAL)
            if alarm_delay > 0:
                outer_deadline = time.monotonic() + alarm_delay
        except (AttributeError, ValueError):
            pass

    for i in range(retries):
        if outer_deadline and time.monotonic() >= outer_deadline:
            raise TimeoutError("provider call exceeded caller deadline") from last
        try:
            time.sleep(random.uniform(0.3, 1.0))
            return fn()
        except TimeoutError:
            # A caller's SIGALRM budget must survive both direct and wrapped timeouts.
            raise
        except Exception as e:
            last = e
            if outer_deadline and time.monotonic() >= outer_deadline:
                raise TimeoutError("provider call exceeded caller deadline") from e
            sleep_seconds = (2 ** i) + random.uniform(0, 0.5)
            if outer_deadline:
                sleep_seconds = min(sleep_seconds, max(0.0, outer_deadline - time.monotonic()))
            if sleep_seconds > 0:
                time.sleep(sleep_seconds)
    raise last if last else RuntimeError("unknown data error")


def _call_with_timeout(label: str, timeout_seconds: float, fn: Callable[[], Any]) -> Any:
    """Bound blocking provider calls while preserving any existing alarm."""
    timeout_seconds = float(timeout_seconds or 0)
    if timeout_seconds <= 0:
        return fn()
    if threading.current_thread() is not threading.main_thread() or not hasattr(signal, "SIGALRM"):
        executor = _ThreadPoolExecutor(max_workers=1, thread_name_prefix="provider-timeout")
        try:
            future = executor.submit(fn)
            if _wait_futures((future,), timeout=timeout_seconds).not_done:
                raise TimeoutError(f"{label} timed out after {timeout_seconds:.1f}s")
            return future.result()
        finally:
            executor.shutdown(wait=False, cancel_futures=True)

    try:
        previous_handler = signal.getsignal(signal.SIGALRM)
        previous_timer = signal.getitimer(signal.ITIMER_REAL)
    except (AttributeError, ValueError):
        return fn()

    started = time.monotonic()

    def _raise_timeout(_signum, _frame):
        raise TimeoutError(f"{label} timed out after {timeout_seconds:.1f}s")

    try:
        signal.signal(signal.SIGALRM, _raise_timeout)
        signal.setitimer(signal.ITIMER_REAL, timeout_seconds)
        return fn()
    finally:
        elapsed = time.monotonic() - started
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        previous_delay, previous_interval = previous_timer
        if previous_delay > 0:
            remaining = max(0.001, previous_delay - elapsed)
            signal.setitimer(signal.ITIMER_REAL, remaining, previous_interval)


class CircuitBreaker:
    def __init__(self, failure_threshold: int = 3, recovery_seconds: int = 60):
        self.failure_threshold = max(1, failure_threshold)
        self.recovery_seconds = max(1, recovery_seconds)
        self.fail_count = 0
        self.open_until = 0.0

    def allow(self) -> bool:
        return time.time() >= self.open_until

    def on_success(self):
        self.fail_count = 0
        self.open_until = 0.0

    def on_failure(self):
        self.fail_count += 1
        if self.fail_count >= self.failure_threshold:
            self.open_until = time.time() + self.recovery_seconds


class DataProviderManager:
    """Unified data provider with circuit breakers keyed by (method, provider)."""

    def __init__(
        self,
        primary: str = "sina",
        fallback: str = "eastmoney",
        failure_threshold: int = 3,
        recovery_seconds: int = 60,
    ):
        self.primary = primary
        self.fallback = fallback
        self._ft = failure_threshold
        self._rs = recovery_seconds
        self._breakers: Dict[tuple, CircuitBreaker] = {}
        self._spot_cache: tuple[float, ProviderResult] | None = None

    def _breaker(self, method: str, provider: str) -> CircuitBreaker:
        key = (method, provider)
        if key not in self._breakers:
            self._breakers[key] = CircuitBreaker(self._ft, self._rs)
        return self._breakers[key]

    def _fetch_hist_sina(self, symbol: str, adjust: str = "qfq") -> pd.DataFrame:
        df = _call_with_retry(
            lambda: ak.stock_zh_a_daily(symbol=_exchange_prefixed_symbol(symbol), adjust=adjust),
            retries=3,
        )
        return normalize_daily_frame(df, "sina")

    def _fetch_hist_eastmoney(self, symbol: str, start: str, end: str, adjust: str = "qfq") -> pd.DataFrame:
        # The AkShare adapter replaces the response code with the request code and truncates the timestamp.
        market = "1" if _exchange_prefixed_symbol(symbol).startswith("sh") else "0"
        params = {
            "fields1": "f1,f2,f3,f4,f5,f6", "fields2": ",".join(_EASTMONEY_DAILY_FIELDS),
            "ut": "7eea3edcaed734bea9cbfc24409ed989", "klt": "101", "fqt": "0" if adjust == "" else "1",
            "secid": f"{market}.{symbol}", "beg": start, "end": end,
        }
        reply = _call_with_retry(
            lambda: requests.get(EASTMONEY_KLINE_URL, params=params,
                                 timeout=FETCH_HIST_PROVIDER_TIMEOUT_SEC["eastmoney"]).json(),
            retries=3,
        )
        data = reply.get("data") if isinstance(reply, dict) else None
        if not isinstance(data, dict) or data.get("code") != symbol or str(data.get("market", market)) != market:
            return pd.DataFrame()
        bars = data.get("klines")
        if not isinstance(bars, list):
            return pd.DataFrame()
        fields = list(_EASTMONEY_DAILY_FIELDS.values())
        cells = (line.split(",") for line in bars if isinstance(line, str))
        df = pd.DataFrame((row for row in cells if len(row) == len(fields)), columns=fields)
        for field in ("成交额", "振幅", "涨跌额"):
            df[field] = numeric_column(df[field])
        return normalize_daily_frame(df.assign(股票代码=symbol), "eastmoney")

    def _fetch_hist_tencent(self, symbol: str, start: str, end: str, adjust: str = "qfq") -> pd.DataFrame:
        ts_start = pd.Timestamp(start)
        ts_end = pd.Timestamp(end)
        kline_count = max(80, min(500, (ts_end - ts_start).days + 30))
        qt_symbol = _exchange_prefixed_symbol(symbol)
        params = {"param": f"{qt_symbol},day,,{ts_end:%Y-%m-%d},{kline_count},{adjust}"}
        response = httpx.get(
            TENCENT_KLINE_URL,
            params=params,
            timeout=httpx.Timeout(connect=3.0, read=8.0, write=3.0, pool=3.0),
            headers={"User-Agent": "Mozilla/5.0"},
        )
        response.raise_for_status()
        payload = response.json()
        data = payload.get("data") if isinstance(payload, dict) else {}
        node = data.get(qt_symbol) if isinstance(data, dict) else {}
        series = f"{adjust}day"
        rows = node.get(series) if isinstance(node, dict) else None
        if not isinstance(rows, list) or not rows:
            raise ValueError(f"empty Tencent {series}")

        normalized_rows = [row[:6] for row in rows if isinstance(row, list) and len(row) >= 6]
        df = pd.DataFrame(normalized_rows, columns=["date", "open", "close", "high", "low", "volume"])
        return normalize_daily_frame(df, "tencent")

    def fetch_hist(self, symbol: str, start: str, end: str, adjust: str = "qfq") -> ProviderResult:
        """Fetch daily prices from Tencent, Sina, or Eastmoney with one adjustment basis."""
        if not _validate_code(symbol):
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"invalid symbol: {symbol}",
            )
        if adjust not in ("qfq", ""):
            return ProviderResult(
                ok=False, data=None, provider="none", error_code=DataErrorCode.INVALID_INPUT,
                error_message="unsupported history adjustment",
            )
        start_day = market_day(start)
        end_label = session_date(end)
        requested = market_timestamp(end) if end_label is None else (
            pd.Timestamp(datetime.combine(end_label, wall_time.max, MARKET_TZ)) + pd.Timedelta(nanoseconds=999)
        )
        if start_day is None or requested is None:
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"invalid date: {start}/{end}",
            )
        cutoff = PITCutoff(datetime.now(MARKET_TZ), requested)
        end_day = last_closed_day(cutoff)
        if start_day > end_day:
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"start > end: {start} > {end}",
            )

        err = ProviderResult(
            ok=False, data=None, provider="none",
            error_code=DataErrorCode.ALL_BREAKERS_OPEN,
            error_message="all providers circuit-broken",
        )
        chain = tuple(dict.fromkeys(filter(None, ("tencent", self.primary, self.fallback))))
        method = "fetch_hist_unadjusted" if adjust == "" else "fetch_hist"
        adjustment = {"adjust": ""} if adjust == "" else {}
        fetchers = {
            "tencent": lambda: self._fetch_hist_tencent(symbol, start_day.isoformat(), end_day.isoformat(), **adjustment),
            "sina": lambda: self._fetch_hist_sina(symbol, **adjustment),
            "eastmoney": lambda: self._fetch_hist_eastmoney(symbol, f"{start_day:%Y%m%d}", f"{end_day:%Y%m%d}", **adjustment),
        }
        for provider in chain:
            br = self._breaker(method, provider)
            if not br.allow():
                continue
            t0 = time.monotonic()
            try:
                if provider not in fetchers:
                    raise ValueError(f"unsupported fetch_hist provider: {provider}")
                df = _call_with_timeout(
                    f"fetch_hist.{provider}.{symbol}",
                    FETCH_HIST_PROVIDER_TIMEOUT_SEC.get(provider, 12.0),
                    fetchers[provider],
                )
                if df is None or df.empty:
                    raise ValueError("empty daily dataframe")
                if "date" not in df:
                    raise ValueError("missing daily dates")
                df = _filter_hist_dates(df, pd.Timestamp(start_day), cutoff)
                if df.empty:
                    raise ValueError("empty dataframe after filtering")

                br.on_success()
                elapsed = (time.monotonic() - t0) * 1000
                logger.info(
                    "DP|fetch_hist|provider=%s|symbol=%s|rows=%d|elapsed=%.0fms",
                    provider, symbol, len(df), elapsed,
                )
                return ProviderResult(
                    ok=True, data=df, provider=provider,
                    as_of=df["date"].iat[-1].date().isoformat(), granularity="daily",
                )
            except Exception as e:
                br.on_failure()
                code = _normalize_error_code(e)
                err = ProviderResult(
                    ok=False, data=None, provider=provider,
                    error_code=code, error_message=_sanitize_error(e),
                )
                elapsed = (time.monotonic() - t0) * 1000
                log_fn = logger.warning if provider == chain[-1] else logger.info
                log_fn(
                    "DP|fetch_hist|provider=%s|symbol=%s|error=%s|elapsed=%.0fms",
                    provider, symbol, code, elapsed,
                )
        return err

    def _fetch_intraday_minute_sina(
        self,
        symbol: str,
        period: str = "60",
        adjust: str = "qfq",
    ) -> pd.DataFrame:
        return _call_with_retry(
            lambda: ak.stock_zh_a_minute(
                symbol=_exchange_prefixed_symbol(symbol),
                period=str(period),
                adjust=adjust,
            ),
            retries=2,
        )

    def fetch_intraday_minute(
        self,
        symbol: str,
        period: str = "60",
        adjust: str = "qfq",
    ) -> ProviderResult:
        """Fetch minute bars for optional report evidence."""
        period = str(period)
        if not _validate_code(symbol):
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"invalid symbol: {symbol}",
            )
        if period not in {"1", "5", "15", "30", "60"}:
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"invalid period: {period}",
            )

        provider = "sina_minute"
        br = self._breaker(f"fetch_intraday_minute_{period}", provider)
        if not br.allow():
            return ProviderResult(
                ok=False, data=None, provider=provider,
                error_code=DataErrorCode.ALL_BREAKERS_OPEN,
                error_message=f"{provider} circuit-broken",
                granularity=f"{period}m",
            )

        t0 = time.monotonic()
        try:
            df = self._fetch_intraday_minute_sina(symbol, period=period, adjust=adjust)
            if df is None or df.empty:
                raise ValueError("empty minute dataframe")
            br.on_success()
            elapsed = (time.monotonic() - t0) * 1000
            logger.info(
                "DP|fetch_intraday_minute|provider=%s|symbol=%s|period=%s|rows=%d|elapsed=%.0fms",
                provider, symbol, period, len(df), elapsed,
            )
            return ProviderResult(
                ok=True, data=df, provider=provider,
                granularity=f"{period}m",
            )
        except Exception as e:
            br.on_failure()
            code = _normalize_error_code(e)
            elapsed = (time.monotonic() - t0) * 1000
            logger.warning(
                "DP|fetch_intraday_minute|provider=%s|symbol=%s|period=%s|error=%s|elapsed=%.0fms",
                provider, symbol, period, code, elapsed,
            )
            return ProviderResult(
                ok=False, data=None, provider=provider,
                error_code=code, error_message=_sanitize_error(e),
                granularity=f"{period}m",
            )

    def get_spot_snapshot(self) -> ProviderResult:
        """Full A-share realtime snapshot. Primary: Sina. Fallback: stale cache.

        Returns ProviderResult with data=pd.DataFrame.
        """
        t0 = time.monotonic()
        br = self._breaker("get_spot_snapshot", "sina")
        if br.allow():
            try:
                scanned = self._fetch_sina_hqnode(include_spot_fields=True)
                scanned_at = datetime.now(MARKET_TZ)
                rows, stale, as_of, partial = _select_snapshot_rows(
                    [row for row in scanned if is_a_share(row["code"])], "latest_price", "code",
                )
                df = pd.DataFrame(
                    {
                        "代码": row.get("code"),
                        "名称": row.get("name"),
                        "最新价": row.get("latest_price"),
                        "涨跌幅": row.get("change_pct"),
                        "换手率": row.get("turnover_rate"),
                        "流通市值": row.get("float_cap"),
                        "成交额": row.get("turnover_amount"),
                        "成交量": row.get("volume_lots"),
                        "今开": row.get("open_price"),
                        "quote_time": row.get("quote_time"),
                    }
                    for row in rows
                )
                if not df.empty:
                    br.on_success()
                    universe = None
                    if getattr(scanned, "complete", False):
                        universe = {}
                        for row in scanned:
                            code, name = row["code"], row["name"]
                            if is_a_share(code) and (not name or universe.setdefault(code, name) != name):
                                universe = None
                                break
                    result = ProviderResult(
                        ok=True, data=df, provider="sina",
                        as_of=as_of, stale=stale, granularity="realtime", partial=partial,
                        universe=universe, universe_updated_at=scanned_at.isoformat() if universe else "",
                    )
                    if not stale:
                        self._spot_cache = time.monotonic(), result
                    elapsed = (time.monotonic() - t0) * 1000
                    logger.info(
                        "DP|get_spot_snapshot|provider=sina|rows=%d|stale=%s|elapsed=%.0fms",
                        len(df), stale, elapsed,
                    )
                    return result
                raise ValueError("empty spot snapshot")
            except Exception as e:
                br.on_failure()
                logger.warning(
                    "DP|get_spot_snapshot|provider=sina|error=%s",
                    _sanitize_error(e),
                )

        # Fallback: stale cache
        cached = self._spot_cache
        if cached is not None:
            cached_at, result = cached
            age = time.monotonic() - cached_at
            if 0 <= age < SPOT_CACHE_MAX_AGE_SEC:
                logger.info(
                    "DP|get_spot_snapshot|provider=cache|stale=True|age=%.0fs",
                    age,
                )
                return replace(result, provider="cache", stale=True)
            logger.warning(
                "DP|get_spot_snapshot|cache_expired|age=%.0fs|max=%d",
                age, SPOT_CACHE_MAX_AGE_SEC,
            )
            return ProviderResult(
                ok=False, data=None, provider="cache",
                error_code=DataErrorCode.STALE_EXPIRED,
                error_message=f"cache expired: age={age:.0f}s",
                stale=True,
            )

        return ProviderResult(
            ok=False, data=None, provider="none",
            error_code=DataErrorCode.DATA_EMPTY,
            error_message="no spot data and no cache",
        )

    def get_index_data(self) -> ProviderResult:
        """Major index quotes. Primary: Sina spot. Fallback: Sina index daily latest.

        Returns ProviderResult with data=list[dict] ({name, close, change_pct}).
        """
        t0 = time.monotonic()
        br = self._breaker("get_index_data", "sina_spot")
        if br.allow():
            try:
                df = _call_with_retry(
                    lambda: ak.stock_zh_index_spot_sina(), retries=2
                )
                if df is not None and not df.empty:
                    indices, stale, as_of, _ = _select_snapshot_rows(self._parse_index_spot(df), "close", "name")
                    if indices:
                        br.on_success()
                        elapsed = (time.monotonic() - t0) * 1000
                        logger.info(
                            "DP|get_index_data|provider=sina_spot|count=%d|stale=%s|elapsed=%.0fms",
                            len(indices), stale, elapsed,
                        )
                        return ProviderResult(
                            ok=True, data=indices, provider="sina_spot",
                            as_of=as_of, stale=stale, granularity="realtime",
                        )
                raise ValueError("no matching indices in spot data")
            except Exception as e:
                br.on_failure()
                logger.warning(
                    "DP|get_index_data|provider=sina_spot|error=%s",
                    _sanitize_error(e),
                )

        # Fallback: Sina index daily (latest day)
        br2 = self._breaker("get_index_data", "sina_daily")
        if br2.allow():
            try:
                indices = []
                cutoff = PITCutoff(datetime.now(MARKET_TZ))
                for symbol, name in MAJOR_INDICES:
                    try:
                        df = _call_with_retry(
                            lambda s=symbol: ak.stock_zh_index_daily(symbol=s),
                            retries=2,
                        )
                        df = normalize_daily_frame(df, "sina_index")
                        if not df.empty:
                            df = _filter_hist_dates(df, pd.Timestamp.min, cutoff)
                        if not df.empty:
                            row = df.iloc[-1]
                            open_val = _to_float(row.get("open", 0))
                            close_val = _to_float(row.get("close"))
                            if not _valid_quote_price(close_val):
                                continue
                            pct = round((close_val - open_val) / open_val * 100, 2) if _valid_quote_price(open_val) else 0
                            indices.append({
                                "name": name,
                                "close": close_val,
                                "change_pct": pct,
                            })
                    except Exception:
                        pass
                if indices:
                    br2.on_success()
                    elapsed = (time.monotonic() - t0) * 1000
                    logger.info(
                        "DP|get_index_data|provider=sina_daily|count=%d|stale=True|elapsed=%.0fms",
                        len(indices), elapsed,
                    )
                    return ProviderResult(
                        ok=True, data=indices, provider="sina_daily",
                        stale=True, granularity="daily",
                    )
                raise ValueError("no index daily data")
            except Exception as e:
                br2.on_failure()
                logger.warning(
                    "DP|get_index_data|provider=sina_daily|error=%s",
                    _sanitize_error(e),
                )

        return ProviderResult(
            ok=False, data=None, provider="none",
            error_code=DataErrorCode.DATA_EMPTY,
            error_message="all index sources failed",
        )

    def _parse_index_spot(self, df: pd.DataFrame) -> List[dict]:
        schema = {"code": ("代码",), "close": ("最新价",), "change_pct": ("涨跌幅",)}
        columns = feed_columns(df, schema, ("code", "close"))
        if columns is None:
            return []
        names = dict(MAJOR_INDICES)
        indices = []
        for i, code in enumerate(df[columns["code"]]):
            name = names.get(str(code).strip())
            if name is None:
                continue
            row = df.iloc[i]
            index = {
                "name": name,
                "close": finite_number(row[columns["close"]]),
                "change_pct": finite_number(row.get(columns.get("change_pct"))),
            }
            if stamp := _sina_quote_time(row):
                index["quote_time"] = stamp.isoformat()
            indices.append(index)
        return indices

    def get_stock_t1(
        self,
        codes: List[str],
        date: str,
        deadline: float = 0,
        em_api_key: str = "",
    ) -> ProviderResult:
        """T+1 individual stock data via EM MCP. For review_boost only.

        Args:
            codes: list of 6-digit stock codes
            date: YYYY-MM-DD format
            deadline: monotonic deadline (<=0 = use GLOBAL_TIMEOUT_SEC)
            em_api_key: EM MCP API key (falls back to os.environ EM_API_KEY)

        Returns ProviderResult with data=dict[str, dict] ({code: {close, change_pct, volume}}).
        """
        try:
            trade_date = pd.Timestamp(date)
        except (ValueError, TypeError):
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"invalid date: {date}",
            )
        valid_codes = [c for c in codes if _validate_code(c)]
        if not valid_codes:
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message="no valid stock codes",
            )
        if len(valid_codes) > MAX_CODES_PER_REQUEST:
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"too many codes: {len(valid_codes)} > {MAX_CODES_PER_REQUEST}",
            )

        api_key = em_api_key.strip() if em_api_key else os.environ.get("EM_API_KEY", "").strip()
        if not api_key:
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.DATA_EMPTY,
                error_message="EM_API_KEY not set",
            )

        now = time.monotonic()
        effective_deadline = (
            min(deadline, now + GLOBAL_TIMEOUT_SEC) if deadline > 0
            else now + GLOBAL_TIMEOUT_SEC
        )

        t0 = now
        results: Dict[str, dict] = {}
        batch_size = 5
        date_cn = trade_date.strftime("%Y年%m月%d日")

        for i in range(0, len(valid_codes), batch_size):
            if time.monotonic() > effective_deadline - 30:
                logger.warning("DP|get_stock_t1|deadline_approaching|fetched=%d/%d", len(results), len(valid_codes))
                break

            batch = valid_codes[i : i + batch_size]
            codes_str = "、".join(batch)
            query = f"{date_cn} {codes_str} 的收盘价和涨跌幅"

            try:
                payload = {
                    "query": query,
                    "selectType": "个股",
                    "toolContext": {
                        "callId": str(uuid4()),
                        "userInfo": {"userId": api_key},
                    },
                }
                headers = {
                    "Content-Type": "application/json",
                    "em_api_key": api_key,
                }
                with httpx.Client(timeout=30.0) as client:
                    resp = client.post(EM_MCP_URL, headers=headers, json=payload)
                    resp.raise_for_status()
                    body = resp.json()

                # Parse structured response first, fallback to markdown
                data_node = body.get("data") if isinstance(body, dict) else None
                parsed = {}
                if isinstance(data_node, dict):
                    # Try allResults.result.dataList (structured)
                    all_results = data_node.get("allResults")
                    if isinstance(all_results, dict):
                        result_node = all_results.get("result", {})
                        if isinstance(result_node, dict):
                            data_list = result_node.get("dataList", [])
                            if isinstance(data_list, list):
                                parsed = self._parse_mcp_datalist(data_list, batch)
                    # Fallback to partialResults markdown
                    if not parsed:
                        partial = str(data_node.get("partialResults") or "")
                        if partial.strip():
                            parsed = self._parse_mcp_markdown(partial, batch, date)
                results.update(parsed)
            except Exception as e:
                logger.warning(
                    "DP|get_stock_t1|batch_error|batch=%s|error=%s",
                    codes_str, _sanitize_error(e),
                )

            time.sleep(random.uniform(0.5, 1.0))

        # Coverage check
        coverage = len(results) / len(valid_codes) if valid_codes else 0
        elapsed = (time.monotonic() - t0) * 1000
        logger.info(
            "DP|get_stock_t1|provider=em_mcp|coverage=%d/%d(%.0f%%)|elapsed=%.0fms",
            len(results), len(valid_codes), coverage * 100, elapsed,
        )

        if coverage < MIN_COVERAGE:
            return ProviderResult(
                ok=False, data=results, provider="em_mcp",
                error_code=DataErrorCode.LOW_COVERAGE,
                error_message=f"coverage {coverage:.0%} < {MIN_COVERAGE:.0%}",
                as_of=date, granularity="daily",
            )

        return ProviderResult(
            ok=True, data=results, provider="em_mcp",
            as_of=date, granularity="daily",
        )

    def _parse_mcp_datalist(
        self, data_list: list, expected_codes: List[str]
    ) -> Dict[str, dict]:
        """Parse EM MCP allResults.result.dataList (structured format).

        Key fields vary by query. Known patterns:
          - SECURITY_CODE: stock code
          - NEWEST_PRICE<140>{date}: close price for specific date
          - NEWEST_PRICE: latest price (fallback)
          - CHG: change percentage
        """
        results: Dict[str, dict] = {}

        for row in data_list:
            if not isinstance(row, dict):
                continue

            code = str(row.get("SECURITY_CODE", "")).strip()
            if not code or not _CODE_RE.match(code) or code not in expected_codes:
                continue

            # Extract close price — prefer date-specific key
            close_val = None
            for k, v in row.items():
                if k.startswith("NEWEST_PRICE<") and v is not None:
                    close_val = _to_float(str(v).replace(",", ""), None)
                    if close_val is not None:
                        break
            if close_val is None:
                close_val = _to_float(str(row.get("NEWEST_PRICE", "")).replace(",", ""), None)

            # Extract change pct
            pct_val = None
            chg = row.get("CHG")
            if chg is not None:
                pct_val = _to_float(str(chg).replace(",", "").replace("%", ""), None)

            if close_val is not None and pct_val is not None:
                results[code] = {
                    "close": close_val,
                    "change_pct": pct_val,
                    "volume": 0.0,
                }
        return results

    def _parse_mcp_markdown(
        self, markdown: str, expected_codes: List[str], expected_date: str
    ) -> Dict[str, dict]:
        """Parse EM MCP partialResults markdown table.

        Table has variable columns. We look for:
          - 代码 column for stock code
          - 收盘价 column (preferably with date) for close
          - 涨跌幅 column (preferably with date) for change_pct
        """
        results: Dict[str, dict] = {}
        lines = [l.strip() for l in markdown.strip().split("\n") if l.strip()]
        if len(lines) < 3:
            return results

        # Parse header
        header_cells = [c.strip() for c in lines[0].split("|") if c.strip()]

        code_col = None
        close_col = None
        pct_col = None
        date_dot = expected_date.replace("-", ".")
        for i, h in enumerate(header_cells):
            if "代码" in h and code_col is None:
                code_col = i
            elif "收盘价" in h:
                close_col = i  # prefer date-specific if multiple
            elif "涨跌幅" in h and pct_col is None and date_dot in h:
                pct_col = i

        # Second pass for pct if no date-specific found
        if pct_col is None:
            for i, h in enumerate(header_cells):
                if "涨跌幅" in h:
                    pct_col = i
                    break

        if code_col is None:
            return results

        # Parse data rows (skip separator line)
        for line in lines[2:]:
            cells = [c.strip() for c in line.split("|") if c.strip()]
            if len(cells) <= max(filter(None, [code_col, close_col, pct_col]), default=0):
                continue

            code = cells[code_col].strip().replace(" ", "")
            if not _validate_code(code) or code not in expected_codes:
                continue

            close_val = None
            if close_col is not None and close_col < len(cells):
                close_val = _to_float(cells[close_col].replace(",", "").replace("元", ""), None)

            pct_val = None
            if pct_col is not None and pct_col < len(cells):
                pct_val = _to_float(cells[pct_col].replace(",", "").replace("%", ""), None)

            if close_val is not None and pct_val is not None:
                results[code] = {
                    "close": close_val,
                    "change_pct": pct_val,
                    "volume": 0.0,
                }

        return results

    def get_market_snapshot(self) -> ProviderResult:
        """Full A-share quantitative snapshot from Sina HQNode. For quant_herd.

        Returns ProviderResult with data=list[dict] (per-stock dicts).
        """
        t0 = time.monotonic()
        br = self._breaker("get_market_snapshot", "sina_hqnode")
        if not br.allow():
            return ProviderResult(
                ok=False, data=None, provider="sina_hqnode",
                error_code=DataErrorCode.ALL_BREAKERS_OPEN,
                error_message="sina_hqnode circuit-broken",
            )

        try:
            stocks, stale, as_of, _ = _select_snapshot_rows(
                [row for row in self._fetch_sina_hqnode() if is_a_share(row["code"])], "latest_price", "code",
            )
            if not stocks:
                raise ValueError("empty market snapshot")
            br.on_success()
            elapsed = (time.monotonic() - t0) * 1000
            logger.info(
                "DP|get_market_snapshot|provider=sina_hqnode|count=%d|stale=%s|elapsed=%.0fms",
                len(stocks), stale, elapsed,
            )
            return ProviderResult(
                ok=True, data=stocks, provider="sina_hqnode",
                as_of=as_of, stale=stale, granularity="realtime",
            )
        except Exception as e:
            br.on_failure()
            elapsed = (time.monotonic() - t0) * 1000
            logger.warning(
                "DP|get_market_snapshot|provider=sina_hqnode|error=%s|elapsed=%.0fms",
                _sanitize_error(e), elapsed,
            )
            return ProviderResult(
                ok=False, data=None, provider="sina_hqnode",
                error_code=_normalize_error_code(e),
                error_message=_sanitize_error(e),
            )

    def _fetch_sina_hqnode(
        self,
        *,
        include_spot_fields: bool = False,
    ) -> List[dict]:
        """Fetch Sina HQNode pages in parallel and tolerate isolated page failures."""
        deadline = time.monotonic() + SPOT_SINA_TOTAL_TIMEOUT_SEC
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Sina HQNode snapshot timed out after {SPOT_SINA_TOTAL_TIMEOUT_SEC:.0f}s"
            )
        headers = {
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://finance.sina.com.cn/",
        }

        def fetch_page(page: int) -> list:
            params = {
                "page": str(page),
                "num": "100",
                "sort": "symbol",
                "asc": "1",
                "node": "hs_a",
                "symbol": "",
                "_s_r_a": "init",
            }
            last_exc: Exception | None = None
            for i in range(3):
                try:
                    with httpx.Client(
                        timeout=httpx.Timeout(connect=3.0, read=10.0, write=3.0, pool=3.0),
                        headers=headers,
                    ) as client:
                        r = client.get(SINA_HQNODE_URL, params=params)
                        r.raise_for_status()
                        body = r.json()
                    if isinstance(body, list):
                        return body
                    if body is None:
                        return []
                    raise ValueError("Sina HQNode page is not a list")
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
                    if i + 1 < 3:
                        time.sleep(0.8 * (i + 1))
            assert last_exc is not None
            raise last_exc

        pages: dict[int, list] = {}
        page_count = 64
        with _ThreadPoolExecutor(max_workers=8) as pool:
            futures = {pool.submit(fetch_page, pg): pg for pg in range(1, page_count + 1)}
            for fut in _as_completed(futures):
                pg = futures[fut]
                try:
                    pages[pg] = fut.result()
                except Exception as exc:  # noqa: BLE001
                    logger.warning("sina_hqnode page %d failed: %s", pg, _sanitize_error(exc))

        out: List[dict] = []
        for page in sorted(pages):
            for item in pages[page]:
                normalized = _normalize_sina_hqnode_item(
                    item,
                    include_spot_fields=include_spot_fields,
                )
                if normalized is not None:
                    out.append(normalized)
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Sina HQNode snapshot timed out after {SPOT_SINA_TOTAL_TIMEOUT_SEC:.0f}s"
            )
        coverage = len({row["code"] for row in out})
        if coverage < 2500:
            raise ValueError(f"Sina HQNode universe too small: {coverage} codes")
        return _SinaRows(out, complete=len(pages) == page_count)

    def get_gem_anchor_weights(
        self,
        index_code: str = "399006",
        cache_path: Optional[Any] = None,
        ttl_days: int = 30,
        top_n: int = 30,
        logger: Optional[logging.Logger] = None,
        ak_module: Any = None,
        today: Any = None,
    ) -> ProviderResult:
        """Load the validated schema-2 GEM anchor payload."""
        t0 = time.monotonic()
        log = logger or globals()["logger"]
        try:
            from core.gem_anchor_weights import load_gem_anchor_weights

            if cache_path is None:
                cache_path = local_data_path("gem_anchor_weights.json")
            result = load_gem_anchor_weights(
                index_code=index_code,
                cache_path=cache_path,
                ttl_days=ttl_days,
                top_n=top_n,
                logger=logger,
                ak_module=ak_module,
                today=today,
            )
            elapsed = (time.monotonic() - t0) * 1000
            if result.ok:
                log.info(
                    "DP|get_gem_anchor_weights|provider=%s|stale=%s|as_of=%s|elapsed=%.0fms",
                    result.provider,
                    result.stale,
                    result.as_of,
                    elapsed,
                )
            else:
                log.warning(
                    "DP|get_gem_anchor_weights|provider=%s|error=%s|elapsed=%.0fms",
                    result.provider, result.error_message, elapsed,
                )
            return ProviderResult(
                ok=result.ok,
                data=result.data,
                provider=result.provider,
                error_code="" if result.ok else result.error_code,
                error_message="" if result.ok else result.error_message,
                as_of=result.as_of,
                stale=result.stale,
                granularity="daily",
            )
        except Exception as e:
            elapsed = (time.monotonic() - t0) * 1000
            err = _sanitize_error(e)
            log.warning(
                "DP|get_gem_anchor_weights|provider=gem_anchor_weights|error=%s|elapsed=%.0fms",
                err,
                elapsed,
            )
            return ProviderResult(
                ok=False,
                data=None,
                provider="gem_anchor_weights",
                error_code=_normalize_error_code(e),
                error_message=err,
                granularity="daily",
            )


_provider: Optional[DataProviderManager] = None


def get_provider() -> DataProviderManager:
    """Get or create the singleton DataProviderManager instance."""
    global _provider
    if _provider is None:
        _provider = DataProviderManager(
            primary="sina", fallback="eastmoney",
            failure_threshold=3, recovery_seconds=60,
        )
    return _provider
