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
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional
from uuid import uuid4

import akshare as ak
import httpx
import pandas as pd

from core.price_limit import _is_beijing_board
from utils import float_or, local_data_path

logger = logging.getLogger(__name__)

SINA_HQNODE_URL = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData"
EM_MCP_URL = "https://ai-saas.eastmoney.com/proxy/b/mcp/tool/selectSecurity"
TENCENT_KLINE_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
TENCENT_QUOTE_URL = "https://qt.gtimg.cn/q={symbols}"

_CODE_RE = re.compile(r"^[034689]\d{5}$")
_DATE_COL_NAMES = {"date", "日期"}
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
A_SHARE_SHARES_PER_LOT = 100.0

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
    as_of: str = ""
    stale: bool = False
    granularity: str = ""  # "realtime" | "daily"


def _validate_code(code: str) -> bool:
    return bool(_CODE_RE.match(code))


def _exchange_prefixed_symbol(symbol: str) -> str:
    if _is_beijing_board(symbol):
        return f"bj{symbol}"
    return ("sh" if symbol.startswith(("6", "9")) else "sz") + symbol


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


def _find_date_col(df: pd.DataFrame) -> Optional[str]:
    for col in df.columns:
        if str(col).lower() in _DATE_COL_NAMES:
            return col
    return None


def _filter_hist_dates(df: pd.DataFrame, date_col: str, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
    dates = pd.to_datetime(df[date_col])
    df[date_col] = dates
    return df.loc[(dates >= start) & (dates <= end)].reset_index(drop=True)


def _to_float(value: Any, default: float | None = 0.0) -> float | None:
    if isinstance(value, bool):
        return default
    return float_or(value, default)


def _normalize_sina_hqnode_item(
    item: Any,
    *,
    include_spot_fields: bool = False,
) -> Optional[Dict[str, Any]]:
    """Normalize one HQNode row while preserving the default row contract."""
    if not isinstance(item, dict):
        return None

    code = str(item.get("code") or "").strip()
    source_prefix = str(item.get("symbol") or "").strip().lower()[:2]
    name = str(item.get("name") or "").strip()
    if not code or len(code) != 6:
        return None

    symbol = _exchange_prefixed_symbol(code)
    if not symbol.startswith("bj") and source_prefix in {"sh", "sz", "bj"}:
        symbol = f"{source_prefix}{code}"

    normalized: Dict[str, Any] = {
        "code": code,
        "name": name,
        "symbol": symbol[:2].upper() + code,
        "latest_price": _to_float(item.get("trade")),
        "change_pct": _to_float(item.get("changepercent")),
        "turnover_rate": _to_float(item.get("turnoverratio")),
        "float_cap": max(_to_float(item.get("nmc")) / 10000.0, 0.0),
        "turnover_amount": max(_to_float(item.get("amount")) / 1e8, 0.0),
        "volume_ratio": 0.0,
    }
    if include_spot_fields:
        normalized["volume_lots"] = max(
            _to_float(item.get("volume")) / A_SHARE_SHARES_PER_LOT,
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


def _call_with_timeout(
    label: str, timeout_seconds: float, fn: Callable[[], Any], *, use_thread: bool = False,
) -> Any:
    """Bound blocking provider calls while preserving any existing alarm."""
    timeout_seconds = float(timeout_seconds or 0)
    if timeout_seconds <= 0:
        return fn()
    if use_thread or threading.current_thread() is not threading.main_thread() or not hasattr(signal, "SIGALRM"):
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
        self._spot_cache: Optional[pd.DataFrame] = None
        self._spot_cache_time: float = 0.0

    def _breaker(self, method: str, provider: str) -> CircuitBreaker:
        key = (method, provider)
        if key not in self._breakers:
            self._breakers[key] = CircuitBreaker(self._ft, self._rs)
        return self._breakers[key]

    def _fetch_hist_sina(self, symbol: str) -> pd.DataFrame:
        df = _call_with_retry(
            lambda: ak.stock_zh_a_daily(symbol=_exchange_prefixed_symbol(symbol), adjust="qfq"),
            retries=3,
        )
        if df is not None:
            df = df.copy()
            # Sina daily reports volume in shares and turnover as a fraction.
            if "volume" in df.columns:
                df["volume"] = pd.to_numeric(df["volume"], errors="coerce") / A_SHARE_SHARES_PER_LOT
            if "turnover" in df.columns:
                df["turnover"] = pd.to_numeric(df["turnover"], errors="coerce") * 100.0
        return df

    def _fetch_hist_eastmoney(self, symbol: str, start: str, end: str) -> pd.DataFrame:
        return _call_with_retry(
            lambda: ak.stock_zh_a_hist(
                symbol=symbol, start_date=start, end_date=end, adjust="qfq"
            ),
            retries=3,
        )

    def _fetch_hist_tencent(self, symbol: str, start: str, end: str) -> pd.DataFrame:
        ts_start = pd.Timestamp(start)
        ts_end = pd.Timestamp(end)
        kline_count = max(80, min(260, int((ts_end - ts_start).days) + 30))
        qt_symbol = _exchange_prefixed_symbol(symbol)
        params = {"param": f"{qt_symbol},day,,,{kline_count},qfq"}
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
        node = node if isinstance(node, dict) else {}
        rows = node.get("qfqday")
        used_day = not rows
        if used_day:
            rows = node.get("day")

        if not isinstance(rows, list):
            rows = []
        normalized_rows = [row[:6] for row in rows if isinstance(row, list) and len(row) >= 6]
        df = pd.DataFrame(normalized_rows, columns=["date", "open", "close", "high", "low", "volume"])
        df = _filter_hist_dates(df, "date", ts_start, ts_end)
        if used_day and (_is_beijing_board(symbol) or (len(df) < 5 and (ts_end - ts_start).days >= 30)):
            raise ValueError("incomplete Tencent unadjusted day history")
        if not normalized_rows:
            raise ValueError("empty Tencent daily history")
        for col in ("open", "close", "high", "low", "volume"):
            df[col] = pd.to_numeric(df[col], errors="coerce")
        return df

    def fetch_hist(self, symbol: str, start: str, end: str) -> ProviderResult:
        """Fetch daily K-lines, prioritizing Sina for Beijing and Tencent elsewhere.

        Returns ProviderResult with data=pd.DataFrame.
        """
        if not _validate_code(symbol):
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"invalid symbol: {symbol}",
            )
        try:
            ts_start, ts_end = pd.Timestamp(start), pd.Timestamp(end)
        except (ValueError, TypeError):
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"invalid date: {start}/{end}",
            )
        if ts_start > ts_end:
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
        if _is_beijing_board(symbol):
            chain = tuple(dict.fromkeys(filter(None, ("sina", self.primary, self.fallback, "tencent"))))
        else:
            chain = tuple(dict.fromkeys(filter(None, ("tencent", self.primary, self.fallback))))
        fetchers = {
            "tencent": lambda: self._fetch_hist_tencent(symbol, start, end),
            "sina": lambda: self._fetch_hist_sina(symbol),
            "eastmoney": lambda: self._fetch_hist_eastmoney(symbol, start, end),
        }
        for provider in chain:
            br = self._breaker("fetch_hist", provider)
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
                if provider == "sina" and df is not None and not df.empty:
                    date_col = _find_date_col(df)
                    if date_col is None:
                        raise ValueError(f"no date column in {list(df.columns)}")
                    df = _filter_hist_dates(df, date_col, ts_start, ts_end)
                if df is None or df.empty:
                    raise ValueError("empty dataframe after filtering")

                br.on_success()
                date_col = _find_date_col(df)
                if date_col:
                    actual_as_of = str(pd.to_datetime(df[date_col]).max().date())
                else:
                    actual_as_of = end
                elapsed = (time.monotonic() - t0) * 1000
                logger.info(
                    "DP|fetch_hist|provider=%s|symbol=%s|rows=%d|elapsed=%.0fms",
                    provider, symbol, len(df), elapsed,
                )
                return ProviderResult(
                    ok=True, data=df, provider=provider,
                    as_of=actual_as_of, granularity="daily",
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
                rows = self._fetch_sina_hqnode(include_spot_fields=True)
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
                    }
                    for row in rows
                )
                if df is not None and not df.empty:
                    br.on_success()
                    self._spot_cache = df
                    self._spot_cache_time = time.time()
                    elapsed = (time.monotonic() - t0) * 1000
                    logger.info(
                        "DP|get_spot_snapshot|provider=sina|rows=%d|elapsed=%.0fms",
                        len(df), elapsed,
                    )
                    return ProviderResult(
                        ok=True, data=df, provider="sina",
                        granularity="realtime",
                    )
                raise ValueError("empty spot snapshot")
            except Exception as e:
                br.on_failure()
                logger.warning(
                    "DP|get_spot_snapshot|provider=sina|error=%s",
                    _sanitize_error(e),
                )

        # Fallback: stale cache
        if self._spot_cache is not None:
            age = time.time() - self._spot_cache_time
            if age <= SPOT_CACHE_MAX_AGE_SEC:
                logger.info(
                    "DP|get_spot_snapshot|provider=cache|stale=True|age=%.0fs",
                    age,
                )
                return ProviderResult(
                    ok=True, data=self._spot_cache, provider="cache",
                    stale=True, granularity="realtime",
                )
            else:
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

    def _fetch_index_tencent(self) -> List[dict]:
        symbols = {f"s_{symbol}": name for symbol, name in MAJOR_INDICES}
        response = httpx.get(
            TENCENT_QUOTE_URL.format(symbols=",".join(symbols)),
            timeout=httpx.Timeout(connect=3.0, read=8.0, write=3.0, pool=3.0),
            headers={"User-Agent": "Mozilla/5.0"},
        )
        response.raise_for_status()
        indices = {}
        for line in response.content.decode("gb18030").splitlines():
            quote_id, sep, payload = line.strip().partition('="')
            name = symbols.get(quote_id.removeprefix("v_"))
            if not sep or name is None:
                continue
            fields = payload.split('"', 1)[0].split("~")
            if len(fields) < 6 or fields[1].strip() != name:
                continue
            close = _to_float(fields[3], None)
            change_pct = _to_float(fields[5], None)
            if close is None or not math.isfinite(close) or close <= 0:
                continue
            if change_pct is None or not math.isfinite(change_pct):
                continue
            indices[name] = {"name": name, "close": close, "change_pct": change_pct}
        if len(indices) != len(symbols):
            raise ValueError("incomplete Tencent index quotes")
        return [indices[name] for name in symbols.values()]

    def get_index_data(self) -> ProviderResult:
        """Major index quotes from Tencent spot, Sina spot, or Sina daily.

        Returns ProviderResult with data=list[dict] ({name, close, change_pct}).
        """
        t0 = time.monotonic()
        br = self._breaker("get_index_data", "tencent_spot")
        if br.allow():
            try:
                indices = self._fetch_index_tencent()
                br.on_success()
                elapsed = (time.monotonic() - t0) * 1000
                logger.info(
                    "DP|get_index_data|provider=tencent_spot|count=%d|elapsed=%.0fms",
                    len(indices), elapsed,
                )
                return ProviderResult(
                    ok=True, data=indices, provider="tencent_spot", granularity="realtime",
                )
            except Exception as e:
                br.on_failure()
                logger.warning(
                    "DP|get_index_data|provider=tencent_spot|error=%s",
                    _sanitize_error(e),
                )

        br = self._breaker("get_index_data", "sina_spot")
        if br.allow():
            try:
                df = _call_with_retry(
                    lambda: ak.stock_zh_index_spot_sina(), retries=2
                )
                if df is not None and not df.empty:
                    br.on_success()
                    indices = self._parse_index_spot(df)
                    if indices:
                        elapsed = (time.monotonic() - t0) * 1000
                        logger.info(
                            "DP|get_index_data|provider=sina_spot|count=%d|elapsed=%.0fms",
                            len(indices), elapsed,
                        )
                        return ProviderResult(
                            ok=True, data=indices, provider="sina_spot",
                            granularity="realtime",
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
                for symbol, name in MAJOR_INDICES:
                    try:
                        df = _call_with_retry(
                            lambda s=symbol: ak.stock_zh_index_daily(symbol=s),
                            retries=2,
                        )
                        if df is not None and not df.empty:
                            row = df.iloc[-1]
                            open_val = _to_float(row.get("open", 0))
                            close_val = _to_float(row.get("close", 0))
                            pct = round((close_val - open_val) / open_val * 100, 2) if open_val else 0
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
        codes = df.get("代码")
        if not isinstance(codes, pd.Series):
            return []
        names = dict(MAJOR_INDICES)
        prices, changes = df.get("最新价"), df.get("涨跌幅")
        prices = prices.array if isinstance(prices, pd.Series) else None
        changes = changes.array if isinstance(changes, pd.Series) else None
        indices = []
        for i, code in enumerate(codes.to_numpy()):
            name = names.get(str(code).strip())
            if name is None:
                continue
            price = prices[i] if prices is not None else 0
            change = changes[i] if changes is not None else 0
            if price is None or change is None or price is pd.NA or change is pd.NA:
                # pandas can infer a string row and convert its missing values to NaN.
                row = pd.Series(df.iloc[i:i + 1].to_numpy()[0], index=df.columns)
                price, change = row.get("最新价", 0), row.get("涨跌幅", 0)
            indices.append({
                "name": name,
                "close": _to_float(price),
                "change_pct": _to_float(change),
            })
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
            if not _CODE_RE.match(code) or code not in expected_codes:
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
            stocks = self._fetch_sina_hqnode()
            if not stocks:
                raise ValueError("empty market snapshot")
            br.on_success()
            elapsed = (time.monotonic() - t0) * 1000
            logger.info(
                "DP|get_market_snapshot|provider=sina_hqnode|count=%d|elapsed=%.0fms",
                len(stocks), elapsed,
            )
            return ProviderResult(
                ok=True, data=stocks, provider="sina_hqnode",
                granularity="realtime",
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
                    return body if isinstance(body, list) else []
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
                    if i + 1 < 3:
                        time.sleep(0.8 * (i + 1))
            assert last_exc is not None
            raise last_exc

        pages: dict[int, list] = {}
        with _ThreadPoolExecutor(max_workers=8) as pool:
            futures = {pool.submit(fetch_page, pg): pg for pg in range(1, 65)}
            for fut in _as_completed(futures):
                pg = futures[fut]
                try:
                    pages[pg] = fut.result()
                except Exception as exc:  # noqa: BLE001
                    logger.warning("sina_hqnode page %d failed: %s", pg, _sanitize_error(exc))
                    pages[pg] = []

        out: List[dict] = []
        seen: set = set()
        for page in sorted(pages):
            for item in pages[page]:
                normalized = _normalize_sina_hqnode_item(
                    item,
                    include_spot_fields=include_spot_fields,
                )
                if normalized is None or normalized["code"] in seen:
                    continue
                seen.add(normalized["code"])
                out.append(normalized)
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Sina HQNode snapshot timed out after {SPOT_SINA_TOTAL_TIMEOUT_SEC:.0f}s"
            )
        if len(out) < 2500:
            raise ValueError(f"Sina HQNode universe too small: {len(out)} rows")
        return out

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
