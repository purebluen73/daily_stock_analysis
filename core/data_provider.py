"""
[V10.0] Unified Data Provider — Single entry point for all stock data access.

All modules MUST use this module for data access. Never call akshare or
external APIs directly from business modules.

Methods:
  - get_spot_snapshot()       → full A-share realtime snapshot (Sina)
  - fetch_hist(symbol,s,e)    → K-line history (Sina primary → EM MCP fallback)
  - fetch_intraday_minute(symbol,period) → intraday minute bars (Sina)
  - get_index_data()          → major index quotes (Sina spot → Sina daily fallback)
  - get_stock_t1(codes,date)  → T+1 individual stock data (EM MCP)
  - get_market_snapshot()     → full A-share quantitative snapshot (Sina HQNode)
"""
import logging
import os
import random
import re
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor as _ThreadPoolExecutor
from concurrent.futures import as_completed as _as_completed
from concurrent.futures import TimeoutError as _FutureTimeoutError
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

import akshare as ak
import httpx
import pandas as pd

logger = logging.getLogger(__name__)

# ── Constants ──────────────────────────────────────────────────────────────
SINA_HQNODE_URL = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData"
EM_MCP_URL = "https://ai-saas.eastmoney.com/proxy/b/mcp/tool/selectSecurity"
TENCENT_KLINE_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"

# Validation
_CODE_RE = re.compile(r"^[034689]\d{5}$")
_DATE_COL_NAMES = {"date", "日期"}
_SENSITIVE_RE = re.compile(
    r"(token|key|password|secret|bearer|authorization|/root/|/home/|sk-)[\w=.-]*",
    re.I,
)

# Limits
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
INDEX_DAILY_MAX_AGE_SEC = 259200  # 3 days
A_SHARE_SHARES_PER_LOT = 100.0

# Major indices
MAJOR_INDICES = [
    ("sh000001", "上证指数"),
    ("sz399001", "深证成指"),
    ("sz399006", "创业板指"),
]


# ── Error Codes ────────────────────────────────────────────────────────────
class DataErrorCode:
    DATA_TIMEOUT = "DATA_TIMEOUT"
    DATA_DECODE_ERROR = "DATA_DECODE_ERROR"
    DATA_EMPTY = "DATA_EMPTY"
    DATA_UPSTREAM_BLOCKED = "DATA_UPSTREAM_BLOCKED"
    INVALID_INPUT = "INVALID_INPUT"
    ALL_BREAKERS_OPEN = "ALL_BREAKERS_OPEN"
    LOW_COVERAGE = "LOW_COVERAGE"
    STALE_EXPIRED = "STALE_EXPIRED"


# ── Result Container ──────────────────────────────────────────────────────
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


# ── Helpers ────────────────────────────────────────────────────────────────
def _validate_code(code: str) -> bool:
    return bool(_CODE_RE.match(code))


def _validate_date(date_str: str) -> bool:
    try:
        pd.Timestamp(date_str)
        return True
    except (ValueError, TypeError):
        return False


def _sanitize_error(e: Exception) -> str:
    msg = str(e)
    msg = "".join(c for c in msg if c.isprintable())
    msg = _SENSITIVE_RE.sub("[REDACTED]", msg)
    msg = re.sub(r"https?://\S+", "[URL]", msg)
    msg = re.sub(r"/[\w/.+-]{10,}", "[PATH]", msg)
    return msg[:100]


def _normalize_error_code(exc: Exception) -> str:
    txt = str(exc).lower()
    if "timeout" in txt:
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


def _to_float(val: Any) -> float:
    try:
        return float(val) if val is not None else 0.0
    except (ValueError, TypeError):
        return 0.0


def _normalize_sina_hqnode_item(
    item: Any,
    *,
    include_spot_fields: bool = False,
) -> Optional[Dict[str, Any]]:
    """Normalize one HQNode row while preserving the default row contract."""
    if not isinstance(item, dict):
        return None

    code = str(item.get("code") or "").strip()
    symbol_raw = str(item.get("symbol") or "").strip().lower()
    name = str(item.get("name") or "").strip()
    if not code or len(code) != 6:
        return None

    if symbol_raw.startswith("sh"):
        symbol = f"SH{code}"
    elif symbol_raw.startswith("sz"):
        symbol = f"SZ{code}"
    elif symbol_raw.startswith("bj"):
        symbol = f"BJ{code}"
    else:
        symbol = ("SH" if code.startswith(("6", "9")) else "SZ") + code

    normalized: Dict[str, Any] = {
        "code": code,
        "name": name,
        "symbol": symbol,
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
            # A TimeoutError can be raised by the caller's total source budget
            # (SIGALRM). Retrying here would swallow that one-shot deadline and
            # leave the next blocking request unbounded.
            raise
        except Exception as e:
            last = e
            # requests/urllib can wrap a SIGALRM TimeoutError as a generic
            # connection exception. The absolute deadline remains authoritative.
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
    if timeout_seconds <= 0 or not hasattr(signal, "SIGALRM"):
        return fn()
    if threading.current_thread() is not threading.main_thread():
        executor = _ThreadPoolExecutor(max_workers=1, thread_name_prefix="provider-timeout")
        future = executor.submit(fn)
        try:
            return future.result(timeout=timeout_seconds)
        except _FutureTimeoutError as exc:
            future.cancel()
            raise TimeoutError(f"{label} timed out after {timeout_seconds:.1f}s") from exc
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


# ── Circuit Breaker ────────────────────────────────────────────────────────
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


# ── Main Provider ──────────────────────────────────────────────────────────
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
        # Breakers keyed by (method, provider)
        self._breakers: Dict[tuple, CircuitBreaker] = {}
        # Spot snapshot cache
        self._spot_cache: Optional[pd.DataFrame] = None
        self._spot_cache_time: float = 0.0

    def _breaker(self, method: str, provider: str) -> CircuitBreaker:
        key = (method, provider)
        if key not in self._breakers:
            self._breakers[key] = CircuitBreaker(self._ft, self._rs)
        return self._breakers[key]

    # ── fetch_hist ─────────────────────────────────────────────────────
    def _fetch_hist_sina(self, symbol: str) -> pd.DataFrame:
        if symbol.startswith(("4", "8", "9")):
            pref = "bj"
        else:
            pref = "sh" if symbol.startswith("6") else "sz"
        df = _call_with_retry(
            lambda: ak.stock_zh_a_daily(symbol=f"{pref}{symbol}", adjust="qfq"),
            retries=3,
        )
        # Canonical hist volume unit is lots （手）, matching Tencent/EM
        # kline and the spot snapshot's volume_lots. AkShare's Sina daily
        # volume is in shares （股）; without this, intraday vol_ratio
        # (spot lots / hist MA) collapses by 100x whenever Tencent
        # kline fails and history falls back to Sina (2026-12-14).
        if df is not None and "volume" in df.columns:
            df = df.copy()
            df["volume"] = pd.to_numeric(df["volume"], errors="coerce") / A_SHARE_SHARES_PER_LOT
        return df

    def _fetch_hist_eastmoney(self, symbol: str, start: str, end: str) -> pd.DataFrame:
        return _call_with_retry(
            lambda: ak.stock_zh_a_hist(
                symbol=symbol, start_date=start, end_date=end, adjust="qfq"
            ),
            retries=3,
        )

    def _fetch_hist_tencent(self, symbol: str, start: str, end: str) -> pd.DataFrame:
        prefix = "sh" if symbol.startswith("6") else "sz"
        if symbol.startswith(("4", "8", "9")):
            prefix = "bj"

        ts_start = pd.Timestamp(start)
        ts_end = pd.Timestamp(end)
        kline_count = max(80, min(260, int((ts_end - ts_start).days) + 30))
        qt_symbol = f"{prefix}{symbol}"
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
        rows = node.get("qfqday") if isinstance(node, dict) else None
        if not isinstance(rows, list) or not rows:
            raise ValueError("empty Tencent qfqday")

        normalized_rows = [row[:6] for row in rows if isinstance(row, list) and len(row) >= 6]
        df = pd.DataFrame(normalized_rows, columns=["date", "open", "close", "high", "low", "volume"])
        if df.empty:
            raise ValueError("empty Tencent qfq dataframe")
        df["date"] = pd.to_datetime(df["date"])
        for col in ("open", "close", "high", "low", "volume"):
            df[col] = pd.to_numeric(df[col], errors="coerce")
        df = df.loc[(df["date"] >= ts_start) & (df["date"] <= ts_end)].reset_index(drop=True)
        return df

    def fetch_hist(self, symbol: str, start: str, end: str) -> ProviderResult:
        """Fetch K-line history. Primary: Tencent qfq daily. Fallback: Sina/EM.

        Returns ProviderResult with data=pd.DataFrame.
        """
        # Input validation
        if not _validate_code(symbol):
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"invalid symbol: {symbol}",
            )
        if not _validate_date(start) or not _validate_date(end):
            return ProviderResult(
                ok=False, data=None, provider="none",
                error_code=DataErrorCode.INVALID_INPUT,
                error_message=f"invalid date: {start}/{end}",
            )
        ts_start = pd.Timestamp(start)
        ts_end = pd.Timestamp(end)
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
        preferred_providers = ("tencent", self.primary, self.fallback)
        chain: List[str] = []
        for provider_name in preferred_providers:
            if provider_name and provider_name not in chain:
                chain.append(provider_name)
        for provider in chain:
            br = self._breaker("fetch_hist", provider)
            if not br.allow():
                continue
            t0 = time.monotonic()
            try:
                timeout_sec = FETCH_HIST_PROVIDER_TIMEOUT_SEC.get(provider, 12.0)
                if provider == "tencent":
                    df = _call_with_timeout(
                        f"fetch_hist.tencent.{symbol}",
                        timeout_sec,
                        lambda: self._fetch_hist_tencent(symbol, start, end),
                    )
                elif provider == "sina":
                    df = _call_with_timeout(
                        f"fetch_hist.sina.{symbol}",
                        timeout_sec,
                        lambda: self._fetch_hist_sina(symbol),
                    )
                    # Truncate Sina full history to [start, end]
                    if df is not None and not df.empty:
                        date_col = _find_date_col(df)
                        if date_col is None:
                            raise ValueError(f"no date column in {list(df.columns)}")
                        df[date_col] = pd.to_datetime(df[date_col])
                        df = df.loc[
                            (df[date_col] >= ts_start) & (df[date_col] <= ts_end)
                        ].reset_index(drop=True)
                elif provider == "eastmoney":
                    df = _call_with_timeout(
                        f"fetch_hist.eastmoney.{symbol}",
                        timeout_sec,
                        lambda: self._fetch_hist_eastmoney(symbol, start, end),
                    )
                else:
                    raise ValueError(f"unsupported fetch_hist provider: {provider}")

                if df is None or df.empty:
                    raise ValueError("empty dataframe after filtering")

                br.on_success()
                # as_of = actual max date in returned data
                date_col = _find_date_col(df)
                if date_col and not df.empty:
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

    # ── fetch_intraday_minute ──────────────────────────────────────────
    def _fetch_intraday_minute_sina(
        self,
        symbol: str,
        period: str = "60",
        adjust: str = "qfq",
    ) -> pd.DataFrame:
        pref = "sh" if symbol.startswith("6") else "sz"
        return _call_with_retry(
            lambda: ak.stock_zh_a_minute(
                symbol=f"{pref}{symbol}",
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
        """Fetch A-share intraday minute bars from the unified data provider.

        This is a non-blocking evidence source for report quality. Callers
        should treat failures as indicator-unavailable, not as stock rejection.
        """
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

    # ── get_spot_snapshot ──────────────────────────────────────────────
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
                else:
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

    # ── get_index_data ─────────────────────────────────────────────────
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
        """Extract major indices from ak.stock_zh_index_spot_sina() DataFrame."""
        result = []
        target_codes = {code for code, _ in MAJOR_INDICES}
        name_map = {code: name for code, name in MAJOR_INDICES}

        for _, row in df.iterrows():
            code = str(row.get("代码", "")).strip()
            if code in target_codes:
                result.append({
                    "name": name_map[code],
                    "close": _to_float(row.get("最新价", 0)),
                    "change_pct": _to_float(row.get("涨跌幅", 0)),
                })
        return result

    # ── get_stock_t1 ───────────────────────────────────────────────────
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
        # Input validation
        if not _validate_date(date):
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

        # Effective deadline
        now = time.monotonic()
        effective_deadline = (
            min(deadline, now + GLOBAL_TIMEOUT_SEC) if deadline > 0
            else now + GLOBAL_TIMEOUT_SEC
        )

        t0 = now
        results: Dict[str, dict] = {}
        batch_size = 5
        date_cn = pd.Timestamp(date).strftime("%Y年%m月%d日")

        for i in range(0, len(valid_codes), batch_size):
            if time.monotonic() > effective_deadline - 30:
                logger.warning("DP|get_stock_t1|deadline_approaching|fetched=%d/%d", len(results), len(valid_codes))
                break

            batch = valid_codes[i : i + batch_size]
            codes_str = "、".join(batch)
            query = f"{date_cn} {codes_str} 的收盘价和涨跌幅"

            try:
                import uuid as _uuid
                payload = {
                    "query": query,
                    "selectType": "个股",
                    "toolContext": {
                        "callId": str(_uuid.uuid4()),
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

            # Extract code
            code = str(row.get("SECURITY_CODE", "")).strip()
            if not code or not _CODE_RE.match(code) or code not in expected_codes:
                continue

            # Extract close price — prefer date-specific key
            close_val = None
            for k, v in row.items():
                if k.startswith("NEWEST_PRICE<") and v is not None:
                    try:
                        close_val = float(str(v).replace(",", ""))
                        break
                    except (ValueError, TypeError):
                        pass
            if close_val is None:
                try:
                    close_val = float(str(row.get("NEWEST_PRICE", "")).replace(",", ""))
                except (ValueError, TypeError):
                    pass

            # Extract change pct
            pct_val = None
            chg = row.get("CHG")
            if chg is not None:
                try:
                    pct_val = float(str(chg).replace(",", "").replace("%", ""))
                except (ValueError, TypeError):
                    pass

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

        # Find column indices
        code_col = None
        close_col = None
        pct_col = None
        for i, h in enumerate(header_cells):
            hl = h.lower()
            if "代码" in h and code_col is None:
                code_col = i
            elif "收盘价" in h:
                close_col = i  # prefer date-specific if multiple
            elif "涨跌幅" in h and pct_col is None:
                # Prefer date-specific column (contains the date)
                date_dot = expected_date.replace("-", ".")
                if date_dot in h:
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
                try:
                    close_val = float(cells[close_col].replace(",", "").replace("元", ""))
                except (ValueError, TypeError):
                    pass

            pct_val = None
            if pct_col is not None and pct_col < len(cells):
                try:
                    pct_val = float(cells[pct_col].replace(",", "").replace("%", ""))
                except (ValueError, TypeError):
                    pass

            if close_val is not None and pct_val is not None:
                results[code] = {
                    "close": close_val,
                    "change_pct": pct_val,
                    "volume": 0.0,
                }

        return results

    # ── get_market_snapshot ────────────────────────────────────────────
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
        """Fetch Sina HQNode pages in parallel with per-page retries.

        2026-12-13 stability fix: sequential paging meant one slow page
        could time out the whole snapshot. Pages 1..64 are fetched with
        8 workers, each page retried up to 3 times; failed pages are
        logged and skipped, and the caller's quality checks judge the
        resulting universe size.
        """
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

    # ── get_gem_anchor_weights ─────────────────────────────────────────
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
        """Load GEM anchor weights through the shared provider path.

        Returns ProviderResult with data=schema-2 payload containing full
        constituents, derived top-N weights/names, and source_proof.
        """
        t0 = time.monotonic()
        try:
            from core.gem_anchor_weights import load_gem_anchor_weights

            if cache_path is None:
                cache_path = "/opt/daily_stock_analysis/data/gem_anchor_weights.json"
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
                logger_fn = logger.info if logger else globals()["logger"].info
                logger_fn(
                    "DP|get_gem_anchor_weights|provider=%s|stale=%s|as_of=%s|elapsed=%.0fms",
                    result.provider,
                    result.stale,
                    result.as_of,
                    elapsed,
                )
                return ProviderResult(
                    ok=True,
                    data=result.data,
                    provider=result.provider,
                    as_of=result.as_of,
                    stale=result.stale,
                    granularity="daily",
                )
            logger_fn = logger.warning if logger else globals()["logger"].warning
            logger_fn(
                "DP|get_gem_anchor_weights|provider=%s|error=%s|elapsed=%.0fms",
                result.provider,
                result.error_message,
                elapsed,
            )
            return ProviderResult(
                ok=False,
                data=result.data,
                provider=result.provider,
                error_code=result.error_code,
                error_message=result.error_message,
                as_of=result.as_of,
                stale=result.stale,
                granularity="daily",
            )
        except Exception as e:
            elapsed = (time.monotonic() - t0) * 1000
            err = _sanitize_error(e)
            logger_fn = logger.warning if logger else globals()["logger"].warning
            logger_fn(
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


# ── Module-level singleton ─────────────────────────────────────────────────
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
