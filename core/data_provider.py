import random
import time
from dataclasses import dataclass
from typing import Callable, Dict, Any

import akshare as ak
import pandas as pd


class DataErrorCode:
    DATA_TIMEOUT = "DATA_TIMEOUT"
    DATA_DECODE_ERROR = "DATA_DECODE_ERROR"
    DATA_EMPTY = "DATA_EMPTY"
    DATA_UPSTREAM_BLOCKED = "DATA_UPSTREAM_BLOCKED"


@dataclass
class ProviderResult:
    ok: bool
    data: Any
    provider: str
    error_code: str = ""
    error_message: str = ""


class CircuitBreaker:
    def __init__(self, failure_threshold: int = 3, recovery_seconds: int = 60):
        self.failure_threshold = max(1, failure_threshold)
        self.recovery_seconds = max(1, recovery_seconds)
        self.fail_count = 0
        self.open_until = 0.0

    def allow(self) -> bool:
        if time.time() < self.open_until:
            return False
        return True

    def on_success(self):
        self.fail_count = 0
        self.open_until = 0.0

    def on_failure(self):
        self.fail_count += 1
        if self.fail_count >= self.failure_threshold:
            self.open_until = time.time() + self.recovery_seconds


class DataProviderManager:
    def __init__(self, primary: str = "eastmoney", fallback: str = "sina", failure_threshold: int = 3, recovery_seconds: int = 60):
        self.primary = primary
        self.fallback = fallback
        self.breakers: Dict[str, CircuitBreaker] = {
            primary: CircuitBreaker(failure_threshold, recovery_seconds),
            fallback: CircuitBreaker(failure_threshold, recovery_seconds),
        }

    def _call_with_retry(self, fn: Callable[[], Any], retries: int = 3) -> Any:
        last = None
        for i in range(retries):
            try:
                time.sleep(random.uniform(0.5, 1.5))
                return fn()
            except Exception as e:
                last = e
                time.sleep((2 ** i) + random.uniform(0, 0.6))
        raise last if last else RuntimeError("unknown data error")

    def _normalize_error_code(self, exc: Exception) -> str:
        txt = str(exc).lower()
        if "timeout" in txt:
            return DataErrorCode.DATA_TIMEOUT
        if "decode" in txt or "json" in txt or "character" in txt:
            return DataErrorCode.DATA_DECODE_ERROR
        if "forbidden" in txt or "429" in txt or "blocked" in txt:
            return DataErrorCode.DATA_UPSTREAM_BLOCKED
        return DataErrorCode.DATA_EMPTY

    def _fetch_hist_eastmoney(self, symbol: str, start: str, end: str) -> pd.DataFrame:
        return self._call_with_retry(lambda: ak.stock_zh_a_hist(symbol=symbol, start_date=start, end_date=end, adjust="qfq"), retries=3)

    def _fetch_hist_sina(self, symbol: str) -> pd.DataFrame:
        pref = "sh" if symbol.startswith("6") else "sz"
        return self._call_with_retry(lambda: ak.stock_zh_a_daily(symbol=f"{pref}{symbol}", adjust="qfq"), retries=3)

    def fetch_hist(self, symbol: str, start: str, end: str) -> ProviderResult:
        chain = [self.primary, self.fallback]
        for provider in chain:
            br = self.breakers[provider]
            if not br.allow():
                continue
            try:
                if provider == "eastmoney":
                    df = self._fetch_hist_eastmoney(symbol, start, end)
                else:
                    df = self._fetch_hist_sina(symbol)
                if df is None or df.empty:
                    raise ValueError("empty dataframe")
                br.on_success()
                return ProviderResult(ok=True, data=df, provider=provider)
            except Exception as e:
                br.on_failure()
                code = self._normalize_error_code(e)
                err = ProviderResult(ok=False, data=None, provider=provider, error_code=code, error_message=str(e))
        return err
