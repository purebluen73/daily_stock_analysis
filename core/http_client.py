from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional, Tuple

import requests

RETRYABLE_STATUS_CODES = {408, 425, 429, 500, 502, 503, 504}
RETRYABLE_ERROR_TYPES = {"timeout", "connection_error", "request_exception"}


@dataclass
class HttpPostResult:
    ok: bool
    status_code: Optional[int]
    attempts: int
    elapsed_ms: float
    error_type: str = ""
    error: str = ""


def _classify_exception(exc: Exception) -> str:
    if isinstance(exc, requests.Timeout):
        return "timeout"
    if isinstance(exc, requests.ConnectionError):
        return "connection_error"
    if isinstance(exc, requests.RequestException):
        return "request_exception"
    return exc.__class__.__name__


def _sleep_backoff(attempt_no: int, base_sec: float, factor: float) -> None:
    if attempt_no <= 0:
        return
    delay = max(0.0, float(base_sec)) * (max(1.0, float(factor)) ** (attempt_no - 1))
    if delay > 0:
        time.sleep(delay)


def _build_result(
    ok: bool,
    status_code: Optional[int],
    attempts: int,
    started_at: float,
    error_type: str = "",
    error: str = "",
) -> HttpPostResult:
    elapsed_ms = (time.perf_counter() - started_at) * 1000.0
    return HttpPostResult(
        ok=ok,
        status_code=status_code,
        attempts=attempts,
        elapsed_ms=elapsed_ms,
        error_type=error_type,
        error=error,
    )


def post_form_with_retry(
    url: str,
    *,
    data: Optional[Mapping[str, Any]] = None,
    timeout: Tuple[float, float] | float = (5, 15),
    max_retries: int = 2,
    backoff_base_sec: float = 1.0,
    backoff_factor: float = 2.0,
    retryable_status_codes: Optional[Iterable[int]] = None,
) -> HttpPostResult:
    retry_codes = set(retryable_status_codes or RETRYABLE_STATUS_CODES)
    started_at = time.perf_counter()
    total_attempts = max(0, int(max_retries)) + 1

    for attempt_no in range(1, total_attempts + 1):
        try:
            resp = requests.post(url, data=data, timeout=timeout)
            code = int(resp.status_code)

            if code in retry_codes and attempt_no <= int(max_retries):
                _sleep_backoff(attempt_no, backoff_base_sec, backoff_factor)
                continue

            ok = 200 <= code < 300
            if ok:
                return _build_result(True, code, attempt_no, started_at)
            return _build_result(False, code, attempt_no, started_at, "http_error", f"http_status={code}")

        except Exception as exc:
            err_type = _classify_exception(exc)
            if err_type in RETRYABLE_ERROR_TYPES and attempt_no <= int(max_retries):
                _sleep_backoff(attempt_no, backoff_base_sec, backoff_factor)
                continue
            return _build_result(False, None, attempt_no, started_at, err_type, str(exc))

    return _build_result(False, None, total_attempts, started_at, "exhausted", "retry_exhausted")


def post_file_with_retry(
    url: str,
    *,
    data: Optional[Mapping[str, Any]],
    file_field: str,
    file_path: str | Path,
    timeout: Tuple[float, float] | float = (10, 45),
    max_retries: int = 2,
    backoff_base_sec: float = 1.0,
    backoff_factor: float = 2.0,
    retryable_status_codes: Optional[Iterable[int]] = None,
) -> HttpPostResult:
    retry_codes = set(retryable_status_codes or RETRYABLE_STATUS_CODES)
    started_at = time.perf_counter()
    total_attempts = max(0, int(max_retries)) + 1
    path = Path(file_path)

    for attempt_no in range(1, total_attempts + 1):
        try:
            with path.open("rb") as f:
                resp = requests.post(url, data=data, files={file_field: f}, timeout=timeout)

            code = int(resp.status_code)
            if code in retry_codes and attempt_no <= int(max_retries):
                _sleep_backoff(attempt_no, backoff_base_sec, backoff_factor)
                continue

            ok = 200 <= code < 300
            if ok:
                return _build_result(True, code, attempt_no, started_at)
            return _build_result(False, code, attempt_no, started_at, "http_error", f"http_status={code}")

        except Exception as exc:
            err_type = _classify_exception(exc)
            if err_type in RETRYABLE_ERROR_TYPES and attempt_no <= int(max_retries):
                _sleep_backoff(attempt_no, backoff_base_sec, backoff_factor)
                continue
            return _build_result(False, None, attempt_no, started_at, err_type, str(exc))

    return _build_result(False, None, total_attempts, started_at, "exhausted", "retry_exhausted")
