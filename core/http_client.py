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
    response_json: Any = None
    response_text: str = ""


def _classify_exception(exc: Exception) -> str:
    if isinstance(exc, requests.Timeout):
        return "timeout"
    if isinstance(exc, requests.ConnectionError):
        return "connection_error"
    if isinstance(exc, requests.RequestException):
        return "request_exception"
    return exc.__class__.__name__


def _parse_retry_after(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        delay = float(str(value).strip())
    except Exception:
        return None
    if delay < 0:
        return None
    return delay


def _extract_retry_after(headers: Mapping[str, Any], response_json: Any) -> Optional[float]:
    header_delay = _parse_retry_after(headers.get("Retry-After")) if headers else None
    if header_delay is not None:
        return header_delay

    if isinstance(response_json, dict):
        params = response_json.get("parameters")
        if isinstance(params, dict):
            return _parse_retry_after(params.get("retry_after"))

    return None


def _sleep_backoff(attempt_no: int, base_sec: float, factor: float) -> float:
    if attempt_no <= 0:
        return 0.0
    delay = max(0.0, float(base_sec)) * (max(1.0, float(factor)) ** (attempt_no - 1))
    if delay > 0:
        time.sleep(delay)
    return delay


def _build_result(
    ok: bool,
    status_code: Optional[int],
    attempts: int,
    started_at: float,
    *,
    error_type: str = "",
    error: str = "",
    response_json: Any = None,
    response_text: str = "",
) -> HttpPostResult:
    elapsed_ms = (time.perf_counter() - started_at) * 1000.0
    return HttpPostResult(
        ok=ok,
        status_code=status_code,
        attempts=attempts,
        elapsed_ms=elapsed_ms,
        error_type=error_type,
        error=error,
        response_json=response_json,
        response_text=response_text,
    )


def _safe_json(response: requests.Response) -> Any:
    try:
        return response.json()
    except Exception:
        return None


def request_with_retry(
    method: str,
    url: str,
    *,
    session: Any = None,
    params: Optional[Mapping[str, Any]] = None,
    data: Optional[Mapping[str, Any]] = None,
    json_body: Any = None,
    headers: Optional[Mapping[str, Any]] = None,
    timeout: Tuple[float, float] | float = (5, 15),
    max_retries: int = 2,
    backoff_base_sec: float = 1.0,
    backoff_factor: float = 2.0,
    retryable_status_codes: Optional[Iterable[int]] = None,
    respect_retry_after: bool = True,
) -> HttpPostResult:
    retry_codes = set(retryable_status_codes or RETRYABLE_STATUS_CODES)
    total_attempts = max(0, int(max_retries)) + 1
    started_at = time.perf_counter()

    request_fn = (session.request if session is not None else requests.request)

    for attempt_no in range(1, total_attempts + 1):
        try:
            response = request_fn(
                method.upper(),
                url,
                params=params,
                data=data,
                json=json_body,
                headers=headers,
                timeout=timeout,
            )
            code = int(response.status_code)
            body = _safe_json(response)
            text = (response.text or "")[:500]

            if code in retry_codes and attempt_no <= int(max_retries):
                if respect_retry_after:
                    retry_after = _extract_retry_after(response.headers, body)
                    if retry_after is not None:
                        time.sleep(retry_after)
                        continue
                _sleep_backoff(attempt_no, backoff_base_sec, backoff_factor)
                continue

            ok = 200 <= code < 300
            if ok:
                return _build_result(True, code, attempt_no, started_at, response_json=body, response_text=text)
            return _build_result(
                False,
                code,
                attempt_no,
                started_at,
                error_type="http_error",
                error=f"http_status={code}",
                response_json=body,
                response_text=text,
            )

        except Exception as exc:
            err_type = _classify_exception(exc)
            if err_type in RETRYABLE_ERROR_TYPES and attempt_no <= int(max_retries):
                _sleep_backoff(attempt_no, backoff_base_sec, backoff_factor)
                continue
            return _build_result(
                False,
                None,
                attempt_no,
                started_at,
                error_type=err_type,
                error=str(exc),
            )

    return _build_result(
        False,
        None,
        total_attempts,
        started_at,
        error_type="exhausted",
        error="retry_exhausted",
    )


def post_form_with_retry(
    url: str,
    *,
    session: Any = None,
    data: Optional[Mapping[str, Any]] = None,
    timeout: Tuple[float, float] | float = (5, 15),
    max_retries: int = 2,
    backoff_base_sec: float = 1.0,
    backoff_factor: float = 2.0,
    retryable_status_codes: Optional[Iterable[int]] = None,
    respect_retry_after: bool = True,
) -> HttpPostResult:
    return request_with_retry(
        "POST",
        url,
        session=session,
        data=data,
        timeout=timeout,
        max_retries=max_retries,
        backoff_base_sec=backoff_base_sec,
        backoff_factor=backoff_factor,
        retryable_status_codes=retryable_status_codes,
        respect_retry_after=respect_retry_after,
    )


def post_json_with_retry(
    url: str,
    *,
    session: Any = None,
    json_body: Any = None,
    headers: Optional[Mapping[str, Any]] = None,
    timeout: Tuple[float, float] | float = (5, 15),
    max_retries: int = 2,
    backoff_base_sec: float = 1.0,
    backoff_factor: float = 2.0,
    retryable_status_codes: Optional[Iterable[int]] = None,
    respect_retry_after: bool = True,
) -> HttpPostResult:
    return request_with_retry(
        "POST",
        url,
        session=session,
        json_body=json_body,
        headers=headers,
        timeout=timeout,
        max_retries=max_retries,
        backoff_base_sec=backoff_base_sec,
        backoff_factor=backoff_factor,
        retryable_status_codes=retryable_status_codes,
        respect_retry_after=respect_retry_after,
    )


def get_with_retry(
    url: str,
    *,
    session: Any = None,
    params: Optional[Mapping[str, Any]] = None,
    headers: Optional[Mapping[str, Any]] = None,
    timeout: Tuple[float, float] | float = (5, 15),
    max_retries: int = 2,
    backoff_base_sec: float = 1.0,
    backoff_factor: float = 2.0,
    retryable_status_codes: Optional[Iterable[int]] = None,
    respect_retry_after: bool = True,
) -> HttpPostResult:
    return request_with_retry(
        "GET",
        url,
        session=session,
        params=params,
        headers=headers,
        timeout=timeout,
        max_retries=max_retries,
        backoff_base_sec=backoff_base_sec,
        backoff_factor=backoff_factor,
        retryable_status_codes=retryable_status_codes,
        respect_retry_after=respect_retry_after,
    )


def post_file_with_retry(
    url: str,
    *,
    session: Any = None,
    data: Optional[Mapping[str, Any]],
    file_field: str,
    file_path: str | Path,
    timeout: Tuple[float, float] | float = (10, 45),
    max_retries: int = 2,
    backoff_base_sec: float = 1.0,
    backoff_factor: float = 2.0,
    retryable_status_codes: Optional[Iterable[int]] = None,
    respect_retry_after: bool = True,
) -> HttpPostResult:
    retry_codes = set(retryable_status_codes or RETRYABLE_STATUS_CODES)
    total_attempts = max(0, int(max_retries)) + 1
    started_at = time.perf_counter()
    path = Path(file_path)

    request_fn = (session.request if session is not None else requests.request)

    for attempt_no in range(1, total_attempts + 1):
        try:
            with path.open("rb") as f:
                response = request_fn(
                    "POST",
                    url,
                    data=data,
                    files={file_field: f},
                    timeout=timeout,
                )

            code = int(response.status_code)
            body = _safe_json(response)
            text = (response.text or "")[:500]

            if code in retry_codes and attempt_no <= int(max_retries):
                if respect_retry_after:
                    retry_after = _extract_retry_after(response.headers, body)
                    if retry_after is not None:
                        time.sleep(retry_after)
                        continue
                _sleep_backoff(attempt_no, backoff_base_sec, backoff_factor)
                continue

            ok = 200 <= code < 300
            if ok:
                return _build_result(True, code, attempt_no, started_at, response_json=body, response_text=text)
            return _build_result(
                False,
                code,
                attempt_no,
                started_at,
                error_type="http_error",
                error=f"http_status={code}",
                response_json=body,
                response_text=text,
            )

        except Exception as exc:
            err_type = _classify_exception(exc)
            if err_type in RETRYABLE_ERROR_TYPES and attempt_no <= int(max_retries):
                _sleep_backoff(attempt_no, backoff_base_sec, backoff_factor)
                continue
            return _build_result(
                False,
                None,
                attempt_no,
                started_at,
                error_type=err_type,
                error=str(exc),
            )

    return _build_result(
        False,
        None,
        total_attempts,
        started_at,
        error_type="exhausted",
        error="retry_exhausted",
    )
