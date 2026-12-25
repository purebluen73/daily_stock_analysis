"""Minimal, credential-safe REST client for the THS (fuyao.aicubes.cn) A-share API.

The API key is supplied strictly by the caller at the boundary (normally via
the HITHINK_FINANCE_API_KEY environment variable). It is never read from files
or repository config, never placed in query parameters, and scrubbed from all
raised error messages.
"""
from __future__ import annotations

import math
import os
import time
from collections.abc import Mapping
from typing import Any

import httpx

THS_API_BASE = "https://fuyao.aicubes.cn"
THS_SNAPSHOT_URL = f"{THS_API_BASE}/api/a-share/prices/snapshot"
THS_TICKERS_URL = f"{THS_API_BASE}/api/meta/tickers/list"
THS_API_KEY_ENV = "HITHINK_FINANCE_API_KEY"
THS_HTTP_TIMEOUT = httpx.Timeout(connect=5.0, read=15.0, write=5.0, pool=5.0)
THS_PAGE_SIZE = 10000
THS_MAX_PAGES = 20


class ThsClientError(RuntimeError):
    """Safe-to-log error raised for THS HTTP, auth, rate-limit, or payload failures."""


def get_api_key_from_env(env: Mapping[str, str] | None = None) -> str:
    source = env if env is not None else os.environ
    return str(source.get(THS_API_KEY_ENV, "") or "").strip()


def _scrub_secret(text: str, secret: str, limit: int = 200) -> str:
    cleaned = str(text or "")
    if secret:
        cleaned = cleaned.replace(secret, "[REDACTED]")
    cleaned = " ".join(cleaned.split())
    return cleaned[:limit]


def _require_api_key(api_key: Any) -> str:
    if not isinstance(api_key, str) or not api_key.strip():
        raise ValueError(f"{THS_API_KEY_ENV} is required")
    return api_key.strip()


def _positive_finite_number(value: Any) -> int | float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return value


def _safe_json_dict(response: httpx.Response) -> dict[str, Any] | None:
    try:
        body = response.json()
    except (ValueError, TypeError):
        return None
    return body if isinstance(body, dict) else None


def _request_json(
    client: httpx.Client,
    url: str,
    params: dict[str, Any],
    *,
    api_key: str,
    attempts: int = 3,
) -> dict[str, Any]:
    headers = {"Accept": "application/json", "X-api-key": api_key}
    max_attempts = max(1, int(attempts))
    last_error: ThsClientError | None = None

    for attempt in range(max_attempts):
        try:
            response = client.get(url, params=params, headers=headers)
        except httpx.HTTPError as exc:
            last_error = ThsClientError(f"THS API request failed: {exc.__class__.__name__}")
            if attempt + 1 < max_attempts:
                time.sleep(0.8 * (attempt + 1))
                continue
            raise last_error from None

        status = response.status_code
        if status in (401, 403):
            raise ThsClientError(f"THS API auth failed (HTTP {status})")

        if status == 429:
            body_429 = _safe_json_dict(response)
            msg_429 = _scrub_secret(str((body_429 or {}).get("message") or ""), api_key).lower()
            if "daily_limited" in msg_429:
                raise ThsClientError("THS API daily_limited (HTTP 429)")
            last_error = ThsClientError("THS API rate_limited (HTTP 429)")
            if attempt + 1 < max_attempts:
                time.sleep(0.8 * (attempt + 1))
                continue
            raise last_error

        if status >= 500:
            last_error = ThsClientError(f"THS API server error (HTTP {status})")
            if attempt + 1 < max_attempts:
                time.sleep(0.8 * (attempt + 1))
                continue
            raise last_error

        if status >= 400:
            raise ThsClientError(f"THS API HTTP error ({status})")

        try:
            body = response.json()
        except (ValueError, TypeError):
            last_error = ThsClientError("THS API returned invalid JSON")
            if attempt + 1 < max_attempts:
                time.sleep(0.8 * (attempt + 1))
                continue
            raise last_error from None

        if not isinstance(body, dict):
            raise ThsClientError("THS API response is not an object")

        code = body.get("code")
        if isinstance(code, bool) or code != 0:
            msg = _scrub_secret(str(body.get("message") or ""), api_key)
            lower_msg = msg.lower()
            if code == 4001 and "rate_limited" in lower_msg and "daily_limited" not in lower_msg:
                last_error = ThsClientError(f"THS API error code={code}: {msg}")
                if attempt + 1 < max_attempts:
                    time.sleep(0.8 * (attempt + 1))
                    continue
                raise last_error
            safe_code = _scrub_secret(str(code), api_key, limit=32)
            raise ThsClientError(f"THS API error code={safe_code}: {msg}")

        return body

    assert last_error is not None
    raise last_error


def _normalize_ticker_code(item: dict[str, Any]) -> str:
    raw_ticker = str(item.get("ticker") or "").strip()
    if len(raw_ticker) == 6 and raw_ticker.isascii() and raw_ticker.isdigit():
        return raw_ticker
    thscode = str(item.get("thscode") or "").strip()
    prefix = thscode.split(".", 1)[0].strip() if "." in thscode else ""
    if len(prefix) == 6 and prefix.isascii() and prefix.isdigit():
        return prefix
    return ""


def fetch_a_share_ticker_names(
    *,
    api_key: str,
    client: httpx.Client | None = None,
    page_size: int = THS_PAGE_SIZE,
) -> dict[str, str]:
    clean_key = _require_api_key(api_key)
    names: dict[str, str] = {}

    def _run(http_client: httpx.Client) -> dict[str, str]:
        offset = 0
        for _ in range(THS_MAX_PAGES):
            body = _request_json(
                http_client,
                THS_TICKERS_URL,
                {"asset_type": "a-share", "limit": page_size, "offset": offset},
                api_key=clean_key,
            )
            data = body.get("data")
            page_items = data.get("item") if isinstance(data, dict) else None
            if not isinstance(page_items, list) or not page_items:
                break
            for item in page_items:
                if not isinstance(item, dict):
                    continue
                code = _normalize_ticker_code(item)
                name = str(item.get("name") or "").strip()
                if code and name:
                    names[code] = name
            if len(page_items) < page_size:
                break
            offset += len(page_items)
        if not names:
            raise ThsClientError("THS ticker list returned no valid A-share names")
        return names

    if client is not None:
        return _run(client)
    with httpx.Client(timeout=THS_HTTP_TIMEOUT) as own_client:
        return _run(own_client)


def fetch_a_share_prices_snapshot(
    *,
    api_key: str,
    client: httpx.Client | None = None,
    page_size: int = THS_PAGE_SIZE,
) -> tuple[list[dict[str, Any]], int | float | None]:
    clean_key = _require_api_key(api_key)

    def _run(http_client: httpx.Client) -> tuple[list[dict[str, Any]], int | float | None]:
        items: list[dict[str, Any]] = []
        best_ts: int | float | None = None
        offset = 0
        for _ in range(THS_MAX_PAGES):
            body = _request_json(
                http_client,
                THS_SNAPSHOT_URL,
                {"limit": page_size, "offset": offset},
                api_key=clean_key,
            )
            data = body.get("data")
            if not isinstance(data, dict):
                raise ThsClientError("THS snapshot response missing data object")
            ts_val = _positive_finite_number(data.get("timestamp"))
            if ts_val is not None and (best_ts is None or ts_val > best_ts):
                best_ts = ts_val
            page_items = data.get("item")
            if not isinstance(page_items, list) or not page_items:
                break
            for entry in page_items:
                if isinstance(entry, dict):
                    items.append(entry)
            total = data.get("total")
            if len(page_items) < page_size:
                break
            if isinstance(total, int) and not isinstance(total, bool) and total > 0 and offset + len(page_items) >= total:
                break
            offset += len(page_items)
        return items, best_ts

    if client is not None:
        return _run(client)
    with httpx.Client(timeout=THS_HTTP_TIMEOUT) as own_client:
        return _run(own_client)
