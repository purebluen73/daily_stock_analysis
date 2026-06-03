"""GEM anchor weight source chain and schema-2 cache handling.

This module keeps authoritative GEM constituent weight access out of business
modules. Call through DataProviderManager.get_gem_anchor_weights().
"""
from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import logging
import math
import os
import re
import signal
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import akshare as ak
import pandas as pd

GEM_ANCHOR_CACHE_SCHEMA_VERSION = 2
GEM_ANCHOR_MIN_ROWS = 90
GEM_ANCHOR_MAX_ROWS = 120
GEM_ANCHOR_WEIGHT_SUM_MIN = 98.0
GEM_ANCHOR_WEIGHT_SUM_MAX = 102.0
GEM_ANCHOR_CROSSCHECK_MIN_OVERLAP = 0.95
GEM_ANCHOR_SAMPLE_MAX_AGE_DAYS = 75
GEM_ANCHOR_MAX_STALE_DAYS = 90
GEM_ANCHOR_SOURCE_TIMEOUT_SEC = 20

INDEX_NAME = "创业板指"
SELECTED_CNI_SOURCE = "cni.index_detail_cni"
SELECTED_CNI_PROVIDER = "ak.index_detail_cni"
SELECTED_CSINDEX_SOURCE = "csindex.index_stock_cons_weight_csindex"
SELECTED_CSINDEX_PROVIDER = "ak.index_stock_cons_weight_csindex"

_CODE_RE = re.compile(r"^[036]\d{5}$")


@dataclass
class GemAnchorLoadResult:
    ok: bool
    data: dict[str, Any] | None
    provider: str
    error_code: str = ""
    error_message: str = ""
    as_of: str = ""
    stale: bool = False


@dataclass
class _CacheState:
    ok: bool
    payload: dict[str, Any] | None = None
    updated_age_days: int = 10**9
    sample_date: str = ""
    selected_source: str = ""
    error: str = ""


class GemAnchorValidationError(ValueError):
    """Raised when a source or cache payload violates strict validation."""


class GemAnchorSourceTimeout(TimeoutError):
    """Raised when an upstream AkShare source exceeds the bounded budget."""


class GemAnchorSourceError(GemAnchorValidationError):
    """Raised with a structured source attempt payload."""

    def __init__(self, message: str, attempt: dict[str, Any]):
        super().__init__(message)
        self.attempt = attempt


def _today(value: dt.date | None = None) -> dt.date:
    return value or dt.date.today()


def _sanitize_error(exc: BaseException) -> str:
    msg = "".join(ch for ch in str(exc) if ch.isprintable())
    msg = re.sub(r"https?://\S+", "[URL]", msg)
    msg = re.sub(r"/[\w/.+:-]{10,}", "[PATH]", msg)
    return msg[:160]


def _error_code(exc: BaseException) -> str:
    txt = str(exc).lower()
    if isinstance(exc, GemAnchorSourceTimeout) or "timeout" in txt or "timed out" in txt:
        return "DATA_TIMEOUT"
    if "decode" in txt or "json" in txt or "excel" in txt:
        return "DATA_DECODE_ERROR"
    if "forbidden" in txt or "429" in txt or "blocked" in txt:
        return "DATA_UPSTREAM_BLOCKED"
    return "DATA_EMPTY"


def _normalize_code(raw: Any) -> str:
    s = str(raw or "").strip()
    digits = "".join(ch for ch in s if ch.isdigit())
    if len(digits) >= 6:
        code = digits[-6:]
        if _CODE_RE.match(code):
            return code
    return ""


def _parse_float(raw: Any) -> float:
    if raw is None:
        raise ValueError("empty weight")
    if isinstance(raw, str):
        raw = raw.replace("%", "").replace(",", "").strip()
    val = float(raw)
    if not math.isfinite(val):
        raise ValueError("non-finite weight")
    return val


def _parse_date_value(raw: Any) -> dt.date:
    if raw is None or raw == "":
        raise ValueError("empty date")
    if isinstance(raw, dt.datetime):
        return raw.date()
    if isinstance(raw, dt.date):
        return raw
    s = str(raw).strip()[:10]
    return dt.date.fromisoformat(s)


def _sha256_codes(codes: list[str]) -> str:
    return hashlib.sha256("\n".join(sorted(codes)).encode("utf-8")).hexdigest()


@contextlib.contextmanager
def _source_time_limit(seconds: int):
    """Hard-bound synchronous source calls in the main-thread evening path."""
    if threading.current_thread() is not threading.main_thread():
        raise GemAnchorSourceTimeout("source timeout unsupported outside main thread")
    if not hasattr(signal, "setitimer") or not hasattr(signal, "SIGALRM"):
        raise GemAnchorSourceTimeout("source timeout unsupported on this platform")

    old_handler = signal.getsignal(signal.SIGALRM)
    old_timer = signal.getitimer(signal.ITIMER_REAL)

    def _handle_timeout(signum, frame):  # noqa: ARG001
        raise GemAnchorSourceTimeout(f"source call timed out after {seconds}s")

    signal.signal(signal.SIGALRM, _handle_timeout)
    signal.setitimer(signal.ITIMER_REAL, float(seconds))
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        signal.signal(signal.SIGALRM, old_handler)
        if old_timer and old_timer[0] > 0:
            signal.setitimer(signal.ITIMER_REAL, old_timer[0], old_timer[1])


def _call_source(source: str, provider: str, fn: Callable[[], Any]) -> tuple[Any, dict[str, Any]]:
    start = time.monotonic()
    attempt = {
        "source": source,
        "provider": provider,
        "ok": False,
        "elapsed_ms": 0,
        "timeout": False,
        "error_code": "",
        "error_message": "",
    }
    try:
        with _source_time_limit(GEM_ANCHOR_SOURCE_TIMEOUT_SEC):
            data = fn()
        attempt["ok"] = True
        attempt["elapsed_ms"] = int((time.monotonic() - start) * 1000)
        return data, attempt
    except Exception as exc:
        attempt["elapsed_ms"] = int((time.monotonic() - start) * 1000)
        attempt["timeout"] = isinstance(exc, GemAnchorSourceTimeout)
        attempt["error_code"] = _error_code(exc)
        attempt["error_message"] = _sanitize_error(exc)
        raise GemAnchorSourceError(attempt["error_message"], attempt) from exc


def _column_by_candidates(df: pd.DataFrame, candidates: list[str], contains: list[str]) -> str | None:
    columns = list(df.columns)
    for cand in candidates:
        if cand in columns:
            return cand
    for col in columns:
        lower = str(col).lower()
        if any(token in str(col) or token in lower for token in contains):
            return col
    return None


def _extract_weight_rows(
    df: pd.DataFrame,
    *,
    source: str,
    today: dt.date,
) -> tuple[list[dict[str, Any]], str]:
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        raise GemAnchorValidationError(f"{source} returned empty dataframe")

    if source == SELECTED_CNI_SOURCE:
        code_col = _column_by_candidates(df, ["样本代码"], ["代码", "code"])
        name_col = _column_by_candidates(df, ["样本简称"], ["简称", "名称", "name"])
        weight_col = _column_by_candidates(df, ["权重"], ["权重", "weight"])
        date_col = _column_by_candidates(df, ["日期"], ["日期", "date"])
    else:
        code_col = _column_by_candidates(df, ["代码", "证券代码", "品种代码"], ["代码", "code"])
        name_col = _column_by_candidates(df, ["名称", "证券简称", "品种名称"], ["简称", "名称", "name"])
        weight_col = _column_by_candidates(df, ["权重", "权重(%)"], ["权重", "weight"])
        date_col = _column_by_candidates(df, ["日期", "样本日期", "调整日期"], ["日期", "date"])

    missing = [
        name
        for name, col in (("code", code_col), ("name", name_col), ("weight", weight_col), ("date", date_col))
        if not col
    ]
    if missing:
        raise GemAnchorValidationError(f"{source} missing required columns: {','.join(missing)}")

    rows: list[dict[str, Any]] = []
    sample_dates: set[str] = set()
    seen: set[str] = set()
    for idx, row in df.iterrows():
        code = _normalize_code(row.get(code_col))
        name = str(row.get(name_col) or "").strip()
        try:
            weight = _parse_float(row.get(weight_col))
            row_date = _parse_date_value(row.get(date_col))
        except Exception as exc:
            raise GemAnchorValidationError(f"{source} invalid row {idx}: {_sanitize_error(exc)}") from exc
        if not code:
            raise GemAnchorValidationError(f"{source} invalid row {idx}: invalid code")
        if not name or name == code:
            raise GemAnchorValidationError(f"{source} invalid row {idx}: invalid name")
        if code in seen:
            raise GemAnchorValidationError(f"{source} duplicate code: {code}")
        if weight <= 0 or weight > 100:
            raise GemAnchorValidationError(f"{source} invalid row {idx}: invalid weight")
        sample_dates.add(row_date.isoformat())
        seen.add(code)
        rows.append({"code": code, "name": name, "weight": float(weight)})

    if len(sample_dates) != 1:
        raise GemAnchorValidationError(f"{source} mixed or missing sample dates")
    sample_date = next(iter(sample_dates))
    sample_age = (today - dt.date.fromisoformat(sample_date)).days
    if sample_age < 0:
        raise GemAnchorValidationError(f"{source} sample date is in the future: {sample_date}")
    if sample_age > GEM_ANCHOR_SAMPLE_MAX_AGE_DAYS:
        raise GemAnchorValidationError(f"{source} sample date too old: {sample_date}")

    return _sort_constituents(rows), sample_date


def _sort_constituents(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda item: (-float(item["weight"]), str(item["code"])))


def _extract_crosscheck_codes(df: pd.DataFrame, source: str) -> set[str]:
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        raise GemAnchorValidationError(f"{source} returned empty dataframe")
    if source == "sina.index_stock_cons_sina":
        candidates = ["code", "symbol", "代码"]
    else:
        candidates = ["品种代码", "code", "代码", "symbol"]
    col = _column_by_candidates(df, candidates, ["code", "代码", "symbol"])
    if not col:
        raise GemAnchorValidationError(f"{source} missing code column")
    codes = {_normalize_code(value) for value in df[col].tolist()}
    codes.discard("")
    if not codes:
        raise GemAnchorValidationError(f"{source} returned no valid codes")
    return codes


def _crosscheck_constituents(
    index_code: str,
    weight_codes: set[str],
    ak_module: Any,
    attempts: list[dict[str, Any]],
) -> tuple[bool, float | None]:
    checks = [
        (
            "sina.index_stock_cons_sina",
            "ak.index_stock_cons_sina",
            lambda: ak_module.index_stock_cons_sina(symbol=index_code),
        ),
        (
            "sina.index_stock_cons",
            "ak.index_stock_cons",
            lambda: ak_module.index_stock_cons(symbol=index_code),
        ),
    ]
    ratios: list[float] = []
    for source, provider, fn in checks:
        attempt: dict[str, Any] | None = None
        try:
            df, attempt = _call_source(source, provider, fn)
            codes = _extract_crosscheck_codes(df, source)
            ratio = len(weight_codes & codes) / max(len(weight_codes), 1)
            attempt["row_count"] = len(df)
            attempt["valid_code_count"] = len(codes)
            attempt["overlap_ratio"] = ratio
            attempts.append(attempt)
            ratios.append(ratio)
            if ratio < GEM_ANCHOR_CROSSCHECK_MIN_OVERLAP:
                raise GemAnchorValidationError(
                    f"{source} overlap too low: {ratio:.3f}"
                )
        except Exception as exc:
            if isinstance(exc, GemAnchorSourceError):
                attempt = exc.attempt
                attempts.append(attempt)
            elif attempt is None:
                attempt = {
                    "source": source,
                    "provider": provider,
                    "ok": False,
                    "elapsed_ms": 0,
                    "timeout": isinstance(exc, GemAnchorSourceTimeout),
                    "error_code": _error_code(exc),
                    "error_message": _sanitize_error(exc),
                }
                attempts.append(attempt)
            else:
                attempt["ok"] = False
                attempt["error_code"] = _error_code(exc)
                attempt["error_message"] = _sanitize_error(exc)
            if "overlap too low" in str(exc):
                raise
    if ratios:
        return True, min(ratios)
    return False, None


def _validate_universe(
    constituents: list[dict[str, Any]],
    *,
    source: str,
    sample_date: str,
    top_n: int,
    index_code: str,
    ak_module: Any,
    attempts: list[dict[str, Any]],
) -> dict[str, Any]:
    row_count = len(constituents)
    if row_count < GEM_ANCHOR_MIN_ROWS or row_count > GEM_ANCHOR_MAX_ROWS:
        raise GemAnchorValidationError(f"{source} row_count out of range: {row_count}")
    codes = [item["code"] for item in constituents]
    full_weight_sum = sum(float(item["weight"]) for item in constituents)
    if full_weight_sum < GEM_ANCHOR_WEIGHT_SUM_MIN or full_weight_sum > GEM_ANCHOR_WEIGHT_SUM_MAX:
        raise GemAnchorValidationError(f"{source} weight_sum out of range: {full_weight_sum:.4f}")

    cross_ok, overlap = _crosscheck_constituents(index_code, set(codes), ak_module, attempts)
    top_rows = constituents[:top_n]
    weights = {item["code"]: float(item["weight"]) for item in top_rows}
    names = {item["code"]: str(item["name"]) for item in top_rows}
    top_weight_sum = sum(weights.values())
    validation = {
        "required_columns": True,
        "row_count_ok": True,
        "weight_sum_ok": True,
        "sample_date_ok": True,
        "constituent_cross_check_ok": bool(cross_ok),
        "constituent_overlap_ratio": overlap,
    }
    return {
        "schema_version": GEM_ANCHOR_CACHE_SCHEMA_VERSION,
        "updated_date": dt.date.today().isoformat(),
        "index_code": index_code,
        "index_name": INDEX_NAME,
        "constituents": constituents,
        "weights": weights,
        "names": names,
        "source_proof": {
            "selected_source": source,
            "selected_provider": SELECTED_CNI_PROVIDER if source == SELECTED_CNI_SOURCE else SELECTED_CSINDEX_PROVIDER,
            "akshare_version": str(getattr(ak_module, "__version__", "unknown")),
            "sample_date": sample_date,
            "fetched_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "row_count": row_count,
            "valid_row_count": row_count,
            "selected_top_n": top_n,
            "full_weight_sum": round(full_weight_sum, 6),
            "top_weight_sum": round(top_weight_sum, 6),
            "code_set_sha256": _sha256_codes(codes),
            "validation": validation,
            "attempts": attempts,
        },
    }


def _set_payload_update_date(payload: dict[str, Any], today: dt.date) -> None:
    payload["updated_date"] = today.isoformat()
    proof = payload.get("source_proof") or {}
    proof["fetched_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    payload["source_proof"] = proof


def _read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _derive_payload_from_constituents(
    payload: dict[str, Any],
    *,
    index_code: str,
    top_n: int,
    today: dt.date,
) -> _CacheState:
    try:
        if payload.get("schema_version") != GEM_ANCHOR_CACHE_SCHEMA_VERSION:
            raise GemAnchorValidationError("cache schema_version mismatch")
        if payload.get("index_code") != index_code:
            raise GemAnchorValidationError("cache index_code mismatch")
        updated_date = _parse_date_value(payload.get("updated_date"))
        updated_age_days = (today - updated_date).days
        if updated_age_days < 0:
            raise GemAnchorValidationError("cache updated_date is in the future")
        proof = payload.get("source_proof")
        if not isinstance(proof, dict):
            raise GemAnchorValidationError("cache missing source_proof")
        selected_source = str(proof.get("selected_source") or "")
        if selected_source not in {SELECTED_CNI_SOURCE, SELECTED_CSINDEX_SOURCE}:
            raise GemAnchorValidationError("cache selected_source invalid")
        sample_date = _parse_date_value(proof.get("sample_date")).isoformat()
        sample_age = (today - dt.date.fromisoformat(sample_date)).days
        if sample_age < 0:
            raise GemAnchorValidationError("cache sample_date is in the future")
        if sample_age > GEM_ANCHOR_SAMPLE_MAX_AGE_DAYS:
            raise GemAnchorValidationError("cache sample_date too old")
        raw_constituents = payload.get("constituents")
        if not isinstance(raw_constituents, list) or not raw_constituents:
            raise GemAnchorValidationError("cache missing full constituents")

        constituents: list[dict[str, Any]] = []
        seen: set[str] = set()
        for idx, item in enumerate(raw_constituents):
            if not isinstance(item, dict):
                raise GemAnchorValidationError(f"cache invalid constituent {idx}")
            code = _normalize_code(item.get("code"))
            name = str(item.get("name") or "").strip()
            weight = _parse_float(item.get("weight"))
            if not code or code in seen:
                raise GemAnchorValidationError(f"cache invalid constituent code {idx}")
            if not name or name == code:
                raise GemAnchorValidationError(f"cache invalid constituent name {idx}")
            if weight <= 0 or weight > 100:
                raise GemAnchorValidationError(f"cache invalid constituent weight {idx}")
            seen.add(code)
            constituents.append({"code": code, "name": name, "weight": float(weight)})
        constituents = _sort_constituents(constituents)
        row_count = len(constituents)
        if row_count < GEM_ANCHOR_MIN_ROWS or row_count > GEM_ANCHOR_MAX_ROWS:
            raise GemAnchorValidationError("cache row_count out of range")
        full_weight_sum = sum(float(item["weight"]) for item in constituents)
        if full_weight_sum < GEM_ANCHOR_WEIGHT_SUM_MIN or full_weight_sum > GEM_ANCHOR_WEIGHT_SUM_MAX:
            raise GemAnchorValidationError("cache weight_sum out of range")
        selected_top_n = int(proof.get("selected_top_n") or top_n)
        top_rows = constituents[:selected_top_n]
        weights = {item["code"]: float(item["weight"]) for item in top_rows}
        names = {item["code"]: str(item["name"]) for item in top_rows}
        top_weight_sum = sum(weights.values())
        codes = [item["code"] for item in constituents]
        expected_hash = _sha256_codes(codes)

        expected_pairs = {
            "row_count": row_count,
            "valid_row_count": row_count,
            "selected_top_n": selected_top_n,
            "code_set_sha256": expected_hash,
        }
        for key, expected in expected_pairs.items():
            if proof.get(key) != expected:
                raise GemAnchorValidationError(f"cache proof mismatch: {key}")
        if abs(float(proof.get("full_weight_sum")) - full_weight_sum) > 1e-6:
            raise GemAnchorValidationError("cache proof mismatch: full_weight_sum")
        if abs(float(proof.get("top_weight_sum")) - top_weight_sum) > 1e-6:
            raise GemAnchorValidationError("cache proof mismatch: top_weight_sum")

        normalized = dict(payload)
        normalized["constituents"] = constituents
        normalized["weights"] = weights
        normalized["names"] = names
        normalized["source_proof"] = dict(proof)
        normalized["source_proof"]["validation"] = dict(proof.get("validation") or {})
        return _CacheState(
            ok=True,
            payload=normalized,
            updated_age_days=updated_age_days,
            sample_date=sample_date,
            selected_source=selected_source,
        )
    except Exception as exc:
        return _CacheState(ok=False, error=_sanitize_error(exc))


def _validate_cache_payload(
    cache_path: Path,
    *,
    index_code: str,
    top_n: int,
    today: dt.date,
) -> _CacheState:
    if not cache_path.exists():
        return _CacheState(ok=False, error="cache missing")
    try:
        payload = _read_json(cache_path)
    except Exception as exc:
        return _CacheState(ok=False, error=f"cache read failed: {_sanitize_error(exc)}")
    return _derive_payload_from_constituents(payload, index_code=index_code, top_n=top_n, today=today)


def _write_cache_atomic(cache_path: Path, payload: dict[str, Any]) -> None:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = cache_path.with_name(f"{cache_path.name}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, cache_path)


def _refresh_live(
    *,
    index_code: str,
    cache_path: Path,
    top_n: int,
    logger: logging.Logger | None,
    ak_module: Any,
    today: dt.date,
) -> GemAnchorLoadResult:
    sources = [
        (
            SELECTED_CNI_SOURCE,
            SELECTED_CNI_PROVIDER,
            lambda: ak_module.index_detail_cni(symbol=index_code),
        ),
        (
            SELECTED_CSINDEX_SOURCE,
            SELECTED_CSINDEX_PROVIDER,
            lambda: ak_module.index_stock_cons_weight_csindex(symbol=index_code),
        ),
    ]
    all_attempts: list[dict[str, Any]] = []
    last_error = ""
    last_code = "DATA_EMPTY"
    for source, provider, fn in sources:
        source_attempt: dict[str, Any] | None = None
        attempts: list[dict[str, Any]] = list(all_attempts)
        try:
            df, source_attempt = _call_source(source, provider, fn)
            source_attempt["row_count"] = len(df) if hasattr(df, "__len__") else 0
            attempts.append(source_attempt)
            constituents, sample_date = _extract_weight_rows(df, source=source, today=today)
            payload = _validate_universe(
                constituents,
                source=source,
                sample_date=sample_date,
                top_n=top_n,
                index_code=index_code,
                ak_module=ak_module,
                attempts=attempts,
            )
            _set_payload_update_date(payload, today)
            _write_cache_atomic(cache_path, payload)
            if logger:
                logger.info(
                    "gem_anchor_weights refreshed source=%s rows=%d top_n=%d full_weight_sum=%.4f",
                    source,
                    len(constituents),
                    top_n,
                    payload["source_proof"]["full_weight_sum"],
                )
            return GemAnchorLoadResult(
                ok=True,
                data=payload,
                provider=source,
                as_of=sample_date,
                stale=False,
            )
        except Exception as exc:
            if isinstance(exc, GemAnchorSourceError):
                source_attempt = exc.attempt
                attempts.append(source_attempt)
            elif source_attempt is None:
                source_attempt = {
                    "source": source,
                    "provider": provider,
                    "ok": False,
                    "elapsed_ms": 0,
                    "timeout": isinstance(exc, GemAnchorSourceTimeout),
                    "error_code": _error_code(exc),
                    "error_message": _sanitize_error(exc),
                }
                attempts.append(source_attempt)
            else:
                source_attempt["ok"] = False
                source_attempt["error_code"] = _error_code(exc)
                source_attempt["error_message"] = _sanitize_error(exc)
            all_attempts = attempts
            last_error = _sanitize_error(exc)
            last_code = _error_code(exc)
            if logger:
                logger.warning("gem_anchor_weights source failed source=%s error=%s", source, last_error)

    errors = [
        f"{item.get('source')}:{item.get('error_message')}"
        for item in all_attempts
        if item.get("error_message")
    ]
    summary = "; ".join(errors)[:500] if errors else (last_error or "all gem anchor weight sources failed")
    return GemAnchorLoadResult(
        ok=False,
        data={"source_proof": {"attempts": all_attempts}},
        provider="gem_anchor_weights",
        error_code=last_code,
        error_message=summary,
    )


def load_gem_anchor_weights(
    index_code: str,
    cache_path: str | Path,
    ttl_days: int,
    top_n: int,
    logger: logging.Logger | None = None,
    ak_module: Any | None = None,
    today: dt.date | None = None,
) -> GemAnchorLoadResult:
    """Load validated GEM anchor weights with source-chain refresh and cache fallback."""
    ak_mod = ak_module or ak
    now = _today(today)
    path = Path(cache_path)

    cache_state = _validate_cache_payload(path, index_code=index_code, top_n=top_n, today=now)
    if cache_state.ok and cache_state.updated_age_days < ttl_days:
        if logger:
            logger.info(
                "gem_anchor_weights cache hit source=%s age_days=%d sample_date=%s",
                cache_state.selected_source,
                cache_state.updated_age_days,
                cache_state.sample_date,
            )
        return GemAnchorLoadResult(
            ok=True,
            data=cache_state.payload,
            provider=cache_state.selected_source,
            as_of=cache_state.sample_date,
            stale=False,
        )

    live = _refresh_live(
        index_code=index_code,
        cache_path=path,
        top_n=top_n,
        logger=logger,
        ak_module=ak_mod,
        today=now,
    )
    if live.ok:
        return live

    if cache_state.ok and cache_state.updated_age_days <= GEM_ANCHOR_MAX_STALE_DAYS:
        if logger:
            logger.warning(
                "gem_anchor_weights using stale cache source=%s age_days=%d sample_date=%s live_error=%s",
                cache_state.selected_source,
                cache_state.updated_age_days,
                cache_state.sample_date,
                live.error_message,
            )
        return GemAnchorLoadResult(
            ok=True,
            data=cache_state.payload,
            provider=cache_state.selected_source,
            as_of=cache_state.sample_date,
            stale=True,
        )

    message = f"live_error={live.error_message}; cache_error={cache_state.error}"
    return GemAnchorLoadResult(
        ok=False,
        data=live.data,
        provider=live.provider,
        error_code=live.error_code or "DATA_EMPTY",
        error_message=message,
    )
