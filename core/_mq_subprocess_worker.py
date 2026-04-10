#!/usr/bin/env python3
"""MQ subprocess worker — runs in venv_mq310 with gmtrade SDK.

Protocol v1:
  stdin  -> JSON: {"v": 1, "cmd": "<allowlisted>", "token": "...", "account_id": "...",
                   "endpoint": "...", "max_wait_ms": 15000, "args": [], "kwargs": {}}
  stdout -> framed line: __MQ_RESULT__<JSON>
           {"v": 1, "ok": true, "data": ...} or {"v": 1, "ok": false, "error": "...", "status": <int|null>}
  stderr -> logging only (never parsed by caller)

The __MQ_RESULT__ prefix ensures the caller can find the result line even if the SDK
prints noise to stdout.
"""
from __future__ import annotations
import json
import sys
import logging
import re

logging.basicConfig(level=logging.WARNING, stream=sys.stderr)
logger = logging.getLogger("mq_worker")

PROTOCOL_VERSION = 1
RESULT_PREFIX = "__MQ_RESULT__"

# --- Strict command classification ---
_READ_COMMANDS = frozenset({
    "get_positions",
    "get_position",
    "get_cash",
    "get_orders",
    "get_unfinished_orders",
    "get_execution_reports",
})
_WRITE_COMMANDS = frozenset({
    "order_target_percent",
    "order_percent",
    "order_volume",
    "order_value",
    "order_cancel",
    "order_cancel_all",
    "order_close_all",
})
_ALLOWED_COMMANDS = _READ_COMMANDS | _WRITE_COMMANDS

# --- Alternate names for SDK version compatibility ---
_CMD_ALTERNATES = {
    "get_positions": ["get_position"],
    "get_position": ["get_positions"],
}

# --- Explicit DTO fields for known SDK objects ---
_POSITION_FIELDS = [
    "symbol", "side", "volume", "volume_today", "amount", "price",
    "fpnl", "cost", "order_frozen", "order_frozen_today",
    "available", "available_today", "market_value", "last_price",
    "account_id", "vwap",
]
_ORDER_FIELDS = [
    "order_id", "cl_ord_id", "symbol", "side", "position_effect",
    "order_type", "status", "price", "volume", "filled_volume",
    "filled_amount", "filled_vwap", "created_at", "updated_at",
    "account_id", "strategy_id",
]
_CASH_FIELDS = [
    "available", "balance", "frozen", "market_value", "nav",
    "pnl", "fpnl", "cum_inout", "cum_trade", "cum_commission",
    "last_trade", "last_pnl", "last_commission", "last_inout",
    "account_id",
]
_EXEC_RPT_FIELDS = [
    "exec_id", "order_id", "cl_ord_id", "symbol", "side",
    "position_effect", "exec_type", "price", "volume", "amount",
    "commission", "cost", "created_at", "account_id",
]

# --- Parameter schema for write commands ---
_SYMBOL_RE = re.compile(r"^[A-Z]{4}\.\d{6}$")  # e.g., SHSE.600519

_WRITE_CMD_VALIDATORS = {
    "order_target_percent": lambda args, kw: (
        len(args) >= 2
        and isinstance(args[0], str) and _SYMBOL_RE.match(args[0])
        and isinstance(args[1], (int, float)) and -0.01 <= float(args[1]) <= 1.0
    ),
    "order_percent": lambda args, kw: (
        len(args) >= 2
        and isinstance(args[0], str) and _SYMBOL_RE.match(args[0])
        and isinstance(args[1], (int, float)) and -1.0 <= float(args[1]) <= 1.0
    ),
    "order_volume": lambda args, kw: (
        len(args) >= 2
        and isinstance(args[0], str) and _SYMBOL_RE.match(args[0])
        and isinstance(args[1], (int, float)) and float(args[1]) >= 0
    ),
    "order_value": lambda args, kw: (
        len(args) >= 2
        and isinstance(args[0], str) and _SYMBOL_RE.match(args[0])
        and isinstance(args[1], (int, float)) and float(args[1]) >= 0
    ),
    "order_cancel": lambda args, kw: len(args) >= 1 and isinstance(args[0], str),
    "order_cancel_all": lambda args, kw: True,
    "order_close_all": lambda args, kw: True,
}

# --- Sensitive pattern redaction ---
_SENSITIVE_RE = re.compile(r"[0-9a-fA-F]{20,}|ac[0-9a-f-]{30,}")


def _error_status_code(e: Exception) -> "int | None":
    """Extract numeric status code from SDK exception."""
    msg = str(e)
    try:
        d = json.loads(msg)
        s = d.get("status")
        if isinstance(s, int):
            return s
    except Exception:
        pass
    return None


def _redact(text: str) -> str:
    """Strip token/account-like patterns from text."""
    return _SENSITIVE_RE.sub("***", text)


def _extract_fields(obj, fields: "list[str]") -> dict:
    """Extract known fields from an SDK object. Safe, no reflection."""
    if isinstance(obj, dict):
        return {f: obj.get(f) for f in fields}
    d = {}
    for f in fields:
        try:
            val = getattr(obj, f, None)
            if val is not None and not callable(val):
                if hasattr(val, "isoformat"):
                    val = val.isoformat()
                elif not isinstance(val, (str, int, float, bool)):
                    val = str(val)
                d[f] = val
            else:
                d[f] = None
        except Exception:
            d[f] = None
    return d


def _normalize_result(cmd: str, result):
    """Normalize SDK result using explicit DTO mapping per command.

    Contract: list-returning commands always return list; scalar commands return scalar.
    None fields are preserved (not silently dropped).
    """
    if result is None:
        return None

    if isinstance(result, (int, float, str, bool)):
        return result

    field_map = {
        "get_positions": _POSITION_FIELDS,
        "get_position": _POSITION_FIELDS,
        "get_cash": _CASH_FIELDS,
        "get_orders": _ORDER_FIELDS,
        "get_unfinished_orders": _ORDER_FIELDS,
        "get_execution_reports": _EXEC_RPT_FIELDS,
        "order_target_percent": _ORDER_FIELDS,
        "order_percent": _ORDER_FIELDS,
        "order_volume": _ORDER_FIELDS,
        "order_value": _ORDER_FIELDS,
        "order_cancel": _ORDER_FIELDS,
        "order_cancel_all": _ORDER_FIELDS,
        "order_close_all": _ORDER_FIELDS,
    }
    fields = field_map.get(cmd)

    list_commands = {"get_positions", "get_position", "get_orders",
                     "get_unfinished_orders", "get_execution_reports"}

    if isinstance(result, (list, tuple)):
        items = [_extract_fields(item, fields) for item in result] if fields else [str(item) for item in result]
        return items

    if cmd in list_commands and fields:
        return [_extract_fields(result, fields)]

    if fields:
        return _extract_fields(result, fields)

    if isinstance(result, dict):
        return {str(k): v for k, v in result.items()
                if isinstance(v, (str, int, float, bool, type(None)))}

    return str(result)


def _emit(payload: dict):
    """Write framed result to stdout."""
    sys.stdout.write(RESULT_PREFIX + json.dumps(payload) + "\n")
    sys.stdout.flush()


def _fail(msg: str, status: "int | None" = None):
    _emit({"v": PROTOCOL_VERSION, "ok": False, "error": msg, "status": status})


def main():
    raw = sys.stdin.read().strip()
    if not raw:
        _fail("empty stdin")
        return

    try:
        req = json.loads(raw)
    except json.JSONDecodeError as e:
        _fail(f"invalid JSON: {e}")
        return

    if req.get("v", 1) != PROTOCOL_VERSION:
        _fail(f"unsupported protocol version: {req.get('v')}")
        return

    cmd = req.get("cmd", "")
    token = req.get("token", "")
    account_id = req.get("account_id", "")
    endpoint = req.get("endpoint", "")
    max_wait_ms = req.get("max_wait_ms", 15000)
    args = req.get("args", [])
    kwargs = req.get("kwargs", {})

    if cmd not in _ALLOWED_COMMANDS:
        _fail(f"command '{cmd}' not in allowlist")
        return

    if cmd in _WRITE_COMMANDS:
        validator = _WRITE_CMD_VALIDATORS.get(cmd)
        if validator and not validator(args, kwargs):
            _fail(f"parameter validation failed for '{cmd}'")
            return

    try:
        from gmtrade import api  # type: ignore[import-not-found]
    except ImportError:
        _fail("gmtrade not installed in this environment")
        return

    try:
        api.set_token(token)

        if hasattr(api, "set_option"):
            try:
                api.set_option(max_wait_time=max_wait_ms)
            except Exception:
                pass

        if endpoint:
            for fn_name in ["set_serv_addr_v5", "set_serv_addr", "set_endpoint"]:
                fn = getattr(api, fn_name, None)
                if callable(fn):
                    try:
                        fn(endpoint)
                        break
                    except Exception:
                        continue

        if account_id:
            login_fn = getattr(api, "login", None)
            if callable(login_fn):
                login_fn(account_id)
            else:
                for fn_name in ["set_account_id", "set_account"]:
                    fn = getattr(api, fn_name, None)
                    if callable(fn):
                        try:
                            fn(account_id)
                            break
                        except Exception:
                            continue

        fn = getattr(api, cmd, None)
        if fn is None:
            for alt in _CMD_ALTERNATES.get(cmd, []):
                fn = getattr(api, alt, None)
                if fn is not None:
                    break

        if fn is None or not callable(fn):
            _fail(f"SDK function '{cmd}' not found in gmtrade.api")
            return

        result = fn(*args, **kwargs)
        data = _normalize_result(cmd, result)
        _emit({"v": PROTOCOL_VERSION, "ok": True, "data": data})

    except Exception as e:
        status = _error_status_code(e)
        _fail(_redact(str(e)), status)


if __name__ == "__main__":
    main()
