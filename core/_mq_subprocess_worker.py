#!/usr/bin/env python3
from __future__ import annotations

import inspect
import json
import math
import re
import sys

PROTOCOL_VERSION = 1
RESULT_PREFIX = "__MQ_RESULT__"
_WRITE_COMMANDS = frozenset({
    "order_target_percent", "order_percent", "order_volume", "order_value",
    "order_cancel", "order_cancel_all", "order_close_all",
})

_CODE_FIELDS = ("symbol", "code", "order_book_id", "sec_id", "stock_code")
_ORDER_ID_FIELDS = ("order_id", "id", "cl_ord_id", "entrust_no")
_STATUS_FIELDS = ("status", "state", "order_status", "entrust_status")
_POSITION_FIELDS = _CODE_FIELDS + (
    "side", "volume", "volume_today", "amount", "price", "fpnl", "cost", "available",
    "available_today", "order_frozen", "order_frozen_today", "market_value", "last_price",
    "account_id", "vwap", "weight", "target_weight", "percent", "position_ratio", "ratio",
)
_ORDER_FIELDS = _CODE_FIELDS + _ORDER_ID_FIELDS + _STATUS_FIELDS + (
    "side", "position_effect", "order_type", "price", "volume", "filled_volume", "filled_quantity",
    "remaining_volume", "leaves_qty", "filled_amount", "filled_vwap", "created_at", "updated_at",
    "account_id", "strategy_id",
)
_CASH_FIELDS = (
    "cash", "available", "available_cash", "total_cash", "balance", "frozen", "market_value", "nav",
    "pnl", "fpnl", "cum_inout", "cum_trade", "cum_commission", "last_trade", "last_pnl",
    "last_commission", "last_inout", "account_id",
)
_EXEC_FIELDS = _ORDER_FIELDS + (
    "exec_id", "execution_id", "exec_type", "fill_status", "avg_price", "trade_price", "quantity",
    "last_price", "last_qty", "filled_qty", "amount", "commission", "cost", "trading_day",
    "trade_date", "date", "timestamp", "trade_time", "execution_time",
)
_LIST_FIELDS = {
    "get_positions": _POSITION_FIELDS, "get_position": _POSITION_FIELDS, "get_orders": _ORDER_FIELDS,
    "get_unfinished_orders": _ORDER_FIELDS, "get_execution_reports": _EXEC_FIELDS,
}
_ALLOWED_COMMANDS = _LIST_FIELDS.keys() | _WRITE_COMMANDS | {"get_cash"}
_CMD_ALTERNATES = {
    "get_positions": ("get_position",), "get_position": ("get_positions",),
    "get_orders": ("get_unfinished_orders",),
}
_ALL_FIELDS = frozenset(_POSITION_FIELDS + _ORDER_FIELDS + _CASH_FIELDS + _EXEC_FIELDS)
_SYMBOL_RE = re.compile(r"(?:SHSE\.6[0-9]{5}|SZSE\.[03][0-9]{5})")
_SENSITIVE_RE = re.compile(r"[0-9a-fA-F]{20,}|ac[0-9a-fA-F-]{30,}")


def _valid_write(cmd, args):
    if cmd == "order_cancel":
        return len(args) == 1 and isinstance(args[0], str) and bool(args[0].strip())
    if cmd in {"order_cancel_all", "order_close_all"}:
        return True
    if len(args) < 2 or not isinstance(args[0], str) or not _SYMBOL_RE.fullmatch(args[0]):
        return False
    value = args[1]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        value = float(value)
    except OverflowError:
        return False
    if not math.isfinite(value):
        return False
    if cmd == "order_target_percent":
        return len(args) == 2 and 0 <= value <= 1
    if cmd == "order_percent":
        return -1 <= value <= 1
    return value > 0 and (cmd != "order_volume" or value.is_integer())


def _error_status_code(error):
    for attr in ("status", "code", "errno"):
        value = getattr(error, attr, None)
        if isinstance(value, (int, str)) and not isinstance(value, bool) and str(value).isdigit():
            return int(value)
    match = re.search(r'\bstatus"?\s*[:=]\s*"?(\d+)\b', str(error), re.IGNORECASE)
    return int(match[1]) if match else None


def _redact(text, *credentials):
    for value in credentials:
        if value:
            text = text.replace(value, "***")
    return _SENSITIVE_RE.sub("***", text)


def _select_invocation(fn, candidates):
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        return candidates[0]
    for args, kwargs in candidates:
        try:
            signature.bind(*args, **kwargs)
        except TypeError:
            continue
        return args, kwargs
    raise TypeError("SDK signature does not accept explicit account arguments")


def _accepted_binding(result):
    if result is False or type(result) is int and result != 0:
        return False
    return not isinstance(result, dict) or (result.get("ok") is not False and result.get("status") in (None, 0))


def _bind_first(api, names, candidates):
    for name in names:
        fn = getattr(api, name, None)
        if callable(fn):
            try:
                args, kwargs = _select_invocation(fn, candidates)
                if _accepted_binding(fn(*args, **kwargs)):
                    return True
            except Exception:
                continue
    return False


def _bind_endpoint(api, endpoint):
    return not endpoint or _bind_first(
        api, ("set_serv_addr_v5", "set_serv_addr", "set_endpoint"), [((endpoint,), {})],
    )


def _bind_account(api, account_id):
    if not account_id:
        return True
    keywords = [((), {key: account_id}) for key in ("account_id", "account", "account_alias")]
    return (_bind_first(api, ("set_account_id", "set_account"), [((account_id,), {}), *keywords])
            or _bind_first(api, ("login", "account"), keywords))


def _target_order_arguments(api, fn, args, account_id):
    side = getattr(api, "PositionSide_Long", None)
    if side is None:
        side = getattr(api, "PositionSide_Buy", None)
    market = getattr(api, "OrderType_Market", None)
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        if side is None or market is None:
            raise TypeError("SDK order enums unavailable")
        return (*args, side, market), {"account": account_id}

    params = signature.parameters
    variadic = any(parameter.kind == inspect.Parameter.VAR_KEYWORD for parameter in params.values())
    account_key = next((key for key in ("account", "account_id") if key in params), None)
    if account_key is None and not variadic:
        raise TypeError("SDK target order does not accept an account")
    values = {account_key or "account": account_id}
    side_key = "side" if "side" in params and "position_side" not in params else "position_side"
    for key, value in ((side_key, side), ("order_type", market)):
        if key in params or variadic and value is not None:
            if value is None:
                raise TypeError(f"SDK enum unavailable for {key}")
            values[key] = value

    positional = [param for param in params.values() if param.kind == inspect.Parameter.POSITIONAL_ONLY]
    required = [index for index, param in enumerate(positional) if param.name in values]
    if required:
        for param in positional[len(args):max(required) + 1]:
            value = values.pop(param.name, param.default)
            if value is inspect.Parameter.empty:
                raise TypeError(f"SDK positional value unavailable for {param.name}")
            args += (value,)
    signature.bind(*args, **values)
    return args, values


def _query_arguments(fn, args, kwargs):
    candidates = [(args, kwargs)]
    if len(args) == 1 and not kwargs:
        candidates.extend(((), {key: args[0]}) for key in ("account_id", "account"))
    return _select_invocation(fn, [*candidates, ((), {})])


def _matches_write_account(fn, args, kwargs, account_id):
    accounts = ("account", "account_id", "account_alias")
    if any(key in kwargs and kwargs[key] != account_id for key in accounts):
        return False
    try:
        bound = inspect.signature(fn).bind(*args, **kwargs).arguments
    except (TypeError, ValueError):
        return True
    return all(key not in bound or bound[key] == account_id for key in accounts)


def _sdk_function(api, cmd):
    for name in (cmd, *_CMD_ALTERNATES.get(cmd, ())):
        fn = getattr(api, name, None)
        if callable(fn):
            return fn
    raise AttributeError(f"SDK function unavailable: {cmd}")


def _plain_value(value):
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, (list, tuple)):
        return [_plain_value(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _plain_value(item) for key, item in value.items()}
    isoformat = getattr(value, "isoformat", None)
    to_datetime = getattr(value, "ToDatetime", None)
    if callable(isoformat):
        return isoformat()
    if callable(to_datetime):
        to_json = getattr(value, "ToJsonString", None)
        if callable(to_json):
            return to_json()
        from datetime import timezone
        return to_datetime(tzinfo=timezone.utc).isoformat()
    return str(value)


def _extract_fields(obj, fields):
    if isinstance(obj, dict):
        return {key: _plain_value(obj.get(key)) for key in fields}
    attr = getattr(obj, "ListFields", None)
    if callable(attr):
        present = {field.name: value for field, value in attr()}
        return {key: _plain_value(present.get(key)) for key in fields}
    row = {}
    for key in fields:
        value = getattr(obj, key, None)
        row[key] = None if callable(value) else _plain_value(value)
    return row


def _normalize_result(cmd, result):
    if result is None or isinstance(result, (int, float, str, bool)):
        return result
    fields = _LIST_FIELDS.get(cmd, _CASH_FIELDS if cmd == "get_cash" else _ORDER_FIELDS)
    to_records = getattr(result, "to_dict", None)
    if callable(to_records):
        result = to_records("records")
        if not isinstance(result, list):
            raise ValueError("SDK table has invalid record shape")
    if isinstance(result, (list, tuple)):
        return [None if row is None else _extract_fields(row, fields) for row in result]
    row = _extract_fields(result, fields)
    return [row] if cmd in _LIST_FIELDS else row


def _cancel_arguments(api, args, kwargs, account_id):
    if kwargs.keys() - {"account", "account_id", "account_alias"}:
        raise ValueError("Unsupported cancellation arguments")
    order_id = args[0].strip()
    query = _sdk_function(api, "get_orders")
    query_args, query_kwargs = _query_arguments(query, (account_id,), {})
    orders = _normalize_result("get_orders", query(*query_args, **query_kwargs))
    if not isinstance(orders, list):
        raise ValueError("Cannot confirm cancellation order account")
    accounts = {
        str(row.get("account_id") or "") for row in orders
        if isinstance(row, dict) and any(str(row.get(key) or "").strip() == order_id for key in _ORDER_ID_FIELDS)
    }
    if accounts != {account_id}:
        raise ValueError("Cannot confirm cancellation order account")
    return (order_id,)


def _emit(payload):
    sys.stdout.write(RESULT_PREFIX + json.dumps(payload, allow_nan=False) + "\n")
    sys.stdout.flush()


def _fail(message, status=None):
    _emit({"v": PROTOCOL_VERSION, "ok": False, "error": message, "status": status})


def main():
    try:
        req = json.loads(sys.stdin.read())
    except ValueError:
        return _fail("Invalid request JSON")
    if not isinstance(req, dict) or type(req.get("v")) is not int or req["v"] != PROTOCOL_VERSION:
        return _fail("Unsupported protocol version")

    cmd = req.get("cmd")
    if not isinstance(cmd, str) or cmd not in _ALLOWED_COMMANDS:
        return _fail("Command is not allowlisted")
    token, account_id, endpoint = (req.get(key, "") for key in ("token", "account_id", "endpoint"))
    args, kwargs = req.get("args", []), req.get("kwargs", {})
    max_wait_ms = req.get("max_wait_ms", 15000)
    if (not all(isinstance(value, str) for value in (token, account_id, endpoint))
            or not isinstance(args, list) or not isinstance(kwargs, dict)
            or type(max_wait_ms) is not int or max_wait_ms <= 0):
        return _fail("Invalid request parameters")

    if cmd in _WRITE_COMMANDS:
        if not all(value.strip() for value in (token, account_id, endpoint)):
            return _fail("Write requires token, endpoint and account")
        if not _valid_write(cmd, args):
            return _fail(f"Invalid parameters for {cmd}")

    try:
        from gmtrade import api  # type: ignore[import-not-found]

        if not _accepted_binding(api.set_token(token)):
            return _fail("Cannot bind SDK token")
        _bind_first(api, ("set_option",), [((), {"max_wait_time": max_wait_ms})])
        if not _bind_endpoint(api, endpoint):
            return _fail("Cannot bind SDK endpoint")
        if not _bind_account(api, account_id):
            return _fail("Cannot bind SDK account")

        fn = _sdk_function(api, cmd)
        if cmd == "order_target_percent":
            if kwargs:
                return _fail("Target order requires symbol and percent")
            args, kwargs = _target_order_arguments(api, fn, tuple(args), account_id)
        elif cmd in _LIST_FIELDS or cmd == "get_cash":
            args, kwargs = _query_arguments(fn, args, kwargs)
        elif cmd in _WRITE_COMMANDS:
            if not _matches_write_account(fn, args, kwargs, account_id):
                return _fail("Write account differs from bound account")
            if cmd == "order_cancel":
                args = _cancel_arguments(api, args, kwargs, account_id)
        data = _normalize_result(cmd, fn(*args, **kwargs))
        _emit({"v": PROTOCOL_VERSION, "ok": True, "data": data})
    except Exception as error:
        _fail(_redact(str(error), token, account_id), _error_status_code(error))


if __name__ == "__main__":
    main()
