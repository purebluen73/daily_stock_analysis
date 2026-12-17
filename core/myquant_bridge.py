from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import subprocess as _sp
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from threading import Lock, RLock
from types import SimpleNamespace
from typing import Any

from core._mq_subprocess_worker import (
    PROTOCOL_VERSION as _SUBPROCESS_PROTOCOL_VERSION,
    RESULT_PREFIX as _RESULT_PREFIX,
    _ALL_FIELDS, _CODE_FIELDS, _LIST_FIELDS, _ORDER_ID_FIELDS, _STATUS_FIELDS, _WRITE_COMMANDS,
    _accepted_binding, _bind_account, _bind_endpoint, _bind_first, _cancel_arguments, _error_status_code,
    _matches_write_account, _plain_value, _query_arguments, _redact, _sdk_function, _target_order_arguments,
    _valid_write,
)
from core.ledger_pit import MarketTimestamp, PITCutoff
from core.risk_control import (
    ABSOLUTE_MAX_POSITIONS, configured_flag, configured_position_count, daily_loss_blocked,
    effective_single_position_cap, finite_number, is_black_swan_active, market_date, market_now, risk_limit,
)
from core.trading_calendar import MARKET_TZ, is_cn_trading_day

logger = logging.getLogger(__name__)
BASE_DIR = Path(os.environ.get("STOCK_BASE_DIR") or Path(__file__).resolve().parents[1])
_MQ_GMTRADE_PYTHON_DEFAULT = str(BASE_DIR / "venv_mq310/bin/python3")
_MQ_WORKER_SCRIPT = str(Path(__file__).with_name("_mq_subprocess_worker.py").resolve())
_CASH_FIELDS = ("available", "available_cash", "cash", "total_cash", "balance")
_POSITION_NUMBERS = ("weight", "market_value", "volume")

_SUCCESS_ORDER_STATES = frozenset({"filled", "done", "closed"})
_FAILED_ORDER_STATES = frozenset({"canceled", "cancelled", "rejected", "expired", "suspended"})
_FINAL_ORDER_STATES = _SUCCESS_ORDER_STATES | _FAILED_ORDER_STATES
_ORDER_STATES = {
    "1": "pending", "2": "partially_filled", "3": "filled", "5": "canceled",
    "8": "rejected", "9": "suspended", "12": "expired",
}
_REBALANCE_TOLERANCE = 0.005
_EPSILON = 1e-6
_NATIVE_LOCK = RLock()
_native_owner = None


class _MQWriteNonRetryableError(RuntimeError):
    pass


def _parse_framed_stdout(stdout: str) -> str | None:
    for line in reversed(stdout.splitlines()):
        if line.startswith(_RESULT_PREFIX):
            return line[len(_RESULT_PREFIX):]
    return None


def _sanitize_stderr(stderr: str, max_len: int = 200, *, credentials=()) -> str:
    return _redact(stderr or "", *credentials)[:max_len]


def _subprocess_sdk_call(
    cmd: str, token: str, account_id: str, endpoint: str, max_wait_ms: int = 15000,
    timeout_sec: float = 30, args: list | None = None, kwargs: dict | None = None,
    gmtrade_python: str = _MQ_GMTRADE_PYTHON_DEFAULT,
) -> Any:
    if not os.path.isabs(gmtrade_python) or not os.path.isfile(gmtrade_python):
        raise RuntimeError("MQ worker interpreter unavailable")
    request = json.dumps({
        "v": _SUBPROCESS_PROTOCOL_VERSION, "cmd": cmd, "token": token,
        "account_id": account_id, "endpoint": endpoint, "max_wait_ms": max_wait_ms,
        "args": args or [], "kwargs": kwargs or {},
    }, allow_nan=False)
    proc = _sp.Popen([gmtrade_python, _MQ_WORKER_SCRIPT], stdin=_sp.PIPE, stdout=_sp.PIPE,
                     stderr=_sp.PIPE, text=True)
    try:
        stdout, stderr = proc.communicate(input=request, timeout=timeout_sec)
    except _sp.TimeoutExpired as error:
        proc.kill()
        proc.wait()
        raise TimeoutError(f"MQ worker {cmd} timed out") from error

    frame = _parse_framed_stdout(stdout)
    if frame is None or proc.returncode != 0:
        safe = _sanitize_stderr(stderr, credentials=(token, account_id))
        raise RuntimeError(f"MQ worker did not return a successful frame: {safe}")
    try:
        response = json.loads(frame)
    except ValueError as error:
        raise RuntimeError("Invalid JSON in MQ worker frame") from error
    if (not isinstance(response, dict) or type(response.get("v")) is not int
            or response["v"] != _SUBPROCESS_PROTOCOL_VERSION or not isinstance(response.get("ok"), bool)):
        raise RuntimeError("Invalid MQ worker protocol version or status")
    if response["ok"]:
        if "data" not in response:
            raise RuntimeError("MQ worker frame has no result data")
        data = response["data"]
        if cmd in _LIST_FIELDS and data is not None and not isinstance(data, list):
            raise RuntimeError("MQ worker list response has invalid shape")
        return data
    raise RuntimeError(json.dumps({
        "status": response.get("status"),
        "message": _redact(str(response.get("error", "Unknown worker error")), token, account_id),
        "function": cmd,
    }))


try:
    from gmtrade import api as gmtrade_api  # type: ignore[import-not-found]
except Exception:
    try:
        from gm import api as gmtrade_api  # type: ignore[import-not-found]
    except Exception:
        gmtrade_api = None

HAS_MYQUANT = gmtrade_api is not None


def normalize_security_code(value: str, allow_star_market: bool = True) -> str | None:
    if not isinstance(value, str):
        return None
    raw = value.strip()
    if not raw.isascii():
        return None
    if len(raw) == 6:
        code = raw
    elif len(raw) == 11 and raw[4] == ".":
        code = raw[5:]
        exchange = "SHSE" if code[0] == "6" else "SZSE"
        if raw[:4].upper() != exchange:
            return None
    else:
        return None
    if code[0] not in "603" or not code.isdigit() or not allow_star_market and code.startswith("68"):
        return None
    return code


def to_mq_code(code: str, allow_star_market: bool = False) -> str:
    symbol = normalize_security_code(code, allow_star_market)
    if symbol is None:
        raise ValueError(f"Unsupported security code: {code!r}")
    return ("SHSE." if symbol[0] == "6" else "SZSE.") + symbol


def from_mq_code(mq_code: str, allow_star_market: bool = False) -> str:
    symbol = normalize_security_code(mq_code, allow_star_market)
    if symbol is None or "." not in mq_code:
        raise ValueError(f"Invalid MQ symbol: {mq_code!r}")
    return symbol


class MyQuantBridge:
    class BrokerStateUnavailable(RuntimeError):
        pass

    class OrderSettlementFailed(RuntimeError):
        pass

    _SUCCESS_ORDER_STATES = _SUCCESS_ORDER_STATES
    _FAILED_ORDER_STATES = _FAILED_ORDER_STATES
    _FINAL_ORDER_STATES = _FINAL_ORDER_STATES

    def __init__(self, config: dict):
        self.config = config
        self._token = str(config.get("MQ_TOKEN") or "").strip()
        self._account_id = str(config.get("MQ_ACCOUNT_ID") or "").strip()
        self._endpoint = config.get("MQ_ENDPOINT", "api.myquant.cn:9000")
        self._endpoint_candidates = _parse_endpoint_candidates(config.get("MQ_ENDPOINT_CANDIDATES", ""), self._endpoint)
        self._active_endpoint = self._endpoint_candidates[0]
        self._api_max_wait_ms = _positive_int(config.get("MQ_API_MAX_WAIT_MS"), 15000)
        self._position_query_timeout_sec = _positive_int(config.get("MQ_POSITION_QUERY_TIMEOUT_SEC"), 20)
        self.order_settlement_timeout_sec = _positive_int(config.get("MQ_ORDER_SETTLEMENT_TIMEOUT_SEC"), 60)
        self.rebalance_timeout_sec = _positive_int(config.get("MQ_REBALANCE_TIMEOUT_SEC"), 90)
        self.order_poll_interval_sec = _positive_int(config.get("MQ_ORDER_POLL_INTERVAL_SEC"), 3)
        self.dry_run = configured_flag(config, "MQ_DRY_RUN", True)
        self.allow_star_market = configured_flag(config, "MQ_ALLOW_STAR_MARKET", False)
        self._gmtrade_python = str(config.get("MQ_GMTRADE_PYTHON") or _MQ_GMTRADE_PYTHON_DEFAULT)
        self._subprocess_mode = not self.dry_run and not (HAS_MYQUANT and _is_gmtrade_runtime_api(gmtrade_api))
        self._live_unavailable = self._subprocess_mode and not (
            os.path.isabs(self._gmtrade_python) and os.path.isfile(self._gmtrade_python)
            and os.access(self._gmtrade_python, os.X_OK) and os.path.isfile(_MQ_WORKER_SCRIPT)
        )
        if self._live_unavailable:
            self.dry_run = True
            self._subprocess_mode = False
            logger.error("[MQ] Trading SDK and worker unavailable")
        self._connected = False
        self._max_retries = 3
        self._retry_delays = (2, 4, 8)
        self._deadline: float | None = None
        self._rebalance_lock = Lock()
        self._native_context = object()
        self.last_stale_orders: list[dict] = []

    def connect(self) -> bool:
        if self._live_unavailable:
            return False
        if self._connected or self.dry_run:
            self._connected = True
            return True
        if not self._token or not self._account_id:
            logger.error("[MQ] Token and account required for broker connection")
            return False
        for endpoint in _ordered_endpoints(self._endpoint_candidates, self._active_endpoint):
            self._check_deadline()
            try:
                self._connect_with_endpoint(endpoint)
            except Exception as error:
                logger.warning("[MQ] Endpoint probe failed (%s): %s", _error_status_code(error), self._safe_error(error))
                continue
            self._connected = True
            return True
        return False

    def reconnect(self) -> bool:
        self._connected = False
        return self.connect()

    def _connect_with_endpoint(self, endpoint: str) -> None:
        if self._live_unavailable:
            raise self.BrokerStateUnavailable("Worker unavailable")
        self._check_deadline()
        if self._subprocess_mode:
            probe = self._worker_call("get_orders", (self._account_id,), {}, endpoint)
            self._validate_query_result("get_orders", probe)
        else:
            self._bind_native(endpoint)
        self._check_deadline()
        self._active_endpoint = endpoint

    def _bind_native(self, endpoint):
        global _native_owner
        with _NATIVE_LOCK:
            _native_owner = None
            self._check_deadline()
            if not HAS_MYQUANT or not _is_gmtrade_runtime_api(gmtrade_api):
                raise self.BrokerStateUnavailable("Native trading SDK unavailable")
            if not _accepted_binding(_sdk_function(gmtrade_api, "set_token")(self._token)):
                raise self.BrokerStateUnavailable("Cannot bind SDK token")
            self._set_native_wait()
            if not _bind_endpoint(gmtrade_api, endpoint):
                raise self.BrokerStateUnavailable("Cannot bind SDK endpoint")
            if not _bind_account_context_with_api(gmtrade_api, self._account_id):
                raise self.BrokerStateUnavailable("Cannot bind SDK account")
            self._check_deadline()
            probe = _sdk_call_with_api(gmtrade_api, "get_orders", self._account_id)
            self._check_deadline()
            self._validate_query_result("get_orders", probe)
            _native_owner = (self._native_context, endpoint)

    def _safe_error(self, error):
        return _redact(str(error), self._token, self._account_id)

    def _check_deadline(self):
        if self._deadline is None:
            return float("inf")
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("MQ rebalance deadline exceeded")
        return remaining

    def _set_native_wait(self):
        wait = min(self._api_max_wait_ms, max(1, self._check_deadline() * 1000))
        _bind_first(gmtrade_api, ("set_option",), [((), {"max_wait_time": int(wait)})])

    def _worker_call(self, cmd, args, kwargs, endpoint):
        timeout = min(self._position_query_timeout_sec, self._check_deadline())
        return _subprocess_sdk_call(
            cmd=cmd, token=self._token, account_id=self._account_id, endpoint=endpoint,
            max_wait_ms=min(self._api_max_wait_ms, max(1, int(timeout * 1000))),
            timeout_sec=timeout, args=list(args), kwargs=kwargs, gmtrade_python=self._gmtrade_python,
        )

    def _sdk_or_subprocess(self, cmd: str, *args, **kwargs) -> Any:
        is_write = cmd in _WRITE_COMMANDS
        try:
            self._check_deadline()
            if self._live_unavailable or self.dry_run or not self._connected:
                raise self.BrokerStateUnavailable("Trading route unavailable")
            if is_write:
                if not _valid_write(cmd, args) or cmd == "order_target_percent" and kwargs:
                    raise ValueError(f"Invalid parameters for {cmd}")
                if not (configured_flag(self.config, "MQ_ENABLED", False) and self._token and self._account_id):
                    raise self.BrokerStateUnavailable("Broker writes are disabled")
                if any(key in kwargs and kwargs[key] != self._account_id for key in ("account", "account_id")):
                    raise self.BrokerStateUnavailable("Write account differs from bound account")
            if self._subprocess_mode:
                result = self._worker_call(cmd, args, kwargs, self._active_endpoint)
            else:
                result = self._native_call(cmd, args, kwargs)
            if not is_write:
                self._check_deadline()
            return result
        except Exception as error:
            if is_write:
                raise _MQWriteNonRetryableError(f"{cmd}: {self._safe_error(error)}") from error
            raise

    def _native_call(self, cmd, args, kwargs):
        # The SDK binds account and endpoint to process-global state.
        with _NATIVE_LOCK:
            if _native_owner != (self._native_context, self._active_endpoint):
                self._bind_native(self._active_endpoint)
            self._set_native_wait()
            self._check_deadline()
            if cmd in _WRITE_COMMANDS:
                fn = _sdk_function(gmtrade_api, cmd)
                if cmd == "order_target_percent":
                    args, kwargs = _target_order_arguments(gmtrade_api, fn, args, self._account_id)
                elif not _matches_write_account(fn, args, kwargs, self._account_id):
                    raise ValueError("Write account differs from bound account")
                elif cmd == "order_cancel":
                    args = _cancel_arguments(gmtrade_api, args, kwargs, self._account_id)
                self._check_deadline()
                return fn(*args, **kwargs)
            return _sdk_call_with_api(gmtrade_api, cmd, *args, **kwargs)

    def _retry(self, name, fn, *args, **kwargs):
        for attempt in range(self._max_retries):
            self._check_deadline()
            try:
                return fn(*args, **kwargs)
            except _MQWriteNonRetryableError:
                raise
            except Exception:
                if attempt == self._max_retries - 1:
                    raise
                delay = self._retry_delays[min(attempt, len(self._retry_delays) - 1)]
                time.sleep(min(delay, self._check_deadline()))

    def _validate_account_rows(self, records):
        for row in records:
            account = row.get("account_id")
            if account not in (None, "") and self._account_id and str(account) != self._account_id:
                raise self.BrokerStateUnavailable("Unexpected broker account in snapshot")
        return records

    def _query_rows(self, cmd):
        return self._validate_query_result(cmd, self._sdk_or_subprocess(cmd, self._account_id))

    def _validate_query_result(self, cmd, result):
        records = self._validate_account_rows(_as_records(result))
        if cmd in ("get_orders", "get_execution_reports"):
            identifiers = _ORDER_ID_FIELDS if cmd == "get_orders" else (*_ORDER_ID_FIELDS, "exec_id", "execution_id")
            if any(not _first_text(row, identifiers) for row in records):
                raise self.BrokerStateUnavailable(f"Incomplete identities in {cmd}")
        return records

    def _read_rows(self, cmd):
        if not self.connect():
            return None
        if self.dry_run:
            return []
        return self._read_connected_rows(cmd)

    def _read_connected_rows(self, cmd):
        try:
            return self._retry(cmd, self._query_rows, cmd)
        except Exception as error:
            logger.warning("[MQ] %s failed: %s", cmd, self._safe_error(error))
            return None

    def get_orders(self) -> list[dict] | None:
        return self._read_rows("get_orders")

    def get_execution_reports(self) -> list[dict] | None:
        return self._read_rows("get_execution_reports")

    def pull_trades(self) -> list[dict] | None:
        records = self.get_execution_reports()
        return [_plain_value(row) for row in records] if records is not None else None

    def get_positions(self) -> list[dict] | None:
        try:
            return list(self._query_position_rows().values())
        except self.BrokerStateUnavailable as error:
            logger.warning("[MQ] get_positions failed: %s", self._safe_error(error))
            return None

    def _query_position_rows(self, *, route_key=None) -> dict[str, dict]:
        try:
            if route_key is None:
                if not self.connect():
                    raise self.BrokerStateUnavailable("Broker connection unavailable")
                if self.dry_run:
                    return {}
                endpoints = _ordered_endpoints(self._endpoint_candidates, self._active_endpoint)
            else:
                if self.dry_run or self._live_unavailable or not (self._token and self._account_id):
                    raise self.BrokerStateUnavailable("Cannot verify the order route")
                endpoints = self._route_endpoints(route_key)
                if len(endpoints) != 1:
                    raise self.BrokerStateUnavailable("Cannot identify the order route")
            for endpoint in endpoints:
                try:
                    if not self._connected or endpoint != self._active_endpoint:
                        self._connect_with_endpoint(endpoint)
                        self._connected = True
                    return self._validated_positions(self._query_rows("get_positions"))
                except Exception as error:
                    self._connected = False
                    if _error_status_code(error) != 1010 and not _is_timeout_error(error):
                        raise
                    logger.warning("[MQ] Position query failed on endpoint: %s", self._safe_error(error))
        except Exception as error:
            if isinstance(error, self.BrokerStateUnavailable):
                raise
            raise self.BrokerStateUnavailable("Broker positions unavailable") from error
        raise self.BrokerStateUnavailable("Broker positions unavailable on all endpoints")

    def _validated_positions(self, positions):
        if not isinstance(positions, (list, tuple)):
            raise self.BrokerStateUnavailable("Broker positions unavailable")
        rows = {}
        for row in positions:
            code = _position_code(row)
            if not code or any((value := row.get(key)) is not None and not _nonnegative(value)
                               for key in _POSITION_NUMBERS):
                raise self.BrokerStateUnavailable("Invalid broker position row")
            if str(row.get("side", "")).lower() in {"2", "short", "positionside_short"}:
                raise self.BrokerStateUnavailable("Short broker positions are unsupported")
            weight = _number(row.get("weight"))
            zero_weight = weight == 0 or (weight is None and _number(row.get("market_value")) == 0)
            if zero_weight and any(
                (value := _number(row.get(key))) is not None and value > 0
                for key in ("market_value", "volume")
            ):
                raise self.BrokerStateUnavailable(f"Zero weight contradicts broker exposure for {code}")
            previous = rows.get(code)
            if previous is not None and any(
                _number(row.get(key)) != _number(previous.get(key)) for key in _POSITION_NUMBERS
            ):
                raise self.BrokerStateUnavailable(f"Conflicting broker positions for {code}")
            rows[code] = row
        return rows

    def _positions_to_weights(self, positions, *, nav_provider=None) -> dict[str, float]:
        return self._weights_from_rows(self._validated_positions(positions), nav_provider or self.get_nav)

    def _weights_from_rows(self, rows, nav_provider) -> dict[str, float]:
        weights = {}
        nav = None
        for code, row in rows.items():
            weight = _number(row.get("weight"))
            if weight is None:
                market_value = _number(row.get("market_value"))
                if market_value is None:
                    raise self.BrokerStateUnavailable(f"Market value unavailable for {code}")
                if nav is None:
                    nav = _number(nav_provider())
                    if nav is None or nav <= 0:
                        raise self.BrokerStateUnavailable("NAV unavailable for position weights")
                weight = market_value / nav
                if not math.isfinite(weight) or (weight == 0 and market_value > 0):
                    raise self.BrokerStateUnavailable(f"Invalid derived weight for {code}")
            weights[code] = weight
        return weights

    def _get_broker_positions(self, *, route_key=None) -> dict[str, float]:
        rows = self._query_position_rows(route_key=route_key)
        endpoint = self._active_endpoint
        weights = self._weights_from_rows(rows, lambda: self._get_nav(rows))
        if endpoint != self._active_endpoint:
            raise self.BrokerStateUnavailable("Position weights span broker endpoints")
        return weights

    def pull_positions(self, *, route_key=None) -> dict[str, float] | None:
        try:
            return self._get_broker_positions(route_key=route_key)
        except self.BrokerStateUnavailable as error:
            logger.warning("[MQ] pull_positions failed: %s", self._safe_error(error))
            return None

    def _cash_row(self):
        data = self._retry("get_cash", self._sdk_or_subprocess, "get_cash", self._account_id)
        if _number(data) is not None:
            return {"cash": data}
        rows = self._validate_account_rows(_as_records(data))
        if len(rows) != 1:
            raise self.BrokerStateUnavailable("Cash response does not describe one account")
        return rows[0]

    def get_cash(self) -> float | None:
        try:
            if not self.connect():
                return None
            if self.dry_run:
                return 1_000_000.0
            return _first_number(self._cash_row(), _CASH_FIELDS)
        except Exception as error:
            logger.warning("[MQ] get_cash failed: %s", self._safe_error(error))
            return None

    def get_nav(self) -> float | None:
        return self._get_nav()

    def get_nav_sample(self):
        if self.dry_run or not self.connect():
            return None
        cash = self._cash_row()
        nav = _number(cash.get("nav"))
        if nav is None or nav <= 0:
            return None
        return {"nav": nav, "cum_inout": _number(cash.get("cum_inout"))}

    def _get_nav(self, position_rows=None) -> float | None:
        try:
            if not self.connect():
                return None
            if self.dry_run:
                return 1_000_000.0
            cash_row = self._cash_row()
            nav = _number(cash_row.get("nav"))
            if nav is not None and nav > 0:
                return nav
            cash = _first_number(cash_row, _CASH_FIELDS)
            if cash is None:
                return None
            endpoint = self._active_endpoint
            rows = self._query_position_rows() if position_rows is None else position_rows
            if self._active_endpoint != endpoint:
                return None
            values = [_number(row.get("market_value")) for row in rows.values()]
            if any(value is None for value in values):
                return None
            nav = math.fsum([cash, *values])
            return nav if math.isfinite(nav) and nav > 0 else None
        except Exception as error:
            logger.warning("[MQ] get_nav failed: %s", self._safe_error(error))
            return None

    def _route_key(self, endpoint=None):
        route = json.dumps([self._account_id, self._active_endpoint if endpoint is None else endpoint],
                           separators=(",", ":"))
        return hashlib.sha256(route.encode()).hexdigest()

    def _route_endpoints(self, route_key):
        return [endpoint for endpoint in self._endpoint_candidates if self._route_key(endpoint) == route_key]

    def _order_target_percent(self, code: str, percent: float) -> dict:
        # A zero target may close an existing STAR holding even if new STAR buys are disabled.
        symbol = to_mq_code(code, allow_star_market=self.allow_star_market or percent == 0)
        submitted = {
            "code": symbol[5:], "target_percent": percent,
            "submit_ts": datetime.now(MARKET_TZ).isoformat(timespec="seconds"),
        }
        if self.dry_run:
            return dict(submitted, order_id=f"dryrun-{symbol}-{time.time_ns()}", status="submitted", dry_run=True)
        route_key = self._route_key()
        try:
            result = self._sdk_or_subprocess("order_target_percent", symbol, percent)
            [row] = self._validate_account_rows(_as_records(result))
            order_id = _first_text(row, _ORDER_ID_FIELDS)
            state = _order_state(row) or "submitted"
            if not order_id and state in _FAILED_ORDER_STATES:
                raise self.OrderSettlementFailed(f"Order for {code} {state}")
            if not order_id:
                raise ValueError("Missing broker order ID")
            return dict(submitted, order_id=order_id, status=state, route_key=route_key, raw=result)
        except (_MQWriteNonRetryableError, self.OrderSettlementFailed):
            raise
        except Exception as error:
            raise _MQWriteNonRetryableError(f"Order acknowledgement unavailable for {code}") from error

    def _validated_targets(self, target_weights):
        limit = effective_single_position_cap(self.config)
        if not isinstance(target_weights, dict) or len(target_weights) > ABSOLUTE_MAX_POSITIONS:
            raise ValueError("Invalid target portfolio or position ceiling exceeded")
        targets = {}
        for code, weight in target_weights.items():
            symbol = to_mq_code(code, allow_star_market=self.allow_star_market)
            normalized = symbol[5:]
            value = finite_number(weight)
            if normalized in targets or value is None or not 0 <= value <= limit:
                raise ValueError(f"Invalid or duplicate target weight for {normalized}")
            targets[normalized] = value
        if (math.fsum(targets.values()) > 1.0 + _EPSILON
                or sum(weight > 0 for weight in targets.values()) > configured_position_count(self.config)):
            raise ValueError("Target portfolio exceeds total weight or position limit")
        return targets

    def _risk_blocks_buys(self):
        return (is_black_swan_active(self.config, dry_run=self.dry_run)
                or risk_limit(self.config, "MQ_STOP_LOSS_PCT") is None
                or risk_limit(self.config, "MQ_TAKE_PROFIT_PCT") is None
                or daily_loss_blocked(self.config, BASE_DIR / "data", self.dry_run, today=market_date()))

    def _quote_blocks_buy(self, code, quote_check):
        return not self.dry_run and quote_check is not None and not quote_check(code)

    def _fits_portfolio_limits(self, weights):
        return (math.fsum(weights) <= 1.0 + _EPSILON
                and sum(weight > 0 for weight in weights) <= configured_position_count(self.config))

    def rebalance(self, target_weights: dict[str, float], *, managed_codes: set[str] | None = None,
                  quote_check=None) -> list[dict]:
        with self._rebalance_lock:
            if self._live_unavailable or self.last_stale_orders:
                raise self.BrokerStateUnavailable("Broker route unavailable or orders still unresolved")
            self._deadline = time.monotonic() + self.rebalance_timeout_sec
            try:
                return self._rebalance(target_weights, managed_codes, quote_check)
            finally:
                self._deadline = None

    def _rebalance(self, target_weights, managed_codes, quote_check):
        targets = self._validated_targets(target_weights)
        if not self.dry_run and not configured_flag(self.config, "MQ_ENABLED", False):
            raise self.BrokerStateUnavailable("Broker writes are disabled")
        managed = set(targets) if managed_codes is None else managed_codes
        if not targets.keys() <= managed:
            raise ValueError("Targets must belong to the managed portfolio")
        current = self._get_broker_positions()
        if current is None or current.keys() - managed:
            raise self.BrokerStateUnavailable("Broker positions unknown or contain unmanaged holdings")
        if any(not _nonnegative(weight) for weight in current.values()):
            raise self.BrokerStateUnavailable("Invalid current broker weight")
        limit = effective_single_position_cap(self.config)
        sells, buys, unchanged = [], [], []
        for code in sorted(current.keys() | targets.keys()):
            held, target = current.get(code, 0.0), targets.get(code, 0.0)
            if target < held and (target == 0 or held > limit or held - target > _REBALANCE_TOLERANCE):
                to_mq_code(code, allow_star_market=self.allow_star_market or target == 0)
                sells.append((code, target))
            elif target > held and (held == 0 or target - held > _REBALANCE_TOLERANCE):
                buys.append((code, target))
            else:
                unchanged.append(held)
        if buys and (self._risk_blocks_buys()
                     or any(self._quote_blocks_buy(code, quote_check) for code, _ in buys)
                     or not self._fits_portfolio_limits(unchanged + [weight for _, weight in sells + buys])):
            raise self.BrokerStateUnavailable("Risk policy blocks increasing broker exposure")
        self._check_deadline()
        route_key = self._route_key() if sells and buys and not self.dry_run else None
        submitted = self._submit_leg(sells)
        try:
            if route_key is not None:
                latest = self._get_broker_positions()
                self._check_deadline()
                if (latest is None or self._route_key() != route_key or latest.keys() - managed
                        or any(not _target_confirmed(latest.get(code, 0.0), target)
                               for code, target in sells)):
                    raise self.BrokerStateUnavailable("Broker positions do not confirm the sell leg")
                buys = [(code, target) for code, target in buys
                        if (held := latest.get(code, 0.0)) < target
                        and (held == 0 or target - held > _REBALANCE_TOLERANCE)]
                if not self._fits_portfolio_limits((latest | dict(buys)).values()):
                    raise self.BrokerStateUnavailable("Latest broker weights exceed portfolio limits")
            return submitted + self._submit_leg(buys, increasing=True, quote_check=quote_check)
        except Exception:
            if not self.dry_run:
                self.last_stale_orders = [_pending_order(order) for order in submitted] + self.last_stale_orders
            raise

    def _submit_leg(self, targets, *, increasing=False, quote_check=None):
        submitted = []
        try:
            for code, target in targets:
                self._check_deadline()
                if increasing and (self._risk_blocks_buys() or self._quote_blocks_buy(code, quote_check)):
                    raise self.BrokerStateUnavailable("Risk policy blocks increasing broker exposure")
                try:
                    order = self._order_target_percent(code, target)
                except _MQWriteNonRetryableError:
                    submitted.append({"order_id": "", "code": code, "reason": "Unknown acknowledgement"})
                    raise
                submitted.append(order)
                self._check_deadline()
                if not self.dry_run and order.get("status") in _FAILED_ORDER_STATES:
                    raise self.OrderSettlementFailed(f"Order {order['order_id']} {order['status']}")
        except TimeoutError:
            if not self.dry_run:
                self.last_stale_orders = [_pending_order(order) for order in submitted]
            raise
        except Exception:
            if not self.dry_run:
                self.last_stale_orders = [_pending_order(order) for order in submitted
                                          if order.get("status") not in _FAILED_ORDER_STATES]
            raise
        self._poll_settlement(submitted, self.order_settlement_timeout_sec, self.order_poll_interval_sec)
        return submitted

    def _poll_settlement(self, submitted_orders: list[dict], timeout_sec: int, interval_sec: int):
        if not submitted_orders or self.dry_run:
            return
        started = time.monotonic()
        total_deadline = self._deadline
        self._deadline = min(total_deadline if total_deadline is not None else math.inf, started + timeout_sec)
        pending = {}
        failed = {}
        try:
            for order in submitted_orders:
                order_id = str(order.get("order_id") or "").strip()
                if not order_id:
                    raise _MQWriteNonRetryableError("Order has no acknowledgement ID")
                state = _order_state(order)
                if state in _FAILED_ORDER_STATES:
                    failed[order_id] = state
                elif state not in _SUCCESS_ORDER_STATES:
                    pending[order_id] = order
            while pending and not failed:
                self._check_deadline()
                orders = self.get_orders()
                self._check_deadline()
                reports = self.get_execution_reports()
                self._check_deadline()
                states = _build_order_state_map(orders or [], reports or [])
                for order_id in tuple(pending):
                    state = states.get(order_id)
                    if state in _FINAL_ORDER_STATES:
                        pending.pop(order_id)["status"] = state
                        if state in _FAILED_ORDER_STATES:
                            failed[order_id] = state
                if pending and not failed:
                    time.sleep(min(interval_sec, self._check_deadline()))
            self._check_deadline()
            if failed:
                raise self.OrderSettlementFailed(f"Broker order failure: {failed}")
        except Exception:
            elapsed = round(time.monotonic() - started, 3)
            self.last_stale_orders = [
                dict(_pending_order(order), elapsed_sec=elapsed) for order in submitted_orders
                if _order_state(order) not in _FAILED_ORDER_STATES
            ]
            raise
        finally:
            self._deadline = total_deadline

    def unresolved_orders(self, orders, *, positions=None):
        if not orders:
            return orders
        pending = list(orders)
        self.last_stale_orders = pending
        if self.dry_run or self._live_unavailable or not (self._token and self._account_id):
            return orders
        routes = [route for order in pending if isinstance(route := order.get("route_key"), str) and route]
        if not routes:
            return orders
        if len(routes) == len(pending) and len(set(routes)) == 1:
            target_route = routes[0]
            endpoints = self._route_endpoints(target_route)
            if len(endpoints) != 1:
                return orders
            [endpoint] = endpoints
            if not self._connected or endpoint != self._active_endpoint:
                try:
                    self._connect_with_endpoint(endpoint)
                    self._connected = True
                    if positions is not None:
                        # Refresh the supplied weights on the newly bound route.
                        positions = self._get_broker_positions(route_key=target_route)
                except Exception as error:
                    self._connected = False
                    logger.warning("[MQ] Order route verification failed: %s", self._safe_error(error))
                    return orders
        elif not self.connect():
            return orders

        route_key = self._route_key()
        current = self._read_connected_rows("get_orders")
        reports = self._read_connected_rows("get_execution_reports")
        if self._route_key() != route_key or (current is None and reports is None):
            return orders
        states = _build_order_state_map(current or [], reports or [])
        unresolved = []
        for order in pending:
            order_route = order.get("route_key")
            if not isinstance(order_route, str) or order_route != route_key:
                unresolved.append(order)
                continue
            state = states.get(str(order.get("order_id", "")), _order_state(order))
            target = _number(order.get("target_percent"))
            if state in _FAILED_ORDER_STATES:
                continue
            if (state not in _SUCCESS_ORDER_STATES or
                    (target is not None and (positions is None
                     or not _target_confirmed(positions.get(order.get("code"), 0.0), target)))):
                unresolved.append(order)
        self.last_stale_orders = unresolved
        return unresolved


def _target_confirmed(held, target):
    if target == 0:
        return held == 0
    return held > 0 and abs(held - target) <= _REBALANCE_TOLERANCE + _EPSILON


def _pending_order(order):
    return {key: order[key] for key in ("order_id", "code", "target_percent", "status", "submit_ts", "reason", "route_key") if key in order}


def _positive_int(value, default):
    try:
        result = int(str(value))
    except ValueError:
        return default
    return result if result > 0 else default


def _parse_endpoint_candidates(raw, primary):
    candidates = str(raw or "").replace("\n", ",").split(",")
    values = dict.fromkeys(str(item).strip() for item in (primary, *candidates) if item and str(item).strip())
    return list(values) or ["api.myquant.cn:9000"]


def _ordered_endpoints(candidates, current):
    return list(dict.fromkeys([current, *candidates]))


def _is_gmtrade_runtime_api(api):
    return str(getattr(api, "__name__", "")).startswith("gmtrade.api")


def _bind_account_context_with_api(api, account_id: str) -> bool:
    if str(getattr(api, "__name__", "")).startswith("gm.api") and not callable(getattr(api, "login", None)):
        # The research SDK can block in its setter and is never a write route.
        return True
    return _bind_account(api, account_id)


def _sdk_call_with_api(api, name, *args, **kwargs):
    fn = _sdk_function(api, name)
    if name not in _WRITE_COMMANDS:
        args, kwargs = _query_arguments(fn, args, kwargs)
    return fn(*args, **kwargs)


def _is_timeout_error(error):
    message = str(error).lower()
    return isinstance(error, TimeoutError) or "timeout" in message or "timed out" in message


def _as_records(data: Any) -> list[dict]:
    to_dict = getattr(data, "to_dict", None)
    if callable(to_dict):
        data = to_dict("records")
        if not isinstance(data, list):
            raise ValueError("Invalid broker table")
    items = data if isinstance(data, (list, tuple)) else (data,)
    rows = [_to_record(item) for item in items]
    if any(not row for row in rows):
        raise ValueError("Incomplete broker records")
    return rows


def _to_record(item: Any) -> dict | None:
    if type(item) is dict:
        return item
    if type(item) is SimpleNamespace:
        return vars(item)
    list_fields = getattr(item, "ListFields", None)
    if callable(list_fields):
        return {field.name: _plain_value(value) for field, value in list_fields()}
    attrs = getattr(item, "__dict__", None)
    if attrs and _ALL_FIELDS.intersection(attrs):
        return {key: _plain_value(value) for key, value in attrs.items() if not key.startswith("_")}
    row = {}
    for key in _ALL_FIELDS:
        value = getattr(item, key, None)
        if value is not None and not callable(value):
            row[key] = _plain_value(value)
    return row or None


def _number(value) -> float | None:
    return finite_number(value, text=True)


def _nonnegative(value) -> bool:
    number = _number(value)
    return number is not None and number >= 0


def _first_number(row, keys):
    for key in keys:
        value = row.get(key)
        if value is not None:
            return _number(value)
    return None


def _first_text(row, keys):
    for key in keys:
        value = row.get(key)
        if isinstance(value, str) and (text := value.strip()):
            return text
        if isinstance(value, int) and not isinstance(value, bool):
            return str(int(value))
    return ""


def _position_code(row):
    if not isinstance(row, dict):
        return None
    code = None
    for key in _CODE_FIELDS:
        value = row.get(key)
        if value in (None, ""):
            continue
        current = normalize_security_code(value)
        if current is None or code is not None and code != current:
            return None
        code = current
    return code


def _open_quantity(row):
    if any((raw := row.get(key)) is not None and _number(raw) != 0
           for key in ("remaining_volume", "leaves_qty")):
        return True
    raw_volume = row.get("volume")
    raw_filled = row.get("filled_volume")
    if raw_filled is None:
        raw_filled = row.get("filled_quantity")
    if raw_volume is None and raw_filled is None:
        return False
    volume, filled = _number(raw_volume), _number(raw_filled)
    if raw_volume is not None and (volume is None or volume < 0):
        return True
    if raw_filled is not None and (filled is None or filled < 0):
        return True
    return volume is not None and filled is not None and filled < volume


def _order_state(row):
    raw = _first_text(row, _STATUS_FIELDS).lower()
    state = _ORDER_STATES.get(raw, raw)
    return "partially_filled" if state in _SUCCESS_ORDER_STATES and _open_quantity(row) else state


def _build_order_state_map(orders: list[dict], execs: list[dict]) -> dict[str, str]:
    states = {}
    order_rows = {}
    aliases = {}
    for row in orders:
        order_id = _first_text(row, _ORDER_ID_FIELDS)
        if not order_id:
            continue
        client_id = row.get("cl_ord_id")
        if isinstance(client_id, str) and client_id.strip() and (client_id := client_id.strip()) != order_id:
            aliases[client_id] = order_id if aliases.get(client_id, order_id) == order_id else None
        state = _order_state(row)
        if states.get(order_id) not in _FINAL_ORDER_STATES or state in _FAILED_ORDER_STATES:
            states[order_id] = state
            order_rows[order_id] = row
    for row in execs:
        order_id = _first_text(row, _ORDER_ID_FIELDS)
        order_id = aliases.get(order_id, order_id)
        if not order_id:
            continue
        event = _first_text(row, ("exec_type", "fill_status")).lower()
        if event in {"canceled", "cancelled", "rejected"}:
            states[order_id] = event
        elif states.get(order_id) in _FINAL_ORDER_STATES:
            continue
        elif event == "filled" and not (_open_quantity(order_rows.get(order_id, {})) or _open_quantity(row)):
            states[order_id] = "filled"
        elif event == "15" and order_id in order_rows:
            order = order_rows[order_id]
            volume = _number(order.get("volume"))
            filled = _first_number(order, ("filled_volume", "filled_quantity"))
            if volume is not None and filled is not None and filled >= volume > 0 and not _open_quantity(order):
                states[order_id] = "filled"
    for alias, order_id in aliases.items():
        if order_id is not None and order_id in states:
            states.setdefault(alias, states[order_id])
    return states


_FILL_DAY_FIELDS = ("trading_day", "trade_date", "date")
_OCCURRENCE_FIELDS = ("execution_time", "trade_time")
_FILL_CLOCK_FIELDS = (*_OCCURRENCE_FIELDS, "timestamp", "created_at", "updated_at")
_LEDGER_CLOCK_FIELDS = (*_FILL_DAY_FIELDS, *_FILL_CLOCK_FIELDS, "pull_time")
_BROKER_ORDER_FIELDS = ("order_id", "cl_ord_id", "entrust_no")
_EXECUTION_ID_FIELDS = ("exec_id", "execution_id")
_BUY_SIDES = {"buy", "1", "orderside_buy"}
_SELL_SIDES = {"sell", "2", "orderside_sell"}
_TRADE_EVENTS = {"15", "trade", "filled"}


def _order_references(row, fields):
    return {key: _first_text(row, (key,)) for key in fields if row.get(key) not in (None, "")}


@dataclass(frozen=True)
class _Fill:
    quantity: float
    price: float
    commission: float | None
    status: str
    executed_at: MarketTimestamp


@dataclass(frozen=True)
class _FillEvidence:
    account: str
    references: dict[str, str]
    executions: frozenset[str]
    code: str | None
    fill: _Fill | None
    prior_session: bool
    fill_event: bool
    fragment: bool


@dataclass(frozen=True)
class _OrderKey:
    day: date
    account: str
    order_id: str = ""
    execution_id: str = ""


@dataclass(frozen=True)
class _BuyOrder:
    key: _OrderKey
    aliases: frozenset[str]
    broker_ids: dict[str, str]
    executions: frozenset[str]
    codes: frozenset[str]
    feedback: dict | None
    first_fill: MarketTimestamp | None
    fills: dict[str, _Fill]


def _execution_clock(row, day, cutoff: PITCutoff):
    # Use the declared session label to distinguish older SDK rows from current conflicts.
    labels = {}
    clocks = {key: cutoff.check(row[key]) for key in _FILL_CLOCK_FIELDS if row.get(key) is not None}
    for key in _FILL_DAY_FIELDS:
        if row.get(key) is None:
            continue
        label = cutoff.check(row[key], date_label=True)
        if label is None:
            stamp = clocks[key] = cutoff.check(row[key])
            label = stamp.date() if stamp is not None else None
        labels[key] = label
    occurrence = {clocks[key] for key in _OCCURRENCE_FIELDS if key in clocks}
    if labels:
        prior = all(label is not None and label < day for label in labels.values()) and all(
            stamp is not None and stamp.date() < day for stamp in occurrence
        )
    else:
        clock_days = [stamp.date() if stamp is not None else cutoff.check(row[key], date_label=True)
                      for key, stamp in clocks.items()]
        prior = bool(clock_days) and all(label is not None and label < day for label in clock_days)
    executed_at = next((clocks[key] for key in _FILL_CLOCK_FIELDS[:-1] if key in clocks), None)
    if (len(occurrence) > 1 or any(label != day for label in labels.values())
            or any(not cutoff.check(stamp, day=day) for stamp in clocks.values())):
        return None, prior
    return executed_at, prior


def _buy_fill_rows(trades, day, account_id, cutoff):
    for row in trades:
        if not isinstance(row, dict):
            continue
        account = _first_text(row, ("account_id",))
        if not account or account_id and account != account_id:
            continue
        references = _order_references(row, _BROKER_ORDER_FIELDS)
        exec_refs = _order_references(row, _EXECUTION_ID_FIELDS)
        executions = frozenset(exec_refs.values()) - {""}
        if not (any(references.values()) or executions):
            continue
        side = _first_text(row, ("side",)).lower()
        state = _order_state(row)
        event = _first_text(row, ("exec_type", "fill_status")).lower()
        fragment = event in _TRADE_EVENTS
        eligible = state in _SUCCESS_ORDER_STATES | {"partially_filled"}
        fill_event = (fragment or eligible) and side not in _SELL_SIDES
        if not fill_event and not executions:
            continue
        status = "filled" if state in _SUCCESS_ORDER_STATES or event == "filled" else "partially_filled"
        size_keys = ("volume", "last_qty", "filled_quantity", "filled_volume", "quantity") if fragment else (
            "filled_quantity", "filled_volume", "filled_qty", "quantity",
        )
        if not fragment and state in _SUCCESS_ORDER_STATES:
            size_keys += ("volume",)
        quantity = _first_number(row, size_keys)
        price = _first_number(row, ("price", "trade_price", "avg_price", "filled_vwap", "last_price") if fragment
                              else ("avg_price", "filled_vwap", "price", "last_price"))
        commission = _number(row.get("commission"))
        executed_at, prior = _execution_clock(row, day, cutoff)
        fill = None
        if (fill_event and side in _BUY_SIDES and executed_at is not None and len(executions) <= 1
                and "" not in exec_refs.values() and "" not in references.values()
                and state not in _FAILED_ORDER_STATES
                and (row.get("commission") is None or commission is not None)
                and quantity and quantity > 0 and price and price > 0 and math.isfinite(price * quantity)):
            fill = _Fill(quantity, price, commission, status, executed_at)
        yield _FillEvidence(account, references, executions, _position_code(row), fill, prior,
                            fill_event, fragment)


def _aggregate_order(rows):
    executions = {}
    has_fragments = any(row.fragment for row in rows)
    for row in rows:
        if row.fill is None:
            return None, None, {}
        if has_fragments and not row.fragment:
            continue
        execution_id = next(iter(row.executions), "") if has_fragments else ""
        if executions.setdefault(execution_id, row.fill) != row.fill:
            return None, None, {}
    if "" in executions and len(executions) > 1:
        return None, None, {}
    feedback, first_fill = _summarize_fills(executions)
    return feedback, first_fill, executions if feedback is not None and "" not in executions else {}


def _summarize_fills(executions):
    if not executions:
        return None, None
    fills = [executions[key] for key in sorted(executions)]
    try:
        quantity = math.fsum(fill.quantity for fill in fills)
        value = math.fsum(fill.quantity * fill.price for fill in fills)
        commission = math.fsum(fill.commission for fill in fills) if all(fill.commission is not None for fill in fills) else None
    except OverflowError:
        return None, None
    avg_price = value / quantity
    if not math.isfinite(avg_price) or avg_price <= 0:
        return None, None
    return {
        "avg_price": avg_price, "filled_quantity": quantity, "commission": commission,
        "status": "filled" if all(fill.status == "filled" for fill in fills) else "partially_filled",
    }, min(fill.executed_at for fill in fills)


def _buy_orders(trades, day, account_id, cutoff):
    if not is_cn_trading_day(day):
        return
    # The graph is scoped to one session. An alias or execution ID connects all
    # evidence that must agree before the resulting order can be owned.
    parents = {}

    def root(key):
        while key in parents:
            key = parents[key]
        return key

    def identity_keys(row):
        return [(row.account, "order", alias) for alias in row.references.values() if alias], [
            (row.account, "execution", execution_id) for execution_id in row.executions
        ]

    active, excluded = [], []
    for row in _buy_fill_rows(trades, day, account_id, cutoff):
        aliases, executions = identity_keys(row)
        if row.prior_session or not row.fill_event:
            excluded.append((row.prior_session, aliases, executions))
            continue
        keys = aliases + executions
        active.append((row, keys[0]))
        for key in keys[1:]:
            left, right = sorted((root(keys[0]), root(key)))
            if left != right:
                parents[right] = left

    groups = defaultdict(list)
    for row, key in active:
        groups[root(key)].append(row)

    ambiguous = set()
    for prior, aliases, executions in excluded:
        possible = {root(key) for key in executions}
        if prior and aliases:
            possible.intersection_update(root(key) for key in aliases)
        ambiguous.update(possible)

    for root_key, rows in groups.items():
        by_field = defaultdict(set)
        for row in rows:
            for field, value in row.references.items():
                by_field[field].add(value)
        aliases = frozenset().union(*by_field.values()) - {""}
        executions = frozenset().union(*(row.executions for row in rows))
        codes = frozenset(row.code for row in rows)
        broker_ids = {field: next(iter(values)) for field, values in by_field.items() if len(values) == 1}
        if root_key not in ambiguous and None not in codes and len(codes) == 1 and len(broker_ids) == len(by_field):
            feedback, first_fill, fills = _aggregate_order(rows)
        else:
            feedback, first_fill, fills = None, None, {}
        key = _OrderKey(day, root_key[0], order_id=min(aliases)) if aliases else _OrderKey(
            day, root_key[0], execution_id=min(executions),
        )
        yield _BuyOrder(key, aliases, broker_ids, executions, codes - {None}, feedback, first_fill, fills)


def confirmed_buy_fills(trades: list[dict], day: date, account_id="", *, order_id="", as_of=None):
    orders_by_code = defaultdict(list)
    cutoff = PITCutoff(as_of if as_of is not None else market_now())
    for order in _buy_orders(trades, day, account_id, cutoff):
        if not order_id or order_id in order.aliases:
            for code in order.codes:
                orders_by_code[code].append(order)
    return {
        code: orders[0].feedback for code, orders in orders_by_code.items()
        if len(orders) == 1 and orders[0].feedback is not None
    }


def _selection_clock(row, cutoff: PITCutoff):
    labels, clocks = [], []
    for key in _FILL_DAY_FIELDS:
        if key in row:
            if label := cutoff.check(row[key], date_label=True):
                labels.append(label)
            else:
                clocks.append(cutoff.check(row[key]))
    clocks.extend(cutoff.check(row[key]) for key in _FILL_CLOCK_FIELDS if key in row)
    days = labels + [stamp.date() if stamp is not None else None for stamp in clocks]
    prior = bool(days) and all(day is not None and day < cutoff.day for day in days)
    return bool(days) and all(day == cutoff.day for day in days), max((stamp for stamp in clocks if stamp), default=None), prior


def _recorded_feedback(value):
    return isinstance(value, dict) and (
        "broker_order" in value or (
            value.get("status") in ("filled", "partially_filled")
            and (finite_number(value.get("avg_price")) or 0) > 0
            and (finite_number(value.get("filled_quantity")) or 0) > 0
        )
    )


def _order_owner(order, code, references, fills):
    return {
        "date": order.key.day.isoformat(), "account_id": order.key.account, "code": code,
        "references": references, "executions": sorted(fills or order.executions),
        "fills": {key: {"quantity": fill.quantity, "price": fill.price, "commission": fill.commission,
                        "status": fill.status, "execution_time": fill.executed_at.local_text()}
                  for key, fill in sorted(fills.items())},
    }


def _prior_order_fills(existing, owner, execution_ids, order, code, pull):
    if not execution_ids or owner.get("code", code) != code:
        return None
    if "fills" not in owner:
        if not execution_ids <= order.fills.keys():
            return None
        fills = {key: order.fills[key] for key in execution_ids}
    else:
        stored = owner["fills"]
        if not isinstance(stored, dict) or stored.keys() != execution_ids or owner.get("code") != code:
            return None
        fills = {}
        for key, item in stored.items():
            if not isinstance(item, dict):
                return None
            quantity, price, commission = (_number(item.get(field)) for field in ("quantity", "price", "commission"))
            stamp = pull.check(item.get("execution_time"), day=pull.day)
            status = item.get("status")
            if (stamp is None or status not in ("filled", "partially_filled") or quantity is None or quantity <= 0
                    or price is None or price <= 0 or not math.isfinite(price * quantity)
                    or item.get("commission") is not None and commission is None):
                return None
            fills[key] = _Fill(quantity, price, commission, status, stamp)
    summary, _ = _summarize_fills(fills)
    return fills if summary is not None and all(existing.get(field) == value for field, value in summary.items()) else None


def _amend_order_feedback(existing, owner, order, code, refs, broker_ids, executions, selected_at, pull):
    if not order.fills or order.codes != {code} or not order.fills.keys() - executions:
        return None
    if (not refs <= order.aliases.union(broker_ids.values())
            or any(field in broker_ids and broker_ids[field] != value for field, value in order.broker_ids.items())):
        return None
    prior = _prior_order_fills(existing, owner, executions, order, code, pull)
    if prior is None or any(prior[key] != order.fills[key] for key in prior.keys() & order.fills.keys()):
        return None
    fills = prior | order.fills
    feedback, first_fill = _summarize_fills(fills)
    if feedback is None or selected_at is not None and selected_at > first_fill:
        return None
    return feedback | {"broker_order": _order_owner(order, code, broker_ids | order.broker_ids, fills)}


def match_buy_fills(trades, account_id, pull: PITCutoff, records):
    """Index pending and persisted claims by the same order key under the ledger lock."""
    orders = {order.key: order for order in _buy_orders(trades, pull.day, account_id, pull)}
    by_code, by_ref, by_exec = defaultdict(set), defaultdict(set), defaultdict(set)
    for key, order in orders.items():
        for code in order.codes:
            by_code[code].add(key)
        for alias in order.aliases:
            by_ref[alias].add(key)
        for execution_id in order.executions:
            by_exec[execution_id].add(key)

    def keys_for(index, values):
        return set().union(*(index[value] for value in values if value))

    claims, pending = Counter(), {}
    for index, row in enumerate(records):
        visible, selected_at, prior = _selection_clock(row, pull)
        code = _position_code(row)
        refs = frozenset(_order_references(row, ("mq_order_id", *_BROKER_ORDER_FIELDS)).values())
        actions = {_first_text(row, (field,)).upper() for field in ("simulated_decision", "action") if field in row}
        eligible = row.get("mq_selected") is True and actions == {"BUY"}
        existing = row.get("mq_execution")
        if _recorded_feedback(existing):
            owner = existing.get("broker_order")
            if isinstance(owner, dict):
                day = pull.check(owner.get("date"), date_label=True)
                if day is not None and day != pull.day or _first_text(owner, ("account_id",)) not in ("", account_id):
                    continue
                stored_refs = owner.get("references")
                broker_ids = _order_references(stored_refs, _BROKER_ORDER_FIELDS) if isinstance(stored_refs, dict) else {}
                stored_ids = owner.get("executions")
                executions = frozenset(value for value in stored_ids if isinstance(value, str) and value) if isinstance(stored_ids, list) else frozenset()
            else:
                if prior:
                    continue
                broker_ids = _order_references(existing, _BROKER_ORDER_FIELDS)
                executions = (_first_text(existing, ("execution_id",)),)
            proven = keys_for(by_ref, broker_ids.values()) | keys_for(by_exec, executions)
            owned = proven | keys_for(by_ref, refs)
            if not owned:
                owned = {key for key in by_code[code] if not any(
                    orders[key].broker_ids.get(field, value) != value for field, value in broker_ids.items() if value
                )}
            claims.update(owned)
            if (visible and eligible and isinstance(owner, dict) and day == pull.day
                    and owner.get("account_id") == account_id and len(owned) == 1 and owned == proven
                    and isinstance(stored_ids, list) and len(executions) == len(stored_ids) and "" not in broker_ids.values()):
                key = next(iter(owned))
                feedback = _amend_order_feedback(existing, owner, orders[key], code, refs, broker_ids,
                                                 executions, selected_at, pull)
                if feedback is not None:
                    pending[index] = key, feedback
            continue

        if not eligible or prior:
            continue
        candidates = keys_for(by_ref, refs) if refs else by_code[code]
        claims.update(candidates)
        if not visible or len(candidates) != 1:
            continue
        key = next(iter(candidates))
        order = orders[key]
        if (order.feedback is not None and code in order.codes and refs <= order.aliases
                and (selected_at is None or PITCutoff(order.first_fill).check(selected_at))):
            pending[index] = key, order.feedback | {"broker_order": _order_owner(order, code, order.broker_ids, order.fills)}

    return {index: feedback for index, (key, feedback) in pending.items() if claims[key] == 1}
