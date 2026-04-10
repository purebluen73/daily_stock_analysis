"""
[MQ] MyQuant API Bridge — auth, code conversion, rebalance, polling settlement,
for MyQuant execution and account synchronization.
"""
from __future__ import annotations

import json
import logging
import multiprocessing as mp
import os
import re
import subprocess as _sp
import time
from datetime import datetime
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

# --- Subprocess delegation constants ---
_MQ_GMTRADE_PYTHON_DEFAULT = "/opt/daily_stock_analysis/venv_mq310/bin/python3"
_MQ_WORKER_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_mq_subprocess_worker.py")
_SUBPROCESS_PROTOCOL_VERSION = 1
_RESULT_PREFIX = "__MQ_RESULT__"
_WRITE_COMMANDS = frozenset({
    "order_target_percent", "order_percent", "order_volume", "order_value",
    "order_cancel", "order_cancel_all", "order_close_all",
})
_SENSITIVE_RE = re.compile(r"[0-9a-fA-F]{20,}|ac[0-9a-f-]{30,}")


class _MQWriteNonRetryableError(RuntimeError):
    """Raised when a write (order) command fails with uncertain broker state.
    Must NOT be retried - caller should check order status first."""
    pass


def _parse_framed_stdout(stdout: str) -> "str | None":
    """Extract the last __MQ_RESULT__<json> line from stdout, ignoring SDK noise."""
    result = None
    for line in stdout.splitlines():
        if line.startswith(_RESULT_PREFIX):
            result = line[len(_RESULT_PREFIX):]
    return result


def _sanitize_stderr(stderr: str, max_len: int = 200) -> str:
    """Truncate and strip sensitive info from stderr for logging."""
    s = stderr[:max_len] if stderr else ""
    return _SENSITIVE_RE.sub("***", s)


def _subprocess_sdk_call(
    cmd: str,
    token: str,
    account_id: str,
    endpoint: str,
    max_wait_ms: int = 15000,
    timeout_sec: int = 30,
    args: "list | None" = None,
    kwargs: "dict | None" = None,
    gmtrade_python: str = _MQ_GMTRADE_PYTHON_DEFAULT,
) -> Any:
    """Execute an MQ SDK call via subprocess using venv_mq310/gmtrade."""
    if not os.path.isabs(gmtrade_python) or not os.path.isfile(gmtrade_python):
        raise RuntimeError(f"MQ_GMTRADE_PYTHON not found: {gmtrade_python}")

    req = json.dumps({
        "v": _SUBPROCESS_PROTOCOL_VERSION,
        "cmd": cmd,
        "token": token,
        "account_id": account_id,
        "endpoint": endpoint,
        "max_wait_ms": max_wait_ms,
        "args": args or [],
        "kwargs": kwargs or {},
    })

    proc = _sp.Popen(
        [gmtrade_python, _MQ_WORKER_SCRIPT],
        stdin=_sp.PIPE,
        stdout=_sp.PIPE,
        stderr=_sp.PIPE,
        text=True,
    )
    stdout = ""
    stderr = ""
    try:
        stdout, stderr = proc.communicate(input=req, timeout=timeout_sec)
    except _sp.TimeoutExpired:
        try:
            stdout, stderr = proc.communicate(timeout=1)
        except Exception:
            pass
        proc.kill()
        proc.wait()
        err = json.dumps({
            "status": None,
            "message": f"subprocess SDK call \'{cmd}\' timeout > {timeout_sec}s",
            "function": cmd,
            "non_retryable": cmd in _WRITE_COMMANDS,
        })
        raise TimeoutError(err)

    result_json = _parse_framed_stdout(stdout)
    if result_json is None:
        safe_stderr = _sanitize_stderr(stderr)
        raise RuntimeError(
            json.dumps({"status": None, "message": f"no framed result in stdout stderr={safe_stderr}", "function": cmd})
        )

    try:
        resp = json.loads(result_json)
    except json.JSONDecodeError:
        raise RuntimeError(
            json.dumps({"status": None, "message": f"invalid JSON in framed result: {result_json[:200]}", "function": cmd})
        )

    if resp.get("ok"):
        return resp.get("data")

    err_msg = resp.get("error", "unknown error")
    status = resp.get("status")
    raise RuntimeError(
        json.dumps({"status": status, "message": err_msg, "function": cmd})
    )


# --- Lazy import: SDK may be absent in dev env ---
try:
    # Preferred package name in some environments.
    from gmtrade import api as gmtrade_api  # type: ignore[import-not-found]

    HAS_MYQUANT = True
except Exception:
    try:
        # Fallback package name used by current pip distribution.
        from gm import api as gmtrade_api  # type: ignore[import-not-found]

        HAS_MYQUANT = True
    except Exception:
        gmtrade_api = None
        HAS_MYQUANT = False
        logger.warning(
            "[MQ] MyQuant SDK not installed (gmtrade/gm) — bridge in compatibility mode"
        )


# ==================== Code Conversion ====================

def to_mq_code(code: str, allow_star_market: bool = False) -> str:
    """600519 -> SHSE.600519 / 000001 -> SZSE.000001"""
    raw = (code or "").strip().upper()
    if not raw:
        raise ValueError("Empty security code")

    if "." in raw:
        exch, sym = raw.split(".", 1)
        if exch not in {"SHSE", "SZSE"} or len(sym) != 6 or not sym.isdigit():
            raise ValueError(f"Invalid MQ code: {raw}")
        if sym.startswith("68") and not allow_star_market:
            raise ValueError(f"STAR market disabled: {raw}")
        return f"{exch}.{sym}"

    if len(raw) != 6 or not raw.isdigit():
        raise ValueError(f"Invalid local code: {raw}")

    if raw.startswith("6"):
        exch = "SHSE"
    elif raw[0] in ("0", "3"):
        exch = "SZSE"
    else:
        raise ValueError(f"Unknown exchange prefix: {raw}")

    if raw.startswith("68") and not allow_star_market:
        raise ValueError(f"STAR market disabled: {raw}")

    return f"{exch}.{raw}"


def from_mq_code(mq_code: str) -> str:
    """SHSE.600519 -> 600519"""
    raw = (mq_code or "").strip().upper()
    parts = raw.split(".", 1)
    if len(parts) != 2 or parts[0] not in {"SHSE", "SZSE"}:
        raise ValueError(f"Invalid MQ code: {raw}")
    sym = parts[1]
    if len(sym) != 6 or not sym.isdigit():
        raise ValueError(f"Invalid MQ code: {raw}")
    return sym


# ==================== Bridge ====================


class MyQuantBridge:
    """MyQuant wrapper with retry, fail-closed checks, and settlement polling."""

    class BrokerStateUnavailable(RuntimeError):
        """Fail-closed guard: broker state unavailable, skip rebalance."""

    _FINAL_ORDER_STATES = {
        "filled",
        "partially_filled",
        "canceled",
        "rejected",
        "expired",
        "done",
        "closed",
    }

    def __init__(self, config: dict):
        self.config = config

        # MQ_* keys only (fully migrated naming).
        self._token = config.get("MQ_TOKEN", "")
        self._account_id = config.get("MQ_ACCOUNT_ID", "")
        self._endpoint = config.get("MQ_ENDPOINT", "api.myquant.cn:9000")
        self._endpoint_candidates = _parse_endpoint_candidates(
            config.get("MQ_ENDPOINT_CANDIDATES", ""),
            self._endpoint,
        )
        self._active_endpoint = self._endpoint_candidates[0]
        self._api_max_wait_ms = max(
            1000, _as_int(config.get("MQ_API_MAX_WAIT_MS", "15000"), 15000)
        )
        self._position_query_timeout_sec = max(
            5, _as_int(config.get("MQ_POSITION_QUERY_TIMEOUT_SEC", "20"), 20)
        )

        self.dry_run = _as_bool(config.get("MQ_DRY_RUN", "true"))
        self.allow_star_market = _as_bool(config.get("MQ_ALLOW_STAR_MARKET", "false"))
        self.rebalance_timeout_sec = _as_int(config.get("MQ_REBALANCE_TIMEOUT_SEC", "90"), 90)
        self.order_settlement_timeout_sec = _as_int(
            config.get("MQ_ORDER_SETTLEMENT_TIMEOUT_SEC", "60"), 60
        )
        self.order_poll_interval_sec = _as_int(config.get("MQ_ORDER_POLL_INTERVAL_SEC", "3"), 3)

        # Keep total timeout > order timeout.
        if self.rebalance_timeout_sec <= self.order_settlement_timeout_sec:
            self.rebalance_timeout_sec = self.order_settlement_timeout_sec + 30

        # Subprocess delegation config
        self._gmtrade_python = config.get("MQ_GMTRADE_PYTHON", _MQ_GMTRADE_PYTHON_DEFAULT)
        self._subprocess_mode = False
        if not self.dry_run and not _is_gmtrade_runtime_api(gmtrade_api):
            self._subprocess_mode = True
            _problems = []
            if not os.path.isfile(self._gmtrade_python):
                _problems.append(f"MQ_GMTRADE_PYTHON not found: {self._gmtrade_python}")
            elif not os.access(self._gmtrade_python, os.X_OK):
                _problems.append(f"MQ_GMTRADE_PYTHON not executable: {self._gmtrade_python}")
            if not os.path.isfile(_MQ_WORKER_SCRIPT):
                _problems.append(f"worker script not found: {_MQ_WORKER_SCRIPT}")
            if _problems:
                for p in _problems:
                    logger.error(f"[MQ] STARTUP CHECK FAILED: {p}")
                logger.error(
                    "[MQ] FAIL-CLOSED: subprocess delegation required but health check failed. "
                    "Forcing dry_run=True. Fix MQ_GMTRADE_PYTHON/worker path to re-enable trading."
                )
                self.dry_run = True
            else:
                logger.info(
                    f"[MQ] subprocess delegation active: python={self._gmtrade_python} "
                    f"worker={_MQ_WORKER_SCRIPT}"
                )

        self._connected = False
        self._max_retries = 3
        self._retry_delays = [2, 4, 8]
        self.last_stale_orders: List[dict] = []

    def __repr__(self):
        return (
            f"MyQuantBridge(endpoint={self._endpoint}, account={self._account_id}, "
            f"connected={self._connected}, dry_run={self.dry_run})"
        )

    # ---------- Connection ----------

    def connect(self) -> bool:
        """Authenticate/login into MyQuant SDK session."""
        if self._connected:
            return True

        if self.dry_run:
            self._connected = True
            return True

        if not HAS_MYQUANT:
            logger.error("[MQ] MyQuant SDK not installed (gmtrade/gm) — cannot connect")
            return False

        if not self._token:
            logger.error("[MQ] empty token — cannot connect")
            return False

        last_err: Optional[Exception] = None
        for endpoint in self._endpoint_candidates:
            try:
                self._connect_with_endpoint(endpoint)
                self._connected = True
                logger.info(
                    f"[MQ] connected successfully endpoint={self._active_endpoint}"
                )
                return True
            except Exception as e:
                last_err = e
                status_code = _error_status_code(e)
                logger.warning(
                    f"[MQ] connect endpoint failed endpoint={endpoint} "
                    f"status={status_code if status_code is not None else 'NA'} err={e}"
                )

        logger.error(f"[MQ] connect failed for all endpoints: {last_err}")
        self._connected = False
        return False

    def reconnect(self) -> bool:
        self._connected = False
        return self.connect()

    def _connect_with_endpoint(self, endpoint: str) -> None:
        _sdk_call("set_token", self._token)

        _sdk_invoke_first_available(
            ["set_option"],
            max_wait_time=self._api_max_wait_ms,
        )

        if endpoint:
            endpoint_ok = _sdk_invoke_first_available(
                ["set_serv_addr_v5", "set_serv_addr", "set_endpoint"],
                endpoint,
            )
            if not endpoint_ok:
                logger.warning(
                    f"[MQ] endpoint setter missing, continue with SDK default endpoint={endpoint}"
                )

        if self._account_id:
            account_ok = _bind_account_context_with_api(gmtrade_api, self._account_id)
            if not account_ok:
                logger.warning(
                    "[MQ] account context bind unavailable; continue with per-call account argument"
                )

        # Warm-up probe with orders API to avoid false-positive connect state.
        probe = _sdk_call_first_available(
            ["get_orders", "get_unfinished_orders"],
            self._account_id,
        )
        if probe is None:
            raise RuntimeError("[MQ] warm-up probe returned None")
        self._active_endpoint = endpoint

    # ---------- Retry helper ----------

    def _sdk_or_subprocess(self, cmd: str, *args, **kwargs) -> Any:
        """Route SDK call: in-process gmtrade or subprocess venv_mq310.

        For write commands, ALL failures from subprocess path are non-retryable.
        """
        if _is_gmtrade_runtime_api(gmtrade_api):
            return _sdk_call(cmd, *args, **kwargs)

        is_write = cmd in _WRITE_COMMANDS
        try:
            return _subprocess_sdk_call(
                cmd=cmd,
                token=self._token,
                account_id=self._account_id,
                endpoint=self._active_endpoint,
                max_wait_ms=self._api_max_wait_ms,
                timeout_sec=self._position_query_timeout_sec,
                args=list(args),
                kwargs=kwargs,
                gmtrade_python=self._gmtrade_python,
            )
        except Exception as e:
            if is_write:
                logger.error(f"[MQ] write command \'{cmd}\' failed with uncertain state, non-retryable: {e}")
                raise _MQWriteNonRetryableError(str(e)) from e
            raise

    def _retry(self, op_name: str, fn, *args, **kwargs):
        last_err = None
        for attempt in range(self._max_retries):
            try:
                return fn(*args, **kwargs)
            except Exception as e:
                if isinstance(e, _MQWriteNonRetryableError):
                    logger.error(f"[MQ] {op_name} non-retryable write failure, aborting retry: {e}")
                    raise
                last_err = e
                delay = self._retry_delays[min(attempt, len(self._retry_delays) - 1)]
                logger.warning(
                    f"[MQ] {op_name} attempt {attempt + 1}/{self._max_retries} failed: {e}, "
                    f"retry in {delay}s"
                )
                if attempt < self._max_retries - 1:
                    time.sleep(delay)
        raise last_err  # type: ignore[misc]

    # ---------- Query ----------

    def get_cash(self) -> Optional[float]:
        if not self.connect():
            return None
        if self.dry_run:
            return 1_000_000.0
        try:
            data = self._retry("get_cash", self._sdk_or_subprocess, "get_cash", self._account_id)
            return _extract_float(
                data,
                ["cash", "available_cash", "available", "total_cash", "balance", "nav"],
            )
        except Exception as e:
            logger.error(f"[MQ] get_cash failed: {e}")
            return None

    def get_positions(self) -> List[dict]:
        if not self.connect():
            return []
        if self.dry_run:
            return []
        try:
            data = self._retry(
                "get_positions",
                self._sdk_or_subprocess,
                "get_positions",
                self._account_id,
            )
            return _as_records(data)
        except Exception as e:
            logger.error(f"[MQ] get_positions failed: {e}")
            return []

    def get_orders(self) -> List[dict]:
        if not self.connect():
            return []
        if self.dry_run:
            return []
        try:
            data = self._retry("get_orders", self._sdk_or_subprocess, "get_orders", self._account_id)
            return _as_records(data)
        except Exception as e:
            logger.error(f"[MQ] get_orders failed: {e}")
            return []

    def get_execution_reports(self) -> List[dict]:
        if not self.connect():
            return []
        if self.dry_run:
            return []
        try:
            data = self._retry(
                "get_execution_reports", self._sdk_or_subprocess, "get_execution_reports", self._account_id
            )
            return _as_records(data)
        except Exception as e:
            logger.error(f"[MQ] get_execution_reports failed: {e}")
            return []

    def _positions_to_weights(self, positions: List[dict]) -> Dict[str, float]:
        """Normalize raw position rows to {6-digit-code: weight}."""
        if not positions:
            return {}

        nav_cache: Optional[float] = None
        weights: Dict[str, float] = {}
        for row in positions:
            code = _extract_code(row)
            if not code:
                continue

            # Prefer explicit weight field if provided.
            weight = _extract_float(
                row,
                [
                    "weight",
                    "target_weight",
                    "percent",
                    "position_ratio",
                    "ratio",
                ],
            )
            if weight is None:
                market_value = _extract_float(row, ["market_value", "amount", "value"])
                if market_value is not None:
                    if nav_cache is None:
                        nav_cache = self.get_nav()
                    if nav_cache and nav_cache > 0:
                        weight = market_value / nav_cache
                    else:
                        weight = 0.0
                else:
                    weight = 0.0

            weights[code] = max(0.0, float(weight))

        return weights

    def _get_broker_positions(self) -> Dict[str, float]:
        """Broker position snapshot as {6-digit-code: weight}."""
        positions = self.get_positions()
        if positions is None:
            raise self.BrokerStateUnavailable("positions unavailable")
        return self._positions_to_weights(positions)

    def pull_positions(self) -> Optional[Dict[str, float]]:
        """Pull broker positions as normalized target weights.
        Return None when SDK query truly fails to avoid empty snapshot overwrite.
        """
        if not self.connect():
            return None
        if self.dry_run:
            return {}

        ordered_endpoints = _ordered_endpoints(
            self._endpoint_candidates,
            self._active_endpoint,
        )
        for endpoint in ordered_endpoints:
            try:
                if (not self._connected) or endpoint != self._active_endpoint:
                    self._connect_with_endpoint(endpoint)
                    self._connected = True

                data = self._sdk_or_subprocess("get_positions", self._account_id)
                positions = _as_records(data)
                logger.info(
                    f"[MQ] pull_positions success endpoint={self._active_endpoint} rows={len(positions)}"
                )
                return self._positions_to_weights(positions)
            except Exception as e:
                status_code = _error_status_code(e)
                retryable = _is_query_server_addr_error(e) or _is_timeout_error(e)
                logger.warning(
                    f"[MQ] pull_positions endpoint failed endpoint={endpoint} "
                    f"status={status_code if status_code is not None else 'NA'} "
                    f"retryable={retryable} err={e}"
                )
                self._connected = False
                if not retryable:
                    logger.error(f"[MQ] pull_positions failed (non-retryable): {e}")
                    return None

        logger.error(
            f"[MQ] pull_positions failed for all endpoints candidates={ordered_endpoints}"
        )
        return None

    def pull_trades(self) -> Optional[List[dict]]:
        """Pull execution reports/trades.
        Return None on real SDK pull failure so callers can avoid writing empty snapshots.
        """
        if not self.connect():
            return None
        if self.dry_run:
            return []
        try:
            data = self._retry(
                "pull_trades", self._sdk_or_subprocess, "get_execution_reports", self._account_id
            )
            return _as_records(data)
        except Exception as e:
            logger.error(f"[MQ] pull_trades failed: {e}")
            return None

    def get_nav(self) -> Optional[float]:
        """Approximate NAV from cash + position market values."""
        if self.dry_run:
            return 1_000_000.0

        cash = self.get_cash()
        if cash is None:
            return None

        total = float(cash)
        for row in self.get_positions():
            market_value = _extract_float(row, ["market_value", "amount", "value"])
            if market_value is not None:
                total += market_value
        return total

    # ---------- Order / Rebalance ----------

    def _order_target_percent(self, code: str, percent: float) -> dict:
        mq_code = to_mq_code(code, allow_star_market=self.allow_star_market)

        if self.dry_run:
            return {
                "order_id": f"dryrun-{mq_code}-{int(time.time())}",
                "code": from_mq_code(mq_code),
                "target_percent": float(percent),
                "status": "submitted",
                "submit_ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "dry_run": True,
            }

        # Keep signature tolerant for different SDK variants.
        order_type = getattr(gmtrade_api, "OrderType_Market", "OrderType_Market")
        position_side = getattr(gmtrade_api, "PositionSide_Long", None)
        if position_side is None:
            position_side = getattr(gmtrade_api, "PositionSide_Buy", None)

        try:
            if position_side is None:
                raise TypeError("position_side enum unavailable")
            result = self._retry(
                "order_target_percent",
                self._sdk_or_subprocess,
                "order_target_percent",
                mq_code,
                float(percent),
                position_side,
                order_type,
                account=self._account_id,
            )
        except TypeError as e:
            logger.warning(
                f"[MQ] order_target_percent modern signature mismatch, fallback to legacy: {e}"
            )
            result = self._retry(
                "order_target_percent",
                self._sdk_or_subprocess,
                "order_target_percent",
                mq_code,
                float(percent),
                order_type=order_type,
                account_id=self._account_id,
            )

        rows = _as_records(result)
        order_base: Any = rows[0] if rows else result
        order_id = _extract_str(order_base, ["order_id", "id", "cl_ord_id", "entrust_no"])
        if not order_id:
            order_id = f"unknown-{mq_code}-{int(time.time())}"

        return {
            "order_id": order_id,
            "code": from_mq_code(mq_code),
            "target_percent": float(percent),
            "status": "submitted",
            "submit_ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "raw": result,
        }

    def rebalance(self, target_weights: Dict[str, float]) -> List[dict]:
        """
        Rebalance by order_target_percent:
        1) get broker positions
        2) diff into sells + buys
        3) sell-first then buy
        4) polling settlement in timeout window
        """
        if not self.connect():
            raise self.BrokerStateUnavailable("connect failed")

        current = self._get_broker_positions()
        if current is None:
            raise self.BrokerStateUnavailable("broker positions unavailable")

        to_sell: List[tuple[str, float]] = []
        to_buy: List[tuple[str, float]] = []

        all_codes = set(current.keys()) | set(target_weights.keys())
        for code in all_codes:
            cur_w = float(current.get(code, 0.0) or 0.0)
            tgt_w = float(target_weights.get(code, 0.0) or 0.0)
            if tgt_w < cur_w - 0.005:
                to_sell.append((code, max(0.0, tgt_w)))
            elif tgt_w > cur_w + 0.005:
                to_buy.append((code, max(0.0, tgt_w)))

        submitted: List[dict] = []
        for code, pct in to_sell:
            submitted.append(self._order_target_percent(code, pct))
        for code, pct in to_buy:
            submitted.append(self._order_target_percent(code, pct))

        self._poll_settlement(
            submitted,
            timeout_sec=self.order_settlement_timeout_sec,
            interval_sec=self.order_poll_interval_sec,
        )
        return submitted

    def _poll_settlement(self, submitted_orders: List[dict], timeout_sec: int, interval_sec: int):
        """
        Poll orders + executions until all submitted orders reach terminal state.
        On timeout, record stale orders and raise TimeoutError.
        """
        if not submitted_orders:
            self.last_stale_orders = []
            return

        if self.dry_run:
            self.last_stale_orders = []
            return

        pending = {
            str(o.get("order_id")): {
                "order_id": str(o.get("order_id")),
                "code": str(o.get("code", "")),
                "submit_ts": str(o.get("submit_ts", "")),
            }
            for o in submitted_orders
            if o.get("order_id")
        }
        if not pending:
            self.last_stale_orders = []
            return

        start = time.time()
        deadline = start + max(1, int(timeout_sec))

        while time.time() < deadline:
            orders = self.get_orders()
            execs = self.get_execution_reports()

            order_state_map = _build_order_state_map(orders, execs)
            finished = set()
            for order_id in pending:
                state = order_state_map.get(order_id, "").lower()
                if state in self._FINAL_ORDER_STATES:
                    finished.add(order_id)

            for order_id in finished:
                pending.pop(order_id, None)

            if not pending:
                self.last_stale_orders = []
                return

            time.sleep(max(1, int(interval_sec)))

        elapsed = round(time.time() - start, 1)
        stale_orders = []
        for p in pending.values():
            stale_orders.append(
                {
                    "order_id": p["order_id"],
                    "code": p["code"],
                    "submit_ts": p["submit_ts"],
                    "elapsed_sec": elapsed,
                }
            )

        self.last_stale_orders = stale_orders
        raise TimeoutError(f"poll settlement timeout after {elapsed}s: {stale_orders}")


# ==================== Helpers ====================


def _as_bool(v: Any) -> bool:
    return str(v).strip().lower() in {"1", "true", "yes", "on"}


def _as_int(v: Any, default: int) -> int:
    try:
        return int(v)
    except Exception:
        return default


def _parse_endpoint_candidates(raw: Any, primary: str) -> List[str]:
    tokens: List[str] = []
    if isinstance(raw, str):
        for part in raw.replace("\n", ",").split(","):
            item = part.strip()
            if item:
                tokens.append(item)
    endpoints: List[str] = []
    for candidate in [primary, *tokens]:
        item = str(candidate or "").strip()
        if item and item not in endpoints:
            endpoints.append(item)
    if not endpoints:
        endpoints = ["api.myquant.cn:9000"]
    return endpoints


def _ordered_endpoints(candidates: List[str], current: str) -> List[str]:
    unique = [x for x in candidates if x]
    if current and current in unique:
        return [current] + [x for x in unique if x != current]
    return unique


def _query_positions_in_subprocess(
    token: str,
    account_id: str,
    endpoint: str,
    max_wait_ms: int,
    timeout_sec: int,
):
    ctx = mp.get_context("fork")
    queue = ctx.Queue(maxsize=1)
    proc = ctx.Process(
        target=_position_query_worker,
        args=(queue, token, account_id, endpoint, max_wait_ms),
        daemon=True,
    )
    proc.start()
    proc.join(max(1, int(timeout_sec)))

    if proc.is_alive():
        proc.terminate()
        proc.join(2)
        raise TimeoutError(
            f"position query timeout > {timeout_sec}s endpoint={endpoint}"
        )

    if queue.empty():
        raise RuntimeError(
            f"position query worker no result endpoint={endpoint} exitcode={proc.exitcode}"
        )

    payload = queue.get()
    if not isinstance(payload, dict):
        raise RuntimeError(f"position query worker invalid payload: {payload}")

    if payload.get("ok"):
        return payload.get("data", [])

    err = str(payload.get("error", "position query worker failed"))
    status = payload.get("status")
    if status is not None:
        raise RuntimeError(f"{err} status={status}")
    raise RuntimeError(err)


def _position_query_worker(
    queue: "mp.Queue",
    token: str,
    account_id: str,
    endpoint: str,
    max_wait_ms: int,
):
    try:
        api = _load_gm_api_module()
        _sdk_call_with_api(api, "set_token", token)
        _sdk_invoke_first_available_with_api(
            api, ["set_option"], max_wait_time=max_wait_ms
        )
        if endpoint:
            _sdk_invoke_first_available_with_api(
                api, ["set_serv_addr_v5", "set_serv_addr", "set_endpoint"], endpoint
            )
        if account_id:
            _bind_account_context_with_api(api, account_id)
        data = _sdk_call_first_available_with_api(
            api,
            ["get_positions", "get_position"],
            account_id,
        )
        queue.put({"ok": True, "data": _as_records(data)})
    except Exception as e:
        queue.put({"ok": False, "error": str(e), "status": _error_status_code(e)})


def _load_gm_api_module():
    try:
        from gmtrade import api as api  # type: ignore[import-not-found]

        return api
    except Exception:
        from gm import api as api  # type: ignore[import-not-found]

        return api


def _as_records(data: Any) -> List[dict]:
    if data is None:
        return []
    if isinstance(data, list):
        rows: List[dict] = []
        for item in data:
            row = _to_record(item)
            if row:
                rows.append(row)
        return rows
    # pandas.DataFrame-compatible path without importing pandas.
    if hasattr(data, "to_dict"):
        try:
            rows = data.to_dict("records")
            if isinstance(rows, list):
                normalized_rows: List[dict] = []
                for item in rows:
                    row = _to_record(item)
                    if row:
                        normalized_rows.append(row)
                return normalized_rows
        except Exception:
            pass
    row = _to_record(data)
    if row:
        return [row]
    return []


def _extract_float(data: Any, keys: List[str]) -> Optional[float]:
    for k in keys:
        value = _extract_field_value(data, k)
        if value is None:
            continue
        try:
            return float(value)
        except Exception:
            if isinstance(value, str):
                try:
                    return float(value.replace(",", "").strip())
                except Exception:
                    pass
    return None


def _extract_str(data: Any, keys: List[str]) -> str:
    for k in keys:
        v = _extract_field_value(data, k)
        if v is not None and str(v).strip():
            return str(v).strip()
    return ""


def _extract_field_value(data: Any, key: str) -> Any:
    if isinstance(data, dict):
        return data.get(key)
    return getattr(data, key, None)


def _to_record(item: Any) -> Optional[dict]:
    if item is None:
        return None
    if isinstance(item, dict):
        return item

    # Protobuf message path (gmtrade Order/Cash/...).
    list_fields = getattr(item, "ListFields", None)
    if callable(list_fields):
        try:
            record: Dict[str, Any] = {}
            for field_desc, value in list_fields():
                key = getattr(field_desc, "name", "")
                if not key:
                    continue
                record[key] = _to_plain_value(value)
            if record:
                return record
        except Exception:
            pass

    # Generic object attribute path for frequently used broker fields.
    candidate_keys = [
        "order_id",
        "id",
        "cl_ord_id",
        "entrust_no",
        "symbol",
        "code",
        "order_book_id",
        "sec_id",
        "stock_code",
        "status",
        "state",
        "order_status",
        "entrust_status",
        "exec_type",
        "fill_status",
        "cash",
        "available_cash",
        "available",
        "total_cash",
        "balance",
        "nav",
        "market_value",
        "amount",
        "value",
    ]
    record = {}
    for key in candidate_keys:
        value = getattr(item, key, None)
        if value is not None:
            record[key] = _to_plain_value(value)
    if record:
        return record

    raw_dict = getattr(item, "__dict__", None)
    if isinstance(raw_dict, dict):
        normalized: Dict[str, Any] = {}
        for key, value in raw_dict.items():
            if key.startswith("_"):
                continue
            normalized[str(key)] = _to_plain_value(value)
        if normalized:
            return normalized
    return None


def _to_plain_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8", errors="ignore")
        except Exception:
            return str(value)
    if isinstance(value, (list, tuple)):
        return [_to_plain_value(x) for x in value]
    if isinstance(value, dict):
        return {str(k): _to_plain_value(v) for k, v in value.items()}
    return str(value)


def _extract_code(row: dict) -> str:
    raw = _extract_str(
        row,
        [
            "code",
            "symbol",
            "order_book_id",
            "sec_id",
            "stock_code",
        ],
    )
    if not raw:
        return ""

    try:
        if "." in raw:
            return from_mq_code(raw)
        if len(raw) == 6 and raw.isdigit():
            return raw
        # Try to normalize e.g. SH600519 / SZ000001.
        digits = "".join(ch for ch in raw if ch.isdigit())
        if len(digits) == 6:
            return digits
    except Exception:
        return ""
    return ""


def _sdk_call(fn_name: str, *args, **kwargs):
    if not HAS_MYQUANT or gmtrade_api is None:
        raise RuntimeError("gmtrade SDK unavailable")
    return _sdk_call_with_api(gmtrade_api, fn_name, *args, **kwargs)


def _sdk_call_first_available(fn_names: List[str], *args, **kwargs):
    if not HAS_MYQUANT or gmtrade_api is None:
        raise RuntimeError("gmtrade SDK unavailable")
    return _sdk_call_first_available_with_api(gmtrade_api, fn_names, *args, **kwargs)


def _sdk_call_with_api(api, fn_name: str, *args, **kwargs):
    fn = getattr(api, fn_name, None)
    if not callable(fn):
        raise AttributeError(f"gmtrade api missing method: {fn_name}")

    # First try provided kwargs, then progressively relaxed fallbacks.
    try:
        return fn(*args, **kwargs)
    except TypeError as e_kwargs:
        # Drop kwargs if signature is strict positional in some SDK builds.
        try:
            return fn(*args)
        except TypeError as e_args:
            # Some query APIs in gm SDK variants only accept zero args.
            if args:
                try:
                    return fn()
                except TypeError:
                    pass
            raise e_args from e_kwargs


def _sdk_call_first_available_with_api(api, fn_names: List[str], *args, **kwargs):
    last_err: Optional[Exception] = None
    for fn_name in fn_names:
        try:
            return _sdk_call_with_api(api, fn_name, *args, **kwargs)
        except AttributeError as e:
            last_err = e
            continue
    if last_err is not None:
        raise last_err
    raise AttributeError("gmtrade api missing method list")


def _sdk_invoke_first_available(fn_names: List[str], *args, **kwargs) -> bool:
    if not HAS_MYQUANT or gmtrade_api is None:
        return False
    return _sdk_invoke_first_available_with_api(gmtrade_api, fn_names, *args, **kwargs)


def _sdk_invoke_first_available_with_api(api, fn_names: List[str], *args, **kwargs) -> bool:
    for fn_name in fn_names:
        fn = getattr(api, fn_name, None)
        if not callable(fn):
            continue
        try:
            fn(*args, **kwargs)
            return True
        except Exception:
            continue
    return False


def _bind_account_context_with_api(api, account_id: str) -> bool:
    """Bind account context across SDK variants while keeping gm.api non-blocking."""
    account_id = str(account_id or "").strip()
    if not account_id:
        return True

    module_name = str(getattr(api, "__name__", ""))
    has_login_api = callable(getattr(api, "login", None)) or callable(
        getattr(api, "account", None)
    )

    if module_name.startswith("gm.api") and not has_login_api:
        # gm.api runtime can block on set_account_id in some environments.
        logger.warning(
            "[MQ] skip set_account_id on gm.api runtime to avoid SDK blocking;"
            " account id will be passed per-call"
        )
        return True

    if _sdk_invoke_first_available_with_api(
        api,
        ["set_account_id", "set_account"],
        account_id,
    ):
        return True

    account_fn = getattr(api, "account", None)
    if callable(account_fn):
        for call in (
            lambda: account_fn(account_id),
            lambda: account_fn(account_id=account_id),
            lambda: account_fn(account_alias=account_id),
        ):
            try:
                call()
                return True
            except Exception:
                continue

    login_fn = getattr(api, "login", None)
    if callable(login_fn):
        for call in (
            lambda: login_fn(account_id),
            lambda: login_fn(account_id=account_id),
            lambda: login_fn(account=account_id),
            lambda: login_fn(),
        ):
            try:
                call()
                return True
            except Exception:
                continue

    return False


def _is_gmtrade_runtime_api(api) -> bool:
    module_name = str(getattr(api, "__name__", ""))
    return module_name.startswith("gmtrade.api")


def _sdk_try_call(fn_name: str, *args, **kwargs):
    if not HAS_MYQUANT or gmtrade_api is None:
        return None
    fn = getattr(gmtrade_api, fn_name, None)
    if not callable(fn):
        return None
    try:
        return fn(*args, **kwargs)
    except Exception:
        return None


def _sdk_try_call_first_available(fn_names: List[str], *args, **kwargs):
    if not HAS_MYQUANT or gmtrade_api is None:
        return None
    for fn_name in fn_names:
        out = _sdk_try_call(fn_name, *args, **kwargs)
        if out is not None:
            return out
    return None


def _error_status_code(exc: Exception) -> Optional[int]:
    for attr in ("status", "code", "errno"):
        v = getattr(exc, attr, None)
        if v is None:
            continue
        try:
            return int(v)
        except Exception:
            continue
    text = str(exc)
    match = re.search(r"\bstatus\s*[:=]\s*(\d+)\b", text, flags=re.IGNORECASE)
    if match:
        try:
            return int(match.group(1))
        except Exception:
            return None
    return None


def _is_query_server_addr_error(exc: Exception) -> bool:
    status = _error_status_code(exc)
    if status == 1010:
        return True
    text = str(exc)
    return ("服务器地址列表" in text) or ("server address list" in text.lower())


def _is_timeout_error(exc: Exception) -> bool:
    if isinstance(exc, TimeoutError):
        return True
    text = str(exc).lower()
    return ("timeout" in text) or ("timed out" in text)


def _build_order_state_map(orders: List[dict], execs: List[dict]) -> Dict[str, str]:
    states: Dict[str, str] = {}

    for row in orders:
        order_id = _extract_str(row, ["order_id", "id", "cl_ord_id", "entrust_no"])
        if not order_id:
            continue
        state = _extract_str(row, ["status", "state", "order_status", "entrust_status"]).lower()
        if state:
            states[order_id] = state

    # Execution reports can complete an order with fill events even if orders API lags.
    for row in execs:
        order_id = _extract_str(row, ["order_id", "id", "cl_ord_id", "entrust_no"])
        if not order_id:
            continue
        exec_state = _extract_str(row, ["status", "state", "exec_type", "fill_status"]).lower()
        if exec_state:
            states[order_id] = exec_state

    return states
