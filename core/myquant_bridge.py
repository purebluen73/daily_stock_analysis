"""
[MQ] MyQuant API Bridge — auth, code conversion, rebalance, polling settlement,
for MyQuant execution and account synchronization.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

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

        try:
            _sdk_call("set_token", self._token)
            # Some environments need endpoint/account explicit setup.
            _sdk_try_call("set_endpoint", self._endpoint)
            _sdk_try_call("set_account", self._account_id)
            self._connected = True
            logger.info("[MQ] connected successfully")
            return True
        except Exception as e:
            logger.error(f"[MQ] connect failed: {e}")
            self._connected = False
            return False

    def reconnect(self) -> bool:
        self._connected = False
        return self.connect()

    # ---------- Retry helper ----------

    def _retry(self, op_name: str, fn, *args, **kwargs):
        last_err = None
        for attempt in range(self._max_retries):
            try:
                return fn(*args, **kwargs)
            except Exception as e:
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
            data = self._retry("get_cash", _sdk_call, "get_cash", self._account_id)
            return _extract_float(data, ["cash", "available_cash", "total_cash", "balance"])
        except Exception as e:
            logger.error(f"[MQ] get_cash failed: {e}")
            return None

    def get_positions(self) -> List[dict]:
        if not self.connect():
            return []
        if self.dry_run:
            return []
        try:
            data = self._retry("get_positions", _sdk_call, "get_positions", self._account_id)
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
            data = self._retry("get_orders", _sdk_call, "get_orders", self._account_id)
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
                "get_execution_reports", _sdk_call, "get_execution_reports", self._account_id
            )
            return _as_records(data)
        except Exception as e:
            logger.error(f"[MQ] get_execution_reports failed: {e}")
            return []

    def _get_broker_positions(self) -> Dict[str, float]:
        """Broker position snapshot as {6-digit-code: weight}."""
        positions = self.get_positions()
        if positions is None:
            raise self.BrokerStateUnavailable("positions unavailable")

        if not positions:
            return {}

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
                nav = self.get_nav()
                if market_value is not None and nav and nav > 0:
                    weight = market_value / nav
                else:
                    weight = 0.0

            weights[code] = max(0.0, float(weight))

        return weights

    def pull_positions(self) -> Optional[Dict[str, float]]:
        """Pull broker positions as normalized target weights."""
        try:
            return self._get_broker_positions()
        except Exception as e:
            logger.error(f"[MQ] pull_positions failed: {e}")
            return None

    def pull_trades(self) -> Optional[List[dict]]:
        """Pull execution reports/trades."""
        return self.get_execution_reports()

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
        result = self._retry(
            "order_target_percent",
            _sdk_call,
            "order_target_percent",
            mq_code,
            float(percent),
            order_type="OrderType_Market",
            account_id=self._account_id,
        )

        order_id = _extract_str(result, ["order_id", "id", "cl_ord_id", "entrust_no"])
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


def _as_records(data: Any) -> List[dict]:
    if data is None:
        return []
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    # pandas.DataFrame-compatible path without importing pandas.
    if hasattr(data, "to_dict"):
        try:
            rows = data.to_dict("records")
            if isinstance(rows, list):
                return [x for x in rows if isinstance(x, dict)]
        except Exception:
            pass
    return []


def _extract_float(data: Any, keys: List[str]) -> Optional[float]:
    if not isinstance(data, dict):
        return None
    for k in keys:
        if k in data and data[k] is not None:
            try:
                return float(data[k])
            except Exception:
                continue
    return None


def _extract_str(data: Any, keys: List[str]) -> str:
    if not isinstance(data, dict):
        return ""
    for k in keys:
        v = data.get(k)
        if v is not None and str(v).strip():
            return str(v).strip()
    return ""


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
    fn = getattr(gmtrade_api, fn_name, None)
    if not callable(fn):
        raise AttributeError(f"gmtrade api missing method: {fn_name}")

    # First try provided kwargs, then progressively relaxed fallbacks.
    try:
        return fn(*args, **kwargs)
    except TypeError:
        # Drop kwargs if signature is strict positional in some SDK builds.
        return fn(*args)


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
