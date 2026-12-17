from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from datetime import date, datetime
from functools import wraps
from pathlib import Path

from core.herd_signal_loader import _normalize_signal, is_herd_active
from core.ledger_pit import HERD_QUOTE_CLOCK_FIELDS, HERD_USABLE_QUOTE, PITCutoff, herd_row_quote
from core.myquant_bridge import (
    MyQuantBridge, _FAILED_ORDER_STATES, _MQWriteNonRetryableError, _target_confirmed,
    confirmed_buy_fills, normalize_security_code, to_mq_code,
)
from core.risk_control import (
    _unique_json_object, configured_flag, configured_position_count, daily_loss_blocked,
    effective_single_position_cap, finite_number, is_black_swan_active, lock_risk_snapshot, market_date,
    market_now, nav_sample_is_fresh, parse_market_date, read_risk_json, risk_limit, sample_nav,
    write_json_snapshot,
)
from core.trading_calendar import (
    MARKET_TZ, CalendarYearUnsupported, is_cn_trading_day, is_supported_year, prev_cn_trading_days,
)

logger = logging.getLogger(__name__)
BASE_DIR = Path(os.environ.get("STOCK_BASE_DIR") or Path(__file__).resolve().parents[1])
_DEFAULT_DATA = BASE_DIR / "data"
DATA_DIR = _DEFAULT_DATA
_STATE_NAME = "mq_portfolio_state.json"
STATE_PATH = DATA_DIR / _STATE_NAME
_SIM_STATE_NAME = "mq_portfolio_state.dryrun.json"
_UNKNOWN_ACK = {"order_id": "", "reason": "Rebalance acknowledgement unavailable"}


def _portfolio_update(method):
    @wraps(method)
    def locked(self, *args, **kwargs):
        if not self._live:
            return method(self, *args, **kwargs)
        with lock_risk_snapshot(self._state_path):
            self._load_state()
            return method(self, *args, **kwargs)
    return locked


class MQSignalHandler:
    def __init__(self, config: dict, bridge: MyQuantBridge, *, data_dir=None):
        self.config = config
        self.bridge = bridge
        self._data_dir = data_dir or (BASE_DIR / "data" if DATA_DIR == _DEFAULT_DATA else DATA_DIR)
        self.max_positions = configured_position_count(config)
        self.single_cap = effective_single_position_cap(config)
        self.min_confidence = _cfg_int(config, "MQ_MIN_CONFIDENCE", 60)
        self.probe_upgrade_confidence = _cfg_int(config, "MQ_PROBE_UPGRADE_CONFIDENCE", 70)
        self.stop_loss_pct = risk_limit(config, "MQ_STOP_LOSS_PCT")
        self.take_profit_pct = risk_limit(config, "MQ_TAKE_PROFIT_PCT")
        self.max_hold_days = _cfg_int(config, "MQ_MAX_HOLD_DAYS", 5)
        probe_ratio = finite_number(config.get("MQ_PROBE_RATIO", 0.5), text=True)
        self.probe_ratio = max(0.1, min(probe_ratio if probe_ratio is not None else 0.5, 1.0))
        self.rank_exempt_confidence = _cfg_int(config, "MQ_RANK_EXEMPT_CONFIDENCE", 85)
        self.dry_run = _cfg_bool(config, "MQ_DRY_RUN", True)
        self.allow_star_market = _cfg_bool(config, "MQ_ALLOW_STAR_MARKET", False)
        state_name = _STATE_NAME if self._live else _SIM_STATE_NAME
        self._state_path = (STATE_PATH if data_dir is None and STATE_PATH != _DEFAULT_DATA / _STATE_NAME
                            else self._data_dir / state_name)
        self._state_stamp = None
        self._account_id = str(config.get("MQ_ACCOUNT_ID") or "").strip()
        self._account_key = hashlib.sha256(self._account_id.encode()).hexdigest() if self._account_id else ""

        self.intended_positions: dict[str, dict] = {}
        self.broker_snapshot: dict[str, float] = {}
        self._broker_snapshot_confirmed = False
        self.untracked_broker_positions: set[str] = set()
        self.pending_exits: set[str] = set()
        self.stale_orders: list[dict] = []
        self.last_reconcile = ""
        self.exit_cooldown_set: set[str] = set()
        self.cooldown_date = market_date()
        self.herd_signal_seen: dict[str, str] = {}
        self._rank_result: dict | None = None
        self._rank_date: date | None = None
        self._dirty = False
        self._state_unavailable = False
        self._last_upload_time = 0.0
        self._last_uploaded_weights: dict[str, float] = {}

    def _read_nav_state(self):
        path = self._data_dir.parent / ".nav_state.json"
        state = read_risk_json(path)
        if self._live and not nav_sample_is_fresh(state, self._account_id, market_now()):
            if not sample_nav(self.bridge, self._data_dir, self._account_id):
                return None
            return read_risk_json(path)
        return state

    @property
    def _live(self):
        return not self.dry_run and getattr(self.bridge, "dry_run", False) is False

    def _broker_route_key(self):
        return self.bridge._route_key() if self._live and isinstance(self.bridge, MyQuantBridge) else None

    def _pull_reconciliation_positions(self):
        routes = {order.get("route_key") for order in self.stale_orders}
        if self._live and isinstance(self.bridge, MyQuantBridge) and len(routes) == 1 and None not in routes:
            return _normalized_weights(self.bridge.pull_positions(route_key=next(iter(routes))))
        return _normalized_weights(self.bridge.pull_positions())

    def _increase_blocked(self, today):
        return (getattr(self.bridge, "_live_unavailable", False) is True or self._state_unavailable
                or is_black_swan_active(self.config, dry_run=not self._live)
                or self.stop_loss_pct is None or self.take_profit_pct is None
                or daily_loss_blocked(self.config, self._data_dir, not self._live, today=today,
                                      nav_state=self._read_nav_state()))

    def _save_state(self):
        if self._state_unavailable:
            raise MyQuantBridge.BrokerStateUnavailable("Cannot overwrite unreadable portfolio state")
        try:
            write_json_snapshot(self._state_path, {
                "last_updated": _timestamp(),
                "dry_run": not self._live,
                "account_key": self._account_key if self._live else "",
                "intended_positions": self.intended_positions,
                "broker_snapshot": self.broker_snapshot,
                "broker_snapshot_confirmed": self._broker_snapshot_confirmed,
                "untracked_broker_positions": sorted(self.untracked_broker_positions),
                "pending_exits": sorted(self.pending_exits),
                "stale_orders": self.stale_orders,
                "last_reconcile": self.last_reconcile,
                "exit_cooldown_set": sorted(self.exit_cooldown_set),
                "cooldown_date": self.cooldown_date.isoformat(),
                "herd_signal_seen": self.herd_signal_seen,
                "_dirty": self._dirty,
                "last_upload_time": self._last_upload_time,
                "last_uploaded_weights": self._last_uploaded_weights,
            }, durable=self._live)
            if self._live:
                self._state_stamp = _snapshot_stamp(self._state_path)
        except BaseException:
            if self._live:
                self._state_unavailable = True
            raise

    def load_state(self):
        if self._live:
            with lock_risk_snapshot(self._state_path):
                self._load_state()
        else:
            self._load_state()

    def _load_state(self):
        try:
            stamp = _snapshot_stamp(self._state_path)
            if self._live and stamp == self._state_stamp and not self._state_unavailable:
                return
            state = json.loads(self._state_path.read_bytes(), object_pairs_hook=_unique_json_object)
        except FileNotFoundError:
            if self._live and self._state_stamp is not None:
                self._state_unavailable = True
                logger.error("[MQ] Previously loaded portfolio state is missing")
            return
        except (OSError, ValueError, RecursionError):
            self._state_unavailable = True
            logger.error("[MQ] Portfolio state unreadable")
            return

        try:
            if self._live:
                owner = state.get("account_key")
                unowned_intent = not owner and any(state.get(key) for key in
                                                  ("intended_positions", "pending_exits", "stale_orders"))
                if state.get("dry_run", False) is not False or unowned_intent or (owner and owner != self._account_key):
                    raise ValueError("Portfolio state lacks matching live ownership")
            positions = {}
            for code, position in state.get("intended_positions", {}).items():
                weight = _position_weight(position)
                canonical = normalize_security_code(code)
                if canonical is None or canonical in positions or weight is None:
                    raise ValueError("Invalid persisted holding")
                positions[canonical] = dict(position, target_weight=weight)
            broker = _normalized_weights(state.get("broker_snapshot", state.get("confirmed_positions", {})))
            uploaded = _normalized_weights(state.get("last_uploaded_weights", {}))
            if broker is None or uploaded is None:
                raise ValueError("Invalid persisted snapshot weights")
            stale = state.get("stale_orders", [])
            if not isinstance(stale, list) or any(
                not isinstance(order, dict)
                or ("route_key" in order and not isinstance(order["route_key"], str))
                or ("expected_weights" in order and (
                    not isinstance(order["expected_weights"], dict)
                    or _normalized_weights(order["expected_weights"]) != order["expected_weights"]
                ))
                for order in stale
            ):
                raise ValueError("Invalid unresolved order state")
            updated = str(state.get("last_updated") or "")[:10]
            cooldown = parse_market_date(state.get("cooldown_date", updated))
            if cooldown is not None:
                self.cooldown_date = cooldown
                self.exit_cooldown_set = set(state.get("exit_cooldown_set", state.get("exit_cooldown", [])))
            self.pending_exits = set(state.get("pending_exits", []))
            self.untracked_broker_positions = set(state.get("untracked_broker_positions", []))
            self.herd_signal_seen = dict(state.get("herd_signal_seen", {}) or {})
            self.intended_positions = positions
            self.broker_snapshot = broker
            self._broker_snapshot_confirmed = state.get(
                "broker_snapshot_confirmed", "broker_snapshot" in state or "confirmed_positions" in state,
            ) is True
            self.stale_orders = stale
            self.last_reconcile = state.get("last_reconcile", "")
            self._dirty = state.get("_dirty") is True or bool(stale) or bool(self.pending_exits)
            self._last_uploaded_weights = uploaded
            self._last_upload_time = finite_number(state.get("last_upload_time"), text=True) or 0.0
            self._state_stamp = stamp
            self._state_unavailable = False
            if self._rollover_cooldown(market_date()):
                self._save_state()
        except (AttributeError, TypeError, ValueError):
            self._state_unavailable = True
            logger.error("[MQ] Invalid portfolio state")

    def _record_broker_snapshot(self, positions):
        self.broker_snapshot = positions
        self._broker_snapshot_confirmed = True
        self.untracked_broker_positions = positions.keys() - self.intended_positions.keys() - self.pending_exits
        self.last_reconcile = _timestamp()
        if self.untracked_broker_positions:
            logger.warning("[MQ] Untracked broker positions: %s", sorted(self.untracked_broker_positions))
        if self.stale_orders and self._live:
            resolver = getattr(self.bridge, "unresolved_orders", None)
            pending_ack = [order for order in self.stale_orders if "expected_weights" not in order]
            route_key = self._broker_route_key()
            snapshots = [order for order in self.stale_orders if "expected_weights" in order]
            pending_snapshot = [order for order in snapshots
                                if order.get("route_key") != route_key
                                or not _snapshot_confirms(positions, order["expected_weights"])]
            if pending_ack and callable(resolver):
                pending_ack = resolver(pending_ack, positions=positions)
            self.stale_orders = pending_ack + pending_snapshot
            if len(snapshots) == 1 and not self.stale_orders:
                self._confirm_targets(snapshots[0]["expected_weights"], self.build_target_portfolio(), positions)

    @_portfolio_update
    def reconcile(self) -> str:
        positions = self._pull_reconciliation_positions()
        if positions is None or self._state_unavailable:
            logger.warning("[MQ] Broker reconciliation unavailable")
            return "PULL_FAILED"
        weights = self.build_target_portfolio()
        matches = weights.keys() == self.intended_positions.keys() and _snapshot_confirms(positions, weights)
        if self._live:
            self._record_broker_snapshot(positions)
            self._save_state()
        return "MATCH" if matches and not self.stale_orders else "LOCAL_STALE"

    def _rollover_cooldown(self, today):
        if self._state_unavailable or self.cooldown_date == today or not is_cn_trading_day(today):
            return False
        self.cooldown_date = today
        self.exit_cooldown_set.clear()
        return True

    @_portfolio_update
    def reset_daily(self):
        if self._rollover_cooldown(market_date()):
            self._save_state()

    def _remember_rank(self, rank_result, today):
        if isinstance(rank_result, dict):
            self._rank_result = rank_result
            self._rank_date = today

    @_portfolio_update
    def process_signal(self, code: str, action: str, confidence: int, current_price: float,
                       rank_result: dict | None = None) -> bool:
        if action == "BUY":
            return self._handle_buy(code, confidence, current_price, rank_result)
        if action == "SELL":
            return self._handle_sell(code)
        return False

    def _buy_plan(self, code, confidence, price, rank_result, today, removing=()):
        if self._state_unavailable:
            return None
        try:
            code = to_mq_code(code, self.allow_star_market)[5:]
        except ValueError:
            logger.info("[MQ] BUY rejected: unsupported security code")
            return None
        price, confidence = finite_number(price), finite_number(confidence)
        if price is None or price <= 0 or confidence is None or confidence <= 0 or confidence < self.min_confidence:
            logger.info("[MQ] %s BUY rejected: invalid price or insufficient confidence", code)
            return None
        if code in self.exit_cooldown_set or code in self.untracked_broker_positions:
            logger.info("[MQ] %s BUY rejected: cooldown or untracked broker holding", code)
            return None
        existing = self.intended_positions.get(code)
        if existing is None and len(self.intended_positions) - len(removing) >= self.max_positions:
            logger.info("[MQ] %s BUY rejected: position limit reached", code)
            return None

        candidates = rank_result.get("buy_candidates", []) if isinstance(rank_result, dict) else []
        candidates = candidates if isinstance(candidates, list) else []
        candidate = next((row for row in candidates if isinstance(row, dict) and row.get("code") == code), None)
        if candidate is None and confidence < self.rank_exempt_confidence:
            logger.info("[MQ] %s BUY rejected: outside ranking and below confidence exemption", code)
            return None
        raw_rank = finite_number(candidate.get("rank"), text=True) if candidate is not None else None
        rank = int(raw_rank) if raw_rank is not None and raw_rank >= 1 else 99
        base = 1.0 / self.max_positions
        if self.single_cap <= 0:
            logger.info("[MQ] %s BUY rejected: invalid position cap", code)
            return None
        if existing is None:
            if self._increase_blocked(today):
                logger.info("[MQ] %s BUY rejected by risk guard", code)
                return None
            return code, {
                "target_weight": min(base * self.probe_ratio, self.single_cap),
                "phase": "probe", "decision_price": price, "execution_price": None,
                "entry_date": today.isoformat(), "confidence": confidence, "rank": rank,
            }
        previous = _position_weight(existing)
        if previous is None:
            logger.warning("[MQ] %s BUY rejected: invalid prior weight", code)
            return None
        weight = min(base * (1.2 if rank <= 3 else 1.0 if rank <= 7 else 0.8), self.single_cap)
        probe = existing.get("phase") == "probe"
        if probe and confidence < self.probe_upgrade_confidence:
            return code, None
        if (probe or weight > previous) and self._increase_blocked(today):
            logger.info("[MQ] %s BUY rejected by risk guard", code)
            return None
        if probe:
            return code, dict(existing, target_weight=weight, phase="full", confidence=confidence)
        if abs(weight - previous) >= 0.02:
            return code, dict(existing, target_weight=weight)
        return code, None

    def _handle_buy(self, code, confidence, current_price, rank_result) -> bool:
        today = market_date()
        changed = self._rollover_cooldown(today)
        self._remember_rank(rank_result, today)
        plan = self._buy_plan(code, confidence, current_price, rank_result, today)
        if plan is not None and plan[1] is not None:
            self.intended_positions[plan[0]] = plan[1]
            self.pending_exits.discard(plan[0])
            self._dirty = True
            changed = True
        if changed:
            self._save_state()
        return plan is not None

    def _remove_position(self, code):
        del self.intended_positions[code]
        self.exit_cooldown_set.add(code)
        if self._live or code in self.broker_snapshot:
            self.pending_exits.add(code)
        self._dirty = True

    def _handle_sell(self, code) -> bool:
        changed = self._rollover_cooldown(market_date())
        code = normalize_security_code(code)
        held = code in self.intended_positions
        if held and not self._state_unavailable:
            self._remove_position(code)
            changed = True
        if changed:
            self._save_state()
        return held and not self._state_unavailable

    @_portfolio_update
    def check_auto_exit(self, price_fetcher) -> list:
        if self._state_unavailable:
            return []
        today = market_date()
        changed = self._rollover_cooldown(today)
        prices = price_fetcher(list(self.intended_positions)) if self.intended_positions else {}
        prices = prices if isinstance(prices, dict) else {}
        exited = []
        for code, pos in tuple(self.intended_positions.items()):
            price = finite_number(prices.get(code))
            entry = finite_number(pos.get("execution_price")) or finite_number(pos.get("decision_price"))
            reason = None
            if price is None or price <= 0:
                logger.warning("[MQ] %s price unavailable for exit evaluation", code)
                price = None
            elif entry is not None and entry > 0:
                if self.stop_loss_pct is not None and price < entry * (1 - self.stop_loss_pct):
                    reason = f"stop_loss: {price:.2f} below entry {entry:.2f}"
                elif self.take_profit_pct is not None and price > entry * (1 + self.take_profit_pct):
                    reason = f"take_profit: {price:.2f} above entry {entry:.2f}"
            entered = parse_market_date(pos.get("entry_date"))
            if reason is None and entered is not None and (today - entered).days > self.max_hold_days:
                reason = f"timeout: {self.max_hold_days}d"
            if reason:
                self._remove_position(code)
                exited.append({"code": code, "reason": reason, "price": price})
        if changed or exited:
            self._save_state()
        return exited

    @_portfolio_update
    def process_hold_assessments(self, rank_result: dict | None):
        if self._state_unavailable:
            return
        today = market_date()
        changed = self._rollover_cooldown(today)
        self._remember_rank(rank_result, today)
        if not rank_result:
            if changed:
                self._save_state()
            return

        cycle_id = rank_result.get("cycle_id")
        for assessment in rank_result.get("hold_assessments", []):
            if not isinstance(assessment, dict):
                continue
            code = normalize_security_code(assessment.get("code"))
            action = str(assessment.get("action", "")).upper()
            if code not in self.intended_positions or action not in {"HOLD", "REDUCE", "EXIT"}:
                continue
            pos = self.intended_positions[code]
            weight = _position_weight(pos)
            if weight is None:
                continue
            if action == "EXIT":
                previous = parse_market_date(pos.get("last_exit_date"))
                last_cycle = pos.get("last_exit_rank_cycle_id")
                if cycle_id not in {"open", "pm"} or not is_cn_trading_day(today):
                    continue
                if previous == today and last_cycle == cycle_id:
                    continue
                consecutive = _consecutive_cycles(previous, last_cycle, today, cycle_id)
                if consecutive and _cfg_int(pos, "exit_signal_streak", 0) >= 1:
                    self._remove_position(code)
                else:
                    pos.update(exit_signal_streak=1, last_exit_rank_cycle_id=cycle_id,
                               last_exit_date=today.isoformat(), target_weight=weight * 0.5)
                self._dirty = changed = True
                continue
            if action == "REDUCE":
                reduced = min(weight, self.single_cap, self.probe_ratio / self.max_positions)
                if reduced < weight:
                    pos["target_weight"] = reduced
                    self._dirty = changed = True
            for key in ("exit_signal_streak", "last_exit_rank_cycle_id", "last_exit_date"):
                if key in pos:
                    del pos[key]
                    changed = True
        if changed:
            self._save_state()

    def _prune_herd_signal_seen(self, today=None, max_trading_days=2):
        today = today or market_date()
        try:
            cutoff = prev_cn_trading_days(today, max_trading_days + int(not is_cn_trading_day(today)))[-1]
        except CalendarYearUnsupported:
            return
        self.herd_signal_seen = {key: value for key, value in self.herd_signal_seen.items()
                                 if (day := parse_market_date(value)) is not None and cutoff <= day <= today}

    @_portfolio_update
    def process_herd_signal(self, herd_data: dict | None) -> list[str]:
        if self._state_unavailable or not is_herd_active(herd_data):
            return []
        today = market_date()
        validated = _normalize_signal(herd_data, today, 1, True)
        if not validated["active"]:
            return []
        sig = validated["signal"]
        auto_trade = _cfg_bool(self.config, "HERD_MQ_AUTO_TRADE", False)
        if auto_trade and self._live and validated["snapshot_type"] != "final":
            return []
        trading_day = parse_market_date(herd_data.get("trading_day"))
        if (trading_day is None or trading_day > today or not is_supported_year(today.year)
                or not is_cn_trading_day(trading_day)):
            return []
        if trading_day != today:
            try:
                if trading_day < prev_cn_trading_days(today, 1 + int(not is_cn_trading_day(today)))[-1]:
                    return []
            except CalendarYearUnsupported:
                return []

        holding = _herd_codes(herd_data.get("holding"))
        previous = _herd_codes(herd_data.get("prev_holding"))
        if holding is None or previous is None or not _herd_quote_evidence(herd_data, trading_day, holding, sig):
            return []
        signal_id = validated["signal_id"]
        if not signal_id:
            identity = (trading_day.isoformat(), validated["strategy_version"],
                        sig, tuple(holding), tuple(previous))
            signal_id = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()[:32]
        prior_seen = self.herd_signal_seen.copy()
        self._prune_herd_signal_seen(today)
        if signal_id in self.herd_signal_seen:
            return []

        prior_positions = self.intended_positions.copy()
        prior_cooldown = self.exit_cooldown_set.copy(), self.cooldown_date
        prior_exits, prior_dirty = self.pending_exits.copy(), self._dirty
        self._rollover_cooldown(today)
        try:
            actions = self._apply_herd_signal(sig, holding, previous, herd_data, today, auto_trade)
            if not actions:
                if self.cooldown_date != prior_cooldown[1]:
                    self._save_state()
                return []
            self.herd_signal_seen[signal_id] = trading_day.isoformat()
            self._save_state()
        except Exception:
            self.intended_positions = prior_positions
            self.exit_cooldown_set, self.cooldown_date = prior_cooldown
            self.pending_exits, self._dirty = prior_exits, prior_dirty
            self.herd_signal_seen = prior_seen
            raise
        for action in actions:
            logger.info("[Herd] %s (auto_trade=%s)", action, auto_trade)
        return actions

    def _apply_herd_signal(self, signal, holding, previous, herd_data, today, auto_trade):
        if signal == "EXIT_WARNING":
            return [f"HERD_EXIT_WARNING: {holding[0]}" if holding else "HERD_EXIT_WARNING"]
        if signal == "EXIT_ALL":
            exits = [code for code in previous if code in self.intended_positions]
            if auto_trade:
                for code in exits:
                    self._remove_position(code)
            return [f"HERD_EXIT: {code}" for code in exits]
        if not holding:
            return []
        target = holding[0]
        fields = ("layer2_candidates", "holding_quotes") if signal == "HOLD" else ("layer2_candidates",)
        entry = next((row for field in fields for row in _herd_rows(herd_data, field)
                      if normalize_security_code(row.get("code")) == target), {})
        score = _herd_score(entry)
        price = finite_number(entry.get("latest_price"), text=True)
        confidence = None if score is None else 75 if score >= 80 else 65 if score >= 70 else 60
        if signal == "HOLD":
            return [f"HERD_HOLD: {target} conf={confidence if confidence is not None else 'UNKNOWN'} "
                    f"score={int(score) if score is not None else 'UNKNOWN'} price={price if price is not None else 'UNKNOWN'}"]
        if (confidence is None or normalize_security_code(target, self.allow_star_market) is None or price is None or price <= 0
                or self._increase_blocked(today)):
            return []
        exits = [code for code in previous if code not in holding and code in self.intended_positions] if signal == "SWITCH" else []
        if auto_trade:
            rank = self._rank_result if self._rank_date == today else None
            plan = self._buy_plan(target, confidence, price, rank, today, removing=exits)
            if plan is None or plan[1] is None:
                return []
            for code in exits:
                self._remove_position(code)
            self.intended_positions[plan[0]] = plan[1]
            self.pending_exits.discard(target)
            self._dirty = True
        entry_label = "ENTRY" if signal == "ENTRY" else "SWITCH_BUY"
        return [*(f"HERD_SWITCH_SELL: {code}" for code in exits),
                f"HERD_{entry_label}: {target} conf={confidence} score={score:g} price={price}"]

    def build_target_portfolio(self) -> dict[str, float]:
        weights = {}
        for code, position in self.intended_positions.items():
            weight = _position_weight(position)
            if weight is not None and normalize_security_code(code, self.allow_star_market) == code:
                weights[code] = min(weight, self.single_cap)
        if len(weights) > self.max_positions:
            return {}
        total = sum(weights.values())
        return {code: value / total for code, value in weights.items()} if total > 1.0 else weights

    @_portfolio_update
    def flush_pending_signals(self, *, quote_check=None):
        if (not self._dirty or self.untracked_broker_positions or self._state_unavailable
                or getattr(self.bridge, "_live_unavailable", False) is True
                or self.dry_run and getattr(self.bridge, "dry_run", True) is False):
            return
        if self.stale_orders:
            if not self._live or any(not order.get("order_id") and "expected_weights" not in order
                                     for order in self.stale_orders):
                return
            positions = self._pull_reconciliation_positions()
            if positions is None:
                return
            self._record_broker_snapshot(positions)
            self._save_state()
            if self.stale_orders or self.untracked_broker_positions or not self._dirty:
                return
        now = time.time()
        if not self.pending_exits and 0 <= now - self._last_upload_time < 300:
            return
        weights = self.build_target_portfolio()
        if weights.keys() != self.intended_positions.keys():
            logger.error("[MQ] Flush blocked by invalid local portfolio")
            return
        if self._live:
            snapshot = _normalized_weights(self.bridge.pull_positions())
            if snapshot is None:
                return
            self._record_broker_snapshot(snapshot)
            if self.untracked_broker_positions:
                self._save_state()
                return

        requested = weights
        if self._live and quote_check is not None:
            weights = {code: weight if quote_check(code) else min(weight, self.broker_snapshot.get(code, 0.0))
                       for code, weight in weights.items()}
            if weights != requested and all(
                weights.get(code, 0.0) == self.broker_snapshot.get(code, 0.0)
                for code in weights.keys() | self.broker_snapshot.keys()
            ):
                return
        blocked = self._increase_blocked(market_date())
        if blocked:
            weights = {code: min(weight, self.broker_snapshot.get(code, 0.0)) for code, weight in weights.items()}
            if not any(weights.get(code, 0.0) < held for code, held in self.broker_snapshot.items()):
                return
        elif not self._live and not self.pending_exits and self._last_uploaded_weights:
            changes = [abs(weights.get(code, 0) - self._last_uploaded_weights.get(code, 0))
                       for code in weights.keys() | self._last_uploaded_weights.keys()]
            if max(changes, default=0) < 0.01 and sum(changes) < 0.03:
                self._dirty = False
                self._save_state()
                return

        if self._live:
            self.stale_orders = [dict(_UNKNOWN_ACK)]
            self._save_state()

        try:
            if isinstance(self.bridge, MyQuantBridge) and self._live:
                checks = {"quote_check": quote_check} if quote_check is not None else {}
                orders = self.bridge.rebalance(weights, managed_codes=set(self.intended_positions) | self.pending_exits,
                                               **checks)
            else:
                orders = self.bridge.rebalance(weights)
            if isinstance(orders, list) and any(
                isinstance(order, dict) and str(order.get("status", "")).lower() in _FAILED_ORDER_STATES
                for order in orders
            ):
                raise MyQuantBridge.OrderSettlementFailed("Rebalance returned a failed order")
        except Exception as error:
            stale = list(getattr(self.bridge, "last_stale_orders", []))
            known_failure = isinstance(error, (MyQuantBridge.BrokerStateUnavailable,
                                               MyQuantBridge.OrderSettlementFailed, ValueError))
            if stale or known_failure or isinstance(self.bridge, MyQuantBridge) and isinstance(error, TimeoutError):
                self.stale_orders = stale
            elif not self.stale_orders and isinstance(error, _MQWriteNonRetryableError):
                self.stale_orders = [dict(_UNKNOWN_ACK)]
            self._save_state()
            logger.error("[MQ] Rebalance incomplete: %s", type(error).__name__)
            return

        route_key = self._broker_route_key()
        if route_key is not None:
            # The live order response records the endpoint bound at submission.
            if not isinstance(orders, list) or any(
                not isinstance(order, dict) or not isinstance(order.get("route_key"), str) or not order["route_key"]
                for order in orders
            ):
                logger.error("[MQ] Order route acknowledgement unavailable")
                return
            routes = {order["route_key"] for order in orders}
            if len(routes) > 1:
                logger.error("[MQ] Settled orders report different routes")
                return
            route_key = next(iter(routes), route_key)

        if self._live:
            pending = {"order_id": "", "reason": "Broker snapshot confirmation pending", "expected_weights": weights}
            if route_key is not None:
                pending["route_key"] = route_key
            self.stale_orders = [pending]
            self._save_state()
            latest = self._pull_reconciliation_positions()
            if latest is not None:
                self._record_broker_snapshot(latest)
            if self.stale_orders:
                logger.warning("[MQ] Settled targets not confirmed by the submitting broker route")
            self._save_state()
            return

        self.stale_orders = []
        self._confirm_targets(weights, requested, _normalized_weights(self.bridge.pull_positions()))
        self._save_state()

    def _confirm_targets(self, weights, requested, positions):
        if positions is not None:
            self.pending_exits.intersection_update(code for code, weight in positions.items() if weight > 0)
        self._dirty = weights != requested or bool(self.pending_exits)
        self._last_uploaded_weights = weights
        if not self._dirty:
            self._last_upload_time = time.time()

    @_portfolio_update
    def sync_broker_snapshot(self, *, day):
        if not self._live or self._state_unavailable:
            return None
        positions = self._pull_reconciliation_positions()
        trades = self.bridge.pull_trades() if positions is not None else None
        if trades is None or positions is None:
            return None
        as_of = market_now()
        if as_of.date() != day:
            return None
        self._backfill_execution_prices(trades, day, as_of)
        self._record_broker_snapshot(positions)
        self._save_state()
        return trades, positions, as_of

    @_portfolio_update
    def backfill_execution_prices(self, trades: list, *, day=None):
        as_of = market_now()
        if not self._state_unavailable and self._backfill_execution_prices(trades, day or as_of.date(), as_of):
            self._save_state()

    def _backfill_execution_prices(self, trades, day, as_of):
        account_id = self._account_id
        if not account_id:
            return False
        cutoff = PITCutoff(as_of)
        fills = confirmed_buy_fills(trades, day, account_id, as_of=as_of)
        changed = False
        for code, pos in self.intended_positions.items():
            if not cutoff.check(pos.get("entry_date"), day=day, date_label=True) or pos.get("execution_price") is not None:
                continue
            order_ref = pos.get("order_id")
            if order_ref is not None and type(order_ref) not in (str, int):
                continue
            order_id = "" if order_ref is None else str(order_ref).strip()
            matched = confirmed_buy_fills(trades, day, account_id, order_id=order_id, as_of=as_of) if order_id else fills
            if code in matched:
                pos["execution_price"] = matched[code]["avg_price"]
                changed = True
        return changed


def _snapshot_stamp(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_mtime_ns, stat.st_size


def _snapshot_confirms(positions, expected):
    if positions is None or not isinstance(expected, dict):
        return False
    return all(_target_confirmed(positions.get(code, 0.0), expected.get(code, 0.0))
               for code in positions.keys() | expected.keys())


def _normalized_weights(positions):
    if not isinstance(positions, dict):
        return None
    result = {}
    for code, weight in positions.items():
        canonical = normalize_security_code(code)
        value = finite_number(weight, text=True)
        if canonical is None or canonical in result or value is None or value < 0:
            return None
        result[canonical] = value
    return result


def _position_weight(position):
    weight = finite_number(position.get("target_weight"), text=True) if isinstance(position, dict) else None
    return weight if weight is not None and weight >= 0 else None


def _herd_codes(codes):
    if codes is None:
        return []
    if not isinstance(codes, (list, tuple)):
        return None
    normalized = [normalize_security_code(code) for code in codes]
    return list(dict.fromkeys(normalized)) if None not in normalized else None


def _herd_rows(raw, field):
    rows = raw.get(field, [])
    return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []


def _herd_score(row):
    score = finite_number(row.get("score"), text=True)
    return score if score is not None and score.is_integer() else None


def _herd_quote_evidence(raw, session, holding, signal):
    layer2 = _herd_rows(raw, "layer2_candidates")
    held_quotes = _herd_rows(raw, "holding_quotes")
    fields = (*HERD_QUOTE_CLOCK_FIELDS, "repair_quote_times")
    clocked = ("holding_quotes" in raw or "snapshot_time" in raw or raw.get("generated_at") not in (None, "")
               or any(field in raw for field in fields)
               or any(any(field in row for field in fields) for row in layer2))
    if not clocked:
        return True
    cutoff = PITCutoff(market_now())
    snapshot = cutoff.check(raw.get("snapshot_time"), day=session)
    generated = cutoff.check(raw.get("generated_at"), day=session)
    if (snapshot is None or generated is None or snapshot > generated
            or herd_row_quote(raw, snapshot).status not in HERD_USABLE_QUOTE):
        return False
    held = set(holding)
    codes = set()
    for field, rows in (("layer2_candidates", layer2), ("holding_quotes", held_quotes)):
        if not isinstance(items := raw.get(field, []), list) or len(items) != len(rows):
            return False
        for row in rows:
            code = normalize_security_code(row.get("code"))
            price = finite_number(row.get("latest_price"), text=True)
            if (code is None or code in codes or (field == "holding_quotes" and code not in held)
                    or price is None or price <= 0 or _herd_score(row) is None
                    or herd_row_quote(row, snapshot).status not in HERD_USABLE_QUOTE):
                return False
            codes.add(code)
    return held <= codes and (signal not in {"ENTRY", "SWITCH"}
                              or bool(holding) and any(normalize_security_code(row.get("code")) == holding[0] for row in layer2))


def _consecutive_cycles(previous, last_cycle, today, cycle):
    if previous == today:
        return last_cycle == "open" and cycle == "pm"
    if previous is not None and last_cycle == "pm" and cycle == "open":
        try:
            return is_cn_trading_day(previous) and previous == prev_cn_trading_days(today, 1)[0]
        except CalendarYearUnsupported:
            return False
    return False


def _timestamp():
    return datetime.now(MARKET_TZ).isoformat(sep=" ", timespec="seconds")


def _cfg_bool(config, key, default):
    return configured_flag(config, key, default)


def _cfg_int(config, key, default):
    try:
        return int(str(config.get(key, default)))
    except ValueError:
        return default
