"""
[MQ] Signal Handler — signal→weight, local portfolio intent, throttle,
stop-loss/take-profit, position limits, and broker-snapshot reconciliation.
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict, Optional, Set

from core.myquant_bridge import MyQuantBridge, from_mq_code

logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
STATE_PATH = DATA_DIR / "mq_portfolio_state.json"

ABSOLUTE_MAX_POSITIONS = 10  # Hard ceiling, not overridable


class MQSignalHandler:
    """Manage local trading intent, probe/full stepping, and flush lifecycle."""

    def __init__(self, config: dict, bridge: MyQuantBridge):
        self.config = config
        self.bridge = bridge

        # --- Validated params ---
        self.max_positions = self._validated_max_positions()
        self.single_cap = self._validated_single_cap()
        self.min_confidence = _cfg_int(config, "MQ_MIN_CONFIDENCE", 60)
        self.probe_upgrade_confidence = _cfg_int(config, "MQ_PROBE_UPGRADE_CONFIDENCE", 70)
        self.nav_fail_block_upgrade = _cfg_bool(config, "MQ_NAV_FAIL_BLOCK_UPGRADE", True)
        self.stop_loss_pct = _cfg_float(config, "MQ_STOP_LOSS_PCT", 0.05)
        self.take_profit_pct = _cfg_float(
            config, "MQ_TAKE_PROFIT_PCT", 0.15
        )
        self.max_hold_days = _cfg_int(config, "MQ_MAX_HOLD_DAYS", 5)
        self.probe_ratio = self._validated_probe_ratio()
        self.rank_exempt_confidence = _cfg_int(
            config, "MQ_RANK_EXEMPT_CONFIDENCE", 85
        )
        self.dry_run = _cfg_bool(config, "MQ_DRY_RUN", True)

        # --- State ---
        self.intended_positions: Dict[str, dict] = {}
        self.broker_snapshot: Dict[str, float] = {}
        self.stale_orders: list = []
        self.last_reconcile: str = ""
        self.exit_cooldown_set: Set[str] = set()
        self.herd_signal_seen: Dict[str, str] = {}

        # --- Throttle ---
        self._dirty: bool = False
        self._last_upload_time: float = 0.0
        self._last_uploaded_weights: Dict[str, float] = {}

        logger.info(
            f"[MQ] init: max_positions={self.max_positions}, "
            f"single_cap={self.single_cap}, min_conf={self.min_confidence}, "
            f"probe_upgrade_conf={self.probe_upgrade_confidence}, "
            f"nav_fail_block={self.nav_fail_block_upgrade}, "
            f"stop_loss={self.stop_loss_pct}, take_profit={self.take_profit_pct}, "
            f"dry_run={self.dry_run}"
        )


    def _read_nav_state(self) -> dict:
        """Read nav state from .nav_state.json written by mq_sync.py nav."""
        import json as _json
        from pathlib import Path as _Path
        nav_state_path = _Path(__file__).resolve().parent.parent / ".nav_state.json"
        try:
            state = _json.loads(nav_state_path.read_text())
            return state if isinstance(state, dict) else {}
        except Exception:
            return {}

    @property
    def _nav_should_block(self) -> bool:
        """Block probe->full only when NAV SDK is available but requests fail >=3 times."""
        if not self.nav_fail_block_upgrade:
            return False
        state = self._read_nav_state()
        status = str(state.get("status", "unknown"))
        if status == "compat":
            return False
        if status == "fail":
            return int(state.get("consecutive_failures", 0)) >= 3
        return False

    # ==================== Validation ====================

    def _validated_max_positions(self) -> int:
        configured = _cfg_int(self.config, "MQ_MAX_POSITIONS", 8)
        return max(1, min(configured, ABSOLUTE_MAX_POSITIONS))

    def _validated_single_cap(self) -> float:
        configured = _cfg_float(
            self.config,
            "MQ_SINGLE_POSITION_CAP",
            0.20,
        )
        return max(0.05, min(configured, 0.30))

    def _validated_probe_ratio(self) -> float:
        configured = _cfg_float(self.config, "MQ_PROBE_RATIO", 0.5)
        return max(0.1, min(configured, 1.0))

    @staticmethod
    def _weights_match(local_positions: Dict[str, dict], broker_positions: Dict[str, float], tol: float = 1e-6) -> bool:
        if set(local_positions.keys()) != set(broker_positions.keys()):
            return False
        for code, broker_weight in broker_positions.items():
            try:
                local_weight = float(local_positions.get(code, {}).get("target_weight", 0) or 0)
            except (TypeError, ValueError):
                local_weight = 0.0
            try:
                broker_weight_val = float(broker_weight)
            except (TypeError, ValueError):
                broker_weight_val = 0.0
            if abs(local_weight - broker_weight_val) > tol:
                return False
        return True

    # ==================== State Persistence ====================

    def _save_state(self):
        """Atomic write state to JSON (tmp + rename)."""
        state = {
            "last_updated": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "intended_positions": self.intended_positions,
            "broker_snapshot": self.broker_snapshot,
            "stale_orders": self.stale_orders,
            "last_reconcile": self.last_reconcile,
            "exit_cooldown_set": list(self.exit_cooldown_set),
            "herd_signal_seen": self.herd_signal_seen,
        }
        STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(dir=str(STATE_PATH.parent), suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(state, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, str(STATE_PATH))
        except Exception:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

    def load_state(self):
        """Load state from disk (startup step 1)."""
        if not STATE_PATH.exists():
            logger.info("[MQ] no prior state file — starting fresh")
            return

        try:
            with open(STATE_PATH, "r", encoding="utf-8") as f:
                state = json.load(f)
            self.intended_positions = state.get("intended_positions", {})

            # Compatibility with old state schema.
            self.broker_snapshot = state.get("broker_snapshot", state.get("confirmed_positions", {}))
            self.stale_orders = state.get("stale_orders", [])
            self.last_reconcile = state.get("last_reconcile", "")
            self.exit_cooldown_set = set(state.get("exit_cooldown_set", []))
            self.herd_signal_seen = {
                str(k): str(v)
                for k, v in (state.get("herd_signal_seen", {}) or {}).items()
                if str(k).strip()
            }

            logger.info(
                f"[MQ] loaded state: intended={len(self.intended_positions)}, "
                f"broker_snapshot={len(self.broker_snapshot)}"
            )
        except Exception as e:
            logger.error(f"[MQ] failed to load state: {e} — starting fresh")
            self.intended_positions = {}
            self.broker_snapshot = {}
            self.stale_orders = []
            self.herd_signal_seen = {}

    # ==================== Reconciliation (startup step 2) ====================

    def reconcile(self) -> str:
        """
        Broker is the source of truth. This method refreshes broker snapshot for audit.
        Returns: "MATCH" | "LOCAL_STALE" | "PULL_FAILED"
        """
        broker_positions = self.bridge.pull_positions()
        if broker_positions is None:
            logger.warning("[MQ] reconcile: broker pull failed")
            return "PULL_FAILED"

        if self._weights_match(self.intended_positions, broker_positions):
            result = "MATCH"
        else:
            result = "LOCAL_STALE"
            logger.warning("[MQ] reconcile: local intent diverged from broker snapshot")

        self.broker_snapshot = {c: float(w) for c, w in broker_positions.items()}
        self.last_reconcile = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self._save_state()
        return result

    # ==================== Replay pending (deprecated in MQ mode) ====================

    def replay_pending(self):
        """Deprecated in MQ mode (no pending_upload replay model)."""
        return

    # ==================== Signal Processing (L6) ====================

    def process_signal(
        self,
        code: str,
        action: str,
        confidence: int,
        current_price: float,
        rank_result: Optional[dict] = None,
    ) -> bool:
        if action == "BUY":
            return self._handle_buy(code, confidence, current_price, rank_result)
        if action == "SELL":
            return self._handle_sell(code)
        return False

    def _handle_buy(
        self,
        code: str,
        confidence: int,
        current_price: float,
        rank_result: Optional[dict],
    ) -> bool:
        if confidence < self.min_confidence:
            logger.info(
                f"[MQ] {code} BUY rejected — confidence {confidence} < "
                f"min_confidence {self.min_confidence}"
            )
            return False

        if code in self.exit_cooldown_set:
            logger.info(
                f"[MQ] {code} BUY rejected — in exit_cooldown "
                f"(cooldown_size={len(self.exit_cooldown_set)})"
            )
            return False

        if code not in self.intended_positions and len(self.intended_positions) >= self.max_positions:
            logger.info(
                f"[MQ] {code} BUY rejected — at max positions "
                f"(current={len(self.intended_positions)}, max={self.max_positions}, "
                f"existing={sorted(self.intended_positions.keys())})"
            )
            return False

        buy_candidates = {}
        if rank_result:
            buy_candidates = {c["code"]: c for c in rank_result.get("buy_candidates", []) if isinstance(c, dict)}
        in_candidates = code in buy_candidates
        if not in_candidates and confidence < self.rank_exempt_confidence:
            candidate_preview = ",".join(sorted(buy_candidates.keys())[:5]) if buy_candidates else "none"
            logger.info(
                f"[MQ] {code} BUY rejected — not in rank buy_candidates and confidence "
                f"{confidence} < rank_exempt_confidence {self.rank_exempt_confidence} "
                f"(rank_result={'present' if rank_result else 'missing'}, "
                f"candidate_count={len(buy_candidates)}, candidate_preview={candidate_preview})"
            )
            return False

        base_weight = 1.0 / self.max_positions
        rank = int(buy_candidates[code]["rank"]) if in_candidates and "rank" in buy_candidates[code] else 99

        if code not in self.intended_positions:
            weight = base_weight * self.probe_ratio
            self.intended_positions[code] = {
                "target_weight": weight,
                "phase": "probe",
                "decision_price": current_price,
                "execution_price": None,
                "entry_date": str(date.today()),
                "confidence": confidence,
                "rank": rank,
            }
            logger.info(f"[MQ] {code} PROBE entry: weight={weight:.4f}, conf={confidence}, rank={rank}")
        elif self.intended_positions[code].get("phase") == "probe":
            if self._nav_should_block:
                nav_state = self._read_nav_state()
                logger.warning(
                    f"[MQ] {code} probe->full blocked — NAV real failure "
                    f"(consecutive={nav_state.get('consecutive_failures', '?')})"
                )
                return True
            if confidence >= self.probe_upgrade_confidence:
                if rank <= 3:
                    weight = base_weight * 1.2
                elif rank <= 7:
                    weight = base_weight * 1.0
                else:
                    weight = base_weight * 0.8
                self.intended_positions[code]["target_weight"] = weight
                self.intended_positions[code]["phase"] = "full"
                self.intended_positions[code]["confidence"] = confidence
                logger.info(f"[MQ] {code} FULL upgrade: weight={weight:.4f}")
            else:
                logger.info(f"[MQ] {code} probe hold — conf {confidence} < 70")
                return True
        else:
            old_w = float(self.intended_positions[code].get("target_weight", 0))
            if rank <= 3:
                new_w = base_weight * 1.2
            elif rank <= 7:
                new_w = base_weight * 1.0
            else:
                new_w = base_weight * 0.8
            if abs(new_w - old_w) >= 0.02:
                self.intended_positions[code]["target_weight"] = new_w
                logger.info(f"[MQ] {code} reweight: {old_w:.4f} → {new_w:.4f}")

        self._dirty = True
        self._save_state()
        return True

    def _handle_sell(self, code: str) -> bool:
        if code in self.intended_positions:
            del self.intended_positions[code]
            self.exit_cooldown_set.add(code)
            self._dirty = True
            self._save_state()
            logger.info(f"[MQ] {code} SELL — removed from intended + cooldown")
            return True
        return False

    # ==================== Auto Exit ====================

    def check_auto_exit(self, price_fetcher) -> list:
        held_codes = list(self.intended_positions.keys())
        if not held_codes:
            return []

        prices = price_fetcher(held_codes)
        exited = []
        today = date.today()

        for code in list(self.intended_positions.keys()):
            pos = self.intended_positions[code]
            current_price = prices.get(code)
            if current_price is None:
                continue

            entry = pos.get("execution_price") or pos.get("decision_price")
            if not entry or entry <= 0:
                continue

            reason = None
            if current_price < entry * (1 - self.stop_loss_pct):
                reason = f"stop_loss: {current_price:.2f} < {entry:.2f}*{1-self.stop_loss_pct}"
            elif current_price > entry * (1 + self.take_profit_pct):
                reason = f"take_profit: {current_price:.2f} > {entry:.2f}*{1+self.take_profit_pct}"
            else:
                try:
                    entry_date = datetime.strptime(pos.get("entry_date", ""), "%Y-%m-%d").date()
                except Exception:
                    entry_date = today
                if (today - entry_date).days > self.max_hold_days:
                    reason = f"timeout: {self.max_hold_days}d"

            if reason:
                logger.info(f"[MQ] auto_exit {code}: {reason}")
                del self.intended_positions[code]
                self.exit_cooldown_set.add(code)
                exited.append({"code": code, "reason": reason, "price": current_price})

        if exited:
            self._dirty = True
            self._save_state()
        return exited

    # ==================== Hold Assessment Processing ====================

    @staticmethod
    def _is_consecutive_cycle(prev_cycle: Optional[str], curr_cycle: str) -> bool:
        return (prev_cycle == "open" and curr_cycle == "pm") or (prev_cycle == "pm" and curr_cycle == "open")

    def process_hold_assessments(self, rank_result: Optional[dict]):
        if not rank_result:
            return

        cycle_id = str(rank_result.get("cycle_id", "unknown"))
        changed = False

        for assessment in rank_result.get("hold_assessments", []):
            if not isinstance(assessment, dict):
                continue
            code = assessment.get("code")
            action = str(assessment.get("action", "HOLD")).upper()
            if code not in self.intended_positions:
                continue

            pos = self.intended_positions[code]
            base_weight = 1.0 / self.max_positions

            if action == "REDUCE":
                pos["target_weight"] = base_weight * self.probe_ratio
                pos.pop("exit_signal_streak", None)
                pos.pop("last_exit_rank_cycle_id", None)
                self._dirty = True
                changed = True
                logger.info(f"[MQ] {code} REDUCE to probe level")

            elif action == "EXIT":
                last_cycle = pos.get("last_exit_rank_cycle_id")
                if cycle_id == last_cycle:
                    logger.info(f"[MQ] {code} EXIT ignored — duplicate cycle_id={cycle_id}")
                    continue

                prev_streak = int(pos.get("exit_signal_streak", 0) or 0)
                if prev_streak >= 1 and self._is_consecutive_cycle(last_cycle, cycle_id):
                    streak = prev_streak + 1
                else:
                    streak = 1

                pos["exit_signal_streak"] = streak
                pos["last_exit_rank_cycle_id"] = cycle_id

                if streak >= 2:
                    logger.info(f"[MQ] {code} EXIT confirmed (streak={streak}) — clearing")
                    del self.intended_positions[code]
                    self.exit_cooldown_set.add(code)
                else:
                    pos["target_weight"] = float(pos.get("target_weight", 0)) * 0.5
                    logger.info(f"[MQ] {code} EXIT signal 1/2 — weight halved")
                self._dirty = True
                changed = True

            else:
                old_streak = pos.pop("exit_signal_streak", None)
                old_cycle = pos.pop("last_exit_rank_cycle_id", None)
                if old_streak is not None or old_cycle is not None:
                    changed = True

        if changed:
            self._save_state()

    # ==================== Herd Signal Processing ====================

    @staticmethod
    def _trading_days_between(start_day: date, end_day: date) -> int:
        """Count elapsed trading days (Mon-Fri) from start_day(exclusive) to end_day(inclusive)."""
        if end_day <= start_day:
            return 0
        count = 0
        cur = start_day
        while cur < end_day:
            cur = cur + timedelta(days=1)
            if cur.weekday() < 5:
                count += 1
        return count

    def _prune_herd_signal_seen(self, max_trading_days: int = 2) -> None:
        """Keep herd signal_id cache within trading-day TTL window."""
        today = date.today()
        kept: Dict[str, str] = {}
        for sig_id, sig_day_text in self.herd_signal_seen.items():
            try:
                sig_day = datetime.strptime(str(sig_day_text), "%Y-%m-%d").date()
            except Exception:
                continue
            if self._trading_days_between(sig_day, today) <= max_trading_days:
                kept[str(sig_id)] = sig_day.strftime("%Y-%m-%d")
        self.herd_signal_seen = kept

    def process_herd_signal(self, herd_data: Optional[dict]) -> list[str]:
        """
        Process quant herd signal into trading intents.
        - ENTRY/HOLD/SWITCH buy target uses holding[0]
        - EXIT_ALL/SWITCH sell side only affects prev_holding
        - _stale and WAIT are skipped
        - signal_id is idempotent with 2 trading-day TTL
        """
        actions: list[str] = []
        auto_trade = _cfg_bool(self.config, "HERD_MQ_AUTO_TRADE", False)

        if not isinstance(herd_data, dict):
            return actions

        sig = str(herd_data.get("signal", "WAIT"))
        if sig == "WAIT" or herd_data.get("_stale") or herd_data.get("stale"):
            if herd_data.get("_stale") or herd_data.get("stale"):
                logger.warning(
                    "herd_signal_stale: skip trading action reason=%s",
                    herd_data.get("_stale_reason", ""),
                )
            return actions

        self._prune_herd_signal_seen(max_trading_days=2)
        signal_id = str(herd_data.get("signal_id", "") or "").strip()
        if signal_id and signal_id in self.herd_signal_seen:
            logger.info("[Herd] skip duplicate signal_id=%s", signal_id)
            return actions

        holding = [str(x).strip() for x in herd_data.get("holding", []) if str(x).strip()]
        prev_holding = [str(x).strip() for x in herd_data.get("prev_holding", []) if str(x).strip()]
        l2 = herd_data.get("layer2_candidates", [])

        l2_price_map = {
            str(c.get("code", "")).strip(): float(c.get("latest_price", 0.0) or 0.0)
            for c in l2
            if isinstance(c, dict) and str(c.get("code", "")).strip()
        }
        l2_score_map = {
            str(c.get("code", "")).strip(): int(c.get("score", 0) or 0)
            for c in l2
            if isinstance(c, dict) and str(c.get("code", "")).strip()
        }

        if sig in {"ENTRY", "HOLD"} and holding:
            target_code = holding[0]
            score = l2_score_map.get(target_code, 0)
            confidence = 75 if score >= 80 else (65 if score >= 70 else 60)
            current_price = l2_price_map.get(target_code, 0.0)
            action_str = f"HERD_{sig}: {target_code} conf={confidence} score={score} price={current_price}"
            logger.info("[Herd] %s (auto_trade=%s)", action_str, auto_trade)
            actions.append(action_str)
            if auto_trade and sig == "ENTRY" and current_price > 0:
                self.process_signal(target_code, "BUY", confidence, current_price)

        elif sig == "EXIT_ALL":
            for code in prev_holding:
                if code in self.intended_positions:
                    action_str = f"HERD_EXIT: {code}"
                    logger.info("[Herd] %s (auto_trade=%s)", action_str, auto_trade)
                    actions.append(action_str)
                    if auto_trade:
                        self.process_signal(code, "SELL", 100, 0.0)

        elif sig == "SWITCH" and holding:
            target_code = holding[0]
            new_holding_set = set(holding)
            for code in prev_holding:
                if code not in new_holding_set and code in self.intended_positions:
                    action_str = f"HERD_SWITCH_SELL: {code}"
                    logger.info("[Herd] %s (auto_trade=%s)", action_str, auto_trade)
                    actions.append(action_str)
                    if auto_trade:
                        self.process_signal(code, "SELL", 100, 0.0)

            score = l2_score_map.get(target_code, 0)
            confidence = 75 if score >= 80 else (65 if score >= 70 else 60)
            current_price = l2_price_map.get(target_code, 0.0)
            if current_price > 0:
                action_str = f"HERD_SWITCH_BUY: {target_code} conf={confidence} price={current_price}"
                logger.info("[Herd] %s (auto_trade=%s)", action_str, auto_trade)
                actions.append(action_str)
                if auto_trade:
                    self.process_signal(target_code, "BUY", confidence, current_price)

        elif sig == "EXIT_WARNING":
            if holding:
                action_str = f"HERD_EXIT_WARNING: {holding[0]}"
            else:
                action_str = "HERD_EXIT_WARNING"
            logger.info("[Herd] %s (auto_trade=%s)", action_str, auto_trade)
            actions.append(action_str)

        if signal_id:
            self.herd_signal_seen[signal_id] = datetime.now().strftime("%Y-%m-%d")
            self._save_state()

        return actions

    # ==================== Portfolio Building ====================

    def build_target_portfolio(self) -> Dict[str, float]:
        weights = {code: float(pos.get("target_weight", 0)) for code, pos in self.intended_positions.items()}
        if not weights:
            return {}

        total = sum(weights.values())
        if total > 1.0 and total > 0:
            weights = {c: w / total for c, w in weights.items()}

        weights = {c: min(max(w, 0.0), self.single_cap) for c, w in weights.items()}
        return weights

    # ==================== Flush (rebalance with throttling) ====================

    def flush_pending_signals(self):
        if not self._dirty:
            return

        now = time.time()
        if now - self._last_upload_time < 300:
            return

        weights = self.build_target_portfolio()

        if self._last_uploaded_weights:
            deltas = [
                abs(weights.get(c, 0) - self._last_uploaded_weights.get(c, 0))
                for c in set(weights) | set(self._last_uploaded_weights)
            ]
            max_delta = max(deltas) if deltas else 0
            sum_delta = sum(deltas)
            if max_delta < 0.01 and sum_delta < 0.03:
                self._dirty = False
                self._save_state()
                return

        try:
            self.bridge.rebalance(weights)
            self._last_uploaded_weights = weights
            self._last_upload_time = now
            self._dirty = False
            self.stale_orders = []

            latest = self.bridge.pull_positions()
            if latest is not None:
                self.broker_snapshot = latest

            self._save_state()
            logger.info(f"[MQ] flush OK: {len(weights)} positions")

        except MyQuantBridge.BrokerStateUnavailable as e:
            self._dirty = True
            self._save_state()
            logger.error(f"[MQ] flush skipped (broker unavailable): {e}")

        except TimeoutError as e:
            self._dirty = True
            self.stale_orders = list(getattr(self.bridge, "last_stale_orders", []))
            self._save_state()
            logger.error(f"[MQ] flush timeout: {e}; stale_orders={self.stale_orders}")

        except Exception as e:
            self._dirty = True
            self._save_state()
            logger.error(f"[MQ] flush FAILED — keep dirty: {e}")

    # ==================== Manual unblock (deprecated) ====================

    def manual_unblock(self) -> str:
        """Kept only for compatibility with older TG command handlers."""
        return "no upload block in MyQuant mode"

    # ==================== Execution price backfill ====================

    def backfill_execution_prices(self, trades: list):
        if not trades:
            return

        trade_prices = {}
        for t in trades:
            if not isinstance(t, dict):
                continue
            code_raw = str(t.get("order_book_id") or t.get("code") or t.get("symbol") or "")
            if "." in code_raw:
                try:
                    code_raw = from_mq_code(code_raw)
                except ValueError:
                    continue
            avg_price = t.get("avg_price") or t.get("last_price") or t.get("price")
            if avg_price and code_raw:
                try:
                    trade_prices[code_raw] = float(avg_price)
                except (TypeError, ValueError):
                    continue

        updated = 0
        for code, pos in self.intended_positions.items():
            if code in trade_prices and pos.get("execution_price") is None:
                pos["execution_price"] = trade_prices[code]
                updated += 1

        if updated:
            self._save_state()
            logger.info(f"[MQ] backfilled execution_price for {updated} positions")

    # ==================== Day reset ====================

    def reset_daily(self):
        self.exit_cooldown_set.clear()
        self._save_state()
        logger.info("[MQ] daily reset: cooldown cleared")


def _cfg_bool(config: dict, key: str, default: bool, fallback_key: Optional[str] = None) -> bool:
    raw = config.get(key)
    if raw is None and fallback_key:
        raw = config.get(fallback_key)
    if raw is None:
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def _cfg_int(config: dict, key: str, default: int, fallback_key: Optional[str] = None) -> int:
    raw = config.get(key)
    if raw is None and fallback_key:
        raw = config.get(fallback_key)
    try:
        return int(raw)
    except Exception:
        return default


def _cfg_float(config: dict, key: str, default: float, fallback_key: Optional[str] = None) -> float:
    raw = config.get(key)
    if raw is None and fallback_key:
        raw = config.get(fallback_key)
    try:
        return float(raw)
    except Exception:
        return default
