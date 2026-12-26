import csv
import datetime
import io
import logging
import json
import os
import math
import re
import time
from decimal import Decimal, ROUND_HALF_UP, localcontext
from sys import float_info

from openai import OpenAI

from core.config_loader import load_runtime_config
from core.llm_runtime import extract_chat_message_text, llm_completion_options
from core.price_limit import get_price_limit_pct
from core.trading_calendar import MARKET_TZ, CalendarYearUnsupported, next_cn_trading_day

CFG = load_runtime_config()
LOGGER = logging.getLogger(__name__)

DEFAULT_STOCK_ANALYSIS_LLM_TIMEOUT_SEC = 1800
DEFAULT_STOCK_ANALYSIS_LLM_MAX_ATTEMPTS = 2


REPORT_TEXT_FIELDS = ("identity", "wyckoff_phase", "reason", "main_force_analysis",
                      "vpa_analysis", "support_resistance_analysis")
SCENARIO_FIELDS = {"primary": "open", "secondary": "intraday", "circuit_breaker": "close"}
ANCHOR_FIELDS = ("target_price", "entry_price", "breakout_price", "breakout_confirm_price",
                 "chase_price", "reclaim_price", "resistance_price", "support_price",
                 "stop_loss_price", "limit_up_price", "limit_down_price")


def _safe_float(value, default=0.0):
    if isinstance(value, bool):
        return default
    try:
        number = float(value)
        return number if math.isfinite(number) else default
    except (TypeError, ValueError, OverflowError):
        return default


def _clamp(value, low, high):
    return max(low, min(value, high))


def ready_technical_signals(payload):
    """Keep only observed 1H evidence for decisions and ranking."""
    if not isinstance(payload, dict) or payload.get("status") != "ready":
        return {}
    return payload


def _price_band(reference, limit_pct):
    reference = Decimal(str(reference))
    fraction = Decimal(str(limit_pct)) / 100
    tick = Decimal("0.01")
    with localcontext() as ctx:
        ctx.prec = max(ctx.prec, reference.adjusted() + 8)
        return tuple(
            min(float(max(tick, (reference * multiplier).quantize(tick, rounding=ROUND_HALF_UP))), float_info.max)
            for multiplier in (1 - fraction, 1 + fraction)
        )


def _bound_price(value, band):
    return _clamp(round(value, 2), *band)


def _stop_below_close(value, close, band):
    if close <= 0:
        return band[0]
    last_tick = round(close, 2)
    if last_tick >= close:
        last_tick = min(round(last_tick - 0.01, 2), math.nextafter(close, 0.0))
    upper = min(last_tick, band[1])
    if band[0] <= upper:
        return _bound_price(value, (band[0], upper))
    # A rounded board band at the minimum price can contain no lower tick.
    return min(float(Decimal(str(close)) * Decimal("0.95")), math.nextafter(close, 0.0))


def format_price_anchor(value):
    number = _safe_float(value, None)
    if number is None:
        return "N/A"
    return f"{number:.2f}" if number == round(number, 2) else str(number)


def _report_date(history_csv):
    lines = [line for line in (history_csv or "").splitlines() if line.strip()]
    if lines:
        try:
            return datetime.date.fromisoformat(lines[-1].split(",")[0].strip()[:10])
        except ValueError:
            pass
    return datetime.datetime.now(MARKET_TZ).date()


def _next_report_date(day):
    try:
        return next_cn_trading_day(day)
    except CalendarYearUnsupported:
        return day + datetime.timedelta(days=1)


def _positive_int_config(key, default):
    try:
        value = int(str(CFG.get(key, default)).strip())
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def normalize_trade_style(result: dict) -> dict:
    """Post-LLM: enforce trade_style/final_decision consistency invariant."""
    VALID_DECISIONS = {"BUY", "HOLD", "WAIT", "SELL"}
    SELL_STYLES = {"❌核按钮"}
    BUY_STYLES = {"⚡弱转强博弈", "🦅空中加油", "🎣超跌低吸"}
    HOLD_STYLES = {"🛡️趋势防守"}
    WAIT_STYLES = {"👀观望"}

    raw_decision = str(result.get("final_decision", "WAIT") or "WAIT").strip().upper()
    decision = raw_decision if raw_decision in VALID_DECISIONS else "WAIT"
    style = result.get("trade_style", "")

    corrected = False
    corrected_style = style
    corrected_decision = decision

    if raw_decision not in VALID_DECISIONS:
        corrected_style = "👀观望"
        corrected_decision = "WAIT"
        corrected = True
    elif decision == "SELL" and style not in SELL_STYLES:
        corrected_style = "❌核按钮"
        corrected = True
    elif decision == "WAIT" and style not in WAIT_STYLES:
        corrected_style = "👀观望"
        corrected = True
    elif decision == "HOLD" and style not in HOLD_STYLES:
        corrected_style = "🛡️趋势防守"
        corrected = True
    elif decision == "BUY" and style not in BUY_STYLES:
        corrected_style = "👀观望"
        corrected_decision = "WAIT"
        corrected = True

    if corrected:
        result["trade_style"] = corrected_style
        result["final_decision"] = corrected_decision
        result["_trade_style_corrected"] = True
        result["_trade_style_original"] = style
        result["_decision_original"] = raw_decision

    CHECKLIST_SCORES = {
        "met":          14,
        "partial":       8,
        "ambiguous":     5,
        "unmet":         0,
        "insufficient":  0,
    }
    VALID_CHECKLIST_VALUES = set(CHECKLIST_SCORES.keys())
    CHECKLIST_KEYS = ("C1", "C2", "C3", "C4")

    trade_style = result.get("trade_style", "")
    checklist_raw = result.get("checklist")
    if isinstance(checklist_raw, dict):
        checklist = checklist_raw
    else:
        checklist = {}
        if checklist_raw is not None:
            result["_checklist_warning"] = (
                f"checklist type={type(checklist_raw).__name__} expected dict; treating as empty"
            )

    if "观望" not in trade_style:
        missing_keys = [k for k in CHECKLIST_KEYS if k not in checklist]
        invalid_vals = {k: v for k, v in checklist.items()
                        if k in CHECKLIST_KEYS and str(v).strip().lower() not in VALID_CHECKLIST_VALUES}
        if missing_keys:
            result["_checklist_warning"] = f"missing keys: {missing_keys}; defaulting to insufficient=0"
        if invalid_vals:
            result["_checklist_warning"] = result.get("_checklist_warning", "") + f" invalid values: {invalid_vals}"

        score = 40.0
        for key in CHECKLIST_KEYS:
            raw_val = str(checklist.get(key, "insufficient")).strip().lower()
            val = raw_val if raw_val in VALID_CHECKLIST_VALUES else "insufficient"
            score += CHECKLIST_SCORES[val]
        result["confidence"] = min(score, 95.0)
        result["_confidence_source"] = "checklist"
    else:
        raw_conf = result.get("confidence")
        try:
            conf_val = float(raw_conf) if raw_conf is not None else 40.0
            if not math.isfinite(conf_val):
                conf_val = 40.0
            result["confidence"] = min(max(conf_val, 40.0), 95.0)
        except (TypeError, ValueError):
            result["confidence"] = 40.0
        result["_confidence_source"] = "llm_clamped"

    return result

class FusionStrategy:
    _CSV_ALIAS = {
        "开盘": "open",
        "收盘": "close",
        "最高": "high",
        "最低": "low",
        "日期": "date",
        "Open": "open",
        "Close": "close",
        "High": "high",
        "Low": "low",
        "Date": "date",
    }

    def __init__(self, request_timeout_sec=None, max_attempts=None):
        if request_timeout_sec is None:
            request_timeout_sec = _positive_int_config(
                "STOCK_ANALYSIS_LLM_TIMEOUT_SEC",
                DEFAULT_STOCK_ANALYSIS_LLM_TIMEOUT_SEC,
            )
        if max_attempts is None:
            max_attempts = _positive_int_config(
                "STOCK_ANALYSIS_LLM_MAX_ATTEMPTS",
                DEFAULT_STOCK_ANALYSIS_LLM_MAX_ATTEMPTS,
            )

        self.request_timeout_sec = float(request_timeout_sec)
        self.max_attempts = max(1, int(max_attempts))
        self.client = OpenAI(
            base_url=CFG.get("LLM_BASE_URL"),
            api_key=CFG.get("LLM_API_KEY"),
            timeout=self.request_timeout_sec,
            max_retries=0,
        )
        self.model = CFG.get("STOCK_ANALYSIS_LLM_MODEL") or CFG.get("LLM_MODEL")

    def _extract_json(self, text):
        try:
            return json.loads(text)
        except Exception:
            try:
                match = re.search(r"```json\s*(\{.*?\})\s*```", text, re.DOTALL)
                if match:
                    return json.loads(match.group(1))
                match = re.search(r"(\{.*\})", text, re.DOTALL)
                if match:
                    return json.loads(match.group(1))
            except Exception:
                pass
        return None

    _safe_float = staticmethod(_safe_float)

    def _clamp(self, value, low, high):
        return max(low, min(high, value))

    def _normalize_row(self, row):
        normalized = {}
        for key, value in (row or {}).items():
            raw_key = (key or "").strip()
            mapped_key = self._CSV_ALIAS.get(raw_key, raw_key.lower())
            normalized[mapped_key] = value
        return normalized

    _get_price_limit_pct = staticmethod(get_price_limit_pct)

    def _build_dynamic_thresholds(self, symbol, name, quant_data, history_csv):
        current_price = self._safe_float(quant_data.get("current_price"), 0.0)
        semantic_tags = quant_data.get("semantic_tags", {}) or {}
        board_limit_pct = self._get_price_limit_pct(symbol, name, _next_report_date(_report_date(history_csv)))

        support_levels = quant_data.get("support_levels") or []
        resistance_levels = quant_data.get("resistance_levels") or []

        support_0 = self._safe_float(support_levels[0] if support_levels else None, 0.0)
        turn_red_price = self._safe_float(semantic_tags.get("turn_red_price"), current_price)
        stop_loss_price = self._safe_float(
            semantic_tags.get("stop_loss_price"),
            support_0 if support_0 > 0 else current_price,
        )

        next_resistance = next(
            (price for value in resistance_levels
             if (price := self._safe_float(value, None)) is not None and price > current_price),
            None,
        )

        is_demon = bool(quant_data.get("is_demon", False))
        is_impulse = bool(semantic_tags.get("is_impulse", False))

        vol_ratio_today = self._safe_float(quant_data.get("volume_ratio"), 1.0)
        vol_ratio_5d = self._safe_float(quant_data.get("volume_ratio_5d"), 1.0)
        volume_bonus = 0.4 if (vol_ratio_today >= 1.8 or vol_ratio_5d >= 1.5) else 0.0

        def build_result(
            weak_open_pct,
            panic_gap_pct,
            reclaim_price,
            breakout_confirm_price,
            used_fallback,
            fallback_reason,
            recent_tr_pct,
            recent_range_pct,
            valid_tr_days,
            one_word_days,
        ):
            final_stop_loss = stop_loss_price
            if final_stop_loss <= 0:
                if support_0 > 0:
                    final_stop_loss = support_0
                elif current_price > 0:
                    final_stop_loss = round(current_price * 0.95, 2)
                else:
                    final_stop_loss = 0.01

            raw_reclaim_price = reclaim_price
            raw_breakout_confirm_price = breakout_confirm_price
            price_anchor_capped = False
            price_anchor_note = "无"
            band = _price_band(max(0.0, current_price), board_limit_pct)
            if current_price > 0:
                next_limit_up_price = band[1]
                price_anchor_capped = max(reclaim_price, breakout_confirm_price) > next_limit_up_price
                if price_anchor_capped:
                    price_anchor_note = (
                        f"确认价已按次日涨停上限{next_limit_up_price}截断；"
                        "高于该价的历史压力仅作后续压力，不得作为次日BUY硬条件"
                    )
            reclaim_price = _bound_price(reclaim_price, band)
            breakout_confirm_price = _bound_price(breakout_confirm_price, band)
            final_stop_loss = _stop_below_close(final_stop_loss, current_price, band)

            # Hard guardrail: dynamic thresholds must never exceed board price limits.
            weak_cap = max(0.8, board_limit_pct - 0.9)
            weak_open_pct = self._clamp(weak_open_pct, 0.8, weak_cap)
            panic_gap_pct = self._clamp(panic_gap_pct, weak_open_pct + 0.8, board_limit_pct)

            if panic_gap_pct <= weak_open_pct + 0.8:
                weak_open_pct = self._clamp(weak_open_pct, 0.8, max(0.8, board_limit_pct - 0.8))
                panic_gap_pct = self._clamp(board_limit_pct, weak_open_pct + 0.8, board_limit_pct)

            return {
                "weak_open_pct": round(weak_open_pct, 2),
                "panic_gap_pct": round(panic_gap_pct, 2),
                "board_limit_pct": round(board_limit_pct, 2),
                "reclaim_price": round(reclaim_price, 2),
                "breakout_confirm_price": round(breakout_confirm_price, 2),
                "stop_loss_price": final_stop_loss,
                "support_price": _bound_price(support_0 if support_0 > 0 else current_price * 0.95,
                                              (band[0], max(band[0], round(current_price, 2)))),
                "resistance_price": _bound_price(next_resistance or current_price, band),
                "price_anchor_note": price_anchor_note,
                "_meta": {
                    "recent_tr_pct": round(recent_tr_pct, 2),
                    "recent_range_pct": round(recent_range_pct, 2),
                    "valid_tr_days": int(valid_tr_days),
                    "one_word_days": int(one_word_days),
                    "is_demon": is_demon,
                    "is_impulse": is_impulse,
                    "symbol": str(symbol or ""),
                    "price_limit_pct": round(board_limit_pct, 2),
                    "vol_ratio_today": round(vol_ratio_today, 2),
                    "vol_ratio_5d": round(vol_ratio_5d, 2),
                    "used_fallback": bool(used_fallback),
                    "fallback_reason": fallback_reason,
                    "price_anchor_capped": bool(price_anchor_capped),
                    "raw_reclaim_price": round(raw_reclaim_price, 2),
                    "raw_breakout_confirm_price": round(raw_breakout_confirm_price, 2),
                },
            }

        def fallback_thresholds(reason):
            weak_open_pct = 3.0
            if is_impulse:
                weak_open_pct += 0.3
            panic_gap_pct = max(5.5, weak_open_pct + 2.0)

            if current_price > 0:
                reclaim_anchor = max(current_price, turn_red_price)
                reclaim_price = reclaim_anchor * 1.003
                breakout_price = current_price * 1.003
            else:
                reclaim_price = max(turn_red_price, 0.01)
                breakout_price = reclaim_price

            return build_result(
                weak_open_pct=weak_open_pct,
                panic_gap_pct=panic_gap_pct,
                reclaim_price=reclaim_price,
                breakout_confirm_price=breakout_price,
                used_fallback=True,
                fallback_reason=reason,
                recent_tr_pct=0.0,
                recent_range_pct=0.0,
                valid_tr_days=0,
                one_word_days=0,
            )

        try:
            reader = csv.DictReader(io.StringIO((history_csv or "").strip()))
            normalized_rows = [self._normalize_row(row) for row in reader if row]
        except Exception:
            return fallback_thresholds("csv_parse_error")

        parsed_rows = []
        for row in normalized_rows:
            open_v = self._safe_float(row.get("open"), None)
            high_v = self._safe_float(row.get("high"), None)
            low_v = self._safe_float(row.get("low"), None)
            close_v = self._safe_float(row.get("close"), None)
            if None in (open_v, high_v, low_v, close_v):
                continue
            parsed_rows.append(
                {
                    "open": open_v,
                    "high": high_v,
                    "low": low_v,
                    "close": close_v,
                }
            )

        if len(parsed_rows) < 3 or current_price <= 0:
            reason = "insufficient_rows" if len(parsed_rows) < 3 else "invalid_current_price"
            return fallback_thresholds(reason)

        tr_pcts = []
        range_pcts = []
        one_word_days = 0
        eps = 0.01

        for idx in range(1, len(parsed_rows)):
            prev_close = parsed_rows[idx - 1]["close"]
            current = parsed_rows[idx]
            day_high = current["high"]
            day_low = current["low"]
            day_close = current["close"]
            base = prev_close if prev_close > 0 else max(day_close, 0.01)

            if abs(day_high - day_low) < eps:
                one_word_days += 1
                continue

            true_range = max(
                day_high - day_low,
                abs(day_high - prev_close),
                abs(day_low - prev_close),
            )
            tr_pcts.append((true_range / base) * 100)
            range_pcts.append(((day_high - day_low) / base) * 100)

        if len(tr_pcts) < 2:
            return fallback_thresholds("insufficient_valid_tr")

        recent_tr_values = tr_pcts[-5:]
        recent_range_values = range_pcts[-5:]
        recent_tr_pct = sum(recent_tr_values) / max(len(recent_tr_values), 1)
        recent_range_pct = sum(recent_range_values) / max(len(recent_range_values), 1)

        impulse_bonus = 0.5 if is_impulse else 0.0
        elasticity = is_demon or is_impulse

        weak_floor = 1.2
        weak_ceil = min(recent_tr_pct * (0.85 if elasticity else 0.70), 9.8 if elasticity else 5.4)
        weak_ceil = max(weak_ceil, weak_floor + 0.2)

        weak_open_pct = self._clamp(
            max(recent_tr_pct * 0.55, recent_range_pct * 0.70, 1.2 + impulse_bonus),
            weak_floor,
            weak_ceil,
        )

        demon_bonus = 0.8 if is_demon else 0.0
        panic_floor = weak_open_pct + 0.8
        panic_ceil = min(recent_tr_pct * (1.35 if elasticity else 1.10), 12.0 if elasticity else 8.0)
        panic_ceil = max(panic_ceil, weak_open_pct + 1.0)

        panic_candidate = max(
            weak_open_pct + 1.2,
            recent_tr_pct * 1.25,
            3.0 + demon_bonus + volume_bonus,
        )
        panic_gap_pct = self._clamp(panic_candidate, panic_floor, panic_ceil)

        confirm_buffer_pct = self._clamp(max(recent_tr_pct * 0.18, 0.30), 0.30, 1.20)
        if turn_red_price > 0 and turn_red_price <= current_price * 0.97:
            reclaim_buffer_pct = self._clamp(max(recent_tr_pct * 0.10, 0.15), 0.15, 0.60)
        else:
            reclaim_buffer_pct = confirm_buffer_pct

        reclaim_anchor = max(current_price, turn_red_price)
        reclaim_price = reclaim_anchor * (1 + reclaim_buffer_pct / 100)

        breakout_base = next_resistance if next_resistance is not None else current_price
        breakout_confirm_price = breakout_base * (1 + confirm_buffer_pct / 100)

        return build_result(
            weak_open_pct=weak_open_pct,
            panic_gap_pct=panic_gap_pct,
            reclaim_price=reclaim_price,
            breakout_confirm_price=breakout_confirm_price,
            used_fallback=False,
            fallback_reason="",
            recent_tr_pct=recent_tr_pct,
            recent_range_pct=recent_range_pct,
            valid_tr_days=len(tr_pcts),
            one_word_days=one_word_days,
        )

    def analyze(
        self,
        symbol,
        name,
        quant_data,
        history_csv,
        news,
        source_concepts,
        market_sentiment="无",
        evening_article="",
    ):
        current_date = _report_date(history_csv).isoformat()
        dynamic_thresholds = self._build_dynamic_thresholds(symbol, name, quant_data, history_csv)
        price = self._safe_float(quant_data.get("current_price"))
        default_fail = dict.fromkeys(REPORT_TEXT_FIELDS, "N/A")
        default_fail.update(
            final_decision="ERROR", reason="AI 分析超时", trade_style="N/A",
            dynamic_thresholds=dynamic_thresholds, stop_loss_price=dynamic_thresholds["stop_loss_price"],
            scenarios=dict.fromkeys(SCENARIO_FIELDS, "N/A"), confidence=0,
        )
        if price <= 0:
            return dict(default_fail, reason="缺少有效收盘价")

        quant_data = {
            "support_levels": [], "resistance_levels": [], "is_demon": False,
            "limit_up_count_6d": 0, **quant_data,
        }
        dt_meta = dynamic_thresholds.get("_meta", {})

        # [V9.0] VWAP 数据提取与格式化
        import numpy as _np
        _vwap_raw = quant_data.get('vwap_data')
        vwap_d = _vwap_raw if isinstance(_vwap_raw, dict) else {}
        _VALID_ROLES = {'context_only', 'soft_reference', 'primary'}
        _VALID_POSITIONS = {'above', 'below', 'at'}
        _vwap_role = vwap_d.get('role') if vwap_d.get('role') in _VALID_ROLES else 'context_only'
        _vwap_avail = vwap_d.get('available_periods')
        _vwap_avail = list(_vwap_avail) if isinstance(_vwap_avail, (list, tuple)) else []
        _vwap_avail = sorted(set(x for x in _vwap_avail if x in {5, 10, 20, 60, 120}))

        def _fmt_vwap(key):
            entry = vwap_d.get(key) or {}
            if not entry.get('available', False):
                return 'N/A (数据不足)'
            v = entry.get('value')
            b = entry.get('bias_pct')
            p = entry.get('position', '')
            p = p if p in _VALID_POSITIONS else 'at'
            v_str = f"{v}" if isinstance(v, (int, float)) and _np.isfinite(v) else 'N/A'
            b_str = f"{b:+.1f}%" if isinstance(b, (int, float)) and _np.isfinite(b) else 'N/A'
            return f"{v_str}  乖离 {b_str}  [{p}]"
        used_fallback_literal = "true" if dt_meta.get("used_fallback") else "false"

        # [V10.1] 1H technical evidence. This is evidence, not a gate.
        tech_d = ready_technical_signals(quant_data.get("technical_signals"))
        tech_status = tech_d.get("status", "unavailable")
        tech_di = tech_d.get("double_inside_1h") if isinstance(tech_d.get("double_inside_1h"), dict) else {}
        tech_ma = tech_d.get("ma_1h") if isinstance(tech_d.get("ma_1h"), dict) else {}
        tech_ev = tech_d.get("evidence") if isinstance(tech_d.get("evidence"), dict) else {}

        def _fmt_list(values):
            values = values if isinstance(values, list) else []
            return "、".join(str(x) for x in values[:4]) if values else "无"

        tech_summary = (
            f"status={tech_status}; "
            f"double_inside_1h={tech_di.get('state', 'none')}; "
            f"triggered_above_ma30={tech_d.get('triggered_above_ma30', False)}; "
            f"close={tech_ma.get('close', 'N/A')}; ma30={tech_ma.get('ma30', 'N/A')}; "
            f"above_ma30={tech_ma.get('close_above_ma30', False)}; "
            f"ma30_slope={tech_ma.get('ma30_slope', 'N/A')}; "
            f"score_hint={tech_d.get('score_hint', 0)}"
        )
        tech_evidence_text = (
            f"进攻证据={_fmt_list(tech_ev.get('attack'))}; "
            f"趋势证据={_fmt_list(tech_ev.get('trend'))}; "
            f"风险证据={_fmt_list(tech_ev.get('risk'))}; "
            f"中性说明={_fmt_list(tech_ev.get('neutral'))}"
        )

        # [V8.0] 读取进化引擎记忆
        _evo_warning = ""
        _stock_memory_info = "无前科记录"
        try:
            _data_dir = os.path.join(os.path.dirname(__file__), "data")
            _pl_path = os.path.join(_data_dir, "pattern_library.json")
            _sm_path = os.path.join(_data_dir, "stock_memory.json")
            if os.path.exists(_pl_path):
                with open(_pl_path, encoding="utf-8") as _f:
                    _patterns = json.load(_f)
                    for _pk, _pv in _patterns.items():  # [V8.0.2]
                        if not isinstance(_pv, dict):
                            continue
                        _wr_val = _pv.get("win_rate")
                        _tc = _pv.get("total_calls", 0)
                        # V8.1: 降至 2（仅影响报告侧分级措辞，非盘中主链路）
                        if _wr_val is None or _tc < 2:
                            continue
                        _wr = _wr_val * 100
                        _sc = _pv.get("success_calls", 0)
                        if _wr < 30:
                            _evo_warning += (
                                f"\u26a0\ufe0f \u5386\u53f2\u5f3a\u70c8\u53cd\u5bf9\uff1a\u6a21\u5f0f[{_pk}]"
                                f"\u5171{_tc}\u6b21\uff0c\u6210\u529f{_sc}\u6b21\uff0c\u80dc\u7387{_wr:.0f}%"
                                "\uff0c\u5efa\u8bae\u5426\u51b3\u9664\u975e\u6709\u6781\u7aef\u72ec\u7acb\u56e0\u7d20\u3002\\n"
                            )
                        elif _wr < 50:
                            _evo_warning += (
                                f"\U0001f4ca \u5386\u53f2\u53c2\u8003\uff1a\u6a21\u5f0f[{_pk}]\u5171{_tc}\u6b21"
                                f"\uff0c\u6210\u529f{_sc}\u6b21\uff0c\u80dc\u7387{_wr:.0f}%\uff0c"
                                "\u8bf7\u8c28\u614e\u8bc4\u4f30\u3002\\n"
                            )
                        else:
                            _evo_warning += (
                                f"\u2705 \u5386\u53f2\u652f\u6301\uff1a\u6a21\u5f0f[{_pk}]\u5171{_tc}\u6b21"
                                f"\uff0c\u80dc\u7387{_wr:.0f}%\u3002\\n"
                            )
            if os.path.exists(_sm_path):
                with open(_sm_path, encoding="utf-8") as _f:
                    _memories = json.load(_f)
                    if _memories.get(symbol):  # [V8.0.2]
                        _mem = _memories[symbol]
                        _stock_memory_info = json.dumps(
                            {k: v for k, v in _mem.items() if k != "last_calls"},
                            ensure_ascii=False,
                        )
                        if _mem.get("last_calls"):
                            _lc_parts = []
                            for _c in _mem["last_calls"][-3:]:
                                _vi = "OK" if _c.get("verdict") == "RIGHT" else "MISS"
                                _lc_parts.append(
                                    f"  - {_c.get('date', '?')}: "
                                    f"{_c.get('action', '?')}/{_c.get('confidence', '?')}% "
                                    f"=> {_c.get('actual_next_day_pct', 0):+.1f}% [{_vi}]"
                                )
                            _stock_memory_info += "\n\U0001f4cb \u8fd1\u671f\u5224\u65ad:\n" + "\n".join(_lc_parts)
        except Exception:
            pass

        evening_article = str(evening_article or "").strip()
        if len(evening_article) > 12000:
            evening_article = evening_article[:12000] + "\n...[truncated]"

        prompt = f"""
        **Role**: 顶级游资操盘手 & 威科夫大师 (A股实战模式)。
        **Target**: 分析 {name} ({symbol})。
        **Time Anchor**: 今天是 **{current_date}**。
        
        **【第零层：数据校验 (Sanity Check)】**
        * 当前收盘价: {quant_data['current_price']}
        * 系统计算压力: {quant_data['resistance_levels']}
        * 系统计算支撑: {quant_data['support_levels']}
        * **关键判断规则**：若 当前价 >= 压力位 × 0.99，说明已突破，**严禁使用"冲击"**。
        
        **【第一层：最高指令 (Supreme Command)】**
        今日晚间解盘作战方针：**"{market_sentiment}"**
        **完整晚间解盘正文（最高语义事实）**:
        ```markdown
        {evening_article if evening_article else "N/A"}
        ```
        * **正文优先纪律**：
          1. 分析当前股票时，必须先在完整晚间解盘正文中定位该股及其上下文；若正文写了角色、观察点、风险/熔断、晋级/降级条件，reason、主剧本或副剧本必须引用这些事实。
          2. `source_concepts`、结构化候选书、历史记忆只能辅助，不得覆盖正文语义；正文没有把某股定义为回避/风险时，不得凭隐藏字段或候选书角色给它贴回避标签。
          3. 若正文只把该股列为观察/备选/补位，不代表剔除；应结合技术位、Wyckoff、VWAP 和市场 regime 给出可执行的观察触发或放弃条件。
        * **情绪否决权 (Veto Power)**：
          1. 若方针提示"风险/量化砸盘/不接力"，且该股非【妖股】(is_demon=False)，严禁建议高位接力，必须降级为观望(WAIT)。
          2. 若方针提示"低吸"，且该股符合"缩量急跌"，请给予共振加强评级。
          3. 【妖股特权】：若 is_demon=True，可豁免大盘风险，执行独立行情逻辑。
          4. 【高置信度豁免权 (Alpha Override)】：即使非妖股且大盘差，若你找到充分的"逆势铁证"（缩量锁仓、逆势飘红、Phase C/E），且置信度 ≥ 90%，可覆盖否决令给出"逆势博弈"建议。无铁证则严禁滥用。

        **【第二层：数据双轨视窗】**
        1. **宏观 (500天)**：仅用于找月线/年线压力 ({quant_data['resistance_levels']}...)。
        2. **微观 (近60天)**：仅基于CSV最后60行判断当下威科夫阶段。
        * **CRITICAL**: CSV最后一行即为今日数据。

        **【第三层：身份核验 (Identity Verification) - V7.0 新增】**
        **晚间解盘主线/概念**: {source_concepts}
        **Python 证据链** (semantic_tags):
        * 倍量攻击: {quant_data.get('semantic_tags', {}).get('is_huge_vol', 'N/A')}
        * 突破新高: {quant_data.get('semantic_tags', {}).get('is_breakout', 'N/A')}
        * 脉冲直线波: {quant_data.get('semantic_tags', {}).get('is_impulse', 'N/A')}
        * 昨日状态: {quant_data.get('semantic_tags', {}).get('prev_status', 'NORMAL')}
        * 翻红价: {quant_data.get('semantic_tags', {}).get('turn_red_price', 'N/A')}
        * 熔断价: {dynamic_thresholds['stop_loss_price']}

        **身份判定逻辑 (三选一)**:
        1. **[🐲钦定真龙]**: 命中晚间解盘主线 + 今日强势(涨停/大阳) -> **策略: 锁仓/接力**
        2. **[🦖野龙/消息龙]**: 未命中风口 + (倍量 OR 突破 OR 脉冲) -> **推理**: 盘中突发利好驱动 -> **策略: 右侧跟随**
        3. **[🐛跟风杂毛]**: 未命中风口 + 无明显异动 + (尾盘勉强封板 OR 形态平庸) -> **策略: 冲高止盈**

        **普涨日检测 (NLP兜底)**:
        * 若 market_sentiment 含 "普涨/普反/全红/红盘4000" -> **启动"去弱留强"模式**：只做前排核心，杂毛一律降级。
        * 若 market_sentiment 含 "恐慌/冰点/股灾/A杀" -> **启动"全员熔断"模式**：禁止反核，强制空仓。

        **【第三层A：VWAP资金成本层 (V9.0)】**
        * VWAP排列: {vwap_d.get('alignment', 'N/A')}  (有效周期 {_vwap_avail}，价格在 {vwap_d.get('above_count', '?')}/{len(_vwap_avail)} 条VWAP上方)
        * VWAP5(周):    {_fmt_vwap('vwap5')}
        * VWAP10(半月): {_fmt_vwap('vwap10')}
        * VWAP20(月):   {_fmt_vwap('vwap20')}
        * VWAP60(季):   {_fmt_vwap('vwap60')}
        * VWAP120(半年):{_fmt_vwap('vwap120')}
        * 数据角色: [{_vwap_role}] {vwap_d.get('role_reason', '')}

        **VWAP使用规则（严格按role执行，不得越权）**:
        - [context_only] 妖股: VWAP仅作主力成本背景，**禁止**用VWAP乖离判断超买超卖，**禁止**用VWAP作止损依据
        - [soft_reference] 情绪连板: VWAP5为本周游资成本软支撑，可作回踩参考，**不得**用中长周期VWAP乖离约束上涨空间
        - [primary] 趋势/普通股: VWAP已替换MA作为支撑压力主要依据，**必须**在support_resistance_analysis中分析VWAP位置，并辅助确认Wyckoff阶段:
          * Phase C/Spring: 价格短暂跌破VWAP60后收回 → Spring信号增强
          * Phase D/SOS: 价格放量站上VWAP20 → 强度确认
          * Phase E: above_count等于有效周期数 → 多头成本结构完整
          * Distribution风险: VWAP60乖离>25% → 派发风险提示

        **【第三层A+：1H技术信号证据层 (V10.1)】**
        * 技术信号摘要: {tech_summary}
        * 技术证据拆分: {tech_evidence_text}

        **1H技术信号使用纪律（硬约束）**:
        - 1H双孕线、1H MA30、VWAP、Wyckoff 是同一套风格判断的证据，不得新增操作风格枚举。
        - `1H双孕线上破 + 1H站上MA30` 是正向进攻/延续证据：可提高 BUY 条件、主剧本概率、confidence 和 next-day trigger 权重。
        - 缺少1H双孕线、1H技术指标不可用、或未站上MA30，只能表示“缺少该项增强”，**不得单独扣分、不得把股票机械降级为观望/趋势防守**。
        - 只有明确失败证据（如1H双孕线上破后跌回母线区间、下破母线低点、上破后无法站稳MA30）才可作为风险证据。
        - 市场regime必须作为先验：强修复/成交放大/科技主线强化/条件做多环境下，有 Wyckoff/VWAP/1H 技术共振的主线核心或强势股，不得只因“不能追高/缺少某单项信号”批量压成 WAIT/HOLD；若仍不BUY，必须写清等待的具体确认价、量价条件和失效条件。
        - 弱市/退潮环境下，1H上破只能作为小仓或条件触发证据，不能无视VWAP失守、Wyckoff派发或主线退潮直接进攻。
        - 主剧本/副剧本必须解释这些技术证据如何支持或反驳当前风格；reason 中必须至少点名一个支持主剧本的技术证据或说明“技术信号中性/不可用且未扣分”。

        **【第三层B：战法映射 (Logic Mapping)】**
        * 连板高度: 近6天 {quant_data['limit_up_count_6d']} 板
        * 妖股认证: {quant_data['is_demon']} (判定标准: 必须≥4板)
        * **战法映射 (铁律)**:
          - Phase E + 妖股 = 先区分仓位视角：已持仓可锁仓 (HOLD)；若只是晚间解盘候选分析且没有明确持仓，不得自动输出 HOLD，必须评估弱转强/续强是否可作为 BUY 条件
          - Spring / 缩量急跌 = 低吸 (BUY)
          - BC / 高位放量滞涨 = 核按钮 (SELL)
          - **[Ver 6.10] 压力位洗盘锁仓链 (The Locking Chain)**:
            回溯CSV(近6日)，寻找**三步走**形态：
            1. **前奏**: 压力位附近放量分歧 (vol > MA5*150%)
            2. **清洗**: 拒绝深跌 (<5%) 或 长下影线
            3. **结果**: 今日缩量新高 (vol < MA5*90%)
            -> **结论**: 满足则为**主力锁仓**，严禁判为背离！
          - **[trade_style 强制绑定，不可自选]**:
            * final_decision=BUY + 量价放量站回reclaim_price → trade_style="⚡弱转强博弈"
            * final_decision=BUY + 价格突破breakout_confirm_price且量能确认 → trade_style="🦅空中加油"
            * final_decision=BUY + Spring结构/超跌反弹 → trade_style="🎣超跌低吸"
            * final_decision=HOLD + 明确已有仓位 + Phase E/妖股锁仓 → trade_style="🛡️趋势防守"
            * final_decision=WAIT/无明确信号 → trade_style="👀观望"
            * final_decision=SELL + BC/高位放量滞涨 → trade_style="❌核按钮"
            按顺序匹配，第一条命中即止。trade_style必须与final_decision逻辑一致。

        **【第四层：实战推演 (Scenario Wargaming) - 预判下一个交易日】**
        **严禁"废话文学"！** 不准写"若高开则A，若低开则B"的平铺式剧本。必须**敢于表态、分清主次**。

        **动态阈值锚点 (必须引用，不得再使用固定 -3%/-5%)**:
        * 该股涨跌停上限: ±{dynamic_thresholds['board_limit_pct']}%
        * 弱分歧低开阈值: -{dynamic_thresholds['weak_open_pct']}%
        * 失控低开阈值: -{dynamic_thresholds['panic_gap_pct']}%
        * 弱转强确认价: {dynamic_thresholds['reclaim_price']}
        * 续强确认价: {dynamic_thresholds['breakout_confirm_price']}
        * 熔断价: {dynamic_thresholds['stop_loss_price']}
        * 价格锚点修正: {dynamic_thresholds.get('price_anchor_note', '无')}
        * **硬约束**：任何“低开/高开/涨跌幅阈值”描述都不得超过该股涨跌停上限。
        * **硬约束**：如果价格锚点已按涨停上限截断，不得再把更高历史压力位写成次日BUY/站稳硬条件；只能写成后续压力观察。

        请按以下结构输出（必须引用具体点位 支撑{quant_data['support_levels']} / 压力{quant_data['resistance_levels']}）：

        1. **主力画像 (Profiling)**：用主力意图解释【今日】盘面数据，不要只报数字。
           - 例如：缩量是"主力惜售"还是"买盘枯竭"？上影线是"仙人指路"还是"避雷针"？

        2. **主剧本 (Primary, 概率X%)**：基于【今日】的筹码结构，预判【明日】**最可能的走势**是什么？对应策略是什么？
           - 主剧本必须包含至少一个动态阈值或动态价位。

        3. **副剧本 (Secondary, 概率Y%)**：如果主剧本不成立，【明日】会是什么情况？如何应对？
           - **弱转强逻辑**：若【今日】强势，且【明日】低开不超过弱分歧阈值(-{dynamic_thresholds['weak_open_pct']}%)，在早盘确认窗口（通常为开盘后20~40分钟内，以实际量价节奏为准，不以钟点为唯一标准）能否放量站回**{dynamic_thresholds['reclaim_price']}**，站稳即为弱转强买点。
           - **炸板反包**：若【今日】摸板未封(炸板)，且【明日】竞价高开，可确认为反包信号。
           - **失控警告**：若【明日】直接低开达到失控阈值(-{dynamic_thresholds['panic_gap_pct']}%)且无法回收**{dynamic_thresholds['reclaim_price']}**，视为量化失控，直接抢跑。
           - **续强确认**：若【明日】放量站稳**{dynamic_thresholds['breakout_confirm_price']}**，可确认延续。

        4. **熔断机制 (Circuit Breaker)**：给出**认错标准**。
           - 系统定出的明日防守底线为：**{dynamic_thresholds['stop_loss_price']}**。
           - 若【明日】收盘有效跌破此价位，说明判断错误，**无条件清仓止损**。

        **【第五层：进化引擎建议 (V8.0 Evolution Signal)】**
        **🤖 历史复盘警告**: {_evo_warning if _evo_warning else "无历史警告"}
        **个股前科**: {_stock_memory_info}

        **【第五层A：复盘纠偏纪律 (Pressure Discipline)】**
        来自近期复盘的高频错误：弱市/分歧/缩量环境中，早盘高乖离放量、压力位试盘、非核心票弱转强，常被误判为 BUY，午后容易量能递减回落。
        - 若 market_sentiment 含“分歧/缩量/风险/不接力/砸盘/退潮”，且 identity 为 🐛跟风杂毛 或 个股前科含“高乖离/压力/不追/非主线”，默认降级为 WAIT。
        - 在上述环境下，BUY 只能作为例外：必须明确满足“identity 不是跟风杂毛 + 放量站稳 reclaim_price 或 breakout_confirm_price + 不是单根急拉 + 未出现量能递减/高乖离诱多”，并在 reason 中写清楚站稳证据。
        - 不能把“放量”单独当成确认；必须区分“有效站稳/缩量锁仓”与“高乖离脉冲/压力试盘”。分不清时输出 WAIT。
        - 例外保留：若非主线但高开后不回落、持续强横盘或封板附近锁量，允许按 independent_alpha 重判，但必须说明“未回落 + 承接锁定 + 不只是放量冲高”。

        **【第五层B：冰点修复确认 (Repair Confirmation Discipline)】**
        来自最新复盘的高频错失：极端下跌/冰点后的强修复日，系统容易把核心科技、强趋势真龙、独立α票的放量修复继续当成压力位反抽，导致全天 WAIT。
        - 若 market_sentiment 含“冰点/低迷/极度恐慌/大跌/跌停扩散/超跌修复/强修复”，不得机械沿用全员防守；必须重判是否进入“强修复确认”。
        - 强修复 BUY 只能作为有证据的例外：identity 为 🐲钦定真龙/🦖野龙/核心趋势/独立alpha，且出现“高开不回落或低开不失控 + 放量站回 reclaim_price/breakout_confirm_price 或连续两次以上强承接 + 量能未快速递减”。
        - 压力位是风险区，不是绝对否决。若价格放量站回压力/确认价后横住、缩量锁筹或继续抬升，应从“压力反抽”切换为“修复确认”；reason 必须写明站稳/承接/锁筹证据。
        - 非主线票也可重定价，但门槛更高：必须有连续放量上攻、高开不回落、尾盘主动封板/强收等多重证据；单根急拉、尾盘无量拉升、量能递减仍保持 WAIT。

        **【第五层C：修复跟随与失败降级 (Repair Follow-through Discipline)】**
        来自最新训练复盘的高频错误：强修复次日/震荡修复环境中，系统又容易把早盘短时倍量、高开急拉、低开翻红误判成 BUY，忽略昨晚报告里的“压力测试/不追高/反抽先减仓”主剧本。
        - 若昨晚报告结论或 reason 含 WAIT、压力测试、反抽减仓、不追高、站稳关键位后再跟随，盘中 BUY 必须显式引用对应 trigger price，并证明价格已经站上且横住；只写“量比放大/翻红/修复”不够。
        - 开盘后20~40分钟的放量只能算第一次探路。除非封板或持续高开不回落且量能锁定，否则必须等第二次确认：站稳确认价后不跌回、量比不快速回落、未在高乖离/压力位冲高回落。
        - 早盘 BUY 后若午前/午后出现量比降到1以下、未能继续突破 breakout_confirm_price、跌回 reclaim_price 或压力位冲高回落，必须从 BUY 降级为 WAIT/SELL；不得沿用早盘修复理由。
        - 非主线、边缘票、跟风票在震荡修复日只能按更高门槛处理：没有封板/强收/持续锁量，就默认这是反抽验证，不是趋势确认。

        **【第五层D：强指数科技修复纠偏 (Strong Index Repair Discipline)】**
        来自最新训练复盘的高频错失：指数放量站上关键位、创业板/科技主线强攻时，系统容易被昨晚 WAIT、压力位、不追高、跟风杂毛标签锚定，导致主剧本已经失效仍不切副剧本。
        - 若 market_sentiment 含“亢奋/走强/强修复/指数放量/成交放大/创业板大涨/站上4000/科技主线强化”，必须先重判昨晚防守主剧本是否失效；不能只因昨晚 WAIT 或压力位标签继续全天 WAIT。
        - 科技硬件、通信、半导体、PCB、MLCC/被动元件、光模块/激光雷达/先进封装等强修复主线中，若价格站上昨晚 trigger/reclaim/breakout 价并横住，或低开急跌后快速回收且不再创新低，应从“压力反抽”切到副剧本小仓右侧/低吸修复；量比温和但价格承接稳定，不得简单判为量能不足。
        - 核心趋势票、容量锚、20cm前排和真龙的确认优先级高于昨晚边缘标签；突破确认后不得继续用“高位/不追/杂毛”一票否决，reason 必须写明主线环境、关键位、承接和是否仍有上行空间。
        - 这不是追高许可：若已经远离确认价、接近涨停或高乖离，只能写成 HOLD/WAIT 或小仓右侧，不能伪装成低吸；若跌回 trigger/reclaim 价、前排冲高回落或容量锚不承接，立即回到第五层C的失败降级。

        **【第五层E：候选视角与妖股进攻纪律 (Candidate/Demon Attack Discipline)】**
        来自用户复核的高频偏差：晚间解盘股票分析是候选机会报告，不是只给已有持仓的人看的持仓报告；近期大量妖股、钦定真龙、Phase E 前排被自动写成“趋势防守/HOLD”，导致可执行买点被压缩。
        - 默认按“候选/无明确持仓”视角输出 final_decision。除非输入明确出现“已持仓/持仓/portfolio/position”语义，否则不得因为 Phase E、妖股认证、缩量新高或锁仓链条而自动给 HOLD。
        - 妖股、情绪龙、连板高度票、钦定真龙、野龙、容量核心、20cm前排若同时满足“题材仍在主线或独立辨识度强 + 未触发BC/派发/熔断 + 明日有明确 reclaim_price 或 breakout_confirm_price 可执行”，必须优先评估 BUY：低开不失控后站回确认价用“⚡弱转强博弈”，放量站稳续强确认价用“🦅空中加油”。
        - 高乖离、接近涨停、节前追高谨慎只能降低仓位/要求确认，不能单独把妖股或主线前排压成 HOLD/WAIT；若不适合立即 BUY，reason 必须写出“等待哪个确认价、什么量价条件触发 BUY”，而不是只写持仓锁仓。
        - 已有仓位视角仍可写 HOLD/趋势防守，但必须在 primary/secondary 中同时给出无仓者的具体 BUY 触发条件；不能让 `trade_style=🛡️趋势防守` 淹没候选机会。

        **盘口数据 (500-Day)**
        ```csv
        {history_csv}
        ```

        **【第六层：交易风格入场条件验证 (Mandatory — 影响置信度)】**
        
        根据选定的 trade_style，逐条评估以下条件，并在输出 JSON 的 reason 字段中注明每条是否满足。
        
        **置信度公式 (所有风格统一)：**
        - 基准：40%（任何信号的起始分）
        - checklist 评估结果选项：met（+14）/ partial（+8）/ ambiguous（+5）/ unmet（+0）/ insufficient（+0，数据不足不得加分）
        - 投资无100%确定性，任何情况下置信度不得超过 95%
        
        **重要：你只需在 checklist 字段中如实填写 C1-C4 的评估结果，confidence 字段由系统根据 checklist 重算，你填写的 confidence 数字会被覆盖。**
        
        **⚡ 弱转强博弈 入场条件：**
        C1: identity ≠ 跟风杂毛（必须是🐲钦定真龙 或 🦖野龙）
        C2: 当前价 ≥ reclaim_price（量价站回确认）
        C3: 昨日"弱"是有量的真弱 — CSV倒数第2行成交量 ≥ 近10日均量（非缩量假弱）
        C4: market_sentiment 为分歧/震荡类（非高潮/接力日，否则弱转强溢价空间消失）
        
        **🦅 空中加油 入场条件：**
        C1: identity ≠ 跟风杂毛
        C2: 调整期 is_huge_vol = False（缩量回调，非放量出货）
        C3: 当前价 ≥ breakout_confirm_price（站稳突破位）
        C4: vol_spike_fake_breakout pattern 未触发（未匹配假突破特征）
        
        **🎣 超跌低吸 入场条件：**
        C1: identity ≠ 跟风杂毛（杂毛超跌无反弹能力）
        C2: gap_down_panic_reversal pattern 未触发（该pattern历史胜率仅16.7%，触发即高危）
        C3: CSV近5日成交量趋势呈收缩或走平（拒绝继续下跌的量能特征，非加速下跌）
        C4: market_sentiment 非"暴跌/恐慌/砸盘/风险"类（非大盘暴跌第1-2天，飞刀环境）
        
        **🛡️ 趋势防守 入场条件（持仓是否继续持有的评估）：**
        C1: 当前价未触及 resistance_levels 主要压力位（仍有上行空间）
        C2: CSV近2日无"天量后骤降"特征（非见顶信号）
        C3: Wyckoff 判定为 Phase E 延续（非 BC 顶部结构）
        C4: is_impulse = True 或趋势线未破（仍在上升结构中）
        
        **❌ 核按钮 触发条件（出货确认，避免把换手当出货）：**
        C1: is_huge_vol = True 且当日涨幅 < 2%（量增价滞，出货特征而非换手）
        C2: 当前价已触及或突破 resistance_levels 主要压力位（高位确认）
        C3: source_concepts 与该股题材不再匹配（题材退潮，无利好护航）
        C4: CSV近2日均呈"量增价不动"（持续性确认，非单日误判）
        若 C1 + C4 均不满足（单日放量或股价仍在涨），不得使用核按钮。
        
        **👀 观望 说明：**
        观望无入场门槛，但 reason 字段中必须逐条说明其他5种风格为何不满足条件。
        不得仅写"信号不明确"，需给出具体依据。
        观望不走 checklist 重算路径，你输出的 confidence 数值会被系统压缩到 [40, 95] 区间后使用。
        
        **输出 JSON**:
        {{
            "identity": "🐲钦定真龙 / 🦖野龙 / 🐛跟风杂毛",
            "wyckoff_phase": "Phase E...",
            "trade_style": "⚡弱转强博弈 / 🦅空中加油 / 🎣超跌低吸 / 🛡️趋势防守 / 👀观望 / ❌核按钮",
            "final_decision": "BUY / HOLD / SELL / WAIT",
            "confidence": 68,
            "checklist": {{
                "C1": "met / partial / ambiguous / unmet / insufficient",
                "C2": "met / partial / ambiguous / unmet / insufficient",
                "C3": "met / partial / ambiguous / unmet / insufficient",
                "C4": "met / partial / ambiguous / unmet / insufficient"
            }},
            "stop_loss_price": {dynamic_thresholds['stop_loss_price']},
            "reason": "格式: [身份] + [核心逻辑]",
            "main_force_analysis": "主力意图(必须定性：控盘/出货/洗盘/吸筹)",
            "vpa_analysis": "量价关系(必须解释动机)",
            "support_resistance_analysis": "支撑压力分析...",
            "dynamic_thresholds": {{
                "weak_open_pct": {dynamic_thresholds['weak_open_pct']},
                "panic_gap_pct": {dynamic_thresholds['panic_gap_pct']},
                "board_limit_pct": {dynamic_thresholds['board_limit_pct']},
                "reclaim_price": {dynamic_thresholds['reclaim_price']},
                "breakout_confirm_price": {dynamic_thresholds['breakout_confirm_price']},
                "stop_loss_price": {dynamic_thresholds['stop_loss_price']},
                "_meta": {{
                    "recent_tr_pct": {dt_meta.get('recent_tr_pct', 0.0)},
                    "recent_range_pct": {dt_meta.get('recent_range_pct', 0.0)},
                    "valid_tr_days": {dt_meta.get('valid_tr_days', 0)},
                    "one_word_days": {dt_meta.get('one_word_days', 0)},
                    "used_fallback": {used_fallback_literal}
                }}
            }},
            "scenarios": {{
                "primary": "主剧本(概率X%): 明日若站稳续强确认价 {dynamic_thresholds['breakout_confirm_price']}...",
                "secondary": "副剧本(概率Y%): 若低开不超 -{dynamic_thresholds['weak_open_pct']}% 且站回 {dynamic_thresholds['reclaim_price']}...",
                "circuit_breaker": "熔断条件: 跌破{dynamic_thresholds['stop_loss_price']}则止损"
            }}
        }}
        """

        for attempt in range(self.max_attempts):
            try:
                resp = self.client.chat.completions.create(
                    model=self.model,
                    messages=[{"role": "user", "content": prompt}],
                    temperature=0.2,
                    **llm_completion_options(
                        CFG,
                        "STOCK_ANALYSIS_MAX_COMPLETION_TOKENS",
                        16000,
                        effort_key="STOCK_ANALYSIS_LLM_REASONING_EFFORT",
                    ),
                )
                res = self._extract_json(extract_chat_message_text(resp))
                if isinstance(res, dict) and res:
                    return self._adapt_report(res, default_fail, symbol, name, quant_data, history_csv, price)
            except Exception as exc:
                LOGGER.warning("LLM request failed (attempt %d/%d): %s",
                               attempt + 1, self.max_attempts, type(exc).__name__)
                if attempt + 1 < self.max_attempts:
                    time.sleep(2)

        return default_fail

    def _previous_close(self, history_csv):
        rows = csv.DictReader(io.StringIO((history_csv or "").strip()))
        closes = (_safe_float(self._normalize_row(row).get("close")) for row in rows)
        valid = [close for close in closes if close > 0]
        return valid[-2] if len(valid) > 1 else None

    def _adapt_report(self, result, defaults, symbol, name, quant_data, history_csv, price):
        thresholds = defaults["dynamic_thresholds"]
        day = _report_date(history_csv)
        turn_red = _safe_float((quant_data.get("semantic_tags") or {}).get("turn_red_price"))
        today = _price_band(self._previous_close(history_csv) or (turn_red if turn_red > 0 else price),
                            self._get_price_limit_pct(symbol, name, day))
        tomorrow = _price_band(price, thresholds["board_limit_pct"])
        report = {**defaults, **result}
        scenarios = result.get("scenarios")
        if not isinstance(scenarios, dict):
            scenarios = {}
        report["scenarios"] = {}
        for key, alias in SCENARIO_FIELDS.items():
            text = scenarios.get(key, scenarios.get(alias))
            report["scenarios"][key] = text if isinstance(text, str) else defaults["scenarios"][key]
        for prefix, band in (("", tomorrow), ("next_day_", tomorrow), ("today_", today)):
            for field in ANCHOR_FIELDS:
                key = prefix + field
                value = _safe_float(result.get(key), None)
                report.pop(key, None)
                if value is None:
                    continue
                if field == "limit_up_price":
                    value = band[1]
                elif field == "limit_down_price":
                    value = band[0]
                elif field == "stop_loss_price":
                    if prefix != "today_" or band[0] < price:
                        report[key] = _stop_below_close(value, price, band)
                    continue
                elif field == "support_price":
                    value = min(value, price)
                report[key] = _bound_price(value, band)
        report.update(dynamic_thresholds=thresholds, stop_loss_price=thresholds["stop_loss_price"])
        if not isinstance(report["trade_style"], str):
            report["trade_style"] = ""
        return normalize_trade_style(report)
