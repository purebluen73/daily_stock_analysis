import csv
import io
import json
import logging
import math
import re
import time
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP, localcontext
from pathlib import Path
from sys import float_info
from unicodedata import normalize

from openai import OpenAI

from core.config_loader import load_runtime_config
from core.llm_runtime import extract_chat_message_text, llm_completion_options
from core.price_limit import get_price_limit_pct, normalize_stock_code
from core.run_quality import DEFENSE_FIELDS, has_model_veto, is_defensive
from core.trading_calendar import MARKET_TZ, CalendarYearUnsupported, is_supported_year, next_cn_trading_day

CFG = load_runtime_config()
LOGGER = logging.getLogger(__name__)
DEFAULT_STOCK_ANALYSIS_LLM_TIMEOUT_SEC = 1800
DEFAULT_STOCK_ANALYSIS_LLM_MAX_ATTEMPTS = 2
DATA_DIR = Path(__file__).with_name("data")

STYLES = {
    "BUY": ("⚡弱转强博弈", "🦅空中加油", "🎣超跌低吸"),
    "HOLD": ("🛡️趋势防守",),
    "WAIT": ("👀观望",),
    "SELL": ("❌核按钮",),
}
CHECKLIST_SCORES = {"met": 14, "partial": 8, "ambiguous": 5, "unmet": 0, "insufficient": 0}
CHECKLIST_KEYS = ("C1", "C2", "C3", "C4")
REPORT_TEXT_FIELDS = ("identity", "wyckoff_phase", "reason", "main_force_analysis",
                      "vpa_analysis", "support_resistance_analysis")
SCENARIO_FIELDS = {"primary": "open", "secondary": "intraday", "circuit_breaker": "close"}
ANCHOR_FIELDS = ("target_price", "entry_price", "breakout_price", "breakout_confirm_price",
                 "chase_price", "reclaim_price", "resistance_price", "support_price",
                 "stop_loss_price", "limit_up_price", "limit_down_price")

OUTPUT_GUIDANCE = """依据本次输入，输出一个 JSON 对象。reason 用身份和证据解释选择，主剧本写最可能走势及触发，副剧本写失败或修复路径，熔断剧本写失效条件。叙述省略股票代码。价格和跳空阈值引用输入 anchors 的键，例如 {breakout_confirm_price}。日内证据用 {key} 引用 1H_evidence 的对应键，无键时可写“日内证据不足”。行情描述用定性语言。引用日线日期、量比、MA5 偏离或涨停次数时与输入保持一致，量比和偏离可四舍五入，概率可写“概率70%”。trade_style 只填对应风格文本。
按输入证据填写 checklist 的四项状态，证据不足填 insufficient。观望写清仍缺失的关键确认。主副剧本与熔断均为下一交易日。主剧本引用确认价，熔断线引用 {stop_loss_price}。"""
RETRY_GUIDANCE = """上一份 JSON 未通过报告校验。请按原结构和输入证据重新生成。正文里的价格和阈值只写对应的 anchors 引用，其余量价、日期和概率改用定性描述。主剧本用 {breakout_confirm_price} 作触发，熔断剧本用 {stop_loss_price} 作失效条件。日内研判引用输入证据，缺失时写“日内证据不足”。"""

_CSV_ALIAS = {"日期": "date", "开盘": "open", "最高": "high", "最低": "low", "收盘": "close"}
_ANCHOR_TOKEN = re.compile(r"\{([a-z][a-z_0-9]*)\}")
_CONTEXT_NUMBERS = re.compile(
    r"(?i:(?:VWAP|EMA|MA)\d{1,3}|1H|C[1-4]|Phase\s+[A-E])"
    r"|概率\s*(?:100(?:\.0+)?|[1-9]?\d(?:\.\d+)?)\s*[%％]"
    r"|\d{1,3}\s*(?:分钟|交易日|日线|日|次|板|cm)"
)
_OBSERVED_DATE = re.compile(r"(?<![\d.])(?:(?:\d{4}年)?\d{1,2}月\d{1,2}日|\d{4}-\d{2}-\d{2})(?!\d)")
_OBSERVED_METRIC = re.compile(
    r"(量比|涨停次数|MA5\s*(?:偏离|乖离(?:率)?))\s*(?:仅约|仅为|约为|约|仅|为|[:：=])?\s*"
    r"([+-]?\d+(?:\.\d+)?)(\s*[%％])?(?!\d|\.\d|\s*(?:[%％元块]|港元|美元|个百分点))",
    re.IGNORECASE,
)
_MISSING_INTRADAY = re.compile(r"(?:缺少|未提供|暂无)\s*1H_evidence(?![A-Za-z0-9_])", re.IGNORECASE)
_INTRADAY_TERMS = re.compile(r"1\s*h|60\s*分钟|[一1]小时|小时线|双孕线|(?<![a-z])MA30(?!\d)", re.IGNORECASE)


class ReportValidationError(ValueError):
    """A rejected report with a diagnostic that is safe to log."""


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


def _positive_int_config(key, default):
    try:
        value = int(str(CFG.get(key, default)).strip())
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def normalize_trade_style(result: dict) -> dict:
    raw_decision = str(result.get("final_decision") or "WAIT").strip().upper()
    raw_style = result.get("trade_style", "")
    style = raw_style.strip() if isinstance(raw_style, str) else ""
    decision = raw_decision if raw_decision in STYLES else "WAIT"
    if style not in STYLES[decision]:
        decision = "WAIT" if decision == "BUY" else decision
        style = STYLES[decision][0]
    if style != raw_style or decision != raw_decision:
        result.update(_trade_style_corrected=True, _trade_style_original=str(raw_style), _decision_original=raw_decision)
    result.update(final_decision=decision, trade_style=style)

    raw = result.get("checklist")
    raw = raw if isinstance(raw, dict) else {}
    checklist = {}
    for key in CHECKLIST_KEYS:
        value = str(raw.get(key, "")).strip().lower()
        checklist[key] = value if value in CHECKLIST_SCORES else "insufficient"
    result["checklist"] = checklist
    if decision == "WAIT":
        result["confidence"] = _clamp(_safe_float(result.get("confidence"), 40.0), 40.0, 95.0)
        result["_confidence_source"] = "llm_clamped"
    else:
        result["confidence"] = min(95.0, 40.0 + sum(CHECKLIST_SCORES[value] for value in checklist.values()))
        result["_confidence_source"] = "checklist"
    return result


def ready_technical_signals(payload):
    """Keep only observed 1H evidence for decisions and ranking."""
    if not isinstance(payload, dict) or payload.get("status") != "ready":
        return {}
    return payload


def _technical_evidence(payload):
    tech = ready_technical_signals(payload)
    if not tech:
        return {}
    di = tech.get("double_inside_1h") or {}
    ma = tech.get("ma_1h") or {}
    evidence = tech.get("evidence") or {}
    attack, trend = evidence.get("attack", []), evidence.get("trend", [])
    risk = []
    if di.get("state") == "failed" or (di.get("state") == "triggered" and ma.get("close_above_ma30") is False):
        risk = evidence.get("risk") or []
    return {f"intraday_{kind}": "、".join(values)
            for kind, values in (("attack", attack), ("trend", trend), ("risk", risk)) if values}


def _read_history(history_csv):
    rows = []
    observed_days = set()
    day = previous_close = last_close = None
    try:
        reader = csv.DictReader(io.StringIO((history_csv or "").strip()))
        columns = {key: _CSV_ALIAS.get(key.strip(), key.strip().lower()) for key in reader.fieldnames or ()}
        for raw in reader:
            row = {column: raw[key] for key, column in columns.items()}
            close = _safe_float(row.get("close"))
            if close <= 0:
                continue
            previous_close, last_close = last_close, close
            if row.get("date"):
                try:
                    day = date.fromisoformat(row["date"][:10])
                    observed_days.add(day)
                except ValueError:
                    pass
            high, low = (_safe_float(row.get(key), None) for key in ("high", "low"))
            if None not in (high, low) and high >= low > 0:
                rows.append((high, low, close))
    except (TypeError, AttributeError, csv.Error):
        return [], None, None, "csv_parse_error", set()
    return rows, day, previous_close, "", observed_days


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


def _clamp_thresholds(values, close, board, band):
    weak = round(_clamp(_safe_float(values.get("weak_open_pct"), 3.0), 0.8, board - 0.9), 2)
    panic = round(_clamp(_safe_float(values.get("panic_gap_pct"), 5.5), weak + 0.8, board), 2)
    return dict(
        values, weak_open_pct=weak, panic_gap_pct=panic, board_limit_pct=board,
        reclaim_price=_bound_price(_safe_float(values.get("reclaim_price"), close), band),
        breakout_confirm_price=_bound_price(_safe_float(values.get("breakout_confirm_price"), close), band),
        stop_loss_price=_stop_below_close(_safe_float(values.get("stop_loss_price"), band[0]), close, band),
    )


def format_price_anchor(value):
    number = _safe_float(value, None)
    if number is None:
        return "N/A"
    return f"{number:.2f}" if number == round(number, 2) else str(number)


def _gap_thresholds(rows, is_demon, is_impulse, volume_bonus):
    tr, ranges = [], []
    one_word_days = 0
    for previous, (high, low, _) in zip(rows, rows[1:]):
        base = previous[2]
        if high - low < 0.01:
            one_word_days += 1
            continue
        tr.append(max(high - low, abs(high - base), abs(low - base)) / base * 100)
        ranges.append((high - low) / base * 100)
    if len(tr) < 2:
        return None

    recent_tr = _safe_float(sum(tr[-5:]) / min(5, len(tr)))
    recent_range = _safe_float(sum(ranges[-5:]) / min(5, len(ranges)))
    elastic = is_demon or is_impulse
    weak_cap = max(1.4, min(recent_tr * (0.85 if elastic else 0.70), 9.8 if elastic else 5.4))
    weak = _clamp(max(recent_tr * 0.55, recent_range * 0.70, 1.2 + 0.5 * is_impulse), 1.2, weak_cap)
    panic_cap = max(weak + 1.0, min(recent_tr * (1.35 if elastic else 1.10), 12.0 if elastic else 8.0))
    panic = _clamp(max(weak + 1.2, recent_tr * 1.25, 3.0 + 0.8 * is_demon + volume_bonus), weak + 0.8, panic_cap)
    return weak, panic, recent_tr, recent_range, len(tr), one_word_days


def _memory_for(symbol):
    context = {}
    try:
        patterns = json.loads((DATA_DIR / "pattern_library.json").read_text(encoding="utf-8"))
        context["patterns"] = {
            key: {field: record.get(field) for field in ("total_calls", "success_calls", "win_rate")}
            for key, record in patterns.items() if isinstance(record, dict)
            and _safe_float(record.get("total_calls")) >= 2 and _safe_float(record.get("win_rate"), None) is not None
        }
    except (OSError, ValueError, AttributeError):
        pass
    try:
        record = json.loads((DATA_DIR / "stock_memory.json").read_text(encoding="utf-8")).get(symbol)
        if isinstance(record, dict):
            context["stock"] = dict(record, last_calls=(record.get("last_calls") or [])[-3:])
    except (OSError, ValueError, AttributeError, TypeError):
        pass
    return context


def _validate_text_numbers(prose, observed_dates, volume_ratio, limit_up_count, bias_ma5):
    def validate_date(match):
        if tuple(map(int, re.findall(r"\d+", match[0]))) not in observed_dates:
            raise ReportValidationError("date is absent from the supplied daily bars")
        return ""

    def validate_metric(match):
        metric, literal, percent = match.groups()
        number = _safe_float(literal, None)
        if metric == "涨停次数":
            matched = not percent and len(literal) == 1 and literal in "0123456" and number == limit_up_count
        else:
            observed = volume_ratio if metric == "量比" else bias_ma5
            expected_percent = metric != "量比"
            places = len(literal.partition(".")[2])
            matched = (bool(percent) == expected_percent and observed is not None and number is not None
                       and number == round(observed, places))
        if matched:
            return ""
        raise ReportValidationError("market metric does not match the supplied data")

    prose = _OBSERVED_DATE.sub(validate_date, prose)
    prose = _OBSERVED_METRIC.sub(validate_metric, prose)
    if re.search(r"\d|[零〇一二三四五六七八九十百千万亿两]+(?:元|块(?:钱)?|个百分点)",
                 _CONTEXT_NUMBERS.sub("", prose)):
        raise ReportValidationError("unstructured numeric anchor")


def _render_text(value, refs, numeric_context):
    if not isinstance(value, str) or value.strip().upper() in {"", "N/A", "NA", "NONE", "NULL"}:
        raise ReportValidationError("missing report text")
    if not any(key.startswith("intraday_") for key in refs):
        value = _MISSING_INTRADAY.sub("缺少日内证据", value)
    prose = _ANCHOR_TOKEN.sub("…", value)
    if "{" in prose or "}" in prose:
        raise ReportValidationError("malformed anchor reference")
    _validate_text_numbers(prose, *numeric_context)
    if _INTRADAY_TERMS.search(prose):
        raise ReportValidationError("1H evidence must reference observations")
    try:
        return _ANCHOR_TOKEN.sub(lambda match: refs[match[1]], value.strip())
    except KeyError as exc:
        raise ReportValidationError("unknown anchor reference") from exc


class FusionStrategy:
    def __init__(self, request_timeout_sec=None, max_attempts=None):
        if request_timeout_sec is None:
            request_timeout_sec = _positive_int_config("STOCK_ANALYSIS_LLM_TIMEOUT_SEC", DEFAULT_STOCK_ANALYSIS_LLM_TIMEOUT_SEC)
        if max_attempts is None:
            max_attempts = _positive_int_config("STOCK_ANALYSIS_LLM_MAX_ATTEMPTS", DEFAULT_STOCK_ANALYSIS_LLM_MAX_ATTEMPTS)
        self.request_timeout_sec = float(request_timeout_sec)
        self.max_attempts = max(1, int(max_attempts))
        self.client = OpenAI(base_url=CFG.get("LLM_BASE_URL"), api_key=CFG.get("LLM_API_KEY"),
                             timeout=self.request_timeout_sec, max_retries=0)
        self.model = CFG.get("STOCK_ANALYSIS_LLM_MODEL") or CFG.get("LLM_MODEL")

    def _extract_json(self, text):
        if has_model_veto(text):
            return DEFENSE_FIELDS.copy()
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            match = re.search(r"\{.*\}", text, re.DOTALL)
            return json.loads(match[0]) if match else None

    _safe_float = staticmethod(_safe_float)

    @staticmethod
    def _get_price_limit_pct(symbol, name="", trade_date=None):
        return get_price_limit_pct(normalize_stock_code(symbol), normalize("NFKC", str(name or "")), trade_date)

    def _build_dynamic_thresholds(self, symbol, name, quant_data, history_csv):
        return self._build_plan(symbol, name, quant_data, history_csv)[0]

    def _build_plan(self, symbol, name, quant, history_csv):
        rows, day, previous_close, fallback_reason, observed_days = _read_history(history_csv)
        day = day or datetime.now(MARKET_TZ).date()
        next_day = day + timedelta(days=1)
        if is_supported_year(day.year):
            try:
                next_day = next_cn_trading_day(day)
            except CalendarYearUnsupported:
                pass
        board = self._get_price_limit_pct(symbol, name, next_day)
        price = max(0.0, _safe_float(quant.get("current_price")))
        tags = quant.get("semantic_tags") or {}
        turn_red = _safe_float(tags.get("turn_red_price"), previous_close or price)
        today_base = previous_close or (turn_red if turn_red > 0 else price)
        today = _price_band(today_base, self._get_price_limit_pct(symbol, name, day))
        tomorrow = _price_band(price, board)
        support = next((level for value in quant.get("support_levels") or []
                        if (level := _safe_float(value)) > 0), price * 0.95)
        defense_band = (tomorrow[0], max(tomorrow[0], round(price, 2)))
        stop = _safe_float(tags.get("stop_loss_price"), support)
        stop = stop if stop > 0 else support
        is_demon, is_impulse = bool(quant.get("is_demon")), bool(tags.get("is_impulse"))
        vol_today, vol_avg = (_safe_float(quant.get(key), 1.0) for key in ("volume_ratio", "volume_ratio_5d"))
        bonus = 0.4 if vol_today >= 1.8 or vol_avg >= 1.5 else 0.0
        if not fallback_reason and len(rows) < 3:
            fallback_reason = "insufficient_rows"
        elif price <= 0 and not fallback_reason:
            fallback_reason = "invalid_current_price"
        observations = None if fallback_reason else _gap_thresholds(rows, is_demon, is_impulse, bonus)
        if observations is None:
            fallback_reason = fallback_reason or "insufficient_valid_tr"
            observations = (3.0 + 0.3 * is_impulse, 5.5, 0.0, 0.0, 0, 0)
        weak, panic, recent_tr, recent_range, valid_days, one_word_days = observations
        used_fallback = bool(fallback_reason)

        buffer = _clamp(recent_tr * 0.18, 0.30, 1.20)
        reclaim_buffer = buffer
        if not used_fallback and 0 < turn_red <= price * 0.97:
            reclaim_buffer = _clamp(recent_tr * 0.10, 0.15, 0.60)
        resistance = next((level for value in quant.get("resistance_levels") or []
                           if (level := _safe_float(value)) > price), price)
        raw_reclaim = _safe_float(max(price, turn_red) * (1 + reclaim_buffer / 100), float_info.max)
        raw_breakout = _safe_float((price if used_fallback else resistance) * (1 + buffer / 100), float_info.max)
        capped = max(raw_reclaim, raw_breakout) > tomorrow[1] and price > 0
        thresholds = {
            "weak_open_pct": weak, "panic_gap_pct": panic,
            "reclaim_price": raw_reclaim, "breakout_confirm_price": raw_breakout, "stop_loss_price": stop,
            "support_price": _bound_price(support, defense_band),
            "resistance_price": _bound_price(resistance, tomorrow),
            "price_anchor_note": f"确认价已按次日涨停上限{tomorrow[1]}截断" if capped else "无",
            "_meta": {
                "recent_tr_pct": round(recent_tr, 2), "recent_range_pct": round(recent_range, 2),
                "valid_tr_days": valid_days, "one_word_days": one_word_days, "symbol": str(symbol or ""),
                "is_demon": is_demon, "is_impulse": is_impulse, "price_limit_pct": board,
                "vol_ratio_today": round(vol_today, 2), "vol_ratio_5d": round(vol_avg, 2),
                "used_fallback": used_fallback, "fallback_reason": fallback_reason, "price_anchor_capped": capped,
                "raw_reclaim_price": round(raw_reclaim, 2), "raw_breakout_confirm_price": round(raw_breakout, 2),
            },
        }
        return _clamp_thresholds(thresholds, price, board, tomorrow), today, tomorrow, day, observed_days

    def _build_prompt(self, symbol, name, day, quant, history_csv, concepts, sentiment, article, anchors, tech):
        vwap = quant.get("vwap_data") or {}
        data = {
            "name": name, "symbol": symbol, "date": day, "market_sentiment": sentiment, "source_concepts": concepts,
            "current_price": quant.get("current_price"), "is_demon": quant.get("is_demon"),
            "limit_up_count_6d": quant.get("limit_up_count_6d"), "is_shrink_drop": quant.get("is_shrink_drop"),
            "volume_ratio": quant.get("volume_ratio"), "bias_ma5": quant.get("bias_ma5"),
            "semantic_tags": {key: value for key, value in (quant.get("semantic_tags") or {}).items()
                              if key not in {"stop_loss_price", "turn_red_price"}},
            "vwap": {key: value for key, value in vwap.items() if key in {"role", "alignment"} or
                     (key.startswith("vwap") and isinstance(value, dict) and value.get("available"))},
            "historical_levels": {"support": quant.get("support_levels"), "resistance": quant.get("resistance_levels")},
            "anchors": anchors, "history_review": _memory_for(symbol),
        }
        if tech:
            data["1H_evidence"] = tech
        schema = dict.fromkeys(REPORT_TEXT_FIELDS, "文本")
        schema.update(
            trade_style="；".join(f"{decision} 对应 {' / '.join(styles)}" for decision, styles in STYLES.items()),
            final_decision=" / ".join(STYLES), confidence="0–100 整数",
            checklist=dict.fromkeys(CHECKLIST_KEYS, "insufficient"),
            scenarios=dict.fromkeys(SCENARIO_FIELDS, "文本"),
        )
        article = str(article or "").strip()
        return "\n\n".join((
            OUTPUT_GUIDANCE, "核对状态 " + " / ".join(CHECKLIST_SCORES),
            "JSON 结构 " + json.dumps(schema, ensure_ascii=False),
            "晚间解盘正文\n" + (article[:12000] + ("\n...[truncated]" if len(article) > 12000 else "") or "N/A"),
            "输入 " + json.dumps(data, ensure_ascii=False, default=str),
            f"日线 CSV\n{history_csv or ''}",
        ))

    def _normalize_result(self, result, thresholds, refs, today, tomorrow, price, numeric_context):
        decision = result.get("final_decision") if isinstance(result, dict) else None
        if not isinstance(decision, str) or decision.strip().upper() not in STYLES:
            raise ReportValidationError("invalid response object or decision")
        if not isinstance(result.get("scenarios"), dict):
            raise ReportValidationError("missing scenarios")
        source = result["scenarios"]
        normalized = {key: _render_text(result.get(key), refs, numeric_context) for key in REPORT_TEXT_FIELDS}
        next_refs = {key: value for key, value in refs.items() if not key.startswith("today_")}
        scenarios = {field: source.get(field, source.get(alias)) for field, alias in SCENARIO_FIELDS.items()}
        primary, circuit = scenarios["primary"], scenarios["circuit_breaker"]
        if not isinstance(primary, str) or not any(
            key in next_refs and not key.startswith("intraday_") for key in _ANCHOR_TOKEN.findall(primary)
        ):
            raise ReportValidationError("primary scenario requires a trigger anchor")
        if not isinstance(circuit, str) or "{stop_loss_price}" not in circuit:
            raise ReportValidationError("circuit breaker requires the calculated stop")
        normalized["scenarios"] = {
            field: _render_text(value, next_refs, numeric_context) for field, value in scenarios.items()
        }
        for key, band in (("", tomorrow), ("next_day_", tomorrow), ("today_", today)):
            for field in ANCHOR_FIELDS:
                full_key = key + field
                value = _safe_float(result.get(full_key), None)
                if value is None:
                    continue
                if field == "limit_up_price":
                    value = band[1]
                elif field == "limit_down_price":
                    value = band[0]
                elif field == "stop_loss_price":
                    if key != "today_" or band[0] < price:
                        normalized[full_key] = _stop_below_close(value, price, band)
                    continue
                elif field == "support_price":
                    value = min(value, price)
                normalized[full_key] = _bound_price(value, band)
        normalized.update(final_decision=result["final_decision"], trade_style=result.get("trade_style"),
                          checklist=result.get("checklist"), confidence=result.get("confidence"),
                          dynamic_thresholds=thresholds)
        final_thresholds = _clamp_thresholds(normalized["dynamic_thresholds"], price, thresholds["board_limit_pct"], tomorrow)
        normalized.update(dynamic_thresholds=final_thresholds, stop_loss_price=final_thresholds["stop_loss_price"])
        return normalize_trade_style(normalized)

    def analyze(self, symbol, name, quant_data, history_csv, news, source_concepts,
                market_sentiment="无", evening_article=""):
        thresholds, today, tomorrow, day, observed_days = self._build_plan(symbol, name, quant_data, history_csv)
        price = _safe_float(quant_data.get("current_price"))
        failed = dict.fromkeys(REPORT_TEXT_FIELDS, "N/A")
        failed.update(final_decision="ERROR", confidence=0, trade_style="N/A",
                      scenarios=dict.fromkeys(SCENARIO_FIELDS, "N/A"), dynamic_thresholds=thresholds,
                      stop_loss_price=thresholds["stop_loss_price"], reason="AI 分析未通过校验或超时")
        if price <= 0:
            return dict(failed, reason="缺少有效收盘价")
        anchors = {key: thresholds[key] for key in
                   ("reclaim_price", "breakout_confirm_price", "stop_loss_price", "support_price", "resistance_price")}
        anchors.update({
            "weak_open_pct": -thresholds["weak_open_pct"],
            "panic_gap_pct": -thresholds["panic_gap_pct"], "today_limit_up_price": today[1],
            "today_limit_down_price": today[0], "next_day_limit_up_price": tomorrow[1],
            "next_day_limit_down_price": tomorrow[0],
        })
        refs = {key: f"{value:.2f}%" if key.endswith("_pct") else format_price_anchor(value)
                for key, value in anchors.items()}
        tech = _technical_evidence(quant_data.get("technical_signals"))
        refs.update(tech)
        observed_dates = {(bar_day.month, bar_day.day) for bar_day in observed_days}
        observed_dates.update((bar_day.year, bar_day.month, bar_day.day) for bar_day in observed_days)
        numeric_context = (
            observed_dates, _safe_float(quant_data.get("volume_ratio"), None),
            _safe_float(quant_data.get("limit_up_count_6d"), None),
            _safe_float(quant_data.get("bias_ma5"), None),
        )
        prompt = self._build_prompt(symbol, name, day.isoformat(), quant_data, history_csv,
                                    source_concepts, market_sentiment, evening_article, anchors, tech)
        request_prompt = prompt
        for attempt in range(self.max_attempts):
            try:
                response = self.client.chat.completions.create(
                    model=self.model, messages=[{"role": "user", "content": request_prompt}], temperature=0.2,
                    **llm_completion_options(CFG, "STOCK_ANALYSIS_MAX_COMPLETION_TOKENS", 16000,
                                             effort_key="STOCK_ANALYSIS_LLM_REASONING_EFFORT"),
                )
                raw = self._extract_json(extract_chat_message_text(response))
                if is_defensive(raw):
                    return {**failed, **DEFENSE_FIELDS, "reason": "模型响应标记为禁评"}
                return self._normalize_result(raw, thresholds, refs, today, tomorrow, price, numeric_context)
            except Exception as exc:
                detail = str(exc) if isinstance(exc, ReportValidationError) else type(exc).__name__
                LOGGER.warning("Stock LLM attempt %d/%d failed: %s", attempt + 1, self.max_attempts, detail)
                if attempt + 1 < self.max_attempts:
                    if isinstance(exc, (ReportValidationError, json.JSONDecodeError)):
                        request_prompt = f"{prompt}\n\n{RETRY_GUIDANCE}"
                    time.sleep(2)
        return failed
