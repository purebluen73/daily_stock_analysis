"""A-share intraday simulation, with the existing optional MQ execution bridge."""

import logging
import random
import re
import time
from collections import defaultdict
from datetime import datetime, timedelta

from core import trading_calendar
from core.config_loader import load_runtime_config
from core.data_provider import SPOT_CACHE_MAX_AGE_SEC, get_provider
from core.llm_runtime import llm_completion_options
from core.price_limit import DEFAULT_LIMIT_TOLERANCE_PCT
from core.report_context_store import get_report_context_for_stock, load_report_context
from self_reflection import (
    BASE_DIR, DATA_DIR, MARKET_CLOSE_HOUR, _get_limit_pct, build_report_summary, call_llm_json, config_int,
    configure_logging, create_llm_client, finite_number, load_json, lock_data_directory, market_time,
    normalize_daily_history, normalize_market_date, report_fingerprint, save_json,
)
from utils.anti_spider import twin_dynamic_sleep

try:
    from core.herd_signal_loader import is_herd_active, load_herd_signal as _load_herd_signal_core
except Exception:
    def _load_herd_signal_core():
        return {}

    def is_herd_active(signal):
        return bool(isinstance(signal, dict) and signal.get("signal") not in {None, "", "WAIT"})


logger = logging.getLogger(__name__)
EVENING_STOCKS_PATH = BASE_DIR / "evening_review_stocks.json"
_TZ_SH = trading_calendar.MARKET_TZ
OPEN = 9 * 60 + 30
LUNCH = 11 * 60 + 30
RESUME = 13 * 60
CLOSE = MARKET_CLOSE_HOUR * 60
LATE = 14 * 60 + 30
_HERD_SIGNAL_CACHE = {}
_HERD_SIGNAL_CACHE_TS = 0.0
_HERD_SIGNAL_CACHE_TTL = 10.0


def _load_herd_signal():
    global _HERD_SIGNAL_CACHE, _HERD_SIGNAL_CACHE_TS
    now = time.time()
    if now - _HERD_SIGNAL_CACHE_TS < _HERD_SIGNAL_CACHE_TTL and _HERD_SIGNAL_CACHE:
        return _HERD_SIGNAL_CACHE
    _HERD_SIGNAL_CACHE = _load_herd_signal_core()
    _HERD_SIGNAL_CACHE_TS = now
    return _HERD_SIGNAL_CACHE


def _clock_minutes(now):
    return now.hour * 60 + now.minute


def is_trading_time(now=None):
    now = datetime.now(tz=_TZ_SH) if now is None else market_time(now)
    minute = _clock_minutes(now)
    return trading_calendar.is_cn_trading_day(now.date()) and (OPEN <= minute < LUNCH or RESUME <= minute < CLOSE)


def seconds_to_close(now=None):
    now = market_time(now)
    return max(0.0, (now.replace(hour=MARKET_CLOSE_HOUR, minute=0, second=0, microsecond=0) - now).total_seconds())


def get_polling_interval(evo_config, now=None):
    now = datetime.now(tz=_TZ_SH) if now is None else market_time(now)
    minute = _clock_minutes(now)
    settings = evo_config.get("sleep_settings", {})
    key, default = "base_interval", 300
    if OPEN <= minute <= OPEN + 30:
        key, default = "opening_interval", 180
    elif LATE <= minute < CLOSE:
        key, default = "closing_interval", 180
    interval = settings.get(key, default) + random.uniform(*settings.get("jitter_range", [2, 5]))
    return min(interval, seconds_to_close(now))


def _bool(value, default=False):
    if isinstance(value, bool):
        return value
    raw = str(value).strip().lower()
    if raw in {"true", "1", "yes", "on"}:
        return True
    return False if raw in {"false", "0", "no", "off", ""} else default


def _extract_codes(payload):
    codes = payload.get("codes") if isinstance(payload, dict) else payload
    return [str(code).strip() for code in codes if re.fullmatch(r"\d{6}", str(code).strip())] if isinstance(codes, list) else []


def _active_herd_for_awakening():
    enabled = str(load_runtime_config().get("HERD_AWAKENING_ENABLED", "true")).strip().lower()
    if enabled in {"1", "true", "yes", "on"}:
        signal = _load_herd_signal()
        if is_herd_active(signal):
            return signal
    return {}


def _herd_candidate(signal, code):
    return next((candidate for candidate in signal.get("layer2_candidates", [])
                 if isinstance(candidate, dict) and str(candidate.get("code", "")) == str(code)), {})


def _load_evening_intel(session):
    intel = load_json(EVENING_STOCKS_PATH, {})
    if not intel:
        return {}
    source = normalize_market_date(intel.get("source_date"))
    today = session.isoformat()
    if source == today and trading_calendar.is_cn_trading_day(session):
        return intel
    if source and source < today:
        try:
            previous = trading_calendar.prev_cn_trading_days(session, 1)[0]
            if source == previous.isoformat():
                return intel
        except trading_calendar.CalendarYearUnsupported:
            pass
    logger.warning("忽略日期不符的解盘候选: source_date=%s, session=%s", source, today)
    return {}


def get_watch_list(evening_intel=None):
    target = _extract_codes(load_json(BASE_DIR / "target_stocks.json", {}, alternate=list))
    if evening_intel is None:
        evening_intel = _load_evening_intel(market_time().date())
    evening = _extract_codes(evening_intel)
    legacy = _extract_codes((load_json(DATA_DIR / "market_sentiment.json", {}) or {}).get("hot_stocks"))
    herd = []
    try:
        signal = _active_herd_for_awakening()
        if str(signal.get("signal", "WAIT")) in {"ENTRY", "HOLD", "SWITCH", "EXIT_WARNING"}:
            herd = sorted(
                {str(code).strip() for code in signal.get("holding", []) if str(code).strip()} |
                {str(c.get("code", "")).strip() for c in signal.get("layer2_candidates", [])
                 if isinstance(c, dict) and str(c.get("code", "")).strip()}
            )
    except Exception as exc:
        logger.warning("[Herd] 监控池读取失败 (%s): %s", type(exc).__name__, exc)
    ordered = list(dict.fromkeys(target + evening + herd + legacy))
    if len(ordered) > 40:
        logger.warning("监控池 %d 只，按自选、解盘、抱团、旧热点顺序保留 40 只", len(ordered))
        return ordered[:40]
    return sorted(ordered)


def fetch_history_batch(codes, session, started_day_open):
    provider = get_provider()
    start = (session - timedelta(days=90)).isoformat()
    history = {}
    for code in codes:
        if not started_day_open():
            break
        try:
            result = provider.fetch_hist(code, start, session.isoformat())
            if result.ok:
                frame = normalize_daily_history(result.data)
                if not frame.empty and {"open", "high", "low", "close", "volume"} <= set(frame.columns):
                    history[code] = frame
            else:
                logger.warning("%s 历史行情失败: %s", code, result.error_code)
            if seconds_to_close() > 5:
                twin_dynamic_sleep("interval")
        except Exception as exc:
            logger.warning("%s 历史行情异常: %s", code, exc)
    return history


def _stock_concepts(context, code):
    recent = (context.get("evening_stock_concepts") or {}).get(code, "")
    known = (context.get("concept_db") or {}).get(code, [])
    parts = (recent.split("/") if isinstance(recent, str) else [])
    parts += known.split("/") if isinstance(known, str) else known if isinstance(known, list) else []
    return list(dict.fromkeys(str(item).strip() for item in parts if str(item).strip()))


def _concept_match(concepts, mainlines):
    return any(main in concept or concept in main for main in mainlines for concept in concepts)


def _build_pattern_warnings(library):
    warnings = []
    for key, entry in (library or {}).items():
        if key.startswith("__") or not isinstance(entry, dict):
            continue
        calls = config_int(entry.get("total_calls"), 0)
        rate = finite_number(entry.get("win_rate"))
        if calls < 2 or rate is None:
            continue
        grade = 0 if rate < 0.30 else 1 if rate < 0.50 else 2 if rate > 0.70 else None
        if grade is not None:
            label = ("⚠️强烈反对", "📊参考", "✅支持")[grade]
            warnings.append((grade, -calls, key, f"{label}: {key}({str(entry.get('description', key))[:30]}) {calls}次胜率{rate:.0%}"))
    return "\n".join(entry[-1] for entry in sorted(warnings)[:8])


def _threshold(config, rule, default, field="threshold"):
    return finite_number(config.get("awakening_rules", {}).get(rule, {}).get(field), default)


def _awakening_thresholds(config, minute, concept_match):
    modifiers = config.get("context_modifiers", {})
    attack = _threshold(config, "rule_1_volume_attack", 1.8)
    decay = _threshold(config, "rule_2_volume_decay", 0.5)
    surge = _threshold(config, "rule_3_surge", 3.0)
    crash = _threshold(config, "rule_4_crash", -3.0)
    if concept_match:
        bonus = modifiers.get("concept_match_bonus", {})
        attack = finite_number(bonus.get("vol_ratio_attack_override"), 1.3)
        decay = finite_number(bonus.get("vol_ratio_decay_override"), 0.7)
    if OPEN <= minute <= OPEN + 15:
        opening = modifiers.get("opening_auction_sensitivity", {})
        surge = finite_number(opening.get("surge_threshold_override"), 2.0)
        crash = finite_number(opening.get("crash_threshold_override"), -2.0)
    elif LATE <= minute < CLOSE:
        closing = modifiers.get("closing_sensitivity", {})
        surge = finite_number(closing.get("surge_threshold_override"), 1.5)
        crash = finite_number(closing.get("crash_threshold_override"), -1.5)
    return attack, decay, surge, crash


def check_awakening(code, name, vol_ratio, bias, pct_change, metrics, df_hist, evo_config, market_context, hot_concepts=None, now=None):
    try:
        signal = _active_herd_for_awakening()
        if str(signal.get("signal", "WAIT")) in {"ENTRY", "HOLD"} and str(code) in {
            str(item).strip() for item in signal.get("holding", []) if str(item).strip()
        }:
            score = int(_herd_candidate(signal, code).get("score", 0) or 0)
            return True, [f"抱团唤醒(score={score})"]
    except Exception:
        pass

    now = market_time(now)
    minute = _clock_minutes(now)
    opening = OPEN <= minute <= OPEN + 15
    mainlines = market_context.get("source_concepts") if hot_concepts is None else hot_concepts
    matching = _concept_match(_stock_concepts(market_context, code), mainlines or [])
    attack, decay, surge, crash = _awakening_thresholds(evo_config, minute, matching)

    triggers = []
    if len(df_hist) >= 6:
        recent = df_hist.tail(6)
        limits = recent["date"].map(lambda day: _get_limit_pct(code, name, day) - DEFAULT_LIMIT_TOLERANCE_PCT)
        boards = int(recent["pct_chg"].ge(limits).sum())
        if boards >= 4:
            triggers.append(f"👹妖股({boards}天涨停)")
    triggers.extend(message for triggered, message in (
        (vol_ratio >= attack, f"📈倍量攻击(量比{vol_ratio})"),
        (vol_ratio <= decay, f"📉严重缩量(量比{vol_ratio})"),
        (pct_change >= surge, f"🚀急拉({pct_change:.1f}%)"),
        (pct_change <= crash, f"💥急跌({pct_change:.1f}%)"),
    ) if triggered)
    price, previous = metrics["current_price"], finite_number(df_hist["close"].iloc[-1], 0)
    if previous > 0 and OPEN <= minute <= OPEN + 30:
        gap = (price / previous - 1) * 100
        if opening and abs(gap) >= _threshold(evo_config, "rule_5_gap_open", 2.0):
            triggers.append(f"⏫{'高开' if gap > 0 else '低开'}({gap:+.1f}%)")
        today_open = metrics.get("today_open", 0)
        opening_pct = (today_open / previous - 1) * 100
        weak_open = _threshold(evo_config, "rule_6_weak_to_strong", -1.0, "threshold_negative_open")
        if today_open > 0 and opening_pct <= weak_open and pct_change > 0:
            triggers.append(f"⚡弱转强(开{opening_pct:+.1f}%→现{pct_change:+.1f}%)")
    if abs(bias) >= _threshold(evo_config, "rule_7_bias_extreme", 5.0):
        triggers.append(f"📊乖离过大({'超买' if bias > 0 else '超卖'} {bias:+.1f}%)")
    if len(df_hist) >= 20:
        high = finite_number(df_hist["high"].tail(60).max(), 0)
        if high > 0:
            proximity = abs(price / high - 1) * 100
            if proximity <= _threshold(evo_config, "rule_8_resistance_test", 1.0, "threshold_pct"):
                triggers.append(f"🎯压力位试盘(距高点{proximity:.1f}%)")
    return bool(triggers), triggers


def _compute_breakout_score(vol_ratio, pct_change, minutes_elapsed, config):
    vr = finite_number(config.get("BREAKOUT_CONFIRM_VR"), 2.0)
    minutes = config_int(config.get("BREAKOUT_CONFIRM_MINUTES"), 10, minimum=0)
    threshold = config_int(config.get("BREAKOUT_CONFIRM_SCORE_THRESHOLD"), 2)
    checks = (vol_ratio >= vr, minutes_elapsed >= minutes, pct_change > 0)
    score = sum(checks)
    detail = " | ".join(f"{label}{'✓' if passed else '✗'}" for label, passed in zip(("量比", "时段", "涨幅"), checks))
    return {"score": score, "confirmed": score >= threshold, "detail": detail}


def _simulation_quotes(frame):
    """Index canonical spot quotes once per poll. 成交量 is already in lots."""
    import pandas as pd

    needed = {"代码", "最新价", "成交量", "涨跌幅"}
    if frame is None or not needed <= set(frame.columns):
        return {}
    quotes = frame.loc[:, ["代码", "最新价", "成交量", "涨跌幅"]].copy()
    quotes[["最新价", "成交量", "涨跌幅"]] = quotes[["最新价", "成交量", "涨跌幅"]].apply(pd.to_numeric, errors="coerce")
    quotes["名称"] = frame["名称"] if "名称" in frame else frame["代码"]
    quotes["今开"] = pd.to_numeric(frame["今开"], errors="coerce") if "今开" in frame else 0.0
    return quotes.drop_duplicates("代码", keep="first").set_index("代码").to_dict("index")


def _quote_metrics(analyzer, quote, history, now):
    price, volume, change = (finite_number(quote.get(key)) for key in ("最新价", "成交量", "涨跌幅"))
    if (price is None or price <= 0 or volume is None or volume < 0 or change is None
            or history is None or len(history) < 5):
        return None
    last_five = history.tail(5)
    if (any(finite_number(value, 0) <= 0 for value in last_five["close"])
            or any(finite_number(value, -1) < 0 for value in last_five["volume"])
            or last_five["volume"].sum() <= 0):
        return None
    today_open = finite_number(quote.get("今开"), 0.0)
    metrics = analyzer.calculate_realtime_metrics(history, {
        "current_price": price, "volume": volume, "time": now.strftime("%H:%M:%S"), "today_open": today_open,
    })
    metrics["today_open"] = today_open
    metrics["pct_change"] = change
    metrics["vol_ratio_reliable"] = metrics["minutes_elapsed"] >= 5
    if not metrics["vol_ratio_reliable"]:
        metrics["vol_ratio"] = 1.0
    return metrics


def _mq_float(value):
    # Keep the MQ caller's existing numeric defaults.
    try:
        return float(value)
    except (TypeError, ValueError, OverflowError):
        return 0.0


def _recent_days_from_hist(hist):
    if hist is None or hist.empty:
        return []
    changes = hist["pct_chg"].tail(3).map(_mq_float) if "pct_chg" in hist else [0.0] * min(3, len(hist))
    return [{"pct_chg": change, "vol_ratio": 1.0} for change in changes]


def _mq_quote_rows(frame):
    if frame is None or frame.empty or "代码" not in frame:
        return None
    codes = frame["代码"].astype(str).str.replace(r"^[a-zA-Z]+", "", regex=True).str.zfill(6)
    return frame.assign(代码=codes).drop_duplicates("代码", keep="last").set_index("代码")


def _build_rank_stock_data(stocks, realtime_df, history_cache):
    rows = _mq_quote_rows(realtime_df)
    if rows is None:
        return {}
    records = rows.reindex(stocks).to_dict("index")
    stock_data = {}
    for code in stocks:
        hist = history_cache.get(code)
        opened = code in rows.index
        row = records[code] if opened else {}
        price = _mq_float(row.get("最新价"))
        pct = _mq_float(row.get("涨跌幅"))
        avg = _mq_float(hist["volume"].tail(5).mean()) if hist is not None and len(hist) >= 5 and "volume" in hist else 0.0
        stock_data[code] = {
            "name": str(row.get("名称") or code), "suspended": price <= 0, "limit_down": pct <= -9.5,
            "opened": opened, "current_price": price, "pct_chg": pct, "recent_days": _recent_days_from_hist(hist),
            "vol_ratio": round(_mq_float(row.get("成交量")) / avg, 2) if opened and avg > 0 else 0.0,
        }
    return stock_data


def _extract_latest_prices(realtime_df, codes):
    from pandas.api.types import is_bool

    rows = _mq_quote_rows(realtime_df)
    if rows is None or "最新价" not in rows:
        return {}
    prices = rows["最新价"].reindex(list(codes))
    return {code: price for code, raw in prices.items()
            if not is_bool(raw) and (price := finite_number(raw, 0.0)) > 0}


INTRADAY_PROMPT = """结合方针、报告 R 与盘中证据给出模拟决策。
R 对齐与追高纠偏：BUY 引用确认价或触发条件及站稳证据，只写“量比放大/翻红/修复”不够。辨别压力冲高回落、单根脉冲和午后缩量急拉。追价风险写“已远离确认价/追高性价比不足”。
主线/情绪核心强确认再评估：主线核心及妖股、情绪龙、连板高度票有独立高度辨识度。出现连续站稳、封板带动分支扩散或午后容量锚走强时，不能只用“远离确认价/乖离过大”一票否决，可重新切到副剧本小仓 BUY。不能沿用早盘“首波探路不追”的理由全天 WAIT。
非主线杂毛（不含妖股/情绪龙/连板高度票）：普通非主线股只有在低位或回踩确认价附近满足确认时才降低乖离权重。高乖离、急拉、量比回落时继续 WAIT。
评估历史教训是否适用，优先于身份标签。引用强烈反对模式时写明模式键。WAIT 写出具体否决证据。只输出 JSON 对象，action 为 BUY/WAIT/SELL，reason 为简短依据，confidence 为 0–100 整数。"""

_CAUTIOUS_REPORT = ("WAIT", "HOLD", "压力测试", "反抽减仓", "反抽先减仓", "不追高", "站稳后再跟随", "站稳关键位")
_REPAIR_VOLUME_FLOOR = 1.2
_BREAKOUT_VETO_KEYWORDS = {
    "跌停", "炸板", "系统性", "崩盘", "资金撤", "大幅杀跌", "拉高出货", "出逃",
    "恐慧", "反转", "崩溃", "止损", "减仓", "避险", "做空", "利空",
    "limit down", "breakdown", "collapse", "dump", "panic", "reversal",
    "追高", "回落", "熔断", "跌回", "未站稳", "确认价", "量比回落",
}


def _report_is_cautious(report):
    scenarios = report.get("scenarios") or {}
    text = " ".join(str(value or "") for value in (
        report.get("final_decision"), report.get("reason"), scenarios.get("primary"),
    )).upper()
    return any(token in text for token in _CAUTIOUS_REPORT)


def _report_levels(report):
    levels = report.get("dynamic_thresholds") or {}
    return {key: value for key in ("reclaim_price", "breakout_confirm_price")
            if (value := finite_number(levels.get(key))) is not None and value > 0}


def _buy_follow_through_failed(metrics, levels, previous):
    if previous.get("simulated_decision") != "BUY":
        return False
    snapshot = previous.get("snapshot") or {}
    prior_price, prior_ratio = finite_number(snapshot.get("price"), 0), finite_number(snapshot.get("vol_ratio"), 0)
    ratio = metrics["vol_ratio"]
    lost_level = any(metrics["current_price"] < level <= prior_price for level in levels)
    volume_faded = metrics["vol_ratio_reliable"] and ratio <= _REPAIR_VOLUME_FLOOR and prior_ratio > ratio
    return lost_level or volume_faded


def _repair_veto(metrics, report, history, strong_core, near_limit, evo_config, *, surge_threshold=None):
    """Use same-session observations and typed report levels for buy eligibility."""
    price, ratio = metrics["current_price"], metrics["vol_ratio"]
    reliable = metrics["vol_ratio_reliable"]
    levels = _report_levels(report).values()
    previous = history[-1] if history else {}
    prior_price = finite_number((previous.get("snapshot") or {}).get("price"), 0)
    on_levels = [level for level in levels if price >= level]
    if _buy_follow_through_failed(metrics, levels, previous):
        return "前次 BUY 后跌回确认价或量比回落"

    cautious = _report_is_cautious(report)
    near_band = _threshold(evo_config, "rule_8_resistance_test", 1.0, "threshold_pct")
    near_level = bool(on_levels) and (price / max(on_levels) - 1) * 100 <= near_band + 1e-9
    high_bias = metrics["bias"] >= _threshold(evo_config, "rule_7_bias_extreme", 5.0)
    if surge_threshold is None:
        surge_threshold = _threshold(evo_config, "rule_3_surge", 3.0)
    surge = metrics["pct_change"] >= surge_threshold
    # A near-limit leader can be re-evaluated when its own report trigger is satisfied.
    strong_retest = strong_core and near_limit and reliable and ratio > _REPAIR_VOLUME_FLOOR and (bool(on_levels) or not levels)
    if (cautious or high_bias and surge) and not strong_core and not near_level:
        return "已远离确认价/追高性价比不足"
    follow_through = reliable and ratio > _REPAIR_VOLUME_FLOOR and any(prior_price >= level for level in on_levels)
    if cautious and not (follow_through or strong_retest):
        return "尚无确认价上的持续量价证据"
    if metrics["minutes_elapsed"] < 40 and surge and not (follow_through or strong_retest):
        return "早盘首波急拉尚无二次确认"
    return ""


def _intraday_response(payload):
    if not isinstance(payload, dict) or payload.get("action") not in ("BUY", "WAIT", "SELL"):
        return None
    reason, raw_confidence = payload.get("reason"), payload.get("confidence")
    confidence = finite_number(raw_confidence) if type(raw_confidence) in (int, float) else None
    if not isinstance(reason, str) or not reason.strip():
        return None
    if confidence is None or not 0 <= confidence <= 100 or not confidence.is_integer():
        return None
    return {"action": payload["action"], "reason": reason.strip(), "confidence": int(confidence)}


def _apply_intraday_discipline(result, *, identity, repair_veto, breakout_confirmed, pattern_warnings, config):
    if result is None:
        return {"action": "WAIT", "identity": identity, "reason": "LLM降级", "confidence": 0}
    result = {**result, "identity": identity}
    action, reason = result["action"], result["reason"]
    if repair_veto and action in {"BUY", "WAIT"}:
        return {**result, "action": "WAIT", "confidence": min(result["confidence"], 85),
                "reason": repair_veto if action == "BUY" else reason}
    substantive_veto = any(keyword in reason.lower() for keyword in _BREAKOUT_VETO_KEYWORDS)
    if action == "WAIT" and breakout_confirmed and not repair_veto and not substantive_veto:
        # Preserve the configured upgrade for a valid reply that has no concrete veto.
        if str(config.get("BREAKOUT_FORCE_UPGRADE", False)).strip().lower() in {"true", "1", "yes"}:
            result.update(action="BUY", _breakout_forced_upgrade=True)
        else:
            result["_breakout_veto_unsubstantiated"] = True
    if result["action"] == "BUY":
        if breakout_confirmed:
            result["confidence"] = max(55, result["confidence"])
        opposed = (line.removeprefix("⚠️强烈反对: ").partition("(")[0]
                   for line in pattern_warnings.splitlines() if line.startswith("⚠️强烈反对: "))
        if any(key and key in reason for key in opposed):
            result["confidence"] = min(40, result["confidence"])
    elif action == "WAIT" and not substantive_veto:
        result["confidence"] = min(85, max(60, result["confidence"]))
    return result


def _herd_prompt_label(code):
    try:
        signal = _load_herd_signal()
        holding = {str(item).strip() for item in signal.get("holding", []) if str(item).strip()} if is_herd_active(signal) else set()
        if str(code) in holding:
            candidate = _herd_candidate(signal, code)
            uni = signal.get("uniqueness", {})
            uni = uni if isinstance(uni, dict) else {}
            ratio = "N/A" if uni.get("ratio") is None else f"{float(uni['ratio']):.2f}"
            return (
                f"量化抱团: signal={signal.get('signal', 'WAIT')} score={int(candidate.get('score', 0) or 0)} "
                f"amount={float(candidate.get('turnover_amount', 0) or 0):.1f}亿 "
                f"tr={float(candidate.get('turnover_rate', 0) or 0):.1f}% vr={float(candidate.get('volume_ratio', 0) or 0):.1f} "
                f"uni={uni.get('status', 'N/A')} ratio={ratio}"
            )
    except Exception:
        pass
    return ""


def llm_intraday_think(client, model, context, metrics, memory, code, name, history, bundle, patterns, config, evo_config, now, remaining):
    concepts = _stock_concepts(context, code)
    mainline = _concept_match(concepts, context.get("source_concepts", []))
    listed = code in context.get("evening_codes", [])
    if mainline:
        identity = "🐲钦定真龙" if listed else "🦖风口边缘"
    else:
        identity = "🦖解盘跟踪" if listed else "🦖概念观察" if concepts else "🐛跟风杂毛"
    report = bundle.get("selected") or {}
    strong_core = (mainline or listed or bool(report.get("is_demon"))
                   or config_int(report.get("limit_up_count_6d"), 0) >= 2
                   or any(trigger.startswith("👹妖股") for trigger in metrics["triggers"]))
    near_limit = metrics["pct_change"] >= _get_limit_pct(code, name, now.date()) - DEFAULT_LIMIT_TOLERANCE_PCT
    attack, decay, surge, crash = _awakening_thresholds(evo_config, _clock_minutes(now), mainline)
    veto = _repair_veto(metrics, report, history, strong_core, near_limit, evo_config, surge_threshold=surge)
    breakout = metrics["breakout"]
    observations = [{key: row.get(key) for key in ("timestamp", "simulated_decision", "confidence", "snapshot", "llm_reason")}
                    for row in history[-3:]]
    prompt = "\n".join((
        INTRADAY_PROMPT, f"{name}({code}) {identity} | 概念 {'/'.join(concepts[:3])} | {now:%H:%M:%S}",
        f"方针 {context.get('battle_plan') or '无'} | 风口 {'/'.join(context.get('source_concepts') or [])}",
        _herd_prompt_label(code),
        f"盘口 现价={metrics['current_price']} 量比={metrics['vol_ratio']} 乖离={metrics['bias']}% 已交易={metrics['minutes_elapsed']}分钟",
        f"唤醒阈值 量比≥{attack:g}/≤{decay:g} 涨跌幅≥{surge:g}%/≤{crash:g}%",
        f"确认评分 {breakout['score']}/3 {'CONFIRMED' if breakout['confirmed'] else 'UNCONFIRMED'} {breakout['detail']}",
        f"追高过滤: {veto or '通过'}", f"R:\n{build_report_summary(bundle)}\n报告确认价 {_report_levels(report)}",
        f"最新教训 {(memory.get('trap_history') or [])[-2:]}",
        f"历史判断 {observations}", f"个股标签 {memory.get('tags', [])}，历史记录 {memory.get('last_calls', [])}", patterns,
    ))
    result = call_llm_json(
        client, model, prompt, _intraday_response,
        options=llm_completion_options(config, "EVOLUTION_MAX_COMPLETION_TOKENS", 8000, timeout=180),
        temperature=0.2, attempts=2, retry_delay=0.5, label=f"盘中模拟 {code}", remaining=remaining,
    )
    return _apply_intraday_discipline(result, identity=identity, repair_veto=veto,
                                      breakout_confirmed=breakout["confirmed"], pattern_warnings=patterns, config=config)


def _simulation_record(now, code, name, metrics, triggers, context, bundle, decision, rank_result):
    report = bundle.get("selected") or {}
    scenarios = report.get("scenarios") or {}
    rank_result = rank_result if isinstance(rank_result, dict) else {}
    selected = next((candidate for candidate in rank_result.get("buy_candidates", [])
                     if isinstance(candidate, dict) and str(candidate.get("code", "")) == code), {})
    try:
        rank = int(selected["rank"]) if selected.get("rank") is not None else None
    except (ValueError, TypeError, OverflowError):
        rank = None
    return {
        "timestamp": now.strftime("%Y-%m-%d %H:%M:%S"), "code": code, "name": name, "triggers": triggers,
        "context_fingerprint": {
            "sentiment": context["sentiment"], "temperature": context["temperature"],
            "battle_plan": context["battle_plan"][:120], "identity": decision["identity"],
            "source_concepts": context["source_concepts"],
        },
        "report_context_fingerprint": {
            **report_fingerprint(bundle), "final_decision": report.get("final_decision", ""),
            "trade_style": report.get("trade_style", ""),
            **{key: scenarios.get(key, "") for key in ("primary", "secondary", "circuit_breaker")},
        },
        "snapshot": {
            "price": metrics["current_price"], "vol_ratio": metrics["vol_ratio"],
            "vol_ratio_raw": metrics.get("vol_ratio_raw", metrics["vol_ratio"]),
            "vol_ratio_reliable": metrics["vol_ratio_reliable"], "ma_bias": metrics["bias"],
            "pct_change": metrics["pct_change"], "today_open": metrics["today_open"],
        },
        "simulated_decision": decision["action"], "llm_reason": decision["reason"], "confidence": decision["confidence"],
        "mq_selected": bool(selected), "mq_rank": rank, "mq_cycle_id": rank_result.get("cycle_id", ""),
    }


def _start_mq(config, client, model, before_close):
    if not _bool(config.get("MQ_ENABLED", False)) or not before_close():
        return None, None
    try:
        from core.myquant_bridge import MyQuantBridge
        from core.mq_signal_handler import MQSignalHandler
        from core.mq_stock_ranker import MQStockRanker

        bridge = MyQuantBridge(config)
        handler = MQSignalHandler(config, bridge)
        handler.load_state()
        if not before_close():
            return None, None
        reconciliation = handler.reconcile()
        ranker = MQStockRanker(config, client, model)
        logger.info("MQ 初始化完成: reconcile=%s intended=%d", reconciliation, len(handler.intended_positions))
        return handler, ranker
    except Exception:
        logger.exception("MQ 执行链不可用，降级为仅模拟")
        return None, None


def _update_mq_ranks(handler, ranker, ranks_done, current_rank, now, can_act, stocks, frame, history, context):
    stock_data = None
    for rank_id, minute in (("open", OPEN + 1), ("pm", RESUME + 5)):
        if rank_id in ranks_done or _clock_minutes(now) < minute or not can_act():
            continue
        try:
            rank_context = f"battle_plan={context['battle_plan']}\nsource_concepts={','.join(context['source_concepts']) or 'none'}"
            if stock_data is None:
                instruments = list(dict.fromkeys([*stocks, *handler.intended_positions]))
                stock_data = _build_rank_stock_data(instruments, frame, history)
            stock_memory = load_json(DATA_DIR / "stock_memory.json", {}) or {}
            if not can_act():
                break
            ranked = ranker.rank(
                stocks, stock_data, handler.intended_positions,
                stock_memory, rank_context, cycle_id=rank_id,
            )
            if not can_act():
                break
            current_rank = ranked
            ranks_done.add(rank_id)
            if current_rank:
                priced = _extract_latest_prices(frame, handler.intended_positions)
                assessments = [row for row in current_rank.get("hold_assessments", []) if row.get("code") in priced]
                if not can_act():
                    break
                current_rank = current_rank | {"hold_assessments": assessments}
                handler.process_hold_assessments(current_rank)
                logger.info("[MQ] %s rank ready: buy=%d hold=%d", rank_id, len(current_rank.get("buy_candidates", [])),
                            len(current_rank.get("hold_assessments", [])))
        except Exception:
            logger.exception("[MQ] rank pipeline failed")
            break
    return current_rank


def run_daemon():
    configure_logging("evolution.log")
    now = market_time()
    session = now.date()

    def before_close():
        current = market_time()
        return current.date() == session and _clock_minutes(current) < CLOSE

    def can_act():
        current = market_time()
        return current.date() == session and is_trading_time(current)

    def remaining():
        current = market_time()
        if current.date() != session or not is_trading_time(current):
            return 0
        until = current.replace(hour=11, minute=30, second=0, microsecond=0)
        return (until - current).total_seconds() if _clock_minutes(current) < LUNCH else seconds_to_close(current)

    if not trading_calendar.is_cn_trading_day(session) or not before_close():
        logger.info("盘中模拟已在收盘边界外")
        return
    from concept_db import load_concept_db
    from stock_analyzer import StockTrendAnalyzer

    config = load_runtime_config()
    settings = load_json(DATA_DIR / "evolution_config.json", {}) or {}
    try:
        client = create_llm_client(config)
    except Exception:
        logger.exception("LLM 客户端初始化失败")
        return
    model = config.get("EVOLUTION_LLM_MODEL", "gpt-5.6-luna")
    try:
        handler, ranker = _start_mq(config, client, model, before_close)
        if seconds_to_close() > 30:
            twin_dynamic_sleep("start")
        intel = _load_evening_intel(session)
        battle_plan = str(intel.get("market_sentiment") or "").strip()
        context = {
            "sentiment": battle_plan or "未知", "temperature": "未知", "battle_plan": battle_plan,
            "source_concepts": intel.get("source_concepts") or [], "evening_stock_concepts": intel.get("stock_concepts") or {},
            "evening_codes": _extract_codes(intel), "concept_db": load_concept_db() or {},
        }
        reports = load_report_context() if config.get("ENABLE_REPORT_CONTEXT_FOR_INTRADAY", True) else {}
        stocks = get_watch_list(intel)
        if not stocks:
            logger.warning("盘中监控池为空")
            return
        history = fetch_history_batch(stocks, session, before_close)
        previous = {code: frame.loc[frame["date"] < session.isoformat()] for code, frame in history.items()}
        _run_cycles(client.with_options(max_retries=0), model, settings, config, context, reports, stocks, history, previous,
                    StockTrendAnalyzer(), handler, ranker, can_act, before_close, remaining)
    finally:
        client.close()


def _finish_mq_cycle(handler, frame, can_act, can_use_mq_quotes):
    try:
        prices = _extract_latest_prices(frame, handler.intended_positions) if can_use_mq_quotes() else {}
        if can_act():
            exited = handler.check_auto_exit(
                lambda codes: {code: prices[code] for code in codes if code in prices} if can_use_mq_quotes() else {},
            )
            if exited:
                logger.info("[MQ] auto_exit triggered: %s", [item.get("code") for item in exited])
        if can_act():
            handler.flush_pending_signals(quote_check=lambda code: code in prices and can_use_mq_quotes())
    except Exception:
        logger.exception("[MQ] end-of-cycle sync failed")


def _run_cycles(client, model, settings, config, context, reports, stocks, history, previous,
                analyzer, handler, ranker, can_act, before_close, remaining):
    rank_result, ranks_done = None, set()
    cooldowns, decisions = defaultdict(dict), defaultdict(list)
    cycle, total_awakened = 0, 0
    while before_close():
        if not can_act():
            time.sleep(min(60, seconds_to_close()))
            continue
        cycle += 1
        quote_started = market_time()
        try:
            result = get_provider().get_spot_snapshot()
            frame = result.data if result.ok else None
        except Exception:
            logger.exception("实时行情获取失败")
            frame = None
        if not can_act():
            continue
        if frame is None or frame.empty:
            if handler:
                _finish_mq_cycle(handler, None, can_act, lambda: False)
            time.sleep(min(60, seconds_to_close()))
            continue
        now = market_time()

        def can_use_mq_quotes():
            if (not can_act() or result.stale or result.provider != "sina"
                    or result.granularity != "realtime"):
                return False
            checked = market_time()
            age = (checked - quote_started).total_seconds()
            return checked.date() == quote_started.date() and 0 <= age < SPOT_CACHE_MAX_AGE_SEC

        if handler and ranker and can_use_mq_quotes():
            rank_result = _update_mq_ranks(handler, ranker, ranks_done, rank_result, now, can_use_mq_quotes,
                                           stocks, frame, history, context)
        if handler and can_act():
            try:
                signal = _load_herd_signal()
                if can_act():
                    actions = handler.process_herd_signal(signal)
                    if actions:
                        logger.info("[Herd] intents: %s", " | ".join(actions))
            except Exception:
                logger.exception("[Herd] process failed")

        quotes = {} if result.stale else _simulation_quotes(frame)
        matched_quotes = evaluated_stocks = awakened = 0
        library = load_json(DATA_DIR / "pattern_library.json", {})
        patterns = _build_pattern_warnings(library)
        memories = load_json(DATA_DIR / "stock_memory.json", {}) or {}
        for code in stocks:
            if not can_act():
                break
            quote = quotes.get(code)
            if quote is None:
                continue
            matched_quotes += 1
            try:
                now = market_time()
                metrics = _quote_metrics(analyzer, quote, previous.get(code), now)
                if metrics is None:
                    continue
                evaluated_stocks += 1
                name = str(quote["名称"])
                _, triggers = check_awakening(
                    code, name, metrics["vol_ratio"], metrics["bias"], metrics["pct_change"], metrics,
                    previous[code], settings, context, context["source_concepts"], now,
                )
                observed = decisions[code]
                bundle = get_report_context_for_stock(reports, code, today=now.date()) if triggers or observed else {}
                if observed and _buy_follow_through_failed(metrics, _report_levels(bundle.get("selected") or {}).values(), observed[-1]):
                    triggers.append("⚠️买入确认失效")
                active = []
                for trigger in triggers:
                    rule = trigger.partition("(")[0].strip()
                    prior = cooldowns[code].get(rule)
                    if prior is None or (now - prior).total_seconds() >= 3600:
                        cooldowns[code][rule] = now
                        active.append(trigger)
                if not active or not can_act():
                    continue
                awakened += 1
                metrics["triggers"] = active
                metrics["breakout"] = _compute_breakout_score(
                    metrics["vol_ratio"], metrics["pct_change"], metrics["minutes_elapsed"], config,
                )
                memory = memories.get(code) or {}
                decision = llm_intraday_think(client, model, context, metrics, memory, code, name,
                                              observed, bundle, patterns, config, settings, now, remaining)
                if not can_act():
                    break
                if handler and can_use_mq_quotes():
                    try:
                        changed = handler.process_signal(
                            code=code, action=decision["action"], confidence=decision["confidence"],
                            current_price=metrics["current_price"], rank_result=rank_result if isinstance(rank_result, dict) else None,
                        )
                        if changed:
                            logger.info("[MQ] signal applied: %s action=%s conf=%d", code, decision["action"], decision["confidence"])
                    except Exception:
                        logger.exception("[MQ] process_signal failed (%s)", code)
                if not can_act():
                    break
                record = _simulation_record(now, code, name, metrics, active, context, bundle, decision, rank_result)
                simulation_path = DATA_DIR / "intraday_simulation.json"
                with lock_data_directory(DATA_DIR):
                    if not can_act():
                        break
                    simulations = load_json(simulation_path, [])
                    if simulations is not None:
                        save_json(simulation_path, [*simulations, record])
                observed.append(record)
                logger.info("%s %s 模拟=%s | %s", code, name, decision["action"], decision["reason"])
                if remaining() > 5:
                    twin_dynamic_sleep("interval")
            except Exception:
                logger.exception("处理 %s 失败", code)

        if handler and can_act():
            _finish_mq_cycle(handler, frame, can_act, can_use_mq_quotes)
        total_awakened += awakened
        logger.info("轮询 #%d: %d 只监控, %d 只行情匹配, %d 只完成计算, %d 只唤醒",
                    cycle, len(stocks), matched_quotes, evaluated_stocks, awakened)
        if not before_close():
            break
        time.sleep(get_polling_interval(settings))
    logger.info("Evolution Daemon 退出 | 轮询 %d 次, 唤醒 %d 次", cycle, total_awakened)


if __name__ == "__main__":
    run_daemon()
