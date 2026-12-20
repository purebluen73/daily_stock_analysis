"""A-share intraday simulation, with the existing optional MQ execution bridge."""

import logging
import random
import time
from collections import defaultdict
from datetime import datetime, timedelta

from pandas.api.types import is_bool

from core import trading_calendar
from core.config_loader import load_runtime_config
from core.daemon_pit import PITCutoff, PITSource, SpotClocks, observation_second, visible_at
from core.data_provider import DataErrorCode, SPOT_CACHE_MAX_AGE_SEC, get_provider
from core.evening_stock_policy import BuyPolicy
from core.evening_stock_source import evening_buy_policy, evening_stock_codes
from core.herd_signal_loader import is_herd_active, load_herd_signal
from core.llm_runtime import llm_completion_options
from core.price_limit import DEFAULT_LIMIT_TOLERANCE_PCT
from core.report_context_store import REPORT_CONTEXT_PATH, get_report_context_for_stock
from core.run_quality import DEFENSE_FIELDS, DEGRADED_DEFENSE, is_defensive
from core.stock_lists import parse_stock_list, stock_code
from self_reflection import (
    BASE_DIR, DATA_DIR, MARKET_CLOSE_HOUR, _get_limit_pct, build_report_summary, call_llm_json, config_int,
    configure_logging, create_llm_client, finite_number, load_json, lock_data_directory, market_time,
    normalize_daily_history, normalize_market_date, report_fingerprint, save_json,
)
from utils.anti_spider import twin_dynamic_sleep

logger = logging.getLogger(__name__)
EVENING_STOCKS_PATH = BASE_DIR / "evening_review_stocks.json"
_TZ_SH = trading_calendar.MARKET_TZ
OPEN = 9 * 60 + 30
LUNCH = 11 * 60 + 30
RESUME = 13 * 60
CLOSE = MARKET_CLOSE_HOUR * 60
LATE = 14 * 60 + 30


def _load_herd_signal(now=None):
    return load_herd_signal(cutoff=PITCutoff(market_time() if now is None else now))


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
    parsed = parse_stock_list(payload.get("codes") if isinstance(payload, dict) else payload)
    return list(parsed.codes) if parsed.valid else []


def _active_herd_for_awakening(now, config=None, signal=None):
    config = load_runtime_config() if config is None else config
    if _bool(config.get("HERD_AWAKENING_ENABLED", True)):
        signal = _load_herd_signal(now) if signal is None else signal
        if is_herd_active(signal):
            return signal
    return {}


def _herd_candidate(signal, code):
    return next((candidate for field in ("layer2_candidates", "holding_quotes") for candidate in signal.get(field, [])
                 if isinstance(candidate, dict) and str(candidate.get("code", "")) == str(code)), {})


def _load_evening_intel(now, intel=None):
    if intel is None:
        intel = load_json(EVENING_STOCKS_PATH, {})
    if not isinstance(intel, dict):
        return {"no_buy_policy_complete": False}
    if not intel:
        return {}
    if visible_at(PITSource.EVENING, intel, PITCutoff(now)):
        return intel
    logger.warning("忽略未在观察截止时可用的解盘候选: session=%s", now.date())
    return {}


def get_watch_list(evening_intel=None):
    now = market_time().astimezone(_TZ_SH)
    return _watch_list(_load_evening_intel(now, evening_intel), now)


def _watch_list(evening_intel, now):
    target = _extract_codes(load_json(BASE_DIR / "target_stocks.json", {}, alternate=list))
    listed = evening_stock_codes(evening_intel)
    evening = list(listed.codes) if listed.valid and not is_defensive(evening_intel) else []
    sentiment = load_json(DATA_DIR / "market_sentiment.json", {}) or {}
    legacy = []
    if sentiment.get("hot_stocks") and not is_defensive(sentiment):
        if visible_at(PITSource.HOTSPOTS, sentiment, PITCutoff(now)):
            legacy = _extract_codes(sentiment["hot_stocks"])
        else:
            logger.warning("忽略日期不符的旧热点: date=%s, session=%s", sentiment.get("date"), now.date())
    herd = []
    try:
        signal = _active_herd_for_awakening(now)
        if signal.get("signal") in {"ENTRY", "HOLD", "SWITCH", "EXIT_WARNING"}:
            herd = sorted(set(signal["holding"]) | {row["code"] for row in signal["layer2_candidates"]})
    except Exception as exc:
        logger.warning("[Herd] 监控池读取失败 (%s): %s", type(exc).__name__, exc)
    ordered = list(dict.fromkeys(target + evening + herd + legacy))
    if len(ordered) > 40:
        logger.warning("监控池 %d 只，按自选、解盘、抱团、旧热点顺序保留 40 只", len(ordered))
        return ordered[:40]
    return sorted(ordered)


def fetch_history_batch(codes, cutoff, started_day_open):
    provider = get_provider()
    session = cutoff.at.date()
    start = (session - timedelta(days=90)).isoformat()
    end = trading_calendar.prev_cn_trading_days(session, 1)[0].isoformat()
    history = {}
    for code in codes:
        if not started_day_open():
            break
        try:
            result = provider.fetch_hist(code, start, end)
            if result.ok and result.data is not None:
                frame = result.data.rename(columns={"日期": "date"})
                if "date" in frame:
                    known = {
                        label for label in frame["date"].unique()
                        if (day := normalize_market_date(label)) and day <= end
                        and visible_at(PITSource.DAILY_BAR, day, cutoff)
                    }
                    prior = normalize_daily_history(frame.loc[frame["date"].isin(known)])
                    if not prior.empty and {"open", "high", "low", "close", "volume"} <= set(prior.columns):
                        history[code] = prior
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


def _known_feedback(entries, field, cutoff):
    known = {}
    for key, entry in (entries or {}).items():
        if not isinstance(entry, dict) or not visible_at(PITSource.FEEDBACK, entry.get("last_updated"), cutoff):
            continue
        samples = entry.get(field, [])
        if isinstance(samples, list) and all(
            isinstance(sample, dict) and visible_at(PITSource.FEEDBACK, sample.get("date"), cutoff)
            for sample in samples
        ):
            known[key] = entry
    return known


def load_report_context():
    return load_json(REPORT_CONTEXT_PATH, {}) or {}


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


def check_awakening(code, name, vol_ratio, bias, pct_change, metrics, df_hist, evo_config, market_context, hot_concepts=None,
                    now=None, *, herd=None):
    now = market_time(now)
    try:
        signal = _active_herd_for_awakening(now) if herd is None else herd
        if is_herd_active(signal) and signal.get("signal") in {"ENTRY", "HOLD"} and code in signal.get("holding", []):
            if (score := finite_number(_herd_candidate(signal, code).get("score"))) is not None:
                return True, [f"抱团唤醒(score={score:g})"]
    except Exception:
        pass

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
    quotes["代码"] = quotes["代码"].map(stock_code)
    quotes["最新价"] = quotes["最新价"].map(_quote_price)
    quotes[["成交量", "涨跌幅"]] = quotes[["成交量", "涨跌幅"]].apply(pd.to_numeric, errors="coerce")
    quotes["名称"] = frame["名称"] if "名称" in frame else frame["代码"]
    quotes["今开"] = pd.to_numeric(frame["今开"], errors="coerce") if "今开" in frame else 0.0
    return (quotes.loc[quotes["代码"] != ""].drop_duplicates("代码", keep="first")
            .dropna(subset=["最新价"]).set_index("代码").to_dict("index"))


def _quote_metrics(analyzer, quote, history, now):
    price = _quote_price(quote.get("最新价"))
    volume, change = (finite_number(quote.get(key)) for key in ("成交量", "涨跌幅"))
    if (price is None or volume is None or volume < 0 or change is None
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


def _quote_price(value):
    if not is_bool(value) and (price := finite_number(value, 0.0)) > 0:
        return price
    return None


def _recent_days_from_hist(hist):
    if hist is None or hist.empty:
        return []
    changes = ([finite_number(value, 0.0) for value in hist["pct_chg"].tail(3)]
               if "pct_chg" in hist else [0.0] * min(3, len(hist)))
    return [{"pct_chg": change, "vol_ratio": 1.0} for change in changes]


def _mq_quote_rows(frame):
    if frame is None or frame.empty or "代码" not in frame:
        return None
    codes = frame["代码"].map(stock_code)
    return frame.loc[codes != ""].assign(代码=codes).drop_duplicates("代码", keep="last").set_index("代码")


def _build_rank_stock_data(stocks, realtime_df, history_cache, no_buy_codes=()):
    policy = no_buy_codes if isinstance(no_buy_codes, BuyPolicy) else BuyPolicy(frozenset(no_buy_codes))
    rows = _mq_quote_rows(realtime_df)
    records = rows.reindex(stocks).to_dict("index") if rows is not None else {}
    stock_data = {}
    for code in stocks:
        hist = history_cache.get(code)
        opened = rows is not None and code in rows.index
        row = records[code] if opened else {}
        price = _quote_price(row.get("最新价"))
        pct = finite_number(row.get("涨跌幅"), 0.0)
        avg = (finite_number(hist["volume"].tail(5).mean(), 0.0)
               if hist is not None and len(hist) >= 5 and "volume" in hist else 0.0)
        stock_data[code] = {
            "name": str(row.get("名称") or code), "suspended": price is None, "limit_down": pct <= -9.5,
            "opened": opened, "current_price": price, "pct_chg": pct, "recent_days": _recent_days_from_hist(hist),
            "vol_ratio": round(finite_number(row.get("成交量"), 0.0) / avg, 2) if opened and avg > 0 else 0.0,
            "no_buy": not policy.permits(code),
        }
    return stock_data


def _extract_latest_prices(realtime_df, codes):
    rows = _mq_quote_rows(realtime_df)
    if rows is None or "最新价" not in rows:
        return {}
    prices = rows["最新价"].reindex(list(codes))
    return {code: price for code, raw in prices.items() if (price := _quote_price(raw)) is not None}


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
    if is_defensive(payload):
        return DEFENSE_FIELDS.copy()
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
    if result is None or is_defensive(result):
        return {**DEFENSE_FIELDS, "action": "WAIT", "identity": identity, "reason": "LLM降级", "confidence": 0}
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


def _herd_prompt_label(code, now, herd):
    def metric(value, spec, unit=""):
        number = finite_number(value)
        return "N/A" if number is None else f"{number:{spec}}{unit}"

    try:
        signal = _load_herd_signal(now) if herd is None else herd
        if reason := signal.get("meta", {}).get("excluded_candidates", {}).get(code):
            return f"量化抱团: 候选不可用（{reason}）"
        if is_herd_active(signal) and code in signal.get("holding", []):
            candidate = _herd_candidate(signal, code)
            uni = signal.get("uniqueness", {})
            uni = uni if isinstance(uni, dict) else {}
            return (
                f"量化抱团: signal={signal['signal']} score={metric(candidate.get('score'), 'g')} "
                f"amount={metric(candidate.get('turnover_amount'), '.1f', '亿')} "
                f"tr={metric(candidate.get('turnover_rate'), '.1f', '%')} vr={metric(candidate.get('volume_ratio'), '.1f')} "
                f"uni={uni.get('status') or 'N/A'} ratio={metric(uni.get('ratio'), '.2f')}"
            )
    except Exception:
        pass
    return ""


def llm_intraday_think(client, model, context, metrics, memory, code, name, history, bundle, patterns, config, evo_config,
                      now, remaining, *, herd=None):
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
        _herd_prompt_label(code, now, herd),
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
        **(DEFENSE_FIELDS if is_defensive(context, report, decision) else {}),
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


def _observation_key(record):
    if not isinstance(record, dict):
        return None
    code = stock_code(record.get("code"))
    instant = observation_second(record.get("timestamp"))
    return (code, instant) if code and instant is not None else None


def _insert_simulation(path, record, can_act):
    """Insert one observation per security and market second in the shared JSON store."""
    key = _observation_key(record)
    if key is None or is_defensive(record):
        return False
    with lock_data_directory(path.parent):
        if not can_act():
            return False
        simulations = load_json(path, [])
        if simulations is None or any(_observation_key(row) == key for row in simulations):
            return False
        save_json(path, [*simulations, record])
        return True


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
    cutoff = PITCutoff(now)
    for rank_id, minute in (("open", OPEN + 1), ("pm", RESUME + 5)):
        if rank_id in ranks_done or _clock_minutes(now) < minute or not can_act():
            continue
        try:
            rank_context = f"battle_plan={context['battle_plan']}\nsource_concepts={','.join(context['source_concepts']) or 'none'}"
            if stock_data is None:
                instruments = list(dict.fromkeys([*stocks, *handler.intended_positions]))
                stock_data = _build_rank_stock_data(instruments, frame, history, context.get("buy_policy", BuyPolicy()))
            stock_memory = _known_feedback(load_json(DATA_DIR / "stock_memory.json", {}), "last_calls", cutoff)
            if not can_act():
                break
            ranked = ranker.rank(
                stocks, stock_data, handler.intended_positions,
                stock_memory, rank_context, cycle_id=rank_id, cutoff=cutoff,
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

    if seconds_to_close() > 30:
        twin_dynamic_sleep("start")
    now = market_time().astimezone(_TZ_SH)
    if now.date() != session or _clock_minutes(now) >= CLOSE:
        return
    cutoff = PITCutoff(now)
    intel = _load_evening_intel(now)
    if is_defensive(intel):
        logger.info("RUN_QUALITY=%s | 仓位 0%%", DEGRADED_DEFENSE)
        return
    config = load_runtime_config()
    settings = load_json(DATA_DIR / "evolution_config.json", {}) or {}
    try:
        client = create_llm_client(config)
    except Exception:
        logger.exception("LLM 客户端初始化失败")
        return
    model = config.get("EVOLUTION_LLM_MODEL", "your-model-name")
    try:
        handler, ranker = _start_mq(config, client, model, before_close)
        battle_plan = str(intel.get("market_sentiment") or "").strip()
        source_concepts = intel.get("source_concepts")
        stock_concepts = intel.get("stock_concepts")
        listed = evening_stock_codes(intel)
        context = {
            "sentiment": battle_plan or "未知", "temperature": "未知", "battle_plan": battle_plan,
            "source_concepts": source_concepts if isinstance(source_concepts, list) and all(
                isinstance(concept, str) for concept in source_concepts
            ) else [],
            "evening_stock_concepts": stock_concepts if isinstance(stock_concepts, dict) else {},
            "evening_codes": list(listed.codes) if listed.valid else [], "buy_policy": evening_buy_policy(intel),
            "concept_db": load_concept_db() or {},
        }
        reports = {}
        if config.get("ENABLE_REPORT_CONTEXT_FOR_INTRADAY", True):
            stored = load_report_context()
            latest = stored.get("latest")
            if isinstance(latest, dict):
                reports = {"latest": {key: report for key, report in latest.items()
                                      if visible_at(PITSource.REPORT, report, cutoff)}}
        stocks = _watch_list(intel, now)
        if not stocks:
            logger.warning("盘中监控池为空")
            return
        history = fetch_history_batch(stocks, cutoff, before_close)
        _run_cycles(client.with_options(max_retries=0), model, settings, config, context, reports, stocks, history, history,
                    StockTrendAnalyzer(), handler, ranker, can_act, before_close, remaining)
    finally:
        client.close()


def _finish_mq_cycle(handler, frame, can_act, can_use_mq_quotes, policy=BuyPolicy()):
    try:
        prices = _extract_latest_prices(frame, handler.intended_positions) if can_use_mq_quotes() else {}
        if can_act():
            exited = handler.check_auto_exit(
                lambda codes: {code: prices[code] for code in codes if code in prices} if can_use_mq_quotes() else {},
            )
            if exited:
                logger.info("[MQ] auto_exit triggered: %s", [item.get("code") for item in exited])
        if can_act():
            handler.flush_pending_signals(quote_check=lambda code: policy.permits(code) and code in prices and can_use_mq_quotes())
    except Exception:
        logger.exception("[MQ] end-of-cycle sync failed")


def _fresh_spot_snapshot(result, started, checked, row_times=()):
    if is_defensive(getattr(result, "__dict__", {})) or result.provider != "sina" or result.granularity != "realtime":
        return False
    clocks = SpotClocks(started, getattr(result, "as_of", None), timedelta(seconds=SPOT_CACHE_MAX_AGE_SEC), row_times)
    return visible_at(PITSource.SPOT, clocks, PITCutoff(checked))


def _run_cycles(client, model, settings, config, context, reports, stocks, history, previous,
                analyzer, handler, ranker, can_act, before_close, remaining):
    if is_defensive(context):
        return
    rank_result, ranks_done = None, set()
    cooldowns, decisions = defaultdict(dict), defaultdict(list)
    policy = context.get("buy_policy", BuyPolicy())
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
            has_snapshot = frame is not None and not frame.empty
            quote_status = getattr(result, "error_code", "") or DataErrorCode.DATA_EMPTY
        except Exception as exc:
            result = frame = None
            has_snapshot = False
            quote_status = DataErrorCode.DATA_TIMEOUT if isinstance(exc, TimeoutError) else type(exc).__name__
            logger.exception("实时行情获取失败")
        now = market_time()
        row_times = tuple(frame["quote_time"].unique()) if has_snapshot and "quote_time" in frame else ()

        def can_use_quotes():
            return has_snapshot and can_act() and _fresh_spot_snapshot(result, quote_started, market_time(), row_times)

        signal = {}
        if has_snapshot:
            try:
                signal = _load_herd_signal(now)
            except Exception:
                logger.exception("[Herd] signal unavailable")
        signal_defensive = is_defensive(signal) and signal.get("meta", {}).get("exists") is not False
        if handler and ranker and not signal_defensive and can_use_quotes():
            rank_result = _update_mq_ranks(handler, ranker, ranks_done, rank_result, now, can_use_quotes,
                                           stocks, frame, history, context)
        awakening_herd = _active_herd_for_awakening(now, config, signal)
        if handler and has_snapshot and can_act() and not signal_defensive:
            try:
                holding = signal.get("holding", [])
                opens_position = signal.get("signal") in {"ENTRY", "SWITCH"}
                if can_act() and (not opens_position or (holding and policy.permits(holding[0]) and can_use_quotes())):
                    actions = handler.process_herd_signal(signal)
                    if actions:
                        logger.info("[Herd] intents: %s", " | ".join(actions))
            except Exception:
                logger.exception("[Herd] process failed")

        fresh = can_use_quotes()
        quotes = _simulation_quotes(frame) if fresh and not signal_defensive else {}
        matched_quotes = evaluated_stocks = awakened = 0
        if quotes:
            cutoff = PITCutoff(now)
            patterns = _build_pattern_warnings(_known_feedback(load_json(DATA_DIR / "pattern_library.json", {}), "examples", cutoff))
            memories = _known_feedback(load_json(DATA_DIR / "stock_memory.json", {}), "last_calls", cutoff)
        for code in stocks if quotes else ():
            quote = quotes.get(code)
            if quote is None:
                continue
            if not can_use_quotes():
                break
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
                    previous[code], settings, context, context["source_concepts"], now, herd=awakening_herd,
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
                                              observed, bundle, patterns, config, settings, now, remaining, herd=signal)
                if not can_act():
                    break
                if is_defensive(decision, bundle.get("selected")):
                    continue
                if decision["action"] == "BUY" and not policy.permits(code):
                    decision = decision | {"action": "WAIT", "reason": "晚评仅观察或禁止买入"}
                if handler and can_use_quotes():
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
                if _insert_simulation(DATA_DIR / "intraday_simulation.json", record, can_act):
                    observed.append(record)
                logger.info("%s %s 模拟=%s | %s", code, name, decision["action"], decision["reason"])
                if remaining() > 5:
                    twin_dynamic_sleep("interval")
            except Exception:
                logger.exception("处理 %s 失败", code)

        if handler and can_act():
            cycle_policy = BuyPolicy(complete=False) if signal_defensive else policy
            _finish_mq_cycle(handler, frame, can_act, can_use_quotes, cycle_policy)
        total_awakened += awakened
        if has_snapshot and not is_defensive({"error_code": quote_status}):
            quote_status = "NO_VALID_QUOTES" if fresh else "QUOTE_UNUSABLE"
        if matched_quotes:
            quote_status = "OK"
        logger.info("轮询 #%d: %d 只监控, %d 只行情匹配, %d 只完成计算, %d 只唤醒 | quotes=%s",
                    cycle, len(stocks), matched_quotes, evaluated_stocks, awakened, quote_status)
        if not before_close():
            break
        if can_act():
            time.sleep(get_polling_interval(settings) if has_snapshot else min(60, seconds_to_close()))
    logger.info("Evolution Daemon 退出 | 轮询 %d 次, 唤醒 %d 次", cycle, total_awakened)


if __name__ == "__main__":
    run_daemon()
