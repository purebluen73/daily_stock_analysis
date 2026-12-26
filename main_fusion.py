import argparse
import datetime
import json
import logging
import math
import os
import pathlib
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from concept_db import get_concept_tag, update_concepts
from core.theme_labels import is_pseudo_theme
from core.config_loader import load_runtime_config
from core.evening_stock_source import OUTPUT_PATH as EVENING_STOCK_SOURCE_PATH
from core.evening_stock_source import write_evening_stock_source
from core.http_client import post_file_with_retry, post_form_with_retry
from core.metrics import inc, mark_success, observe_ms
from core.report_context_store import write_report_context
from core.risk_control import apply_risk_policy
from core.technical_signals import collect_technical_signals
from core.trading_calendar import MARKET_TZ, is_cn_trading_day, is_supported_year, prev_cn_trading_days
from data_fetcher import get_500day_csv, get_market_summary, get_stock_news
from llm_strategy import REPORT_TEXT_FIELDS, SCENARIO_FIELDS, FusionStrategy, format_price_anchor, ready_technical_signals
from stock_analyzer import StockTrendAnalyzer

CFG = load_runtime_config()
BASE_DIR = pathlib.Path(__file__).resolve().parent
HEARTBEAT_FILE = BASE_DIR / ".heartbeat"
LOGGER = logging.getLogger(__name__)
_raw_print = print


def _safe_print(*args, **kwargs):
    stream = kwargs.get("file")
    if stream is None:
        stream = sys.stdout
    kwargs.setdefault("flush", True)
    try:
        _raw_print(*args, **kwargs)
    except BrokenPipeError:
        if stream is sys.stdout:
            try:
                sink = open(os.devnull, "w", encoding="utf-8")
                if stream is sys.stdout:
                    sys.stdout = sink
                else:
                    sink.close()
            except OSError:
                pass


print = _safe_print


def update_heartbeat():
    try:
        HEARTBEAT_FILE.touch()
    except OSError:
        pass


def push_telegram(file_path, report_date=None):
    token = CFG.get("TG_BOT_TOKEN")
    chat_id = CFG.get("TG_CHAT_ID")
    if not token or not chat_id:
        return
    if isinstance(report_date, datetime.date):
        date_text = report_date.isoformat()
    else:
        date_text = _beijing_today().isoformat()

    msg_result = post_form_with_retry(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data={
            "chat_id": chat_id,
            "text": f"📅 A股威科夫战法日报 ({date_text})\n包含分时实战剧本 👇",
        },
        timeout=(5, 12),
        max_retries=2,
        backoff_base_sec=1.0,
    )
    if not msg_result.ok:
        print(
            "⚠️ 文本通知失败: "
            f"type={msg_result.error_type} status={msg_result.status_code} "
            f"attempts={msg_result.attempts} err={msg_result.error}"
        )

    doc_result = post_file_with_retry(
        f"https://api.telegram.org/bot{token}/sendDocument",
        data={"chat_id": chat_id},
        file_field="document",
        file_path=file_path,
        timeout=(10, 45),
        max_retries=2,
        backoff_base_sec=1.0,
    )
    if doc_result.ok:
        print(f"✅ 推送成功 (attempts={doc_result.attempts})")
    else:
        print(
            "❌ 推送失败: "
            f"type={doc_result.error_type} status={doc_result.status_code} "
            f"attempts={doc_result.attempts} err={doc_result.error}"
        )


def process_single_stock(code, analyzer, brain, source_concepts, market_sentiment, evening_article=""):
    try:
        df, csv_text, name = get_500day_csv(code)
        if df is None:
            raise ValueError("数据停更/退市")
        news = get_stock_news(code)
        quant = analyzer.analyze(df, code, name=name)
        quant.technical_signals = collect_technical_signals(code)
        quant_data = quant.to_dict()
        result = brain.analyze(code, name, quant_data, csv_text, news, source_concepts, market_sentiment,
                               evening_article=evening_article)
        print(f"   ✅ 完成: {name}")
        return {"code": code, "name": name, "news": news, "quant": quant, "is_error": False,
                "wyckoff": apply_risk_policy(result, quant_data, CFG)}
    except Exception as exc:
        print(f"   ❌ 失败: {code} {exc}")
        return {"code": code, "name": code, "is_error": True, "error": str(exc)}


def run_stock_batch(codes, analyzer, brain, concepts, sentiment, article, source):
    if not codes:
        return []
    try:
        max_workers = int(str(CFG.get("STOCK_ANALYSIS_MAX_WORKERS", "5")))
    except ValueError:
        max_workers = 5
    if max_workers <= 0:
        max_workers = 5

    results = []
    with ThreadPoolExecutor(max_workers=min(max_workers, len(codes))) as executor:
        futures = [executor.submit(process_single_stock, code, analyzer, brain, concepts, sentiment, article)
                   for code in codes]
        for future in as_completed(futures):
            update_heartbeat()
            results.append(dict(future.result(), source=source))
    return results


def _scenario_text(wyckoff):
    scenarios = wyckoff.get("scenarios") or {}
    return {key: scenarios.get(key, scenarios.get(alias, "N/A"))
            for key, alias in SCENARIO_FIELDS.items()}


def has_quality_issue(item):
    if item.get("is_error"):
        return True
    result = item.get("wyckoff") or {}
    if result.get("final_decision") == "ERROR":
        return True
    values = [result.get(key) for key in (*REPORT_TEXT_FIELDS, "trade_style", "final_decision") if key != "identity"]
    values.extend(_scenario_text(result).values())
    return any(not isinstance(value, str) or value.strip().upper() in {"", "N/A", "NA", "NONE"}
               for value in values)


def _safe_quant_attr(quant, key, default=None):
    if quant is None:
        return default
    if isinstance(quant, dict):
        return quant.get(key, default)
    return getattr(quant, key, default)


def _value_text(value):
    if hasattr(value, "value"):
        return str(value.value)
    return str(value or "")


def _fmt_level(value):
    try:
        number = float(value)
        if not math.isfinite(number):
            return "N/A"
        return f"{number:.2f}"
    except (TypeError, ValueError):
        return "N/A"


def _first_level_text(levels):
    if isinstance(levels, (list, tuple)) and levels:
        return _fmt_level(levels[0])
    return "N/A"


def _beijing_today():
    return datetime.datetime.now(MARKET_TZ).date()


def _source_day(payload):
    if isinstance(payload, dict):
        try:
            return datetime.date.fromisoformat(str(payload.get("source_date") or "").strip())
        except ValueError:
            pass
    return None


def _resolve_report_day(source_payload=None, explicit_report_date=None, *, today=None):
    if explicit_report_date:
        return datetime.date.fromisoformat(str(explicit_report_date))
    return _source_day(source_payload) or today or _beijing_today()


def _technical_payload_from_quant(quant):
    payload = _safe_quant_attr(quant, "technical_signals", {}) or {}
    return payload if isinstance(payload, dict) else {}


def _technical_evidence_text(payload):
    if not payload:
        return "1H技术指标: N/A"
    status = payload.get("status", "unavailable")
    if status != "ready":
        return f"1H技术指标不可用({payload.get('reason', 'unknown')})，不作为扣分项"

    parts = []
    di = payload.get("double_inside_1h") or {}
    ma = payload.get("ma_1h") or {}
    state = di.get("state", "none")
    if state == "triggered":
        parts.append(
            "1H双孕线上破"
            + (f"({di.get('trigger_time')})" if di.get("trigger_time") else "")
        )
    elif state == "active_setup":
        parts.append("1H双孕线压缩中")
    elif state == "failed":
        parts.append("1H双孕线失败")
    else:
        parts.append("1H双孕线未触发")

    ma30 = ma.get("ma30")
    close = ma.get("close")
    above = "站上" if ma.get("close_above_ma30") else "未站上"
    parts.append(f"1H收盘{above}MA30(close={_fmt_level(close)}, MA30={_fmt_level(ma30)})")
    slope = ma.get("ma30_slope")
    if slope:
        parts.append(f"MA30斜率={slope}")

    evidence = payload.get("evidence") or {}
    attack = evidence.get("attack") or []
    risk = evidence.get("risk") or []
    if attack:
        parts.append("进攻证据: " + "、".join(str(x) for x in attack[:3]))
    if risk:
        parts.append("风险证据: " + "、".join(str(x) for x in risk[:3]))
    return "；".join(parts)


def _contains_any(text, keywords):
    return any(k in text for k in keywords)


def infer_next_day_setup(item, source_concepts=None, sentiment=""):
    """Classify next-day executable setups without changing final decisions."""
    if not isinstance(item, dict) or item.get("is_error"):
        return None

    w = item.get("wyckoff", {}) or {}
    q = item.get("quant")
    decision = str(w.get("final_decision", "WAIT") or "WAIT").upper()
    if decision in {"SELL", "ERROR"}:
        return None

    code = str(item.get("code", "")).strip()
    name = str(item.get("name") or code)
    source = str(item.get("source", "unknown"))
    scenarios = w.get("scenarios", {}) or {}
    scenario_text = " ".join(str(v or "") for v in scenarios.values())
    reason = str(w.get("reason", "") or "")
    identity_text = " ".join([reason, scenario_text, str(w.get("wyckoff_phase", "") or "")])

    concept_text = get_concept_tag(code)
    source_concepts = [str(c).strip() for c in (source_concepts or []) if str(c).strip()]
    mainline_match = any(c in concept_text for c in source_concepts)
    is_demon = bool(_safe_quant_attr(q, "is_demon", False))
    limit_up_count = int(_safe_quant_attr(q, "limit_up_count_6d", 0) or 0)
    trend_status = _value_text(_safe_quant_attr(q, "trend_status", ""))
    volume_ratio = _safe_quant_attr(q, "volume_ratio_5d", None)
    bias_ma5 = _safe_quant_attr(q, "bias_ma5", None)
    tech = ready_technical_signals(_technical_payload_from_quant(q))
    triggered = (tech.get("double_inside_1h") or {}).get("state") == "triggered"
    confluence = triggered and tech.get("triggered_above_ma30")
    technical_basis = "1H双孕线上破+MA30" if confluence else "1H双孕线上破" if triggered else ""

    core_keywords = (
        "钦定真龙", "野龙", "容量核心", "核心趋势", "情绪龙", "连板高度",
        "20cm前排", "主线前排", "趋势核心", "科技抱团", "强势抱团",
    )
    trigger_keywords = (
        "弱转强", "续强", "空中加油", "低吸", "站回", "站稳",
        "放量", "右侧", "承接", "锁筹", "封板",
    )
    avoid_keywords = ("核按钮", "出货", "派发", "失控", "熔断", "退潮")

    has_core_identity = is_demon or limit_up_count >= 2 or _contains_any(identity_text, core_keywords)
    has_trigger_path = _contains_any(identity_text, trigger_keywords)
    has_hard_avoid = _contains_any(identity_text, avoid_keywords) and not has_core_identity

    if decision not in {"BUY", "HOLD"} and (not has_core_identity or not has_trigger_path or has_hard_avoid):
        return None

    score = 0.0
    if decision == "BUY":
        score += 8
    elif decision == "HOLD":
        score += 5
    if source == "evening_review":
        score += 3
    if is_demon:
        score += 5
    elif limit_up_count >= 2:
        score += 3
    if mainline_match:
        score += 3
    if _contains_any(identity_text, core_keywords):
        score += 2
    if has_core_identity and _contains_any(str(sentiment or ""), ("科技抱团", "主线", "强修复", "成交放大")):
        score += 1
    if "多头" in trend_status:
        score += 1
    score += 4 if confluence else 2 if triggered else 0
    try:
        if volume_ratio is not None and float(volume_ratio) >= 1.1:
            score += 1
    except (TypeError, ValueError):
        pass
    if "跟风杂毛" in identity_text and not (is_demon or mainline_match):
        score -= 3
    if "非主线" in identity_text and not (is_demon or mainline_match):
        score -= 1

    thresholds = w.get("dynamic_thresholds", {}) or {}
    reclaim = thresholds.get("reclaim_price")
    breakout = thresholds.get("breakout_confirm_price")
    stop_loss = thresholds.get("stop_loss_price") or w.get("stop_loss_price")

    if decision == "BUY":
        tier = "已触发买点"
    elif is_demon or limit_up_count >= 2:
        tier = "妖股/高度票条件进攻"
    elif mainline_match or _contains_any(identity_text, core_keywords):
        tier = "主线核心条件进攻"
    else:
        tier = "分歧低吸观察"

    trigger_parts = []
    if reclaim:
        trigger_parts.append(f"弱转强≥{_fmt_level(reclaim)}")
    if breakout and breakout != reclaim:
        trigger_parts.append(f"续强≥{_fmt_level(breakout)}")
    if not trigger_parts:
        trigger_parts.append("按主/副剧本确认价执行")

    basis = []
    if is_demon:
        basis.append("妖股")
    elif limit_up_count >= 2:
        basis.append(f"{limit_up_count}板高度")
    if mainline_match:
        basis.append("命中解盘主线")
    if "多头" in trend_status:
        basis.append(trend_status)
    if technical_basis:
        basis.append(technical_basis)
    if volume_ratio is not None:
        try:
            basis.append(f"量比{float(volume_ratio):.2f}")
        except (TypeError, ValueError):
            pass
    if bias_ma5 is not None:
        try:
            basis.append(f"乖离{float(bias_ma5):+.1f}%")
        except (TypeError, ValueError):
            pass

    return {
        "code": code,
        "name": name,
        "source": source,
        "tier": tier,
        "score": round(score, 2),
        "trigger": "；".join(trigger_parts),
        "stop_loss": format_price_anchor(stop_loss),
        "basis": " / ".join(basis[:4]) or "条件路径明确",
        "decision": decision,
        "trade_style": str(w.get("trade_style", "")),
    }


def annotate_next_day_setups(results, source_concepts=None, sentiment="", limit=None):
    setup_items = []
    for item in results:
        setup = infer_next_day_setup(item, source_concepts=source_concepts, sentiment=sentiment)
        if setup:
            setup_items.append((setup, item))

    setup_items.sort(key=lambda x: x[0].get("score", 0), reverse=True)
    if limit is not None:
        setup_items = setup_items[:limit]

    setups = []
    for setup, item in setup_items:
        item["next_day_setup"] = setup
        if isinstance(item.get("wyckoff"), dict):
            item["wyckoff"]["next_day_setup"] = setup
        setups.append(setup)
    return setups


def build_next_day_setup_section(results, source_concepts=None, sentiment="", limit=10):
    setups = annotate_next_day_setups(results, source_concepts=source_concepts, sentiment=sentiment, limit=limit)
    if not setups:
        return ""

    rows = [
        "\n### 🎯 次日进攻雷达（条件触发，不等同于无脑追涨）",
        "| 标的 | 来源 | 分层 | 触发条件 | 防守/失效 | 依据 |",
        "|---|---|---|---|---|---|",
    ]
    for setup in setups:
        rows.append(
            "| {name}({code}) | `{source}` | {tier} | {trigger} | {stop_loss} | {basis} |".format(
                **setup
            )
        )
    rows.append(
        "\n> 说明：这里前置的是“次日可执行条件”。若确认价未触发，逐股最终决策仍可保持 WAIT；若触发后再结合量能、承接和板块前排反馈执行。"
    )
    return "\n".join(rows)


WYCKOFF_PHASES = """### 📖 威科夫阶段速查表
* **Phase A**: 停止行为 (PS, SC, AR)
* **Phase B**: 因果构建 (震荡吸筹)
* **Phase C**: 测试确认 (Spring/LPS)
* **Phase D**: 趋势形成 (SOS/JAC)
* **Phase E**: 主升/主跌 (Markup)
---"""


def _render_stock_card(item, include_source):
    if item.get("is_error"):
        return f"## ❌ {item['name']}\n> 🚫 {item['error']}\n---"

    q, w = item["quant"], item["wyckoff"]
    decision = w.get("final_decision", "WAIT")
    icon = {"BUY": "🟢", "HOLD": "🔥", "SELL": "⚫"}.get(decision, "⚪")
    code = item["code"]
    source_text = ""
    if include_source:
        source = item.get("source", "unknown")
        source_desc = {"evening_review": "A类-晚间解盘", "watchlist": "B类-自选池"}.get(source, source)
        source_text = f"**🧭 来源**: \x60{source}\x60 ({source_desc})\n"
    demon_tag = "👹 **妖股认证 (6天4板)**" if q.is_demon else ""
    scenarios = _scenario_text(w)
    thresholds = w.get("dynamic_thresholds") or {}
    support = _fmt_level(thresholds["support_price"]) if "support_price" in thresholds else _first_level_text(q.support_levels)
    resistance = (_fmt_level(thresholds["resistance_price"]) if "resistance_price" in thresholds
                  else _first_level_text(q.resistance_levels))
    technical_text = _technical_evidence_text(_technical_payload_from_quant(q))
    news = (item.get("news") or "无实时新闻").replace("\n", " ")[:200]
    return f"""
## {icon} {item['name']} ({code}) {get_concept_tag(code)} {demon_tag}

{source_text}**🎯 交易风格**: **{w.get('trade_style', 'N/A')}**
**💡 决策**: \x60{decision}\x60 (置信度: {w.get('confidence', 0)}% | 乖离: {q.bias_ma5:.2f}%)

**1. 🔮 未来3日实战剧本 (Wargaming)**
| 剧本类型 | 推演内容 |
|---|---|
| **🎯 主剧本** | {scenarios['primary']} |
| **🔄 副剧本** | {scenarios['secondary']} |
| **⚠️ 熔断线** | {scenarios['circuit_breaker']} |

**2. 🕵️ 深度逻辑 (Logic)**
* **🛑 熔断价**: {w.get('stop_loss_price', 'N/A')}
* **📝 核心逻辑**: {w.get('reason', 'N/A')}
* **🏦 主力意图**: {w.get('main_force_analysis', 'N/A')}
* **📈 量价结构**: {w.get('vpa_analysis', 'N/A')}
* **🧱 支撑压力**: {w.get('support_resistance_analysis', 'N/A')}

**3. 📊 硬核数据 (Data)**
* **阶段**: \x60{w.get('wyckoff_phase', 'N/A')}\x60
* **形态**: 连板数 {q.limit_up_count_6d} | 缩量急跌: {'YES' if q.is_shrink_drop else 'NO'}
* **趋势**: {_value_text(q.trend_status)} | 量比 {q.volume_ratio_5d:.2f}
* **点位**: 🟢支撑 {support} | 🔴压力 {resistance}
* **指标信号**: {technical_text}

**4. 📰 情报回溯 (Intel)**
> {news}...
---"""


def _report_context_lines(market, sentiment):
    return [market, f"\n### ⚔️ 晚间解盘作战方针\n> **{sentiment}**\n"]


def generate_report(results, market_sum, duration, sentiment, source_concepts=None, report_day=None):
    heading_day = report_day or _beijing_today()
    lines = [f"# 📅 A股晚间解盘股票分析日报 ({heading_day})", f"⏱️ 耗时: {duration:.1f}s | 分析: {len(results)}只",
             *_report_context_lines(market_sum, sentiment)]
    setup_section = build_next_day_setup_section(results, source_concepts=source_concepts, sentiment=sentiment)
    if setup_section:
        lines.append(setup_section)
    results.sort(key=lambda item: (not _safe_quant_attr(item.get("quant"), "is_demon", False), item["code"]))
    return "\n".join([*lines, WYCKOFF_PHASES, *(_render_stock_card(item, True) for item in results)])


def _load_stock_source(path):
    try:
        return json.loads(pathlib.Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        LOGGER.warning("无法读取股票源: %s", exc)
        return None


def _fresh_evening_source(payload, today):
    source_day = _source_day(payload)
    if not source_day or source_day > today or not is_supported_year(today.year) or not is_cn_trading_day(source_day):
        return False
    return source_day == today or source_day == prev_cn_trading_days(today, 1)[0]


def _load_evening_context(today):
    payload = _load_stock_source(EVENING_STOCK_SOURCE_PATH)
    if _fresh_evening_source(payload, today):
        return payload
    if payload is not None:
        LOGGER.warning("忽略日期无效或过期的晚间解盘股票源")
    return {}


def _market_context(payload):
    raw_concepts = payload.get("source_concepts")
    concepts = [item.strip() for item in raw_concepts
                if isinstance(item, str) and item.strip() and not is_pseudo_theme(item)] if isinstance(raw_concepts, list) else []
    return concepts, str(payload.get("market_sentiment") or "无")


def _save_report(path, report, elapsed, name=None):
    path = pathlib.Path(path).resolve()
    path.write_text(report, encoding="utf-8")
    if name is None:
        print(f"📄 报告已保存: {path.name}")
    print(f"TASK_RESULT_REPORT={path}", flush=True)
    if name is not None:
        clean_name = str(name or "").replace("\r", " ").replace("\n", " ").strip()
        print(f"TASK_RESULT_NAME={clean_name}", flush=True)
    print(f"TASK_RESULT_ELAPSED={elapsed}", flush=True)


def run(file_path=str(EVENING_STOCK_SOURCE_PATH), report_type="evening_stock", regenerate_source=True, report_date=None):
    start = time.perf_counter()
    today = _beijing_today()
    inc("fusion.run.total")
    print("🚀 启动 V10 引擎...")
    if report_type == "evening_stock" and regenerate_source:
        try:
            raw = write_evening_stock_source(output_path=pathlib.Path(file_path))
        except Exception as exc:
            print(f"❌ 晚间解盘股票源生成失败: {exc}")
            raise
        print(f"🌙 晚间解盘股票源已生成: {raw.get('source_file')} | candidates={len(raw.get('codes') or [])}")
    else:
        raw = _load_stock_source(file_path)
        if report_type == "evening_stock":
            print(f"🌙 使用已物化晚间解盘股票源: {file_path}")

    if report_type == "evening_stock" and not _fresh_evening_source(raw, today):
        raise ValueError(f"晚间解盘股票源日期无效或过期: {file_path}")

    source_payload = raw if isinstance(raw, dict) else {}
    code_list = raw if isinstance(raw, list) else source_payload.get("codes") or []
    codes = [str(code).strip() for code in code_list if str(code).strip()]
    if not codes:
        print(f"⚠️ {file_path} 无数据")
        return None

    report_day = _resolve_report_day(source_payload, report_date, today=today)
    stock_concepts = source_payload.get("stock_concepts")
    if isinstance(stock_concepts, dict) and stock_concepts:
        update_concepts(stock_concepts)

    concepts, sentiment = _market_context(source_payload)
    print(f"📋 初始目标: {len(codes)} 只 | 🔥 方针: {sentiment}")
    is_watchlist = report_type == "watchlist"
    article = str(source_payload.get("source_article") or "")
    if is_watchlist:
        evening = _load_evening_context(today)
        if evening:
            concepts, sentiment = _market_context(evening)
            article = article or str(evening.get("source_article") or "")
            print(f"🕵️ 注入晚间解盘方针成功: {sentiment} | 概念: {concepts}")
        else:
            print("⚠️ 无法读取晚间解盘方针，将使用默认方针")

    source = "watchlist" if is_watchlist else "evening_review"
    analyzer = StockTrendAnalyzer()
    brain = FusionStrategy(max_attempts=1)  # This batch owns per-stock retries.
    market = get_market_summary(fallback_concepts=concepts)

    def analyze_batch(batch_codes):
        return run_stock_batch(batch_codes, analyzer, brain, concepts, sentiment, article, source)

    update_heartbeat()
    print(f"⚡ 5线程并发执行，总标的: {len(codes)}")
    results = analyze_batch(codes)
    for round_index in range(1, 3):
        bad_codes = [item["code"] for item in results if has_quality_issue(item)]
        if not bad_codes:
            break
        print(f"🔎 强制审核发现 {len(bad_codes)} 只异常，第 {round_index} 轮重试: {bad_codes}")
        replacements = {item["code"]: item for item in analyze_batch(bad_codes)}
        results = [replacements.get(item["code"], item) for item in results]

    bad_items = [item for item in results if has_quality_issue(item)]
    for item in bad_items:
        item.update(is_error=True, error="质量审核失败：多轮重试后仍存在 N/A 字段")
    if bad_items:
        print(f"⚠️ 仍有 {len(bad_items)} 只未通过质量审核，已转错误卡片")

    duration = time.perf_counter() - start
    suffix = "自选股报告" if is_watchlist else "分析"
    report_name = f"{report_day.month}月{report_day.day}日{suffix}.md"
    report = generate_report(results, market, duration, sentiment, source_concepts=concepts, report_day=report_day)
    _save_report(report_name, report, f"{duration:.0f}")

    quality_passed = not bad_items
    try:
        context = write_report_context(
            results=results, report_type=report_type, source_file=file_path, market_sentiment=sentiment,
            source_concepts=concepts, report_name=report_name, trade_date=report_day.isoformat(),
            quality_passed=quality_passed,
        )
        print(f"🧠 报告结构化上下文已处理: path={context['path']}, status={context['status']}, "
              f"upgraded_latest={context['upgraded_latest']}, duplicate={context['is_duplicate']}, "
              f"valid_stocks={context['valid_stock_count']}")
    except Exception as exc:
        print(f"⚠️ 报告结构化上下文写入失败(不影响主报告): {exc}")

    try:
        from core.prediction_ledger import record_stock_analysis

        record_stock_analysis(
            trade_date=report_day.isoformat(), source=source, results=results,
            model=getattr(brain, "model", "") or "", path=BASE_DIR / "data" / "prediction_ledger.jsonl",
        )
    except Exception as exc:
        LOGGER.warning("Stock prediction ledger write failed: %s", type(exc).__name__)

    observe_ms("fusion.run.ms", (time.perf_counter() - start) * 1000)
    mark_success("fusion.run")
    if quality_passed:
        push_telegram(report_name, report_day)
    else:
        print("⚠️ 报告质量审核未通过，跳过 TG 推送，等待统一 runner 重试")
    return report_name


def run_watchlist():
    return run("target_stocks.json", report_type="watchlist")


def main():
    parser = argparse.ArgumentParser(description="Daily stock analysis report runner.")
    parser.add_argument("--mode", choices=("evening_review", "watchlist"), default="evening_review")
    parser.add_argument("--source-file", default="", help="Use an existing materialized stock source instead of regenerating.")
    parser.add_argument("--report-date", default="", help="Override report date as YYYY-MM-DD.")
    args, unknown = parser.parse_known_args()
    if unknown:
        LOGGER.debug("Ignored %d unknown arg(s).", len(unknown))
    if args.mode == "watchlist":
        return run_watchlist()
    return run(file_path=args.source_file or str(EVENING_STOCK_SOURCE_PATH),
               regenerate_source=not bool(args.source_file), report_date=args.report_date or None)


def run_single_stock_cli(argv=None):
    parser = argparse.ArgumentParser(description="Generate one manual single-stock report.")
    parser.add_argument("code", help="6-digit stock code")
    code = parser.parse_args(argv).code.strip()
    if not code.isdigit() or len(code) != 6:
        print("TASK_ERROR=INVALID_STOCK_CODE", flush=True)
        return 2

    try:
        start = time.perf_counter()
        today = _beijing_today()
        evening = _load_evening_context(today)
        concepts, sentiment = _market_context(evening)
        item = process_single_stock(
            code, StockTrendAnalyzer(), FusionStrategy(), concepts, sentiment, str(evening.get("source_article") or ""),
        )
        if has_quality_issue(item):
            raise ValueError(item.get("error") or item["wyckoff"].get("reason"))
        try:
            market = get_market_summary(fallback_concepts=concepts)
        except Exception as exc:
            LOGGER.warning("Failed to load market summary: %s", exc)
            market = "### 📊 市场数据获取中..."
        name = item["name"]
        report = "\n".join([
            f"# 📅 {name} ({code}) 威科夫深度分析报告\n日期: {today}\n",
            *_report_context_lines(market, sentiment), WYCKOFF_PHASES, _render_stock_card(item, False),
        ])
        _save_report(BASE_DIR / f"{code}.md", report, int(time.perf_counter() - start), name)
        return 0
    except Exception:
        LOGGER.exception("single stock analysis failed")
        print("TASK_ERROR=SINGLE_STOCK_ANALYSIS_FAILED", flush=True)
        return 1


def materialize_evening_source_cli(argv=None):
    parser = argparse.ArgumentParser(description="Build evening-review stock analysis input.")
    parser.add_argument("--report-path", default="", help="Optional explicit evening_review JSON path.")
    parser.add_argument("--output", default=str(EVENING_STOCK_SOURCE_PATH), help="Output JSON path.")
    args = parser.parse_args(argv)
    output = pathlib.Path(args.output)
    try:
        payload = write_evening_stock_source(
            report_path=pathlib.Path(args.report_path) if args.report_path else None, output_path=output,
        )
    except ValueError as exc:
        print(f"readiness_error: {exc}")
        return 1
    codes = payload.get("codes") or []
    print(f"TASK_RESULT_SOURCE={payload['source_file']}")
    print(f"TASK_RESULT_OUTPUT={output}")
    print(f"TASK_RESULT_COUNT={len(codes)}")
    print("TASK_RESULT_CODES=" + json.dumps(codes, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    main()
