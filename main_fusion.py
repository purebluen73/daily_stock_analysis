import argparse
import logging
import pathlib
import json
import os
import sys
import datetime
import math
import time
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed

from concept_db import get_concept_tag, update_concepts
from data_fetcher import get_500day_csv, get_market_summary, get_stock_news, get_stock_name
from stock_analyzer import StockTrendAnalyzer
from llm_strategy import FusionStrategy
from core.config_loader import load_runtime_config
from core.http_client import post_file_with_retry, post_form_with_retry
from core.metrics import inc, observe_ms, mark_success
from core.risk_control import apply_risk_policy
from core.report_context_store import write_report_context
from core.evening_stock_source import OUTPUT_PATH as EVENING_STOCK_SOURCE_PATH, write_evening_stock_source
from core.technical_signals import collect_technical_signals


_raw_print = print


def _safe_print(*args, **kwargs):
    try:
        _raw_print(*args, **kwargs)
    except BrokenPipeError:
        stream = kwargs.get("file") or sys.stdout
        if stream is sys.stdout:
            try:
                sys.stdout = open(os.devnull, "w", encoding="utf-8")
            except Exception:
                pass


print = _safe_print

# === Heartbeat for Watchdog ===
HEARTBEAT_FILE = pathlib.Path(__file__).parent / ".heartbeat"


def update_heartbeat():
    try:
        HEARTBEAT_FILE.touch()
    except Exception:
        pass


CFG = load_runtime_config()
SGT = ZoneInfo("Asia/Singapore")


def push_telegram(file_path, report_date=None):
    token = CFG.get("TG_BOT_TOKEN")
    chat_id = CFG.get("TG_CHAT_ID")
    if not token or not chat_id:
        return
    if isinstance(report_date, datetime.date):
        date_text = report_date.isoformat()
    else:
        date_text = datetime.date.today().isoformat()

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
        df, csv, name = get_500day_csv(code)
        if df is None:
            name = get_stock_name(code)
            raise ValueError("数据停更/退市")

        news = get_stock_news(code)
        quant = analyzer.analyze(df, code)
        quant.technical_signals = collect_technical_signals(code)
        quant_data = quant.to_dict()
        wyckoff = brain.analyze(
            code,
            name,
            quant_data,
            csv,
            news,
            source_concepts,
            market_sentiment,
            evening_article=evening_article,
        )
        wyckoff = apply_risk_policy(wyckoff, quant_data, CFG)
        print(f"   ✅ 完成: {name}")
        return {
            "is_error": False,
            "code": code,
            "name": name,
            "news": news,
            "quant": quant,
            "wyckoff": wyckoff,
        }
    except Exception as e:
        print(f"   ❌ 失败: {code} {e}")
        return {
            "is_error": True,
            "code": code,
            "name": code,
            "error": str(e),
        }


def run_stock_batch(
    codes,
    analyzer,
    brain,
    source_concepts,
    market_sentiment,
    evening_article,
    source_map,
    default_source,
):
    results = []
    if not codes:
        return results

    with ThreadPoolExecutor(max_workers=min(5, len(codes))) as ex:
        futures = {
            ex.submit(
                process_single_stock,
                code,
                analyzer,
                brain,
                source_concepts,
                market_sentiment,
                evening_article,
            ): code
            for code in codes
        }
        for future in as_completed(futures):
            update_heartbeat()
            result = future.result()
            if result:
                code = str(result.get("code", "")).strip()
                result["source"] = source_map.get(code, default_source)
                results.append(result)
    return results


def _is_na(v):
    if v is None:
        return True
    if isinstance(v, str):
        return v.strip().upper() in {"N/A", "NA", "NONE", ""}
    return False


def has_quality_issue(item):
    """强制审核：检查会污染报告/复盘的 N/A 字段。"""
    if item.get("is_error"):
        return True

    w = item.get("wyckoff", {}) or {}
    scenarios = w.get("scenarios", {}) or {}

    primary = scenarios.get("primary", scenarios.get("open"))
    secondary = scenarios.get("secondary", scenarios.get("intraday"))
    circuit = scenarios.get("circuit_breaker", scenarios.get("close"))

    required = [
        w.get("trade_style"),
        w.get("final_decision"),
        w.get("reason"),
        w.get("wyckoff_phase"),
        w.get("main_force_analysis"),
        w.get("vpa_analysis"),
        w.get("support_resistance_analysis"),
        primary,
        secondary,
        circuit,
    ]
    return any(_is_na(x) for x in required)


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


def _resolve_report_day(source_payload=None, explicit_report_date=None):
    if explicit_report_date:
        return datetime.date.fromisoformat(str(explicit_report_date))
    if isinstance(source_payload, dict):
        source_date = str(source_payload.get("source_date") or "").strip()
        if source_date:
            try:
                return datetime.date.fromisoformat(source_date)
            except ValueError:
                pass
    return datetime.date.today()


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
    if decision == "SELL":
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
    tech = _technical_payload_from_quant(q)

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
    if tech.get("triggered_above_ma30"):
        score += 4
    elif (tech.get("double_inside_1h") or {}).get("state") == "triggered":
        score += 2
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
    if tech.get("triggered_above_ma30"):
        basis.append("1H双孕线上破+MA30")
    elif (tech.get("double_inside_1h") or {}).get("state") == "triggered":
        basis.append("1H双孕线上破")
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
        "stop_loss": _fmt_level(stop_loss),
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
    for setup in setups[:limit]:
        rows.append(
            "| {name}({code}) | `{source}` | {tier} | {trigger} | {stop_loss} | {basis} |".format(
                **setup
            )
        )
    rows.append(
        "\n> 说明：这里前置的是“次日可执行条件”。若确认价未触发，逐股最终决策仍可保持 WAIT；若触发后再结合量能、承接和板块前排反馈执行。"
    )
    return "\n".join(rows)


def generate_report(results, market_sum, duration, sentiment, source_concepts=None, report_day=None):
    heading_day = report_day or datetime.date.today()
    md = [f"# 📅 A股晚间解盘股票分析日报 ({heading_day})"]
    md.append(f"⏱️ 耗时: {duration:.1f}s | 分析: {len(results)}只")
    md.append(market_sum)

    md.append(f"\n### ⚔️ 晚间解盘作战方针\n> **{sentiment}**\n")

    setup_section = build_next_day_setup_section(results, source_concepts=source_concepts, sentiment=sentiment)
    if setup_section:
        md.append(setup_section)

    md.append(
        """### 📖 威科夫阶段速查表
* **Phase A**: 停止行为 (PS, SC, AR)
* **Phase B**: 因果构建 (震荡吸筹)
* **Phase C**: 测试确认 (Spring/LPS)
* **Phase D**: 趋势形成 (SOS/JAC)
* **Phase E**: 主升/主跌 (Markup)
---"""
    )

    results.sort(
        key=lambda x: (
            not getattr(x.get("quant"), "is_demon", False) if not x.get("is_error") else True,
            x["code"],
        )
    )

    for item in results:
        if item.get("is_error"):
            md.append(f"## ❌ {item['name']}\n> 🚫 {item['error']}\n---")
            continue

        q = item["quant"]
        w = item["wyckoff"]
        scenarios = w.get("scenarios", {})
        technical_text = _technical_evidence_text(_technical_payload_from_quant(q))

        icon = "⚪"
        dec = w.get("final_decision", "WAIT")
        if "BUY" in dec:
            icon = "🟢"
        if "HOLD" in dec:
            icon = "🔥"
        if "SELL" in dec:
            icon = "⚫"

        source = item.get("source", "unknown")
        source_desc = {
            "evening_review": "A类-晚间解盘",
            "watchlist": "B类-自选池",
        }.get(source, source)

        demon_tag = "👹 **妖股认证 (6天4板)**" if q.is_demon else ""

        support_text = _first_level_text(getattr(q, "support_levels", []))
        resistance_text = _first_level_text(getattr(q, "resistance_levels", []))

        card = f"""
## {icon} {item['name']} ({item['code']}) {get_concept_tag(item['code'])} {demon_tag}

**🧭 来源**: `{source}` ({source_desc})
**🎯 交易风格**: **{w.get('trade_style', 'N/A')}**
**💡 决策**: `{dec}` (置信度: {w.get('confidence')}% | 乖离: {q.bias_ma5:.2f}%)

**1. 🔮 未来3日实战剧本 (Wargaming)**
| 剧本类型 | 推演内容 |
|---|---|
| **🎯 主剧本** | {scenarios.get('primary', scenarios.get('open', 'N/A'))} |
| **🔄 副剧本** | {scenarios.get('secondary', scenarios.get('intraday', 'N/A'))} |
| **⚠️ 熔断线** | {scenarios.get('circuit_breaker', scenarios.get('close', 'N/A'))} |

**2. 🕵️ 深度逻辑 (Logic)**
* **🛑 熔断价**: {w.get('stop_loss_price', 'N/A')}
* **📝 核心逻辑**: {w.get('reason')}
* **🏦 主力意图**: {w.get('main_force_analysis', 'N/A')}
* **📈 量价结构**: {w.get('vpa_analysis', 'N/A')}
* **🧱 支撑压力**: {w.get('support_resistance_analysis', 'N/A')}

**3. 📊 硬核数据 (Data)**
* **阶段**: `{w.get('wyckoff_phase')}`
* **形态**: 连板数 {q.limit_up_count_6d} | 缩量急跌: {'YES' if q.is_shrink_drop else 'NO'}
* **趋势**: {q.trend_status.value} | 量比 {q.volume_ratio_5d:.2f}
* **点位**: 🟢支撑 {support_text} | 🔴压力 {resistance_text}
* **指标信号**: {technical_text}

**4. 📰 情报回溯 (Intel)**
> {item['news'].replace(chr(10), ' ')[:200]}...
"""
        md.append(card)
        md.append("---")

    return "\n".join(md)


def run(
    file_path=str(EVENING_STOCK_SOURCE_PATH),
    report_type="evening_stock",
    regenerate_source=True,
    report_date=None,
):
    """
    运行分析
    report_type:
    - evening_stock -> X月X日分析.md
    - watchlist -> X月X日自选股报告.md
    """
    start_time = time.time()
    print("🚀 启动 V10 引擎...")
    run_t0 = time.time()
    inc("fusion.run.total")

    source_payload = {}
    if report_type == "evening_stock" and regenerate_source:
        try:
            source_payload = write_evening_stock_source(output_path=pathlib.Path(file_path))
            print(
                "🌙 晚间解盘股票源已生成: "
                f"{source_payload.get('source_file')} | candidates={len(source_payload.get('codes') or [])}"
            )
        except Exception as exc:
            print(f"❌ 晚间解盘股票源生成失败: {exc}")
            raise
    elif report_type == "evening_stock":
        print(f"🌙 使用已物化晚间解盘股票源: {file_path}")

    codes, concepts, sentiment = [], [], "无"
    evening_article = ""
    stock_concepts = {}
    if os.path.exists(file_path):
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    codes = [str(x).strip() for x in data if str(x).strip()]
                elif isinstance(data, dict):
                    source_payload = data
                    codes = [str(x).strip() for x in data.get("codes", []) if str(x).strip()]
                    concepts = data.get("source_concepts", [])
                    sentiment = data.get("market_sentiment", "无")
                    evening_article = str(data.get("source_article") or "")
                    stock_concepts = data.get("stock_concepts", {}) or {}
        except Exception:
            pass

    if not codes:
        print(f"⚠️ {file_path} 无数据")
        return None

    if stock_concepts:
        update_concepts(stock_concepts)
        print(f"🧠 历史概念库已沉淀/更新: {len(stock_concepts)} 只")

    print(f"📋 初始目标: {len(codes)} 只 | 🔥 方针: {sentiment}")

    if report_type == "watchlist":
        try:
            with open(EVENING_STOCK_SOURCE_PATH, "r", encoding="utf-8") as f:
                evening_data = json.load(f)
                sentiment = evening_data.get("market_sentiment", "无")
                concepts = evening_data.get("source_concepts", [])
                print(f"🕵️ 注入晚间解盘方针成功: {sentiment} | 概念: {concepts}")
        except Exception:
            print("⚠️ 无法读取晚间解盘方针，将使用默认方针")

    source_map = {}
    default_source = "watchlist" if report_type == "watchlist" else "evening_review"
    for c in codes:
        source_map[c] = default_source
    analyzer = StockTrendAnalyzer()
    # main_fusion owns bounded per-stock quality retries; disable nested retries here.
    brain = FusionStrategy(max_attempts=1)

    market = get_market_summary(fallback_concepts=concepts)

    update_heartbeat()
    print(f"⚡ 5线程并发执行，总标的: {len(codes)}")
    results = run_stock_batch(
        codes,
        analyzer,
        brain,
        concepts,
        sentiment,
        evening_article,
        source_map,
        default_source,
    )

    max_retry_rounds = 2
    for round_idx in range(1, max_retry_rounds + 1):
        bad_items = [r for r in results if has_quality_issue(r)]
        if not bad_items:
            break

        bad_codes = [r.get("code") for r in bad_items]
        print(f"🔎 强制审核发现 {len(bad_codes)} 只异常，第 {round_idx} 轮重试: {bad_codes}")

        code_to_item = {r.get("code"): r for r in results}
        retry_items = run_stock_batch(
            bad_codes,
            analyzer,
            brain,
            concepts,
            sentiment,
            evening_article,
            source_map,
            default_source,
        )
        for retry_item in retry_items:
            code_to_item[retry_item.get("code")] = retry_item

        results = [
            code_to_item.get(
                c,
                {
                    "is_error": True,
                    "code": c,
                    "name": c,
                    "error": "重试映射缺失",
                    "source": source_map.get(c, default_source),
                },
            )
            for c in codes
        ]

    final_bad = [r for r in results if has_quality_issue(r)]
    if final_bad:
        for i, item in enumerate(results):
            if item in final_bad:
                code = item.get("code", "UNKNOWN")
                name = item.get("name", code)
                results[i] = {
                    "is_error": True,
                    "code": code,
                    "name": name,
                    "error": "质量审核失败：多轮重试后仍存在 N/A 字段",
                    "source": item.get("source", default_source),
                }
        print(f"⚠️ 仍有 {len(final_bad)} 只未通过质量审核，已转错误卡片")

    duration = time.time() - start_time

    report_day = _resolve_report_day(source_payload, report_date)
    if report_type == "watchlist":
        report_name = f"{report_day.month}月{report_day.day}日自选股报告.md"
    else:
        report_name = f"{report_day.month}月{report_day.day}日分析.md"

    report = generate_report(
        results,
        market,
        duration,
        sentiment,
        source_concepts=concepts,
        report_day=report_day,
    )

    with open(report_name, "w", encoding="utf-8") as f:
        f.write(report)
    report_path = pathlib.Path(report_name).resolve()
    print(f"📄 报告已保存: {report_name}")
    print(f"TASK_RESULT_REPORT={report_path}", flush=True)
    print(f"TASK_RESULT_ELAPSED={duration:.0f}", flush=True)

    quality_passed = not any(has_quality_issue(r) for r in results)
    try:
        context_result = write_report_context(
            results=results,
            report_type=report_type,
            source_file=file_path,
            market_sentiment=sentiment,
            source_concepts=concepts,
            report_name=report_name,
            trade_date=report_day.strftime("%Y-%m-%d"),
            quality_passed=quality_passed,
        )
        print(
            f"🧠 报告结构化上下文已处理: path={context_result['path']}, "
            f"status={context_result['status']}, "
            f"upgraded_latest={context_result['upgraded_latest']}, "
            f"duplicate={context_result['is_duplicate']}, "
            f"valid_stocks={context_result['valid_stock_count']}"
        )
    except Exception as e:
        print(f"⚠️ 报告结构化上下文写入失败(不影响主报告): {e}")

    observe_ms("fusion.run.ms", (time.time() - run_t0) * 1000)
    mark_success("fusion.run")
    if quality_passed:
        push_telegram(report_name, report_day)
    else:
        print("⚠️ 报告质量审核未通过，跳过 TG 推送，等待统一 runner 重试")
    return report_name


def run_watchlist():
    """分析监控列表"""
    return run("target_stocks.json", report_type="watchlist")


def main():
    parser = argparse.ArgumentParser(description="Daily stock analysis report runner.")
    parser.add_argument("--mode", choices=("evening_review", "watchlist"), default="evening_review")
    parser.add_argument("--source-file", default="", help="Use an existing materialized stock source instead of regenerating.")
    parser.add_argument("--report-date", default="", help="Override report date as YYYY-MM-DD.")
    args, unknown = parser.parse_known_args()
    if unknown:
        logging.getLogger(__name__).debug("Ignored %d unknown arg(s).", len(unknown))
    if args.mode == "watchlist":
        return run_watchlist()
    source_file = args.source_file or str(EVENING_STOCK_SOURCE_PATH)
    return run(
        file_path=source_file,
        report_type="evening_stock",
        regenerate_source=not bool(args.source_file),
        report_date=args.report_date or None,
    )


if __name__ == "__main__":
    main()
