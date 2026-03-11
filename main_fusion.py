import pathlib
from concept_db import get_concept_tag
import json
import os
import datetime
from datetime import datetime as dt
import requests
import time
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed

# === Heartbeat for Watchdog ===
HEARTBEAT_FILE = pathlib.Path(__file__).parent / '.heartbeat'
def update_heartbeat(): 
    try: HEARTBEAT_FILE.touch()
    except: pass
from data_fetcher import get_500day_csv, get_market_summary, get_stock_news, get_stock_name
from stock_analyzer import StockTrendAnalyzer
from llm_strategy import FusionStrategy
from core.config_loader import load_runtime_config
from core.metrics import inc, observe_ms, mark_success
from core.risk_control import apply_risk_policy
from core.report_context_store import write_report_context

CFG = load_runtime_config()
SGT = ZoneInfo("Asia/Singapore")

def push_telegram(file_path):
    token = CFG.get("TG_BOT_TOKEN")
    chat_id = CFG.get("TG_CHAT_ID")
    if not token or not chat_id: return
    try:
        url = f"https://api.telegram.org/bot{token}/sendDocument"
        requests.post(f"https://api.telegram.org/bot{token}/sendMessage", data={
            "chat_id": chat_id, "text": f"📅 A股威科夫战法日报 ({datetime.date.today()})\n包含分时实战剧本 👇"
        }, timeout=10)
        with open(file_path, 'rb') as f:
            requests.post(url, data={'chat_id': chat_id}, files={'document': f}, timeout=30)
        print("✅ 推送成功")
    except Exception as e: print(f"❌ 推送失败: {e}")

def process_single_stock(code, analyzer, brain, mail_concepts, market_sentiment):
    try:
        df, csv, name = get_500day_csv(code)
        if df is None:
            name = get_stock_name(code)
            raise ValueError("数据停更/退市")
        news = get_stock_news(code)
        quant = analyzer.analyze(df, code)
        wyckoff = brain.analyze(code, name, quant.to_dict(), csv, news, mail_concepts, market_sentiment)
        wyckoff = apply_risk_policy(wyckoff, quant.to_dict(), CFG)
        print(f"   ✅ 完成: {name}")
        return {"is_error": False, "code": code, "name": name, "news": news, "quant": quant, "wyckoff": wyckoff}
    except Exception as e:
        print(f"   ❌ 失败: {code} {e}")
        return {"is_error": True, "code": code, "name": code, "error": str(e)}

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

    # 兼容老字段名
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

def generate_report(results, market_sum, duration, sentiment):
    # Load stock-concept mapping
    stock_concepts = {}
    try:
        if os.path.exists("email_stocks.json"):
            with open("email_stocks.json") as f: stock_concepts = json.load(f).get("stock_concepts", {})
    except: pass
    md = [f"# 📅 A股威科夫龙头战法日报 ({datetime.date.today()})"]
    md.append(f"⏱️ 耗时: {duration:.1f}s | 分析: {len(results)}只")
    md.append(market_sum)
    
    # === 新增：作战方针与图例 ===
    md.append(f"\n### ⚔️ 今日作战方针\n> **{sentiment}**\n")
    md.append("""### 📖 威科夫阶段速查表
* **Phase A**: 停止行为 (PS, SC, AR)
* **Phase B**: 因果构建 (震荡吸筹)
* **Phase C**: 测试确认 (Spring/LPS)
* **Phase D**: 趋势形成 (SOS/JAC)
* **Phase E**: 主升/主跌 (Markup)
---""")
    
    results.sort(key=lambda x: (not x.get('quant', {}).is_demon if not x.get('is_error') else True, x['code']))
    
    for item in results:
        if item.get('is_error'):
            md.append(f"## ❌ {item['name']}\n> 🚫 {item['error']}\n---"); continue
            
        q = item['quant']
        w = item['wyckoff']
        scenarios = w.get('scenarios', {})
        
        icon = "⚪"
        dec = w.get('final_decision','WAIT')
        if "BUY" in dec: icon = "🟢"
        if "HOLD" in dec: icon = "🔥"
        if "SELL" in dec: icon = "⚫"
        
        demon_tag = "👹 **妖股认证 (6天4板)**" if q.is_demon else ""
        
        card = f"""
## {icon} {item['name']} ({item['code']}) {get_concept_tag(item["code"])} {demon_tag}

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
* **点位**: 🟢支撑 {q.support_levels[0]:.2f} | 🔴压力 {q.resistance_levels[0]:.2f}

**4. 📰 情报回溯 (Intel)**
> {item['news'].replace(chr(10), ' ')[:200]}...
"""
        md.append(card)
        md.append("---")
    return "\n".join(md)

def run(file_path="email_stocks.json", report_type="email"):
    """
    运行分析
    report_type: "email" -> X月X日分析.md, "watchlist" -> X月X日监控列表分析.md
    """
    start_time = time.time()
    print("🚀 启动 V5.8 引擎...")
    run_t0 = time.time()
    inc("fusion.run.total")
    
    codes, concepts, sentiment = [], [], "无"
    if os.path.exists(file_path):
        try:
            with open(file_path) as f:
                data = json.load(f)
                if isinstance(data, list): codes = data
                elif isinstance(data, dict):
                    codes = data.get("codes", [])
                    concepts = data.get("mail_concepts", [])
                    sentiment = data.get("market_sentiment", "无")
        except: pass
    
    if not codes: print(f"⚠️ {file_path} 无数据"); return None

    print(f"📋 目标: {len(codes)} 只 | 🔥 方针: {sentiment}")
    
    # === [Ver 6.3] 情报共享：如果跑的是监控列表，强制去偷看一眼邮件情报 ===
    if report_type == "watchlist":
        try:
            with open("email_stocks.json") as f:
                email_data = json.load(f)
                sentiment = email_data.get("market_sentiment", "无")
                concepts = email_data.get("mail_concepts", [])  # [Fix] 读取热门概念
                print(f"🕵️ 偷看邮件情报成功，注入方针: {sentiment}，概念: {concepts}")
        except: 
            print("⚠️ 无法读取邮件情报，将使用默认方针")

    analyzer = StockTrendAnalyzer()
    brain = FusionStrategy()
    
    # 传递 concepts 给 data_fetcher 做兜底
    market = get_market_summary(fallback_concepts=concepts)
    
    results = []
    update_heartbeat()  # [Watchdog] Before starting LLM analysis
    print("⚡ 5线程并发执行...")
    with ThreadPoolExecutor(max_workers=5) as ex:
        futures = {ex.submit(process_single_stock, c, analyzer, brain, concepts, sentiment): c for c in codes}
        for f in as_completed(futures):  # 无超时，依赖外部心跳监控
            update_heartbeat()  # [Watchdog] Signal alive during analysis
            res = f.result()  # 无超时
            if res: results.append(res)

    # === [V8.1] 强制审核：发现 N/A 结果则重抓重写，避免污染复盘素材 ===
    max_retry_rounds = 2
    for round_idx in range(1, max_retry_rounds + 1):
        bad_items = [r for r in results if has_quality_issue(r)]
        if not bad_items:
            break

        bad_codes = [r.get("code") for r in bad_items]
        print(f"🔎 强制审核发现 {len(bad_codes)} 只存在 N/A/异常，开始第 {round_idx} 轮重试: {bad_codes}")

        code_to_item = {r.get("code"): r for r in results}
        for code in bad_codes:
            retry_item = process_single_stock(code, analyzer, brain, concepts, sentiment)
            # 用最新重试结果覆盖旧结果
            code_to_item[code] = retry_item
            update_heartbeat()
            time.sleep(0.2)

        # 保持原 codes 顺序，避免报告排序抖动
        results = [code_to_item.get(c, {"is_error": True, "code": c, "name": c, "error": "重试映射缺失"}) for c in codes]

    # 多轮重试后仍不达标的项，强制降级为错误卡片，禁止输出 N/A 内容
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
                    "error": "质量审核失败：多轮重试后仍存在 N/A 字段"
                }
        print(f"⚠️ 仍有 {len(final_bad)} 只未通过质量审核，已转为错误卡片，阻止 N/A 报告入库")
            
    duration = time.time() - start_time
    
    # [Ver 6.4] 文件名规范化
    today = datetime.date.today()
    if report_type == "watchlist":
        # 模式 B：监控列表 -> X月XX日自选股报告.md
        report_name = f"{today.month}月{today.day}日自选股报告.md"
    else:
        # 模式 A：邮件分析 -> X月XX日分析.md
        report_name = f"{today.month}月{today.day}日分析.md"
    
    report = generate_report(results, market, duration, sentiment)
    
    with open(report_name, "w", encoding='utf-8') as f: f.write(report)
    print(f"📄 报告已保存: {report_name}")

    quality_passed = not any(has_quality_issue(r) for r in results)
    try:
        context_result = write_report_context(
            results=results,
            report_type=report_type,
            source_file=file_path,
            market_sentiment=sentiment,
            mail_concepts=concepts,
            report_name=report_name,
            trade_date=dt.now(SGT).strftime("%Y-%m-%d"),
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

    observe_ms("fusion.run.ms", (time.time()-run_t0)*1000)
    mark_success("fusion.run")
    push_telegram(report_name)
    return report_name

def run_watchlist():
    """分析监控列表"""
    return run("target_stocks.json", report_type="watchlist")

if __name__ == "__main__":
    run()
