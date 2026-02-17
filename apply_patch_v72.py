#!/usr/bin/env python3
# V7.2 Patch - Add market summary and hot concepts to individual stock analysis

import re

with open("tg_bot.py", "r", encoding="utf-8") as f:
    content = f.read()

# Find the old cmd_analyze function
old_pattern = r'def cmd_analyze\(chat_id, code\):.*?(?=\ndef cmd_market)'

new_func = r'''def cmd_analyze(chat_id, code):
    """[Ver 7.2] 完整版个股分析 - 与批量报告质量一致"""
    if not code or len(code) != 6 or not code.isdigit():
        return send_message("❌ 请提供有效的6位股票代码\\n用法: `/analyze 600519`", chat_id)
    
    send_message(f"🔍 正在分析 `{code}`，请稍候...", chat_id)
    try:
        df, csv, name = get_500day_csv(code)
        if df is None:
            return send_message(f"❌ 无法获取 `{code}` 的数据，可能已退市", chat_id)
        news = get_stock_news(code)
        
        # [Ver 6.3] 注入情报共享
        sentiment = get_daily_sentiment()
        
        # [Ver 7.2] 获取市场概览 (大盘 + 四大风口)
        try:
            market_summary = get_market_summary()
        except:
            market_summary = "### 📊 市场数据获取中..."
        
        quant = StockTrendAnalyzer().analyze(df, code)
        q = quant.to_dict()
        wyckoff = FusionStrategy().analyze(code, name, q, csv, news, [], sentiment)
        
        dec = wyckoff.get("final_decision", "N/A")
        scenarios = wyckoff.get("scenarios", {})
        icon = "🟢" if "BUY" in dec else ("🔥" if "HOLD" in dec else ("⚫" if "SELL" in dec else "⚪"))
        
        # [Ver 7.2] 完整报告结构 - 与批量报告一致
        ma5_val = q.get("ma5", q["current_price"]) or q["current_price"]
        bias = (q["current_price"] - ma5_val) / ma5_val * 100 if ma5_val else 0
        supp = q.get("support", ["N/A"])[0] if q.get("support") else "N/A"
        resi = q.get("resistance", ["N/A"])[0] if q.get("resistance") else "N/A"
        
        report_content = f"""# 📅 {name} ({code}) 威科夫深度分析报告
日期: {datetime.date.today()}

{market_summary}

### ⚔️ 今日作战方针
> **{sentiment}**

### 📖 威科夫阶段速查表
* **Phase A**: 停止行为 (PS, SC, AR)
* **Phase B**: 因果构建 (震荡吸筹)
* **Phase C**: 测试确认 (Spring/LPS)
* **Phase D**: 趋势形成 (SOS/JAC)
* **Phase E**: 主升/主跌 (Markup)

---

## {icon} {name} ({code})

**🎯 交易风格**: **{wyckoff.get("trade_style", "N/A")}**
**💡 决策**: `{dec}` (置信度: {wyckoff.get("confidence", 0)}% | 乖离: {bias:.2f}%)

**1. 🔮 未来3日实战剧本 (Wargaming)**
| 剧本类型 | 推演内容 |
|---|---|
| **🎯 主剧本** | {scenarios.get("primary", scenarios.get("open", "N/A"))} |
| **🔄 副剧本** | {scenarios.get("secondary", scenarios.get("intraday", "N/A"))} |
| **⚠️ 熔断线** | {scenarios.get("circuit_breaker", scenarios.get("close", "N/A"))} |

**2. 🕵️ 深度逻辑 (Logic)**
* **🛑 熔断价**: {wyckoff.get("stop_loss_price", "N/A")}
* **📝 核心逻辑**: {wyckoff.get("reason", "N/A")}
* **🏦 主力意图**: {wyckoff.get("main_force_analysis", "N/A")}
* **📈 量价结构**: {wyckoff.get("vpa_analysis", "N/A")}
* **🧱 支撑压力**: {wyckoff.get("support_resistance_analysis", "N/A")}

**3. 📊 硬核数据 (Data)**
* **阶段**: `{wyckoff.get("wyckoff_phase", "N/A")}`
* **形态**: 连板数 {q.get("limit_up_count_6d", 0)} | 缩量急跌: {"YES" if q.get("is_shrink_drop") else "NO"}
* **趋势**: {q.get("trend_status", "N/A")} | 量比 {q.get("volume_ratio", 1.0):.2f}
* **点位**: 🟢支撑 {supp} | 🔴压力 {resi}

**4. 📰 情报回溯 (Intel)**
> {news[:300] if news else "无实时新闻"}...

---
"""
        file_path = f"{code}.md"
        with open(file_path, "w", encoding="utf-8") as f:
            f.write(report_content)
        
        send_message(f"✅ *分析完成*: {name} (`{code}`)\\n📄 详见下方报告文件", chat_id)
        
        try:
            url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument"
            with open(file_path, "rb") as f:
                requests.post(url, data={"chat_id": chat_id}, files={"document": f}, timeout=30)
        except: pass
    except Exception as e:
        send_message(f"❌ 分析失败: {e}", chat_id)

'''

new_content = re.sub(old_pattern, new_func, content, flags=re.DOTALL)

with open("tg_bot.py", "w", encoding="utf-8") as f:
    f.write(new_content)

# Verify syntax
import py_compile
try:
    py_compile.compile("tg_bot.py", doraise=True)
    print("✅ V7.2 Patch applied and syntax verified OK")
except py_compile.PyCompileError as e:
    print(f"❌ Syntax error: {e}")
