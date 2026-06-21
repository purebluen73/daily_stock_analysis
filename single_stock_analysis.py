#!/usr/bin/env python3
"""Manual single-stock report entrypoint for the unified task runner."""
from __future__ import annotations

import argparse
import datetime
import json
import logging
import pathlib
import sys
import time

from concept_db import get_concept_tag
from core.config_loader import load_runtime_config
from core.risk_control import apply_risk_policy
from core.technical_signals import collect_technical_signals
from data_fetcher import get_500day_csv, get_market_summary, get_stock_news
from llm_strategy import FusionStrategy
from stock_analyzer import StockTrendAnalyzer

BASE_DIR = pathlib.Path(__file__).resolve().parent
CFG = load_runtime_config()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [single_stock_analysis] %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("single_stock_analysis")


def _clean_marker_value(value) -> str:
    return str(value or "").replace("\r", " ").replace("\n", " ").strip()


def _load_evening_context():
    concepts = []
    sentiment = "无"
    path = BASE_DIR / "evening_review_stocks.json"
    if not path.exists():
        return concepts, sentiment
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            raw_concepts = data.get("source_concepts", [])
            if isinstance(raw_concepts, list):
                concepts = [str(x).strip() for x in raw_concepts if str(x).strip()]
            sentiment = str(data.get("market_sentiment", "无") or "无")
    except Exception as exc:
        logger.warning("Failed to load evening review context: %s", exc)
    return concepts, sentiment


def _safe_first(value, default="N/A"):
    if isinstance(value, (list, tuple)) and value:
        return value[0]
    return default


def _fmt_level(value):
    try:
        return f"{float(value):.2f}"
    except (TypeError, ValueError):
        return "N/A"


def _technical_evidence_text(payload):
    if not isinstance(payload, dict) or not payload:
        return "1H技术指标: N/A"
    if payload.get("status") != "ready":
        return f"1H技术指标不可用({payload.get('reason', 'unknown')})，不作为扣分项"
    di = payload.get("double_inside_1h") or {}
    ma = payload.get("ma_1h") or {}
    state = di.get("state", "none")
    if state == "triggered":
        di_text = "1H双孕线上破"
    elif state == "active_setup":
        di_text = "1H双孕线压缩中"
    elif state == "failed":
        di_text = "1H双孕线失败"
    else:
        di_text = "1H双孕线未触发"
    above = "站上" if ma.get("close_above_ma30") else "未站上"
    parts = [
        di_text,
        f"1H收盘{above}MA30(close={_fmt_level(ma.get('close'))}, MA30={_fmt_level(ma.get('ma30'))})",
    ]
    evidence = payload.get("evidence") or {}
    if evidence.get("attack"):
        parts.append("进攻证据: " + "、".join(str(x) for x in evidence.get("attack", [])[:3]))
    if evidence.get("risk"):
        parts.append("风险证据: " + "、".join(str(x) for x in evidence.get("risk", [])[:3]))
    return "；".join(parts)


def _build_report(code: str) -> tuple[str, pathlib.Path, int]:
    t0 = time.time()
    df, csv_text, name = get_500day_csv(code)
    if df is None:
        raise ValueError("stock_data_unavailable")

    news = get_stock_news(code)
    concepts, sentiment = _load_evening_context()
    try:
        market_summary = get_market_summary(fallback_concepts=concepts)
    except Exception as exc:
        logger.warning("Failed to load market summary: %s", exc)
        market_summary = "### 📊 市场数据获取中..."

    quant = StockTrendAnalyzer().analyze(df, code)
    quant.technical_signals = collect_technical_signals(code)
    q = quant.to_dict()
    wyckoff = FusionStrategy().analyze(code, name, q, csv_text, news, concepts, sentiment)
    wyckoff = apply_risk_policy(wyckoff, q, CFG)

    dec = wyckoff.get("final_decision", "N/A")
    scenarios = wyckoff.get("scenarios", {}) or {}
    icon = "🟢" if "BUY" in dec else ("🔥" if "HOLD" in dec else ("⚫" if "SELL" in dec else "⚪"))

    current_price = q.get("current_price") or 0
    ma5_val = q.get("ma5", current_price) or current_price
    bias = (current_price - ma5_val) / ma5_val * 100 if ma5_val else 0
    support = _safe_first(q.get("support") or q.get("support_levels"))
    resistance = _safe_first(q.get("resistance") or q.get("resistance_levels"))
    volume_ratio = q.get("volume_ratio", q.get("volume_ratio_5d", 1.0)) or 1.0
    demon_tag = "👹 **妖股认证 (6天4板)**" if q.get("is_demon") else ""
    news_text = (news or "无实时新闻").replace(chr(10), " ")[:200]
    technical_text = _technical_evidence_text(q.get("technical_signals") or {})

    report_content = f"""# 📅 {name} ({code}) 威科夫深度分析报告
日期: {datetime.date.today()}

{market_summary}

### ⚔️ 晚间解盘作战方针
> **{sentiment}**

### 📖 威科夫阶段速查表
* **Phase A**: 停止行为 (PS, SC, AR)
* **Phase B**: 因果构建 (震荡吸筹)
* **Phase C**: 测试确认 (Spring/LPS)
* **Phase D**: 趋势形成 (SOS/JAC)
* **Phase E**: 主升/主跌 (Markup)

---

## {icon} {name} ({code}) {get_concept_tag(code)} {demon_tag}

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
* **趋势**: {q.get("trend_status", "N/A")} | 量比 {float(volume_ratio):.2f}
* **点位**: 🟢支撑 {support} | 🔴压力 {resistance}
* **指标信号**: {technical_text}

**4. 📰 情报回溯 (Intel)**
> {news_text}...

---
"""
    report_path = (BASE_DIR / f"{code}.md").resolve()
    report_path.write_text(report_content, encoding="utf-8")
    elapsed = int(time.time() - t0)
    return str(name), report_path, elapsed


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Generate one manual single-stock report.")
    parser.add_argument("code", help="6-digit stock code")
    args = parser.parse_args(argv)

    code = str(args.code).strip()
    if not code.isdigit() or len(code) != 6:
        print("TASK_ERROR=INVALID_STOCK_CODE", flush=True)
        return 2

    try:
        name, report_path, elapsed = _build_report(code)
        print(f"TASK_RESULT_REPORT={report_path}", flush=True)
        print(f"TASK_RESULT_NAME={_clean_marker_value(name)}", flush=True)
        print(f"TASK_RESULT_ELAPSED={elapsed}", flush=True)
        return 0
    except Exception:
        logger.exception("single stock analysis failed")
        print("TASK_ERROR=SINGLE_STOCK_ANALYSIS_FAILED", flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
