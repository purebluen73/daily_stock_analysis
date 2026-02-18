"""
[V8.0] 盘中静默模拟守护进程 (Evolution Daemon)
L1-L5 五层认知架构:
  L1 本能层 → 数据有效性过滤 (停牌/异常跳过)
  L2 直觉层 → Python 量比/乖离硬计算 (唤醒阈值过滤)
  L3 推理层 → LLM 介入 (读取个股记忆)
  L4 决策层 → LLM 模拟 BUY/WAIT
  L5 元认知层 → 快照落盘 (含 vol_ratio, 防未来函数泄露)

运行方式: crontab 09:25 启动, 15:05 pkill -f evolution_daemon.py
"""
import os
import json
import time
import random
import re
import logging
from datetime import datetime, timedelta
from pathlib import Path

import akshare as ak
import pandas as pd

from stock_analyzer import StockTrendAnalyzer
from utils.anti_spider import twin_dynamic_sleep, get_random_headers

# === 日志配置 ===
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('evolution.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"


# ==================== 工具函数 ====================

def load_config():
    """读取 config.toml"""
    config = {}
    config_path = BASE_DIR / "config.toml"
    if config_path.exists():
        with open(config_path, encoding='utf-8') as f:
            for line in f:
                if "=" in line and not line.strip().startswith("#"):
                    k, v = line.split("=", 1)
                    config[k.strip()] = v.strip().replace('"', '').replace("'", "")
    return config


def load_json(filepath):
    """安全加载 JSON (dict 或 list)"""
    try:
        with open(filepath, 'r', encoding='utf-8') as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        # 根据文件名推断默认类型
        if 'simulation' in str(filepath):
            return []
        return {}


def save_json(filepath, data):
    """安全保存 JSON"""
    filepath = Path(filepath)
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def append_to_json(filepath, record):
    """追加记录到 JSON 数组"""
    data = load_json(filepath)
    if not isinstance(data, list):
        data = []
    data.append(record)
    save_json(filepath, data)


def is_trading_time():
    """判断当前是否在 A 股交易时间内 (09:30-11:30, 13:00-15:00)"""
    now = datetime.now()
    if now.weekday() >= 5:  # 周末
        return False
    hour, minute = now.hour, now.minute
    t = hour * 60 + minute
    morning = (9 * 60 + 30 <= t <= 11 * 60 + 30)
    afternoon = (13 * 60 <= t <= 15 * 60)
    return morning or afternoon


def get_watch_list():
    """
    获取监控池:
    - B类: 自选股 (target_stocks.json)
    - A类: 邮件股 (data/market_sentiment.json 中的 hot_stocks)
    """
    stocks = set()

    # B类: 自选股
    target_path = BASE_DIR / "target_stocks.json"
    if target_path.exists():
        try:
            with open(target_path) as f:
                data = json.load(f)
                for code in data.get("codes", []):
                    stocks.add(str(code).strip())
        except Exception:
            pass

    # A类: 邮件热门股
    sentiment_path = DATA_DIR / "market_sentiment.json"
    if sentiment_path.exists():
        try:
            with open(sentiment_path) as f:
                data = json.load(f)
                for code in data.get("hot_stocks", []):
                    stocks.add(str(code).strip())
        except Exception:
            pass

    return list(stocks)


def fetch_history_batch(codes):
    """
    批量获取历史日线数据 (每只60天)
    返回 {code: DataFrame} 字典。一天只需调用一次。
    列名统一为: date, open, close, high, low, volume
    """
    history_cache = {}
    end_date = datetime.now().strftime("%Y%m%d")
    start_date = (datetime.now() - timedelta(days=90)).strftime("%Y%m%d")

    for code in codes:
        try:
            df = ak.stock_zh_a_hist(
                symbol=code, period="daily",
                start_date=start_date, end_date=end_date, adjust="qfq"
            )
            if df is not None and len(df) >= 5:
                # 统一列名 (akshare 返回中文列名)
                col_map = {
                    '日期': 'date', '开盘': 'open', '收盘': 'close',
                    '最高': 'high', '最低': 'low', '成交量': 'volume',
                    '涨跌幅': 'pct_chg', '换手率': 'turnover'
                }
                df = df.rename(columns=col_map)
                history_cache[code] = df
                logger.debug(f"历史数据: {code} ({len(df)} 天)")
            twin_dynamic_sleep("interval")  # 反爬间隔
        except Exception as e:
            logger.warning(f"获取 {code} 历史数据失败: {e}")

    return history_cache


def create_llm_client(config):
    """创建 OpenAI 兼容客户端"""
    try:
        from openai import OpenAI
        return OpenAI(
            api_key=config.get("OPENAI_API_KEY", ""),
            base_url=config.get("OPENAI_BASE_URL", "https://api.openai.com/v1")
        )
    except Exception as e:
        logger.error(f"LLM 客户端初始化失败: {e}")
        return None


# ==================== L3/L4: LLM 盘中推理 ====================

def llm_intraday_think(client, model, context, metrics, memory, code, name):
    """
    L3/L4 推理层: 给出 BUY/WAIT/SELL 模拟决策
    """
    prompt = f"""**【盘中静默模拟 - V8.0 进化系统】**
你是 A 股量化系统的盘中观察者。基于以下数据，给出模拟交易决策。

**当前环境 (A: 邮件方针)**:
- 情绪: {context.get('sentiment', '未知')}
- 温度: {context.get('temperature', '未知')}

**个股实时数据** ({name} {code}):
- 现价: {metrics['current_price']}
- 量比: {metrics['vol_ratio']} (>1.8=放量攻击, <0.6=严重缩量)
- 乖离率: {metrics['bias']}% (偏离5日线)
- 已开盘分钟: {metrics['minutes_elapsed']}

**个股历史记忆**:
{json.dumps(memory, ensure_ascii=False, indent=2) if memory else '无历史前科'}

**请严格输出以下 JSON (不要加其他文字)**:
{{
    "action": "BUY / WAIT / SELL",
    "reason": "决策依据 (≤50字)",
    "confidence": 70
}}"""

    try:
        resp = client.chat.completions.create(
            model=model,
            messages=[{"role": "user", "content": prompt}],
            temperature=0.2,
            max_tokens=500
        )
        text = resp.choices[0].message.content
        match = re.search(r'\{[^{}]*\}', text, re.DOTALL)
        if match:
            result = json.loads(match.group())
            # 确保必要字段
            result.setdefault("action", "WAIT")
            result.setdefault("reason", "")
            result.setdefault("confidence", 50)
            return result
    except Exception as e:
        logger.error(f"LLM 盘中推理失败 ({code}): {e}")

    return {"action": "WAIT", "reason": "LLM 调用失败", "confidence": 0}


# ==================== 主循环 ====================

def run_daemon():
    """盘中静默模拟主循环"""
    logger.info("=" * 60)
    logger.info("🧬 V8.0 Evolution Daemon 启动")
    logger.info(f"⏰ 当前时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 60)

    config = load_config()
    evo_config = load_json(DATA_DIR / "evolution_config.json")
    thresholds = evo_config.get("awakening_thresholds", {})
    vol_cond = thresholds.get("volume_conditions", {})
    price_cond = thresholds.get("price_conditions", {})

    # LLM 客户端
    client = create_llm_client(config)
    model = config.get("OPENAI_MODEL", "gpt-4o-mini")
    if not client:
        logger.error("❌ 无法初始化 LLM 客户端，退出")
        return

    analyzer = StockTrendAnalyzer()

    # 启动反爬抖动 (破坏整点特征)
    twin_dynamic_sleep("start")

    # 加载市场上下文 (A: 昨晚方针)
    market_context = load_json(DATA_DIR / "market_sentiment.json")

    # 获取监控池并预加载历史数据 (每日只需一次)
    stocks = get_watch_list()
    if not stocks:
        logger.warning("⚠️ 监控池为空 (无自选股/邮件股)，退出")
        return

    logger.info(f"📋 监控池: {len(stocks)} 只 → {stocks}")
    logger.info("📊 正在加载历史数据...")
    history_cache = fetch_history_batch(stocks)
    logger.info(f"✅ 历史数据就绪: {len(history_cache)}/{len(stocks)} 只成功")

    # 主轮询循环
    cycle = 0
    total_awakened = 0

    while is_trading_time():
        cycle += 1
        now_str = datetime.now().strftime('%H:%M:%S')
        logger.info(f"--- 轮询 #{cycle} ({now_str}) ---")

        # 刷新全市场实时数据 (每轮一次 API 调用)
        try:
            realtime_df = ak.stock_zh_a_spot_em()
            logger.info(f"实时行情刷新成功 ({len(realtime_df)} 只)")
        except Exception as e:
            logger.error(f"实时行情获取失败: {e}")
            time.sleep(60)
            continue

        awakened_this_round = 0

        for code in stocks:
            try:
                # === L1: 本能层 (数据有效性) ===
                row = realtime_df[realtime_df['代码'] == code]
                if row.empty:
                    continue
                row = row.iloc[0]

                current_price = float(row['最新价'])
                if current_price <= 0:  # 停牌
                    continue

                current_vol = float(row['成交量'])
                pct_change = float(row['涨跌幅'])
                name = str(row['名称'])

                # === L2: 直觉层 (Python 量比/乖离计算) ===
                df_hist = history_cache.get(code)
                if df_hist is None or len(df_hist) < 5:
                    continue

                realtime_data = {
                    'current_price': current_price,
                    'volume': current_vol,
                    'time': datetime.now().strftime("%H:%M:%S")
                }
                metrics = analyzer.calculate_realtime_metrics(df_hist, realtime_data)

                # 唤醒判定
                vol_ratio = metrics['vol_ratio']
                bias = abs(metrics['bias'])
                is_awakened = False

                if vol_ratio >= vol_cond.get('min_vol_ratio_attack', 1.8):
                    is_awakened = True
                    logger.info(f"🔔 [{code} {name}] 量比放攻: {vol_ratio}")
                elif vol_ratio <= vol_cond.get('max_vol_ratio_decay', 0.6):
                    is_awakened = True
                    logger.info(f"🔔 [{code} {name}] 严重缩量: {vol_ratio}")

                if abs(pct_change) >= abs(price_cond.get('instant_surge_pct', 2.0)):
                    is_awakened = True
                    logger.info(f"🔔 [{code} {name}] 价格异动: {pct_change}%")

                if bias >= price_cond.get('bias_limit', 5.0):
                    is_awakened = True
                    logger.info(f"🔔 [{code} {name}] 乖离过大: {metrics['bias']}%")

                if not is_awakened:
                    twin_dynamic_sleep("interval")
                    continue

                awakened_this_round += 1
                total_awakened += 1

                # === L3/L4: 推理层 (LLM 介入) ===
                stock_memory_all = load_json(DATA_DIR / "stock_memory.json")
                memory = stock_memory_all.get(code, {})

                simulation_result = llm_intraday_think(
                    client, model, market_context, metrics, memory, code, name
                )

                # === L5: 元认知落盘 (Snapshot) ===
                record = {
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "code": code,
                    "name": name,
                    "context_fingerprint": {
                        "sentiment": market_context.get("sentiment", "未知"),
                        "temperature": market_context.get("temperature", "未知")
                    },
                    "snapshot": {
                        "price": metrics['current_price'],
                        "vol_ratio": metrics['vol_ratio'],
                        "ma_bias": metrics['bias'],
                        "pct_change": pct_change
                    },
                    "simulated_decision": simulation_result.get("action", "WAIT"),
                    "llm_reason": simulation_result.get("reason", ""),
                    "confidence": simulation_result.get("confidence", 0)
                }
                append_to_json(DATA_DIR / "intraday_simulation.json", record)
                logger.info(
                    f"📝 [{code} {name}] 决策={simulation_result['action']} "
                    f"| 量比={vol_ratio} | {simulation_result['reason']}"
                )

                twin_dynamic_sleep("interval")

            except Exception as e:
                logger.error(f"处理 {code} 异常: {e}", exc_info=True)
                continue

        logger.info(f"✅ 轮询 #{cycle} 完成: {len(stocks)} 只监控, {awakened_this_round} 只唤醒")

        # 大周期休眠 (5分钟 + 随机抖动)
        sleep_base = evo_config.get("sleep_settings", {}).get("base_interval", 300)
        jitter_range = evo_config.get("sleep_settings", {}).get("jitter_range", [2, 5])
        sleep_total = sleep_base + random.uniform(*jitter_range)
        logger.info(f"💤 休眠 {sleep_total:.0f} 秒...")
        time.sleep(sleep_total)

    logger.info(f"⏹️ Evolution Daemon 退出 | 总轮询: {cycle} 次, 总唤醒: {total_awakened} 次")


if __name__ == "__main__":
    run_daemon()
