import akshare as ak
import pandas as pd
import datetime
import logging
import time
import random
import requests
from functools import lru_cache

logging.getLogger().setLevel(logging.ERROR)

# === [Anti-Ban] Global User-Agent Monkeypatch ===
# This forces ALL requests (including those inside akshare) to use our random headers
def get_random_ua():
    user_agents = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0", 
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15"
    ]
    return random.choice(user_agents)

_original_request = requests.Session.request

def patched_request(self, method, url, *args, **kwargs):
    # If no headers provided, initialize dict
    kwargs.setdefault('headers', {})
    # If User-Agent is missing or default, overwrite it
    if 'User-Agent' not in kwargs['headers'] or 'python' in kwargs['headers']['User-Agent']:
        kwargs['headers']['User-Agent'] = get_random_ua()
    return _original_request(self, method, url, *args, **kwargs)

# Apply the patch
requests.Session.request = patched_request
# ================================================

def get_random_headers():
    return {"User-Agent": get_random_ua()}

def with_retry(func, max_retries=5, base_delay=1):
    """增强重试机制：5次重试 + 指数退避 + 随机抖动"""
    # [Anti-Ban] 强制随机抖动 0.5s ~ 1.5s
    time.sleep(random.uniform(0.5, 1.5))
    
    for i in range(max_retries):
        try:
            return func()
        except Exception as e:
            delay = base_delay * (2 ** i) + random.uniform(0, 1)
            if i < max_retries - 1:
                print(f"   🔄 重试 {i+1}/{max_retries} (等待 {delay:.1f}s)...")
                time.sleep(delay)
            else:
                print(f"⚠️ {func.__name__} 失败: {e}")
                raise
@lru_cache(maxsize=128)
def _get_stock_name_cache(symbol, time_bucket):
    """内部缓存函数 (带时间桶) - 优化版: 单只股票查询"""
    try:
        # 使用个股详情接口，避免全市场扫描 (Previous: ak.stock_zh_a_spot_em)
        df = with_retry(lambda: ak.stock_individual_info_em(symbol=symbol))
        # df columns: item, value. We look for '股票简称'
        row = df[df['item'] == '股票简称']
        if not row.empty: return row.iloc[0]['value']
    except Exception as e:
        print(f"⚠️ 获取名称失败 {symbol}: {e}")
    return symbol

def get_stock_name(symbol):
    """Wrapper：每5分钟自动失效的 TTL 缓存"""
    # 300秒(5分钟)一个桶。10:00~10:05 桶号一样，命中缓存。
    bucket = int(time.time() // 300)
    return _get_stock_name_cache(symbol, bucket)

def get_stock_news(symbol):
    try:
        df = ak.stock_news_em(symbol=symbol)
        if df.empty: return "无实时新闻"
        news = []
        for _, row in df.head(3).iterrows():
            date = str(row['发布时间'])[5:16]
            news.append(f"- [{date}] {row['新闻标题']}")
        return "\n".join(news)
    except: return "新闻接口超时"

@lru_cache(maxsize=32)
def _get_csv_cache(symbol, time_bucket):
    """内部缓存函数 (带时间桶)"""
    try:
        end = datetime.datetime.now().strftime("%Y%m%d")
        start = (datetime.datetime.now() - datetime.timedelta(days=800)).strftime("%Y%m%d")
        
        # [Strategy 1] Primary: EastMoney (东方财富)
        try:
            df = with_retry(lambda: ak.stock_zh_a_hist(symbol=symbol, start_date=start, end_date=end, adjust="qfq"), max_retries=3)
        except Exception as e1:
            print(f"⚠️ 东方财富源失败 ({symbol}): {e1} -> 尝试切换新浪源")
            df = pd.DataFrame() # Trigger fallback

        # [Strategy 2] Fallback: Sina (新浪财经)
        if df is None or df.empty:
            try:
                # Sina requires sh/sz prefix: sh600519, sz000001
                sina_prefix = 'sh' if symbol.startswith('6') else 'sz'
                sina_symbol = f'{sina_prefix}{symbol}'
                # Sina returns: date, open, high, low, close, volume
                df = with_retry(lambda: ak.stock_zh_a_daily(symbol=sina_symbol, adjust="qfq"), max_retries=3)
            except Exception as e2:
                print(f"❌ 新浪源也失败 ({symbol}): {e2}")
                return None, None, None

        if df is None or df.empty: return None, None, None
        
        # Column Standardization
        # EastMoney: 日期, 开盘, 收盘, 最高, 最低, 成交量, 涨跌幅
        # Sina: date, open, close, high, low, volume
        if '日期' in df.columns:
            df = df.rename(columns={'日期':'date', '开盘':'open', '收盘':'close', '最高':'high', '最低':'low', '成交量':'volume', '涨跌幅':'pct_chg'})
        
        # Calculate pct_chg for Sina if missing
        if 'pct_chg' not in df.columns and 'close' in df.columns:
            df['pct_chg'] = df['close'].pct_change() * 100
            
        df = df.sort_values('date')
        df_500 = df.tail(600).copy()
        
        # Ensure required columns exist
        required_cols = ['date','open','high','low','close','volume']
        if not all(col in df_500.columns for col in required_cols):
            return None, None, None
            
        csv_str = df_500.tail(500)[required_cols].to_csv(index=False)
        name = get_stock_name(symbol)
        return df_500.tail(500), csv_str, name
    except Exception as e: 
        print(f"❌ 数据获取严重错误 {symbol}: {e}")
        return None, None, None

def get_500day_csv(symbol):
    """Wrapper：5分钟 TTL 缓存"""
    bucket = int(time.time() // 300)
    return _get_csv_cache(symbol, bucket)

def get_hot_concepts_analysis(total_market_amount, fallback_concepts=None):
    """Top 4 热门概念 - 含情报内循环兜底"""
    try:
        df = with_retry(ak.stock_board_concept_name_em, max_retries=5)
        top = df.sort_values(by='涨跌幅', ascending=False).head(4)
        lines = ["\n**🔥 今日四大风口 (API实时)**", "| 概念 | 涨幅 | 热度 | 资金 | 占比 |", "|---|---|---|---|---|"]
        for _, row in top.iterrows():
            name = row['板块名称']
            chg = row['涨跌幅']
            turnover = row['成交额'] if '成交额' in row else 0
            net = row['主力净流入'] if '主力净流入' in row else 0
            score = min(100, int(60 + chg * 10))
            share = (turnover / total_market_amount * 100) if total_market_amount > 0 else 0
            flow = f"{net/1e8:.1f}亿"
            icon = "🔴" if net > 0 else "🟢"
            lines.append(f"| **{name}** | +{chg}% | {'🔥'*(score//25)} | {icon}{flow} | {share:.1f}% |")
        return "\n".join(lines)
    except Exception as e:
        # API 失败，启动情报内循环：使用邮件概念兜底
        if fallback_concepts and len(fallback_concepts) > 0:
            lines = ["\n**📧 今日四大风口 (邮件情报源)**", "| 概念 | 来源 | 说明 |", "|---|---|---|"]
            for concept in fallback_concepts[:4]:
                lines.append(f"| **{concept}** | 邮件提取 | 重点关注 |")
            lines.append(f"\n> ⚠️ *API 接口暂时不可用，已切换至内循环模式*")
            return "\n".join(lines)
        return "\n⚠️ *热门概念源不可用，且邮件中未提取到相关概念*"

def get_market_summary(fallback_concepts=None):
    """新浪源大盘 + 概念兜底"""
    summary = []
    total_vol = 0
    try:
        df = with_retry(ak.stock_zh_index_spot_sina, max_retries=5)
        sh = df[df['代码'] == 'sh000001'].iloc[0]
        sz = df[df['代码'] == 'sz399001'].iloc[0]
        total_vol = float(sh['成交额']) + float(sz['成交额'])
        summary.append(f"### 📊 市场复盘")
        summary.append(f"**上证**: {sh['最新价']} ({sh['涨跌幅']}%) | **深证**: {sz['最新价']} ({sz['涨跌幅']}%)")
        summary.append(f"**两市成交**: {total_vol/1e8:.0f}亿")
    except Exception as e:
        summary.append(f"### 📊 指数获取失败: {e}")
    summary.append(get_hot_concepts_analysis(total_vol, fallback_concepts))
    return "\n".join(summary)
