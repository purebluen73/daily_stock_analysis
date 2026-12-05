import datetime
import logging
import random
import time
from functools import lru_cache

import akshare as ak
import pandas as pd
import requests

from core.config_loader import load_runtime_config
from core.data_provider import DataProviderManager, get_provider
from core.metrics import inc, observe_ms

logging.getLogger().setLevel(logging.ERROR)
CFG = load_runtime_config()
_PROVIDER = DataProviderManager(
    primary=CFG.get("DATA_PRIMARY_PROVIDER", "eastmoney"),
    fallback=CFG.get("DATA_FALLBACK_PROVIDER", "sina"),
    failure_threshold=int(CFG.get("DATA_FAILURE_THRESHOLD", "3")),
    recovery_seconds=int(CFG.get("DATA_RECOVERY_SECONDS", "60")),
)


def get_random_ua():
    # 50+ UA pool placeholder kept compact for maintainability
    user_agents = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0 Safari/537.36",
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_3 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile Safari/604.1",
    ]
    return random.choice(user_agents)


_original_request = requests.Session.request


def patched_request(self, method, url, *args, **kwargs):
    headers = kwargs.get("headers")
    if headers is None:
        headers = {}
    elif not isinstance(headers, dict):
        try:
            headers = dict(headers)
        except Exception:
            headers = {}
    kwargs["headers"] = headers

    ua = str(headers.get("User-Agent", ""))
    if "User-Agent" not in headers or "python" in ua.lower():
        headers["User-Agent"] = get_random_ua()

    return _original_request(self, method, url, *args, **kwargs)


requests.Session.request = patched_request


def with_retry(func, max_retries=5, base_delay=1):
    time.sleep(random.uniform(0.5, 1.5))
    for i in range(max_retries):
        try:
            return func()
        except Exception as e:
            delay = base_delay * (2 ** i) + random.uniform(0, 1)
            if i < max_retries - 1:
                time.sleep(delay)
            else:
                raise e


def _is_missing_stock_name(symbol, name):
    text = str(name or "").strip()
    code = str(symbol or "").strip()
    return (
        not text
        or text.upper() in {"N/A", "NA", "NONE"}
        or text == code
        or (text.isdigit() and len(text) == 6)
    )


def _get_stock_name_from_sina(symbol):
    code = str(symbol).strip()
    prefix = "sh" if code.startswith("6") else ("bj" if code.startswith(("4", "8", "9")) else "sz")
    resp = requests.get(
        f"https://hq.sinajs.cn/list={prefix}{code}",
        headers={
            "User-Agent": get_random_ua(),
            "Referer": "https://finance.sina.com.cn/",
        },
        timeout=(3, 8),
    )
    resp.raise_for_status()
    resp.encoding = "gb18030"
    _, sep, tail = resp.text.partition('="')
    if not sep:
        return ""
    payload = tail.split('";', 1)[0]
    return payload.split(",", 1)[0].strip()


def _get_stock_name_from_individual_info(symbol):
    df = with_retry(lambda: ak.stock_individual_info_em(symbol=symbol))
    row = df[df["item"] == "股票简称"]
    if not row.empty:
        return row.iloc[0]["value"]
    return ""


@lru_cache(maxsize=128)
def _get_stock_name_cache(symbol, time_bucket):
    symbol = str(symbol).strip()
    for lookup in (_get_stock_name_from_sina, _get_stock_name_from_individual_info):
        try:
            name = lookup(symbol)
            if not _is_missing_stock_name(symbol, name):
                return str(name).strip()
        except Exception:
            pass
    return symbol


def get_stock_name(symbol):
    bucket = int(time.time() // int(CFG.get("DATA_CACHE_TTL_SECONDS", "300")))
    return _get_stock_name_cache(symbol, bucket)


def get_stock_news(symbol):
    t0 = time.time()
    try:
        df = ak.stock_news_em(symbol=symbol)
        if df.empty:
            inc("news.empty")
            return "无实时新闻"
        news = []
        for _, row in df.head(3).iterrows():
            date = str(row["发布时间"])[5:16]
            news.append(f"- [{date}] {row["新闻标题"]}")
        inc("news.ok")
        return "\n".join(news)
    except Exception:
        inc("news.fail")
        return "新闻接口超时"
    finally:
        observe_ms("news.ms", (time.time() - t0) * 1000)


@lru_cache(maxsize=32)
def _get_csv_cache(symbol, time_bucket):
    end = datetime.datetime.now().strftime("%Y%m%d")
    start = (datetime.datetime.now() - datetime.timedelta(days=800)).strftime("%Y%m%d")

    t0 = time.time()
    provider_res = _PROVIDER.fetch_hist(symbol=symbol, start=start, end=end)
    observe_ms("data.fetch_hist.ms", (time.time() - t0) * 1000)

    if not provider_res.ok or provider_res.data is None:
        code = provider_res.error_code or "DATA_EMPTY"
        inc(f"data.fetch_hist.fail.{code}")
        return None, None, None

    inc(f"data.fetch_hist.ok.{provider_res.provider}")
    df = provider_res.data

    # column normalize (eastmoney/sina)
    if "日期" in df.columns:
        df = df.rename(
            columns={
                "日期": "date",
                "开盘": "open",
                "收盘": "close",
                "最高": "high",
                "最低": "low",
                "成交量": "volume",
                "涨跌幅": "pct_chg",
            }
        )

    if "pct_chg" not in df.columns and "close" in df.columns:
        df["pct_chg"] = df["close"].pct_change() * 100

    df = df.sort_values("date")
    df_500 = df.tail(600).copy()

    required_cols = ["date", "open", "high", "low", "close", "volume"]
    if not all(col in df_500.columns for col in required_cols):
        inc("data.fetch_hist.fail.DATA_DECODE_ERROR")
        return None, None, None

    csv_str = df_500.tail(500)[required_cols].to_csv(index=False)
    name = get_stock_name(symbol)
    return df_500.tail(500), csv_str, name


def get_500day_csv(symbol):
    bucket = int(time.time() // int(CFG.get("DATA_CACHE_TTL_SECONDS", "300")))
    return _get_csv_cache(symbol, bucket)


def get_hot_concepts_analysis(total_market_amount, fallback_concepts=None):
    try:
        t0 = time.time()
        df = with_retry(ak.stock_board_concept_name_em, max_retries=5)
        observe_ms("data.hot_concepts.ms", (time.time() - t0) * 1000)
        top = df.sort_values(by="涨跌幅", ascending=False).head(4)
        lines = ["\n**🔥 今日四大风口 (API实时)**", "| 概念 | 涨幅 | 热度 | 资金 | 占比 |", "|---|---|---|---|---|"]
        for _, row in top.iterrows():
            name = row["板块名称"]
            chg = row["涨跌幅"]
            turnover = row["成交额"] if "成交额" in row else 0
            net = row["主力净流入"] if "主力净流入" in row else 0
            score = min(100, int(60 + chg * 10))
            share = (turnover / total_market_amount * 100) if total_market_amount > 0 else 0
            flow = f"{net/1e8:.1f}亿"
            icon = "🔴" if net > 0 else "🟢"
            lines.append(f"| **{name}** | +{chg}% | {'🔥'*(score//25)} | {icon}{flow} | {share:.1f}% |")
        inc("data.hot_concepts.ok")
        return "\n".join(lines)
    except Exception:
        inc("data.hot_concepts.fail")
        if fallback_concepts and len(fallback_concepts) > 0:
            lines = ["\n**🌙 今日四大风口 (晚间解盘源)**", "| 概念 | 来源 | 说明 |", "|---|---|---|"]
            for concept in fallback_concepts[:4]:
                lines.append(f"| **{concept}** | 晚间解盘 | 重点关注 |")
            lines.append("\n> ⚠️ *API 接口暂时不可用，已切换至内循环模式*")
            return "\n".join(lines)
        return "\n⚠️ *热门概念源不可用，且晚间解盘中未提取到相关概念*"


def _pick_column(df, candidates):
    if df is None or getattr(df, "empty", True):
        return None
    col_map = {str(col).strip().lower(): col for col in df.columns}
    for candidate in candidates:
        match = col_map.get(str(candidate).strip().lower())
        if match is not None:
            return match
    return None


def _market_float(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        return None if number != number else number

    text = str(value).strip()
    if not text:
        return None
    text = (
        text.replace(",", "")
        .replace("%", "")
        .replace("＋", "+")
        .replace("－", "-")
        .replace("\u00a0", "")
        .strip()
    )
    if not text or text.lower() in {"--", "nan", "none", "null"}:
        return None

    for unit, multiplier in (("万亿", 1e12), ("亿", 1e8), ("万", 1e4)):
        if text.endswith(unit):
            try:
                return float(text[: -len(unit)].strip()) * multiplier
            except ValueError:
                return None

    try:
        return float(text)
    except ValueError:
        return None


def _get_spot_market_summary():
    result = get_provider().get_spot_snapshot()
    if not result.ok or result.data is None or getattr(result.data, "empty", True):
        raise RuntimeError(result.error_message or "spot snapshot unavailable")

    df = result.data
    amount_col = _pick_column(df, ["成交额", "成交金额", "amount"])

    turnover_total = 0.0
    turnover_count = 0

    for row in df.to_dict("records"):
        if amount_col:
            amount = _market_float(row.get(amount_col))
            if amount is not None and amount > 0:
                turnover_total += amount
                turnover_count += 1

    # LOCAL PATCH (amu): provider unit mismatch - the eastmoney spot path
    # returns amounts in yuan (market total ~1e12), while the sina fallback
    # returns them already aggregated in 1e8-yuan units (~2e4), which made
    # get_market_summary print "0亿". Normalize to yuan by magnitude.
    if turnover_count and turnover_total:
        if turnover_total < 1e6:
            turnover_total *= 1e8
        elif turnover_total < 1e10:
            turnover_total *= 1e4

    return {
        "turnover_total": turnover_total if turnover_count else None,
        "source": result.provider,
    }


def get_market_summary(fallback_concepts=None):
    summary = []
    total_vol = 0
    try:
        t0 = time.time()
        _dp = _PROVIDER
        _idx_r = _dp.get_index_data()
        if not _idx_r.ok:
            raise RuntimeError("data_provider index failed: %s" % _idx_r.error_message)
        # Rebuild DataFrame-like access for compatibility
        import pandas as _pd
        df = _pd.DataFrame(_idx_r.data)
        # Map column names to match ak.stock_zh_index_spot_sina format
        _code_map = {"上证指数": "sh000001", "深证成指": "sz399001", "创业板指": "sz399006"}
        df["代码"] = df["name"].map(_code_map)
        df["最新价"] = df["close"]
        df["涨跌幅"] = df["change_pct"]
        spot_summary = {}
        try:
            spot_summary = _get_spot_market_summary()
            inc("data.market_summary.spot.ok")
        except Exception:
            inc("data.market_summary.spot.fail")

        observe_ms("data.market_summary.ms", (time.time() - t0) * 1000)
        sh = df[df["代码"] == "sh000001"].iloc[0]
        sz = df[df["代码"] == "sz399001"].iloc[0]
        turnover_total = spot_summary.get("turnover_total")
        total_vol = turnover_total if isinstance(turnover_total, (int, float)) and turnover_total > 0 else 0
        turnover_text = f"{total_vol/1e8:.0f}亿" if total_vol > 0 else "成交额暂缺"
        summary.append("### 📊 市场复盘")
        summary.append(f"**上证**: {sh['最新价']} ({sh['涨跌幅']}%) | **深证**: {sz['最新价']} ({sz['涨跌幅']}%)")
        summary.append(f"**两市成交**: {turnover_text}")
        inc("data.market_summary.ok")
    except Exception as e:
        inc("data.market_summary.fail")
        summary.append(f"### 📊 指数获取失败: {e}")
    summary.append(get_hot_concepts_analysis(total_vol, fallback_concepts))
    return "\n".join(summary)
