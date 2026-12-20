import math
import random
import re
import time
from datetime import date, datetime, time as wall_time, timedelta
from functools import lru_cache

import akshare as ak
import pandas as pd
import requests

from core.config_loader import load_runtime_config
from core.data_provider import (
    DataProviderManager, ProviderResult, _validate_code, get_provider, is_fresh_quote_time,
)
from core.feed_schema import feed_columns, finite_number, numeric_column, unique_rows
from core.market_pit import PITCutoff, as_market_time, last_closed_day, market_timestamp, timestamp_at_cutoff
from core.metrics import inc, observe_ms
from core.run_quality import DEFENSE_FIELDS, is_defensive
from core.stock_symbol import exchange_prefix
from core.trading_calendar import MARKET_TZ
from utils.anti_spider import quote_user_agent as get_random_ua

CFG = load_runtime_config()
_PROVIDER = DataProviderManager(
    primary=CFG.get("DATA_PRIMARY_PROVIDER", "eastmoney"),
    fallback=CFG.get("DATA_FALLBACK_PROVIDER", "sina"),
    failure_threshold=int(CFG.get("DATA_FAILURE_THRESHOLD", "3")),
    recovery_seconds=int(CFG.get("DATA_RECOVERY_SECONDS", "60")),
)


_original_request = requests.Session.request
_SINA_NAME_ROW = re.compile(r'(?:var\s+)?(?P<key>[A-Za-z_][A-Za-z_0-9]*)\s*=\s*"(?P<name>[^",\r\n]+),[^"\r\n]*";')


class _MarketSummary(str):
    """Keep the public text result while passing source quality to the report builder."""

    def __new__(cls, text, *, defensive):
        summary = super().__new__(cls, text)
        summary.quality = DEFENSE_FIELDS.copy() if defensive else {"run_quality": "NORMAL", "eval_eligible": True}
        return summary


class _BlockedHistory(tuple):
    """An unavailable history with the existing (frame, csv, name) result shape."""

    def __new__(cls):
        result = super().__new__(cls, (None, None, None))
        result.quality = DEFENSE_FIELDS.copy()
        return result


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
        except Exception:
            if i == max_retries - 1:
                raise
            time.sleep(base_delay * (2 ** i) + random.uniform(0, 1))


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
    exchange = exchange_prefix(symbol)
    if not exchange:
        return ""
    quote_symbol = exchange + symbol
    resp = requests.get(
        f"https://hq.sinajs.cn/list={quote_symbol}",
        headers={
            "User-Agent": get_random_ua(),
            "Referer": "https://finance.sina.com.cn/",
        },
        timeout=(3, 8),
    )
    resp.raise_for_status()
    resp.encoding = "gb18030"
    match = _SINA_NAME_ROW.fullmatch(resp.text.strip())
    if match is None or match["key"] != f"hq_str_{quote_symbol}":
        return ""
    return match["name"].strip()


def _get_stock_name_from_individual_info(symbol):
    df = with_retry(lambda: ak.stock_individual_info_em(symbol=symbol))
    columns = feed_columns(df, {"item": (), "value": ()}, ("item", "value"))
    if columns is None:
        return ""
    values = df.loc[df[columns["item"]].eq("股票简称"), columns["value"]]
    names = {name.strip() for name in values if isinstance(name, str) and name.strip()}
    return names.pop() if len(names) == 1 else ""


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


def report_data_cutoff(report_day: date, now: datetime) -> datetime:
    return min(as_market_time(now), datetime.combine(report_day, wall_time(21), MARKET_TZ))


def _bounded_report_cutoff(cutoff: datetime | str | None) -> PITCutoff | None:
    now = datetime.now(MARKET_TZ)
    if cutoff is None:
        return PITCutoff(now, report_data_cutoff(now.date(), now))
    requested = market_timestamp(cutoff)
    return PITCutoff(now, requested) if requested is not None else None


def _parse_stock_news(frame, cutoff: PITCutoff) -> list[tuple[pd.Timestamp, str]]:
    schema = {"published": ("发布时间",), "title": ("新闻标题",), "link": ("新闻链接",)}
    columns = feed_columns(frame, schema, ("published", "title"))
    if columns is None:
        return []
    news = {}
    for row in frame[list(columns.values())].itertuples(index=False, name=None):
        values = dict(zip(columns, row))
        published = timestamp_at_cutoff(values["published"], cutoff)
        title = values["title"]
        if published is None or not isinstance(title, str) or not title.strip():
            continue
        item = published, " ".join(title.split())
        link = values.get("link")
        key = link.strip() if isinstance(link, str) and link.strip() else item
        prior = news.setdefault(key, item)
        if prior != item:
            news[key] = None
    return [item for item in news.values() if item is not None]


def get_stock_news(symbol, *, cutoff: datetime | str | None = None):
    """Summarize up to three articles by the Beijing report cutoff (21:00 by default)."""
    t0 = time.time()
    try:
        latest = _bounded_report_cutoff(cutoff)
        if latest is None or not _validate_code(symbol):
            inc("news.empty")
            return "无实时新闻"
        news = _parse_stock_news(ak.stock_news_em(symbol=symbol), latest)
        if not news:
            inc("news.empty")
            return "无实时新闻"
        inc("news.ok")
        return "\n".join(f"- [{published:%m-%d %H:%M}] {title}" for published, title in news[:3])
    except Exception:
        inc("news.fail")
        return "新闻接口超时"
    finally:
        observe_ms("news.ms", (time.time() - t0) * 1000)


@lru_cache(maxsize=32)
def _get_csv_cache(symbol, time_bucket, end_day: date, cutoff: pd.Timestamp):
    start = (end_day - timedelta(days=800)).strftime("%Y%m%d")

    t0 = time.time()
    provider_res = _PROVIDER.fetch_hist(symbol=symbol, start=start, end=cutoff.isoformat())
    observe_ms("data.fetch_hist.ms", (time.time() - t0) * 1000)

    if is_defensive(getattr(provider_res, "__dict__", {})):
        return _BlockedHistory()
    if not provider_res.ok or provider_res.data is None or provider_res.data.empty:
        code = provider_res.error_code or "DATA_EMPTY"
        inc(f"data.fetch_hist.fail.{code}")
        return _BlockedHistory() if symbol.startswith("900") else (None, None, None)

    inc(f"data.fetch_hist.ok.{provider_res.provider}")
    df = provider_res.data

    required_cols = ["date", "open", "high", "low", "close", "volume"]
    if not all(col in df for col in required_cols):
        inc("data.fetch_hist.fail.DATA_DECODE_ERROR")
        return None, None, None

    if "pct_chg" not in df.columns and "close" in df.columns:
        df = df.assign(pct_chg=df["close"].pct_change() * 100)

    df_500 = df.tail(500).copy()
    csv_str = df_500[required_cols].to_csv(index=False)
    name = get_stock_name(symbol)
    return df_500, csv_str, name


def get_500day_csv(symbol, *, cutoff: datetime | str | None = None):
    latest = _bounded_report_cutoff(cutoff)
    if latest is None:
        inc("data.fetch_hist.fail.INVALID_INPUT")
        return None, None, None
    bucket = int(time.time() // int(CFG.get("DATA_CACHE_TTL_SECONDS", "300")))
    history = _get_csv_cache(str(symbol).strip(), bucket, last_closed_day(latest), latest.until)
    frame, csv_str, name = history
    return (frame.copy(), csv_str, name) if frame is not None else history


def _concept_name(value):
    if isinstance(value, str) and value.strip() and not any(char in value for char in "|\r\n"):
        return value.strip()
    return None


def _fetch_live_concepts():
    try:
        t0 = time.time()
        df = with_retry(ak.stock_board_concept_name_em, max_retries=5)
        observed = datetime.now(MARKET_TZ)
        observe_ms("data.hot_concepts.ms", (time.time() - t0) * 1000)
        schema = {"name": ("板块名称",), "change_pct": ("涨跌幅",), "amount": ("成交额",), "net": ("主力净流入",)}
        columns = feed_columns(df, schema, ("name", "change_pct"))
        if columns is None:
            raise ValueError("unknown concept board schema")
        boards = pd.DataFrame({
            "name": df[columns["name"]].map(_concept_name),
            "change_pct": numeric_column(df[columns["change_pct"]]),
            **{field: numeric_column(df[columns[field]]) if field in columns else None
               for field in ("amount", "net")},
        }).dropna(subset=["name", "change_pct"])
        top = unique_rows(boards, "name", list(boards.columns)).sort_values("change_pct", ascending=False).head(4)
        if top.empty:
            raise ValueError("empty concept board")
        inc("data.hot_concepts.ok")
        return top, observed
    except Exception:
        inc("data.hot_concepts.fail")
        return None


def _render_concepts(source, live=None, total_market_amount=None):
    if live is not None:
        lines = ["\n**🔥 四大风口 (API 当前返回)**", "| 概念 | 涨幅 | 热度 | 资金 | 占比 |", "|---|---|---|---|---|"]
        for name, chg, amount, net in live.itertuples(index=False, name=None):
            score = int(max(0, min(100, 60 + chg * 10)))
            share = "暂缺"
            if pd.notna(amount) and total_market_amount and total_market_amount > 0:
                share = f"{amount / total_market_amount * 100:.1f}%"
            funds = "暂缺"
            if pd.notna(net):
                icon = "🔴" if net > 0 else "🟢"
                funds = f"{icon}{net / 1e8:.1f}亿"
            lines.append(f"| **{name}** | +{chg}% | {'🔥'*(score//25)} | {funds} | {share} |")
        return "\n".join(lines)
    if not isinstance(source, (list, tuple)):
        source = ()
    names = list(dict.fromkeys(name for raw in source if (name := _concept_name(raw))))
    if not names:
        return "\n⚠️ *热门概念暂缺*"
    lines = ["\n**🌙 今日四大风口 (晚间解盘源)**", "| 概念 | 来源 | 说明 |", "|---|---|---|"]
    lines.extend(f"| **{name}** | 晚间解盘 | 重点关注 |" for name in names[:4])
    return "\n".join(lines)


def _summarize_spot_turnover(
    result: ProviderResult | None, cutoff: PITCutoff,
) -> tuple[float | None, float | None]:
    """Return the whole-snapshot turnover or a separately labeled subtotal, in yuan."""
    if result is None or not result.ok or is_defensive(getattr(result, "__dict__", {})):
        return None, None
    # get_spot_snapshot's normalized 成交额 is in hundred-million yuan.
    schema = {"code": ("代码",), "amount_yi": ("成交额",), "quote_time": ()}
    columns = feed_columns(result.data, schema, tuple(schema))
    if columns is None:
        return None, None
    rows = result.data[list(columns.values())].rename(columns={col: field for field, col in columns.items()})
    valid_codes = rows["code"].map(_validate_code)
    rows = rows.loc[valid_codes].assign(
        amount_yi=numeric_column(rows["amount_yi"]), quote_time=rows["quote_time"].map(market_timestamp),
    ).drop_duplicates()
    observed_count = len(rows)
    rows = rows.loc[~rows["code"].duplicated(keep=False)]
    if rows.empty:
        return None, None
    fresh = rows["quote_time"].map(lambda stamp: is_fresh_quote_time(stamp, cutoff, session_anchor=True))
    amounts = rows.loc[fresh & rows["amount_yi"].ge(0), "amount_yi"]
    if amounts.empty:
        return None, None
    total = amounts.sum() * 1e8
    if not math.isfinite(total):
        return None, None
    if result.partial or len(amounts) != observed_count or not valid_codes.all():
        return None, total
    return total, None


def _get_index_summary():
    result = _PROVIDER.get_index_data()
    if not result.ok:
        raise RuntimeError(f"data_provider index failed: {result.error_message}")
    if is_defensive(getattr(result, "__dict__", {})):
        raise RuntimeError("指数行情已过期")
    frame = pd.DataFrame(result.data)
    schema = {name: () for name in ("name", "close", "change_pct", "quote_time")}
    columns = feed_columns(frame, schema, tuple(schema))
    if columns is None:
        raise RuntimeError("指数行情已过期")
    rows = frame[list(columns.values())].rename(columns={col: field for field, col in columns.items()})
    return unique_rows(rows, "name", list(schema)).set_index("name").to_dict("index")


def get_market_summary(fallback_concepts=None, *, cutoff: datetime | str | None = None):
    requested = market_timestamp(cutoff) if cutoff is not None else None
    if cutoff is not None and requested is None:
        return _MarketSummary("### 📊 市场截止时间无效\n" + _render_concepts(fallback_concepts), defensive=True)
    if requested is not None and requested.date() < datetime.now(MARKET_TZ).date():
        return _MarketSummary("### 📊 历史市场快照暂缺\n" + _render_concepts(fallback_concepts), defensive=True)

    t0 = time.time()
    indices, spot, index_error = None, None, ""
    try:
        indices = _get_index_summary()
    except RuntimeError as exc:
        index_error = str(exc)
    except Exception:
        index_error = "指数行情暂缺"
    try:
        spot = get_provider().get_spot_snapshot()
    except Exception:
        inc("data.market_summary.spot.fail")
    # The live concept board has a receipt clock only. A requested PIT report uses its own source.
    live = _fetch_live_concepts() if requested is None else None
    observe_ms("data.market_summary.ms", (time.time() - t0) * 1000)
    render_cutoff = PITCutoff(datetime.now(MARKET_TZ), requested)

    summary = []
    index_parts = []
    index_fresh = False
    complete_indices = 0
    for name, label in (("上证指数", "上证"), ("深证成指", "深证")):
        row = (indices or {}).get(name, {})
        close = finite_number(row.get("close"))
        change = finite_number(row.get("change_pct"))
        if close is not None and close > 0 and is_fresh_quote_time(
            row.get("quote_time"), render_cutoff, session_anchor=True,
        ):
            change_text = f"({change}%)" if change is not None else "（涨跌幅暂缺）"
            index_parts.append(f"**{label}**: {close} {change_text}")
            index_fresh = True
            if change is not None:
                complete_indices += 1
        else:
            index_parts.append(f"**{label}**: 行情暂缺")
    if index_fresh:
        summary.append("### 📊 市场复盘")
        summary.append(" | ".join(index_parts))
    else:
        summary.append(f"### 📊 指数获取失败: {index_error or '指数行情已过期'}")
    total_vol, spot_subtotal = _summarize_spot_turnover(spot, render_cutoff)
    turnover_text = "成交额暂缺" if total_vol is None else f"{total_vol / 1e8:.0f}亿"
    if spot_subtotal is not None:
        turnover_text += f"，有效报价小计 {spot_subtotal / 1e8:.0f}亿"
    elif spot is not None and spot.stale:
        turnover_text += "（行情已过期）"
    summary.append(f"**两市成交**: {turnover_text}")
    live_frame = live[0] if live is not None and timestamp_at_cutoff(live[1], render_cutoff) is not None else None
    summary.append(_render_concepts(fallback_concepts, live_frame, total_vol))
    inc("data.market_summary.ok" if index_fresh else "data.market_summary.fail")
    if spot is not None:
        inc("data.market_summary.spot.ok" if total_vol is not None else "data.market_summary.spot.fail")
    return _MarketSummary("\n".join(summary), defensive=complete_indices != len(index_parts) or total_vol is None)
