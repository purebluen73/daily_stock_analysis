#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import math
import os
import random
import re
import signal
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Callable

import akshare as ak
from core.data_provider import SPOT_CACHE_MAX_AGE_SEC, get_provider
import httpx
import pandas as pd
from openai import OpenAI

from core import theme_registry
from core.theme_labels import INDUSTRY_FALLBACK_SOURCE
from core.config_loader import load_runtime_config
from core.evening_candidate_book import (
    build_mainline_candidate_book, build_mainline_prompt_block, normalize_code, sanitize_text,
)
from core.evening_clock import evening_pit_cutoff, parse_source_timestamp, quote_observation_matches
from core.evening_concept_gate import ConceptSnapshot, concept_clock_at_cutoff, concept_snapshot_at_cutoff
from core.http_client import post_file_with_retry, post_json_with_retry
from core.ledger_pit import HERD_USABLE_QUOTE, QUOTE_STALE_BLOCKED, closing_quote_bounds, herd_quote_status
from core.llm_runtime import extract_chat_message_text, llm_completion_options
from core.market_pit import MARKET_CLOSE
from core.price_limit import get_price_limit_pct, is_limit_down, is_limit_up
from core.risk_control import _unique_json_object
from core.run_quality import DEFENSE_FIELDS, DEGRADED_DEFENSE, has_model_veto, is_defensive
from core.stock_symbol import exchange_prefix, is_a_share
from core.trading_calendar import MARKET_TZ, CalendarYearUnsupported, is_cn_trading_day, prev_cn_trading_days
from self_reflection import lock_data_directory
from utils import write_json_atomic

from tools.evening_review_quality_gate import (
    CONFIG_PATH as QUALITY_GATE_CONFIG,
    REQUIRED_SECTIONS,
    WEAK_MARKET_MAX_STOCKS,
    RE_DEMON_PRICE,
    analyze_text,
    clean_article,
    clean_disciplined_text,
    load_config,
)

norm_code = normalize_code

BASE_DIR = Path(os.environ.get("STOCK_BASE_DIR") or Path(__file__).resolve().parent)
DATA_DIR = BASE_DIR / "data"
REPORTS_DIR = BASE_DIR / "reports"
EVENING_REVIEW_REPORTS_DIR = REPORTS_DIR / "evening_review"
REVIEW_BOOST_REPORTS_DIR = REPORTS_DIR / "review_boost"
LOG_FILE = BASE_DIR / "evening_review.log"
CACHE_FILE = DATA_DIR / "evening_review_cache.json"

GEM_ANCHOR_WEIGHTS_PATH = DATA_DIR / "gem_anchor_weights.json"
THEME_REGISTRY_PATH = DATA_DIR / "theme_registry.json"
ROTATION_POOL_B_PATH = DATA_DIR / "rotation_pool_b.json"
GEM_ANCHOR_REFRESH_DAYS = 30    # weight cache TTL in days
GEM_ANCHOR_TOP_N = 30           # track top N by weight  # UNCALIBRATED
GEM_ANCHOR_EXPLAIN_THRESHOLD = 0.3  # min contribution pct to display  # DATA-BACKED


TELEGRAM_CHAR_LIMIT = 3500
LLM_MAX_RETRIES = 3
LLM_RETRY_COOLDOWN_SECONDS = 65.0
LLM_RETRY_EXTENDED_BACKOFF_SECONDS = 300.0
TELEGRAM_MAX_RETRIES = 3
TELEGRAM_DOC_CAPTION_LIMIT = 1024
LLM_REQUEST_TIMEOUT_SECONDS = 1200.0
AK_MAX_RETRIES = 2
AK_RETRY_BASE_SECONDS = 1.2
AK_SOURCE_TIMEOUT_SECONDS = 45.0
AK_SOURCE_TIMEOUT_OVERRIDES: dict[str, float] = {
    "index_em": 30.0,
    "index_sina": 45.0,
    "index_tencent": 12.0,
    "spot_provider": 180.0,
    "spot_em": 30.0,
    "spot_tencent": 30.0,
    "concept_em": 30.0,
    "industry_summary_ths": 30.0,
    "stock_board_concept_name_ths": 45.0,
}
MIN_SPOT_TOTAL = 1000
MIN_CONCEPT_COUNT = 10
CONCEPT_FINAL_LIMIT = 15
CONCEPT_CANDIDATE_POOL_SIZE = CONCEPT_FINAL_LIMIT
MX_CONCEPT_URL = "https://ai-saas.eastmoney.com/proxy/b/mcp/tool/selectSecurity"
MX_CONCEPT_QUERY = "今日涨幅前30概念板块及其领涨股"
MX_CONCEPT_STOCK_TOP_N = 5
MX_CONCEPT_STOCK_TIMEOUT_SECONDS = 8.0
DEFAULT_EVENING_MAX_RUNTIME_SEC = 6000
MX_CONCEPT_STOCK_TOTAL_BUDGET_SECONDS = float(DEFAULT_EVENING_MAX_RUNTIME_SEC)

MX_DEMON_LIMIT_UP_STREAK_QUERY = "热门概念板块内连续涨停股（连板股）"
MX_DEMON_RECENT_LIMIT_UP_QUERY = "热门概念板块内近5日涨停股"
_BREADTH_IS_STRONG_RATIO = 2 / 3
_BREADTH_IS_WEAK_RATIO = 1 / 3
_BREADTH_DIVERGENCE_RATIO = 0.40
NORMALIZED_STRONG_MOVE_RATIO = 0.70
PROFIT_EFFECT_HISTORY_WINDOW = 60
PROFIT_EFFECT_HISTORY_MIN_SAMPLES = 10

ARTICLE_PROMPT = (
    "先用三指数、沪深成交额和涨跌宽度判断全局风险，核对创业板权重贡献。"
    "归因仅限有有效行情的权重样本，缺失权重不视为平盘。"
    "局部赚钱效应比较板幅归一强弱、可用历史分位、题材集中度和容量承接。"
    "近板含容差，候选的limit_up也只是近板。封板、炸板、昨日涨停溢价及量能变化缺证时明示未知。"
    "遵守风险约束，标题、正文和偏置一致。极弱时分继续杀跌与修复两种应对。"
    "对照生命周期、梯队和兑现压力，区分延续、分歧承接、轮动接棒与退潮，"
    "比较高位与低位替代，合并同源分支，给出确认与失效条件，勿照抄涨幅榜。"
    "行业降级时只按行业原名研判，注明覆盖限制。"
    "按涨幅与板幅之比、成交额、趋势位置和可交易性比较老龙、新前排与容量核心。"
    f"方向限当日榜内原名，缺失证据不得补造。弱市最多{WEAK_MARKET_MAX_STOCKS}只不同股票。"
    "观察和回避项仅作诊断，情绪龙只写板块失效条件。"

    "依据本次输入，用短句写A股晚间复盘。先给 JSON，然后以 Markdown 写"
    "盘面定调、题材强度、明日观察、次日轮动候选和应对策略。"
    "题材分小标题及角色/股票/观察点/风险表，观察用清单写触发条件，策略写仓位、进攻、回撤和最坏情景。"
    "证据足够时选两个当日方向作轮动候选，以三级编号小标题分段，表列辨识度龙头、弹性先锋、备选补位及晋级和降级条件。"
)
META_ENUMS = {
    "emotion": ("亢奋", "正常", "分歧", "低迷", "极度恐慌"),
    "emotion_phase": ("走强", "稳定", "转暖", "转弱", "冰点"),
    "index_sentiment": ("强", "中", "弱"),
    "local_profit_effect": ("强", "中", "弱"),
    "confidence": ("高", "中", "低"),
    "bias": ("做多", "条件做多", "观望", "防御", "空仓", "持股等待"),
}
REVIEW_META_SCHEMA = {
    **{field: {"type": "text"} for field in ("title", "bias_check", *META_ENUMS)},
    "position_pct": {"type": "int", "min": 0, "max": 100},
    **{field: {"type": "list"} for field in ("mainline_outlook", "rotation_candidates", "demon_stocks")},
    "mx_branch_coverage": {"type": "dict"},
}
OUTLOOK_FIELDS = {
    "direction": "当日细分概念原名", "role": "主线|次线|观察", "outlook": "延续|分歧承接|轮动接棒|退潮",
    "thesis": "当日证据和次日预判", "confirmation": "确认条件", "invalidation": "失效条件",
}
ROTATION_FIELDS = {"direction": "当日细分概念原名", "upgrade_condition": "晋级条件", "downgrade_condition": "降级条件"}
DEMON_FIELDS = {
    "code": "六位代码", "concept": "盘面所属题材", "phase": "威科夫阶段",
    "current_height": "高度", "identity": "情绪角色", "target": "延续目标",
    "circuit_breaker_line": "板块失效条件",
}


def build_meta_schema_prompt_block() -> str:
    return json.dumps({
        "title": "情绪标题",
        **{field: "|".join(values) for field, values in META_ENUMS.items()},
        "position_pct": 0,
        "mainline_outlook": [OUTLOOK_FIELDS],
        "rotation_candidates": [ROTATION_FIELDS],
        "demon_stocks": [DEMON_FIELDS],
    }, ensure_ascii=False, separators=(",", ":"))


TARGET_INDICES = {
    "SH000001": {"name": "上证指数", "aliases": {"SH000001", "000001", "上证指数", "上证综指", "sh000001"}},
    "SZ399001": {"name": "深证成指", "aliases": {"SZ399001", "399001", "深证成指", "sz399001"}},
    "SZ399006": {"name": "创业板指", "aliases": {"SZ399006", "399006", "创业板指", "sz399006"}},
}
TENCENT_INDEX_SYMBOLS = {
    "SH000001": "sh000001",
    "SZ399001": "sz399001",
    "SZ399006": "sz399006",
}
TENCENT_QUOTE_URL = "https://qt.gtimg.cn/q={symbols}"
TENCENT_SPOT_CHUNK_SIZE = 180
MIN_TENCENT_SPOT_COVERAGE = 0.9

SYSTEM_PROMPT = "\n".join((ARTICLE_PROMPT, build_meta_schema_prompt_block()))


def setup_logger() -> logging.Logger:
    BASE_DIR.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("evening_review")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()

    formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")

    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    # Avoid duplicate lines when stdout is redirected to the same log file by cron.
    if sys.stdout.isatty() or os.getenv("EVENING_FORCE_STDOUT_LOG", "0") == "1":
        stream_handler = logging.StreamHandler(sys.stdout)
        stream_handler.setFormatter(formatter)
        logger.addHandler(stream_handler)

    return logger


def cfg_get(cfg: dict[str, str] | None, key: str, default: Any = None) -> Any:
    if not cfg:
        return default
    value = cfg.get(key)
    if isinstance(value, str):
        value = value.strip()
    return value if value not in (None, "") else default

def cfg_positive_int(cfg: dict[str, str] | None, key: str, default: int) -> int:
    value = cfg_get(cfg, key, default)
    try:
        iv = int(str(value).strip())
        return iv if iv > 0 else default
    except Exception:
        return default


def resolve_evening_llm_model(runtime_cfg: dict[str, str] | None) -> str:
    return str(
        cfg_get(runtime_cfg, "EVENING_REVIEW_LLM_MODEL")
        or cfg_get(runtime_cfg, "LLM_MODEL", "")
    ).strip()


_NUMBER_UNITS = {"万": 1e4, "亿": 1e8, "万亿": 1e12}
_NUMBER_TRANSLATION = str.maketrans({"＋": "+", "－": "-", ",": "", "%": "", "\u00a0": ""})
_INDEX_CODE = re.compile(r"[^A-Za-z0-9]")


def to_float(value: Any) -> float | None:
    if pd.api.types.is_bool(value):
        return None
    multiplier = 1.0
    if isinstance(value, str):
        value = value.translate(_NUMBER_TRANSLATION).strip()
        for suffix in ("万亿", "亿", "万"):
            if value.endswith(suffix):
                multiplier = _NUMBER_UNITS[suffix]
                value = value.removesuffix(suffix)
                break
    try:
        number = float(value) * multiplier
    except (ValueError, TypeError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _positive_price(value: Any) -> float | None:
    price = to_float(value)
    return price if price is not None and price > 0 else None


def _nonnegative_int(value: Any) -> int:
    return max(0, int(to_float(value) or 0))


def _key_map(keys: Any) -> dict[str, Any]:
    return {str(key).strip().lower(): key for key in keys}


def _column(columns: dict[str, Any], aliases: tuple[str, ...], dated: bool = False) -> Any:
    names = [name.lower() for name in aliases]
    for name in names:
        if name in columns:
            return columns[name]
    if dated:
        for name in names:
            for key, value in columns.items():
                if key.startswith(name):
                    return value
    return None


def _frame_rows(df: Any, source: str, fields: dict, required: tuple[str, ...] = ()):
    if df is None or df.empty:
        raise RuntimeError(f"{source} returned empty dataframe")
    columns = _key_map(df.columns)
    selected = {field: _column(columns, aliases) for field, aliases in fields.items()}
    if any(selected[field] is None for field in required):
        raise KeyError(f"{source} missing required columns: {list(df.columns)}")
    for row in df.to_dict("records"):
        yield {field: row.get(key) for field, key in selected.items() if key is not None}


class _QuoteBlocked(RuntimeError):
    def __init__(self, reason):
        super().__init__(f"{QUOTE_STALE_BLOCKED} {reason}")


def _first_source(step, sources, logger, fallback):
    quote_blocked = False
    for source, collect in sources:
        try:
            value = collect()
        except Exception as exc:
            quote_blocked |= isinstance(exc, _QuoteBlocked)
            logger.warning("%s source %s failed: %s", step, source, exc)
            continue
        logger.info("%s selected source=%s", step, source)
        break
    else:
        logger.warning("All %s sources failed; using available fallback", step)
        value = fallback()
    return value | {"quote_status": QUOTE_STALE_BLOCKED} if quote_blocked else value


def retry_fetch(
    step: str,
    source: str,
    logger: logging.Logger,
    fetcher: Callable[[], Any],
    retries: int = AK_MAX_RETRIES,
    timeout_seconds: float | int | None = None,
) -> Any:
    last_error: Exception | None = None
    source_timeout_seconds = (
        float(timeout_seconds)
        if timeout_seconds is not None
        else float(AK_SOURCE_TIMEOUT_OVERRIDES.get(source, AK_SOURCE_TIMEOUT_SECONDS))
    )

    for attempt in range(1, retries + 1):
        started_at = time.monotonic()
        try:
            result = run_with_timeout(source, source_timeout_seconds, fetcher)
            logger.info(
                "%s source=%s attempt=%s/%s timeout=%.1fs success in %.2fs",
                step,
                source,
                attempt,
                retries,
                source_timeout_seconds,
                time.monotonic() - started_at,
            )
            return result
        except _QuoteBlocked:
            raise
        except Exception as exc:
            last_error = exc
            logger.warning(
                "%s source=%s attempt=%s/%s timeout=%.1fs failed in %.2fs: %s",
                step,
                source,
                attempt,
                retries,
                source_timeout_seconds,
                time.monotonic() - started_at,
                exc,
            )
            if attempt >= retries:
                break
            sleep_seconds = min((AK_RETRY_BASE_SECONDS * attempt) + random.uniform(0.2, 0.8), 8.0)
            time.sleep(sleep_seconds)

    raise RuntimeError(
        f"{step} source={source} failed after {retries} attempts "
        f"(timeout={source_timeout_seconds:.1f}s): {last_error}"
    ) from last_error


def run_with_timeout(source: str, timeout_seconds: float | int, fetcher: Callable[[], Any]) -> Any:
    if timeout_seconds <= 0:
        return fetcher()

    if not hasattr(signal, "SIGALRM") or not hasattr(signal, "setitimer"):
        return fetcher()

    def _handle_timeout(signum: int, frame: Any) -> None:
        raise TimeoutError(f"{source} timed out after {timeout_seconds}s")

    old_handler = signal.getsignal(signal.SIGALRM)
    prev_timer = signal.getitimer(signal.ITIMER_REAL)
    try:
        signal.signal(signal.SIGALRM, _handle_timeout)
        signal.setitimer(signal.ITIMER_REAL, float(timeout_seconds))
        return fetcher()
    finally:
        signal.setitimer(signal.ITIMER_REAL, *prev_timer)
        signal.signal(signal.SIGALRM, old_handler)


def parse_markdown_table_rows(markdown: str) -> list[dict[str, str]]:
    rows = [line.strip().strip("|").split("|") for line in markdown.splitlines() if "|" in line]
    if not rows:
        return []
    headers = [cell.strip() for cell in rows[0]]
    return [
        {header: cells[i].strip() if i < len(cells) else "" for i, header in enumerate(headers)}
        for cells in rows[1:] if not all(re.fullmatch(r"[ :\-]*", cell) for cell in cells)
    ]


def _mx_request(query: str, select_type: str, api_key: str, timeout: float) -> dict[str, Any]:
    api_key = api_key or os.getenv("EM_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError(f"EM_API_KEY is required for MX {select_type}")
    with httpx.Client(timeout=timeout) as client:
        response = client.post(
            MX_CONCEPT_URL,
            headers={"Content-Type": "application/json", "em_api_key": api_key},
            json={
                "query": query,
                "selectType": select_type,
                "toolContext": {"callId": str(uuid.uuid4()), "userInfo": {"userId": api_key}},
            },
        )
        response.raise_for_status()
        body = response.json()
    data = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data, dict):
        raise RuntimeError("Invalid MX response: missing data node")
    return data


def _mx_row_groups(data: dict[str, Any]):
    results = data.get("allResults")
    result = results.get("result") if isinstance(results, dict) else None
    if isinstance(result, dict) and isinstance(result.get("dataList"), list):
        columns = {}
        for col in _dict_rows(result.get("columns")):
            field = str(col.get("field") or col.get("name") or col.get("key") or "").strip()
            label = col.get("displayName") or col.get("title") or col.get("label") or field
            if field:
                columns[field] = f"{label} {col.get('dateMsg') or ''}".strip()
        rows = []
        for raw in _dict_rows(result["dataList"]):
            row = {columns.get(key.strip(), key.strip()): value for key, value in raw.items()}
            row.update({key: value for key, value in raw.items() if _RE_LIMIT_UP_DAYS.search(key)})
            rows.append(row)
        if rows:
            yield rows
    yield parse_markdown_table_rows(str(data.get("partialResults") or ""))


def _dict_rows(value: Any):
    if isinstance(value, list):
        yield from (row for row in value if isinstance(row, dict))


def _mx_fields(row: dict, aliases: dict) -> dict:
    keys = _key_map(row)
    return {field: row.get(_column(keys, names, dated=True)) for field, names in aliases.items()}


_MX_MOVES = ("涨跌幅", "涨跌幅%", "涨跌幅(%)", "CHG", "change_pct")
_MX_STOCK_FIELDS = {
    "code": ("代码", "SECURITY_CODE", "证券代码", "code"),
    "name": ("名称", "SECURITY_SHORT_NAME", "证券简称", "name"),
    "change_pct": _MX_MOVES,
}
_MX_CONCEPT_FIELDS = {
    "name": ("板块名称", "概念名称", "名称", "板块", "name"),
    "change_pct": (*_MX_MOVES[:3], "最新涨跌幅", "日涨跌幅", "change_pct", "pctchange"),
    "leader_name": ("领涨股票", "领涨股", "龙头股", "领涨", "龙头"),
    "leader_code": ("领涨股代码", "领涨股票代码", "领涨代码", "龙头代码"),
    "leader_pct": ("领涨股-涨跌幅", "领涨股票-涨跌幅", "领涨涨跌幅", "领涨幅度", "龙头涨跌幅"),
}
_RE_LIMIT_UP_DAYS = re.compile(r"LIMIT_UP_DAYS\{(\d{4}-\d{2}-\d{2})\}", re.IGNORECASE)


def _pick_limit_up_count(row: dict, logger, fallback_candidates=("连板数", "连续涨停", "连板", "limit_up_count")) -> int:
    dated = [(match[1], key) for key in row if (match := _RE_LIMIT_UP_DAYS.search(str(key)))]
    if dated:
        key = max(dated)[1]
        value = to_float(row[key])
        if value is not None:
            return _nonnegative_int(value)
        logger.warning("LIMIT_UP_DAYS key=%s value unparseable; checking fallback", key)
    return _nonnegative_int(row.get(_column(_key_map(row), fallback_candidates, dated=True)))


def fetch_mx_concept_boards(logger: logging.Logger, api_key: str = "") -> list[dict[str, Any]]:
    data = _mx_request(MX_CONCEPT_QUERY, "板块", api_key, 60.0)
    rows = next(_mx_row_groups(data))
    concepts = []
    for row in rows:
        item = _mx_fields(row, _MX_CONCEPT_FIELDS)
        name = item["name"].strip() if isinstance(item["name"], str) else ""
        if name:
            concepts.append({
                "name": name, "change_pct": to_float(item["change_pct"]),
                "leader": {
                    "code": normalize_code(item["leader_code"]), "name": str(item["leader_name"] or "").strip(),
                    "change_pct": to_float(item["leader_pct"]),
                },
            })
    concepts = sorted(theme_registry.review_boards(concepts), key=_change_rank, reverse=True)[:30]
    _validate_concepts(concepts, "mx_concept_boards")
    logger.info("MX concept boards: %d", len(concepts))
    return concepts


def _mx_stock(row: dict) -> dict:
    return {
        **row,
        "code": normalize_code(row["code"]),
        "name": str(row["name"] or "").strip(),
        "change_pct": to_float(row["change_pct"]),
    }


def fetch_mx_concept_stocks(
    concept_name: str, logger: logging.Logger, api_key: str = "",
    top_n: int = MX_CONCEPT_STOCK_TOP_N, timeout_seconds: float = MX_CONCEPT_STOCK_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    if not api_key and not os.getenv("EM_API_KEY", "").strip():
        return []
    try:
        data = _mx_request(
            f"{concept_name}概念板块今日涨幅前{top_n}的个股", "个股", api_key, max(1.0, float(timeout_seconds))
        )
        for rows in _mx_row_groups(data):
            stocks = [_mx_stock(_mx_fields(row, _MX_STOCK_FIELDS)) for row in rows]
            if stocks := [stock for stock in stocks if is_a_share(stock["code"]) and stock["name"]][:top_n]:
                return stocks
    except Exception as exc:
        logger.warning("MX constituent fetch failed for %s: %s", concept_name, exc)
    return []


def fetch_mx_demon_stocks(concepts: list[dict[str, Any]], logger: logging.Logger, api_key: str = "") -> tuple[list[dict[str, Any]], dict[str, Any]]:
    names = "/".join(c["name"] for c in concepts[:10] if c.get("name"))
    queries = {
        "limit_up_streak": MX_DEMON_LIMIT_UP_STREAK_QUERY,
        "recent_limit_up": MX_DEMON_RECENT_LIMIT_UP_QUERY,
    }
    coverage = {}
    by_code: dict[str, dict] = {}
    for branch, query in queries.items():
        try:
            data = _mx_request(f"{names} {query}", "个股", api_key, 15.0)
            rows = next(_mx_row_groups(data))
        except Exception as exc:
            logger.warning("MX demon branch %s unavailable: %s", branch, exc)
            coverage[branch] = {"executed": False, "row_count": 0, "error": str(exc)}
            continue
        count = 0
        for row in rows:
            stock = _mx_stock(_mx_fields(row, _MX_STOCK_FIELDS))
            code, name = stock["code"], stock["name"]
            if not is_a_share(code) or not name:
                continue
            count += 1
            item = by_code.setdefault(code, {"code": code, "name": name, "limit_up_count": 0, "source_branches": []})
            if branch not in item["source_branches"]:
                item["source_branches"].append(branch)
            item["limit_up_count"] = max(item["limit_up_count"], _pick_limit_up_count(row, logger))
        coverage[branch] = {"executed": True, "row_count": count, "error": None}
    logger.info("MX demon stocks: %d, coverage=%s", len(by_code), coverage)
    return list(by_code.values()), coverage


def _linear_percentile(values: list[float], quantile: float) -> float | None:
    clean = sorted(value for value in values if math.isfinite(value))
    if not clean:
        return None
    if len(clean) == 1:
        return clean[0]
    position = (len(clean) - 1) * max(0.0, min(1.0, quantile))
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return clean[lower]
    fraction = position - lower
    return clean[lower] * (1.0 - fraction) + clean[upper] * fraction


def summarize_spot_profit_effect(
    spot_lookup: dict[str, Any] | None,
    trade_date: Any = None,
) -> dict[str, Any]:
    """Legacy v1 actual_limit_* fields count near limits, including tolerance."""
    lookup = spot_lookup if isinstance(spot_lookup, dict) else {}
    normalized_up: list[float] = []
    normalized_down: list[float] = []
    actual_limit_up_count = 0
    actual_limit_down_count = 0
    normalized_strong_count = 0
    normalized_weak_count = 0
    profiled_count = 0

    for code, raw_item in lookup.items():
        if not isinstance(raw_item, dict):
            continue
        change_pct = to_float(raw_item.get("change_pct"))
        if change_pct is None:
            continue
        name = str(raw_item.get("name") or "").strip()
        limit_pct = get_price_limit_pct(code=code, name=name, trade_date=trade_date)
        if not math.isfinite(limit_pct) or limit_pct <= 0:
            continue

        profiled_count += 1
        normalized_change = change_pct / limit_pct
        if normalized_change > 0:
            normalized_up.append(normalized_change)
        elif normalized_change < 0:
            normalized_down.append(abs(normalized_change))

        if is_limit_up(change_pct, code=code, name=name, trade_date=trade_date):
            actual_limit_up_count += 1
        if is_limit_down(change_pct, code=code, name=name, trade_date=trade_date):
            actual_limit_down_count += 1
        if normalized_change >= NORMALIZED_STRONG_MOVE_RATIO:
            normalized_strong_count += 1
        if normalized_change <= -NORMALIZED_STRONG_MOVE_RATIO:
            normalized_weak_count += 1

    denominator = max(profiled_count, 1)

    def _rate(count: int) -> float:
        return round(count / denominator * 100.0, 4)

    def _rounded(value: float | None) -> float | None:
        return round(value, 4) if value is not None else None

    return {
        "method": "board_normalized_v1",
        "profiled_count": profiled_count,
        "actual_limit_up_count": actual_limit_up_count,
        "actual_limit_down_count": actual_limit_down_count,
        "actual_limit_up_rate_pct": _rate(actual_limit_up_count),
        "actual_limit_down_rate_pct": _rate(actual_limit_down_count),
        "normalized_strong_move_ratio": NORMALIZED_STRONG_MOVE_RATIO,
        "normalized_strong_count": normalized_strong_count,
        "normalized_weak_count": normalized_weak_count,
        "normalized_strong_rate_pct": _rate(normalized_strong_count),
        "normalized_weak_rate_pct": _rate(normalized_weak_count),
        "normalized_up_p50": _rounded(_linear_percentile(normalized_up, 0.50)),
        "normalized_up_p90": _rounded(_linear_percentile(normalized_up, 0.90)),
        "normalized_down_p90": _rounded(_linear_percentile(normalized_down, 0.90)),
    }


def load_profit_effect_history(
    current_metrics: dict[str, Any],
    trade_date: Any,
    reports_dir: Path = EVENING_REVIEW_REPORTS_DIR,
) -> dict[str, Any]:
    """Compare normalized evidence with prior reports without fabricating legacy data."""
    current_date = str(trade_date or "")[:10]
    metric_names = (
        "actual_limit_up_rate_pct",
        "actual_limit_down_rate_pct",
        "normalized_strong_rate_pct",
        "normalized_weak_rate_pct",
        "normalized_up_p90",
        "normalized_down_p90",
    )
    samples: list[dict[str, float]] = []
    if reports_dir.exists():
        for path in sorted(reports_dir.glob("*.json"), reverse=True):
            report_date = path.stem[:10]
            if current_date and report_date >= current_date:
                continue
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
                spot = payload.get("market_data", {}).get("spot_data", {})
                generated = payload.get("generated_at")
                if (payload.get("date", report_date) != report_date or is_defensive(payload, spot)
                        or (generated and current_date and str(generated)[:10] >= current_date)):
                    continue
                metrics = spot.get("profit_effect_metrics", {})
            except Exception:
                continue
            if not isinstance(metrics, dict) or metrics.get("method") != "board_normalized_v1":
                continue
            sample: dict[str, float] = {}
            for name in metric_names:
                value = to_float(metrics.get(name))
                if value is not None:
                    sample[name] = value
            if sample:
                samples.append(sample)
            if len(samples) >= PROFIT_EFFECT_HISTORY_WINDOW:
                break

    sample_count = len(samples)
    percentile_ranks: dict[str, float | None] = {}
    for name in metric_names:
        current = to_float(current_metrics.get(name))
        history = [sample[name] for sample in samples if name in sample]
        if current is None or len(history) < PROFIT_EFFECT_HISTORY_MIN_SAMPLES:
            percentile_ranks[name] = None
            continue
        percentile_ranks[name] = round(sum(value <= current for value in history) / len(history) * 100.0, 1)

    return {
        "window": PROFIT_EFFECT_HISTORY_WINDOW,
        "minimum_samples": PROFIT_EFFECT_HISTORY_MIN_SAMPLES,
        "sample_count": sample_count,
        "available": sample_count >= PROFIT_EFFECT_HISTORY_MIN_SAMPLES,
        "percentile_ranks": percentile_ranks,
    }


def normalize_cached_spot_data(raw: dict[str, Any] | None, trade_date: Any = None) -> dict[str, Any]:
    base = {
        "total": None,
        "advancers": None,
        "decliners": None,
        "flat": None,
        "limit_up": None,
        "limit_down": None,
        "spot_lookup": {},
        "source": "cache",
    }
    if not isinstance(raw, dict):
        return base
    merged = {**base, **raw, "stale": True}
    if not isinstance(merged.get("spot_lookup"), dict):
        merged["spot_lookup"] = {}
    if merged["spot_lookup"]:
        metrics = summarize_spot_profit_effect(merged["spot_lookup"], trade_date=trade_date)
        merged["profit_effect_metrics"] = metrics
        merged["limit_up"] = metrics["actual_limit_up_count"]
        merged["limit_down"] = metrics["actual_limit_down_count"]
    else:
        metrics = merged.get("profit_effect_metrics")
        if isinstance(metrics, dict) and metrics.get("method") == "board_normalized_v1":
            merged["limit_up"] = metrics.get("actual_limit_up_count")
            merged["limit_down"] = metrics.get("actual_limit_down_count")
        else:
            # Legacy aggregate counts cannot be corrected without symbol-level data.
            merged["limit_up"] = None
            merged["limit_down"] = None
            merged["profit_effect_metrics"] = {}
    return merged


def _invalid_cache_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")


def load_market_cache(logger: logging.Logger) -> dict[str, Any]:
    try:
        with CACHE_FILE.open(encoding="utf-8") as stream:
            raw = json.load(stream, object_pairs_hook=_unique_json_object, parse_constant=_invalid_cache_constant)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError, RecursionError) as exc:
        logger.warning("Failed to load market cache %s: %s", CACHE_FILE, exc)
        return {}

    return raw if isinstance(raw, dict) else {}


def _cached_universe(cached: object, day: dt.date, checked: dt.datetime) -> dict[str, Any]:
    if not isinstance(cached, dict):
        return {}
    raw = cached.get("universe_updated_at")
    stamp = parse_source_timestamp(raw) if isinstance(raw, str) else None
    if (stamp is None or stamp.date() > day or stamp > evening_pit_cutoff(day, checked)
            or not is_cn_trading_day(stamp.date())):
        return {}
    if stamp.date() != day:
        try:
            if stamp.date() != prev_cn_trading_days(day, 1)[0]:
                return {}
        except CalendarYearUnsupported:
            return {}
    universe = cached.get("universe")
    if universe is None and isinstance(lookup := cached.get("spot_lookup"), dict):
        # The display cache uses the established code/name row shape.
        if any(not isinstance(row, dict) or row.keys() != {"code", "name"} or row["code"] != code
               for code, row in lookup.items()):
            return {}
        universe = {code: row["name"] for code, row in lookup.items()}
    if not isinstance(universe, dict) or len(universe) < MIN_SPOT_TOTAL or any(
        not is_a_share(code) or not isinstance(name, str) or not name.strip() for code, name in universe.items()
    ):
        return {}
    return {"universe": universe, "universe_updated_at": raw}


def save_market_cache(cache_payload: dict[str, Any], logger: logging.Logger) -> None:
    with lock_data_directory(CACHE_FILE.parent):
        checked = dt.datetime.now(MARKET_TZ)
        session = checked.date().isoformat()
        incoming = concept_snapshot_at_cutoff(cache_payload, session, checked)
        if incoming is None:
            return
        previous = load_market_cache(logger)
        existing = concept_snapshot_at_cutoff(previous, session, checked)
        observed_at = incoming.observed_at
        if existing is not None:
            if existing.boards == incoming.boards:
                observed_at = min(existing.observed_at, observed_at)
            elif incoming.observed_at <= existing.observed_at:
                return
        content = cache_payload | {"concepts": incoming.boards, "concepts_observed_at": observed_at.isoformat()}
        if isinstance(spot := content.get("spot_data"), dict):
            universes = (_cached_universe(item, checked.date(), checked) for item in (previous.get("spot_data"), spot))
            newest = max(filter(None, universes), key=lambda item: parse_source_timestamp(item["universe_updated_at"]), default={})
            # The web summary consumes these counts independently from quote routing.
            display = {key: spot[key] for key in ("advancers", "decliners", "limit_up", "limit_down") if key in spot}
            if newest:
                display.update(universe_updated_at=newest["universe_updated_at"],
                               spot_lookup={code: {"code": code, "name": name} for code, name in newest["universe"].items()})
            content["spot_data"] = display
        if existing is not None:
            existing_content = previous | {
                "updated_at": content["updated_at"],
                "concepts_observed_at": existing.observed_at.isoformat(),
                "concepts": existing.boards,
            }
            if existing_content == content:
                return
        write_json_atomic(CACHE_FILE, content)
    logger.info("Market cache updated: %s", CACHE_FILE)


_INDEX_FIELDS = {
    "code": ("代码", "symbol", "指数代码"), "name": ("名称", "name", "指数名称"),
    "price": ("最新价", "最新", "最新点位", "最新价格"), "change_pct": ("涨跌幅", "涨跌幅%"),
    "change": ("涨跌额", "涨跌"), "amount": ("成交额", "成交金额", "amount"),
    "quote_time": ("quote_time",), "latest_quote_time": ("latest_quote_time",),
}
_INDEX_CODES = {
    alias.upper(): code for code, meta in TARGET_INDICES.items() for alias in meta["aliases"]
}
_QUOTE_FIELDS = ("change_pct", "change", "amount")
_QUOTE_TIME_FIELDS = (
    "quote_time", "latest_quote_time", "quote_time_raw", "as_of", "datetime", "update_time", "ticktime", "time", "时间",
)
_QUOTE_DATE_FIELDS = ("quote_date", "trade_date", "date", "交易日期", "日期")
_QUOTE_MAX_AGE = dt.timedelta(seconds=SPOT_CACHE_MAX_AGE_SEC)


def _quote_day(value: Any) -> dt.date | None:
    if stamp := parse_source_timestamp(value):
        return stamp.date()
    try:
        return dt.date.fromisoformat(str(value).strip().replace("/", "-"))
    except ValueError:
        return None


def _require_report_session(day: dt.date, today: dt.date) -> None:
    if day > today or not is_cn_trading_day(day):
        raise RuntimeError(f"{day} is not an available Shanghai trading session")


def _quote_window(day: dt.date, checked: dt.datetime) -> tuple[dt.datetime, dt.datetime]:
    _require_report_session(day, checked.date())
    # Lunch and closing prints remain usable against their session end.
    anchor = dt.time(15)
    if checked.date() == day:
        clock = checked.time()
        anchor = dt.time(11, 30) if dt.time(11, 30) <= clock < dt.time(13) else min(clock, anchor)
    return dt.datetime.combine(day, anchor, MARKET_TZ), evening_pit_cutoff(day, checked)


def _quote_in_window(stamp: dt.datetime | None, window: tuple[dt.datetime, dt.datetime], *, tencent: bool = False) -> bool:
    anchor, latest = window
    if stamp is None or stamp.date() != anchor.date() or stamp > latest:
        return False
    if anchor.time() == dt.time(15):
        start, end = closing_quote_bounds(anchor.date())
        return start <= stamp <= end
    if tencent:
        return herd_quote_status(stamp, latest) in HERD_USABLE_QUOTE
    return stamp.time() >= dt.time(9, 15) and stamp > anchor - _QUOTE_MAX_AGE


def _quote_values(row: dict, fields: tuple[str, ...]):
    for field in fields:
        if field in row:
            value = row[field]
            if not (pd.api.types.is_scalar(value) and pd.isna(value)):
                yield value


def _quote_times(row: dict, day: dt.date) -> list[dt.datetime] | None:
    stamps = []
    explicit_day = False
    for value in _quote_values(row, _QUOTE_DATE_FIELDS):
        if _quote_day(value) != day:
            return None
        explicit_day = True
        if stamp := parse_source_timestamp(value):
            stamps.append(stamp)
    for value in _quote_values(row, _QUOTE_TIME_FIELDS):
        stamp = parse_source_timestamp(value)
        if stamp is None and explicit_day:
            stamp = parse_source_timestamp(f"{day}T{str(value).strip()}")
        if stamp is None:
            return None
        stamps.append(stamp)
    return stamps


def _clocked_quote_frame(df: Any, source: str, window: tuple[dt.datetime, dt.datetime]) -> Any:
    if df is None or df.empty:
        raise RuntimeError(f"{source} returned empty dataframe")
    columns = _key_map(df.columns)
    clocks = {columns[key]: key for key in _QUOTE_TIME_FIELDS + _QUOTE_DATE_FIELDS if key in columns}
    rows = df[list(clocks)].rename(columns=clocks).to_dict("records")
    positions, earliest, latest = [], [], []
    for pos, row in enumerate(rows):
        stamps = _quote_times(row, window[0].date())
        if stamps and all(_quote_in_window(stamp, window) for stamp in stamps):
            positions.append(pos)
            earliest.append(min(stamps))
            latest.append(max(stamps))
    if not positions:
        raise RuntimeError(f"{source} has no current quote timestamps")
    return df.iloc[positions].assign(quote_time=earliest, latest_quote_time=latest)


def _quote_bounds(first: dt.datetime, last: dt.datetime) -> dict[str, str]:
    result = {"quote_time": first.isoformat()}
    if last != first:
        result["latest_quote_time"] = last.isoformat()
    return result


def _index_turnover(indices: dict) -> float | None:
    amounts = []
    for code in ("SH000001", "SZ399001"):
        row = indices.get(code)
        raw = row.get("amount") if isinstance(row, dict) else None
        if type(raw) not in (int, float) or (amount := _positive_price(raw)) is None:
            return None
        amounts.append(amount)
    return _positive_price(sum(amounts))


def _complete_index_evidence(index_data: dict) -> bool:
    indices = index_data.get("indices")
    reported = index_data.get("turnover_total")
    return (isinstance(indices, dict) and (turnover := _index_turnover(indices)) is not None
            and type(reported) in (int, float) and reported == turnover
            and all(isinstance(row := indices.get(code), dict) and _positive_price(row.get("price")) is not None
                    for code in TARGET_INDICES))


def _index_report(indices: dict, source: str) -> dict:
    indices = {
        code: {**row, "price": price}
        for code, row in indices.items()
        if code in TARGET_INDICES and isinstance(row, dict) and (price := _positive_price(row.get("price"))) is not None
    }
    priced = len(indices)
    if priced < 2:
        raise RuntimeError(f"{source} quality too low: priced_count={priced}")
    report = {
        "indices": indices, "source": source,
        "turnover_total": _index_turnover(indices),
    }
    if not _complete_index_evidence(report):
        report.update(DEFENSE_FIELDS)
    return report


def _index_from_frame(df: Any, source: str, trade_date: dt.date | None = None) -> dict:
    checked = dt.datetime.now(MARKET_TZ)
    day = trade_date or checked.date()
    df = _clocked_quote_frame(df, source, _quote_window(day, checked))
    indices: dict[str, dict] = {}
    for row in _frame_rows(df, source, _INDEX_FIELDS):
        raw_code = _INDEX_CODE.sub("", str(row.get("code") or "")).upper()
        name = str(row.get("name") or "").strip().upper()
        code = _INDEX_CODES.get(raw_code) or _INDEX_CODES.get(name)
        price = _positive_price(row.get("price"))
        if code and price is not None and code not in indices:
            indices[code] = {
                "name": TARGET_INDICES[code]["name"],
                "price": price,
                **{field: to_float(row.get(field)) for field in _QUOTE_FIELDS},
                **_quote_bounds(row["quote_time"], row["latest_quote_time"]),
            }
    return {**_index_report(indices, source), "date": day.isoformat(), "quote_observed_at": checked.isoformat()}


def _tencent_quotes(symbols: list[str]) -> str:
    response = httpx.get(
        TENCENT_QUOTE_URL.format(symbols=",".join(symbols)), timeout=8.0,
        headers={"User-Agent": "Mozilla/5.0"},
    )
    response.raise_for_status()
    return response.content.decode("gb18030", errors="replace")


def _tencent_fields(line: str) -> tuple[str, list[str]]:
    symbol, sep, payload = line.strip().partition('="')
    return symbol.removeprefix("v_"), payload.split('"', 1)[0].split("~") if sep else []


def _index_from_tencent(trade_date: dt.date | None = None) -> dict:
    by_symbol = {symbol: code for code, symbol in TENCENT_INDEX_SYMBOLS.items()}
    day = trade_date or dt.datetime.now(MARKET_TZ).date()
    text = _tencent_quotes(list(by_symbol))
    observed = dt.datetime.now(MARKET_TZ)
    if observed.date() != day:
        raise _QuoteBlocked("index_tencent observation is outside the requested session")
    window = _quote_window(day, observed)
    indices = {}
    blocked = set()
    # Tencent short index quotes omit the clock. Full quotes use the stock quote layout.
    for line in text.splitlines():
        symbol, fields = _tencent_fields(line)
        code = by_symbol.get(symbol)
        if code is None:
            continue
        stamp = parse_source_timestamp(fields[30]) if len(fields) > 37 and fields[2] == code[-6:] else None
        if not _quote_in_window(stamp, window, tencent=True):
            blocked.add(code)
            continue
        amount = to_float(fields[37])
        row = {
            "name": TARGET_INDICES[code]["name"], "price": to_float(fields[3]),
            "change": to_float(fields[31]), "change_pct": to_float(fields[32]),
            "amount": amount * 1e4 if amount is not None else None,
            "quote_time": stamp.isoformat(),
        }
        if indices.setdefault(code, row) != row:
            blocked.add(code)
    for code in blocked:
        indices.pop(code, None)
    try:
        report = _index_report(indices, "index_tencent")
    except RuntimeError as exc:
        if blocked:
            raise _QuoteBlocked(str(exc)) from exc
        raise
    if blocked:
        report["quote_status"] = QUOTE_STALE_BLOCKED
    return {**report, "date": day.isoformat(), "quote_observed_at": observed.isoformat()}


def collect_index_data(
    logger: logging.Logger, cached: dict[str, Any] | None = None, trade_date: str | dt.date | None = None,
) -> dict[str, Any]:
    cached = cached if isinstance(cached, dict) else {}
    today = dt.datetime.now(MARKET_TZ).date()
    day = dt.date.fromisoformat(str(trade_date)) if trade_date is not None else today
    _require_report_session(day, today)

    def fetch_frame(source, fetch):
        return _index_from_frame(retry_fetch("index_data", source, logger, fetch), source, day)

    sources = (
        ("index_sina", lambda: fetch_frame("index_sina", ak.stock_zh_index_spot_sina)),
        ("index_tencent", lambda: retry_fetch("index_data", "index_tencent", logger, lambda: _index_from_tencent(day))),
        ("index_em", lambda: fetch_frame("index_em", ak.stock_zh_index_spot_em)),
    )
    def fallback():
        if isinstance(cached_indices := cached.get("indices"), dict):
            try:
                return _index_report(cached_indices, "cache")
            except RuntimeError:
                pass
        return {"indices": {}, "turnover_total": None}

    return _first_source("index_data", sources, logger, fallback)


_STOCK_MOVE_COLUMNS = ("涨跌幅", "涨跌幅%", "涨跌幅(%)", "change_pct")
_SPOT_FIELDS = {
    "code": ("代码", "symbol", "证券代码", "code"), "name": ("名称", "name", "证券简称"),
    "price": ("最新价", "最新", "最新价格", "price", "latest_price"),
    "change_pct": _STOCK_MOVE_COLUMNS,
    "turnover_amount": ("成交额", "turnover_amount", "amount"),
    "turnover_rate": ("换手率", "turnover_rate", "换手率%"),
    "float_cap": ("流通市值", "float_cap", "流通市值(亿)"),
    "quote_time": ("quote_time",),
}


def _scanned_universe(df: Any, checked: dt.datetime) -> dict[str, Any]:
    if df is None or df.empty:
        return {}
    universe = {}
    for row in _frame_rows(df, "market universe", _SPOT_FIELDS, ("code",)):
        code = norm_code(row["code"])
        if not is_a_share(code):
            continue
        name = row.get("name")
        if not isinstance(name, str) or not (name := name.strip()) or universe.setdefault(code, name) != name:
            return {}
    return {"universe": universe, "universe_updated_at": checked.isoformat()}


def parse_spot_dataframe(df: Any, source: str, trade_date: Any = None) -> dict[str, Any]:
    lookup = {}
    for row in _frame_rows(df, source, _SPOT_FIELDS, ("code", "price", "change_pct")):
        code = norm_code(row["code"])
        if not is_a_share(code):
            continue
        metrics = {"change_pct": None}
        if (price := _positive_price(row["price"])) is not None:
            metrics = {key: to_float(value) for key, value in row.items() if key not in ("code", "name", "price", "quote_time")}
            if (stamp := parse_source_timestamp(row.get("quote_time"))) is not None:
                metrics.update(price=price, quote_time=stamp.isoformat())
        turnover = metrics.get("turnover_amount")
        # Eastmoney f6 is in yuan. Tencent and the shared provider already emit 亿元.
        if source == "spot_em" and turnover is not None:
            metrics["turnover_amount"] = turnover / 1e8
        lookup[code] = {"code": code, "name": str(row.get("name") or "").strip() or None, **metrics}
    moves = [row["change_pct"] for row in lookup.values() if row["change_pct"] is not None]
    total = len(moves)
    if total < MIN_SPOT_TOTAL:
        raise RuntimeError(f"{source} quality too low: total={total}")
    metrics = summarize_spot_profit_effect(lookup, trade_date)
    return {
        "total": total, "advancers": sum(move > 0 for move in moves),
        "decliners": sum(move < 0 for move in moves), "flat": moves.count(0),
        "limit_up": metrics["actual_limit_up_count"], "limit_down": metrics["actual_limit_down_count"],
        "profit_effect_metrics": metrics, "spot_lookup": lookup, "source": source,
    }


def tencent_symbol_from_code(code: Any) -> str:
    six = normalize_code(code)
    if not six:
        # Historical cache keys sometimes lack the dot before their exchange suffix.
        six = normalize_code(re.sub(r"([0-9])([A-Za-z]{2})$", r"\1.\2", str(code or "").strip()))
    if not (exchange := exchange_prefix(six)):
        raise ValueError(f"invalid Tencent quote code: {code!r}")
    return exchange + six


def parse_tencent_quote_line(line: str) -> dict[str, Any] | None:
    symbol, fields = _tencent_fields(line)
    code = normalize_code(fields[2]) if len(fields) >= 33 else ""
    if not code or symbol != exchange_prefix(code) + code:
        return None
    amount = to_float(fields[37]) if len(fields) > 37 else None
    return {
        "symbol": symbol, "代码": code, "名称": fields[1].strip(), "最新价": to_float(fields[3]),
        "quote_time": fields[30],
        "涨跌额": to_float(fields[31]), "涨跌幅": to_float(fields[32]),
        "成交额": round(amount / 1e4, 4) if amount is not None else None,
        "换手率": to_float(fields[38]) if len(fields) > 38 else None,
        "流通市值": to_float(fields[44]) if len(fields) > 44 else None,
    }


def fetch_tencent_spot_snapshot(
    cached_spot: dict[str, Any], trade_date: dt.date | None = None,
) -> tuple[pd.DataFrame, str]:
    day = trade_date or dt.datetime.now(MARKET_TZ).date()
    names: dict[str, str] = {}
    for code, item in cached_spot.get("universe", cached_spot.get("spot_lookup", {})).items():
        try:
            symbol = tencent_symbol_from_code(code)
        except ValueError:
            continue
        name = item.get("name") if isinstance(item, dict) else item
        names.setdefault(symbol, name.strip() if isinstance(name, str) else "")
    if not names or len(names) < MIN_SPOT_TOTAL:
        raise RuntimeError(f"spot_tencent cached universe too small: {len(names)}")
    quotes = {}
    blocked = set()
    symbols = list(names)
    observed = None
    for start in range(0, len(symbols), TENCENT_SPOT_CHUNK_SIZE):
        batch = symbols[start:start + TENCENT_SPOT_CHUNK_SIZE]
        text = _tencent_quotes(batch)
        received = dt.datetime.now(MARKET_TZ)
        if received.date() != day:
            raise _QuoteBlocked("spot_tencent observation is outside the requested session")
        if observed is not None and (received < observed or received.time() >= MARKET_CLOSE > observed.time()):
            raise _QuoteBlocked("spot_tencent batch observations cross the close or move backwards")
        observed = received
        window = _quote_window(day, observed)
        requested = set(batch)
        for line in text.splitlines():
            symbol, _ = _tencent_fields(line)
            if symbol not in requested:
                continue
            row = parse_tencent_quote_line(line)
            stamp = parse_source_timestamp(row["quote_time"]) if row is not None else None
            if row is None or not _quote_in_window(stamp, window, tencent=True):
                blocked.add(symbol)
                continue
            if row["涨跌幅"] is None or _positive_price(row["最新价"]) is None:
                continue
            row.update(quote_time=stamp, latest_quote_time=stamp, 名称=row["名称"] or names[symbol])
            if quotes.setdefault(symbol, row) != row:
                blocked.add(symbol)
    blocked.update(symbol for symbol in names if symbol.startswith("sh900") and symbol not in quotes)
    records = [quotes[symbol] for symbol in symbols if symbol in quotes and symbol not in blocked]
    priced = len(records)
    coverage = priced / len(names)
    if coverage < MIN_TENCENT_SPOT_COVERAGE:
        message = f"spot_tencent coverage too low: rows={priced} universe={len(names)} coverage={coverage:.2%}"
        raise _QuoteBlocked(message) if blocked or not records else RuntimeError(message)
    frame = pd.DataFrame(records)
    frame.attrs["quote_observed_at"] = observed.isoformat()
    if blocked:
        frame.attrs["quote_status"] = QUOTE_STALE_BLOCKED
    return frame, "spot_tencent"


def fetch_provider_spot_snapshot(trade_date: dt.date | None = None) -> tuple[Any, str]:
    result = get_provider().get_spot_snapshot()
    if is_defensive({"provider": result.provider, "stale": result.stale,
                     "error_code": getattr(result, "error_code", None),
                     "eval_eligible": getattr(result, "eval_eligible", None)}):
        raise _QuoteBlocked("stale provider snapshot")
    if not result.ok or result.data is None or getattr(result.data, "empty", True):
        raise RuntimeError(result.error_message or "provider spot snapshot unavailable")
    checked = dt.datetime.now(MARKET_TZ)
    window = _quote_window(trade_date or checked.date(), checked)
    as_of = result.as_of
    if as_of and not _quote_in_window(parse_source_timestamp(as_of), window):
        raise _QuoteBlocked("stale provider snapshot")
    frame = result.data
    if as_of and _key_map(frame.columns).keys().isdisjoint(_QUOTE_TIME_FIELDS):
        frame = frame.assign(quote_time=as_of)
    source = f"spot_provider_{result.provider or 'unknown'}"
    frame = _clocked_quote_frame(frame, source, window)
    frame.attrs["quote_observed_at"] = checked.isoformat()
    if getattr(result, "partial", False):
        frame.attrs["eval_eligible"] = False
    frame.attrs.update(_cached_universe({
        "universe": getattr(result, "universe", None), "universe_updated_at": getattr(result, "universe_updated_at", ""),
    }, trade_date or checked.date(), checked))
    return frame, source


def collect_spot_data(
    logger: logging.Logger, cached: dict[str, Any] | None = None, trade_date: str | dt.date | None = None,
) -> dict[str, Any]:
    today = dt.datetime.now(MARKET_TZ).date()
    day = dt.date.fromisoformat(str(trade_date)) if trade_date is not None else today
    _require_report_session(day, today)
    universe = _cached_universe(cached, day, dt.datetime.now(MARKET_TZ))

    def fetch(source, fetcher):
        value = retry_fetch("spot_data", source, logger, fetcher)
        df, parse_source = value if isinstance(value, tuple) and len(value) == 2 else (value, source)
        if source == "spot_em":
            checked = dt.datetime.now(MARKET_TZ)
            scanned = _scanned_universe(df, checked)
            df = _clocked_quote_frame(df, source, _quote_window(day, checked))
            df.attrs.update({"quote_observed_at": checked.isoformat()} | _cached_universe(scanned, day, checked))
        full_scan = universe if source == "spot_tencent" else df.attrs
        try:
            parsed = parse_spot_dataframe(df, parse_source, day)
        except (KeyError, RuntimeError) as exc:
            if df.attrs.get("quote_status") == QUOTE_STALE_BLOCKED:
                raise _QuoteBlocked(str(exc)) from exc
            raise
        return {
            **parsed, "date": day.isoformat(),
            **_quote_bounds(df["quote_time"].min(), df["latest_quote_time"].max()),
            **{key: full_scan[key] for key in ("universe", "universe_updated_at") if key in full_scan},
            **{key: df.attrs[key] for key in ("quote_observed_at", "quote_status", "eval_eligible") if key in df.attrs},
        }

    sources = [("spot_provider", lambda: fetch("spot_provider", lambda: fetch_provider_spot_snapshot(day)))]
    if universe:
        sources.append(("spot_tencent", lambda: fetch("spot_tencent", lambda: fetch_tencent_spot_snapshot(universe, day))))
    sources.append(("spot_em", lambda: fetch("spot_em", ak.stock_zh_a_spot_em)))
    return _first_source("spot_data", sources, logger, lambda: {**normalize_cached_spot_data(None), "stale": True})


def _change_rank(item: dict) -> float:
    value = item.get("change_pct")
    return value if value is not None else -math.inf


def _validate_concepts(concepts: list[dict], source: str) -> None:
    valid = sum(to_float(item.get("change_pct")) is not None for item in concepts)
    if valid < MIN_CONCEPT_COUNT:
        raise RuntimeError(f"{source} quality too low: valid_change_count={valid}")


def rank_concepts_for_review(
    concepts_raw: list[dict[str, Any]], theme_registry_snapshot: dict[str, Any] | None,
    market_date: str = "", logger: logging.Logger | None = None, limit: int = CONCEPT_FINAL_LIMIT,
) -> list[dict[str, Any]]:
    try:
        return theme_registry.rank_concepts_by_theme_heat(
            concepts_raw, theme_registry_snapshot or {}, today_str=market_date,
            limit=limit, candidate_pool_size=CONCEPT_CANDIDATE_POOL_SIZE,
        )
    except Exception as exc:
        if logger:
            logger.warning("Theme heat ranking failed; using raw order: %s", exc)
        return theme_registry.rank_boards_by_change(concepts_raw, limit)


def collect_concept_constituents(concept_name: str, spot_lookup: dict[str, Any], logger: logging.Logger) -> list[dict[str, Any]]:
    try:
        df = retry_fetch(
            "concept_constituents", f"concept_cons_em:{concept_name}", logger,
            lambda: ak.stock_board_concept_cons_em(symbol=concept_name), retries=1,
        )
        fields = {
            "code": ("代码", "股票代码", "symbol"), "name": ("名称", "股票名称", "name"),
            "change_pct": _STOCK_MOVE_COLUMNS,
        }
        ranked = []
        for row in _frame_rows(df, "concept_constituents", fields, ("code",)):
            code = normalize_code(row["code"])
            if not is_a_share(code):
                continue
            spot = spot_lookup.get(code, {})
            move = to_float(spot.get("change_pct"))
            move = to_float(row.get("change_pct")) if move is None else move
            if move is not None:
                ranked.append({"code": code, "name": spot.get("name") or row.get("name") or code, "change_pct": move})
        return sorted(ranked, key=_change_rank, reverse=True)[:5]
    except Exception as exc:
        logger.warning("Concept constituents failed for %s: %s", concept_name, exc)
        return []


def _concept_frame(df: Any, source: str, names: tuple[str, ...]) -> list[dict]:
    fields = {
        "name": names, "change_pct": _STOCK_MOVE_COLUMNS,
        "leader_name": ("领涨股票", "领涨股", "龙头股"),
        "leader_pct": ("领涨股-涨跌幅", "领涨股票-涨跌幅", "领涨涨跌幅"),
    }
    concepts = [
        {
            "name": name, "change_pct": to_float(row.get("change_pct")), "source": source,
            "leader_name": str(row.get("leader_name") or "").strip(), "leader_pct": to_float(row.get("leader_pct")),
        }
        for row in _frame_rows(df, source, fields, ("name",))
        if isinstance(row["name"], str) and (name := row["name"].strip())
    ]
    return sorted(concepts, key=_change_rank, reverse=True)


def _concept_result(row: dict, top_gainers: list[dict], source: str) -> dict:
    return {
        "name": row["name"], "change_pct": row["change_pct"],
        "top_gainers": [stock for stock in top_gainers if not stock.get("code") or is_a_share(stock["code"])],
        "source": source, "source_rank": row.get("source_rank"), "theme_heat": row.get("theme_heat"),
    }


def _leader_gainer(row: dict) -> list[dict]:
    name = row.get("leader_name")
    return [{"code": normalize_code(name), "name": name, "change_pct": row.get("leader_pct")}] if name else []


def parse_concepts_from_em(
    df: Any, spot_lookup: dict[str, Any], logger: logging.Logger,
    theme_registry_snapshot: dict[str, Any] | None = None, market_date: str = "",
) -> list[dict[str, Any]]:
    source = "concept_em"
    rows = _concept_frame(df, source, ("板块名称", "名称", "name"))
    ranked = rank_concepts_for_review(rows, theme_registry_snapshot, market_date, logger)
    _validate_concepts(ranked, source)
    return [
        _concept_result(row, collect_concept_constituents(row["name"], spot_lookup, logger) or _leader_gainer(row), source)
        for row in ranked
    ]


def parse_concepts_from_mx(
    rows: Any, spot_lookup: dict[str, Any] | None = None, logger: logging.Logger | None = None,
    em_api_key: str = "", mx_concept_stock_total_budget_seconds: float = MX_CONCEPT_STOCK_TOTAL_BUDGET_SECONDS,
    theme_registry_snapshot: dict[str, Any] | None = None, market_date: str = "",
) -> list[dict[str, Any]]:
    source = "mx_concept_boards"
    ranked = rank_concepts_for_review(list(_dict_rows(rows)), theme_registry_snapshot, market_date, logger)
    _validate_concepts(ranked, source)
    results = []
    deadline = time.monotonic() + mx_concept_stock_total_budget_seconds
    for row in ranked:
        name = str(row.get("name") or "").strip()
        if not name:
            continue
        leader = row.get("leader") if isinstance(row.get("leader"), dict) else {}
        remaining = deadline - time.monotonic()
        gainers = fetch_mx_concept_stocks(
            name, logger, api_key=em_api_key, timeout_seconds=min(MX_CONCEPT_STOCK_TIMEOUT_SECONDS, remaining),
        ) if logger is not None and remaining > 0 else []
        if not gainers and leader.get("name"):
            gainers = [{
                "code": normalize_code(leader.get("code")), "name": leader["name"],
                "change_pct": to_float(leader.get("change_pct")),
            }]
        results.append(_concept_result({**row, "name": name, "change_pct": to_float(row.get("change_pct"))}, gainers, source))
    _validate_concepts(results, source)
    return results


def parse_concepts_from_ths(
    df: Any, theme_registry_snapshot: dict[str, Any] | None = None,
    market_date: str = "", logger: logging.Logger | None = None,
) -> list[dict[str, Any]]:
    source = "stock_board_concept_name_ths"
    rows = _concept_frame(df, source, ("概念名称", "板块名称", "板块", "名称"))
    ranked = rank_concepts_for_review(rows, theme_registry_snapshot, market_date, logger)
    _validate_concepts(ranked, source)
    return [_concept_result(row, _leader_gainer(row), source) for row in ranked]


def _name_key(value: Any) -> str:
    return "".join(str(value or "").split()).upper()


def parse_concepts_from_industry_summary(
    df: Any, spot_lookup: dict[str, Any], theme_registry_snapshot: dict[str, Any] | None = None,
    market_date: str = "", logger: logging.Logger | None = None,
) -> list[dict[str, Any]]:
    source = INDUSTRY_FALLBACK_SOURCE
    rows = _concept_frame(df, source, ("板块", "板块名称", "名称"))
    ranked = rank_concepts_for_review(rows, theme_registry_snapshot, market_date, logger)
    _validate_concepts(ranked, source)
    codes_by_name: dict[str, set[str]] = {}
    for key, item in (spot_lookup or {}).items():
        if isinstance(item, dict) and (code := normalize_code(item.get("code") or key)) and item.get("name"):
            codes_by_name.setdefault(_name_key(item["name"]), set()).add(code)
    concepts = []
    for row in ranked:
        codes = codes_by_name.get(_name_key(row.get("leader_name")), set())
        gainers = [{
            "code": next(iter(codes)), "name": row["leader_name"], "change_pct": row.get("leader_pct"),
        }] if len(codes) == 1 else []
        concepts.append(_concept_result(row, gainers, source))
    count = sum(bool(item["top_gainers"]) for item in concepts)
    if count < MIN_CONCEPT_COUNT:
        raise RuntimeError(f"{source} quality too low: resolved_leader_count={count}")
    return concepts


def _sample_current_concepts(market_date: str, collect: Callable[[], Any]):
    started = dt.datetime.now(MARKET_TZ)
    if concept_clock_at_cutoff(started.isoformat(), market_date, started) is None:
        return None
    value = collect()
    finished = dt.datetime.now(MARKET_TZ)
    if concept_clock_at_cutoff(finished.isoformat(), market_date, finished) is None or finished < started:
        return None
    return value, finished


def collect_concept_snapshot(
    spot_lookup: dict[str, Any],
    logger: logging.Logger,
    cached: dict[str, Any] | None = None,
    em_api_key: str = "",
    mx_concept_stock_total_budget_seconds: float = MX_CONCEPT_STOCK_TOTAL_BUDGET_SECONDS,
    ths_source_timeout_seconds: int = DEFAULT_EVENING_MAX_RUNTIME_SEC,
    market_date: str = "",
) -> ConceptSnapshot | None:
    checked = dt.datetime.now(MARKET_TZ)
    market_date = market_date or checked.date().isoformat()
    snapshot = concept_snapshot_at_cutoff(cached, market_date, checked)
    if concept_clock_at_cutoff(checked.isoformat(), market_date, checked) is not None:
        live = _collect_live_concepts(spot_lookup, logger, em_api_key, mx_concept_stock_total_budget_seconds,
                                      ths_source_timeout_seconds, market_date)
        if live is not None:
            return live
    if snapshot is None:
        return None
    boards = snapshot.boards
    # Legacy industry caches may be ordered by a same-named concept's heat.
    if all(row.get("source") == INDUSTRY_FALLBACK_SOURCE for row in boards):
        boards = sorted(boards, key=lambda row: to_float(row.get("source_rank")) or math.inf)
        boards = theme_registry.rank_boards_by_change(boards, CONCEPT_FINAL_LIMIT)
    return ConceptSnapshot(snapshot.observed_at, boards[:CONCEPT_FINAL_LIMIT])


def collect_concepts(*args, **kwargs) -> list[dict[str, Any]]:
    """Board-only API for review_boost."""
    snapshot = collect_concept_snapshot(*args, **kwargs)
    return snapshot.boards if snapshot is not None else []


def _collect_live_concepts(spot_lookup, logger, em_api_key, mx_concept_stock_total_budget_seconds,
                           ths_source_timeout_seconds, market_date):
    registry = theme_registry.load(path=THEME_REGISTRY_PATH, logger=logger)
    if market_date and (registry.get("updated_date") or "") > market_date:
        registry = {}
    options = {"theme_registry_snapshot": registry, "market_date": market_date, "logger": logger}

    def fetch(source, fetcher, **kwargs):
        return retry_fetch("concept_data", source, logger, fetcher, **kwargs)

    sources = (
        ("mx_concept_boards", lambda: parse_concepts_from_mx(
            fetch("mx_concept_boards", lambda: fetch_mx_concept_boards(logger, api_key=em_api_key), retries=1),
            em_api_key=em_api_key, mx_concept_stock_total_budget_seconds=mx_concept_stock_total_budget_seconds,
            **options,
        )),
        ("concept_em", lambda: parse_concepts_from_em(
            fetch("concept_em", ak.stock_board_concept_name_em), spot_lookup, **options,
        )),
        ("stock_board_concept_name_ths", lambda: parse_concepts_from_ths(
            fetch("stock_board_concept_name_ths", ak.stock_board_concept_name_ths,
                  retries=1, timeout_seconds=ths_source_timeout_seconds), **options,
        )),
        ("industry_summary_ths", lambda: parse_concepts_from_industry_summary(
            fetch("industry_summary_ths", ak.stock_board_industry_summary_ths), spot_lookup, **options,
        )),
    )

    def read_snapshot(collect):
        sample = _sample_current_concepts(market_date, collect)
        if sample is None:
            raise ValueError("Concept collection crossed its market session")
        boards, finished = sample
        payload = {"date": market_date, "updated_at": finished.isoformat(), "concepts": boards}
        snapshot = concept_snapshot_at_cutoff(payload, market_date, finished)
        if snapshot is None:
            raise ValueError("Invalid concept snapshot")
        _validate_concepts(snapshot.boards, "concept snapshot")
        return snapshot

    validated = ((source, lambda collect=collect: read_snapshot(collect)) for source, collect in sources)
    return _first_source("concept_data", validated, logger, lambda: None)


def validate_market_data_quality(market_data: dict[str, Any]) -> None:
    issues: list[str] = []
    checked = dt.datetime.now(MARKET_TZ)
    day = _quote_day(market_data.get("date"))
    if day is None and "date" in market_data:
        issues.append("invalid report date")
    day = day or checked.date()
    window = _quote_window(day, checked)

    index_data = market_data.get("index_data") or {}
    indices = index_data.get("indices") or {}
    rows = [indices[code] for code in TARGET_INDICES if isinstance(indices.get(code), dict)]
    priced_count = sum(_positive_price(row.get("price")) is not None for row in rows)
    index_times = _quote_times(index_data, day)
    index_tencent = index_data.get("source") == "index_tencent"
    if (
        index_data.get("stale") or index_data.get("source") == "cache" or index_times is None
        or not quote_observation_matches(index_data, day, checked, index_times)
        or any(not _quote_in_window(stamp, window, tencent=index_tencent) for stamp in index_times)
        or any(
            (times := _quote_times(row, day)) is None or not (times or index_times)
            or not quote_observation_matches(index_data, day, checked, times)
            or any(not _quote_in_window(stamp, window, tencent=index_tencent) for stamp in times)
            for row in rows
        )
    ):
        issues.append("stale index snapshot")
    if priced_count < 2:
        issues.append(f"index priced_count={priced_count} (<2)")

    spot = market_data.get("spot_data") or {}
    total = to_float(spot.get("total"))
    advancers = to_float(spot.get("advancers"))
    decliners = to_float(spot.get("decliners"))
    spot_times = _quote_times(spot, day)
    if (_stale_spot(spot) or not spot_times or not quote_observation_matches(spot, day, checked, spot_times)
            or any(not _quote_in_window(stamp, window, tencent=spot.get("source") == "spot_tencent") for stamp in spot_times)):
        issues.append("stale spot snapshot")
    if total is None or total < MIN_SPOT_TOTAL:
        issues.append(f"spot total={total} (<{MIN_SPOT_TOTAL})")
    if advancers is None or decliners is None:
        issues.append("spot breadth missing")

    concepts = _review_boards(market_data)
    valid_concepts = sum(1 for item in concepts if to_float(item.get("change_pct")) is not None)
    if len(concepts) < MIN_CONCEPT_COUNT:
        issues.append(f"concept count={len(concepts)} (<{MIN_CONCEPT_COUNT})")
    if valid_concepts < MIN_CONCEPT_COUNT:
        issues.append(f"concept valid_change_count={valid_concepts} (<{MIN_CONCEPT_COUNT})")

    if issues:
        raise RuntimeError(f"market data quality gate failed: {'; '.join(issues)}")


def _identify_gem_anchors(
    spot_lookup: dict[str, Any], index_move: float | None, logger: logging.Logger, *, today: dt.date | None = None,
) -> dict[str, Any]:
    result = get_provider().get_gem_anchor_weights(
        index_code="399006", cache_path=GEM_ANCHOR_WEIGHTS_PATH,
        ttl_days=GEM_ANCHOR_REFRESH_DAYS, top_n=GEM_ANCHOR_TOP_N, logger=logger, today=today,
    )
    if not result.ok:
        raise RuntimeError(f"GEM anchor weights unavailable: {result.error_code}")
    payload = result.data or {}
    weights, names = payload.get("weights") or {}, payload.get("names") or {}
    if not weights:
        return {}
    contributions = []
    missing_weights = []
    for code, weight in weights.items():
        quote = spot_lookup.get(code)
        move = to_float(quote.get("change_pct")) if isinstance(quote, dict) else None
        if move is None:
            missing_weights.append(weight)
        else:
            contributions.append((weight * move / 100, code, move))
    contributions.sort()
    total = math.fsum(item[0] for item in contributions) if contributions else None
    index_move = to_float(index_move)
    data = {}
    for label, items, sign in (("拖累", contributions, -1), ("拉升", contributions[::-1], 1)):
        data[label] = [
            {"名称": sanitize_text(names.get(code) or code, max_chars=20), "涨幅": move, "贡献pct": round(value, 2)}
            for value, code, move in items if value * sign > GEM_ANCHOR_EXPLAIN_THRESHOLD
        ][:3]
    data["合计贡献pct"] = round(total, 2) if total is not None else None
    data["缺失权重%"] = math.fsum(missing_weights)
    data["残差pp"] = round(index_move - total, 2) if index_move is not None and total is not None else None
    if total is not None and index_move and abs(index_move) > 0.01:
        data["解释度%"] = round(100 * abs(total / index_move), 1)
    return data


def _gem_anchor_evidence(market_data: dict, spot_lookup: dict, logger: logging.Logger) -> dict | None:
    try:
        indices = (market_data.get("index_data") or {}).get("indices") or {}
        index = indices.get("SZ399006") or {}
        return _identify_gem_anchors(
            spot_lookup, index.get("change_pct"), logger, today=dt.date.fromisoformat(market_data["date"]),
        ) or None
    except Exception as exc:
        logger.warning("GEM anchor evidence unavailable: %s", exc)
        return None


def _stale_spot(spot: dict) -> bool:
    return bool(spot.get("stale")) or spot.get("source") in ("spot_provider_cache", "cache")


def _near_limits(spot: dict) -> tuple[int, int] | None:
    # Neither unversioned legacy totals nor rounded moves establish a seal.
    metrics = spot.get("profit_effect_metrics")
    if _stale_spot(spot) or not isinstance(metrics, dict) or metrics.get("method") != "board_normalized_v1":
        return None
    n, up, down = (metrics.get(k) for k in ("profiled_count", "actual_limit_up_count", "actual_limit_down_count"))
    if not all(type(x) is int and x >= 0 for x in (n, up, down)) or n < MIN_SPOT_TOTAL or up + down > n:
        return None
    adv, dec, flat = (spot.get(k) for k in ("advancers", "decliners", "flat"))
    if not all(type(x) is int and x >= 0 for x in (adv, dec, flat)):
        return None
    if n != adv + dec + flat or up > adv or down > dec:
        return None
    return up, down


def _review_boards(market_data: dict) -> list[dict]:
    return theme_registry.review_boards(market_data.get("concepts"))


def build_user_prompt(
    market_data: dict[str, Any],
    spot_lookup: dict[str, Any] | None = None,
    logger: logging.Logger | None = None,
    review_boost_context: str = "",
) -> tuple[str, list[str]]:
    logger = logger or logging.getLogger(__name__)
    _require_report_session(dt.date.fromisoformat(market_data["date"]), dt.datetime.now(MARKET_TZ).date())
    index_data = market_data.get("index_data") or {}
    spot = market_data.get("spot_data") or {}
    concepts = _review_boards(market_data)
    industry_fallback = any(c.get("source") == INDUSTRY_FALLBACK_SOURCE for c in concepts)
    if _stale_spot(spot):
        raise ValueError("stale spot snapshot")
    limits = _near_limits(spot)
    metrics = spot["profit_effect_metrics"] if limits else {}
    constrained = limits and limits[1] > limits[0]
    history = load_profit_effect_history(metrics, market_data["date"])
    evidence = {
        "交易日": market_data["date"], "指数": index_data,
        "宽度": {key: spot.get(key) for key in ("total", "advancers", "decliners", "flat")},
        "赚钱效应": {k.replace("actual_limit", "near_limit"): v for k, v in metrics.items()} or "近板数据不足",
        "历史分位": {k.replace("actual_limit", "near_limit"): v for k, v in history["percentile_ranks"].items() if v is not None},
        "风险约束": "近跌停多于近涨停，市场偏弱，禁止做多和条件做多" if constrained else "按宽度与主线证据研判",
        "行业降级" if industry_fallback else "概念Top15": concepts,
        "情绪龙样本": [
            {"code": code, "name": sanitize_text(row.get("name")), "limit_up_count": _nonnegative_int(row.get("limit_up_count"))}
            for row in _dict_rows(market_data.get("demon_stocks", [])[:10]) if (code := normalize_code(row.get("code")))
        ],
    }
    anchors = market_data.get("gem_anchor_attribution")
    if "gem_anchor_attribution" not in market_data:
        lookup = spot_lookup if spot_lookup is not None else spot.get("spot_lookup")
        if isinstance(lookup, dict):
            anchors = _gem_anchor_evidence(market_data, lookup, logger)
    if anchors is not None:
        evidence["创业板权重股贡献"] = anchors
    else:
        evidence["创业板权重归因"] = "权重数据暂缺"
    history_block = ""
    if not industry_fallback:
        registry = theme_registry.load(path=THEME_REGISTRY_PATH, logger=logger)
        if (registry.get("updated_date") or "") <= market_data["date"]:
            history_block = theme_registry.to_prompt_block(registry, concepts)
    boost = _parse_boost_context(review_boost_context)
    parts = (
        json.dumps(evidence, ensure_ascii=False, separators=(",", ":")),
        history_block,
        build_mainline_prompt_block(market_data.get("mainline_candidate_book") or {}),
        "\n".join(boost["methods"]),
    )
    return "\n\n".join(part for part in parts if part), [row["name"] for row in concepts if row.get("name")]


_JSON_FENCE = re.compile(r"```(?:json)?\s*(.*?)```", re.IGNORECASE | re.DOTALL)


def extract_response_parts(raw_text: str) -> tuple[dict[str, Any], str]:
    text = (raw_text or "").strip()
    if has_model_veto(text):
        return DEFENSE_FIELDS.copy(), ""
    decoder = json.JSONDecoder()
    for match in _JSON_FENCE.finditer(text):
        try:
            value = decoder.decode(match[1].strip())
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value, (text[:match.start()] + text[match.end():]).strip()
    for match in re.finditer(r"\{", text):
        try:
            value, size = decoder.raw_decode(text, idx=match.start())
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value, (text[:match.start()] + text[size:]).strip()
    return {}, text


def send_telegram_text(bot_token: str, chat_id: str, text: str, logger: logging.Logger) -> None:
    if not text.strip():
        return

    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = {"chat_id": chat_id, "text": text}

    result = post_json_with_retry(
        url,
        json_body=payload,
        timeout=(10, 30),
        max_retries=max(TELEGRAM_MAX_RETRIES - 1, 0),
        backoff_base_sec=1.0,
        backoff_factor=2.0,
        respect_retry_after=True,
    )
    if not result.ok:
        description = ""
        if isinstance(result.response_json, dict):
            description = str(result.response_json.get("description") or "")
        if not description:
            description = result.response_text or result.error or "unknown"
        raise RuntimeError(
            f"Telegram send failed: status={result.status_code} type={result.error_type} detail={description}"
        )

    logger.info("Telegram message sent (%s chars)", len(text))


def send_telegram_document(
    bot_token: str,
    chat_id: str,
    file_path: Path,
    logger: logging.Logger,
    caption: str | None = None,
) -> None:
    if not file_path.exists():
        raise FileNotFoundError(f"Telegram document not found: {file_path}")

    url = f"https://api.telegram.org/bot{bot_token}/sendDocument"
    safe_caption = (caption or "").strip()
    if len(safe_caption) > TELEGRAM_DOC_CAPTION_LIMIT:
        safe_caption = safe_caption[: TELEGRAM_DOC_CAPTION_LIMIT - 3] + "..."

    payload = {"chat_id": str(chat_id)}
    if safe_caption:
        payload["caption"] = safe_caption

    result = post_file_with_retry(
        url,
        data=payload,
        file_field="document",
        file_path=file_path,
        timeout=(10, 120),
        max_retries=max(TELEGRAM_MAX_RETRIES - 1, 0),
        backoff_base_sec=1.0,
        backoff_factor=2.0,
        respect_retry_after=True,
    )
    if not result.ok:
        description = ""
        if isinstance(result.response_json, dict):
            description = str(result.response_json.get("description") or "")
        if not description:
            description = result.response_text or result.error or "unknown"
        raise RuntimeError(
            f"Telegram document send failed: status={result.status_code} type={result.error_type} detail={description}"
        )

    logger.info("Telegram document sent: %s", file_path.name)


def llm_retry_delay_seconds(exc: Exception, attempt: int) -> float:
    status_code = getattr(exc, "status_code", None)
    if status_code is None:
        status_code = getattr(getattr(exc, "response", None), "status_code", None)
    try:
        parsed_status = int(status_code) if status_code is not None else None
    except (TypeError, ValueError):
        parsed_status = None

    error_text = f"{type(exc).__name__}: {exc}".lower()
    cooldown_markers = (
        "auth_unavailable",
        "no auth available",
        "server_is_overloaded",
        "overloaded",
        "timed out",
        "timeout",
    )
    needs_cooldown = (
        isinstance(exc, TimeoutError)
        or (parsed_status is not None and (parsed_status in {408, 409, 429} or parsed_status >= 500))
        or any(marker in error_text for marker in cooldown_markers)
    )
    if needs_cooldown:
        if attempt >= 2:
            return LLM_RETRY_EXTENDED_BACKOFF_SECONDS
        return LLM_RETRY_COOLDOWN_SECONDS
    return min(8.0 * max(attempt, 1), 30.0)


def call_llm(
    client: OpenAI,
    model: str,
    user_prompt: str,
    logger: logging.Logger,
    runtime_cfg: dict[str, str] | None = None,
) -> str:
    last_error: Exception | None = None

    for attempt in range(1, LLM_MAX_RETRIES + 1):
        try:
            logger.info("Calling LLM (attempt %s/%s)", attempt, LLM_MAX_RETRIES)
            resp = client.chat.completions.create(
                model=model,
                messages=[
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {"role": "user", "content": user_prompt},
                ],
                temperature=0.3,
                **llm_completion_options(
                    runtime_cfg,
                    "EVENING_REVIEW_MAX_COMPLETION_TOKENS",
                    16000,
                ),
            )
            content_text = extract_chat_message_text(resp)

            return content_text

        except Exception as exc:
            last_error = exc
            logger.exception("LLM call failed on attempt %s/%s: %s", attempt, LLM_MAX_RETRIES, exc)
            if attempt >= LLM_MAX_RETRIES:
                break
            sleep_seconds = llm_retry_delay_seconds(exc, attempt) + random.uniform(0.5, 2.0)
            logger.warning(
                "LLM retry scheduled in %.1fs after attempt %s/%s",
                sleep_seconds,
                attempt,
                LLM_MAX_RETRIES,
            )
            time.sleep(sleep_seconds)

    raise RuntimeError(f"LLM call failed after {LLM_MAX_RETRIES} attempts: {last_error}") from last_error


def _write_artifact(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    handle = temporary.open("x", encoding="utf-8")
    try:
        with handle:
            handle.write(text)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)
    return path


def save_output(
    market_data: dict[str, Any], meta: dict[str, Any], article: str,
    logger: logging.Logger, boost: dict | None = None,
) -> Path:
    boost = boost or _parse_boost_context("")
    payload = {
        "date": market_data["date"], "generated_at": dt.datetime.now(MARKET_TZ).isoformat(),
        "meta": meta, "article": article, "market_data": market_data,
        **{key: market_data[key] for key in DEFENSE_FIELDS if key in market_data},
        "review_boost_context_summary": {
            key: boost[key] for key in ("context_used", "context_parse_ok", "bias_count", "theme_miss_count", "stock_miss_count")
        },
    }
    path = _write_artifact(
        EVENING_REVIEW_REPORTS_DIR / f"{market_data['date']}.json",
        json.dumps(payload, ensure_ascii=False, indent=2),
    )
    logger.info("Saved output to %s", path)
    return path


def build_markdown_report(
    market_date: str, meta: dict[str, Any], article: str, *, gem_anchor_attribution: dict | None = None,
) -> str:
    risk = f"- 风险约束：{meta['near_limit_risk']}，暂停做多。\n" if meta.get("near_limit_risk") else ""
    quality = f"- RUN_QUALITY={DEGRADED_DEFENSE}\n" if is_defensive(meta) else ""
    coverage = "权重数据暂缺"
    if gem_anchor_attribution is not None:
        missing = gem_anchor_attribution["缺失权重%"]
        coverage = f"样本内缺失权重 {missing:g}%"
        if gem_anchor_attribution["合计贡献pct"] is None:
            coverage += "；无有效成分涨跌幅"
        elif gem_anchor_attribution["残差pp"] is None:
            coverage += "；创业板指涨跌幅暂缺，无法计算残差"
        elif missing:
            coverage += "；合计贡献仅计有效行情"
    return (
        f"# {market_date} 晚间解盘\n\n## {meta['title']}\n\n"
        f"- 情绪：{meta['emotion']}\n- 情绪阶段：{meta['emotion_phase']}\n- 置信度：{meta['confidence']}\n"
        f"- 仓位建议：{meta['position_pct']}%\n- 方向偏置：{meta['bias']}\n"
        f"{quality}{risk}- 创业板权重股归因：{coverage}。\n\n---\n\n{article.strip()}\n"
    )


# T+1 evaluations are reduced to fixed judgment methods before building any T+2 prompt.
BOOST_METHODS = (
    (("外推", "延续", "退潮", "高位", "轮动"), "独立复核今日结构和生命周期，比较延续与接棒。"),
    (("容量", "承接", "梯队", "确认"), "用当日容量承接、梯队与可交易条件复核判断。"),
    (("指数", "宽度", "情绪", "市场"), "分别复核全市场风险和局部机会。"),
)
BOOST_DEFAULT_METHOD = "按当日证据复核持续性、容量承接和失效条件。"
RE_RETROSPECTIVE_LABEL = re.compile(
    r"review_boost|retrospective_theme_miss|(?:theme|stock)_(?:hits|misses)|"
    r"(?:T\s*\+\s*1|复盘).{0,8}(?:命中|遗漏|漏评)",
    re.IGNORECASE,
)


def _parse_boost_context(review_boost_context: str) -> dict[str, Any]:
    try:
        feedback = json.loads(review_boost_context) if review_boost_context else None
    except (TypeError, ValueError):
        feedback = None
    data = feedback if isinstance(feedback, dict) else {}
    if "methods" in data:
        allowed = [method for _, method in BOOST_METHODS] + [BOOST_DEFAULT_METHOD]
        methods = data["methods"] if isinstance(data["methods"], list) else []
        return {
            "context_used": True, "context_parse_ok": data.get("context_parse_ok") is True,
            **{key: _nonnegative_int(data.get(key)) for key in ("bias_count", "theme_miss_count", "stock_miss_count")},
            "methods": [method for method in allowed if method in methods],
        }
    biases = data.get("bias_patterns")
    biases = [item for item in biases[:5] if isinstance(item, str) and item.strip()] if isinstance(biases, list) else []
    theme_count = sum(bool(item.get("theme")) for item in _dict_rows(data.get("theme_misses")))
    stock_count = sum(bool(item.get("code")) for item in _dict_rows(data.get("stock_misses")))
    has_labels = bool(theme_count or stock_count or data.get("theme_hits") or data.get("stock_hits"))
    methods = [
        method for keys, method in BOOST_METHODS if any(key in bias for bias in biases for key in keys)
    ]
    if not methods and (biases or has_labels):
        methods = [BOOST_DEFAULT_METHOD]
    return {
        "context_used": bool(review_boost_context), "context_parse_ok": isinstance(feedback, dict),
        "bias_count": len(biases), "theme_miss_count": min(theme_count, 3), "stock_miss_count": min(stock_count, 3),
        "methods": methods,
    }


def load_review_boost_context(market_date: str, logger: logging.Logger) -> str:
    path = REVIEW_BOOST_REPORTS_DIR / f"{market_date}.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_object,
                             parse_constant=_invalid_cache_constant)
    except FileNotFoundError:
        return ""
    except (ValueError, OSError, RecursionError) as exc:
        logger.warning("Review boost unreadable for %s: %s", market_date, exc)
        return ""
    if not isinstance(payload, dict) or payload.get("valid") is not True or is_defensive(payload):
        return ""
    evaluation = payload.get("evaluation")
    if not isinstance(evaluation, dict):
        return ""
    # Keep labels out of the normalized context, including rationale and accuracy strings.
    parsed = _parse_boost_context(json.dumps(evaluation, ensure_ascii=False))
    return json.dumps(parsed, ensure_ascii=False)


def normalize_review_meta(
    candidate_meta: dict[str, Any] | None, logger: logging.Logger, source: str,
    fill_required_defaults: bool = True,
) -> dict[str, Any]:
    if not isinstance(candidate_meta, dict) or not candidate_meta:
        return {}
    meta = {}
    for key, spec in REVIEW_META_SCHEMA.items():
        value = candidate_meta.get(key)
        kind = spec["type"]
        if kind == "text" and isinstance(value, str):
            value = value.strip()
            if value and (key not in META_ENUMS or value in META_ENUMS[key]):
                meta[key] = value
        elif kind == "int" and not isinstance(value, bool):
            if (position := to_float(value)) is not None:
                meta[key] = max(spec["min"], min(spec["max"], round(position)))
        elif (kind == "list" and isinstance(value, list)) or (kind == "dict" and isinstance(value, dict)):
            meta[key] = value
    if fill_required_defaults:
        for key in ("index_sentiment", "local_profit_effect"):
            meta.setdefault(key, "中")
        for key in ("mainline_outlook", "rotation_candidates"):
            meta.setdefault(key, [])
        meta.setdefault("bias_check", "无历史偏差数据")
    return meta


def merge_review_meta(
    base_meta: dict[str, Any], patch_meta: dict[str, Any], logger: logging.Logger, source: str,
) -> dict[str, Any]:
    return normalize_review_meta(base_meta, logger, source) | normalize_review_meta(patch_meta, logger, source, False)


AGGRESSIVE_BIAS_VALUES = ("做多", "条件做多")


def _validate_breadth_consistency(meta, spot, logger):
    spot = spot if isinstance(spot, dict) else {}
    if _stale_spot(spot):
        raise ValueError("stale spot snapshot")
    adv, dec = (_nonnegative_int(spot.get(key)) for key in ("advancers", "decliners"))
    current = meta.get("index_sentiment", "中")
    ratio = adv / (adv + dec) if adv + dec else None
    corrected = current
    if ratio is not None:
        if ratio < _BREADTH_IS_WEAK_RATIO:
            corrected = "弱"
        elif ratio > _BREADTH_IS_STRONG_RATIO and current == "弱":
            corrected = "中"
    limits = _near_limits(spot)
    meta.pop("near_limit_risk", None)
    if limits and limits[1] > limits[0]:
        corrected = "弱"
        meta["near_limit_risk"] = f"近跌停{limits[1]}家，多于近涨停{limits[0]}家"
    if corrected != current:
        reason = meta.get("near_limit_risk") or f"ratio={ratio:.2f}"
        logger.warning("Index sentiment %s -> %s (%s)", current, corrected, reason)
        meta["index_sentiment"] = corrected
        meta["_breadth_correction_reasons"] = [f"is:{current}->{corrected}({reason})"]
    divergence = ratio is not None and ratio < _BREADTH_DIVERGENCE_RATIO and meta.get("local_profit_effect") in {"强", "中"}
    meta["_breadth_auto_corrected"] = corrected != current or bool(meta.get("_breadth_auto_corrected"))
    meta["sentiment_divergence"] = meta["sentiment_divergence_flag"] = divergence
    return meta


def enforce_bias_constraint(meta: dict[str, Any], logger: logging.Logger) -> dict[str, Any]:
    if "弱" not in (meta.get("index_sentiment"), meta.get("local_profit_effect")) or meta.get("bias") not in AGGRESSIVE_BIAS_VALUES:
        return meta
    actionable = any(
        item.get("role") == "主线" and item.get("outlook") != "退潮"
        and item.get("confirmation") and item.get("invalidation")
        for item in _dict_rows(meta.get("mainline_outlook"))
    )
    bias = "条件做多" if actionable and not meta.get("near_limit_risk") else "观望"
    if bias != meta["bias"]:
        logger.info("Bias adjusted from %s to %s after sentiment validation", meta["bias"], bias)
        meta["bias"] = bias
    return meta


def resolve_quality_gate_mode(mode: str | None, logger: logging.Logger, source: str) -> str:
    mode = str(mode or "A").strip().upper()
    if mode not in {"OFF", "A", "B"}:
        logger.warning("Invalid quality gate mode %s from %s; using A", mode, source)
        return "A"
    return mode


def _clean_records(records: Any, fields: dict, banned: list[str], direction_names: set[str]) -> list[dict]:
    rows: dict[str, dict] = {}
    for record in _dict_rows(records):
        row = {
            key: clean_disciplined_text(sanitize_text(record[key], max_chars=360), banned)
            for key in fields if isinstance(record.get(key), str)
        }
        direction = row.get("direction")
        if direction not in direction_names or not all(row.get(key) for key in fields):
            continue
        if any(RE_RETROSPECTIVE_LABEL.search(value) for value in row.values()):
            continue
        if fields is OUTLOOK_FIELDS:
            if row["role"] not in OUTLOOK_FIELDS["role"].split("|") or row["outlook"] not in OUTLOOK_FIELDS["outlook"].split("|"):
                continue
            if row["confirmation"] == row["invalidation"]:
                continue
        rows.setdefault(direction, row)
    return list(rows.values())


def _demon_meta(generated: Any, samples: Any, banned: list[str]) -> tuple[list[dict], dict[str, int]]:
    actual = {
        code: row for row in _dict_rows(samples) if is_a_share(code := normalize_code(row.get("code")))
    }
    predictions = {
        code: row for row in _dict_rows(generated) if (code := normalize_code(row.get("code"))) in actual
    }
    cleaned = []
    for code, source in actual.items():
        prediction = predictions.get(code, {})
        row = {
            key: RE_DEMON_PRICE.sub(" ", clean_disciplined_text(sanitize_text(value, max_chars=200), banned)).strip()
            for key in DEMON_FIELDS if key != "code" and isinstance((value := prediction.get(key) or source.get(key)), str)
        }
        invalid = [key for key in ("phase", "current_height", "target", "circuit_breaker_line") if not row.get(key)]
        if row.get("target") in {"看连板预期", "先看反包板"}:
            invalid.append("target")
        circuit = row.get("circuit_breaker_line", "")
        if circuit and not any(word in circuit for word in ("板块", "题材", "主线", "梯队", "容量", "前排")):
            invalid.append("circuit_breaker_line")
        cleaned.append({
            **row, "code": code, "name": sanitize_text(source.get("name")), "limit_up_count": _nonnegative_int(source.get("limit_up_count")),
            "source_branches": [sanitize_text(branch) for branch in (source.get("source_branches") or []) if isinstance(branch, str)],
            "valid_for_trading": not invalid, "reject_reasons": invalid,
        })
    tradable = sum(row["valid_for_trading"] for row in cleaned)
    observe = len(cleaned) - tradable
    return cleaned, {"tradable_count": tradable, "observe_only_count": observe, "rejected_count": observe}


def _section_evidence(meta: dict[str, Any]) -> dict[str, str]:
    outlook = meta["mainline_outlook"]
    evidence = {
        "盘面定调": f"{meta['emotion']}，{meta['emotion_phase']}。指数情绪{meta['index_sentiment']}，局部赚钱效应{meta['local_profit_effect']}。",
        "题材强度": "\n".join(f"- {row['direction']}（{row['role']}，{row['outlook']}）：{row['thesis']}" for row in outlook),
        "明日观察": "\n".join(f"- [ ] {row['direction']}：{row['confirmation']}" for row in outlook),
        "应对策略": f"**仓位**：{meta['position_pct']}%。\n\n**方向**：{meta['bias']}。",
    }
    if outlook:
        evidence["应对策略"] += "\n\n**回撤条件**：" + "；".join(f"{row['direction']} {row['invalidation']}" for row in outlook)
    return evidence


def _stock_codes_by_name(spot_lookup: dict, market_data: dict) -> dict[str, str]:
    identities: dict[str, set[str]] = {}
    rows = [*spot_lookup.values(), *_dict_rows(market_data.get("demon_stocks"))]
    for concept in _dict_rows(market_data.get("concepts")):
        rows.extend(_dict_rows(concept.get("top_gainers")))
    for row in _dict_rows(rows):
        code, name = normalize_code(row.get("code")), sanitize_text(row.get("name"))
        if code and len(name) >= 2 and name != code:
            identities.setdefault(name, set()).add(code)
    return {name: next(iter(codes)) for name, codes in identities.items() if len(codes) == 1}


def _rotation_failures(article: str, candidates: list[dict]) -> list[str]:
    block = re.search(r"^#{1,2}\s*次日轮动候选[^\n]*\n(.*?)(?=^#{1,2}\s|\Z)", article, re.MULTILINE | re.DOTALL)
    if not block:
        return ["缺少次日轮动候选"]
    groups = re.split(r"^#{3,6}\s*\d+[.、]\s*", block[1], flags=re.MULTILINE)[1:]
    if len(groups) != 2 or len(candidates) != 2:
        return ["次日轮动候选需要两个有效方向"]
    failures = []
    directions = {item["direction"] for item in candidates}
    codes = set()
    for group in groups:
        title, _, body = group.partition("\n")
        title = title.strip()
        if title in directions:
            directions.remove(title)
        else:
            failures.append(f"次日轮动候选缺少同名结构化方向 {title}")
        for label in ("辨识度龙头", "弹性先锋", "备选补位"):
            lines = [line for line in body.splitlines() if label in line]
            matches = re.findall(r"(?<!\d)[0-9]{6}(?!\d)", lines[0]) if len(lines) == 1 else []
            if len(matches) == 1 and matches[0] not in codes:
                codes.add(matches[0])
            elif not (label == "备选补位" and len(lines) == 1 and "暂缺" in lines[0] and not matches):
                failures.append(f"{title} 的{label}需要一只独立标的")
        if not all(label in body for label in ("晋级条件", "降级条件")):
            failures.append(f"{title} 缺少晋级或降级条件")
    return failures


def finalize_review(
    market_data: dict, raw_meta: dict, article: str, boost: dict, mode: str,
    logger: logging.Logger, spot_lookup: dict,
) -> tuple[dict, str]:
    """Normalize model data, then gate the same article that consumers will read."""
    config = load_config(QUALITY_GATE_CONFIG)
    banned = config["banned_phrases"]
    meta = normalize_review_meta(raw_meta, logger, "LLM")
    missing = [field for field in ("emotion", "emotion_phase", "bias", "position_pct") if field not in meta]
    if missing or not article.strip():
        raise ValueError(f"Invalid evening review response; missing meta {missing} or article")
    concept_names = {row["name"] for row in _review_boards(market_data)}
    for key, fields in (("mainline_outlook", OUTLOOK_FIELDS), ("rotation_candidates", ROTATION_FIELDS)):
        meta[key] = _clean_records(meta[key], fields, banned, concept_names)
    # Explicit outcome labels or missing forward evidence cannot create a promoted direction.
    if (raw_meta.get("mainline_outlook") or meta["bias"] in AGGRESSIVE_BIAS_VALUES) and not meta["mainline_outlook"]:
        raise ValueError("Mainline outlook has no valid current-market direction")
    _validate_breadth_consistency(meta, market_data.get("spot_data"), logger)
    enforce_bias_constraint(meta, logger)
    meta["title"] = clean_disciplined_text(sanitize_text(meta.get("title"), max_chars=40), banned) or meta["emotion"]
    meta.setdefault("confidence", "中")
    meta["bias_check"] = " ".join(boost["methods"]) or "无历史偏差数据"
    meta["demon_stocks"], meta["operability_summary"] = _demon_meta(meta.get("demon_stocks"), market_data.get("demon_stocks"), banned)
    book = market_data.get("mainline_candidate_book") or {}
    coverage = market_data.get("mx_branch_coverage")
    meta.update({
        "meta_schema_version": "evening_review.v2.1",
        "mx_branch_coverage": coverage if isinstance(coverage, dict) else {},
        "mainline_candidate_book": book, "stock_roles": book.get("all_stock_roles") or {},
    })
    aliases = _stock_codes_by_name(spot_lookup, market_data)
    weak = (
        any(marker in meta["emotion"] or marker in meta["emotion_phase"] for marker in config["weak_market_markers"])
        or meta["index_sentiment"] == meta["local_profit_effect"] == "弱"
    )
    article = clean_article(article, config, stock_codes_by_name=aliases, section_fallbacks=_section_evidence(meta), weak_market=weak)
    if RE_RETROSPECTIVE_LABEL.search(article) or RE_RETROSPECTIVE_LABEL.search(meta["title"]):
        raise ValueError("Evening quality gate failed: retrospective outcome label in forecast")
    report = analyze_text(
        article, list(REQUIRED_SECTIONS), WEAK_MARKET_MAX_STOCKS, banned, config["weak_market_markers"],
        set(config["non_stock_upper_tokens"]), set(config["stock_whitelist"]), stock_codes_by_name=aliases, weak_market=weak,
    )
    failures = list(report["failures"])
    if mode != "OFF":
        rotation = _rotation_failures(article, meta["rotation_candidates"])
        if rotation:
            logger.warning("Rotation presentation: %s", " / ".join(rotation))
            if mode == "B":
                failures.extend(rotation)
    if failures:
        raise ValueError("Evening quality gate failed: " + " / ".join(failures))
    return meta, article


def notify_failure(
    bot_token: str | None,
    chat_id: str | None,
    message: str,
    logger: logging.Logger,
    dry_run: bool,
) -> None:
    logger.error(message)

    if dry_run or not bot_token or not chat_id:
        return

    safe_message = message if len(message) <= TELEGRAM_CHAR_LIMIT else f"{message[: TELEGRAM_CHAR_LIMIT - 3]}..."

    try:
        send_telegram_text(bot_token, chat_id, safe_message, logger)
    except Exception as exc:
        logger.exception("Failed to send error notification: %s", exc)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate A-share evening review and send to Telegram.")
    parser.add_argument("--dry-run", action="store_true", help="Print output instead of sending Telegram messages.")
    parser.add_argument("--date", default="", help="Override trade date (YYYY-MM-DD). Defaults to today.")
    parser.add_argument(
        "--quality-gate-mode",
        default="",
        help="Rotation presentation checks: OFF (skip), A (warn), B (required). Core checks always apply.",
    )
    args = parser.parse_args()

    started_at = time.monotonic()
    today = dt.datetime.now(MARKET_TZ).date()
    try:
        day = dt.date.fromisoformat(args.date.strip()) if args.date else today
        _require_report_session(day, today)
    except ValueError:
        parser.error("--date must be YYYY-MM-DD")
    except RuntimeError as exc:
        logging.getLogger(__name__).warning("%s", exc)
        return 1
    market_date = day.isoformat()
    logger = setup_logger()

    try:
        runtime_cfg = load_runtime_config()
    except Exception as exc:
        logger.exception("Failed to load runtime config: %s", exc)
        return 1

    llm_base_url = cfg_get(runtime_cfg, "LLM_BASE_URL")
    llm_api_key = cfg_get(runtime_cfg, "LLM_API_KEY")
    llm_model = resolve_evening_llm_model(runtime_cfg)
    tg_bot_token = cfg_get(runtime_cfg, "TG_BOT_TOKEN")
    tg_chat_id = cfg_get(runtime_cfg, "TG_CHAT_ID")
    evening_max_runtime_sec = cfg_positive_int(runtime_cfg, "EVENING_MAX_RUNTIME_SEC", DEFAULT_EVENING_MAX_RUNTIME_SEC)
    raw_quality_gate_mode = args.quality_gate_mode or cfg_get(runtime_cfg, "EVENING_QUALITY_GATE_MODE", "A")
    quality_gate_mode = resolve_quality_gate_mode(raw_quality_gate_mode, logger, "cli/env")

    if not all([llm_base_url, llm_api_key, llm_model]):
        notify_failure(
            tg_bot_token,
            tg_chat_id,
            "❌ evening_review config missing required LLM fields.",
            logger,
            args.dry_run,
        )
        return 1

    if not args.dry_run and not all([tg_bot_token, tg_chat_id]):
        logger.error("Telegram config missing required fields (TG_BOT_TOKEN / TG_CHAT_ID).")
        return 1

    logger.info("Evening review started for %s (dry_run=%s, tz=UTC+8)", market_date, args.dry_run)
    logger.info("Evening runtime budget: EVENING_MAX_RUNTIME_SEC=%ss", evening_max_runtime_sec)
    logger.info("Evening quality gate mode: %s", quality_gate_mode)

    defensive = False
    try:
        market_cache = load_market_cache(logger)
        same_day_cache = market_cache.get("date") == market_date
        index_data = collect_index_data(
            logger,
            cached=market_cache.get("index_data") if same_day_cache else None,
            trade_date=market_date,
        )
        if not _complete_index_evidence(index_data):
            index_data = index_data | DEFENSE_FIELDS
        defensive = is_defensive(index_data)
        spot_data = collect_spot_data(
            logger,
            cached=market_cache.get("spot_data"),
            trade_date=market_date,
        )
        defensive |= is_defensive(spot_data)
        spot_lookup = spot_data.get("spot_lookup", {})
        em_api_key = cfg_get(runtime_cfg, "EM_API_KEY", "")
        concept_snapshot = collect_concept_snapshot(
            spot_lookup,
            logger,
            cached=market_cache,
            em_api_key=em_api_key,
            mx_concept_stock_total_budget_seconds=float(evening_max_runtime_sec),
            ths_source_timeout_seconds=120,
            market_date=market_date,
        )
        if concept_snapshot is None:
            raise RuntimeError("No concept snapshot available at the evening cutoff")
        concepts = concept_snapshot.boards
        market_data = {
            "date": market_date,
            "index_data": index_data,
            "spot_data": {key: value for key, value in spot_data.items()
                          if key not in {"spot_lookup", "universe", "universe_updated_at"}},
            "concepts": concepts,
        }
        validate_market_data_quality(market_data)

        defensive |= is_defensive(market_data)
        gem_anchor_attribution = None
        boost = _parse_boost_context("")
        if not defensive:
            demon_sample = _sample_current_concepts(
                market_date, lambda: fetch_mx_demon_stocks(concepts, logger, em_api_key),
            )
            demon_stocks, mx_branch_coverage = demon_sample[0] if demon_sample is not None else ([], {})
            try:
                mainline_candidate_book = build_mainline_candidate_book(
                    market_date=market_date,
                    concepts=concepts,
                    demon_stocks=demon_stocks,
                    spot_lookup=spot_lookup,
                    logger=logger,
                    provider=get_provider(),
                    runtime_cfg=runtime_cfg,
                )
            except Exception as _candidate_exc:
                logger.warning("build_mainline_candidate_book failed (non-fatal): %s", _candidate_exc)
                mainline_candidate_book = {}

            gem_anchor_attribution = _gem_anchor_evidence(market_data, spot_lookup, logger)
            market_data.update({
                "demon_stocks": demon_stocks,
                "mainline_candidate_book": mainline_candidate_book,
                "mx_branch_coverage": mx_branch_coverage,
                "gem_anchor_attribution": gem_anchor_attribution,
            })
            review_boost_context = load_review_boost_context(market_date, logger)
            boost = _parse_boost_context(review_boost_context)
            user_prompt, _ = build_user_prompt(market_data, spot_lookup, logger, review_boost_context)
            validate_market_data_quality(market_data)
            with OpenAI(
                base_url=llm_base_url, api_key=llm_api_key,
                timeout=LLM_REQUEST_TIMEOUT_SECONDS, max_retries=0,
            ) as client:
                raw_response = call_llm(client, llm_model, user_prompt, logger, runtime_cfg)
            raw_meta, raw_article = extract_response_parts(raw_response)
            defensive = is_defensive(raw_meta)
            if not defensive:
                meta, article = finalize_review(market_data, raw_meta, raw_article, boost, quality_gate_mode, logger, spot_lookup)

        if defensive:
            meta = {"title": "行情证据不足", "emotion": "暂缺", "emotion_phase": "暂缺", "confidence": "低",
                    "position_pct": 0, "bias": "防御"}
            article = "行情证据不足，仓位为 0%，本次报告不可用于评估。"
            for field in ("demon_stocks", "mainline_candidate_book"):
                market_data.pop(field, None)
        quality = DEFENSE_FIELDS if defensive else {"run_quality": "NORMAL", "eval_eligible": True}
        market_data.update(quality)
        meta.update(quality)
        markdown = build_markdown_report(market_date, meta, article, gem_anchor_attribution=gem_anchor_attribution)
        market_data["spot_data"]["spot_lookup"] = {
            code: {"name": name} for code, row in spot_lookup.items()
            if isinstance(row, dict) and isinstance((name := row.get("name")), str) and name and name in article
        }
        markdown_path = _write_artifact(EVENING_REVIEW_REPORTS_DIR / f"evening_review_{market_date}.md", markdown)
        report_json_path = save_output(market_data, meta, article, logger, boost)

        if not defensive:
            checked = dt.datetime.now(MARKET_TZ)
            if concept_clock_at_cutoff(checked.isoformat(), market_date, checked) is not None:
                try:
                    registry = theme_registry.load(path=THEME_REGISTRY_PATH, logger=logger)
                    registry = theme_registry.update(registry, market_date, concepts, logger)
                    theme_registry.save(registry, path=THEME_REGISTRY_PATH)
                except Exception as exc:
                    logger.warning("Theme registry update failed: %s", exc)
            save_market_cache(
                {
                    "date": market_date,
                    "updated_at": checked.isoformat(),
                    "concepts_observed_at": concept_snapshot.observed_at.isoformat(),
                    "index_data": index_data,
                    "spot_data": spot_data,
                    "concepts": concepts,
                },
                logger,
            )

            from core.rotation_pool_b import update_rotation_pool_b_from_report

            pool = update_rotation_pool_b_from_report(report_json_path, logger)
            logger.info("Rotation pool updated: trade_date=%s pool_size=%d", pool.get("trade_date"), len(pool.get("pool", [])))
        if args.dry_run:
            print(markdown, end="")
        else:
            send_telegram_document(tg_bot_token, tg_chat_id, markdown_path, logger, caption=f"🌙 {market_date} 晚间解盘")

        logger.info("Evening review completed successfully for %s", market_date)
        return 0

    except Exception as exc:
        if defensive:
            logger.warning("RUN_QUALITY=%s eval_eligible=false position_pct=0", DEGRADED_DEFENSE)
        logger.exception("Critical failure: %s", exc)
        notify_failure(
            tg_bot_token,
            tg_chat_id,
            f"❌ evening_review failed on {market_date}: {exc.__class__.__name__}: {exc}",
            logger,
            args.dry_run,
        )
        return 1

    finally:
        logger.info("Evening review finished in %.2fs", time.monotonic() - started_at)


if __name__ == "__main__":
    raise SystemExit(main())
