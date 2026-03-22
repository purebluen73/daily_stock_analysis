#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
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
import httpx
import requests
from openai import OpenAI

from core.config_loader import load_runtime_config

BASE_DIR = Path("/opt/daily_stock_analysis")
DATA_DIR = BASE_DIR / "data"
LOG_FILE = BASE_DIR / "evening_review.log"
CACHE_FILE = DATA_DIR / "evening_review_cache.json"

MARKET_TZ = dt.timezone(dt.timedelta(hours=8))
TELEGRAM_CHAR_LIMIT = 3500
LLM_MAX_RETRIES = 3
TELEGRAM_MAX_RETRIES = 3
TELEGRAM_DOC_CAPTION_LIMIT = 1024
AK_MAX_RETRIES = 2
AK_RETRY_BASE_SECONDS = 1.2
MIN_SPOT_TOTAL = 1000
MIN_CONCEPT_COUNT = 10
MX_CONCEPT_URL = "https://ai-saas.eastmoney.com/proxy/b/mcp/tool/selectSecurity"
MX_CONCEPT_QUERY = "今日涨幅前30概念板块及其领涨股"
MX_CONCEPT_STOCK_TOP_N = 5
MX_CONCEPT_STOCK_TIMEOUT_SECONDS = 8.0
DEFAULT_EVENING_MAX_RUNTIME_SEC = 5400
MX_CONCEPT_STOCK_TOTAL_BUDGET_SECONDS = float(DEFAULT_EVENING_MAX_RUNTIME_SEC)

TARGET_INDICES = {
    "SH000001": {"name": "上证指数", "aliases": {"SH000001", "000001", "上证指数", "上证综指", "sh000001"}},
    "SZ399001": {"name": "深证成指", "aliases": {"SZ399001", "399001", "深证成指", "sz399001"}},
    "SZ399006": {"name": "创业板指", "aliases": {"SZ399006", "399006", "创业板指", "sz399006"}},
}

SYSTEM_PROMPT = (
    "你是一个A股晚间解盘分析师，风格参考向北（邢者团队晚间解盘）。\n\n"
    "你的分析框架：\n"
    "第一层：情绪定调\n- 用成交额、红盘家数、K线形态、涨跌停情况判断市场情绪\n- 情绪5级：亢奋/正常/分歧/低迷/极度恐慌\n- 不使用任何传统技术指标（MACD/KDJ/RSI等）\n\n"
    "第二层：题材轮动\n- 识别当日最强2-4个方向\n- 判断每个方向的生命周期：发酵爆发/强势抱团/高位分歧/退潮\n- 判断依据：龙头能否新高、有无补涨、跟风能否接力、板块容量\n\n"
    "第三层：个股分层\n- 每个方向内按角色分层：容量核心 > 趋势大票 > 弹性票 > 补涨 > 观察\n- 每方向3-8只个股\n\n"
    "策略输出：\n- 必须使用条件句（\"如果...则...\"、\"先看...再说\"）\n- 给出仓位建议（基于情绪级别：亢奋50%/正常80%/分歧60%/低迷20%/极度恐慌10%）\n- 给出明日关注点\n\n"
    "风格要求：\n- 口语化，短句为主\n- 用\"看\"\"先看\"\"看看反馈\"引出标的\n- 禁用技术指标术语\n- 好行情不夸大，差行情可直白\n\n"
    "输出格式要求：\n先输出JSON块（用```json包裹），然后输出正文。\n\n"
    "JSON结构：\n{\n  \"title\": \"2-6字情绪标题\",\n  \"emotion\": \"亢奋|正常|分歧|低迷|极度恐慌\",\n  \"emotion_phase\": \"走强|稳定|转暖|转弱|冰点\",\n  \"confidence\": \"高|中|低\",\n  \"position_pct\": 0-100,\n  \"bias\": \"做多|条件做多|观望|防御|空仓|持股等待\"\n}\n\n"
    "正文以\"嗨，大家好。\"开头。\n"
    "正文以\"声明：文章只是个人复盘手记，文内提到的票仅为逻辑分享和盘面结构梳理，不构成投资或投机建议，买卖自行决策，结果自己负责。\"结尾。"
)


def setup_logger() -> logging.Logger:
    BASE_DIR.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("evening_review")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.handlers.clear()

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


def to_float(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        v = float(value)
        if v != v:  # NaN
            return None
        return v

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

    unit_match = re.fullmatch(r"([-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)\s*(万亿|亿|万)?", text)
    if unit_match:
        base = float(unit_match.group(1))
        unit = unit_match.group(2)
        multiplier = 1.0
        if unit == "万":
            multiplier = 1e4
        elif unit == "亿":
            multiplier = 1e8
        elif unit == "万亿":
            multiplier = 1e12
        return base * multiplier

    try:
        return float(text)
    except ValueError:
        return None


def norm_code(value: Any) -> str:
    return re.sub(r"[^A-Za-z0-9]", "", str(value or "")).upper()


def format_amount(value: float | None) -> str:
    if value is None:
        return "N/A"
    return f"{value / 1e8:.2f}亿"


def format_float(value: Any, digits: int = 2) -> str:
    number = to_float(value)
    if number is None:
        return "N/A"
    return f"{number:.{digits}f}"


def format_int(value: Any) -> str:
    number = to_float(value)
    if number is None:
        return "N/A"
    return str(int(number))


def pick_column(df: Any, candidates: list[str] | tuple[str, ...]) -> str | None:
    if df is None or getattr(df, "empty", True):
        return None
    col_map = {str(col).strip().lower(): col for col in df.columns}
    for candidate in candidates:
        match = col_map.get(str(candidate).strip().lower())
        if match is not None:
            return match
    return None


def match_target_index(raw_code: str, raw_name: str) -> str | None:
    name_upper = str(raw_name or "").strip().upper()
    for code, meta in TARGET_INDICES.items():
        for alias in meta["aliases"]:
            alias_text = str(alias).strip()
            if raw_code and raw_code == norm_code(alias_text):
                return code
            if name_upper and name_upper == alias_text.upper():
                return code
    return None


def safe_collect(step: str, logger: logging.Logger, func: Callable[[], Any], fallback: Any) -> Any:
    try:
        logger.info("Collecting %s", step)
        return func()
    except Exception as exc:
        logger.exception("%s failed: %s", step, exc)
        return fallback() if callable(fallback) else fallback


def retry_fetch(
    step: str,
    source: str,
    logger: logging.Logger,
    fetcher: Callable[[], Any],
    retries: int = AK_MAX_RETRIES,
) -> Any:
    last_error: Exception | None = None

    for attempt in range(1, retries + 1):
        started_at = time.monotonic()
        try:
            result = fetcher()
            logger.info(
                "%s source=%s attempt=%s/%s success in %.2fs",
                step,
                source,
                attempt,
                retries,
                time.monotonic() - started_at,
            )
            return result
        except Exception as exc:
            last_error = exc
            logger.warning(
                "%s source=%s attempt=%s/%s failed in %.2fs: %s",
                step,
                source,
                attempt,
                retries,
                time.monotonic() - started_at,
                exc,
            )
            if attempt >= retries:
                break
            sleep_seconds = min((AK_RETRY_BASE_SECONDS * attempt) + random.uniform(0.2, 0.8), 8.0)
            time.sleep(sleep_seconds)

    raise RuntimeError(f"{step} source={source} failed after {retries} attempts: {last_error}") from last_error


def run_with_timeout(source: str, timeout_seconds: int, fetcher: Callable[[], Any]) -> Any:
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
    if not isinstance(markdown, str) or not markdown.strip():
        return []

    lines = [line.strip() for line in markdown.strip().splitlines() if line.strip()]
    if not lines:
        return []

    def _split_cells(line: str) -> list[str]:
        if "|" not in line:
            return []
        cells = [cell.strip() for cell in line.split("|")]
        if cells and cells[0] == "":
            cells = cells[1:]
        if cells and cells[-1] == "":
            cells = cells[:-1]
        return cells

    headers = _split_cells(lines[0])
    if not headers:
        return []

    start_idx = 1
    if start_idx < len(lines) and re.fullmatch(r"[\s\|\-:]+", lines[start_idx]):
        start_idx += 1

    rows: list[dict[str, str]] = []
    for line in lines[start_idx:]:
        cells = _split_cells(line)
        if not cells:
            continue
        if len(cells) < len(headers):
            cells.extend([""] * (len(headers) - len(cells)))
        elif len(cells) > len(headers):
            cells = cells[: len(headers)]
        rows.append(dict(zip(headers, cells)))
    return rows


def build_mx_column_map(columns: Any) -> dict[str, str]:
    if not isinstance(columns, list):
        return {}

    mapping: dict[str, str] = {}
    for column in columns:
        if not isinstance(column, dict):
            continue
        field = str(column.get("field") or column.get("name") or column.get("key") or "").strip()
        display = str(column.get("displayName") or column.get("title") or column.get("label") or field).strip()
        date_msg = str(column.get("dateMsg") or "").strip()
        if date_msg:
            display = f"{display} {date_msg}".strip()
        if field:
            mapping[field] = display
    return mapping


def map_mx_row_fields(row: Any, column_map: dict[str, str]) -> dict[str, Any]:
    if not isinstance(row, dict):
        return {}
    mapped: dict[str, Any] = {}
    for key, value in row.items():
        key_str = str(key).strip()
        mapped[column_map.get(key_str, key_str)] = value
    return mapped


def pick_row_value(row: dict[str, Any], candidates: tuple[str, ...]) -> Any:
    key_map = {str(key).strip().lower(): key for key in row.keys()}
    # Exact match first
    for candidate in candidates:
        key = key_map.get(str(candidate).strip().lower())
        if key is not None:
            return row.get(key)
    # Prefix match fallback (handles date-suffixed column names like "涨跌幅(%) 2026.03.20")
    for candidate in candidates:
        c_lower = str(candidate).strip().lower()
        for mapped_lower, original_key in key_map.items():
            if mapped_lower.startswith(c_lower) and mapped_lower != c_lower:
                return row.get(original_key)
    return None


def fetch_mx_concept_boards(logger: logging.Logger, api_key: str = "") -> list[dict[str, Any]]:
    if not api_key:
        api_key = str(os.getenv("EM_API_KEY", "")).strip()
    if not api_key:
        raise RuntimeError("EM_API_KEY is required for mx_concept_boards (set in config.toml or env)")

    payload = {
        "query": MX_CONCEPT_QUERY,
        "selectType": "板块",
        "toolContext": {
            "callId": str(uuid.uuid4()),
            "userInfo": {
                "userId": api_key,
            },
        },
    }
    headers = {
        "Content-Type": "application/json",
        "em_api_key": api_key,
    }

    with httpx.Client(timeout=60.0) as client:
        response = client.post(MX_CONCEPT_URL, headers=headers, json=payload)
        response.raise_for_status()
        body = response.json()

    data_node = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data_node, dict):
        raise RuntimeError("mx_concept_boards invalid response: missing data node")

    result_node = {}
    all_results = data_node.get("allResults")
    if isinstance(all_results, dict):
        result = all_results.get("result")
        if isinstance(result, dict):
            result_node = result

    data_list = result_node.get("dataList", []) if isinstance(result_node, dict) else []
    columns = result_node.get("columns", []) if isinstance(result_node, dict) else []

    rows: list[dict[str, Any]] = []
    parsed_source = "dataList"
    if isinstance(data_list, list) and data_list:
        column_map = build_mx_column_map(columns)
        rows = [map_mx_row_fields(row, column_map) for row in data_list if isinstance(row, dict)]

    if not rows:
        parsed_source = "partialResults"
        rows = parse_markdown_table_rows(str(data_node.get("partialResults") or ""))

    concepts: list[dict[str, Any]] = []
    for row in rows:
        name = str(
            pick_row_value(row, ("板块名称", "概念名称", "名称", "板块", "name")) or ""
        ).strip()
        if not name:
            continue
        change_pct = to_float(
            pick_row_value(
                row,
                ("涨跌幅", "涨跌幅%", "涨跌幅(%)", "最新涨跌幅", "日涨跌幅", "change_pct", "pctchange"),
            )
        )
        leader_name = str(
            pick_row_value(row, ("领涨股票", "领涨股", "龙头股", "领涨", "龙头")) or ""
        ).strip()
        leader_code = str(
            pick_row_value(row, ("领涨股代码", "领涨股票代码", "领涨代码", "龙头代码")) or ""
        ).strip()
        leader_pct = to_float(
            pick_row_value(
                row,
                ("领涨股-涨跌幅", "领涨股票-涨跌幅", "领涨涨跌幅", "领涨幅度", "龙头涨跌幅"),
            )
        )
        concepts.append(
            {
                "name": name,
                "change_pct": change_pct,
                "leader": {
                    "code": norm_code(leader_code) if leader_code else "",
                    "name": leader_name,
                    "change_pct": leader_pct,
                },
            }
        )

    concepts.sort(
        key=lambda item: item["change_pct"] if item.get("change_pct") is not None else -float("inf"),
        reverse=True,
    )
    concepts = concepts[:30]
    valid_change_count = sum(1 for item in concepts if item.get("change_pct") is not None)
    if valid_change_count < MIN_CONCEPT_COUNT:
        raise RuntimeError(f"mx_concept_boards quality too low: valid_change_count={valid_change_count}")

    logger.info("mx_concept_boards parsed source=%s count=%s", parsed_source, len(concepts))
    return concepts


def fetch_mx_concept_stocks(
    concept_name: str,
    logger: logging.Logger,
    api_key: str = "",
    top_n: int = MX_CONCEPT_STOCK_TOP_N,
    timeout_seconds: float = MX_CONCEPT_STOCK_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Fetch top N constituent stocks for a concept using MX API (selectType=个股)."""
    if not api_key:
        api_key = str(os.getenv("EM_API_KEY", "")).strip()
    if not api_key:
        return []
    timeout_seconds = max(1.0, float(timeout_seconds))

    payload = {
        "query": f"{concept_name}概念板块今日涨幅前{top_n}的个股",
        "selectType": "个股",
        "toolContext": {
            "callId": str(uuid.uuid4()),
            "userInfo": {"userId": api_key},
        },
    }
    headers = {
        "Content-Type": "application/json",
        "em_api_key": api_key,
    }

    try:
        with httpx.Client(timeout=timeout_seconds) as client:
            response = client.post(MX_CONCEPT_URL, headers=headers, json=payload)
            response.raise_for_status()
            body = response.json()
    except Exception as exc:
        logger.warning("fetch_mx_concept_stocks failed for %s: %s", concept_name, exc)
        return []

    data_node = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data_node, dict):
        return []

    result_node = {}
    all_results = data_node.get("allResults")
    if isinstance(all_results, dict):
        result = all_results.get("result")
        if isinstance(result, dict):
            result_node = result

    data_list = result_node.get("dataList", []) if isinstance(result_node, dict) else []
    columns = result_node.get("columns", []) if isinstance(result_node, dict) else []

    stocks: list[dict[str, Any]] = []

    if isinstance(data_list, list) and data_list:
        column_map = build_mx_column_map(columns)
        for row_raw in data_list[:top_n]:
            if not isinstance(row_raw, dict):
                continue
            row = map_mx_row_fields(row_raw, column_map)
            code = str(
                pick_row_value(row, ("代码", "SECURITY_CODE", "证券代码", "code")) or ""
            ).strip()
            name = str(
                pick_row_value(row, ("名称", "SECURITY_SHORT_NAME", "证券简称", "name")) or ""
            ).strip()
            change_pct = to_float(
                pick_row_value(row, ("涨跌幅", "涨跌幅%", "涨跌幅(%)", "CHG", "change_pct"))
            )
            if not code or not name:
                continue
            stocks.append({
                "code": norm_code(code),
                "name": name,
                "change_pct": change_pct,
            })

    if not stocks:
        # Fallback: parse partialResults markdown table
        pr = str(data_node.get("partialResults") or "")
        pr_rows = parse_markdown_table_rows(pr)
        for pr_row in pr_rows[:top_n]:
            code = str(
                pick_row_value(pr_row, ("代码", "SECURITY_CODE", "证券代码", "code")) or ""
            ).strip()
            name = str(
                pick_row_value(pr_row, ("名称", "SECURITY_SHORT_NAME", "证券简称", "name")) or ""
            ).strip()
            change_pct = to_float(
                pick_row_value(pr_row, ("涨跌幅", "涨跌幅%", "涨跌幅(%)", "CHG", "change_pct"))
            )
            if not code or not name:
                continue
            stocks.append({
                "code": norm_code(code),
                "name": name,
                "change_pct": change_pct,
            })

    logger.info("fetch_mx_concept_stocks concept=%s count=%s", concept_name, len(stocks))
    return stocks


def normalize_cached_spot_data(raw: dict[str, Any] | None) -> dict[str, Any]:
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
    merged = {**base, **raw}
    if not isinstance(merged.get("spot_lookup"), dict):
        merged["spot_lookup"] = {}
    return merged


def load_market_cache(logger: logging.Logger) -> dict[str, Any]:
    if not CACHE_FILE.exists():
        return {}

    try:
        raw = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
    except Exception as exc:
        logger.warning("Failed to load market cache %s: %s", CACHE_FILE, exc)
        return {}

    return raw if isinstance(raw, dict) else {}


def save_market_cache(cache_payload: dict[str, Any], logger: logging.Logger) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    temp_path = CACHE_FILE.with_name(f"{CACHE_FILE.name}.tmp")
    temp_path.write_text(json.dumps(cache_payload, ensure_ascii=False, indent=2), encoding="utf-8")
    temp_path.replace(CACHE_FILE)
    logger.info("Market cache updated: %s", CACHE_FILE)


def collect_index_data(logger: logging.Logger, cached: dict[str, Any] | None = None) -> dict[str, Any]:
    def _fallback() -> dict[str, Any]:
        if isinstance(cached, dict) and cached.get("indices"):
            logger.warning("Using cached index_data fallback")
            return cached
        return {"indices": {}, "turnover_total": None}

    def _run() -> dict[str, Any]:
        df = retry_fetch("index_data", "index_sina", logger, ak.stock_zh_index_spot_sina)
        if df is None or df.empty:
            raise RuntimeError("index_sina returned empty dataframe")

        code_col = pick_column(df, ["代码", "symbol", "指数代码"])
        name_col = pick_column(df, ["名称", "name", "指数名称"])
        price_col = pick_column(df, ["最新价", "最新", "最新点位", "最新价格"])
        change_pct_col = pick_column(df, ["涨跌幅", "涨跌幅%"])
        change_col = pick_column(df, ["涨跌额", "涨跌"])
        amount_col = pick_column(df, ["成交额", "成交金额", "amount"])

        indices: dict[str, dict[str, Any]] = {}

        for row in df.to_dict("records"):
            raw_code = norm_code(row.get(code_col)) if code_col else ""
            raw_name = str(row.get(name_col) or "").strip() if name_col else ""

            matched = match_target_index(raw_code, raw_name)
            if not matched:
                continue

            item = {
                "name": TARGET_INDICES[matched]["name"],
                "price": to_float(row.get(price_col)) if price_col else None,
                "change_pct": to_float(row.get(change_pct_col)) if change_pct_col else None,
                "change": to_float(row.get(change_col)) if change_col else None,
                "amount": to_float(row.get(amount_col)) if amount_col else None,
            }

            if matched not in indices:
                indices[matched] = item
            else:
                merged = indices[matched]
                for key, value in item.items():
                    if merged.get(key) is None and value is not None:
                        merged[key] = value

        cached_indices = (cached or {}).get("indices", {}) if isinstance(cached, dict) else {}
        if isinstance(cached_indices, dict):
            for code in TARGET_INDICES:
                cached_item = cached_indices.get(code)
                if not isinstance(cached_item, dict):
                    continue
                if code not in indices:
                    indices[code] = cached_item
                    continue
                merged = indices[code]
                for key, value in cached_item.items():
                    if merged.get(key) is None and value is not None:
                        merged[key] = value

        priced_count = sum(
            1
            for code in TARGET_INDICES
            if isinstance(indices.get(code, {}).get("price"), (int, float))
        )
        if priced_count < 2:
            raise RuntimeError(f"index_data quality too low: priced_count={priced_count}")

        turnover_values = [
            indices.get("SH000001", {}).get("amount"),
            indices.get("SZ399001", {}).get("amount"),
        ]
        valid_turnover = [v for v in turnover_values if isinstance(v, (int, float))]
        turnover_total = sum(valid_turnover) if valid_turnover else None
        if turnover_total is None and isinstance(cached, dict):
            turnover_total = to_float(cached.get("turnover_total"))

        return {"indices": indices, "turnover_total": turnover_total, "source": "index_sina"}

    return safe_collect("index_data", logger, _run, _fallback)


def parse_spot_dataframe(df: Any, source: str) -> dict[str, Any]:
    if df is None or df.empty:
        raise RuntimeError(f"{source} returned empty dataframe")

    code_col = pick_column(df, ["代码", "symbol", "证券代码"])
    name_col = pick_column(df, ["名称", "name", "证券简称"])
    change_pct_col = pick_column(df, ["涨跌幅", "涨跌幅%", "涨跌幅(%)"])

    if not code_col or not change_pct_col:
        raise KeyError(f"{source} missing required columns: {list(df.columns)}")

    advancers = 0
    decliners = 0
    flat = 0
    limit_up = 0
    limit_down = 0
    spot_lookup: dict[str, dict[str, Any]] = {}

    records = df.to_dict("records")
    for row in records:
        code = norm_code(row.get(code_col))
        if not code:
            continue

        name = str(row.get(name_col) or "").strip() if name_col else ""
        change_pct = to_float(row.get(change_pct_col))

        if change_pct is None:
            pass
        elif change_pct == 0:
            flat += 1
        elif change_pct > 0:
            advancers += 1
        else:
            decliners += 1

        if change_pct is not None:
            if change_pct >= 9.8:
                limit_up += 1
            if change_pct <= -9.8:
                limit_down += 1

        spot_lookup[code] = {"code": code, "name": name or None, "change_pct": change_pct}

    total = len(records)
    if total < MIN_SPOT_TOTAL:
        raise RuntimeError(f"{source} quality too low: total={total}")

    return {
        "total": total,
        "advancers": advancers,
        "decliners": decliners,
        "flat": flat,
        "limit_up": limit_up,
        "limit_down": limit_down,
        "spot_lookup": spot_lookup,
        "source": source,
    }


def collect_spot_data(logger: logging.Logger, cached: dict[str, Any] | None = None) -> dict[str, Any]:
    cached_spot = normalize_cached_spot_data(cached)

    def _fallback() -> dict[str, Any]:
        if cached_spot.get("total"):
            logger.warning("Using cached spot_data fallback")
            return cached_spot
        return cached_spot

    def _run() -> dict[str, Any]:
        sources: list[tuple[str, Callable[[], Any]]] = [
            ("spot_em", ak.stock_zh_a_spot_em),
            ("spot_legacy", ak.stock_zh_a_spot),
        ]

        errors: list[str] = []
        for source, fetcher in sources:
            try:
                df = retry_fetch("spot_data", source, logger, fetcher)
                parsed = parse_spot_dataframe(df, source)
                logger.info(
                    "spot_data selected source=%s total=%s advancers=%s decliners=%s",
                    source,
                    parsed.get("total"),
                    parsed.get("advancers"),
                    parsed.get("decliners"),
                )
                return parsed
            except Exception as exc:
                errors.append(f"{source}: {exc}")
                logger.warning("spot_data source %s failed: %s", source, exc)

        if cached_spot.get("total"):
            logger.warning("All live spot sources failed; fallback to cache")
            return cached_spot
        raise RuntimeError(f"spot_data all sources failed: {' | '.join(errors)}")

    return safe_collect("spot_data", logger, _run, _fallback)


def collect_concept_constituents(
    concept_name: str, spot_lookup: dict[str, Any], logger: logging.Logger
) -> list[dict[str, Any]]:
    try:
        cons_df = retry_fetch(
            "concept_constituents",
            f"concept_cons_em:{concept_name}",
            logger,
            lambda: ak.stock_board_concept_cons_em(symbol=concept_name),
            retries=1,
        )
    except Exception as exc:
        logger.warning("Concept constituents failed for %s: %s", concept_name, exc)
        return []

    if cons_df is None or cons_df.empty:
        return []

    code_col = pick_column(cons_df, ["代码", "股票代码", "symbol"])
    name_col = pick_column(cons_df, ["名称", "股票名称", "name"])
    change_pct_col = pick_column(cons_df, ["涨跌幅", "涨跌幅%", "涨跌幅(%)"])

    if not code_col:
        return []

    ranked: list[dict[str, Any]] = []
    for row in cons_df.to_dict("records"):
        code = norm_code(row.get(code_col))
        if not code:
            continue

        spot_item = spot_lookup.get(code, {})
        name = (
            spot_item.get("name")
            or (str(row.get(name_col) or "").strip() if name_col else "")
            or code
        )
        change_pct = spot_item.get("change_pct")
        if change_pct is None and change_pct_col:
            change_pct = to_float(row.get(change_pct_col))
        if change_pct is None:
            continue

        ranked.append({"code": code, "name": name, "change_pct": float(change_pct)})

    ranked.sort(key=lambda item: item["change_pct"], reverse=True)
    return ranked[:5]


def parse_concepts_from_em(df: Any, spot_lookup: dict[str, Any], logger: logging.Logger) -> list[dict[str, Any]]:
    if df is None or df.empty:
        raise RuntimeError("concept_em returned empty dataframe")

    name_col = pick_column(df, ["板块名称", "名称", "name"])
    change_pct_col = pick_column(df, ["涨跌幅", "涨跌幅%", "涨跌幅(%)"])
    leader_name_col = pick_column(df, ["领涨股票", "领涨股", "龙头股"])
    leader_pct_col = pick_column(df, ["领涨股-涨跌幅", "领涨股票-涨跌幅", "领涨涨跌幅"])

    if not name_col:
        raise KeyError(f"concept_em missing name column: {list(df.columns)}")

    concepts_raw: list[dict[str, Any]] = []
    for row in df.to_dict("records"):
        name = str(row.get(name_col) or "").strip()
        if not name:
            continue
        concepts_raw.append(
            {
                "name": name,
                "change_pct": to_float(row.get(change_pct_col)) if change_pct_col else None,
                "leader_name": str(row.get(leader_name_col) or "").strip() if leader_name_col else "",
                "leader_pct": to_float(row.get(leader_pct_col)) if leader_pct_col else None,
            }
        )

    concepts_raw.sort(
        key=lambda item: item["change_pct"] if item["change_pct"] is not None else -float("inf"),
        reverse=True,
    )

    concepts: list[dict[str, Any]] = []
    for concept in concepts_raw[:15]:
        top_gainers = collect_concept_constituents(concept["name"], spot_lookup, logger)
        if not top_gainers and concept.get("leader_name"):
            top_gainers = [
                {
                    "code": norm_code(concept["leader_name"]) or concept["leader_name"],
                    "name": concept["leader_name"],
                    "change_pct": concept.get("leader_pct"),
                }
            ]
        if not top_gainers:
            top_gainers = [
                {
                    "code": norm_code(concept["name"]) or concept["name"],
                    "name": concept["name"],
                    "change_pct": concept.get("change_pct"),
                }
            ]

        concepts.append(
            {
                "name": concept["name"],
                "change_pct": concept["change_pct"],
                "top_gainers": top_gainers,
                "source": "concept_em",
            }
        )

    valid_change_count = sum(1 for item in concepts if item.get("change_pct") is not None)
    if valid_change_count < MIN_CONCEPT_COUNT:
        raise RuntimeError(f"concept_em quality too low: valid_change_count={valid_change_count}")
    return concepts


def parse_concepts_from_mx(
    rows: Any,
    spot_lookup: dict[str, Any] | None = None,
    logger: logging.Logger | None = None,
    em_api_key: str = "",
    mx_concept_stock_total_budget_seconds: float = MX_CONCEPT_STOCK_TOTAL_BUDGET_SECONDS,
) -> list[dict[str, Any]]:
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("mx_concept_boards returned empty payload")

    concepts: list[dict[str, Any]] = []
    mx_fetch_started = time.monotonic()
    for row in rows[:15]:
        if not isinstance(row, dict):
            continue
        name = str(row.get("name") or "").strip()
        if not name:
            continue
        change_pct = to_float(row.get("change_pct"))
        leader = row.get("leader") if isinstance(row.get("leader"), dict) else {}
        leader_name = str(leader.get("name") or "").strip()
        leader_code = norm_code(leader.get("code"))
        leader_pct = to_float(leader.get("change_pct"))

        # Fetch top concept stocks via MX API (avoids blocked concept_cons_em on VPS)
        top_gainers: list[dict[str, Any]] = []
        if logger is not None:
            elapsed = time.monotonic() - mx_fetch_started
            remain = mx_concept_stock_total_budget_seconds - elapsed
            if remain <= 0:
                logger.warning(
                    "mx_concept_stocks budget exhausted: concept=%s budget=%.1fs elapsed=%.1fs",
                    name,
                    mx_concept_stock_total_budget_seconds,
                    elapsed,
                )
            else:
                top_gainers = fetch_mx_concept_stocks(
                    name,
                    logger,
                    api_key=em_api_key,
                    top_n=MX_CONCEPT_STOCK_TOP_N,
                    timeout_seconds=min(MX_CONCEPT_STOCK_TIMEOUT_SECONDS, remain),
                )

        # Fallback: use leader stock from MX API if constituents unavailable
        if not top_gainers and leader_name:
            top_gainers.append(
                {
                    "code": leader_code or "--",
                    "name": leader_name,
                    "change_pct": leader_pct,
                }
            )
        if not top_gainers:
            top_gainers.append(
                {
                    "code": "--",
                    "name": name,
                    "change_pct": change_pct,
                }
            )

        concepts.append(
            {
                "name": name,
                "change_pct": change_pct,
                "top_gainers": top_gainers,
                "source": "mx_concept_boards",
            }
        )

    if logger is not None and concepts:
        counts = [len(item.get("top_gainers", []) or []) for item in concepts]
        avg_count = (sum(counts) / len(counts)) if counts else 0.0
        thin_count = sum(1 for count in counts if count < 3)
        logger.info(
            "mx_concept_stocks coverage: concepts=%d avg_top_gainers=%.2f thin_concepts(<3)=%d",
            len(concepts),
            avg_count,
            thin_count,
        )
        if thin_count > 0:
            logger.warning(
                "mx_concept_stocks sparse coverage detected: thin_concepts(<3)=%d/%d",
                thin_count,
                len(concepts),
            )

    valid_change_count = sum(1 for item in concepts if item.get("change_pct") is not None)
    if valid_change_count < MIN_CONCEPT_COUNT:
        raise RuntimeError(f"mx_concept_boards quality too low: valid_change_count={valid_change_count}")
    return concepts


def parse_concepts_from_ths(df: Any) -> list[dict[str, Any]]:
    if df is None or df.empty:
        raise RuntimeError("stock_board_concept_name_ths returned empty dataframe")

    name_col = pick_column(df, ["概念名称", "板块名称", "板块", "名称"])
    change_pct_col = pick_column(df, ["涨跌幅", "涨跌幅%", "涨跌幅(%)"])
    leader_name_col = pick_column(df, ["领涨股票", "领涨股", "龙头股"])
    leader_pct_col = pick_column(df, ["领涨股-涨跌幅", "领涨股票-涨跌幅", "领涨涨跌幅"])

    if not name_col:
        raise KeyError(f"stock_board_concept_name_ths missing name column: {list(df.columns)}")

    concepts_raw: list[dict[str, Any]] = []
    for row in df.to_dict("records"):
        name = str(row.get(name_col) or "").strip()
        if not name:
            continue
        leader_name = str(row.get(leader_name_col) or "").strip() if leader_name_col else ""
        leader_pct = to_float(row.get(leader_pct_col)) if leader_pct_col else None
        top_gainers: list[dict[str, Any]] = []
        if leader_name:
            top_gainers.append(
                {
                    "code": norm_code(leader_name) or leader_name,
                    "name": leader_name,
                    "change_pct": leader_pct,
                }
            )
        if not top_gainers:
            top_gainers.append(
                {
                    "code": norm_code(name) or name,
                    "name": name,
                    "change_pct": to_float(row.get(change_pct_col)) if change_pct_col else None,
                }
            )
        concepts_raw.append(
            {
                "name": name,
                "change_pct": to_float(row.get(change_pct_col)) if change_pct_col else None,
                "top_gainers": top_gainers,
            }
        )

    concepts_raw.sort(
        key=lambda item: item["change_pct"] if item["change_pct"] is not None else -float("inf"),
        reverse=True,
    )
    concepts = [{**item, "source": "stock_board_concept_name_ths"} for item in concepts_raw[:15]]

    valid_change_count = sum(1 for item in concepts if item.get("change_pct") is not None)
    if valid_change_count < MIN_CONCEPT_COUNT:
        raise RuntimeError(f"stock_board_concept_name_ths quality too low: valid_change_count={valid_change_count}")
    return concepts


def parse_concepts_from_industry_summary(df: Any) -> list[dict[str, Any]]:
    if df is None or df.empty:
        raise RuntimeError("industry_summary_ths returned empty dataframe")

    name_col = pick_column(df, ["板块", "板块名称", "名称"])
    change_pct_col = pick_column(df, ["涨跌幅", "涨跌幅%", "涨跌幅(%)"])
    leader_name_col = pick_column(df, ["领涨股", "领涨股票"])
    leader_pct_col = pick_column(df, ["领涨股-涨跌幅", "领涨股票-涨跌幅"])

    if not name_col:
        raise KeyError(f"industry_summary_ths missing name column: {list(df.columns)}")

    concepts_raw: list[dict[str, Any]] = []
    for row in df.to_dict("records"):
        name = str(row.get(name_col) or "").strip()
        if not name:
            continue
        leader_name = str(row.get(leader_name_col) or "").strip() if leader_name_col else ""
        leader_pct = to_float(row.get(leader_pct_col)) if leader_pct_col else None
        top_gainers: list[dict[str, Any]] = []
        if leader_name:
            top_gainers.append(
                {
                    "code": norm_code(leader_name) or leader_name,
                    "name": leader_name,
                    "change_pct": leader_pct,
                }
            )
        if not top_gainers:
            top_gainers.append(
                {
                    "code": norm_code(name) or name,
                    "name": name,
                    "change_pct": to_float(row.get(change_pct_col)) if change_pct_col else None,
                }
            )
        concepts_raw.append(
            {
                "name": name,
                "change_pct": to_float(row.get(change_pct_col)) if change_pct_col else None,
                "top_gainers": top_gainers,
            }
        )

    concepts_raw.sort(
        key=lambda item: item["change_pct"] if item["change_pct"] is not None else -float("inf"),
        reverse=True,
    )
    concepts = [{**item, "source": "industry_summary_ths"} for item in concepts_raw[:15]]

    valid_change_count = sum(1 for item in concepts if item.get("change_pct") is not None)
    if valid_change_count < MIN_CONCEPT_COUNT:
        raise RuntimeError(f"industry_summary_ths quality too low: valid_change_count={valid_change_count}")
    return concepts


def collect_concepts(
    spot_lookup: dict[str, Any],
    logger: logging.Logger,
    cached: list[dict[str, Any]] | None = None,
    em_api_key: str = "",
    mx_concept_stock_total_budget_seconds: float = MX_CONCEPT_STOCK_TOTAL_BUDGET_SECONDS,
    ths_source_timeout_seconds: int = DEFAULT_EVENING_MAX_RUNTIME_SEC,
) -> list[dict[str, Any]]:
    cached_concepts = cached if isinstance(cached, list) else []

    def _fallback() -> list[dict[str, Any]]:
        if cached_concepts:
            logger.warning("Using cached concept_data fallback")
            return cached_concepts
        return []

    def _run() -> list[dict[str, Any]]:
        sources: list[tuple[str, Callable[[], Any], Callable[[Any], list[dict[str, Any]]]]] = [
            (
                "mx_concept_boards",
                lambda: retry_fetch(
                    "concept_data",
                    "mx_concept_boards",
                    logger,
                    lambda: fetch_mx_concept_boards(logger, api_key=em_api_key),
                    retries=1,
                ),
                lambda rows: parse_concepts_from_mx(
                    rows,
                    spot_lookup=spot_lookup,
                    logger=logger,
                    em_api_key=em_api_key,
                    mx_concept_stock_total_budget_seconds=mx_concept_stock_total_budget_seconds,
                ),
            ),
            (
                "concept_em",
                lambda: retry_fetch("concept_data", "concept_em", logger, ak.stock_board_concept_name_em),
                lambda df: parse_concepts_from_em(df, spot_lookup, logger),
            ),
            (
                "stock_board_concept_name_ths",
                lambda: retry_fetch(
                    "concept_data",
                    "stock_board_concept_name_ths",
                    logger,
                    lambda: run_with_timeout(
                        "stock_board_concept_name_ths",
                        ths_source_timeout_seconds,
                        ak.stock_board_concept_name_ths,
                    ),
                    retries=1,
                ),
                parse_concepts_from_ths,
            ),
            (
                "industry_summary_ths",
                lambda: retry_fetch(
                    "concept_data",
                    "industry_summary_ths",
                    logger,
                    ak.stock_board_industry_summary_ths,
                ),
                parse_concepts_from_industry_summary,
            ),
        ]

        errors: list[str] = []
        for source, fetcher, parser in sources:
            try:
                df = fetcher()
                concepts = parser(df)
                logger.info("concept_data selected source=%s count=%s", source, len(concepts))
                return concepts
            except Exception as exc:
                errors.append(f"{source}: {exc}")
                logger.warning("concept_data source %s failed: %s", source, exc)

        if cached_concepts:
            logger.warning("All live concept sources failed; fallback to cache")
            return cached_concepts
        raise RuntimeError(f"concept_data all sources failed: {' | '.join(errors)}")

    return safe_collect("concept_data", logger, _run, _fallback)


def validate_market_data_quality(market_data: dict[str, Any]) -> None:
    issues: list[str] = []

    index_data = market_data.get("index_data", {})
    indices = index_data.get("indices", {}) if isinstance(index_data, dict) else {}
    priced_count = sum(
        1
        for code in TARGET_INDICES
        if isinstance((indices.get(code) or {}).get("price"), (int, float))
    )
    if priced_count < 2:
        issues.append(f"index priced_count={priced_count} (<2)")

    spot = market_data.get("spot_data", {})
    total = to_float((spot or {}).get("total"))
    advancers = to_float((spot or {}).get("advancers"))
    decliners = to_float((spot or {}).get("decliners"))
    if total is None or total < MIN_SPOT_TOTAL:
        issues.append(f"spot total={total} (<{MIN_SPOT_TOTAL})")
    if advancers is None or decliners is None:
        issues.append("spot breadth missing")

    concepts = market_data.get("concepts", [])
    valid_concepts = sum(1 for item in concepts if to_float(item.get("change_pct")) is not None)
    if len(concepts) < MIN_CONCEPT_COUNT:
        issues.append(f"concept count={len(concepts)} (<{MIN_CONCEPT_COUNT})")
    if valid_concepts < MIN_CONCEPT_COUNT:
        issues.append(f"concept valid_change_count={valid_concepts} (<{MIN_CONCEPT_COUNT})")

    if issues:
        raise RuntimeError(f"market data quality gate failed: {'; '.join(issues)}")


def validate_prompt_quality(user_prompt: str) -> None:
    blocked_tokens = ("N/A", "暂无有效样本", "暂无有效板块样本")
    hits = [token for token in blocked_tokens if token in user_prompt]
    if hits:
        raise RuntimeError(f"prompt quality gate failed: placeholder tokens found {hits}")


def build_user_prompt(market_data: dict[str, Any]) -> str:
    lines = [f"日期：{market_data['date']}", "", "【指数表现】"]
    index_data = market_data.get("index_data", {}).get("indices", {})

    for code in ("SH000001", "SZ399001", "SZ399006"):
        item = index_data.get(code, {})
        lines.append(
            f"- {TARGET_INDICES[code]['name']} ({code})："
            f"最新价={format_float(item.get('price'))}，"
            f"涨跌幅={format_float(item.get('change_pct'))}%，"
            f"涨跌额={format_float(item.get('change'))}，"
            f"成交额={format_amount(item.get('amount'))}"
        )

    spot = market_data.get("spot_data", {})
    lines.extend(
        [
            f"- 两市总成交额（上证+深证）：{format_amount(market_data.get('index_data', {}).get('turnover_total'))}",
            "",
            "【市场宽度】",
            f"- 全市场样本数：{format_int(spot.get('total'))}",
            f"- 红盘家数：{format_int(spot.get('advancers'))}",
            f"- 绿盘家数：{format_int(spot.get('decliners'))}",
            f"- 平盘家数：{format_int(spot.get('flat'))}",
            f"- 近似涨停数（涨跌幅>=9.8%）：{format_int(spot.get('limit_up'))}",
            f"- 近似跌停数（涨跌幅<=-9.8%）：{format_int(spot.get('limit_down'))}",
            "",
            "【概念板块Top15】",
        ]
    )

    concepts = market_data.get("concepts", [])
    if not concepts:
        lines.append("- 板块数据暂不可用")
    else:
        for idx, concept in enumerate(concepts, start=1):
            concept_pct = format_float(concept.get("change_pct"))
            top_gainers = concept.get("top_gainers", []) or []
            stock_parts: list[str] = []
            for item in top_gainers:
                stock_name = str(item.get("name") or "未知").strip()
                stock_code = str(item.get("code") or "--").strip()
                stock_pct = to_float(item.get("change_pct"))
                pct_text = f"{stock_pct:.2f}%" if stock_pct is not None else "--"
                stock_parts.append(f"{stock_name}({stock_code}, {pct_text})")
            stocks = "；".join(stock_parts)
            lines.append(
                f"{idx}. {concept.get('name', '未知板块')}："
                f"板块涨跌幅={concept_pct}%，"
                f"板块内强势股={stocks or '数据源未提供'}"
            )

    lines.extend(["", "请基于以上数据完成晚间复盘。", "要求严格按照系统提示输出：先给JSON块，再给正文。"])
    return "\n".join(lines)


def try_parse_json_object(text: str) -> dict[str, Any] | None:
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def find_balanced_json_block(text: str) -> tuple[dict[str, Any], tuple[int, int]] | None:
    for start_match in re.finditer(r"\{", text):
        start = start_match.start()
        depth = 0
        in_string = False
        escaped = False

        for idx in range(start, len(text)):
            ch = text[idx]

            if in_string:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == '"':
                    in_string = False
                continue

            if ch == '"':
                in_string = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    candidate = text[start : idx + 1].strip()
                    parsed = try_parse_json_object(candidate)
                    if parsed is not None:
                        return parsed, (start, idx + 1)
                    break

    return None


def extract_response_parts(raw_text: str) -> tuple[dict[str, Any], str]:
    text = (raw_text or "").strip()
    if not text:
        return {}, ""

    for match in re.finditer(r"```(?:json|JSON)?\s*([\s\S]*?)```", text):
        candidate = match.group(1).strip()
        parsed = try_parse_json_object(candidate)
        if parsed is not None:
            article = (text[: match.start()] + text[match.end() :]).strip()
            return parsed, article

    balanced = find_balanced_json_block(text)
    if balanced:
        parsed, span = balanced
        article = (text[: span[0]] + text[span[1] :]).strip()
        return parsed, article

    return {}, text


def split_text(text: str, limit: int = TELEGRAM_CHAR_LIMIT) -> list[str]:
    clean = (text or "").strip()
    if not clean:
        return []

    if len(clean) <= limit:
        return [clean]

    chunks: list[str] = []
    remaining = clean
    separators = ("\n\n", "\n", "。", "！", "？", "；", ";", "，", ",", " ")

    while remaining:
        if len(remaining) <= limit:
            chunks.append(remaining)
            break

        window = remaining[:limit]
        split_at = -1

        for sep in separators:
            idx = window.rfind(sep)
            if idx >= int(limit * 0.6):
                split_at = idx + len(sep)
                break

        if split_at <= 0:
            split_at = limit

        chunk = remaining[:split_at].rstrip()
        if not chunk:
            chunk = remaining[:limit]
            split_at = limit

        chunks.append(chunk)
        remaining = remaining[split_at:].lstrip()

    return chunks


def send_telegram_text(bot_token: str, chat_id: str, text: str, logger: logging.Logger) -> None:
    if not text.strip():
        return

    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = {"chat_id": chat_id, "text": text}
    last_error: Exception | None = None

    for attempt in range(1, TELEGRAM_MAX_RETRIES + 1):
        try:
            response = requests.post(url, json=payload, timeout=(10, 30))
            try:
                data = response.json()
            except ValueError:
                data = {}

            if response.status_code == 429:
                retry_after = int(((data.get("parameters") or {}).get("retry_after")) or 3)
                logger.warning("Telegram rate limited, sleeping %ds", retry_after)
                time.sleep(retry_after)
                raise RuntimeError(f"Telegram rate limited (retry_after={retry_after}s)")

            if response.status_code >= 400:
                description = data.get("description") if isinstance(data, dict) else response.text[:200]
                raise RuntimeError(f"Telegram HTTP {response.status_code}: {description}")

            if not isinstance(data, dict) or not data.get("ok"):
                raise RuntimeError(f"Telegram API error: {data}")

            logger.info("Telegram message sent (%s chars)", len(text))
            return

        except Exception as exc:
            last_error = exc
            if attempt >= TELEGRAM_MAX_RETRIES:
                break
            sleep_seconds = min((2 ** attempt) + random.uniform(0.3, 1.2), 15.0)
            logger.warning(
                "Telegram send failed (attempt %s/%s): %s; retrying in %.1fs",
                attempt,
                TELEGRAM_MAX_RETRIES,
                exc,
                sleep_seconds,
            )
            time.sleep(sleep_seconds)

    raise RuntimeError(f"Telegram send failed after {TELEGRAM_MAX_RETRIES} attempts: {last_error}") from last_error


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

    last_error: Exception | None = None

    for attempt in range(1, TELEGRAM_MAX_RETRIES + 1):
        try:
            payload = {"chat_id": chat_id}
            if safe_caption:
                payload["caption"] = safe_caption

            with file_path.open("rb") as handle:
                files = {"document": (file_path.name, handle, "text/markdown")}
                response = requests.post(url, data=payload, files=files, timeout=(10, 120))

            try:
                data = response.json()
            except ValueError:
                data = {}

            if response.status_code == 429:
                retry_after = int(((data.get("parameters") or {}).get("retry_after")) or 3)
                logger.warning("Telegram rate limited (document), sleeping %ds", retry_after)
                time.sleep(retry_after)
                raise RuntimeError(f"Telegram rate limited (retry_after={retry_after}s)")

            if response.status_code >= 400:
                description = data.get("description") if isinstance(data, dict) else response.text[:200]
                raise RuntimeError(f"Telegram HTTP {response.status_code}: {description}")

            if not isinstance(data, dict) or not data.get("ok"):
                raise RuntimeError(f"Telegram API error: {data}")

            logger.info("Telegram document sent: %s", file_path.name)
            return

        except Exception as exc:
            last_error = exc
            if attempt >= TELEGRAM_MAX_RETRIES:
                break
            sleep_seconds = min((2 ** attempt) + random.uniform(0.3, 1.2), 15.0)
            logger.warning(
                "Telegram document send failed (attempt %s/%s): %s; retrying in %.1fs",
                attempt,
                TELEGRAM_MAX_RETRIES,
                exc,
                sleep_seconds,
            )
            time.sleep(sleep_seconds)

    raise RuntimeError(f"Telegram document send failed after {TELEGRAM_MAX_RETRIES} attempts: {last_error}") from last_error


def call_llm(client: OpenAI, model: str, user_prompt: str, logger: logging.Logger) -> str:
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
                max_tokens=4000,
            )

            choices = getattr(resp, "choices", None) or []
            if not choices:
                raise RuntimeError("LLM response has no choices")

            message = getattr(choices[0], "message", None)
            content = getattr(message, "content", None)

            if isinstance(content, list):
                parts: list[str] = []
                for part in content:
                    if isinstance(part, dict):
                        parts.append(str(part.get("text") or ""))
                    else:
                        parts.append(str(getattr(part, "text", "") or ""))
                content = "".join(parts)

            content_text = (content or "").strip()
            if not content_text:
                raise RuntimeError("Empty LLM response")

            return content_text

        except Exception as exc:
            last_error = exc
            logger.exception("LLM call failed on attempt %s/%s: %s", attempt, LLM_MAX_RETRIES, exc)
            if attempt >= LLM_MAX_RETRIES:
                break
            sleep_seconds = min((8 * attempt) + random.uniform(0.5, 2.0), 30.0)
            time.sleep(sleep_seconds)

    raise RuntimeError(f"LLM call failed after {LLM_MAX_RETRIES} attempts: {last_error}") from last_error


def save_output(
    market_data: dict[str, Any],
    meta: dict[str, Any],
    article: str,
    raw_response: str,
    logger: logging.Logger,
) -> Path:
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    output_path = DATA_DIR / f"evening_review_{market_data['date']}.json"
    temp_path = output_path.with_name(f"{output_path.name}.tmp")

    payload = {
        "date": market_data["date"],
        "generated_at": dt.datetime.now(MARKET_TZ).isoformat(),
        "meta": meta,
        "article": article,
        "raw_response": raw_response,
        "market_data": market_data,
    }

    temp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    temp_path.replace(output_path)

    logger.info("Saved output to %s", output_path)
    return output_path


def build_markdown_report(market_date: str, meta: dict[str, Any], article: str) -> str:
    title = str(meta.get("title") or "晚间解盘").strip() or "晚间解盘"
    emotion = str(meta.get("emotion") or "N/A").strip()
    emotion_phase = str(meta.get("emotion_phase") or "N/A").strip()
    confidence = str(meta.get("confidence") or "N/A").strip()
    bias = str(meta.get("bias") or "N/A").strip()
    position_pct = meta.get("position_pct")

    position_text = "N/A"
    if isinstance(position_pct, (int, float)):
        position_text = f"{int(position_pct)}%"

    lines = [
        f"# {market_date} 晚间解盘",
        "",
        f"## {title}",
        "",
        f"- 情绪：{emotion}",
        f"- 情绪阶段：{emotion_phase}",
        f"- 置信度：{confidence}",
        f"- 仓位建议：{position_text}",
        f"- 方向偏置：{bias}",
        "",
        "---",
        "",
        article.strip(),
        "",
    ]
    return "\n".join(lines)


def save_markdown_output(
    market_data: dict[str, Any],
    meta: dict[str, Any],
    article: str,
    logger: logging.Logger,
) -> Path:
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    output_path = DATA_DIR / f"evening_review_{market_data['date']}.md"
    temp_path = output_path.with_name(f"{output_path.name}.tmp")
    markdown = build_markdown_report(market_data["date"], meta, article)
    temp_path.write_text(markdown, encoding="utf-8")
    temp_path.replace(output_path)

    logger.info("Saved markdown output to %s", output_path)
    return output_path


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
    args = parser.parse_args()

    logger = setup_logger()
    started_at = time.monotonic()
    market_date = dt.datetime.now(MARKET_TZ).strftime("%Y-%m-%d")

    try:
        runtime_cfg = load_runtime_config()
    except Exception as exc:
        logger.exception("Failed to load runtime config: %s", exc)
        return 1

    llm_base_url = cfg_get(runtime_cfg, "LLM_BASE_URL")
    llm_api_key = cfg_get(runtime_cfg, "LLM_API_KEY")
    llm_model = cfg_get(runtime_cfg, "LLM_MODEL")
    tg_bot_token = cfg_get(runtime_cfg, "TG_BOT_TOKEN")
    tg_chat_id = cfg_get(runtime_cfg, "TG_CHAT_ID")
    evening_max_runtime_sec = cfg_positive_int(runtime_cfg, "EVENING_MAX_RUNTIME_SEC", DEFAULT_EVENING_MAX_RUNTIME_SEC)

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

    try:
        market_cache = load_market_cache(logger)
        index_data = collect_index_data(
            logger,
            cached=market_cache.get("index_data") if isinstance(market_cache.get("index_data"), dict) else None,
        )
        spot_data = collect_spot_data(
            logger,
            cached=market_cache.get("spot_data") if isinstance(market_cache.get("spot_data"), dict) else None,
        )
        spot_lookup = spot_data.get("spot_lookup", {})
        em_api_key = cfg_get(runtime_cfg, "EM_API_KEY", "")
        concepts = collect_concepts(
            spot_lookup,
            logger,
            cached=market_cache.get("concepts") if isinstance(market_cache.get("concepts"), list) else None,
            em_api_key=em_api_key,
            mx_concept_stock_total_budget_seconds=float(evening_max_runtime_sec),
            ths_source_timeout_seconds=evening_max_runtime_sec,
        )

        market_data = {
            "date": market_date,
            "index_data": index_data,
            "spot_data": {k: v for k, v in spot_data.items() if k != "spot_lookup"},
            "concepts": concepts,
        }
        validate_market_data_quality(market_data)

        user_prompt = build_user_prompt(market_data)
        validate_prompt_quality(user_prompt)

        client = OpenAI(base_url=llm_base_url, api_key=llm_api_key, timeout=180.0)
        raw_response = call_llm(client, llm_model, user_prompt, logger)

        meta, article = extract_response_parts(raw_response)
        if not article.strip():
            raise RuntimeError("LLM response missing article body")

        save_output(market_data, meta, article, raw_response, logger)
        markdown_path = save_markdown_output(market_data, meta, article, logger)
        save_market_cache(
            {
                "date": market_date,
                "updated_at": dt.datetime.now(MARKET_TZ).isoformat(),
                "index_data": index_data,
                "spot_data": spot_data,
                "concepts": concepts,
            },
            logger,
        )

        if args.dry_run:
            print(raw_response)
            logger.info("Dry run markdown path: %s", markdown_path)
        else:
            caption = f"🌙 {market_date} 晚间解盘"
            send_telegram_document(tg_bot_token, tg_chat_id, markdown_path, logger, caption=caption)

        logger.info("Evening review completed successfully for %s", market_date)
        return 0

    except Exception as exc:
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
