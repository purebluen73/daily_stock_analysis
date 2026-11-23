"""
[V9.0] Review Boost — Evening Review Self-Learning System

Runs daily at 19:00 SGT. Evaluates the last 3 trading days' evening review
predictions against actual next-day market data.

Output: reports/review_boost/{date}.{json,md}
"""
import os
import sys
import json
import logging
import re
import time
import argparse
import datetime as dt
from pathlib import Path
from typing import Any

import akshare as ak
from openai import OpenAI

from core.config_loader import load_runtime_config
from core.http_client import post_file_with_retry
from core.data_provider import get_provider
from core.llm_runtime import extract_chat_message_text, llm_completion_options
from evening_review import collect_concepts, collect_index_data, collect_spot_data

# === Constants ===
BASE_DIR = Path(__file__).parent
REPORTS_DIR = BASE_DIR / "reports"
EVENING_REVIEW_REPORTS_DIR = REPORTS_DIR / "evening_review"
REVIEW_BOOST_REPORTS_DIR = REPORTS_DIR / "review_boost"

MARKET_TZ = dt.timezone(dt.timedelta(hours=8))
DEFAULT_MAX_RUNTIME_SEC = 3600
DEFAULT_LLM_TIMEOUT = 900
DEFAULT_LLM_MAX_RETRIES = 1
EVAL_TRADING_DAYS = 3
PROMPT_ARTICLE_MAX_CHARS = 2000
PROMPT_CONCEPTS_MAX_CHARS = 2000
PROMPT_INDICES_MAX_CHARS = 1500


# Telegram constants
TELEGRAM_DOC_CAPTION_LIMIT = 1024
TELEGRAM_MAX_RETRIES = 3


def send_telegram_document(bot_token: str, chat_id: str, file_path: Path, caption: str = "") -> None:
    """Send a document to Telegram. Lightweight version using core.http_client."""
    if not file_path.exists():
        logger.error("Telegram document not found: %s", file_path)
        return
    url = f"https://api.telegram.org/bot{bot_token}/sendDocument"
    safe_caption = caption.strip()
    if len(safe_caption) > TELEGRAM_DOC_CAPTION_LIMIT:
        safe_caption = safe_caption[:TELEGRAM_DOC_CAPTION_LIMIT - 3] + "..."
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
        logger.warning("Telegram send failed for %s: %s", file_path, result.response_json)
    else:
        logger.info("Telegram document sent: %s", file_path.name)

# Required fields in LLM evaluation JSON
EVAL_REQUIRED_FIELDS = {"evaluation_date", "pairs_evaluated", "overall_accuracy_score", "bias_patterns"}

# === Logging ===
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(BASE_DIR / "review_boost.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger(__name__)


def cfg_get(cfg: dict, key: str, default: str = "") -> str:
    return str(cfg.get(key, os.environ.get(key, default))).strip()


def cfg_positive_int(cfg: dict, key: str, default: int) -> int:
    raw = cfg_get(cfg, key, str(default))
    try:
        val = int(raw)
        return val if val > 0 else default
    except (ValueError, TypeError):
        return default


def cfg_non_negative_int(cfg: dict, key: str, default: int) -> int:
    raw = cfg_get(cfg, key, str(default))
    try:
        val = int(raw)
        return val if val >= 0 else default
    except (ValueError, TypeError):
        return default


def resolve_review_boost_llm_model(runtime_cfg: dict) -> str:
    return (
        cfg_get(runtime_cfg, "REVIEW_BOOST_LLM_MODEL")
        or cfg_get(runtime_cfg, "LLM_MODEL")
    )


def parse_market_date(raw: str) -> dt.date:
    try:
        return dt.datetime.strptime(raw, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError("date must use YYYY-MM-DD") from exc


# === Trading Day Utilities ===
# Delegate to shared calendar with CN holiday awareness.
from core.trading_calendar import is_cn_trading_day as is_trading_day  # noqa: E402
from core.trading_calendar import prev_cn_trading_days, next_cn_trading_day  # noqa: E402


def prev_trading_days(ref_date: dt.date, count: int) -> list[dt.date]:
    """Return the last `count` trading days <= ref_date, newest first."""
    return prev_cn_trading_days(ref_date, count, inclusive=True)


def next_trading_day(d: dt.date) -> dt.date:
    """Return the next trading day after d."""
    return next_cn_trading_day(d)


# === Data Loading ===
def load_evening_review(date_str: str) -> dict[str, Any] | None:
    """Load evening review JSON from reports directory, with legacy fallback."""
    path = EVENING_REVIEW_REPORTS_DIR / f"{date_str}.json"
    if not path.is_file():
        legacy_path = BASE_DIR / "data" / f"evening_review_{date_str}.json"
        if legacy_path.is_file():
            logger.info("Using legacy path for %s: %s", date_str, legacy_path)
            path = legacy_path
        else:
            logger.warning("No evening review found for %s", date_str)
            return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        logger.error("Failed to load evening review for %s: %s", date_str, exc)
        return None


# Explicit source-to-quality tier mapping (not substring-based)
HIGH_QUALITY_SOURCES = {"spot_provider_sina", "spot_em", "index_sina", "mx_concept_boards", "mx_concept_stocks"}
DEGRADED_SOURCES = {"spot_provider_cache", "spot_legacy", "cache", "fallback"}


def _source_quality(source_str: str) -> str:
    """Map a source tag to quality tier using explicit allowlist."""
    src = source_str.lower().strip()
    if any(h in src for h in HIGH_QUALITY_SOURCES):
        return "high"
    if any(d in src for d in DEGRADED_SOURCES):
        return "degraded"
    if src:
        return "medium"  # unknown source
    return "unknown"


def _infer_domain_quality(market_data: dict[str, Any]) -> dict[str, str]:
    """Infer per-domain quality from market_data source tags using explicit tier mapping."""
    result = {"index": "unknown", "concept": "unknown", "spot": "unknown", "stock": "unknown"}

    idx = market_data.get("index_data", {})
    result["index"] = _source_quality(str(idx.get("source", "")))

    concepts = market_data.get("concepts", [])
    if concepts:
        result["concept"] = _source_quality(str(concepts[0].get("source", "")))

    spot = market_data.get("spot_data", {})
    result["spot"] = _source_quality(str(spot.get("source", "")))
    return result


def _load_same_day_market_data_with_evening_sources(
    next_date_str: str,
    em_api_key: str = "",
) -> tuple[dict[str, Any] | None, str, dict[str, str]]:
    """Load today's market data using the same collectors as evening_review.

    This aligns review_boost's spot/concept source strategy with evening_review
    for the freshest evaluable pair (T -> T+1 where T+1 is today).
    """
    try:
        target_date = dt.datetime.strptime(next_date_str, "%Y-%m-%d").date()
    except ValueError:
        return None, "none", {"index": "none", "concept": "none", "spot": "none"}

    today = dt.datetime.now(MARKET_TZ).date()
    if target_date != today:
        return None, "none", {"index": "none", "concept": "none", "spot": "none"}

    try:
        logger.info("T+1 is today (%s), loading with evening_review collectors", next_date_str)
        index_data = collect_index_data(logger, cached=None)
        spot_full = collect_spot_data(logger, cached=None, trade_date=next_date_str)
        spot_lookup = spot_full.get("spot_lookup", {}) if isinstance(spot_full, dict) else {}
        concepts = collect_concepts(
            spot_lookup=spot_lookup if isinstance(spot_lookup, dict) else {},
            logger=logger,
            cached=None,
            em_api_key=em_api_key,
            market_date=next_date_str,
        )
        spot_data = {k: v for k, v in (spot_full or {}).items() if k != "spot_lookup"}
        market_data = {
            "date": next_date_str,
            "index_data": index_data if isinstance(index_data, dict) else {},
            "spot_data": spot_data if isinstance(spot_data, dict) else {},
            "concepts": concepts if isinstance(concepts, list) else [],
        }
        domain_quality = _infer_domain_quality(market_data)
        logger.info("Loaded same-day market data via evening_review sources: quality=%s", domain_quality)
        return market_data, "same_day_evening_sources", domain_quality
    except Exception as exc:
        logger.warning("same-day evening sources failed for %s: %s", next_date_str, exc)
        return None, "none", {"index": "none", "concept": "none", "spot": "none"}


def load_next_day_market_data(next_date_str: str, em_api_key: str = "") -> tuple[dict[str, Any] | None, str, dict[str, str]]:
    """Load T+1 actual market data with three-tier fallback.
    Returns: (market_data, source_tag, domain_quality_dict)

    Tier order: T+1 evening review report > eastmoney historical API > akshare historical.
    NOTE: collect_index_data/collect_spot_data/collect_concepts only fetch real-time
    data (no date parameter). They MUST NOT be used here.
    """
    # Guard: do not attempt to evaluate future days.
    try:
        target_date = dt.datetime.strptime(next_date_str, "%Y-%m-%d").date()
    except ValueError:
        logger.warning("Invalid next_date_str format: %s", next_date_str)
        return None, "none", {"index": "none", "concept": "none", "spot": "none"}
    today = dt.datetime.now(MARKET_TZ).date()
    if target_date > today:
        logger.info("Skip future T+1 date %s (> today %s)", next_date_str, today)
        return None, "future", {"index": "none", "concept": "none", "spot": "none"}

    # Tier 0: if T+1 is today, fetch with evening_review-aligned live sources first.
    same_day_data, same_day_source, same_day_quality = _load_same_day_market_data_with_evening_sources(
        next_date_str,
        em_api_key=em_api_key,
    )
    if same_day_data:
        return same_day_data, same_day_source, same_day_quality

    # Tier 1: from T+1's evening review report
    review = load_evening_review(next_date_str)
    if review and "market_data" in review:
        md = review["market_data"]
        domain_quality = _infer_domain_quality(md)
        logger.info("T+1 market data from evening review report: %s (quality=%s)", next_date_str, domain_quality)
        return md, "evening_review_report", domain_quality

    # Tier 2: eastmoney historical API (MX concept boards with date filter)
    if em_api_key:
        try:
            import httpx
            target_date = dt.datetime.strptime(next_date_str, "%Y-%m-%d").date()
            resp = httpx.post(
                "https://ai-saas.eastmoney.com/proxy/b/mcp/tool/selectSecurity",
                json={
                    "query": f"{target_date.strftime('%Y年%m月%d日')}涨幅最大的概念板块",
                    "apiKey": em_api_key,
                },
                timeout=30,
            )
            resp.raise_for_status()
            data = resp.json()
            if data.get("data"):
                # Parse EM response into concepts format
                concepts = []
                raw_items = data["data"].get("dataList", data["data"].get("partialResults", []))
                for item in raw_items[:15]:
                    if isinstance(item, dict):
                        concepts.append({
                            "name": str(item.get("name", item.get("板块名称", ""))),
                            "change_pct": float(item.get("change_pct", item.get("涨跌幅", 0))),
                            "top_gainers": [],
                            "source": "em_historical",
                        })
                if concepts:
                    market_data = {
                        "date": next_date_str,
                        "index_data": {"indices": [], "source": "em_historical"},
                        "spot_data": {},
                        "concepts": concepts,
                    }
                    domain_quality = {"index": "none", "concept": "high", "spot": "none", "stock": "unknown"}
                    logger.info("T+1 from eastmoney historical: %s (%d concepts)", next_date_str, len(concepts))
                    return market_data, "em_historical", domain_quality
        except Exception as exc:
            logger.warning("eastmoney historical failed for T+1 %s: %s", next_date_str, exc)

    # Tier 3: akshare historical (date-specific query)
    try:
        target_date = dt.datetime.strptime(next_date_str, "%Y-%m-%d").date()
        date_fmt = target_date.strftime("%Y%m%d")

        # Index data — via unified data_provider (Sina spot → Sina daily fallback)
        dp = get_provider()
        idx_result = dp.get_index_data()
        indices = idx_result.data if idx_result.ok and idx_result.data else []
        if not indices:
            raise RuntimeError("No index data from data_provider")

        # Concept board data (best-effort)
        concepts = _fetch_concept_hist(date_fmt)

        market_data = {
            "date": next_date_str,
            "index_data": {"indices": indices, "source": "akshare_historical"},
            "spot_data": {},
            "concepts": concepts,
        }
        domain_quality = {"index": "medium", "concept": "medium" if concepts else "none", "spot": "none"}
        logger.info("T+1 from akshare historical: %s (%d indices, %d concepts)", next_date_str, len(indices), len(concepts))
        return market_data, "akshare_historical", domain_quality
    except Exception as exc:
        logger.warning("akshare historical failed for T+1 %s: %s", next_date_str, exc)

    logger.warning("No T+1 market data available for %s (all tiers exhausted)", next_date_str)
    return None, "none", {"index": "none", "concept": "none", "spot": "none"}


def _fetch_concept_hist(date_fmt: str) -> list[dict[str, Any]]:
    """Fetch concept board historical data for a specific date. Best-effort."""
    concepts = []
    try:
        df_boards = ak.stock_board_concept_name_em()
        if df_boards is None or df_boards.empty:
            return []
        for _, row in df_boards.head(20).iterrows():
            cname = str(row.get("板块名称", ""))
            try:
                df_hist = ak.stock_board_concept_hist_em(
                    symbol=cname, period="daily", start_date=date_fmt, end_date=date_fmt, adjust=""
                )
                if df_hist is not None and not df_hist.empty:
                    hr = df_hist.iloc[0]
                    concepts.append({
                        "name": cname,
                        "change_pct": float(hr.get("涨跌幅", 0)),
                        "top_gainers": [],
                        "source": "akshare_historical",
                    })
            except Exception:
                pass
        concepts.sort(key=lambda x: x.get("change_pct", 0), reverse=True)
        return concepts[:15]
    except Exception as exc:
        logger.warning("concept hist fetch failed: %s", exc)
        return []


# === Stock-Level T+1 Verification ===
STOCK_CODE_RE = re.compile(r"\b([036]\d{5})\b")
MAX_STOCK_FETCH = 30  # Hard cap on stock-level T+1 lookups


def extract_mentioned_stocks(article: str, concepts: list[dict[str, Any]]) -> set[str]:
    """Extract stock codes mentioned in the article or concept top_gainers."""
    codes = set(STOCK_CODE_RE.findall(article))
    for concept in concepts:
        for gainer in concept.get("top_gainers", []):
            code = gainer.get("code", "")
            if code:
                codes.add(code)
    return codes


def fetch_stock_t1_data(codes: set[str], date_fmt: str, deadline: float, em_api_key: str = "") -> dict[str, dict[str, Any]]:
    """Fetch T+1 individual stock data via unified data_provider.
    Uses EM MCP selectSecurity for date-specific stock data."""
    dp = get_provider()
    # Convert date_fmt (YYYYMMDD) to YYYY-MM-DD
    if len(date_fmt) == 8 and date_fmt.isdigit():
        date_iso = f"{date_fmt[:4]}-{date_fmt[4:6]}-{date_fmt[6:8]}"
    else:
        date_iso = date_fmt
    capped_codes = sorted(codes)[:MAX_STOCK_FETCH]
    if len(codes) > MAX_STOCK_FETCH:
        logger.info("Stock fanout capped: %d -> %d", len(codes), MAX_STOCK_FETCH)
    result = dp.get_stock_t1(capped_codes, date_iso, deadline=deadline, em_api_key=em_api_key)
    if result.ok and result.data:
        logger.info("fetch_stock_t1_data via data_provider: %d/%d stocks", len(result.data), len(capped_codes))
        return result.data
    logger.warning("fetch_stock_t1_data via data_provider failed: %s %s", result.error_code, result.error_message)
    # Return partial data if any (even on LOW_COVERAGE)
    return result.data if result.data else {}


# === Comparison Builder ===
def build_eval_pairs(today: dt.date, em_api_key: str = "", deadline: float = 0) -> list[dict[str, Any]]:
    """Build (prediction, actual) pairs for evaluation with domain-level quality tracking.
    Samples from yesterday backwards (today's review doesn't exist at 19:00)."""
    yesterday = today - dt.timedelta(days=1)
    trading_days = prev_trading_days(yesterday, EVAL_TRADING_DAYS)
    pairs = []

    for td in trading_days:
        td_str = td.strftime("%Y-%m-%d")
        next_td = next_trading_day(td)
        next_td_str = next_td.strftime("%Y-%m-%d")

        # Skip if T+1 is after today (no actual data yet)
        if next_td > today:
            logger.info("Skipping %s: T+1 (%s) is future", td_str, next_td_str)
            continue

        # Skip if T+1 is today — at 19:00, today's evening review doesn't exist yet
        # so T+1 report-based data won't be available; akshare may have partial data
        # We still attempt it since akshare historical may work for today

        review = load_evening_review(td_str)
        if not review:
            continue

        actual, data_source, domain_quality = load_next_day_market_data(next_td_str, em_api_key=em_api_key)
        if not actual:
            continue

        # Stock-level T+1 verification
        pred_article = review.get("article", "")
        pred_concepts = review.get("market_data", {}).get("concepts", [])
        mentioned_stocks = extract_mentioned_stocks(pred_article, pred_concepts)
        next_date_fmt = next_td.strftime("%Y%m%d")
        stock_t1 = fetch_stock_t1_data(mentioned_stocks, next_date_fmt, deadline, em_api_key=em_api_key) if mentioned_stocks else {}
        stock_quality = "high" if len(stock_t1) >= len(mentioned_stocks) * 0.5 else "medium"
        domain_quality["stock"] = stock_quality

        # Build missed_stocks: T+1 top concept gainers NOT in mentioned_stocks
        missed_stocks = {}
        actual_concepts = actual.get("concepts", [])
        has_top_gainers = any(c.get("top_gainers") for c in actual_concepts)
        if has_top_gainers:
            for concept in actual_concepts[:10]:
                for gainer in concept.get("top_gainers", [])[:5]:
                    code = gainer.get("code", "")
                    if code and code not in mentioned_stocks and code not in missed_stocks:
                        missed_stocks[code] = {
                            "name": gainer.get("name", ""),
                            "concept": concept.get("name", ""),
                            "concept_change_pct": concept.get("change_pct", 0),
                        }
            # Fetch T+1 data for missed stocks too (capped)
            if missed_stocks:
                missed_codes = set(list(missed_stocks.keys())[:15])
                missed_t1 = fetch_stock_t1_data(missed_codes, next_date_fmt, deadline, em_api_key=em_api_key)
                for code, t1 in missed_t1.items():
                    missed_stocks[code].update(t1)
        missed_stocks_available = has_top_gainers

        pairs.append({
            "review_date": td_str,
            "next_date": next_td_str,
            "data_source": data_source,
            "domain_quality": domain_quality,
            "prediction": {
                "meta": review.get("meta", {}),
                "article": pred_article,
                "mentioned_stocks": list(mentioned_stocks),
            },
            "actual": actual,
            "stock_t1": stock_t1,
            "missed_stocks": missed_stocks,
            "missed_stocks_available": missed_stocks_available,
        })

    return pairs


# === LLM Prompt ===
EVAL_SYSTEM_PROMPT = """You are a senior A-share market analyst evaluating the accuracy of evening review predictions.

You will receive prediction-vs-actual pairs for recent trading days. For each pair:
1. The "prediction" is the evening review article and meta from day T
2. The "actual" is the real market data from day T+1

Each pair includes domain-level quality flags (index_quality, concept_quality, stock_quality, spot_quality). ONLY score a dimension's accuracy when its quality is "high". Treat "medium"/"degraded" data as directional reference only.

Your evaluation MUST cover these dimensions:
1. **Emotion/Direction Accuracy**: Was the sentiment call (bullish/bearish/neutral) correct? Did the market move as predicted?
2. **Theme/Concept Accuracy**: Which recommended themes performed well or poorly on T+1? Why?
3. **Stock Accuracy**: Which mentioned stocks performed well or poorly? Why?
4. **Missed Opportunities**: What were the strongest themes/stocks on T+1 that were NOT mentioned in the prediction? Why might they have been missed?
5. **Judgment Bias Patterns**: Summarize the top 1-3 recurring bias patterns across all evaluated days.

The review is retrospective, not a recommendation engine:
- `theme_misses` and `stock_misses` label what the earlier forecast missed on T+1. They MUST NOT be framed as automatic recommendations for T+2.
- `bias_patterns` must describe reusable judgment-process errors (for example linear extrapolation, failure to distinguish continuation from exhaustion, or missing capacity confirmation), not instruct the next report to copy the latest strongest theme.
- A theme being strongest on T+1 is evidence to investigate, not proof that it remains the mainline on the following trading day.

Limit-up normalization is mandatory:
- A 10% main-board limit-up is full same-day limit strength. A 20cm-capable stock rising 10-15% but not near its own limit is not automatically stronger than a 10% limit-up / multi-board / trend-core stock.
- When judging stock misses or bias patterns, compare strength by normalized limit progress (`actual change / stock-specific limit-up pct`), limit-up/board status, theme role, volume/capacity, trend position, and next-day tradability, not by absolute percent change alone.
- Explicitly flag a bias if the prediction or your evaluation overweights 20cm absolute gains while ignoring 10cm limit-up, multi-board, or trend-core stocks.

Output format — respond with a JSON block followed by a markdown narrative:

```json
{
  "evaluation_date": "<today>",
  "pairs_evaluated": <N>,
  "high_quality_pairs": <N>,
  "overall_accuracy_score": <0-100>,
  "emotion_accuracy": [{"date": "T", "predicted": "...", "actual_trend": "...", "correct": true/false, "data_quality": "high"}],
  "theme_hits": [{"date": "T", "theme": "...", "predicted_direction": "...", "actual_change_pct": ..., "hit": true/false}],
  "theme_misses": [{"date": "T+1", "theme": "...", "actual_change_pct": ..., "reason_missed": "..."}],
  "stock_hits": [{"date": "T", "code": "...", "name": "...", "actual_change_pct": ..., "hit": true/false}],
  "stock_misses": [{"date": "T+1", "code": "...", "name": "...", "actual_change_pct": ..., "reason_missed": "..."}],
  "bias_patterns": ["pattern1", "pattern2", "pattern3"]
}
```

Then write a Chinese markdown narrative with these sections:
# 解盘能力提升报告 — {today}

## 一、情绪判断复盘
## 二、题材/概念命中分析
## 三、个股推荐复盘
## 四、遗漏机会分析
## 五、判断偏差总结与改进建议

In section 五, include a short check named `涨停制度归一化偏差` and state whether the reviewed evening report over-favored 20cm absolute gains or under-mentioned 10cm limit-up / trend-core stocks.

Be specific, use actual numbers. Never be vague."""


def build_eval_prompt(pairs: list[dict[str, Any]]) -> str:
    """Build the user prompt with prediction-vs-actual data, including stock-level verification."""
    sections = []
    for i, pair in enumerate(pairs, 1):
        pred = pair["prediction"]
        actual = pair["actual"]
        dq = pair["domain_quality"]
        stock_t1 = pair.get("stock_t1", {})

        actual_indices = actual.get("index_data", {}).get("indices", [])
        actual_concepts = actual.get("concepts", [])
        actual_spot = actual.get("spot_data", {})
        profit_metrics = actual_spot.get("profit_effect_metrics", {})
        if not isinstance(profit_metrics, dict):
            profit_metrics = {}

        indices_str = json.dumps(actual_indices, ensure_ascii=False)[:PROMPT_INDICES_MAX_CHARS]
        concepts_str = json.dumps(actual_concepts[:10], ensure_ascii=False)[:PROMPT_CONCEPTS_MAX_CHARS]
        article_excerpt = pred["article"][:PROMPT_ARTICLE_MAX_CHARS]

        # Format stock T+1 results
        stock_lines = []
        for code, data in sorted(stock_t1.items(), key=lambda x: x[1].get("change_pct", 0), reverse=True):
            stock_lines.append(f"  {code}: change_pct={data.get('change_pct', 0):.2f}%")
        stock_str = "\n".join(stock_lines[:20]) if stock_lines else "  (no stock data)"

        # Format missed stocks
        missed = pair.get("missed_stocks", {})
        missed_available = pair.get("missed_stocks_available", False)
        if missed_available and missed:
            missed_lines = []
            for code, data in sorted(missed.items(), key=lambda x: x[1].get("change_pct", 0), reverse=True)[:15]:
                missed_lines.append(f"  {code} {data.get('name','?')} (concept: {data.get('concept','?')}): change_pct={data.get('change_pct', 'N/A')}")
            missed_str = "\n".join(missed_lines)
        elif not missed_available:
            missed_str = "  (top_gainers data unavailable for this tier — missed stocks dimension NOT scoreable)"
        else:
            missed_str = "  (none — all strong stocks were mentioned)"

        sections.append(f"""
---
### Pair {i}: Review {pair['review_date']} -> Actual {pair['next_date']}
**Domain Quality**: index={dq.get('index','?')}, concept={dq.get('concept','?')}, stock={dq.get('stock','?')}, spot={dq.get('spot','?')}
**Data Source**: {pair['data_source']}

**Prediction (evening review of {pair['review_date']}):**
- Emotion: {pred['meta'].get('emotion', 'N/A')}
- Emotion Phase: {pred['meta'].get('emotion_phase', 'N/A')}
- Confidence: {pred['meta'].get('confidence', 'N/A')}
- Position Suggestion: {pred['meta'].get('position_pct', 'N/A')}%
- Bias: {pred['meta'].get('bias', 'N/A')}
- Mentioned stocks: {', '.join(pred.get('mentioned_stocks', [])[:20])}

Article excerpt:
{article_excerpt}

**Actual market data on {pair['next_date']}:**
- Indices: {indices_str}
- Top concepts: {concepts_str}
- Market breadth: advancers={actual_spot.get('advancers', 'N/A')}, decliners={actual_spot.get('decliners', 'N/A')}, actual_limit_up={actual_spot.get('limit_up', 'N/A')}, actual_limit_down={actual_spot.get('limit_down', 'N/A')}
- Board-normalized profit effect: actual_limit_up_rate_pct={profit_metrics.get('actual_limit_up_rate_pct', 'N/A')}, actual_limit_down_rate_pct={profit_metrics.get('actual_limit_down_rate_pct', 'N/A')}, normalized_strong_rate_pct={profit_metrics.get('normalized_strong_rate_pct', 'N/A')}, normalized_weak_rate_pct={profit_metrics.get('normalized_weak_rate_pct', 'N/A')}, normalized_up_p90={profit_metrics.get('normalized_up_p90', 'N/A')}, normalized_down_p90={profit_metrics.get('normalized_down_p90', 'N/A')}
- Mentioned stocks T+1 performance:
{stock_str}
- Missed strong stocks (NOT mentioned in prediction, strong on T+1):
{missed_str}
""")

    return (
        f"Evaluate the following {len(pairs)} prediction-vs-actual pairs.\n"
        "Retrospective boundary: T+1 strongest themes are outcome labels for evaluating the T forecast, not direct T+2 recommendations. "
        "Write reusable process lessons and preserve the next evening review's independent continuation/rotation judgment.\n"
        "Hard rule: do not rank stock strength by absolute涨跌幅 alone. Normalize by each stock's limit-up regime; "
        "10cm大涨/涨停/连板/趋势核心 must be treated as at least comparable to 20cm stocks that rose >10% but were farther from their own limit. "
        "This is a continuous comparison signal, not a fixed 10cm-first or 20cm-first rule.\n"
        + "\n".join(sections)
    )


# === Output Validation ===
def validate_eval_data(eval_data: dict[str, Any]) -> bool:
    """Validate required fields and types in LLM evaluation output."""
    if not isinstance(eval_data, dict):
        return False
    missing = EVAL_REQUIRED_FIELDS - set(eval_data.keys())
    if missing:
        logger.warning("Eval data missing required fields: %s", missing)
        return False
    score = eval_data.get("overall_accuracy_score")
    if not isinstance(score, (int, float)) or not (0 <= score <= 100):
        logger.warning("Invalid overall_accuracy_score: %s", score)
        return False
    if not isinstance(eval_data.get("bias_patterns"), list):
        logger.warning("bias_patterns is not a list")
        return False
    return True


def extract_eval_parts(raw: str) -> tuple[dict[str, Any], str, bool]:
    """Extract JSON and markdown from LLM response.
    Returns: (eval_data, markdown, is_valid)
    """
    json_match = re.search(r"```json\s*\n(.*?)\n```", raw, re.DOTALL)
    eval_data = {}
    is_valid = False

    if json_match:
        try:
            eval_data = json.loads(json_match.group(1))
            is_valid = validate_eval_data(eval_data)
        except json.JSONDecodeError as exc:
            logger.warning("Failed to parse eval JSON: %s", exc)

    markdown = raw
    if json_match:
        after_json = raw[json_match.end():]
        md_start = after_json.find("# 解盘能力提升报告")
        if md_start >= 0:
            markdown = after_json[md_start:]
        else:
            markdown = after_json.strip()

    return eval_data, markdown, is_valid


def enforce_markdown_title_date(markdown: str, today_str: str) -> str:
    """Force first-level report title to use today's date before saving."""
    title = f"# 解盘能力提升报告 — {today_str}"
    text = (markdown or "").strip()
    if not text:
        return f"{title}\n\n（模型未返回正文）"

    pattern = re.compile(r"^#\s*解盘能力提升报告(?:\s*[—-]\s*\d{4}-\d{2}-\d{2})?.*$", re.MULTILINE)
    if pattern.search(text):
        return pattern.sub(title, text, count=1)
    return f"{title}\n\n{text}"


def save_review_boost(
    today_str: str,
    eval_data: dict[str, Any],
    markdown: str,
    raw_response: str,
    pairs_count: int,
    is_valid: bool,
) -> tuple[Path, Path]:
    """Save review boost outputs with validity flag."""
    REVIEW_BOOST_REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    normalized_eval = dict(eval_data) if isinstance(eval_data, dict) else {}
    # Enforce deterministic date to avoid LLM drifting to tomorrow/yesterday.
    normalized_eval["evaluation_date"] = today_str

    json_path = REVIEW_BOOST_REPORTS_DIR / f"{today_str}.json"
    json_tmp = json_path.with_name(f"{json_path.name}.tmp")
    payload = {
        "date": today_str,
        "generated_at": dt.datetime.now(MARKET_TZ).isoformat(),
        "pairs_evaluated": pairs_count,
        "valid": is_valid,
        "evaluation": normalized_eval,
        "raw_response": raw_response,
    }
    json_tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    json_tmp.replace(json_path)
    logger.info("Saved review boost JSON to %s (valid=%s)", json_path, is_valid)

    md_path = REVIEW_BOOST_REPORTS_DIR / f"review_boost_{today_str}.md"
    md_tmp = md_path.with_name(f"{md_path.name}.tmp")
    normalized_markdown = enforce_markdown_title_date(markdown, today_str)
    md_tmp.write_text(normalized_markdown, encoding="utf-8")
    md_tmp.replace(md_path)
    logger.info("Saved review boost markdown to %s", md_path)

    return json_path, md_path


# === Main ===
def main() -> int:
    parser = argparse.ArgumentParser(description="Review Boost: evaluate evening review prediction accuracy.")
    parser.add_argument("--dry-run", action="store_true", help="Print output instead of saving.")
    parser.add_argument(
        "--date",
        type=parse_market_date,
        help="Evaluation date in YYYY-MM-DD; defaults to the current market date.",
    )
    args = parser.parse_args()

    started_at = time.monotonic()
    today = args.date or dt.datetime.now(MARKET_TZ).date()
    today_str = today.strftime("%Y-%m-%d")

    logger.info("Review boost started for %s (dry_run=%s)", today_str, args.dry_run)

    try:
        runtime_cfg = load_runtime_config()
    except Exception as exc:
        logger.exception("Failed to load runtime config: %s", exc)
        return 1

    llm_base_url = cfg_get(runtime_cfg, "LLM_BASE_URL")
    llm_api_key = cfg_get(runtime_cfg, "LLM_API_KEY")
    llm_model = resolve_review_boost_llm_model(runtime_cfg)
    tg_bot_token = cfg_get(runtime_cfg, "TG_BOT_TOKEN")
    tg_chat_id = cfg_get(runtime_cfg, "TG_CHAT_ID")
    max_runtime_sec = cfg_positive_int(runtime_cfg, "REVIEW_BOOST_MAX_RUNTIME_SEC", DEFAULT_MAX_RUNTIME_SEC)
    llm_timeout_limit = cfg_positive_int(runtime_cfg, "REVIEW_BOOST_LLM_TIMEOUT_SEC", DEFAULT_LLM_TIMEOUT)
    llm_max_retries = cfg_non_negative_int(runtime_cfg, "REVIEW_BOOST_LLM_MAX_RETRIES", DEFAULT_LLM_MAX_RETRIES)
    deadline = started_at + max_runtime_sec

    if not all([llm_base_url, llm_api_key, llm_model]):
        logger.error("Missing required LLM config (LLM_BASE_URL / LLM_API_KEY / LLM_MODEL)")
        return 1

    logger.info("Runtime budget: %ss (deadline at +%ss)", max_runtime_sec, max_runtime_sec)

    try:
        pairs = build_eval_pairs(today, em_api_key=cfg_get(runtime_cfg, "EM_API_KEY", ""), deadline=deadline)
        if not pairs:
            logger.warning("No valid evaluation pairs found. Skipping.")
            return 0

        logger.info("Built %d evaluation pair(s)", len(pairs))

        # Runtime budget check before LLM call
        remaining = deadline - time.monotonic()
        if remaining < 60:
            logger.warning("Budget exhausted before LLM call (remaining=%.1fs). Exiting.", remaining)
            return 0

        attempt_count = max(1, llm_max_retries + 1)
        budgeted_timeout = max(30.0, (remaining - 30) / attempt_count)
        llm_timeout = min(float(llm_timeout_limit), budgeted_timeout)
        logger.info(
            "LLM timeout set to %.0fs (remaining=%.0fs, max_retries=%d)",
            llm_timeout,
            remaining,
            llm_max_retries,
        )

        user_prompt = build_eval_prompt(pairs)
        client = OpenAI(
            base_url=llm_base_url,
            api_key=llm_api_key,
            timeout=llm_timeout,
            max_retries=llm_max_retries,
        )

        logger.info("Calling LLM for evaluation...")
        response = client.chat.completions.create(
            model=llm_model,
            messages=[
                {"role": "system", "content": EVAL_SYSTEM_PROMPT},
                {"role": "user", "content": user_prompt},
            ],
            temperature=0.3,
            **llm_completion_options(
                runtime_cfg,
                "REVIEW_BOOST_MAX_COMPLETION_TOKENS",
                16000,
            ),
        )
        raw_response = extract_chat_message_text(response)

        eval_data, markdown, is_valid = extract_eval_parts(raw_response)
        if not is_valid:
            logger.warning("LLM evaluation output failed schema validation; marking as invalid")

        if args.dry_run:
            print(raw_response)
            print(f"\n[valid={is_valid}]")
        else:
            json_path, md_path = save_review_boost(today_str, eval_data, markdown, raw_response, len(pairs), is_valid)

            # Send to Telegram
            if tg_bot_token and tg_chat_id:
                caption = f"📊 {today_str} 解盘能力提升报告 (score={eval_data.get('overall_accuracy_score', '?')}, valid={is_valid})"
                try:
                    send_telegram_document(tg_bot_token, tg_chat_id, md_path, caption=caption)
                except Exception as tg_exc:
                    logger.warning("Telegram send failed: %s (non-fatal)", tg_exc)
            else:
                logger.info("Telegram config missing, skipping notification")

        elapsed = time.monotonic() - started_at
        logger.info("Review boost completed in %.1fs (%d pairs evaluated, valid=%s)", elapsed, len(pairs), is_valid)
        return 0

    except Exception as exc:
        logger.exception("Review boost critical failure: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
