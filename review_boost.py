"""Evaluate recent evening reviews using evidence from each forecast's T+1 session."""

import argparse
import datetime as dt
import fcntl
import json
import logging
import math
import os
import re
import time

from core.config_loader import load_runtime_config
from core.data_provider import get_provider
from core.llm_runtime import llm_completion_options
from core.run_quality import DEFENSE_FIELDS, is_defensive
from core.stock_symbol import is_a_share
from core.trading_calendar import is_cn_trading_day, next_cn_trading_day, prev_cn_trading_days
from self_reflection import (
    BASE_DIR, FEEDBACK_NOTE, FEEDBACK_SCOPE, JSON_FENCE, MARKET_CLOSE_HOUR, _get_limit_pct, config_int, configure_logging,
    create_llm_client, fetch_session_close, finite_number, load_json, market_time, normalize_market_date, parse_llm_object,
    request_llm, save_json, send_telegram_document, write_text_atomic,
)

logger = logging.getLogger(__name__)
REPORTS_DIR = BASE_DIR / "reports"
EVENING_REVIEW_REPORTS_DIR = REPORTS_DIR / "evening_review"
REVIEW_BOOST_REPORTS_DIR = REPORTS_DIR / "review_boost"
DATE_FIELDS = ("date", "trade_date", "market_date", "as_of", "日期")
STOCK_CODE_RE = re.compile(r"\b(?:[03468]\d{5}|92\d{4}|900\d{3})\b", re.ASCII)
HIGH_QUALITY_SOURCES = {"spot_provider_sina", "spot_em", "index_sina", "mx_concept_boards", "mx_concept_stocks"}
NO_QUALITY = dict.fromkeys(("index", "concept", "spot", "stock"), "none")


def cfg_get(config, key, default=""):
    return str(config.get(key, os.environ.get(key, default))).strip()


def resolve_review_boost_llm_model(runtime_cfg):
    return cfg_get(runtime_cfg, "REVIEW_BOOST_LLM_MODEL") or cfg_get(runtime_cfg, "LLM_MODEL")


def parse_market_date(raw):
    normalized = normalize_market_date(raw)
    if normalized:
        return dt.date.fromisoformat(normalized)
    raise argparse.ArgumentTypeError("date must use YYYY-MM-DD")


def date_matches(record, session, *, required=False):
    if not isinstance(record, dict):
        return False
    dates = [normalize_market_date(record[key]) for key in DATE_FIELDS if key in record]
    return (bool(dates) or not required) and all(day == session for day in dates)


def load_evening_review(session):
    session = normalize_market_date(session)
    if session is None:
        return None
    for path in (
        EVENING_REVIEW_REPORTS_DIR / f"{session}.json",
        BASE_DIR / "data" / f"evening_review_{session}.json",
    ):
        report = load_json(path, {})
        if report and date_matches(report, session):
            market_data = report.get("market_data", {})
            if date_matches(market_data, session) or (market_data is None and is_defensive(report)):
                return report
        if report:
            logger.warning("忽略日期不符的晚间解盘: %s", path)
    return None


def _source_quality(record):
    source = str(record.get("source", "")).strip().lower()
    if is_defensive(record) or record.get("stale") or any(tag in source for tag in ("cache", "fallback", "legacy")):
        return "degraded"
    if source in HIGH_QUALITY_SOURCES:
        return "high"
    return "medium" if source else "unknown"


def _same_session_market_data(raw, session):
    """Keep dated report domains or a current-session collector's non-stale results."""
    if not date_matches(raw, session):
        return None
    data = {"date": session, "index_data": {}, "spot_data": {}, "concepts": []}
    index = raw.get("index_data")
    if date_matches(index, session) and _source_quality(index) != "degraded":
        rows = index.get("indices")
        if isinstance(rows, dict):
            clean = {code: item for code, item in rows.items() if date_matches(item, session)}
        else:
            clean = [item for item in rows if date_matches(item, session)] if isinstance(rows, list) else []
        if clean:
            data["index_data"] = {**index, "indices": clean}
    spot = raw.get("spot_data")
    if date_matches(spot, session) and _source_quality(spot) != "degraded" and (spot.get("total") or spot.get("spot_lookup")):
        data["spot_data"] = spot
    concepts = raw.get("concepts")
    if isinstance(concepts, list):
        data["concepts"] = [
            {**item, "top_gainers": [g for g in _top_gainers(item) if date_matches(g, session)]}
            for item in concepts
            if date_matches(item, session) and item.get("name") and _source_quality(item) != "degraded"
        ]
    raw_blocked = is_defensive(raw)
    if not (raw_blocked or "index_data" in raw or any(data[key] for key in ("index_data", "spot_data", "concepts"))):
        return None
    if raw_blocked or is_defensive(data):
        data.update(DEFENSE_FIELDS)
    return data


def _infer_domain_quality(data):
    sources = {_source_quality(concept) for concept in data["concepts"]}
    return {
        "index": _source_quality(data["index_data"]) if data["index_data"] else "none",
        "spot": _source_quality(data["spot_data"]) if data["spot_data"] else "none",
        "concept": ("high" if sources == {"high"} else "medium") if sources else "none",
        "stock": "none",
    }


def _load_same_day_market_data(session, em_api_key):
    from evening_review import collect_concepts, collect_index_data, collect_spot_data

    index = collect_index_data(logger, cached=None)
    spot = collect_spot_data(logger, cached=None, trade_date=session)
    lookup = spot.get("spot_lookup") if date_matches(spot, session) and _source_quality(spot) != "degraded" else None
    concepts = collect_concepts(
        spot_lookup=lookup if isinstance(lookup, dict) else {}, logger=logger, cached=None,
        em_api_key=em_api_key, market_date=session,
    )
    return _same_session_market_data({"index_data": index, "spot_data": spot, "concepts": concepts}, session)


def _fetch_em_concepts(session, api_key):
    import httpx

    response = httpx.post(
        "https://ai-saas.eastmoney.com/proxy/b/mcp/tool/selectSecurity",
        json={"query": f"{dt.date.fromisoformat(session):%Y年%m月%d日}涨幅最大的概念板块", "apiKey": api_key},
        timeout=30,
    )
    response.raise_for_status()
    body = response.json().get("data") or {}
    if not date_matches(body, session):
        return []
    dated_body = date_matches(body, session, required=True)
    rows = body.get("dataList", body.get("partialResults", []))
    concepts = []
    if isinstance(rows, list):
        for row in rows[:15]:
            if date_matches(row, session, required=not dated_body):
                name = row.get("name") or row.get("板块名称")
                change = finite_number(row.get("change_pct", row.get("涨跌幅")))
                if name and change is not None:
                    concepts.append({"name": str(name), "change_pct": change, "top_gainers": [], "source": "em_historical"})
    return concepts


def _fetch_concept_hist(session):
    import akshare as ak

    boards = ak.stock_board_concept_name_em()
    if boards is None or "板块名称" not in boards:
        return []
    compact = session.replace("-", "")
    concepts = []
    for name in boards["板块名称"].head(20).dropna().astype(str):
        try:
            rows = ak.stock_board_concept_hist_em(
                symbol=name, period="daily", start_date=compact, end_date=compact, adjust="",
            )
            if rows is None or not {"日期", "涨跌幅"} <= set(rows.columns):
                continue
            changes = rows.loc[rows["日期"].map(normalize_market_date).eq(session), "涨跌幅"]
            change = finite_number(changes.iloc[-1]) if not changes.empty else None
            if change is not None:
                concepts.append({"name": name, "change_pct": change, "top_gainers": [], "source": "akshare_historical"})
        except Exception as exc:
            logger.debug("概念历史数据 %s %s: %s", name, session, type(exc).__name__)
    return sorted(concepts, key=lambda item: item["change_pct"], reverse=True)[:15]


def load_next_day_market_data(session, em_api_key="", *, now=None):
    session = normalize_market_date(session)
    if session is None:
        return None, "none", NO_QUALITY.copy()
    observed = market_time(now)
    today = observed.date().isoformat()
    if session > today or (session == today and observed.hour < MARKET_CLOSE_HOUR):
        return None, "future", NO_QUALITY.copy()
    if not is_cn_trading_day(dt.date.fromisoformat(session)):
        return None, "none", NO_QUALITY.copy()

    report = load_evening_review(session)
    archived = report.get("market_data") if report else None
    dated = date_matches(report, session, required=True) or date_matches(archived, session, required=True)
    archived_actual = None
    if dated:
        archive_defensive = is_defensive(report)
        if archive_defensive:
            archived = {**(archived if isinstance(archived, dict) else {}), **DEFENSE_FIELDS}
        archived_actual = _same_session_market_data(archived, session)
        if not archived_actual or is_defensive(archived_actual):
            quality = _infer_domain_quality(archived_actual) if archived_actual else NO_QUALITY.copy()
            return archived_actual, "evening_review_report", quality
    if session == today:
        try:
            actual = _load_same_day_market_data(session, em_api_key)
            if actual and market_time(now).date().isoformat() == session and date_matches(actual, session, required=True):
                return actual, "same_day_evening_sources", _infer_domain_quality(actual)
        except Exception as exc:
            logger.warning("同日晚间数据源 %s: %s", session, type(exc).__name__)

    if archived_actual:
        return archived_actual, "evening_review_report", _infer_domain_quality(archived_actual)

    tiers = []
    if em_api_key:
        tiers.append(("em_historical", lambda: _fetch_em_concepts(session, em_api_key)))
    tiers.append(("akshare_historical", lambda: _fetch_concept_hist(session)))
    # Live index APIs have no historical session parameter.
    for source, fetch in tiers:
        try:
            concepts = fetch()
            if concepts:
                quality = {**NO_QUALITY, "concept": "high" if source == "em_historical" else "medium"}
                return {"date": session, "index_data": {}, "spot_data": {}, "concepts": concepts,
                        **DEFENSE_FIELDS}, source, quality
        except Exception as exc:
            logger.warning("历史概念源 %s %s: %s", source, session, type(exc).__name__)
    return None, "none", NO_QUALITY.copy()


def _stock_evidence(actual, codes, deadline):
    session = actual["date"]
    lookup = (actual.get("spot_data") or {}).get("spot_lookup") or {}
    lookup = lookup if isinstance(lookup, dict) else {}
    provider = None
    evidence = {}
    remaining_codes = iter(codes)
    for code in remaining_codes:
        directed_b_share = code.startswith("900")
        quote = lookup.get(code)
        if is_defensive(quote):
            return {code: DEFENSE_FIELDS.copy()}
        if date_matches(quote, session):
            if _source_quality(quote) == "degraded":
                return {code: DEFENSE_FIELDS.copy()}
            change = finite_number(quote.get("change_pct"))
            if change is not None:
                evidence[code] = {"change_pct": change, "name": str(quote.get("name") or "")}
                continue
        timeout = min(8, deadline - time.monotonic() - 30) if deadline else 8
        if timeout <= 0:
            blocked = code if directed_b_share else next(
                (target for target in remaining_codes if target.startswith("900")), None,
            )
            if blocked:
                return {blocked: DEFENSE_FIELDS.copy()}
            break
        try:
            if provider is None:
                provider = get_provider()
            actual_close = fetch_session_close(provider, code, session, timeout)
            if is_defensive(actual_close) or (actual_close is None and directed_b_share):
                return {code: DEFENSE_FIELDS.copy()}
            if actual_close and (move := finite_number(actual_close.get("pct_change"))) is not None:
                evidence[code] = {"change_pct": move, "close": actual_close["close"]}
        except ValueError:
            # The settlement interface raises a ValueError subtype for blocked evidence.
            return {code: DEFENSE_FIELDS.copy()}
        except Exception as exc:
            logger.warning("T+1 个股行情 %s %s: %s", code, session, type(exc).__name__)
            if directed_b_share:
                return {code: DEFENSE_FIELDS.copy()}
    return evidence


def _top_gainers(concept):
    gainers = concept.get("top_gainers")
    return gainers if isinstance(gainers, list) else []


def _gainers(concepts, cap=None):
    for concept in concepts:
        if isinstance(concept, dict):
            for gainer in _top_gainers(concept)[:cap]:
                if isinstance(gainer, dict) and is_a_share(code := str(gainer.get("code") or "")):
                    yield code, gainer, concept


def extract_mentioned_stocks(article, concepts):
    text = str(article or "")
    if not text.strip():
        return set()
    return set(STOCK_CODE_RE.findall(text)) | {code for code, _, _ in _gainers(concepts)}


def _extract_article_stock_codes(article):
    return list(dict.fromkeys(STOCK_CODE_RE.findall(str(article or ""))))


def build_eval_pairs(today, em_api_key="", deadline=0):
    pairs = []
    for day in prev_cn_trading_days(today, 3):
        if deadline and time.monotonic() >= deadline - 60:
            break
        next_day = next_cn_trading_day(day)
        if next_day > today:
            continue
        previous, session = day.isoformat(), next_day.isoformat()
        review = load_evening_review(previous)
        if not review or is_defensive(review):
            continue
        forecast_market = _same_session_market_data(review.get("market_data"), previous)
        if not forecast_market or is_defensive(forecast_market):
            continue
        actual, source, quality = load_next_day_market_data(session, em_api_key)
        if not actual or not actual.get("index_data") or is_defensive(actual, {"domain_quality": quality}):
            continue
        article = str(review.get("article") or "")
        concepts = forecast_market["concepts"]
        predicted = {code: gainer for code, gainer, _ in _gainers(concepts)}
        # [S2-D REVERSIBLE] B01 fix: keep article-mentioned stocks first in order; fill only remaining quota from board gainers.
        article_stocks = _extract_article_stock_codes(article)[:60]
        article_set = set(article_stocks)
        board_stocks = (
            list(dict.fromkeys(code for code, _, _ in _gainers(concepts) if code not in article_set))
            if article.strip()
            else []
        )
        known_pool = article_set | set(board_stocks)
        missed_candidates = {}
        for code, gainer, concept in _gainers(actual["concepts"][:10], cap=5):
            if code not in known_pool:
                missed_candidates.setdefault(code, {"name": gainer.get("name", ""), "concept": concept["name"]})
        remaining_slots = max(0, 30 - len(article_stocks))
        board_subset = board_stocks[:remaining_slots]
        stock_codes = article_stocks + board_subset
        missed_codes = list(missed_candidates)[:15]
        evidence = _stock_evidence(actual, stock_codes + missed_codes, deadline)
        if is_defensive({"stock_t1": evidence}):
            continue
        stock_t1 = {code: {**evidence[code], "name": evidence[code].get("name") or predicted.get(code, {}).get("name", "")}
                    for code in stock_codes if code in evidence}
        missed = {code: {**missed_candidates[code], **evidence[code],
                         "name": evidence[code].get("name") or missed_candidates[code]["name"]}
                  for code in missed_codes if code in evidence}
        stock_quality = "high" if stock_t1 and len(stock_t1) * 2 >= len(stock_codes) else "medium" if stock_t1 else "none"
        pairs.append({
            "review_date": previous, "next_date": session, "data_source": source,
            "domain_quality": {**quality, "stock": stock_quality},
            "prediction": {
                "article": article, "meta": review.get("meta") or {},
                "mentioned_stocks": article_stocks,
                "board_stocks": board_subset,
            },
            "actual": actual, "stock_t1": stock_t1, "missed_stocks": missed,
            "missed_stocks_available": any(_top_gainers(concept) for concept in actual["concepts"]),
        })
    return pairs


EVAL_SYSTEM_PROMPT = """Audit evening forecasts against T+1 outcomes. Use high-quality domains for numerical scoring, others for context. Diagnose recurring errors in sentiment, themes, stock selection and missed opportunities. Compare stock strength using limit progress, board status, theme role and capacity.
This is a retrospective audit, not a recommendation engine. Identify repeatable improvements in judgment.
Return a fenced JSON object followed by Chinese Markdown covering 情绪判断、题材命中、个股复盘、遗漏机会、判断偏差. Include 涨停制度归一化偏差 in the last section."""
EVAL_ROWS = {
    "emotion_accuracy": ("review_date", ("index", "spot"), {"predicted": str, "actual_trend": str, "correct": bool}),
    "theme_hits": ("review_date", ("concept",), {"theme": str, "predicted_direction": str, "actual_change_pct": float, "hit": bool}),
    "theme_misses": ("next_date", ("concept",), {"theme": str, "actual_change_pct": float, "reason_missed": str}),
    "stock_hits": ("review_date", ("stock",), {"code": str, "name": str, "actual_change_pct": float, "hit": bool}),
    "stock_misses": ("next_date", (), {"code": str, "name": str, "actual_change_pct": float, "reason_missed": str}),
}


def _stock_prompt_rows(stocks, session, limit):
    rows = []
    for code, data in stocks.items():
        name = data.get("name", "")
        pct = data["change_pct"]
        normalized = pct / _get_limit_pct(code, name, session)
        rows.append({"code": code, "name": name, "change_pct": pct, "limit_progress": round(normalized, 4),
                     **({"concept": data["concept"]} if data.get("concept") else {})})
    return sorted(rows, key=lambda row: row["limit_progress"], reverse=True)[:limit]


def _scorable_pairs(pairs):
    return [pair for pair in pairs if not is_defensive(pair) and "high" in pair["domain_quality"].values()]


def build_eval_prompt(pairs):
    sections = [
        "T+1 misses are evidence about the earlier forecast, not direct T+2 recommendations.",
        "JSON fields: evaluation_date (ISO), pairs_evaluated (integer), overall_accuracy_score (0–100), bias_patterns (up to 3 strings).",
        "Optional row arrays with date (ISO) and these fields:",
        *(f"{key} ({day}): {', '.join(f'{field}={kind.__name__}' for field, kind in fields.items())}"
          for key, (day, _, fields) in EVAL_ROWS.items()),
    ]
    for pair in _scorable_pairs(pairs):
        actual, pred = pair["actual"], pair["prediction"]
        spot = actual["spot_data"]
        meta = pred["meta"] if isinstance(pred["meta"], dict) else {}
        context = {
            "review_date": pair["review_date"], "next_date": pair["next_date"], "source": pair["data_source"],
            "quality": pair["domain_quality"],
            "prediction": {**{k: meta.get(k) for k in ("emotion", "emotion_phase", "confidence", "position_pct", "bias")},
                           "article": pred["article"][:2000], "mentioned": pred["mentioned_stocks"][:20]},
            "indices": json.dumps(actual["index_data"].get("indices"), ensure_ascii=False)[:1500],
            "concepts": json.dumps(actual["concepts"][:10], ensure_ascii=False)[:2000],
            "breadth": {k: spot.get(k) for k in ("advancers", "decliners", "limit_up", "limit_down", "profit_effect_metrics")},
            "stock_t1": _stock_prompt_rows(pair["stock_t1"], pair["next_date"], 20),
            "missed_stocks": _stock_prompt_rows(pair["missed_stocks"], pair["next_date"], 15),
            "missed_stocks_available": pair["missed_stocks_available"],
        }
        sections.append(json.dumps(context, ensure_ascii=False))
    return "\n".join(sections)


def validate_eval_data(data, pairs=None):
    if not isinstance(data, dict) or is_defensive(data):
        return False
    score, count, biases = (data.get(k) for k in ("overall_accuracy_score", "pairs_evaluated", "bias_patterns"))
    if (type(score) not in (int, float) or not math.isfinite(score) or not 0 <= score <= 100
            or type(count) is not int or count < 0
            or normalize_market_date(data.get("evaluation_date")) is None or not isinstance(biases, list)
            or len(biases) > 3 or any(not isinstance(bias, str) or not bias.strip() for bias in biases)):
        return False
    if pairs is not None:
        pairs = _scorable_pairs(pairs)
        if not pairs or count != len(pairs):
            return False
    for key, (day, domains, fields) in EVAL_ROWS.items():
        rows = data.get(key, [])
        if not isinstance(rows, list):
            return False
        for row in rows:
            if not isinstance(row, dict) or is_defensive(row) or (session := normalize_market_date(row.get("date"))) is None:
                return False
            if any((type(row.get(field)) not in (int, float) or finite_number(row[field]) is None)
                   if kind is float else type(row.get(field)) is not kind for field, kind in fields.items()):
                return False
            if pairs is not None and not any(
                pair[day] == session and (
                    row.get("code") in pair.get("missed_stocks", {}) if key == "stock_misses"
                    else any(pair["domain_quality"].get(domain) == "high" for domain in domains)
                ) and (key != "stock_hits" or row["code"] in pair.get("stock_t1", {}))
                for pair in pairs
            ):
                return False
    # [S2-D REVERSIBLE] B02 fix: reject unsubstantiated 100/100 or zero-hit contradictory high scores.
    hit_flags = (
        [row["correct"] for row in data.get("emotion_accuracy", [])]
        + [row["hit"] for row in data.get("theme_hits", [])]
        + [row["hit"] for row in data.get("stock_hits", [])]
    )
    has_misses = bool(data.get("theme_misses") or data.get("stock_misses"))
    if score >= 100 and (not hit_flags or not all(hit_flags) or has_misses):
        return False
    if hit_flags and not any(hit_flags) and score >= 80:
        return False
    return True


def extract_eval_parts(raw, pairs=None):
    if not isinstance(raw, str):
        return {}, "", False
    raw = raw.strip()
    fence = JSON_FENCE.match(raw)
    data = parse_llm_object(fence[1] if fence else raw)
    markdown = raw[fence.end():].strip() if fence else ""
    return data or {}, markdown, validate_eval_data(data, pairs)


def enforce_markdown_title_date(markdown, session):
    heading = re.compile(r"^#[ \t]*解盘能力提升报告[^\n]*$", re.M)
    body = heading.sub("", markdown or "").strip() or "（模型未返回正文）"
    return f"# 解盘能力提升报告 — {session}\n\n{FEEDBACK_NOTE}\n\n{body}\n"


def save_review_boost(session, data, markdown, raw, pairs, valid):
    session = normalize_market_date(session)
    if session is None:
        raise ValueError("invalid evaluation date")
    pairs = _scorable_pairs(pairs)
    if not pairs:
        raise ValueError("no eligible evaluation pairs")
    valid = valid and validate_eval_data(data, pairs)
    fields = ("overall_accuracy_score", "bias_patterns", *EVAL_ROWS)
    evaluation = {key: data[key] for key in fields if valid and key in data}
    for key in EVAL_ROWS.keys() & evaluation.keys():
        evaluation[key] = [
            {**{field: row[field] for field in EVAL_ROWS[key][2]}, "date": normalize_market_date(row["date"])}
            for row in evaluation[key]
        ]
    evaluation.update(
        evaluation_date=session, pairs_evaluated=len(pairs),
        high_quality_pairs=len(pairs),
    )
    path = REVIEW_BOOST_REPORTS_DIR / f"{session}.json"
    md_path = REVIEW_BOOST_REPORTS_DIR / f"review_boost_{session}.md"
    if not valid:
        markdown = "本次模型输出未通过复核校验，或缺少可评分的同日证据。原始响应已随 JSON 归档，本次未发布可供晚间解盘使用的评分与偏差结论。"
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path.parent, os.O_RDONLY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        if not valid:
            previous = load_json(path, {})
            if previous and previous.get("valid") is True and not is_defensive(previous):
                return None, None
        write_text_atomic(md_path, enforce_markdown_title_date(markdown, session))
        save_json(path, {
            "date": session, "generated_at": market_time().isoformat(), "pairs_evaluated": len(pairs),
            "feedback_scope": FEEDBACK_SCOPE, "valid": valid, "evaluation": evaluation, "raw_response": raw,
        })
    finally:
        os.close(descriptor)
    return path, md_path


def main():
    parser = argparse.ArgumentParser(description="Review Boost: evaluate evening forecasts against T+1.")
    parser.add_argument("--date", type=parse_market_date, help="Evaluation date in YYYY-MM-DD.")
    parser.add_argument("--dry-run", action="store_true", help="Print output instead of saving reports.")
    args = parser.parse_args()
    configure_logging("review_boost.log")
    started, today = time.monotonic(), args.date or market_time().date()
    try:
        config = load_runtime_config()
        model = resolve_review_boost_llm_model(config)
        llm_config = {key: cfg_get(config, key) for key in ("LLM_BASE_URL", "LLM_API_KEY")}
        if not model or not all(llm_config.values()):
            logger.error("缺少 LLM 配置")
            return 1
        deadline = started + config_int(cfg_get(config, "REVIEW_BOOST_MAX_RUNTIME_SEC"), 3600)
        pairs = _scorable_pairs(build_eval_pairs(today, cfg_get(config, "EM_API_KEY"), deadline))
        remaining = deadline - time.monotonic()
        if not pairs or remaining < 60:
            logger.warning("没有可复核配对或运行预算不足")
            return 0
        retries = config_int(cfg_get(config, "REVIEW_BOOST_LLM_MAX_RETRIES"), 1, minimum=0)
        timeout = min(config_int(cfg_get(config, "REVIEW_BOOST_LLM_TIMEOUT_SEC"), 900), (remaining - 30) / (retries + 1))
        with create_llm_client(llm_config, timeout=timeout, max_retries=retries) as client:
            raw = request_llm(client, model, [
                {"role": "system", "content": EVAL_SYSTEM_PROMPT},
                {"role": "user", "content": build_eval_prompt(pairs)},
            ], 0.3, llm_completion_options(config, "REVIEW_BOOST_MAX_COMPLETION_TOKENS", 16000))
        data, markdown, valid = extract_eval_parts(raw, pairs)
        if args.dry_run:
            print(raw if valid else "模型输出未通过复核校验。", f"\n[valid={valid}]", sep="\n")
        else:
            _, report = save_review_boost(today.isoformat(), data, markdown, raw, pairs, valid)
            token, chat = cfg_get(config, "TG_BOT_TOKEN"), cfg_get(config, "TG_CHAT_ID")
            if report is not None and token and chat:
                score = f"score={data['overall_accuracy_score']}, " if valid else ""
                caption = f"📊 {today.isoformat()} 解盘能力提升报告 ({score}valid={valid})"
                send_telegram_document(token, chat, report, caption, 120)
        logger.info("Review Boost 完成: %.2fs, %d 个配对, valid=%s", time.monotonic() - started, len(pairs), valid)
        return 0
    except Exception as exc:
        logger.exception("Review Boost 失败 (%s)", type(exc).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
