from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from math import isfinite
import time
from typing import Any

from core import report_context_store, theme_registry
from core.evening_candidate_params import (
    CODE_PATTERNS,
    FEATURE_POS40_MIN,
    FEATURE_PRE20_MAX,
    FEATURE_PRE20_MIN,
    FEATURE_TURNOVER_YI_MIN,
    LATE_STAGE_PRE20_P90,
    LATE_STAGE_PRE40_P90,
    LOOKBACK_DAYS,
    MAX_CONCEPTS_FOR_ROLE_BOOK,
    MAX_HISTORY_CODES,
    MAX_PROMPT_ROLE_ITEMS,
    MAX_REASON_ITEMS,
    MAX_SOURCE_BRANCH_ITEMS,
    MAX_STOCKS_PER_CONCEPT,
    MAX_TEXT_FIELD_CHARS,
    ROLE_KEYS,
    SCHEMA_VERSION,
    TIMESTAMP_TIMESPEC,
)
from core.price_limit import get_price_limit_pct, is_limit_up
from core.stock_symbol import is_a_share
from core.theme_labels import INDUSTRY_FALLBACK_SOURCE

SGT = timezone(timedelta(hours=8))
DEFAULT_HISTORY_ENRICHMENT_BUDGET_SEC = 180.0


@dataclass(frozen=True)
class CandidateFeatures:
    code: str
    name: str
    theme: str
    pre5_pct: float | None = None
    pre20_pct: float | None = None
    pre40_pct: float | None = None
    pos40_pct: float | None = None
    drawdown20_pct: float | None = None
    turnover_amount: float | None = None
    float_cap: float | None = None
    turnover_rate: float | None = None
    change_pct: float | None = None
    theme_state: str = "unknown"
    theme_rank: int | None = None
    theme_day_count: int | None = None
    source_branches: tuple[str, ...] = ()
    context_tags: tuple[str, ...] = ()


def normalize_code(value: Any) -> str:
    text = str(value or "").strip()
    if len(text) == 6 and text.isascii() and text.isdigit():
        return text
    for pattern in CODE_PATTERNS:
        match = pattern.fullmatch(text)
        if match:
            return match.group("code")
    return ""


def sanitize_text(value: Any, *, max_chars: int = MAX_TEXT_FIELD_CHARS) -> str:
    text = " ".join(str(value or "").split())
    text = "".join(ch for ch in text if ch.isprintable())
    return text[:max_chars]


def _to_float(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if isfinite(parsed) else None


def _cfg_float(runtime_cfg: dict[str, Any] | None, key: str, default: float) -> float:
    if not isinstance(runtime_cfg, dict):
        return default
    value = _to_float(runtime_cfg.get(key))
    return value if value is not None and value > 0 else default


def _pct_change(now: float | None, before: float | None) -> float | None:
    if now is None or before is None or before <= 0:
        return None
    return round((now / before - 1.0) * 100.0, 2)


def _history_features(df: Any) -> dict[str, float | None]:
    if df is None or getattr(df, "empty", True):
        return {}
    close_col = None
    high_col = None
    for col in getattr(df, "columns", []):
        low = str(col).lower()
        if str(col) in {"收盘", "收盘价"} or low == "close":
            close_col = col
        if str(col) in {"最高", "最高价"} or low == "high":
            high_col = col
    if close_col is None:
        return {}
    closes = [value for raw in df[close_col] if (value := _to_float(raw)) is not None and value > 0]
    if not closes:
        return {}
    latest = closes[-1]
    out: dict[str, float | None] = {
        "pre5_pct": _pct_change(latest, closes[-6] if len(closes) >= 6 else None),
        "pre20_pct": _pct_change(latest, closes[-21] if len(closes) >= 21 else None),
        "pre40_pct": _pct_change(latest, closes[-41] if len(closes) >= 41 else None),
    }
    window40 = closes[-40:]
    lo, hi = min(window40), max(window40)
    out["pos40_pct"] = round((latest - lo) / (hi - lo) * 100.0, 2) if hi > lo else 100.0
    if high_col is not None:
        highs = [value for raw in df[high_col][-20:] if (value := _to_float(raw)) is not None and value > 0]
        out["drawdown20_pct"] = round((latest / max(highs) - 1.0) * 100.0, 2) if highs else None
    return out


def _empty_role_map() -> dict[str, list[dict[str, Any]]]:
    return {role: [] for role in ROLE_KEYS}


def _item_from_feature(feature: CandidateFeatures, role: str, reasons: list[str]) -> dict[str, Any]:
    return _role_item(feature, role, reasons, _limit_profile(feature))


def _role_item(
    feature: CandidateFeatures, role: str, reasons: list[str], profile: tuple[float, bool, float | None],
) -> dict[str, Any]:
    limit_pct, limit_up, normalized_change = profile
    features = {key: value for key in (
        "pre5_pct", "pre20_pct", "pre40_pct", "pos40_pct", "drawdown20_pct",
        "turnover_amount", "float_cap", "turnover_rate", "change_pct", "theme_rank", "theme_day_count",
    ) if (value := getattr(feature, key)) is not None}
    features["limit_pct"] = limit_pct
    features["limit_up"] = limit_up
    if normalized_change is not None:
        features["normalized_change_to_limit"] = normalized_change
    return {
        "code": feature.code,
        "name": sanitize_text(feature.name),
        "theme": sanitize_text(feature.theme),
        "role": role,
        "features": features,
        "reasons": [sanitize_text(r) for r in reasons[:MAX_REASON_ITEMS]],
        "source_branches": [sanitize_text(x) for x in feature.source_branches[:MAX_SOURCE_BRANCH_ITEMS]],
        "context_tags": [sanitize_text(x) for x in feature.context_tags[:MAX_REASON_ITEMS]],
    }


def _limit_profile(feature: CandidateFeatures, trade_date: date | None = None) -> tuple[float, bool, float | None]:
    limit_pct = get_price_limit_pct(feature.code, feature.name, trade_date)
    is_up = is_limit_up(feature.change_pct, feature.code, feature.name, trade_date=trade_date)
    normalized = None
    if feature.change_pct is not None and limit_pct > 0:
        normalized = round(feature.change_pct / limit_pct, 4)
    return limit_pct, is_up, normalized


def _is_20cm_capable(code: str) -> bool:
    return normalize_code(code).startswith(("30", "68", "4", "8", "92"))


def _has_late_stage_weakness(feature: CandidateFeatures) -> bool:
    if feature.change_pct is not None and feature.change_pct < 0:
        return True
    risk_terms = ("risk", "sell", "avoid", "weak", "大面", "亏钱", "卖点", "反派", "没买点")
    return any(any(term in str(tag).lower() for term in risk_terms) for tag in feature.context_tags)


def _has_theme_continuation(feature: CandidateFeatures) -> bool:
    if feature.theme_day_count is not None and feature.theme_day_count >= 2:
        return True
    state = feature.theme_state.lower()
    return state in {"mainline", "active", "rising", "hot", "主线", "发酵", "加强"}


def _assign_roles(feature: CandidateFeatures, demon_codes: set[str]) -> list[tuple[str, list[str]]]:
    return _roles_for_profile(feature, demon_codes, _limit_profile(feature))


def _roles_for_profile(
    feature: CandidateFeatures, demon_codes: set[str], profile: tuple[float, bool, float | None],
) -> list[tuple[str, list[str]]]:
    roles: list[tuple[str, list[str]]] = []
    pre20 = feature.pre20_pct
    pre40 = feature.pre40_pct
    pos40 = feature.pos40_pct
    turnover = feature.turnover_amount
    change = feature.change_pct
    _, limit_up, normalized_change = profile
    late_stage = (pre20 is not None and pre20 >= LATE_STAGE_PRE20_P90) or (pre40 is not None and pre40 >= LATE_STAGE_PRE40_P90)

    if late_stage and _has_late_stage_weakness(feature):
        roles.append(("avoid_late_stage", ["late_stage_pre_run", "same_day_weak_feedback"]))
    if turnover is not None and turnover >= FEATURE_TURNOVER_YI_MIN and pos40 is not None and pos40 >= FEATURE_POS40_MIN:
        roles.append(("capacity_core", ["high_turnover_mainline", "strong_40d_position"]))
    if pre20 is not None and FEATURE_PRE20_MIN <= pre20 <= FEATURE_PRE20_MAX and pos40 is not None and pos40 >= FEATURE_POS40_MIN:
        roles.append(("trend_anchor", ["main_trend_aligned", "not_extreme_pre20"]))
    has_elastic_context = (
        (pre20 is not None and pre20 >= FEATURE_PRE20_MIN)
        or limit_up
        or (pos40 is not None and pos40 >= FEATURE_POS40_MIN and _has_theme_continuation(feature))
    )
    if change is not None and change >= 5 and has_elastic_context:
        reasons = ["strong_daily_move", "limit_regime_context_available"]
        if limit_up:
            reasons.append("limit_up_confirmed")
        if normalized_change is not None:
            reasons.append("normalized_limit_progress")
        reasons.append("twenty_cm_capable" if _is_20cm_capable(feature.code) else "board_strength")
        roles.append(("elastic_leader", reasons))
    if pre20 is not None and pre20 < FEATURE_PRE20_MIN and pos40 is not None and pos40 >= 45 and _has_theme_continuation(feature):
        roles.append(("second_wave", ["lower_pre20", "recovering_position", "theme_continuation"]))
    if feature.context_tags:
        roles.append(("catalyst", ["report_context_signal"]))
    if feature.code in demon_codes:
        roles.append(("emotion_dragon", ["compatibility_demon_stock"]))
    return roles


def _context_tags(store: dict[str, Any], code: str, today: date) -> tuple[str, ...]:
    try:
        ctx = report_context_store.get_report_context_for_stock(store, code, today=today)
    except Exception:
        return ()
    tags: list[str] = []
    if ctx.get("selected_type"):
        tags.append(str(ctx["selected_type"]))
    selected = ctx.get("selected") if isinstance(ctx.get("selected"), dict) else {}
    for key in ("trade_style", "wyckoff_phase", "final_decision"):
        value = selected.get(key)
        if value:
            tags.append(str(value))
    return tuple(tags[:MAX_REASON_ITEMS])


def _theme_registry_lookup(logger: Any) -> dict[str, dict[str, Any]]:
    try:
        registry = theme_registry.load(logger=logger)
    except Exception:
        return {}
    themes = registry.get("themes", {}) if isinstance(registry, dict) else {}
    return themes if isinstance(themes, dict) else {}


def build_mainline_candidate_book(
    *,
    market_date: str,
    concepts: list[dict[str, Any]],
    demon_stocks: list[dict[str, Any]],
    spot_lookup: dict[str, dict[str, Any]],
    logger: Any,
    provider: Any,
    runtime_cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    history_budget_sec = _cfg_float(
        runtime_cfg,
        "EVENING_CANDIDATE_HISTORY_BUDGET_SEC",
        DEFAULT_HISTORY_ENRICHMENT_BUDGET_SEC,
    )
    history_deadline = time.monotonic() + history_budget_sec
    boards = theme_registry.review_boards(concepts)[:MAX_CONCEPTS_FOR_ROLE_BOOK]
    themes = _theme_registry_lookup(logger) if any(b.get("source") != INDUSTRY_FALLBACK_SOURCE for b in boards) else {}
    report_context = report_context_store.load_report_context()
    context_today = datetime.now(SGT).date()
    spot_lookup = spot_lookup or {}
    market_lookup = {
        code: row for key, row in spot_lookup.items()
        if isinstance(row, dict) and (code := normalize_code(row.get("code")) or normalize_code(key))
    }

    candidates: dict[str, CandidateFeatures] = {}
    source_by_code: dict[str, set[str]] = {}
    history_attempt_count = 0
    history_success_count = 0
    history_error_count = 0
    history_budget_exhausted = False
    today = date.fromisoformat(market_date)
    start = (today - timedelta(days=LOOKBACK_DAYS)).isoformat()

    for theme_rank, concept in enumerate(boards, start=1):
        gainers = concept.get("top_gainers")
        if not isinstance(gainers, (list, tuple)):
            continue
        # The board position still feeds Pool B. A summary leader has no concept membership or age.
        industry = concept.get("source") == INDUSTRY_FALLBACK_SOURCE
        branch = INDUSTRY_FALLBACK_SOURCE if industry else "concept_top_gainer"
        theme = "" if industry else sanitize_text(concept["name"])
        theme_meta = themes.get(theme, {}) if theme else {}
        state = sanitize_text(theme_meta.get("state") or "unknown")
        day_count = None if industry else int(theme_meta.get("total_day_count") or theme_meta.get("day_count") or 0)
        for stock in gainers[:MAX_STOCKS_PER_CONCEPT]:
            if not isinstance(stock, dict):
                continue
            code = normalize_code(stock.get("code"))
            if not is_a_share(code) or len(candidates) >= MAX_HISTORY_CODES:
                continue
            if code in candidates:
                source_by_code.setdefault(code, set()).add(branch)
                continue
            market_item = market_lookup.get(code, {})
            name = sanitize_text(stock.get("name") or market_item.get("name") or code)
            change_pct = _to_float(stock.get("change_pct"))
            if change_pct is None:
                change_pct = _to_float(market_item.get("change_pct"))
            hist = {}
            if time.monotonic() >= history_deadline:
                history_budget_exhausted = True
            if not history_budget_exhausted:
                history_attempt_count += 1
                try:
                    hist_result = provider.fetch_hist(code, start, market_date)
                    if getattr(hist_result, "ok", False):
                        hist = _history_features(hist_result.data)
                        if hist:
                            history_success_count += 1
                    else:
                        history_error_count += 1
                except Exception as exc:
                    history_error_count += 1
                    if logger:
                        logger.debug("mainline_candidate_book history unavailable code=%s err=%s", code, exc)
            candidates[code] = CandidateFeatures(
                code=code,
                name=name,
                theme=theme,
                pre5_pct=hist.get("pre5_pct"),
                pre20_pct=hist.get("pre20_pct"),
                pre40_pct=hist.get("pre40_pct"),
                pos40_pct=hist.get("pos40_pct"),
                drawdown20_pct=hist.get("drawdown20_pct"),
                turnover_amount=_to_float(market_item.get("turnover_amount")),
                float_cap=_to_float(market_item.get("float_cap")),
                turnover_rate=_to_float(market_item.get("turnover_rate")),
                change_pct=change_pct,
                theme_state=state,
                theme_rank=theme_rank,
                theme_day_count=day_count,
                source_branches=(branch,),
                context_tags=_context_tags(report_context, code, context_today),
            )
            source_by_code.setdefault(code, set()).add(branch)

    compatibility_demons: dict[str, dict[str, Any]] = {}
    for item in demon_stocks:
        if not isinstance(item, dict):
            continue
        code = normalize_code(item.get("code"))
        if not is_a_share(code):
            continue
        if code not in candidates:
            if len(candidates) >= MAX_HISTORY_CODES:
                continue
            market_item = market_lookup.get(code, {})
            candidates[code] = CandidateFeatures(
                code=code,
                name=sanitize_text(item.get("name") or market_item.get("name") or code),
                theme=sanitize_text(item.get("concept") or item.get("theme") or "情绪股"),
                turnover_amount=_to_float(market_item.get("turnover_amount")),
                float_cap=_to_float(market_item.get("float_cap")),
                turnover_rate=_to_float(market_item.get("turnover_rate")),
                change_pct=_to_float(market_item.get("change_pct")),
                context_tags=_context_tags(report_context, code, context_today),
            )
        source_by_code.setdefault(code, set()).add("demon_stocks")
        entry = compatibility_demons.setdefault(code, {
            "code": code,
            "name": sanitize_text(item.get("name")),
            "theme": sanitize_text(item.get("concept") or item.get("theme")),
            "role": "emotion_dragon",
            "reasons": ["compatibility_demon_stock"],
            "source_branches": [],
        })
        branches = [sanitize_text(value) for value in (item.get("source_branches") or [])[:MAX_SOURCE_BRANCH_ITEMS]]
        entry["source_branches"] = list(dict.fromkeys(entry["source_branches"] + branches))[:MAX_SOURCE_BRANCH_ITEMS]

    demon_codes = set(compatibility_demons)
    all_roles = _empty_role_map()
    theme_roles: dict[str, dict[str, Any]] = {}
    observe_only: list[dict[str, Any]] = []
    for feature in candidates.values():
        branches = tuple(sorted(source_by_code.get(feature.code, set()))) or feature.source_branches
        if branches != feature.source_branches:
            feature = replace(feature, source_branches=branches)
        if feature.theme and feature.theme not in theme_roles:
            theme_roles[feature.theme] = {
                "theme": feature.theme,
                "theme_state": feature.theme_state,
                "theme_rank": feature.theme_rank,
                "theme_day_count": feature.theme_day_count,
                "stocks": _empty_role_map(),
            }
        profile = _limit_profile(feature, today)
        assigned_roles = _roles_for_profile(feature, demon_codes, profile)
        if not assigned_roles:
            observe_only.append(_role_item(feature, "observe_only", ["weak_role_evidence", "not_promoted"], profile))
        for role, reasons in assigned_roles:
            item = _role_item(feature, role, reasons, profile)
            all_roles[role].append(item)
            if feature.theme:
                theme_roles[feature.theme]["stocks"][role].append(item)

    for role in ROLE_KEYS:
        all_roles[role] = all_roles[role][:MAX_PROMPT_ROLE_ITEMS]
    for entry in theme_roles.values():
        for role in ROLE_KEYS:
            entry["stocks"][role] = entry["stocks"][role][:MAX_PROMPT_ROLE_ITEMS]

    generated_at = datetime.now(SGT).isoformat(timespec=TIMESTAMP_TIMESPEC)
    book = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": generated_at,
        "market_date": market_date,
        "theme_roles": sorted(theme_roles.values(), key=lambda x: x.get("theme_rank") or 999),
        "all_stock_roles": all_roles,
        "compatibility": {"demon_stocks": list(compatibility_demons.values())[:MAX_PROMPT_ROLE_ITEMS]},
        "observe_only": observe_only[:12],
        "calibration": {"source": "historical_quantiles", "as_of": "2026-05-08"},
        "diagnostics": {
            "candidate_count": len(candidates),
            "market_snapshot_rows": len(market_lookup),
            "market_snapshot_source": "spot_lookup",
            "history_budget_sec": history_budget_sec,
            "history_attempt_count": history_attempt_count,
            "history_success_count": history_success_count,
            "history_error_count": history_error_count,
            "history_budget_exhausted": history_budget_exhausted,
            "demon_count": len(compatibility_demons),
            "observe_only_count": len(observe_only),
        },
    }
    if logger:
        role_counts = {role: len(items) for role, items in all_roles.items()}
        logger.info("mainline_candidate_book built candidates=%d roles=%s", len(candidates), role_counts)
    return book


def build_mainline_prompt_block(book: dict[str, Any]) -> str:
    if not isinstance(book, dict):
        return ""
    all_roles = book.get("all_stock_roles") if isinstance(book.get("all_stock_roles"), dict) else {}
    lines = ["【主线候选角色书】"]
    labels = {
        "capacity_core": "容量核心",
        "trend_anchor": "趋势中军",
        "elastic_leader": "弹性先锋",
        "second_wave": "二波/补涨",
        "catalyst": "催化驱动",
        "emotion_dragon": "情绪龙兼容",
        "avoid_late_stage": "高位末端回避",
        "observe_only": "观察/暂不主推",
    }
    emitted = 0
    for role in (*ROLE_KEYS, "observe_only"):
        items = book.get(role) if role == "observe_only" else all_roles.get(role)
        if not isinstance(items, list) or not items:
            continue
        lines.append(f"- {labels[role]}:")
        for item in items[:10]:
            code = normalize_code(item.get("code")) if isinstance(item, dict) else ""
            if not code:
                continue
            features = item.get("features") if isinstance(item.get("features"), dict) else {}
            parts = [
                f"pre20={features.get('pre20_pct', 'NA')}",
                f"pos40={features.get('pos40_pct', 'NA')}",
                f"成交额亿={features.get('turnover_amount', 'NA')}",
                f"limit_pct={features.get('limit_pct', 'NA')}",
                f"limit_up={features.get('limit_up', 'NA')}",
                f"涨幅/涨停={features.get('normalized_change_to_limit', 'NA')}",
            ]
            reason = "/".join(str(x) for x in (item.get("reasons") or [])[:MAX_REASON_ITEMS])
            label = "行业降级" if INDUSTRY_FALLBACK_SOURCE in (item.get("source_branches") or []) else item.get("theme")
            lines.append(f"  * {sanitize_text(item.get('name'))}({code}) {sanitize_text(label)} {' '.join(parts)} reason={sanitize_text(reason)}")
            emitted += 1
            if emitted >= MAX_PROMPT_ROLE_ITEMS:
                break
        if emitted >= MAX_PROMPT_ROLE_ITEMS:
            break
    return "\n".join(lines) if emitted else ""
