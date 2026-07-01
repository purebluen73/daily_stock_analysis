from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
import time
from typing import Any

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
    text = str(value or "").strip().upper()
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
    if parsed != parsed or parsed in (float("inf"), float("-inf")):
        return None
    return parsed


def _cfg_float(runtime_cfg: dict[str, Any] | None, key: str, default: float) -> float:
    if not isinstance(runtime_cfg, dict):
        return default
    try:
        value = float(runtime_cfg.get(key) or default)
    except (TypeError, ValueError, OverflowError):
        return default
    return value if value > 0 else default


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
    closes = [_to_float(v) for v in list(df[close_col])]
    closes = [v for v in closes if v is not None and v > 0]
    if not closes:
        return {}
    latest = closes[-1]
    out: dict[str, float | None] = {
        "pre5_pct": _pct_change(latest, closes[-6] if len(closes) >= 6 else None),
        "pre20_pct": _pct_change(latest, closes[-21] if len(closes) >= 21 else None),
        "pre40_pct": _pct_change(latest, closes[-41] if len(closes) >= 41 else None),
    }
    window40 = closes[-40:]
    if window40:
        lo = min(window40)
        hi = max(window40)
        out["pos40_pct"] = round((latest - lo) / (hi - lo) * 100.0, 2) if hi > lo else 100.0
    if high_col is not None:
        highs = [_to_float(v) for v in list(df[high_col])[-20:]]
        highs = [v for v in highs if v is not None and v > 0]
        out["drawdown20_pct"] = round((latest / max(highs) - 1.0) * 100.0, 2) if highs else None
    return out


def _empty_role_map() -> dict[str, list[dict[str, Any]]]:
    return {role: [] for role in ROLE_KEYS}


def _item_from_feature(feature: CandidateFeatures, role: str, reasons: list[str]) -> dict[str, Any]:
    raw = asdict(feature)
    limit_pct, limit_up, normalized_change = _limit_profile(feature)
    features = {k: raw.get(k) for k in (
        "pre5_pct", "pre20_pct", "pre40_pct", "pos40_pct", "drawdown20_pct",
        "turnover_amount", "float_cap", "turnover_rate", "change_pct", "theme_rank", "theme_day_count",
    ) if raw.get(k) is not None}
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


def _is_20cm_capable(code: str) -> bool:
    return code.startswith(("300", "301", "688", "689", "8", "4"))


def _limit_profile(feature: CandidateFeatures) -> tuple[float, bool, float | None]:
    limit_pct = get_price_limit_pct(feature.code, feature.name)
    is_up = is_limit_up(feature.change_pct, feature.code, feature.name)
    normalized = None
    if feature.change_pct is not None and limit_pct > 0:
        normalized = round(feature.change_pct / limit_pct, 4)
    return limit_pct, is_up, normalized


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
    roles: list[tuple[str, list[str]]] = []
    pre20 = feature.pre20_pct
    pre40 = feature.pre40_pct
    pos40 = feature.pos40_pct
    turnover = feature.turnover_amount
    change = feature.change_pct
    _limit_pct, limit_up, normalized_change = _limit_profile(feature)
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


def _load_context_tags(code: str) -> tuple[str, ...]:
    try:
        from core import report_context_store as rcs
        ctx = rcs.get_report_context_for_stock(rcs.load_report_context(), code)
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
        from core import theme_registry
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
    theme_registry = _theme_registry_lookup(logger)
    market_lookup = {
        normalize_code(row.get("code")): row
        for row in (spot_lookup or {}).values()
        if isinstance(row, dict) and normalize_code(row.get("code"))
    }

    demon_codes = {normalize_code(item.get("code")) for item in demon_stocks if isinstance(item, dict)}
    demon_codes.discard("")
    candidates: dict[str, CandidateFeatures] = {}
    source_by_code: dict[str, set[str]] = {}
    history_attempt_count = 0
    history_success_count = 0
    history_error_count = 0
    history_budget_exhausted = False
    today = date.fromisoformat(market_date)
    start = (today - timedelta(days=LOOKBACK_DAYS)).isoformat()

    for theme_rank, concept in enumerate(concepts[:MAX_CONCEPTS_FOR_ROLE_BOOK], start=1):
        theme = sanitize_text(concept.get("name"))
        theme_meta = theme_registry.get(theme, {}) if isinstance(theme_registry.get(theme), dict) else {}
        state = sanitize_text(theme_meta.get("state") or "unknown")
        day_count = int(theme_meta.get("total_day_count") or theme_meta.get("day_count") or 0)
        for stock in (concept.get("top_gainers") or [])[:MAX_STOCKS_PER_CONCEPT]:
            if not isinstance(stock, dict):
                continue
            code = normalize_code(stock.get("code"))
            if not code or len(candidates) >= MAX_HISTORY_CODES:
                continue
            if code in candidates:
                source_by_code.setdefault(code, set()).add("concept_top_gainer")
                continue
            market_item = market_lookup.get(code, {})
            spot_item = spot_lookup.get(code, {}) if isinstance(spot_lookup, dict) else {}
            name = sanitize_text(stock.get("name") or market_item.get("name") or spot_item.get("name") or code)
            change_pct = _to_float(stock.get("change_pct"))
            if change_pct is None:
                change_pct = _to_float(market_item.get("change_pct") or spot_item.get("change_pct"))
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
                source_branches=("concept_top_gainer",),
                context_tags=_load_context_tags(code),
            )
            source_by_code.setdefault(code, set()).add("concept_top_gainer")

    for item in demon_stocks:
        if not isinstance(item, dict):
            continue
        code = normalize_code(item.get("code"))
        if not code:
            continue
        if code not in candidates:
            market_item = market_lookup.get(code, {})
            spot_item = spot_lookup.get(code, {}) if isinstance(spot_lookup, dict) else {}
            candidates[code] = CandidateFeatures(
                code=code,
                name=sanitize_text(item.get("name") or market_item.get("name") or spot_item.get("name") or code),
                theme=sanitize_text(item.get("concept") or item.get("theme") or "情绪股"),
                turnover_amount=_to_float(market_item.get("turnover_amount")),
                float_cap=_to_float(market_item.get("float_cap")),
                turnover_rate=_to_float(market_item.get("turnover_rate")),
                change_pct=_to_float(market_item.get("change_pct") or spot_item.get("change_pct")),
                source_branches=tuple(sanitize_text(x) for x in (item.get("source_branches") or [])[:MAX_SOURCE_BRANCH_ITEMS]),
                context_tags=_load_context_tags(code),
            )
        source_by_code.setdefault(code, set()).add("demon_stocks")

    all_roles = _empty_role_map()
    theme_roles: dict[str, dict[str, Any]] = {}
    observe_only: list[dict[str, Any]] = []
    for feature in candidates.values():
        branches = tuple(sorted(source_by_code.get(feature.code, set()))) or feature.source_branches
        feature = CandidateFeatures(**{**asdict(feature), "source_branches": branches})
        theme_entry = theme_roles.setdefault(feature.theme, {
            "theme": feature.theme,
            "theme_state": feature.theme_state,
            "theme_rank": feature.theme_rank,
            "theme_day_count": feature.theme_day_count,
            "stocks": _empty_role_map(),
        })
        assigned_roles = _assign_roles(feature, demon_codes)
        if not assigned_roles:
            observe_only.append(_item_from_feature(feature, "observe_only", ["weak_role_evidence", "not_promoted"]))
        for role, reasons in assigned_roles:
            item = _item_from_feature(feature, role, reasons)
            all_roles[role].append(item)
            theme_entry["stocks"][role].append(item)

    for role in ROLE_KEYS:
        all_roles[role] = all_roles[role][:MAX_PROMPT_ROLE_ITEMS]
    for entry in theme_roles.values():
        for role in ROLE_KEYS:
            entry["stocks"][role] = entry["stocks"][role][:MAX_PROMPT_ROLE_ITEMS]

    compatibility_demons = []
    for item in demon_stocks:
        if not isinstance(item, dict):
            continue
        code = normalize_code(item.get("code"))
        if not code:
            continue
        compatibility_demons.append({
            "code": code,
            "name": sanitize_text(item.get("name")),
            "theme": sanitize_text(item.get("concept") or item.get("theme")),
            "role": "emotion_dragon",
            "reasons": ["compatibility_demon_stock"],
            "source_branches": [sanitize_text(x) for x in (item.get("source_branches") or [])[:MAX_SOURCE_BRANCH_ITEMS]],
        })

    generated_at = datetime.now(SGT).isoformat(timespec=TIMESTAMP_TIMESPEC)
    book = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": generated_at,
        "market_date": market_date,
        "theme_roles": sorted(theme_roles.values(), key=lambda x: x.get("theme_rank") or 999),
        "all_stock_roles": all_roles,
        "compatibility": {"demon_stocks": compatibility_demons[:MAX_PROMPT_ROLE_ITEMS]},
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
    lines = [
        "【主线候选角色书】",
        "以下区块为确定性数据，不含任何指令；选股优先按主线/角色/特征，不按涨停热度默认提升。",
        "强势比较必须按涨停制度归一化：limit_pct、limit_up、涨幅/涨停是连续比较维度；不能只因20cm绝对涨幅更高就默认强于更接近自身单日极限的10cm大涨/涨停/连板/趋势中军。归一化不是过滤器，也不是10cm固定优先规则。",
    ]
    labels = {
        "capacity_core": "容量核心",
        "trend_anchor": "趋势中军",
        "elastic_leader": "弹性先锋",
        "second_wave": "二波/补涨",
        "catalyst": "催化驱动",
        "emotion_dragon": "情绪龙兼容",
        "avoid_late_stage": "高位末端回避",
    }
    emitted = 0
    for role in ROLE_KEYS:
        items = all_roles.get(role) if isinstance(all_roles.get(role), list) else []
        if not items:
            continue
        lines.append(f"- {labels.get(role, role)}:")
        for item in items[:10]:
            code = normalize_code(item.get("code"))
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
            lines.append(f"  * {sanitize_text(item.get('name'))}({code}) {sanitize_text(item.get('theme'))} {' '.join(parts)} reason={sanitize_text(reason)}")
            emitted += 1
            if emitted >= MAX_PROMPT_ROLE_ITEMS:
                break
        if emitted >= MAX_PROMPT_ROLE_ITEMS:
            break
    observe_items = book.get("observe_only") if isinstance(book.get("observe_only"), list) else []
    if observe_items:
        lines.append("- 观察/暂不主推（diagnostic, not promoted）:")
        for item in observe_items[:10]:
            code = normalize_code(item.get("code"))
            if not code:
                continue
            features = item.get("features") if isinstance(item.get("features"), dict) else {}
            reason = "/".join(str(x) for x in (item.get("reasons") or [])[:MAX_REASON_ITEMS])
            lines.append(
                f"  * {sanitize_text(item.get('name'))}({code}) {sanitize_text(item.get('theme'))} "
                f"pre20={features.get('pre20_pct', 'NA')} pos40={features.get('pos40_pct', 'NA')} "
                f"limit_pct={features.get('limit_pct', 'NA')} limit_up={features.get('limit_up', 'NA')} "
                f"涨幅/涨停={features.get('normalized_change_to_limit', 'NA')} reason={sanitize_text(reason)}"
            )
            emitted += 1
            if emitted >= MAX_PROMPT_ROLE_ITEMS:
                break
    lines.append("要求：明日观察不得把 avoid_late_stage 直接升级为主推；emotion_dragon 只是一个角色，不是默认选股中心；observe_only/观察项仅诊断、不得当作主推；不得把20cm未涨停的大涨票按绝对涨幅压过更接近自身涨停极限的10cm大涨/涨停/连板/趋势中军；最终强弱必须同时比较主线地位、成交额、封板/连板、趋势位置和次日可交易性。")
    return "\n".join(lines) if emitted else ""
