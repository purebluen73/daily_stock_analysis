"""Build the stock-analysis input from evening_review structured output."""

from __future__ import annotations

import json
import os
import tempfile
from datetime import date, datetime
from pathlib import Path
from typing import Any

from core.daemon_pit import observation_second
from core.evening_candidate_book import normalize_code
from core.evening_candidate_params import PROMOTED_ROLE_KEYS
from core.evening_stock_policy import (
    BuyPolicy, EXPLICIT_AVOIDANCE, STOCK_CELL_SEPARATORS, STOCK_CODE,
    article_blocks, article_buy_policy, plain_text, restricts_buying,
)
from core.risk_control import _unique_json_object
from core.run_quality import DEFENSE_FIELDS, is_defensive
from core.stock_lists import StockList, parse_stock_list, stock_code
from core.theme_labels import INDUSTRY_FALLBACK_SOURCE, is_pseudo_theme
from core.trading_calendar import MARKET_TZ
from self_reflection import lock_data_directory

BASE_DIR = Path(os.environ.get("STOCK_BASE_DIR") or Path(__file__).resolve().parent.parent)
REPORTS_DIR = BASE_DIR / "reports" / "evening_review"
OUTPUT_PATH = BASE_DIR / "evening_review_stocks.json"

ROLE_LABELS = {
    "capacity_core": "容量核心",
    "trend_anchor": "趋势中军",
    "elastic_leader": "弹性先锋",
    "second_wave": "二波/补涨",
    "catalyst": "催化跟踪",
    "emotion_dragon": "情绪龙",
    "avoid_late_stage": "正文观察",
}


def _load_json(path: Path) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f, object_pairs_hook=_unique_json_object)
    if not isinstance(data, dict):
        raise ValueError(f"Evening review payload must be object: {path}")
    return data


def latest_evening_review_path(reports_dir: Path = REPORTS_DIR) -> Path:
    candidates = []
    for path in reports_dir.glob("*.json"):
        try:
            report_day = date.fromisoformat(path.stem[:10])
            if path.is_file():
                candidates.append((report_day, path.stat().st_mtime_ns, path))
        except ValueError:
            continue
        except FileNotFoundError:
            continue
    if not candidates:
        raise FileNotFoundError(f"No evening_review JSON found under {reports_dir}")
    return max(candidates)[2]


def _today_str() -> str:
    return datetime.now(MARKET_TZ).date().isoformat()


def _assert_source_date(report: dict[str, Any], report_path: Path, expected_date: str | None) -> None:
    if not expected_date:
        return
    source_date = str(report.get("date") or "").strip()
    if source_date != expected_date:
        raise ValueError(
            "evening_review source_date mismatch: "
            f"expected={expected_date} actual={source_date or 'UNKNOWN'} "
            f"source={report_path}; current evening review is not ready"
        )


def _mapping(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _rows(value: Any):
    if isinstance(value, list):
        yield from (row for row in value if isinstance(row, dict))


def _unique_names(value: Any, key: str) -> list[str]:
    return list(dict.fromkeys(name for row in _rows(value) if (name := _stock_name(row.get(key)))))


def _battle_plan(meta: dict[str, Any], concepts: list[str]) -> str:
    title = str(meta.get("title") or "晚间解盘").strip()
    emotion = str(meta.get("emotion") or "未知").strip()
    phase = str(meta.get("emotion_phase") or "未知").strip()
    bias = str(meta.get("bias") or "观望").strip()
    position = meta.get("position_pct")
    pos_text = f"{position}%" if position not in (None, "") else "未给出"
    concept_text = "、".join(concepts[:6]) if concepts else "暂无明确主线"
    return (
        f"晚间解盘：{title}；情绪={emotion}/{phase}；方向={bias}；"
        f"仓位建议={pos_text}；重点方向={concept_text}。"
    )


def _stock_role_items(market_data: dict, meta: dict) -> list[dict[str, Any]]:
    book = _mapping(market_data.get("mainline_candidate_book") or meta.get("mainline_candidate_book"))
    roles = _mapping(book.get("all_stock_roles"))
    return [
        {"role": role, **raw} for role in PROMOTED_ROLE_KEYS for raw in _rows(roles.get(role))
    ] + [
        {"role": "emotion_dragon", "theme": raw.get("concept"), **raw} for raw in _rows(meta.get("demon_stocks"))
    ]


def _stock_name(value: Any) -> str:
    return str(value or "").strip()


def _register_alias(names: dict[str, set[str]], name: object, code: str) -> None:
    if code and isinstance(name, str) and len(alias := plain_text(name)) >= 2:
        names.setdefault(alias, set()).add(code)


def evening_stock_codes(payload: dict[str, Any]) -> StockList:
    version = payload.get("schema_version", 1)
    if type(version) is not int or version != 1 or payload.get("source_type", "evening_review") != "evening_review":
        return StockList((), False)
    return parse_stock_list(payload.get("codes", []))


def evening_buy_policy(payload: dict[str, Any]) -> BuyPolicy:
    if not payload:
        return BuyPolicy()
    if not isinstance(payload, dict):
        return BuyPolicy(complete=False)
    if is_defensive(payload):
        return BuyPolicy(frozenset(evening_stock_codes(payload).codes), False)
    article = payload.get("source_article", "")
    saved = parse_stock_list(payload.get("no_buy_codes", []))
    complete = payload.get("no_buy_policy_complete", True) is True
    if (not isinstance(article, str) or not evening_stock_codes(payload).valid
            or (not article.strip() and payload.get("no_buy_policy_complete") is not True)):
        return BuyPolicy(frozenset(saved.codes), False)
    names: dict[str, set[str]] = {}
    for key, row in _mapping(payload.get("stock_roles")).items():
        _register_alias(names, _mapping(row).get("name"), stock_code(key))
    extra_aliases = payload.get("no_buy_aliases", {})
    if not isinstance(extra_aliases, dict):
        return BuyPolicy(frozenset(saved.codes), False)
    for name, values in extra_aliases.items():
        parsed_alias = parse_stock_list(values)
        if not isinstance(name, str) or len(plain_text(name)) < 2 or not parsed_alias.valid or not parsed_alias.codes:
            return BuyPolicy(frozenset(saved.codes), False)
        for code in parsed_alias.codes:
            _register_alias(names, name, code)
    parsed = article_buy_policy(article_blocks(article), names)
    return BuyPolicy(
        parsed.blocked.union(saved.codes),
        parsed.complete and saved.valid and complete,
    )


def evening_no_buy_codes(payload: dict[str, Any]) -> set[str]:
    policy = evening_buy_policy(payload)
    return set(policy.blocked if policy.complete else policy.blocked.union(parse_stock_list(payload.get("codes")).codes))


def _article_stock_items(
    article: str, market_data: dict, candidate_items: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], bool, BuyPolicy, dict[str, set[str]]]:
    """Resolve visible article names using the same report's book and spot snapshot."""
    if not article.strip():
        return [], False, BuyPolicy(), {}
    blocks = article_blocks(article)
    excluded = {block for block in blocks if block.kind in {"table_start", "table_row"}
                and EXPLICIT_AVOIDANCE.search(block.text)}
    visible_blocks = [block for block in blocks if block not in excluded]
    visible = "\n".join(block.text for block in visible_blocks)
    table_cells = {cell for block in visible_blocks for cell in block.stock_cells}
    table_names = {name.strip() for cell in table_cells for name in STOCK_CELL_SEPARATORS.split(cell)}
    excluded_cells = {cell for block in excluded for cell in block.stock_cells}
    needs_identities = any(restricts_buying(block.text) or not block.known_layout
                           or block.kind == "unsupported" for block in blocks)
    excluded_codes = {code for cell in excluded_cells for code in STOCK_CODE.findall(cell)}
    excluded_names = {
        EXPLICIT_AVOIDANCE.split(part, maxsplit=1)[0].split("(", 1)[0].split("（", 1)[0].strip(" *`：:")
        for cell in excluded_cells for part in STOCK_CELL_SEPARATORS.split(cell)
    }
    lookup: dict[str, dict] = {}
    names: dict[str, set[str]] = {}
    for item in candidate_items:
        name = _stock_name(item.get("name"))
        code = normalize_code(item.get("code"))
        _register_alias(names, name, code)
        if len(plain_text(name)) >= 2 and code:
            lookup.setdefault(name, item)
    stated_codes = set(STOCK_CODE.findall(visible))
    table_codes = {code for cell in table_cells for code in STOCK_CODE.findall(cell)}
    spot_lookup = _mapping(_mapping(market_data.get("spot_data")).get("spot_lookup"))
    for key, value in spot_lookup.items():
        row = _mapping(value)
        name = _stock_name(row.get("name") or row.get("名称"))
        plain_name = plain_text(name)
        code = normalize_code(row.get("code") or key)
        if needs_identities:
            _register_alias(names, plain_name, code)
        if plain_name and code and plain_name in excluded_names:
            excluded_codes.add(code)
        if plain_name and code and (plain_name in table_names or code in table_codes):
            lookup.setdefault(name, {"name": name, "code": code})
    matches = []
    excluded_codes.update(
        normalize_code(entry.get("code")) for name, entry in lookup.items() if plain_text(name) in excluded_names
    )
    for name, entry in lookup.items():
        code = normalize_code(entry.get("code"))
        if code in excluded_codes:
            continue
        pos = visible.find(plain_text(name))
        if pos < 0 and code in stated_codes:
            pos = visible.find(code)
        if pos >= 0:
            matches.append((pos, -len(name), name, entry))
    items = [
        {**entry, "name": name, "role": "article_mention", "role_label": "正文提及"}
        for _, _, name, entry in sorted(matches)
    ]
    policy = article_buy_policy(blocks, names)
    policy = BuyPolicy(policy.blocked | excluded_codes, policy.complete)
    restricted_aliases = {name: bound for name, codes in names.items() if (bound := codes & policy.blocked)}
    return items, bool(items or excluded_cells or policy.blocked or not policy.complete), policy, restricted_aliases


def build_evening_stock_source(
    report_path: Path | None = None,
    expected_date: str | None = None,
) -> dict[str, Any]:
    auto_latest = report_path is None
    report_path = report_path or latest_evening_review_path()
    report = _load_json(report_path)
    if expected_date is None and auto_latest:
        expected_date = _today_str()
    _assert_source_date(report, report_path, expected_date)
    meta = _mapping(report.get("meta"))
    market_data = _mapping(report.get("market_data"))
    defensive = is_defensive(report)
    if defensive:
        meta = {**meta, "position_pct": 0, "bias": "观望"}
    raw_article = report.get("article", "")
    article = raw_article if isinstance(raw_article, str) else ""
    # A mention identifies a stock. Only a same-report board or its role book
    # can establish membership. Industry summaries and model guesses cannot.
    boards = [
        row for row in _rows(market_data.get("concepts"))
        if row.get("source") != INDUSTRY_FALLBACK_SOURCE and not is_pseudo_theme(row.get("name"))
    ]
    concepts = _unique_names(boards, "name")
    membership = {}
    for board in boards:
        board_name = _stock_name(board.get("name"))
        for stock in _rows(board.get("top_gainers")):
            if (code := normalize_code(stock.get("code"))) and board_name:
                membership.setdefault(code, board_name)

    stock_concepts: dict[str, str] = {}
    stock_roles: dict[str, dict[str, Any]] = {}
    role_seen: set[tuple[str, str]] = set()

    candidate_items = _stock_role_items(market_data, meta)
    for item in candidate_items:
        theme = _stock_name(item.get("theme"))
        if theme in concepts and item.get("role") != "emotion_dragon" and (code := normalize_code(item.get("code"))):
            membership.setdefault(code, theme)
    concepts = concepts[:12]
    article_items, article_selected, policy, restricted_aliases = _article_stock_items(article, market_data, candidate_items)
    policy_complete = not defensive and policy.complete and isinstance(raw_article, str)
    source_scope = "article_text_mentions" if article_selected else "candidate_book_fallback"

    unresolved_count = 0
    for item in article_items if article_selected else candidate_items:
        code = normalize_code(item.get("code"))
        if not code:
            unresolved_count += 1
            continue
        role = str(item.get("role") or "").strip()
        if role == "avoid_late_stage" and source_scope != "article_text_mentions":
            continue
        key = (code, role)
        if key in role_seen:
            continue
        role_seen.add(key)
        theme = membership.get(code, "")
        role_label = str(item.get("role_label") or ROLE_LABELS.get(role, role))
        if code not in stock_roles:
            stock_roles[code] = {
                "code": code,
                "name": _stock_name(item.get("name")),
                "theme": theme,
                "role": role,
                "role_label": role_label,
                "features": _mapping(item.get("features")),
                "reasons": item.get("reasons") if isinstance(item.get("reasons"), list) else [],
                "source_branches": item.get("source_branches") if isinstance(item.get("source_branches"), list) else [],
            }
            if theme:
                stock_concepts[code] = theme
        else:
            stock_roles[code].setdefault("additional_roles", []).append(
                {"role": role, "role_label": role_label, "theme": theme}
            )

    # Names already present in the candidate rows can be reconstructed on read.
    for code, row in stock_roles.items():
        if (alias_codes := restricted_aliases.get(plain_text(row["name"]))) is not None:
            alias_codes.discard(code)
    extra_aliases = {name: sorted(codes) for name, codes in restricted_aliases.items() if codes}
    source_date = str(report.get("date") or "")
    return {
        **(DEFENSE_FIELDS if defensive else {}),
        "schema_version": 1,
        "source_type": "evening_review",
        "source_file": str(report_path),
        "source_date": source_date,
        "source_article": article,
        "generated_at": datetime.now(MARKET_TZ).isoformat(timespec="microseconds"),
        "evening_review_generated_at": report.get("generated_at"),
        "codes": list(stock_roles),
        "no_buy_codes": sorted(policy.blocked if policy_complete else policy.blocked.union(stock_roles)),
        "no_buy_policy_complete": policy_complete,
        **({"no_buy_aliases": extra_aliases} if extra_aliases else {}),
        "source_concepts": concepts,
        "rotation_directions": [name for name in _unique_names(meta.get("rotation_candidates"), "direction")
                                if not is_pseudo_theme(name)],
        "market_sentiment": _battle_plan(meta, concepts),
        "stock_concepts": stock_concepts,
        "stock_roles": stock_roles,
        "meta": {
            **{key: meta.get(key) for key in ("title", "emotion", "emotion_phase", "bias", "position_pct")},
            "candidate_count": len(stock_roles),
            "candidate_scope": source_scope,
            "unresolved_selected_count": unresolved_count,
        },
    }


def write_evening_stock_source(
    report_path: Path | None = None,
    output_path: Path = OUTPUT_PATH,
    expected_date: str | None = None,
) -> dict[str, Any]:
    payload = build_evening_stock_source(report_path, expected_date=expected_date)
    with lock_data_directory(output_path.parent):
        try:
            previous = _load_json(output_path)
        except (OSError, ValueError, RecursionError):
            previous = {}
        # The version key is the materialized content. Keep its first visibility clock on retry.
        if (observation_second(previous.get("generated_at")) is not None
                and {key: value for key, value in previous.items() if key != "generated_at"}
                == {key: value for key, value in payload.items() if key != "generated_at"}):
            return previous
        payload["generated_at"] = datetime.now(MARKET_TZ).isoformat(timespec="microseconds")
        fd, tmp_path = tempfile.mkstemp(prefix=f".{output_path.name}.", suffix=".tmp", dir=str(output_path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, output_path)
        except Exception:
            try:
                os.remove(tmp_path)
            except Exception:
                pass
            raise
    return payload
