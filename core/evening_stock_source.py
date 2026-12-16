"""Build the stock-analysis input from evening_review structured output."""

from __future__ import annotations

import json
import os
import re
import tempfile
from datetime import date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from core.evening_candidate_book import normalize_code
from core.evening_candidate_params import PROMOTED_ROLE_KEYS
from core.theme_labels import INDUSTRY_FALLBACK_SOURCE, is_pseudo_theme

SGT = ZoneInfo("Asia/Singapore")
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
RE_STOCK_CODE = re.compile(r"(?<![0-9])[0-9]{6}(?![0-9])")
RE_EXPLICIT_AVOIDANCE = re.compile(r"(?:坚决|明确|直接|一律|退潮)\s*回避|回避[\s（(，、,：:]*不看")
RE_STOCK_CELL_SEPARATORS = re.compile(r"[、，,/／]")
STOCK_COLUMN_HEADERS = {"股票", "标的", "个股", "股票名称", "股票代码", "证券简称", "代码", "名称"}


def _load_json(path: Path) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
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
    return datetime.now(SGT).strftime("%Y-%m-%d")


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


def _article_table_cells(article: str) -> tuple[str, set[str], set[str]]:
    visible = []
    cells: set[str] = set()
    excluded: set[str] = set()
    stock_columns: tuple[int, ...] = ()
    for line in article.splitlines():
        stripped = line.strip()
        if "|" not in stripped:
            visible.append(line)
            stock_columns = ()
            continue
        row = [cell.strip().strip("*`").strip() for cell in stripped.strip("|").split("|")]
        columns = tuple(i for i, cell in enumerate(row) if cell in STOCK_COLUMN_HEADERS)
        if columns:
            stock_columns = columns
        indices = stock_columns or range(min(2, len(row)))
        stock_cells = (row[i] for i in indices if i < len(row) and row[i])
        if RE_EXPLICIT_AVOIDANCE.search(stripped.replace("*", "")):
            excluded.update(stock_cells)
            continue
        visible.append(line)
        cells.update(stock_cells)
    return "\n".join(visible), cells, excluded


def _article_stock_items(
    article: str, market_data: dict, candidate_items: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], bool]:
    """Resolve visible article names using the same report's book and spot snapshot."""
    if not article.strip():
        return [], False
    visible, table_cells, excluded_cells = _article_table_cells(article)
    excluded_codes = {code for cell in excluded_cells for code in RE_STOCK_CODE.findall(cell)}
    excluded_names = {
        RE_EXPLICIT_AVOIDANCE.split(part, maxsplit=1)[0].split("(", 1)[0].split("（", 1)[0].strip(" *`：:")
        for cell in excluded_cells for part in RE_STOCK_CELL_SEPARATORS.split(cell)
    }
    lookup: dict[str, dict] = {}
    for item in candidate_items:
        name = _stock_name(item.get("name"))
        if len(name) >= 2 and normalize_code(item.get("code")):
            lookup.setdefault(name, item)
    stated_codes = set(RE_STOCK_CODE.findall(visible))
    table_codes = {code for cell in table_cells for code in RE_STOCK_CODE.findall(cell)}
    spot_lookup = _mapping(_mapping(market_data.get("spot_data")).get("spot_lookup"))
    for key, value in spot_lookup.items():
        row = _mapping(value)
        name = _stock_name(row.get("name") or row.get("名称"))
        code = normalize_code(row.get("code") or key)
        if name and code and name in excluded_names:
            excluded_codes.add(code)
        if name and code and (name in table_cells or code in table_codes):
            lookup.setdefault(name, {"name": name, "code": code})
    matches = []
    excluded_codes.update(
        normalize_code(entry.get("code")) for name, entry in lookup.items() if name in excluded_names
    )
    for name, entry in lookup.items():
        code = normalize_code(entry.get("code"))
        if code in excluded_codes:
            continue
        pos = visible.find(name)
        if pos < 0 and code in stated_codes:
            pos = visible.find(code)
        if pos >= 0:
            matches.append((pos, -len(name), name, entry))
    items = [
        {**entry, "name": name, "role": "article_mention", "role_label": "正文提及"}
        for _, _, name, entry in sorted(matches)
    ]
    return items, bool(items or excluded_cells)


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
    article = str(report.get("article") or "")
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
    article_items, article_selected = _article_stock_items(article, market_data, candidate_items)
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

    source_date = str(report.get("date") or "")
    return {
        "schema_version": 1,
        "source_type": "evening_review",
        "source_file": str(report_path),
        "source_date": source_date,
        "source_article": article,
        "generated_at": datetime.now(SGT).strftime("%Y-%m-%d %H:%M:%S"),
        "evening_review_generated_at": report.get("generated_at"),
        "codes": list(stock_roles),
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
    output_path.parent.mkdir(parents=True, exist_ok=True)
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
