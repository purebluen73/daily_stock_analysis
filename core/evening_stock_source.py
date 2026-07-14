"""Build the stock-analysis input from evening_review structured output."""

from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

SGT = ZoneInfo("Asia/Singapore")
BASE_DIR = Path(__file__).resolve().parent.parent
REPORTS_DIR = BASE_DIR / "reports" / "evening_review"
OUTPUT_PATH = BASE_DIR / "evening_review_stocks.json"

ROLE_PRIORITY = [
    "capacity_core",
    "trend_anchor",
    "elastic_leader",
    "second_wave",
    "catalyst",
    "emotion_dragon",
]
ROLE_LABELS = {
    "capacity_core": "容量核心",
    "trend_anchor": "趋势中军",
    "elastic_leader": "弹性先锋",
    "second_wave": "二波/补涨",
    "catalyst": "催化跟踪",
    "emotion_dragon": "情绪龙",
    "avoid_late_stage": "正文观察",
}


def normalize_code(value: Any) -> str:
    code = str(value or "").strip().lower()
    if code.startswith(("sh", "sz", "bj")):
        code = code[2:]
    return code if len(code) == 6 and code.isdigit() else ""


def _load_json(path: Path) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError(f"Evening review payload must be object: {path}")
    return data


def latest_evening_review_path(reports_dir: Path = REPORTS_DIR) -> Path:
    candidates = [p for p in reports_dir.glob("*.json") if p.name[:4].isdigit()]
    if not candidates:
        raise FileNotFoundError(f"No evening_review JSON found under {reports_dir}")
    return max(candidates, key=lambda p: p.stat().st_mtime)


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


def _mainline_book(report: dict[str, Any]) -> dict[str, Any]:
    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
    market_data = report.get("market_data") if isinstance(report.get("market_data"), dict) else {}
    book = market_data.get("mainline_candidate_book") or meta.get("mainline_candidate_book")
    return book if isinstance(book, dict) else {}


def _market_concepts(report: dict[str, Any], limit: int = 12) -> list[str]:
    market_data = report.get("market_data") if isinstance(report.get("market_data"), dict) else {}
    concepts = []
    for item in market_data.get("concepts", []) if isinstance(market_data.get("concepts"), list) else []:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        if name and name not in concepts:
            concepts.append(name)
    return concepts[:limit]


def _rotation_directions(report: dict[str, Any]) -> list[str]:
    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
    out = []
    for item in meta.get("rotation_candidates", []) if isinstance(meta.get("rotation_candidates"), list) else []:
        if not isinstance(item, dict):
            continue
        direction = str(item.get("direction") or "").strip()
        if direction and direction not in out:
            out.append(direction)
    return out


def _battle_plan(report: dict[str, Any], concepts: list[str]) -> str:
    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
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


def _stock_role_items(report: dict[str, Any]) -> list[dict[str, Any]]:
    """Legacy fallback: use candidate-book roles when final stock_roles is absent."""
    book = _mainline_book(report)
    all_roles = book.get("all_stock_roles") if isinstance(book.get("all_stock_roles"), dict) else {}
    items: list[dict[str, Any]] = []
    for role in ROLE_PRIORITY:
        role_items = all_roles.get(role)
        if not isinstance(role_items, list):
            continue
        for raw in role_items:
            if isinstance(raw, dict):
                item = dict(raw)
                item.setdefault("role", role)
                items.append(item)

    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
    for raw in meta.get("demon_stocks", []) if isinstance(meta.get("demon_stocks"), list) else []:
        if not isinstance(raw, dict):
            continue
        item = dict(raw)
        item.setdefault("role", "emotion_dragon")
        item.setdefault("theme", raw.get("concept"))
        item.setdefault("features", {})
        items.append(item)
    return items


def _stock_name(value: Any) -> str:
    return str(value or "").strip()


def _candidate_lookup(report: dict[str, Any]) -> tuple[dict[tuple[str, str], dict[str, Any]], dict[str, dict[str, Any]]]:
    """Build lookup from the large candidate book without expanding the analysis universe."""
    by_role_name: dict[tuple[str, str], dict[str, Any]] = {}
    by_name: dict[str, dict[str, Any]] = {}

    for item in _stock_role_items(report):
        name = _stock_name(item.get("name"))
        role = str(item.get("role") or "").strip()
        if not name:
            continue
        by_name.setdefault(name, item)
        if role:
            by_role_name.setdefault((role, name), item)
    return by_role_name, by_name


def _report_spot_name_lookup(report: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Resolve exact table-cell names from the report's own market snapshot."""
    market_data = report.get("market_data") if isinstance(report.get("market_data"), dict) else {}
    spot_data = market_data.get("spot_data") if isinstance(market_data.get("spot_data"), dict) else {}
    spot_lookup = spot_data.get("spot_lookup") if isinstance(spot_data.get("spot_lookup"), dict) else {}
    out: dict[str, dict[str, Any]] = {}
    for raw_code, raw in spot_lookup.items():
        row = raw if isinstance(raw, dict) else {}
        name = _stock_name(row.get("name") or row.get("名称"))
        code = normalize_code(row.get("code") or raw_code)
        if name and code:
            out.setdefault(name, {"code": code, "name": name})
    return out


def _article_table_cells(article: str) -> set[str]:
    cells: set[str] = set()
    for line in article.splitlines():
        stripped = line.strip()
        if not stripped.startswith("|"):
            continue
        for raw_cell in stripped.strip("|").split("|"):
            cell = raw_cell.strip().strip("*`").strip()
            if cell:
                cells.add(cell)
    return cells


def _merge_selected_role_item(raw: Any, role: str, lookup: dict[tuple[str, str], dict[str, Any]], by_name: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    """Resolve one final evening-review stock role into a code-bearing item."""
    if isinstance(raw, dict):
        item = dict(raw)
        name = _stock_name(item.get("name"))
    else:
        name = _stock_name(raw)
        item = {"name": name}

    if not name:
        return None

    matched = lookup.get((role, name)) or by_name.get(name) or {}
    merged = dict(matched)
    merged.update({k: v for k, v in item.items() if v not in (None, "", [], {})})
    merged.setdefault("name", name)
    merged["role"] = role
    if not merged.get("theme"):
        merged["theme"] = merged.get("concept")
    return merged


def _article_stock_items(
    report: dict[str, Any],
    candidate_by_name: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Extract every A-share stock name that appears in the visible article text."""
    article = str(report.get("article") or "")
    if not article.strip():
        return []

    lookup = dict(candidate_by_name)
    table_cells = _article_table_cells(article)
    for name, entry in _report_spot_name_lookup(report).items():
        if name in table_cells:
            lookup.setdefault(name, entry)
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    matches = []
    for name, entry in lookup.items():
        if not name or len(name) < 2:
            continue
        pos = article.find(name)
        if pos >= 0:
            matches.append((pos, -len(name), name, entry))
    matches.sort()

    for _, _, name, entry in matches:
        code = normalize_code(entry.get("code"))
        if not code or code in seen:
            continue
        seen.add(code)
        items.append({
            "code": code,
            "name": name,
            "role": "article_mention",
            "role_label": "正文提及",
            "theme": "晚间解盘正文",
        })

    return items


def _final_stock_role_items(report: dict[str, Any]) -> tuple[list[dict[str, Any]], bool]:
    """Use the final article stock mentions as the stock-analysis universe."""
    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
    lookup, by_name = _candidate_lookup(report)
    items: list[dict[str, Any]] = []
    article_items = _article_stock_items(report, by_name)
    if not article_items:
        return [], False

    for raw in article_items:
        role = str(raw.get("role") or "").strip()
        item = _merge_selected_role_item(raw, role, lookup, by_name)
        if item:
            items.append(item)

    return items, bool(items)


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
    concepts = _market_concepts(report)
    rotation_directions = _rotation_directions(report)

    code_order: list[str] = []
    stock_concepts: dict[str, str] = {}
    stock_roles: dict[str, dict[str, Any]] = {}
    role_seen: set[tuple[str, str]] = set()

    selected_items, has_final_roles = _final_stock_role_items(report)
    source_scope = "article_text_mentions" if has_final_roles else "candidate_book_fallback"
    if not selected_items and not has_final_roles:
        selected_items = _stock_role_items(report)

    unresolved_count = 0
    for item in selected_items:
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
        if code not in stock_roles:
            code_order.append(code)
            theme = str(item.get("theme") or item.get("concept") or "").strip()
            stock_roles[code] = {
                "code": code,
                "name": str(item.get("name") or "").strip(),
                "theme": theme,
                "role": role,
                "role_label": str(item.get("role_label") or ROLE_LABELS.get(role, role)),
                "features": item.get("features") if isinstance(item.get("features"), dict) else {},
                "reasons": item.get("reasons") if isinstance(item.get("reasons"), list) else [],
                "source_branches": item.get("source_branches") if isinstance(item.get("source_branches"), list) else [],
            }
            stock_concepts[code] = theme or ROLE_LABELS.get(role, role)
        else:
            existing = stock_roles[code]
            existing.setdefault("additional_roles", []).append(
                {
                    "role": role,
                    "role_label": str(item.get("role_label") or ROLE_LABELS.get(role, role)),
                    "theme": str(item.get("theme") or item.get("concept") or "").strip(),
                }
            )

    source_date = str(report.get("date") or "")
    return {
        "schema_version": 1,
        "source_type": "evening_review",
        "source_file": str(report_path),
        "source_date": source_date,
        "source_article": str(report.get("article") or ""),
        "generated_at": datetime.now(SGT).strftime("%Y-%m-%d %H:%M:%S"),
        "evening_review_generated_at": report.get("generated_at"),
        "codes": code_order,
        "source_concepts": concepts,
        "rotation_directions": rotation_directions,
        "market_sentiment": _battle_plan(report, concepts),
        "stock_concepts": stock_concepts,
        "stock_roles": stock_roles,
        "meta": {
            "title": (report.get("meta") or {}).get("title") if isinstance(report.get("meta"), dict) else None,
            "emotion": (report.get("meta") or {}).get("emotion") if isinstance(report.get("meta"), dict) else None,
            "emotion_phase": (report.get("meta") or {}).get("emotion_phase") if isinstance(report.get("meta"), dict) else None,
            "bias": (report.get("meta") or {}).get("bias") if isinstance(report.get("meta"), dict) else None,
            "position_pct": (report.get("meta") or {}).get("position_pct") if isinstance(report.get("meta"), dict) else None,
            "candidate_count": len(code_order),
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
