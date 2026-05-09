#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from core.evening_candidate_book import normalize_code


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _codes_from_book(book: dict[str, Any]) -> set[str]:
    roles = book.get("all_stock_roles") if isinstance(book.get("all_stock_roles"), dict) else {}
    codes: set[str] = set()
    for items in roles.values():
        if not isinstance(items, list):
            continue
        for item in items:
            if isinstance(item, dict):
                code = normalize_code(item.get("code"))
                if code:
                    codes.add(code)
    return codes


def _codes_from_any(payload: Any) -> set[str]:
    codes: set[str] = set()
    if isinstance(payload, dict):
        code = normalize_code(payload.get("code"))
        if code:
            codes.add(code)
        for value in payload.values():
            codes |= _codes_from_any(value)
    elif isinstance(payload, list):
        for value in payload:
            codes |= _codes_from_any(value)
    elif isinstance(payload, str):
        code = normalize_code(payload)
        if code:
            codes.add(code)
    return codes


def evaluate(report: dict[str, Any], reference: dict[str, Any] | None = None) -> dict[str, Any]:
    market_data = report.get("market_data") if isinstance(report.get("market_data"), dict) else {}
    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
    book = market_data.get("mainline_candidate_book") or meta.get("mainline_candidate_book")
    candidate_codes = _codes_from_book(book) if isinstance(book, dict) else set()
    demon_codes = _codes_from_any(meta.get("demon_stocks"))
    reference_codes = _codes_from_any(reference or {})
    overlap = sorted(candidate_codes & reference_codes)
    return {
        "diagnostic_only": True,
        "candidate_count": len(candidate_codes),
        "demon_count": len(demon_codes),
        "reference_count": len(reference_codes),
        "overlap_count": len(overlap),
        "overlap_ratio_vs_candidates": round(len(overlap) / len(candidate_codes), 4) if candidate_codes else 0.0,
        "overlap_codes": overlap[:50],
        "note": "Exact stock overlap is diagnostic evidence only, not a pass/fail gate.",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Diagnostic-only comparison against an external Xingzhe stock set.")
    parser.add_argument("report", type=Path)
    parser.add_argument("--reference-json", type=Path, default=None)
    args = parser.parse_args()
    reference = _load(args.reference_json) if args.reference_json else None
    print(json.dumps(evaluate(_load(args.report), reference), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
