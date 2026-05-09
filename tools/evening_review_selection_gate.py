#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import statistics
import sys
from pathlib import Path
from typing import Any

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from core.evening_candidate_book import normalize_code
from core.evening_candidate_params import (
    FEATURE_POS40_MIN,
    FEATURE_PRE20_MAX,
    FEATURE_PRE20_MIN,
    FEATURE_TURNOVER_YI_MIN,
    MIN_FEATURE_ROWS,
    NON_EMOTION_PRIMARY_SHARE_MIN,
    ROLE_KEYS,
    ROLE_MAX_BUCKET_SHARE,
    ROLE_MIN_EFFECTIVE_PRIMARY_ROLES,
)

PROMOTED_ROLES = tuple(role for role in ROLE_KEYS if role != "avoid_late_stage")


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _iter_role_items(book: dict[str, Any]):
    roles = book.get("all_stock_roles") if isinstance(book.get("all_stock_roles"), dict) else {}
    for role in ROLE_KEYS:
        items = roles.get(role) if isinstance(roles.get(role), list) else []
        for item in items:
            if isinstance(item, dict):
                yield role, item


def _median(values: list[float]) -> float | None:
    return round(statistics.median(values), 2) if values else None


def evaluate(report: dict[str, Any]) -> dict[str, Any]:
    market_data = report.get("market_data") if isinstance(report.get("market_data"), dict) else {}
    meta = report.get("meta") if isinstance(report.get("meta"), dict) else {}
    book = market_data.get("mainline_candidate_book") or meta.get("mainline_candidate_book")
    failures: list[str] = []
    diagnostics: dict[str, Any] = {}

    if not isinstance(book, dict):
        return {"passed": False, "failures": ["missing mainline_candidate_book"], "diagnostics": diagnostics}

    roles = book.get("all_stock_roles") if isinstance(book.get("all_stock_roles"), dict) else {}
    missing_roles = [role for role in ROLE_KEYS if role not in roles]
    if missing_roles:
        failures.append("missing roles: " + ",".join(missing_roles))

    codes: set[str] = set()
    promoted_counts: dict[str, int] = {}
    pre20: list[float] = []
    pos40: list[float] = []
    turnover: list[float] = []
    bad_codes = 0
    for role, item in _iter_role_items(book):
        code = normalize_code(item.get("code"))
        if not code:
            bad_codes += 1
            continue
        codes.add(code)
        if role in PROMOTED_ROLES:
            promoted_counts[role] = promoted_counts.get(role, 0) + 1
        features = item.get("features") if isinstance(item.get("features"), dict) else {}
        for key, target in (("pre20_pct", pre20), ("pos40_pct", pos40), ("turnover_amount", turnover)):
            value = features.get(key)
            if isinstance(value, (int, float)):
                target.append(float(value))

    diagnostics.update({
        "unique_codes": len(codes),
        "bad_code_items": bad_codes,
        "promoted_counts": promoted_counts,
        "pre20_median": _median(pre20),
        "pos40_median": _median(pos40),
        "turnover_median": _median(turnover),
        "feature_rows": {"pre20": len(pre20), "pos40": len(pos40), "turnover": len(turnover)},
    })

    if bad_codes:
        failures.append(f"invalid code items: {bad_codes}")
    if len(codes) < MIN_FEATURE_ROWS:
        failures.append(f"candidate sample too small: {len(codes)} < {MIN_FEATURE_ROWS}")
    if len(pre20) >= MIN_FEATURE_ROWS:
        med = statistics.median(pre20)
        if med < FEATURE_PRE20_MIN or med > FEATURE_PRE20_MAX:
            failures.append(f"pre20 median out of band: {med:.2f}")
    else:
        failures.append(f"pre20 feature rows too small: {len(pre20)} < {MIN_FEATURE_ROWS}")
    if len(pos40) >= MIN_FEATURE_ROWS:
        med = statistics.median(pos40)
        if med < FEATURE_POS40_MIN:
            failures.append(f"pos40 median too low: {med:.2f}")
    else:
        failures.append(f"pos40 feature rows too small: {len(pos40)} < {MIN_FEATURE_ROWS}")
    if len(turnover) >= MIN_FEATURE_ROWS:
        med = statistics.median(turnover)
        if med < FEATURE_TURNOVER_YI_MIN:
            failures.append(f"turnover median too low: {med:.2f}")
    else:
        failures.append(f"turnover feature rows too small: {len(turnover)} < {MIN_FEATURE_ROWS}")

    promoted_total = sum(promoted_counts.values())
    effective_roles = sum(1 for count in promoted_counts.values() if count > 0)
    max_share = max((count / promoted_total for count in promoted_counts.values()), default=0.0)
    non_emotion_share = (promoted_total - promoted_counts.get("emotion_dragon", 0)) / promoted_total if promoted_total else 0.0
    diagnostics["role_distribution"] = {
        "promoted_total": promoted_total,
        "effective_roles": effective_roles,
        "max_bucket_share": round(max_share, 4),
        "non_emotion_share": round(non_emotion_share, 4),
    }
    if effective_roles < ROLE_MIN_EFFECTIVE_PRIMARY_ROLES:
        failures.append(f"effective role count too low: {effective_roles} < {ROLE_MIN_EFFECTIVE_PRIMARY_ROLES}")
    if max_share > ROLE_MAX_BUCKET_SHARE:
        failures.append(f"role bucket concentration too high: {max_share:.2%}")
    if non_emotion_share < NON_EMOTION_PRIMARY_SHARE_MIN:
        failures.append(f"non-emotion role share too low: {non_emotion_share:.2%}")

    return {"passed": not failures, "failures": failures, "diagnostics": diagnostics}


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate evening review mainline candidate selection gates.")
    parser.add_argument("report", type=Path)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    result = evaluate(_load(args.report))
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        print("PASS" if result["passed"] else "FAIL")
        for failure in result["failures"]:
            print(f"- {failure}")
        print(json.dumps(result["diagnostics"], ensure_ascii=False, indent=2))
    return 0 if result["passed"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
