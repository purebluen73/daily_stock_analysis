#!/usr/bin/env python3
"""Materialize the stock-analysis input from the latest evening review."""
from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from core.evening_stock_source import OUTPUT_PATH, latest_evening_review_path, write_evening_stock_source

SGT = ZoneInfo("Asia/Singapore")


def main() -> int:
    parser = argparse.ArgumentParser(description="Build evening-review stock analysis input.")
    parser.add_argument("--report-path", default="", help="Optional explicit evening_review JSON path.")
    parser.add_argument("--output", default=str(OUTPUT_PATH), help="Output JSON path.")
    args = parser.parse_args()

    explicit_report = bool(args.report_path)
    report_path = Path(args.report_path) if explicit_report else latest_evening_review_path()
    output_path = Path(args.output)
    expected_date = None if explicit_report else datetime.now(SGT).strftime("%Y-%m-%d")
    try:
        payload = write_evening_stock_source(
            report_path=report_path,
            output_path=output_path,
            expected_date=expected_date,
        )
    except ValueError as exc:
        print(f"readiness_error: {exc}")
        return 1

    print(f"TASK_RESULT_SOURCE={report_path}")
    print(f"TASK_RESULT_OUTPUT={output_path}")
    print(f"TASK_RESULT_COUNT={len(payload.get('codes') or [])}")
    print("TASK_RESULT_CODES=" + json.dumps(payload.get("codes") or [], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
