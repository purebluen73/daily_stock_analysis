#!/usr/bin/env python3
"""Manual single-stock report entrypoint for the unified task runner."""

from main_fusion import run_single_stock_cli as main


if __name__ == "__main__":
    raise SystemExit(main())
