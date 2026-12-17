#!/usr/bin/env python3
"""Materialize the stock-analysis input from the latest evening review."""

from main_fusion import materialize_evening_source_cli as main


if __name__ == "__main__":
    raise SystemExit(main())
