#!/usr/bin/env bash
# Thin wrapper — all orchestration (including Pool B update) is inside evening_review.py.
# Do NOT add Pool B triggers here.
set -euo pipefail

PROJECT_DIR="/opt/daily_stock_analysis"
PY_BIN="/opt/daily_stock_analysis/venv/bin/python3"
TARGET_SCRIPT="/opt/daily_stock_analysis/evening_review.py"
TIMEOUT_SEC="${EVENING_MAX_RUNTIME_SEC:-5400}"
QUALITY_GATE_MODE="${EVENING_QUALITY_GATE_MODE:-A}"

cd "$PROJECT_DIR"
exec /usr/bin/timeout --signal=TERM --kill-after=30s "$TIMEOUT_SEC" \
  "$PY_BIN" "$TARGET_SCRIPT" --quality-gate-mode "$QUALITY_GATE_MODE" "$@"
