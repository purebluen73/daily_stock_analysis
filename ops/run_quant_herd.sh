#!/bin/bash
set -euo pipefail

SCRIPT_DIR="/opt/daily_stock_analysis"
LOG_FILE="$SCRIPT_DIR/quant_herd.log"
TIMEOUT_SEC=1800

echo "[$(date '+%Y-%m-%d %H:%M:%S')] run_quant_herd.sh START" >> "$LOG_FILE"
START_TS=$(date +%s)

cd "$SCRIPT_DIR"
export PYTHONPATH="$SCRIPT_DIR${PYTHONPATH:+:$PYTHONPATH}"
set +e
timeout "$TIMEOUT_SEC" "$SCRIPT_DIR/venv/bin/python3" scripts/quant_herd_daily.py >> "$LOG_FILE" 2>&1
RC=$?
set -e

END_TS=$(date +%s)
ELAPSED=$((END_TS - START_TS))

if [ "$RC" -eq 124 ]; then
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] run_quant_herd.sh TIMEOUT after ${ELAPSED}s" >> "$LOG_FILE"
elif [ "$RC" -ne 0 ]; then
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] run_quant_herd.sh FAILED rc=$RC elapsed=${ELAPSED}s" >> "$LOG_FILE"
else
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] run_quant_herd.sh END rc=$RC elapsed=${ELAPSED}s" >> "$LOG_FILE"
fi

exit $RC
