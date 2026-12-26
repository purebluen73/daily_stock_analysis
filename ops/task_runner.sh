#!/usr/bin/env bash
# Unified shell wrapper for all daily_stock_analysis cron tasks.
#
# Usage:  ops/task_runner.sh <task_name> [extra_args...]
#
# Handles: task_name validation, cd, flock (per-task lock), timeout, runner log.
# Trading day guard is handled by task_runner.py (Python layer).
set -u

BASE_DIR="$(CDPATH= cd -- "${STOCK_BASE_DIR:-$(dirname "$0")/..}" && pwd -P)" || exit 1
cd "${BASE_DIR}" || exit 1
if [ -r /etc/daily-stock-analysis.env ]; then
  set -a
  . /etc/daily-stock-analysis.env
  set +a
fi
export STOCK_BASE_DIR="${BASE_DIR}"
PY_BIN="${PYTHON:-${BASE_DIR}/venv/bin/python3}"
if [ -z "${PYTHON:-}" ] && [ ! -x "${PY_BIN}" ]; then
  PY_BIN=python3
fi
RUNNER_SCRIPT="${BASE_DIR}/task_runner.py"
RUNNER_LOG="${BASE_DIR}/task_runner.log"

if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then
  exec "${PY_BIN}" "${RUNNER_SCRIPT}" --help
fi
TASK_NAME="${1:?Usage: task_runner.sh <task_name> [args...]}"
shift

# --- Validate task_name: only lowercase alphanumeric + underscore ---
if ! [[ "${TASK_NAME}" =~ ^[a-z][a-z0-9_]*$ ]]; then
  echo "[$(date '+%F %T %z')] REJECT reason=invalid_name" >> "${RUNNER_LOG}"
  exit 1
fi

# Per-task lock file.
LOCK_FILE="${BASE_DIR}/.${TASK_NAME}.lock"

# Timeout: check legacy per-task env vars first (backward compat with existing wrappers),
# then fall back to <TASK_NAME_UPPER>_MAX_RUNTIME_SEC, then default 5400.
# Legacy mapping preserves existing ops runbooks and cron env overrides.
case "${TASK_NAME}" in
  # evening_review has an in-run artifact check plus one retry. The default
  # outer window must leave room for the retry path; per-source fetches remain
  # bounded in evening_review.py.
  evening_review)   LEGACY_TIMEOUT="${EVENING_MAX_RUNTIME_SEC:-12600}" ;;
  review_boost)     LEGACY_TIMEOUT="${REVIEW_BOOST_MAX_RUNTIME_SEC:-}" ;;
  self_reflection)  LEGACY_TIMEOUT="${REFLECTION_OUTER_TIMEOUT_SEC:-${REFLECTION_MAX_RUNTIME_SEC:-}}" ;;
  mq_sync)          LEGACY_TIMEOUT="${MQ_PULL_TIMEOUT_SEC:-}" ;;
  mq_data_push)     LEGACY_TIMEOUT="${MQ_DATA_PUSH_TIMEOUT_SEC:-}" ;;
  # quant_herd wrapper hardcodes 1800s; preserve that default here.
  quant_herd)       LEGACY_TIMEOUT="${QUANT_HERD_MAX_RUNTIME_SEC:-1800}" ;;
  evolution_daemon) LEGACY_TIMEOUT="${EVOLUTION_MAX_RUNTIME_SEC:-51000}" ;;
  *)                LEGACY_TIMEOUT="" ;;
esac

if [ -n "${LEGACY_TIMEOUT}" ]; then
  TIMEOUT_SEC="${LEGACY_TIMEOUT}"
else
  TIMEOUT_ENV_KEY="$(echo "${TASK_NAME}" | tr '[:lower:]' '[:upper:]')_MAX_RUNTIME_SEC"
  TIMEOUT_SEC="${!TIMEOUT_ENV_KEY:-5400}"
fi

# Validate timeout is a positive integer. Most tasks cap at 21600s; the intraday
# daemon runs from 09:25 to the 15:00 close, so it gets a wider cap.
MAX_TIMEOUT_SEC=21600
if [ "${TASK_NAME}" = "evolution_daemon" ]; then
  MAX_TIMEOUT_SEC=54000
fi
if ! [[ "${TIMEOUT_SEC}" =~ ^[0-9]{1,5}$ ]] || (( 10#${TIMEOUT_SEC} < 60 || 10#${TIMEOUT_SEC} > MAX_TIMEOUT_SEC )); then
  echo "[$(date '+%F %T %z')] WARN task=${TASK_NAME} invalid_timeout=${TIMEOUT_SEC} using_default=5400" >> "${RUNNER_LOG}"
  TIMEOUT_SEC=5400
fi

start_ts=$(date +%s)
start_human=$(date "+%F %T %z")

echo "[${start_human}] START task=${TASK_NAME} pid=$$ timeout=${TIMEOUT_SEC}s" >> "${RUNNER_LOG}"

# The lock belongs to the open descriptor inherited from this shell.
exec 9>"${LOCK_FILE}" || exit 1
"${PY_BIN}" - <<'PY'
import fcntl
import sys

try:
    fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit(75)
PY
lock_rc=$?
if [ "${lock_rc}" -eq 75 ]; then
  echo "[${start_human}] SKIP task=${TASK_NAME} reason=lock_held" >> "${RUNNER_LOG}"
  exit 0
fi
if [ "${lock_rc}" -ne 0 ]; then
  echo "[${start_human}] END task=${TASK_NAME} rc=${lock_rc} reason=lock_failed" >> "${RUNNER_LOG}"
  exit "${lock_rc}"
fi

timeout_bin=timeout
if ! command -v timeout >/dev/null 2>&1; then
  timeout_bin=gtimeout
fi
"${timeout_bin}" --signal=TERM --kill-after=30s "${TIMEOUT_SEC}" \
  "${PY_BIN}" "${RUNNER_SCRIPT}" "${TASK_NAME}" "$@"
rc=$?

end_ts=$(date +%s)
elapsed=$((end_ts - start_ts))
end_human=$(date "+%F %T %z")

if [ "${rc}" -eq 124 ]; then
  echo "[${end_human}] END task=${TASK_NAME} rc=${rc} reason=timeout timeout_s=${TIMEOUT_SEC} elapsed_s=${elapsed}" >> "${RUNNER_LOG}"
else
  echo "[${end_human}] END task=${TASK_NAME} rc=${rc} elapsed_s=${elapsed}" >> "${RUNNER_LOG}"
fi

exit ${rc}
