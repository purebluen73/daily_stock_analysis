#!/usr/bin/env bash
set -u

BASE_DIR="/opt/daily_stock_analysis"
PY_BIN="${BASE_DIR}/venv_mq310/bin/python"
if [ ! -x "${PY_BIN}" ]; then
  PY_BIN="${BASE_DIR}/venv/bin/python3"
fi
LOCK_FILE="${BASE_DIR}/.mq_sync_pull.lock"
RUNNER_LOG="${BASE_DIR}/mq_sync_runner.log"
MQ_SYNC_LOG="${BASE_DIR}/mq_sync.log"
TARGET_SCRIPT="${BASE_DIR}/mq_sync.py"
TIMEOUT_SEC="${MQ_PULL_TIMEOUT_SEC:-1800}"

start_ts=$(date +%s)
start_human=$(date "+%F %T %z")

echo "[${start_human}] START pid=$$" >> "${RUNNER_LOG}"

exec 9>"${LOCK_FILE}"
if ! flock -n 9; then
  echo "[${start_human}] SKIP reason=lock_held" >> "${RUNNER_LOG}"
  exit 0
fi

cd "${BASE_DIR}" || {
  echo "[${start_human}] END rc=1 reason=cd_failed" >> "${RUNNER_LOG}"
  exit 1
}

if [ ! -f "${TARGET_SCRIPT}" ]; then
  end_human=$(date "+%F %T %z")
  echo "[${end_human}] END rc=0 reason=skip_no_script" >> "${RUNNER_LOG}"
  exit 0
fi

/usr/bin/timeout --signal=TERM --kill-after=30s "${TIMEOUT_SEC}" \
  "${PY_BIN}" "${TARGET_SCRIPT}" pull >> "${MQ_SYNC_LOG}" 2>&1
rc=$?
end_ts=$(date +%s)
elapsed=$((end_ts - start_ts))
end_human=$(date "+%F %T %z")

if [ "${rc}" -eq 124 ]; then
  echo "[${end_human}] END rc=${rc} reason=timeout timeout_s=${TIMEOUT_SEC} elapsed_s=${elapsed}" >> "${RUNNER_LOG}"
else
  echo "[${end_human}] END rc=${rc} elapsed_s=${elapsed}" >> "${RUNNER_LOG}"
fi
exit ${rc}
