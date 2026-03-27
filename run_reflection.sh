#!/usr/bin/env bash
set -u

BASE_DIR="/opt/daily_stock_analysis"
PY_BIN="/opt/daily_stock_analysis/venv/bin/python3"
LOCK_FILE="${BASE_DIR}/.reflection.lock"
RUNNER_LOG="${BASE_DIR}/reflection_runner.log"
REFLECTION_LOG="${BASE_DIR}/reflection.log"
MQ_SYNC_LOG="${BASE_DIR}/mq_sync.log"
TARGET_SCRIPT="${BASE_DIR}/self_reflection.py"
MQ_SYNC_SCRIPT="${BASE_DIR}/mq_sync.py"
OUTER_TIMEOUT_SEC="${REFLECTION_OUTER_TIMEOUT_SEC:-${REFLECTION_MAX_RUNTIME_SEC:-5400}}"
ENRICH_TIMEOUT_SEC="${MQ_ENRICH_TIMEOUT_SEC:-1800}"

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

enrich_start_ts=$(date +%s)
enrich_rc=0
if [ -f "${MQ_SYNC_SCRIPT}" ]; then
  /usr/bin/timeout --signal=TERM --kill-after=30s "${ENRICH_TIMEOUT_SEC}" \
    "${PY_BIN}" "${MQ_SYNC_SCRIPT}" enrich >> "${MQ_SYNC_LOG}" 2>&1
  enrich_rc=$?
else
  enrich_rc=0
fi
enrich_end_ts=$(date +%s)
enrich_elapsed=$((enrich_end_ts - enrich_start_ts))
enrich_human=$(date "+%F %T %z")

if [ ! -f "${MQ_SYNC_SCRIPT}" ]; then
  echo "[${enrich_human}] ENRICH rc=0 reason=skip_no_script elapsed_s=${enrich_elapsed}" >> "${RUNNER_LOG}"
elif [ "${enrich_rc}" -eq 124 ]; then
  echo "[${enrich_human}] ENRICH rc=${enrich_rc} reason=timeout timeout_s=${ENRICH_TIMEOUT_SEC} elapsed_s=${enrich_elapsed}" >> "${RUNNER_LOG}"
elif [ "${enrich_rc}" -ne 0 ]; then
  echo "[${enrich_human}] ENRICH rc=${enrich_rc} reason=failed elapsed_s=${enrich_elapsed}" >> "${RUNNER_LOG}"
else
  echo "[${enrich_human}] ENRICH rc=0 elapsed_s=${enrich_elapsed}" >> "${RUNNER_LOG}"
fi

/usr/bin/timeout --signal=TERM --kill-after=30s "${OUTER_TIMEOUT_SEC}" \
  "${PY_BIN}" "${TARGET_SCRIPT}" >> "${REFLECTION_LOG}" 2>&1
rc=$?
end_ts=$(date +%s)
elapsed=$((end_ts - start_ts))
end_human=$(date "+%F %T %z")

if [ "${rc}" -eq 124 ]; then
  echo "[${end_human}] END rc=${rc} reason=outer_timeout timeout_s=${OUTER_TIMEOUT_SEC} elapsed_s=${elapsed} enrich_rc=${enrich_rc} enrich_elapsed_s=${enrich_elapsed}" >> "${RUNNER_LOG}"
else
  echo "[${end_human}] END rc=${rc} elapsed_s=${elapsed} enrich_rc=${enrich_rc} enrich_elapsed_s=${enrich_elapsed}" >> "${RUNNER_LOG}"
fi
exit ${rc}
