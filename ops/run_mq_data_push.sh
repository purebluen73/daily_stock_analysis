#!/usr/bin/env bash
set -euo pipefail
MQ_DATA_PUSH_TIMEOUT_SEC="${MQ_DATA_PUSH_TIMEOUT_SEC:-1200}" \
  exec "$(dirname "$0")/task_runner.sh" mq_data_push "$@"
