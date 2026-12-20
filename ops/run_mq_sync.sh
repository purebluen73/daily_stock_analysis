#!/usr/bin/env bash
set -euo pipefail
MQ_PULL_TIMEOUT_SEC="${MQ_PULL_TIMEOUT_SEC:-1800}" \
  exec "$(dirname "$0")/task_runner.sh" mq_sync "$@"
