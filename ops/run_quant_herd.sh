#!/usr/bin/env bash
set -euo pipefail

QUANT_HERD_MAX_RUNTIME_SEC="${QUANT_HERD_MAX_RUNTIME_SEC:-1800}" \
  exec "$(dirname "$0")/task_runner.sh" quant_herd "$@"
