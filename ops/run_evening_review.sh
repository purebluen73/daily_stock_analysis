#!/usr/bin/env bash
set -euo pipefail

# Keep the manual trigger within the bot's existing timeout.
EVENING_MAX_RUNTIME_SEC="${EVENING_MAX_RUNTIME_SEC:-5400}" \
  exec "$(dirname "$0")/task_runner.sh" evening_review "$@"
