#!/usr/bin/env bash
set -euo pipefail

REVIEW_BOOST_MAX_RUNTIME_SEC="${REVIEW_BOOST_MAX_RUNTIME_SEC:-3600}" \
  exec "$(dirname "$0")/task_runner.sh" review_boost "$@"
