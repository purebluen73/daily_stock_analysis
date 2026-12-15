#!/usr/bin/env bash
set -euo pipefail

exec "$(dirname "$0")/ops/task_runner.sh" self_reflection "$@"
