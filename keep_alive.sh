#!/bin/bash

# NOTE:
# - Primary runtime entry is systemd services (tg-bot.service / emergency-watcher.service).
# - This script is kept as a legacy fallback/recovery helper only.

BASE_DIR="$(CDPATH= cd -- "${STOCK_BASE_DIR:-$(dirname "$0")}" && pwd)" || exit 1
LOG_FILE="$BASE_DIR/keep_alive.log"
LOCK_FILE="$BASE_DIR/.keep_alive.lock"
PYTHON_BIN="$BASE_DIR/venv/bin/python3"
FORCE_RESTART_FILE="$BASE_DIR/.force_restart"

BOT_SCRIPT="tg_bot.py"
WATCHER_SCRIPT="emergency_watcher.py"

log() {
  echo "[$(date '+%F %T %z')] $1" >> "$LOG_FILE"
}

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  exit 0
fi

cd "$BASE_DIR" || exit 1

# 只匹配 python + 目标脚本 的真实进程，避免误伤 shell/grep/临时命令
list_script_pids() {
  ps -ww -eo pid=,args= | awk -v cmd="$PYTHON_BIN $BASE_DIR/$1" '
    { pid = $1; sub(/^[[:space:]]*[0-9]+[[:space:]]+/, "") }
    $0 == cmd || index($0, cmd " ") == 1 { print pid }
  '
}

ensure_single_or_none() {
  local script="$1"
  local name="$2"
  local pid pids=()
  while read -r pid; do
    pids+=("$pid")
  done < <(list_script_pids "$script")
  local count=${#pids[@]}

  if (( count > 1 )); then
    log "⚠️ $name 检测到 $count 个进程，执行清理: ${pids[*]}"
    for pid in "${pids[@]}"; do
      kill -9 "$pid" 2>/dev/null || true
    done
    sleep 1
    return 1
  fi

  if (( count == 0 )); then
    return 1
  fi

  return 0
}

start_proc() {
  local script="$1"
  local name="$2"
  local outlog="$3"
  nohup "$PYTHON_BIN" "$BASE_DIR/$script" 9>&- >> "$outlog" 2>&1 &
  local pid=$!
  sleep 1
  if ps -p "$pid" >/dev/null 2>&1; then
    log "✅ $name 已启动 (PID: $pid)"
  else
    log "❌ $name 启动失败"
  fi
}

if [[ -f "$FORCE_RESTART_FILE" ]]; then
  log "🚨 检测到 .force_restart，执行全量重启"
  rm -f "$FORCE_RESTART_FILE"
  for script in "$BOT_SCRIPT" "$WATCHER_SCRIPT"; do
    while read -r pid; do
      kill -9 "$pid" 2>/dev/null || true
    done < <(list_script_pids "$script")
  done
  sleep 1
fi

if ! ensure_single_or_none "$BOT_SCRIPT" "$BOT_SCRIPT"; then
  start_proc "$BOT_SCRIPT" "$BOT_SCRIPT" "$BASE_DIR/tg_bot.log"
fi

if ! ensure_single_or_none "$WATCHER_SCRIPT" "$WATCHER_SCRIPT"; then
  start_proc "$WATCHER_SCRIPT" "$WATCHER_SCRIPT" "$BASE_DIR/watcher.log"
fi
