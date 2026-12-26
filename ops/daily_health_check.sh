#!/bin/bash
# Daily 4AM health check — kill hung 23:30 jobs, verify all modules
# Round 9: SIGTERM-first kill; fixed container name; sleep values documented

BASE_DIR="$(CDPATH= cd -- "${STOCK_BASE_DIR:-$(dirname "$0")/..}" && pwd -P)" || exit 1
PY_BIN="${BASE_DIR}/venv/bin/python3"
LOG="${BASE_DIR}/logs/health_check.log"
mkdir -p "${BASE_DIR}/logs" || exit 1

log() {
    local ts
    ts=$(date '+%Y-%m-%d %H:%M:%S')
    echo "[$ts] $*" | tee -a "$LOG"
}

log "=== Health check start ==="

# Match the exact interpreter and absolute script used by task_runner.py.
task_pids() {
    ps -ww -eo pid=,args= | awk -v cmd="$PY_BIN $BASE_DIR/$1" '
        { pid = $1; sub(/^[[:space:]]*[0-9]+[[:space:]]+/, "") }
        $0 == cmd || index($0, cmd " ") == 1 { print pid }
    '
}

# 1. Kill hung 23:30 processes (alive at 4AM = definitely stuck).
for script in main_fusion.py evening_stock_feed.py; do
    pids=$(task_pids "$script")

    if [ -n "$pids" ]; then
        log "TERM $script — matched pids: $pids"
        kill -TERM $pids 2>/dev/null || true
        sleep 3
        remaining=$(task_pids "$script")
        if [ -n "$remaining" ]; then
            log "KILL $script still alive after SIGTERM, forcing SIGKILL (pids: $remaining)"
            kill -9 $remaining 2>/dev/null || true
            sleep 1
        fi
        final=$(task_pids "$script")
        if [ -z "$final" ]; then
            log "OK $script terminated"
        else
            log "WARN $script still running after SIGKILL (pids: $final) — manual check required"
        fi
    else
        log "OK $script not running"
    fi
done

# 2. Check tg-bot.service
if ! systemctl is-active --quiet tg-bot.service; then
    log "RESTART tg-bot.service (was inactive)"
    systemctl restart tg-bot.service
    sleep 3
    if systemctl is-active --quiet tg-bot.service; then
        log "OK tg-bot.service restarted successfully"
    else
        log "FAIL tg-bot.service failed to restart — manual check required"
    fi
else
    log "OK tg-bot.service active"
fi

# 3. Check Docker cli-proxy-api and the configured HTTP listener.
probe_cliproxy() {
    local code
    if code=$(curl -s --max-time 2 -o /dev/null -w "%{http_code}" "$CLIPROXY_HEALTH_URL" 2>/dev/null); then
        printf '%s\n' "$code"
    else
        printf '000\n'
    fi
}

CLIPROXY_HEALTH_URL="${CLIPROXY_HEALTH_URL:-http://127.0.0.1:18317/v1/models}"
container_state=$(docker inspect --format '{{.State.Status}}' cli-proxy-api 2>/dev/null || echo "missing")
http_code=$(probe_cliproxy)

if [ "$container_state" = "running" ] && [ "$http_code" != "000" ]; then
    log "OK cli-proxy-api running, HTTP responding (code=$http_code)"
else
    log "RESTART cli-proxy-api (state=$container_state http=$http_code)"
    if [ "$container_state" = "missing" ]; then
        log "FAIL container cli-proxy-api not found — manual check required"
    else
        docker restart cli-proxy-api
        sleep 5
        new_state=$(docker inspect --format '{{.State.Status}}' cli-proxy-api 2>/dev/null || echo "missing")
        new_http=$(probe_cliproxy)
        if [ "$new_state" = "running" ] && [ "$new_http" != "000" ]; then
            log "OK cli-proxy-api restarted (state=$new_state http=$new_http)"
        else
            log "FAIL cli-proxy-api still unhealthy (state=$new_state http=$new_http)"
        fi
    fi
fi

log "=== Health check complete ==="
