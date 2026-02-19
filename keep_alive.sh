#!/bin/bash

WORK_DIR="/opt/daily_stock_analysis"
LOG_FILE="$WORK_DIR/keep_alive.log"
BOT_SCRIPT="tg_bot.py"
# [Ver 6.9] 使用完整 venv 路径，避免 source activate 失效
PYTHON_BIN="$WORK_DIR/venv/bin/python3"

cd $WORK_DIR

if ! pgrep -f "$BOT_SCRIPT" > /dev/null; then
    echo "[$(date)] ⚠️ $BOT_SCRIPT 未运行，正在重启..." >> $LOG_FILE
    nohup $PYTHON_BIN $BOT_SCRIPT >> tg_bot.log 2>&1 &
    echo "[$(date)] ✅ 重启命令已下发 (PID: $!)" >> $LOG_FILE
else
    :
fi


# [V8.0] Emergency Watcher 自动守护
WATCHER_SCRIPT="emergency_watcher.py"
if ! pgrep -f "$WATCHER_SCRIPT" > /dev/null; then
    echo "[$(date)] ⚠️ $WATCHER_SCRIPT 未运行，正在重启..." >> $LOG_FILE
    nohup $PYTHON_BIN $WATCHER_SCRIPT >> watcher.log 2>&1 &
    echo "[$(date)] ✅ Emergency Watcher 已重启 (PID: $!)" >> $LOG_FILE
else
    :
fi
