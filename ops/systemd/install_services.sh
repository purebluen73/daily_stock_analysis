#!/usr/bin/env bash
set -euo pipefail
cp /opt/daily_stock_analysis/ops/systemd/tg-bot.service /etc/systemd/system/tg-bot.service
cp /opt/daily_stock_analysis/ops/systemd/emergency-watcher.service /etc/systemd/system/emergency-watcher.service
systemctl daemon-reload
systemctl enable tg-bot.service emergency-watcher.service
systemctl restart tg-bot.service emergency-watcher.service
systemctl status tg-bot.service --no-pager -l || true
systemctl status emergency-watcher.service --no-pager -l || true
