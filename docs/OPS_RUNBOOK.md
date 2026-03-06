# OPS RUNBOOK (V9)
## Health check
- systemctl status tg-bot emergency-watcher
- tail -n 100 tg_bot.log watcher.log
- cat data/ops_metrics.json

## Smoke test
- bash /opt/daily_stock_analysis/scripts/smoke_test.sh
