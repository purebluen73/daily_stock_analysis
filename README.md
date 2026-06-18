# daily_stock_analysis operations

## Unified runner

Use the shell wrapper as the single operations entry point:

```bash
/opt/daily_stock_analysis/ops/task_runner.sh <task_name> [args...]
```

The wrapper owns project directory switching, per-task locking, timeout handling, and task logs.

## Manual Telegram task mapping

- `/run` -> `evening_stock_analysis_manual`
- `/watchlist` -> `watchlist_fusion_manual`
- `/analyze <code>` -> `single_stock_analysis_manual <code>`

The Telegram bot queues commands, shows status, calls the unified runner, validates result markers, and sends the final status or report. Heavy analysis must stay outside the long-running bot process.
The active stock-analysis universe is materialized from the latest `reports/evening_review/*.json` into `evening_review_stocks.json`; historical email-derived concepts may remain in long-term concept memory, but they do not select the current report universe.

## Useful commands

```bash
/opt/daily_stock_analysis/ops/task_runner.sh evening_stock_analysis_manual
/opt/daily_stock_analysis/ops/task_runner.sh watchlist_fusion_manual
/opt/daily_stock_analysis/ops/task_runner.sh single_stock_analysis_manual 600519
/opt/daily_stock_analysis/venv/bin/python3 -m py_compile /opt/daily_stock_analysis/tg_bot.py /opt/daily_stock_analysis/task_runner.py /opt/daily_stock_analysis/evening_stock_feed.py /opt/daily_stock_analysis/main_fusion.py /opt/daily_stock_analysis/single_stock_analysis.py
```

## Logs

- Runner log: `/opt/daily_stock_analysis/task_runner.log`
- Telegram bot journal: `journalctl -u tg-bot.service`
- Telegram bot file log when configured by service: `/opt/daily_stock_analysis/tg_bot.log`
