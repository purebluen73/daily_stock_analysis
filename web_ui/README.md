# Stock Analyzer Web UI

Tailnet-only Web UI for `/opt/daily_stock_analysis`.

## Runtime
- Service: `stock-web-ui.service`
- Bind: `127.0.0.1:18081`
- App entry: `/opt/daily_stock_analysis/web_ui/app.py`
- Credentials: `/etc/stock-web-ui.env` (root-only, mode `0600`)
- Audit log: `/opt/daily_stock_analysis/web_ui/state/audit.log`
- Task logs: `/opt/daily_stock_analysis/web_ui/state/task_runs/`

## Installed dependencies
- fastapi 0.136.1
- uvicorn 0.46.0
- starlette 1.0.0
- pydantic 2.12.5

## Safety boundaries
- Bind to localhost or a Tailscale IP only, never `0.0.0.0`.
- Tailscale SSH remains disabled.
- `target_stocks.json` stays codes-only: `{ "codes": [...] }`.
- Watchlist writes use lock + backup + atomic replace + verification + audit.
- Task triggers delegate to `/opt/daily_stock_analysis/ops/task_runner.sh` and are whitelist-only.
