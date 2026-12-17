# Daily Stock Analysis

Automated A-share research pipeline (market data failover + quant-herd signals + LLM evening review & per-stock playbooks + reflection loop).

> **Research only — not investment advice.** Live trading is off by default (`MQ_ENABLED=false`, `MQ_DRY_RUN=true`, `HERD_MQ_AUTO_TRADE=false`).

## Architecture & Entry Points

- **Pipeline:** Eastmoney/Sina/Tencent failover + isolated Python 3.10 `gmtrade` subprocess (`core/myquant_bridge.py`) → LLM analysis (`evening_review.py`, `main_fusion.py`, `review_boost.py`, `evolution_daemon.py`, `self_reflection.py`) → Markdown reports, Telegram/Feishu push, Web UI.
- **Unified batch entry:** `./ops/task_runner.sh <task>` (`task_runner.py` defines `TASK_REGISTRY`; schedules live in `ops/crontab.stock-analysis`).
- **Services:** `tg_bot.py`, `emergency_watcher.py`, `web_ui/app.py` (systemd units in `ops/systemd/`).
- **Config precedence (low → high):** `config/default.toml` → `config.toml` → `.env` → `config/<APP_ENV>.toml` → env (`core/config_loader.py`).
- **Quant-herd guide:** `docs/quant_herd_reading_guide.md`.

## Safety Contracts

- Keep `MQ_ENABLED=false`, `MQ_DRY_RUN=true`, `HERD_MQ_AUTO_TRADE=false` unless explicitly reviewed for private use.
- Inject credentials only via untracked `.env` / `config.toml` (templates: `.env.example`, `config.example.toml`).
- `web_ui/app.py`: localhost/Tailnet bind only (`127.0.0.1:18081`, never `0.0.0.0`), Basic Auth via `STOCK_WEB_UI_USER`/`STOCK_WEB_UI_PASSWORD`, codes-only `target_stocks.json`, allowlist-only task execution.

## Run & Verify

The main Python environment requires `markdown-it-py==4.2.0` for [report validation](docs/report_gates.md).

```bash
# Python 3.11+ main env (Python 3.10 separate env for gmtrade)
cp .env.example .env && cp config.example.toml config.toml
./ops/task_runner.sh evening_stock_analysis
STOCK_BASE_DIR="$PWD" python3 -m uvicorn web_ui.app:app --host 127.0.0.1 --port 18081
python3 -m unittest discover -s tests -p "test_*.py"
```
