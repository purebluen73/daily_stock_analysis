# Daily Stock Analysis — LLM-powered A-share Analysis & Automation

An LLM-driven system for China A-share market analysis that runs itself:
it ingests market data every trading day, generates quantitative "herd"
signals, produces an evening market review and per-stock analysis reports,
and pushes the results to Telegram / Feishu — all on a fixed schedule,
with a self-reflection and strategy-evolution loop on top.

> **Disclaimer:** This project is for personal research only. Nothing it
> produces is investment advice. Live trading is **disabled by default**
> (`MQ_ENABLED=false`, `MQ_DRY_RUN=true`, `HERD_MQ_AUTO_TRADE=false`)
> and the author takes no responsibility for any trading decision made
> with or without this software.

## What it does

- **Market data ingestion** — A-share quotes, K-lines and market-wide
  spot data via AKShare with provider failover (Eastmoney primary, Sina
  fallback), plus account/position data sync from MyQuant （掘金量化）
  through the `gmtrade` SDK.
- **Quant herd signals** — a "quant herd" (quant_herd) pipeline scores
  and ranks stocks twice per trading day (a 14:50 preview snapshot and a
  15:30 final snapshot), combining MyQuant data with Sina spot data.
- **Evening review** — after the close, an LLM reads the day's market
  tape, hot concepts and the herd signals, then writes a structured
  evening review (market sentiment, leading themes, next-day playbook).
- **Per-stock deep analysis** — the evening stock analysis turns the
  review plus a candidate universe into per-stock reports with scenario
  wargaming, key price levels and conditional trade plans
  (see `examples/` for a real generated report).
- **Review boost & self-reflection** — a 19:00 "review boost" pass
  re-checks the review against fresh data; a nightly self-reflection
  job and a morning evolution daemon analyse past calls and adjust
  strategy parameters.
- **Push & interaction** — reports are pushed to Telegram and Feishu.
  A Telegram bot also accepts manual commands (`/run`, `/watchlist`,
  `/analyze <code>`). A small FastAPI web UI (Basic Auth, private-network
  only) shows dashboards and manages the watchlist.
- **Risk controls** — position-size caps, daily-loss limits and a
  black-swan kill switch are enforced in `core/risk_control.py`.

## Architecture

```
                ┌─────────────┐   ┌──────────────┐   ┌─────────────┐
  Eastmoney ───►│             │   │  MyQuant /   │   │  OpenAI-    │
  Sina ────────►│ data layer  ├──►│  gmtrade     ├──►│  compatible │
  AKShare       │ (failover + │   │  bridge      │   │  LLM API    │
                │  caching)   │   │ (subprocess) │   │             │
                └──────┬──────┘   └──────┬───────┘   └──────┬──────┘
                       ▼                 ▼                  ▼
                ┌───────────────────────────────────────────────────┐
                │  pipelines: quant_herd · evening_review ·         │
                │  evening_stock_analysis · review_boost ·          │
                │  evolution_daemon · self_reflection               │
                └──────────────────────┬────────────────────────────┘
                                       ▼
                ┌───────────────────────────────────────────────────┐
                │  outputs: Markdown reports · Telegram push ·      │
                │  Feishu push · Web UI                             │
                └───────────────────────────────────────────────────┘
```

All scheduled jobs go through one entry point, `ops/task_runner.sh`
(locking, timeouts, per-task logs), driven by cron / systemd.

### Core modules (`core/`)

| Module | Role |
| --- | --- |
| `config_loader.py` | Layered config: `config/default.toml` → `config.toml` → `.env` → `config/<APP_ENV>.toml` → environment |
| `data_provider.py`, `../data_fetcher.py` | Market data with provider failover, retries and CSV caching |
| `llm_runtime.py` | Shared request/response contract for OpenAI-compatible LLM calls |
| `myquant_bridge.py`, `_mq_subprocess_worker.py` | gmtrade SDK bridge, isolated in a Python 3.10 subprocess |
| `mq_signal_handler.py`, `mq_stock_ranker.py` | MyQuant signal handling and stock ranking |
| `herd_signal_loader.py` | Loads quant-herd signals for downstream pipelines |
| `rotation_pool.py`, `rotation_pool_b.py`, `rotation_strategy.py` | Sector-rotation candidate pools and strategy |
| `technical_signals.py` | Shared technical-signal collection for reports |
| `price_limit.py` | A-share daily price-limit rules |
| `risk_control.py` | Position / daily-loss limits, black-swan switch |
| `trading_calendar.py` | A-share trading calendar |
| `theme_registry.py` | Cross-day "main theme" ledger injected into LLM prompts |
| `evening_candidate_book.py`, `evening_candidate_params.py`, `evening_stock_source.py` | Evening-review candidate selection pipeline |
| `report_context_store.py` | Persists report context between runs |
| `gem_anchor_weights.py` | ChiNext (GEM) anchor-weight handling |
| `memory_guard.py`, `metrics.py`, `http_client.py` | Runtime guard rails, metrics, HTTP client |

### Main entry points

| File | Role |
| --- | --- |
| `task_runner.py` / `ops/task_runner.sh` | Unified scheduled-task runner |
| `evening_review.py` | Evening market review generation |
| `stock_analyzer.py`, `main_fusion.py`, `evening_stock_feed.py` | Evening per-stock analysis |
| `single_stock_analysis.py` | On-demand single-stock analysis |
| `scripts/quant_herd_daily.py` | Quant-herd daily signal run |
| `mq_sync.py`, `mq_data_report.py` | MyQuant data sync and data push |
| `review_boost.py` | Post-review verification pass |
| `evolution_daemon.py`, `self_reflection.py` | Strategy evolution / self-reflection |
| `tg_bot.py` | Telegram bot (push + manual commands) |
| `web_ui/app.py` | FastAPI web UI |

## Daily schedule (Asia/Shanghai)

From `ops/crontab.stock-analysis`:

| Time | Days | Task |
| --- | --- | --- |
| 04:00 | daily | Health check |
| 09:25 | Mon–Fri | Evolution daemon |
| 14:50 | Mon–Fri | Quant herd — preview snapshot |
| 15:10 | Mon–Fri | MyQuant data sync |
| 15:30 | Mon–Fri | Quant herd — final snapshot |
| 16:00 | Mon–Fri | MyQuant data push |
| 19:00 | Mon–Fri | Review boost |
| 21:00 | Mon–Fri | Evening review |
| 23:00 | daily | Self-reflection |
| 23:30 | daily | Evening stock analysis |

Plus long-running systemd services: the Telegram bot, an emergency
heartbeat watcher, and the web UI (see `ops/systemd/`).

## Sample output

[`examples/sample_evening_stock_analysis_2026-12-04.md`](examples/sample_evening_stock_analysis_2026-12-04.md)
is a real report generated by this system on 2026-12-04: market recap,
next-day conditional playbook, and per-stock scenario analysis for
8 stocks. (Strategy language such as "hold / don't chase" is conditional
analysis wording — the report contains no real account, position or
balance information.)

## Setup (sketch)

1. Python 3.11+ for the main environment; the gmtrade SDK runs in a
   separate Python 3.10 environment (see `core/myquant_bridge.py`).
   Main dependencies include AKShare, httpx, pandas; the web UI uses
   FastAPI + uvicorn.
2. Copy `config.example.toml` to `config.toml` and `.env.example` to
   `.env`, and fill in **your own** credentials:
   - an OpenAI-compatible LLM endpoint (`LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`)
   - Telegram bot token / chat ID for push (`TG_BOT_TOKEN`, `TG_CHAT_ID`)
   - optional: Feishu app credentials, MyQuant token/account, Gmail IMAP
     app password for the optional email-intel source.
3. Keep the safe defaults: `MQ_ENABLED=false`, `MQ_DRY_RUN=true`,
   `HERD_MQ_AUTO_TRADE=false`. **Dry-run is the default everywhere** —
   signal handling and order paths check these flags in code
   (`core/config_loader.py`, `core/mq_signal_handler.py`,
   `core/myquant_bridge.py`).
4. Run a task manually, e.g.:
   `./ops/task_runner.sh evening_stock_analysis`
5. For unattended operation, install the cron entries from
   `ops/crontab.stock-analysis` and (optionally) the systemd units in
   `ops/systemd/`, adjusting the install path (`/opt/daily_stock_analysis`
   is used as the example path throughout).

## Repository layout

```
core/       shared modules (data, LLM, MyQuant bridge, risk, signals)
config/     default.toml (non-secret defaults), dryrun.toml
ops/        cron table, runner wrappers, systemd units
scripts/    quant-herd daily run & PnL tools
tools/      evening-review quality gates / evaluation
evaluation/ strategy evaluation
tests/      unit tests and fixtures
web_ui/     FastAPI dashboard (Basic Auth)
docs/       architecture decisions, product requirements, ops runbook
examples/   a real generated daily report
```

---

# 中文说明

## 这是什么

一套由 LLM 驱动的 A 股分析自动化系统：每个交易日自动采集行情数据、
生成量化“羊群”信号、撰写晚间复盘与个股深度分析报告，并推送到
Telegram / 飞书；同时带有自我反思与策略进化闭环。系统已在作者的
个人环境中按固定日程长期实际运行。

## 功能概览

- **数据层**：AKShare 采集行情/K线/全市场现货，东方财富为主源、
  新浪为备用源，自动故障切换与缓存；掘金量化（gmtrade SDK）同步
  账户与持仓数据（子进程隔离桥接）。
- **量化信号**：quant_herd 管线每个交易日两次打分排序
  （14:50 预览快照、15:30 终版快照）。
- **晚间复盘**：收盘后由 LLM 结合当日盘面、热点概念与量化信号，
  生成结构化复盘（情绪、主线、次日作战方针）。
- **个股分析**：晚间股票分析为候选股逐只生成剧本推演、关键价位与
  条件化交易计划，样例见 `examples/`（2026-12-04 实际生成的日报）。
- **增强与进化**：19:00 review_boost 复核、23:00 自我反思、
  09:25 进化守护进程，持续复盘历史判断并调整策略参数。
- **推送与交互**：Telegram / 飞书推送；Telegram 机器人支持
  `/run`、`/watchlist`、`/analyze <代码>` 手动指令；另有
  FastAPI Web UI（Basic Auth，仅限私有网络）。
- **风控**：单票仓位上限、单日亏损上限、黑天鹅熔断开关
  （`core/risk_control.py`）。

## 每日日程（北京时间）

见上方英文表格与 `ops/crontab.stock-analysis`：04:00 健康检查、
09:25 进化、14:50/15:30 量化信号、15:10 掘金同步、16:00 数据推送、
19:00 复核增强、21:00 晚间复盘、23:00 自我反思、23:30 个股分析。

## 安全默认

- **实盘交易默认关闭**：`MQ_ENABLED=false`、`MQ_DRY_RUN=true`、
  `HERD_MQ_AUTO_TRADE=false`，且代码层多处再次校验这些开关。
- 所有密钥只通过 `config.toml` / `.env` / 环境变量注入，仓库内只
  提供 `config.example.toml` 与 `.env.example` 模板（仅变量名）。

## 免责声明

本项目仅供个人研究使用，系统输出的任何内容均不构成投资建议。
实盘交易功能默认关闭；使用者自行承担一切决策风险。
