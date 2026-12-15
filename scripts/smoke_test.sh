#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
PYTHON="${PYTHON:-python3}"
"$PYTHON" -m py_compile data_fetcher.py llm_strategy.py main_fusion.py tg_bot.py stock_analyzer.py evolution_daemon.py self_reflection.py emergency_watcher.py core/config_loader.py core/data_provider.py core/memory_guard.py core/metrics.py core/risk_control.py
"$PYTHON" -c "from core.config_loader import load_runtime_config, validate_config; c=load_runtime_config(); print('config_ok', validate_config(c)[0])"
"$PYTHON" -c "import main_fusion, tg_bot, data_fetcher; print('import_ok')"
echo "smoke ok"
