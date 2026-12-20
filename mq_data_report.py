#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any

from core.config_loader import load_runtime_config
from core.http_client import post_file_with_retry

BASE_DIR = Path(os.environ.get('STOCK_BASE_DIR') or Path(__file__).resolve().parent)
DATA_DIR = BASE_DIR / 'data'
REPORT_DIR = BASE_DIR / 'reports' / 'mq_data'

MQ_EXECUTION_REPORT = DATA_DIR / 'mq_execution_report.json'
MQ_NAV_HISTORY = DATA_DIR / 'mq_nav_history.json'
MQ_PORTFOLIO_STATE = DATA_DIR / 'mq_portfolio_state.json'


def _safe_load_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError, RecursionError):
        return default


def _mtime_text(path: Path) -> str:
    try:
        ts = datetime.fromtimestamp(path.stat().st_mtime)
    except OSError:
        return 'MISSING'
    return ts.strftime('%Y-%m-%d %H:%M:%S')


def _build_report_text(exec_report: dict[str, Any], nav_history: list[Any], state: dict[str, Any]) -> str:
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    trade_rows = exec_report.get('trades') if isinstance(exec_report, dict) else None
    trades_available = isinstance(trade_rows, list) and not exec_report.get('dry_run')
    trades = trade_rows if trades_available else []
    snapshot = state.get('broker_snapshot', state.get('confirmed_positions')) if isinstance(state, dict) else None
    snapshot_available = (
        isinstance(snapshot, dict) and not state.get('dry_run')
        and state.get('broker_snapshot_confirmed', True) is True
    )
    broker_snapshot = snapshot if snapshot_available else {}
    intended_positions = state.get('intended_positions', {}) if isinstance(state, dict) else {}
    stale_orders = state.get('stale_orders', []) if isinstance(state, dict) else []
    if not isinstance(intended_positions, dict):
        intended_positions = {}
    if not isinstance(stale_orders, list):
        stale_orders = []

    latest_nav = None
    latest_nav_date = 'N/A'
    nav_rows = [row for row in nav_history if isinstance(row, dict) and not row.get('dry_run')] if isinstance(nav_history, list) else []
    if nav_rows:
        latest_nav = nav_rows[-1].get('nav')
        latest_nav_date = str(nav_rows[-1].get('date', 'N/A'))

    lines: list[str] = []
    lines.append('# MQ Simulated Account Data Report')
    lines.append('')
    lines.append(f'- generated_at: {now}')
    lines.append(f'- execution_report_mtime: {_mtime_text(MQ_EXECUTION_REPORT)}')
    lines.append(f'- nav_history_mtime: {_mtime_text(MQ_NAV_HISTORY)}')
    lines.append(f'- portfolio_state_mtime: {_mtime_text(MQ_PORTFOLIO_STATE)}')
    lines.append('')

    lines.append('## Summary')
    lines.append(f"- pull_date: {exec_report.get('date', 'N/A') if isinstance(exec_report, dict) else 'N/A'}")
    lines.append(f"- pull_time: {exec_report.get('pull_time', 'N/A') if isinstance(exec_report, dict) else 'N/A'}")
    lines.append(f"- trades_count: {len(trades) if trades_available else 'N/A'}")
    lines.append(f"- broker_positions_count: {len(broker_snapshot) if snapshot_available else 'N/A'}")
    lines.append(f'- intended_positions_count: {len(intended_positions)}')
    lines.append(f'- stale_orders_count: {len(stale_orders)}')
    lines.append(f'- nav_points_count: {len(nav_rows)}')
    lines.append(f'- latest_nav_date: {latest_nav_date}')
    lines.append(f"- latest_nav: {latest_nav if latest_nav is not None else 'N/A'}")
    lines.append(f"- last_reconcile: {state.get('last_reconcile', 'N/A') if isinstance(state, dict) else 'N/A'}")
    lines.append('')

    lines.append('## Broker Snapshot (top 20)')
    if broker_snapshot:
        for code, weight in list(broker_snapshot.items())[:20]:
            lines.append(f'- {code}: {weight}')
    else:
        lines.append('- (empty)' if snapshot_available else '- (unavailable)')
    lines.append('')

    lines.append('## Latest Trades (top 20)')
    if trades:
        for idx, trade in enumerate(trades[:20], start=1):
            if not isinstance(trade, dict):
                lines.append(f'- {idx}. {trade}')
                continue
            code = trade.get('code') or trade.get('order_book_id') or trade.get('symbol') or 'N/A'
            side = trade.get('side', 'N/A')
            qty = trade.get('filled_quantity') or trade.get('volume') or trade.get('quantity') or 'N/A'
            price = trade.get('avg_price') or trade.get('price') or 'N/A'
            status = trade.get('status', 'N/A')
            lines.append(f'- {idx}. code={code} side={side} qty={qty} price={price} status={status}')
    else:
        lines.append('- (empty)' if trades_available else '- (unavailable)')
    lines.append('')

    lines.append('## Data Files For Manual Query')
    lines.append(f'- {MQ_EXECUTION_REPORT.name}')
    lines.append(f'- {MQ_NAV_HISTORY.name}')
    lines.append(f'- {MQ_PORTFOLIO_STATE.name}')
    lines.append('')

    return '\n'.join(lines)


def _send_document(bot_token: str, chat_id: str, report_path: Path, caption: str) -> None:
    url = f'https://api.telegram.org/bot{bot_token}/sendDocument'
    result = post_file_with_retry(
        url,
        data={'chat_id': str(chat_id), 'caption': caption},
        file_field='document',
        file_path=str(report_path),
        timeout=(10, 60),
        max_retries=2,
        backoff_base_sec=0.6,
        backoff_factor=2.0,
        respect_retry_after=True,
    )
    if not result.ok:
        raise RuntimeError(
            f'status={result.status_code} type={result.error_type} detail={result.error or result.response_text}'
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--chat-id', default='')
    parser.add_argument('--source', default='auto-1600')
    args = parser.parse_args()

    cfg = load_runtime_config()
    bot_token = str(cfg.get('TG_BOT_TOKEN', '')).strip()
    chat_id = str(args.chat_id or cfg.get('TG_CHAT_ID', '')).strip()

    if not bot_token or not chat_id:
        print('ERROR: TG config missing TG_BOT_TOKEN/TG_CHAT_ID')
        return 1

    exec_report = _safe_load_json(MQ_EXECUTION_REPORT, {})
    nav_history = _safe_load_json(MQ_NAV_HISTORY, [])
    state = _safe_load_json(MQ_PORTFOLIO_STATE, {})

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    report_path = REPORT_DIR / f'mq_data_report_{ts}.md'
    report_text = _build_report_text(exec_report, nav_history, state)
    report_path.write_text(report_text, encoding='utf-8')

    caption = f'MQ simulated data report ({args.source})'
    _send_document(bot_token, chat_id, report_path, caption)

    print(f'OK: pushed {report_path}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
