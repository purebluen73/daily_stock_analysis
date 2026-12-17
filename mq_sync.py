from __future__ import annotations

import argparse
import json
import logging
import os
import time
from pathlib import Path

from core.config_loader import load_runtime_config
from core.ledger_pit import PITCutoff, read_pit_json
from core.mq_signal_handler import MQSignalHandler
from core.myquant_bridge import _LEDGER_CLOCK_FIELDS, MyQuantBridge, match_buy_fills
from core.risk_control import configured_flag, market_now, sample_nav, write_json_snapshot
from core.trading_calendar import is_cn_trading_day

logger = logging.getLogger(__name__)
BASE_DIR = Path(os.environ.get("STOCK_BASE_DIR") or Path(__file__).resolve().parent)
_DEFAULT_DATA = BASE_DIR / "data"
DATA_DIR = _DEFAULT_DATA
_REPORT_FIELDS = {"date", "pull_time", "trades", "dry_run", "account_id"}


def _data_dir():
    return BASE_DIR / "data" if DATA_DIR == _DEFAULT_DATA else DATA_DIR


def _simulation(config, bridge):
    return not getattr(bridge, "_live_unavailable", False) and (
        getattr(bridge, "dry_run", False) is True or configured_flag(config, "MQ_DRY_RUN", True)
    )


def cmd_pull(config: dict) -> bool:
    bridge = MyQuantBridge(config)
    if _simulation(config, bridge):
        logger.info("[mq_sync] Simulation skipped broker snapshot sync")
        return True

    data = _data_dir()
    try:
        if getattr(bridge, "_live_unavailable", False) or not bridge.connect():
            logger.error("[mq_sync] Broker connection unavailable")
            return False
        today = market_now().date()
        handler = MQSignalHandler(config, bridge, data_dir=data)
        snapshot = handler.sync_broker_snapshot(day=today)
        if snapshot is None:
            logger.error("[mq_sync] Broker sync incomplete: portfolio, trades or positions unavailable")
            return False
        trades, positions, pulled_at = snapshot
        write_json_snapshot(data / "mq_execution_report.json", {
            "date": today.isoformat(), "pull_time": pulled_at.isoformat(sep=" "), "trades": trades,
        })
        logger.info("[mq_sync] Saved %d execution reports and %d broker positions", len(trades), len(positions))
    except (OSError, ValueError, TypeError, MyQuantBridge.BrokerStateUnavailable) as error:
        logger.error("[mq_sync] Broker sync failed: %s", type(error).__name__)
        return False
    finally:
        nav_ok = sample_nav(bridge, data, str(config.get("MQ_ACCOUNT_ID") or "").strip())
    return nav_ok


def cmd_enrich(config: dict) -> bool:
    from self_reflection import lock_data_directory

    data = _data_dir()
    sim_path = data / "intraday_simulation.json"
    account_id = str(config.get("MQ_ACCOUNT_ID") or "").strip()
    if not account_id:
        logger.warning("[mq_sync] No account to reconcile execution feedback")
        return False
    try:
        with lock_data_directory(data):
            as_of = PITCutoff(market_now())
            if not is_cn_trading_day(as_of.day):
                return False
            report = read_pit_json(data / "mq_execution_report.json", _LEDGER_CLOCK_FIELDS)
            if (not isinstance(report, dict) or not report.keys() <= _REPORT_FIELDS
                    or report.get("dry_run", False) is not False or report.get("account_id", account_id) != account_id
                    or not as_of.check(report.get("date"), day=as_of.day, date_label=True)
                    or not isinstance(report.get("trades"), list)
                    or not all(isinstance(row, dict) for row in report["trades"])):
                logger.warning("[mq_sync] No confirmed execution report for the current market day")
                return False
            pull_time = as_of.check(report.get("pull_time"), day=as_of.day)
            if pull_time is None:
                logger.warning("[mq_sync] Broker report has no valid pull time as of reconciliation")
                return False
            records = read_pit_json(sim_path, _LEDGER_CLOCK_FIELDS)
            if not isinstance(records, list) or not all(isinstance(row, dict) for row in records):
                return False

            matched = match_buy_fills(report["trades"], account_id, PITCutoff(pull_time), records)
            for index, feedback in matched.items():
                records[index]["mq_execution"] = feedback
            if matched:
                write_json_snapshot(sim_path, records, durable=True)
        logger.info("[mq_sync] Enriched %d buy records", len(matched))
        return True
    except (OSError, ValueError, TypeError) as error:
        logger.error("[mq_sync] Enrichment failed: %s", type(error).__name__)
        return False


def cmd_nav(config: dict) -> bool:
    bridge = MyQuantBridge(config)
    if _simulation(config, bridge):
        logger.info("[mq_sync] Simulation skipped broker NAV sync")
        return True
    return sample_nav(bridge, _data_dir(), str(config.get("MQ_ACCOUNT_ID") or "").strip())


def cmd_probe(config: dict) -> bool:
    bridge = MyQuantBridge(config)
    print(f"[mq_sync] probe: endpoint_candidates={json.dumps(bridge._endpoint_candidates)}")
    print(f"[mq_sync] probe: timeout_sec={bridge._position_query_timeout_sec}")
    if not bridge.connect():
        print("[mq_sync] probe: connect_ok=false")
        return False
    print(f"[mq_sync] probe: connect_ok=true active_endpoint={bridge._active_endpoint}")
    positions = bridge.pull_positions()
    if positions is None:
        print("[mq_sync] probe: get_position_result=none")
        return False
    print(f"[mq_sync] probe: get_position_result=ok count={len(positions)}")
    return True


def main() -> int:
    commands = {"pull": cmd_pull, "enrich": cmd_enrich, "nav": cmd_nav, "probe": cmd_probe}
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=commands)
    args = parser.parse_args()
    config = load_runtime_config()
    if not configured_flag(config, "MQ_ENABLED", False):
        logger.info("[mq_sync] MQ disabled")
        return 0
    started = time.monotonic()
    ok = commands[args.command](config)
    logger.info("[mq_sync] %s %s elapsed=%.2fs", args.command, "OK" if ok else "FAILED", time.monotonic() - started)
    return 0 if ok else 1


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    raise SystemExit(main())
