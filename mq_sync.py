from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import datetime
from pathlib import Path

from core.config_loader import load_runtime_config
from core.mq_signal_handler import MQSignalHandler
from core.myquant_bridge import MyQuantBridge, _execution_day, confirmed_buy_fills, normalize_security_code
from core.risk_control import configured_flag, market_date, read_risk_json, sample_nav, write_json_snapshot
from core.trading_calendar import MARKET_TZ

logger = logging.getLogger(__name__)
BASE_DIR = Path(os.environ.get("STOCK_BASE_DIR") or Path(__file__).resolve().parent)
_DEFAULT_DATA = BASE_DIR / "data"
DATA_DIR = _DEFAULT_DATA


def _data_dir():
    return BASE_DIR / "data" if DATA_DIR == _DEFAULT_DATA else DATA_DIR


def _simulation(config, bridge):
    return not getattr(bridge, "_live_unavailable", False) and (
        getattr(bridge, "dry_run", False) is True or configured_flag(config, "MQ_DRY_RUN", True)
    )


def _timestamp():
    return datetime.now(MARKET_TZ).isoformat(sep=" ", timespec="seconds")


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
        today = market_date()
        handler = MQSignalHandler(config, bridge, data_dir=data)
        snapshot = handler.sync_broker_snapshot(day=today)
        if snapshot is None:
            logger.error("[mq_sync] Broker sync incomplete: portfolio, trades or positions unavailable")
            return False
        trades, positions = snapshot
        write_json_snapshot(data / "mq_execution_report.json", {
            "date": today.isoformat(), "pull_time": _timestamp(), "trades": trades,
        })
        logger.info("[mq_sync] Saved %d execution reports and %d broker positions", len(trades), len(positions))
    except (OSError, ValueError, TypeError, MyQuantBridge.BrokerStateUnavailable) as error:
        logger.error("[mq_sync] Broker sync failed: %s", type(error).__name__)
        return False
    finally:
        nav_ok = sample_nav(bridge, data, str(config.get("MQ_ACCOUNT_ID") or "").strip())
    return nav_ok


def cmd_enrich(config: dict) -> bool:
    from self_reflection import load_json, lock_data_directory

    data = _data_dir()
    sim_path = data / "intraday_simulation.json"
    report = read_risk_json(data / "mq_execution_report.json")
    day = market_date()
    if (not isinstance(report, dict) or report.get("dry_run") or report.get("date") != day.isoformat()
            or not isinstance(report.get("trades"), list)):
        logger.warning("[mq_sync] No confirmed execution report for the current market day")
        return False
    trades = report["trades"]
    account_id = str(config.get("MQ_ACCOUNT_ID") or "").strip()
    if not account_id:
        logger.warning("[mq_sync] No account to reconcile execution feedback")
        return False
    fills = confirmed_buy_fills(trades, day, account_id)
    try:
        with lock_data_directory(data):
            if not sim_path.is_file():
                return False
            records = load_json(sim_path, [])
            if records is None:
                return False
            buys = {}
            for record in records:
                if (isinstance(record, dict) and record.get("mq_selected") is True
                        and str(record.get("simulated_decision", record.get("action", ""))).upper() == "BUY"
                        and _execution_day(record) == day):
                    code = normalize_security_code(record.get("code"))
                    if code:
                        buys.setdefault(code, []).append(record)

            enriched = 0
            for code, selections in buys.items():
                for record in selections:
                    order_id = str(record.get("mq_order_id") or record.get("order_id") or "").strip()
                    if not order_id and len(selections) != 1:
                        continue
                    linked = confirmed_buy_fills(trades, day, account_id, order_id=order_id) if order_id else fills
                    if code in linked:
                        record["mq_execution"] = linked[code]
                        enriched += 1
            if enriched:
                write_json_snapshot(sim_path, records)
        logger.info("[mq_sync] Enriched %d buy records", enriched)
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
