"""
[MQ] Post-market sync: pull execution reports, enrich simulation snapshots, NAV tracking.
Usage:
  python3 mq_sync.py pull     # 15:10 cron — pull trades + backfill prices
  python3 mq_sync.py enrich   # 23:00 before reflection — enrich simulation data
  python3 mq_sync.py nav      # optional — append NAV history
  python3 mq_sync.py probe    # diagnose endpoint candidates + get_position behavior
"""
from __future__ import annotations

import json
import logging
import sys
import time
from datetime import datetime
from pathlib import Path

from core.config_loader import load_runtime_config
from core.myquant_bridge import MyQuantBridge, from_mq_code

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler("mq_sync.log", encoding="utf-8")],
)
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"


def cmd_pull(config: dict) -> bool:
    """Pull execution reports from MyQuant and update local portfolio state."""
    bridge = MyQuantBridge(config)
    if not bridge.connect():
        logger.error("[mq_sync] pull: connect failed")
        return False

    trades = bridge.pull_trades()
    if trades is None:
        logger.error("[mq_sync] pull: trades pull failed")
        return False

    report_path = DATA_DIR / "mq_execution_report.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(
            {
                "date": datetime.now().strftime("%Y-%m-%d"),
                "pull_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "trades": trades,
            },
            f,
            ensure_ascii=False,
            indent=2,
        )
    logger.info(f"[mq_sync] pull: saved {len(trades)} trades")

    from core.mq_signal_handler import MQSignalHandler

    handler = MQSignalHandler(config, bridge)
    handler.load_state()
    handler.backfill_execution_prices(trades)

    positions = bridge.pull_positions()
    if positions is not None:
        handler.broker_snapshot = positions
        handler._save_state()
        logger.info(f"[mq_sync] pull: updated {len(positions)} broker snapshot positions")

    return True


def cmd_enrich(config: dict) -> bool:
    """Enrich intraday_simulation.json with execution data for reflection D-stage."""
    sim_path = DATA_DIR / "intraday_simulation.json"
    report_path = DATA_DIR / "mq_execution_report.json"

    if not sim_path.exists():
        logger.warning("[mq_sync] enrich: no simulation file")
        return False
    if not report_path.exists():
        logger.warning("[mq_sync] enrich: no execution report — D-stage will be N/A")
        return False

    try:
        with open(sim_path, "r", encoding="utf-8") as f:
            sim_data = json.load(f)
        with open(report_path, "r", encoding="utf-8") as f:
            report = json.load(f)
    except Exception as e:
        logger.error(f"[mq_sync] enrich: load failed: {e}")
        return False

    trades = report.get("trades", [])
    trade_map = {}
    for t in trades:
        if not isinstance(t, dict):
            continue
        code = str(t.get("order_book_id") or t.get("code") or t.get("symbol") or "")
        if "." in code:
            try:
                code = from_mq_code(code)
            except ValueError:
                continue
        if code:
            trade_map[code] = t

    enriched = 0
    for record in sim_data:
        if not isinstance(record, dict):
            continue
        code = str(record.get("code", ""))
        if record.get("mq_selected") and code in trade_map:
            trade = trade_map[code]
            record["mq_execution"] = {
                "avg_price": trade.get("avg_price") or trade.get("price"),
                "filled_quantity": trade.get("filled_quantity") or trade.get("volume"),
                "commission": trade.get("commission"),
                "status": trade.get("status", "filled"),
            }
            enriched += 1

    with open(sim_path, "w", encoding="utf-8") as f:
        json.dump(sim_data, f, ensure_ascii=False, indent=2)
    logger.info(f"[mq_sync] enrich: {enriched} records enriched")
    return True


def cmd_nav(config: dict) -> bool:
    """Append today's NAV to history file."""
    bridge = MyQuantBridge(config)
    if not bridge.connect():
        logger.error("[mq_sync] nav: connect failed")
        return False

    nav = bridge.get_nav()
    if nav is None:
        logger.error("[mq_sync] nav: failed to get NAV")
        return False

    nav_path = DATA_DIR / "mq_nav_history.json"
    history = []
    if nav_path.exists():
        try:
            with open(nav_path, "r", encoding="utf-8") as f:
                history = json.load(f)
        except Exception:
            history = []

    history.append(
        {
            "date": datetime.now().strftime("%Y-%m-%d"),
            "nav": float(nav),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
    )

    nav_path.parent.mkdir(parents=True, exist_ok=True)
    with open(nav_path, "w", encoding="utf-8") as f:
        json.dump(history, f, ensure_ascii=False, indent=2)
    logger.info(f"[mq_sync] nav: {float(nav):.4f}")
    return True


def cmd_probe(config: dict) -> bool:
    """Print endpoint candidates, active endpoint, and get_position result."""
    bridge = MyQuantBridge(config)

    candidates = list(getattr(bridge, "_endpoint_candidates", []))
    print(f"[mq_sync] probe: endpoint_candidates={json.dumps(candidates, ensure_ascii=False)}")
    print(
        f"[mq_sync] probe: timeout_sec={getattr(bridge, '_position_query_timeout_sec', 'NA')}"
    )

    if not bridge.connect():
        print("[mq_sync] probe: connect_ok=false")
        logger.error("[mq_sync] probe: connect failed")
        return False

    active = getattr(bridge, "_active_endpoint", "")
    print(f"[mq_sync] probe: connect_ok=true active_endpoint={active}")

    positions = bridge.pull_positions()
    if positions is None:
        print("[mq_sync] probe: get_position_result=none")
        return True

    print(f"[mq_sync] probe: get_position_result=ok count={len(positions)}")
    return True


def main():
    if len(sys.argv) < 2:
        print("Usage: mq_sync.py [pull|enrich|nav|probe]")
        sys.exit(1)

    config = load_runtime_config()
    enabled = str(config.get("MQ_ENABLED", "false")).lower() in {
        "true",
        "1",
        "yes",
    }
    if not enabled:
        logger.info("[mq_sync] MQ_ENABLED=false — skip")
        return

    cmd = sys.argv[1]
    t0 = time.time()
    ok = False

    if cmd == "pull":
        ok = cmd_pull(config)
    elif cmd == "enrich":
        ok = cmd_enrich(config)
    elif cmd == "nav":
        ok = cmd_nav(config)
    elif cmd == "probe":
        ok = cmd_probe(config)
    else:
        print(f"Unknown command: {cmd}")
        sys.exit(1)

    elapsed = time.time() - t0
    logger.info(f"[mq_sync] {cmd} {'OK' if ok else 'FAILED'} elapsed={elapsed:.1f}s")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
