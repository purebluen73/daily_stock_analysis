#!/usr/bin/env python3
"""V9 strategy evaluation: fixed metrics from archived simulations."""
import json
from pathlib import Path
from statistics import mean

BASE = Path(__file__).resolve().parent.parent
DATA = BASE / "data"
OUT = BASE / "evaluation" / "latest_report.md"
JSON_OUT = BASE / "evaluation" / "latest_metrics.json"


def load_all_sims():
    sims = []
    for p in sorted(DATA.glob("simulation_archive_*.json"))[-30:]:
        try:
            sims.extend(json.loads(p.read_text(encoding="utf-8")))
        except Exception:
            continue
    return sims


def score_item(item):
    act = (item.get("simulated_decision") or "WAIT").upper()
    nxt = float(item.get("actual_next_day_pct", 0) or 0)
    if act in {"BUY", "HOLD"}:
        return 1 if nxt > 0 else 0
    if act in {"WAIT", "SELL"}:
        return 1 if nxt <= 0 else 0
    return 0


def main():
    sims = load_all_sims()
    total = len(sims)
    if total == 0:
        report = "# V9 Strategy Evaluation\n\nNo archive samples found."
        OUT.write_text(report, encoding="utf-8")
        JSON_OUT.write_text(json.dumps({"total": 0}, indent=2), encoding="utf-8")
        print(OUT)
        return

    hits = [score_item(s) for s in sims]
    hit_rate = round(sum(hits) / total, 4)
    rets = [float(s.get("actual_next_day_pct", 0) or 0) for s in sims]
    avg_ret = round(mean(rets), 4) if rets else 0.0
    max_dd = round(min(rets), 4) if rets else 0.0
    win_rate = round(sum(1 for r in rets if r > 0) / len(rets), 4) if rets else 0.0

    metrics = {
        "total": total,
        "hit_rate": hit_rate,
        "win_rate": win_rate,
        "avg_return": avg_ret,
        "max_drawdown": max_dd,
    }

    report = f"""# V9 Strategy Evaluation

- Samples: {total}
- Hit Rate: {hit_rate:.2%}
- Win Rate: {win_rate:.2%}
- Avg Return: {avg_ret:.2f}%
- Max Drawdown: {max_dd:.2f}%
"""

    OUT.write_text(report, encoding="utf-8")
    JSON_OUT.write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    print(OUT)


if __name__ == "__main__":
    main()
