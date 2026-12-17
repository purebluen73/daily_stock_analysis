import json
import time
from pathlib import Path
from typing import Dict, Any

BASE_DIR = Path(__file__).resolve().parent.parent
METRICS_PATH = BASE_DIR / "data" / "ops_metrics.json"


def _load() -> Dict[str, Any]:
    if not METRICS_PATH.exists():
        return {"counters": {}, "timers": {}, "last_success": {}, "updated_at": ""}
    try:
        return json.loads(METRICS_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {"counters": {}, "timers": {}, "last_success": {}, "updated_at": ""}


def _save(data: Dict[str, Any]) -> None:
    METRICS_PATH.parent.mkdir(parents=True, exist_ok=True)
    data["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
    METRICS_PATH.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def inc(metric: str, n: int = 1) -> None:
    d = _load()
    d.setdefault("counters", {})
    d["counters"][metric] = int(d["counters"].get(metric, 0)) + n
    _save(d)


def observe_ms(metric: str, elapsed_ms: float) -> None:
    d = _load()
    d.setdefault("timers", {})
    item = d["timers"].setdefault(metric, {"count": 0, "sum_ms": 0.0, "max_ms": 0.0})
    item["count"] += 1
    item["sum_ms"] += float(elapsed_ms)
    item["max_ms"] = max(float(item["max_ms"]), float(elapsed_ms))
    _save(d)


def mark_success(task: str) -> None:
    d = _load()
    d.setdefault("last_success", {})
    d["last_success"][task] = time.strftime("%Y-%m-%d %H:%M:%S")
    _save(d)


def get_snapshot() -> Dict[str, Any]:
    return _load()
