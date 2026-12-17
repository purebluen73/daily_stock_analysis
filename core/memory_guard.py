import json
import time
from pathlib import Path
from typing import Dict, Any, Tuple

BASE_DIR = Path(__file__).resolve().parent.parent
QUARANTINE_DIR = BASE_DIR / "quarantine"
SNAPSHOT_DIR = BASE_DIR / "data" / "snapshots"


PATTERN_METADATA_KEYS: frozenset = frozenset({"__v81_migrated__"})

_PATTERN_REQUIRED = {"description": str, "total_calls": int, "success_calls": int, "win_rate": (float, int)}
_MEMORY_REQUIRED = {"name": str, "tags": list, "trap_history": list}


def _save_quarantine(tag: str, payload: Dict[str, Any], reason: str) -> None:
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    p = QUARANTINE_DIR / f"{tag}_{int(time.time())}.json"
    p.write_text(json.dumps({"reason": reason, "payload": payload}, ensure_ascii=False, indent=2), encoding="utf-8")


def validate_pattern_library(data: Dict[str, Any]) -> Tuple[bool, str]:
    if not isinstance(data, dict):
        return False, "pattern_library root must be object"
    for k, v in data.items():
        if k in PATTERN_METADATA_KEYS:
            if not isinstance(v, dict):
                return False, f"reserved metadata key {k} must be dict, got {type(v).__name__}"
            if any(fk in v for fk in _PATTERN_REQUIRED):
                return False, f"reserved metadata key {k} overwritten with pattern fields"
            continue
        if not isinstance(v, dict):
            return False, f"pattern entry {k} must be object"
        for rk, rt in _PATTERN_REQUIRED.items():
            if rk not in v:
                return False, f"pattern entry {k} missing {rk}"
            val = v[rk]
            if isinstance(val, bool):
                return False, f"pattern entry {k}.{rk} is bool, expected {rt}"
            if not isinstance(val, rt):
                return False, f"pattern entry {k}.{rk} type invalid"
    return True, "ok"


def validate_stock_memory(data: Dict[str, Any]) -> Tuple[bool, str]:
    if not isinstance(data, dict):
        return False, "stock_memory root must be object"
    for k, v in data.items():
        if not isinstance(v, dict):
            return False, f"memory entry {k} must be object"
        for rk, rt in _MEMORY_REQUIRED.items():
            if rk not in v:
                return False, f"memory entry {k} missing {rk}"
            if not isinstance(v[rk], rt):
                return False, f"memory entry {k}.{rk} type invalid"
    return True, "ok"


def guarded_save(path: Path, payload: Dict[str, Any], kind: str) -> bool:
    if kind == "pattern":
        ok, reason = validate_pattern_library(payload)
    else:
        ok, reason = validate_stock_memory(payload)

    if not ok:
        _save_quarantine(kind, payload, reason)
        return False

    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
        snap = SNAPSHOT_DIR / f"{path.stem}.{int(time.time())}.json"
        snap.write_text(path.read_text(encoding="utf-8"), encoding="utf-8")

    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return True
