import json
import os
from pathlib import Path
from typing import Any
from uuid import uuid4


def float_or(value: Any, default: float | None = 0.0) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def local_data_path(filename: str) -> Path:
    root = os.environ.get("STOCK_BASE_DIR")
    repo = Path(__file__).resolve().parents[1]
    for directory in (Path(root), repo) if root else (repo,):
        path = directory / "data" / filename
        if path.is_file():
            return path.resolve()
    return Path("/opt/daily_stock_analysis/data") / filename


def write_json_atomic(path: Path, payload: Any, *, sort_keys: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    stream = temporary.open("x", encoding="utf-8")
    try:
        with stream:
            stream.write(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=sort_keys))
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)
