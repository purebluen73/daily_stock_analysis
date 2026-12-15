import json
import os
from copy import deepcopy
from pathlib import Path
from threading import RLock

from utils import write_json_atomic

CONCEPT_DB_FILE = os.path.join(os.path.dirname(__file__), "concept_db.json")
_cached = None
_write_lock = RLock()


def _read_snapshot():
    global _cached
    path = CONCEPT_DB_FILE
    try:
        info = os.stat(path)
        key = (path, info.st_mtime_ns, info.st_size)
        cached = _cached
        if cached is not None and cached[0] == key:
            return cached[1]
        with _write_lock, open(path, encoding="utf-8") as stream:
            info = os.fstat(stream.fileno())
            db = json.load(stream)
            _cached = ((path, info.st_mtime_ns, info.st_size), db)
            return db
    except (OSError, ValueError, RecursionError):
        return {}


def load_concept_db():
    return deepcopy(_read_snapshot())


def save_concept_db(db):
    global _cached
    with _write_lock:
        write_json_atomic(Path(CONCEPT_DB_FILE).resolve(), db)
        _cached = None


def update_concepts(stock_concepts):
    with _write_lock:
        db = load_concept_db()
        updated = 0
        for code, concept in stock_concepts.items():
            if not concept:
                continue
            tags = db.setdefault(str(code), [])
            for tag in map(str.strip, concept.split("/")):
                if tag and tag not in tags:
                    tags.append(tag)
                    updated += 1
        if updated:
            save_concept_db(db)
            print(f"概念库更新: +{updated} 条新映射")
        return db


def get_concept_tag(code):
    db = _read_snapshot()
    code = str(code)
    if code in db and db[code]:
        return "【" + "/".join(db[code][:3]) + "】"
    return ""

