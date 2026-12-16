import json
import os
from copy import deepcopy
from pathlib import Path
from threading import RLock

from core.theme_labels import is_pseudo_theme
from utils import write_json_atomic

CONCEPT_DB_FILE = os.path.join(os.path.dirname(__file__), "concept_db.json")
_cached = None
_write_lock = RLock()


def _theme_tags(value):
    if isinstance(value, str):
        if is_pseudo_theme(value):
            return []
        value = [tag.strip() for tag in value.split("/")]
    if not isinstance(value, list):
        return []
    return list(dict.fromkeys(
        clean for tag in value
        if isinstance(tag, str) and (clean := tag.strip()) and not is_pseudo_theme(clean)
    ))


def _filter_concepts(db):
    if not isinstance(db, dict):
        return {}
    return {code: tags for code, value in db.items() if (tags := _theme_tags(value))}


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
            db = _filter_concepts(json.load(stream))
            _cached = ((path, info.st_mtime_ns, info.st_size), db)
            return db
    except (OSError, ValueError, RecursionError):
        return {}


def load_concept_db():
    return deepcopy(_read_snapshot())


def save_concept_db(db):
    global _cached
    with _write_lock:
        write_json_atomic(Path(CONCEPT_DB_FILE).resolve(), _filter_concepts(db))
        _cached = None


def update_concepts(stock_concepts):
    with _write_lock:
        db = load_concept_db()
        updated = 0
        for code, concept in stock_concepts.items():
            observed = _theme_tags(concept)
            if not observed:
                continue
            tags = db.setdefault(str(code), [])
            for tag in observed:
                if tag not in tags:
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

