import fcntl
import json
import os
from contextlib import contextmanager
from pathlib import Path
from threading import RLock

from core import report_pit
from core.report_scope import stock_code, unique_json_object
from core.theme_labels import is_pseudo_theme
from utils import write_json_atomic

CONCEPT_DB_FILE = os.path.join(os.path.dirname(__file__), "concept_db.json")
_cached = None
_write_lock = RLock()


def _theme_tags(value):
    if isinstance(value, str):
        if is_pseudo_theme(value):
            return []
        value = value.split("/")
    if not isinstance(value, list) or any(not isinstance(tag, str) for tag in value):
        return []
    return list(dict.fromkeys(
        clean for tag in value
        if (clean := tag.strip()) and clean.splitlines() == [clean] and not is_pseudo_theme(clean)
    ))


def _legacy_concepts(value):
    if not isinstance(value, dict):
        raise ValueError("Invalid concept mapping")
    return {code: tags for key, themes in value.items()
            if (code := stock_code(str(key))) is not None and (tags := _theme_tags(themes))}


def _file_key(path, info):
    return path, info.st_dev, info.st_ino, info.st_mtime_ns, info.st_size


def _read_snapshot(path):
    global _cached
    try:
        key = _file_key(path, path.stat())
    except FileNotFoundError:
        return {}, {}
    cached = _cached
    if cached is not None and cached[0] == key:
        return cached[1]
    with path.open(encoding="utf-8") as stream:
        key = _file_key(path, os.fstat(stream.fileno()))
        raw = json.load(stream, object_pairs_hook=unique_json_object)
    if isinstance(raw, dict) and "schema_version" in raw:
        version = raw["schema_version"]
        if type(version) is not int or version != 2 or not isinstance(raw.get("first_seen"), dict):
            raise ValueError("Unsupported concept mapping schema")
        legacy = _legacy_concepts(raw.get("legacy"))
        dated = {code: {tag: stamp for tag, stamp in tags.items()
                        if _theme_tags([tag]) == [tag] and isinstance(stamp, str)}
                 for code, tags in raw["first_seen"].items()
                 if stock_code(code) == code and isinstance(tags, dict)}
    else:
        legacy, dated = _legacy_concepts(raw), {}
    _cached = key, (legacy, dated)
    return legacy, dated


def _visible_concepts(legacy, dated, cutoff):
    visible = {code: tags.copy() for code, tags in legacy.items()} if cutoff is None else {}
    cutoff = cutoff or report_pit.PITCutoff(report_pit.market_now())
    for code, tags in dated.items():
        eligible = sorted(
            (stamp, tag) for tag, raw in tags.items()
            if (stamp := report_pit.validate_pit(raw, cutoff, require_zone=True)) is not None
        )
        if eligible:
            visible[code] = list(dict.fromkeys([*visible.get(code, ()), *(tag for _, tag in eligible)]))
    return visible


def load_concept_db(cutoff: report_pit.PITCutoff | None = None):
    """A PIT view admits only relations backed by a timestamp."""
    try:
        return _visible_concepts(*_read_snapshot(Path(CONCEPT_DB_FILE).resolve()), cutoff)
    except (OSError, ValueError, RecursionError):
        return {}


@contextmanager
def _locked_store():
    path = Path(CONCEPT_DB_FILE).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    with _write_lock, path.with_suffix(path.suffix + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield path


def _save(path, legacy, dated):
    global _cached
    write_json_atomic(path, {"schema_version": 2, "legacy": legacy, "first_seen": dated} if dated else legacy)
    _cached = None


def save_concept_db(db):
    with _locked_store() as path:
        _save(path, _legacy_concepts(db), {})


def update_concepts(stock_concepts, *, observed_at=None, cutoff: report_pit.PITCutoff | None = None):
    if cutoff is not None:
        observed_at = report_pit.validate_pit(observed_at, cutoff, require_zone=True)
        if observed_at is None:
            return load_concept_db(cutoff)
    elif observed_at is not None:
        raise ValueError("Concept observations require a PIT cutoff")

    observed = _legacy_concepts(stock_concepts)
    if not observed:
        return load_concept_db(cutoff)
    with _locked_store() as path:
        legacy, dated = _read_snapshot(path)
        legacy = {code: tags.copy() for code, tags in legacy.items()}
        dated = {code: tags.copy() for code, tags in dated.items()}
        changed = False
        for code, tags in observed.items():
            if cutoff is None:
                known = legacy.get(code, [])
                merged = list(dict.fromkeys([*known, *tags]))
                if merged != known:
                    legacy[code] = merged
                    changed = True
            else:
                known = dated.setdefault(code, {})
                for tag in tags:
                    previous = report_pit.validate_pit(known.get(tag), cutoff, require_zone=True)
                    if previous is None or observed_at < previous:
                        known[tag] = observed_at.isoformat()
                        changed = True
        if changed:
            _save(path, legacy, dated)
        return _visible_concepts(legacy, dated, cutoff)


def get_concept_tag(code):
    tags = load_concept_db().get(str(code), [])[:3]
    return f"【{'/'.join(tags)}】" if tags else ""
