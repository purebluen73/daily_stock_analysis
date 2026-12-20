"""Admit evening concept observations before they can feed the report or cache."""

from dataclasses import dataclass
from datetime import datetime
from math import isfinite

from pandas import Timestamp

from core.evening_candidate_book import normalize_code
from core.evening_clock import parse_source_timestamp
from core.theme_labels import INDUSTRY_FALLBACK_SOURCE, is_pseudo_theme
from core.trading_calendar import is_cn_trading_day


_CACHE_FIELDS = {"schema_version", "date", "updated_at", "concepts_observed_at", "concepts", "index_data", "spot_data"}
_BOARD_FIELDS = {"name", "change_pct", "top_gainers", "source", "source_rank", "theme_heat"}
_MEMBER_FIELDS = {"code", "name", "change_pct"}
_BOARD_SOURCES = {"mx_concept_boards", "concept_em", "stock_board_concept_name_ths", INDUSTRY_FALLBACK_SOURCE}


@dataclass(frozen=True)
class ConceptSnapshot:
    observed_at: Timestamp
    boards: list[dict]


def concept_clock_at_cutoff(value: object, session: str, cutoff: datetime) -> Timestamp | None:
    """Require a full clock on the requested Shanghai day and at or before cutoff."""
    if not isinstance(value, str) or cutoff.utcoffset() is None:
        return None
    stamp = parse_source_timestamp(value)
    if stamp is not None and stamp <= cutoff and stamp.date().isoformat() == session and is_cn_trading_day(stamp.date()):
        return stamp
    return None


def _name(value: object) -> str:
    if isinstance(value, str) and (name := value.strip()) and name.isprintable():
        return name
    return ""


def _valid_change(value: object) -> bool:
    return value is None or type(value) is int or (type(value) is float and isfinite(value))


def _members(value: object) -> list[dict] | None:
    if not isinstance(value, list):
        return None
    unique = {}
    for member in value:
        if not isinstance(member, dict) or member.keys() - _MEMBER_FIELDS:
            return None
        name, raw_code = _name(member.get("name")), member.get("code")
        code = normalize_code(raw_code) if isinstance(raw_code, str) else ""
        if not name or (raw_code not in (None, "") and not code) or not _valid_change(member.get("change_pct")):
            return None
        clean = member | {"name": name}
        if code:
            clean["code"] = code
        # A documented name-only leader remains display evidence, with no stock identity.
        key = (code, "" if code else name)
        if unique.setdefault(key, clean) != clean:
            return None
    return list(unique.values())


def _boards(value: object) -> list[dict] | None:
    if not isinstance(value, list):
        return None
    unique = {}
    for board in value:
        if not isinstance(board, dict) or board.keys() - _BOARD_FIELDS:
            return None
        name = _name(board.get("name"))
        if not name or not _valid_change(board.get("change_pct")):
            return None
        source = board.get("source")
        if "source" in board and (not isinstance(source, str) or source not in _BOARD_SOURCES):
            return None
        if board.get("source_rank") is not None and type(board["source_rank"]) is not int:
            return None
        if board.get("theme_heat") is not None and not isinstance(board["theme_heat"], dict):
            return None
        if is_pseudo_theme(name):
            continue
        clean = board | {"name": name}
        if "top_gainers" in board:
            members = _members(board["top_gainers"])
            if members is None:
                return None
            clean["top_gainers"] = members
        if unique.setdefault(name, clean) != clean:
            return None
    return list(unique.values())


def concept_snapshot_at_cutoff(payload: object, session: str, cutoff: datetime) -> ConceptSnapshot | None:
    """Validate the market-cache envelope and canonicalize (session, board, code)."""
    if not isinstance(payload, dict) or payload.keys() - _CACHE_FIELDS or payload.get("date") != session:
        return None
    version = payload.get("schema_version", 1)
    if type(version) is not int or version != 1:
        return None
    written = concept_clock_at_cutoff(payload.get("updated_at"), session, cutoff)
    if written is None:
        return None
    observed = concept_clock_at_cutoff(payload.get("concepts_observed_at", payload["updated_at"]), session, written)
    if observed is None:
        return None
    boards = _boards(payload.get("concepts"))
    return ConceptSnapshot(observed, boards) if boards else None
