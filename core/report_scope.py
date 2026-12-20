"""Structured stock lists shared by report producers and their delivery paths."""

import json
import re
from pathlib import Path

_STOCK_CODE = re.compile(r"[0-9]{6}")


def stock_code(value) -> str | None:
    if isinstance(value, str):
        value = value.strip(" \t")
        if _STOCK_CODE.fullmatch(value):
            return value
    return None


def report_codes(source) -> tuple[str, ...] | None:
    """Read a legacy array or version-one code list with unique stock identities."""
    if isinstance(source, dict):
        version = source.get("schema_version", 1)
        if type(version) is not int or version != 1:
            return None
        source = source.get("codes")
    if not isinstance(source, list):
        return None
    codes = tuple(stock_code(value) for value in source)
    if None in codes or len(set(codes)) != len(codes):
        return None
    return codes


def unique_json_object(entries):
    result = dict(entries)
    if len(result) != len(entries):
        raise ValueError("Duplicate JSON field")
    return result


def _invalid_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")


def read_report_json(path: Path):
    with path.open(encoding="utf-8") as stream:
        return json.load(stream, object_pairs_hook=unique_json_object, parse_constant=_invalid_constant)
