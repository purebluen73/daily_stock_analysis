"""Structured stock-code lists used by the daemon's JSON sources."""

from dataclasses import dataclass


def stock_code(value: object) -> str:
    code = value.strip() if isinstance(value, str) else ""
    return code if len(code) == 6 and code.isascii() and code.isdigit() else ""


@dataclass(frozen=True)
class StockList:
    codes: tuple[str, ...]
    valid: bool


def parse_stock_list(value: object) -> StockList:
    """Parse a JSON array of canonical codes, preserving first-seen order."""
    if not isinstance(value, list):
        return StockList((), False)
    parsed = tuple(stock_code(item) for item in value)
    return StockList(tuple(dict.fromkeys(code for code in parsed if code)), all(parsed))
