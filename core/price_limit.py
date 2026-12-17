from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any
from unicodedata import normalize
from zoneinfo import ZoneInfo

DEFAULT_LIMIT_TOLERANCE_PCT = 0.5
MAIN_BOARD_ST_10_PCT_EFFECTIVE_DATE = date(2026, 7, 6)

_LOG = logging.getLogger(__name__)
_MARKET_TZ = ZoneInfo("Asia/Shanghai")
_WARNED_KINDS: set[str] = set()


def _warn_once(kind: str, value: Any) -> None:
    if kind not in _WARNED_KINDS:
        _WARNED_KINDS.add(kind)
        _LOG.warning("Invalid %s for price limit helper", kind)


def normalize_stock_code(code: Any = "") -> str:
    text = str(code).strip()
    if text.isdigit():
        return text[:6].zfill(6)
    digits = "".join(ch for ch in text if ch.isdigit())
    if digits and len(digits) < 6:
        _warn_once("stock_code", code)
    return digits[:6]


def is_st_stock_name(name: Any = "") -> bool:
    return "ST" in normalize("NFKC", str(name or "")).upper().replace(" ", "")


def _parse_trade_date(trade_date: Any = None) -> date | None:
    if trade_date is None:
        return datetime.now(_MARKET_TZ).date()
    if isinstance(trade_date, datetime):
        return trade_date.date()
    if isinstance(trade_date, date):
        return trade_date
    try:
        return datetime.strptime(str(trade_date)[:10], "%Y-%m-%d").date()
    except Exception:
        _warn_once("trade_date", trade_date)
        return None


def _is_beijing_board(code_s: str) -> bool:
    return code_s.startswith(("8", "4", "92"))


def _is_chinext_or_star(code_s: str) -> bool:
    return code_s.startswith(("30", "68"))


def get_price_limit_pct(code: Any = "", name: Any = "", trade_date: Any = None) -> float:
    code_s = normalize_stock_code(code)
    if _is_beijing_board(code_s):
        return 30.0
    if _is_chinext_or_star(code_s):
        return 20.0
    if is_st_stock_name(name):
        parsed_trade_date = _parse_trade_date(trade_date)
        if parsed_trade_date is not None and parsed_trade_date >= MAIN_BOARD_ST_10_PCT_EFFECTIVE_DATE:
            return 10.0
        return 5.0
    return 10.0


def is_limit_up(change_pct: Any, code: Any = "", name: Any = "", tolerance_pct: float = DEFAULT_LIMIT_TOLERANCE_PCT, trade_date: Any = None) -> bool:
    try:
        cp = float(change_pct)
    except Exception:
        _warn_once("change_pct", change_pct)
        return False
    return cp >= get_price_limit_pct(code, name, trade_date) - tolerance_pct


def is_limit_down(change_pct: Any, code: Any = "", name: Any = "", tolerance_pct: float = DEFAULT_LIMIT_TOLERANCE_PCT, trade_date: Any = None) -> bool:
    try:
        cp = float(change_pct)
    except Exception:
        _warn_once("change_pct", change_pct)
        return False
    return cp <= -get_price_limit_pct(code, name, trade_date) + tolerance_pct


def price_pattern(change_pct: Any, volume_ratio: Any = None, code: Any = "", name: Any = "", trade_date: Any = None) -> str:
    try:
        cp = float(change_pct)
    except Exception:
        _warn_once("change_pct", change_pct)
        cp = 0.0
    try:
        vr = float(volume_ratio) if volume_ratio is not None else 0.0
    except Exception:
        _warn_once("volume_ratio", volume_ratio)
        vr = 0.0
    limit_pct = get_price_limit_pct(code, name, trade_date)
    if cp >= limit_pct - DEFAULT_LIMIT_TOLERANCE_PCT:
        return "涨停"
    if cp >= 5.0 and volume_ratio is not None and vr >= 1.5:
        return "放量大涨"
    if cp >= 5.0:
        return "大涨"
    if 1.0 <= cp < 5.0 and volume_ratio is not None and vr >= 2.0:
        return "放量上攻"
    if cp <= -limit_pct + DEFAULT_LIMIT_TOLERANCE_PCT:
        return "跌停"
    if cp <= -5.0 and volume_ratio is not None and vr >= 1.5:
        return "放量大跌"
    if cp <= -5.0:
        return "大跌"
    if abs(cp) < 1.0 and volume_ratio is not None and vr < 0.8:
        return "缩量震荡"
    return "震荡"
