"""Session identities and point-in-time evidence for self_reflection.judge_day."""

from datetime import date, time
from functools import lru_cache

from core import report_pit
from core.daemon_pit import observation_second
from core.market_pit import session_close
from core.report_context_store import _is_valid_stock_context
from core.run_quality import is_defensive
from core.trading_calendar import (
    CalendarYearUnsupported, is_cn_trading_day, next_cn_trading_day, prev_cn_trading_days,
)


def observation_day(sim):
    """Match evolution_daemon.is_trading_time at the simulation's Shanghai second."""
    stamp = observation_second(sim.get("timestamp")) if isinstance(sim, dict) else None
    if stamp is None or not is_cn_trading_day(stamp.date()):
        return None
    clock = stamp.time()
    if time(9, 30) <= clock < time(11, 30) or time(13) <= clock < time(15):
        return stamp.date().isoformat()
    return None


@lru_cache(maxsize=512)
def horizons(session):
    day = date.fromisoformat(session)
    sessions = {"t0": session, "t1": None, "t5": None}
    try:
        for offset in range(1, 6):
            day = next_cn_trading_day(day)
            if offset in (1, 5):
                sessions[f"t{offset}"] = day.isoformat()
    except CalendarYearUnsupported:
        pass
    return sessions


def prior_report(context, sim):
    """Accept the prior close's report, labelled by source day or target session."""
    cutoff = report_pit.PITCutoff(observation_second(sim["timestamp"]))
    try:
        prior = prev_cn_trading_days(cutoff.day, 1)[0]
    except CalendarYearUnsupported:
        return {}, False
    latest = context.get("latest")
    if not isinstance(latest, dict):
        return {}, False
    candidates = []
    blocked = False
    for kind in ("watchlist", "evening_stock"):
        report = latest.get(kind)
        if not isinstance(report, dict) or report.get("report_type", kind) != kind:
            continue
        target = report_pit.parse_report_day(report.get("trade_date"))
        generated = report_pit.validate_pit(report.get("generated_at"), cutoff, earliest_day=prior)
        if (target not in (prior, cutoff.day) or generated is None
                or generated.date() != prior or generated < session_close(prior)):
            continue
        stocks = report.get("stocks")
        stock = stocks.get(sim["code"]) if isinstance(stocks, dict) else None
        if not isinstance(stock, dict) or stock.get("code") != sim["code"]:
            continue
        blocked |= is_defensive(report, stock)
        if report.get("status") == "valid" and _is_valid_stock_context(stock):
            candidates.append(((target, generated, kind == "watchlist"), kind, stock))
    if blocked or not candidates:
        return {}, blocked
    (target, generated, _), kind, stock = max(candidates)
    return {"selected_type": kind, "selected": stock, "trade_date": target.isoformat(),
            "generated_at": generated.isoformat()}, blocked
