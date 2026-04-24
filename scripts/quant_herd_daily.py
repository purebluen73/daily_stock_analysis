#!/usr/bin/env python3
"""
Quant herd daily signal generator.

Runs after market close and writes:
- data/quant_herd_signal.json  (single snapshot, includes _state)
- data/quant_herd_state.json   (compat mirror)
"""
from __future__ import annotations

import fcntl
import json
import logging
import math
import os
import tempfile
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from core.data_provider import get_provider

from core.config_loader import load_runtime_config

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
SIGNAL_PATH = DATA_DIR / "quant_herd_signal.json"
STATE_PATH = DATA_DIR / "quant_herd_state.json"
LOCK_PATH = DATA_DIR / ".quant_herd.lock"
HS300_CACHE_PATH = DATA_DIR / "quant_herd" / "hs300_cache.json"

EASTMONEY_CLIST_URL = "https://push2.eastmoney.com/api/qt/clist/get"
SINA_HQNODE_URL = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData"
# include f8 turnover_rate for scoring
EASTMONEY_FIELDS = "f12,f14,f13,f2,f3,f8,f21,f6,f10"

SCORE_THRESHOLD = 50
UNIQUENESS_RATIO = 1.3
LAYER1_AMOUNT_THRESHOLD = 70.0  # 亿
CHAOS_MIN_COUNT = 3

log = logging.getLogger("quant_herd_daily")


def _safe_error_text(exc: Exception, limit: int = 200) -> str:
    txt = str(exc).strip() or exc.__class__.__name__
    txt = " ".join(txt.split())
    return txt[:limit]


def _record_source_attempt(
    attempts: list[dict[str, Any]],
    source: str,
    ok: bool,
    error: str = "",
) -> None:
    attempts.append(
        {
            "source": str(source),
            "ok": bool(ok),
            "error": str(error or ""),
        }
    )


def to_float(v: Any) -> float:
    if v is None:
        return 0.0
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace(",", "").replace("%", "")
    if s in {"", "-", "--", "None", "null"}:
        return 0.0
    try:
        return float(s)
    except Exception:
        return 0.0


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=str(path.parent), suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, str(path))
        dir_fd = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def _safe_read_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def load_state_from_snapshot() -> dict[str, Any]:
    raw = _safe_read_json(SIGNAL_PATH, {})
    if isinstance(raw, dict):
        state = raw.get("_state")
        if isinstance(state, dict):
            return state
    state = _safe_read_json(STATE_PATH, {})
    return state if isinstance(state, dict) else {}


def load_hs300_codes() -> set[str]:
    raw = _safe_read_json(HS300_CACHE_PATH, [])
    if isinstance(raw, list):
        return {str(x).strip() for x in raw if str(x).strip()}
    return set()


def _price_pattern(change_pct: float) -> str:
    if change_pct >= 9.5:
        return "涨停"
    if change_pct >= 5.0:
        return "大涨"
    if change_pct <= -9.5:
        return "跌停"
    if change_pct <= -5.0:
        return "大跌"
    return "震荡"


def _safe_float_vr(v: Any) -> float:
    """Safe float conversion for volume_ratio: handles None, empty string, 'N/A', NaN."""
    try:
        f = float(v)
        if f != f:  # NaN check
            return 0.0
        return max(0.0, f)
    except (TypeError, ValueError):
        return 0.0


def _price_pattern_v2(change_pct: float, volume_ratio: Any) -> str:
    """量价组合形态识别。volume_ratio=0时退化为纯涨跌幅分档。"""
    vr = _safe_float_vr(volume_ratio)
    if change_pct >= 9.5:
        return "涨停"
    if change_pct >= 5.0 and vr >= 1.5:
        return "放量大涨"
    if change_pct >= 5.0:
        return "大涨"
    if 1.0 <= change_pct < 5.0 and vr >= 2.0:
        return "放量上攻"
    if change_pct <= -9.5:
        return "跌停"
    if change_pct <= -5.0 and vr >= 1.5:
        return "放量大跌"
    if change_pct <= -5.0:
        return "大跌"
    if abs(change_pct) < 1.0 and vr < 0.8:
        return "缩量震荡"
    return "震荡"


def fetch_today_universe() -> list[dict[str, Any]]:
    """Fetch market snapshot from Eastmoney clist API."""
    fs = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
    out: list[dict[str, Any]] = []
    seen: set[str] = set()

    with httpx.Client(timeout=30.0, headers={"User-Agent": "Mozilla/5.0"}) as client:
        page = 1
        while True:
            params = {
                "pn": str(page),
                "pz": "5000",
                "po": "1",
                "np": "1",
                "fltt": "2",
                "invt": "2",
                "fid": "f12",
                "fs": fs,
                "fields": EASTMONEY_FIELDS,
            }
            r = client.get(EASTMONEY_CLIST_URL, params=params)
            r.raise_for_status()
            body = r.json()
            data = body.get("data", {}) if isinstance(body, dict) else {}
            diff = data.get("diff", []) if isinstance(data, dict) else []
            if not diff:
                break

            for item in diff:
                if not isinstance(item, dict):
                    continue
                code = str(item.get("f12") or "").strip()
                name = str(item.get("f14") or "").strip()
                market = str(item.get("f13") or "").strip()
                if not code or market not in {"0", "1"} or code in seen:
                    continue
                seen.add(code)

                latest_price = to_float(item.get("f2"))
                change_pct = to_float(item.get("f3"))
                turnover_rate = to_float(item.get("f8"))
                float_cap = to_float(item.get("f21")) / 1e8
                turnover_amount = to_float(item.get("f6")) / 1e8
                volume_ratio = to_float(item.get("f10"))
                symbol = ("SH" if market == "1" else "SZ") + code

                out.append(
                    {
                        "code": code,
                        "name": name,
                        "symbol": symbol,
                        "latest_price": latest_price,
                        "change_pct": change_pct,
                        "turnover_rate": turnover_rate,
                        "float_cap": max(float_cap, 0.0),
                        "turnover_amount": max(turnover_amount, 0.0),
                        "volume_ratio": max(volume_ratio, 0.0),
                        "price_pattern": _price_pattern_v2(change_pct, volume_ratio),
                    }
                )
            page += 1
    return out


def fetch_today_universe_sina() -> list[dict[str, Any]]:
    """Fetch market snapshot from Sina HQNode API."""
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    page = 1
    with httpx.Client(
        timeout=30.0,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://finance.sina.com.cn/",
        },
    ) as client:
        while True:
            params = {
                "page": str(page),
                "num": "100",
                "sort": "symbol",
                "asc": "1",
                "node": "hs_a",
                "symbol": "",
                "_s_r_a": "init",
            }
            r = client.get(SINA_HQNODE_URL, params=params)
            r.raise_for_status()
            body = r.json()
            if not isinstance(body, list) or not body:
                break

            for item in body:
                if not isinstance(item, dict):
                    continue

                code = str(item.get("code") or "").strip()
                symbol_raw = str(item.get("symbol") or "").strip().lower()
                name = str(item.get("name") or "").strip()
                if not code or len(code) != 6 or code in seen:
                    continue

                if symbol_raw.startswith("sh"):
                    symbol = f"SH{code}"
                elif symbol_raw.startswith("sz"):
                    symbol = f"SZ{code}"
                elif symbol_raw.startswith("bj"):
                    symbol = f"BJ{code}"
                else:
                    # Fallback by code prefix when symbol field is malformed.
                    symbol = ("SH" if code.startswith(("6", "9")) else "SZ") + code

                seen.add(code)
                latest_price = to_float(item.get("trade"))
                change_pct = to_float(item.get("changepercent"))
                turnover_rate = to_float(item.get("turnoverratio"))
                # Sina nmc/mktcap are in 10k CNY; convert to 100M CNY.
                float_cap = to_float(item.get("nmc")) / 10000.0
                turnover_amount = to_float(item.get("amount")) / 1e8

                out.append(
                    {
                        "code": code,
                        "name": name,
                        "symbol": symbol,
                        "latest_price": latest_price,
                        "change_pct": change_pct,
                        "turnover_rate": turnover_rate,
                        "float_cap": max(float_cap, 0.0),
                        "turnover_amount": max(turnover_amount, 0.0),
                        # Sina endpoint has no stable per-stock volume_ratio field.
                        "volume_ratio": 0.0,
                        "price_pattern": _price_pattern(change_pct),
                    }
                )
            page += 1
    return out


def fetch_market_snapshot_with_fallback() -> tuple[list[dict[str, Any]], str, list[dict[str, Any]]]:
    """Fetch universe. Primary: Eastmoney clist (has volume_ratio f10). Fallback: data_provider/Sina (volume_ratio=0.0)."""
    attempts: list[dict[str, Any]] = []

    # Primary: Eastmoney clist (provides real volume_ratio via f10)
    try:
        stocks = fetch_today_universe()
        if stocks:
            _record_source_attempt(attempts, "eastmoney_clist", True, "")
            log.info("herd_source=eastmoney_clist count=%d", len(stocks))
            return stocks, "eastmoney_clist", attempts
        _record_source_attempt(attempts, "eastmoney_clist", False, "empty_response")
        log.warning("herd_source_eastmoney_empty")
    except Exception as exc:
        err = _safe_error_text(exc)
        _record_source_attempt(attempts, "eastmoney_clist", False, err)
        log.warning("herd_source_eastmoney_exception: error=%s", err)

    # Fallback: data_provider / Sina HQNode (volume_ratio=0.0, degraded scoring)
    try:
        dp = get_provider()
        result = dp.get_market_snapshot()
        if result.ok and result.data:
            _record_source_attempt(attempts, result.provider, True, "")
            log.warning("herd_source=%s (degraded fallback, volume_ratio=0.0)", result.provider)
            return result.data, result.provider, attempts
        else:
            _record_source_attempt(attempts, result.provider or "data_provider", False, result.error_code)
            log.warning("herd_source_data_provider_failed: error=%s", result.error_code)
    except Exception as exc:
        err = _safe_error_text(exc)
        _record_source_attempt(attempts, "data_provider", False, err)
        log.warning("herd_source_data_provider_exception: error=%s", err)

    return [], "", attempts


def build_dual_failure_fallback(
    today: str,
    state_out: dict[str, Any],
    source_attempts: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build stale fallback payload when both data sources fail."""
    stale_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    prev = _safe_read_json(SIGNAL_PATH, {})

    if isinstance(prev, dict) and prev:
        fallback = dict(prev)
        fallback["_stale"] = True
        fallback["_stale_reason"] = "dual_source_failed"
        fallback["_stale_at"] = stale_at
        fallback["_source"] = "snapshot_fallback"
        fallback["_source_attempts"] = source_attempts
        fallback["generated_at"] = stale_at
        fallback["date"] = str(fallback.get("date", today) or today)
        fallback["trading_day"] = str(fallback.get("trading_day", today) or today)
        fallback["_state"] = state_out
        log.warning("herd_snapshot_fallback_used: mode=previous_snapshot")
        return fallback

    # No prior snapshot: emit safe empty signal, no crash.
    fallback = {
        "date": today,
        "trading_day": today,
        "signal_id": str(uuid.uuid4())[:8],
        "generated_at": stale_at,
        "signal": "WAIT",
        "holding": [],
        "prev_holding": [],
        "layer2_candidates": [],
        "uniqueness": {
            "status": "no_candidates",
            "ratio": None,
            "top1": None,
            "top1_name": "",
            "top1_amount": 0.0,
            "top2": None,
            "top2_name": "",
            "top2_amount": 0.0,
            "passed_count": 0,
        },
        "prev_signal": "WAIT",
        "strategy_version": "V3",
        "_stale": True,
        "_stale_reason": "dual_source_failed_no_snapshot",
        "_stale_at": stale_at,
        "_source": "snapshot_fallback",
        "_source_attempts": source_attempts,
        "_state": state_out,
    }
    log.error("herd_snapshot_fallback_used: mode=safe_empty_no_snapshot")
    return fallback


def score_stock(stock: dict[str, Any], recent_l2_counts: dict[str, int]) -> dict[str, Any]:
    code = stock.get("code", "")
    tr = float(stock.get("turnover_rate", 0.0) or 0.0)
    cap = float(stock.get("float_cap", 0.0) or 0.0)
    vr = float(stock.get("volume_ratio", 0.0) or 0.0)
    pattern = stock.get("price_pattern", "震荡")

    tr_score = 30 if tr >= 20 else (24 if tr >= 10 else (18 if tr >= 5 else 8))
    cap_score = 25 if cap <= 500 else (18 if cap <= 1000 else 10)
    vr_score = 30 if vr >= 3 else (24 if vr >= 2 else (18 if vr >= 1.5 else 8))
    pp_score = {
        "涨停": 5,
        "放量大涨": 4,
        "放量上攻": 4,
        "大涨": 3,
        "震荡": 2,
        "缩量震荡": 1,
        "大跌": 1,
        "放量大跌": 1,
        "跌停": 1,
    }.get(pattern, 2)

    repeat = int(recent_l2_counts.get(code, 0))
    penalty = -15 if repeat >= 4 else (-8 if repeat >= 2 else 0)

    total = tr_score + cap_score + vr_score + pp_score + penalty
    out = dict(stock)
    out["score"] = int(total)
    out["breakdown"] = {
        "turnover_rate": tr_score,
        "float_cap": cap_score,
        "volume_ratio": vr_score,
        "price_pattern": pp_score,
        "repeat_penalty": penalty,
    }
    return out


def apply_uniqueness(scored: list[dict[str, Any]]) -> dict[str, Any]:
    if not scored:
        return {
            "status": "no_candidates",
            "ratio": None,
            "top1": None,
            "top1_name": "",
            "top1_amount": 0.0,
            "top2": None,
            "top2_name": "",
            "top2_amount": 0.0,
            "passed_count": 0,
        }

    ranked = sorted(scored, key=lambda x: x.get("turnover_amount", 0.0), reverse=True)
    top1 = ranked[0]
    top2 = ranked[1] if len(ranked) > 1 else None
    a1 = float(top1.get("turnover_amount", 0.0) or 0.0)
    a2 = float(top2.get("turnover_amount", 0.0) or 0.0) if top2 else 0.0

    ratio = None
    if a2 > 0:
        ratio = a1 / a2

    if ratio is None:
        status = "strong"
    elif ratio >= 2.0:
        status = "strong"
    elif ratio >= UNIQUENESS_RATIO:
        status = "normal"
    else:
        status = "chaos"

    return {
        "status": status,
        "ratio": round(ratio, 4) if isinstance(ratio, float) and math.isfinite(ratio) else None,
        "top1": top1.get("code"),
        "top1_name": top1.get("name", ""),
        "top1_amount": round(a1, 2),
        "top2": top2.get("code") if top2 else None,
        "top2_name": top2.get("name", "") if top2 else "",
        "top2_amount": round(a2, 2),
        "passed_count": len(scored),
    }


def determine_signal(
    uni: dict[str, Any],
    holding: list[str],
    prev_signal: str,
    last_exit: dict[str, int],
    day_index: int,
    cooldown_days: int = 3,
) -> tuple[str, list[str]]:
    top1 = str(uni.get("top1") or "").strip()
    status = uni.get("status", "no_candidates")
    ratio = uni.get("ratio")

    # No valid candidates
    if not top1:
        if holding:
            return "EXIT_ALL", []
        return "WAIT", []

    # Chaos market, avoid fresh entries
    if status == "chaos" and int(uni.get("passed_count", 0) or 0) >= CHAOS_MIN_COUNT:
        if holding:
            return "EXIT_WARNING", holding
        return "WAIT", []

    if not holding:
        if status in {"strong", "normal"} and (ratio is None or ratio >= UNIQUENESS_RATIO):
            return "ENTRY", [top1]
        return "WAIT", []

    current = holding[0]
    if current == top1:
        if status in {"strong", "normal"}:
            return "HOLD", holding
        return "EXIT_WARNING", holding

    # Switch candidate with cooldown guard
    if day_index - int(last_exit.get(top1, -9999)) <= cooldown_days:
        return "HOLD", holding
    return "SWITCH", [top1]


def _send_tg_auto_push(signal_data: dict[str, Any], cfg: dict[str, Any]) -> None:
    if signal_data.get("_stale"):
        log.warning(
            "herd_signal_stale: skip_tg_auto_push reason=%s",
            signal_data.get("_stale_reason", ""),
        )
        return

    auto_push = str(cfg.get("HERD_TG_AUTO_PUSH", "true")).strip().lower() in {"1", "true", "yes", "on"}
    if not auto_push:
        return

    sig = signal_data.get("signal", "WAIT")
    if sig not in {"ENTRY", "SWITCH"}:
        return

    token = str(cfg.get("TG_BOT_TOKEN", "")).strip()
    chat_id = str(cfg.get("TG_CHAT_ID", "")).strip()
    if not token or not chat_id:
        return

    uni = signal_data.get("uniqueness", {}) or {}
    top1_code = uni.get("top1", "")
    top1_name = uni.get("top1_name", "")
    top1_amount = float(uni.get("top1_amount", 0.0) or 0.0)
    ratio = uni.get("ratio")

    score = 0
    for item in signal_data.get("layer2_candidates", []):
        if isinstance(item, dict) and str(item.get("code", "")) == str(top1_code):
            score = int(item.get("score", 0) or 0)
            break

    ratio_text = "N/A" if ratio is None else f"{float(ratio):.2f}"
    msg = (
        f"[Quant Herd] {sig} | {signal_data.get('date', '')}\n"
        f"Target: {top1_name}({top1_code})\n"
        f"Amount: {top1_amount:.1f}亿 | Ratio: {ratio_text} | Score: {score}"
    )

    try:
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        with httpx.Client(timeout=10.0) as client:
            resp = client.post(url, data={"chat_id": chat_id, "text": msg})
        if resp.status_code != 200:
            log.warning("TG auto-push failed: status=%d", resp.status_code)
    except Exception as exc:
        log.warning("TG auto-push failed: %s", type(exc).__name__)


def run_daily() -> dict[str, Any]:
    cfg = load_runtime_config()
    today = datetime.now().strftime("%Y-%m-%d")

    with open(LOCK_PATH, "w", encoding="utf-8") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)

        state = load_state_from_snapshot()
        if state.get("last_updated") == today and SIGNAL_PATH.exists():
            return _safe_read_json(SIGNAL_PATH, {})

        holding = list(state.get("holding", [])) if isinstance(state.get("holding"), list) else []
        prev_signal = str(state.get("prev_signal", "WAIT"))
        last_exit = dict(state.get("last_exit", {})) if isinstance(state.get("last_exit"), dict) else {}
        recent_l2_history = state.get("recent_l2_history", [])
        if not isinstance(recent_l2_history, list):
            recent_l2_history = []
        day_index_raw = int(state.get("day_index", 0) or 0)

        all_stocks, source_name, source_attempts = fetch_market_snapshot_with_fallback()
        if not all_stocks:
            stale_state = {
                "last_updated": today,
                "holding": holding,
                "prev_signal": prev_signal,
                "last_exit": last_exit,
                "recent_l2_history": recent_l2_history,
                "day_index": day_index_raw,
            }
            signal_data = build_dual_failure_fallback(
                today=today,
                state_out=stale_state,
                source_attempts=source_attempts,
            )
            _atomic_write_json(SIGNAL_PATH, signal_data)
            _atomic_write_json(STATE_PATH, stale_state)
            log.warning(
                "herd_signal_stale: signal=%s reason=%s source=%s",
                signal_data.get("signal", "WAIT"),
                signal_data.get("_stale_reason", ""),
                signal_data.get("_source", ""),
            )
            return signal_data

        hs300_codes = load_hs300_codes()

        layer1 = [
            s for s in all_stocks
            if s.get("turnover_amount", 0.0) >= LAYER1_AMOUNT_THRESHOLD and s.get("code") not in hs300_codes
        ]

        recent_l2_counts: dict[str, int] = {}
        for day_codes in recent_l2_history[-10:]:
            if not isinstance(day_codes, list):
                continue
            for code in day_codes:
                code_str = str(code).strip()
                if code_str:
                    recent_l2_counts[code_str] = recent_l2_counts.get(code_str, 0) + 1

        scored = []
        for s in layer1:
            rs = score_stock(s, recent_l2_counts)
            if rs["score"] >= SCORE_THRESHOLD:
                scored.append(rs)

        uni = apply_uniqueness(scored)

        day_index = day_index_raw + 1

        old_holding = list(holding)
        signal, holding = determine_signal(uni, holding, prev_signal, last_exit, day_index, cooldown_days=3)

        # R3 continuation: SWITCH must have non-empty holding, otherwise degrade to EXIT_ALL
        if signal == "SWITCH" and not holding:
            log.warning("herd_signal_degraded: switch_empty_holding")
            signal = "EXIT_ALL"
            holding = []

        if signal in {"EXIT_ALL", "SWITCH"} and old_holding:
            for code in old_holding:
                if code not in holding:
                    last_exit[code] = day_index

        day_l2_codes = [s.get("code", "") for s in scored if s.get("code")]
        recent_l2_history.append(day_l2_codes)
        if len(recent_l2_history) > 15:
            recent_l2_history = recent_l2_history[-15:]

        state_out = {
            "last_updated": today,
            "holding": holding,
            "prev_signal": signal,
            "last_exit": last_exit,
            "recent_l2_history": recent_l2_history,
            "day_index": day_index,
        }

        layer2_for_signal = sorted(scored, key=lambda x: x.get("turnover_amount", 0.0), reverse=True)
        signal_data = {
            "date": today,
            "trading_day": today,
            "signal_id": str(uuid.uuid4())[:8],
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "signal": signal,
            "holding": holding,
            "prev_holding": old_holding,
            "layer2_candidates": [
                {
                    "code": s.get("code", ""),
                    "name": s.get("name", ""),
                    "latest_price": round(float(s.get("latest_price", 0.0) or 0.0), 3),
                    "turnover_amount": round(float(s.get("turnover_amount", 0.0) or 0.0), 2),
                    "turnover_rate": round(float(s.get("turnover_rate", 0.0) or 0.0), 2),
                    "float_cap": round(float(s.get("float_cap", 0.0) or 0.0), 2),
                    "volume_ratio": round(float(s.get("volume_ratio", 0.0) or 0.0), 2),
                    "change_pct": round(float(s.get("change_pct", 0.0) or 0.0), 2),
                    "price_pattern": s.get("price_pattern", ""),
                    "score": int(s.get("score", 0) or 0),
                    "breakdown": s.get("breakdown", {}),
                }
                for s in layer2_for_signal
            ],
            "uniqueness": uni,
            "prev_signal": prev_signal,
            "strategy_version": "V3",
            "_source": source_name,
            "_source_attempts": source_attempts,
            "_stale": False,
            "_state": state_out,
        }

        _atomic_write_json(SIGNAL_PATH, signal_data)
        _atomic_write_json(STATE_PATH, state_out)

    # out of lock
    _send_tg_auto_push(signal_data, cfg)

    log.info(
        "quant_herd_daily done: signal=%s holding=%s l2=%d",
        signal_data.get("signal"),
        signal_data.get("holding"),
        len(signal_data.get("layer2_candidates", [])),
    )
    return signal_data


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    try:
        result = run_daily()
        print(
            "Signal: %s | Holding: %s | L2: %d"
            % (result.get("signal", "WAIT"), result.get("holding", []), len(result.get("layer2_candidates", [])))
        )
        raise SystemExit(0)
    except Exception as exc:
        log.exception("quant_herd_daily failed: %s", exc)
        raise SystemExit(1)
