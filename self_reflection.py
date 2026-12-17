"""Review intraday simulations against their session's close and update learning state."""

import fcntl
import hashlib
import json
import logging
import math
import os
import re
import signal
import time
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile
from unicodedata import normalize

from core.config_loader import load_runtime_config
from core.data_provider import get_provider
from core.http_client import post_file_with_retry
from core.llm_runtime import extract_chat_message_text, llm_completion_options
from core.memory_guard import PATTERN_METADATA_KEYS, validate_pattern_library, validate_stock_memory
from core.price_limit import get_price_limit_pct
from core.report_context_store import get_report_context_for_stock, load_report_context
from core.trading_calendar import MARKET_TZ
from utils.anti_spider import twin_dynamic_sleep

BASE_DIR = Path(os.environ.get("STOCK_BASE_DIR") or Path(__file__).resolve().parent)
DATA_DIR = BASE_DIR / "data"
MARKET_CLOSE_HOUR = 15
logger = logging.getLogger(__name__)

PATTERN_TAXONOMY = {
    "morning_trap_rebound": "Morning trap rebound that fails to confirm",
    "false_reclaim_support": "False reclaim above support then fade",
    "pressure_reject": "Rejected near resistance/pressure zone",
    "afternoon_fade": "Afternoon bounce fades into close",
    "weak_market_drag": "Weak market drags followers down",
    "gap_down_panic_reversal": "Gap-down panic then intraday repair",
    "vol_spike_fake_breakout": "Volume spike without follow-through",
    "vol_spike_breakout": "Volume spike with valid breakout",
    "trend_break_waterfall": "Trend break then waterfall selloff",
    "gap_up_fail": "Gap-up exhaustion and fade",
    "opening_pulse_fail": "Opening pulse quickly fails",
    "opening_pulse_breakout": "Opening pulse confirms breakout",
    "low_vol_grind_up": "Low-volume grind-up structure",
    "high_open_fade": "High-open then intraday fade",
    "oversold_repair": "Oversold repair bounce",
    "resistance_breakout": "Resistance breakout with follow-up",
    "support_breakdown": "Support breakdown confirmation",
    "range_fake_break": "Range fake break then mean reversion",
    "late_session_reversal": "Late-session reversal",
    "news_driven_spike": "News-driven short spike",
}
ALLOWED_MEMORY_TAGS = {
    "trap_prone", "independent_alpha", "early_panic_reversal", "afternoon_only_breakout",
    "pressure_rejection_no_chase", "high_open_pulse_fade", "oversold_repair_only", "low_buy_responsive",
}
ACTION_ORDER = ("WAIT", "HOLD", "SELL", "BUY")
SEVERITY = {"MILD": (0.3, "🟠"), "CLEAR": (0.6, "🟡"), "MAJOR": (1.0, "🔴")}
VERDICT_EMOJI = {"CORRECT": "✅", "WRONG": "❌", "MISSED": "⚠️", "LUCKY": "🍀"}
LLM_VERDICTS = tuple(VERDICT_EMOJI)
VERDICT_EMOJI.update({f"{grade}_{kind}": emoji for grade, (_, emoji) in SEVERITY.items() for kind in ("MISS", "WRONG")})
ALL_VERDICTS = VERDICT_EMOJI.keys()
FEEDBACK_SCOPE = "T+1_method_feedback"
FEEDBACK_NOTE = "T+1 方法修正反馈，用于回顾证据与判断流程，T+2 主线按当日证据独立判断。"
# [S2-D REVERSIBLE] Freeze production evolution memory persistence by default until
# historical pollution is cleaned and post-observation attribution is re-validated.
EVOLUTION_MEMORY_WRITE_FROZEN = True
PATTERN_DEDUP_CAP = 4096
_BOOL_TRUE = frozenset({"1", "true", "yes", "on"})
_BOOL_FALSE = frozenset({"0", "false", "no", "off"})


def is_evolution_memory_write_frozen(config=None):
    """[S2-D REVERSIBLE] Return True when production evolution memory writes are frozen."""
    raw = None
    if isinstance(config, dict) and "EVOLUTION_MEMORY_WRITE_FROZEN" in config:
        raw = config["EVOLUTION_MEMORY_WRITE_FROZEN"]
    elif "EVOLUTION_MEMORY_WRITE_FROZEN" in os.environ:
        raw = os.environ["EVOLUTION_MEMORY_WRITE_FROZEN"]
    if isinstance(raw, bool):
        return raw
    if raw is not None:
        token = str(raw).strip().lower()
        if token in _BOOL_FALSE:
            return False
        if token in _BOOL_TRUE:
            return True
    return EVOLUTION_MEMORY_WRITE_FROZEN


def _resolve_memory_write_frozen(frozen=None):
    if frozen is not None:
        return bool(frozen)
    if "EVOLUTION_MEMORY_WRITE_FROZEN" in os.environ:
        return is_evolution_memory_write_frozen()
    return False


def configure_logging(filename):
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        filename=BASE_DIR / filename, encoding="utf-8", level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )


def market_time(now=None):
    if now is None:
        return datetime.now(MARKET_TZ)
    return now.astimezone(MARKET_TZ) if now.tzinfo else now.replace(tzinfo=MARKET_TZ)


def normalize_market_date(value):
    """Return an ISO session date from a date, compact date or ISO timestamp."""
    try:
        if isinstance(value, datetime):
            normalized = market_time(value).date().isoformat()
            return normalized if re.fullmatch(r"\d{4}-\d{2}-\d{2}", normalized) else None
        if isinstance(value, date):
            return value.isoformat()
        if isinstance(value, str):
            raw = value.strip()
            if re.fullmatch(r"\d{4}-\d{1,2}-\d{1,2}", raw):
                return date(*map(int, raw.split("-"))).isoformat()
            if re.fullmatch(r"\d{8}", raw) or re.match(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:", raw):
                return market_time(datetime.fromisoformat(raw)).date().isoformat()
    except (ValueError, OverflowError):
        pass
    return None


def finite_number(value, default=None):
    if isinstance(value, bool):
        return default
    try:
        number = float(value)
        return number if math.isfinite(number) else default
    except (TypeError, ValueError, OverflowError):
        return default


def config_int(value, default, minimum=1):
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        return default
    return number if number >= minimum else default


def run_with_timeout(timeout, call):
    def timed_out(*_):
        raise TimeoutError(f"provider call exceeded {timeout:.2f}s")

    previous_delay, previous_interval = signal.getitimer(signal.ITIMER_REAL)
    previous = signal.signal(signal.SIGALRM, timed_out)
    started = time.monotonic()
    signal.setitimer(signal.ITIMER_REAL, min(timeout, previous_delay) if previous_delay else timeout)
    try:
        return call()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
        if previous_delay:
            signal.setitimer(signal.ITIMER_REAL, max(0.001, previous_delay - (time.monotonic() - started)), previous_interval)


def _unique_object(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate JSON field")
    return fields


def _json_number(raw):
    value = finite_number(raw)
    if value is None:
        raise ValueError("non-finite JSON number")
    return value


def decode_json(text):
    return json.loads(text, object_pairs_hook=_unique_object, parse_constant=_json_number, parse_float=_json_number)


JSON_FENCE = re.compile(r"```(?:json)?[ \t]*\r?\n(.*?)\r?\n[ \t]*```(?=[ \t]*(?:\r?\n|$))", re.I | re.S)


def parse_llm_object(text):
    if not isinstance(text, str):
        return None
    text = text.strip()
    fence = JSON_FENCE.fullmatch(text)
    try:
        payload = decode_json(fence[1] if fence else text)
    except (ValueError, RecursionError):
        return None
    return payload if isinstance(payload, dict) else None


def load_json(path, default, *, alternate=None):
    try:
        text = path.read_text(encoding="utf-8")
        # Old simulation archives could encode missing snapshot metrics as NaN.
        payload = json.loads(text, object_pairs_hook=_unique_object, parse_float=_json_number,
                             parse_constant=(lambda _: None) if type(default) is list else _json_number)
        if type(payload) not in (type(default), alternate):
            raise ValueError(f"expected {type(default).__name__}")
        return payload
    except FileNotFoundError:
        return default
    except (OSError, ValueError, RecursionError) as exc:
        logger.warning("无法读取 %s: %s", path, exc)
        return None


def write_text_atomic(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, encoding="utf-8", mode="w", delete=False) as temp:
        temporary = Path(temp.name)
        try:
            temp.write(text)
            temp.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def save_json(path, payload):
    write_text_atomic(path, json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False))


@contextmanager
def lock_data_directory(directory):
    """Serialize W4 read-modify-write operations across the two CLI processes."""
    directory.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        os.close(descriptor)


def create_llm_client(config, **options):
    from openai import OpenAI

    return OpenAI(
        api_key=config.get("LLM_API_KEY", ""),
        base_url=config.get("LLM_BASE_URL", "https://api.openai.com/v1"),
        **options,
    )


def request_llm(client, model, messages, temperature, options):
    return extract_chat_message_text(client.chat.completions.create(
        model=model, messages=messages, temperature=temperature, **options,
    ))


def call_llm_json(client, model, prompt, validate, *, options, temperature,
                  attempts, retry_delay, label, remaining=None):
    for attempt in range(attempts):
        request_options = options
        if remaining is not None:
            budget = remaining()
            if budget <= 0:
                return None
            request_options = {**options, "timeout": min(options["timeout"], budget)}
        try:
            text = request_llm(client, model, [{"role": "user", "content": prompt}], temperature, request_options)
            result = validate(parse_llm_object(text))
            if result is not None:
                return result
            logger.warning("%s 第%d/%d次输出未通过 JSON 校验", label, attempt + 1, attempts)
        except Exception as exc:
            logger.warning("%s 第%d/%d次请求失败 (%s)", label, attempt + 1, attempts, type(exc).__name__)
        if attempt + 1 < attempts:
            delay = min(retry_delay * (2 ** min(attempt, 4)), 5)
            time.sleep(min(delay, max(0, remaining())) if remaining else delay)
    return None


def send_telegram_document(bot_token, chat_id, path, caption, read_timeout):
    try:
        result = post_file_with_retry(
            f"https://api.telegram.org/bot{bot_token}/sendDocument",
            data={"chat_id": str(chat_id), "caption": caption},
            file_field="document", file_path=path, timeout=(10, read_timeout),
            max_retries=2, backoff_base_sec=1.0, backoff_factor=2.0, respect_retry_after=True,
        )
        if not result.ok:
            logger.warning("Telegram 发送失败: %s (status=%s, type=%s)", path.name, result.status_code, result.error_type)
    except Exception as exc:
        logger.warning("Telegram 发送失败: %s (%s)", path.name, type(exc).__name__)


def build_report_summary(bundle):
    selected = bundle.get("selected") or {}
    if not selected:
        return "无昨晚有效报告结论"
    scenarios = selected.get("scenarios") or {}
    return "\n".join(f"- {key}: {value or 'N/A'}" for key, value in (
        ("来源", bundle.get("selected_type")), ("结论", selected.get("final_decision")),
        ("战法", selected.get("trade_style")), ("主剧本", scenarios.get("primary")),
        ("副剧本", scenarios.get("secondary")), ("熔断线", scenarios.get("circuit_breaker")),
        ("核心逻辑", selected.get("reason")),
    ))


def report_fingerprint(bundle):
    return {
        "exists": bool(bundle.get("selected")), "selected_type": bundle.get("selected_type", ""),
        "evening_stock_exists": bool(bundle.get("evening_stock")), "watchlist_exists": bool(bundle.get("watchlist")),
    }


def normalize_daily_history(frame):
    """Use the provider's lots for volume. Normalize labels and session order only."""
    import pandas as pd

    if frame is None or frame.empty:
        return pd.DataFrame()
    frame = frame.rename(columns={
        "日期": "date", "开盘": "open", "收盘": "close", "最高": "high",
        "最低": "low", "成交量": "volume", "涨跌幅": "pct_chg", "换手率": "turnover",
    })
    if not {"date", "close"} <= set(frame.columns):
        return pd.DataFrame()
    frame = frame.assign(date=frame["date"].map(normalize_market_date))
    frame = frame.dropna(subset=["date"]).sort_values("date", kind="stable").drop_duplicates("date", keep="last").copy()
    for column in ("open", "close", "high", "low", "volume", "pct_chg"):
        if column in frame:
            frame[column] = pd.to_numeric(frame[column], errors="coerce")
    if "pct_chg" not in frame:
        frame["pct_chg"] = frame["close"].pct_change(fill_method=None) * 100
    return frame


def close_on_date(frame, session):
    history = normalize_daily_history(frame)
    if history.empty:
        return None
    rows = history.loc[history["date"] == session]
    if rows.empty:
        return None
    row = rows.iloc[0]
    close, change = finite_number(row["close"]), finite_number(row["pct_chg"])
    if close is None or close <= 0 or change is None:
        return None
    result = {"date": session, "close": close, "pct_change": change}
    for column in ("high", "low", "volume"):
        value = finite_number(row.get(column))
        if value is not None:
            result[column] = value
    return result


def _get_limit_pct(code, name="", trade_date=None):
    return get_price_limit_pct(code, normalize("NFKC", str(name or "")), normalize_market_date(trade_date))


def _apply_verdict_override(reflection, decision, pct_change, code, name="", trade_date=None,
                            obs_price=None, close_price=None):
    """Apply the board-normalized V9.0 penalties to an already validated verdict.

    [S2-D REVERSIBLE] F01 fix: when valid positive ``obs_price`` and ``close_price`` are
    provided, evaluate post-observation return ``(close / obs_price - 1) * 100`` instead of
    full-day prior-close ``pct_change``. Falls back to ``pct_change`` when omitted.
    """
    verdict = reflection.get("verdict") if isinstance(reflection, dict) else None
    obs = finite_number(obs_price)
    close = finite_number(close_price)
    if obs is not None and obs > 0 and close is not None and close > 0:
        change = (close / obs - 1.0) * 100.0
    else:
        change = finite_number(pct_change)
    if not isinstance(verdict, str) or verdict not in LLM_VERDICTS or decision not in ACTION_ORDER or change is None:
        return None
    ratio = change / _get_limit_pct(code, name, trade_date)
    multiplier = {"WAIT": 1.0, "SELL": 1.5, "BUY": -1.0, "HOLD": -0.75}[decision]
    effective = ratio * multiplier
    final = verdict
    for threshold, grade in ((0.8, "MAJOR"), (0.5, "CLEAR"), (0.3, "MILD")):
        if effective >= threshold:
            side = "MISS" if change > 0 else "WRONG"
            final = f"{grade}_{side}"
            break
    return {**reflection, "llm_verdict": verdict, "verdict": final}


REFLECTION_ENUMS = {
    "verdict": LLM_VERDICTS,
    "report_verdict": ("ALIGNED", "CONFLICT", "MISSING", "UNKNOWN"),
    "execution_alignment": ("ALIGNED", "DEVIATED", "UNKNOWN"),
}
REFLECTION_TEXT = ("consistency", "profit_if_acted", "root_cause", "lesson", "report_error_reason", "execution_error_reason")
REFLECTION_PROMPT = """复核 A 晚间方针、B 盘中轨迹、C 同日收盘和 R 昨晚报告。指出转折、错过或回避的证据，区分报告判断偏差与执行偏差，归纳可复用的个股教训。
只返回 JSON 对象。consistency、profit_if_acted、root_cause、lesson、report_error_reason、execution_error_reason 为简短文本，无偏差填 none。
pattern_update 为 {should_update: 布尔, pattern_key: 枚举键}，memory_update 为 {should_update: 布尔, tag: 枚举标签, note: 文本}，无需更新时键或标签留空。"""


def _pattern_key(raw):
    if not raw or len(raw) > 80 or not raw.isprintable() or raw in PATTERN_METADATA_KEYS:
        return None
    if raw in PATTERN_TAXONOMY:
        return raw
    tokens = set(raw.replace("-", "_").split("_"))
    matches = {key: len(tokens & set(key.split("_"))) for key in PATTERN_TAXONOMY}
    best = max(matches, key=matches.get)
    return best if matches[best] >= 2 and list(matches.values()).count(matches[best]) == 1 else None


def _normalize_reflection_payload(payload):
    if not isinstance(payload, dict):
        return None
    for key, allowed in REFLECTION_ENUMS.items():
        value = payload.get(key)
        if not isinstance(value, str) or value not in allowed:
            return None
    if any(not isinstance(payload.get(key), str) or not payload[key].strip() for key in REFLECTION_TEXT):
        return None
    pattern, memory = payload.get("pattern_update"), payload.get("memory_update")
    if any(not isinstance(update, dict) or type(update.get("should_update")) is not bool for update in (pattern, memory)):
        return None
    key, tag, note = pattern.get("pattern_key"), memory.get("tag"), memory.get("note")
    if not all(isinstance(value, str) for value in (key, tag, note)):
        return None
    canonical = _pattern_key(key) if pattern["should_update"] else ""
    if canonical is None or (memory["should_update"] and tag not in ALLOWED_MEMORY_TAGS):
        return None
    return {
        **{field: payload[field] for field in (*REFLECTION_ENUMS, *REFLECTION_TEXT)},
        "pattern_update": {"should_update": pattern["should_update"], "pattern_key": canonical},
        "memory_update": {"should_update": memory["should_update"], "tag": tag, "note": note},
    }


def llm_reflect_trajectory(client, model, sims, result_c, report_summary, config, remaining):
    first = sims[0]
    code, name = first["code"], first.get("name", "")
    plan = first.get("context_fingerprint") or {}
    herd_label = "无"
    try:
        from core.daemon_pit import PITCutoff
        from core.herd_signal_loader import is_herd_active, load_herd_signal

        signal = load_herd_signal(cutoff=PITCutoff(market_time()))
        if signal.get("stale") and signal.get("meta", {}).get("exists"):
            herd_label = "不可用（未验证）"
        if is_herd_active(signal):
            holding = [str(x).strip() for x in signal.get("holding", []) if str(x).strip()]
            uniqueness = signal.get("uniqueness", {})
            uniqueness = uniqueness if isinstance(uniqueness, dict) else {}
            target = holding[0] if holding else str(uniqueness.get("top1") or "")
            if target:
                top_name = uniqueness.get("top1_name") if target == uniqueness.get("top1") else None
                label = top_name or (name if target == code else "") or "?"
                herd_label = f"{signal['signal']} | {label}({target})"
    except Exception:
        pass

    trajectory = []
    for sim in sims:
        snap = sim.get("snapshot") or {}
        trajectory.append(
            f"{sim['timestamp']} {sim['simulated_decision']}({sim.get('confidence', 0)}%) "
            f"量比={snap.get('vol_ratio', 'N/A')} 乖离={snap.get('ma_bias', 'N/A')} "
            f"{str(sim.get('llm_reason') or '')[:30]}"
        )
    enums = "\n".join(f"{key}: {'/'.join(values)}" for key, values in REFLECTION_ENUMS.items())
    prompt = "\n".join((
        REFLECTION_PROMPT, enums, f"pattern_key: {', '.join(PATTERN_TAXONOMY)}",
        f"tag: {', '.join(sorted(ALLOWED_MEMORY_TAGS))}", f"{name}({code}) | A={plan} | 抱团={herd_label}",
        f"C={result_c['date']} 收盘 {result_c['close']}，涨跌 {result_c['pct_change']:.2f}%",
        f"R={report_summary}", "B:", *trajectory,
    ))
    return call_llm_json(
        client, model, prompt, _normalize_reflection_payload, temperature=0.3,
        options=llm_completion_options(config, "REFLECTION_MAX_COMPLETION_TOKENS", 8000,
                                       timeout=config_int(config.get("REFLECTION_LLM_TIMEOUT_SEC"), 180)),
        attempts=1 + config_int(config.get("REFLECTION_LLM_MAX_RETRIES"), 2, minimum=0),
        retry_delay=2, label=f"轨迹复盘 {code}", remaining=remaining,
    )


def _pick_representative_action(sims):
    latest = max((normalize_market_date(s.get("timestamp")) or "" for s in sims), default="")
    actions = (str(sim.get("simulated_decision", "")).upper().strip() for sim in sims
               if (normalize_market_date(sim.get("timestamp")) or "") == latest)
    counts = Counter(action if action in ACTION_ORDER else "WAIT" for action in actions)
    return max(ACTION_ORDER, key=counts.__getitem__)


def _pick_representative_sim(sims, action):
    latest = max((normalize_market_date(s.get("timestamp")) or "" for s in sims), default="")
    for sim in sims:
        if (normalize_market_date(sim.get("timestamp")) or "") == latest and (
            str(sim.get("simulated_decision", "")).upper().strip() == action
        ):
            return sim
    return sims[0]


def _pattern_observation_key(timestamp, code):
    raw = f"{timestamp}\0{code}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def update_pattern_library(reflection, sim, *, frozen=None):
    # [S2-D REVERSIBLE] Honor explicit/env write freeze before touching pattern_library.json.
    if _resolve_memory_write_frozen(frozen):
        logger.info("[S2-D REVERSIBLE] 进化记忆写入已冻结，跳过 pattern_library.json 更新 (%s)", sim.get("code"))
        return
    update = reflection["pattern_update"]
    key = update["pattern_key"]
    if update["should_update"] is not True or key not in PATTERN_TAXONOMY or reflection["verdict"] not in ALL_VERDICTS:
        return
    path = DATA_DIR / "pattern_library.json"
    library = load_json(path, {})
    if library is None:
        raise ValueError("invalid pattern library JSON")
    entry = library.setdefault(key, {
        "description": PATTERN_TAXONOMY[key], "total_calls": 0, "success_calls": 0, "examples": [],
    })
    total, successes = entry.get("total_calls"), entry.get("success_calls")
    if type(total) is not int or type(successes) is not int or not 0 <= successes <= total:
        raise ValueError("invalid pattern counters")
    examples = entry.setdefault("examples", [])
    obs_key = _pattern_observation_key(sim["timestamp"], sim["code"])
    # [S2-D REVERSIBLE] F02 fix: keep bounded dedup digest history beyond the 10-item examples window.
    seen_keys = [item for item in (entry.get("seen_keys") or []) if isinstance(item, str)]
    for item in examples:
        if isinstance(item, dict) and item.get("date") is not None and item.get("code") is not None:
            item_key = _pattern_observation_key(item["date"], item["code"])
            if item_key not in seen_keys:
                seen_keys.append(item_key)
    if obs_key in seen_keys or any(
        item.get("date") == sim["timestamp"] and item.get("code") == sim["code"] for item in examples
    ):
        return
    verdict = reflection["verdict"]
    success = verdict in {"CORRECT", "LUCKY"}
    entry["total_calls"] += 1
    entry["success_calls"] += int(success)
    entry["win_rate"] = round(entry["success_calls"] / entry["total_calls"], 3)
    entry["last_updated"] = market_time().date().isoformat()
    entry["feedback_scope"] = FEEDBACK_SCOPE
    entry["seen_keys"] = (seen_keys + [obs_key])[-PATTERN_DEDUP_CAP:]
    entry["examples"] = (examples + [{
        "date": sim["timestamp"], "code": sim["code"], "action": sim["simulated_decision"],
        "raw_verdict": verdict, "is_success": success,
    }])[-10:]
    if entry["total_calls"] >= 5:
        rate = entry["win_rate"]
        entry["verdict"] = "AVOID" if rate < 0.3 else "TRUST" if rate > 0.7 else "NEUTRAL"
    valid, reason = validate_pattern_library(library)
    if not valid:
        save_json(BASE_DIR / "quarantine" / f"pattern_{time.time_ns()}.json", {"reason": reason, "payload": library})
        raise ValueError(reason)
    if path.exists():
        write_text_atomic(DATA_DIR / "snapshots" / f"pattern_library.{time.time_ns()}.json", path.read_text(encoding="utf-8"))
    save_json(path, library)
    logger.info("Pattern 更新 %s: %d 次, 胜率 %.0f%%", key, entry["total_calls"], 100 * entry["win_rate"])


def update_stock_memory(reflection, sim, actual, *, frozen=None):
    # [S2-D REVERSIBLE] Honor explicit/env write freeze before touching stock_memory.json.
    if _resolve_memory_write_frozen(frozen):
        logger.info("[S2-D REVERSIBLE] 进化记忆写入已冻结，跳过 stock_memory.json 更新 (%s)", sim.get("code"))
        return
    update = reflection["memory_update"]
    if update["should_update"] is not True or update["tag"] not in ALLOWED_MEMORY_TAGS:
        return
    path = DATA_DIR / "stock_memory.json"
    memory = load_json(path, {})
    if memory is None or not validate_stock_memory(memory)[0]:
        raise ValueError("invalid stock memory JSON or schema")
    entry = memory.setdefault(sim["code"], {"name": sim.get("name", ""), "tags": [], "personality": {}, "trap_history": []})
    session = actual["date"]
    calls = entry.get("last_calls", [])
    if any(call.get("date") == session for call in calls):
        return
    tags = entry["tags"]
    weights = entry.setdefault("tag_weights", {tag: 1.0 for tag in tags})
    tag = update["tag"]
    if tag not in tags:
        tags.append(tag)
        weights[tag] = 1.0
    if tag == "independent_alpha" and "trap_prone" in weights:
        weights["trap_prone"] = max(0.0, weights["trap_prone"] - 0.3)
    entry["tags"] = [tag for tag in tags if weights.get(tag, 1.0) >= 0.3]
    if update["note"]:
        entry["trap_history"] = (entry["trap_history"] + [f"{session} {update['note']}"])[-20:]
    entry["last_updated"] = market_time().date().isoformat()
    entry["last_calls"] = calls[-4:] + [{
        "date": session, "action": sim["simulated_decision"], "confidence": sim.get("confidence", 0),
        "actual_next_day_pct": round(actual["pct_change"], 2),
        "verdict": "RIGHT" if reflection["verdict"] in {"CORRECT", "LUCKY"} else "WRONG",
        "miss_reason": reflection["lesson"],
    }]
    save_json(path, memory)


def generate_report(session, groups, outcomes, simulations, *, frozen=None):
    counts = Counter(result[0]["verdict"] for result in outcomes.values())
    correct, total = counts["CORRECT"], sum(counts.values())
    wrong = counts["WRONG"] + sum(counts[f"{grade}_WRONG"] for grade in SEVERITY)
    missed = counts["MISSED"] + sum(counts[f"{grade}_MISS"] for grade in SEVERITY)
    memory_frozen = _resolve_memory_write_frozen(frozen)
    lines = [
        "# 🧬 V9.0 进化复盘报告", f"**日期**: {session}", FEEDBACK_NOTE,
        f"**唯一股票数**: {len(groups)} (复盘成功: {total}, 未完成: {len(groups) - total})",
        f"**模拟决策条目**: {len(simulations)}",
        f"**长期记忆写入状态**: {'已冻结 [S2-D REVERSIBLE]' if memory_frozen else '已启用'}",
        "", "## 📊 总览",
        "| 指标 | 数值 |", "|------|------|", f"| ✅ 判断正确 | {correct} |",
        f"| ❌ 判断错误 (总计) | {wrong} |", f"| ⚠️ 错过机会 (总计) | {missed} |",
    ]
    for verdict in ("WRONG", "MISSED", *(f"{grade}_{kind}" for kind in ("WRONG", "MISS") for grade in SEVERITY)):
        if counts[verdict]:
            lines.append(f"| ↳ {VERDICT_EMOJI[verdict]} {verdict} | {counts[verdict]} |")
    if total:
        penalty = sum(weight * (counts[f"{grade}_MISS"] + counts[f"{grade}_WRONG"]) for grade, (weight, _) in SEVERITY.items())
        lines.extend((f"| 📈 原始准确率 | {correct / total:.1%} |", f"| 📊 加权准确率 | {(correct - penalty) / total:.1%} |"))
    lines.extend(("", "## 📝 逐笔复盘"))
    for code, (ref, actual) in outcomes.items():
        sim = groups[code][-1]
        verdict = ref["verdict"]
        lines.extend((
            "", f"### {sim.get('name', '?')} ({code}) {VERDICT_EMOJI[verdict]}",
            f"- 盘中决策 (B): {sim['simulated_decision']}，量比 {(sim.get('snapshot') or {}).get('vol_ratio', 'N/A')}",
            f"- 收盘涨跌 (C): {actual['date']} {actual['pct_change']:.2f}%",
            f"- 判定: {verdict}" + (f"（LLM={ref['llm_verdict']}）" if ref["llm_verdict"] != verdict else ""),
            f"- R 对齐: report={ref['report_verdict']} | execution={ref['execution_alignment']}",
            f"- 归因: {ref['root_cause']}", f"- 教训: {ref['lesson']}",
        ))
        for field, title in (("report_error_reason", "报告偏差原因"), ("execution_error_reason", "执行偏差原因")):
            if ref[field].lower() != "none":
                lines.append(f"- {title}: {ref[field]}")
    if simulations:
        by_observation = {}
        for archive in sorted(DATA_DIR.glob("simulation_archive_*.json"))[-60:]:
            for sim in load_json(archive, []) or []:
                if isinstance(sim, dict):
                    by_observation[str(sim.get("timestamp")), str(sim.get("code"))] = sim
        for sim in simulations:
            by_observation[str(sim.get("timestamp")), str(sim.get("code"))] = sim
        days = {key: normalize_market_date(key[0]) for key in by_observation}
        recent = set(sorted({day for day in days.values() if day and day <= session})[-60:])
        samples = [sim for key, sim in by_observation.items() if days[key] in recent]
        if samples:
            actions = Counter(s.get("simulated_decision", "WAIT") for s in samples)
            dist = {action: actions[action] for action in ("BUY", "HOLD", "WAIT", "SELL")}
            avg = sum(finite_number(s.get("confidence"), 0) for s in samples) / len(samples)
            lines.extend(("", "## 📊 校准统计 (最近 60 个交易日)", f"- 总次数: {len(samples)}",
                          f"- BUY/HOLD/WAIT/SELL: {'/'.join(map(str, dist.values()))}", f"- 平均置信度: {avg:.1f}%"))
            if memory_frozen:
                logger.info("[S2-D REVERSIBLE] 进化记忆写入已冻结，跳过 llm_calibration.json 更新")
            else:
                # [S2-D REVERSIBLE] F03 fix: declare explicit null accuracy fields when no 60d/5d outcome ledger exists.
                save_json(DATA_DIR / "llm_calibration.json", {
                    "window": 60,
                    "buy_accuracy": None,
                    "sell_accuracy": None,
                    "recent_buy_accuracy": None,
                    "verified_session_outcomes": total,
                    "stats": {"total": len(samples), "dist": dist, "avg_conf": round(avg, 1)},
                    "updated": session,
                })
    path = BASE_DIR / "reports" / "training_report" / f"training_report_{session}.md"
    write_text_atomic(path, "\n".join(lines) + "\n")
    return path


def _reflection_groups(simulations, now):
    now = market_time(now)
    today = now.date().isoformat()
    by_day = defaultdict(list)
    for sim in simulations:
        if not isinstance(sim, dict) or not isinstance(sim.get("timestamp"), str):
            continue
        session = normalize_market_date(sim["timestamp"])
        if session and (session < today or session == today and now.hour >= MARKET_CLOSE_HOUR):
            by_day[session].append(sim)
    groups = {}
    for session in sorted(by_day)[-5:]:
        day_groups = defaultdict(list)
        for sim in by_day[session]:
            code = sim.get("code")
            if isinstance(code, str) and re.fullmatch(r"\d{6}", code) and sim.get("simulated_decision") in ACTION_ORDER:
                day_groups[code].append(sim)
        groups.update({code: sorted(records, key=lambda sim: sim["timestamp"]) for code, records in day_groups.items()})
    return groups


def fetch_session_close(provider, code, session, timeout):
    start = (date.fromisoformat(session) - timedelta(days=10)).isoformat()
    result = run_with_timeout(timeout, lambda: provider.fetch_hist(code, start, session))
    return close_on_date(result.data, session) if result.ok and not result.stale else None


def _archive_reflections(target, run_date, outcomes):
    archive_path = DATA_DIR / f"simulation_archive_{run_date}.json"
    with lock_data_directory(DATA_DIR):
        records, archive = load_json(target, []), load_json(archive_path, [])
        if records is None or archive is None:
            return
        completed, pending = [], []
        for sim in records:
            result = outcomes.get(sim.get("code")) if isinstance(sim, dict) and isinstance(sim.get("code"), str) else None
            session = normalize_market_date(sim.get("timestamp")) if result else None
            bucket = completed if result and session == result[1]["date"] else pending
            bucket.append(sim)
        save_json(archive_path, archive + [sim for sim in completed if sim not in archive])
        save_json(target, pending)


def judge_day():
    configure_logging("reflection.log")
    now = market_time()
    today = now.date().isoformat()
    sim_path = DATA_DIR / "intraday_simulation.json"
    records = load_json(sim_path, [])
    simulations = [record for record in records or [] if isinstance(record, dict)]
    config = load_runtime_config()
    memory_frozen = is_evolution_memory_write_frozen(config)
    groups = _reflection_groups(simulations, now)
    if not groups:
        generate_report(today, groups, {}, simulations, frozen=memory_frozen)
        return
    try:
        client = create_llm_client(config, max_retries=0)
    except Exception:
        logger.exception("LLM 客户端初始化失败")
        return
    model = config.get("LLM_MODEL", "your-model-name")
    remaining_close = config_int(config.get("REFLECTION_CLOSE_FETCH_BUDGET_SEC"), 5400)
    call_timeout = config_int(config.get("REFLECTION_CLOSE_FETCH_CALL_TIMEOUT_SEC"), 8)
    deadline = time.monotonic() + config_int(config.get("REFLECTION_MAX_RUNTIME_SEC"), 5400)
    context = load_report_context() if config.get("ENABLE_REPORT_CONTEXT_FOR_REFLECTION", True) else {}
    provider = get_provider()
    outcomes = {}

    with client:
        for code, sims in groups.items():
            remaining = deadline - time.monotonic()
            if min(remaining, remaining_close) <= 0:
                break
            session = normalize_market_date(sims[0]["timestamp"])
            started = time.monotonic()
            try:
                actual = fetch_session_close(provider, code, session, min(call_timeout, remaining, remaining_close))
            except Exception as exc:
                logger.warning("获取 %s %s 收盘失败: %s", code, session, exc)
                continue
            finally:
                remaining_close -= time.monotonic() - started
            if actual is None:
                logger.warning("%s 缺少 %s 收盘证据，保留模拟记录", code, session)
                continue
            twin_dynamic_sleep("interval")
            # A stored report generated later cannot explain an older session.
            latest = {
                kind: report for kind, report in context.get("latest", {}).items()
                if isinstance(report, dict)
                and (normalize_market_date(report.get("trade_date")) or "9999") < session
                and (normalize_market_date(report.get("generated_at")) or "9999") <= session
            }
            bundle = get_report_context_for_stock({"latest": latest}, code, today=session)
            reflection = llm_reflect_trajectory(client, model, sims, actual, build_report_summary(bundle),
                                                config, lambda: deadline - time.monotonic())
            if reflection is None:
                continue
            action = _pick_representative_action(sims)
            rep_sim = _pick_representative_sim(sims, action)
            obs_price = finite_number((rep_sim.get("snapshot") or {}).get("price"))
            reflection = _apply_verdict_override(
                reflection, action, actual["pct_change"], code,
                rep_sim.get("name", ""), session,
                obs_price=obs_price, close_price=actual.get("close"),
            )
            if reflection is None:
                continue
            representative = {**rep_sim, "simulated_decision": action,
                              "confidence": max(finite_number(s.get("confidence"), 0) for s in sims)}
            try:
                if memory_frozen:
                    logger.info("[S2-D REVERSIBLE] 进化记忆写入已冻结，跳过 %s 长期记忆写盘", code)
                else:
                    with lock_data_directory(DATA_DIR):
                        update_pattern_library(reflection, representative, frozen=False)
                        update_stock_memory(reflection, representative, actual, frozen=False)
            except (TypeError, ValueError, KeyError, AttributeError, OSError) as exc:
                logger.warning("%s 学习状态更新失败: %s", code, exc)
                continue
            outcomes[code] = (reflection, actual)

    report = generate_report(today, groups, outcomes, simulations, frozen=memory_frozen)
    if outcomes:
        _archive_reflections(sim_path, today, outcomes)
    logger.info("盘后复盘完成: %d/%d，报告 %s", len(outcomes), len(groups), report)
    if config.get("TG_BOT_TOKEN") and config.get("TG_CHAT_ID"):
        send_telegram_document(config["TG_BOT_TOKEN"], config["TG_CHAT_ID"], report, f"🧬 盘后进化复盘完成 ({today})", 30)


if __name__ == "__main__":
    judge_day()
