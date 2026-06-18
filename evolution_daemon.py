"""
[V8.0] 盘中静默模拟守护进程 (Evolution Daemon)
L1-L5 五层认知架构:
  L1 本能层 → 数据有效性过滤 (停牌/异常跳过)
  L2 直觉层 → Python 量比/乖离硬计算 (唤醒阈值过滤)
  L3 推理层 → LLM 介入 (读取个股记忆)
  L4 决策层 → LLM 模拟 BUY/WAIT
  L5 元认知层 → 快照落盘 (含 vol_ratio, 防未来函数泄露)

运行方式: crontab 09:25 启动, 15:05 pkill -f evolution_daemon.py
"""
import os
import json
from core.config_loader import load_runtime_config
from core.report_context_store import load_report_context, get_report_context_for_stock
import time
import random
import re
import logging
from datetime import datetime, timedelta
try:
    from zoneinfo import ZoneInfo
    _TZ_SH = ZoneInfo("Asia/Shanghai")
except ImportError:
    _TZ_SH = None
from pathlib import Path
from collections import defaultdict
from zoneinfo import ZoneInfo

import akshare as ak
from core.data_provider import get_provider
import pandas as pd

from stock_analyzer import StockTrendAnalyzer
import requests
from utils.anti_spider import twin_dynamic_sleep, get_random_headers

try:
    from core.myquant_bridge import MyQuantBridge
    from core.mq_signal_handler import MQSignalHandler
    from core.mq_stock_ranker import MQStockRanker
    HAS_MQ_STACK = True
except Exception:
    MyQuantBridge = None
    MQSignalHandler = None
    MQStockRanker = None
    HAS_MQ_STACK = False

try:
    from core.herd_signal_loader import is_herd_active, load_herd_signal as _load_herd_signal_core
except Exception:
    def _load_herd_signal_core(max_staleness_days: int = 1):  # type: ignore[override]
        return {}

    def is_herd_active(hs):  # type: ignore[override]
        return bool(isinstance(hs, dict) and hs.get("signal") not in {None, "", "WAIT"})

# === [Anti-Ban] Global User-Agent Monkeypatch ===
def get_random_ua():
    user_agents = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0", 
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15"
    ]
    return random.choice(user_agents)

_original_request = requests.Session.request

def patched_request(self, method, url, *args, **kwargs):
    kwargs.setdefault('headers', {})
    if 'User-Agent' not in kwargs['headers'] or 'python' in kwargs['headers']['User-Agent']:
        kwargs['headers']['User-Agent'] = get_random_ua()
    return _original_request(self, method, url, *args, **kwargs)

requests.Session.request = patched_request

# === 日志配置 ===
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('evolution.log', encoding='utf-8'),
    ]
)
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"
EMAIL_STOCKS_PATH = BASE_DIR / "email_stocks.json"
ROTATION_POOL_PATH = DATA_DIR / "rotation_pool.json"
ROTATION_POOL_MAX_AGE_HOURS = int(os.getenv("ROTATION_POOL_MAX_AGE_HOURS", "36"))
SGT = ZoneInfo("Asia/Singapore")

_HERD_SIGNAL_CACHE: dict = {}
_HERD_SIGNAL_CACHE_TS: float = 0.0
_HERD_SIGNAL_CACHE_TTL: float = 10.0  # seconds


def _load_herd_signal() -> dict:
    global _HERD_SIGNAL_CACHE, _HERD_SIGNAL_CACHE_TS
    now_ts = time.time()
    if now_ts - _HERD_SIGNAL_CACHE_TS < _HERD_SIGNAL_CACHE_TTL and _HERD_SIGNAL_CACHE:
        return _HERD_SIGNAL_CACHE
    _HERD_SIGNAL_CACHE = _load_herd_signal_core()
    _HERD_SIGNAL_CACHE_TS = now_ts
    return _HERD_SIGNAL_CACHE


# ==================== 工具函数 ====================

def load_config():
    """Load merged runtime config (.env + config schema + env override)."""
    return load_runtime_config()


def load_json(filepath):
    """安全加载 JSON (dict 或 list)"""
    try:
        with open(filepath, 'r', encoding='utf-8') as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        # 根据文件名推断默认类型
        if 'simulation' in str(filepath):
            return []
        return {}


def save_json(filepath, data):
    """安全保存 JSON"""
    filepath = Path(filepath)
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def append_to_json(filepath, record):
    """追加记录到 JSON 数组"""
    data = load_json(filepath)
    if not isinstance(data, list):
        data = []
    data.append(record)
    save_json(filepath, data)


def is_trading_time():
    """判断当前是否在 A 股交易时间内 (09:30-11:30, 13:00-15:00)"""
    now = datetime.now()
    if now.weekday() >= 5:  # 周末
        return False
    hour, minute = now.hour, now.minute
    t = hour * 60 + minute
    morning = (9 * 60 + 30 <= t <= 11 * 60 + 30)
    afternoon = (13 * 60 <= t <= 15 * 60)
    return morning or afternoon


def _extract_codes(payload, key="codes"):
    """从 dict/list 结构中抽取 6 位股票代码。"""
    if isinstance(payload, list):
        raw = payload
    elif isinstance(payload, dict):
        raw = payload.get(key, [])
    else:
        raw = []

    out = []
    for item in raw:
        code = str(item).strip()
        if re.fullmatch(r"\d{6}", code):
            out.append(code)
    return out


def _is_rotation_pool_fresh(rotation_data):
    """
    轮动池新鲜度判断：
    1) trade_date == today（SGT）
    2) 或 generated_at 距今 <= ROTATION_POOL_MAX_AGE_HOURS
    """
    if not isinstance(rotation_data, dict):
        return False

    now = datetime.now(SGT)

    trade_date = str(rotation_data.get("trade_date", "")).strip()
    if trade_date:
        try:
            td = datetime.strptime(trade_date, "%Y-%m-%d").date()
            if td == now.date():
                return True
        except Exception:
            pass

    generated_at = str(rotation_data.get("generated_at", "")).strip()
    if generated_at:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
            try:
                gt = datetime.strptime(generated_at[:19], fmt)
                age_hours = (now.replace(tzinfo=None) - gt).total_seconds() / 3600
                if age_hours <= ROTATION_POOL_MAX_AGE_HOURS:
                    return True
            except Exception:
                continue

    return False


def get_watch_list():
    """
    获取监控池（统一链路）:
    - B类: 自选股 (target_stocks.json)
    - A类当日: email_stocks.json.codes
    - A类轮动: data/rotation_pool.json.selected_codes（新鲜时）
    - 抱团信号: quant_herd_signal (ENTRY/HOLD/SWITCH/EXIT_WARNING 时注入)
    - 兼容 fallback: data/market_sentiment.json.hot_stocks
    """
    target_codes = _extract_codes(load_json(BASE_DIR / "target_stocks.json"), key="codes")
    email_codes = _extract_codes(load_json(EMAIL_STOCKS_PATH), key="codes")

    rotation_codes = []
    rotation_data = load_json(ROTATION_POOL_PATH)
    if _is_rotation_pool_fresh(rotation_data):
        rotation_codes = _extract_codes(rotation_data, key="selected_codes")
        if not rotation_codes:
            rotation_codes = _extract_codes(rotation_data, key="codes")
    else:
        logger.info("ℹ️ rotation_pool 不新鲜或不存在，跳过轮动扩池")

    legacy_hot = []
    legacy = load_json(DATA_DIR / "market_sentiment.json")
    if isinstance(legacy, dict):
        legacy_hot = _extract_codes({"codes": legacy.get("hot_stocks", [])}, key="codes")

    herd_codes = []
    try:
        cfg = load_config()
        herd_enabled = str(cfg.get("HERD_AWAKENING_ENABLED", "true")).strip().lower() in {"1", "true", "yes", "on"}
        if herd_enabled:
            hs = _load_herd_signal()
            if is_herd_active(hs):
                sig = str(hs.get("signal", "WAIT"))
                if sig in {"ENTRY", "HOLD", "SWITCH", "EXIT_WARNING"}:
                    holding_codes = [str(x).strip() for x in hs.get("holding", []) if str(x).strip()]
                    l2_codes = [
                        str(c.get("code", "")).strip()
                        for c in hs.get("layer2_candidates", [])
                        if isinstance(c, dict) and str(c.get("code", "")).strip()
                    ]
                    herd_codes = sorted(set(holding_codes) | set(l2_codes))
    except Exception as exc:
        logger.warning("[Herd] get_watch_list injection failed (%s): %s", type(exc).__name__, exc)

    stocks = sorted(
        set(target_codes) | set(email_codes) | set(rotation_codes) | set(herd_codes) | set(legacy_hot)
    )

    MAX_WATCH = 40
    if len(stocks) > MAX_WATCH:
        def _ordered_unique(codes):
            seen = set()
            ordered = []
            for code in codes:
                code_str = str(code).strip()
                if not code_str or code_str in seen:
                    continue
                seen.add(code_str)
                ordered.append(code_str)
            return ordered

        prioritized = []
        for bucket in (
            _ordered_unique(target_codes),
            _ordered_unique(email_codes),
            _ordered_unique(rotation_codes),
            _ordered_unique(herd_codes),
            _ordered_unique(legacy_hot),
        ):
            for code in bucket:
                if code not in prioritized:
                    prioritized.append(code)

        original_total = len(stocks)
        stocks = prioritized[:MAX_WATCH]
        logger.warning(
            "⚠️ 监控池超上限: total=%d cap=%d truncated=%d (priority=target>email>rotation>legacy)",
            original_total,
            MAX_WATCH,
            original_total - len(stocks),
        )

    logger.info(
        "📋 监控池组成: target=%d email=%d rotation=%d herd=%d legacy=%d total=%d",
        len(target_codes), len(email_codes), len(rotation_codes), len(herd_codes), len(legacy_hot), len(stocks)
    )
    return stocks


def fetch_history_batch(codes):
    """
    批量获取历史日线数据 (每只60天)
    通过 data_provider 统一入口获取，内置 circuit breaker 和 fallback。
    返回 {code: DataFrame} 字典。一天只需调用一次。
    列名统一为: date, open, close, high, low, volume
    """
    history_cache = {}
    dp = get_provider()
    end_date = datetime.now().strftime("%Y-%m-%d")
    start_date = (datetime.now() - timedelta(days=90)).strftime("%Y-%m-%d")

    for code in codes:
        try:
            result = dp.fetch_hist(code, start_date, end_date)
            if not result.ok or result.data is None or result.data.empty:
                logger.warning(f"data_provider fetch_hist 失败 ({code}): {result.error_code}")
                twin_dynamic_sleep("interval")
                continue

            df = result.data

            # 统一列名 (兼顾 akshare 不同源的返回列名)
            col_map = {
                '日期': 'date', '开盘': 'open', '收盘': 'close',
                '最高': 'high', '最低': 'low', '成交量': 'volume',
                '涨跌幅': 'pct_chg', '换手率': 'turnover'
            }
            df = df.rename(columns=col_map)

            # 源可能缺 pct_chg，计算补全
            if 'pct_chg' not in df.columns and 'close' in df.columns:
                df['pct_chg'] = df['close'].pct_change() * 100

            # 确保必需字段均存在
            required_cols = ['date', 'open', 'high', 'low', 'close', 'volume', 'pct_chg']
            if all(col in df.columns for col in required_cols):
                df = df.sort_values('date')
                history_cache[code] = df
                logger.debug(f"历史数据: {code} ({len(df)} 天)")
            else:
                logger.warning(f"数据列不全丢弃 ({code})")

            twin_dynamic_sleep("interval")  # 反爬间隔
        except Exception as e:
            logger.warning(f"获取 {code} 历史数据失败: {e}", exc_info=True)

    return history_cache


def create_llm_client(config):
    """创建 OpenAI 兼容客户端"""
    try:
        from openai import OpenAI
        return OpenAI(
            api_key=config.get("LLM_API_KEY", ""),
            base_url=config.get("LLM_BASE_URL", "https://api.openai.com/v1")
        )
    except Exception as e:
        logger.error(f"LLM 客户端初始化失败: {e}")
        return None


_MAX_PATTERN_WARNINGS = 8  # 限制注入 prompt 的最大行数

def _build_pattern_warnings(pattern_library):
    """从 pattern_library 提取有效信号，按影响力排序，限制 Top-N。"""
    if not pattern_library:
        return ""
    items = []
    for pk, pv in pattern_library.items():
        if not isinstance(pv, dict) or str(pk).startswith("__"):
            continue
        tc = pv.get("total_calls", 0)
        if tc < 2:
            continue
        wr = pv.get("win_rate", 0) * 100
        desc = str(pv.get("description", pk))[:30]
        if wr < 30:
            items.append((0, -tc, pk, f"⚠️强烈反对: {pk}({desc}) {tc}次胜率{wr:.0f}%"))
        elif wr < 50:
            items.append((1, -tc, pk, f"📊参考: {pk}({desc}) {tc}次胜率{wr:.0f}%"))
        elif wr > 70:
            items.append((2, -tc, pk, f"✅支持: {pk}({desc}) {tc}次胜率{wr:.0f}%"))
    items.sort(key=lambda x: (x[0], x[1], x[2]))
    selected = items[:_MAX_PATTERN_WARNINGS]
    return "\n".join(x[3] for x in selected)


# ==================== P4 Breakout Helpers ====================

_BREAKOUT_VETO_KEYWORDS = frozenset({
    "跌停", "炸板", "系统性", "崩盘", "资金撤", "大幅杀跌", "拉高出货", "出逃",
    "恐慧", "反转", "崩溃", "止损", "减仓", "避险", "做空", "利空",
    "limit down", "breakdown", "collapse", "dump", "panic", "reversal",
})


def _safe_float_cfg(cfg, key, default, logger=None):
    try:
        return float(cfg.get(key, default))
    except (TypeError, ValueError) as e:
        if logger:
            logger.warning("[CFG_PARSE] %s=%r invalid, using default=%.1f (%s)", key, cfg.get(key), default, e)
        return default


def _safe_int_cfg(cfg, key, default, logger=None):
    try:
        return int(cfg.get(key, default))
    except (TypeError, ValueError) as e:
        if logger:
            logger.warning("[CFG_PARSE] %s=%r invalid, using default=%d (%s)", key, cfg.get(key), default, e)
        return default


def _cfg_bool(cfg, key, default):
    v = cfg.get(key, default)
    if isinstance(v, bool):
        return v
    return str(v).strip().lower() in {"true", "1", "yes"}


def _compute_breakout_score(vol_ratio, pct_change, minutes_elapsed, cfg, logger=None):
    """Mechanical breakout confirmation score (0-3). Twitter-evidence parameters."""
    vr_thresh  = _safe_float_cfg(cfg, "BREAKOUT_CONFIRM_VR", 2.0, logger)
    min_thresh = _safe_int_cfg(cfg, "BREAKOUT_CONFIRM_MINUTES", 10, logger)
    threshold  = _safe_int_cfg(cfg, "BREAKOUT_CONFIRM_SCORE_THRESHOLD", 2, logger)
    score = 0; conds = []
    if vol_ratio >= vr_thresh:
        score += 1; conds.append(f"量比✓({vol_ratio:.1f}≥{vr_thresh})")
    else:
        conds.append(f"量比✗({vol_ratio:.1f}<{vr_thresh})")
    if minutes_elapsed >= min_thresh:
        score += 1; conds.append(f"时段✓({minutes_elapsed}min≥{min_thresh}min)")
    else:
        conds.append(f"时段✗({minutes_elapsed}min<{min_thresh}min)")
    if pct_change > 0:
        score += 1; conds.append(f"涨幅✓({pct_change:+.1f}%)")
    else:
        conds.append(f"涨幅✗({pct_change:+.1f}%)")
    return {"score": score, "confirmed": score >= threshold, "detail": " | ".join(conds)}


# ==================== L3/L4: LLM 盘中推理 ====================


def _get_market_time(metrics: dict) -> str:
    """Extract HH:MM from market data timestamp if available, else use Shanghai wall-clock."""
    import re as _re
    from datetime import datetime, timezone as _tz
    for key in ("last_update_time", "bar_time", "time", "update_time"):
        raw = metrics.get(key)
        if raw is None:
            continue
        try:
            epoch = float(raw)
            if epoch >= 1e12:
                epoch /= 1000.0
            if epoch >= 1e9:
                dt = datetime.fromtimestamp(epoch, tz=(_TZ_SH or _tz.utc))
                return dt.strftime("%H:%M")
        except (TypeError, ValueError):
            pass
        s = str(raw).strip()
        m = _re.search(r'\d{4}-\d{2}-\d{2}[T ]\s*(\d{2}:\d{2})', s)
        if m:
            return m.group(1)
        m = _re.match(r'^(\d{2}:\d{2})', s)
        if m:
            return m.group(1)
    _now_sh = datetime.now(tz=_TZ_SH) if _TZ_SH else datetime.now()
    return _now_sh.strftime("%H:%M")

def llm_intraday_think(client, model, context, metrics, memory, code, name, today_history=None, report_summary="无昨晚有效报告结论", pattern_warnings="", current_time: str = ""):
    """
    L3/L4 推理层: 给出 BUY/WAIT/SELL 模拟决策
    [Fix V8.0.5] 注入作战方针 + 概念 + 身份提示
    """
    trajectory_ctx = "(首次观察)"
    if today_history:
        parts = []
        for h in today_history[-3:]:
            snap = h.get("snapshot", {})
            parts.append(
                "  - %s: %s(%s%%) 量比=%.1f 乖离=%.1f%% 理由:%s" % (
                    h.get("timestamp", "")[11:16],
                    h.get("simulated_decision", "?"),
                    h.get("confidence", 0),
                    snap.get("vol_ratio", 0),
                    snap.get("ma_bias", 0),
                    (h.get("llm_reason", "") or "")[:30]
                )
            )
        trajectory_ctx = "\n".join(parts)

    # Current time context (injected by caller using Shanghai timezone)
    if current_time:
        try:
            hh, mm = int(current_time[:2]), int(current_time[3:5])
            t = hh * 60 + mm
            if 570 <= t < 600:
                _trading_session = "（早盘开盘阶段，09:30-09:59）"
            elif 600 <= t < 690:
                _trading_session = "（早盘中段，10:00-11:29）"
            elif 690 <= t < 780:
                _trading_session = "（午休时段，11:30-12:59，市场暂停交易）"
            elif 780 <= t < 870:
                _trading_session = "（午后交易时段，13:00-14:29）"
            elif 870 <= t < 900:
                _trading_session = "（尾盘阶段，14:30-14:59）"
            else:
                _trading_session = "（盘外时段，非交易时间）"
        except Exception:
            _trading_session = ""
        current_time_line = f"**当前时间（上海）**: {current_time}{_trading_session}"
    else:
        current_time_line = "**当前时间**: 未知（首次观察，无时间上下文）"

    battle_plan = context.get("battle_plan", "") or "无"
    mail_concepts = context.get("mail_concepts", []) or []
    email_codes = {str(x) for x in (context.get("email_codes", []) or [])}
    email_stock_concepts = context.get("email_stock_concepts", {}) or {}
    concept_db = context.get("concept_db", {}) or {}

    code_str = str(code)
    concept_parts = []
    email_concept = email_stock_concepts.get(code_str, "") or email_stock_concepts.get(code, "")
    if isinstance(email_concept, str) and email_concept.strip():
        concept_parts.extend([x.strip() for x in email_concept.split("/") if x.strip()])

    db_concepts = concept_db.get(code_str, [])
    if isinstance(db_concepts, str):
        concept_parts.extend([x.strip() for x in db_concepts.split("/") if x.strip()])
    elif isinstance(db_concepts, list):
        concept_parts.extend([str(x).strip() for x in db_concepts if str(x).strip()])

    seen = set()
    concept_parts = [c for c in concept_parts if not (c in seen or seen.add(c))]
    stock_concept_str = "/".join(concept_parts[:3]) if concept_parts else "无概念记录"

    is_email_stock = code_str in email_codes
    concept_hit_wind = False
    for hc in mail_concepts:
        for c in concept_parts:
            if hc in c or c in hc:
                concept_hit_wind = True
                break
        if concept_hit_wind:
            break

    if is_email_stock and concept_hit_wind:
        identity_hint = "🐲钦定真龙"
    elif concept_hit_wind:
        identity_hint = "🦖风口边缘"
    elif is_email_stock:
        identity_hint = "🦖邮件跟踪"
    elif concept_parts:
        identity_hint = "🦖概念观察"
    else:
        identity_hint = "🐛跟风杂毛"

    # [R4] Rotation pool identity override: only upgrade from 跟风杂毛
    report_source = context.get("report_source", "")
    if report_source == "rotation_pool" and identity_hint == "🐛跟风杂毛":
        identity_hint = "🔁轮动低吸"

    herd_label = ""
    try:
        hs = _load_herd_signal()
        if is_herd_active(hs):
            holding_set = {str(x).strip() for x in hs.get("holding", []) if str(x).strip()}
            sig = str(hs.get("signal", "WAIT"))
            if str(code) in holding_set:
                l2 = hs.get("layer2_candidates", [])
                score = next(
                    (
                        int(c.get("score", 0) or 0)
                        for c in l2
                        if isinstance(c, dict) and str(c.get("code", "")) == str(code)
                    ),
                    0,
                )
                amount = next(
                    (
                        float(c.get("turnover_amount", 0.0) or 0.0)
                        for c in l2
                        if isinstance(c, dict) and str(c.get("code", "")) == str(code)
                    ),
                    0.0,
                )
                tr = next(
                    (
                        float(c.get("turnover_rate", 0.0) or 0.0)
                        for c in l2
                        if isinstance(c, dict) and str(c.get("code", "")) == str(code)
                    ),
                    0.0,
                )
                vr = next(
                    (
                        float(c.get("volume_ratio", 0.0) or 0.0)
                        for c in l2
                        if isinstance(c, dict) and str(c.get("code", "")) == str(code)
                    ),
                    0.0,
                )
                uni = hs.get("uniqueness", {}) if isinstance(hs.get("uniqueness"), dict) else {}
                ratio = uni.get("ratio")
                ratio_text = "N/A" if ratio is None else f"{float(ratio):.2f}"
                herd_label = (
                    f"\n**量化抱团标记**: signal={sig} score={score} "
                    f"amount={amount:.1f}亿 tr={tr:.1f}% vr={vr:.1f} "
                    f"uni={uni.get('status', 'N/A')} ratio={ratio_text}"
                )
    except Exception:
        herd_label = ""

    # [R2] Surface latest 2 trap_history entries prominently (higher priority than tags)
    recent_lessons = (memory.get("trap_history") or [])[-2:] if memory else []
    lesson_block = "\n".join(f"  · {l}" for l in recent_lessons) if recent_lessons else "  无"

    # [R4] Rotation pool context hint
    rotation_hint = ""
    if identity_hint == "🔁轮动低吸":
        rotation_hint = "\n  （5日内风口轮动候选，今日不在主线风口属正常，重点看技术位确认和量能，不以主线归属否决）"

    _bscore     = metrics.get("breakout_score", 0)
    _bconfirmed = metrics.get("breakout_confirmed", False)
    _bdetail    = metrics.get("breakout_detail", "")
    _bthresh    = metrics.get("breakout_score_threshold", 2)
    _bline = (
        f"- 放量确认评分: {_bscore}/3(≥{_bthresh}=CONFIRMED)"
        f" [{"CONFIRMED ✓" if _bconfirmed else "UNCONFIRMED"}]"
        f" ({_bdetail})"
    ) if _bscore or _bconfirmed else ""
    prompt = f"""**【盘中静默模拟 - V8.1】**
你是 A 股量化系统盘中观察者。请结合方针、身份和盘口做模拟决策。

**最新个股教训（优先级高于身份标签）**:
{lesson_block}

**作战方针(A)**: {battle_plan}
**今日风口**: {'/'.join(mail_concepts) if mail_concepts else '暂无'}
**个股身份**: {identity_hint}{rotation_hint}
**个股概念**: {stock_concept_str}

**实时数据** ({name} {code}):
- 现价: {metrics['current_price']}
- 量比: {metrics['vol_ratio']} (>1.8=放量攻击, <0.6=严重缩量)
- 乖离率: {metrics['bias']}% (偏离5日线)
- 已开盘分钟: {metrics['minutes_elapsed']}
{herd_label}
{_bline}

{current_time_line}

**今日历史判断**:
{trajectory_ctx}

**个股历史记忆**:
{json.dumps(memory, ensure_ascii=False, indent=2) if memory else '无历史前科'}

**昨晚报告结论(R)**:
{report_summary}

**历史模式胜率 (V8.1)**:
{pattern_warnings if pattern_warnings else "无历史模式信号"}

**置信度校准**:
- "⚠️强烈反对"类模式出现时，BUY confidence 不超过 40
- WAIT 无明确利空时 confidence 应在 60-85，不给 95+
- 只有确定性极高(涨停封死/跌停无量)才给 90+
- 若放量确认评分≥{_bthresh}/3（CONFIRMED）：BUY confidence 下限 55；若输出 WAIT，reason 必须写明具体否决事实，禁止以“可能是假突破”或“等待确认”为由

**R 对齐与追高纠偏（严格执行）**:
- 昨晚报告(R)若包含 WAIT/HOLD、压力测试、反抽减仓、不追高、站稳后再跟随，盘中 BUY 必须引用 R 中的确认价/触发条件，并证明当前价已站上后横住；只写“量比放大/翻红/修复”不够。
- 开盘首波放量和急拉只算探路，不自动等于低吸。若已经远离昨晚确认价、处在高乖离/压力位附近，或今日历史显示前次 BUY 后量比回落，默认 WAIT，reason 写“已远离确认价/追高性价比不足”。
- 强指数、科技风口或放量确认可以触发副剧本，但只能把“站稳确认价附近的小仓右侧/回踩低吸”升级为 BUY；不能把高位急拉、单根脉冲、午后缩量拉升伪装成低吸。
- 若前一条盘中判断已 BUY，后续量比回落到 1.2 附近、未继续突破、跌回确认价，或压力位冲高回落，必须降级 WAIT；不得沿用早盘放量理由。

**主线/情绪核心强确认再评估（防止过度保守）**:
- 若今日风口/作战方针显示科技抱团、显示/HBM/PCB/半导体/光通信等主线仍在加强，且个股身份为 🐲钦定真龙、🦖风口边缘、邮件跟踪、核心趋势、容量核心、妖股、情绪龙、连板高度票、Phase E 主升前排或昨晚报告前排，不能只用“远离确认价/乖离过大”一票否决。
- 只要价格已站上 R 的确认价或压力位并持续横住，或今日历史里连续两次观察都在确认价上方且量能没有快速衰减，或出现封板/接近封板并带动同分支扩散，应从主剧本 WAIT 重新切到副剧本小仓 BUY。
- 午后重新越过确认价、突破早盘高点或分支容量锚同步走强时，必须重新评估；不能沿用早盘“首波探路不追”的理由全天 WAIT。
- 妖股/情绪龙/连板高度票即使不在邮件风口内，也按独立高度辨识度重估；若封板/接近封板、连续站稳确认价或带动情绪扩散，不得因“非主线/高乖离”直接压成全天 WAIT。
- 该例外不适用于非主线杂毛（不含妖股/情绪龙/连板高度票）、量比快速降到 1.2 以下、压力位冲高回落、单根无量尾盘拉升或同分支前排集体转弱。

**乖离率使用规则（严格执行）**:
- 乖离率仅作参考，禁止作为单一否决条件
- 昨晚报告已预设确认条件且盘中已满足时，只有在价格仍靠近确认价、回踩确认价不破、或封板/强横盘锁筹时，乖离约束才降权
- Phase E 强趋势股放量越关键价位后，乖离>10% 不构成否决
- 主线核心、妖股、情绪龙或连板高度票强确认时，乖离是仓位和追价风险，不是单独的 WAIT 理由；普通非主线股只有在低位或回踩确认价附近满足确认时，乖离约束才降权，高乖离、急拉、量比回落时继续 WAIT

请严格输出 JSON：
{{
  "action": "BUY / WAIT / SELL",
  "identity": "{identity_hint}",
  "reason": "决策依据(<=50字，需体现方针或身份)",
  "confidence": 70
}}"""

    max_retries = 2
    for attempt in range(1, max_retries + 1):
        try:
            resp = client.chat.completions.create(
                model=model,
                messages=[{"role": "user", "content": prompt}],
                temperature=0.2,
                max_tokens=500,
                timeout=30,
            )
            text = resp.choices[0].message.content
            match = re.search(r'\{[^{}]*\}', text, re.DOTALL)
            if match:
                result = json.loads(match.group())
                result.setdefault("action", "WAIT")
                result.setdefault("identity", identity_hint)
                result.setdefault("reason", "")
                result.setdefault("confidence", 50)
                return result
            logger.warning(f"⚠️ LLM 无 JSON ({code}) attempt={attempt}/{max_retries}")
        except Exception as e:
            logger.warning(f"⚠️ LLM 异常 ({code}) attempt={attempt}/{max_retries}: {e}")

        if attempt < max_retries:
            time.sleep(0.5 * (2 ** (attempt - 1)))

    return {"action": "WAIT", "identity": identity_hint, "reason": "LLM降级", "confidence": 0}


# ==================== 唤醒判定引擎 (8 Rules + Context Modifiers) ====================

def check_awakening(code, name, vol_ratio, bias, pct_change, metrics,
                    df_hist, evo_config, market_context, hot_concepts=None):
    """
    8 条 OR 规则唤醒判定 + 上下文修改器
    返回: (is_awakened: bool, triggers: list[str])
    """
    rules = evo_config.get("awakening_rules", {})
    modifiers = evo_config.get("context_modifiers", {})
    triggers = []

    # Herd override: if code is current herd holding in actionable state, wake up directly.
    try:
        cfg = load_config()
        herd_enabled = str(cfg.get("HERD_AWAKENING_ENABLED", "true")).strip().lower() in {"1", "true", "yes", "on"}
        if herd_enabled:
            hs = _load_herd_signal()
            if is_herd_active(hs):
                sig = str(hs.get("signal", "WAIT"))
                holding_set = {str(x).strip() for x in hs.get("holding", []) if str(x).strip()}
                if str(code) in holding_set and sig in {"ENTRY", "HOLD"}:
                    l2 = hs.get("layer2_candidates", [])
                    score = next(
                        (
                            int(c.get("score", 0) or 0)
                            for c in l2
                            if isinstance(c, dict) and str(c.get("code", "")) == str(code)
                        ),
                        0,
                    )
                    return True, [f"抱团唤醒(score={score})"]
    except Exception:
        pass

    # --- 上下文修改器: 动态阈值调整 ---
    now = datetime.now()
    t_min = now.hour * 60 + now.minute
    is_opening = (9 * 60 + 30 <= t_min <= 9 * 60 + 45)
    is_closing = (14 * 60 + 30 <= t_min <= 15 * 60)

    # 概念匹配: 降低量比门槛（按股票概念映射，而不是全局字段）
    concept_bonus = modifiers.get("concept_match_bonus", {})
    is_concept_match = False
    if hot_concepts:
        code_str = str(code)
        stock_concept_parts = []

        email_map = market_context.get("email_stock_concepts", {}) or {}
        email_concept = email_map.get(code_str, "") or email_map.get(code, "")
        if isinstance(email_concept, str) and email_concept.strip():
            stock_concept_parts.extend([x.strip() for x in email_concept.split("/") if x.strip()])

        concept_db = market_context.get("concept_db", {}) or {}
        db_concepts = concept_db.get(code_str, [])
        if isinstance(db_concepts, str):
            stock_concept_parts.extend([x.strip() for x in db_concepts.split("/") if x.strip()])
        elif isinstance(db_concepts, list):
            stock_concept_parts.extend([str(x).strip() for x in db_concepts if str(x).strip()])

        for hc in hot_concepts:
            for sc in stock_concept_parts:
                if hc in sc or sc in hc:
                    is_concept_match = True
                    break
            if is_concept_match:
                break

    # 妖股: 始终唤醒
    demon_cfg = modifiers.get("demon_stock_always_awake", {})
    limit_threshold = demon_cfg.get("condition", "limit_up_count_6d >= 4")
    # 简化检测: 近6天涨停次数 (涨跌幅 >= 9.5% 视为涨停)
    if df_hist is not None and len(df_hist) >= 6:
        recent_6 = df_hist.tail(6)
        if 'pct_chg' in recent_6.columns:
            limit_up_count = (recent_6['pct_chg'] >= 9.5).sum()
            if limit_up_count >= 4:
                triggers.append(f"👹妖股({limit_up_count}天涨停)")

    # --- 动态阈值 ---
    r1 = rules.get("rule_1_volume_attack", {})
    r2 = rules.get("rule_2_volume_decay", {})
    r3 = rules.get("rule_3_surge", {})
    r4 = rules.get("rule_4_crash", {})
    r5 = rules.get("rule_5_gap_open", {})
    r6 = rules.get("rule_6_weak_to_strong", {})
    r7 = rules.get("rule_7_bias_extreme", {})
    r8 = rules.get("rule_8_resistance_test", {})

    vol_attack_th = r1.get("threshold", 1.8)
    vol_decay_th = r2.get("threshold", 0.5)
    surge_th = r3.get("threshold", 3.0)
    crash_th = r4.get("threshold", -3.0)
    bias_th = r7.get("threshold", 5.0)

    # 概念匹配时降低门槛
    if is_concept_match:
        vol_attack_th = concept_bonus.get("vol_ratio_attack_override", 1.3)
        vol_decay_th = concept_bonus.get("vol_ratio_decay_override", 0.7)

    # 开盘/尾盘时降低涨跌幅门槛
    if is_opening:
        surge_th = modifiers.get("opening_auction_sensitivity", {}).get("surge_threshold_override", 2.0)
        crash_th = modifiers.get("opening_auction_sensitivity", {}).get("crash_threshold_override", -2.0)
    elif is_closing:
        surge_th = modifiers.get("closing_sensitivity", {}).get("surge_threshold_override", 1.5)
        crash_th = modifiers.get("closing_sensitivity", {}).get("crash_threshold_override", -1.5)

    # --- 8 条 OR 规则 ---

    # Rule 1: 倍量攻击
    if vol_ratio >= vol_attack_th:
        triggers.append(f"📈倍量攻击(量比{vol_ratio})")

    # Rule 2: 严重缩量
    if vol_ratio <= vol_decay_th:
        triggers.append(f"📉严重缩量(量比{vol_ratio})")

    # Rule 3: 盘中急拉
    if pct_change >= surge_th:
        triggers.append(f"🚀急拉({pct_change:.1f}%)")

    # Rule 4: 盘中急跌
    if pct_change <= crash_th:
        triggers.append(f"💥急跌({pct_change:.1f}%)")

    # Rule 5: 跳空开盘 (仅前15分钟)
    if is_opening and df_hist is not None and len(df_hist) >= 1:
        prev_close = float(df_hist['close'].iloc[-1])
        if prev_close > 0:
            open_gap_pct = ((metrics['current_price'] - prev_close) / prev_close) * 100
            gap_th = r5.get("threshold", 2.0)
            if abs(open_gap_pct) >= gap_th:
                direction = "高开" if open_gap_pct > 0 else "低开"
                triggers.append(f"⏫{direction}({open_gap_pct:+.1f}%)")

    # Rule 6: 弱转强翻红 (前30分钟)
    if t_min <= 10 * 60 and df_hist is not None and len(df_hist) >= 1:
        prev_close = float(df_hist['close'].iloc[-1])
        if prev_close > 0:
            # 当前已翻红，但开盘曾经为负
            neg_open_th = r6.get("threshold_negative_open", -1.0)
            today_open = float(metrics.get('today_open', 0))
            if today_open > 0:
                open_pct = ((today_open - prev_close) / prev_close) * 100
                current_pct = pct_change
                if open_pct <= neg_open_th and current_pct > 0:
                    triggers.append(f"⚡弱转强(开{open_pct:+.1f}%→现{current_pct:+.1f}%)")

    # Rule 7: 乖离过大
    if abs(bias) >= bias_th:
        direction = "超买" if bias > 0 else "超卖"
        triggers.append(f"📊乖离过大({direction} {metrics['bias']:+.1f}%)")

    # Rule 8: 压力位试盘 (需要 stock_analyzer 提供压力位)
    # 简化版: 检查是否逼近近60日最高价
    if df_hist is not None and len(df_hist) >= 20:
        recent_high = float(df_hist['high'].tail(60).max())
        if recent_high > 0:
            proximity_pct = abs(metrics['current_price'] - recent_high) / recent_high * 100
            resistance_th = r8.get("threshold_pct", 1.0)
            if proximity_pct <= resistance_th:
                triggers.append(f"🎯压力位试盘(距高点{proximity_pct:.1f}%)")

    is_awakened = len(triggers) > 0
    return is_awakened, triggers


def get_polling_interval(evo_config):
    """
    根据时段返回轮询间隔:
    开盘/尾盘 → 3分钟, 盘中常规 → 5分钟
    """
    sleep_cfg = evo_config.get("sleep_settings", {})
    now = datetime.now()
    t_min = now.hour * 60 + now.minute

    if 9 * 60 + 30 <= t_min <= 10 * 60:     # 开盘30分钟
        base = sleep_cfg.get("opening_interval", 180)
    elif 14 * 60 + 30 <= t_min <= 15 * 60:  # 尾盘30分钟
        base = sleep_cfg.get("closing_interval", 180)
    else:
        base = sleep_cfg.get("base_interval", 300)

    jitter_range = sleep_cfg.get("jitter_range", [2, 5])
    return base + random.uniform(*jitter_range)


def _as_bool(value, default=False):
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    s = str(value).strip().lower()
    if s in {"1", "true", "yes", "on"}:
        return True
    if s in {"0", "false", "no", "off", ""}:
        return False
    return default


def _safe_float(value, default=0.0):
    try:
        return float(value)
    except Exception:
        return default


def _recent_days_from_hist(df_hist):
    recent_days = []
    if df_hist is None or len(df_hist) < 1:
        return recent_days
    for _, row in df_hist.tail(3).iterrows():
        recent_days.append(
            {
                "pct_chg": _safe_float(row.get("pct_chg"), 0.0),
                "vol_ratio": 1.0,
            }
        )
    return recent_days


def _build_rank_stock_data(stocks, realtime_df, history_cache):
    stock_data = {}
    if realtime_df is None or realtime_df.empty or "代码" not in realtime_df.columns:
        return stock_data

    rows = realtime_df.copy()
    rows["代码"] = (
        rows["代码"]
        .astype(str)
        .str.replace(r"^[a-zA-Z]+", "", regex=True)
        .str.zfill(6)
    )
    rows = rows.drop_duplicates(subset=["代码"], keep="last").set_index("代码")

    for code in stocks:
        hist = history_cache.get(code)
        if code not in rows.index:
            stock_data[code] = {
                "name": code,
                "suspended": True,
                "limit_down": False,
                "opened": False,
                "current_price": 0.0,
                "pct_chg": 0.0,
                "vol_ratio": 0.0,
                "recent_days": _recent_days_from_hist(hist),
            }
            continue

        row = rows.loc[code]
        current_price = _safe_float(row.get("最新价"), 0.0)
        pct_chg = _safe_float(row.get("涨跌幅"), 0.0)
        current_vol = _safe_float(row.get("成交量"), 0.0)
        avg_vol = 0.0
        if hist is not None and len(hist) >= 5 and "volume" in hist.columns:
            avg_vol = _safe_float(hist["volume"].tail(5).mean(), 0.0)
        vol_ratio = round(current_vol / avg_vol, 2) if avg_vol > 0 else 0.0

        stock_data[code] = {
            "name": str(row.get("名称") or code),
            "suspended": current_price <= 0,
            "limit_down": pct_chg <= -9.5,
            "opened": True,
            "current_price": current_price,
            "pct_chg": pct_chg,
            "vol_ratio": vol_ratio,
            "recent_days": _recent_days_from_hist(hist),
        }

    return stock_data


def _extract_latest_prices(realtime_df, codes):
    if realtime_df is None or realtime_df.empty or "代码" not in realtime_df.columns:
        return {}
    rows = realtime_df[["代码", "最新价"]].copy()
    rows["代码"] = (
        rows["代码"]
        .astype(str)
        .str.replace(r"^[a-zA-Z]+", "", regex=True)
        .str.zfill(6)
    )
    rows = rows.drop_duplicates(subset=["代码"], keep="last").set_index("代码")
    out = {}
    for code in codes:
        if code in rows.index:
            out[code] = _safe_float(rows.at[code, "最新价"], 0.0)
    return out


# ==================== 主循环 ====================

def run_daemon():
    """盘中静默模拟主循环 (8-Rule Awakening System)"""
    logger.info("=" * 60)
    logger.info("🧬 V8.0 Evolution Daemon 启动 (8-Rule Awakening v2.0)")
    logger.info(f"⏰ 当前时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 60)

    config = load_config()
    evo_config = load_json(DATA_DIR / "evolution_config.json")
    enable_report_context_for_intraday = bool(config.get("ENABLE_REPORT_CONTEXT_FOR_INTRADAY", True))

    # 打印规则摘要
    rules = evo_config.get("awakening_rules", {})
    rule_names = [v.get("name", k) for k, v in rules.items() if isinstance(v, dict)]
    logger.info(f"📜 唤醒规则 ({len(rule_names)} 条): {', '.join(rule_names)}")

    # LLM 客户端
    client = create_llm_client(config)
    model = config.get("EVOLUTION_LLM_MODEL", "gpt-5.4-mini")
    if not client:
        logger.error("❌ 无法初始化 LLM 客户端，退出")
        return

    analyzer = StockTrendAnalyzer()

    mq_enabled = _as_bool(config.get("MQ_ENABLED", False), False)
    mq_bridge = None
    mq_handler = None
    mq_ranker = None
    mq_open_rank_done = False
    mq_pm_rank_done = False
    mq_rank_result = None

    if mq_enabled:
        if not HAS_MQ_STACK:
            logger.error("❌ MQ_ENABLED=true 但 MQ 栈模块不可用，降级为仅模拟模式")
            mq_enabled = False
        else:
            try:
                mq_bridge = MyQuantBridge(config)
                mq_handler = MQSignalHandler(config, mq_bridge)
                mq_handler.load_state()
                reconcile_state = mq_handler.reconcile()
                mq_ranker = MQStockRanker(config, client, model)
                logger.info(
                    "✅ MQ 执行链初始化完成: reconcile=%s intended=%d",
                    reconcile_state,
                    len(mq_handler.intended_positions),
                )
            except Exception as e:
                logger.error(f"❌ MQ 执行链初始化失败，降级为仅模拟模式: {e}", exc_info=True)
                mq_enabled = False

    # 启动反爬抖动
    twin_dynamic_sleep("start")

    # [Fix V8.0.5] 加载真实情报链（根目录 email_stocks.json）
    email_intel = load_json(BASE_DIR / "email_stocks.json")
    if email_intel:
        battle_plan = (email_intel.get("market_sentiment", "") or "").strip()
        market_context = {
            # 兼容旧复盘字段
            "sentiment": battle_plan if battle_plan else "未知",
            "temperature": "未知",
            # 新情报字段
            "battle_plan": battle_plan,
            "mail_concepts": email_intel.get("mail_concepts", []) or [],
            "email_stock_concepts": email_intel.get("stock_concepts", {}) or {},
            "email_codes": email_intel.get("codes", []) or [],
        }
        logger.info(
            f"📧 Email 情报加载成功: 方针={battle_plan[:60]}, "
            f"概念风口={market_context['mail_concepts']}, 邮件股={len(market_context['email_codes'])}只"
        )
    else:
        market_context = {
            "sentiment": "未知",
            "temperature": "未知",
            "battle_plan": "",
            "mail_concepts": [],
            "email_stock_concepts": {},
            "email_codes": [],
        }
        logger.warning("⚠️ email_stocks.json 未找到或为空，以空情报运行")

    # 概念库兜底（自选股常用）
    from concept_db import load_concept_db
    concept_db_data = load_concept_db() or {}
    market_context["concept_db"] = concept_db_data
    logger.info(f"📚 概念库加载: {len(concept_db_data)} 只股票有概念映射")

    if enable_report_context_for_intraday:
        report_context_store = load_report_context()
        market_context["report_context_store"] = report_context_store
        logger.info("🧠 报告上下文接入开启: 已加载 report_strategy_context.json")
    else:
        market_context["report_context_store"] = {}
        logger.info("🧠 报告上下文接入关闭: ENABLE_REPORT_CONTEXT_FOR_INTRADAY=false")

    hot_concepts = market_context.get("mail_concepts", [])

    # 获取监控池并预加载历史数据
    stocks = get_watch_list()
    if not stocks:
        logger.warning("⚠️ 监控池为空，退出")
        return

    logger.info(f"📋 监控池: {len(stocks)} 只 → {stocks}")
    logger.info("📊 正在加载历史数据...")
    history_cache = fetch_history_batch(stocks)
    logger.info(f"✅ 历史数据就绪: {len(history_cache)}/{len(stocks)} 只成功")

    # [V8.0.4 Patch 新增] 唤醒冷却记忆库
    # 格式: { "002028": {"📈倍量攻击": "09:35:00", "🚀急拉": "10:05:00"} }
    daily_awaken_memory = {}

    # [V8.1] 日内决策缓存 (供 LLM 轨迹上下文)
    today_sim_cache = defaultdict(list)

    # 主轮询循环
    cycle = 0
    total_awakened = 0

    while True:
        now = datetime.now()
        t = now.hour * 60 + now.minute
        
        if t > 15 * 60:
            logger.info("🛑 15:00 已过，今日盘中模拟结束")
            break
            
        if not is_trading_time():
            if cycle == 0:
                logger.info("⏳ 未到开盘时间，等待中...")
            time.sleep(60)
            continue
            
        cycle += 1
        now_str = datetime.now().strftime('%H:%M:%S')
        logger.info(f"--- 轮询 #{cycle} ({now_str}) ---")

        # 刷新全市场实时数据（通过 data_provider 统一入口）
        realtime_df = None
        try:
            dp = get_provider()
            spot_result = dp.get_spot_snapshot()
            if spot_result.ok and spot_result.data is not None and not spot_result.data.empty:
                realtime_df = spot_result.data
                # get_spot_snapshot 返回 Sina 格式，统一列名以适配后续逻辑
                col_map = {
                    'symbol': '代码', 'name': '名称', 'trade': '最新价',
                    'pricechange': '涨跌额', 'changepercent': '涨跌幅',
                    'buy': '买入', 'sell': '卖出', 'settlement': '昨收',
                    'open': '今开', 'high': '最高', 'low': '最低',
                    'volume': '成交量', 'amount': '成交额'
                }
                realtime_df = realtime_df.rename(columns=col_map)
                # 新浪的 symbol 是带前缀的，去除前缀以匹配 V7.0 逻辑
                if '代码' in realtime_df.columns:
                    realtime_df['代码'] = realtime_df['代码'].astype(str).str.replace(r'^[a-zA-Z]+', '', regex=True)
                logger.info(f"实时行情(data_provider)刷新成功 ({len(realtime_df)} 只, stale={spot_result.stale})")
            else:
                logger.warning(f"实时行情(data_provider)获取失败: {spot_result.error_code}")
        except Exception as e:
            logger.error(f"实时行情(data_provider)异常: {e}")

        if realtime_df is None or realtime_df.empty:
            logger.error("❌ 实时行情双源均获取失败，跳过本轮轮询")
            time.sleep(60)
            continue

        if mq_enabled and mq_ranker and mq_handler:
            try:
                stock_memory_all_for_rank = load_json(DATA_DIR / "stock_memory.json")
                stock_data_for_rank = _build_rank_stock_data(stocks, realtime_df, history_cache)
                rank_email_context = (
                    f"battle_plan={market_context.get('battle_plan', '')}\n"
                    f"mail_concepts={','.join(hot_concepts) if hot_concepts else 'none'}"
                )

                if (not mq_open_rank_done) and (t >= 9 * 60 + 31):
                    mq_rank_result = mq_ranker.rank(
                        stocks,
                        stock_data_for_rank,
                        mq_handler.intended_positions,
                        stock_memory_all_for_rank if isinstance(stock_memory_all_for_rank, dict) else {},
                        rank_email_context,
                        cycle_id="open",
                    )
                    mq_open_rank_done = True
                    if mq_rank_result:
                        mq_handler.process_hold_assessments(mq_rank_result)
                        logger.info(
                            "[MQ] open rank ready: buy=%d hold=%d",
                            len(mq_rank_result.get("buy_candidates", [])),
                            len(mq_rank_result.get("hold_assessments", [])),
                        )

                if (not mq_pm_rank_done) and (t >= 13 * 60 + 5):
                    mq_rank_result = mq_ranker.rank(
                        stocks,
                        stock_data_for_rank,
                        mq_handler.intended_positions,
                        stock_memory_all_for_rank if isinstance(stock_memory_all_for_rank, dict) else {},
                        rank_email_context,
                        cycle_id="pm",
                    )
                    mq_pm_rank_done = True
                    if mq_rank_result:
                        mq_handler.process_hold_assessments(mq_rank_result)
                        logger.info(
                            "[MQ] pm rank ready: buy=%d hold=%d",
                            len(mq_rank_result.get("buy_candidates", [])),
                            len(mq_rank_result.get("hold_assessments", [])),
                        )
            except Exception as e:
                logger.error(f"[MQ] rank pipeline failed: {e}", exc_info=True)

        if mq_enabled and mq_handler:
            try:
                herd_data = _load_herd_signal()
                herd_actions = mq_handler.process_herd_signal(herd_data)
                if herd_actions:
                    logger.info("[Herd] intents: %s", " | ".join(herd_actions))
            except Exception as e:
                logger.error(f"[Herd] process failed: {e}", exc_info=True)

        awakened_this_round = 0

        for code in stocks:
            try:
                # === L1: 本能层 (数据有效性) ===
                row = realtime_df[realtime_df['代码'] == code]
                if row.empty:
                    continue
                row = row.iloc[0]

                current_price = float(row['最新价'])
                if current_price <= 0:  # 停牌
                    continue

                current_vol = float(row['成交量'])
                pct_change = float(row['涨跌幅'])
                name = str(row['名称'])

                # 尝试获取今开 (弱转强判定需要)
                today_open = 0
                if '今开' in row.index:
                    today_open = float(row['今开'])

                # === L2: 直觉层 (Python 量比/乖离计算) ===
                df_hist = history_cache.get(code)
                if df_hist is None or len(df_hist) < 5:
                    continue

                realtime_data = {
                    'current_price': current_price,
                    'volume': current_vol,
                    'time': datetime.now().strftime("%H:%M:%S"),
                    'today_open': today_open
                }
                metrics = analyzer.calculate_realtime_metrics(df_hist, realtime_data)
                metrics['today_open'] = today_open  # 传递给唤醒判定

                # [V8.1] 量比数据质量守护
                if metrics['minutes_elapsed'] < 5:
                    metrics['vol_ratio'] = 1.0
                    metrics['vol_ratio_reliable'] = False
                else:
                    metrics['vol_ratio_reliable'] = True

                # === L2: 8-Rule 唤醒判定 ===
                vol_ratio = metrics['vol_ratio']
                bias = metrics['bias']

                is_awakened, triggers = check_awakening(
                    code, name, vol_ratio, bias, pct_change, metrics,
                    df_hist, evo_config, market_context, hot_concepts
                )

                if not is_awakened:
                    continue  # 静默跳过，不浪费 LLM

                # === [V8.0.4 Patch 新增] 唤醒冷却过滤 (1小时/规则/股) ===
                final_triggers = []
                now_str = datetime.now().strftime("%H:%M:%S")
                stock_mem = daily_awaken_memory.setdefault(code, {})
                
                for t in triggers:
                    # 提取纯规则名，如 "📈倍量攻击(量比8.12)" -> "📈倍量攻击"
                    rule_name = re.sub(r'\(.*?\)', '', t).strip()
                    
                    last_time = stock_mem.get(rule_name)
                    if last_time:
                        last_t_obj = datetime.strptime(last_time, "%H:%M:%S")
                        curr_t_obj = datetime.strptime(now_str, "%H:%M:%S")
                        if (curr_t_obj - last_t_obj).total_seconds() < 3600:  # 1小时冷却
                            continue 
                            
                    stock_mem[rule_name] = now_str
                    final_triggers.append(t)
                
                if not final_triggers:
                    continue # 所有触发都在冷却期内，跳过
                    
                triggers = final_triggers
                # =======================================================

                awakened_this_round += 1
                total_awakened += 1
                trigger_str = " + ".join(triggers)
                logger.info(f"🔔 [{code} {name}] 唤醒! {trigger_str}")

                # === P4: breakout score ===
                _safe_vr  = float(vol_ratio) if isinstance(vol_ratio, (int, float)) and vol_ratio == vol_ratio else 0.0
                _safe_pct = float(pct_change) if isinstance(pct_change, (int, float)) and pct_change == pct_change else 0.0
                _safe_min = int(metrics.get("minutes_elapsed") or 0)
                _bs = _compute_breakout_score(_safe_vr, _safe_pct, _safe_min, config, logger)
                metrics["breakout_score"]     = _bs["score"]
                metrics["breakout_confirmed"] = _bs["confirmed"]
                metrics["breakout_detail"]    = _bs["detail"]
                metrics["breakout_score_threshold"] = _safe_int_cfg(config, "BREAKOUT_CONFIRM_SCORE_THRESHOLD", 2, logger)
                # === L3/L4: 推理层 (LLM 介入) ===
                stock_memory_all = load_json(DATA_DIR / "stock_memory.json")
                memory = stock_memory_all.get(code, {})

                pattern_library = load_json(DATA_DIR / "pattern_library.json")
                pattern_warnings = _build_pattern_warnings(pattern_library)
                warn_lines = [x for x in pattern_warnings.splitlines() if x.strip()]
                top_keys = []
                for w in warn_lines[:3]:
                    m = re.search(r":\s*([^()]+)", w)
                    top_keys.append(m.group(1).strip() if m else w[:24])
                logger.info("📎 pattern_warnings_count=%d top_keys=%s", len(warn_lines), top_keys)

                report_bundle = {"selected_type": "", "selected": {}, "email": {}, "watchlist": {}}
                selected_report_type = ""
                report_stock_ctx = {}
                report_summary = "无昨晚有效报告结论"
                if enable_report_context_for_intraday:
                    report_bundle = get_report_context_for_stock(
                        market_context.get("report_context_store", {}), code
                    )
                    selected_report_type = report_bundle.get("selected_type", "")
                    report_stock_ctx = report_bundle.get("selected", {}) or {}
                    if report_stock_ctx:
                        scenarios = report_stock_ctx.get("scenarios", {}) or {}
                        report_summary = "\n".join([
                            f"- 选用来源: {selected_report_type or 'N/A'}",
                            f"- 昨晚结论: {report_stock_ctx.get('final_decision', 'N/A')}",
                            f"- 昨晚战法: {report_stock_ctx.get('trade_style', 'N/A')}",
                            f"- 昨晚主剧本: {scenarios.get('primary', 'N/A')}",
                            f"- 昨晚副剧本: {scenarios.get('secondary', 'N/A')}",
                            f"- 昨晚熔断线: {scenarios.get('circuit_breaker', 'N/A')}",
                            f"- 昨晚核心逻辑: {report_stock_ctx.get('reason', 'N/A')}",
                        ])

                simulation_result = llm_intraday_think(
                    client, model,
                    {**market_context, "report_source": report_stock_ctx.get("source", "")},
                    metrics, memory, code, name,
                    today_history=today_sim_cache.get(code, []),
                    report_summary=report_summary,
                    pattern_warnings=pattern_warnings,
                    current_time=_get_market_time(metrics),
                )

                action_raw = str(simulation_result.get("action", "WAIT")).upper()
                if action_raw in {"BUY", "WAIT", "SELL"}:
                    action_norm = action_raw
                elif ("BUY" in action_raw) and ("SELL" not in action_raw):
                    action_norm = "BUY"
                elif ("SELL" in action_raw) and ("BUY" not in action_raw):
                    action_norm = "SELL"
                else:
                    action_norm = "WAIT"
                simulation_result["action"] = action_norm
                # P4 post-LLM breakout veto guard
                if metrics.get("breakout_confirmed") and action_norm == "WAIT":
                    _veto_reason = str(simulation_result.get("reason", "")).strip()
                    _veto_norm = _veto_reason.lower()
                    _has_veto = any(kw in _veto_norm for kw in _BREAKOUT_VETO_KEYWORDS)
                    _force_up = _cfg_bool(config, "BREAKOUT_FORCE_UPGRADE", False)
                    if not _has_veto and _force_up:
                        logger.warning("[BREAKOUT_UPGRADE] %s WAIT->BUY: confirmed, no substantive veto", code)
                        action_norm = "BUY"
                        simulation_result["action"] = "BUY"
                        simulation_result["confidence"] = max(int(_safe_float(simulation_result.get("confidence", 55), 55)), 55)
                        simulation_result["_breakout_forced_upgrade"] = True
                    elif _has_veto:
                        logger.info("[BREAKOUT_VETO_OK] %s WAIT: substantive veto found", code)
                    else:
                        logger.warning("[BREAKOUT_VETO_THIN] %s WAIT no substantive veto (len=%d): %r", code, len(_veto_reason), _veto_reason[:60])
                        simulation_result["_breakout_veto_unsubstantiated"] = True
                confidence_val = int(_safe_float(simulation_result.get("confidence", 0), 0))

                mq_selected = False
                mq_rank = None
                if isinstance(mq_rank_result, dict):
                    for c in mq_rank_result.get("buy_candidates", []):
                        if isinstance(c, dict) and str(c.get("code", "")) == code:
                            mq_selected = True
                            if c.get("rank") is not None:
                                try:
                                    mq_rank = int(c.get("rank"))
                                except Exception:
                                    mq_rank = None
                            break

                if mq_enabled and mq_handler:
                    try:
                        mq_changed = mq_handler.process_signal(
                            code=code,
                            action=action_norm,
                            confidence=confidence_val,
                            current_price=current_price,
                            rank_result=mq_rank_result if isinstance(mq_rank_result, dict) else None,
                        )
                        if mq_changed:
                            logger.info(
                                "[MQ] signal applied: %s action=%s conf=%d",
                                code,
                                action_norm,
                                confidence_val,
                            )
                    except Exception as e:
                        logger.error(f"[MQ] process_signal failed ({code}): {e}", exc_info=True)

                # === L5: 元认知落盘 (Snapshot) ===
                record = {
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "code": code,
                    "name": name,
                    "triggers": triggers,
                    "context_fingerprint": {
                        "sentiment": market_context.get("sentiment", "未知"),
                        "temperature": market_context.get("temperature", "未知"),
                        "battle_plan": (market_context.get("battle_plan", "") or "")[:120],
                        "identity": simulation_result.get("identity", "未知"),
                        "mail_concepts": market_context.get("mail_concepts", []),
                    },
                    "report_context_fingerprint": {
                        "exists": bool(report_stock_ctx),
                        "selected_type": selected_report_type,
                        "email_exists": bool(report_bundle.get("email")),
                        "watchlist_exists": bool(report_bundle.get("watchlist")),
                        "final_decision": report_stock_ctx.get("final_decision", ""),
                        "trade_style": report_stock_ctx.get("trade_style", ""),
                        "primary": (report_stock_ctx.get("scenarios", {}) or {}).get("primary", ""),
                        "secondary": (report_stock_ctx.get("scenarios", {}) or {}).get("secondary", ""),
                        "circuit_breaker": (report_stock_ctx.get("scenarios", {}) or {}).get("circuit_breaker", ""),
                    },
                    "snapshot": {
                        "price": metrics['current_price'],
                        "vol_ratio": metrics['vol_ratio'],
                        "vol_ratio_raw": metrics.get("vol_ratio_raw", metrics["vol_ratio"]),
                        "vol_ratio_reliable": metrics.get("vol_ratio_reliable", True),
                        "ma_bias": metrics['bias'],
                        "pct_change": pct_change,
                        "today_open": today_open
                    },
                    "simulated_decision": simulation_result.get("action", "WAIT"),
                    "llm_reason": simulation_result.get("reason", ""),
                    "confidence": confidence_val,
                    "mq_selected": bool(mq_selected),
                    "mq_rank": mq_rank,
                    "mq_cycle_id": (
                        mq_rank_result.get("cycle_id", "")
                        if isinstance(mq_rank_result, dict) else ""
                    ),
                }
                append_to_json(DATA_DIR / "intraday_simulation.json", record)
                today_sim_cache[code].append(record)
                logger.info(
                    f"📝 [{code} {name}] 决策={simulation_result['action']} "
                    f"| 量比={vol_ratio} | {simulation_result['reason']}"
                )

                twin_dynamic_sleep("interval")

            except Exception as e:
                logger.error(f"处理 {code} 异常: {e}", exc_info=True)
                continue

        if mq_enabled and mq_handler:
            try:
                latest_prices = _extract_latest_prices(
                    realtime_df,
                    list(mq_handler.intended_positions.keys()),
                )
                exited = mq_handler.check_auto_exit(
                    lambda codes: {
                        c: latest_prices.get(c)
                        for c in codes
                        if c in latest_prices
                    }
                )
                if exited:
                    logger.info("[MQ] auto_exit triggered: %s", [e.get("code") for e in exited])
                mq_handler.flush_pending_signals()
            except Exception as e:
                logger.error(f"[MQ] end-of-cycle sync failed: {e}", exc_info=True)

        logger.info(f"✅ 轮询 #{cycle} 完成: {len(stocks)} 只监控, {awakened_this_round} 只唤醒")

        # 动态轮询间隔 (开盘/尾盘 3min, 常规 5min)
        sleep_total = get_polling_interval(evo_config)
        logger.info(f"💤 休眠 {sleep_total:.0f} 秒...")
        time.sleep(sleep_total)

    logger.info(f"⏹️ Evolution Daemon 退出 | 总轮询: {cycle} 次, 总唤醒: {total_awakened} 次")


if __name__ == "__main__":
    run_daemon()
