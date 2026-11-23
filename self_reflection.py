"""
[V8.0] 盘后自我复盘系统 (Self Reflection)
A-B-C-R 四元复盘逻辑:
  A = 昨晚晚间解盘方针 (预判)
  B = 盘中模拟决策 (实操)
  C = 收盘实际结果 (上帝视角)
  R = 昨晚报告结论 (战法/剧本/熔断线)

运行方式: crontab 23:00 自动执行 或 /force_review 手动触发
"""
import os
import json
from core.config_loader import load_runtime_config
from core.memory_guard import guarded_save, PATTERN_METADATA_KEYS
from core.report_context_store import load_report_context, get_report_context_for_stock
from core.http_client import post_file_with_retry
from core.llm_runtime import extract_chat_message_text, llm_completion_options
import re
import logging
import time
import signal
from datetime import datetime, timedelta
from pathlib import Path

import akshare as ak
from core.data_provider import get_provider
import pandas as pd

try:
    from core.herd_signal_loader import is_herd_active, load_herd_signal as _load_herd_signal
except Exception:
    def _load_herd_signal(max_staleness_days: int = 1):  # type: ignore[override]
        return {}

    def is_herd_active(hs):  # type: ignore[override]
        return bool(isinstance(hs, dict) and hs.get("signal") not in {None, "", "WAIT"})

# === 日志配置 ===
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('reflection.log', encoding='utf-8'),
    ]
)
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"
DEFAULT_LLM_TIMEOUT = 180
DEFAULT_LLM_MAX_RETRIES = 2
DEFAULT_MAX_RUNTIME_SEC = 5400
DEFAULT_CLOSE_FETCH_CALL_TIMEOUT_SEC = 8
DEFAULT_CLOSE_FETCH_BUDGET_SEC = 5400

# [V8.1] Pattern taxonomy (enum-only keys)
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
    "trap_prone",
    "independent_alpha",
    "early_panic_reversal",
    "afternoon_only_breakout",
    "pressure_rejection_no_chase",
    "high_open_pulse_fade",
    "oversold_repair_only",
    "low_buy_responsive",
}

# [V8.2→V9.0] Verdict override: board-aware miss + wrong severity grading
MISS_VERDICTS = {"MILD_MISS", "CLEAR_MISS", "MAJOR_MISS"}
WRONG_VERDICTS = {"MILD_WRONG", "CLEAR_WRONG", "MAJOR_WRONG"}
ALL_SEVERITY_VERDICTS = MISS_VERDICTS | WRONG_VERDICTS
ALL_VERDICTS = {"CORRECT", "WRONG", "MISSED", "LUCKY"} | ALL_SEVERITY_VERDICTS
VALID_ACTIONS = {"BUY", "HOLD", "WAIT", "SELL"}

VERDICT_SUCCESS_MAP = {
    "CORRECT": True, "LUCKY": True,
    "WRONG": False, "MISSED": False,
    "MILD_MISS": False, "CLEAR_MISS": False, "MAJOR_MISS": False,
    "MILD_WRONG": False, "CLEAR_WRONG": False, "MAJOR_WRONG": False,
}
VERDICT_EMOJI = {
    "CORRECT": "✅", "WRONG": "❌", "MISSED": "⚠️", "LUCKY": "🍀",
    "MILD_MISS": "🟠", "CLEAR_MISS": "🟡", "MAJOR_MISS": "🔴",
    "MILD_WRONG": "🟠", "CLEAR_WRONG": "🟡", "MAJOR_WRONG": "🔴",
}


def _is_st_name(name: str = "") -> bool:
    n = str(name or "").upper().replace(" ", "")
    return "ST" in n  # covers ST/*ST


def _get_limit_pct(code: str, name: str = "") -> float:
    if _is_st_name(name):
        return 5.0
    code6 = "".join(ch for ch in str(code or "") if ch.isdigit())[:6]
    if code6.startswith("30") or code6.startswith("68"):
        return 20.0
    if code6.startswith("60") or code6.startswith("00"):
        return 10.0
    return 10.0  # fallback


def _safe_finite(val, default=0.0):
    """Return val if finite float, else default. Guards NaN/Inf from LLM/data."""
    import math
    try:
        f = float(val)
        return f if math.isfinite(f) else default
    except (TypeError, ValueError):
        return default


def _classify_miss_severity(decision: str, pct_change: float, limit_pct: float):
    pct_change = _safe_finite(pct_change)
    limit_pct = _safe_finite(limit_pct)
    if decision not in ("WAIT", "SELL") or pct_change <= 0 or limit_pct <= 0:
        return None, 0.0, 0.0
    ratio = pct_change / limit_pct
    effective_ratio = ratio * (1.5 if decision == "SELL" else 1.0)

    if effective_ratio < 0.3:
        return None, ratio, effective_ratio
    if effective_ratio < 0.5:
        return "MILD_MISS", ratio, effective_ratio
    if effective_ratio < 0.8:
        return "CLEAR_MISS", ratio, effective_ratio
    return "MAJOR_MISS", ratio, effective_ratio


def _classify_wrong_severity(decision: str, pct_change: float, limit_pct: float):
    """Grade wrong-direction severity for BUY/HOLD + negative outcome.
    HOLD gets 0.75x multiplier (less aggressive than BUY).
    """
    pct_change = _safe_finite(pct_change)
    limit_pct = _safe_finite(limit_pct)
    if decision not in ("BUY", "HOLD") or pct_change >= 0 or limit_pct <= 0:
        return None, 0.0, 0.0
    abs_drop = abs(pct_change)
    ratio = abs_drop / limit_pct
    effective_ratio = ratio * (1.0 if decision == "BUY" else 0.75)

    if effective_ratio < 0.3:
        return None, ratio, effective_ratio
    if effective_ratio < 0.5:
        return "MILD_WRONG", ratio, effective_ratio
    if effective_ratio < 0.8:
        return "CLEAR_WRONG", ratio, effective_ratio
    return "MAJOR_WRONG", ratio, effective_ratio


def _apply_verdict_override(reflection: dict, decision: str, pct_change: float, code: str, name: str = ""):
    if not isinstance(reflection, dict):
        return reflection

    llm_verdict = str(reflection.get("verdict", "MISSED")).upper()
    reflection["llm_verdict"] = llm_verdict

    limit_pct = _get_limit_pct(code, name)
    pct = _safe_finite(pct_change)

    # Try miss direction (WAIT/SELL + stock went up)
    severity, ratio, eff_ratio = _classify_miss_severity(decision, pct, limit_pct)
    # Try wrong direction (BUY/HOLD + stock went down)
    if severity is None:
        severity, ratio, eff_ratio = _classify_wrong_severity(decision, pct, limit_pct)

    final_verdict = severity if severity else llm_verdict
    reflection["verdict"] = final_verdict

    if severity:
        logger.info(
            "verdict_override code=%s decision=%s pct=%.2f limit=%.1f ratio=%.3f eff=%.3f llm=%s final=%s",
            code, decision, pct, limit_pct, ratio, eff_ratio, llm_verdict, final_verdict
        )
    return reflection


# ==================== 工具函数 ====================

def load_config():
    """Load merged runtime config (.env + config schema + env override)."""
    return load_runtime_config()


def load_json(filepath):
    """安全加载 JSON"""
    try:
        with open(filepath, 'r', encoding='utf-8') as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        if 'simulation' in str(filepath):
            return []
        return {}


def save_json(filepath, data):
    """安全保存 JSON"""
    filepath = Path(filepath)
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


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


def _safe_int(value, default):
    try:
        return int(str(value).strip())
    except Exception:
        return default


def _safe_float(value, default=0.0):
    try:
        if value in (None, "", "N/A", "NA"):
            return default
        return float(value)
    except Exception:
        return default


def _format_pct(value, default="N/A"):
    """安全百分比格式化，避免 N/A/空值导致 float 异常。"""
    try:
        if value in (None, "", "N/A", "NA"):
            return default
        return f"{float(value):.2f}"
    except Exception:
        return default


def _to_bool(value):
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def _safe_enum(value, allowed, default):
    normalized = str(value or "").strip().upper()
    return normalized if normalized in allowed else default


def _run_with_timeout(timeout_sec, fn):
    """
    执行阻塞调用并施加硬超时，避免单次网络调用卡死整个批次。
    timeout_sec <= 0 时不启用超时。
    """
    if timeout_sec <= 0:
        return fn()

    def _handler(signum, frame):
        raise TimeoutError(f"timeout after {timeout_sec}s")

    previous = signal.signal(signal.SIGALRM, _handler)
    signal.setitimer(signal.ITIMER_REAL, timeout_sec)
    try:
        return fn()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def _build_report_summary(report_bundle):
    selected_type = report_bundle.get("selected_type", "")
    selected = report_bundle.get("selected", {}) or {}
    if not selected:
        return "无昨晚有效报告结论", selected_type, selected

    scenarios = selected.get("scenarios", {}) or {}
    summary = "\n".join([
        f"- 选用来源: {selected_type or 'N/A'}",
        f"- 昨晚结论: {selected.get('final_decision', 'N/A')}",
        f"- 昨晚战法: {selected.get('trade_style', 'N/A')}",
        f"- 昨晚主剧本: {scenarios.get('primary', 'N/A')}",
        f"- 昨晚副剧本: {scenarios.get('secondary', 'N/A')}",
        f"- 昨晚熔断线: {scenarios.get('circuit_breaker', 'N/A')}",
        f"- 昨晚核心逻辑: {selected.get('reason', 'N/A')}",
    ])
    return summary, selected_type, selected


def _normalize_reflection_payload(reflection):
    if not isinstance(reflection, dict):
        return None

    verdict_enum = ALL_VERDICTS
    report_verdict_enum = {"ALIGNED", "CONFLICT", "MISSING", "UNKNOWN"}
    execution_alignment_enum = {"ALIGNED", "DEVIATED", "UNKNOWN"}

    pattern_update = reflection.get("pattern_update")
    if not isinstance(pattern_update, dict):
        pattern_update = {}
    memory_update = reflection.get("memory_update")
    if not isinstance(memory_update, dict):
        memory_update = {}

    return {
        **reflection,
        "verdict": _safe_enum(reflection.get("verdict"), verdict_enum, "MISSED"),
        "consistency": str(reflection.get("consistency", "")).strip() or "N/A",
        "profit_if_acted": str(reflection.get("profit_if_acted", "")).strip() or "N/A",
        "root_cause": str(reflection.get("root_cause", "")).strip() or "N/A",
        "lesson": str(reflection.get("lesson", "")).strip() or "N/A",
        "report_verdict": _safe_enum(
            reflection.get("report_verdict"), report_verdict_enum, "UNKNOWN"
        ),
        "execution_alignment": _safe_enum(
            reflection.get("execution_alignment"), execution_alignment_enum, "UNKNOWN"
        ),
        "report_error_reason": str(reflection.get("report_error_reason", "")).strip() or "none",
        "execution_error_reason": str(reflection.get("execution_error_reason", "")).strip() or "none",
        "pattern_update": {
            "should_update": _to_bool(pattern_update.get("should_update")),
            "pattern_key": str(pattern_update.get("pattern_key", "")).strip(),
            "is_success": _to_bool(pattern_update.get("is_success")),
            "description": str(pattern_update.get("description", "")).strip(),
        },
        "memory_update": {
            "should_update": _to_bool(memory_update.get("should_update")),
            "tag": str(memory_update.get("tag", "")).strip(),
            "note": str(memory_update.get("note", "")).strip(),
        },
    }


def call_llm_json_with_retry(
    client,
    model,
    prompt,
    context_tag,
    timeout_sec,
    max_retries,
    config=None,
):
    """
    带超时与重试的统一 LLM JSON 调用。
    任一单股失败只返回 None，不中断整批复盘。
    """
    total_attempts = max(1, max_retries + 1)
    for attempt in range(1, total_attempts + 1):
        try:
            resp = client.chat.completions.create(
                model=model,
                messages=[{"role": "user", "content": prompt}],
                temperature=0.3,
                **llm_completion_options(
                    config,
                    "REFLECTION_MAX_COMPLETION_TOKENS",
                    8000,
                    timeout=timeout_sec,
                ),
            )
            text = extract_chat_message_text(resp)
            match = re.search(r'\{.*\}', text, re.DOTALL)
            if match:
                return json.loads(match.group())
            logger.warning(f"{context_tag} 第{attempt}/{total_attempts}次响应不含JSON")
        except Exception as e:
            logger.warning(f"{context_tag} 第{attempt}/{total_attempts}次失败: {e}")

        # 轻量退避，避免打爆上游
        if attempt < total_attempts:
            time.sleep(min(2 * attempt, 5))

    logger.error(f"{context_tag} 重试耗尽，跳过")
    return None


# ==================== 收盘数据获取 ====================

def get_daily_close_data(
    codes,
    call_timeout_sec=DEFAULT_CLOSE_FETCH_CALL_TIMEOUT_SEC,
    total_budget_sec=DEFAULT_CLOSE_FETCH_BUDGET_SEC,
):
    """
    获取今日收盘数据 (C: 实际结果)
    返回 {code: {close, pct_change, high, low, volume}}
    包含重试机制与新浪源兜底 (防止单源挂掉导致复盘失败)
    """
    import time
    import random
    from utils.anti_spider import twin_dynamic_sleep
    
    result = {}
    started_at = time.time()
    today = datetime.now().strftime("%Y%m%d")
    start = (datetime.now() - timedelta(days=5)).strftime("%Y%m%d")

    for code in codes:
        elapsed = int(time.time() - started_at)
        if total_budget_sec > 0 and elapsed >= total_budget_sec:
            logger.error(
                f"⛔ 收盘数据抓取达到预算上限({total_budget_sec}s)，提前结束。"
                f"已成功抓取 {len(result)}/{len(codes)} 只。"
            )
            break
        try:
            df = None
            # Unified data_provider (Sina primary → EM fallback)
            _dp = get_provider()
            _r = _dp.fetch_hist(code, start, today)
            if _r.ok and _r.data is not None:
                df = _r.data
            else:
                logger.warning(f"获取 {code} via data_provider 失败: {_r.error_code} {_r.error_message}")

            if df is not None and len(df) > 0:
                # 统一列名应对新浪源
                col_map = {
                    '日期': 'date', '开盘': 'open', '收盘': 'close',
                    '最高': 'high', '最低': 'low', '成交量': 'volume',
                    '涨跌幅': 'pct_chg', '换手率': 'turnover'
                }
                df = df.rename(columns=col_map)
                
                # Sina 返回可能没有 pct_chg 列，手工计算最后两天的涨幅即可
                if 'pct_chg' not in df.columns and 'close' in df.columns and len(df) >= 2:
                    df['pct_chg'] = df['close'].pct_change() * 100

                # 确保最后一行数据包含关键指标
                if 'close' in df.columns and 'high' in df.columns and 'low' in df.columns and 'volume' in df.columns:
                    latest = df.iloc[-1]
                    result[code] = {
                        "close": float(latest['close']),
                        "pct_change": float(latest['pct_chg']) if 'pct_chg' in latest and pd.notna(latest['pct_chg']) else 0.0,
                        "high": float(latest['high']),
                        "low": float(latest['low']),
                        "volume": float(latest['volume']),
                        "date": str(latest['date']) if 'date' in latest else today
                    }
                    logger.debug(f"成功获取 {code} 收盘数据")
            twin_dynamic_sleep("interval")
        except Exception as e:
            logger.warning(f"获取 {code} 收盘全流程异常: {e}")

    return result


# ==================== LLM 复盘 ====================

def llm_reflect(
    client,
    model,
    sim,
    result_c,
    timeout_sec=DEFAULT_LLM_TIMEOUT,
    max_retries=DEFAULT_LLM_MAX_RETRIES,
    config=None,
):
    """
    调用 LLM 进行复盘归因分析（兼容旧路径，当前主流程使用轨迹版）
    返回结构化反思结果
    """
    plan_a = sim.get('context_fingerprint', {})
    action_b = sim.get('simulated_decision', 'WAIT')
    snapshot = sim.get('snapshot', {})

    prompt = f"""**【V8.0 深度复盘任务】**

**A (预判/晚间解盘方针)**: 方针={plan_a.get('battle_plan', '未知')}, 情绪={plan_a.get('sentiment', '未知')}, 温度={plan_a.get('temperature', '未知')}
**B (盘中模拟决策)**: {action_b} (量比={snapshot.get('vol_ratio', 'N/A')}, 乖离={snapshot.get('ma_bias', 'N/A')}%)
**C (实际结果)**: 涨跌幅 {_format_pct(result_c.get('pct_change', 'N/A'))}%, 收盘 {result_c.get('close', 'N/A')}
**股票**: {sim.get('name', '')} ({sim.get('code', '')})
**决策理由**: {sim.get('llm_reason', '')}

**请严格按以下维度分析 (控制变量法)**:

1. **执行一致性 (A vs B)**: 决策 B 是否违背了晚间解盘方针 A？
   - 例如: 方针说空仓，模拟却追高？
   
2. **结果验证 (B vs C)**: 决策 B 如果执行，会盈利还是亏损？
   - BUY 且涨 = ✅ 正确
   - BUY 且跌 = ❌ 错误
   - WAIT 且涨 = ⚠️ 错过机会
   - WAIT 且跌 = ✅ 正确回避

3. **深度归因 (The Why)**:
   - 环境 A 判断错了？(大盘突变)
   - 个股形态陷阱？(缩量诱多/骗炮)
   - 纯随机波动？

**请严格输出以下 JSON**:
{{
    "verdict": "CORRECT / WRONG / MISSED / LUCKY",
    "consistency": "B 是否遵守 A 的方针 (是/否 + 原因)",
    "profit_if_acted": "估算盈亏百分比",
    "root_cause": "归因分析 (环境/形态/随机)",
    "pattern_update": {{
        "should_update": true/false,
        "pattern_key": "环境_形态 组合键 (如 'bullish_vol_breakout')",
        "is_success": true/false,
        "description": "模式描述"
    }},
    "memory_update": {{
        "should_update": true/false,
        "tag": "从以下选择: trap_prone / independent_alpha / early_panic_reversal / afternoon_only_breakout / pressure_rejection_no_chase / high_open_pulse_fade / oversold_repair_only / low_buy_responsive",
        "note": "记忆备注"
    }},
    "lesson": "一句话总结教训 (≤30字)"
}}"""

    return call_llm_json_with_retry(
        client=client,
        model=model,
        prompt=prompt,
        context_tag=f"LLM 复盘失败 ({sim.get('code', '?')})",
        timeout_sec=timeout_sec,
        max_retries=max_retries,
        config=config,
    )


def llm_reflect_trajectory(
    client,
    model,
    sims,
    result_c,
    report_summary="无昨晚有效报告结论",
    timeout_sec=DEFAULT_LLM_TIMEOUT,
    max_retries=DEFAULT_LLM_MAX_RETRIES,
    config=None,
):
    """
    轨迹级复盘：一只股票的全天决策故事
    替代逐条 llm_reflect，提供更深层的行为归因
    """
    code = sims[0].get("code", "")
    name = sims[0].get("name", "")
    plan_a = sims[0].get("context_fingerprint", {})

    # [V8.2→V9.0] Board-aware hard constraints for LLM prompt
    limit_pct = _get_limit_pct(code, name)
    wait_threshold = round(0.3 * limit_pct, 1)
    sell_threshold = round(0.2 * limit_pct, 1)
    buy_wrong_pct = round(0.3 * limit_pct, 1)
    hold_wrong_pct = round(0.4 * limit_pct, 1)

    trajectory_lines = []
    for s in sims:
        snap = s.get("snapshot", {})
        triggers_str = "+".join(s.get("triggers", []))[:40]
        trajectory_lines.append(
            "  %s | %s | %s(%s%%) | 量比=%.1f 乖离=%.1f%% | %s" % (
                s.get("timestamp", "")[11:16],
                triggers_str,
                s.get("simulated_decision", "?"),
                s.get("confidence", 0),
                snap.get("vol_ratio", 0),
                snap.get("ma_bias", 0),
                (s.get("llm_reason", "") or "")[:30]
            ))

    actions = [s.get("simulated_decision", "WAIT") for s in sims]
    buy_count = actions.count("BUY")
    wait_count = actions.count("WAIT")
    pct = _format_pct(result_c.get("pct_change", "N/A"))

    herd_a_snippet = "无"
    try:
        hs = _load_herd_signal()
        if is_herd_active(hs):
            sig = str(hs.get("signal", "WAIT"))
            holding = [str(x).strip() for x in hs.get("holding", []) if str(x).strip()]
            uni = hs.get("uniqueness", {}) if isinstance(hs.get("uniqueness"), dict) else {}
            top1 = str(uni.get("top1", "") or "")
            top1_name = str(uni.get("top1_name", "") or "")
            target_code = holding[0] if holding else top1
            target_name = top1_name if top1_name else (name or "?")
            if target_code:
                herd_a_snippet = f"[量化抱团] 当日信号: {sig} | 标的: {target_name}({target_code})"
    except Exception:
        herd_a_snippet = "无"

    prompt = f"""**【V8.0 轨迹复盘】**

**A (晚间解盘方针)**: 方针={plan_a.get('battle_plan', '未知')}, 情绪={plan_a.get('sentiment', '未知')}, 温度={plan_a.get('temperature', '未知')}
**H (量化抱团)**: {herd_a_snippet}
**股票**: {name} ({code})
**收盘结果(C)**: 涨跌幅 {pct}%, 收盘 {result_c.get('close', 'N/A')}
**R (昨晚报告结论)**:
{report_summary}

**全天决策轨迹(B)** ({len(sims)}次观察, BUY={buy_count} WAIT={wait_count}):
{chr(10).join(trajectory_lines)}

**分析要求 (控制变量法)**:
1. 把全天决策作为完整故事：哪些时间点是关键转折？
2. 决策方向变化(BUY→WAIT 或 WAIT→BUY)的时机和理由对不对？
3. 如果全天单一方向(如全WAIT)：是正确回避还是错失窗口？
4. 该股的"盘中脾气"规律？(早盘诱多→午后杀, 或低开→尾盘逆转)
5. 比较 B 与 R：盘中决策是否沿着昨晚报告主剧本执行，还是偏离到副剧本/熔断线？

**硬性判定规则 (MUST follow)**:
- 该股涨停幅度={limit_pct}%
- 若 B=WAIT 且 C 涨幅 > {wait_threshold}%，verdict 必须为 MISSED
- 若 B=SELL 且 C 涨幅 > {sell_threshold}%，verdict 必须为 MISSED
- 若 B=BUY 且 C 跌幅 > {buy_wrong_pct}%，verdict 必须为 WRONG
- 若 B=HOLD 且 C 跌幅 > {hold_wrong_pct}%，verdict 必须为 WRONG
- 程序化覆写为最终裁决

**请严格输出 JSON**:
{{
    "verdict": "CORRECT / WRONG / MISSED / LUCKY",
    "consistency": "B 是否遵守 A 的方针 (是/否 + 原因)",
    "report_verdict": "ALIGNED / CONFLICT / MISSING / UNKNOWN",
    "execution_alignment": "ALIGNED / DEVIATED / UNKNOWN",
    "report_error_reason": "若 report_verdict=CONFLICT，填写冲突原因；否则填 none",
    "execution_error_reason": "若 execution_alignment=DEVIATED，填写偏离原因；否则填 none",
    "profit_if_acted": "估算盈亏百分比",
    "root_cause": "归因分析 (环境/形态/随机)",
    "pattern_update": {{
        "should_update": true/false,
        "pattern_key": "环境_形态 组合键 (如 'bullish_vol_breakout')",
        "is_success": true/false,
        "description": "模式描述"
    }},
    "memory_update": {{
        "should_update": true/false,
        "tag": "从以下选择: trap_prone / independent_alpha / early_panic_reversal / afternoon_only_breakout / pressure_rejection_no_chase / high_open_pulse_fade / oversold_repair_only / low_buy_responsive",
        "note": "记忆备注"
    }},
    "lesson": "一句话总结教训 (≤30字)"
}}"""

    return call_llm_json_with_retry(
        client=client,
        model=model,
        prompt=prompt,
        context_tag=f"LLM 轨迹复盘失败 ({code})",
        timeout_sec=timeout_sec,
        max_retries=max_retries,
        config=config,
    )


def _pick_representative_action(sims_group):
    """[V9.0] Pick representative action from latest date using majority vote.
    Normalizes to VALID_ACTIONS. Tie-break: conservative WAIT > HOLD > SELL > BUY.
    """
    if not sims_group:
        return "WAIT"
    latest_date = max(s.get("timestamp", "")[:10] for s in sims_group)
    latest_sims = [s for s in sims_group if s.get("timestamp", "")[:10] == latest_date]
    if not latest_sims:
        latest_sims = sims_group
    actions = [str(s.get("simulated_decision", "WAIT")).upper().strip() for s in latest_sims]
    actions = [a if a in VALID_ACTIONS else "WAIT" for a in actions]
    from collections import Counter
    counts = Counter(actions)
    max_count = counts.most_common(1)[0][1]
    tie_break_order = ["WAIT", "HOLD", "SELL", "BUY"]
    for action in tie_break_order:
        if counts.get(action, 0) == max_count:
            return action
    return "WAIT"


# ==================== 记忆更新 ====================

def _fuzzy_match_pattern_key(raw_key):
    """模糊匹配：至少 2 个 token 交集才视为有效。"""
    if not raw_key:
        return None
    raw_tokens = set(raw_key.replace("-", "_").split("_"))
    best_key, best_score = None, 0
    for enum_key in PATTERN_TAXONOMY:
        score = len(raw_tokens & set(enum_key.split("_")))
        if score > best_score:
            best_score = score
            best_key = enum_key
    return best_key if best_score >= 2 else None


def update_pattern_library(reflection, sim):
    """根据复盘结果更新 pattern_library.json
    V8.1: 枚举化 + success 口径统一（不信任 LLM 的 is_success）
    """
    pattern_update = reflection.get("pattern_update", {})
    if not pattern_update.get("should_update"):
        return

    raw_key = str(pattern_update.get("pattern_key", "")).strip().lower()
    verdict = str(reflection.get("verdict", "")).upper()

    # V8.1→V9.0: verdict → success via centralized VERDICT_SUCCESS_MAP
    if verdict not in VERDICT_SUCCESS_MAP:
        logger.info(f"📚 Pattern skip: verdict={verdict} not in taxonomy (key={raw_key})")
        return
    is_success = VERDICT_SUCCESS_MAP[verdict]

    # Boost-obs patch: reject overlong / non-printable keys (验收标准 #5)
    if len(raw_key) > 80 or (raw_key and not raw_key.isprintable()):
        logger.warning("Pattern key %r rejected: overlong or non-printable chars", raw_key[:20])
        return

    # Boost-obs patch: reject reserved metadata keys (验收标准 #4)
    if raw_key in PATTERN_METADATA_KEYS:
        logger.warning("Pattern key %r is reserved metadata; skipping", raw_key)
        return

    # V8.1: 枚举校验
    if raw_key in PATTERN_TAXONOMY:
        pattern_key = raw_key
    else:
        pattern_key = _fuzzy_match_pattern_key(raw_key)
        if pattern_key:
            logger.info(f"📚 Pattern key 归并: '{raw_key}' → '{pattern_key}'")
        else:
            logger.warning(f"⚠️ Pattern key '{raw_key}' 不在枚举表中且无法归并，跳过")
            return

    library = load_json(DATA_DIR / "pattern_library.json")

    if pattern_key not in library:
        library[pattern_key] = {
            "description": PATTERN_TAXONOMY.get(pattern_key, pattern_update.get("description", "")),
            "total_calls": 0,
            "success_calls": 0,
            "win_rate": 0.0,
            "last_updated": "",
            "examples": [],
        }

    entry = library[pattern_key]
    entry["total_calls"] += 1
    if is_success:
        entry["success_calls"] += 1
    entry["win_rate"] = round(entry["success_calls"] / entry["total_calls"], 3)
    entry["last_updated"] = datetime.now().strftime("%Y-%m-%d")

    # 保留 raw_verdict 用于审计追踪
    entry["examples"].append({
        "date": sim.get("timestamp", ""),
        "code": sim.get("code", ""),
        "action": sim.get("simulated_decision", ""),
        "raw_verdict": verdict,
        "is_success": is_success,
    })
    entry["examples"] = entry["examples"][-10:]

    if entry["total_calls"] >= 5:
        entry["verdict"] = (
            "AVOID" if entry["win_rate"] < 0.3
            else "TRUST" if entry["win_rate"] > 0.7
            else "NEUTRAL"
        )

    ok = guarded_save(DATA_DIR / "pattern_library.json", library, kind="pattern")
    if ok:
        logger.info(
            f"📚 Pattern 更新: {pattern_key} total={entry['total_calls']} "
            f"wr={entry['win_rate']} verdict_src={verdict}"
        )
    else:
        logger.error(f"🚫 Pattern 写入被隔离: {pattern_key}")


def update_stock_memory(reflection, sim):
    """根据复盘结果更新 stock_memory.json"""
    memory_update = reflection.get("memory_update", {})
    if not memory_update.get("should_update"):
        return

    code = sim.get("code", "")
    if not code:
        return

    memories = load_json(DATA_DIR / "stock_memory.json")

    if code not in memories:
        memories[code] = {
            "name": sim.get("name", ""),
            "tags": [],
            "personality": {},
            "trap_history": [],
            "last_updated": ""
        }

    entry = memories[code]

    # [R3] Initialize tag_weights (backward compatible)
    if "tag_weights" not in entry:
        entry["tag_weights"] = {t: 1.0 for t in entry.get("tags", [])}

    # 添加标签 (去重 + 枚举校验)
    tag = str(memory_update.get("tag", "")).strip()
    if tag and tag not in ALLOWED_MEMORY_TAGS:
        logger.warning(f"⚠️ invalid_tag_skipped code={code} tag={tag}")
        tag = ""
    if tag and tag not in entry["tags"]:
        entry["tags"].append(tag)
        entry["tag_weights"][tag] = 1.0

    # [R3] When independent_alpha confirmed, reduce trap_prone weight
    if tag == "independent_alpha":
        if "trap_prone" in entry["tag_weights"]:
            old_weight = entry["tag_weights"].get("trap_prone", 1.0)
            entry["tag_weights"]["trap_prone"] = max(0.0, old_weight - 0.3)

    # [R3] Prune low-weight tags
    WEIGHT_PRUNE_THRESHOLD = 0.3
    entry["tags"] = [t for t in entry["tags"] if entry["tag_weights"].get(t, 1.0) >= WEIGHT_PRUNE_THRESHOLD]

    # 添加记录
    note = memory_update.get("note", "")
    if note:
        entry["trap_history"].append(f"{datetime.now().strftime('%Y-%m-%d')} {note}")
        entry["trap_history"] = entry["trap_history"][-20:]  # 保留最近 20 条

    entry["last_updated"] = datetime.now().strftime("%Y-%m-%d")

    # [V8.0.2] last_calls FIFO
    _daily_c = reflection.get("_daily_data", {})
    _act = sim.get("simulated_decision", "WAIT")
    _pct = round(_safe_float(_daily_c.get("pct_change", 0), 0.0), 2) if _daily_c else 0
    # [V9.0] Use centralized VERDICT_SUCCESS_MAP for _right determination
    _final_verdict = str(reflection.get("verdict", "")).upper()
    if _final_verdict in VERDICT_SUCCESS_MAP:
        _right = VERDICT_SUCCESS_MAP[_final_verdict]
    elif _daily_c:
        _right = (
            (_act in ("BUY", "HOLD") and _pct > 0) or
            (_act in ("WAIT", "SELL") and _pct <= 0)
        )
    else:
        _right = False
    new_call = {
        "date": datetime.now().strftime("%Y-%m-%d"),
        "action": _act,
        "confidence": sim.get("confidence", 0),
        "actual_next_day_pct": _pct,
        "verdict": "RIGHT" if _right else "WRONG",
        "miss_reason": reflection.get("lesson", "")
    }
    entry.setdefault("last_calls", [])
    entry["last_calls"] = entry["last_calls"][-4:] + [new_call]

    save_json(DATA_DIR / "stock_memory.json", memories)
    logger.info(f"\U0001f9e0 Memory \u66f4\u65b0: {code} ({sim.get('name', '')}) +tag:{tag} +call:{new_call['verdict']}")


# ==================== 报告生成 ====================

def generate_report(reflections, simulations, daily_data):
    """[V9.0] Generate human-readable evolution report — deduped by stock code."""
    today = datetime.now().strftime("%Y-%m-%d")

    # --- F1: Dedup by code — pick latest-timestamp entry per stock ---
    code_best = {}
    for sim, ref in zip(simulations, reflections):
        code = sim.get("code", "unknown")
        ts = sim.get("timestamp", "")
        if code not in code_best or ts > code_best[code][2]:
            code_best[code] = (ref, sim, ts)

    deduped_all = [(ref, sim, code) for code, (ref, sim, _) in code_best.items()]
    total_stocks = len(deduped_all)
    failed_reflections = sum(1 for r, _, _ in deduped_all if r is None)
    valid_refs = [(r, s, c) for r, s, c in deduped_all if r is not None]
    total = len(valid_refs)

    correct = sum(1 for r, _, _ in valid_refs if r.get("verdict") == "CORRECT")
    wrong_raw = sum(1 for r, _, _ in valid_refs if r.get("verdict") == "WRONG")
    missed_raw = sum(1 for r, _, _ in valid_refs if r.get("verdict") == "MISSED")
    mild_miss = sum(1 for r, _, _ in valid_refs if r.get("verdict") == "MILD_MISS")
    clear_miss = sum(1 for r, _, _ in valid_refs if r.get("verdict") == "CLEAR_MISS")
    major_miss = sum(1 for r, _, _ in valid_refs if r.get("verdict") == "MAJOR_MISS")
    mild_wrong = sum(1 for r, _, _ in valid_refs if r.get("verdict") == "MILD_WRONG")
    clear_wrong = sum(1 for r, _, _ in valid_refs if r.get("verdict") == "CLEAR_WRONG")
    major_wrong = sum(1 for r, _, _ in valid_refs if r.get("verdict") == "MAJOR_WRONG")

    # F4: Aggregate counters
    total_missed = missed_raw + mild_miss + clear_miss + major_miss
    total_wrong = wrong_raw + mild_wrong + clear_wrong + major_wrong

    lines = [
        f"# 🧬 V9.0 进化复盘报告",
        f"**日期**: {today}",
        f"**唯一股票数**: {total_stocks} (复盘成功: {total}, 失败: {failed_reflections})",
        f"**模拟决策条目**: {len(simulations)}",
        "",
        "---",
        "",
        "## 📊 总览",
        "| 指标 | 数值 |",
        "|------|------|",
        f"| ✅ 判断正确 | {correct} |",
        f"| ❌ 判断错误 (总计) | {total_wrong} |",
        f"| ⚠️ 错过机会 (总计) | {total_missed} |",
    ]

    if total_wrong > 0:
        if wrong_raw > 0:
            lines.append(f"|   ↳ WRONG (未分级) | {wrong_raw} |")
        if mild_wrong > 0:
            lines.append(f"|   ↳ 🟠 轻微错判 (MILD) | {mild_wrong} |")
        if clear_wrong > 0:
            lines.append(f"|   ↳ 🟡 明显错判 (CLEAR) | {clear_wrong} |")
        if major_wrong > 0:
            lines.append(f"|   ↳ 🔴 严重错判 (MAJOR) | {major_wrong} |")

    if total_missed > 0:
        if missed_raw > 0:
            lines.append(f"|   ↳ MISSED (未分级) | {missed_raw} |")
        if mild_miss > 0:
            lines.append(f"|   ↳ 🟠 轻微错过 (MILD) | {mild_miss} |")
        if clear_miss > 0:
            lines.append(f"|   ↳ 🟡 明显错过 (CLEAR) | {clear_miss} |")
        if major_miss > 0:
            lines.append(f"|   ↳ 🔴 严重错过 (MAJOR) | {major_miss} |")

    if total > 0:
        raw_accuracy = round(correct / total * 100, 1)
        miss_penalty = 0.3 * mild_miss + 0.6 * clear_miss + 1.0 * major_miss
        wrong_penalty = 0.3 * mild_wrong + 0.6 * clear_wrong + 1.0 * major_wrong
        weighted_score = correct - miss_penalty - wrong_penalty
        weighted_accuracy = round(weighted_score / total * 100, 1)
        lines.append(f"| 📈 原始准确率 | {raw_accuracy}% |")
        lines.append(f"| 📊 加权准确率 | {weighted_accuracy}% |")
    lines.append("")

    lines.append("## 📝 逐笔复盘")
    lines.append("")

    for i, (ref, sim, code) in enumerate(valid_refs):
        name = sim.get("name", "?")
        verdict = ref.get("verdict", "")
        emoji = VERDICT_EMOJI.get(verdict, "❓")
        cd = daily_data.get(code, {})

        lines.append(f"### {i+1}. {name} ({code}) {emoji}")
        lines.append(f"- **盘中决策 (B)**: {sim.get('simulated_decision', 'N/A')}")
        lines.append(f"- **量比**: {sim.get('snapshot', {}).get('vol_ratio', 'N/A')}")
        lines.append(f"- **收盘涨跌 (C)**: {_format_pct(cd.get('pct_change', 'N/A'))}%")
        lines.append(f"- **判定**: {verdict}")
        if ref.get("llm_verdict") and ref.get("llm_verdict") != ref.get("verdict"):
            lines.append(f"- **覆写**: LLM={ref.get('llm_verdict')} -> FINAL={ref.get('verdict')}")
        lines.append(
            f"- **R 对齐**: report={ref.get('report_verdict', 'UNKNOWN')} | "
            f"execution={ref.get('execution_alignment', 'UNKNOWN')}"
        )
        report_error_reason = ref.get("report_error_reason", "none")
        execution_error_reason = ref.get("execution_error_reason", "none")
        if report_error_reason and str(report_error_reason).lower() != "none":
            lines.append(f"- **报告偏差原因**: {report_error_reason}")
        if execution_error_reason and str(execution_error_reason).lower() != "none":
            lines.append(f"- **执行偏差原因**: {execution_error_reason}")
        lines.append(f"- **归因**: {ref.get('root_cause', 'N/A')}")
        lines.append(f"- **教训**: {ref.get('lesson', 'N/A')}")
        lines.append("")

    lines.append("---")
    # [V8.0.2] calibration stats
    lines.append('')
    lines.append("## \U0001f4ca \u7cfb\u7edf\u6821\u51c6\u7edf\u8ba1 (\u6700\u8fd1 60 \u4e2a\u4ea4\u6613\u65e5)")
    try:
        _all_s = load_json(DATA_DIR / "intraday_simulation.json") + simulations
        _cal_d = sorted(set(s.get("timestamp","")[:10] for s in _all_s if s.get("timestamp")))
        _cal_r = set(_cal_d[-60:])
        _cal_s = [s for s in _all_s if s.get("timestamp","")[:10] in _cal_r]
        if _cal_s:
            _acts = [s.get("simulated_decision","WAIT") for s in _cal_s]
            _dist = {a: _acts.count(a) for a in ["BUY","HOLD","WAIT","SELL"]}
            _avg_c = sum(s.get("confidence",0) for s in _cal_s) / len(_cal_s)
            lines.append(f'- \u603b\u6b21\u6570\uff1a{len(_cal_s)}')
            lines.append(f'- BUY/HOLD/WAIT/SELL\uff1a{_dist.get("BUY",0)}/{_dist.get("HOLD",0)}/{_dist.get("WAIT",0)}/{_dist.get("SELL",0)}')
            lines.append(f'- \u5e73\u5747\u7f6e\u4fe1\u5ea6\uff1a{_avg_c:.1f}%')
            _vr = [r for r in reflections if r]
            if _vr:
                _cor = sum(1 for r in _vr if r.get("verdict")=="CORRECT")
                lines.append(f'- \u672c\u6279\u51c6\u786e\u7387\uff1a{_cor}/{len(_vr)}')
            save_json(DATA_DIR / "llm_calibration.json", {"window": 60, "stats": {"total": len(_cal_s), "dist": _dist, "avg_conf": round(_avg_c,1)}, "updated": datetime.now().strftime("%Y-%m-%d")})
        else:
            lines.append('\u6682\u65e0\u6570\u636e')
    except Exception as _e:
        lines.append(f'\u7edf\u8ba1\u5931\u8d25: {_e}')
    lines.append('')
    lines.append('---')
    lines.append('> **加权惩罚系数**: MISS: MILD=0.3, CLEAR=0.6, MAJOR=1.0 | WRONG: MILD=0.3, CLEAR=0.6, MAJOR=1.0')
    lines.append('')
    lines.append(f'*V9.0 Evolution Engine (Bidirectional Override + Dedup) | Generated at {datetime.now().strftime("%H:%M:%S")}*')

    # [R8] Archive report with date suffix
    report_dir = BASE_DIR / "reports" / "training_report"
    report_dir.mkdir(parents=True, exist_ok=True)
    report_path = report_dir / f"training_report_{today}.md"
    with open(report_path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines))

    logger.info(f"📄 报告已生成: {report_path}")
    return report_path


# ==================== 主流程 ====================

def judge_day():
    """盘后复盘主流程"""
    logger.info("=" * 60)
    logger.info("🔍 V8.0 Self-Reflection 启动 (盘后复盘)")
    logger.info(f"⏰ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 60)

    # 1. 加载今日盘中模拟数据 (B)
    sim_path = DATA_DIR / "intraday_simulation.json"
    simulations = load_json(sim_path)

    if not simulations:
        logger.info("📭 今日无盘中模拟数据，无需复盘")
        # 生成空报告 (R8: archive path)
        today = datetime.now().strftime("%Y-%m-%d")
        report_dir = BASE_DIR / "reports" / "training_report"
        report_dir.mkdir(parents=True, exist_ok=True)
        report_path = report_dir / f"training_report_{today}.md"
        with open(report_path, 'w', encoding='utf-8') as f:
            f.write(f"# 🧬 V8.2 进化复盘报告\n**日期**: {today}\n\n📭 今日无盘中模拟数据。")
        return

    # [V8.0.2] 回溯最近 5 个交易日
    today_str = datetime.now().strftime("%Y-%m-%d")
    all_sim_dates = sorted(set(s.get("timestamp", "")[:10] for s in simulations if s.get("timestamp")))
    recent_dates = set(all_sim_dates[-5:]) if all_sim_dates else set()
    today_sims = [s for s in simulations if s.get("timestamp", "")[:10] in recent_dates]

    if not today_sims:
        logger.info(f"\U0001f4ed \u6700\u8fd1 5 \u4e2a\u4ea4\u6613\u65e5\u65e0\u6a21\u62df\u6570\u636e")
        return

    logger.info(f"\U0001f4cb \u56de\u6eaf {len(recent_dates)} \u5929\uff0c\u5171 {len(today_sims)} \u6761\u8bb0\u5f55")

    config = load_config()
    llm_timeout_sec = _safe_int(config.get("REFLECTION_LLM_TIMEOUT_SEC", DEFAULT_LLM_TIMEOUT), DEFAULT_LLM_TIMEOUT)
    llm_max_retries = _safe_int(config.get("REFLECTION_LLM_MAX_RETRIES", DEFAULT_LLM_MAX_RETRIES), DEFAULT_LLM_MAX_RETRIES)
    max_runtime_sec = _safe_int(config.get("REFLECTION_MAX_RUNTIME_SEC", DEFAULT_MAX_RUNTIME_SEC), DEFAULT_MAX_RUNTIME_SEC)
    close_fetch_call_timeout_sec = _safe_int(
        config.get("REFLECTION_CLOSE_FETCH_CALL_TIMEOUT_SEC", DEFAULT_CLOSE_FETCH_CALL_TIMEOUT_SEC),
        DEFAULT_CLOSE_FETCH_CALL_TIMEOUT_SEC,
    )
    close_fetch_budget_sec = _safe_int(
        config.get("REFLECTION_CLOSE_FETCH_BUDGET_SEC", DEFAULT_CLOSE_FETCH_BUDGET_SEC),
        DEFAULT_CLOSE_FETCH_BUDGET_SEC,
    )
    enable_report_context_for_reflection = bool(config.get("ENABLE_REPORT_CONTEXT_FOR_REFLECTION", True))
    logger.info(
        f"🧪 复盘参数: timeout={llm_timeout_sec}s, retries={llm_max_retries}, "
        f"max_runtime={max_runtime_sec}s, close_fetch_call_timeout={close_fetch_call_timeout_sec}s, "
        f"close_fetch_budget={close_fetch_budget_sec}s"
    )

    # 2. 获取收盘数据 (C: 上帝视角)
    unique_codes = list(set(s.get("code", "") for s in today_sims if s.get("code")))
    logger.info(f"📊 获取 {len(unique_codes)} 只股票收盘数据...")
    daily_data = get_daily_close_data(
        unique_codes,
        call_timeout_sec=close_fetch_call_timeout_sec,
        total_budget_sec=close_fetch_budget_sec,
    )
    logger.info(f"✅ 收盘数据就绪: {len(daily_data)}/{len(unique_codes)}")

    # 3. 轨迹复盘（按股票分组）
    report_context_store = {}
    if enable_report_context_for_reflection:
        report_context_store = load_report_context()
    else:
        logger.info("🧠 报告上下文接入关闭: ENABLE_REPORT_CONTEXT_FOR_REFLECTION=false")

    client = create_llm_client(config)
    model = config.get("LLM_MODEL", "gpt-5.6-luna")
    logger.info(f"🧪 复盘参数: timeout={llm_timeout_sec}s, retries={llm_max_retries}, max_runtime={max_runtime_sec}s")

    if not client:
        logger.error("❌ 无法初始化 LLM 客户端，退出")
        return

    from collections import defaultdict
    stock_groups = defaultdict(list)
    for sim in today_sims:
        stock_groups[sim.get("code", "unknown")].append(sim)

    reflection_by_code = {}
    loop_started_at = time.time()
    processed = 0
    success = 0
    failed = 0
    skipped_no_close = 0
    llm_elapsed_sum = 0.0

    for code, sims_group in stock_groups.items():
        elapsed = int(time.time() - loop_started_at)
        if elapsed >= max_runtime_sec:
            logger.error(f"⛔ 达到批次最大运行时长({max_runtime_sec}s)，提前收敛。已处理 {processed} 只股票。")
            break

        sims_group.sort(key=lambda s: s.get("timestamp", ""))
        result_c = daily_data.get(code, {})

        if not result_c:
            logger.warning(f"⚠️ {code} 无收盘数据，跳过")
            reflection_by_code[code] = None
            skipped_no_close += 1
            continue

        name = sims_group[0].get("name", "")
        logger.info(f"🔍 轨迹复盘: {name} ({code}) [{len(sims_group)}条记录]...")
        report_bundle = {"selected_type": "", "selected": {}, "evening_stock": {}, "watchlist": {}}
        report_summary = "无昨晚有效报告结论"
        selected_report_type = ""
        selected_report_ctx = {}
        if enable_report_context_for_reflection:
            report_bundle = get_report_context_for_stock(report_context_store, code)
            report_summary, selected_report_type, selected_report_ctx = _build_report_summary(report_bundle)

        t0 = time.time()
        reflection = llm_reflect_trajectory(
            client,
            model,
            sims_group,
            result_c,
            report_summary=report_summary,
            timeout_sec=llm_timeout_sec,
            max_retries=llm_max_retries,
            config=config,
        )
        reflection = _normalize_reflection_payload(reflection)
        # [V8.2] Apply verdict override before any downstream update
        if reflection:
            rep_action = _pick_representative_action(sims_group)
            result_c_pct = float(result_c.get("pct_change", 0.0) or 0.0)
            reflection = _apply_verdict_override(reflection, rep_action, result_c_pct, code, name)
        if reflection:
            reflection["_report_context_fingerprint"] = {
                "exists": bool(selected_report_ctx),
                "selected_type": selected_report_type,
                "evening_stock_exists": bool(report_bundle.get("evening_stock")),
                "watchlist_exists": bool(report_bundle.get("watchlist")),
            }
        llm_elapsed = time.time() - t0
        llm_elapsed_sum += llm_elapsed
        processed += 1
        reflection_by_code[code] = reflection

        if reflection:
            logger.info(f"   → {reflection.get('verdict', '?')} | {reflection.get('lesson', '')}")
            success += 1

            # 4a. 更新 pattern_library (每股一次)
            update_pattern_library(reflection, sims_group[0])

            # 4b. 更新 stock_memory (每股一次，用轨迹级 verdict)
            reflection["_daily_data"] = result_c
            representative_sim = {
                "code": code,
                "name": name,
                "timestamp": sims_group[0].get("timestamp", ""),
                "simulated_decision": _pick_representative_action(sims_group),
                "confidence": max(s.get("confidence", 0) for s in sims_group),
            }
            update_stock_memory(reflection, representative_sim)
        else:
            logger.warning("   → 轨迹复盘失败")
            failed += 1

    avg_llm_elapsed = round(llm_elapsed_sum / processed, 2) if processed else 0
    total_elapsed = int(time.time() - loop_started_at)
    logger.info(
        f"📈 轨迹复盘统计: processed={processed}, success={success}, failed={failed}, "
        f"skipped_no_close={skipped_no_close}, avg_llm_s={avg_llm_elapsed}, total_s={total_elapsed}"
    )

    # 5. 生成报告（按原逐条记录展示，但使用按股轨迹复盘结果）
    aligned_reflections = [reflection_by_code.get(sim.get("code", "unknown")) for sim in today_sims]
    report_path = generate_report(aligned_reflections, today_sims, daily_data)

    # 6. 归档今日模拟数据 (清空 intraday_simulation.json，保留历史到 archive)
    archive_path = DATA_DIR / f"simulation_archive_{today_str}.json"
    save_json(archive_path, today_sims)
    logger.info(f"📦 今日模拟数据已归档: {archive_path}")

    # [V8.0.2] 移除已复盘数据
    remaining = [s for s in simulations if s.get("timestamp", "")[:10] not in recent_dates]
    save_json(sim_path, remaining)

    # 7. 将复盘报告推送到 Telegram
    bot_token = config.get("TG_BOT_TOKEN")
    chat_id = config.get("TG_CHAT_ID")
    if bot_token and chat_id and report_path.exists():
        try:
            url = f"https://api.telegram.org/bot{bot_token}/sendDocument"
            result = post_file_with_retry(
                url,
                data={"chat_id": str(chat_id), "caption": f"🧬 V8.0 盘后进化复盘完成 ({today_str})"},
                file_field="document",
                file_path=report_path,
                timeout=(10, 30),
                max_retries=2,
                backoff_base_sec=1.0,
                backoff_factor=2.0,
                respect_retry_after=True,
            )
            if result.ok:
                logger.info("✅ 报告已成功推送到 Telegram Bot")
            else:
                detail = ""
                if isinstance(result.response_json, dict):
                    detail = str(result.response_json.get("description") or "")
                if not detail:
                    detail = result.response_text or result.error or "unknown"
                logger.error(
                    "❌ 推送报告到 Telegram 失败: status=%s type=%s detail=%s",
                    result.status_code,
                    result.error_type,
                    detail,
                )
        except Exception as e:
            logger.error(f"❌ 推送报告遇到异常: {e}")

    logger.info("✅ V8.0 Self-Reflection 完成")


if __name__ == "__main__":
    judge_day()
