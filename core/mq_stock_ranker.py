import json
import logging
import os
import time
from datetime import datetime
from functools import lru_cache
from pathlib import Path

from core.daemon_pit import PITCutoff, PITSource, visible_at
from core.herd_signal_loader import is_herd_active, load_herd_signal
from core.llm_runtime import extract_chat_message_text, llm_completion_options
from core.myquant_bridge import normalize_security_code
from core.risk_control import _unique_json_object, configured_flag, configured_position_count, finite_number, write_json_snapshot
from core.trading_calendar import MARKET_TZ
from self_reflection import parse_llm_object

logger = logging.getLogger(__name__)
BASE_DIR = Path(os.environ.get("STOCK_BASE_DIR") or Path(__file__).resolve().parents[1])
DATA_DIR = BASE_DIR / "data"
RANK_CACHE_PATH = DATA_DIR / "mq_rank_result.json"
_CALIBRATION_DEFAULTS = {"buy_accuracy": "N/A", "sell_accuracy": "N/A",
                         "recent_buy_accuracy": "N/A", "total": 0, "avg_conf": 0}


def _compute_buy_hit_rate(last_calls: list) -> float | None:
    if not isinstance(last_calls, list):
        return None
    buys = right = 0
    for call in last_calls:
        if isinstance(call, dict) and call.get("action") == "BUY":
            buys += 1
            right += call.get("verdict") == "RIGHT"
    return round(right / buys * 100, 1) if buys >= 2 else None


@lru_cache(maxsize=8)
def _calibration_stats(path, mtime_ns, size):
    try:
        data = json.loads(path.read_bytes(), object_pairs_hook=_unique_json_object)
        stats = data.get("stats", {})
        return {
            "buy_accuracy": data.get("buy_accuracy", "N/A"),
            "sell_accuracy": data.get("sell_accuracy", "N/A"),
            "recent_buy_accuracy": data.get("recent_buy_accuracy", "N/A"),
            "total": stats.get("total", 0),
            "avg_conf": stats.get("avg_conf", 0),
        }, data.get("updated")
    except (OSError, ValueError, AttributeError, RecursionError):
        return _CALIBRATION_DEFAULTS, None


def _load_calibration_stats(calibration_path: Path, cutoff: PITCutoff | None = None) -> dict:
    try:
        state = calibration_path.stat()
    except OSError:
        return _CALIBRATION_DEFAULTS.copy()
    stats, published = _calibration_stats(calibration_path, state.st_mtime_ns, state.st_size)
    if cutoff is not None and not visible_at(PITSource.FEEDBACK, published, cutoff):
        return _CALIBRATION_DEFAULTS.copy()
    return stats.copy()


def _safe_list(value):
    return value if isinstance(value, list) else []


def _current_price(stock):
    if stock.get("stale"):
        return None
    price = finite_number(stock.get("current_price"), text=True)
    return price if price is not None and price > 0 else None


def validate_rank_response(raw_result, eligible_candidates, current_positions, max_positions):
    source = raw_result if isinstance(raw_result, dict) else {}
    available_slots = max(0, max_positions - len(current_positions))
    eligible = set(eligible_candidates) - set(current_positions)
    buys, assessments = [], []
    for row in _safe_list(source.get("buy_candidates")):
        if len(buys) == available_slots:
            break
        if not isinstance(row, dict):
            continue
        code, tier = row.get("code"), row.get("weight_tier")
        if not isinstance(code, str) or code not in eligible:
            continue
        eligible.remove(code)
        buys.append({
            "code": code, "rank": len(buys) + 1,
            "weight_tier": tier if tier in ("heavy", "normal", "light") else "normal",
            "reason": str(row.get("reason") or ""),
        })

    held = set(current_positions)
    for row in _safe_list(source.get("hold_assessments")):
        if not isinstance(row, dict):
            continue
        code, action = row.get("code"), row.get("action")
        if not isinstance(code, str) or code not in held or action not in ("HOLD", "REDUCE", "EXIT"):
            continue
        held.remove(code)
        conviction = finite_number(row.get("conviction"), text=True) or 0
        assessments.append({
            "code": code, "action": action, "conviction": int(max(0, min(conviction, 100))),
            "reason": str(row.get("reason") or ""),
        })
    return {"buy_candidates": buys, "hold_assessments": assessments,
            "portfolio_comment": str(source.get("portfolio_comment") or "")}


class MQStockRanker:
    def __init__(self, config: dict, llm_client, llm_model: str):
        self.config = config
        self.client = llm_client
        self.model = llm_model
        self.max_positions = configured_position_count(config)
        self.allow_star_market = configured_flag(config, "MQ_ALLOW_STAR_MARKET", False)

    def rank(self, stocks: list, stock_data: dict, current_positions: dict, stock_memory: dict,
             source_context: str, cycle_id: str = "open", *, cutoff: PITCutoff | None = None) -> dict:
        started = time.monotonic()
        try:
            cutoff = cutoff or PITCutoff(datetime.now(MARKET_TZ))
            herd = load_herd_signal(cutoff=cutoff)
            candidates = self._prefilter(stocks, stock_data, herd=herd or {})
            if not candidates:
                return self._degraded_result(cycle_id)
            result = self._llm_rank(candidates, stock_data, current_positions, stock_memory,
                                    source_context, cycle_id, herd=herd or {}, cutoff=cutoff)
            if not isinstance(result, dict):
                return self._degraded_result(cycle_id)
            result = validate_rank_response(result, candidates, current_positions, self.max_positions)
            result.update(cycle_id=cycle_id, timestamp=_timestamp(),
                          pre_filter_count=len(candidates), total_pool=len(stocks))
            self._cache_result(result)
            logger.info("[MQ-Rank] %s ranked %d candidates in %.2fs", cycle_id, len(candidates), time.monotonic() - started)
            return result
        except Exception as error:
            logger.error("[MQ-Rank] Ranking unavailable: %s", type(error).__name__)
            return self._degraded_result(cycle_id)

    def _prefilter(self, stocks: list, stock_data: dict, *, herd=None) -> list:
        herd = load_herd_signal(cutoff=PITCutoff(datetime.now(MARKET_TZ))) if herd is None else herd
        exempt = set()
        if _active_herd(herd) and herd.get("signal") in ("ENTRY", "HOLD"):
            exempt = set(_safe_list(herd.get("holding")))
        candidates = []
        lookup = stock_data.get
        allow_star = self.allow_star_market
        # Rule-only inputs predate quote validation. Quoted inputs require a usable price for every candidate.
        has_quotes = any(stock and ("current_price" in stock or "stale" in stock) for stock in stock_data.values())
        for code in stocks:
            stock = lookup(code) or {}
            if (stock.get("no_buy") or (has_quotes and _current_price(stock) is None) or stock.get("suspended")
                    or stock.get("limit_down") and not stock.get("opened")):
                continue
            if normalize_security_code(code, allow_star) is None:
                continue
            recent = stock.get("recent_days")
            if code not in exempt and recent and len(recent) >= 3:
                for day in recent[-3:]:
                    if day.get("pct_chg", 0) >= 0 or day.get("vol_ratio", 1) >= 0.8:
                        break
                else:
                    continue
            candidates.append(code)
        return candidates

    def _llm_rank(self, candidates: list, stock_data: dict, positions: dict, memory: dict,
                  source_context: str, cycle_id: str, *, herd=None, cutoff: PITCutoff | None = None) -> dict | None:
        cutoff = cutoff or PITCutoff(datetime.now(MARKET_TZ))
        calibration = _load_calibration_stats(DATA_DIR / "llm_calibration.json", cutoff)
        available_slots = max(0, self.max_positions - len(positions))
        pos_lines = []
        for code, position in positions.items():
            entry = (finite_number(position.get("execution_price"), text=True)
                     or finite_number(position.get("decision_price"), text=True) or 0)
            current = _current_price(stock_data.get(code) or {})
            current_text = f"{current:.2f}" if current is not None else "N/A"
            pnl = f"{(current - entry) / entry * 100:+.1f}%" if current is not None and entry > 0 else "N/A"
            pos_lines.append(f"  {code} | entry={entry:.2f} | now={current_text} | pnl={pnl} | "
                             f"days={position.get('hold_days', 0)} | phase={position.get('phase', '?')}")

        cand_lines = []
        for code in candidates:
            stock, memo = stock_data.get(code, {}), memory.get(code, {})
            hit = _percent(_compute_buy_hit_rate(memo.get("last_calls")))
            tags = memo.get("tags")
            tags = ",".join(map(str, tags)) if isinstance(tags, list) else str(tags or "")
            cand_lines.append(f"  {code} | {stock.get('name', '?')} | chg={stock.get('pct_chg', 0):+.1f}% | "
                              f"vol_ratio={stock.get('vol_ratio', 0):.1f} | tags={tags} | buy_hit={hit}")

        if herd is None:
            herd = load_herd_signal(cutoff=cutoff)
        herd_snippet = ""
        if _active_herd(herd):
            uniqueness = herd.get("uniqueness") or {}
            top = uniqueness.get("top1") or ""
            top_name = uniqueness.get("top1_name") or ""
            score = next((row.get("score") for row in _safe_list(herd.get("layer2_candidates"))
                          if isinstance(row, dict) and row.get("code") == top), None)
            ratio = finite_number(uniqueness.get("ratio"), text=True)
            ratio_text = f"{ratio:.2f}" if ratio is not None else "N/A"
            top_text = f"{top_name}({top})" if top else "N/A"
            herd_snippet = (
                "\n## 量化抱团信号\n"
                f"- 信号: {herd['signal']} | top1: {top_text} "
                f"score={score if score is not None else 'N/A'} 唯一性比={ratio_text}"
            )
        elif herd.get("stale") and herd.get("meta", {}).get("exists"):
            herd_snippet = "\n## 量化抱团信号\n- 报价或来源不可用（未验证）"

        positions_text = "\n".join(pos_lines) or "  （空仓）"
        candidates_text = "\n".join(cand_lines)
        prompt = f"""你是一个 A 股短线交易组合管理器。当前模拟账户最多持有 {self.max_positions} 只股票。

## 当前持仓（{len(positions)}只）
{positions_text}

## 候选池（预筛后{len(candidates)}只）
{candidates_text}
{herd_snippet}

## 晚间解盘作战方针
{source_context[:500] if source_context else "无"}

## LLM 校准统计（由 self_reflection.py 维护）
- 全局 BUY 正确率: {_percent(calibration['buy_accuracy'])}
- 全局 SELL 正确率: {_percent(calibration['sell_accuracy'])}
- 近 5 日 BUY 正确率: {_percent(calibration['recent_buy_accuracy'])}

## 任务
1. 从候选池中选出最多 {available_slots} 只值得买入的标的，按优先级排序
2. 对当前每只持仓给出评估: HOLD / REDUCE / EXIT
3. 给出每只推荐标的的建议权重档位

## 输出 JSON（严格遵循此格式）
{{
  "buy_candidates": [
    {{"code": "600519", "rank": 1, "weight_tier": "heavy", "reason": "..."}}
  ],
  "hold_assessments": [
    {{"code": "000001", "action": "HOLD", "conviction": 75, "reason": "..."}}
  ],
  "portfolio_comment": "..."
}}"""
        try:
            response = self.client.chat.completions.create(
                model=self.model, messages=[{"role": "user", "content": prompt}], temperature=0.3,
                **llm_completion_options(self.config, "MQ_RANKER_MAX_COMPLETION_TOKENS", 8000, timeout=180),
            )
            return parse_llm_object(extract_chat_message_text(response))
        except Exception as error:
            logger.error("[MQ-Rank] Model response unavailable: %s", type(error).__name__)
            return None

    def _degraded_result(self, cycle_id: str) -> dict:
        return {"buy_candidates": [], "hold_assessments": [], "portfolio_comment": "",
                "cycle_id": cycle_id, "timestamp": _timestamp(), "degraded": True}

    def _cache_result(self, result: dict):
        try:
            write_json_snapshot(RANK_CACHE_PATH, result)
        except (OSError, ValueError, TypeError) as error:
            logger.error("[MQ-Rank] Cache update failed: %s", type(error).__name__)

    @staticmethod
    def load_cached_rank() -> dict | None:
        try:
            result = json.loads(RANK_CACHE_PATH.read_bytes(), object_pairs_hook=_unique_json_object)
        except (OSError, ValueError, RecursionError):
            return None
        if not isinstance(result, dict) or result.get("cycle_id") not in ("open", "pm"):
            return None
        cutoff = PITCutoff(datetime.now(MARKET_TZ))
        return result if visible_at(PITSource.RANK, result, cutoff) else None


def _active_herd(herd):
    return is_herd_active(herd) and herd.get("snapshot_type") != "preview"


def _percent(value):
    number = finite_number(value, text=True)
    return f"{number:g}%" if number is not None else "N/A"


def _timestamp():
    return datetime.now(MARKET_TZ).isoformat(sep=" ", timespec="seconds")
