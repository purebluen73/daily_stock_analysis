"""
[MQ] Stock Ranker — Quantitative pre-filter + LLM ranking + hold assessment.
Runs at daemon startup (09:25) and 13:05 (pm session).
"""
import json
import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

from core.llm_runtime import extract_chat_message_text, llm_completion_options

logger = logging.getLogger(__name__)

try:
    from core.herd_signal_loader import is_herd_active, load_herd_signal
except Exception:
    def load_herd_signal(max_staleness_days: int = 1):  # type: ignore[override]
        return {}

    def is_herd_active(hs):  # type: ignore[override]
        return bool(isinstance(hs, dict) and hs.get("signal") not in {None, "", "WAIT"})

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
RANK_CACHE_PATH = DATA_DIR / "mq_rank_result.json"


def _compute_buy_hit_rate(last_calls: list) -> Optional[float]:
    """Compute BUY hit rate from stock_memory last_calls (runtime calculation)."""
    if not isinstance(last_calls, list):
        return None
    buy_calls = [c for c in last_calls if isinstance(c, dict) and c.get("action") == "BUY"]
    if len(buy_calls) < 2:
        return None
    right = sum(1 for c in buy_calls if c.get("verdict") == "RIGHT")
    return round(right / len(buy_calls) * 100, 1)


def _load_calibration_stats(calibration_path: Path) -> dict:
    """
    Load calibration stats. V4.3 note: buy_accuracy/sell_accuracy/recent_buy_accuracy
    may not exist yet (cold start). Returns safe defaults when missing.
    """
    try:
        with open(calibration_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return {
            "buy_accuracy": data.get("buy_accuracy", "N/A"),
            "sell_accuracy": data.get("sell_accuracy", "N/A"),
            "recent_buy_accuracy": data.get("recent_buy_accuracy", "N/A"),
            "total": data.get("stats", {}).get("total", 0),
            "avg_conf": data.get("stats", {}).get("avg_conf", 0),
        }
    except Exception:
        return {"buy_accuracy": "N/A", "sell_accuracy": "N/A",
                "recent_buy_accuracy": "N/A", "total": 0, "avg_conf": 0}


class MQStockRanker:
    """Quantitative pre-filter + LLM ranking + hold assessment."""

    def __init__(self, config: dict, llm_client, llm_model: str):
        self.config = config
        self.client = llm_client
        self.model = llm_model
        try:
            configured = int(config.get("MQ_MAX_POSITIONS", "8"))
        except (TypeError, ValueError):
            configured = 8
        self.max_positions = max(1, min(configured, 10))

    def rank(self, stocks: list, stock_data: dict,
             current_positions: dict, stock_memory: dict,
             source_context: str, cycle_id: str = "open") -> Optional[dict]:
        """
        Full ranking pipeline: pre-filter → LLM rank → validate → cache.
        Returns rank_result dict or None on failure.
        """
        t0 = time.time()
        try:
            # Step 1: Quantitative pre-filter
            candidates = self._prefilter(stocks, stock_data)
            if not candidates:
                logger.warning("[MQ-Rank] pre-filter eliminated all candidates — degraded mode")
                return self._degraded_result(cycle_id)

            # Step 2: LLM ranking
            result = self._llm_rank(
                candidates, stock_data, current_positions,
                stock_memory, source_context, cycle_id,
            )
            if result is None:
                logger.warning("[MQ-Rank] LLM ranking failed — degraded mode")
                return self._degraded_result(cycle_id)

            # Step 3: Validate + cache
            result["cycle_id"] = cycle_id
            result["timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            result["pre_filter_count"] = len(candidates)
            result["total_pool"] = len(stocks)

            self._cache_result(result)
            elapsed = time.time() - t0
            logger.info(
                f"[MQ-Rank] {cycle_id}: {len(stocks)}→{len(candidates)} candidates, "
                f"{len(result.get('buy_candidates', []))} buys, "
                f"{len(result.get('hold_assessments', []))} assessments, "
                f"elapsed={elapsed:.1f}s"
            )
            return result

        except Exception as e:
            logger.error(f"[MQ-Rank] rank failed: {e}")
            return self._degraded_result(cycle_id)

    # ==================== Step 1: Pre-filter ====================

    def _prefilter(self, stocks: list, stock_data: dict) -> list:
        """Remove obviously unsuitable candidates (no LLM call, millisecond)."""
        herd_exempt: set[str] = set()
        try:
            hs = load_herd_signal()
            sig = str(hs.get("signal", "WAIT"))
            if is_herd_active(hs) and sig in {"ENTRY", "HOLD"}:
                herd_exempt = {
                    str(code).strip()
                    for code in hs.get("holding", [])
                    if str(code).strip()
                }
        except Exception:
            herd_exempt = set()

        candidates = []
        for code in stocks:
            if code in herd_exempt:
                candidates.append(code)
                continue
            data = stock_data.get(code, {})
            # Skip: suspended
            if data.get("suspended"):
                continue
            # Skip: limit-down and not opened
            if data.get("limit_down") and not data.get("opened"):
                continue
            # Skip: 3 consecutive shrinking-volume down days
            recent = data.get("recent_days", [])
            if len(recent) >= 3:
                all_shrink_down = all(
                    d.get("pct_chg", 0) < 0 and d.get("vol_ratio", 1) < 0.8
                    for d in recent[-3:]
                )
                if all_shrink_down:
                    continue
            candidates.append(code)
        return candidates

    # ==================== Step 2: LLM Ranking ====================

    def _llm_rank(self, candidates: list, stock_data: dict,
                  positions: dict, memory: dict,
                  source_context: str, cycle_id: str) -> Optional[dict]:
        """Call LLM for portfolio ranking."""
        calibration = _load_calibration_stats(DATA_DIR / "llm_calibration.json")
        available_slots = self.max_positions - len(positions)

        # Build position section
        pos_lines = []
        for code, pos in positions.items():
            entry = pos.get("execution_price") or pos.get("decision_price", 0)
            current = stock_data.get(code, {}).get("current_price", entry)
            pnl = ((current - entry) / entry * 100) if entry > 0 else 0
            days = pos.get("hold_days", 0)
            pos_lines.append(f"  {code} | entry={entry:.2f} | now={current:.2f} | "
                           f"pnl={pnl:+.1f}% | days={days} | phase={pos.get('phase','?')}")

        # Build candidate section with per-stock hit rate (runtime computed)
        cand_lines = []
        for code in candidates:
            d = stock_data.get(code, {})
            mem = memory.get(code, {})
            hit_rate = _compute_buy_hit_rate(mem.get("last_calls", []))
            hit_str = f"{hit_rate:.0f}%" if hit_rate is not None else "N/A"
            tags = mem.get("tags", [])
            if isinstance(tags, list):
                tags_text = ",".join(str(t) for t in tags)
            elif tags:
                tags_text = str(tags)
            else:
                tags_text = ""
            cand_lines.append(
                f"  {code} | {d.get('name','?')} | chg={d.get('pct_chg',0):+.1f}% | "
                f"vol_ratio={d.get('vol_ratio',0):.1f} | tags={tags_text} | "
                f"buy_hit={hit_str}"
            )

        herd_snippet = ""
        try:
            hs = load_herd_signal()
            sig = str(hs.get("signal", "WAIT"))
            uni = hs.get("uniqueness", {}) if isinstance(hs.get("uniqueness"), dict) else {}
            top1 = str(uni.get("top1", "") or "")
            top1_name = str(uni.get("top1_name", "") or "")
            if is_herd_active(hs):
                top1_score = 0
                for c in hs.get("layer2_candidates", []):
                    if isinstance(c, dict) and str(c.get("code", "")) == top1:
                        top1_score = int(c.get("score", 0) or 0)
                        break
                ratio = uni.get("ratio")
                ratio_text = "N/A" if ratio is None else f"{float(ratio):.2f}"
                herd_snippet = (
                    "\n## 量化抱团信号\n"
                    f"- 信号: {sig} | top1: {top1_name}({top1}) "
                    f"score={top1_score} 唯一性比={ratio_text}"
                )
        except Exception:
            herd_snippet = ""

        prompt = f"""你是一个 A 股短线交易组合管理器。当前模拟账户最多持有 {self.max_positions} 只股票。

## 当前持仓（{len(positions)}只）
{chr(10).join(pos_lines) if pos_lines else "  （空仓）"}

## 候选池（预筛后{len(candidates)}只）
{chr(10).join(cand_lines)}
{herd_snippet}

## 晚间解盘作战方针
{source_context[:500] if source_context else "无"}

## LLM 校准统计（由 self_reflection.py 维护）
- 全局 BUY 正确率: {calibration['buy_accuracy']}%
- 全局 SELL 正确率: {calibration['sell_accuracy']}%
- 近 5 日 BUY 正确率: {calibration['recent_buy_accuracy']}%

## 任务
1. 从候选池中选出最多 {max(available_slots, 0)} 只值得买入的标的，按优先级排序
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
                model=self.model,
                messages=[{"role": "user", "content": prompt}],
                temperature=0.3,
                **llm_completion_options(
                    self.config,
                    "MQ_RANKER_MAX_COMPLETION_TOKENS",
                    8000,
                    timeout=180,
                ),
            )
            text = extract_chat_message_text(response)
            # Extract JSON from response
            import re
            json_match = re.search(r"\{[\s\S]*\}", text)
            if not json_match:
                logger.error("[MQ-Rank] no JSON in LLM response")
                return None
            result = json.loads(json_match.group())

            # Schema validation
            if "buy_candidates" not in result:
                result["buy_candidates"] = []
            if "hold_assessments" not in result:
                result["hold_assessments"] = []
            return result

        except Exception as e:
            logger.error(f"[MQ-Rank] LLM call failed: {e}")
            return None

    # ==================== Degraded mode ====================

    def _degraded_result(self, cycle_id: str) -> dict:
        """Fallback when ranking fails — only high-confidence signals pass."""
        return {
            "buy_candidates": [],
            "hold_assessments": [],
            "portfolio_comment": "DEGRADED: ranking unavailable, high-confidence only",
            "cycle_id": cycle_id,
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "degraded": True,
        }

    # ==================== Cache ====================

    def _cache_result(self, result: dict):
        try:
            RANK_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
            with open(RANK_CACHE_PATH, "w", encoding="utf-8") as f:
                json.dump(result, f, ensure_ascii=False, indent=2)
        except Exception as e:
            logger.error(f"[MQ-Rank] cache write failed: {e}")

    @staticmethod
    def load_cached_rank() -> Optional[dict]:
        """Load cached rank result (for L6 O(1) lookup)."""
        if not RANK_CACHE_PATH.exists():
            return None
        try:
            with open(RANK_CACHE_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return None
