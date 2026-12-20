import json
import logging

import pandas as pd
import pytest

import evening_review as er


LOGGER = logging.getLogger("test_evening_sentiment_joint")


def _actionable_mainline():
    return [
        {
            "direction": "测试主线",
            "role": "主线",
            "outlook": "延续",
            "confirmation": "容量核心继续承接",
            "invalidation": "前排跌破关键低点",
        }
    ]


def test_board_normalization_does_not_treat_20cm_plus_11_as_limit_up():
    metrics = er.summarize_spot_profit_effect(
        {
            "000001": {"name": "主板样本", "change_pct": 7.0},
            "300001": {"name": "创业板样本", "change_pct": 11.0},
        },
        trade_date="2026-07-15",
    )

    assert metrics["actual_limit_up_count"] == 0
    assert metrics["normalized_strong_count"] == 1
    assert metrics["normalized_up_p50"] == 0.625


def test_actual_limit_counts_follow_each_board_regime():
    metrics = er.summarize_spot_profit_effect(
        {
            "000001": {"name": "主板", "change_pct": 9.5},
            "300001": {"name": "创业板", "change_pct": 19.5},
            "688001": {"name": "科创板", "change_pct": -19.5},
            "830001": {"name": "北交所", "change_pct": 29.5},
            "000002": {"name": "主板未涨停", "change_pct": 9.4},
        },
        trade_date="2026-07-15",
    )

    assert metrics["actual_limit_up_count"] == 3
    assert metrics["actual_limit_down_count"] == 1
    assert metrics["actual_limit_up_rate_pct"] == 60.0
    assert metrics["actual_limit_down_rate_pct"] == 20.0


def test_parse_and_cache_recompute_replace_legacy_9_8_count(monkeypatch):
    monkeypatch.setattr(er, "MIN_SPOT_TOTAL", 1)
    frame = pd.DataFrame(
        [
            {"代码": "300001", "名称": "创业板未涨停", "最新价": 11.1, "涨跌幅": 11.0},
            {"代码": "000001", "名称": "主板强势", "最新价": 10.7, "涨跌幅": 7.0},
        ]
    )
    parsed = er.parse_spot_dataframe(frame, "test", trade_date="2026-07-15")
    assert parsed["limit_up"] == 0
    assert parsed["profit_effect_metrics"]["normalized_strong_count"] == 1

    cached = dict(parsed)
    cached["limit_up"] = 1
    cached.pop("profit_effect_metrics")
    normalized = er.normalize_cached_spot_data(cached, trade_date="2026-07-15")
    assert normalized["limit_up"] == 0
    assert normalized["profit_effect_metrics"]["method"] == "board_normalized_v1"


def test_legacy_aggregate_cache_without_symbols_is_not_presented_as_actual():
    normalized = er.normalize_cached_spot_data(
        {"total": 5000, "limit_up": 100, "limit_down": 80, "spot_lookup": {}},
        trade_date="2026-07-15",
    )
    assert normalized["limit_up"] is None
    assert normalized["limit_down"] is None
    assert normalized["profit_effect_metrics"] == {}


def test_breadth_validation_never_downgrades_local_profit_effect_by_count():
    meta = {"index_sentiment": "中", "local_profit_effect": "强"}
    spot = {"advancers": 500, "decliners": 500, "limit_up": 0}
    result = er._validate_breadth_consistency(meta, spot, LOGGER)
    assert result["local_profit_effect"] == "强"


def test_bias_joint_rule_preserves_conditional_long_with_actionable_mainline():
    meta = {
        "index_sentiment": "弱",
        "local_profit_effect": "强",
        "bias": "条件做多",
        "mainline_outlook": _actionable_mainline(),
    }
    assert er.enforce_bias_constraint(meta, LOGGER)["bias"] == "条件做多"


def test_bias_joint_rule_scales_full_long_but_does_not_force_observation():
    meta = {
        "index_sentiment": "弱",
        "local_profit_effect": "强",
        "bias": "做多",
        "mainline_outlook": _actionable_mainline(),
    }
    assert er.enforce_bias_constraint(meta, LOGGER)["bias"] == "条件做多"


def test_bias_joint_rule_observes_when_weak_and_no_actionable_mainline():
    meta = {
        "index_sentiment": "弱",
        "local_profit_effect": "弱",
        "bias": "条件做多",
        "mainline_outlook": [],
    }
    assert er.enforce_bias_constraint(meta, LOGGER)["bias"] == "观望"


@pytest.mark.parametrize("index_sentiment", ["强", "中", "弱"])
@pytest.mark.parametrize("local_profit_effect", ["强", "中", "弱"])
@pytest.mark.parametrize("bias", ["做多", "条件做多", "观望", "防御", "持股等待"])
@pytest.mark.parametrize("actionable", [False, True])
def test_bias_joint_rule_full_adversarial_matrix(
    index_sentiment, local_profit_effect, bias, actionable
):
    meta = {
        "index_sentiment": index_sentiment,
        "local_profit_effect": local_profit_effect,
        "bias": bias,
        "mainline_outlook": _actionable_mainline() if actionable else [],
    }
    actual = er.enforce_bias_constraint(meta, LOGGER)["bias"]
    any_weak = "弱" in {index_sentiment, local_profit_effect}
    if any_weak and bias in er.AGGRESSIVE_BIAS_VALUES and not actionable:
        expected = "观望"
    elif any_weak and bias == "做多" and actionable:
        expected = "条件做多"
    else:
        expected = bias
    assert actual == expected


def test_partial_meta_rewrite_does_not_inject_weak_defaults():
    base = {
        "index_sentiment": "强",
        "local_profit_effect": "中",
        "bias": "条件做多",
        "mainline_outlook": _actionable_mainline(),
    }
    merged = er.merge_review_meta(base, {"position_pct": 72}, LOGGER, "test-patch")
    assert merged["index_sentiment"] == "强"
    assert merged["local_profit_effect"] == "中"
    assert merged["position_pct"] == 72


def test_profit_effect_history_requires_new_normalized_samples(tmp_path):
    for index in range(10):
        payload = {
            "market_data": {
                "spot_data": {
                    "profit_effect_metrics": {
                        "method": "board_normalized_v1",
                        "actual_limit_up_rate_pct": float(index),
                        "actual_limit_down_rate_pct": float(9 - index),
                        "normalized_strong_rate_pct": float(index),
                        "normalized_weak_rate_pct": float(9 - index),
                        "normalized_up_p90": index / 10,
                        "normalized_down_p90": (9 - index) / 10,
                    }
                }
            }
        }
        (tmp_path / f"2026-06-{index + 1:02d}.json").write_text(
            json.dumps(payload), encoding="utf-8"
        )

    history = er.load_profit_effect_history(
        {
            "actual_limit_up_rate_pct": 4.5,
            "actual_limit_down_rate_pct": 4.5,
            "normalized_strong_rate_pct": 4.5,
            "normalized_weak_rate_pct": 4.5,
            "normalized_up_p90": 0.45,
            "normalized_down_p90": 0.45,
        },
        "2026-07-15",
        reports_dir=tmp_path,
    )
    assert history["available"] is True
    assert history["sample_count"] == 10
    assert history["percentile_ranks"]["actual_limit_up_rate_pct"] == 50.0


def test_prompt_removes_raw_count_gate_and_min_layer_bias_rule():
    assert "强>80" not in er.SYSTEM_PROMPT
    assert "中40-80" not in er.SYSTEM_PROMPT
    assert "若任一为\"弱\"，bias最高只能" not in er.SYSTEM_PROMPT.replace(" ", "")
    assert "不得按取最弱项机械决定" not in er.SYSTEM_PROMPT
    assert "不得由单日涨停绝对数量" not in er.SYSTEM_PROMPT
    for phrase in ("创业板权重贡献", "板幅归一强弱", "确认与失效条件", "缺证时明示未知"):
        assert phrase in er.SYSTEM_PROMPT


def test_near_limit_down_exceeding_up_forces_weak_and_blocks_conditional_long():
    spot = {
        "total": 5577,
        "advancers": 2146,
        "decliners": 3260,
        "flat": 171,
        "profit_effect_metrics": {
            "method": "board_normalized_v1",
            "profiled_count": 5577,
            "actual_limit_up_count": 42,
            "actual_limit_down_count": 48,
        },
    }
    meta = {
        "index_sentiment": "中",
        "local_profit_effect": "中",
        "bias": "条件做多",
        "mainline_outlook": _actionable_mainline(),
    }
    validated = er._validate_breadth_consistency(dict(meta), spot, LOGGER)
    assert validated["index_sentiment"] == "弱"
    assert "近跌停48家" in validated["near_limit_risk"]
    assert er.enforce_bias_constraint(validated, LOGGER)["bias"] == "观望"

    # Legacy or inconsistent metrics cannot trigger the near-limit gate.
    bad_spot = {**spot, "profit_effect_metrics": {"method": "legacy", "profiled_count": 5577, "actual_limit_up_count": 42, "actual_limit_down_count": 48}}
    assert er._near_limits(bad_spot) is None
    unchanged = er.enforce_bias_constraint(er._validate_breadth_consistency(dict(meta), bad_spot, LOGGER), LOGGER)
    assert unchanged["index_sentiment"] == "中"
    assert unchanged["bias"] == "条件做多"
    assert "near_limit_risk" not in unchanged
