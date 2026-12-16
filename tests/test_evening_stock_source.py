import json
import tempfile
import unittest
from pathlib import Path

from core.evening_stock_source import build_evening_stock_source


class EveningStockSourceTests(unittest.TestCase):
    def test_builds_candidates_from_evening_review_roles(self):
        payload = {
            "date": "2026-06-18",
            "generated_at": "2026-06-18 21:04:00",
            "meta": {
                "title": "强修分歧",
                "emotion": "修复",
                "emotion_phase": "分歧中继",
                "bias": "进攻",
                "position_pct": 55,
                "demon_stocks": [
                    {"code": "000001", "name": "妖股样本", "concept": "情绪龙"}
                ],
            },
            "market_data": {
                "concepts": [
                    {"name": "CPO"},
                    {"name": "PCB"},
                ],
                "mainline_candidate_book": {
                    "all_stock_roles": {
                        "capacity_core": [
                            {
                                "code": "600487",
                                "name": "亨通光电",
                                "theme": "CPO",
                                "features": {"leader": True},
                                "reasons": ["容量核心"],
                            }
                        ],
                        "avoid_late_stage": [
                            {"code": "600000", "name": "回避样本", "theme": "高位"}
                        ],
                    }
                },
            },
        }

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "2026-06-18.json"
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            result = build_evening_stock_source(path)

        self.assertEqual(result["source_type"], "evening_review")
        self.assertEqual(result["codes"], ["600487", "000001"])
        self.assertEqual(result["source_concepts"], ["CPO", "PCB"])
        self.assertNotIn("600000", result["codes"])
        self.assertEqual(result["stock_concepts"]["600487"], "CPO")
        self.assertEqual(result["stock_roles"]["000001"]["role_label"], "情绪龙")
        self.assertIn("晚间解盘：强修分歧", result["market_sentiment"])

    def test_article_mentions_constrain_large_candidate_book(self):
        payload = {
            "date": "2026-06-24",
            "generated_at": "2026-06-24 21:04:00",
            "article": "\n".join(
                [
                    "### 3D摄像头",
                    "| 角色 | 股票 | 观察点 | 风险/熔断 |",
                    "|---|---|---|---|",
                    "| 容量核心 | 立讯精密 | 稳住容量 | 降级 |",
                    "| 趋势中军 | 晶方科技 | 维持趋势 | 兑现 |",
                    "| 观察 | 水晶光电 | 跟随修复 | 后排优先回避 |",
                    "### 存储芯片",
                    "| 角色 | 股票 | 观察点 | 风险/熔断 |",
                    "|---|---|---|---|",
                    "| 弹性先锋 | 聚辰股份 | 强承接 | 降级 |",
                ]
            ),
            "meta": {
                "title": "强分歧",
                "emotion": "分歧",
                "emotion_phase": "转弱",
                "bias": "观望",
                "position_pct": 30,
                "stock_roles": {
                    "capacity_core": ["立讯精密", "晶方科技"],
                    "trend_anchor": ["晶方科技"],
                    "elastic_leader": ["聚辰股份"],
                    "avoid_late_stage": ["水晶光电"],
                },
            },
            "market_data": {
                "concepts": [{"name": "3D摄像头"}],
                "spot_data": {
                    "spot_lookup": {
                        "002273": {"name": "水晶光电"},
                        "600999": {"name": "核心"},
                    }
                },
                "mainline_candidate_book": {
                    "all_stock_roles": {
                        "capacity_core": [
                            {"code": "002475", "name": "立讯精密", "theme": "3D摄像头"},
                            {"code": "603005", "name": "晶方科技", "theme": "3D摄像头"},
                            {"code": "000001", "name": "候选书扩散股", "theme": "不应入池"},
                        ],
                        "elastic_leader": [
                            {"code": "688123", "name": "聚辰股份", "theme": "存储芯片"}
                        ],
                        "avoid_late_stage": [
                            {"code": "002273", "name": "水晶光电", "theme": "3D摄像头"}
                        ],
                        "emotion_dragon": [
                            {"code": "000002", "name": "候选书情绪股", "theme": "不应入池"}
                        ],
                    }
                },
            },
        }

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "2026-06-24.json"
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            result = build_evening_stock_source(path)

        self.assertEqual(result["codes"], ["002475", "603005", "002273", "688123"])
        self.assertNotIn("000001", result["codes"])
        self.assertNotIn("000002", result["codes"])
        self.assertNotIn("600999", result["codes"])
        self.assertEqual(result["meta"]["candidate_scope"], "article_text_mentions")
        self.assertEqual(result["meta"]["candidate_count"], 4)
        self.assertEqual(result["stock_roles"]["002273"]["role_label"], "正文提及")
        self.assertEqual(result["stock_roles"]["002273"]["theme"], "")
        self.assertEqual(result["stock_concepts"], {"002475": "3D摄像头", "603005": "3D摄像头"})

    def test_table_stock_name_can_resolve_from_report_snapshot(self):
        payload = {
            "date": "2026-06-24",
            "generated_at": "2026-06-24 21:04:00",
            "article": "\n".join(
                [
                    "### 3D摄像头",
                    "| 角色 | 股票 | 观察点 | 风险/熔断 |",
                    "|---|---|---|---|",
                    "| 观察 | 水晶光电 | 跟随修复 | 后排优先回避 |",
                ]
            ),
            "meta": {
                "title": "强分歧",
            },
            "market_data": {
                "concepts": [{"name": "3D摄像头"}],
                "mainline_candidate_book": {"all_stock_roles": {}},
                "spot_data": {
                    "spot_lookup": {
                        "002273": {"name": "水晶光电"},
                        "600999": {"name": "核心"},
                    }
                },
            },
        }

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "2026-06-24.json"
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            result = build_evening_stock_source(path)

        self.assertEqual(result["codes"], ["002273"])
        self.assertNotIn("600999", result["codes"])
        self.assertEqual(result["stock_roles"]["002273"]["role_label"], "正文提及")
        self.assertEqual(result["meta"]["candidate_scope"], "article_text_mentions")
        self.assertEqual(result["meta"]["unresolved_selected_count"], 0)

    def test_rejects_stale_source_when_expected_date_is_required(self):
        payload = {
            "date": "2026-06-22",
            "generated_at": "2026-06-22 21:04:00",
            "meta": {"title": "旧解盘"},
            "market_data": {
                "concepts": [{"name": "旧主线"}],
                "mainline_candidate_book": {
                    "all_stock_roles": {
                        "capacity_core": [
                            {"code": "600487", "name": "亨通光电", "theme": "旧主线"}
                        ]
                    }
                },
            },
        }

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "2026-06-22.json"
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "source_date mismatch"):
                build_evening_stock_source(path, expected_date="2026-06-23")

    def test_filters_pseudo_themes_industry_fallback_and_emotion_dragon_guesses(self):
        payload = {
            "date": "2026-12-15",
            "generated_at": "2026-12-15 21:05:00",
            "article": "| 容量核心 | 亨通光电 | 承接 |\n| 情绪龙 | 妖股样本 | 观察 |\n| 观察 | 行业样本 | 观察 |",
            "meta": {
                "title": "分化",
                "rotation_candidates": [
                    {"direction": "昨日打二板以上表现"},
                    {"direction": "CPO"},
                ],
                "demon_stocks": [{"code": "000001", "name": "妖股样本", "concept": "CPO"}],
            },
            "market_data": {
                "concepts": [
                    {"name": "昨日打二板以上表现", "source": "mx_concept_boards", "top_gainers": [{"code": "600487", "name": "亨通光电"}]},
                    {"name": "电机", "source": "industry_summary_ths", "top_gainers": [{"code": "000002", "name": "行业样本"}]},
                    {"name": "CPO", "source": "mx_concept_boards", "top_gainers": [{"code": "600487", "name": "亨通光电"}]},
                ],
                "spot_data": {
                    "spot_lookup": {
                        "600487": {"name": "亨通光电"},
                        "000001": {"name": "妖股样本"},
                        "000002": {"name": "行业样本"},
                    }
                },
                "mainline_candidate_book": {
                    "all_stock_roles": {
                        "capacity_core": [{"code": "600487", "name": "亨通光电", "theme": "CPO"}],
                    }
                },
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "2026-12-15.json"
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            result = build_evening_stock_source(path, expected_date="2026-12-15")

        self.assertEqual(result["source_concepts"], ["CPO"])
        self.assertEqual(result["rotation_directions"], ["CPO"])
        self.assertEqual(result["stock_concepts"], {"600487": "CPO"})
        self.assertNotIn("000001", result["stock_concepts"])
        self.assertNotIn("000002", result["stock_concepts"])
        self.assertNotIn("晚间解盘正文", result["stock_concepts"].values())


if __name__ == "__main__":
    unittest.main()
