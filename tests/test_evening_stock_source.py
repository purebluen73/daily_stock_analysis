import json
import tempfile
import unittest
from pathlib import Path

from core import evening_stock_source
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

        original = evening_stock_source._spot_name_lookup
        evening_stock_source._spot_name_lookup = lambda: {
            "立讯精密": {"code": "002475", "name": "立讯精密"},
            "晶方科技": {"code": "603005", "name": "晶方科技"},
            "水晶光电": {"code": "002273", "name": "水晶光电"},
            "聚辰股份": {"code": "688123", "name": "聚辰股份"},
            "候选书扩散股": {"code": "000001", "name": "候选书扩散股"},
            "候选书情绪股": {"code": "000002", "name": "候选书情绪股"},
        }
        try:
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "2026-06-24.json"
                path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
                result = build_evening_stock_source(path)
        finally:
            evening_stock_source._spot_name_lookup = original

        self.assertEqual(result["codes"], ["002475", "603005", "002273", "688123"])
        self.assertNotIn("000001", result["codes"])
        self.assertNotIn("000002", result["codes"])
        self.assertEqual(result["meta"]["candidate_scope"], "article_text_mentions")
        self.assertEqual(result["meta"]["candidate_count"], 4)
        self.assertEqual(result["stock_roles"]["002273"]["role_label"], "正文提及")
        self.assertEqual(result["stock_roles"]["002273"]["theme"], "晚间解盘正文")

    def test_final_stock_role_name_can_resolve_from_shared_snapshot(self):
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
            },
        }

        original = evening_stock_source._spot_name_lookup
        evening_stock_source._spot_name_lookup = lambda: {
            "水晶光电": {"code": "sz002273", "name": "水晶光电"}
        }
        try:
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "2026-06-24.json"
                path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
                result = build_evening_stock_source(path)
        finally:
            evening_stock_source._spot_name_lookup = original

        self.assertEqual(result["codes"], ["002273"])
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


if __name__ == "__main__":
    unittest.main()
