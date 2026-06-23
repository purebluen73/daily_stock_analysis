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
