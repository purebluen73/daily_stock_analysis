import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from core import theme_registry
from utils import local_data_path


class ThemeRegistryHeatRankingTests(unittest.TestCase):
    def test_recurring_theme_can_move_above_close_raw_change_candidate(self):
        registry = {
            "themes": {
                "持续主线": {
                    "state": "growing",
                    "absent_days": 0,
                    "total_day_count": 8,
                    "recent_change_pcts": [2.5, 3.1, 2.8, 3.4, 3.0, 2.9, 3.3],
                    "top15_history": [
                        {"date": f"2026-06-{day:02d}", "present": True, "rank": 4, "change_pct": 3.0}
                        for day in range(24, 29)
                    ],
                }
            }
        }
        concepts = [
            {"name": "一日强势", "change_pct": 4.6},
            {"name": "持续主线", "change_pct": 4.0},
            {"name": "普通题材", "change_pct": 3.9},
        ]

        ranked = theme_registry.rank_concepts_by_theme_heat(concepts, registry, today_str="2026-07-01")

        self.assertEqual(ranked[0]["name"], "持续主线")
        self.assertGreater(ranked[0]["theme_heat"]["continuity_bonus"], 0.0)
        self.assertEqual(ranked[0]["source_rank"], 2)

    def test_dormant_theme_is_not_revived_by_legacy_count_when_current_change_is_weak(self):
        registry = {
            "themes": {
                "退潮旧题材": {
                    "state": "dormant",
                    "absent_days": 8,
                    "total_day_count": 30,
                    "recent_change_pcts": [5.0, 4.5, 4.0, 3.5, 3.0, 2.8, 2.5],
                }
            }
        }
        concepts = [
            {"name": "当日强势", "change_pct": 3.0},
            {"name": "退潮旧题材", "change_pct": 1.0},
        ]

        ranked = theme_registry.rank_concepts_by_theme_heat(concepts, registry, today_str="2026-07-01")

        self.assertEqual(ranked[0]["name"], "当日强势")
        self.assertEqual(ranked[1]["theme_heat"]["continuity_bonus"], 0.0)

    def test_update_records_only_raw_top15_appearances_by_source_rank(self):
        registry = {"themes": {}}
        concepts = [
            {"name": "原始前排", "change_pct": 2.0, "source_rank": 5, "top_gainers": []},
            {"name": "加权入选但非原始Top15", "change_pct": 1.8, "source_rank": 18, "top_gainers": []},
        ]

        updated = theme_registry.update(registry, "2026-07-01", concepts)

        self.assertIn("原始前排", updated["themes"])
        self.assertNotIn("加权入选但非原始Top15", updated["themes"])
        self.assertEqual(updated["themes"]["原始前排"]["top15_history"][0]["rank"], 5)

    def test_heat_ranking_does_not_expand_beyond_original_top15(self):
        registry = {
            "themes": {
                "历史很强但原始第16": {
                    "state": "growing",
                    "absent_days": 0,
                    "total_day_count": 20,
                    "recent_change_pcts": [3.0, 3.2, 3.1, 3.4, 3.3, 3.2, 3.1],
                    "top15_history": [
                        {"date": f"2026-06-{day:02d}", "present": True, "rank": 2, "change_pct": 3.0}
                        for day in range(10, 20)
                    ],
                }
            }
        }
        concepts = [{"name": f"原始Top{i}", "change_pct": 6.0 - i * 0.1} for i in range(1, 16)]
        concepts.append({"name": "历史很强但原始第16", "change_pct": 1.0})

        ranked = theme_registry.rank_concepts_by_theme_heat(concepts, registry, today_str="2026-07-01")

        self.assertEqual(len(ranked), 15)
        self.assertNotIn("历史很强但原始第16", [item["name"] for item in ranked])

    def test_update_is_idempotent_for_same_day_rerun(self):
        registry = {"themes": {}}
        concepts = [{"name": "主线", "change_pct": 2.0, "source_rank": 3, "top_gainers": [{"name": "锚定股"}]}]

        once = deepcopy(theme_registry.update(registry, "2026-07-01", concepts))
        twice = theme_registry.update(registry, "2026-07-01", concepts)

        self.assertEqual(twice, once)
        self.assertEqual(twice["themes"]["主线"]["anchor_count"], {"锚定股": 1})

    def test_cached_loads_are_isolated_and_follow_disk_changes(self):
        initial = {"updated_date": "", "themes": {}}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "registry.json"
            theme_registry.save(initial, path)
            first = theme_registry.load(path)
            theme_registry.update(first, "2026-07-01", [{"name": "主线", "change_pct": 2.0}])
            self.assertEqual(theme_registry.load(path), initial)

            replacement = {"updated_date": "2026-07-02", "themes": {}, "legacy_field": ["保留"]}
            path.write_text(json.dumps(replacement), encoding="utf-8")
            self.assertEqual(theme_registry.load(path), replacement)
            theme_registry.save(first, path)
            self.assertEqual(theme_registry.load(path), first)

    def test_data_paths_prefer_existing_checkout_or_environment_files(self):
        repo_data = Path(theme_registry.__file__).resolve().parents[1] / "data"
        with tempfile.TemporaryDirectory() as tmp, patch.dict("os.environ", {"STOCK_BASE_DIR": tmp}):
            name = "theme_registry.json"
            self.assertEqual(local_data_path(name), repo_data / name)
            override = Path(tmp) / "data" / name
            override.parent.mkdir()
            override.touch()
            self.assertEqual(local_data_path(name), override.resolve())
            missing = "missing_sector1_fixture.json"
            self.assertEqual(local_data_path(missing), Path("/opt/daily_stock_analysis/data") / missing)


if __name__ == "__main__":
    unittest.main()
