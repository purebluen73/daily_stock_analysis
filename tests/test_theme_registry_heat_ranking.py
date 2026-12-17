import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from core import theme_registry
from core.theme_labels import INDUSTRY_FALLBACK_SOURCE, is_pseudo_theme
from utils import local_data_path
import concept_db
import main_fusion


class ThemeRegistryHeatRankingTests(unittest.TestCase):
    def test_eligible_slots_precede_heat_and_ties_keep_the_source_order(self):
        names = ["2. 昨日首板", "ST股！", "历史新高", "", "人工智能", "人工智能！", "机器人", "光模块"]
        rows = [{"name": name, "change_pct": 4.0} for name in names]
        original = deepcopy(rows)
        ranked = theme_registry.rank_concepts_by_theme_heat(rows, {}, candidate_pool_size=3)
        self.assertEqual([row["name"] for row in ranked], ["人工智能", "机器人", "光模块"])
        self.assertEqual([row["source_rank"] for row in ranked], [1, 2, 3])
        self.assertEqual(rows, original)

    def test_prompt_favors_existing_emerging_before_declining_without_writing_today(self):
        reg = {"updated_date": "2026-07-08", "themes": {
            **{f"旧题材{i}": {"state": "declining", "absent_days": 2, "total_day_count": 20} for i in range(10)},
            "观察方向": {"state": "emerging", "total_day_count": 1},
            "旧观察方向": {"state": "emerging", "total_day_count": 12},
            "确认方向": {"state": "growing", "total_day_count": 4},
            "高峰方向": {"state": "peak", "total_day_count": 5},
        }}
        before = deepcopy(reg)
        self.assertNotIn("观察方向", theme_registry.to_prompt_block(reg))
        today = [{"name": "观察方向", "source_rank": 15, "change_pct": 0.5},
                 {"name": "旧观察方向", "change_pct": 0.49}, {"name": "新方向", "change_pct": 3.0}]
        shown = theme_registry.to_prompt_block(reg, today).splitlines()[1:]
        self.assertEqual(len(shown), 10)
        self.assertEqual([line.split("：")[0] for line in shown[:3]], ["- 高峰方向", "- 确认方向", "- 观察方向"])
        self.assertIn("旧题材6", shown[-1])
        self.assertNotIn("新方向", "\n".join(shown))
        self.assertNotIn("旧观察方向", "\n".join(shown))
        for missing in ([], [{"name": "昨日首板"}], [{"name": "行业", "source": INDUSTRY_FALLBACK_SOURCE}]):
            theme_registry.update(reg, "2026-07-09", missing)
            self.assertEqual(reg, before)
        theme_registry.update(reg, "2026-07-13", [{"name": "当日方向", "change_pct": 3.0}])
        self.assertEqual(reg["themes"]["旧题材0"]["absent_days"], 3)

    def test_prompt_only_replaces_visible_declining_slots(self):
        themes = {f"观察{i}": {"state": "emerging", "total_day_count": 12 - i} for i in range(12)}
        reg = {"themes": themes}
        today = [{"name": "观察10", "change_pct": 1.0}, {"name": "观察11", "change_pct": 2.0}]
        self.assertEqual(theme_registry.to_prompt_block(reg, today), theme_registry.to_prompt_block(reg))
        themes["弱化项"] = {"state": "declining"}
        lines = theme_registry.to_prompt_block(reg, today).splitlines()[1:]
        self.assertEqual([s.split("：")[0] for s in lines], ["- 观察10", *[f"- 观察{i}" for i in range(9)]])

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

    def test_pseudo_themes_and_industry_fallback_are_rejected_across_ledgers(self):
        for label in ("晚间解盘正文", "情绪股", "2. 昨日打二板以上表现", "2026年一季报预增", "2026—季报扭亏", "历史新高", "破净股", "证金持股", "科创板做市股"):
            self.assertTrue(is_pseudo_theme(label), label)
        for label in ("AI芯片", "玻璃基板", "覆铜板", "预制菜概念"):
            self.assertFalse(is_pseudo_theme(label), label)

        # theme_registry rejects pseudo themes and industry_summary_ths without advancing absent_days
        reg = {"updated_date": "2026-07-01", "themes": {"AI芯片": {"state": "growing", "absent_days": 0, "day_count": 3, "total_day_count": 3, "top15_history": []}}}
        before = deepcopy(reg)
        after_industry = theme_registry.update(
            reg, "2026-07-02", [{"name": "电机", "change_pct": 3.0, "source": INDUSTRY_FALLBACK_SOURCE}],
        )
        self.assertEqual(after_industry, before)

        updated = theme_registry.update(
            reg, "2026-07-02",
            [{"name": "昨日打二板以上表现", "change_pct": 6.0}, {"name": "光通信", "change_pct": 3.5}],
        )
        self.assertIn("光通信", updated["themes"])
        self.assertNotIn("昨日打二板以上表现", updated["themes"])

        with tempfile.TemporaryDirectory() as tmp:
            reg_path = Path(tmp) / "theme_registry.json"
            reg_path.write_text(json.dumps({"updated_date": "2026-07-02", "themes": {"ST股": {"state": "peak"}, "AI芯片": {"state": "growing", "total_day_count": 5}}}), encoding="utf-8")
            loaded = theme_registry.load(reg_path)
            self.assertEqual(list(loaded["themes"]), ["AI芯片"])
            self.assertNotIn("ST股", theme_registry.to_prompt_block(loaded))

            cdb_path = Path(tmp) / "concept_db.json"
            cdb_path.write_text(json.dumps({"000001": ["晚间解盘正文", "情绪股"], "600487": [" 晚间解盘正文 ", "CPO", "CPO"]}), encoding="utf-8")
            with patch.object(concept_db, "CONCEPT_DB_FILE", str(cdb_path)), patch.object(concept_db, "_cached", None):
                self.assertEqual(concept_db.load_concept_db(), {"600487": ["CPO"]})
                concept_db.update_concepts({"000001": "晚间解盘正文/情绪股", "600487": "2026中报预增/光模块"})
                self.assertEqual(concept_db.load_concept_db(), {"600487": ["CPO", "光模块"]})
                self.assertEqual(concept_db.get_concept_tag("600487"), "【CPO/光模块】")
                self.assertEqual(concept_db.get_concept_tag("000001"), "")

        concepts, _ = main_fusion._market_context({"source_concepts": ["昨日首板", "CPO", "晚间解盘正文"], "market_sentiment": "观望"})
        self.assertEqual(concepts, ["CPO"])


if __name__ == "__main__":
    unittest.main()
