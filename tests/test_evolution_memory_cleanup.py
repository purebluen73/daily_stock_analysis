import json
import tempfile
import unittest
from pathlib import Path

from tools.evolution_memory_cleanup import assess, assess_unfreeze, cleanup, rollback


class EvolutionMemoryCleanupTests(unittest.TestCase):
    def seed_state(self, root: Path) -> None:
        data = root / "data"
        data.mkdir(parents=True)
        (data / "pattern_library.json").write_text(
            json.dumps({"resistance_breakout": {"total_calls": 2}}), encoding="utf-8"
        )
        (data / "stock_memory.json").write_text(
            json.dumps({"600001": {"tags": ["trap_prone"]}}), encoding="utf-8"
        )
        (data / "llm_calibration.json").write_text(json.dumps({"stats": {"total": 2}}), encoding="utf-8")
        (data / "report_strategy_context.json").write_text(json.dumps({"decision": "WAIT"}), encoding="utf-8")
        (data / "rotation_pool_b.json").write_text(json.dumps({"600001": {"age": 0}}), encoding="utf-8")

    def test_assess_is_read_only_and_marks_existing_state(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.seed_state(root)
            before = (root / "data" / "stock_memory.json").read_bytes()
            report = assess(root)
            self.assertEqual(len(report), 5)
            self.assertTrue(all(item.status == "contaminated" for item in report))
            self.assertEqual((root / "data" / "stock_memory.json").read_bytes(), before)

    def test_dry_run_does_not_create_backup_or_touch_targets(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.seed_state(root)
            plan = cleanup(root)
            self.assertFalse(plan["applied"])
            self.assertFalse(plan["unfreeze_assessment"]["eligible"])
            self.assertFalse((root / "backups").exists())
            self.assertIn("trap_prone", (root / "data" / "stock_memory.json").read_text(encoding="utf-8"))

    def test_existing_empty_memory_is_left_clean_and_unmodified(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data = root / "data"
            data.mkdir()
            path = data / "stock_memory.json"
            path.write_text("{}\n", encoding="utf-8")
            report = {item.relative_path: item for item in assess(root)}
            self.assertEqual(report["data/stock_memory.json"].status, "clean_empty")
            result = cleanup(root, apply=True)
            self.assertEqual(result["files"], [])
            self.assertEqual(path.read_text(encoding="utf-8"), "{}\n")

    def test_empty_quarantine_target_is_still_isolated(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data = root / "data"
            data.mkdir()
            path = data / "llm_calibration.json"
            path.write_text("{}\n", encoding="utf-8")
            report = {item.relative_path: item for item in assess(root)}
            self.assertEqual(report["data/llm_calibration.json"].status, "contaminated")
            result = cleanup(root, apply=True)
            self.assertEqual(len(result["files"]), 1)
            self.assertFalse(path.exists())

    def test_apply_backs_up_resets_and_quarantines_then_rolls_back(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.seed_state(root)
            original = {path: (root / "data" / path).read_bytes() for path in (
                "pattern_library.json", "stock_memory.json", "llm_calibration.json",
                "report_strategy_context.json", "rotation_pool_b.json",
            )}
            manifest = cleanup(root, apply=True)
            manifest_path = Path(manifest["manifest_path"])
            self.assertTrue(manifest_path.is_file())
            self.assertEqual(json.loads((root / "data" / "pattern_library.json").read_text()), {})
            self.assertEqual(json.loads((root / "data" / "stock_memory.json").read_text()), {})
            self.assertFalse((root / "data" / "llm_calibration.json").exists())
            self.assertFalse((root / "data" / "report_strategy_context.json").exists())
            self.assertFalse((root / "data" / "rotation_pool_b.json").exists())
            for record in manifest["files"]:
                self.assertTrue(Path(record["same_path_backup"]).is_file())
                self.assertTrue(Path(record["central_backup"]).is_file())

            result = rollback(manifest_path)
            self.assertEqual(len(result["restored"]), 5)
            for name, content in original.items():
                self.assertEqual((root / "data" / name).read_bytes(), content)

    def test_invalid_target_blocks_before_any_mutation(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.seed_state(root)
            bad = root / "data" / "stock_memory.json"
            bad.write_text("{broken", encoding="utf-8")
            with self.assertRaises(ValueError):
                cleanup(root, apply=True)
            self.assertEqual(bad.read_text(encoding="utf-8"), "{broken")
            self.assertFalse((root / "backups").exists())

    def test_rollback_prevalidates_all_files_before_any_restore(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.seed_state(root)
            manifest = cleanup(root, apply=True)
            changed = root / "data" / "stock_memory.json"
            changed.write_text(json.dumps({"changed": True}), encoding="utf-8")
            with self.assertRaises(ValueError):
                rollback(manifest["manifest_path"])
            self.assertEqual(json.loads((root / "data" / "pattern_library.json").read_text()), {})
            self.assertEqual(json.loads(changed.read_text()), {"changed": True})

    def test_unfreeze_assessment_fails_closed_and_requires_all_gates(self):
        blocked = assess_unfreeze()
        self.assertFalse(blocked["eligible"])
        self.assertTrue(blocked["recommended_frozen"])
        ready = assess_unfreeze(
            production_clean=True,
            non_wait_observations=30,
            attribution_kappa=0.70,
            calibration_ece=0.10,
            oos_ci_lower_bound=0.0001,
        )
        self.assertTrue(ready["eligible"])
        self.assertTrue(ready["recommended_frozen"])
        self.assertFalse(assess_unfreeze(production_clean=True, non_wait_observations=29,
                                         attribution_kappa=0.70, calibration_ece=0.10,
                                         oos_ci_lower_bound=0.0)["eligible"])


if __name__ == "__main__":
    unittest.main()
