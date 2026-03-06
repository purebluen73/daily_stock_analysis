import unittest
from core.memory_guard import validate_pattern_library, validate_stock_memory


class TestMemoryGuard(unittest.TestCase):
    def test_pattern_ok(self):
        ok, _ = validate_pattern_library({"k": {"description": "d", "total_calls": 1, "success_calls": 1, "win_rate": 1.0}})
        self.assertTrue(ok)

    def test_memory_ok(self):
        ok, _ = validate_stock_memory({"000001": {"name": "x", "tags": [], "trap_history": []}})
        self.assertTrue(ok)


if __name__ == "__main__":
    unittest.main()
