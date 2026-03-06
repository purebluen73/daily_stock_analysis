import unittest
from core.config_loader import load_runtime_config


class TestConfigLoader(unittest.TestCase):
    def test_basic_keys_exist(self):
        cfg = load_runtime_config()
        self.assertIn("LLM_MODEL", cfg)
        self.assertIn("DATA_PRIMARY_PROVIDER", cfg)
        self.assertIn("RISK_MODE", cfg)


if __name__ == "__main__":
    unittest.main()
