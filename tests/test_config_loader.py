import unittest
from unittest import mock
from core.config_loader import load_runtime_config


class TestConfigLoader(unittest.TestCase):
    def test_basic_keys_exist(self):
        cfg = load_runtime_config()
        self.assertIn("LLM_MODEL", cfg)
        self.assertIn("DATA_PRIMARY_PROVIDER", cfg)
        self.assertIn("RISK_MODE", cfg)

    def test_feishu_env_keys_are_loaded(self):
        with mock.patch.dict(
            "os.environ",
            {
                "FEISHU_APP_ID": "cli_test",
                "FEISHU_APP_SECRET": "secret",
                "HERD_FEISHU_RECEIVE_ID": "oc_test",
            },
            clear=False,
        ):
            cfg = load_runtime_config()

        self.assertEqual(cfg["FEISHU_APP_ID"], "cli_test")
        self.assertEqual(cfg["FEISHU_APP_SECRET"], "secret")
        self.assertEqual(cfg["HERD_FEISHU_RECEIVE_ID"], "oc_test")
        self.assertEqual(cfg["HERD_FEISHU_RECEIVE_ID_TYPE"], "chat_id")


if __name__ == "__main__":
    unittest.main()
