import shutil
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest import mock

from core import config_loader
from core.config_loader import load_runtime_config, validate_config


_REPO = Path(__file__).resolve().parent.parent
_REQUIRED = {
    "LLM_BASE_URL": "https://example.invalid/v1",
    "LLM_API_KEY": "dummy",
    "LLM_MODEL": "dummy-model",
    "TG_BOT_TOKEN": "dummy",
    "TG_CHAT_ID": "-100000",
}
_SAFE = {"MQ_ENABLED": False, "MQ_DRY_RUN": True, "HERD_MQ_AUTO_TRADE": False}
_DRYRUN = {**_SAFE, "MQ_ENABLED": True}


class TestConfigLoader(unittest.TestCase):
    def setUp(self):
        self.base_dir = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.base_dir / "config").mkdir()
        self.enterContext(mock.patch.object(config_loader, "BASE_DIR", self.base_dir))
        self.enterContext(mock.patch.dict("os.environ", {}, clear=True))
        for profile in ("default", "dryrun"):
            relative = f"config/{profile}.toml"
            shutil.copyfile(_REPO / relative, self.base_dir / relative)

    def test_basic_keys_exist(self):
        with mock.patch.dict("os.environ", {}, clear=True):
            cfg = load_runtime_config()

        self.assertIn("LLM_MODEL", cfg)
        self.assertIn("DATA_PRIMARY_PROVIDER", cfg)
        self.assertIn("RISK_MODE", cfg)
        self.assertEqual(cfg["EVENING_REVIEW_LLM_MODEL"], "your-model-name")
        self.assertEqual(cfg["REVIEW_BOOST_LLM_MODEL"], "your-model-name")
        self.assertEqual(cfg["EVENING_MAX_RUNTIME_SEC"], "6000")

    def test_module_model_env_overrides_are_loaded(self):
        with mock.patch.dict(
            "os.environ",
            {
                "EVENING_REVIEW_LLM_MODEL": "evening-override",
                "REVIEW_BOOST_LLM_MODEL": "boost-override",
            },
            clear=False,
        ):
            cfg = load_runtime_config()

        self.assertEqual(cfg["EVENING_REVIEW_LLM_MODEL"], "evening-override")
        self.assertEqual(cfg["REVIEW_BOOST_LLM_MODEL"], "boost-override")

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

    def test_templates_have_valid_types_budgets_and_safe_flags(self):
        names = ("config/default.toml", "config/dryrun.toml", "config.example.toml", ".env.example")
        for name in names:
            with self.subTest(template=name):
                source = _REPO / name
                if source.suffix == ".toml":
                    values = tomllib.loads(source.read_text(encoding="utf-8"))
                else:
                    values = config_loader._read_file(source)
                for key, dummy in _REQUIRED.items():
                    if key not in values or values[key] == "":
                        values[key] = dummy
                self.assertEqual(validate_config(values), (True, "ok"))
                flags = _DRYRUN if name == "config/dryrun.toml" else _SAFE
                for key, expected in flags.items():
                    if key in values or name == "config/default.toml":
                        self.assertEqual(str(values[key]).strip().lower(), str(expected).lower(), key)

    def test_bundled_profiles_resolve_to_safe_valid_config(self):
        with mock.patch.dict("os.environ", _REQUIRED):
            for profile, flags in (("", _SAFE), ("dryrun", _DRYRUN)):
                with self.subTest(profile=profile):
                    cfg = load_runtime_config(profile)
                    self.assertEqual(validate_config(cfg), (True, "ok"))
                    for key, expected in flags.items():
                        self.assertIs(cfg[key], expected, key)

    def test_validate_rejects_bad_required_types_and_budgets(self):
        cases = (
            ("TG_CHAT_ID", 17), ("LLM_MODEL", "  "), ("LLM_API_KEY", None),
            ("MQ_DRY_RUN", "maybe"), ("STOCK_ANALYSIS_LLM_TIMEOUT_SEC", "0"),
            ("EVENING_MAX_RUNTIME_SEC", -12), ("MQ_API_MAX_WAIT_MS", True),
            ("REFLECTION_MAX_COMPLETION_TOKENS", 1.5),
        )
        for key, value in cases:
            with self.subTest(key=key, value=value):
                ok, message = validate_config({**_REQUIRED, key: value})
                self.assertFalse(ok)
                self.assertIn(key, message)

    def test_legacy_kv_and_toml_syntax(self):
        config = self.base_dir / "config.toml"
        config.write_text("[service]\nLLM_API_KEY = unquoted-legacy\n", encoding="utf-8")
        self.assertEqual(load_runtime_config()["LLM_API_KEY"], "unquoted-legacy")
        config.write_text('[service]\nLLM_API_KEY = "abc#123" # inline comment\n', encoding="utf-8")
        self.assertEqual(load_runtime_config()["LLM_API_KEY"], "abc#123")
        config.write_text("LLM_API_KEY = 7\n", encoding="utf-8")
        self.assertEqual(load_runtime_config()["LLM_API_KEY"], "")

    def test_mq_python310_fallback_loads_project_config_without_tomllib(self):
        with mock.patch.object(config_loader, "tomllib", None), mock.patch.dict("os.environ", _REQUIRED):
            cfg = load_runtime_config("dryrun")
        self.assertEqual(validate_config(cfg), (True, "ok"))
        self.assertEqual(cfg["EVENING_MAX_RUNTIME_SEC"], "6000")
        for key, expected in _DRYRUN.items():
            self.assertIs(cfg[key], expected, key)


if __name__ == "__main__":
    unittest.main()
