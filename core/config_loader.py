import os
import re
from pathlib import Path
from typing import Dict, Tuple

from core.risk_control import RISK_LIMITS, risk_limit

try:
    import tomllib
except ModuleNotFoundError:
    tomllib = None  # The MQ subprocess can use Python 3.10.

BASE_DIR = Path(__file__).resolve().parent.parent

_REQUIRED_KEYS = ("LLM_BASE_URL", "LLM_API_KEY", "LLM_MODEL", "TG_BOT_TOKEN", "TG_CHAT_ID")
_SAFETY_DEFAULTS = {"MQ_ENABLED": False, "MQ_DRY_RUN": True, "HERD_MQ_AUTO_TRADE": False}
_REPORT_CONTEXT_FLAGS = ("ENABLE_REPORT_CONTEXT_FOR_INTRADAY", "ENABLE_REPORT_CONTEXT_FOR_REFLECTION")
_RUNTIME_ENV_PREFIXES = (
    "BREAKOUT_", "DATA_", "EM_", "EVENING_", "EVOLUTION_", "FEISHU_", "GMAIL_", "HERD_",
    "LARK_", "LLM_", "MQ_", "QUANT_HERD_", "REFLECTION_", "REVIEW_BOOST_", "RISK_", "STOCK_", "TG_",
)
_QUOTED_VALUE = re.compile(r"""(?:"((?:[^"\\]|\\.)*)"|'([^']*)')\s*(?:#.*)?""")
_BOOL_VALUES = dict.fromkeys(("1", "true", "yes", "on"), True) | dict.fromkeys(
    ("0", "false", "no", "off"), False
)
_BUDGET_SUFFIXES = (
    "_TIMEOUT_SEC", "_TIMEOUT_SECONDS", "_MAX_RUNTIME_SEC", "_MAX_WAIT_MS",
    "_POLL_INTERVAL_SEC", "_MAX_COMPLETION_TOKENS",
)
_DEFAULTS = {
    "DATA_PRIMARY_PROVIDER": "eastmoney",
    "DATA_FALLBACK_PROVIDER": "sina",
    "DATA_FAILURE_THRESHOLD": "3",
    "DATA_RECOVERY_SECONDS": "60",
    "DATA_CACHE_TTL_SECONDS": "300",
    "RISK_MODE": "normal",
    "RISK_MAX_POSITION_PCT": "20",
    "RISK_MAX_DAILY_LOSS_PCT": "3",
    "RISK_BLACK_SWAN_SWITCH": "off",
    "MQ_ENDPOINT": "api.myquant.cn:9000",
    "MQ_ENDPOINT_CANDIDATES": "",
    "MQ_API_MAX_WAIT_MS": "15000",
    "MQ_POSITION_QUERY_TIMEOUT_SEC": "20",
    "MQ_ALLOW_STAR_MARKET": "false",
    "MQ_REBALANCE_TIMEOUT_SEC": "90",
    "MQ_ORDER_SETTLEMENT_TIMEOUT_SEC": "60",
    "MQ_ORDER_POLL_INTERVAL_SEC": "3",
    "MQ_MAX_POSITIONS": "8",
    "MQ_SINGLE_POSITION_CAP": "0.20",
    "MQ_MIN_CONFIDENCE": "60",
    "MQ_STOP_LOSS_PCT": "0.05",
    "MQ_TAKE_PROFIT_PCT": "0.15",
    "MQ_MAX_HOLD_DAYS": "5",
    "MQ_PROBE_RATIO": "0.5",
    "MQ_RANK_EXEMPT_CONFIDENCE": "85",
    "HERD_FEISHU_AUTO_PUSH": "true",
    "HERD_FEISHU_RECEIVE_ID": "",
    "HERD_FEISHU_RECEIVE_ID_TYPE": "chat_id",
    "FEISHU_APP_ID": "",
    "FEISHU_APP_SECRET": "",
    "FEISHU_RECEIVE_ID": "",
    "FEISHU_RECEIVE_ID_TYPE": "chat_id",
    "LARK_APP_ID": "",
    "LARK_APP_SECRET": "",
}


def _parse_kv_lines(text: str) -> Dict[str, str]:
    cfg: Dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", "[")) or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        quoted = _QUOTED_VALUE.fullmatch(value)
        cfg[key.strip()] = (quoted[1] or quoted[2] or "") if quoted else value.partition("#")[0].rstrip()
    return cfg


def _flatten_toml(table: dict) -> dict:
    # The deployed loader treats section headers as grouping for flat keys.
    values = {}
    for key, value in table.items():
        if isinstance(value, dict):
            values.update(_flatten_toml(value))
        else:
            values[key] = value
    return values


def _read_file(path: Path) -> dict:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        return {}
    if tomllib is not None and path.suffix == ".toml":
        try:
            return _flatten_toml(tomllib.loads(text))
        except tomllib.TOMLDecodeError:
            # Older local config.toml files also accepted unquoted values.
            pass
    return _parse_kv_lines(text)


def load_runtime_config(env_name: str = "") -> Dict[str, str]:
    """Overlay defaults, config.toml, .env, the selected profile, and process env."""
    process_env = os.environ.copy()
    values = {
        **_DEFAULTS,
        **_SAFETY_DEFAULTS,
        **dict.fromkeys(_REPORT_CONTEXT_FLAGS, True),
        "APP_ENV": env_name or "prod",
    }
    for path in (BASE_DIR / "config/default.toml", BASE_DIR / "config.toml", BASE_DIR / ".env"):
        values.update(_read_file(path))
    profile = str(env_name or process_env.get("APP_ENV", values["APP_ENV"])).strip()
    if profile:
        values.update(_read_file(BASE_DIR / "config" / f"{profile}.toml"))

    # Optional app settings can come solely from process env.
    configured_keys = values.keys() | set(_REQUIRED_KEYS)
    values.update({
        key: value for key, value in process_env.items()
        if key in configured_keys or key.startswith(_RUNTIME_ENV_PREFIXES)
    })

    cfg = {key: str(value).lower() if isinstance(value, bool) else str(value) for key, value in values.items()}
    for key in _REQUIRED_KEYS:
        if not isinstance(values.get(key), str):
            cfg[key] = ""
    for key, default in _SAFETY_DEFAULTS.items():
        cfg[key] = _BOOL_VALUES.get(cfg[key].strip().lower(), default)
    for key in _REPORT_CONTEXT_FLAGS:
        cfg[key] = _BOOL_VALUES.get(cfg[key].strip().lower(), bool(cfg[key].strip()))
    return cfg


def _is_positive_integer(value) -> bool:
    try:
        return int(str(value).strip()) > 0
    except ValueError:
        return False


def validate_config(cfg: Dict[str, str]) -> Tuple[bool, str]:
    required = {key: cfg.get(key) for key in _REQUIRED_KEYS}
    missing = [
        key for key, value in required.items()
        if value is None or (isinstance(value, str) and not value.strip())
    ]
    if missing:
        return False, f"missing required config keys: {', '.join(missing)}"
    invalid_text = [key for key, value in required.items() if not isinstance(value, str)]
    if invalid_text:
        return False, f"required config keys must be strings: {', '.join(invalid_text)}"

    invalid_flags = [
        key for key in _SAFETY_DEFAULTS
        if key in cfg and str(cfg[key]).strip().lower() not in _BOOL_VALUES
    ]
    if invalid_flags:
        return False, f"config keys must be booleans: {', '.join(invalid_flags)}"

    for key, choices in (
        ("RISK_BLACK_SWAN_SWITCH", _BOOL_VALUES),
        ("RISK_MODE", {"normal", "conservative"}),
    ):
        if key in cfg and str(cfg[key]).strip().lower() not in choices:
            return False, f"invalid risk setting: {key}"

    invalid_risk = [key for key in RISK_LIMITS if key in cfg and risk_limit(cfg, key) is None]
    if invalid_risk:
        return False, f"risk settings out of range: {', '.join(invalid_risk)}"

    invalid_budgets = sorted(
        key for key, value in cfg.items()
        if key.endswith(_BUDGET_SUFFIXES) and not _is_positive_integer(value)
    )
    if invalid_budgets:
        return False, f"config budgets must be positive integers: {', '.join(invalid_budgets)}"
    return True, "ok"
