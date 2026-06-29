import os
from pathlib import Path
from typing import Dict, Tuple

BASE_DIR = Path(__file__).resolve().parent.parent

_REQUIRED_KEYS = ["LLM_BASE_URL", "LLM_API_KEY", "LLM_MODEL", "TG_BOT_TOKEN", "TG_CHAT_ID"]
_MQ_KEYS = [
    "MQ_ENABLED",
    "MQ_DRY_RUN",
    "MQ_TOKEN",
    "MQ_ACCOUNT_ID",
    "MQ_ENDPOINT",
    "MQ_ENDPOINT_CANDIDATES",
    "MQ_API_MAX_WAIT_MS",
    "MQ_POSITION_QUERY_TIMEOUT_SEC",
    "MQ_ALLOW_STAR_MARKET",
    "MQ_REBALANCE_TIMEOUT_SEC",
    "MQ_ORDER_SETTLEMENT_TIMEOUT_SEC",
    "MQ_ORDER_POLL_INTERVAL_SEC",
    "MQ_MAX_POSITIONS",
    "MQ_SINGLE_POSITION_CAP",
    "MQ_MIN_CONFIDENCE",
    "MQ_STOP_LOSS_PCT",
    "MQ_TAKE_PROFIT_PCT",
    "MQ_MAX_HOLD_DAYS",
    "MQ_PROBE_RATIO",
    "MQ_RANK_EXEMPT_CONFIDENCE",
]
_HERD_NOTIFY_KEYS = [
    "HERD_FEISHU_AUTO_PUSH",
    "HERD_FEISHU_RECEIVE_ID",
    "HERD_FEISHU_RECEIVE_ID_TYPE",
    "FEISHU_APP_ID",
    "FEISHU_APP_SECRET",
    "FEISHU_RECEIVE_ID",
    "FEISHU_RECEIVE_ID_TYPE",
    "LARK_APP_ID",
    "LARK_APP_SECRET",
]

def _as_bool(value, default: bool) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    s = str(value).strip().lower()
    if s in {"1", "true", "yes", "on"}:
        return True
    if s in {"0", "false", "no", "off", ""}:
        return False
    return default



def _parse_kv_lines(text: str) -> Dict[str, str]:
    cfg: Dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or line.startswith("["):
            continue
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        cfg[k.strip()] = v.strip().strip("'").strip('"')
    return cfg


def _read_file(path: Path) -> Dict[str, str]:
    if not path.exists():
        return {}
    try:
        return _parse_kv_lines(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def load_runtime_config(env_name: str = "") -> Dict[str, str]:
    """
    Priority (low -> high):
    1) config/default.toml
    2) config.toml
    3) .env
    4) config/<env>.toml
    5) process env vars
    """
    cfg: Dict[str, str] = {}
    cfg.update(_read_file(BASE_DIR / "config" / "default.toml"))
    cfg.update(_read_file(BASE_DIR / "config.toml"))
    cfg.update(_read_file(BASE_DIR / ".env"))

    final_env = env_name or os.getenv("APP_ENV", "")
    if final_env:
        cfg.update(_read_file(BASE_DIR / "config" / f"{final_env}.toml"))

    env_keys = set(list(cfg.keys()) + _REQUIRED_KEYS + _MQ_KEYS + _HERD_NOTIFY_KEYS + ["APP_ENV"])
    for k in env_keys:
        env_v = os.getenv(k)
        if env_v is not None:
            cfg[k] = env_v

    for key in _REQUIRED_KEYS:
        cfg.setdefault(key, "")

    cfg.setdefault("APP_ENV", final_env or "prod")
    cfg.setdefault("DATA_PRIMARY_PROVIDER", "eastmoney")
    cfg.setdefault("DATA_FALLBACK_PROVIDER", "sina")
    cfg.setdefault("DATA_FAILURE_THRESHOLD", "3")
    cfg.setdefault("DATA_RECOVERY_SECONDS", "60")
    cfg.setdefault("DATA_CACHE_TTL_SECONDS", "300")
    cfg.setdefault("RISK_MODE", "normal")
    cfg.setdefault("RISK_MAX_POSITION_PCT", "20")
    cfg.setdefault("RISK_MAX_DAILY_LOSS_PCT", "3")
    cfg.setdefault("RISK_BLACK_SWAN_SWITCH", "off")
    cfg.setdefault("MQ_ENABLED", "false")
    cfg.setdefault("MQ_DRY_RUN", "true")
    cfg.setdefault("MQ_ENDPOINT", "api.myquant.cn:9000")
    cfg.setdefault("MQ_ENDPOINT_CANDIDATES", "")
    cfg.setdefault("MQ_API_MAX_WAIT_MS", "15000")
    cfg.setdefault("MQ_POSITION_QUERY_TIMEOUT_SEC", "20")
    cfg.setdefault("MQ_ALLOW_STAR_MARKET", "false")
    cfg.setdefault("MQ_REBALANCE_TIMEOUT_SEC", "90")
    cfg.setdefault("MQ_ORDER_SETTLEMENT_TIMEOUT_SEC", "60")
    cfg.setdefault("MQ_ORDER_POLL_INTERVAL_SEC", "3")
    cfg.setdefault("MQ_MAX_POSITIONS", "8")
    cfg.setdefault("MQ_SINGLE_POSITION_CAP", "0.20")
    cfg.setdefault("MQ_MIN_CONFIDENCE", "60")
    cfg.setdefault("MQ_STOP_LOSS_PCT", "0.05")
    cfg.setdefault("MQ_TAKE_PROFIT_PCT", "0.15")
    cfg.setdefault("MQ_MAX_HOLD_DAYS", "5")
    cfg.setdefault("MQ_PROBE_RATIO", "0.5")
    cfg.setdefault("MQ_RANK_EXEMPT_CONFIDENCE", "85")
    cfg.setdefault("HERD_FEISHU_AUTO_PUSH", "true")
    cfg.setdefault("HERD_FEISHU_RECEIVE_ID", "")
    cfg.setdefault("HERD_FEISHU_RECEIVE_ID_TYPE", "chat_id")
    cfg.setdefault("FEISHU_APP_ID", "")
    cfg.setdefault("FEISHU_APP_SECRET", "")
    cfg.setdefault("FEISHU_RECEIVE_ID", "")
    cfg.setdefault("FEISHU_RECEIVE_ID_TYPE", "chat_id")
    cfg.setdefault("LARK_APP_ID", "")
    cfg.setdefault("LARK_APP_SECRET", "")

    cfg["ENABLE_REPORT_CONTEXT_FOR_INTRADAY"] = _as_bool(
        cfg.get("ENABLE_REPORT_CONTEXT_FOR_INTRADAY", True),
        True,
    )
    cfg["ENABLE_REPORT_CONTEXT_FOR_REFLECTION"] = _as_bool(
        cfg.get("ENABLE_REPORT_CONTEXT_FOR_REFLECTION", True),
        True,
    )
    return cfg


def validate_config(cfg: Dict[str, str]) -> Tuple[bool, str]:
    missing = [k for k in _REQUIRED_KEYS if not str(cfg.get(k, "")).strip()]
    if missing:
        return False, f"missing required config keys: {', '.join(missing)}"
    return True, "ok"
