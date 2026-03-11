import os
from pathlib import Path
from typing import Dict, Tuple

BASE_DIR = Path(__file__).resolve().parent.parent

_REQUIRED_KEYS = ["LLM_BASE_URL", "LLM_API_KEY", "LLM_MODEL", "TG_BOT_TOKEN", "TG_CHAT_ID"]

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

    for k in set(list(cfg.keys()) + _REQUIRED_KEYS):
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
