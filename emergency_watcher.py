#!/usr/bin/env python3
"""
紧急守护器（独立于 tg_bot.py）
- 不再调用 Telegram getUpdates（避免与 tg_bot.py 轮询竞争导致 409 Conflict）
- 仅做本地健康守护：监控 tg_bot.py 心跳文件 `.heartbeat`
- 当心跳超时时，触发 `.force_restart` + 清理 tg_bot.py，由 keep_alive.sh 自动拉起
"""

import datetime
import subprocess
import time
from pathlib import Path

from core.config_loader import load_runtime_config
from core.http_client import post_form_with_retry

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.toml"
HEARTBEAT_FILE = BASE_DIR / ".heartbeat"
FORCE_RESTART_FILE = BASE_DIR / ".force_restart"

HEARTBEAT_STALE_SEC = 120
CHECK_INTERVAL_SEC = 10
RESTART_COOLDOWN_SEC = 300


def parse_val(raw: str) -> str:
    val = raw.strip()
    if len(val) >= 2 and val[0] == '"' and val[-1] == '"':
        return val[1:-1]
    if len(val) >= 2 and val[0] == "'" and val[-1] == "'":
        return val[1:-1]
    return val


def load_config() -> dict:
    return load_runtime_config()


def send_message(token: str, chat_id: str, text: str) -> None:
    if not token or not chat_id:
        return

    result = post_form_with_retry(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data={"chat_id": chat_id, "text": text},
        timeout=(5, 12),
        max_retries=2,
        backoff_base_sec=1.0,
    )
    if not result.ok:
        print(
            "[Watcher] notify failed "
            f"type={result.error_type} status={result.status_code} "
            f"attempts={result.attempts} err={result.error}"
        )


def list_bot_pids() -> list[str]:
    check = subprocess.run(
        ["pgrep", "-f", "tg_bot.py"],
        capture_output=True,
        text=True,
    )
    if check.returncode != 0:
        return []
    return [x.strip() for x in check.stdout.splitlines() if x.strip()]


def kill_bot_processes() -> tuple[int, int]:
    result = subprocess.run(
        ["pkill", "-9", "-f", "tg_bot.py"],
        capture_output=True,
        text=True,
    )
    time.sleep(1)
    remaining = len(list_bot_pids())
    return result.returncode, remaining


def heartbeat_age_sec() -> float:
    if not HEARTBEAT_FILE.exists():
        return 10**9
    return max(0.0, time.time() - HEARTBEAT_FILE.stat().st_mtime)


def mark_force_restart(reason: str) -> None:
    payload = f"{datetime.datetime.now().isoformat()}|source=watcher|reason={reason}\n"
    FORCE_RESTART_FILE.write_text(payload, encoding="utf-8")


def main() -> None:
    cfg = load_config()
    token = cfg.get("TG_BOT_TOKEN", "")
    admin_chat_id = str(cfg.get("TG_CHAT_ID", "")).strip()

    print(
        f"[Watcher] started. mode=heartbeat_guard "
        f"stale={HEARTBEAT_STALE_SEC}s interval={CHECK_INTERVAL_SEC}s"
    )
    last_restart_ts = 0.0
    # Startup grace: the heartbeat file lives in the persistent workspace,
    # so after a VM replacement its mtime predates the fresh tg_bot start.
    # Without a grace period the watcher kills the just-started bot and
    # sends a false alert on every VM replacement (~every 30 min).
    started_ts = time.time()

    while True:
        try:
            pids = list_bot_pids()
            if not pids:
                time.sleep(CHECK_INTERVAL_SEC)
                continue

            age = heartbeat_age_sec()
            now = time.time()
            if (
                age > HEARTBEAT_STALE_SEC
                and (now - started_ts) > HEARTBEAT_STALE_SEC
                and (now - last_restart_ts) > RESTART_COOLDOWN_SEC
            ):
                mark_force_restart("heartbeat_stale")
                msg = f"🚨 [Watcher] 检测到 tg_bot 心跳超时({int(age)}s)，开始强制重启。"
                print(msg)
                send_message(token, admin_chat_id, msg)

                rc, remaining = kill_bot_processes()
                last_restart_ts = now

                if remaining == 0:
                    ok_msg = f"✅ [Watcher] 清理完成 (pkill_rc={rc})，等待 systemd（或 keep_alive 兜底）拉起。"
                    print(ok_msg)
                    send_message(token, admin_chat_id, ok_msg)
                else:
                    warn_msg = f"⚠️ [Watcher] 清理后仍有 {remaining} 个 tg_bot 进程 (pkill_rc={rc})。"
                    print(warn_msg)
                    send_message(token, admin_chat_id, warn_msg)

            time.sleep(CHECK_INTERVAL_SEC)
        except Exception as e:
            print(f"[Watcher] guard error: {e}")
            time.sleep(min(60, CHECK_INTERVAL_SEC * 2))


if __name__ == "__main__":
    main()
