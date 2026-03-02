#!/usr/bin/env python3
"""
紧急控制器（独立于 tg_bot.py）
- 专职监听 /kill
- 收到 /kill 后强制结束 tg_bot.py，并写入 .force_restart 让 keep_alive 兜底拉起
- 使用 watcher_offset.json 防重复处理
"""

import datetime
import subprocess
import time
from pathlib import Path

import requests

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.toml"
OFFSET_FILE = BASE_DIR / "watcher_offset.json"
FORCE_RESTART_FILE = BASE_DIR / ".force_restart"


def parse_val(raw: str) -> str:
    val = raw.strip()
    if len(val) >= 2 and val[0] == '"' and val[-1] == '"':
        return val[1:-1]
    if len(val) >= 2 and val[0] == "'" and val[-1] == "'":
        return val[1:-1]
    return val


def load_config() -> dict:
    cfg = {}
    if not CONFIG_PATH.exists():
        return cfg
    for line in CONFIG_PATH.read_text(encoding="utf-8", errors="ignore").splitlines():
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        cfg[k.strip()] = parse_val(v)
    return cfg


def load_offset() -> int:
    if OFFSET_FILE.exists():
        try:
            return int(OFFSET_FILE.read_text(encoding="utf-8").strip())
        except Exception:
            return 0
    return 0


def save_offset(offset: int) -> None:
    OFFSET_FILE.write_text(str(offset), encoding="utf-8")


def send_message(api_base: str, chat_id: str, text: str) -> None:
    try:
        requests.post(
            f"{api_base}/sendMessage",
            data={"chat_id": chat_id, "text": text},
            timeout=10,
        )
    except Exception:
        pass


def kill_bot_processes() -> tuple[int, int]:
    result = subprocess.run(
        ["pkill", "-9", "-f", "tg_bot.py"],
        capture_output=True,
        text=True,
    )
    time.sleep(1)
    check = subprocess.run(
        ["pgrep", "-f", "tg_bot.py"],
        capture_output=True,
        text=True,
    )
    remaining = 0
    if check.returncode == 0 and check.stdout.strip():
        remaining = len([x for x in check.stdout.strip().splitlines() if x.strip()])
    return result.returncode, remaining


def mark_force_restart() -> None:
    payload = f"{datetime.datetime.now().isoformat()}|source=watcher|reason=telegram_kill\n"
    FORCE_RESTART_FILE.write_text(payload, encoding="utf-8")


def main() -> None:
    cfg = load_config()
    token = cfg.get("TG_BOT_TOKEN", "")
    admin_chat_id = str(cfg.get("TG_CHAT_ID", "")).strip()
    if not token or not admin_chat_id:
        print("[Watcher] missing TG_BOT_TOKEN or TG_CHAT_ID in config.toml")
        return

    api_base = f"https://api.telegram.org/bot{token}"
    offset = load_offset()
    err_count = 0

    print(f"[Watcher] started. offset={offset}")

    while True:
        try:
            resp = requests.get(
                f"{api_base}/getUpdates",
                params={"offset": offset, "timeout": 25},
                timeout=35,
            )
            data = resp.json()
            if not data.get("ok"):
                raise RuntimeError(f"telegram getUpdates not ok: {data}")

            updates = data.get("result", [])
            if updates:
                for update in updates:
                    offset = update.get("update_id", offset) + 1
                    save_offset(offset)

                    msg = update.get("message", {})
                    text = (msg.get("text") or "").strip().lower()
                    chat_id = str(msg.get("chat", {}).get("id", "")).strip()

                    if text == "/kill":
                        if chat_id != admin_chat_id:
                            send_message(api_base, chat_id, "⛔ 权限不足")
                            continue

                        mark_force_restart()
                        send_message(api_base, admin_chat_id, "🚨 收到 /kill，开始强制清理 tg_bot 进程")
                        rc, remaining = kill_bot_processes()

                        if remaining == 0:
                            send_message(
                                api_base,
                                admin_chat_id,
                                f"✅ 清理完成 (pkill_rc={rc})，守护脚本将在 1 分钟内拉起。",
                            )
                        else:
                            send_message(
                                api_base,
                                admin_chat_id,
                                f"⚠️ 清理后仍有 {remaining} 个 tg_bot 相关进程 (pkill_rc={rc})，请稍后复查。",
                            )

            err_count = 0
        except Exception as e:
            err_count += 1
            if err_count <= 3 or err_count % 12 == 0:
                print(f"[Watcher] poll error x{err_count}: {e}")
            sleep_s = min(60, 2 ** min(err_count, 6))
            time.sleep(sleep_s)


if __name__ == "__main__":
    main()
