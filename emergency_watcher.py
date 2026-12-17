#!/usr/bin/env python3
"""Recover this installation's Telegram bot when its local heartbeat stalls."""

import datetime
import math
import os
import re
import signal
import subprocess
import time
from pathlib import Path

from core.config_loader import load_runtime_config

BASE_DIR = Path(os.getenv("STOCK_BASE_DIR") or Path(__file__).parent).expanduser().resolve()
HEARTBEAT_FILE = BASE_DIR / ".heartbeat"
FORCE_RESTART_FILE = BASE_DIR / ".force_restart"
BOT_SCRIPT = Path(__file__).resolve().with_name("tg_bot.py")

HEARTBEAT_STALE_SEC = 120
STARTUP_GRACE_SEC = HEARTBEAT_STALE_SEC
CHECK_INTERVAL_SEC = 10
RESTART_COOLDOWN_SEC = 300
PYTHON_NAME = re.compile(r"python(?:[0-9]+(?:\.[0-9]+)*)?", re.IGNORECASE)
BOT_COMMAND = re.compile(rf"(?:/.*?/)?{PYTHON_NAME.pattern}\s+(?P<script>/.*)", re.IGNORECASE)


def heartbeat_age_sec() -> float:
    try:
        mtime = HEARTBEAT_FILE.stat().st_mtime
    except FileNotFoundError:
        return math.inf
    return max(0.0, time.time() - mtime)


def should_restart(age: float, observed_for: float, since_restart: float) -> bool:
    # A persistent heartbeat may predate a fresh bot process after VM replacement.
    return age > HEARTBEAT_STALE_SEC and observed_for > STARTUP_GRACE_SEC and since_restart > RESTART_COOLDOWN_SEC


def list_bot_pids() -> set[int]:
    result = subprocess.run(
        ["ps", "-axww", "-o", "pid=,ucomm=,args="], capture_output=True, text=True, check=True, timeout=5,
    )
    pids = set()
    for line in result.stdout.splitlines():
        fields = line.split(maxsplit=2)
        if len(fields) != 3:
            continue
        pid, name, command = fields
        if not pid.isdecimal() or int(pid) < 2 or not PYTHON_NAME.fullmatch(name):
            continue
        # systemd and keep_alive both invoke the script by absolute path.
        matched = BOT_COMMAND.fullmatch(command)
        if matched:
            try:
                script_path = Path(matched["script"]).resolve()
            except (OSError, RuntimeError):
                continue
            if script_path == BOT_SCRIPT:
                pids.add(int(pid))
    return pids


def _notify(config, text):
    token = config.get("TG_BOT_TOKEN")
    chat_id = str(config.get("TG_CHAT_ID") or "").strip()
    if not token or not chat_id:
        return
    try:
        from core.http_client import post_form_with_retry

        result = post_form_with_retry(
            f"https://api.telegram.org/bot{token}/sendMessage", data={"chat_id": chat_id, "text": text},
            timeout=(5, 12), max_retries=2, backoff_base_sec=1.0, respect_retry_after=False,
        )
        if not result.ok:
            print(f"[Watcher] notify failed type={result.error_type} status={result.status_code}", flush=True)
    except Exception as exc:
        print(f"[Watcher] notify failed: {exc}", flush=True)


def _recover(pids, age, config):
    payload = f"{datetime.datetime.now().isoformat()}|source=watcher|reason=heartbeat_stale\n"
    FORCE_RESTART_FILE.write_text(payload, encoding="utf-8")
    signaled = failed = 0
    for pid in sorted(pids):
        try:
            os.kill(pid, signal.SIGKILL)
            signaled += 1
        except ProcessLookupError:
            continue
        except OSError as exc:
            failed += 1
            print(f"[Watcher] could not stop pid={pid}: {exc}", flush=True)
    age_text = f"{int(age)}s" if math.isfinite(age) else "文件缺失"
    message = f"🚨 [Watcher] tg_bot 心跳超时（{age_text}），已发出停止信号 {signaled} 个，失败 {failed} 个。"
    print(message, flush=True)
    _notify(config, message)


def watch() -> None:
    config = load_runtime_config()
    print(f"[Watcher] started. stale={HEARTBEAT_STALE_SEC}s grace={STARTUP_GRACE_SEC}s", flush=True)
    last_attempt = -math.inf
    first_seen = {}
    while True:
        delay = CHECK_INTERVAL_SEC
        try:
            pids = list_bot_pids()
            now = time.monotonic()
            first_seen = {pid: first_seen.get(pid, now) for pid in pids}
            if pids:
                age = heartbeat_age_sec()
                if (
                    should_restart(age, now - max(first_seen.values()), now - last_attempt)
                    and pids == list_bot_pids()
                    and heartbeat_age_sec() > HEARTBEAT_STALE_SEC
                ):
                    last_attempt = now
                    _recover(pids, age, config)
        except Exception as exc:
            print(f"[Watcher] guard error: {exc}", flush=True)
            delay *= 2
        time.sleep(delay)


def main() -> None:
    def request_stop(_signum, _frame):
        raise SystemExit(0)

    previous = signal.signal(signal.SIGTERM, request_stop)
    try:
        watch()
    except KeyboardInterrupt:
        pass
    finally:
        signal.signal(signal.SIGTERM, previous)


if __name__ == "__main__":
    main()
