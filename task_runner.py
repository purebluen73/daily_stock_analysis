#!/usr/bin/env python3
"""
Unified Task Runner — single entry point for all cron-driven tasks.

Usage:
    python3 task_runner.py <task_name> [--force] [-- extra_args...]

Responsibilities:
    1. Trading day guard (centralized, modules don't need to know)
    2. Task dispatch via TASK_REGISTRY
    3. Unified exit code semantics (0=ok, 1=error, 2=calendar unsupported)
    4. Structured logging (no sensitive args leaked)

Modules are invoked via subprocess so they remain independent executables
with their own CLI interfaces. This runner is a transparent wrapper.
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import subprocess
import sys
from pathlib import Path

BASE_DIR = Path("/opt/daily_stock_analysis")
PY_BIN_DEFAULT = BASE_DIR / "venv" / "bin" / "python3"
PY_BIN_MQ310 = BASE_DIR / "venv_mq310" / "bin" / "python"

# ---------------------------------------------------------------------------
# Task Registry — declare-once, single source of truth for all cron tasks.
#
#   requires_trading_day:  True = skip on non-trading days
#   script:                Path relative to BASE_DIR
#   default_args:          Always appended (module's own CLI args)
#   env_overrides:         Extra env vars for this task
#   py_bin:                Override Python binary (default: PY_BIN_DEFAULT)
#   pre_steps:             List of {script, args, timeout_sec, fail_fatal}
#                          Run before main script; fail_fatal=False means
#                          failure is logged but does not abort main task.
#   default_args_from_env: List of (flag, env_key, default) tuples.
#                          Appended after default_args; mirrors ${VAR:-default}.
# ---------------------------------------------------------------------------
TASK_REGISTRY: dict[str, dict] = {
    "evening_stock_analysis": {
        "requires_trading_day": True,
        "allow_force": False,
        "script": "main_fusion.py",
        "default_args": ["--mode", "evening_review"],
        "pre_steps": [
            {
                "script": "evening_stock_feed.py",
                "args": [],
                "fail_fatal": True,
            },
        ],
    },
    "evening_stock_analysis_manual": {
        "requires_trading_day": False,
        "allow_force": False,
        "script": "main_fusion.py",
        "default_args": ["--mode", "evening_review"],
        "pre_steps": [
            {
                "script": "evening_stock_feed.py",
                "args": [],
                "fail_fatal": True,
            },
        ],
    },
    "watchlist_fusion_manual": {
        "requires_trading_day": False,
        "allow_force": False,
        "script": "main_fusion.py",
        "default_args": ["--mode", "watchlist"],
    },
    "single_stock_analysis_manual": {
        "requires_trading_day": False,
        "allow_force": False,
        "script": "single_stock_analysis.py",
        "default_args": [],
    },
    "evolution_daemon": {
        "requires_trading_day": True,
        "allow_force": False,
        "script": "evolution_daemon.py",
        "default_args": [],
    },
    "evening_review": {
        "requires_trading_day": True,
        "allow_force": False,
        "script": "evening_review.py",
        # --quality-gate-mode mirrors EVENING_QUALITY_GATE_MODE env var (default A).
        # Read from env at runtime so ops can override without touching this file.
        "default_args_from_env": [
            ("--quality-gate-mode", "EVENING_QUALITY_GATE_MODE", "A"),
        ],
        "default_args": [],
    },
    "review_boost": {
        "requires_trading_day": True,
        "allow_force": False,
        "script": "review_boost.py",
        "default_args": [],
    },
    "self_reflection": {
        "requires_trading_day": True,
        "allow_force": False,
        "script": "self_reflection.py",
        "default_args": [],
        # Mirror run_reflection.sh: enrich MQ data first (venv/bin/python3, same as wrapper),
        # then run self_reflection. enrich failure is non-fatal.
        "pre_steps": [
            {
                "script": "mq_sync.py",
                "args": ["enrich"],
                # No py_bin override — uses venv/bin/python3, matching run_reflection.sh.
                "timeout_sec": 1800,
                "fail_fatal": False,
            },
        ],
    },
    "quant_herd": {
        "requires_trading_day": True,
        "allow_force": False,
        "script": "scripts/quant_herd_daily.py",
        "default_args": [],
        "env_overrides": {"PYTHONPATH": "/opt/daily_stock_analysis"},
    },
    "mq_sync": {
        "requires_trading_day": True,
        "allow_force": False,
        "script": "mq_sync.py",
        "default_args": ["pull"],
        "py_bin": PY_BIN_MQ310,
    },
    "mq_data_push": {
        "requires_trading_day": True,
        "allow_force": False,
        # Actual script on VPS is mq_data_report.py (not mq_data_push.py).
        "script": "mq_data_report.py",
        "default_args": [],
    },
}


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [task_runner] %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("task_runner")


def trading_day_check(task_name: str, task_cfg: dict, force: bool) -> int | None:
    """Return exit code if should skip, or None to proceed."""
    from core.trading_calendar import is_cn_trading_day, is_supported_year, supported_years, MARKET_TZ

    today = dt.datetime.now(MARKET_TZ).date()

    if is_cn_trading_day(today):
        return None

    if force:
        if not sys.stdin.isatty():
            logger.warning("[%s] --force ignored (not a TTY).", task_name)
        elif not task_cfg.get("allow_force", False):
            logger.error("[%s] --force rejected by policy on non-trading day (%s).", task_name, today)
            return 1
        else:
            logger.info("[%s] --force active (TTY). Proceeding on %s.", task_name, today)
            return None

    if today.weekday() < 5 and not is_supported_year(today.year):
        logger.error(
            "[%s] Calendar year %d unsupported (known: %s). Update core/trading_calendar.py.",
            task_name, today.year, supported_years(),
        )
        return 2

    logger.info("[%s] Non-trading day (%s). Skipping.", task_name, today)
    return 0


def resolve_py_bin(py_bin_override) -> Path:
    """Return py_bin_override if it exists, else fall back to default."""
    if py_bin_override is not None:
        p = Path(py_bin_override)
        if p.exists():
            return p
        logger.warning("Preferred python %s not found, falling back to default.", p)
    return PY_BIN_DEFAULT


def run_pre_steps(task_name: str, pre_steps: list[dict], env: dict) -> bool:
    """Run pre_steps in order. Returns True if all non-fatal steps passed."""
    for step in pre_steps:
        script = BASE_DIR / step["script"]
        py_bin = resolve_py_bin(step.get("py_bin"))
        cmd = [str(py_bin), str(script)] + step.get("args", [])
        timeout_sec = step.get("timeout_sec", 1800)
        fail_fatal = step.get("fail_fatal", False)
        logger.info("[%s] pre_step: %s", task_name, script.name)
        try:
            result = subprocess.run(cmd, cwd=str(BASE_DIR), env=env, timeout=timeout_sec)
            rc = result.returncode
        except subprocess.TimeoutExpired:
            rc = 124
        if rc != 0:
            logger.warning("[%s] pre_step %s exited rc=%d.", task_name, script.name, rc)
            if fail_fatal:
                return False
    return True


def build_default_args(task_cfg: dict) -> list[str]:
    """Merge static default_args with env-driven default_args_from_env."""
    args = list(task_cfg.get("default_args", []))
    for flag, env_key, default in task_cfg.get("default_args_from_env", []):
        # Mirror shell ${VAR:-default}: treat unset OR empty string as default.
        val = os.environ.get(env_key, "") or default
        args += [flag, val]
    return args


def run_task(task_name: str, task_cfg: dict, extra_args: list[str]) -> int:
    """Invoke the task's Python script via subprocess."""
    script = BASE_DIR / task_cfg["script"]
    if not script.exists():
        logger.error("[%s] Script not found: %s", task_name, script)
        return 1

    py_bin = resolve_py_bin(task_cfg.get("py_bin"))
    env = os.environ.copy()
    env.update(task_cfg.get("env_overrides", {}))

    # Run pre_steps (e.g. mq_sync enrich before self_reflection).
    pre_steps = task_cfg.get("pre_steps", [])
    if pre_steps:
        ok = run_pre_steps(task_name, pre_steps, env)
        if not ok:
            logger.error("[%s] Fatal pre_step failed. Aborting.", task_name)
            return 1

    default_args = build_default_args(task_cfg)
    cmd = [str(py_bin), str(script)] + default_args + extra_args
    # Log task name and arg count only — never log arg values (may contain tokens).
    logger.info("[%s] Executing %s with %d arg(s).", task_name, script.name, len(extra_args))

    result = subprocess.run(cmd, cwd=str(BASE_DIR), env=env)
    logger.info("[%s] Exited with code %d.", task_name, result.returncode)
    return result.returncode


def main() -> int:
    # Use parse_known_args so extra module args (like --source auto-1600) pass through.
    parser = argparse.ArgumentParser(
        description="Unified task runner for daily_stock_analysis cron jobs.",
        usage="task_runner.py <task_name> [--force] [extra_args...]",
    )
    parser.add_argument("task_name", choices=sorted(TASK_REGISTRY.keys()),
                        help="Registered task name.")
    parser.add_argument("--force", action="store_true",
                        help="Bypass trading day guard (TTY only).")
    args, extra_args = parser.parse_known_args()

    task_cfg = TASK_REGISTRY[args.task_name]

    # --- Centralized trading day guard ---
    if task_cfg.get("requires_trading_day", False):
        skip_rc = trading_day_check(args.task_name, task_cfg, force=args.force)
        if skip_rc is not None:
            return skip_rc

    return run_task(args.task_name, task_cfg, extra_args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        logger.exception("task_runner crashed")
        sys.exit(1)
