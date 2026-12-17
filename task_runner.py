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
import json
import logging
import os
import subprocess
import sys
import time
from pathlib import Path

BASE_DIR = Path(os.environ.get("STOCK_BASE_DIR") or Path(__file__).resolve().parent).resolve()
_PROJECT_PYTHON = BASE_DIR / "venv" / "bin" / "python3"
PY_BIN_DEFAULT = Path(sys.executable)
if not os.environ.get("PYTHON") and os.access(_PROJECT_PYTHON, os.X_OK):
    PY_BIN_DEFAULT = _PROJECT_PYTHON
PY_BIN_MQ310 = BASE_DIR / "venv_mq310" / "bin" / "python"

# ---------------------------------------------------------------------------
# Task Registry — declare-once, single source of truth for all cron tasks.
#
#   requires_trading_day:  True = skip on non-trading days
#   script:                Path relative to BASE_DIR
#   default_args:          Always appended (module's own CLI args)
#   env_overrides:         Extra env vars for this task
#   py_bin:                Override Python binary (default: PY_BIN_DEFAULT)
#   pre_steps:             List of {script, args, timeout_sec, timeout_env_key, fail_fatal}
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
        "default_args": [
            "--mode", "evening_review",
            "--source-file", "evening_review_stocks.json",
        ],
        "max_attempts": 2,
        "retry_delay_sec": 30,
        "post_run_check": "evening_stock_report",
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
        "default_args": ["--mode", "evening_review", "--source-file", "evening_review_stocks.json"],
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
        "max_attempts": 2,
        "retry_delay_sec": 60,
        "post_run_check": "evening_review_report",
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
        "max_attempts": 2,
        "retry_delay_sec": 30,
        "post_run_check": "review_boost_report",
        "default_args": [],
    },
    "self_reflection": {
        "requires_trading_day": True,
        "allow_force": False,
        "script": "self_reflection.py",
        "default_args": [],
        "max_attempts": 2,
        "retry_delay_sec": 30,
        "post_run_check": "training_report",
        "pre_steps": [
            {
                "script": "mq_sync.py",
                "args": ["enrich"],
                "timeout_sec": 1800,
                "timeout_env_key": "MQ_ENRICH_TIMEOUT_SEC",
                "fail_fatal": False,
            },
        ],
    },
    "quant_herd": {
        "requires_trading_day": False,  # The entry point also serves dated signals outside trading hours.
        "allow_force": False,
        "script": "scripts/quant_herd_daily.py",
        "default_args": [],
        "env_overrides": {"PYTHONPATH": str(BASE_DIR)},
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
        "max_attempts": 2,
        "retry_delay_sec": 30,
        "post_run_check": "mq_data_report",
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
    """Run pre-steps in order and stop on a failure marked fatal."""
    for step in pre_steps:
        script = BASE_DIR / step["script"]
        py_bin = resolve_py_bin(step.get("py_bin"))
        cmd = [str(py_bin), str(script)] + step.get("args", [])
        timeout_sec = step.get("timeout_sec", 1800)
        if timeout_key := step.get("timeout_env_key"):
            try:
                override = int(env.get(timeout_key, ""))
            except (TypeError, ValueError):
                override = 0
            if override > 0:
                timeout_sec = override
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


def _arg_value(args: list[str], flag: str) -> str:
    prefix = f"{flag}="
    value = ""
    for idx, arg in enumerate(args):
        if arg == flag and idx + 1 < len(args):
            value = args[idx + 1]
        elif arg.startswith(prefix):
            value = arg[len(prefix):]
    return value


def _expected_market_date(extra_args: list[str]) -> str:
    from core.trading_calendar import MARKET_TZ

    override = _arg_value(extra_args, "--date").strip()
    if override:
        return override
    return dt.datetime.now(MARKET_TZ).strftime("%Y-%m-%d")


def _analysis_report_name(trade_date: str) -> str:
    day = dt.date.fromisoformat(trade_date)
    return f"{day.month}月{day.day}日分析.md"


def _load_json(path: Path) -> dict:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise RuntimeError(f"{path} is not readable JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise RuntimeError(f"{path} is not a JSON object")
    return data


def check_evening_review_report(extra_args: list[str]) -> tuple[bool, str]:
    trade_date = _expected_market_date(extra_args)
    json_path = BASE_DIR / "reports" / "evening_review" / f"{trade_date}.json"
    md_path = BASE_DIR / "reports" / "evening_review" / f"evening_review_{trade_date}.md"

    if not json_path.exists():
        return False, f"missing {json_path}"
    payload = _load_json(json_path)
    actual_date = str(payload.get("date") or "").strip()
    if actual_date != trade_date:
        return False, f"{json_path} date={actual_date!r}, expected={trade_date!r}"
    if not md_path.exists():
        return False, f"missing {md_path}"
    if md_path.stat().st_size < 200:
        return False, f"{md_path} too small ({md_path.stat().st_size} bytes)"
    return True, f"verified evening_review artifacts for {trade_date}"


def check_evening_stock_report(extra_args: list[str]) -> tuple[bool, str]:
    from core import report_pit
    from core.report_delivery import validated_card_count
    from core.report_scope import read_report_json, report_codes

    source_file_arg = _arg_value(extra_args, "--source-file").strip() or "evening_review_stocks.json"
    source_path = Path(source_file_arg)
    if not source_path.is_absolute():
        source_path = BASE_DIR / source_path
    if not source_path.exists():
        return False, f"missing {source_path}"

    source_payload = read_report_json(source_path)
    now = report_pit.market_now()
    requested_day = _arg_value(extra_args, "--report-date").strip() or _arg_value(extra_args, "--date").strip()
    expected_day = report_pit.parse_report_day(requested_day) if requested_day else now.date()
    day = report_pit.source_day(source_payload)
    if day is None or day != expected_day:
        return False, f"{source_path} source_date={day!s}, expected={expected_day!s}"
    if report_pit.evening_report_available_at(source_payload, report_pit.PITCutoff(now, day)) is None:
        return False, f"{source_path} is unavailable at the report cutoff"

    codes = report_codes(source_payload)
    if not codes:
        return False, f"{source_path} has no valid stock scope"

    trade_date = day.isoformat()
    report_path = BASE_DIR / _analysis_report_name(trade_date)
    if not report_path.exists():
        return False, f"missing {report_path}"
    if report_path.stat().st_size < 500:
        return False, f"{report_path} too small ({report_path.stat().st_size} bytes)"

    if validated_card_count(report_path.read_bytes(), day, codes, single=False) != len(codes):
        return False, f"{report_path} does not cover the requested stock scope"

    strategy_context = BASE_DIR / "data" / "report_strategy_context.json"
    if strategy_context.exists():
        context = read_report_json(strategy_context)
        latest = context.get("latest") if isinstance(context, dict) else None
        latest_entry = latest.get("evening_stock") if isinstance(latest, dict) else None
        if not isinstance(latest_entry, dict):
            return False, f"{strategy_context} latest evening_stock is missing"
        latest_date = report_pit.parse_report_day(latest_entry.get("trade_date"))
        if latest_date != day or report_pit.validate_pit(
            latest_entry.get("generated_at"), report_pit.PITCutoff(now)
        ) is None:
            return False, f"{strategy_context} latest evening_stock has invalid date or generation time"
        status = str(latest_entry.get("status") or "").strip()
        if status != "valid":
            return False, f"{strategy_context} latest evening_stock status={status!r}"
        stocks = latest_entry.get("stocks")
        recorded = report_codes(list(stocks)) if isinstance(stocks, dict) else None
        if not recorded or set(recorded) != set(codes):
            return False, f"{strategy_context} does not cover the requested stock scope"

    return True, f"verified evening_stock_analysis artifacts for {trade_date}, codes={len(codes)}"


def check_review_boost_report(extra_args: list[str]) -> tuple[bool, str]:
    trade_date = _expected_market_date(extra_args)
    json_path = BASE_DIR / "reports" / "review_boost" / f"{trade_date}.json"
    md_path = BASE_DIR / "reports" / "review_boost" / f"review_boost_{trade_date}.md"

    if not json_path.exists():
        return False, f"missing {json_path}"
    payload = _load_json(json_path)
    actual_date = str(payload.get("date") or payload.get("target_date") or "").strip()
    if actual_date and actual_date != trade_date:
        return False, f"{json_path} date={actual_date!r}, expected={trade_date!r}"
    if not md_path.exists():
        return False, f"missing {md_path}"
    if md_path.stat().st_size < 200:
        return False, f"{md_path} too small ({md_path.stat().st_size} bytes)"
    return True, f"verified review_boost artifacts for {trade_date}"


def check_training_report(extra_args: list[str]) -> tuple[bool, str]:
    trade_date = _expected_market_date(extra_args)
    md_path = BASE_DIR / "reports" / "training_report" / f"training_report_{trade_date}.md"
    if not md_path.exists():
        return False, f"missing {md_path}"
    if md_path.stat().st_size < 50:
        return False, f"{md_path} too small ({md_path.stat().st_size} bytes)"
    return True, f"verified training_report artifact for {trade_date}"


def check_mq_data_report(extra_args: list[str]) -> tuple[bool, str]:
    trade_date = _expected_market_date(extra_args)
    compact_date = trade_date.replace("-", "")
    report_dir = BASE_DIR / "reports" / "mq_data"
    matches = sorted(report_dir.glob(f"mq_data_report_{compact_date}_*.md"))
    if not matches:
        return False, f"missing mq_data_report for {trade_date} in {report_dir}"
    latest = matches[-1]
    if latest.stat().st_size < 100:
        return False, f"{latest} too small ({latest.stat().st_size} bytes)"
    return True, f"verified mq_data report artifact for {trade_date}: {latest.name}"


POST_RUN_CHECKS = {
    "evening_review_report": check_evening_review_report,
    "evening_stock_report": check_evening_stock_report,
    "mq_data_report": check_mq_data_report,
    "review_boost_report": check_review_boost_report,
    "training_report": check_training_report,
}


def run_task_once(task_name: str, task_cfg: dict, extra_args: list[str]) -> int:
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


def run_post_check(task_name: str, task_cfg: dict, extra_args: list[str]) -> tuple[bool, str]:
    check_name = task_cfg.get("post_run_check", "")
    if not check_name:
        return True, "no post-run check configured"
    checker = POST_RUN_CHECKS.get(check_name)
    if checker is None:
        return False, f"unknown post-run check {check_name!r}"
    try:
        return checker(extra_args)
    except Exception as exc:
        return False, str(exc)


def run_task(task_name: str, task_cfg: dict, extra_args: list[str]) -> int:
    max_attempts = max(1, int(task_cfg.get("max_attempts", 1) or 1))
    retry_delay_sec = max(0, int(task_cfg.get("retry_delay_sec", 0) or 0))
    last_rc = 1

    for attempt in range(1, max_attempts + 1):
        if max_attempts > 1:
            logger.info("[%s] Attempt %d/%d started.", task_name, attempt, max_attempts)

        rc = run_task_once(task_name, task_cfg, extra_args)
        last_rc = rc
        check_ok, check_msg = run_post_check(task_name, task_cfg, extra_args)
        if rc == 0 and check_ok:
            logger.info("[%s] Post-run check passed: %s", task_name, check_msg)
            return 0

        if rc == 0:
            last_rc = 1
            logger.error("[%s] Post-run check failed after rc=0: %s", task_name, check_msg)
        else:
            logger.error("[%s] Attempt %d/%d failed rc=%d; post_check=%s", task_name, attempt, max_attempts, rc, check_msg)

        if attempt < max_attempts:
            logger.warning("[%s] Retrying after %ss.", task_name, retry_delay_sec)
            time.sleep(retry_delay_sec)

    return last_rc


def main() -> int:
    # Use parse_known_args so extra module args (like --source auto-1600) pass through.
    parser = argparse.ArgumentParser(
        description="Unified task runner for daily_stock_analysis cron jobs.",
        usage="task_runner.py <task_name> [--force] [extra_args...]",
        allow_abbrev=False,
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
