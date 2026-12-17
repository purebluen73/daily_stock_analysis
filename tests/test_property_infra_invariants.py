import datetime as dt
import json
import random
import tempfile
import tomllib
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import task_runner
from core import config_loader
from core.llm_runtime import llm_completion_options
from core.mq_signal_handler import _cfg_bool
from core.report_context_store import SGT, get_report_context_for_stock
from core.trading_calendar import MARKET_TZ


_CASES = 128
_SAFE = {"MQ_ENABLED": False, "MQ_DRY_RUN": True, "HERD_MQ_AUTO_TRADE": False}
_ARTIFACT_CHECKS = {
    "evening_stock_analysis": "evening_stock_report",
    "evening_review": "evening_review_report",
    "review_boost": "review_boost_report",
    "self_reflection": "training_report",
    "mq_data_push": "mq_data_report",
}
_TASKS_WITHOUT_RUNNER_DATE_GUARD = {
    "evening_stock_analysis_manual", "watchlist_fusion_manual", "single_stock_analysis_manual",
    "quant_herd",
}


class InfraInvariants(unittest.TestCase):
    def test_kv_inline_comments_preserve_dry_run_and_quoted_hashes(self):
        rng = random.Random(6806)
        literal = config_loader._parse_kv_lines("MQ_DRY_RUN = true # keep dry run on")
        self.assertEqual(literal, {"MQ_DRY_RUN": "true"})
        self.assertTrue(_cfg_bool(literal, "MQ_DRY_RUN", True))

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (
                mock.patch.object(config_loader, "BASE_DIR", root),
                mock.patch.object(config_loader, "tomllib", None),
                mock.patch.dict("os.environ", {}, clear=True),
            ):
                for case in range(_CASES):
                    with self.subTest(case=case):
                        token = rng.choice(("true", "1", "yes", "on"))
                        gap = rng.choice(("", " ", "  ", "\t"))
                        quote = rng.choice(('"', "'"))
                        inner_quote = "'" if quote == '"' else '"'
                        secret = f"left#{case}={inner_quote}right"
                        lines = f"MQ_DRY_RUN = {token}{gap}# keep # comment\n"
                        lines += f"MQ_TOKEN={quote}{secret}{quote}{gap}# outside quote\n"
                        if quote == '"':
                            lines += r'GMAIL_PASS="left\"#right" # outside quote' + "\n"
                        (root / "config.toml").write_text(lines, encoding="utf-8")

                        parsed = config_loader._parse_kv_lines(lines)
                        self.assertEqual(parsed["MQ_DRY_RUN"], token)
                        self.assertEqual(parsed["MQ_TOKEN"], secret)
                        if quote == '"':
                            self.assertEqual(parsed["GMAIL_PASS"], r'left\"#right')
                        self.assertTrue(_cfg_bool(parsed, "MQ_DRY_RUN", True))
                        self.assertIs(config_loader.load_runtime_config()["MQ_DRY_RUN"], True)

    def test_process_env_can_supply_runtime_keys_without_config_files(self):
        defaults_path = Path(__file__).resolve().parents[1] / "config" / "default.toml"
        defaults = tomllib.loads(defaults_path.read_text(encoding="utf-8"))
        for key, expected in _SAFE.items():
            self.assertEqual(defaults[key], str(expected).lower(), key)

        rng = random.Random(6807)
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(config_loader, "BASE_DIR", Path(directory)):
                for case in range(_CASES):
                    auto_trade, report_context = rng.choice(("true", "false")), rng.choice(("true", "false"))
                    settings = {
                        "HERD_MQ_AUTO_TRADE": auto_trade,
                        "ENABLE_REPORT_CONTEXT_FOR_INTRADAY": report_context,
                        "EVOLUTION_LLM_MODEL": f"process-model-{case}",
                        "MQ_GMTRADE_PYTHON": f"process-python-{case}",
                        "BREAKOUT_CONFIRM_MINUTES": str(case + 1),
                        "UNRELATED_SECRET": "unrelated",
                    }
                    with self.subTest(case=case), mock.patch.dict("os.environ", settings, clear=True):
                        cfg = config_loader.load_runtime_config()
                        self.assertIs(cfg["HERD_MQ_AUTO_TRADE"], auto_trade == "true")
                        self.assertIs(cfg["ENABLE_REPORT_CONTEXT_FOR_INTRADAY"], report_context == "true")
                        self.assertIs(cfg["MQ_ENABLED"], False)
                        self.assertIs(cfg["MQ_DRY_RUN"], True)
                        for key in ("EVOLUTION_LLM_MODEL", "MQ_GMTRADE_PYTHON", "BREAKOUT_CONFIRM_MINUTES"):
                            self.assertEqual(cfg[key], settings[key])
                        self.assertNotIn("UNRELATED_SECRET", cfg)

    def test_config_precedence_and_fail_closed_defaults(self):
        rng = random.Random(6801)
        boolean_inputs = {"true": True, "yes": True, "false": False, "0": False}
        choices = (*boolean_inputs, "", "invalid", None, None, None)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "config").mkdir()
            layers = ("config/default.toml", "config.toml", ".env", "config/property.toml", "process")
            with mock.patch.object(config_loader, "BASE_DIR", root):
                for case in range(_CASES):
                    with self.subTest(case=case):
                        settings = []
                        for level, filename in enumerate(layers):
                            values = {key: rng.choice(choices) for key in _SAFE}
                            values = {key: value for key, value in values.items() if value is not None}
                            if case & (1 << level):
                                for key in ("DATA_PRIMARY_PROVIDER", "EVOLUTION_LLM_MODEL", "CUSTOM_RUNTIME_VALUE"):
                                    values[key] = rng.choice((f"{key.lower()}-{level}", ""))
                                values["ENABLE_REPORT_CONTEXT_FOR_INTRADAY"] = rng.choice(("true", "false"))
                            settings.append(values)
                            if filename == ".env":
                                (root / filename).write_text("\n".join(f"{key}={value}" for key, value in values.items()))
                            elif filename != "process":
                                lines = [f"{key} = {json.dumps(boolean_inputs.get(value, value))}" for key, value in values.items()]
                                (root / filename).write_text("\n".join(lines), encoding="utf-8")

                        if case % 2:
                            with (root / ".env").open("a", encoding="utf-8") as dotenv:
                                dotenv.write("\nAPP_ENV=property # choose profile\n")
                        else:
                            settings[-1]["APP_ENV"] = "property"
                        with mock.patch.dict("os.environ", settings[-1], clear=True):
                            actual = config_loader.load_runtime_config()
                        effective = {key: value for layer in settings for key, value in layer.items()}
                        self.assertEqual(actual["DATA_PRIMARY_PROVIDER"], effective.get("DATA_PRIMARY_PROVIDER", "eastmoney"))
                        self.assertEqual(actual.get("EVOLUTION_LLM_MODEL"), effective.get("EVOLUTION_LLM_MODEL"))
                        if any("CUSTOM_RUNTIME_VALUE" in layer for layer in settings[:-1]):
                            self.assertEqual(actual["CUSTOM_RUNTIME_VALUE"], effective["CUSTOM_RUNTIME_VALUE"])
                        self.assertIs(
                            actual["ENABLE_REPORT_CONTEXT_FOR_INTRADAY"],
                            effective.get("ENABLE_REPORT_CONTEXT_FOR_INTRADAY", "true") == "true",
                        )
                        for key, safe in _SAFE.items():
                            self.assertIs(actual[key], boolean_inputs.get(effective.get(key), safe), key)

    def test_completion_budget_is_positive_bounded_and_monotone(self):
        rng = random.Random(6802)
        edges = (-10**150, -1, 0, 1, 7999, 8000, 31999, 32000, 32001, 10**150)
        effort_levels = ("none", "minimal", "low", "medium", "high", "xhigh", "", None)
        for case in range(_CASES):
            with self.subTest(case=case):
                effort = rng.choice(effort_levels)
                module = rng.choice(("your-model-name", "other", "", " "))
                budget_key = rng.choice(("EVENING_REVIEW_MAX_COMPLETION_TOKENS", "TEST_BUDGET"))
                default = rng.choice((-10, 0, 1, 8000, 16000, 32000, 64000))
                cfg = {"TASK_EFFORT": effort, "EVENING_REVIEW_LLM_MODEL": module, "LLM_MODEL": "your-model-name"}
                lower = max(1, min(default, 32000))
                if budget_key.startswith("EVENING_REVIEW") and (effort or "xhigh") == "xhigh" and module != "other":
                    lower = 32000

                requested = sorted((*edges, rng.randint(-50000, 90000), rng.randint(-50000, 90000)))
                observed = []
                for position, candidate in enumerate(requested):
                    cfg[budget_key] = str(candidate) if position % 2 else candidate
                    options = llm_completion_options(cfg, budget_key, default, effort_key="TASK_EFFORT", timeout=12)
                    observed.append(options["max_completion_tokens"])
                    self.assertEqual(options["reasoning_effort"], effort or "xhigh")
                    self.assertEqual(options["timeout"], 12)

                self.assertEqual(observed, sorted(observed))
                self.assertEqual(observed, [max(lower, min(candidate, 32000)) for candidate in requested])
                for invalid in ("", "not-a-number", None, True, 5.5):
                    cfg[budget_key] = invalid
                    self.assertEqual(llm_completion_options(cfg, budget_key, default, effort_key="TASK_EFFORT")[
                        "max_completion_tokens"
                    ], lower)

    def test_newest_fresh_context_wins_regardless_of_input_order(self):
        rng = random.Random(6803)
        code = "600487"
        offsets = (-13, -12, -11, -3, -1, 0, 1, 2, 9, 10, 11, 30)
        for case in range(_CASES):
            with self.subTest(case=case):
                today = dt.date(2026, 6, 18) + dt.timedelta(days=rng.randrange(200))
                active = {}
                eligible = {}
                age, seconds = rng.choice(offsets), rng.randrange(24 * 3600)
                for kind in ("watchlist", "evening_stock"):
                    if kind == "evening_stock" and case % 5:
                        age, seconds = rng.choice(offsets), rng.randrange(24 * 3600)
                    report_day = today - dt.timedelta(days=age)
                    timestamp = dt.datetime.combine(report_day, dt.time(), SGT) + dt.timedelta(seconds=seconds)
                    zone = SGT if case % 3 or kind == "watchlist" else dt.timezone.utc
                    display_time = timestamp.astimezone(zone).isoformat()
                    stock = {"name": kind, "code": code}
                    has_stock = rng.random() > 0.13
                    status = rng.choice(("valid", "valid", "valid", "invalid", "pending", "", None))
                    trade_date = report_day.strftime("%Y%m%d") if rng.random() < 0.5 else report_day.isoformat()
                    if rng.random() < 0.15:
                        trade_date = ""  # Legacy reports use the generation date in market time.
                    if rng.random() < 0.10:
                        trade_date = "invalid-date"
                    active[kind] = {
                        "trade_date": trade_date, "generated_at": display_time,
                        "stocks": {code: stock} if has_stock else {"000001": stock},
                    }
                    if status is not None:
                        active[kind]["status"] = status
                    if (status == "valid" and has_stock and trade_date != "invalid-date"
                            and -12 <= (today - report_day).days <= 10 and timestamp.date() <= today):
                        eligible[kind] = (report_day, timestamp, kind == "watchlist")

                expected = max(eligible, key=eligible.__getitem__) if eligible else ""
                for reports in (active, dict(reversed(list(active.items())))):
                    query = rng.choice((code, f"{code}.SH", f" sh{code} ", int(code)))
                    today_arg = rng.choice((today.isoformat(), today.strftime("%Y%m%d"), today))
                    next_day = dt.datetime.combine(today + dt.timedelta(days=1), dt.time(), SGT)
                    with mock.patch("core.report_pit.market_now", return_value=next_day):
                        result = get_report_context_for_stock({"latest": reports}, query, today=today_arg)
                    self.assertEqual(result["selected_type"], expected)
                    self.assertEqual(result["selected"], reports[expected]["stocks"][code] if expected else {})
                    for kind, report in reports.items():
                        self.assertEqual(result[kind], report["stocks"][code] if kind in eligible else {})

    def test_friday_context_accepts_monday_trade_date_and_ignores_invalid_reports(self):
        report = {
            "status": "valid", "trade_date": "20261214", "generated_at": "2026-12-11 21:00:00",
            "stocks": {"600487": {"name": "evening", "code": "600487"}},
        }
        for status in ("invalid", "pending", "", None):
            with self.subTest(status=status):
                newer = {**report, "trade_date": "2026-12-15", "status": status}
                if status is None:
                    del newer["status"]
                reports = {"latest": {"evening_stock": report, "watchlist": newer}}
                result = get_report_context_for_stock(reports, "600487.SH", today="2026-12-11")
                self.assertEqual(result["selected_type"], "evening_stock")
                self.assertEqual(result["selected"], report["stocks"]["600487"])
                self.assertEqual(result["watchlist"], {})

        later = {**report, "trade_date": "2026-12-14", "generated_at": "2026-12-11 22:00:00"}
        reports = {"latest": {"evening_stock": report, "watchlist": later}}
        self.assertEqual(get_report_context_for_stock(reports, "600487.SH", today="20261211")["selected_type"], "watchlist")

        for market_day, expected_type in (("2026-12-02", "evening_stock"), ("2026-12-01", "")):
            with self.subTest(market_day=market_day):
                boundary_report = {**report, "generated_at": f"{market_day} 21:00:00"}
                reports = {"latest": {"evening_stock": boundary_report}}
                result = get_report_context_for_stock(reports, "600487", today=market_day)
                self.assertEqual(result["selected_type"], expected_type)

    def test_registered_tasks_apply_guard_before_dispatch(self):
        rng = random.Random(6804)
        calendar_cases = (
            (dt.date(2026, 6, 18), None), (dt.date(2026, 6, 19), 0), (dt.date(2026, 6, 20), 0),
            (dt.date(2200, 1, 6), 2), (dt.date(2200, 1, 5), 0),
        )
        clock = mock.Mock()
        with (
            mock.patch.object(task_runner.logger, "disabled", True),
            mock.patch.object(task_runner, "dt", SimpleNamespace(datetime=clock)),
            mock.patch.object(task_runner, "run_task", return_value=37) as dispatch,
            mock.patch.object(task_runner.sys.stdin, "isatty") as tty,
        ):
            for case in range(_CASES):
                today, non_trading_code = calendar_cases[case % len(calendar_cases)]
                force, tty.return_value = rng.choice((False, True)), rng.choice((False, True))
                clock.now.return_value = dt.datetime.combine(today, dt.time(hour=12), MARKET_TZ)
                for name, cfg in task_runner.TASK_REGISTRY.items():
                    with self.subTest(case=case, task=name):
                        args = {
                            "quant_herd": ["--snapshot-type", rng.choice(("preview", "final"))],
                            "mq_sync": [],
                            "mq_data_push": ["--source", "auto-1600"],
                        }.get(name, ["--date", today.isoformat()])
                        argv = ["task_runner.py", name, *(["--force"] if force else []), *args]
                        expected = non_trading_code
                        if name in _TASKS_WITHOUT_RUNNER_DATE_GUARD or expected is None:
                            expected = 37
                        elif force and tty.return_value:
                            expected = 1

                        dispatch.reset_mock()
                        with mock.patch.object(task_runner.sys, "argv", argv):
                            self.assertEqual(task_runner.main(), expected)
                        if expected == 37:
                            dispatch.assert_called_once_with(name, cfg, args)
                        else:
                            dispatch.assert_not_called()
            clock.now.assert_called_with(MARKET_TZ)

    def test_registered_retries_stop_only_on_success_and_valid_artifacts(self):
        rng = random.Random(6805)
        with mock.patch.object(task_runner.logger, "disabled", True):
            for case in range(_CASES):
                for name, cfg in task_runner.TASK_REGISTRY.items():
                    with self.subTest(case=case, task=name):
                        check = _ARTIFACT_CHECKS.get(name)
                        attempt_limit = 2 if check else 1
                        attempts = [(rng.choice((0, 0, 2, 124)), rng.choice((False, True))) for _ in range(attempt_limit)]
                        processes = mock.Mock(side_effect=[rc for rc, _ in attempts])
                        artifacts = mock.Mock(side_effect=[(valid, "artifact") for _, valid in attempts])
                        args = ["--date", "2026-06-18"]

                        with (
                            mock.patch.object(task_runner, "run_task_once", processes),
                            mock.patch.dict(task_runner.POST_RUN_CHECKS, {check: artifacts}),
                            mock.patch.object(task_runner.time, "sleep") as sleep,
                        ):
                            actual = task_runner.run_task(name, cfg, args)

                        used = 0
                        for rc, valid in attempts:
                            used += 1
                            if rc == 0 and (valid or not check):
                                expected = 0
                                break
                        else:
                            expected = attempts[-1][0] or 1
                        self.assertEqual(actual, expected)
                        self.assertEqual(processes.call_args_list, [mock.call(name, cfg, args)] * used)
                        self.assertEqual(artifacts.call_args_list, [mock.call(args)] * (used if check else 0))
                        self.assertEqual(sleep.call_args_list, [mock.call(cfg.get("retry_delay_sec", 0))] * (used - 1))


if __name__ == "__main__":
    unittest.main()
