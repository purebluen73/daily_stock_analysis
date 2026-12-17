from __future__ import annotations

import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import tomllib
import unittest
from unittest import mock
from urllib.parse import quote

from fastapi import HTTPException
from fastapi.testclient import TestClient

import task_runner
import web_ui.app as web_app

REPO_ROOT = Path(__file__).resolve().parents[1]
FROZEN_GUIDE_PATH = REPO_ROOT / "docs" / "quant_herd_reading_guide.md"
FROZEN_GUIDE_BYTES = 18594
FROZEN_GUIDE_SHA256 = "08b4a88128e6ded6147106050baf1fbd9928ab50f8c23396b922e0ead2fb48ab"

DELETED_STUB_DOCS = (
    "docs/ARCH_DECISIONS.md",
    "docs/CHANGELOG.md",
    "docs/OPS_RUNBOOK.md",
    "docs/PRODUCT_REQUIREMENTS.md",
    "web_ui/README.md",
    "examples/sample_evening_stock_analysis_2026-12-04.md",
)

MALICIOUS_PATH_PAYLOADS: list[str] = [
    "../audit.log",
    "../../target_stocks.json",
    "../../../etc/passwd",
    "../../../../etc/shadow.log",
    "..\\audit.log",
    "..\\..\\etc\\passwd.log",
    "/etc/passwd",
    "/etc/passwd.log",
    "/tmp/evil.log",
    "\\windows\\system32\\cmd.log",
    "C:\\boot.ini.log",
    "..",
    ".",
    ".log",
    "..log",
    "...log",
    ".hidden.log",
    ".env.log",
    "foo..bar.log",
    "a/b.log",
    "subdir/task.log",
    "subdir\\task.log",
    "task.log/..",
    "task.log/",
    "task.log\\",
    "task.log\x00.txt",
    "task\x00.log",
    "\x00../etc/passwd.log",
    "%2e%2e%2faudit.log",
    "%2e%2e/audit.log",
    "..%2faudit.log",
    "%2e%2e%5caudit.log",
    "%252e%252e%252faudit.log",
    "..%252faudit.log",
    "%2fetc%2fpasswd.log",
    "....//audit.log",
    "..;/audit.log",
    "..;/..;/etc/passwd.log",
    "task.txt",
    "task.log.bak",
    "task.log ",
    " task.log",
    "task\n.log",
    "task\r.log",
    "task\t.log",
    "task;id.log",
    "task|cat.log",
    "task&whoami.log",
    "$(id).log",
    "`id`.log",
    "task'or'1=1.log",
    'task"quote.log',
    "task*.log",
    "task?.log",
    "task:stream.log",
    "~root/a.log",
    "file:///etc/passwd.log",
    "a" * 205 + ".log",
    "",
    "   ",
]


class _WebUITestCase(unittest.TestCase):
    AUTH = ("ops_tester", "s3cr3t_offline_pw")

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.base_dir = Path(self._tmp.name).resolve()
        (self.base_dir / "data").mkdir(parents=True, exist_ok=True)
        (self.base_dir / "ops").mkdir(parents=True, exist_ok=True)
        (self.base_dir / "web_ui" / "state" / "task_runs").mkdir(parents=True, exist_ok=True)

        self._orig_env = {
            k: os.environ.get(k)
            for k in ("STOCK_BASE_DIR", "STOCK_WEB_UI_USER", "STOCK_WEB_UI_PASSWORD")
        }
        os.environ["STOCK_BASE_DIR"] = str(self.base_dir)
        os.environ["STOCK_WEB_UI_USER"] = self.AUTH[0]
        os.environ["STOCK_WEB_UI_PASSWORD"] = self.AUTH[1]
        web_app.configure_paths(self.base_dir)
        self.client = TestClient(web_app.app)

    def tearDown(self) -> None:
        self.client.close()
        for key, value in self._orig_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        web_app.configure_paths()
        self._tmp.cleanup()

    def _write_json(self, rel_path: str, payload: object) -> Path:
        target = self.base_dir / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        return target


class WebUIAppTests(_WebUITestCase):
    def test_base_dir_uses_env_or_repo_root_without_hardcoded_opt(self) -> None:
        self.assertEqual(web_app.BASE_DIR, self.base_dir)
        self.assertEqual(web_app.TARGET_STOCKS, self.base_dir / "target_stocks.json")
        self.assertEqual(web_app.TASK_RUNNER, self.base_dir / "ops" / "task_runner.sh")
        self.assertEqual(web_app.STATIC_DIR, REPO_ROOT / "web_ui" / "static")

        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("STOCK_BASE_DIR", None)
            resolved = web_app.configure_paths()
            self.assertEqual(resolved, REPO_ROOT.resolve())
            self.assertNotEqual(str(resolved), "/opt/daily_stock_analysis")
        web_app.configure_paths(self.base_dir)

    def test_healthz_and_basic_auth_boundaries(self) -> None:
        resp = self.client.get("/healthz")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json(), {"status": "ok"})

        self.assertEqual(self.client.get("/api/dashboard").status_code, 401)
        bad = self.client.get("/api/dashboard", auth=("ops_tester", "wrong"))
        self.assertEqual(bad.status_code, 401)
        self.assertEqual(bad.headers.get("www-authenticate"), "Basic")

        with mock.patch.dict(os.environ, {"STOCK_WEB_UI_USER": "", "STOCK_WEB_UI_PASSWORD": ""}):
            unconfigured = self.client.get("/api/dashboard", auth=self.AUTH)
            self.assertEqual(unconfigured.status_code, 503)

        root_page = self.client.get("/", auth=self.AUTH)
        self.assertEqual(root_page.status_code, 200)
        self.assertIn("股票分析驾驶舱", root_page.text)

    def test_dashboard_reports_and_details_endpoints(self) -> None:
        self._write_json(
            "data/mq_rank_result.json",
            {
                "timestamp": "2026-12-15 14:55:00",
                "cycle_id": "c-01",
                "portfolio_comment": "Focused on mainline",
                "pre_filter_count": 12,
                "total_pool": 40,
                "buy_candidates": [{"rank": 1, "code": "600519", "name": "贵州茅台", "weight_tier": "heavy", "reason": "core"}],
                "hold_assessments": [],
            },
        )
        self._write_json(
            "data/mq_portfolio_state.json",
            {
                "last_updated": "2026-12-15 15:00:00",
                "last_reconcile": "2026-12-15 15:01:00",
                "intended_positions": {"600519": {"target_weight": 0.2, "phase": "E", "confidence": 85}},
                "stale_orders": [],
                "exit_cooldown_set": ["000001"],
            },
        )
        self._write_json(
            "data/quant_herd_signal.json",
            {
                "date": "2026-12-15",
                "generated_at": "2026-12-15 15:30:00",
                "signal": "HOLD",
                "signal_id": "qh-1",
                "holding": ["600519"],
                "layer2_candidates": [{"code": "000001", "name": "平安银行", "score": 72}],
                "uniqueness": {"status": "normal", "ratio": 1.6, "top1": "600519"},
                "notify_status": "sent",
            },
        )
        self._write_json(
            "data/report_strategy_context.json",
            {
                "schema_version": 1,
                "updated_at": "2026-12-15 23:30:00",
                "latest": {
                    "evening_stock": {
                        "report_id": "r1",
                        "trade_date": "2026-12-15",
                        "generated_at": "2026-12-15 23:30:00",
                        "report_name": "evening",
                        "status": "ok",
                        "source_file": "x.md",
                    }
                },
                "history": {"evening_stock": [], "watchlist": []},
            },
        )
        self._write_json(
            "data/evening_review_cache.json",
            {
                "date": "2026-12-15",
                "updated_at": "2026-12-15 21:05:00",
                "index_data": {"turnover_total": 1500000000000},
                "spot_data": {"advancers": 3200, "decliners": 1800, "limit_up": 65, "limit_down": 5},
                "concepts": [{"name": "半导体", "change_pct": 3.2, "top_gainers": []}],
            },
        )
        self._write_json(
            "data/intraday_simulation.json",
            [{"timestamp": "2026-12-15 10:00:00", "code": "600519", "simulated_decision": "WAIT", "llm_reason": "check"}],
        )
        self._write_json("data/ops_metrics.json", {"updated_at": "2026-12-15 16:00:00", "counters": {"runs": 3}, "timers": {}})
        qh_md = self.base_dir / "data" / "quant_herd" / "reports" / "2026-12-15" / "latest.md"
        qh_md.parent.mkdir(parents=True, exist_ok=True)
        qh_md.write_text("# Quant Herd\n", encoding="utf-8")

        dash = self.client.get("/api/dashboard", auth=self.AUTH)
        self.assertEqual(dash.status_code, 200)
        body = dash.json()
        self.assertEqual(body["stock_names"]["600519"], "贵州茅台")
        self.assertEqual(body["stock_names"]["000001"], "平安银行")
        self.assertEqual(body["mq_portfolio"]["intended_positions_count"], 1)
        self.assertEqual(body["mq_portfolio"]["exit_cooldown_count"], 1)
        self.assertEqual(body["quant_herd"]["signal"], "HOLD")
        self.assertEqual(body["evening_review"]["advancers"], 3200)
        self.assertEqual(body["intraday"]["count"], 1)

        rep = self.client.get("/api/reports", auth=self.AUTH)
        self.assertEqual(rep.status_code, 200)
        self.assertEqual(rep.json()["quant_herd_latest_markdown"], str(qh_md))

        for source_name in web_app.DETAIL_SOURCES:
            detail_resp = self.client.get(f"/api/details/{source_name}", auth=self.AUTH)
            self.assertEqual(detail_resp.status_code, 200, f"failed detail source {source_name}")
            self.assertTrue(detail_resp.json()["ok"])

        self.assertEqual(self.client.get("/api/details/unknown_source", auth=self.AUTH).status_code, 404)

    def test_watchlist_strict_schema_atomic_update_and_audit(self) -> None:
        self._write_json("target_stocks.json", {"codes": ["600519", "000001"]})

        get_resp = self.client.get("/api/watchlist", auth=self.AUTH)
        self.assertEqual(get_resp.status_code, 200)
        self.assertEqual(get_resp.json()["codes"], ["600519", "000001"])
        self.assertEqual(get_resp.json()["schema"], "codes-only")

        # Deduplicates and preserves order, creates backup and audit log
        post_resp = self.client.post(
            "/api/watchlist",
            auth=self.AUTH,
            json={"codes": [" 000001 ", "600519", "000001", "300750"]},
        )
        self.assertEqual(post_resp.status_code, 200)
        res = post_resp.json()
        self.assertTrue(res["ok"])
        self.assertEqual(res["count"], 3)
        self.assertEqual(res["audit_status"], "ok")
        self.assertTrue(Path(res["backup"]).is_file())
        saved = json.loads((self.base_dir / "target_stocks.json").read_text(encoding="utf-8"))
        self.assertEqual(saved, {"codes": ["000001", "600519", "300750"]})

        # Audit log readable via /api/logs/audit
        audit_resp = self.client.get("/api/logs/audit?lines=10", auth=self.AUTH)
        self.assertEqual(audit_resp.status_code, 200)
        self.assertIn("watchlist.update", audit_resp.json()["text"])

        # Reject invalid codes
        for bad_code in ("abc", "12345", "1234567", "sh600519", "../123456"):
            r = self.client.post("/api/watchlist", auth=self.AUTH, json={"codes": [bad_code]})
            self.assertEqual(r.status_code, 400, f"should reject {bad_code!r}")

        # Reject non-codes-only file on disk
        self._write_json("target_stocks.json", {"codes": ["600519"], "extra": True})
        self.assertEqual(self.client.get("/api/watchlist", auth=self.AUTH).status_code, 409)

    def test_task_whitelist_enforcement_execution_locking_and_logs(self) -> None:
        runner = self.base_dir / "ops" / "task_runner.sh"
        runner.write_text("#!/bin/sh\necho \"RUN:$*\"\nexit 0\n", encoding="utf-8")
        runner.chmod(runner.stat().st_mode | stat.S_IXUSR)

        disallowed_tasks = [
            "",
            "   ",
            "evolution_daemon",
            "self_reflection",
            "single_stock_analysis_manual",
            "mq_sync; id",
            "mq_sync && whoami",
            "$(whoami)",
            "`id`",
            "../ops/task_runner.sh",
            "mq_sync\nrm -rf /",
            "mq_data_push --source evil",
            "evening_review;cat /etc/passwd",
            "unknown_task",
            "rm -rf /",
        ]
        with mock.patch.object(web_app.subprocess, "run") as mocked_run:
            for bad_task in disallowed_tasks:
                resp = self.client.post("/api/tasks/run", auth=self.AUTH, json={"task": bad_task})
                self.assertEqual(resp.status_code, 400, f"disallowed task must return 400: {bad_task!r}")
            mocked_run.assert_not_called()

        # Allowed task runs cleanly and passes fixed allowlist args
        ok_resp = self.client.post("/api/tasks/run", auth=self.AUTH, json={"task": "mq_data_push"})
        self.assertEqual(ok_resp.status_code, 200)
        body = ok_resp.json()
        self.assertTrue(body["ok"])
        self.assertEqual(body["returncode"], 0)
        self.assertEqual(body["audit_status"], "ok")
        log_name = Path(body["log_path"]).name

        log_list = self.client.get("/api/logs", auth=self.AUTH)
        self.assertEqual(log_list.status_code, 200)
        self.assertIn(log_name, [item["name"] for item in log_list.json()["task_runs"]])

        log_read = self.client.get(f"/api/logs/task_run?name={log_name}&lines=20", auth=self.AUTH)
        self.assertEqual(log_read.status_code, 200)
        self.assertIn("RUN:mq_data_push --source web-ui", log_read.json()["text"])

        # Missing task log name -> 400; invalid log source -> 404
        self.assertEqual(self.client.get("/api/logs/task_run", auth=self.AUTH).status_code, 400)
        self.assertEqual(self.client.get("/api/logs/not_allowed", auth=self.AUTH).status_code, 404)

        # Service log gracefully handles missing journalctl (e.g. macOS / sandbox)
        with mock.patch.object(web_app.subprocess, "run", side_effect=FileNotFoundError("no journalctl")):
            svc = self.client.get("/api/logs/service?lines=10", auth=self.AUTH)
            self.assertEqual(svc.status_code, 200)
            self.assertFalse(svc.json()["ok"])
            self.assertIn("unavailable", svc.json()["text"])

        # Concurrent lock conflict returns 409
        web_app.STATE_DIR.mkdir(parents=True, exist_ok=True)
        with web_app.TASK_LOCK.open("a+") as held:
            fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                conflict = self.client.post("/api/tasks/run", auth=self.AUTH, json={"task": "mq_sync"})
                self.assertEqual(conflict.status_code, 409)
            finally:
                fcntl.flock(held.fileno(), fcntl.LOCK_UN)


class WebUIPathTraversalPropertyTests(_WebUITestCase):
    def test_at_least_50_malicious_path_inputs_all_blocked(self) -> None:
        self.assertGreaterEqual(len(MALICIOUS_PATH_PAYLOADS), 50)
        secret_outside = self.base_dir / "secret_outside.log"
        secret_outside.write_text("TOP_SECRET_CANARY", encoding="utf-8")
        (web_app.STATE_DIR / "audit.log").write_text("AUDIT_CANARY\n", encoding="utf-8")
        (web_app.TASK_RUN_DIR / "valid.log").write_text("OK_LOG\n", encoding="utf-8")

        for payload in MALICIOUS_PATH_PAYLOADS:
            # 1) Direct invariant check on safe_task_log_path
            with self.assertRaises(HTTPException, msg=f"safe_task_log_path must block {payload!r}") as ctx:
                web_app.safe_task_log_path(payload)
            self.assertEqual(ctx.exception.status_code, 400, f"expected 400 for {payload!r}")

            # 2) End-to-end HTTP check on /api/logs/task_run
            http_resp = self.client.get(
                "/api/logs/task_run",
                params={"name": payload},
                auth=self.AUTH,
            )
            self.assertIn(http_resp.status_code, (400, 404), f"/api/logs/task_run leaked or errored for {payload!r}")
            self.assertNotIn("TOP_SECRET_CANARY", http_resp.text)
            self.assertNotIn("AUDIT_CANARY", http_resp.text)

            # 3) End-to-end HTTP check on /api/details/{name}
            if payload:
                encoded = quote(payload, safe="/\\")
                detail_resp = self.client.get(f"/api/details/{encoded}", auth=self.AUTH)
                self.assertIn(detail_resp.status_code, (400, 404), f"/api/details must block {payload!r}")
                self.assertNotIn("TOP_SECRET_CANARY", detail_resp.text)

    def test_symlink_escape_blocked_for_task_logs_details_and_audit(self) -> None:
        outside_secret = self.base_dir.parent / f"outside_{os.getpid()}.txt"
        outside_secret.write_text('{"secret": "DO_NOT_READ"}', encoding="utf-8")
        try:
            # Symlink inside TASK_RUN_DIR
            sym_log = web_app.TASK_RUN_DIR / "escape.log"
            sym_log.symlink_to(outside_secret)
            with self.assertRaises(HTTPException) as ctx:
                web_app.safe_task_log_path("escape.log")
            self.assertEqual(ctx.exception.status_code, 400)
            resp = self.client.get("/api/logs/task_run", params={"name": "escape.log"}, auth=self.AUTH)
            self.assertEqual(resp.status_code, 400)
            self.assertNotIn("DO_NOT_READ", resp.text)

            # Symlink replacing a whitelisted DETAIL_SOURCES file
            sym_detail = self.base_dir / "data" / "mq_rank_result.json"
            sym_detail.symlink_to(outside_secret)
            detail_resp = self.client.get("/api/details/mq_rank", auth=self.AUTH)
            self.assertEqual(detail_resp.status_code, 404)
            self.assertNotIn("DO_NOT_READ", detail_resp.text)

            # Symlink replacing audit.log
            sym_audit = web_app.STATE_DIR / "audit.log"
            sym_audit.symlink_to(outside_secret)
            audit_resp = self.client.get("/api/logs/audit", auth=self.AUTH)
            self.assertEqual(audit_resp.status_code, 404)
            self.assertNotIn("DO_NOT_READ", audit_resp.text)
        finally:
            outside_secret.unlink(missing_ok=True)


class RepoStaticDocAndSafetyLintTests(unittest.TestCase):
    def test_safe_trading_defaults_in_templates_and_configs(self) -> None:
        env_text = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
        env_map: dict[str, str] = {}
        for line in env_text.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#") or "=" not in stripped:
                continue
            k, v = stripped.split("=", 1)
            env_map[k.strip()] = v.strip()

        self.assertEqual(env_map.get("MQ_ENABLED"), "false")
        self.assertEqual(env_map.get("MQ_DRY_RUN"), "true")
        self.assertEqual(env_map.get("HERD_MQ_AUTO_TRADE"), "false")

        example_toml = tomllib.loads((REPO_ROOT / "config.example.toml").read_text(encoding="utf-8"))
        self.assertEqual(str(example_toml.get("MQ_ENABLED")).lower(), "false")
        self.assertEqual(str(example_toml.get("MQ_DRY_RUN")).lower(), "true")
        self.assertEqual(str(example_toml.get("HERD_MQ_AUTO_TRADE")).lower(), "false")

        default_toml = tomllib.loads((REPO_ROOT / "config" / "default.toml").read_text(encoding="utf-8"))
        self.assertNotEqual(str(default_toml.get("MQ_ENABLED", "false")).lower(), "true")
        self.assertNotEqual(str(default_toml.get("MQ_DRY_RUN", "true")).lower(), "false")

        dryrun_toml = tomllib.loads((REPO_ROOT / "config" / "dryrun.toml").read_text(encoding="utf-8"))
        self.assertEqual(str(dryrun_toml.get("MQ_DRY_RUN")).lower(), "true")

    def test_web_ui_task_allowlist_and_html_bindings_stay_in_sync(self) -> None:
        self.assertTrue(web_app.ALLOWED_TASKS)
        missing_from_registry = set(web_app.ALLOWED_TASKS) - set(task_runner.TASK_REGISTRY)
        self.assertEqual(missing_from_registry, set(), f"Web UI tasks missing from TASK_REGISTRY: {missing_from_registry}")

        html = (REPO_ROOT / "web_ui" / "static" / "index.html").read_text(encoding="utf-8")
        html_tasks = set(re.findall(r'data-task="([^"]+)"', html))
        self.assertEqual(html_tasks, set(web_app.ALLOWED_TASKS))

        html_details = set(re.findall(r'data-detail-button="([^"]+)"', html))
        self.assertEqual(html_details, set(web_app.DETAIL_SOURCES))

    def test_web_ui_systemd_binds_localhost_only(self) -> None:
        unit_text = (REPO_ROOT / "ops" / "systemd" / "stock-web-ui.service").read_text(encoding="utf-8")
        self.assertIn("--host 127.0.0.1", unit_text)
        self.assertNotIn("0.0.0.0", unit_text)

    def test_report_required_section_contracts(self) -> None:
        core_gate_sections = ["盘面定调", "题材强度", "明日观察", "应对策略"]
        evening_sections = ["盘面定调", "题材强度", "明日观察", "次日轮动候选", "应对策略"]
        evening_src = (REPO_ROOT / "evening_review.py").read_text(encoding="utf-8")
        gate_src = (REPO_ROOT / "tools" / "evening_review_quality_gate.py").read_text(encoding="utf-8")
        for section in evening_sections:
            self.assertIn(section, evening_src, f"evening_review.py missing required section {section}")
        for section in core_gate_sections:
            self.assertIn(section, gate_src, f"evening_review_quality_gate.py missing required section {section}")

        fusion_src = (REPO_ROOT / "main_fusion.py").read_text(encoding="utf-8")
        for heading in ("晚间解盘作战方针", "威科夫阶段速查表", "未来3日实战剧本", "深度逻辑", "硬核数据", "情报回溯"):
            self.assertIn(heading, fusion_src, f"main_fusion.py missing required report heading {heading}")

    def test_frozen_quant_herd_reading_guide_integrity(self) -> None:
        self.assertTrue(FROZEN_GUIDE_PATH.is_file(), "Frozen docs/quant_herd_reading_guide.md must exist")
        raw = FROZEN_GUIDE_PATH.read_bytes()
        self.assertEqual(len(raw), FROZEN_GUIDE_BYTES, "Frozen reading guide byte length must not change")
        digest = hashlib.sha256(raw).hexdigest()
        self.assertEqual(digest, FROZEN_GUIDE_SHA256, "Frozen reading guide content must remain byte-for-byte identical")

    def test_root_readme_minimal_budget_and_stub_docs_removed(self) -> None:
        readme_bytes = (REPO_ROOT / "README.md").read_bytes()
        self.assertLessEqual(len(readme_bytes), 2500, f"README.md exceeds 2500 byte budget ({len(readme_bytes)} B)")
        self.assertGreater(len(readme_bytes), 400)
        for rel in DELETED_STUB_DOCS:
            self.assertFalse((REPO_ROOT / rel).exists(), f"Redundant prose doc should remain removed: {rel}")

    def test_web_ui_static_hygiene(self) -> None:
        html = (REPO_ROOT / "web_ui" / "static" / "index.html").read_text(encoding="utf-8")
        css = (REPO_ROOT / "web_ui" / "static" / "styles.css").read_text(encoding="utf-8")
        vars_defined = set(re.findall(r"(--[a-z0-9-]+)\s*:", css))
        vars_used = set(re.findall(r"var\((--[a-z0-9-]+)\)", css))
        self.assertEqual(vars_defined - vars_used, set(), f"Unused CSS variables: {vars_defined - vars_used}")

        aria_refs = set(re.findall(r'aria-labelledby="([^"]+)"', html))
        html_ids = set(re.findall(r'id="([^"]+)"', html))
        self.assertEqual(aria_refs - html_ids, set(), f"Broken aria-labelledby refs: {aria_refs - html_ids}")

    def test_no_private_keys_or_real_tokens_in_tracked_files(self) -> None:
        proc = subprocess.run(
            ["git", "ls-files", "-z"],
            cwd=str(REPO_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True,
        )
        tracked = [p for p in proc.stdout.decode("utf-8").split("\x00") if p]

        secret_patterns = [
            ("private_key", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----")),
            ("openai_like_key", re.compile(r"\bsk-[A-Za-z0-9]{20,}\b")),
            ("github_pat", re.compile(r"\bghp_[A-Za-z0-9]{30,}\b")),
            ("google_api_key", re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b")),
            ("tg_bot_token", re.compile(r"\b[0-9]{8,10}:[A-Za-z0-9_-]{35}\b")),
        ]
        hits: list[str] = []
        for rel in tracked:
            path = REPO_ROOT / rel
            if not path.is_file() or rel == "tests/test_web_ui_and_doc_lints.py":
                continue
            try:
                text = path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            for label, pattern in secret_patterns:
                if pattern.search(text):
                    hits.append(f"{rel}:{label}")
        self.assertEqual(hits, [], f"Potential secrets found in tracked files: {hits}")

        # Templates must keep all secret values empty
        secret_keys = (
            "TG_BOT_TOKEN",
            "LLM_API_KEY",
            "FEISHU_APP_SECRET",
            "MQ_TOKEN",
            "GMAIL_PASS",
            "EM_API_KEY",
            "STOCK_WEB_UI_PASSWORD",
        )
        env_lines = (REPO_ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
        for line in env_lines:
            stripped = line.strip()
            if "=" in stripped and not stripped.startswith("#"):
                k, v = stripped.split("=", 1)
                if k.strip() in secret_keys:
                    self.assertEqual(v.strip(), "", f".env.example key {k} must be empty")

        toml_cfg = tomllib.loads((REPO_ROOT / "config.example.toml").read_text(encoding="utf-8"))
        for key in secret_keys:
            if key in toml_cfg:
                self.assertEqual(str(toml_cfg[key]).strip(), "", f"config.example.toml key {key} must be empty")


if __name__ == "__main__":
    unittest.main()
