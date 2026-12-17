import datetime
import hashlib
import json
import os
import stat
import subprocess
import tempfile
import threading
import time
from collections import deque
from functools import lru_cache, partial
from pathlib import Path
from uuid import uuid4

from core import daemon_pit, report_pit
from core.config_loader import load_runtime_config, validate_config
from core.herd_signal_loader import load_herd_signal
from core.metrics import get_snapshot, inc, mark_success, observe_ms
from core.report_delivery import validated_card_count
from core.report_scope import read_report_json, report_codes, stock_code as parse_stock_code
from core.trading_calendar import MARKET_TZ

BASE_DIR = Path(os.getenv("STOCK_BASE_DIR") or Path(__file__).parent).expanduser().resolve()
HEARTBEAT_FILE = BASE_DIR / ".heartbeat"
OFFSET_FILE = BASE_DIR / "bot_offset.json"
MAX_MESSAGE_LEN = 4000
MAX_JOB_QUEUE_SIZE = 5
HEARTBEAT_INTERVAL_SEC = 15
TELEGRAM_RETRY = {"max_retries": 2, "backoff_base_sec": 0.6}

ANALYSES = {
    "analyze": ("single_stock_analysis_manual", "单股分析", "~30-90s"),
    "run": ("evening_stock_analysis_manual", "晚间解盘股票分析", "~2-6min"),
    "watchlist": ("watchlist_fusion_manual", "监控列表分析", "~2-6min"),
}
NO_STOCKS = "📭 监控列表为空\n使用 /add 600519 添加股票"
ANALYZE_USAGE = "❌ 请提供一个有效的6位股票代码\n用法: /analyze 600519"

start_time = datetime.datetime.now(MARKET_TZ)
current_offset = 0
last_poll_success_time = None
last_update_processed_time = None
pending_jobs = deque()
jobs_ready = threading.Condition()
worker_thread = None
active_job = None
script_jobs_in_flight = set()
cancel_event = threading.Event()
stocks_lock = threading.Lock()


@lru_cache(maxsize=1)
def runtime_config():
    return load_runtime_config()


def _telegram_url(method):
    return f"https://api.telegram.org/bot{runtime_config().get('TG_BOT_TOKEN', '')}/{method}"


def _http_error(result):
    return f"status={result.status_code} type={result.error_type} detail={result.error or result.response_text}"


def chunk_message(text: str, max_len: int = MAX_MESSAGE_LEN) -> list[str]:
    """Slice text without discarding spaces, line breaks or Markdown markers."""
    if max_len < 1:
        raise ValueError("max_len must be positive")
    return [text[start:start + max_len] for start in range(0, len(text), max_len)]


def _telegram_post(method, payload):
    from core.http_client import post_json_with_retry

    return post_json_with_retry(
        _telegram_url(method), json_body=payload, timeout=(5, 10), **TELEGRAM_RETRY
    )


def _telegram_get(params, timeout, **retry):
    from core.http_client import get_with_retry

    return get_with_retry(_telegram_url("getUpdates"), params=params, timeout=timeout, **retry)


def _is_markdown_parse_error(result):
    if result.status_code != 400:
        return False
    body = result.response_json
    description = body.get("description", "") if isinstance(body, dict) else ""
    return "parse entities" in f"{description} {result.response_text}".lower()


def send_message(text, chat_id, *, markdown=True):
    parts = chunk_message(text)
    for part in parts:
        payload = {"chat_id": chat_id, "text": part}
        formatted = markdown and len(parts) == 1
        try:
            result = _telegram_post("sendMessage", {**payload, "parse_mode": "Markdown"} if formatted else payload)
            if formatted and _is_markdown_parse_error(result):
                result = _telegram_post("sendMessage", payload)
            if not result.ok:
                print(f"发送消息失败: {_http_error(result)}", flush=True)
        except Exception as exc:
            print(f"发送消息失败: {exc}", flush=True)


def send_document(path, chat_id, caption, expected_stat=None, *, file_bytes=None):
    from core.http_client import post_file_with_retry

    if file_bytes is None:
        file_bytes = _read_report_bytes(path, expected_stat)
    result = post_file_with_retry(
        _telegram_url("sendDocument"),
        data={"chat_id": str(chat_id), "caption": caption[:1024]},
        file_field="document", file_path=str(path), file_bytes=file_bytes, timeout=(10, 60), **TELEGRAM_RETRY,
    )
    if not result.ok:
        raise RuntimeError(_http_error(result))


def _read_watchlist():
    try:
        value = read_report_json(BASE_DIR / "target_stocks.json")
    except FileNotFoundError:
        return {}, ()
    codes = report_codes(value)
    if codes is None:
        raise ValueError("监控列表格式无效")
    return value if isinstance(value, dict) else {}, codes


def _atomic_write(path, text):
    temp_path = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    out = temp_path.open("x", encoding="utf-8")
    try:
        with out:
            try:
                mode = stat.S_IMODE(path.stat().st_mode)
            except FileNotFoundError:
                pass
            else:
                os.fchmod(out.fileno(), mode)
            out.write(text)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temp_path, path)
    finally:
        temp_path.unlink(missing_ok=True)

    dir_fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def save_offset(offset: int):
    _atomic_write(OFFSET_FILE, str(offset))


def _load_offset():
    try:
        return max(0, int(OFFSET_FILE.read_text(encoding="utf-8")))
    except (OSError, ValueError):
        return 0


def _stock_name(code):
    from data_fetcher import get_stock_name

    return get_stock_name(code)


def _check_cancel():
    if cancel_event.is_set():
        raise TaskCancelled


class TaskCancelled(Exception):
    pass


def _progress(progress, detail, total=None):
    with jobs_ready:
        if active_job is not None:
            active_job.update(progress=progress, detail=detail)
            if total is not None:
                active_job["total"] = total


def _add_codes(chat_id, codes, *, batch=False):
    try:
        _, current_codes = _read_watchlist()
    except (OSError, ValueError, RecursionError):
        return send_message("❌ 无法读取有效的监控列表", chat_id)
    candidates = {}
    invalid = duplicate = 0
    for index, raw in enumerate(codes, 1):
        if batch:
            _check_cancel()
            _progress(index, "校验股票代码")
        code = parse_stock_code(raw)
        if code is None:
            invalid += 1
        elif code in candidates or code in current_codes:
            duplicate += 1
        else:
            name = _stock_name(code)
            if name and name != code:
                candidates[code] = name
            else:
                invalid += 1
    if batch:
        _check_cancel()
    with stocks_lock:
        try:
            data, current_codes = _read_watchlist()
        except (OSError, ValueError, RecursionError):
            return send_message("❌ 无法读取有效的监控列表", chat_id)
        added = [code for code in candidates if code not in current_codes]
        duplicate += len(candidates) - len(added)
        if added:
            current_codes = (*current_codes, *added)
            _atomic_write(BASE_DIR / "target_stocks.json", json.dumps({**data, "codes": current_codes}))
        count = len(current_codes)

    if added:
        names = ", ".join(candidates[code] for code in added)
        msg = f"✅ 添加成功 ({len(added)}): {names}\n当前监控: {count} 只"
    else:
        msg = f"⚠️ 未添加新股票 (重复: {duplicate}, 无效: {invalid})\n当前监控: {count} 只"
    send_message(msg, chat_id, markdown=False)


def cmd_add(chat_id, args):
    if not args:
        return send_message("❌ 用法: /add 600519 000001", chat_id)
    if len(args) > 1:
        return enqueue_job(chat_id, "add_batch", args, total=len(args))
    _add_codes(chat_id, args)


def cmd_remove(chat_id, args):
    if not args:
        return send_message("❌ 用法: /remove 600519 000001", chat_id)
    requested = {code for raw in args if (code := parse_stock_code(raw)) is not None}
    with stocks_lock:
        try:
            data, codes = _read_watchlist()
        except (OSError, ValueError, RecursionError):
            return send_message("❌ 无法读取有效的监控列表", chat_id)
        removed = [code for code in codes if code in requested]
        if removed:
            codes = [code for code in codes if code not in removed]
            _atomic_write(BASE_DIR / "target_stocks.json", json.dumps({**data, "codes": codes}))
    if removed:
        return send_message(f"🗑️ 已移除: {', '.join(removed)}\n剩余监控: {len(codes)} 只", chat_id, markdown=False)
    send_message("⚠️ 指定股票均不在监控列表中", chat_id)


def cmd_list(chat_id):
    try:
        _, codes = _read_watchlist()
    except (OSError, ValueError, RecursionError):
        return send_message("❌ 无法读取有效的监控列表", chat_id)
    if codes:
        rows = [f"{index}. {code} - {_stock_name(code)}" for index, code in enumerate(codes, 1)]
        return send_message("\n".join(["📋 当前监控列表", *rows, f"共 {len(codes)} 只股票"]), chat_id, markdown=False)
    send_message(NO_STOCKS, chat_id)


def _run_script(script, *args, **options):
    return subprocess.run(
        ["/usr/bin/env", "bash", str(BASE_DIR / script), *args],
        cwd=BASE_DIR, encoding="utf-8", errors="replace", **options,
    )


def _report_artifact(raw_path):
    if raw_path:
        try:
            raw = BASE_DIR / raw_path
            path = raw.resolve(strict=True)
            metadata = path.stat()
            if (
                path.is_relative_to(BASE_DIR) and path.suffix == ".md" and not raw.is_symlink()
                and stat.S_ISREG(metadata.st_mode) and metadata.st_size > 0
            ):
                return path, metadata
        except (OSError, ValueError, RuntimeError):
            pass
    return None


def _same_report_stat(current, expected):
    return (os.path.samestat(current, expected)
            and current.st_size == expected.st_size
            and current.st_mtime_ns == expected.st_mtime_ns)


def _read_report_bytes(path, metadata):
    if path.is_symlink():
        raise RuntimeError("report file changed before upload")
    with path.open("rb") as report:
        if not _same_report_stat(os.fstat(report.fileno()), metadata):
            raise RuntimeError("report file changed before upload")
        content = report.read()
        if not _same_report_stat(os.fstat(report.fileno()), metadata):
            raise RuntimeError("report file changed during validation")
    return content


def _report_matches_task(artifact, day, expected_codes, *, single, digest):
    try:
        content = _read_report_bytes(*artifact)
    except (OSError, RuntimeError):
        return None
    if hashlib.sha256(content).hexdigest() != digest:
        return None
    success = validated_card_count(content, day, expected_codes, single=single)
    return (content, success) if success is not None else None


def _run_registered_task(task_name, args=()):
    single = task_name == ANALYSES["analyze"][0]
    if single:
        code = parse_stock_code(args[0]) if len(args) == 1 else None
        if code is None:
            return 1, {"TASK_ERROR": "INVALID_STOCK_CODE"}, None
        args = (code,)
    elif args or task_name not in (ANALYSES["run"][0], ANALYSES["watchlist"][0]):
        return 1, {"TASK_ERROR": "TASK_NOT_ALLOWED"}, None

    now = report_pit.market_now()
    day = now.date()
    if single:
        source = {"codes": [code]}
    else:
        evening = task_name == ANALYSES["run"][0]
        try:
            if evening:
                source = read_report_json(BASE_DIR / "evening_review_stocks.json")
                day = report_pit.source_day(source)
                if day is None or report_pit.evening_report_available_at(source, report_pit.PITCutoff(now, day)) is None:
                    return 1, {"TASK_ERROR": "INVALID_TASK_REPORT"}, None
            else:
                metadata, codes = _read_watchlist()
                if not codes:
                    return 1, {"TASK_ERROR": "NO_STOCKS"}, None
                source = {**metadata, "codes": list(codes)}
        except (OSError, ValueError, RecursionError):
            return 1, {"TASK_ERROR": "INVALID_TASK_REPORT"}, None
    expected_codes = report_codes(source)
    if not expected_codes:
        return 1, {"TASK_ERROR": "INVALID_TASK_REPORT"}, None

    with (
        tempfile.NamedTemporaryFile(mode="w", encoding="utf-8") as request,
        tempfile.TemporaryFile(mode="w+t", encoding="utf-8", errors="replace") as output,
    ):
        json.dump({"as_of": now.isoformat(), "source": source}, request)
        request.flush()
        try:
            # The wrapper owns the lock and per-task timeout.
            result = _run_script("ops/task_runner.sh", task_name, *args, "--report-request", request.name,
                                 stdout=output, stderr=subprocess.STDOUT)
        except OSError as exc:
            print(f"TG runner launch failed task={task_name}: {exc}", flush=True)
            return 1, {"TASK_ERROR": "TASK_LAUNCH_FAILED"}, None
        output.seek(0)
        markers = {}
        for line in output:
            key, sep, value = line.partition("=")
            if sep and key in {"TASK_RESULT_REPORT", "TASK_RESULT_REPORT_SHA256",
                               "TASK_RESULT_NAME", "TASK_RESULT_ELAPSED", "TASK_ERROR"}:
                if key in markers:
                    return 1, {"TASK_ERROR": "INVALID_TASK_REPORT"}, None
                markers[key] = value.strip()

    if result.returncode:
        return result.returncode, markers, None
    artifact = _report_artifact(markers.get("TASK_RESULT_REPORT"))
    validated = None if artifact is None else _report_matches_task(
        artifact, day, expected_codes, single=single, digest=markers.get("TASK_RESULT_REPORT_SHA256"),
    )
    if validated is None:
        return 1, {"TASK_ERROR": "INVALID_TASK_REPORT"}, None
    content, success = validated
    return 0, markers, (artifact[0], content, len(expected_codes), success)


def _analysis_job(chat_id, kind, args):
    task_name, label, eta = ANALYSES[kind]
    metric = f"bot.{kind}"
    inc(f"{metric}.total")
    _check_cancel()
    _progress(0, f"执行 {task_name}")
    send_message(f"🔄 正在执行{label} {' '.join(args)}\n⏱️ ETA: {eta}", chat_id, markdown=False)
    started = time.monotonic()
    rc, markers, artifact = _run_registered_task(task_name, args)
    _check_cancel()
    if rc:
        inc(f"{metric}.fail")
        detail = markers.get("TASK_ERROR", "").split(":", 1)[0].strip()[:80]
        if detail == "NO_STOCKS":
            return send_message(NO_STOCKS, chat_id)
        return send_message(
            f"❌ {label}失败\n任务: {task_name}\n退出码: {rc} {detail}\n请查看服务器 task_runner.log。",
            chat_id, markdown=False,
        )

    path, content, total, success = artifact
    elapsed = time.monotonic() - started
    observe_ms(f"{metric}.ms", elapsed * 1000)
    mark_success(metric)
    title = label
    if kind == "analyze":
        name = (markers.get("TASK_RESULT_NAME") or args[0])[:80]
        title = f"{name} ({args[0]}) 深度分析报告"
    if success == total:
        try:
            send_document(path, chat_id, f"📄 {title}", file_bytes=content)
        except Exception as exc:
            print(f"发送分析文档失败: {exc}", flush=True)
            return send_message(f"⚠️ {label}已完成，文档发送失败。", chat_id, markdown=False)
    if kind == "analyze":
        _progress(1, "单股报告已生成")
        return send_message(f"✅ 分析完成: {name} ({args[0]})\n⏱️ 耗时: {int(elapsed)}s\n📄 详见报告文件",
                            chat_id, markdown=False)
    status = "✅" if success == total else "⚠️"
    send_message(
        f"{status} {label}完成\n📈 共分析 {total} 只股票，{success} 只通过质量审核\n"
        f"⏱️ 耗时: {int(elapsed)}s\n📄 报告: {path.name}",
        chat_id, markdown=False,
    )


def _market_job(chat_id):
    from data_fetcher import get_market_summary

    send_message("📊 正在获取市场数据...", chat_id)
    try:
        send_message(get_market_summary(), chat_id)
    except Exception as exc:
        send_message(f"❌ 获取失败: {str(exc)[:500]}", chat_id, markdown=False)


def _run_job(kind, chat_id, args):
    if kind in ANALYSES:
        _analysis_job(chat_id, kind, args)
    elif kind == "add_batch":
        _add_codes(chat_id, args, batch=True)
    elif kind == "market":
        _market_job(chat_id)


def _worker_alive():
    return worker_thread is not None and worker_thread.is_alive()


def enqueue_job(chat_id, kind, args=(), *, total=0):
    if not _worker_alive():
        return send_message("❌ 后台任务线程未运行，请联系管理员或稍后重试", chat_id)
    key = kind, chat_id, tuple(args)
    with jobs_ready:
        depth = len(pending_jobs)
        if (active_job and active_job.get("key") == key) or any(job[:3] == key for job in pending_jobs):
            receipt = f"ℹ️ 相同任务已在队列中或正在执行: {kind}"
        elif depth >= MAX_JOB_QUEUE_SIZE:
            receipt = f"⚠️ 任务队列已满（最多{MAX_JOB_QUEUE_SIZE}个），请稍后重试"
        else:
            pending_jobs.append((*key, total))
            jobs_ready.notify()
            receipt = f"✅ 任务已入队: {kind}\n📦 当前队列长度: {depth + 1}"
    send_message(receipt, chat_id, markdown=False)


def _worker_loop():
    global active_job
    while True:
        with jobs_ready:
            jobs_ready.wait_for(lambda: pending_jobs)
            kind, chat_id, args, total = pending_jobs.popleft()
            cancel_event.clear()
            active_job = {"key": (kind, chat_id, args), "type": kind, "started_at": time.monotonic(),
                          "progress": 0, "total": total, "detail": ""}
        try:
            _run_job(kind, chat_id, args)
        except TaskCancelled:
            progress, total = active_job["progress"], active_job["total"]
            count = f" ({progress}/{total})" if total else ""
            send_message(f"🛑 任务已取消: {kind}{count}", chat_id, markdown=False)
        except Exception as exc:
            print(f"[worker] job failed type={kind} chat_id={chat_id}: {exc}", flush=True)
            send_message(f"❌ 后台任务失败: {str(exc)[:500]}", chat_id, markdown=False)
        finally:
            with jobs_ready:
                active_job = None
                cancel_event.clear()


def cmd_analyze(chat_id, args):
    code = parse_stock_code(args[0]) if len(args) == 1 else None
    if code is None:
        return send_message(ANALYZE_USAGE, chat_id)
    enqueue_job(chat_id, "analyze", (code,), total=1)


def cmd_watchlist(chat_id):
    try:
        _, codes = _read_watchlist()
    except (OSError, ValueError, RecursionError):
        return send_message("❌ 无法读取有效的监控列表", chat_id)
    total = len(codes)
    if total:
        return enqueue_job(chat_id, "watchlist", total=total)
    send_message(NO_STOCKS, chat_id)


def _is_admin(chat_id):
    return str(chat_id) == str(runtime_config().get("TG_CHAT_ID"))


def _require_admin(chat_id):
    if _is_admin(chat_id):
        return True
    send_message("⛔ 权限不足", chat_id)
    return False


def cmd_restart(chat_id):
    if _require_admin(chat_id):
        send_message("👋 进程即将退出，等待守护服务拉起。", chat_id)
        raise SystemExit(0)


def cmd_kill(chat_id):
    if not _require_admin(chat_id):
        return
    with jobs_ready:
        drained = len(pending_jobs)
        pending_jobs.clear()
        kind = active_job["type"] if active_job else None
        if kind is not None:
            cancel_event.set()
    status = f"🛑 已请求取消任务: {kind}" if kind else "ℹ️ 当前无运行任务"
    send_message(f"{status}\n🧹 已清理等待任务: {drained}", chat_id, markdown=False)


def cmd_clear(chat_id):
    global current_offset
    if not _require_admin(chat_id):
        return
    try:
        result = _telegram_get({"offset": -1, "limit": 1}, (5, 10), **TELEGRAM_RETRY)
        updates = _updates(result)
        if updates:
            latest_id = max(current_offset, updates[-1]["update_id"] + 1)
            save_offset(latest_id)
            current_offset = latest_id
            send_message(f"✅ 消息队列已清空\nOffset 更新至: {latest_id}", chat_id)
        else:
            send_message("⚠️ 队列已是最新，无需清理", chat_id)
    except Exception as exc:
        send_message(f"❌ 清理失败: {str(exc)[:500]}", chat_id, markdown=False)


def _memory_usage():
    try:
        for line in Path("/proc/self/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return "N/A"


def _time_text(timestamp):
    return timestamp.isoformat(sep=" ", timespec="seconds") if timestamp else "N/A"


def cmd_status(chat_id):
    with jobs_ready:
        job = active_job.copy() if active_job is not None else None
        cancel_requested = cancel_event.is_set()
        queued = len(pending_jobs)
    job_text = "(idle)"
    if job:
        elapsed = int(time.monotonic() - job["started_at"])
        progress = f"{job['progress']}/{job['total']}" if job["total"] else "N/A"
        job_text = f"{job['type']} | elapsed={elapsed}s | progress={progress} | {job['detail']}"

    snapshot = get_snapshot()
    uptime = str(datetime.datetime.now(MARKET_TZ) - start_time).split(".")[0]
    lines = [
        "✅ 系统运行正常",
        f"⏱️ 运行时长: {uptime} | 启动时间: {_time_text(start_time)}",
        f"🧠 内存占用: {_memory_usage()}",
        f"worker: {'alive' if _worker_alive() else 'dead'}",
        f"active_job: {job_text}",
        f"queue_length: {queued} | cancel_requested: {cancel_requested}",
        f"last_poll_success: {_time_text(last_poll_success_time)}",
        f"last_update_processed: {_time_text(last_update_processed_time)}",
        "📌 任务最近成功 / 总次数",
    ]
    for kind in ("run", "watchlist", "analyze"):
        last = snapshot.get("last_success", {}).get(f"bot.{kind}", "N/A")
        count = snapshot.get("counters", {}).get(f"bot.{kind}.total", 0)
        lines.append(f"{kind}: {last} / {count}")
    send_message("\n".join(lines), chat_id, markdown=False)


SCRIPT_JOBS = {
    "force_review": ("run_reflection.sh", "深度复盘", "REFLECTION_MAX_RUNTIME_SEC", 5400, "10-25 分钟"),
    "evening_review": ("ops/run_evening_review.sh", "晚间解盘", "EVENING_MAX_RUNTIME_SEC", 5400, "1-3 分钟"),
    "review_boost": ("ops/run_review_boost.sh", "解盘能力提升", "REVIEW_BOOST_MAX_RUNTIME_SEC", 3600, "2-5 分钟"),
    "mq_data": ("ops/run_mq_data_push.sh", "MQ 模拟盘数据文档", "MQ_DATA_PUSH_TIMEOUT_SEC", 1200, "10-60 秒"),
}


def _timeout_seconds(key, default):
    try:
        value = int(os.getenv(key) or runtime_config().get(key) or default)
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def _run_script_job(chat_id, kind, args):
    script, label, timeout_key, default, _ = SCRIPT_JOBS[kind]
    timeout = _timeout_seconds(timeout_key, default) + 60
    env = None
    if kind == "force_review":
        # The wrapper runs MQ enrichment before the separately timed reflection.
        timeout = _timeout_seconds("REFLECTION_OUTER_TIMEOUT_SEC", timeout - 60) + (
            _timeout_seconds("MQ_ENRICH_TIMEOUT_SEC", 1800) + 90
        )
        # The report producer uses local time for the dated filename.
        env = {**os.environ, "TZ": "Asia/Shanghai"}
    try:
        result = _run_script(script, *args, capture_output=True, timeout=timeout, env=env)
        if result.returncode == 124:
            return send_message(f"❌ {label}超时", chat_id)
        if result.returncode:
            error = (result.stderr or result.stdout or "无错误日志")[-500:]
            return send_message(f"❌ {label}失败\n{error}", chat_id, markdown=False)

        if kind != "force_review":
            return send_message(f"✅ {label}已生成并发送！", chat_id)
        today = datetime.datetime.now(MARKET_TZ).date().isoformat()
        send_message("✅ 深度复盘完成，V8.0 记忆已更新。", chat_id)
        report = _report_artifact(f"reports/training_report/training_report_{today}.md")
        if report is not None:
            path, report_stat = report
            send_document(path, chat_id, "📄 V8 进化复盘报告", report_stat)
        else:
            send_message("⚠️ 复盘成功，但未找到报告文件。", chat_id)
    except subprocess.TimeoutExpired:
        send_message(f"❌ {label}超时（超过{timeout}秒）", chat_id)
    except Exception as exc:
        send_message(f"❌ {label}异常: {str(exc)[:500]}", chat_id, markdown=False)


def trigger_script(chat_id, kind):
    args = ()
    if kind == "mq_data":
        if not _require_admin(chat_id):
            return
        args = ("--chat-id", str(chat_id), "--source", "manual-tg")
    _, label, _, _, eta = SCRIPT_JOBS[kind]
    key = kind, chat_id
    with jobs_ready:
        already_running = key in script_jobs_in_flight
        script_jobs_in_flight.add(key)
    if already_running:
        return send_message(f"ℹ️ 相同任务已受理（{label}）", chat_id, markdown=False)

    def run():
        try:
            _run_script_job(chat_id, kind, args)
        finally:
            with jobs_ready:
                script_jobs_in_flight.discard(key)

    try:
        send_message(f"🔄 {label}任务已受理，预计 {eta}。", chat_id)
        threading.Thread(target=run, daemon=True).start()
    except Exception:
        with jobs_ready:
            script_jobs_in_flight.discard(key)
        raise


def _format_number(value, decimals):
    try:
        return f"{float(value):.{decimals}f}"
    except (TypeError, ValueError, OverflowError):
        return "N/A"


def cmd_quant_herd(chat_id):
    if not _is_admin(chat_id):
        return
    try:
        signal = load_herd_signal(
            max_staleness_days=1,
            path=BASE_DIR / "data/quant_herd_signal.json",
            cutoff=daemon_pit.PITCutoff(report_pit.market_now()),
        )
        if signal["meta"]["exists"] is False:
            return send_message(
                f"Herd signal not found. Run {BASE_DIR / 'ops/run_quant_herd.sh'} first.", chat_id, markdown=False,
            )
        stale = signal["stale"]
        lines = [
            f"[Quant Herd Signal] {signal['date']}",
            f"Signal: {'N/A' if stale else signal['signal']}",
            f"Source: {signal['_source']} | Stale: {'YES' if stale else 'NO'}",
        ]
        if stale:
            lines.extend(f"Stale {label}: {signal[key]}" for label, key in (
                ("reason", "_stale_reason"), ("at", "_stale_at"),
            ) if signal[key])
        else:
            uniqueness = signal["uniqueness"]
            holding = ", ".join(signal["holding"]) or "(none)"
            ratio = _format_number(uniqueness.get("ratio"), 2)
            lines.extend((
                f"Holding: {holding}",
                f"Uniqueness: {uniqueness.get('status', 'N/A')} | ratio: {ratio}",
            ))
            for key in ("top1", "top2"):
                if uniqueness.get(key):
                    amount = _format_number(uniqueness.get(f"{key}_amount"), 1)
                    lines.append(f"{key.capitalize()}: {uniqueness.get(f'{key}_name', '')}({uniqueness[key]}) {amount}亿")
            candidates = signal["layer2_candidates"]
            lines.append(f"L2 candidates: {len(candidates)}")
            for item in candidates[:5]:
                amount = _format_number(item.get("turnover_amount"), 1)
                turnover = _format_number(item.get("turnover_rate"), 1)
                volume = _format_number(item.get("volume_ratio"), 1)
                lines.append(
                    f"  {item['name']}({item['code']}) score={item['score']} amount={amount}亿 tr={turnover}% vr={volume}"
                )
            lines.append(f"Generated: {signal['generated_at']}")
        attempts = []
        for item in signal["_source_attempts"][:3]:
            detail = f"({item['error']})" if item["error"] else ""
            attempts.append(f"{item['source'] or '?'}:{'ok' if item['ok'] else 'fail'}{detail}")
        if attempts:
            lines.append("Attempts: " + " | ".join(attempts))
        excluded = signal["meta"].get("excluded_candidates")
        if excluded:
            lines.append("Excluded candidates: " + " | ".join(f"{code}: {reason}" for code, reason in sorted(excluded.items())))
        send_message("\n".join(lines), chat_id, markdown=False)
    except Exception as exc:
        send_message(f"Herd signal error: {str(exc)[:500]}", chat_id, markdown=False)


def cmd_help(chat_id):
    rows = [f"/{name}{usage} - {description}" for name, (description, _, usage) in COMMANDS.items()]
    send_message("\n".join(["📖 指令手册", *rows]), chat_id, markdown=False)


COMMANDS = {
    "start": ("开始菜单", cmd_help, ""),
    "help": ("查看帮助", cmd_help, ""),
    "analyze": ("深度分析单只股票", cmd_analyze, " 600519"),
    "run": ("读取晚间解盘并分析", partial(enqueue_job, kind="run"), ""),
    "watchlist": ("分析监控列表", cmd_watchlist, ""),
    "add": ("添加自选股", cmd_add, " 600519 000001"),
    "remove": ("删除自选股", cmd_remove, " 600519"),
    "list": ("查看自选股", cmd_list, ""),
    "market": ("查看大盘与热点", partial(enqueue_job, kind="market", total=1), ""),
    "status": ("查看运行状态", cmd_status, ""),
    "restart": ("重启服务 (Admin)", cmd_restart, ""),
    "clear": ("清空消息队列 (Admin)", cmd_clear, ""),
    "kill": ("取消后台任务并清空等待队列 (Admin)", cmd_kill, ""),
    "force_review": ("手动触发进化复盘", partial(trigger_script, kind="force_review"), ""),
    "evening_review": ("手动触发晚间解盘", partial(trigger_script, kind="evening_review"), ""),
    "review_boost": ("手动触发解盘能力提升", partial(trigger_script, kind="review_boost"), ""),
    "mq_data": ("查询并发送 MQ 模拟盘数据文档 (Admin)", partial(trigger_script, kind="mq_data"), ""),
    "herd": ("查看量化抱团信号 (Admin)", cmd_quant_herd, ""),
}


def register_commands():
    commands = [{"command": name, "description": entry[0]} for name, entry in COMMANDS.items()]
    try:
        result = _telegram_post("setMyCommands", {"commands": commands})
        print("✅ 菜单命令注册成功" if result.ok else f"⚠️ 菜单注册失败: {_http_error(result)}")
    except Exception as exc:
        print(f"⚠️ 菜单注册异常: {exc}")


def handle_message(update):
    try:
        message = update.get("message") or {}
        chat_id = (message.get("chat") or {}).get("id")
        text = message.get("text")
        if type(chat_id) is not int or not isinstance(text, str) or not _is_admin(chat_id):
            return
        text = text.lstrip()
        if not text.startswith("/"):
            return
        if len(text) > 4096:
            return send_message("❌ 指令过长", chat_id)
        parts = text[1:].split(maxsplit=1)
        if not parts:
            return
        command = parts[0].lower()
        entry = COMMANDS.get(command)
        if entry is None:
            return send_message(f"❓ 未知指令: /{command[:40]}\n使用 /help 查看可用指令", chat_id, markdown=False)
        _, handler, usage = entry
        if usage:
            handler(chat_id, parts[1].split() if len(parts) > 1 else [])
        else:
            handler(chat_id)
    except Exception as exc:
        print(f"处理消息失败: {exc}", flush=True)


def _updates(result):
    if not result.ok:
        raise RuntimeError(_http_error(result))
    response = result.response_json
    if not isinstance(response, dict) or not response.get("ok") or not isinstance(response.get("result"), list):
        raise RuntimeError("invalid getUpdates response")
    return response["result"]


def poll():
    global current_offset, last_poll_success_time, last_update_processed_time
    current_offset = _load_offset()
    print(f"🤖 Telegram Bot 已启动 (Offset: {current_offset})", flush=True)
    consecutive_errors = 0
    while True:
        try:
            result = _telegram_get({"offset": current_offset, "timeout": 30}, (5, 35), max_retries=0)
            if not result.ok and result.error_type == "timeout":
                consecutive_errors = 0
                continue
            updates = _updates(result)
            consecutive_errors = 0
            last_poll_success_time = datetime.datetime.now(MARKET_TZ)
            for update in updates:
                offset = update["update_id"] + 1
                if offset <= current_offset:
                    continue
                try:
                    save_offset(offset)
                except OSError as exc:
                    print(f"[offset] save failed, exiting before handling update: {exc}", flush=True)
                    raise SystemExit(1) from exc
                current_offset = offset
                handle_message(update)
                last_update_processed_time = datetime.datetime.now(MARKET_TZ)
        except Exception as exc:
            consecutive_errors += 1
            if consecutive_errors == 1 or consecutive_errors % 5 == 0:
                print(f"轮询错误 x{consecutive_errors}: {exc}", flush=True)
            time.sleep(2 ** min(consecutive_errors, 5))


def _heartbeat_loop():
    while True:
        try:
            HEARTBEAT_FILE.touch()
        except OSError as exc:
            print(f"[heartbeat] update failed: {exc}", flush=True)
        time.sleep(HEARTBEAT_INTERVAL_SEC)


def main():
    global worker_thread
    ok, message = validate_config(runtime_config())
    if not ok:
        print(f"❌ 配置校验失败: {message}")
        return 1
    HEARTBEAT_FILE.touch()
    threading.Thread(target=_heartbeat_loop, name="tg-heartbeat", daemon=True).start()
    worker_thread = threading.Thread(target=_worker_loop, name="tg-heavy-worker", daemon=True)
    worker_thread.start()
    register_commands()
    poll()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
