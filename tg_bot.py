import os
import pathlib
BASE_DIR = pathlib.Path(__file__).parent
HEARTBEAT_FILE = BASE_DIR / ".heartbeat"
OFFSET_FILE = BASE_DIR / "bot_offset.json"
OFFSET_TMP_FILE = BASE_DIR / "bot_offset.json.tmp"
def update_heartbeat(): HEARTBEAT_FILE.touch()
import time
import datetime
import json
import threading
import sys # Added for restart
import subprocess  # [V8.0] for force_review
import tempfile
from queue import Empty, Full, Queue
from data_fetcher import get_500day_csv, get_stock_name, get_stock_news, get_market_summary
from stock_analyzer import StockTrendAnalyzer
from concept_db import get_concept_tag
from llm_strategy import FusionStrategy
from core.config_loader import load_runtime_config, validate_config
from core.metrics import inc, observe_ms, mark_success, get_snapshot
from core.risk_control import apply_risk_policy
from core.http_client import get_with_retry, post_file_with_retry, post_json_with_retry
try:
    from core.herd_signal_loader import load_herd_signal
except Exception:
    def load_herd_signal(max_staleness_days: int = 1):  # type: ignore[override]
        signal_path = pathlib.Path("/opt/daily_stock_analysis/data/quant_herd_signal.json")
        if not signal_path.exists():
            return {
                "signal": "WAIT",
                "holding": [],
                "layer2_candidates": [],
                "uniqueness": {},
                "_stale": True,
                "stale": True,
                "_stale_reason": "missing_signal_file",
                "meta": {"exists": False},
            }
        try:
            hs = json.loads(signal_path.read_text(encoding="utf-8"))
            if not isinstance(hs, dict):
                hs = {}
        except Exception:
            hs = {}
        hs.setdefault("signal", "WAIT")
        hs.setdefault("holding", [])
        hs.setdefault("layer2_candidates", [])
        hs.setdefault("uniqueness", {})
        hs.setdefault("meta", {"exists": True})
        hs.setdefault("stale", bool(hs.get("_stale", False)))
        return hs

config = load_runtime_config()
BOT_TOKEN = config.get("TG_BOT_TOKEN")
API_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"
TG_CHAT_ID = config.get("TG_CHAT_ID")



def _safe_positive_int(value, default: int) -> int:
    try:
        iv = int(str(value).strip())
        return iv if iv > 0 else default
    except Exception:
        return default

REFLECTION_CMD_TIMEOUT_SEC = _safe_positive_int(config.get("REFLECTION_MAX_RUNTIME_SEC", "5400"), 5400)
# Keep bot timeout slightly larger than script timeout to avoid bot-side premature timeout.
EVENING_CMD_TIMEOUT_SEC = _safe_positive_int(config.get("EVENING_MAX_RUNTIME_SEC", "5400"), 5400) + 60
REVIEW_BOOST_CMD_TIMEOUT_SEC = _safe_positive_int(config.get("REVIEW_BOOST_MAX_RUNTIME_SEC", "3600"), 3600) + 60
MQ_DATA_CMD_TIMEOUT_SEC = _safe_positive_int(config.get("MQ_DATA_PUSH_TIMEOUT_SEC", "1200"), 1200) + 60
ALLOWED_TG_RUNNER_TASKS = frozenset({
    "evening_stock_analysis_manual",
    "watchlist_fusion_manual",
    "single_stock_analysis_manual",
})

start_time = datetime.datetime.now()
current_offset = 0  # [Ver 6.9 Fix] Global offset for cmd_restart
is_running = False
last_run_time = None
last_run_count = 0
MAX_JOB_QUEUE_SIZE = 5
HEARTBEAT_INTERVAL_SEC = 15
cancel_event = threading.Event()
state_lock = threading.Lock()
job_queue = Queue(maxsize=MAX_JOB_QUEUE_SIZE)
active_job = None
worker_thread = None
heartbeat_thread = None
last_poll_success_time = None
last_update_processed_time = None


class TaskCancelledException(Exception):
    """Raised when admin requests cancellation for active background job."""


def classify_error(err: Exception) -> str:
    txt = str(err).lower()
    if "timeout" in txt:
        return "LLM_TIMEOUT"
    if "config" in txt or "token" in txt:
        return "CONFIG_ERROR"
    if "data" in txt or "akshare" in txt or "decode" in txt:
        return "DATA_SOURCE_ERROR"
    if "file" in txt or "path" in txt:
        return "FILE_OUTPUT_ERROR"
    return "UNKNOWN_ERROR"


def task_notice(chat_id, phase, task, eta='~N/A', detail=''):
    msg = f"🔄 [{task}] {phase}\n⏱️ ETA: {eta}"
    if detail:
        msg += f"\n🧾 {detail}"
    send_message(msg, chat_id)


def send_message(text, chat_id):
    try:
        payload = {"chat_id": chat_id, "text": text, "parse_mode": "Markdown"}
        result = post_json_with_retry(
            f"{API_BASE}/sendMessage",
            json_body=payload,
            timeout=(5, 10),
            max_retries=2,
            backoff_base_sec=0.6,
            backoff_factor=2.0,
            respect_retry_after=True,
        )
        if not result.ok:
            print(
                f"发送消息失败: status={result.status_code} type={result.error_type} detail={result.error or result.response_text}"
            )
    except Exception as e:
        print(f"发送消息失败: {e}")


def _extract_task_result(output: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for line in output.splitlines():
        if line.startswith("TASK_RESULT_") or line.startswith("TASK_ERROR="):
            key, _, value = line.partition("=")
            if key:
                result[key] = value.strip()
    return result


def _validate_task_report_path(raw_path: str):
    if not raw_path:
        return None, None
    try:
        raw = pathlib.Path(raw_path)
        candidate_raw = raw if raw.is_absolute() else BASE_DIR / raw
        base = BASE_DIR.resolve(strict=True)
        candidate = candidate_raw.resolve(strict=True)
    except OSError:
        return None, None

    if candidate == base or base not in candidate.parents:
        return None, None
    try:
        if candidate_raw.exists() and candidate_raw.is_symlink():
            return None, None
        if candidate.suffix != ".md":
            return None, None
        st = candidate.stat()
        if not candidate.is_file() or st.st_size <= 0:
            return None, None
    except OSError:
        return None, None
    return candidate, st


def _format_task_error(task_name: str, returncode: int, markers=None) -> str:
    markers = markers if isinstance(markers, dict) else {}
    task_error = str(markers.get("TASK_ERROR", "") or "")
    safe_error = task_error.split(":", 1)[0].strip()[:80]
    detail = f"\n错误类型: `{safe_error}`" if safe_error else ""
    return (
        "❌ *任务执行失败*\n"
        f"任务: `{task_name}`\n"
        f"退出码: `{returncode}`"
        f"{detail}\n"
        "请查看服务器 `task_runner.log`。"
    )


def _run_registered_task(task_name: str, extra_args=None):
    if task_name not in ALLOWED_TG_RUNNER_TASKS:
        print(f"TG runner rejected task={task_name}", flush=True)
        return {"ok": False, "returncode": 1, "markers": {"TASK_ERROR": "TASK_NOT_ALLOWED"}}

    cmd = ["/usr/bin/env", "bash", str(BASE_DIR / "ops/task_runner.sh"), task_name]
    if extra_args:
        cmd.extend(str(x) for x in extra_args)

    with tempfile.NamedTemporaryFile(
        mode="w+", encoding="utf-8", errors="replace", prefix="tg-task-", suffix=".log"
    ) as output_file:
        try:
            result = subprocess.run(
                cmd,
                cwd=str(BASE_DIR),
                stdout=output_file,
                stderr=subprocess.STDOUT,
                text=True,
            )
            rc = int(result.returncode)
        except OSError as e:
            print(f"TG runner launch failed task={task_name} err={e}", flush=True)
            return {"ok": False, "returncode": 1, "markers": {"TASK_ERROR": "TASK_LAUNCH_FAILED"}}

        output_file.flush()
        output_file.seek(0)
        output_text = output_file.read()

    markers = _extract_task_result(output_text)
    if rc != 0:
        print(f"TG runner failed task={task_name} rc={rc}", flush=True)
        return {"ok": False, "returncode": rc, "markers": markers}

    report_path, report_stat = _validate_task_report_path(markers.get("TASK_RESULT_REPORT", ""))
    if report_path is None or report_stat is None:
        print(f"TG runner missing or invalid report marker task={task_name}", flush=True)
        return {"ok": False, "returncode": 1, "markers": {**markers, "TASK_ERROR": "INVALID_TASK_REPORT"}}

    return {
        "ok": True,
        "returncode": 0,
        "markers": markers,
        "report_path": report_path,
        "report_stat": report_stat,
    }


def send_message_plain(text, chat_id):
    """Send plain text message without Markdown parse mode."""
    try:
        payload = {"chat_id": chat_id, "text": text}
        result = post_json_with_retry(
            f"{API_BASE}/sendMessage",
            json_body=payload,
            timeout=(5, 10),
            max_retries=2,
            backoff_base_sec=0.6,
            backoff_factor=2.0,
            respect_retry_after=True,
        )
        if not result.ok:
            print(
                f"发送纯文本消息失败: status={result.status_code} type={result.error_type} detail={result.error or result.response_text}"
            )
    except Exception as e:
        print(f"发送纯文本消息失败: {e}")



def send_document(file_path, chat_id, caption=None, expected_stat=None):
    try:
        path = pathlib.Path(file_path)
        if not path.exists():
            raise FileNotFoundError(file_path)
        if expected_stat is not None:
            current_stat = path.stat()
            expected_ino = getattr(expected_stat, "st_ino", None)
            if expected_ino is not None and current_stat.st_ino != expected_ino:
                raise RuntimeError("report file changed before upload")
            if current_stat.st_size != expected_stat.st_size:
                raise RuntimeError("report file changed before upload")

        data = {"chat_id": str(chat_id)}
        if caption:
            data["caption"] = caption

        result = post_file_with_retry(
            f"{API_BASE}/sendDocument",
            data=data,
            file_field="document",
            file_path=str(path),
            timeout=(10, 60),
            max_retries=2,
            backoff_base_sec=0.6,
            backoff_factor=2.0,
            respect_retry_after=True,
        )
        if not result.ok:
            raise RuntimeError(
                f"status={result.status_code} type={result.error_type} detail={result.error or result.response_text}"
            )
    except Exception as e:
        print(f"发送文档失败: {e}")
        raise


def register_commands():
    cmds = [
        {"command": "start", "description": "开始菜单"},
        {"command": "help", "description": "帮助手册"},
        {"command": "analyze", "description": "分析单只股票 (600xxx)"},
        {"command": "run", "description": "读取晚间解盘并分析"},
        {"command": "watchlist", "description": "分析监控列表"},
        {"command": "add", "description": "添加自选股"},
        {"command": "remove", "description": "删除自选股"},
        {"command": "list", "description": "查看自选股"},
        {"command": "market", "description": "大盘与情绪"},
        {"command": "status", "description": "运行状态/健康指标"},
        {"command": "restart", "description": "重启服务 (Admin)"},
        {"command": "clear", "description": "清空消息队列 (Admin)"},
        {"command": "kill", "description": "强制重启 (Admin)"},
        {"command": "force_review", "description": "[V8.0] 手动触发进化复盘"},
        {"command": "evening_review", "description": "手动触发晚间解盘"},
        {"command": "review_boost", "description": "手动触发解盘能力提升"},
        {"command": "mq_data", "description": "查询并发送MQ模拟盘数据文档 (Admin)"},
        {"command": "herd", "description": "查看量化抱团信号 (Admin)"},
    ]
    try:
        result = post_json_with_retry(
            f"{API_BASE}/setMyCommands",
            json_body={"commands": cmds},
            timeout=(5, 10),
            max_retries=2,
            backoff_base_sec=0.6,
            backoff_factor=2.0,
            respect_retry_after=True,
        )
        if result.ok:
            print("✅ 菜单命令注册成功")
        else:
            print(
                f"⚠️ 菜单命令注册失败: status={result.status_code} type={result.error_type} detail={result.error or result.response_text}"
            )
    except Exception as e:
        print(f"⚠️ 菜单命令注册异常: {e}")

def load_stocks():
    if not os.path.exists("target_stocks.json"):
        return {"codes": []}
    try:
        with open("target_stocks.json") as f: return json.load(f)
    except: return {"codes": []}

def save_stocks(data):
    with open("target_stocks.json", "w") as f: json.dump(data, f)


def save_offset(offset: int) -> None:
    with OFFSET_TMP_FILE.open("w") as f:
        f.write(str(int(offset)))
        f.flush()
        os.fsync(f.fileno())
    os.replace(OFFSET_TMP_FILE, OFFSET_FILE)
    dir_fd = os.open(str(BASE_DIR), os.O_DIRECTORY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)

def _worker_alive() -> bool:
    return worker_thread is not None and worker_thread.is_alive()


def _heartbeat_alive() -> bool:
    return heartbeat_thread is not None and heartbeat_thread.is_alive()


def _heartbeat_loop():
    while True:
        try:
            update_heartbeat()
        except Exception as e:
            print(f"[heartbeat] update failed: {e}", flush=True)
        time.sleep(HEARTBEAT_INTERVAL_SEC)


def start_heartbeat():
    global heartbeat_thread
    if _heartbeat_alive():
        return True
    heartbeat_thread = threading.Thread(target=_heartbeat_loop, daemon=True, name="tg-heartbeat")
    heartbeat_thread.start()
    time.sleep(0.2)
    if not heartbeat_thread.is_alive():
        print("❌ 心跳线程启动失败", flush=True)
        return False
    print("✅ 心跳线程已启动", flush=True)
    return True


def _queue_depth() -> int:
    try:
        return job_queue.qsize()
    except Exception:
        return 0


def _snapshot_active_job():
    with state_lock:
        if not active_job:
            return None
        return dict(active_job)


def _set_active_job(job_type, chat_id, total=0):
    global active_job, is_running
    with state_lock:
        active_job = {
            "type": str(job_type),
            "chat_id": int(chat_id),
            "started_at": time.time(),
            "progress": 0,
            "total": int(total or 0),
            "detail": "",
        }
    is_running = True


def _update_active_job(progress=None, total=None, detail=None):
    with state_lock:
        if not active_job:
            return
        if progress is not None:
            active_job["progress"] = int(progress)
        if total is not None:
            active_job["total"] = int(total)
        if detail is not None:
            active_job["detail"] = str(detail)


def _clear_active_job():
    global active_job, is_running
    with state_lock:
        active_job = None
    cancel_event.clear()
    is_running = False


def _check_cancel():
    if cancel_event.is_set():
        raise TaskCancelledException("任务已取消")


def _drain_pending_jobs():
    drained = 0
    while True:
        try:
            job_queue.get_nowait()
            job_queue.task_done()
            drained += 1
        except Empty:
            break
    return drained


def _ensure_worker_for_heavy(chat_id):
    if _worker_alive():
        return True
    send_message("❌ 后台任务线程未运行，请联系管理员或稍后重试", chat_id)
    return False


def _enqueue_job(chat_id, job_type, payload=None):
    if not _ensure_worker_for_heavy(chat_id):
        return False
    job = {
        "type": str(job_type),
        "chat_id": int(chat_id),
        "payload": payload or {},
        "timestamp": time.time(),
    }
    try:
        job_queue.put_nowait(job)
    except Full:
        send_message(f"⚠️ 任务队列已满（最多{MAX_JOB_QUEUE_SIZE}个），请稍后重试", chat_id)
        return False
    send_message(
        f"✅ 任务已入队: `{job_type}`\n📦 当前队列长度: {_queue_depth()}",
        chat_id,
    )
    return True


def _add_codes_impl(chat_id, codes, allow_cancel=False):
    if isinstance(codes, str):
        codes = [codes]
    codes = [c.strip() for c in codes if str(c).strip()]
    if not codes:
        return send_message("❌ 请提供股票代码\n用法: `/add 600519 000001`", chat_id)

    total = len(codes)
    _update_active_job(total=total, progress=0, detail="开始校验股票代码")
    data = load_stocks()
    current_codes = data.get("codes", [])
    added = []
    invalid = 0
    duplicated = 0

    for idx, code in enumerate(codes, 1):
        if allow_cancel:
            _check_cancel()
        _update_active_job(progress=idx, detail=f"校验 {code}")
        if not code.isdigit() or len(code) != 6:
            invalid += 1
            send_message(f"⚠️ `{code}` 格式错误，已跳过", chat_id)
            continue
        if code in current_codes:
            duplicated += 1
            continue

        name = get_stock_name(code)
        if allow_cancel:
            _check_cancel()
        if name == code:
            invalid += 1
            send_message(f"⚠️ `{code}` 无法获取名称/已退市，跳过", chat_id)
            continue

        current_codes.append(code)
        added.append(name)

    if not added:
        stock_count = len(current_codes)
        return send_message(
            f"⚠️ 未添加任何新股票 (重复: {duplicated}, 无效: {invalid})\n当前监控: {stock_count} 只",
            chat_id,
        )

    data["codes"] = current_codes
    save_stocks(data)
    msg = (
        f"✅ 批量添加成功 ({len(added)}):\n"
        + ", ".join(added)
        + f"\n\n当前监控: {len(current_codes)} 只"
    )
    send_message(msg, chat_id)


def cmd_add(chat_id, codes):
    if not codes:
        return send_message("❌ 请提供股票代码\n用法: `/add 600519 000001`", chat_id)

    if isinstance(codes, str):
        codes = [codes]
    codes = [c.strip() for c in codes if str(c).strip()]
    if len(codes) >= 2:
        return _enqueue_job(chat_id, "add_batch", {"codes": codes, "total": len(codes)})

    return _add_codes_impl(chat_id, codes, allow_cancel=False)

def cmd_remove(chat_id, codes):
    if not codes:
        return send_message("❌ 请提供股票代码\n用法: `/remove 600519 000001`", chat_id)

    if isinstance(codes, str): codes = [codes]
    
    data = load_stocks()
    current_codes = data.get("codes", [])
    removed = []
    
    for code in codes:
        code = code.strip()
        if code in current_codes:
            current_codes.remove(code)
            removed.append(code)
            
    if not removed:
        return send_message(f"⚠️ 指定股票均不在监控列表中", chat_id)
        
    data["codes"] = current_codes
    save_stocks(data)
    send_message(f"🗑️ 已批量移除 ({len(removed)}): {', '.join(removed)}\n剩余监控: {len(current_codes)} 只", chat_id)

def cmd_list(chat_id):
    data = load_stocks()
    codes = data.get("codes", [])
    if not codes:
        return send_message("📭 监控列表为空\n使用 `/add 600519` 添加股票", chat_id)
    lines = ["📋 *当前监控列表*\n"]
    for i, code in enumerate(codes, 1):
        name = get_stock_name(code)
        lines.append(f"{i}. `{code}` - {name}")
    lines.append(f"\n共 *{len(codes)}* 只股票")
    send_message("\n".join(lines), chat_id)

def get_daily_sentiment():
    """[Ver 6.3] 情报共享：读取晚间解盘情绪"""
    try:
        if os.path.exists("evening_review_stocks.json"):
            with open("evening_review_stocks.json") as f:
                data = json.load(f)
                return data.get("market_sentiment", "无")
    except: pass
    return "无"

def _analyze_impl(chat_id, code):
    """Run single-stock analysis through the unified task runner."""
    if not code or len(code) != 6 or not code.isdigit():
        return send_message("❌ 请提供有效的6位股票代码\n用法: `/analyze 600519`", chat_id)

    t0 = time.time()
    inc("bot.analyze.total")
    task_notice(chat_id, "已接收", f"analyze:{code}", eta="~30-90s", detail="通过统一 runner 执行单股分析")
    send_message(f"🔍 正在分析 `{code}`，请稍候...", chat_id)
    _update_active_job(total=1, progress=0, detail=f"执行 single_stock_analysis_manual {code}")
    _check_cancel()

    result = _run_registered_task("single_stock_analysis_manual", [code])
    _check_cancel()
    if not result.get("ok"):
        inc("bot.analyze.fail")
        return send_message(
            _format_task_error("single_stock_analysis_manual", int(result.get("returncode", 1) or 1), result.get("markers")),
            chat_id,
        )

    markers = result.get("markers", {}) if isinstance(result.get("markers"), dict) else {}
    name = markers.get("TASK_RESULT_NAME") or code
    report_path = result.get("report_path")
    report_stat = result.get("report_stat")
    elapsed = int(time.time() - t0)
    _update_active_job(progress=1, detail="单股报告已生成")
    observe_ms("bot.analyze.ms", elapsed * 1000)
    mark_success("bot.analyze")
    send_message(f"✅ *分析完成*: {name} (`{code}`)\n⏱️ 耗时: {elapsed}s\n📄 详见下方报告文件", chat_id)

    try:
        send_document(report_path, chat_id, caption=f"📄 {name} ({code}) 深度分析报告", expected_stat=report_stat)
    except Exception as e:
        print(f"发送分析文档失败: {e}", flush=True)


def cmd_analyze(chat_id, code):
    if not code or len(code) != 6 or not code.isdigit():
        return send_message("❌ 请提供有效的6位股票代码\n用法: `/analyze 600519`", chat_id)
    return _enqueue_job(chat_id, "analyze", {"code": code, "total": 1})


def _market_impl(chat_id):
    send_message("📊 正在获取市场数据...", chat_id)
    try:
        market = get_market_summary()
        send_message(market, chat_id)
    except Exception as e:
        send_message(f"❌ 获取失败: {e}", chat_id)


def cmd_market(chat_id):
    return _enqueue_job(chat_id, "market", {"total": 1})


def _run_analysis_impl(chat_id):
    global last_run_time, last_run_count
    inc("bot.run.total")
    run_t0 = time.time()
    _check_cancel()
    task_notice(chat_id, "已接收", "run", eta="~2-6min", detail="通过统一 runner 执行晚间解盘股票分析")
    send_message("🌙 *晚间解盘股票分析模式*\n\n正在通过统一 runner 读取晚间解盘并生成报告...", chat_id)
    _update_active_job(progress=0, detail="执行 evening_stock_analysis_manual")

    result = _run_registered_task("evening_stock_analysis_manual")
    _check_cancel()
    if not result.get("ok"):
        inc("bot.run.fail")
        return send_message(
            _format_task_error("evening_stock_analysis_manual", int(result.get("returncode", 1) or 1), result.get("markers")),
            chat_id,
        )

    analysis_count = 0
    if os.path.exists("evening_review_stocks.json"):
        try:
            with open("evening_review_stocks.json") as f:
                analysis_count = len(json.load(f).get("codes", []))
        except Exception:
            pass

    last_run_time = datetime.datetime.now()
    last_run_count = analysis_count
    elapsed = int(time.time() - run_t0)
    observe_ms("bot.run.ms", elapsed * 1000)
    mark_success("bot.run")
    filename = pathlib.Path(result.get("report_path")).name if result.get("report_path") else "未解析"
    send_message(
        f"✅ *晚间解盘股票分析完成!*\n📈 共分析 {analysis_count} 只解盘候选\n⏱️ 耗时: {elapsed}s\n📄 报告: `{filename}`",
        chat_id,
    )


def _watchlist_analysis_impl(chat_id):
    inc("bot.watchlist.total")
    run_t0 = time.time()
    data = load_stocks()
    codes = data.get("codes", [])
    if not codes:
        send_message("📭 监控列表为空\n使用 `/add 600519` 添加股票", chat_id)
        return

    _update_active_job(total=len(codes), progress=0, detail=f"通过统一 runner 分析 {len(codes)} 只监控股票")
    task_notice(chat_id, "已接收", "watchlist", eta="~2-6min", detail=f"分析 {len(codes)} 只监控股票")
    send_message(f"📋 *监控列表分析模式*\n\n正在通过统一 runner 分析 {len(codes)} 只监控股票...", chat_id)
    _check_cancel()

    result = _run_registered_task("watchlist_fusion_manual")
    _check_cancel()
    if not result.get("ok"):
        inc("bot.watchlist.fail")
        return send_message(
            _format_task_error("watchlist_fusion_manual", int(result.get("returncode", 1) or 1), result.get("markers")),
            chat_id,
        )

    elapsed = int(time.time() - run_t0)
    observe_ms("bot.watchlist.ms", elapsed * 1000)
    mark_success("bot.watchlist")
    filename = pathlib.Path(result.get("report_path")).name if result.get("report_path") else "未解析"
    send_message(
        f"✅ *监控列表分析完成!*\n📈 共分析 {len(codes)} 只股票\n⏱️ 耗时: {elapsed}s\n📄 报告: `{filename}`",
        chat_id,
    )


def _run_job(job):
    job_type = job.get("type")
    chat_id = int(job.get("chat_id"))
    payload = job.get("payload", {})
    if job_type == "run":
        _run_analysis_impl(chat_id)
        return
    if job_type == "watchlist":
        _watchlist_analysis_impl(chat_id)
        return
    if job_type == "analyze":
        _analyze_impl(chat_id, str(payload.get("code", "")))
        return
    if job_type == "market":
        _market_impl(chat_id)
        return
    if job_type == "add_batch":
        _add_codes_impl(chat_id, payload.get("codes", []), allow_cancel=True)
        return
    send_message_plain(f"Unknown background job type: {job_type}", chat_id)


def _worker_loop():
    while True:
        job = None
        job_type = "unknown"
        chat_id = None
        try:
            job = job_queue.get()
            job_type = str(job.get("type", "unknown"))
            chat_id = int(job.get("chat_id"))
            payload = job.get("payload", {}) if isinstance(job.get("payload"), dict) else {}
            total = int(payload.get("total", 0) or 0)
            cancel_event.clear()
            _set_active_job(job_type, chat_id, total=total)
            _run_job(job)
        except TaskCancelledException:
            snap = _snapshot_active_job() or {}
            progress = int(snap.get("progress", 0) or 0)
            total = int(snap.get("total", 0) or 0)
            prog_text = f" ({progress}/{total})" if total > 0 else ""
            if chat_id is not None:
                send_message(f"🛑 任务已取消: `{job_type}`{prog_text}", chat_id)
        except Exception as e:
            print(f"[worker] job failed type={job_type} chat_id={chat_id}: {e}", flush=True)
            try:
                cat = classify_error(e)
                if chat_id is not None:
                    send_message(f"❌ 后台任务失败[{cat}]: {e}", chat_id)
            except Exception:
                pass
        finally:
            _clear_active_job()
            if job is not None:
                try:
                    job_queue.task_done()
                except Exception:
                    pass


def start_worker():
    global worker_thread
    if _worker_alive():
        return True
    worker_thread = threading.Thread(target=_worker_loop, daemon=True, name="tg-heavy-worker")
    worker_thread.start()
    time.sleep(1)
    if not worker_thread.is_alive():
        print("❌ 后台任务线程启动失败", flush=True)
        return False
    print("✅ 后台任务线程已启动", flush=True)
    return True


def cmd_run(chat_id):
    return _enqueue_job(chat_id, "run", {"total": 0})


def cmd_watchlist(chat_id):
    data = load_stocks()
    codes = data.get("codes", [])
    if not codes:
        return send_message("📭 监控列表为空\n使用 `/add 600519` 添加股票", chat_id)
    return _enqueue_job(chat_id, "watchlist", {"total": len(codes)})

# === 基础指令 ===
def cmd_start(chat_id):
    msg = """
🤖 *欢迎使用 AI 股票分析助理 V6.4*

💡 *常用指令*:
/analyze `600519` - 深度分析单只股票
/run - 读取晚间解盘并分析
/market - 查看大盘与热点
/watchlist - 分析监控列表
/mq_data - 查询并发送MQ模拟盘数据文档 (仅管理员)
/herd - 查看量化抱团信号 (仅管理员)
/restart - 🔄 重启机器人 (仅管理员)
/kill - 🚨 紧急强杀 (卡死时用)
/help - 查看帮助文档
"""
    send_message(msg, chat_id)

def cmd_help(chat_id):
    msg = """
📖 *指令手册 (Ver 6.5)*

1️⃣ *基础操作*
`/add 600519 000001` - 批量添加自选股 (空格分隔)
`/remove 600519` - 批量移除自选股
`/list` - 查看自选股列表
`/watchlist` - 批量分析自选股

2️⃣ *深度分析*
`/analyze 600519` - AI 深度分析（含 VPA 威科夫 & 剧本推演）
`/run` - 读取晚间解盘产出并生成股票分析

3️⃣ *系统*
`/market` - 行情与情绪扫描
`/mq_data` - 查询并发送MQ模拟盘数据文档 (仅管理员)
`/herd` - 查看量化抱团信号 (仅管理员)
`/restart` - ⚠️ 重启服务 (运维用)
`/status` - 查看运行状态
"""
    send_message(msg, chat_id)

def cmd_restart(chat_id):
    """[安全版] 退出进程，由守护脚本自动重启"""
    if str(chat_id) != str(TG_CHAT_ID):
        return send_message("⛔ 权限不足", chat_id)
    
    send_message("👋 收到重启指令，进程即将退出...\n(守护脚本将在 1 分钟内拉起新服务)", chat_id)
    print("👋 Exiting for safe restart...")
    
    # [Ver 6.9 Fix] Force save offset BEFORE exit to prevent restart loop
    global current_offset
    if current_offset > 0:
        save_offset(current_offset)
        print(f"[Restart] Saved offset: {current_offset}")
    time.sleep(1)
    sys.exit(0)


def cmd_kill(chat_id):
    """[紧急指令] 取消当前后台任务并清理等待队列"""
    if str(chat_id) != str(TG_CHAT_ID):
        return send_message("⛔ 权限不足", chat_id)

    snap = _snapshot_active_job()
    drained = _drain_pending_jobs()
    if snap:
        cancel_event.set()
        active_type = snap.get("type", "unknown")
        send_message(
            f"🛑 已请求取消任务: `{active_type}`\n🧹 已清理等待任务: {drained}",
            chat_id,
        )
        return

    if drained > 0:
        send_message(f"🧹 当前无运行任务，已清理等待任务: {drained}", chat_id)
        return

    send_message("ℹ️ 当前没有运行中的后台任务", chat_id)

def cmd_clear(chat_id):
    """[Ver 6.9] 清空积压消息队列，防止重启后刷屏"""
    if str(chat_id) != str(TG_CHAT_ID):
        return send_message("⛔ 权限不足", chat_id)

    try:
        result = get_with_retry(
            f"{API_BASE}/getUpdates",
            params={"offset": -1, "limit": 1},
            timeout=(5, 10),
            max_retries=2,
            backoff_base_sec=0.6,
            backoff_factor=2.0,
            respect_retry_after=True,
        )
        if not result.ok:
            raise RuntimeError(f"status={result.status_code} type={result.error_type} detail={result.error or result.response_text}")

        resp = result.response_json if isinstance(result.response_json, dict) else {}
        if resp.get("ok") and resp.get("result"):
            latest_id = resp["result"][-1]["update_id"] + 1
            with open("bot_offset.json", "w") as f:
                f.write(str(latest_id))
            send_message(f"✅ 消息队列已清空\nOffset 更新至: {latest_id}", chat_id)
        else:
            send_message("⚠️ 队列已是最新，无需清理", chat_id)
    except Exception as e:
        send_message(f"❌ 清理失败: {e}", chat_id)


def cmd_status(chat_id):
    uptime = str(datetime.datetime.now() - start_time).split('.')[0]
    mem = "N/A"
    try:
        with open(f"/proc/{os.getpid()}/status") as f:
            for line in f:
                if "VmRSS" in line:
                    mem = line.split()[1] + " kB"
    except Exception:
        pass

    snapshot = get_snapshot()
    last = snapshot.get("last_success", {})
    counters = snapshot.get("counters", {})
    active = _snapshot_active_job()
    queue_len = _queue_depth()
    worker_ok = _worker_alive()
    cancel_flag = cancel_event.is_set()
    poll_text = last_poll_success_time.isoformat(sep=" ", timespec="seconds") if last_poll_success_time else "N/A"
    update_text = last_update_processed_time.isoformat(sep=" ", timespec="seconds") if last_update_processed_time else "N/A"

    job_text = "(idle)"
    if active:
        elapsed = int(time.time() - float(active.get("started_at", time.time())))
        progress = int(active.get("progress", 0) or 0)
        total = int(active.get("total", 0) or 0)
        detail = str(active.get("detail", "") or "")
        progress_text = f"{progress}/{total}" if total > 0 else "N/A"
        job_text = f"{active.get('type', 'unknown')} | elapsed={elapsed}s | progress={progress_text}"
        if detail:
            job_text += f" | {detail}"

    msg = f"""
✅ *系统运行正常*
⏱️ 运行时长: {uptime}
🧠 内存占用: {mem}
📅 启动时间: {start_time.strftime('%Y-%m-%d %H:%M:%S')}

🧵 *后台任务状态*
- worker: {'alive' if worker_ok else 'dead'}
- active_job: {job_text}
- queue_length: {queue_len}
- cancel_requested: {cancel_flag}
- last_poll_success: {poll_text}
- last_update_processed: {update_text}

📌 *最近成功任务*
- run: {last.get('bot.run', 'N/A')}
- watchlist: {last.get('bot.watchlist', 'N/A')}
- analyze: {last.get('bot.analyze', 'N/A')}

📊 *核心计数*
- run 总次数: {counters.get('bot.run.total', 0)}
- watchlist 总次数: {counters.get('bot.watchlist.total', 0)}
- analyze 总次数: {counters.get('bot.analyze.total', 0)}
"""
    send_message(msg, chat_id)

# === 指令路由 ===

# ================= [V8.0] 手动复盘指令 =================
def cmd_force_review(chat_id):
    """手动触发 V8.0 盘后自我复盘"""
    send_message("🚀 *正在启动 V8.0 深度复盘...*\n\n任务已受理并在后台执行，预计 10-25 分钟。完成后会自动回传结果与耗时。", chat_id)

    def run_reflection():
        try:
            work_dir = "/opt/daily_stock_analysis"
            result = subprocess.run(
                [work_dir + "/run_reflection.sh"],
                cwd=work_dir,
                capture_output=True,
                text=True,
                timeout=REFLECTION_CMD_TIMEOUT_SEC
            )
            if result.returncode == 0:
                send_message("✅ *复盘完成！V8.0 记忆已更新。*", chat_id)
                from datetime import datetime as _dt
                _today = _dt.now().strftime("%Y-%m-%d")
                report_path = f"{work_dir}/reports/training_report/training_report_{_today}.md"
                try:
                    if os.path.exists(report_path):
                        send_document(report_path, chat_id, caption="📄 V8 进化复盘报告")
                    else:
                        send_message("⚠️ 复盘成功，但未找到报告文件。", chat_id)
                except Exception as e:
                    send_message(f"⚠️ 报告发送失败: {e}", chat_id)
            else:
                error_log = result.stderr[-500:] if result.stderr else "无错误日志"
                send_message(f"❌ *复盘失败*\n\n```\n{error_log}\n```", chat_id)
        except subprocess.TimeoutExpired as e:
            send_message(f"❌ *复盘超时* (超过{int(e.timeout)}秒)", chat_id)
        except Exception as e:
            send_message(f"❌ *系统异常*: {str(e)}", chat_id)

    threading.Thread(target=run_reflection, daemon=True).start()



# ================= 手动触发晚间解盘 =================
def cmd_evening_review(chat_id):
    """手动触发晚间解盘生成并发送"""
    send_message("🌙 *正在启动晚间解盘...*\n\n任务已受理并在后台执行，预计 1-3 分钟。完成后自动发送到本群。", chat_id)

    def run_evening():
        try:
            work_dir = "/opt/daily_stock_analysis"
            result = subprocess.run(
                ["/usr/bin/env", "bash", work_dir + "/ops/run_evening_review.sh"],
                cwd=work_dir,
                capture_output=True,
                text=True,
                timeout=EVENING_CMD_TIMEOUT_SEC
            )
            if result.returncode == 0:
                send_message("✅ *晚间解盘已生成并发送！*", chat_id)
            else:
                error_log = result.stderr[-500:] if result.stderr else "无错误日志"
                send_message(f"❌ *晚间解盘失败*\n\n```\n{error_log}\n```", chat_id)
        except subprocess.TimeoutExpired as e:
            send_message(f"❌ *晚间解盘超时* (超过{int(e.timeout)}秒)", chat_id)
        except Exception as e:
            send_message(f"❌ *系统异常*: {str(e)}", chat_id)

    threading.Thread(target=run_evening, daemon=True).start()



def cmd_review_boost(chat_id):
    """手动触发解盘能力提升报告生成并发送"""
    send_message("📊 *正在启动解盘能力提升...*\n\n任务已受理并在后台执行，预计 2-5 分钟。完成后自动发送到本群。", chat_id)

    def run_review_boost():
        try:
            work_dir = "/opt/daily_stock_analysis"
            result = subprocess.run(
                ["/usr/bin/env", "bash", work_dir + "/ops/run_review_boost.sh"],
                cwd=work_dir,
                capture_output=True,
                text=True,
                timeout=REVIEW_BOOST_CMD_TIMEOUT_SEC
            )
            if result.returncode == 0:
                send_message("✅ *解盘能力提升报告已生成并发送！*", chat_id)
            else:
                error_log = result.stderr[-500:] if result.stderr else "无错误日志"
                send_message(f"❌ *解盘能力提升失败*\n\n```\n{error_log}\n```", chat_id)
        except subprocess.TimeoutExpired as e:
            send_message(f"❌ *解盘能力提升超时* (超过{int(e.timeout)}秒)", chat_id)
        except Exception as e:
            send_message(f"❌ *系统异常*: {str(e)}", chat_id)

    threading.Thread(target=run_review_boost, daemon=True).start()


def cmd_mq_data(chat_id):
    """手动触发 MQ 模拟盘数据文档生成并发送"""
    if str(chat_id) != str(TG_CHAT_ID):
        return send_message("⛔ 权限不足", chat_id)

    send_message(
        "📦 *正在生成 MQ 模拟盘数据文档...*\n\n任务已受理并在后台执行，预计 10-60 秒。完成后自动发送文档。",
        chat_id,
    )

    def run_mq_data_push():
        try:
            work_dir = "/opt/daily_stock_analysis"
            result = subprocess.run(
                [
                    "/usr/bin/env",
                    "bash",
                    work_dir + "/ops/run_mq_data_push.sh",
                    "--chat-id",
                    str(chat_id),
                    "--source",
                    "manual-tg",
                ],
                cwd=work_dir,
                capture_output=True,
                text=True,
                timeout=MQ_DATA_CMD_TIMEOUT_SEC,
            )
            if result.returncode == 0:
                send_message("✅ *MQ 模拟盘数据文档已生成并发送！*", chat_id)
            else:
                error_log = result.stderr[-500:] if result.stderr else (result.stdout[-500:] if result.stdout else "无错误日志")
                send_message(f"❌ *MQ 数据文档生成失败*\n\n```\n{error_log}\n```", chat_id)
        except subprocess.TimeoutExpired as e:
            send_message(f"❌ *MQ 数据文档任务超时* (超过{int(e.timeout)}秒)", chat_id)
        except Exception as e:
            send_message(f"❌ *系统异常*: {str(e)}", chat_id)

    threading.Thread(target=run_mq_data_push, daemon=True).start()



def cmd_quant_herd(chat_id):
    """Handle /herd command — authorized chat only."""
    allowed_chat = str(config.get("TG_CHAT_ID", ""))
    if str(chat_id) != allowed_chat:
        # Silently ignore unauthorized requests.
        return

    try:
        hs = load_herd_signal(max_staleness_days=1)
        if not isinstance(hs, dict):
            hs = {}

        meta = hs.get("meta", {}) if isinstance(hs.get("meta"), dict) else {}
        if meta.get("exists") is False:
            send_message_plain("Herd signal not found. Run /opt/daily_stock_analysis/ops/run_quant_herd.sh first.", chat_id)
            return

        sig = hs.get("signal", "WAIT")
        holding = hs.get("holding", [])
        uni = hs.get("uniqueness", {}) if isinstance(hs.get("uniqueness"), dict) else {}
        l2 = hs.get("layer2_candidates", []) if isinstance(hs.get("layer2_candidates"), list) else []
        date_str = hs.get("date", "")
        gen_at = hs.get("generated_at", "")
        stale = bool(hs.get("stale") or hs.get("_stale"))
        source = str(hs.get("_source", "unknown") or "unknown")

        ratio = uni.get("ratio")
        ratio_text = "N/A" if ratio is None else f"{float(ratio):.2f}"
        lines = [
            f"[Quant Herd Signal] {date_str}",
            f"Signal: {sig}",
            f"Holding: {', '.join(holding) if holding else '(none)'}",
            f"Uniqueness: {uni.get('status', 'N/A')} | ratio: {ratio_text}",
            f"Source: {source} | Stale: {'YES' if stale else 'NO'}",
        ]
        if stale:
            stale_reason = str(hs.get("_stale_reason", "") or "")
            stale_at = str(hs.get("_stale_at", "") or "")
            if stale_reason:
                lines.append(f"Stale reason: {stale_reason}")
            if stale_at:
                lines.append(f"Stale at: {stale_at}")

        attempts = hs.get("_source_attempts", [])
        if isinstance(attempts, list) and attempts:
            attempt_parts = []
            for item in attempts:
                if not isinstance(item, dict):
                    continue
                src = str(item.get("source", "") or "?")
                ok = "ok" if bool(item.get("ok", False)) else "fail"
                err = str(item.get("error", "") or "")
                if err:
                    attempt_parts.append(f"{src}:{ok}({err})")
                else:
                    attempt_parts.append(f"{src}:{ok}")
            if attempt_parts:
                lines.append("Attempts: " + " | ".join(attempt_parts[:3]))

        if uni.get("top1"):
            lines.append(
                f"Top1: {uni.get('top1_name', '')}({uni.get('top1')}) {float(uni.get('top1_amount', 0.0) or 0.0):.1f}亿"
            )
        if uni.get("top2"):
            lines.append(
                f"Top2: {uni.get('top2_name', '')}({uni.get('top2')}) {float(uni.get('top2_amount', 0.0) or 0.0):.1f}亿"
            )
        lines.append(f"L2 candidates: {len(l2)}")
        for c in l2[:5]:
            if not isinstance(c, dict):
                continue
            lines.append(
                f"  {c.get('name', '')}({c.get('code', '')}) "
                f"score={int(c.get('score', 0) or 0)} "
                f"amount={float(c.get('turnover_amount', 0.0) or 0.0):.1f}亿 "
                f"tr={float(c.get('turnover_rate', 0.0) or 0.0):.1f}% "
                f"vr={float(c.get('volume_ratio', 0.0) or 0.0):.1f}"
            )
        lines.append(f"Generated: {gen_at}")
        send_message_plain("\n".join(lines), chat_id)
    except Exception as e:
        send_message_plain(f"Herd signal error: {e}", chat_id)


def handle_message(update):
    try:
        msg = update.get("message", {})
        text = msg.get("text", "").strip()
        chat_id = msg.get("chat", {}).get("id")
        if not text or not chat_id: return
        parts = text.split()
        cmd = parts[0].lower()
        args = parts[1:] # Get all arguments
        arg0 = args[0] if args else None
        
        if cmd == "/help" or cmd == "/start": cmd_help(chat_id)
        elif cmd == "/status": cmd_status(chat_id)
        elif cmd == "/add": cmd_add(chat_id, args) # Pass list
        elif cmd == "/remove": cmd_remove(chat_id, args) # Pass list
        elif cmd == "/list": cmd_list(chat_id)
        elif cmd == "/analyze": cmd_analyze(chat_id, arg0) # Keep single arg
        elif cmd == "/market": cmd_market(chat_id)
        elif cmd == "/run": cmd_run(chat_id)
        elif cmd == "/watchlist": cmd_watchlist(chat_id)
        elif cmd == "/restart": cmd_restart(chat_id)
        elif cmd == "/clear": cmd_clear(chat_id)
        elif cmd == "/force_review": cmd_force_review(chat_id)
        elif cmd == "/evening_review": cmd_evening_review(chat_id)
        elif cmd == "/review_boost": cmd_review_boost(chat_id)
        elif cmd == "/mq_data": cmd_mq_data(chat_id)
        elif cmd == "/herd": cmd_quant_herd(chat_id)
        elif cmd == "/kill": cmd_kill(chat_id)
        else:
            if text.startswith("/"):
                send_message(f"❓ 未知指令: `{cmd}`\n使用 /help 查看可用指令", chat_id)
    except Exception as e:
        print(f"处理消息失败: {e}")

# === 消息轮询 ===
def poll():
    global current_offset, last_poll_success_time, last_update_processed_time
    offset = 0
    # [Fix] Load offset from file to prevent restart loop
    if OFFSET_FILE.exists():
        try:
            with OFFSET_FILE.open() as f:
                offset = int(f.read().strip())
        except:
            pass

    print(f"🤖 Telegram Bot 已启动，等待指令... (Offset: {offset})")
    consecutive_errors = 0

    while True:
        update_heartbeat()  # [Watchdog] Signal we are alive
        try:
            result = get_with_retry(
                f"{API_BASE}/getUpdates",
                params={"offset": offset, "timeout": 30},
                timeout=(5, 35),
                max_retries=0,
                backoff_base_sec=0.0,
                backoff_factor=1.0,
                respect_retry_after=True,
            )

            if not result.ok:
                if result.error_type == "timeout":
                    consecutive_errors = 0
                    continue

                consecutive_errors += 1
                sleep_s = min(60, 2 ** min(consecutive_errors, 5))
                if consecutive_errors == 1 or consecutive_errors % 5 == 0:
                    print(
                        f"轮询错误: type={result.error_type} status={result.status_code} "
                        f"detail={result.error or result.response_text} | 连续{consecutive_errors}次 | backoff={sleep_s}s"
                    )
                time.sleep(sleep_s)
                continue

            resp = result.response_json if isinstance(result.response_json, dict) else {}
            if resp.get("ok"):
                consecutive_errors = 0
                last_poll_success_time = datetime.datetime.now()
                updates = resp.get("result", [])
                if updates:
                    for u in updates:
                        offset = u["update_id"] + 1
                        current_offset = offset
                        try:
                            save_offset(offset)
                        except Exception as e:
                            print(f"[offset] save failed, exiting before handling update: {e}", flush=True)
                            sys.exit(1)

                        handle_message(u)
                        last_update_processed_time = datetime.datetime.now()

                    try:
                        save_offset(offset)
                    except Exception as e:
                        print(f"[offset] final save failed: {e}", flush=True)
            else:
                consecutive_errors += 1
                sleep_s = min(60, 2 ** min(consecutive_errors, 5))
                if consecutive_errors == 1 or consecutive_errors % 5 == 0:
                    print(f"轮询返回异常(ok=false): 连续{consecutive_errors}次, backoff={sleep_s}s, resp={resp}")
                time.sleep(sleep_s)

        except Exception as e:
            consecutive_errors += 1
            sleep_s = min(60, 2 ** min(consecutive_errors, 5))
            if consecutive_errors == 1 or consecutive_errors % 5 == 0:
                print(f"轮询错误: {e} | 连续{consecutive_errors}次 | backoff={sleep_s}s")
            time.sleep(sleep_s)


if __name__ == "__main__":
    cfg_ok, cfg_msg = validate_config(config)
    if not cfg_ok:
        print(f"❌ 配置校验失败: {cfg_msg}")
    elif not BOT_TOKEN:
        print("❌ 请在 config.toml/.env 中配置 TG_BOT_TOKEN")
    else:
        register_commands()  # 启动时注册菜单
        if not start_heartbeat():
            print("❌ heartbeat 初始化失败，拒绝启动 polling")
            sys.exit(1)
        if not start_worker():
            print("❌ worker 初始化失败，拒绝启动 polling")
            sys.exit(1)
        poll()
