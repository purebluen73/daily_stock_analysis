"""
V8.0 升级补丁 - 修改 V7.0 现有文件
在 VPS 上运行: cd /opt/daily_stock_analysis && venv/bin/python3 v8_patch.py
自动备份 → 自动修改 → 幂等 (重复运行安全)
"""
import os
import shutil
from datetime import datetime

BASE_DIR = "/opt/daily_stock_analysis"


def patch_stock_analyzer():
    """stock_analyzer.py: 新增 calculate_realtime_metrics + _get_minutes_from_open"""
    path = os.path.join(BASE_DIR, "stock_analyzer.py")
    with open(path, 'r', encoding='utf-8') as f:
        content = f.read()

    if 'calculate_realtime_metrics' in content:
        print("stock_analyzer.py: 已包含 V8.0 补丁，跳过")
        return

    new_methods = '''
    # ==================== [V8.0 新增] 盘中实时指标计算 ====================

    def calculate_realtime_metrics(self, df_history, realtime_data):
        """
        [V8.0] 专为盘中静默模拟服务的轻量级计算
        :param df_history: 历史日线 DataFrame (需含 close, volume 列)
        :param realtime_data: 实时快照 dict {current_price, volume, time}
        :return: dict {vol_ratio, bias, current_price, minutes_elapsed}
        """
        current_price = realtime_data['current_price']
        current_vol = realtime_data['volume']
        current_time_str = realtime_data['time']

        # MA5 成交量 (日均)
        ma5_vol = df_history['volume'].iloc[-5:].mean()
        if ma5_vol == 0:
            ma5_vol = 1

        # 量比 = 当前累计成交量 / (MA5日均量/240分钟 × 已开盘分钟数)
        minutes_elapsed = self._get_minutes_from_open(current_time_str)
        if minutes_elapsed < 1:
            minutes_elapsed = 1

        theoretical_vol = (ma5_vol / 240) * minutes_elapsed
        vol_ratio = round(current_vol / theoretical_vol, 2) if theoretical_vol > 0 else 1.0

        # 乖离率 = (现价 - MA5) / MA5 × 100
        ma5_price = df_history['close'].iloc[-5:].mean()
        bias = round(((current_price - ma5_price) / ma5_price) * 100, 2) if ma5_price > 0 else 0.0

        return {
            "vol_ratio": vol_ratio,
            "bias": bias,
            "current_price": current_price,
            "minutes_elapsed": minutes_elapsed
        }

    def _get_minutes_from_open(self, time_str):
        """
        辅助: 计算当前距 9:30 已过多少交易分钟
        处理 11:30-13:00 午休 (不计入交易时间)
        全天交易 = 240 分钟
        """
        try:
            parts = time_str.split(":")
            hour, minute = int(parts[0]), int(parts[1])
            t = hour * 60 + minute
            open_t = 9 * 60 + 30       # 09:30
            lunch_start = 11 * 60 + 30  # 11:30
            lunch_end = 13 * 60         # 13:00

            if t <= open_t:
                return 0
            elif t <= lunch_start:
                return t - open_t          # 上午: 直接减
            elif t < lunch_end:
                return lunch_start - open_t  # 午休: 定格120分钟
            else:
                return t - open_t - 90     # 下午: 减去90分钟午休
        except Exception:
            return 120  # 异常时返回半天
'''

    content = content.rstrip() + '\n' + new_methods + '\n'
    with open(path, 'w', encoding='utf-8') as f:
        f.write(content)
    print("✅ stock_analyzer.py: +calculate_realtime_metrics +_get_minutes_from_open")


def patch_llm_strategy():
    """llm_strategy.py: 注入进化引擎信号到 Prompt"""
    path = os.path.join(BASE_DIR, "llm_strategy.py")
    with open(path, 'r', encoding='utf-8') as f:
        content = f.read()

    if '进化引擎建议' in content:
        print("llm_strategy.py: 已包含 V8.0 补丁，跳过")
        return

    # 1. 在 prompt 构造之前插入进化数据加载代码
    load_code = '''
        # [V8.0] 读取进化引擎记忆
        _evo_warning = ""
        _stock_memory_info = "无前科记录"
        try:
            _data_dir = os.path.join(os.path.dirname(__file__), "data")
            _pl_path = os.path.join(_data_dir, "pattern_library.json")
            _sm_path = os.path.join(_data_dir, "stock_memory.json")
            if os.path.exists(_pl_path):
                with open(_pl_path, encoding='utf-8') as _f:
                    _patterns = json.load(_f)
                    for _pk, _pv in _patterns.items():
                        if isinstance(_pv, dict) and _pv.get("verdict") == "AVOID":
                            _evo_warning += f"⚠️ 模式[{_pk}]胜率仅{_pv.get('win_rate', 0)*100:.0f}%，建议回避\\n"
            if os.path.exists(_sm_path):
                with open(_sm_path, encoding='utf-8') as _f:
                    _memories = json.load(_f)
                    if _memories.get(symbol):
                        _stock_memory_info = json.dumps(_memories[symbol], ensure_ascii=False)
        except Exception:
            pass

'''

    prompt_marker = 'prompt = f"""'
    if prompt_marker in content:
        content = content.replace(prompt_marker, load_code + '        ' + prompt_marker)

    # 2. 在 "盘口数据" 之前插入进化信号层
    evolution_layer = '''
        **【第五层：进化引擎建议 (V8.0 Evolution Signal)】**
        **🤖 历史复盘警告**: {_evo_warning if _evo_warning else "无历史警告"}
        **个股前科**: {_stock_memory_info}

'''

    data_marker = '**盘口数据 (500-Day)**'
    if data_marker in content:
        content = content.replace(data_marker, evolution_layer + '        ' + data_marker)

    with open(path, 'w', encoding='utf-8') as f:
        f.write(content)
    print("✅ llm_strategy.py: +进化引擎信号注入 (第五层)")


def patch_tg_bot():
    """tg_bot.py: 新增 /force_review 手动复盘指令"""
    path = os.path.join(BASE_DIR, "tg_bot.py")
    with open(path, 'r', encoding='utf-8') as f:
        content = f.read()

    if 'force_review' in content:
        print("tg_bot.py: 已包含 V8.0 补丁，跳过")
        return

    # 1. 添加 import subprocess
    if 'import subprocess' not in content:
        content = content.replace(
            'import sys # Added for restart',
            'import sys # Added for restart\nimport subprocess  # [V8.0] for force_review'
        )

    # 2. 注册新指令到菜单
    content = content.replace(
        '{"command": "clear", "description": "清空消息队列 (Admin)"}',
        '{"command": "clear", "description": "清空消息队列 (Admin)"},\n        {"command": "force_review", "description": "[V8.0] 手动触发进化复盘"}'
    )

    # 3. 添加 cmd_force_review 函数 (插在 handle_message 之前)
    force_review_func = '''
# ================= [V8.0] 手动复盘指令 =================
def cmd_force_review(chat_id):
    """手动触发 V8.0 盘后自我复盘"""
    send_message("🚀 *正在启动 V8.0 深度复盘...*\\n\\nAI 正在回看今日盘中决策并进行归因分析，请稍候 (约1-2分钟)。", chat_id)

    def run_reflection():
        try:
            work_dir = "/opt/daily_stock_analysis"
            result = subprocess.run(
                [work_dir + "/venv/bin/python3", "self_reflection.py"],
                cwd=work_dir,
                capture_output=True,
                text=True,
                timeout=300
            )
            if result.returncode == 0:
                send_message("✅ *复盘完成！V8.0 记忆已更新。*", chat_id)
                report_path = f"{work_dir}/training_report.md"
                try:
                    if os.path.exists(report_path):
                        with open(report_path, 'r', encoding='utf-8') as f:
                            report_content = f.read()
                        if len(report_content) > 3800:
                            report_content = report_content[:3800] + "\\n\\n... (报告已截断)"
                        send_message(f"📄 *进化报告*\\n\\n{report_content}", chat_id)
                    else:
                        send_message("⚠️ 复盘成功，但未找到报告文件。", chat_id)
                except Exception as e:
                    send_message(f"⚠️ 报告读取失败: {e}", chat_id)
            else:
                error_log = result.stderr[-500:] if result.stderr else "无错误日志"
                send_message(f"❌ *复盘失败*\\n\\n```\\n{error_log}\\n```", chat_id)
        except subprocess.TimeoutExpired:
            send_message("❌ *复盘超时* (超过5分钟)", chat_id)
        except Exception as e:
            send_message(f"❌ *系统异常*: {str(e)}", chat_id)

    threading.Thread(target=run_reflection, daemon=True).start()


'''

    content = content.replace(
        'def handle_message(update):',
        force_review_func + 'def handle_message(update):'
    )

    # 4. 添加指令分发
    content = content.replace(
        'elif cmd == "/clear": cmd_clear(chat_id)',
        'elif cmd == "/clear": cmd_clear(chat_id)\n        elif cmd == "/force_review": cmd_force_review(chat_id)'
    )

    with open(path, 'w', encoding='utf-8') as f:
        f.write(content)
    print("✅ tg_bot.py: +/force_review 手动复盘指令")


if __name__ == "__main__":
    print("=" * 60)
    print("🧬 V8.0 升级补丁")
    print("=" * 60)

    # 备份 (用户规则要求)
    ts = datetime.now().strftime("%s")
    for f in ["stock_analyzer.py", "llm_strategy.py", "tg_bot.py"]:
        src = os.path.join(BASE_DIR, f)
        dst = f"{src}.bak.{ts}"
        if os.path.exists(src):
            shutil.copy2(src, dst)
            print(f"📋 备份: {f} → {os.path.basename(dst)}")

    patch_stock_analyzer()
    patch_llm_strategy()
    patch_tg_bot()

    print("=" * 60)
    print("🎉 V8.0 补丁全部完成!")
    print("=" * 60)
