#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V8.0.2 Patch v2 - line-number based, runs on VPS directly"""
import json
import os
from datetime import datetime

MARKER = "# [V8.0.2]"
BASE = "/opt/daily_stock_analysis"

def patch_llm():
    path = os.path.join(BASE, "llm_strategy.py")
    with open(path, "r", encoding="utf-8") as f:
        lines = f.readlines()
    if any(MARKER in l for l in lines):
        print("SKIP llm_strategy.py (already patched)")
        return

    # === 改动 2: 分级措辞 (replace L47-49, 0-indexed 46-48) ===
    new_warn = []
    new_warn.append("                    for _pk, _pv in _patterns.items():  " + MARKER + "\n")
    new_warn.append("                        if not isinstance(_pv, dict):\n")
    new_warn.append("                            continue\n")
    new_warn.append('                        _wr_val = _pv.get("win_rate")\n')
    new_warn.append('                        _tc = _pv.get("total_calls", 0)\n')
    new_warn.append("                        if _wr_val is None or _tc < 3:\n")
    new_warn.append("                            continue\n")
    new_warn.append("                        _wr = _wr_val * 100\n")
    new_warn.append('                        _sc = _pv.get("success_calls", 0)\n')
    new_warn.append("                        if _wr < 30:\n")
    new_warn.append('                            _evo_warning += f"\\u26a0\\ufe0f \\u5386\\u53f2\\u5f3a\\u70c8\\u53cd\\u5bf9\\uff1a\\u6a21\\u5f0f[{_pk}]\\u5171{_tc}\\u6b21\\uff0c\\u6210\\u529f{_sc}\\u6b21\\uff0c\\u80dc\\u7387{_wr:.0f}%\\uff0c\\u5efa\\u8bae\\u5426\\u51b3\\u9664\\u975e\\u6709\\u6781\\u7aef\\u72ec\\u7acb\\u56e0\\u7d20\\u3002\\\\n"\n')
    new_warn.append("                        elif _wr < 50:\n")
    new_warn.append('                            _evo_warning += f"\\U0001f4ca \\u5386\\u53f2\\u53c2\\u8003\\uff1a\\u6a21\\u5f0f[{_pk}]\\u5171{_tc}\\u6b21\\uff0c\\u6210\\u529f{_sc}\\u6b21\\uff0c\\u80dc\\u7387{_wr:.0f}%\\uff0c\\u8bf7\\u8c28\\u614e\\u8bc4\\u4f30\\u3002\\\\n"\n')
    new_warn.append("                        else:\n")
    new_warn.append('                            _evo_warning += f"\\u2705 \\u5386\\u53f2\\u652f\\u6301\\uff1a\\u6a21\\u5f0f[{_pk}]\\u5171{_tc}\\u6b21\\uff0c\\u80dc\\u7387{_wr:.0f}%\\u3002\\\\n"\n')
    lines[46:49] = new_warn
    print("OK: tiered warning (lines 47-49)")

    # === 改动 1 LLM端: last_calls 展示 ===
    # Find the line: if _memories.get(symbol):
    mi = None
    for i, l in enumerate(lines):
        if "_memories.get(symbol):" in l and "_stock_memory_info" not in l:
            mi = i
            break
    if mi is None:
        print("FAIL: cannot find _memories.get(symbol)")
    else:
        new_mem = []
        new_mem.append("                    if _memories.get(symbol):  " + MARKER + "\n")
        new_mem.append("                        _mem = _memories[symbol]\n")
        new_mem.append("                        _stock_memory_info = json.dumps(\n")
        new_mem.append('                            {k: v for k, v in _mem.items() if k != "last_calls"},\n')
        new_mem.append("                            ensure_ascii=False\n")
        new_mem.append("                        )\n")
        new_mem.append('                        if _mem.get("last_calls"):\n')
        new_mem.append("                            _lc_parts = []\n")
        new_mem.append('                            for _c in _mem["last_calls"][-3:]:\n')
        new_mem.append('                                _vi = "OK" if _c.get("verdict") == "RIGHT" else "MISS"\n')
        new_mem.append("                                _lc_parts.append(\n")
        new_mem.append("                                    f\"  - {_c.get('date','?')}: \"\n")
        new_mem.append("                                    f\"{_c.get('action','?')}/\"\n")
        new_mem.append("                                    f\"{_c.get('confidence','?')}% \"\n")
        new_mem.append("                                    f\"=> {_c.get('actual_next_day_pct',0):+.1f}% [{_vi}]\"\n")
        new_mem.append("                                )\n")
        new_mem.append('                            _stock_memory_info += "\\n\\U0001f4cb \\u8fd1\\u671f\\u5224\\u65ad:\\n" + "\\n".join(_lc_parts)\n')
        lines[mi:mi+2] = new_mem
        print(f"OK: last_calls display (line {mi+1})")

    with open(path, "w", encoding="utf-8") as f:
        f.writelines(lines)
    print("SAVED llm_strategy.py")


def patch_sr():
    path = os.path.join(BASE, "self_reflection.py")
    with open(path, "r", encoding="utf-8") as f:
        lines = f.readlines()
    if any(MARKER in l for l in lines):
        print("SKIP self_reflection.py (already patched)")
        return

    # === 改动 1 复盘端: last_calls in update_stock_memory ===
    # Find the SECOND occurrence of entry["last_updated"] (line ~272, in update_stock_memory)
    upd_indices = [i for i, l in enumerate(lines) if 'entry["last_updated"]' in l]
    if len(upd_indices) < 2:
        print("FAIL: cannot find second entry[last_updated]")
        return

    target_i = upd_indices[1]  # second occurrence = in update_stock_memory

    # Find the save_json line after it
    save_i = None
    for i in range(target_i + 1, min(target_i + 5, len(lines))):
        if "save_json" in lines[i] and "stock_memory" in lines[i]:
            save_i = i
            break
    # Also find the logger.info line after save_json
    log_i = None
    if save_i:
        for i in range(save_i, min(save_i + 3, len(lines))):
            if "logger.info" in lines[i] and "Memory" in lines[i]:
                log_i = i
                break

    if target_i and save_i and log_i:
        # Replace from target_i to log_i (inclusive)
        new_upd = []
        new_upd.append('    entry["last_updated"] = datetime.now().strftime("%Y-%m-%d")\n')
        new_upd.append("\n")
        new_upd.append("    " + MARKER + " last_calls FIFO\n")
        new_upd.append('    _daily_c = reflection.get("_daily_data", {})\n')
        new_upd.append('    _act = sim.get("simulated_decision", "WAIT")\n')
        new_upd.append('    _pct = round(float(_daily_c.get("pct_change", 0)), 2) if _daily_c else 0\n')
        new_upd.append("    _right = (\n")
        new_upd.append('        (_act in ("BUY", "HOLD") and _pct > 0) or\n')
        new_upd.append('        (_act in ("WAIT", "SELL") and _pct <= 0)\n')
        new_upd.append("    ) if _daily_c else False\n")
        new_upd.append("    new_call = {\n")
        new_upd.append('        "date": datetime.now().strftime("%Y-%m-%d"),\n')
        new_upd.append('        "action": _act,\n')
        new_upd.append('        "confidence": sim.get("confidence", 0),\n')
        new_upd.append('        "actual_next_day_pct": _pct,\n')
        new_upd.append('        "verdict": "RIGHT" if _right else "WRONG",\n')
        new_upd.append('        "miss_reason": reflection.get("lesson", "")\n')
        new_upd.append("    }\n")
        new_upd.append('    entry.setdefault("last_calls", [])\n')
        new_upd.append('    entry["last_calls"] = entry["last_calls"][-4:] + [new_call]\n')
        new_upd.append("\n")
        new_upd.append('    save_json(DATA_DIR / "stock_memory.json", memories)\n')
        new_upd.append(f'    logger.info(f"\\U0001f9e0 Memory \\u66f4\\u65b0: {{code}} ({{sim.get(\'name\', \'\')}}) +tag:{{tag}} +call:{{new_call[\'verdict\']}}")\n')
        lines[target_i:log_i + 1] = new_upd
        print(f"OK: last_calls FIFO (lines {target_i+1}-{log_i+1})")
    else:
        print(f"FAIL: last_calls FIFO targets: upd={target_i} save={save_i} log={log_i}")

    # === Pass daily_data to update_stock_memory ===
    for i, l in enumerate(lines):
        if "update_stock_memory(reflection, sim)" in l and MARKER not in l:
            lines[i] = '            reflection["_daily_data"] = result_c  ' + MARKER + '\n            update_stock_memory(reflection, sim)\n'
            print(f"OK: daily_data pass (line {i+1})")
            break

    # === 改动 3b: 回溯 5 天 ===
    for i, l in enumerate(lines):
        if "\u53ea\u590d\u76d8\u4eca\u65e5" in l:  # 只复盘今日
            # Replace lines i to i+8
            new_filt = []
            new_filt.append("    " + MARKER + " \u56de\u6eaf\u6700\u8fd1 5 \u4e2a\u4ea4\u6613\u65e5\n")
            new_filt.append('    today_str = datetime.now().strftime("%Y-%m-%d")\n')
            new_filt.append('    all_sim_dates = sorted(set(s.get("timestamp", "")[:10] for s in simulations if s.get("timestamp")))\n')
            new_filt.append("    recent_dates = set(all_sim_dates[-5:]) if all_sim_dates else set()\n")
            new_filt.append('    today_sims = [s for s in simulations if s.get("timestamp", "")[:10] in recent_dates]\n')
            new_filt.append("\n")
            new_filt.append("    if not today_sims:\n")
            new_filt.append('        logger.info(f"\\U0001f4ed \\u6700\\u8fd1 5 \\u4e2a\\u4ea4\\u6613\\u65e5\\u65e0\\u6a21\\u62df\\u6570\\u636e")\n')
            new_filt.append("        return\n")
            new_filt.append("\n")
            new_filt.append('    logger.info(f"\\U0001f4cb \\u56de\\u6eaf {len(recent_dates)} \\u5929\\uff0c\\u5171 {len(today_sims)} \\u6761\\u8bb0\\u5f55")\n')
            new_filt.append("\n")
            lines[i:i + 9] = new_filt
            print(f"OK: 5-day lookback (line {i+1})")
            break

    # === 改动 3c: 归档逻辑 ===
    for i, l in enumerate(lines):
        if "\u79fb\u9664\u4eca\u65e5\u5df2\u590d\u76d8" in l:  # 移除今日已复盘
            lines[i] = "    " + MARKER + " \u79fb\u9664\u5df2\u590d\u76d8\u6570\u636e\n"
            lines[i + 1] = '    remaining = [s for s in simulations if s.get("timestamp", "")[:10] not in recent_dates]\n'
            print(f"OK: archive fix (line {i+1})")
            break

    # === 改动 3d: calibration in report ===
    for i, l in enumerate(lines):
        if "V8.0 Evolution Engine" in l and "Generated at" in l:
            new_foot = []
            new_foot.append("    " + MARKER + " calibration stats\n")
            new_foot.append("    lines.append('')\n")
            new_foot.append('    lines.append("## \\U0001f4ca \\u7cfb\\u7edf\\u6821\\u51c6\\u7edf\\u8ba1 (\\u6700\\u8fd1 60 \\u4e2a\\u4ea4\\u6613\\u65e5)")\n')
            new_foot.append("    try:\n")
            new_foot.append('        _all_s = load_json(DATA_DIR / "intraday_simulation.json") + simulations\n')
            new_foot.append('        _cal_d = sorted(set(s.get("timestamp","")[:10] for s in _all_s if s.get("timestamp")))\n')
            new_foot.append("        _cal_r = set(_cal_d[-60:])\n")
            new_foot.append('        _cal_s = [s for s in _all_s if s.get("timestamp","")[:10] in _cal_r]\n')
            new_foot.append("        if _cal_s:\n")
            new_foot.append('            _acts = [s.get("simulated_decision","WAIT") for s in _cal_s]\n')
            new_foot.append('            _dist = {a: _acts.count(a) for a in ["BUY","HOLD","WAIT","SELL"]}\n')
            new_foot.append('            _avg_c = sum(s.get("confidence",0) for s in _cal_s) / len(_cal_s)\n')
            new_foot.append("            lines.append(f'- \\u603b\\u6b21\\u6570\\uff1a{len(_cal_s)}')\n")
            new_foot.append("            lines.append(f'- BUY/HOLD/WAIT/SELL\\uff1a{_dist.get(\"BUY\",0)}/{_dist.get(\"HOLD\",0)}/{_dist.get(\"WAIT\",0)}/{_dist.get(\"SELL\",0)}')\n")
            new_foot.append("            lines.append(f'- \\u5e73\\u5747\\u7f6e\\u4fe1\\u5ea6\\uff1a{_avg_c:.1f}%')\n")
            new_foot.append("            _vr = [r for r in reflections if r]\n")
            new_foot.append("            if _vr:\n")
            new_foot.append('                _cor = sum(1 for r in _vr if r.get("verdict")=="CORRECT")\n')
            new_foot.append("                lines.append(f'- \\u672c\\u6279\\u51c6\\u786e\\u7387\\uff1a{_cor}/{len(_vr)}')\n")
            new_foot.append('            save_json(DATA_DIR / "llm_calibration.json", {"window": 60, "stats": {"total": len(_cal_s), "dist": _dist, "avg_conf": round(_avg_c,1)}, "updated": datetime.now().strftime("%Y-%m-%d")})\n')
            new_foot.append("        else:\n")
            new_foot.append("            lines.append('\\u6682\\u65e0\\u6570\\u636e')\n")
            new_foot.append("    except Exception as _e:\n")
            new_foot.append("        lines.append(f'\\u7edf\\u8ba1\\u5931\\u8d25: {_e}')\n")
            new_foot.append("    lines.append('')\n")
            new_foot.append("    lines.append('---')\n")
            new_foot.append("    lines.append(f'*V8.0.2 Evolution Engine | Generated at {datetime.now().strftime(\"%H:%M:%S\")}*')\n")
            lines[i:i + 1] = new_foot
            print(f"OK: calibration stats (line {i+1})")
            break

    with open(path, "w", encoding="utf-8") as f:
        f.writelines(lines)
    print("SAVED self_reflection.py")


def create_cal():
    p = os.path.join(BASE, "data", "llm_calibration.json")
    if os.path.exists(p):
        print("SKIP llm_calibration.json (exists)")
        return
    with open(p, "w", encoding="utf-8") as f:
        json.dump({"window": 60, "stats": {"total": 0}, "updated": datetime.now().strftime("%Y-%m-%d")}, f, indent=2)
    print("OK: llm_calibration.json")


if __name__ == "__main__":
    print("=" * 50)
    print("V8.0.2 Cognitive Enhancement Patch v2")
    print("=" * 50)
    create_cal()
    patch_llm()
    patch_sr()
    print("=" * 50)
    print("DONE")
