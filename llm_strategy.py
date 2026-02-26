import json
import re
import os
import datetime
from openai import OpenAI

CFG = {}
if os.path.exists("config.toml"):
    with open("config.toml", encoding='utf-8') as f:
        for line in f:
            if "=" in line: k,v = line.split("=",1); CFG[k.strip()] = v.strip().replace('"','').replace("'","")

class FusionStrategy:
    def __init__(self):
        self.client = OpenAI(
            base_url=CFG.get("LLM_BASE_URL"),
            api_key=CFG.get("LLM_API_KEY"),
            timeout=180.0  # [Fix] 3分钟超时适配思考型模型
        )
        self.model = CFG.get("LLM_MODEL")

    def _extract_json(self, text):
        try: return json.loads(text)
        except:
            try:
                match = re.search(r'```json\s*(\{.*?\})\s*```', text, re.DOTALL)
                if match: return json.loads(match.group(1))
                match = re.search(r'(\{.*\})', text, re.DOTALL)
                if match: return json.loads(match.group(1))
            except: pass
        return None

    def analyze(self, symbol, name, quant_data, history_csv, news, mail_concepts, market_sentiment="无"):
        try:
            # 兼容带有头行或者单纯数据的 CSV (寻找倒数第一个有内容的行，以逗号分割取第一列的前 10 位)
            lines = [line for line in history_csv.strip().split('\n') if line.strip()]
            current_date = lines[-1].split(',')[0][:10]
        except Exception as e:
            current_date = datetime.date.today().strftime("%Y-%m-%d")

        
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
                    for _pk, _pv in _patterns.items():  # [V8.0.2]
                        if not isinstance(_pv, dict):
                            continue
                        _wr_val = _pv.get("win_rate")
                        _tc = _pv.get("total_calls", 0)
                        if _wr_val is None or _tc < 3:
                            continue
                        _wr = _wr_val * 100
                        _sc = _pv.get("success_calls", 0)
                        if _wr < 30:
                            _evo_warning += f"\u26a0\ufe0f \u5386\u53f2\u5f3a\u70c8\u53cd\u5bf9\uff1a\u6a21\u5f0f[{_pk}]\u5171{_tc}\u6b21\uff0c\u6210\u529f{_sc}\u6b21\uff0c\u80dc\u7387{_wr:.0f}%\uff0c\u5efa\u8bae\u5426\u51b3\u9664\u975e\u6709\u6781\u7aef\u72ec\u7acb\u56e0\u7d20\u3002\\n"
                        elif _wr < 50:
                            _evo_warning += f"\U0001f4ca \u5386\u53f2\u53c2\u8003\uff1a\u6a21\u5f0f[{_pk}]\u5171{_tc}\u6b21\uff0c\u6210\u529f{_sc}\u6b21\uff0c\u80dc\u7387{_wr:.0f}%\uff0c\u8bf7\u8c28\u614e\u8bc4\u4f30\u3002\\n"
                        else:
                            _evo_warning += f"\u2705 \u5386\u53f2\u652f\u6301\uff1a\u6a21\u5f0f[{_pk}]\u5171{_tc}\u6b21\uff0c\u80dc\u7387{_wr:.0f}%\u3002\\n"
            if os.path.exists(_sm_path):
                with open(_sm_path, encoding='utf-8') as _f:
                    _memories = json.load(_f)
                    if _memories.get(symbol):  # [V8.0.2]
                        _mem = _memories[symbol]
                        _stock_memory_info = json.dumps(
                            {k: v for k, v in _mem.items() if k != "last_calls"},
                            ensure_ascii=False
                        )
                        if _mem.get("last_calls"):
                            _lc_parts = []
                            for _c in _mem["last_calls"][-3:]:
                                _vi = "OK" if _c.get("verdict") == "RIGHT" else "MISS"
                                _lc_parts.append(
                                    f"  - {_c.get('date','?')}: "
                                    f"{_c.get('action','?')}/"
                                    f"{_c.get('confidence','?')}% "
                                    f"=> {_c.get('actual_next_day_pct',0):+.1f}% [{_vi}]"
                                )
                            _stock_memory_info += "\n\U0001f4cb \u8fd1\u671f\u5224\u65ad:\n" + "\n".join(_lc_parts)
        except Exception:
            pass

        prompt = f"""
        **Role**: 顶级游资操盘手 & 威科夫大师 (A股实战模式)。
        **Target**: 分析 {name} ({symbol})。
        **Time Anchor**: 今天是 **{current_date}**。
        
        **【第零层：数据校验 (Sanity Check)】**
        * 当前收盘价: {quant_data['current_price']}
        * 系统计算压力: {quant_data['resistance_levels']}
        * 系统计算支撑: {quant_data['support_levels']}
        * **关键判断规则**：若 当前价 >= 压力位 × 0.99，说明已突破，**严禁使用"冲击"**。
        
        **【第一层：最高指令 (Supreme Command)】**
        今日邮件作战方针：**"{market_sentiment}"**
        * **情绪否决权 (Veto Power)**：
          1. 若方针提示"风险/量化砸盘/不接力"，且该股非【妖股】(is_demon=False)，严禁建议高位接力，必须降级为观望(WAIT)。
          2. 若方针提示"低吸"，且该股符合"缩量急跌"，请给予共振加强评级。
          3. 【妖股特权】：若 is_demon=True，可豁免大盘风险，执行独立行情逻辑。
          4. 【高置信度豁免权 (Alpha Override)】：即使非妖股且大盘差，若你找到充分的"逆势铁证"（缩量锁仓、逆势飘红、Phase C/E），且置信度 ≥ 90%，可覆盖否决令给出"逆势博弈"建议。无铁证则严禁滥用。

        **【第二层：数据双轨视窗】**
        1. **宏观 (500天)**：仅用于找月线/年线压力 ({quant_data['resistance_levels']}...)。
        2. **微观 (近60天)**：仅基于CSV最后60行判断当下威科夫阶段。
        * **CRITICAL**: CSV最后一行即为今日数据。

        **【第三层：身份核验 (Identity Verification) - V7.0 新增】**
        **概念风口**: {mail_concepts}
        **Python 证据链** (semantic_tags):
        * 倍量攻击: {quant_data.get('semantic_tags', {}).get('is_huge_vol', 'N/A')}
        * 突破新高: {quant_data.get('semantic_tags', {}).get('is_breakout', 'N/A')}
        * 脉冲直线波: {quant_data.get('semantic_tags', {}).get('is_impulse', 'N/A')}
        * 昨日状态: {quant_data.get('semantic_tags', {}).get('prev_status', 'NORMAL')}
        * 翻红价: {quant_data.get('semantic_tags', {}).get('turn_red_price', 'N/A')}
        * 熔断价: {quant_data.get('semantic_tags', {}).get('stop_loss_price', 'N/A')}
        
        **身份判定逻辑 (三选一)**:
        1. **[🐲钦定真龙]**: 命中邮件概念风口 + 今日强势(涨停/大阳) -> **策略: 锁仓/接力**
        2. **[🦖野龙/消息龙]**: 未命中风口 + (倍量 OR 突破 OR 脉冲) -> **推理**: 盘中突发利好驱动 -> **策略: 右侧跟随**
        3. **[🐛跟风杂毛]**: 未命中风口 + 无明显异动 + (尾盘勉强封板 OR 形态平庸) -> **策略: 冲高止盈**
        
        **普涨日检测 (NLP兜底)**:
        * 若 market_sentiment 含 "普涨/普反/全红/红盘4000" -> **启动"去弱留强"模式**：只做前排核心，杂毛一律降级。
        * 若 market_sentiment 含 "恐慌/冰点/股灾/A杀" -> **启动"全员熔断"模式**：禁止反核，强制空仓。

        **【第三层B：战法映射 (Logic Mapping)】**
        * 连板高度: 近6天 {quant_data['limit_up_count_6d']} 板
        * 妖股认证: {quant_data['is_demon']} (判定标准: 必须≥4板)
        * **战法映射 (铁律)**: 
          - Phase E + 妖股 = 锁仓 (HOLD)
          - Spring / 缩量急跌 = 低吸 (BUY)
          - BC / 高位放量滞涨 = 核按钮 (SELL)
          - **[Ver 6.10] 压力位洗盘锁仓链 (The Locking Chain)**: 
            回溯CSV(近6日)，寻找**三步走**形态：
            1. **前奏**: 压力位附近放量分歧 (vol > MA5*150%)
            2. **清洗**: 拒绝深跌 (<5%) 或 长下影线
            3. **结果**: 今日缩量新高 (vol < MA5*90%)
            -> **结论**: 满足则为**主力锁仓**，严禁判为背离！

        **【第四层：实战推演 (Scenario Wargaming) - 预判下一个交易日】**
        **严禁"废话文学"！** 不准写"若高开则A，若低开则B"的平铺式剧本。必须**敢于表态、分清主次**。
        
        请按以下结构输出（必须引用具体点位 支撑{quant_data['support_levels']} / 压力{quant_data['resistance_levels']}）：
        
        1. **主力画像 (Profiling)**：用主力意图解释【今日】盘面数据，不要只报数字。
           - 例如：缩量是"主力惜售"还是"买盘枯竭"？上影线是"仙人指路"还是"避雷针"？
        
        2. **主剧本 (Primary, 概率X%)**：基于【今日】的筹码结构，预判【明日】**最可能的走势**是什么？对应策略是什么？
        
        3. **副剧本 (Secondary, 概率Y%)**：如果主剧本不成立，【明日】会是什么情况？如何应对？
           - **弱转强逻辑**：若【今日】涨停，且【明日】低开（-3%以内），观察9:40前能否放量站回**今日收盘价({quant_data['current_price']})**，站稳即为弱转强买点。
           - **炸板反包**：若【今日】摸板未封(炸板)，且【明日】竞价高开，可确认为反包信号。
           - **核按钮警告**：若【明日】直接大幅低开(-5%以下)且无法回抽，视为量化杀猪，直接抢跑。
        
        4. **熔断机制 (Circuit Breaker)**：给出**认错标准**。
           - 熔断价 = 妖股看MA5，趋势股看MA20。系统定出的明日防守底线为：**{quant_data.get('semantic_tags', {}).get('stop_loss_price', 'N/A')}**。
           - 若【明日】收盘有效跌破此价位，说明判断错误，**无条件清仓止损**。

        
        **【第五层：进化引擎建议 (V8.0 Evolution Signal)】**
        **🤖 历史复盘警告**: {_evo_warning if _evo_warning else "无历史警告"}
        **个股前科**: {_stock_memory_info}

        **盘口数据 (500-Day)**
        ```csv
        {history_csv}
        ```

        **输出 JSON**:
        {{
            "identity": "🐲钦定真龙 / 🦖野龙 / 🐛跟风杂毛",
            "wyckoff_phase": "Phase E...",
            "trade_style": "⚡弱转强博弈 / 🦅空中加油 / 🎣超跌低吸 / 🛡️趋势防守 / 👀观望 / ❌核按钮",
            "final_decision": "BUY / HOLD / SELL / WAIT",
            "confidence": 90,
            "stop_loss_price": {quant_data.get('semantic_tags', {}).get('stop_loss_price', 'N/A')},
            "reason": "格式: [身份] + [核心逻辑]，例如: '野龙。虽不在邮件风口，但今日缩量创60日新高，主力控盘极强'",
            "main_force_analysis": "主力意图(必须定性：控盘/出货/洗盘/吸筹)",
            "vpa_analysis": "量价关系(必须解释动机)",
            "support_resistance_analysis": "支撑压力分析...",
            "scenarios": {{
                "primary": "主剧本(概率X%): 预判+策略",
                "secondary": "副剧本(概率Y%): 含弱转强(以今日收盘价{quant_data['current_price']}为分水岭)判断",
                "circuit_breaker": "熔断条件: 跌破{quant_data.get('semantic_tags', {}).get('stop_loss_price', 'N/A')}则止损"
            }}
        }}
        """
        
        default_fail = {
            "final_decision": "ERROR", "reason": "AI 分析超时", "trade_style": "N/A",
            "wyckoff_phase": "N/A", "main_force_analysis": "N/A", "vpa_analysis": "N/A",
            "support_resistance_analysis": "N/A", 
            "scenarios": {"primary": "N/A", "secondary": "N/A", "circuit_breaker": "N/A"},
            "confidence": 0
        }

        for attempt in range(3):
            try:
                resp = self.client.chat.completions.create(
                    model=self.model,
                    messages=[{"role": "user", "content": prompt}],
                    temperature=0.2,
                    max_tokens=8192
                )
                res = self._extract_json(resp.choices[0].message.content)
                if res: 
                    for k in default_fail.keys():
                        if k not in res: res[k] = default_fail[k]
                    return res
            except Exception as e:
                print(f"⚠️ LLM Error (Attempt {attempt+1}/3): {e}")
                import time; time.sleep(2)
        
        return default_fail
