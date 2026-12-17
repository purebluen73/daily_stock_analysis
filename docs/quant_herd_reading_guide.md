# 量化抱团模块阅读使用说明

更新时间：2026-06-30
适用代码基线：`codex/v8-report-context` / `9e91455`
模块入口：`scripts/quant_herd_daily.py`

## 1. 这个模块解决什么问题

量化抱团模块用于在 A 股全市场里识别“资金容量足够、成交额明显突出、换手和量能支持、具备持续抱团迹象”的核心标的，并把结果沉淀成一个单一的抱团状态：

- 当前是否有抱团核心。
- 当前核心是否继续持有。
- 是否出现更强的新核心，应该切换。
- 是否进入分散/混沌状态，需要先退出预警或退出全部。
- 哪些股票虽然没有进入正式候选，但仍然因为历史核心记忆值得观察。

它不是自动交易下单模块，也不是普通涨幅榜。报告里的 `holding` 是模块自己的抱团状态，不等于真实账户持仓；`Top 20 候选股` 是量化候选池，不等于全部买入清单。

## 2. 日常在哪里看

### 2.1 Telegram 推送

自然任务每天有两个时间点：

- `14:50`：尾盘快照，标题是 `抱团信号尾盘快照`，用于提前观察，不是收盘确认。
- `15:30`：收盘确认，标题是 `抱团信号收盘确认`，这是当天正式版本。

cron 入口：

```bash
/opt/daily_stock_analysis/ops/task_runner.sh quant_herd --snapshot-type preview
/opt/daily_stock_analysis/ops/task_runner.sh quant_herd --snapshot-type final
```

Telegram bot 里也有 `/herd` 命令，会读取当前 `data/quant_herd_signal.json`，返回信号、持仓、唯一性、数据源和前排候选的简版摘要。

### 2.2 Web UI

Web UI 的 `Quant Herd` tab 读取同一个最终信号文件：

```text
/opt/daily_stock_analysis/data/quant_herd_signal.json
```

页面会显示：

- `Signal`
- `Holding`
- `Uniqueness`
- `Layer-2` 候选
- `Full JSON`

Web UI 适合快速看当前状态；markdown 报告适合做详细判断。

### 2.3 文件路径

正式收盘报告：

```text
/opt/daily_stock_analysis/data/quant_herd/reports/YYYY-MM-DD/latest.md
/opt/daily_stock_analysis/data/quant_herd/signals/YYYY-MM-DD/latest.json
/opt/daily_stock_analysis/data/quant_herd_signal.json
/opt/daily_stock_analysis/data/quant_herd_state.json
```

尾盘快照：

```text
/opt/daily_stock_analysis/data/quant_herd/preview_reports/YYYY-MM-DD/latest.md
/opt/daily_stock_analysis/data/quant_herd/preview_signals/YYYY-MM-DD/latest.json
```

`data/quant_herd_signal.json` 只写正式 final 结果，不写 preview。

## 3. 读报告的推荐顺序

日常不要一上来只看 `Top 20`。推荐顺序是：

1. 看 `摘要`：确认是尾盘快照还是收盘确认，运行状态是否正常，当前信号是什么，模块当前 holding 是谁。
2. 看 `数据新鲜度`：确认行情是不是当天、是不是接近任务时间。
3. 看 `数据源尝试`：确认是否是主源，是否通过质量门。
4. 看 `市场环境`：理解当天全市场成交额和“一层阈值”高低。
5. 看 `选择说明`：判断资金是否集中在唯一核心，还是分散/混沌。
6. 看 `Top 20 候选股`：比较成交额、分数、加减分、价格形态。
7. 看 `核心记忆观察`：找前几天核心是否还在第二波或主线持续。
8. 看 `记忆风险提示`：确认是否存在历史陷阱标签。
9. 最后看 `运维元数据`：需要排查时再看路径、信号 ID 和推送状态。

## 4. 摘要区怎么读

示例字段：

```text
快照类型: 收盘确认
运行状态: 正常 (NORMAL)
信号: 持有 (HOLD)
当前持仓: 600667
数据源: tencent_qt_generated_universe
```

### 快照类型

- `尾盘快照`：14:50 版本，只是提前观察。
- `收盘确认`：15:30 版本，当天正式结果。

如果两者冲突，正式判断以 `收盘确认` 为准。

### 运行状态

- `NORMAL`：主源或可接受源通过质量门，报告可正常阅读。
- `DEGRADED`：使用了降级数据源，报告仍可读，但需要提高警惕。
- `STALE`：当天数据源全部失败，沿用了旧快照。此时不能把候选和 holding 当作当天真实结果。

### 信号

当前代码会产生这些主要信号：

- `WAIT`：等待。没有足够明确的新核心，或分散状态下没有持仓。
- `ENTRY`：进入。无旧 holding，且出现可选新核心。
- `HOLD`：持有。旧 holding 仍然有效，或新候选不够强，不触发切换。
- `SWITCH`：切换。新候选相对旧 holding 同时满足分数和成交额优势。
- `EXIT_WARNING`：退出预警。市场进入分散/混沌，但第一天先预警，不立刻清空 holding。
- `EXIT_ALL`：退出全部。无有效候选，或连续混沌后清空 holding。

报告代码里保留了 `ENTER_WARNING` 的中文映射，但当前 `determine_signal()` 状态机不会主动产出这个信号。

### 当前持仓

`当前持仓` 是模块状态机里的抱团核心，通常只有一只股票。它表示“模块认为当前抱团核心还在这个标的上”，不是账户真实持仓，也不是交易指令。

## 5. 数据新鲜度怎么读

关键字段：

- `snapshot_time`：程序抓取和生成报告的时间。
- `quote_time`：行情源自身返回的行情时间。
- `quote_lag_sec`：`snapshot_time - quote_time` 的延迟秒数。
- `freshness_status`：新鲜度状态。
- `freshness_note`：解释为什么是这个状态。

阅读规则：

- `freshness_status: OK` 且 `quote_lag_sec` 很小，说明行情新鲜。
- `quote_time: UNKNOWN` 不一定代表行情没数据，可能只是当前源没有稳定提供可解析行情时间。
- 如果是 `STALE` 或明显跨日期，不能按当天正式报告使用。

## 6. 数据源尝试怎么读

当前数据源顺序：

1. `tencent_qt_generated_universe`
2. `eastmoney_push2delay`
3. `eastmoney_push2_follow_redirects`
4. 项目统一 `data_provider`
5. `sina_hqnode`

当前主源是 Tencent `qt.gtimg.cn`，模块会用代码段生成全市场 symbol universe 扫描。常规沪深主板、科创板、创业板代码段都覆盖；如果未来出现新的交易所代码段，需要扩展 `TENCENT_SYMBOL_RANGES`。

质量门主要看：

- 行数是否足够。
- 代码/名称缺失率是否为 0。
- 正成交额覆盖率是否足够。
- 总成交额是否落在合理区间。
- 深圳市场是否有数据。
- Tencent 主源还要求量比覆盖率足够。

报告里的 `质量门=是` 比 `成功=是` 更重要。某个源请求成功但质量门失败，说明它拿到了数据，但数据不够可靠，不会被作为正式源。

## 7. 市场环境怎么读

示例：

```text
总成交额(亿) 35175.16
P99 61.82
P99.5 95.61
P99.8 135.63
一层阈值(亿) 105.53
分布基准 non_hs300
```

核心字段是 `一层阈值(亿)`。模块先用它筛出 Layer 1 股票，再对这些股票打分。

当前代码的阈值逻辑：

```text
layer1_threshold = max(60, min(180, max(total_turnover_yi * 0.003, p995_non_hs300)))
```

含义：

- 最低不低于 60 亿，避免低成交日把普通活跃股误当抱团。
- 最高不超过 180 亿，避免极端放量日阈值过高导致核心被漏掉。
- 会参考全市场总成交额的 0.3% 和非沪深 300 股票成交额的 P99.5。
- 默认排除沪深 300 成分，是为了减少指数权重股对“抱团核心”的干扰。

当全市场很火热时，一层阈值会升高；当市场冷清时，阈值会下降但不低于 60 亿。

## 8. Top 20 候选股怎么读

Top 20 是通过 Layer 1 和分数门槛后的候选，报告里按成交额降序展示。

字段含义：

- `成交额(亿)`：资金容量和市场关注度。
- `换手率`：筹码交换强度。
- `量比`：当日相对近期成交活跃度。
- `涨跌幅`：当日价格表现。
- `分数`：基础分加核心记忆加减分后的总分。
- `加减分`：核心记忆或重复惩罚带来的调整。
- `核心记忆`：历史角色和距离今天的天数，例如 `holding@1d`、`candidate@3d`、`top1@2d`。
- `价格形态`：涨停、放量大涨、放量上攻、大涨、震荡、缩量震荡、大跌、放量大跌、跌停等。

重要区别：

- Top 20 排序主要是成交额，不是最终信号选择顺序。
- `选择说明`里的第一候选是成交额唯一性里的 top1。
- 状态机真正用于 ENTRY/SWITCH 的候选是 `select_score_led_candidate()` 选出的候选：先看分数，再允许成交额在近分或极端成交额情况下覆盖。

所以阅读时要同时看：

- 谁的成交额最大。
- 谁的分数最高。
- 谁有核心记忆加分。
- 谁的价格形态是否已经转弱。
- 当前 holding 是否仍在候选池或核心观察池里。

## 9. 分数体系

候选分数由四个基础维度加调整项构成。

### 9.1 基础分

换手率：

```text
>=20%: 30
>=10%: 24
>=5%: 18
else: 8
```

流通市值：

```text
<=500 亿: 25
<=1000 亿: 18
>1000 亿: 10
```

量比：

```text
>=3: 30
>=2: 24
>=1.5: 18
else: 8
```

价格形态：

```text
涨停: 5
放量大涨 / 放量上攻: 4
大涨: 3
震荡: 2
缩量震荡 / 大跌 / 放量大跌 / 跌停: 1
```

基础分：

```text
base_score = turnover_rate_score + float_cap_score + volume_ratio_score + price_pattern_score
```

正式候选门槛：

```text
score >= 50
```

### 9.2 核心记忆加减分

模块会记住最近 15 个交易日里出现过的核心、Top1、Top2、候选和 holding。它不是简单地“重复出现就扣分”，而是根据走势和成交额/阈值比例判断是失败记忆还是持续抱团。

主要规则：

- `failed_memory`: 自记忆价格以来跌幅小于等于 -3%，且当天不涨，减 10。
- `weak_below_bar`: 当天下跌超过 2%，且成交额低于一层阈值，减 6。
- `strong_main_core`: 成交额/阈值大于等于 1.50，当天涨幅大于等于 5%，且自记忆以来涨幅大于等于 5%，加 10/8/6。
- `main_core_continue`: 成交额/阈值大于等于 1.25，当天涨幅大于等于 2%，且自记忆以来涨幅大于等于 3%，加 6/5/4。
- `second_wave_core`: 成交额/阈值大于等于 0.90，当天涨幅大于等于 5%，且自记忆以来涨幅大于等于 5%，加 4/3/2。
- `watch_core`: 成交额/阈值大于等于 0.85，当天涨幅大于等于 3%，且自记忆以来为正，加 1。

加分里的 `10/8/6`、`6/5/4`、`4/3/2` 取决于记忆年龄：

- 0-5 天：最高。
- 6-10 天：中等。
- 11-15 天：较低。

如果某只股票没有核心记忆，则保留旧的重复惩罚：

- 最近 10 天 Layer 2 出现次数大于等于 4 次，减 15。
- 最近 10 天 Layer 2 出现次数大于等于 2 次，减 8。

这就是现在区分“新买候选”和“抱团核心持续性”的关键：有核心记忆且走势继续强，会加分；无核心记忆只是重复出现，才可能按旧规则扣分。

## 10. 唯一性和混沌状态

`唯一性状态`来自成交额 top1 / top2 的比例：

```text
ratio = top1_turnover_amount / top2_turnover_amount
```

状态解释：

- `strong`：只有一个候选，或 ratio 大于等于 2.0。说明单一核心极突出。
- `normal`：ratio 大于等于 1.3。说明有核心，但不是绝对断层。
- `chaos`：ratio 小于 1.3，且候选数量达到混沌判断条件时，说明资金分散。
- `no_candidates`：没有候选。

报告中的中文：

- `normal`: 正常。
- `chaos`: 分散/混沌。
- `strong`: 当前代码会原样显示 `strong`，含义是单一核心突出。

当 `chaos` 且候选数量大于等于 3：

- 如果没有 holding，信号是 `WAIT`。
- 如果有 holding，第一天是 `EXIT_WARNING`。
- 如果上一信号已经是 `EXIT_WARNING`，下一次仍混沌会变成 `EXIT_ALL`。

这个设计的目的不是在分散日追成交额第一，而是避免在资金不唯一时频繁切换。

## 11. 状态机怎么决定 ENTRY / HOLD / SWITCH / EXIT

当前状态机核心规则：

### 11.1 没有有效候选

- 有 holding：`EXIT_ALL`
- 无 holding：`WAIT`

### 11.2 混沌状态

- 有 holding 且上一信号不是 `EXIT_WARNING`：`EXIT_WARNING`
- 有 holding 且上一信号已经是 `EXIT_WARNING`：`EXIT_ALL`
- 无 holding：`WAIT`

### 11.3 无 holding 且有有效候选

- `ENTRY`

### 11.4 有 holding 且 holding 仍在候选池

- 如果选中的候选就是当前 holding：`HOLD`
- 如果新候选想替换旧 holding，必须同时满足：
  - 新候选分数至少高 10 分。
  - 新候选成交额至少是旧 holding 的 1.20 倍。
  - 新候选不在最近 3 个交易日的退出冷却期内。
- 不满足则继续 `HOLD`。

### 11.5 有 holding 但 holding 不在候选池

- 如果新候选不在退出冷却期：`SWITCH`
- 如果新候选在退出冷却期：`HOLD`

## 12. 核心记忆观察怎么读

`核心记忆观察`不是正式候选池。它显示的是：

- 最近 15 个交易日内有核心记忆。
- 今天没有进入正式 scored 候选。
- 但成交额仍接近一层阈值，且观察分达到最低观察门槛。

它适合用来发现：

- 第一波后还没完全掉队的核心。
- 成交额略低于正式候选门槛，但走势仍可能二波的票。
- 被正式分数门槛挡住，但仍值得人工观察的容量核心。

阅读时重点看：

- `观察分`
- `加减分`
- `成交额/阈值`
- `核心记忆`
- `原因`

如果一个历史核心出现在这里，说明它没有被正式判定为最强，但仍没被完全丢弃。

## 13. 记忆风险提示怎么读

`记忆风险提示`来自 `data/stock_memory.json`。它不是实时行情规则，而是历史经验/陷阱提示。

常见含义：

- 历史出现过压力位冲高回落。
- 曾经被标记为不宜追高。
- 历史陷阱次数较多。

这部分不能一票否决抱团核心，但应该影响人工阅读：

- 如果信号是 `ENTRY` 或 `SWITCH`，但风险提示显示“压力位拒绝追高”，需要更关注次日开盘是否高开过度。
- 如果信号是 `HOLD`，风险提示更多是提醒不要把 holding 理解成无条件加仓。

## 14. 运维元数据怎么读

关键字段：

- `数据结构版本`: 当前是 schema version 3。
- `生成时间`: 报告生成时间。
- `信号ID`: 本次快照唯一 ID。
- `JSON归档路径`: 本次 JSON 归档。
- `报告归档路径`: 本次 markdown 归档。
- `latest JSON路径`: 当天 latest JSON。
- `latest 报告路径`: 当天 latest markdown。
- `Telegram发送状态`: TG 主通道发送状态。

Feishu 是静默旁路扩展，不写进报告、不写进 final JSON；即使 Feishu 没发出去，也不应该影响 TG、报告或主信号。

## 15. 常用命令

正常手动触发 final：

```bash
/opt/daily_stock_analysis/ops/task_runner.sh quant_herd --snapshot-type final
```

正常手动触发 preview：

```bash
/opt/daily_stock_analysis/ops/task_runner.sh quant_herd --snapshot-type preview
```

同一交易日需要强制重算 final 时，直接调脚本：

```bash
cd /opt/daily_stock_analysis
PYTHONPATH=/opt/daily_stock_analysis /opt/daily_stock_analysis/venv/bin/python3 scripts/quant_herd_daily.py --snapshot-type final --force
```

读取最新正式 markdown：

```bash
sed -n '1,220p' /opt/daily_stock_analysis/data/quant_herd/reports/$(date +%F)/latest.md
```

读取当前 final JSON 摘要：

```bash
cd /opt/daily_stock_analysis
/opt/daily_stock_analysis/venv/bin/python3 - <<'PY'
import json
from pathlib import Path
p = Path("data/quant_herd_signal.json")
data = json.loads(p.read_text(encoding="utf-8"))
print({
    "date": data.get("date"),
    "signal": data.get("signal"),
    "holding": data.get("holding"),
    "source": data.get("_source"),
    "freshness_status": data.get("freshness_status"),
    "uniqueness": data.get("uniqueness"),
})
PY
```

查看 runner 日志：

```bash
tail -n 120 /opt/daily_stock_analysis/task_runner.log
tail -n 120 /opt/daily_stock_analysis/quant_herd.log
```

## 16. 什么时候不能直接相信报告

以下情况需要先排查数据或状态：

- `运行状态` 是 `STALE`。
- `数据源尝试`里没有任何质量门通过。
- `quote_time` 明显不是当天，或 `freshness_status` 明显异常。
- Top 20 候选数量突然为 0，但当天市场实际成交活跃。
- `当前持仓`连续多日不变，同时报告持续出现 `EXIT_WARNING` 或混沌。
- `数据源`从主源变成降级源，且候选池结构和前几天明显不一致。
- `/herd`、Web UI、markdown 三者日期不一致。

排查顺序：

1. 先看 `latest.md` 的 `数据新鲜度`和`数据源尝试`。
2. 再看 `latest.json` 里的 `_source_attempts`、`data_quality`、`_state`。
3. 再看 `task_runner.log` 和 `quant_herd.log`。
4. 如果只是同日缓存导致重跑仍旧，使用脚本级 `--force` 强制重算。

## 17. 最容易误读的点

### Top 20 不是买入名单

Top 20 是候选池展示，正式状态只会输出一个 current holding。人工判断可以比较前排，但不能把 Top 20 全部当成买入。

### 成交额第一不一定是状态机选择的 entry

唯一性 top1 是成交额维度；状态机候选是分数优先，并允许近分成交额覆盖。阅读时必须同时看分数和成交额。

### 重复出现不是必然扣分

有核心记忆且走势继续强，会被当作持续性证据加分；没有核心记忆的重复出现，才走旧的重复惩罚。

### 混沌状态不等于没有强股

混沌表示前排成交额不够唯一，资金分散。即使有强股，也可能先 `WAIT` 或 `EXIT_WARNING`，避免在多个方向之间来回切。

### holding 不等于真实持仓

它只是模块状态，不代表账户已经买入、卖出或持有。

## 18. 和其他模块的关系

量化抱团结果会被其他模块作为上下文信号读取：

- Web UI 汇总页读取 `data/quant_herd_signal.json`。
- TG `/herd` 读取统一 loader 的当前信号。
- `evolution_daemon.py` 会把抱团信号作为盘中股票分析的一个唤醒/加权上下文。
- `self_reflection.py` 会在复盘里引用当天量化抱团信号。

因此，量化抱团报告不只是单独阅读，也会影响项目里“主线核心/强势抱团/容量核心”的上下文判断。但它仍然只是一个输入，不应该覆盖晚间解盘、股票分析、人工复盘和实际盘口。

## 19. 一句话阅读框架

先确认数据是新的，再看市场是否集中；如果集中，看 holding 是否仍是核心、是否有更强候选；如果分散，看是第一次混沌预警还是连续混沌退出；最后用核心记忆和风险提示判断它是主线持续、二波回流，还是旧核心退潮。
