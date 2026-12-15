# Daily Stock Analysis 优化报告

本轮优化服务于 A 股研究报告、数据链路和日常运维。范围为七个非冻结板块，验收覆盖入口兼容性、离线不变量和可重复的热点基准。优化分支为 `optimize/non-herd-non-live-v1`。

| 检查点 | Git commit | 非测试 Python 行 | 测试 Python 行 |
| --- | --- | ---: | ---: |
| `main` 基线 | `94986b39127453d13ceaf84a1ea188b98da35f5a` | 20,193 | 2,854 |
| Wave 1 合入 | `23eb7cf25cf5b3d8aa805a69b34baed9fdd5ab90` | 13,390 | 6,841 |
| Step 7 实现 | `77aa5e61a5da4579007cc5e5204ce563153f33e5` | 13,352 | 6,851 |

行数来自 Git 跟踪的 `.py` blob，排除冻结文件，按 `tests/` 区分测试。Wave 1 的非测试代码较基线减少 33.69%，Step 7 后累计减少 33.88%。

## 盘点及板块改动

第一段提示词的盘点分类以 `neon_text_inventory.json` 为准。55 项说明中，21 项复述代码或类型，移除冗余，20 项可机械执行，收敛为 schema、配置、校验或测试，14 项需领域判断，按测量范围择取候选进入消融。第二段提示词以 H0 的反例和不变量指导实现，离线覆盖由以下测试文件承载。

| 板块 | 缺陷与修复 | Property test、契约与不变量 |
| --- | --- | --- |
| W1 数据层 | 概念和题材查询反复读取 JSON，北交所和 ST 判定存在分歧。缓存以文件版本失效，写入原子化，报价与历史统一代码和北京时间规则，向量化 1H 信号并限制上游等待。 | `tests/test_property_data_invariants.py` 覆盖板幅及 ST 日期边界、1H 短历史中性与首破优先、题材同日幂等和 Top15 去重、缓存识别外部重写与并发写。 |
| W2 晚间复盘 | 弱市限制、候选单位和 T+1 反馈原先依赖提示词或宽松解析。文章与结构化预测在写盘前清洗验证，按数据源换算成交额，候选共用报告上下文，历史标签转换为固定方法。 | `tests/test_property_evening_invariants.py` 覆盖四个质量门栏目、零问号和禁词、弱市至多 18 只且跨段去重、清洗幂等、回避标的和过期源隔离、轮动 2+1 及无效产物拦截。 |
| W3 个股分析 | 空行情、涨跌停口径和模型生成的越界点位导致报告不稳定。统一 NumPy 日线计算与板幅规则，模型前后钳制锚点，批量和手动共用报告渲染，校验晚间源交易日。 | `tests/test_property_stock_invariants.py` 与 `tests/test_llm_strategy_thresholds.py` 覆盖空或全 NaN 行情、北京时间收盘、止损严格低于有效收盘价、点位不越板幅、过期源拒绝、1H 仅用观测证据和 schema 失败关闭。 |
| W4 复盘与进化 | 交易时段、模型与代码阈值、历史来源日期和复盘写回曾各用不同口径。统一交易日和收盘门禁、运行阈值及状态写入，验证日期、结构与有限置信度后再采纳结果。 | `tests/test_property_evolution_invariants.py` 覆盖 15:00 后停止新调度、历史资料按目标交易日归属、有效 JSON 才能写入学习状态、纠偏有界且重复校准幂等。 |
| W5 推送与心跳 | 旧入口及重复分发增加失败路径，Markdown 实体错误可能丢失内容，心跳陈旧可能误触发恢复。统一命令与 argv，原文纯文本回退，自选原子替换，恢复前按 PID 重查心跳并限频。 | `tests/test_push_and_watcher.py` 覆盖权限、队列与代码约束、Unicode 分段还原、写入失败清理、PID 启动宽限与冷却、冻结入口的只读调用。 |
| W6 基础设施 | 分散的运维入口、行内注释影响布尔解析，以及失效报告上下文和异常 LLM 预算。统一任务 runner，校验配置，缓存并串行写入报告上下文，全量跟踪 Python 纳入 smoke 编译。 | `tests/test_property_infra_invariants.py` 与 `tests/test_config_loader.py` 覆盖配置优先级、引号内 `#`、两种 profile 的冻结值、最新有效上下文、预算有界与有效产物门禁。 |
| W7 Web UI 与文档 | 固定根路径、日志路径逃逸、重复界面实现及旧文档。允许根路径覆盖，约束报表读取与任务锁，压缩文档和前端，修复无障碍引用。 | `tests/test_web_ui_and_doc_lints.py` 覆盖 60 个异常路径与 symlink、Basic Auth、allowlist 与互斥、localhost 绑定、报告结构及冻结指南字节。 |

缺陷反例来自本地 `hydrogen_stage0_audit.json`，板块实施与验证记录来自 `wave1_s1_data_report.json` 至 `wave1_s7_webui_docs_report.json`。

## 性能实测

基线和 Wave 1 使用同一个 `perf_benchmark.py`。固定随机种子生成数据，复用仓库 fixture 与 mock provider。每项预热一次，再取七次耗时的中位数。概念查询测的是热缓存路径。综合倍率以六项中位数之和相除，适用范围限于这些本地热点。

| 离线热点 | 基线 ms | Wave 1 ms | 倍率 |
| --- | ---: | ---: | ---: |
| 500 次概念查询 | 193.5755 | 0.4544 | 426.00× |
| 550 行指数表解析 20 次 | 80.2895 | 0.7983 | 100.58× |
| 25 只股票的 1H 信号 | 122.2662 | 25.0286 | 4.89× |
| 题材热度及晚间候选书 | 40.6687 | 12.7525 | 3.19× |
| 晚间质量门 100 次检查 | 1.6018 | 1.5022 | 1.07× |
| 60 只股票的日线趋势 | 81.6473 | 5.6454 | 14.46× |
| **中位数合计** | **520.0490** | **46.1814** | **11.26×** |

源数据为本地 `perf_baseline.json` 和 `perf_wave1_merged.json`。Step 7 单独验证了提示词裁剪与输出契约，表中的时延采样截至 Wave 1。

## 删除清单

| Wave 1 提交 | 从 Git 树删除的文件 | 证据 |
| --- | --- | --- |
| `362c0e1` | `core/rotation_pool.py` | Git、隐藏文件和 Python 调用扫描无活跃入口，晚间链路使用 Pool B。 |
| `4bfe9d0` | `tools/evening_review_selection_gate.py`、`tools/evening_review_xingzhe_eval.py`、`evening_review_quality_gate.config.json` | 两个评估脚本无仓库调用，根配置已备份且与 `tools/evening_review_quality_gate.config.json` 同 blob，旧参数路径解析到保留的配置。 |
| `7d01f2a` | `evaluation/evaluate_strategy.py` | Git、隐藏文件、AST 和 ops/cron/CI 扫描未发现运行入口。 |
| `acb8bc4` | `auto_feed.py`、`batch_email_analyze.py` | Git、隐藏文件和 AST 扫描无活跃调用，`da77303` 已把邮件入口替换为 `evening_stock_feed.py`。 |
| `bdf1626` | `verify_v81.py`、`migrate_pattern_library.py` | 仅 verifier 自查和静态读取，未发现 Python 导入或任务、ops、CI 入口。 |
| `23eb7cf` | `docs/ARCH_DECISIONS.md`、`docs/CHANGELOG.md`、`docs/OPS_RUNBOOK.md`、`docs/PRODUCT_REQUIREMENTS.md`、`web_ui/README.md`、`examples/sample_evening_stock_analysis_2026-12-04.md` | 六项共 20,517 UTF-8 字节，无运行消费者。样例原有 README 链接，现由 lint 检查删除项未复入。 |

逐项证据存于所属板块记录的删除字段。Wave 1 已用 1,904 字节的最小运维入口替换 11,818 字节的基线 README。现 README 供操作者使用，生产请求构造器没有读取路径。

## Step 7 消融与裁决

三个条件共享同一份离线任务和输出 schema。每条件用同样的三个输入组合，分别配对晚间 day 2、4、6 回放与个股 1H 的无输入、不可用、已观察失效状态。附录使用预注册的文本，A 的原文隐去了部署路径。九次回放使用同一 `gpt-6.2-sol` 推理设置，独立 `gpt-6.3-astra` Judge 的实验包包含匿名产物与输入事实。原始 transcript 记录回放与 Judge 侧的模型工具调用均为零。

表中每格依次是自动分、盲评分与总分，各占 10、10 和 20 分。

| 条件 | 附录 UTF-8 字节 | Day 2 | Day 4 | Day 6 | 总分中位数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| A 原版文档和长提示词 | 49,297 | 8 + 10 = 18 | 8 + 10 = 18 | 8 + 10 = 18 | 18 |
| B Wave 1 领域研判 | 3,652 | 9 + 10 = 19 | 8 + 10 = 18 | 9 + 10 = 19 | 19 |
| C 最小根指令 | 83 | 9 + 9 = 18 | 8 + 10 = 18 | 8 + 10 = 18 | 18 |

预注册从 C 起算，先比较 B 再比较 A，较大文本的中位分至少高 +2.0 才替代当前选择，等于门槛时保留较大文本。B 较 C 高 1 分，A 较 C 高 0 分。**保留 C，删除 A 与 B 在测量范围内的额外文本。**

A 的长模板与原文档在 Wave 1 已替换或删除。Step 7 删除 B 的 3,557 UTF-8 字节研判块，不计附录拼接分隔符。晚间为 `SENTIMENT_PROMPT`、`OUTLOOK_PROMPT`、`STOCK_JUDGMENT_PROMPT`，个股为 `MARKET_GUIDANCE`、`TECHNICAL_GUIDANCE`、`STYLE_CHECKLIST`。生产仍用各自的结构化输出契约，涵盖晚间 JSON 与 Markdown 的轮动栏目、个股决策与风格枚举、锚点及原有校验。个股提示写明省略股票代码和引用已观察 1H 键的格式。

九份个股回放都在 `identity` 复述股票代码，全部触发生产数字校验。晚间封闭名单的自动探针也可能把非公司短语识别为公司。

独立复核发现，九个回放和 Judge 的原始 rollout 均额外载入一条 agent 规则与环境消息，其中含本机路径，偏离预注册的传输隔离要求。遮盖各自的工作目录后，十份附加消息一致。核对未发现分组标签或盲评映射暴露。裁剪按原锁定分数执行，证据适用范围为本轮带共享附加上下文的回放。`transport-supplement.json` 保存核对摘要与哈希。

| 本地 `orchestration/step7/` 证据 | SHA-256 |
| --- | --- |
| `protocol.json` | `4df3a35c7ef7374f583cb142dc754e6e47e00155590f958272b0f20f3b8b03c0` |
| `preregistration.json` | `02c52027a992fe1b14b8a59e878b7cef18b072bf331e080fc06f0e15e8a0283d` |
| `score-lock.json` | `d2f578a95b0bb0f7d1e3f9ce440a72eb4d44a5aec536da51b73580ce1084dd66` |
| `decision.json` | `6795ee494e6fc2d38caec1eeca70e553988adb60825d6a2ea0c1af0114f91704` |

`codex-verified.json` 记录 14 个 Git 输入、3 个变体提交、9 个回放和两套各 90 个评分位的核对。`automatic-scores.json`、`leak-audit.json`、盲评包与原始 transcript 保存在本地。回放最小 timeout 余量 90.26%，盲评为 91.41%。评分锁定后发生的 cliproxy 额度切换见 `codex-takeover.json`，本机 Codex 延续裁决与施工，沿用既有回放和盲评。

## 全量验收与冻结

基线 125 项 unittest 和 smoke 通过。Step 7 实现的验收在禁止网络的进程中运行，使用虚拟凭据，未启动交易或发送流程。

| 测试 | 结果 | 运行秒 / timeout 秒 | 余量 |
| --- | --- | ---: | ---: |
| unittest 全量发现 | 275 通过 | 8.217 / 180 | 95.43% |
| smoke | 84 个跟踪 Python 文件编译，8 项配置测试及 import 检查通过 | 0.673 / 60 | 98.88% |
| pytest 全量 | 376 通过，13,696 个 subtest 通过，1 条 Starlette deprecation | 8.061 / 180 | 95.52% |

相对基线，量化抱团 6 个文件、实盘 9 个文件的路径限定 Git diff 为空，文件模式和 blob ID 逐项相同。三个开关依次为 `MQ_ENABLED`、`MQ_DRY_RUN`、`HERD_MQ_AUTO_TRADE`。普通默认和两个模板为 `false / true / false`，显式 `dryrun` 为 `true / true / false`，均与基线等效。该 profile 在 Wave 1 的变化已备份并恢复为基线原 blob。测试日志、耗时和 Git 证据存于本地 `step7/codex-validation/`，独立复核以包含本报告的分支提交为对象。

## 遗留待办

- 下一次模型评估先校验会话只含获准输入，再让离线 schema 与生产 validator 一致，并加能被生产接收的正控。另行评估 C 的生产格式接受率与研判质量。
- 交易日历目前内置 2025–2026 年，后续按交易所公告补齐 2027 年，并验证跨年与节假日边界。
- 冻结轮次再处理抱团信号的节假日与本机日期判断，以及实盘模块内部的日历和旧部署路径。
