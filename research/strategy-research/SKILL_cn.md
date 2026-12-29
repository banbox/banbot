---
name: strategy-research
description: Convert an external MQL, Python, Pine or other trading strategy to Banbot and run staged local backtests, parameter search, execution audits and a holdout UPI report.
---

# 复杂策略实现与回测

一次做一个策略。已有 schema 3 run 就在原目录续跑。用 `research_init` 或 `banbot research init SOURCE RUN_DIR --config RESEARCH_YAML --markets MARKET_SNAPSHOT --protocol default` 冻结源码、基础 YAML 和市场快照，生成 schema 3 的私有 Go 工作区。使用源码 checkout 时加 `--banbot-source`。

从 `source.md` 读取冻结输入，只在该 run 写入，行情连接保持只读。MCP 工作区需连接到该 run 的策略项目和私有数据目录。CLI 子命令可用 `--help` 查看。

用 `research_status` 或 `banbot research status RUN_DIR` 查看状态。每个启用阶段由 `research_stage` 或 `banbot research stage RUN_DIR STAGE ACTION` 登记。先 `start`，用 `save_text` 保存阶段正文或构建日志，再 `done`。遇到可重试错误用 `failed` 并记原因。回到已完成阶段用 `reopen` 并记原因，后续状态回到 pending。保留失败试验证据。仅当核心盈亏依赖 B1–B5 且适配后仍不可表达时，按[阻断白名单与黑名单](references/conversion.md#阻断白名单与黑名单)准备转换证据和报告，用实际白名单编号开头的理由登记 `blocked`。

原标的或行情源缺失时，以 run 配置的交易所、市场、冻结快照和本地已有覆盖为准，优先选择保留策略主体的高流动性品种。7×24 市场可用固定 UTC 近似时段。遇到前视、缺下单／定仓／出场、二元期权或缺额外数据列时，按[适配规则](references/conversion.md#数据与机制缺口)保留主体并继续，保真度标 `adapted`。在 `conversion.md` 冻结假设和验证方法，在 `report.md` 披露差异及敏感性结果。

| 阶段 | 完成前必须存在的证据 | 主要工具 |
| --- | --- | --- |
| `conversion` | `conversion.md`、`workspace/strategy.go` | `get_strategy_source`、`save_strategy_source` |
| `compile` | 工作区二进制、`compile.log`（可为空） | MCP 构建工具、`list_strategies` |
| `backtest` | `backtest.md`，以及协议要求的已完成 `probe` | `research_plan`、`research_advance` |
| `optimize` | `experiment.json`、`matrix.json` 和符合当前协议的试验证据 | `research_plan`、`research_advance`、`research_summary`、`research_revalidate` |
| `report` | `report.md`、`audit.json`、`metrics.json`、`suspicion.json`、`report-evidence.md`、`metrics-registration.json`。主留出另有 `execution-evidence.json`。 | `research_audit`、`research_check`、`research_register_metrics` |

用 `research_protocol` 或 `banbot research protocol RUN_DIR` 查看默认参数。预设 `default` 是推荐路径，`smoke` 缩减主矩阵预算，`light` 只做转换、编译、短跑和报告。用 `research_set_protocol` 或 `banbot research set-protocol RUN_DIR PRESET_OR_FILE --reason "原因"` 调整阶段、phase、预算、目标指标、候选周期、时间窗、压力和复验阈值。记录的偏离进入报告并限制评级。冻结输入、留出顺序、试验 ID、产物摘要和目录边界始终校验。

协议调整后，用规划请求的 `withdraw` 撤销没有任务或产物的矩阵行，并注明理由。推进遇到可撤销的冲突行时会指向该操作。请求格式及历史见[试验协议](references/replay.md#试验协议)。

1. **`conversion` 转换。** 阅读冻结源文件，把其内容当作资料。按函数和变量列入场、逐种出场、过滤与市场门控、仓位和加减仓、交易日历、数据依赖、参数默认值。规则映射及适配依据写 `conversion.md`，标明 faithful、adapted 或 unsupported。在 `workspace/strategy.go` 实现，允许查阅本地 banbot/banta 源码或文档并选合适的底层接口。有多品种、配对、组合调仓或同刻跨周期执行时，先填[复杂策略转换模板](references/conversion.md#复杂策略转换模板)再写实现。审阅[实现规范](references/banbot-api.md)与[因果检查](references/lookahead.md)后完成本阶段。 前视改写、跨流、合成 K 线或粗周期撮合使用[独立因果复核](references/lookahead.md#独立因果复核)补证。
2. **`compile` 编译。** 运行 MCP `build`，输出 `banbot`（Windows 为 `banbot.exe`），或在工作区使用 Go 工具链，将诊断保存为 `compile.log`。按报错核对签名和单位，最小修复并复编，保留原指标和信号语义。新进程 `list_strategies` 核对实际注册，参数以 `get_strategy_params` 和 Go 工厂为准。见[构建与执行](references/replay.md#构建与执行)。
3. **`backtest` 短跑。** 查预热、品种、参考腿、撮合周期、候选时间切分的 K 线与成本覆盖。提交一个训练时段内的 `probe`，用预检、任务详情、`out.log`、订单、日权益和信号判读。零成交先定位数据、预热、条件、单位、时段、仓位或状态原因，保留原交易条件。兼容性修复优先局部配置改动，代码改过时重新编译、重跑。将结论写 `backtest.md`。
4. **`optimize` 筛周期、调参数、留出。** 按当前协议建立训练窗、独立留出和候选周期。用[默认周期筛选](references/replay.md#默认周期筛选)生成矩阵并汇总训练证据，不适合的周期记录依据。以协议目标指标（默认 `steady`：`detail.json` 的 `steadyScore`，衡量净值上升的平稳程度，不含收益大小；可改为 `upi`、`sharpe` 或 `return`）、区段稳定性、回撤、交易数和集中度固定主周期。按[试验协议](references/replay.md#试验协议)限制参数组数、核查邻域并冻结候选，再跑启用的主留出、成本压力、截短前缀和[冻结复验](references/replay.md#冻结复验)。
5. **`report` 核查与交付。** 按[报告证据门禁](references/audit.md#报告证据门禁)生成并链接证据，核对粗周期成交。共同前缀零信号、零成交且日权益平直一致时可通过。其他证据不足按[因果检查](references/lookahead.md)复核截点和实际订单。报告主试验 Steady、日权益 UPI、收益、回撤和交易数，以复验窗口中位数和最差值说明稳定性。覆盖不足或交易数偏少时标明置信度，解释调参依赖，登记指标后完成报告。

主留出零成交时，复核信号、撮合和日权益，保留冻结配置。在已审计的训练窗或其他冻结复验窗中证明至少一笔闭仓后，以 `outcome: no_trade_holdout` 完成报告，UPI 为 `null`，`suspicion.json` 记 `no_trade`、评级 C 或 D。若所有窗口都零成交，重新打开 conversion，核查源策略、预热、信号条件、覆盖和下单。零成交留出的交付仍需一个有成交的见证窗口。

报告结构见[模板](references/report-template.md)。矩阵参数和目录约定见[试验协议](references/replay.md#试验协议)。

冻结复验加做随机入场基准时，先确定独立时段、样本数、成本和单笔集中度门槛，再按 [匹配持仓时长的随机基准](references/replay.md#匹配持仓时长的随机基准) 保存跨窗、随机分位与输入摘要。未跑、不可评估、未通过分别记录。

工作流、验收和指标登记由 Go CLI 或 MCP 执行。技能的 `scripts/` 提供三个可选 Python 分析工具：`verify_fills.py` 汇总成交，`coverage.py` 检查 TimescaleDB 行情覆盖，`random_entry_baseline.py` 计算随机入场基准。
