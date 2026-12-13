# entry / opt / rpc / llm / research 架构审查（目标态视角）

## 状态总览

状态口径：已完成 / 部分完成 / 未做（未排期或进行中，写明原因）/ 不做（有意决策）。波次与分支见 [progress.md](progress.md)，目标态与现状见 [../architecture.md](../architecture.md)。

| 编号 | 状态 | 波次 / 分支 | 说明 |
|---|---|---|---|
| ENT-1 | 已完成 | W4-TRIAL / refactor/w4-trial | `TrialRunner` + `Runtime.Fork` + `BarWindowCache` + 进程内并行 trial（并行 4 约 3.5×） |
| ENT-2 | 已完成 | W3-LAUNCH / refactor/w3-launch | `RunPlan` + `Launcher`，live 启动序列去重 |
| ENT-3 | 已完成 | W3-LAUNCH、W8-LONGFN、W10-CLI | 计划/校验/装配三段分离；命令迁入 `cli/<group>`，每个命令自有 Options；长函数受 `TestComplexity` 守卫 |
| ENT-4 | 已完成 | W5-ENGINE / refactor/w5-engine | `Engine` + `RegisterEngine`，mixed 为 Composite |
| ENT-5 | 已完成 | W2-NOTIFY / refactor/w2-notify | 注入式 `Notifier` + 渠道注册，Telegram 拆分 |
| ENT-6 | 已完成 | W10-CLI | 命令按 `cli/<group>` 拆子包（每命令自有 `Options`：`Bind/Validate`），`config.CmdArgs` 删除（仅留 `LoadOptions`/`LogOptions`），MCP 安装/诊断移入 `cli/mcp`；`entry` 只留组合根；golden 测试锁定 CLI 表面 |
| ENT-7 | 已完成 | W1-ENTRY、W4-TRIAL、W5-ENGINE | `trials.jsonl` 取代文本日志；`opt/search` 采样器注册表；opt 拆 `metrics/report/tools`，报告由 golden 测试保证逐字节一致 |
| ENT-8 | 已完成 | W1-ENTRY、W4-TRIAL、W10-ENTFIN | 控制面设置不再经环境变量：工作台 worker 经 `sched.OptimizeArgv` 写 `workbench.json` 并以 `--workbench-spec @path` 传入；机器人生命周期日志用隐藏 `--no-lifecycle`；订单生命周期用 `--order-lifecycle`；环境变量读取文件与 `opt.WorkbenchEnv` 已删除（仅保留凭据、数据目录等外部环境变量） |
| ENT-9 | 已完成 | W4-TRIAL | `Runtime.Fork`，仅接受纯本地基底，独立 Exec/AccountBook |
| ENT-10 | 已完成 | W1-ENTRY、W4-TRIAL、W5-ENGINE、W10-ENTFIN | `LLMManager` 删除，research 默认进程内；根包 `llm` 并入 `web/agent/model`（无兼容包），layer 守卫同步 |
| ENT-11 | 已完成 | W1-ENTRY、W4-WEB | `RunSpider`、`normalizeLegacyFlags` 等已删 |
| ENT-12 | 已完成 | W1-INFRA、W8-DEFS | 扩展点统一 `internal/registry` |

范围：entry 16.0k、opt 9.7k（repro 另计）、rpc 4.2k、llm 1.2k、research 4.2k LOC（非测试）。`go vet` 对这五个包通过。以下按优先级排序。性能数字为代码推断的定性估计，未实测。

整体印象：显式依赖的方向是对的。`explicitEntrySession` + `composeRuntime` 已经是单一的 Runtime 装配点，没有进程级全局时钟或运行模式。主要问题有四个：
1. 同一段启动流程在 live 路径里复制了多份。
2. 超参优化的执行模型太原始（串行 trial、每个 trial 重建 Runtime、没有数据复用）。
3. rpc 包里并存两套通知体系。
4. 若干巨型函数和文件把计划、校验、装配、运行混在一起。

---

## ENT-1 超参优化：trial 串行、每个 trial 全量重建 Runtime、无数据复用（P0，L）

**证据**
- `entry/runtime_entry.go:730-751` `backtestFactory`：每个 trial 都执行 `newRuntime`（`marketsFor`、`composeRuntime`、`syncRuntime`）、`configureRuntimeLogger`、`NewBackTestWithRuntimeDeps`，再 `rt.Close/Join`。
- `opt/common.go:919` `runBTOnce` 每次调用 `factory(...)`，随后 `bt.Run()`。
- 原 `hyper_opt` 文件（已删除）中的 `runBayes` 固定 `WithParallel(1)`，`goptuna` 的 `study.Optimize` 也是串行。同一 policy 内的 trial 完全不并行。
- 并行只发生在 policy 组之间（原 `hyper_opt` 文件，已删除）：每组 `os.Executable()` 重新 exec 自身子进程。每个子进程重新做进程启动、配置解析和数据库连接池。
- `runOptimize` 的并行分支还要用 `time.Sleep` 随机错峰启动（`core.Sleep(... rand ...)`）。
- `prepareOptimizeData`（原 `hyper_opt` 文件，已删除）为了预热数据整跑一遍完整回测，并用环境变量 `BANBOT_OPT_DATA_PREPARED` 通知子进程跳过。
- 数据层 `data.HistProvider`（`data/replay/hist_provider.go:364`）没有跨 trial 的 K 线缓存，每个 trial 都重新读库。`opt/backtest.go:1444` 的 `newRelayRuntime` 手工复制 `core.State` 的十几个字段，说明"派生 Runtime"缺少一等 API。

**问题**
- 一次优化 N 个 trial，就付出 N 次 Runtime 组装、N 次 DB 读 K 线和 N 次日志器配置的成本。
- 同一 policy 内只用 1 核。
- 子进程模型无法共享内存，还把配置、环境变量、日志文件当作进程间协议。

**目标态**
1. `TrialRunner`：一次 `Prepare(snapshot)` 产出不可变的 `SharedBacktestContext`，包含 markets/venue 会话、catalog、leverage brackets、加载好的行情窗口。
2. 每个 trial 只调用 `Fork(params)`，得到轻量 `TrialRuntime`，只含策略、订单、钱包、时钟这些可变状态。`runtime.Runtime` 增加 `Fork()`（把 `newRelayRuntime` 的手工拷贝收进 runtime 包）。
3. 行情用只读的 `BarWindowCache`，按 (sid, tf, range) 缓存已解码的 `[]DataSeries`。`Values map[string]any` 原样保留，不引入 typed OHLCV 路径。缓存里的 `DataSeries` 必须是不可变的，回调里若要改 `Values` 须写时复制。需要核对 `FeedDataSeries`、复权、聚合是否原地修改 `Values`。
4. 采样器抽象成 `Sampler` 接口（ask/tell），实现 bayes、tpe、cmaes、random、grid，用注册表选择。trial 调度器 `ParallelTrials(k)` 在进程内用 goroutine 池并行（批量 ask，批量 tell）。`runGOptuna` 里 `panic("invalid sampler")` 改为返回错误，seed 可配置（现在硬编码 0）。
5. 去掉 policy 组的子进程 fork 和 `optDataPreparedEnv`。组间并行也用同一 goroutine 池。数据预热改为 `Prepare` 里按 data plan 预取（复用 inspect-data-plan），不再跑完整回测。
6. `--separate`（`runExplicitBackTestSpecContext` 里的串行循环）复用同一个 runner，可并行。

**收益**：吞吐大幅提升。单 policy 并行度从 1 变为 min(k, cores)，每 trial 的启动成本和库读取成本从 O(trials) 降到 O(1)。内存占用从 M 个子进程降到一份共享行情。
**性能影响**：目标是净提升，估计 trial 吞吐 2-8 倍，取决于 trial 内部的 `ParallelOnBar` 并发度和核数。单次回测无回退。风险是缓存命中路径要避免多余拷贝，缓存内存上限要配置并有 LRU 淘汰。
**风险/工作量**：L。前置是确认回测引擎状态完全可隔离：`strat` 的全局注册表、`biz` 的订单 DAO、`ta` 缓存是否按 Runtime 隔离。已有 `backtest_runtime_concurrency_test.go` 可作护栏。
**优先级**：P0

---

## ENT-2 live 启动序列在多条路径里复制，缺统一的 launch plan（P0，M-L）

**证据**
- 同一段"建 Runtime → `defer rt.Close/Join` → `attachRuntimeNotifications` → `rt.Core.LogFile` → `warnIgnoredExecutionConfig` → `verifyEmbeddedAccounts` → `CacheChecked` 循环 → `syncRuntime` → `startExecutionRobotCrons`"出现在：
  - `entry/engine_ts_embedded.go:339-446`
  - `entry/engine_ts_hub.go:160-213`
  - `entry/engine_factor_live.go:683-866`
  - `entry/engine_factor_hub.go:171-275`
  - 还有 `engine_mixed_live.go`
  - 各路径之间只有细微差别，如 hub 路径少了 verify。
- `startProfiles` 在 7 处调用，`ensureVenues` 在 4 处，`rt.Close(); rt.Join()` 在非测试代码里出现 34 次。
- backtest 一侧同样重复：`runExplicitBackTestOnce`、`backtestFactory`、`runExplicitReport`、`runExplicitFactors`（`runtime_entry.go:553/730/777/795`）和 `factor_storage.go:234`，都是"取 `TimeRange.StartMS` → `newRuntime` → `defer Close` → 用 `rt.BizDeps()`"，`startMS` 的提取代码出现 9 处。
- `verifyEmbeddedAccounts` 是可被改写的包级函数变量（`execution_robot.go:185`），本质是为了测试替身而存在的全局。

**问题**：任何新增的启动步骤（新的体检、新的 cron、新的 notifier）都要改 4-5 处，漏改会造成各路径行为分叉。目前已经有分叉（hub 路径无 verify）。

**目标态**
- 用 `RunPlan`（纯数据，由 `config.RunSpec` + 命令得到，可单测）描述一次运行：engine 集合、mode、账户、venue、需要的服务（notifier、crons、体检、profiles）。
- 一个 `Launcher`/`RuntimeBuilder` 按固定阶段执行：`open session → resolve plan → compose runtime → attach(notifications|logger|profiles) → verify → sync → start → run → shutdown`。
- 阶段用 `Stage` 列表表达，live 与 backtest、trial 只是不同的 `Profile`（Backtest、Trial、Live、Storage 四种）。测试替身通过 `Launcher` 的字段注入，不再用全局变量。
- 提供 `session.withRuntime(profile, snapshot, func(rt) error)`，把 Close/Join 与 startMS 提取一次写对。`Runtime.Shutdown()` 合并 `Close+Join`。

**收益**：新增路径或启动步骤的改动面从 N 处降到 1 处。去掉分叉型 bug，并可对计划阶段做表驱动测试。
**性能影响**：无（启动路径，非热路径）。
**风险/工作量**：M-L。可以先抽 `withRuntime` 和 live 四条路径的共用序列，再引入 `RunPlan`。
**优先级**：P0

---

## ENT-3 巨型函数把计划、校验、装配、运行混在一起（P1，M）

**证据（≥100 行的函数）**
- `entry/engine_mixed_replay.go:108` `replayMixedEngines` 497 行
- `entry/engine_factor_embedded.go:497` `runFactorsLiveWithStartup` 421 行
- `entry/factor_config.go:105` `buildFactorConfigsWithArchiveInspection` 283 行
- `entry/factor_storage.go:308` `assembleFactorStorageInputs` 249 行
- `entry/engine_ts_embedded.go:243` `runTimeSeriesExecutionAccount` 232 行
- `entry/hub_account.go:151` `newHubAccountFactoryWith` 211 行
- `entry/engine_factor_live.go:192` `runFactorLiveSpecWithArgs` 181 行
- `opt/collect.go:1093` `collectOptLogWithRuntime` 280 行
- `web/dev/common/reports.go:2537` `calcBtResultWithDeps` 205 行，以及 原 `opt` 工具文件（已删除）中 218 行与 191 行的两个函数
- 业务规则泄漏进 entry：`engine_factor_live.go:192-260` 里在入口函数内校验"dry_run Hub 需要 `funding_policy: explicit-zero`"、"dry_run 禁止内嵌 live 适配器"、TS 策略是否已注册等。这些是运行计划的合法性规则，不属于组装根。

**目标态**
- 每条路径拆成三段：
  1. `plan`：纯函数，输入 spec，输出已校验的 plan 或类型化错误。校验规则下沉到 `config`（或 `runplan` 子包），Web 的预检 `InspectBacktestRunSpec` 和 CLI 共用同一套。
  2. `assemble`：只做依赖接线。
  3. `run`：只管生命周期。
- 单个函数目标 ≤80 行。混合策略回放（`replayMixedEngines`）按事件源、引擎、sink、收尾拆开。

**收益**：可测性和可读性提升，校验与 Web 预检统一，避免 CLI/Web 校验漂移。
**性能影响**：无。
**风险/工作量**：M，逐个函数拆，现有 e2e 测试可兜底。
**优先级**：P1

---

## ENT-4 引擎分派：time-series、factor、mixed 三套并列，缺 Engine 抽象（P1，L）

**证据**
- `runExplicitBackTestSpecContext`（`runtime_entry.go:462`）用 `slices.Contains(engines, EngineFactor)` 判断后走 `unifiedFactorBacktestContext`，混合回放另有 `engine_mixed_replay.go`（713 行），live 侧另有 `engine_mixed_live.go`（321 行）。
- 文件命名反映出路径矩阵：`time_series_{execution,facade,hub}.go`、`factor_{live,hub,banexg_live}.go`、`mixed_factor_{backtest,live}.go`。
- 原命令分派文件（已删除）里的 `backtest`/`trade`/`research` 靠 RunSpec 分派。

**目标态**
- `Engine` 接口：`Plan(spec) (EnginePlan, error)`、`Backtest(ctx, env)`、`Live(ctx, env, account)`。用 `RegisterEngine(name, Engine)` 注册，与现有 `RegisterFactorLiveBinding` 风格一致。
- 混合 = 多个 Engine 共享同一个 `SharedAccount` 和事件时钟的组合，由 `Composite` 调度器负责，而不是单独写一套 700+320 行的代码。
- 新增引擎（统计套利、期权等）只需注册，不改 entry。

**收益**：新增引擎的成本、混合路径的代码量和分叉都大幅下降。
**性能影响**：无（接口分派在启动阶段，热循环在引擎内部）。
**风险/工作量**：L，需和 `runtime/factor/runner` 的作者对齐接口。建议先在 ENT-2 完成后做。
**优先级**：P1

---

## ENT-5 rpc：包级全局与 Session 两套体系并存，渠道类型硬编码（P1，M）

**证据**
- 原 rpc 通知文件（已删除）中的包级状态 `channels`、`rpcReady`、`rpcClosed`、`rpcGeneration`、`rpcName`、`rpcWebhook`、`defaultCfg`，由 `channelsMu`、`rpcInitMu` 保护。
- `rpc/session.go` 的 `Session` 是另一套：`Session.SendMsg` 与包级 `SendMsg`（`notify.go:230`）各自实现一遍"取账户名 → 套模板 → 渲染 payload → 分发渠道"。
- 包级 `SendMsg` 仍有生产调用方：`control/killswitch_guard.go:72`、`control/script_preauth.go:185`、`entry/script_host.go:128`。它们绕过了显式依赖。
- `buildChannels`（`notify.go:136`）用 `switch chlType` 硬编码 wework/email/telegram。`Session.Start` 里用类型断言 `channel.(*Email)` 给 email 注入 sender。Telegram 通过构造回调注入 session，说明渠道缺工厂依赖参数。
- 消息是 `map[string]interface{}`，字段名全靠约定（`type`、`account`、`name`）。
- `IWebHook` 同时承担发送和 `ConsumeForever` 消费循环，`Stop/Join` 通过可选接口 `rpcStopper/rpcJoiner` 探测，生命周期契约不明确。
- `telegram.go` 1559 行，混合传输、命令处理、授权、dash bot 与自建 bot 两种模式。

**目标态**
- 删除包级状态与包级 `SendMsg`/`InitRPC*`。唯一对外入口是注入的 `Notifier` 接口：`Notify(ctx, Message)`。`biz`、`script_host` 等通过依赖注入拿到它。
- `Message` 是类型化结构 `{Type, Account, Fields map[string]any}`，渲染（模板→payload）只在一处实现。
- `Channel` 接口显式含 `Start(ctx)`、`Send`、`Close(ctx)`（合并 Stop/Join/CleanUp）。渠道通过 `RegisterChannel(type, func(Deps, cfg) (Channel, error))` 注册，`Deps` 提供 mailer、session 等，去掉类型断言和 `switch`。
- Telegram 拆为 `transport`（dash/自建）、`commands`（命令表驱动，`/orders`、`/close` 等注册）、`auth` 三个文件。命令集合可插拔，`ScriptCommandProvider` 融入同一命令表。

**收益**：可测试、无全局状态、渠道和命令都可扩展，消除两套渲染逻辑的行为漂移。
**性能影响**：无；通知是异步旁路。
**风险/工作量**：M，主要是 3 处 biz/entry 调用方改造与 Telegram 拆分。
**优先级**：P1

---

## ENT-6 entry 包职责过载：MCP 工具链、查询命令与组装根混住；CmdArgs 是上帝结构（P1，M）

**证据**
- `entry/mcp*.go`（connect/install/doctor/gateway/skills/config，共 3104 行）是外部客户端配置安装与诊断工具，与"装配 Runtime"无关，却占 entry 近 20%。另有 `query_*.go`、`cli/cmdkit/jsonquery.go`、`research_workflow.go`、`fin_down.go`、`series.go` 等也都在 entry 里。
- 原 entry 命令公共文件（已删除）里有约 30 个 `bindXxx(args, flags)`，每个一行，把 flag 写进 `config.CmdArgs`。`registerBuiltInCommands`（现位于 `cli/cli.go`）是一张 100 行的命令表，其中 `newRuntimeConfigCommand(..., bindOut, bindOptRounds, bindSampler, ...)` 的 flag 组合靠手工拼装。
- `optimize`/`bt-opt`/`test-pickers` 各自写一份 `func(args) { return runExplicitOptimization(args, opt.XXX) }` 的闭包。
- `BanDataDir` 环境变量在 `main.go:338`、`entry.go:335`、`mcp_config.go:64`、`mcp_connect.go:746` 四处各读一遍。

**目标态**
- 包布局：`entry`（组装根：session、Launcher、RunPlan）+ `cli/<group>`（data、kline、series、tool、live、opt、mcp 各自一个子包，命令定义和 flag）。MCP 客户端安装/诊断整体移出 entry，进 `cli/mcp` 或 `tools/mcpsetup`。
- 取消全局 `CmdArgs`：每个命令有自己的 `Options` 结构，实现 `Bind(*pflag.FlagSet)` 与 `Validate()`，公共 flag 组（时间范围、品种、并发）做成可嵌入的 `TimeRangeFlags`、`PairFlags`。`CmdArgs` 退化为内部兼容层后删除。
- 环境变量统一在一处 `config.Env`（`DataDir`、`StratDir`、`LifecycleOff` 等）解析并注入。

**收益**：包边界清晰，编译和审阅粒度变小，新增命令只改自己的子包，flag 不再耦合 CmdArgs。
**性能影响**：无；启动时命令树构建成本不变，子包化可让 `banbot version` 之类的路径少 init。
**风险/工作量**：M-L，纯机械迁移，但改动面大，需分批。
**优先级**：P1

---

## ENT-7 opt：文本日志当存储格式，采样器 if-else 链，reports/tools 巨型混装（P1，M-L）

**证据**
- `opt/collect.go:1093-1372` `collectOptLogWithRuntime` 280 行，`parseOptLine`、`parseOptParams`、`parseOptMetrics`、`parseSectionTitle`、`parsePolID`（`:1433-1530`）靠解析 `flog.WriteString(line)` 写出的文本行恢复 trial 结果。子进程间通信也依赖这些文本文件。同时 `web_trials.go` 已有结构化的 trial 输出（`recordWorkbenchTrial`），两套并存。
- `reports.go` 2873 行：`BTResult` 指标计算、Ulcer/回撤、HTML 图表（内嵌 `barStat.html`、`lines.html`）、`PairPicker` 注册表、detail.json 序列化、报表交易日辅助全在一个包里。`tools.go` 1375 行：订单对比、bt-factor、zip、资产合并、`CutOrdersInRange` 五个不相关工具。
- `BackTest` 嵌 `BackTestLite` 嵌 `biz.Trader`（`backtest.go:43-63`），"Lite"用于优化而完整版用于正式回测，两者共享的状态很多，`isOpt` 标志在多处分叉行为。
- 优化器选择用字符串 `method` + `if/else`（`optForPol:~887`），`picker`、`pairPicker` 另有注册表，风格不一致。

**目标态**
- Trial 结果统一为结构化存储（`trials.jsonl`，字段含参数、指标、detail 路径、状态），文本日志只是它的渲染视图。`collect-opt` 读取 `trials.jsonl`。
- opt 拆分为：`opt/metrics`（`BTResult` 指标，纯函数，可被 `equity_replay` 复用）、`opt/report`（HTML/CSV/detail 输出）、`opt/search`（Sampler、Picker 注册表）、`opt/tools`（每个工具一个文件或子包）。
- `isOpt` 分叉改为 `BacktestOptions{Mode: Full|Trial}`，Trial 模式显式关闭 PBar、状态转储、详细订单明细等，使热路径无需判断布尔。

**收益**：消除脆弱的文本解析，指标代码可复用，新增优化器/选择器只需注册。
**性能影响**：中性或略正：Trial 模式显式裁剪输出，结构化日志避免反复解析。
**风险/工作量**：M-L。`detail.json`、`orders.csv` 的格式被 web/bansite 依赖，拆分时保持输出文件格式不变。
**优先级**：P1

---

## ENT-8 通过环境变量传递控制面参数（P2，S）

**证据**
- `opt/web_trials.go:68` `workbenchOptions()` 每次调用都 `os.Getenv(WorkbenchEnv)` 并反序列化 JSON，`optForPol`、`workbenchRollingDir` 等多处调用。
- `optDataPreparedEnv`（原 `hyper_opt` 文件，已删除）、`backtestLifecycleEnv`（`backtest_lifecycle.go:41`）、`BANBOT_LIFECYCLE`（`hub_account.go:298`、`lifecycle.go:16`）也是隐式开关。

**目标态**：把它们变成 `OptimizeSpec`/`RunOptions` 的显式字段，由 web/dev 在提交任务时写进配置或 spec 文件，在 `RunPlan` 里解析一次。ENT-1 去掉子进程后这些环境变量自然消失。
**收益**：行为可见、可测，避免 env 在进程树里的意外继承。
**性能影响**：略正（少了重复 JSON 解析）。
**工作量**：S。**优先级**：P2

---

## ENT-9 Runtime 派生与重复的 markets/leverage 初始化成本（P2，S-M）

**证据**
- `newRelayRuntime`（`opt/backtest.go:1444-1480+`）手工设置 `state.Logger/RunMode/RunEnv/StartAt/Markets/NetDisable/ParallelOnBar/NumTaCache/ConcurNum/SetPairs`，再构造 clock、market state、config 克隆。字段新增时极易漏拷。
- `syncRuntime` 每次 `newRuntime` 都调用，`initLeverageBrackets` 靠 `s.brackets` map 保证每个 venue 只做一次，但 `rt.SyncMarkets` 每个 Runtime 都执行。优化路径下 N 个 trial 就是 N 次。

**目标态**：`Runtime.Fork(opts)` 提供派生语义，明确哪些共享（venue 会话、catalog、存储）、哪些独立（Core.State、clock、钱包）。`SyncMarkets` 的结果缓存在 session 级（按 markets 指纹），Fork 不再重复同步。与 ENT-1 合并实施。
**收益**：消除漏拷风险和重复同步。
**性能影响**：正向。**工作量**：S-M（依赖 runtime 包改动）。**优先级**：P2

---

## ENT-10 llm 与 research 的归属与耦合（P2，S-M）

**证据**
- `llm`：非测试代码里没有任何地方调用 `NewLLMManager`/`LLMManager.Call`（文档也写明"外部嵌入预留"）。实际使用者是 `web/agent` 与 `config`、`cli/tool/inspect.go`，用的只是配置类型、`tool_model.go` 和 `glm.go`。原 llm 管理器文件（已删除）有进程级 `modelCache`。
- `research`（4.2k）通过 `runningBinary`（`research/run.go:173`）`os.Executable()` 起子进程跑回测，并有 `BacktestBackend` 接口。它只被 entry 和 web/dev 的 MCP 研究流程使用。

**目标态**
- llm：删除未使用的 `LLMManager` 回退链，或者把它提升为 `web/agent` 唯一入口；`modelCache` 变成 `Manager` 的字段。配置类型移入 `config` 以消除 `config → llm` 的反向依赖。把 `llm` 合并为 `web/agent/model` 更合适。
- research：`BacktestBackend` 的默认实现改为进程内调用 ENT-1 的 `TrialRunner`/Launcher，保留子进程实现作为隔离选项。研究协议里的多个 trial 因此能共享行情缓存。

**收益**：减少死代码和包间反向依赖，research 受益于 ENT-1。
**性能影响**：research 路径正向。**工作量**：S（llm）、M（research）。**优先级**：P2

---

## ENT-11 遗留与死代码（P2，S）

**证据**
- `entry/entry.go:213-221` `RunSpider`/`RunSpiderWith`：全仓库非测试代码没有调用方（文档也写"已不可达"）。`entry.go` 的 `RunBackTest`、`RunTradeWith`、`RunDownData` 是对 `runExplicit*` 的薄包装。
- `runExplicitFactors`（`runtime_entry.go:795`）用手写循环解析 raw 参数里的 `--config`，绕开了 cobra 的 flag 绑定。
- 包级可替换函数变量 `verifyEmbeddedAccounts`，`SignalTokenFetcher`（`rpc/signal_push.go:64`），`scriptProvider`（`rpc/telegram_script.go:44`）：测试缝隙以全局形式存在。
- 原 entry 入口文件（已删除）里 `normalizeLegacyFlags`（单横线长参数转双横线）属于兼容层。

**目标态**：直接删除这些入口和兼容层，把测试缝隙改为构造参数。
**收益**：减少表面积。**性能影响**：无。**工作量**：S。**优先级**：P2

---

## ENT-12 扩展点现状评估与补强（P2，S）

现有扩展点：`AddGroup/AddCommand/AddCommandFactory`（`common.go:49-95`，`Factory` 可多根复用，设计不错）、`RegisterFactorLiveBinding`、`PairPicker`/`FactorFunc` 注册表、`FactorSinkFactory`。缺口：
- 优化器/采样器（ENT-1/7）、通知渠道（ENT-5）、引擎（ENT-4）、Telegram 命令（ENT-5）都没有注册点。
- 现有注册表风格不统一（有的 panic、有的返回 error、有的 `sync.RWMutex` 保护、有的无保护）。

**目标态**：抽一个泛型 `registry.Registry[K, V]`（带锁、重复注册报错、可快照），所有扩展点统一使用，并在 `doc/project/08` 列出扩展点清单。
**工作量**：S。**优先级**：P2

---

## 不建议改动

- `explicitEntrySession` + `composeRuntime` 的整体方向（显式 session、`marketsFor` 按指纹共享 venue 会话）：设计正确，是 ENT-2 的基础，保留并扩展。
- `AddCommandFactory` 机制和 cobra 作为命令框架。
- `opt/equity_replay.go`（纯函数、有精度对照）和 `opt/repro`（确定性比对）：边界清晰，保留。
- `buffered_log.go` 的批量写日志：为回测吞吐服务，行序与内容不变，保留。
- 不要为了性能把 `DataSeries.Values map[string]any` 换成 typed OHLCV：ENT-1 的缓存只缓存已解码的 `DataSeries`，不改字段模型。
- `rpc/exc_notify.go` 的聚合限流逻辑本身和 `signal_push.go` 的有界队列/幂等重放：设计合理，只需改接入方式（ENT-5）。
- `research` 的协议与阶段划分本身（只改 backend 的默认实现，见 ENT-10）。
