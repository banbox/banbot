# 08 应用编排与接口模块：entry / opt / web / notify/channel

> 本文描述 entry/opt/web/notify/channel（含 `web/agent/model`）的当前实现。

## 1. 定位与职责

| 包 | 职责 |
| --- | --- |
| `cli` | 命令行前端：Cobra 命令树、命令注册表（`App.AddGroup`/`AddCommand`/`AddCommandFactory`）、进程入口 `RunCmd`/`ExecuteContext`；`cli.App`（`NewApp`）拥有命令注册表与进程根 `entry.Root`，包级 `RunCmd/Execute/ExecuteContext/NewRootCommand` 各用一个新 App，没有包级注册表或默认 Process。每个命令组一个子包（`cli/data`、`cli/kline`、`cli/series`、`cli/tick`、`cli/instrument`、`cli/tool`、`cli/live`、`cli/opt`、`cli/research`、`cli/mcp`），命令各自定义 `Options` 结构（`Bind(*pflag.FlagSet)`、`Validate()`），公共 flag 组在 `cli/cmdkit`。`cli` 位于 `entry` 之上：`cli` 导入 `entry`，`entry` 与 `web` 导入 `cli` 都由 `internal/archtest` 禁止。 |
| `entry` | 组合根：显式会话装配（`explicitEntrySession` 持有 Process/Runtime/存储/交易所）、按 `run_policy.engine` 把请求分派到时序或因子路径、Hub 守护进程、因子与混合策略的回测/实盘装配。对外接收类型化的 `Process`/`RunOptions` 与各工具的请求结构；不读 flag，也没有全局参数结构。 |
| `opt` | 回测引擎 `BackTest` / `BackTestLite`、超参优化（bayes / goptuna 系列）、滚动优化（bt-opt）、回测报告 `BTResult`、工具命令（订单对比、bt-factor、资产报告合并、回放）。 |
| `web` | `web/base` 共享 API（K 线、CSV、指标、WebSocket、HTTP 守卫）；`web/wshub` 泛型 WebSocket Hub；`web/op` 操作层与 OpenAPI；`web/mcp` MCP 注册表与传输；`web/dev/{common,data,editor,backtest,research,tasks,deploy}` 开发 Web UI（领域包共享 `common.Core`）；`web/live/{common,access,safeguard,portfolio,orders,dashboard,gwlink}` 实盘 API（JWT、账户/订单/收益/配置接口）；`web/workspace/*` 与传输无关的工作区业务包；`web/approval` 实盘审批；`web/agent`（含 `model`）浏览器助手；`web/scriptmcp` 脚本 MCP 工具；`web/inspect` 巡检；`web/ui` 前端静态资源下载与服务。 |
| `notify/channel` | 通知会话（包名 `channel`；`Session` 实现 `notify.Notifier`）、渠道注册表、Webhook 渠道（企业微信、通用 Webhook）、Email、Telegram（通知 + 远程命令）、异常日志通知。 |
| `notify` | 叶子端口包：`Notifier`、`Message`、消息类型常量与 bot 命令端口（订单、钱包、脚本）、`SignalOrderMsg`；biz 只依赖它，不导入 `notify/channel`。 |
| `web/agent/model` | OpenAI 兼容与 GLM 聊天模型客户端（`model.ToolCallingChatModel`）。模型配置类型与继承、环境变量替换位于 `config/llm_models.go`，`web/agent/model` 依赖 `config`，`config` 不依赖它。 |

前端 `web/ui` 使用 SvelteKit 3、Vite 8、TypeScript 6、Svelte 5、Tailwind 4、DaisyUI 5 和 klinecharts，构建要求 Node.js 22.17 或更高版本。`vite.config.ts` 配置 SvelteKit、`$lib` 别名和静态适配器，`npm run build` 将中英文页面预渲染到 `dist/`。设计约定见 `web/ui/README.md`。

前端 `package.json` 为 `@typescript-eslint/typescript-estree` 单独指定 `minimatch` 11.0.7 或更高的 11.x 版本。

## 2. 目录与文件地图

### 2.0 cli

| 包 | 文件 | 作用 |
| --- | --- | --- |
| `cli` | `cli.go` | `RunCmd`（进程入口：信号处理、panic 分类、退出码）、`Execute`/`ExecuteContext`、隐式 web 判断、`NewRootCommand`、`registerBuiltInCommands`（命令表）。命令行只接受 `--flag` 形式（隐式 web 调用要求首个参数以 `--` 开头）。 |
| | `registry.go` | `App`（`NewApp`）：命令组与扩展命令注册表 `AddGroup`/`AddCommand`/`AddCommandFactory`（`App` 方法，供嵌入应用）与它的 `entry.Root`。 |
| `cli/cmdkit` | `common.go`、`groups.go`、`command.go`、`jsonquery.go`、`fatal.go` | `Options`（`Bind`/`Validate`）、`Common`（进程级 flag：`--datadir`/`--config`/`--no-default`/`--config-data`/`--logfile`/`--level`/`--tz`/`--max-pool-size`/`--cpu-profile`/`--mem-profile`/`--net-off`，`Process()` 产出 `entry.Process`，`Capture` 记录显式给出的 flag）、`Deadlock`（`--dlock`）、可嵌入的 flag 组（`TimeRangeFlags`、`PairFlags`、`TimeFrameFlags`、`StakeFlags`、`BTStrictFlag`、`MarketFlag`、`InputFlag`、`OutputFlag`、`NoLifecycleFlag`、`ProgressFlag`（`--prg`、`--progress-format text|json`、`--progress-fd`）、`ConcurFlag`、`ParallelFlag`，带 `Apply` 的组把覆盖项写入 `config.LoadOptions`）、`Build`、泛型命令构造 `Command`/`CommandOut`/`CommandArgs`、`Err`（`*errs.Error` → `error` 的 nil 安全转换）；`Command` 把 `Validate` 错误包成 `UsageError`；`fatal.go`：`ClassifyError`/`WriteFatalJSON`/`ErrorFormatJSON`/`FatalCodes`（致命错误码与退出码表）。 |
| | `jsonquery.go`、`marketquery.go` | CLI JSON v1 输出（`AddJSONQuery`、`QueryError`/`Fail`、`QueryExit`、`ExitError`、`SetJSONQueryInvocation`）；只读元数据查询 `QueryMarket`（直连数据库，不触发运行时装配）。 |
| `cli/data` | `data.go`、`archive.go`、`archive_types.go` | `data export`/`import`/`archive`（归档字段类型恢复）。 |
| `cli/kline` | `kline.go`、`ranges.go` | `kline down/repair-ranges/load/agg/export/purge/correct/verify/ranges/adj-calc/adj-export`。 |
| `cli/series` | `series.go` | `series down/list/fin-down/ref-sync`。 |
| `cli/tick`、`cli/instrument` | `tick.go`、`instrument.go` | `tick convert/to-kline`；`instrument import-rules`。 |
| `cli/live` | `live.go` | `trade`、`hub`（别名 `spider`）、`tool cmp-orders`、`live down-order`/`close-order`。 |
| `cli/opt` | `opt.go` | `optimize`、`bt-opt`、`tool collect-opt/sim-bt/test-pickers/bt-result/bt-factor`；flag 组装配成 `opt.Options`。 |
| `cli/research` | `research.go`、`expression.go`、`workflow.go` | `backtest`（`ParseBacktestTask` 供 Web 工作台进程内执行器解析持久化的任务参数）、`research`（含研究工作流子命令）、`validate`/`explain`。 |
| `cli/tool` | `runtime.go`、`venues.go`、`symbols.go`、`catalog_commands.go`、`db_migrate.go`、`query_commands.go`、`validate_config.go`、`check_account.go`、`version.go`、`query_report.go`、`backtest_compare.go`、`audit.go`、`inspect.go`、`internal.go`、`list_strats.go`、`factor_analysis.go` | `init`、`version`、`inspect`、隐藏的 `internal inspect-data-plan`，`tool` 组的 `data-server/calc-perfs/corr/merge-assets/symbols/markets/calendar/ranges/sid/db-migrate/doctor/task-status/validate-config/check-account/compare-backtests/backtest-summary/factor-analysis/data-audit/list-strats`。 |
| `cli/mcp` | `mcp.go`、`mcp_{config,install,connect,doctor,gateway,skills}.go` | `mcp` stdio 服务与客户端配置安装、诊断、脚手架、远程连接与令牌、只读网关、技能安装（不依赖 `entry`）。 |

### 2.1 entry

| 主题 | 文件 | 作用 |
| --- | --- | --- |
| 参数与会话入口 | `options.go` | `Process`（`config.LoadOptions` + `config.LogOptions` + `NetOff`/`CPUProfile`/`MemProfile`/`NoLifecycle`：命令的进程级输入；`NoLifecycle` 由隐藏的 `trade`/`hub --no-lifecycle` 设置，关闭机器人生命周期日志）与 `RunOptions`（`Process` + `Out`/`Progress`/`ProgressJSON`/`ProgressFD`/`Separate`/`OrderLifecycle`：回测、实盘、研究共用）；`Process.Root` 指向进程所有者 `Root`（见 `root.go`）。命令行层与嵌入宿主构造它们，`openExplicitEntrySession(p Process)` 以此装配会话。 |
| | `instrument_rules.go` | `RunImportRules(ctx, p, ImportRulesRequest, out)`：解析文件或经 `venue.MarketHistoryProvider` 取历史市场表，调用 `ImportRuleVersions` 写入历史规则版本，格式见 §4.1。 |
| | `entry.go` | 类型化的运行入口，参数为 `Process` 与各工具自己的选项：kline 维护（`RunExportKlines`/`RunPurgeKlines`/`RunExportAdjFactors`/`RunKlineAdjFactors`/`RunKlineCorrect`/`RunVerifyData`/`AggKlineBigs`/`LoadKLinesToDB`，`market` 选择市场，选项为 `dataio`/`orm/series`/`orm/archive` 的 `*Options`）、`RunInit`；嵌入宿主使用的 `RunBackTest`、`RunTrade`/`RunTradeWith`（带启动回调）、`RunDownData`；`runtime_maintenance.go` 承担 `RunDataExport`/`RunDataImport`/`RunRepairKlineRanges`。 |
| | `runtime_logger.go`、`buffered_log.go`、`runtime_tools.go`（`RunDataServer`/`RunCorrelation`）、`profiles.go`（`startProfilesFor`） | 日志装配（显式回测会话置 `config.LogOptions.Buffered`，经 `bufferedLogSyncer` 把日志行批量成 ≤4 KiB 的写入，行序与内容不变，满块、100 ms 定时、`Sync`（错误级日志、关闭）时落盘）。 |
| | `inprocess_backtest.go` | `InProcessBacktests`（`sched.Executor` 的进程内实现）：解析任务 `Args`，按“市场/场所/数据目录/数据库”分组各开一个 session 与共享 `opt.TrialRunner`，每个回测在基础运行时的 fork 上运行（`opt.BacktestOptions.Logger` 提供任务自己的 logger，`openLogger(..., toStdout=false)` 只写任务 `out.log`）；`newBacktestExecutor` 按 `BANBOT_BACKTEST_EXECUTOR` 选择进程内（默认）或子进程。 |
| 会话与运行时 | `runtime_entry.go` | `explicitEntrySession`；`openExplicitEntrySession*`；`marketsFor`（按配置的 `markets`/`venues`/`accounts`、环境与是否实盘账户调用 `market.NewMarkets`，相同指纹的 Runtime 共享同一组场所会话，会话由 session 关闭）；`newRuntime`（`composeRuntime` 后执行 `syncRuntime`：`Runtime.SyncMarkets` 与各场所杠杆档位初始化）/`newStorageRuntime`（不带场所，仅存储、目录与配置）；`openRuntime(Profile, snapshot)`/`withRuntime(Profile, snapshot, fn)`（按 Profile 取运行模式、是否带场所与起始时间，`withRuntime` 在 `fn` 返回后 `Runtime.Shutdown`；回测、报告、因子回测、下载、优化试验共用）；时序回测/实盘/下载/模拟/优化工厂（`runExplicitBackTest*`、`runExplicitTrade*`、`BacktestFactory`）。 |
| | `runtime_markets.go` | 市场辅助：`marketForIdentity`/`identityConfig`/`identityRuntime`/`identityExchange`（把“场所 id + 市场类型”身份映射到 Runtime 的某个市场，否则派生单市场配置的子数据 Runtime）；`runtimeToolQueries(rt, cfg, op, label)`（未限定品种的命令行工具用 `--market <label>`（`cmdkit.MarketFlag`）选一个市场，不给标签时须只有一个市场，否则 `Markets.Pick` 返回列出标签与 `--market` 的 `CodeNotSupport` 错误；`kline load/agg/export/purge/correct/repair-ranges/verify/adj-calc/adj-export`、`tool corr` 绑定该标志，操作只作用于所选市场的品种（`Catalog.MarketSymbols/ResolveIn/InMarket`）及其行情表族——另一个市场的同名品种是不同的 sid；`correct` 经 `series.KlineSyncDeps.Scoped` 把周期同步与区间修复限制在所选品种；`data export/import`（protobuf）与 `kline down` 不带该标志）；`live down-order` 的默认市场类型取其身份子运行时的唯一市场（`Markets.Sole`）；`instrumentsByDataVenue`（按品种所属市场的行情场所分组）；`ensureVenues`/`accountVenue`/`accountMarkets`（建立场所会话与账户的下单场所市场）。混合因子+时序回放（`replayMixedEngines`）要求运行时恰有一个市场（`Markets.Sole`，多市场返回列出标签的 `CodeNotSupport` 错误，不做隐式选择）；复权因子计算用 `Markets.Pick` 与 `--market`。 |
| | `account_venue.go`、`ledger_host.go` | 执行账户的下单场所与品种：`accountVenue`、`accountBroker`、`resolveAccountVenue`、`accountMarketsView`、`accountUnits`/`bindingUnits`（按品种接受或以类型错误拒绝）、`settlementDomain`、`resolveAccount`、`bindingVenue`；`ledgerHost`（`SettleEmitter` → `Store.ApplyBookEvent`、`PaperAdapter.SetMarketState`）、`ledgerSink`、`ruleBoundUnits`。详见 `05_biz_orders_live.md` §5a。 |
| | `runtime_maintenance.go`、`runtime_orders.go`、`runtime_web.go` | 数据导入导出（`RunDataExport`/`RunDataImport`）、区间修复与校验、订单对账（`RunCompareOrders`，`tool cmp-orders`）、下载交易所订单（`RunDownOrders`，`live down-order`）、平仓（`RunCloseOrders`，`live close-order`）、开发 Web 与 MCP 的运行时工厂（`NewDevWebServer`/`NewDevMCPServer`）。 |
| 引擎 | `engine.go` | 策略引擎抽象（见「策略引擎」）：`Engine{Name, Plan, Backtest, Live}`、`LiveEngine{PrepareLive, BindLive}`、`EnginePlan`、`BacktestEnv`/`LiveEnv`、注册表（`RegisterEngine`/`LookupEngine`，`internal/registry`）、`engineForSpec`、`Composite`（混合）、`ReplayHost`/`ReplayGuest`。 |
| | `engine_live.go` | 引擎无关的实盘驱动 `runTrade`/`runLive`（内嵌账户与 Hub 机器人共用：PrepareLive → 开会话 → 开场所 → StartProfiles → 每账户 BindLive → 每账户 goroutine 执行 `Engine.Live`），`runExplicitTradeSpecContext`，`runLiveEngine`（嵌入方/测试自带策略）。 |
| 时序引擎 | `engine_ts.go` | `timeSeriesEngine`：计划（独立运行要求历史可读/execution 声明）、回测（`runTimeSeriesBacktest`）、实盘（`PrepareLive`/`BindLive`/`Live`，内嵌与 Hub 两种拓扑）、作为混合回放的 `ReplayGuest`（`joinReplay`）。 |
| | `engine_ts_embedded.go` | prod 时序策略的内嵌账户级执行（`runTimeSeriesExecutionAccount`，需要 execution 账本）与 `buildTimeSeriesLiveConfigs`。 |
| | `engine_ts_facade.go` | 内嵌时序机器人（恒用 Hub 订单管理器）的装配：`tsHubLocalBridge`（构造 `LocalAccount` 的 `HubOrderBridgeConfig`，journal 为 `<数据目录>/execution/robots/ts-local-<hash>.json`，hash 取（会话身份/账户/结算域/排序后策略 ID））。`take_over_strat` 受支持（`TSOrderMgr` 渲染接管 lot，`biz/orders/ts_order_takeover.go`）。 |
| | `engine_ts_hub.go` | 时序机器人经 Hub 的账户级运行（`timeSeriesUsesHub`、`runTimeSeriesHubAccount`）。 |
| | `series.go` | `RunSeriesDown`（`series down`）与 `RegisteredSeriesSources`（`series list` 用），第三方时序覆盖范围补齐。 |
| | `refseries_sync.go` | `RunRefSync`（`series ref-sync`，别名 `sync-ref`）：成员关系（指数成分、行业）、汇率、收益率曲线、隔夜融资利率（`--swap`）与债券条款（`--bonds`）的同步。 |
| | `fin_down.go` | `RunFinDown`（`series fin-down`，别名 `sync-fin`）：下载配置品种或 `--pairs` 的基本面，`--statements`、`--since`、`--force`，输出按报表汇总（`fundamentals.DownFundamentals`）。 |
| 因子路径 | `factor_config.go` | Spec → `[]runner.Config`（`buildFactorConfigs`），含 archive 身份推导、价格推导、账户权重。 |
| 因子引擎 | `engine_factor.go` | `factorEngine`：计划（回测解析 `[]runner.Config`，实盘取因子账户）、回测、实盘（`PrepareLive` 校验并决定拓扑、`BindLive` 内嵌绑定或 Hub 注册、`Live`）；混合回放的 `ReplayHost`。 |
| | `engine_factor_backtest.go` | 因子回测统一入口（`unifiedFactorBacktestOutputContext`，可带 `ReplayGuest`），输出 `config.yml`、`resolved.json`、`events.jsonl`、`run.json`；`ValidateBacktestRunSpec`（`Engine.Plan` + 策略名检查）。 |
| | `engine_factor_live.go` | 因子实盘：`FactorLiveBinding`、绑定工厂注册表、`planFactorLiveRun`、账户配置合并。 |
| | `engine_factor_embedded.go` | 内嵌因子账户机器人 `runFactorsLiveWithStartup`（组装 SharedAccount、AccountSink、runner.Live）。 |
| | `engine_factor_banexg.go` | 基于 banexg 的默认因子实盘绑定与 funding 能力探测；因子 funding 数据源每分钟按账户整体轮询一次（一次 `FetchFundingCash` 覆盖全部订阅品种），瞬时场所读错误（`account.TransientVenueReadError`）保留游标、下次轮询重试而不终止数据源。 |
| | `embedded_banexg_binding.go` | 导出 `NewBanexgLiveBinding`：stock banexg 账户绑定。 |
| | `factor_storage.go`、`factor_history.go`、`factor_resolved.go` | 存储输入装配（K 线/内置多周期时序源/归档输入、`ScopedInputs`/`RefSymbols` 参考标的预加载、`AsOfField` 与同网格 `Field` 起始边界对齐，以及启用滚动品种池重排时自动为候选超集订阅决策 K 线的 `close`/`volume`/`quote` 及重排回看预热根数）、历史路径校验、解析后配置输出（含 `rolling_universe`）。 |
| | `engine_factor_hub.go`（Hub 因子机器人）、`factor.go`（`FactorSinkFactory`）、`source_plan.go`、`execution_config.go`、`execution_takeover.go` | Hub 账户分组执行、数据源计划选项、账户执行字段、执行接管所有者。 |
| 混合策略 | `engine_mixed_replay.go`、`engine_mixed_support.go` | 混合回放 `sharedReplay`（`replayMixedEngines`，事件模式）：宿主引擎（因子）提供历史时钟与账户 sink，客体引擎（时序）经 `ReplayGuest.joinReplay` 挂入每账户消费者；`runMixedFactorConfigs`、成交保存与单位合并。 |
| | `engine_mixed_live.go` | 混合实盘：时序策略通过 `prepareMixedLiveBinding` 挂到因子账户的 SharedAccount，经 `TSOrderMgr`（进程内 Hub）交易。 |
| | `strategy_run.go` | `Backtest`、`Trade`、`Research`：`backtest`、`trade`、`research` 三个统一子命令的 Spec 分派（命令定义在 `cli/research`、`cli/live`）。 |
| | `ui_preflight.go` | Web 回测预检（`InspectBacktestRunSpec`；`InspectBacktestRunSpecWith(spec, InspectOptions{SkipStrategyNames})` 跳过需要已编译策略的检查，错误携带类型化 `config.Issue`：`strategy_not_found`、`definition_not_found`、`run_policy_required`）；`ExecSchemaVersion`（执行库 schema 版本，供 `version --json`）；表达式命令 `validate`/`explain` 在 `cli/research`。 |
| Hub 守护进程 | `hub.go` | `RunHub`：公共行情 + 私有账户执行 socket（`hub` 命令及别名 `spider` 在 `cli/live`）。 |
| | `execution_robot.go` | execution 路径机器人共用的启动辅助：`startExecutionRobotCrons`、`hourOnlySymbolsFromSubs`、`ignoredExecutionConfigKeys`/`warnIgnoredExecutionConfig`、`rejectLiveOut`。 |
| 进程 | `root.go`、`process_setup.go`、`lifecycle.go`、`script_host.go` | `Root`（进程所有者：熔断开关、`runtime.Process` 登记（`NewProcess`/`StopAndWaitProcesses`）、脚本存储集 `SharedSet` 与脚本主机接线；`cli.App` 创建唯一一个，经命令上下文与 `Process.Root` 下传，无包级默认，独立 Root 互不共享）；`SetupProcess`（UTC、时间周期、系统语言的显式进程初始化）；机器人生命周期 journal（`openRobotLifecycle`，`internal/lifecycle`）；实盘脚本宿主（`scriptShared`，经 `scriptmcp.BindLiveEnv` 安装脚本 MCP 环境）。所有权树：`cli.App` → `entry.Root` → `runtime.Process` → `Runtime`。 |
| 实盘预检 | `live_inspect.go`、`account_check_report.go` | `InspectLiveRunSpec`（`validate-config --for live` 的静态预检，见 CLI JSON 表）、`CheckAccounts`（`tool check-account`）。 |
| 启动 | `run_plan.go`、`launcher.go` | `RunPlan`（由 `Spec` + `Command` 得到的纯数据：`Profile`、`Engine`（引擎名，混合为 `a+b`）、`Topology`、账户、场所、`Services`；`NewRunPlan` 调用 `config.ValidateLiveEnv/ValidateLiveTopology`，不创建资源）；`Launcher`（固定阶段 compose → attach → verify → sync → prepare → bind → start，之后 run/shutdown 由引擎循环与 `LiveHandle.Shutdown` 承担；测试替身经 `LaunchHooks{Verify, Sync, StartWeb, Trace}` 注入会话，无包级变量）；`withRuntime`。详见「启动架构」。 |
| | `runtime_notify.go` | `attachRuntimeNotifications`：execution 机器人的通知会话装配（后台启动 rpc 渠道、异常告警 core 并入 runtime logger、返回关停时发送 `bot stop` 的函数）。 |
| | `hub_paper_funding.go`、`execution_rules.go`、`ui_deploy.go`、`datadir/` | dry_run 永续的资金费：`paperFundingFeed` 每分钟轮询场所公布的资金费率，结算为与回测同形的 `ledger.BookEvent`（`funding_policy: venue-rate`）；`banexgRules`（场所市场元数据 → 执行品种规则）；开发端受管模拟盘的预检（`inspectManagedPaper`）；`datadir` 为新数据目录写入默认配置与消息目录（`init`）。 |
| | `hub_account_check.go` | `verifyHubProductionAccount`：Hub 生产账户注册前的账户体检。 |
| | `hub_account.go`、`hub_feed.go`、`hub_host_manifest.go`、`hub_registration.go`、`hub_robot_config.go` | 账户注册与解码、待处理 feed 的准入与观测、宿主声明清单、机器人侧 Hub 配置与公共快照。 |

时序表达式的实际 K 线腿进入订阅或混合回放计划。普通时序回测在 `HistProvider` 的 drain 边界推进派生序列，混合回放在每个历史批次分发完毕后推进。

### 2.2 opt

| 文件 | 作用 |
| --- | --- |
| `backtest.go` | `BackTest` 与 `BackTestLite`：`Init`、`FeedDataSeries`、`RunContext`（主循环、清仓、结果收集）、第三方序列补齐、订单回调、清算。不属于任何运行时市场的品种行情只用于参考回调，市场内品种的行情推进交易计时和钱包刷新。上市日期逐市场从其数据场所初始化；构造时逐市场校验数据场所身份（`venueIdentityErr`）；`draw_balance_over` 提取余额按 `cfg.QuoteCurrencies()` 计。轮动接力的临时运行时（`newRelayRuntime`）沿用父运行时的 `Markets`，价格状态为新建的 `com.NewMarketState()`。多市场参考行情按收盘顺序交付，收盘恰好等于历史边界的 K 线归上一段。历史边界触发上一段的待执行批次，批次决策沿用实际收盘时刻。 |
| `options.go` | `Options`：优化与报告工具（optimize、bt-opt、test-pickers、collect-opt、sim-bt、bt-result）的输入，由命令行 flag 构造。 |
| `backtest_lifecycle.go`、`backtest_signals.go`、`pairpicker_script.go` | 订单生命周期与信号记录（`order-lifecycle.jsonl`、`signals.jsonl`，见 §4.2、§4.6）；脚本选择器的注册与重载。 |
| `optimize.go` | 超参优化：`RunOptimize`、`runOptimize`、`optRun`（一次优化的试验槽位）及 `optAndPrint`/`optForGroup`/`optForPol`（批量 ask → 并行评估 → 按序写入 → tell）、`runBTOnce`。 |
| `trial_runner.go` | `TrialRunner`：`Prepare(snapshot)` 一次性构造 `SharedBacktestContext`（可 Fork 的基础运行时 + 只读 `data.BarWindowCache`）并按运行时数据计划下载历史；`Backtest(snapshot, opts)` 每个试验 Fork 一个独立运行时。`NewTrialRunner(factory, parallel)` 是不共享的普通模式（测试）。 |
| `backtest_prepare.go` | `BackTest.PrepareData`：数据计划预取。按 `Init` 的方式构造策略任务与预热窗口（允许下载），再沿对账 cron 走完动态品种刷新，不回放任何 K 线。 |
| `rolling.go` | 滚动优化 `RunBTOverOpt` 与选择器测试 `RunRollBTPicker`。 |
| `collect.go` | 优化日志收集 `CollectOptLog`（只读 `trials.jsonl`）。 |
| `search/` | 采样器接口与注册表（`Sampler`：`Ask(n)`/`Tell`，内置 bayes/random/tpe/cmaes/ipop-cmaes/bipop-cmaes/grid）和泛型选择器注册表 `Pickers[T]`。 |
| `web_trials.go` | 工作台试验空间校验、有限网格枚举、试验与滚动窗口的结构化输出。 |
| `common.go` | `OptInfo`、`OptGroup`、`ValItem`、`rollBtOpt`，策略参数 `ToPol`，`DescGroups`、`AvgGoodDesc`。 |
| `result.go`、`result_state.go`、`result_groups.go`、`result_files.go`、`curves.go`、`report_deps.go`、`pairpicker.go` | `result.go` 为 `BTResult`、依赖访问器、`Collect`、`Score`、`ParseBtResult`；`result_state.go` 为回测逐步状态（`logState`/`logPlot` 曲线与回撤采样、`applyLiquidation`、权益口径 `equityNow`、Ulcer 记录入口）；`result_groups.go` 为按品种/日期/收益区间/入场/出场分组与文本报告；`result_dims.go` 为报告期（`Collect` 内一次，不在逐 bar/逐成交路径）按市场标签/资产类别/结算币/策略的贡献分组 `marketGrps`/`assetGrps`/`settleGrps`/`policyGrps`（不算 Sharpe/Sortino/Ulcer，行带 `profitShare`，按利润降序；`unknown` 为未知维度；同时给 `pairGrps` 行补 `market`/`asset`/`settle`）与 `DetailSchemaVersion`（`dumpDetail` 写入顶层 `schema_version`，当前 1；无该字段的旧文件为版本 0，只在旧字段之上追加，旧字段名不变；`TestDetailJSONDimsShape`、`opt/testdata/golden/detail.json` 固定形状）；`result_files.go` 为 `printBtResult`、`dumpBtFiles`、`dumpDetail`、`DumpCharts`、订单 CSV 入口；`curves.go` 为累计利润曲线、订单权益曲线、`calcBtResultWithDeps`（由订单重算报告）、`CalcPairStats`；`report_deps.go` 为 `ReportDeps`；`pairpicker.go` 为 `PairPicker` 注册表。纯指标与输出写入器见下方 `metrics/`、`report/`。行为约束：`BTResult`、`ReportDeps`、`PairPicker` 注册表、报告/图表生成、订单统计；`BTResult` 的 `dumpDetail` 先写 `detail.json.tmp` 再改名并返回 `*errs.Error`（`core.ErrMarshalFail`/`core.ErrIOWriteFail`），`dumpBtFiles`/`printBtResult` 向上传递，最终回测写不出 detail.json 时命令以非 0 退出（NaN/Inf 指标由 sonic 序列化为 null，不报错）；`BTResult` 含 `DelistExits`/`GapExits`（退市/数据空洞强平单数）、`GapExitPnlShare`/`DelistExitPnlShare`（对应强平单 Σ|利润| 占全部订单 Σ|利润| 的比例）与 `dailyEquity`（`[UTC 日末 ms, 权益]`，逐日、不抽样；另有仅在发生缺资时出现的 `fundShortage`（见 05 文档钱包记账，指标表与日志同步提示）；回测中报告曲线的 K 线查询上界为 `TimeRange.EndMS`（`replayQueryEndMS`），曲线仍覆盖到订单末尾并沿用窗口内最后收盘价；随 Ulcer 日权益采集；`Collect` 的临时尾行在下一次 `recordUlcer` 前被撤掉，日键严格递增；5 分钟状态转储（`cronDumpBtStatus` 定时 goroutine）与喂入 goroutine 的 `logState`/`applyLiquidation`/`Collect` 由 `BTResult.stateMu` 串行）；**爆仓契约**（BtFeatureLevel 10）：`BackTestLite.onLiquidation`（`charge_on_bomb` 关闭）只记录 `liquidation`（时刻/品种/原 BOMB 文本）并终止数据循环，不取消运行时 context；`BackTest.RunContext` 照常清仓（`bot_stop` 平仓单改标 `liquidation`），再由 `BTResult.applyLiquidation` 把爆仓时刻到窗口末的权益记为 0（曲线按爆仓前采样密度补零样本、`dailyEquity` 逐日补 0、`minReal` 0、`maxDrawDownPct` 100），`Collect` 令 `totProfit=-totalInvest`、`totProfitPct=-100`、`finBalance=0`；Ulcer 累加器 `AllowZero` 使 0 权益按 −100% 回撤计、CAGR −1（UPI = −100/UI，有限）；`detail.json` 仅爆仓时出现 `liquidated:true`、`liquidated_at_ms`、`liquidated_symbol`、`liquidated_reason`；`out.log` 指标表多一行 `Liquidated`。优化试验与普通回测走同一条路径，同参同区间指标一致。组合引擎（factor/statarb）的 NAV≤0 见下方破产段与 07_factor_engine；`orders.csv` 末列 `funding` 为订单支付的资金费（正数为支付；真实 `funding_rate` 双向结算或 `bt_funding_apr` 近似值，取自 info `funding`），`exitFee` 是出场腿的手续费 `Exit.FeeQuote`，与资金费无关。 **破产（BtFeatureLevel 12，issue 162）**：`BackTestLite.checkEquityDepleted`（订单变动或新 bar 时间后，在 `FeedDataSeries` 末尾；`charge_on_bomb` 时不判）按钱包视图 `account.VenueBalances.EquityWithOrders`（余额 + 未平仓订单当下浮盈）≤ 0 记 `liquidation{cause: equity_depleted}`，之后 `FeedDataSeries` 直接返回 false（不再开仓）；`checkFinalBalance` 在收尾平仓后余额仍 ≤ 0 同样记破产；强平路径的原因为 `margin_liquidation`；`BTResult.LiquidatedCause` 输出 `liquidated_cause`；`applyLiquidation` 在 Ulcer 累加器因爆仓前日收盘 ≤ 0 失效时按 `DailyEquity` 重建（≤0 记 0）；`BTResult.equityNow`（曲线、Ulcer）与破产判定共用 `account.VenueBalances.EquityWithOrders`（默认；`bt_fresh_equity: false` 时曲线回到缓存浮盈口径，破产判定不变），该函数仅对合约市场叠加订单浮盈，现货 base 币已在钱包估值里。 |
| `equity_replay.go` | 离线权益重放（纯函数，不改回测行为、不升 `BtFeatureLevel`）：`ReplayEquity(ReplayParams)` 由已平仓订单列表（`ReplayOrder`：品种/周期/方向/入场均价/成交量/入场费/利润/e_create/e_update/x_update）、初始资金、起止时间、时间步 `StepMS`（订单周期的基础周期：4h/8h→1h、3d→1d，`ReplayBaseTF`）、图表采样时刻 `PlotTimes`、取价回调 `ReplayPriceFunc`（基础周期 K 线收盘）逐步重放 `bt_fresh_equity` 口径的权益：权益 = 初始资金 + 已平仓利润 + Σ 持仓订单 Profit；持仓 Profit 只在订单自身周期 bar 收盘刷新（入场后首次收盘前为 0），开仓费在余额与 Profit 各计一次；每步在首个事件后取样，`FirstSymbols`（单品种回测为该品种，多品种为空）之外的品种本步事件尚未处理（入场/出场不计、价格取上一根）；期末 = 初始资金 + 全部利润。指标复用引擎函数：日权益与 Ulcer 经 `BTResult.recordUlcer/collectUlcer`，回撤 `stats.CalcDrawDown`（逐步 → `MaxDrawDownPct`，图表样本 → `ShowDrawDownPct`），Sharpe/Sortino `CalcMeasuresByReal`（年化因子取 `ReplayParams.AnnualDays`，即 detail.json 的 `annualDays`，0 = 24x7 的 365；会话日历的运行必须传入自己的值）。重放权益 ≤0 返回 `NeedsRerun`（该回测订单本身会变，不给指标）。对 57 个引擎实跑真值：UPI 绝对误差 p50 0.0002、p90 0.0065、最大 0.086。bansite `backfill-metrics --rebuild-equity` 使用它。 |
| `reports_day.go` | 报表的交易日与基础货币辅助：`ReportDeps.instrumentOf/orderCalendars`（按订单 sid 取品种与日历）、`ReportDeps.baseConv`（→ `biz.RuntimeDeps.BaseConv`）、`orderBaseRate`、`reportDayCloses/fillDayCloses`（按交易日网格取各品种日收盘并前向填充）。规则见下方“报表的交易日与基础货币”。 |
| `tool_compare_orders.go`、`tool_btfactors.go`、`tool_cut_orders.go`、`tool_build_result.go` | 每个工具一个文件：订单对比（`CompareExgBTOrders`，在回测品种所属市场的交易场所上对比，市场无经纪场所时返回错误）、因子回测要求 `base_currency` 且按品种所属市场的数据场所分组下载 K 线、`FacArgs`/`FactorFunc` 因子注册、`BtFactors(BtFactorsOptions, deps)`（命令定义在 `cli/opt`，`opt` 不依赖 cobra）、`cutOrdersInRange`、`BuildBtResult`、（资产报告合并与结果压缩在 `cli/tool/offline/`：`ZipBacktestResult` 超过 `maxFileSize` 的文件一律略过；`ZipBacktestResultStrict` 供回传站点：`detail.json` 必须在场、不受 `maxFileSize` 约束而受 `maxDetailSize` 约束，缺失/超限/读写失败返回错误且不清理目录）。 |
| `metrics/` | 纯指标（不依赖 biz/runtime）：`AnnualFactor(endMS, cals...)`（唯一的年化因子入口，包装 `calendar.DaysPerYear`）、`FactorPeriods`、`HasCalendarDays`、`CalcMeasures`/`CalcMeasuresByReal`/`MeasuresByCurve`（Sharpe/Sortino，复用 `stats`）、`CalcBtScore`、`SampleOdNums`、`TopDrawdowns`，以及 `DailyUlcer`（UTC 日收盘记录、交易日历观察日重建、爆仓钳零、`Summary` 产出 Ulcer/UPI 与 `dailyEquity` 行；`BTResult` 内嵌它，`ReplayEquity` 直接使用）。 |
| `report/` | 输出写入器（字节级稳定，`opt/testdata/golden` 有黄金文件测试）：`Chart`/`ChartDs`/`DumpChart`（内嵌 `lines.html`）、`Card`（`card.json`，`schema_version` = `CardSchemaVersion`，旧文件缺该字段视为 0）、`RowItem`/`RowPart` 与文本表 `RenderTable`/`PrintGroups`、`Summary.Table`（指标表）、`DrawdownTable`、`Compose`、`WriteOrdersCSV`（`orders.csv`）、`WriteDetail`（`detail.json`，临时文件加改名，类型化错误）。 |
| `cli/tool/offline/` | 与回测内部无关的工具：`MergeAssetsHtml`（合并 `assets.html` 曲线）、`ZipBacktestResult`/`ZipBacktestResultStrict`（结果压缩）。 |
| `sim_bt.go` | `sim-bt`：从报告回放一段时间的回测。日志中的品种按“计价币(n): 代码…”记录，符号按唯一市场的类型重建，配置含多个市场时报 `errs.CodeNotSupport`。 |
| `runtime_factory.go` | `BacktestFactory` 类型：`(snapshot, BacktestOptions) -> (*BackTest, cleanup, err)`；`BacktestOptions{Mode, OutDir}`，`ModeFull`（正式回测：进度条、状态转储、运行调度、订单与信号输出）与 `ModeTrial`（优化试验：全部关闭，不下载数据）。 |
| `repro/` | 按需读取已完成的回测产物，生成带版本的确定性投影并定位首个差异。 |

#### 确定性结果比对

```sh
banbot tool compare-backtests /path/to/left-run /path/to/right-run
```

命令输出单行 JSON。退出码 `0` 对应 `{"version":1,"equal":true}`，`1` 对应 `equal:false` 及 `difference`，`2` 对应 `{"version":1,"error":"…"}`（例如目录不存在、产物无效或运行未完成）。`difference.path` 是规范化投影中的 JSON Pointer。`left` 和 `right` 是 `{"json":"…"}` 或表示路径缺失的 `null`。产物中的 JSON 空值编码为 `{"json":"null"}`。超过 512 字节的值预览带 `truncated:true`。

- v1 投影含 `version` 和 `reports`。普通回测使用 `main`，`--separate` 回测包含全部连续编号的 `policy_N` 子报告。统一回测可传入产物目录，或包含 `run/` 的任务目录。
- 时序回测使用 `detail.json`（含资产曲线）和 `orders.csv`。排除报告的 `createMS`、`outDir` 和订单表的本地 `sid`，保留模拟时间、标的及财务字段。CSV 订单时间以原报告记载的无时区文本比较，跨机器复验使用相同的显式 `display_timezone`（例如 `UTC`）。
- 统一回测使用完整的 v1 `run.json`、`events.jsonl` 中按原顺序记录的 NAV 和已接受执行账本事件。排除 manifest、策略和组合指纹、容量高水位以及面板和评价事件。统一报告内引用的 SID 保持产物口径，跨机器复验使用同一归档和 SID 映射。
- 对象键按字典序遍历。订单按入场时刻、标的、策略、周期、方向、入场标签和出场时刻排序，再用完整规范化记录消除并列。无序汇总分组和统一策略结果也固定排序。数字按产物中已有的十进制精度精确比较，去掉等价写法和负零，不使用浮点容差。对比保留缺失与空值的区别。
- 每份输入文件上限为 64 MiB，单条事件上限为 4 MiB。缺少必需产物会返回错误。比较投影用于核对已保存的结果，配置和行情来源仍由现有输入对比提供。

### 2.3 web

| 目录/文件 | 作用 |
| --- | --- |
| `main.go` | 对外入口：`RunDev`、`NewCommand`、`NewDevCommandWithFactory`、`StartApi(lifecycle, deps)`（实盘 API 只能由 `biz.RuntimeDeps` 启动）。 |
| `base/api_com.go`、`base/api_ws.go`、`base/websocket.go`、`base/ws_hub.go`、`base/biz_com.go` | 错误处理（`base.ErrHandler`）、K 线 WebSocket。除 WebSocket 升级、CSV 上传（multipart）、Agent 对话（SSE）与策略回调 `strat_call`（自由 JSON 体）外，所有 REST 路由都是 `op.Operation`。`WsHub` 是 `wshub.Hub[int32]`（按品种 sid 订阅）的薄封装，`Publish` 只序列化一次并以 `series` 主题帧入队；`NewWsHub(deps)` 绑定一个 `data.RuntimeDeps`，路由经 `RegApiWebsocketWithHub`、`RegApiKline` 注册，品种目录与数据源取自 `deps`。 |
| `wshub/` | 三类 WebSocket（K 线、实盘仪表盘事件、开发端状态）共用的泛型 `Hub[K]`，见下文「WebSocket Hub」。 |
| `base/ops_kline.go`、`base/ops_palette.go`、`base/api_kline.go`、`base/api_csv.go`、`base/indicators.go` | K 线与序列读取是 `op.Operation`：`kline_hist`、`list_kline_symbols`、`list_data_sources`、`get_series`（`KlineSeriesOps`/`KlineOps`）、`get_indicator_catalog`、`calc_indicator`（`IndicatorOps`），MCP 工具 `get_kline` 是同一读取加 1500 根上限（`KlineToolOp`，仅 MCP）；命令面板 `PaletteOp` 由开发端与实盘共用。`RegApiKline` 用 `op.Fiber` 挂载这些操作。另含 CSV 上传/列表/取数、指标计算（`DrawInd`、`AdvInd`）。 |
| `op/` | Web 操作层，见下「Web Operation 层」。 |
| `connect/` | 开发端与实盘共用的配对/API Key 服务 `Service`（懒开令牌库、`Code`/`Tokens`/`Revoke`/`Redeem`，错误统一为 `mcp.ToolError`）。 |
| `approval/` | 实盘审批领域包，见下「实盘审批包」。 |
| `opgen/` | `go generate ./web/opgen` 生成 `web/ui/src/lib/api.gen.ts` 与 `ws.gen.ts`；`TestGeneratedTypesAreCurrent`、`TestGeneratedWsTypesAreCurrent` 在文件过期时失败。 |
| `dev/runtime.go`、`dev/common/runtime.go` | `DevServer` 组装与 `DevDeps`（`runtime.go`）；按市场标签解析 `data.RuntimeDeps` 的 `Core.DataFor`（经 `Markets.Pick`：不带标签时运行时须只有一个市场，否则返回列出标签与“the market parameter”的 `CodeNotSupport` 类型错误；未知标签 `CodeParamInvalid`）与按 sid 解析的 `Core.DataForSID`。 |
| `dev/main.go` | `web` 命令：host/port/password 参数、启动装配、静态资源。HTTP 守卫在 `web/base/httpguard.go`：`NewGuardedApp`（有密码时 `BasicAuth` + `SameOriginWrites`，无密码时 `LoopbackOnly`）、`SameOrigin`/`SameOriginGuard`/`JSONOnly`、`IsLoopbackHost`、`ListenWithContext`、`OpenURL`。 |
| `dev/api_dev.go` | 开发 API 路由登记（`RegAPI`，见 2.3.1）、回测运行配置装载（`dev/backtest/service_preflight.go` 的 `loadBacktestRunSpec`，请求配置快照与时序回测必填项校验在 `workspace/runcfg`）。`GET /api/dev/logs` 读取当前 Web 实例通过 `--logfile` 配置的日志文件，按字节向前翻页（`cursor`、`limit`，响应 `{data,status,next_cursor}`）。 |
| `dev/editor/script_task.go` | 任务中心 mode `script_run`：运行 research/ui 脚本（数据读取经 `script/hosts`，副作用只捕获不派发），任务行保存源码（config）、复现参数（args：哈希、asof、seed、params、input）与摘要（info）；结果落盘 `<data_dir>/script_run/<id>/result.json`，`ScriptRunResult` 按 `rows` 偏移游标分页（单页 ≤48KB，首页带 columns/series/markers 等其余字段）；执行体是 `workspace/scriptrun.Runner`（显式 `Deps`：数据库、数据目录、准入、行插入与默认 Provider；每个 editor 处理器一个实例，无包级状态），`script_task.go` 只做接线与错误映射（`sched.Fault` 经 `common.FaultError`，幂等键失败经 `common.McpSubmissionError`）；最多 4 个并行，5 分钟超时，取消经 ctx 中断解释器；重启后未完成任务标记为 interrupted；任务档提交通过 editor 处理器自己的 `scriptmcp.Env.TaskSubmitter`（`submitScriptTask`）提供（无包级注册点）。 |
| `dev/common/task_center.go`、`dev/common/task_build.go`、`dev/common/download_task.go`、`dev/editor/task_build.go`、`dev/data/download_task.go`、`dev/tasks/ops_tasks.go` | 任务中心 HTTP/MCP 适配：任务详情聚合、构建产物路径解析与 `task_artifact` 流式下载、维护任务运行器的遥测写入；状态与存取规则在 `web/workspace/task`。 |
| `dev/backtest/common.go`、`dev/common/common.go`、`dev/common/task_recovery.go`、`dev/common/service_cancel.go` | 回测调度适配：`backtest.Handlers.NewScheduler` 把 `web/workspace/task/sched` 接到本服务的数据库、目录与进度推送；`common.CollectBtTaskResult` 按统一/普通/`--separate` 顺序读报告；`Core.TaskBaseDir`/`TaskReportDirs` 与路径辅助函数转调 `workspace/task`；`FaultError` 把 `sched.Fault` 映射为 HTTP 状态；`cancelResearchTask`、`Core.RecoverTaskExecutions` 为薄封装。 |
| `dev/common/preflight.go`、`dev/common/reports.go`、`dev/common/data_tools.go`、`dev/data/ops_data.go` | 回测预检（策略模板与 Agent 脚手架在 `workspace/editor`，由 `dev/common/service_editor.go` 适配）、统一回测报告读取（`reports.go` 把任务库与目录布局注入 `workspace/report.Service`，`ReportErr` 把读取器错误映射为 HTTP/MCP 错误）、数据工具任务（`run_data_tool`，业务在 `workspace/data.StartTool`）；开发端 WebSocket 在 `workspace/devws`。 |
| `live/main.go` | `apiServer` 生命周期、`startAPIServer`（CORS、路由分组、静态资源、监听）。 |
| `live/access/auth.go` | 公开接口（`/login`、`/auth_options`、`/captcha_challenge`、`/ping`、`/strat_call`）、JWT 签发与中间件、策略回调鉴权。`login_guard.go` 限流锁定与客户端 IP，`turnstile.go` Turnstile 校验与 `auth_options`，`pow_captcha.go` 内置 PoW 验证码；`web/credential` 凭据生成工具。 |
| `live/gwlink/regapi.go`、`live/common/runtime.go` | `/api/bot` 路由登记（`Link.RegApiBiz`；余额、订单、统计、收益、平仓、延迟开仓、配置、日志、下载交易记录各在领域包）。`common.WrapAccount` 做账户角色校验，默认拒绝：请求未携带账户授权（`accounts` 本地值缺失，即未经鉴权中间件）返回 403；仅经 `RegisterBotAPI` 挂载的路由视为鉴权委托给调用方而放行。 |
| `live/ops_read.go`、`live/gwlink/mounts.go`、`live/dashboard/ops_read.go` | `OpMounts`（供 opgen）；`gwlink.Link.ApiMounts` 汇总 `/api/bot` 全部操作并构建 OpenAPI 文档；`get_bot_version`、`get_risk_summary` 等在 `dashboard/ops_read.go`，`get_agent_order` 在 `orders/agent_api.go`；`common.Core.RequestPrincipal`/`AccountPrincipal` 把请求解析为 `op.Principal`。 |
| `ui/run.go` | `ServeStaticAt`：检查 `uidist/version.txt` 与 `core.UIVersion` 是否一致，不一致则从 GitHub/Gitee 下载 `dist.zip` 并解压。 |

#### 2.3.1 开发 API 路由（`web/dev/api_dev.go` `RegAPI`）

无密码开发 Web 仅允许回环监听及回环请求主机名，不提供跨域访问。写请求（非 GET/HEAD/OPTIONS）和 WebSocket 升级由全局中间件强制同源检查（`Origin`/`Referer`/`Sec-Fetch-Site` 须与 `Host` 一致），不依赖各路由自行调用。使用非回环主机名访问时需要配置 Web Basic Auth。

- 因子回测：`GET /api/dev/bt_factor_timeline?task_id=&result=&line=&cursor=&limit=` 按运行结果索引读取因子目标持仓时间线。按决策分页，`limit` ≤ 50（默认 50），回复的 `next_cursor` 为不透明游标（内部为决策偏移）。可用 `line` 查看指定事件行的目标、接受事件和因子快照。
- 策略文件：`strat_tree`、`file_op`、`new_strat`、`text`、`texts`、`save_text`、`strategy_catalog`、`available_strats`
- 开发端的 `/api/dev/setup/{mode,config,yaml,test}` 与 `/api/dev/onboarding/status` 是 `op.Operation`（`web/dev/deploy/ops_setup.go`，业务在 `web/workspace/setup.Service`），以 `base.SameOriginGuard` 作为 `op.FiberOptions.Before` 挂载，沿用开发 Web 鉴权并拒绝跨来源请求；仅设置模式的服务只挂载这些操作与 `ConnectOps`。失败用统一错误体 `{"error":{code,field,message,details}}`，表单字段错误在 `details`（键为表单字段，值为 `invalid|required|conflict|connection_failed` 等）。读操作（`get_onboarding_status`、`get_setup_config`、`get_setup_yaml`）同时是 MCP 工具；写操作 REST 版（`save_setup_config`、`save_setup_yaml`、`check_setup_connection`，仅 REST）与 MCP 版（`preview_setup_config`、`apply_setup_config`、`test_setup`，仅 MCP，带预览与 `confirm` 门）输入不同，分开定义。表单原子更新 `config.local.yml` 中指定节点，原样保留未编辑节点的数据。摘要覆盖读取的配置层，启动参数指定的上层文件仍有优先权。高级 YAML 只接受 `base` 和 `local` 两个文件标识，按原位置恢复掩码对应的凭据。预览省略注释，含锚点、别名或合并键的文档由主机侧编辑。连接测试使用有限时的 PGWire 探测或 banexg 公共行情读取，数据库自动创建、账户认证与交易均不属于探测。
- 构建：`build_envs`、`build`
- 优化（`web/dev/research/ops_optimize.go`）：`GET opt_options`、`GET opt_tasks`、`GET opt_trials?task_id=&cursor=&limit=`（操作 `get_optimize_trials`，与 MCP 工具同一定义）、`GET opt_trial_detail?task_id=&trial=`（操作 `get_opt_trial_detail`）、`POST run_optimize`、`POST cancel_optimize`。表单留空时采用当前运行配置，填写 YAML 时使用完整运行配置。无效配置返回简短的字段诊断。
- 因子工作台（草稿与研究任务在 `web/workspace/research`，路由与鉴权在 `web/dev/research/ops_factor.go`）使用开发端 Basic Auth。`POST factor_draft` 对提交的单文档 YAML 读取并回写所选因子策略的 definition、expressions、组合构造器、模式和名义额字段。返回草稿，保留未编辑的 YAML 节点。`POST factor_validate` 以 CLI 同款表达式编译器返回诊断或计划哈希、版本、输入、输出及状态预算。
- `GET factor_research` 查询启用状态，`POST factor_research` 启动固定参数的历史 `research` 子进程，`GET factor_research/id` 查询任务，`GET factor_research/artifact` 按类别分页读取原有 CLI 产物。`web --env-expand`（`CmdArgs.EnvExpand` → `Process.RequestEnv` → `DevDeps.RequestEnv` → `Core.RequestEnv`）默认为关：请求提交的配置（`LoadRunSpec`/`InspectBacktest` 预检、数据草稿 `DataDraftDeps.Env`、优化 `optimize.Source.Env`）按 `EnvDisabled` 解析，开启后才可读服务进程环境；服务自己的 `--config`/数据目录文件与默认优化来源始终 `EnvExpandAll`。`--factor-research` 默认为关，开启时要求开发端 Basic Auth 密码。浏览器提交要求同源，任务使用隔离的默认研究账户。执行快照接收归档目录内的相对路径及有限的研究配置，不接收账户凭据或账户存储设置。
- 回测：`bt_tasks`、`bt_options`、`factor_params_draft`、`backtest_preflight`、`run_backtest`、`bt_detail`、`bt_orders`、`bt_order_summary`、`bt_config`、`bt_logs`、`bt_html`、`bt_strat_tree`、`bt_strat_text`、`del_bt_reports`、`update_note`、`compare_assets`
- 回测预检和 Web/MCP 提交前校验当前二进制是否注册配置中的时序策略。`js:` 策略由执行时的工作区脚本库解析。失败回测的任务详情和 `bt_logs` 原始视图优先展示脱敏后的子进程输出 `command-error.log`，缺失时读取 `out.log`。按回放时间筛选的 `bt_logs` 读取报告日志 `out.log`。
- 回测任务操作（`web/dev/backtest/ops_bt.go`；提交、取消与网格排队在 `web/dev/backtest`，网格展开、重跑参数与对比在 `workspace/report`）：`GET backtest_snapshot`、`GET backtest_batch`、`GET compare_metrics`、`POST cancel_backtest`、`POST rerun_backtest`、`POST run_backtest_grid`。
- 统一任务中心（操作 `list_tasks`、`get_center_task`、`get_task_center_status`、`cancel_task`，`web/dev/tasks/ops_tasks.go`）：`GET tasks`（`mode`、`status`、`cursor`、`limit`，返回 `{items,next_cursor}`，`limit` ≤ 100、默认 30）、`GET task?id=`、`GET task_artifact?id=`（构建二进制，原始响应）、`POST cancel_task`（`task_id`，也是 MCP `cancel_task`）。同一任务由工作区 SQLite 的 ID 定位。
- 开发 Web 和 MCP stdio 在接受请求前检查下载、导入、回测和优化的运行中记录。执行者在发布运行中状态前持有数据目录 `.dev-task-executions/` 下的任务锁。回测和优化子进程继承锁，启动时仍有执行者的记录继续保持原状态，并每五秒复查直至终止。无执行者的记录转为 `interrupted`（状态码 6），保留进度、配置和已有产物。任务中心可从保存的配置重跑回测，下载、导入和优化链接到原提交入口。工作区升级前应停止使用旧版本的开发 Web 与 MCP 实例。
- 浏览器调用 `rerun_backtest` 时执行同源校验。
- 列表上限：`symbol_data`（`limit` ≤ 5000）、`symbol_gaps`（≤ 1000）、`bt_tasks`（≤ 500）、`symbols`（≤ 5000）、`logs`（字节，≤ 1 MiB）、实盘 `orders`/`incomes`（≤ 1000）、实盘 `log`（≤ 1 MiB）以结构体 `validate` 标签声明，超出或为负返回 400。其余分页接口（`series`、`tasks` 等）沿用各自文档中的夹取或 400 规则。
- 回测任务卡片曲线：报告写入方（`opt.BTResult.DumpCharts`）在 `assets.html` 旁写 `card.json`（`opt/report.Card`：`schema_version`、`reals`、`used`，各最多 160 点，临时文件加改名；稳定产物，契约见 bandoc `guide/reports.md`，读取方忽略未知字段、缺失版本按 0）。`bt_tasks` 只读 `card.json`；旧报告无该文件时仅首次解析 `assets.html`，并把结果缓存为 `card.json`。`research` 清理 `assets.html` 后卡片仍可读。
- `cancel_task`、`cancel_backtest` 和 `cancel_optimize` 只接受 `application/json`。设置、引导状态、高级数据诊断、回测交接草稿和任务取消对请求中提供的 `Origin` 与 `Referer` 核对连接协议、主机和有效端口，并拒绝跨来源的 `Sec-Fetch-Site`。来源判断使用实际连接与 HTTP Host，不使用转发标头。CLI 可省略浏览器标头。
- 确定性结果比对：`GET /api/dev/compare_backtest_results?left_task_id=&right_task_id=` 从开发端回测根目录读取两个已完成任务的产物，在 `data` 返回与 CLI 同版的比较结果。产物缺失、无法读取或校验失败时返回错误。
- 研究界面：`bt_detail?research=true` 附带运行信息，`GET bt_research_curve?task_id=` 读取时序报告的资产点，`GET bt_benchmark?task_id=&symbol=` 读取本地持有基准，`POST bt_data_draft` 与 `GET opt_trial_draft?id=&trial=` 返回可编辑的回测 YAML。
- 数据：`symbol_info`、`symbol_gaps`、`symbol_data`、`series_ranges`、`symbols`、`data_tools`、`download`
- 品种载荷：`symbols`、`symbol_info`、`series_ranges`、`bt_detail.exsMap` 与实盘 `/api/bot/exs_map` 的品种统一由 `web/base/symbol_view.go` 的 `SymbolView` 输出品种身份（`sid`、`symbol`、`scope`、`asset`、`kind`、`market`、`venue`、`combined`、`list_ms`、`delist_ms`、`agg_rules`）。`market` 是品种所属运行时市场的标签（`Catalog.MarketOf`，不属于任何市场时为空），`venue` 是该市场的数据场所（`Catalog.VenueOf`），`scope` 为上市范围。请求用 `base.InstrumentRef`（`sid`，或 `symbol` + 可选 `market` 标签）指定品种，`base.ResolveInstrument` 解析：有 `sid` 直接取目录；有 `market` 时经 `Symbols.Markets().Get(label)` 在该市场内查找；否则按标签顺序在运行时全部市场中查找（`Catalog.Resolve`），`symbol` 可为规范符号或显示短名。
- 开发端按市场选择：`GET symbols` 的 `market` 查询参数为运行时市场标签，缺省列出全部市场，响应为 `{items, next_cursor, total, market, markets}`（`markets` 为各市场的 `core.MarketRef` 清单，`next_cursor` 为空表示末页）。需要单个市场的请求（`data_tools` 请求体 `market`、`download`/`purge`/`correct`、MCP 同名参数）用标签指定，运行时只有一个市场时可省略；有多个市场而未指定时返回 HTTP 400 的类型错误（`CodeNotSupport`，“works on one market, this runtime has N (a, b): name the market”），未知标签返回 400 `unknown market …, markets of this runtime: …`。`symbol_info`、`symbol_gaps`、`symbol_data` 与 `series_ranges` 没有 `exchange`/`market` 查询参数，由 `id`（sid）确定品种及其所属市场。`bt_data_draft` 与基准响应的数据源为 `{market, venue, series, namespace}`，回测对比与优化草稿的数据源汇总为 `{markets: "a,b", venues: "x,y", namespace}`。
- `/api/kline`（`web/base`）：`GET /symbols` 列出运行时各市场的品种（可用 `market=<标签>` 限定一个市场，按市场标签、符号排序），每项为 `sid`、`symbol`、`short_name`、`scope`、`asset`、`kind`、`market`、`venue`；`GET /hist`、`GET /order_excursion` 与 `/api/ws/ohlcv` 的 `subscribe`/`unsubscribe` 用 `sid` 或 `symbol`（+ 可选 `market` 标签）指定品种。读取与补下载走品种所属市场的数据场所（`data.RuntimeDeps.For(ins)`）；不属于任何市场的品种 `/hist` 返回参数错误、`/order_excursion` 返回 404。
- 高级数据：`GET data_source_capabilities` 列出当前开发端目录、时间周期、历史可见性与下载能力。以 `source`、`timeframe` 调用 `GET data_series_diagnostics` 查看 schema（K 线带 `sid` 时描述该品种所在表族的 `bar_<family>_<tf>` 表，不带时为默认族），增加 `sid`、`start`、`end` 可查最多 366 天的覆盖与原值（默认 100 行，最多 1000 行）。`POST data_series_download`（操作 `start_data_series_download`，仅界面使用）接收 `source`、`timeframe`、`sid`、`start_ms`、`end_ms` 和 `idempotency_key`，复用开发端任务库和数据工具单任务并发限制，经与诊断读取相同的同源守卫，请求体不超过 4096 字节；校验与解析（`workspace/data.PlanDownload`）与任务提交（`web/dev/data/data_series_download.go`）分离。下载仅面向当前交易所与市场中的正 SID，限制 366 天且最多 10 万根。任务 ID 可在 `/data/download?id=<ID>` 查询。
- 数据诊断：`GET data_derived_diagnostics` 编译表达式或 JSON 声明，解析来源腿、对齐和预热。 `GET data_audit_reports` 按归档和半开时间范围查询实例报告，`GET data_audit_report?id=<ID>` 打开详情。这组高级数据和诊断路由使用开发 Web 的 Basic Auth 或匿名回环地址策略，并检查浏览器请求来源。开发端按实例数据目录授权。
- 其他：`ws`、`logs`
- 助手：`GET /api/dev/agent/status` 返回配置状态，`POST /api/dev/agent/chat` 以 SSE 返回对话和工具事件（含 `ui_cmd`），`POST /api/dev/agent/ui_result` 回传页面执行结果，均沿用开发 Web 的鉴权。
- 部署（逻辑在 `web/workspace/deploy.Paper`，路由为 `web/dev/deploy/ops_deploy.go` 的 `op.Operation`，经 `Paper.Guard` 要求本机密码模式与回环同源；`get_deploy_options`、`preview_deploy` 同时是研究 MCP 工具，其余仅 REST）：`GET /api/dev/deploy/options`、`POST /api/dev/deploy/preview` 和 `POST /api/dev/deploy/start` 预检并启动模拟盘。用 `GET /api/dev/deploy/runs` 或 `GET /api/dev/deploy/run?id=…` 观察，`POST /api/dev/deploy/stop` 请求优雅停机，`POST /api/dev/deploy/live-preview` 生成实盘配置差异和检查单。
- 实盘部署包（构建逻辑在 `web/workspace/pkg.Service`，路由适配在 `web/dev/deploy/ops_package.go`）：`POST /api/dev/deploy_package`（`create_deploy_package`）创建导出任务并立即返回 `task_id` 与一次性访问信息 `access`；`GET /api/dev/deploy_package_status?id=`（`get_deploy_package_status`，同时是 MCP 工具，MCP 结果不含下载地址）查询 `building|ready|failed`、进度与下载地址；`POST /api/dev/deploy_package_cancel`（请求体 `{id}`）取消构建。三者是 `op.Operation`，响应为裸对象，均挂在 `base.SameOriginGuard` 之后。`GET /api/dev/deploy_package_file?id=` 下载 zip，是返回 `op.Stream` 的操作，同样挂 `base.SameOriginGuard`。构建任务写入任务中心由 `pkg.Journal` 接口注入。
- 命令面板：`GET /api/dev/palette?q=` 沿用开发 Web 的回环与 Basic Auth 策略。搜索工作区 Go 策略源码路径、SQLite 中的回测、下载和优化任务类型与 ID，以及已缓存的品种。查询按字面匹配，每类最多 8 条。工作区扫描有深度及条目上限，数据源不可用或扫描预算不足时通过 `partial` 提示，保留可用结果。

#### 2.3.2 因子实盘视图

`web/live/portfolio/factor_api.go` 在账户鉴权下提供 `GET /api/bot/factor_state`。`/dash/factor` 由接口的 `enabled` 控制菜单项。内嵌 execution、带订单桥的 Hub 和仅绑定账户读取器的 Hub 使用最新已接受计划里的 `Targets` 与执行账本 `Lots`，按策略、品种和 SID 对齐。目标、实际和差值用有符号步数表示，JSON 用字符串保留整数精度。账本不可读或缺少对应计划数据时，相关字段为空。`pair_states` 按策略报告固定配对、滚动配对和篮子的成员与模型方向。菜单查询可用 `include_pairs=0` 跳过配对读取。`hub` 标记表示该机器人使用 Hub，页面说明私有交易所数据需从 Hub 账户所有者获取。

### 2.4 notify/channel

| 文件 | 作用 |
| --- | --- |
| `channel.go` | `Channel` 接口（`Send`、`Start(ctx)`、`Close(ctx)`）、`Deps`（`Session`、`Mailer`）、渠道注册表（`RegisterChannel(type, factory)`，`internal/registry`）、`buildChannels`（合并账户级覆盖；各渠道构造函数 `NewWebHook`/`NewWeWork`/`NewEmail`/`newTelegram` 对非法 `rpc_channels` 项返回带 `rpc_channels.<名>` 前缀的错误，启动因此以明确信息失败；`buildChannel` 仍把第三方工厂的 panic 兜底成同类错误）。没有包级通知状态与包级 `SendMsg`。 |
| `session.go` | `Session`：唯一的 `notify.Notifier` 实现与一次运行的生命周期 owner；`Start(ctx)` 惰性构建渠道，`Notify(ctx, msg)`（模板渲染 `render` 只此一处：`webhook[type]` 或 `DefaultWebhook`，写入 `name`；扁平 map 用 `notify.FromMap`）、`Stop`（只发停止信号）/`Join`、`SetScripts`。 |
| `notification_check.go`、`notification_test_delivery.go` | 账户渠道投影和独立的同步测试投递。由启动配置选择目标，使用固定消息、最多四个并发投递和 8 秒共享期限，返回渠道编号、状态和固定原因码。 |
| `webhook.go` | `WebHook`：按 `msg_types`/`accounts`/`keywords` 过滤，队列发送，`min_intv_secs` 限速，`retry_delay` 重试，代理客户端缓存。 |
| `wework.go`、`email.go` | 企业微信（access token 缓存、重试）与 SMTP 邮件（批量合并）。 |
| `telegram.go`、`telegram_transport.go`、`telegram_commands.go`、`telegram_auth.go`、`telegram_script.go`、`telegram_runtime.go` | Telegram 拆为：渠道本体与发送（`telegram.go`）；传输（`telegram_transport.go`：`initDashBot` 经 banconn 仪表盘中转、`initCustomTgBot` 自建 bot、更新路由）；命令表（`telegram_commands.go`：`commandTable()` 列出斜杠命令、键盘按钮、回调与脚本命令，`/orders`、`/close`、`/status`、`/disable`、`/enable`、`/help`、`/menu`、`/scripts`、`/script_off` 等）；授权（`telegram_auth.go`：`isAuthorized`、chat id）；`telegram_runtime.go` 从所属 `Session` 取订单、钱包、配置、时钟，无会话时为空状态。 |
| `signal_push.go` | 信号推送：`SignalOrderMsg`（与 bansite `biz.SignalOrderMsg` 同构，action `signalOrder`）、`SignalPusher`（容量 1024 的有界队列，满则丢最旧；同 `local_id` 合并为最新；单 worker 发送，失败按 1~30 秒退避重试；重连后重放最近 32 条已写出消息，靠 bansite 按 `local_id` 幂等）、`StartSignalPush`/`StartSignalPushWith`（后者显式传入 `SignalTokenFetcher`，测试用本地 bansite 时替换；独立 `ClientIO`，worker 内惰性建连，`init` 名为 `<name>_signal`，收到 `getSecret` 后才发送）。密钥只在消息体内，日志不输出。 |
| `exc_notify.go` | zap core 异常通知：每个 core 持有实例聚合器（`scopedExceptionState`，按调用位置聚合、60 秒节流、计时器回收），无包级缓存。 |
| `exc_notify_sender.go` | `NewExcNotifyWithSender`：把聚合后的告警交给回调而非 `Session`（execution 机器人传入非阻塞队列，渠道故障不影响日志与交易）。 |

### 2.5 web/agent/model

| 文件 | 作用 |
| --- | --- |
| `model.go` | `ModelConfigProvider`/`ModelNamesProvider` 接口、`createChatModelFromConfig`（按 `api_type` 选择 OpenAI 兼容或 GLM 实现）。无进程级缓存，调用方自行持有模型实例。 |
| `glm.go` | 智谱 GLM 的 `model.ToolCallingChatModel` 实现，流式接口传递工具调用增量及工具消息。 |
| `tool_model.go` | `NewToolCallingChatModel`：`web/agent` 与 `cli/tool/inspect.go` 通过此入口创建 GLM 或 OpenAI 兼容模型。 |

## 3. 核心类型与接口

| 名称 | 位置 | 要点 |
| --- | --- | --- |
| `explicitEntrySession` | `entry/runtime_entry.go` | 一次 CLI 执行的会话（`process` 是 `Root.NewProcess` 创建的 `runtime.Process`；会话关闭时先 `Process.Close`，再关存储与场所会话）：`process`、`runSpec`、`markets`（按配置指纹缓存的场所会话集）、`live`（实盘/dry_run 装配经 `ensureVenues` 建立的全部市场会话；各账户经 `accountVenue` 取自己 broker 的会话，见 `account_venue.go`）、`storage`、日志、profile。所有配置型命令的装配入口。 |
| `FactorLiveBinding` | `entry/engine_factor_live.go` | 账户绑定：`Account`、`Transport`、`Symbols`、`AccountInstruments`、`TS`（时序桥 `FactorTSLiveBinding`：`Bridge`/`Jobs`/`Subscriptions`）、`Absence`、`Record`、`VerifyFunding`、`Sources`、`BootstrapCapital`、`Close`。`FactorLiveBindingFactory`按名称注册于 `factorLiveBindings`（`RegisterFactorLiveBinding` 注册）。 |
| `FactorSinkFactory` | `entry/factor.go` | 自定义因子输出 sink 的工厂，`runFactorReplayCommand` 使用。 |
| `HubAccountConfig` | `entry/hub_account.go` | Hub 内账户的声明配置，由 `hub.HubAccountRegistration` 解码。 |
| `hubFeedHost` | `entry/hub_feed.go` | 管理待处理 feed 的准入、时钟观测、关闭与排空。 |
| `BackTest` | `opt/backtest.go` | 回测主体：`Init`、`FeedDataSeries`、`RunContext`。`isOpt` 标识优化内部运行。 |
| `BackTestLite` | `opt/backtest.go` | 轻量回测（优化/滚动场景复用的精简版本）。 |
| `TrialRunner` / `BacktestFactory` | `opt/trial_runner.go`、`opt/runtime_factory.go` | 试验运行器（Fork 基础运行时 + 共享行情缓存）；工厂是不共享时的构造回调，返回 Runtime 清理函数。 |
| `OptInfo` / `OptGroup` | `opt/common.go` | 一次优化试验的参数、得分、`BTResult`；一组（策略、方向、标的）的结果集。 |
| `BTResult` | `opt/result.go` | 回测结果汇总（收益、回撤、订单、图表数据）。 |
| `ReportDeps` | `opt/report_deps.go` | 报告所需依赖（配置、钱包、数据库、时钟、`Markets`），由 `NewReportDeps(biz.RuntimeDeps)` 构造。品种按运行时市场解析（`symbol` → `Catalog.Resolve`），行情查询会话 `queries(ins)` 绑定品种所属市场的数据场所。 |
| `PairPicker` | `opt/pairpicker.go` | 交易对选择器函数类型；`internal/registry` 注册表，`RegisterPairPicker`（重复名/空名/nil 返回错误）、`GetPairPicker`、`UnregisterPairPicker`（脚本选择器重载）、`SnapshotPairPickers`。 |
| `FactorFunc` / `FacArgs` | `opt/tool_btfactors.go` | `bt-factor` 工具的因子注册表，API 与 `PairPicker` 一致（`RegisterFactor`/`GetFactor`/`UnregisterFactor`/`SnapshotFactors`）。 |
| `WorkbenchSpace` | `opt/web_trials.go` | 超参空间即 `defs.Schema`（`defs.SchemaFromHyper(pol.HyperParams())`）：按 schema 校验网格值/区间覆盖并 `Narrow`，`opt/search` 的采样器从同一 schema 的搜索轴（`Axes`）取值。 |
| `DevServer` | `web/dev/runtime.go` | 开发 Web 组装根：内嵌共享 `common.Core`（状态、`WsHub`、数据工具闸门 `Tools`）并持有六个领域 `Handlers`（`data`/`editor`/`backtest`/`research`/`tasks`/`deploy`）。 |
| `DevDeps` | `web/dev/runtime.go` | 构造 `DevServer` 的依赖集合。 |
| `WsHub` | `web/base/ws_hub.go`、`web/base/websocket.go` | 订阅管理（按 sid），`Publish(*spider.SeriesMsg)` 按首行 `Sid` 广播，帧为一次性拼接的 `{topic:"series",data:{series,secs,upd}}` JSON；`SeriesMsg.Market` 在运行时观察者消息中是品种所属市场标签。 |
| `wshub.Hub[K]` / `Client[K]` / `Topic[M]` | `web/wshub` | 泛型 WebSocket 扇出，见「WebSocket Hub」。 |
| `AccountSnapshotPayload` | `web/live/portfolio/account_snapshot.go` | `GET /account_snapshot` 与 MCP `get_account_snapshot` 的响应：按账本来源（模拟账本/内嵌 execution/Hub 快照/场所余额）给出每币种现金与每品种持仓，`instruments`（持仓品种在 catalog 中的 `base.SymbolView` 事实：asset、kind、market 标签、venue，按持仓的 `instrument` 键；`web/live/portfolio/account_facts.go`，品种不在 catalog 时缺省），`balanceItems` 把现金行渲染为 `/balance` 的 `items`。 |
| `apiHandlers` | `web/live/handlers.go` | 实盘 API 处理器：内嵌 `common.Core` 与各领域处理器（`access`、`dashboard`、`gwlink`、`portfolio`、`safeguard`），绑定 `biz.RuntimeDeps`（钱包、订单、策略任务、配置）。 |
| `apiServer` | `web/live/main.go` | 实盘 API 服务器，实现 `ServerLifecycle`的 Stop/Join。 |
| `AuthClaims` | `web/live/access/auth.go` | JWT 载荷（`user` + 注册声明），HS256 签名。 |
| `Notifier` / `Message` | `notify/notify.go` | 通知端口与类型化消息 `{Type, Account, Fields}`。 |
| `Session` | `notify/channel/session.go` | 唯一的 `Notifier` 实现，持有渠道列表与渲染。 |
| `Channel` / `WebHook` | `notify/channel/channel.go`、`notify/channel/webhook.go` | 渠道接口与通用 Webhook 实现（队列、限速、重试）。 |
| `Telegram` | `notify/channel/telegram.go` | Telegram 渠道（通知、命令、仪表盘模式）。`notify.OrderManagerInterface` 与 `notify.WalletInfoProvider` 由 `runtime` 装配时绑定到 `Session`。 |
| `ExcNotify` | `notify/channel/exc_notify.go` | zap core，把异常日志转为通知。 |
| `CheckChannels` | `notify/channel/channel_check.go` | 实盘静态预检（`validate-config --for live`）：不调用渠道工厂，只检查 `rpc_channels` 类型已注册、账户渠道覆盖有 `name` 且引用存在的渠道，返回 `config.Issue`。 |
| `LLMModelConfig` | `config/llm_models.go` | 模型配置：`APIType`（如 `glm-plan`）、`Name`、`BaseURL`、`APIKey`、`Timeout`、`TimeoutRate`、`Concurrency`、`Payload`、`Temperature`。 |


**实盘 API 包布局**。`web/live` 只保留组合根与服务生命周期：`main.go`（`ApiServer`、`StartApi`、`RegisterBotAPI`）、`handlers.go`（`apiHandlers` 内嵌共享核心与各领域处理器；`newAPIHandlers` 组合）、`api.go`（对外导出的转发：`CreateAuthToken`、`RegisterGatewayLink`、`RegisterGatewayReadAPI` 等）、`ops_read.go`（`OpMounts`）、`mcp_auth.go`（MCP 入口装配）以及驱动整套路由的端到端测试。领域逻辑拆在子包，每包非测试代码不超过 3000 行，每个包的处理器结构内嵌同一个 `*common.Core`（共享状态与跨领域辅助），依赖方向为 `common` ← `access` ← `safeguard`、`common` ← `portfolio` ← `orders` ← `dashboard` ← `gwlink`（`gwlink` 另依赖 `access`、`safeguard`）：

| 包 | 内容 |
|----|------|
| `web/live/common` | `Core`（`core.go`：`biz.RuntimeDeps`、网关读标志、远程命令服务、策略状态、生命周期、审批服务、事件 Hub、MCP 幂等日志、惰性脚本/连接服务）；`runtime.go` 的钱包/订单/价格/品种访问器，`ledger.go` 的 `biz.DashboardLedger` 辅助与 `DashboardMarket`，`gateway_metrics.go`，`principal.go`/`ops.go` 的主体与 `AccountOp`/`WithMarket` 操作辅助，MCP 桥接与错误辅助，`idempotency.go`，策略状态与交易日 |
| `web/live/access` | 登录与 JWT（`auth.go`）、登录加固（`login_guard.go`、`turnstile.go`、`pow_captcha.go`）、图表 WebSocket 凭据（`market_auth.go`）、MCP 令牌鉴权（`mcp_auth.go`）、连接码与令牌（`connect_api.go`） |
| `web/live/safeguard` | 审批 REST/MCP 适配（`approval_ops.go`、`approval.go`）、熔断（`killswitch_api.go`、`mcp_killswitch.go`）、脚本预授权与提案、脚本 MCP 工具与只读页（`mcp_script*.go`、`script_*.go`）、重启期配置编辑（`config_edit.go`）、设置诊断 |
| `web/live/portfolio` | 账户读取：余额、账户快照、权益曲线、收益统计与分组（`stats.go`）、策略任务、持仓、日志、因子持仓状态、通知状态 |
| `web/live/orders` | 订单读取（列表、详情、交易所订单/持仓/收益）、写操作（平仓、延迟入场、行情下载、钱包刷新）、平仓预览、远程控制（`ops_remote.go`、`ops_control.go`）、下单熔断读取、Agent 下单 |
| `web/live/dashboard` | 仪表盘状态与诊断（`status_api.go`）、事件 WebSocket（`events_ws.go`）、`ops_status.go`/`ops_read.go`/`ops_mcp.go` 的操作列表、巡检结果、命令面板、Hub 诊断；恢复状态经 `account.RecoveryReporter`，不导入 `execution/hub` |
| `web/live/gwlink` | 网关链路（`gateway_link.go`）、网关只读端点（`mcp_gateway_read.go`）、网关契约检查、`LiveMCPRegistry`（`mcp_tools.go`）与提示文本（`prompts/*.md`，`go:embed`）、Agent 对话、`mounts.go` 的路由与 OpenAPI 装配、`NewLink` 组合 |

**Dashboard / 统计载荷契约**（bansite 与外部程序读取；字段表见 bandoc `dashboard_api.md`）。`POST /api/login` 与 `GET /api/bot/{bot_info,balance,account_snapshot,stg_jobs,today_num,statistics,task_pairs,group_sta,performance}`（`balance` 与 `refresh_wallet` 同载荷）的响应都是类型化结构体，顶层带整数 `schema_version`、不套信封；版本常量集中在 `web/live/common/schema.go`（`SchemaLogin`…`SchemaPerformance`，当前均为 1），同一版本内只增补字段，重命名/删除/改义才加一。类型：`loginOut`（`access/auth.go`）、`botInfo`/`stratJobs`/`performance`（`portfolio/service_reads.go`）、`BalancePayload`/`BalanceItem`（`portfolio/account_snapshot.go`；账本账户的 `frozen/unsettled/receivable/rate` 为指针字段，真实账户只有六个基础字段，无汇率时 `rate` 省略）、`AccountSnapshotPayload`、`todayStats`/`accountStatistics`/`taskPairsOut`/`GroupStaPage`（`portfolio/stats.go`；`GroupStaPage` 为 `op.Page` 同形加 `schema_version`，`next_cursor` 恒省略；`todayStats.fxUnavailable`、`accountStatistics.fxUnavailable` 始终输出，无缺汇率为 `[]`）。字段名保持原写法（`web/ui` 依赖），`web/ui/src/lib/api.gen.ts` 由 `go generate ./web/opgen` 重新生成（`/balance` 与 `/refresh_wallet` 输出从 `Record<string, unknown>` 变为具体类型，仅类型层变化，不改 `UIVersion`）。golden：`portfolio/payload_golden_test.go` 对 `portfolio/testdata/golden/*.json`、`access/login_golden_test.go` 对 `access/testdata/golden/login.json`（`UPDATE_GOLDEN=1` 重写），`web/live/account_snapshot_test.go` 断言路由级 `schema_version`。站点实际调用的是 `/api/login` 与 `/api/bot/today_num`；`web/dev` 的接口属研究端 UI，不在契约内。

执行模式（嵌入式共享账户、Hub、仅因子的 Hub 读取器）只在 `biz.DashboardLedger`（`biz/ledger_binding.go`）判断，`web/live*` 不读取 `SharedExecution`/`HubOrderBridge`/`SharedOrderBridge`：处理器经 `Embedded`/`Hub` 模式、`OrderHalt`、`ResetOrderHalt`、`Targets`、`OwnerStatus` 及 `RuntimeDeps.ExecutionBacked/RemoteLedger/LedgerBridge` 取得能力。

## 4. 关键流程（调用链）

### 4.1 CLI 启动与分派
1. `cli/cli.go` `RunCmd` 安装信号处理，调用 `ExecuteContext`。命令返回错误（含策略构造参数约束违反透传的 `core.ErrBadConfig`）或未捕获的 `*config.BadParamError` 默认经 `writeCommandError` 向 `os.Stderr` 输出 `Error: <err>`（参数约束错误即 `Error: [BadConfig] <msg>`）并以退出码 1 结束；命令行带 `--error-format json`（根级持久 flag）、`--progress-format json` 或环境变量 `BANBOT_ERROR_FORMAT=json` 时（`cmdkit.ErrorFormatJSON` 扫描原始参数，flag 解析失败时同样生效）改为在 stderr 写一行 `FatalError{schema_version, code, message[, detail, field]}` 并按 `cmdkit.FatalCodes` 退出（见下「机器可读的进度与错误」）；真正的运行时 panic 则输出 `banbot panic raw stack:`。`ExecuteContext` 仅将未捕获的 `*config.BadParamError` 转为 `*errs.Error` 返回，其余 panic（含 `runtime.Error`）保持原样抛出。
2. 先用 `stripRootFlags` 去掉开头的根级持久 flag（`--error-format X`/`--error-format=X`）；剩余首参数若是非帮助/版本的 `--xxx`，`isImplicitWebInvocation` 把请求（去掉该根 flag）交给 `web.NewDevCommandWithFactory(NewDevWebServer)`，即默认启动开发 Web。
3. `NewRootCommand`先注册命令组（`commandGroups` 与扩展组），再由 `registerBuiltInCommands`（`cli/cli.go`）和 `registerExtraCommands` 挂载命令。`App.AddCommand`/`AddCommandFactory`（`cli/registry.go`）供外部嵌入注册；`ExecuteContext` 把 App 的 `entry.Root` 放进 cobra 上下文，`cmdkit` 取出后经 `Common.Process()` 写入 `entry.Process.Root`。
4. 长参数一律使用双横线（`--datadir`）；单横线长参数不再被改写。Web 工作区持久化的回测任务参数（`task.Args`）也是双横线形式，旧版本写入的单横线行在服务启动恢复时由 `task.MigrateLegacyArgs` 一次性改写。

#### CLI 查询的 JSON 契约

下列命令的 `--json` 在 stdout 输出一个以换行结尾的 JSON 对象，诊断输出到 stderr。成功返回 `{"version":1,"data":...}`，查询错误返回 `{"version":1,"error":{"code":"…","message":"…"}}`。调用方按 `error.code` 分支。退出码为 `0`（成功）、`1`（回测确定性比较发现差异，仍返回 `data`）、`2`（参数、查询或输出失败）。帮助仍使用 Cobra 的文本格式。兼容的字段可在 v1 中增补，破坏性变更提高整数 `version`。

| 命令（加 `--json`） | `data` 内容 |
| --- | --- |
| `version` | `schema_version`、`version`、`ui_version`、`bt_feature_level`（`core.BtFeatureLevel`）、`wire_version`（`banio.WireVersion`）、`exec_schema`（`entry.ExecSchemaVersion`）、`migrations.{postgres,questdb}.{latest,versions}`（内嵌迁移脚本 `-- version N` 段）、`go_version/os/arch`、`build{module,vcs_revision,vcs_time,vcs_modified}`（`debug.ReadBuildInfo`）；全部为编译期常量，不连数据库（`cli/tool/version.go`）。 |
| `tool doctor [--datadir DIR]` | Go 构建版本、OS、架构及数据和策略目录的存在状态。仅输出目录状态，省略路径和环境变量值。 |
| `tool db-migrate [--plan\|--apply]` | 迁移计划（默认只读，`schema_version` 1）：待执行版本、每步 kind/tables/destructive/affected_rows/requires_migrate；`--apply` 以 `migrate=true` 执行，随后调用 `catalog.CompleteCarriedCurrencies`：从旧 `exsymbol` 带入的“无事实”品种（`Instrument.Factless()`）按代码补上 base/quote/settle（`symbolCurrencies`，通用符号解析、无场所特例），经 `SaveInstruments` 写新版本（QuestDB 等写入可见，超时即错误且不回退，可重复执行），结果 `instruments_completed` 为写入数；tick/lot/日历等规则字段需场所品种表，留待第一次行情同步，读模型以 `facts_pending` 标明。详见 02 配置节。 |
| `tool validate-config --config FILE [--for backtest|live|config] [--no-env-expand] [--skip-strategy-names]` | `{schema_version, ok, engines, strategy_count, problems:[{code, field, message, severity}]}`；配置有问题时 `ok:false`、退出码 2，结果仍在 `data` 中。问题是已脱敏的 `config.Issue`：依次为加载（`LoadSpec`）、对副本执行 `NormalizeRuntime`（有 `markets` 或时序策略时）、回测预检（`InspectBacktestRunSpecWith`），前层有错则不运行后层；无类型的预检错误以 `preflight_failed` 回退，其文本用 `Spec.SecretValues()` 与连接串遮蔽清理，无类型的加载错误只给固定文本 `invalid_config`。`--for config` 只运行配置规则（`LoadOptions.TimeRangeOptional`：不要求 `time_start`/`timerange`，写了的时间范围仍校验），跳过回测预检，`engines`/`strategy_count` 取自 `Spec`；`--for live`（`ValidateForLive`）同样用 `TimeRangeOptional`，跳过回测预检，改运行 `entry.InspectLiveRunSpec`（`entry/live_inspect.go`，对已规范化的 `Spec`，不联网、不开库、不取租约）：`NewRunPlan(spec, CommandTrade)`（`config.ValidateLiveEnv`/`ValidateLiveTopology`、时序引擎的显式 `execution` 声明、策略账户、拓扑；`*config.RunPlanError` 以规则名 `live_env`/`embedded_forbidden`/`hub_funding_policy` 为码，其余为 `live_plan_invalid`）、策略名（`validateBacktestStrategyNames`，受 `--skip-strategy-names` 影响）、含因子引擎时的 `buildFactorConfigs(runner.Trade)` 与 `planFactorLiveRun`、`prod` 下每个交易账户的券商凭据（`accountBroker` + `config.CheckCredentials`，缺失为 `account_credentials_missing`）、`Config.LiveAccessIssues`（`APIServerConfig.Validate` 的 `api_server_invalid`；账户/用户角色不在 `config.LiveRoles` 为警告 `role_unknown`）、`channel.CheckChannels`（不调用渠道工厂：未注册类型 `rpc_channel_type_unknown`，账户渠道覆盖缺 `name`/引用不存在的渠道）；问题消息再经 `Spec.SecretValues()` 清理，仅警告不使 `ok` 为 false。需要联网的检查（凭据有效性、权限、持仓/保证金模式、余额）不在其内，见 `tool check-account`。默认 `--for backtest` 同回测提交。`--no-env-expand` 令 `${VAR}` 为 `env_expand_disabled`（默认按命令行展开）。`--skip-strategy-names` 跳过已注册策略名与因子 definition builder 检查（后者以警告 `factor_definition_not_checked` 代替）。配置来源遵循 `LoadSpec` 的合并顺序，省略有效配置内容。`backtest`/`config` 校验不检查数据库、归档内容、数据覆盖或实盘就绪情况。完整 schema 与规则码见 bandoc「CLI JSON 契约」。 |
| `tool check-account [--account NAME] [--env prod|test] [--no-env-expand]` | 配置来源同 `validate-config`（`TimeRangeOptional`）。`entry.CheckAccounts` 载入并规范化配置副本后调 `preflight.CheckAccounts`（`entry/preflight/account_report.go`）：以配置 `env`（`--env prod|test` 覆盖；`test` 用 `test` 凭据连测试网；`dry_run` 无凭据，全部 `skipped/dry_run_env`、不建会话）对应的凭据、`RealAccounts` 创建场所会话（`exgmarket.NewMarkets`，不开数据库、执行库，不取账户租约/写者租约，不下单撤单，与运行中的同账户机器人可并行），每个可交易账户（`NoTrade` 除外）经 `Markets.AccountExchange` 取交易场所；该环境无凭据为 `skipped/no_credentials`，无带券商的绑定市场为 `skipped/no_trading_venue`；其余先 `LoadMarkets`（公开读取）再调与启动相同的 `preflight.CheckAccount(exchange, account, wallet_amounts, 结算币, AccountMarginAware)`，不分叉。`AccountCheckReport` 另带 `AccountMode/MarginMode/TradeAllowed/WithdrawAllowed/IPAny`（场所未报告则为空/nil）。输出 `{schema_version, env, ok, checked, failed, skipped, accounts:[{account, venue, status(passed|failed|skipped), reason, position_mode, account_mode, margin_mode, trade_allowed, withdraw_allowed, ip_any, summary, errors[], warnings[]}]}`；文本去掉调用栈（`\n  at` 之后）并用 `Spec.SecretValues()` 加各账户 `SecretValues()` 与连接串遮蔽清理。退出码与上表一致：全部通过 0；有账户失败为 `QueryExit{2}`（与 `validate-config` “有问题”同码，结果仍在 `data`）；`--account` 不是可交易账户为 `invalid_arguments`，配置或会话打不开为带类型规则码的错误信封，均退出码 2。契约测试 `entry/preflight/testdata/check_accounts.golden.json`（假场所，断言只发读调用）、`cli/tool/check_account_test.go`。 |
| `validate --spec FILE`、`explain --spec FILE` | 独立因子表达式编译结果（`schema_version` 1，`diagnostics` 为警告数组）。`--json` 失败为 `invalid_expression`，`cmdkit.QueryError.Details`（`FailWith`）携带 `expr.Diagnose` 的 `{severity,code,path,line,column,message}`；形状由 `cli/research/testdata/validate_diagnostics.golden.json` 固定。 |
| `tool list-strats [--prefix PREFIX]` | 当前可执行文件已注册的时序策略名称。 |
| `series list` | 已注册数据源的名称、周期、表和字段定义。 |
| `tool symbols [--sid N] [--scope S]... [--venue V]... [--market LABEL] [--asset A]... [--kind K]... [--q TEXT] [--cursor C] [--limit N]` | 品种搜索（`--exchange` 是 `--scope` 的同义词，精确匹配品种的 scope：上市股票/期货是上市交易所 MIC（`XSHG`、`XNAS`、`XSGE` ...），加密/场外是场所 id，**不是**提供数据的场所；按场所查用 `--venue`：scope 等于该场所或该场所有它的别名（结果的 `venues[]`），如 A 股股票 `--exchange XSHG` 与 `--venue tushare` 都能找到，`--exchange tushare` 找不到；`--scope`/`--venue` 同时给出取交集；`--asset`/`--kind`/`--scope`/`--venue` 可重复）：`schema_version`、`backend`、按 SID 排序的 `items`、命中总数 `total`、不透明游标 `next`（`""` 表示末页）。`--market` 取配置 `markets.<label>`，按运行时同一过滤规则（场所 + 别名 + asset/kind/quote/settle）选品种。`--q` 匹配 symbol、base、product 与来源别名 id（不区分大小写）。`--sid N` 返回单品种详情（含 `aliases`），不存在为 `not_found`。 |
| `tool markets [--tables]` | 配置的市场（标签、profile、数据/交易场所、过滤条件、命中品种数）与库中各 scope 的品种数（按资产类别）；`--tables` 附带读模型的稳定表/列契约。 |
| `tool calendar [--id ID \| --sid N] [--from YYYYMMDD] [--to YYYYMMDD] [--limit N]` | 无 `--id/--sid`：已存日历的覆盖记录（`calendars`）。有：该日历的覆盖与交易日（`days`，每日 `sessions` 为 UTC 毫秒 `[start_ms,end_ms)`），`--limit`（1–5000，默认 400）截断时 `truncated: true`。 |
| `tool ranges [--sid N] [--table T] [--source S] [--timeframe TF] [--has-data true\|false] [--segments] [--cursor C] [--limit N]` | `sranges` 覆盖汇总：每个 `(sid, table, timeframe, has_data)` 一行（`start_ms`、`stop_ms`、`segments`），按此顺序排序并用游标翻页；`--segments --sid N` 返回该品种逐段原始记录。 |
| `tool fx-rates --base B --quote Q [--start-ms N] [--end-ms N] [--limit N] [--cursor C] [--engine [--at-ms N...] [--step-ms N] [--via CUR]]` | 存储的日汇率（`pair stored inverse_stored items[]{time_ms known_ms rate usable} next`）；`--engine` 为引擎在给定时刻使用的汇率（`items[]{at_ms ok rate source legs[]}`，`rate` 不可用时 `null`），配置的 `fx_rates`/`base_currency` 参与。见 `02_data_storage.md` “汇率读取”。 |
| `tool sid export [--scope S] [--from instrument\|registry] [--out FILE]` | `(scope, symbol) → sid` 映射（`items` 按 scope、symbol 排序）。`--from registry` 读 `database.sid_registry_url` 的 SID 注册库（只读连接，输出不含 URL）。`--out` 写文件，stdout 仅返回计数。 |
| `tool instrument-names import --file FILE [--format auto\|csv\|json] [--dry-run]`（`cli/tool/instrument_names.go`） | 把 CSV/JSON 的用户显示名写成 `instrument_name` 的 `source=user`：按 `(scope, symbol)` 或 `sid` 解析到存活品种，全有或全无（`problems[]`：`unknown_instrument`/`ambiguous_symbol`/`invalid_record`/`conflicting_records`，有问题退出码 1 且不写、不回显名称），已同名的行不重写（幂等），`--dry-run` 用只读存储；写入走 `catalog.Store.SaveInstrumentNames`（版本化写，QuestDB 等待可见）；`{schema_version,backend,source,dry_run,applied,records,written,unchanged,problems[]}`，golden `testdata/instrument_names.golden.json` |
| `tool fin-rows --statement S --sid N`、`tool constituents --group G`、`tool yield-curve --sid N` | 参考数据行级只读读取（`orm/readmodel/refrows.go`，`cli/tool/reference_rows.go`；配置来源同 `tool symbols`）。`fin-rows`：`schema_version backend statement table sid symbol as_of_ms items[]{period_end_ms period currency published_ms values{}} next`，`--as-of-ms`（只含 `published_ms <= T` 的行）、`--pub-from-ms/--pub-to-ms`、`--end-from-ms/--end-to-ms`、`--period`、`--fields`；`constituents`：`group at_ms total items[]{sid symbol start_ms end_ms weight} next`，`--group` 必须是规范 id，`--at-ms` 0 为全部区间，未知组 `not_found`；`yield-curve`：`sid symbol standard_tenors[] items[]{time_ms available_ms tenors{}} next`，非曲线品种 `invalid_arguments`。`--limit` 1–500，`--cursor` 取上一页 `next`。 |
| `tool expr-catalog` | 离线表达式元数据（`cli/tool/expr_catalog.go`，`ExprCatalogSchemaVersion` 1）：`functions[]`（来自 `expr.Catalog()`，`ExprHelp` 的结构化 `Inputs/ParamNames/ParamKinds`，前端形式 `Inputs` 为 -1 → 载荷 `null`）、`bar_families[]`（`orm.BarFamilies()` 的列、类型、重采样聚合）、`fundamentals[]`（`fin.FinFieldCatalog()`）；形状由 `testdata/expr_catalog.golden.json` 固定，`TestExprCatalogDocumentsEveryFundamentalsField` 要求 bandoc 因子指南列出每个标准基本面字段。 |
| `tool venues` | `venues[]`（按名称排序，列表永远是数组）：`name display_name asset_classes default_markets role modes{dry_run testnet prod} credentials host_variants capabilities verification verification_scope`。事实全部来自 banexg 注册表（`bex.Describe`、`bex.Find`）：`role` 为 `tradable`（有 `OrderTrader`）或 `data_only`；`modes.dry_run` 为有 `OHLCVFetcher`，`modes.prod` 为 `tradable`，`modes.testnet` 为 `tradable` 且构造器接受 `env: test`；`credentials` 是账户密钥块的 YAML 键（`a\|b` 表示二选一）；`default_markets` 是适配器默认加载的市场类型，不是支持保证；`host_variants` 是 `site`/`env` 可选的命名主机集；`verification` 取 `testnet_verified`、`partly_verified`、`not_verified`、`not_applicable`，`verification_scope` 说明覆盖范围。`--venue NAME`（可重复）只列指定场所，未注册为 `invalid_arguments`。不读配置、数据库和网络。bandoc「多市场」的场所目录表与它逐行相等 |
| `tool sid verify --mapping FILE` | 将导出的映射与本库比对：`ok`、`matched`、`conflicts`（同身份不同 sid）、`missing`、`taken`（缺失身份的 sid 已被库内另一身份占用）、`extra`。`ok:false` 时仍返回 `data` 且退出码为 `1`。 |
| `kline ranges --sid ID` | 数据库中该 SID 的时序覆盖元数据（含缺口）。返回 `items` 和 `total`，使用 `--limit`（1–500，默认 100）和 `--offset` 翻页。 |
| `tool task-status ID [--datadir DIR]` | `banpub.db` 中的开发任务 ID、模式、状态、进度和毫秒时间。状态 1–4 分别表示待运行、运行中、完成、失败。 |
| `tool backtest-summary DIR` | 从现有 `detail.json`（含 `policy_N`）或 `run.json`（含 `run/run.json`）读取摘要。时序指标缺失时返回 `null`。每份报告最多 64 MiB，统一回测返回阶段、策略计数和错误条数。 |
| `tool factor-analysis RUN_DIR` | 单因子分析：流式读取 `RUN_DIR`（或 `RUN_DIR/run`）`events.jsonl` 里的 `evaluation` 事件（只解析以 `{"Kind":"evaluation"` 开头的行），按 `StrategyID` 分组调用 `research.BuildStrategyAnalysis`，输出 `research.Analysis`（`data.schema_version` = 1，`quantiles` 5，逐策略/因子列/标签的 IC、Rank IC、IR、五分位收益、多空序列、逐决策序列与最高分位换手，逐策略的 `portfolio` 与 `correlations`；多个标签期限各自成熟，未成熟的决策只对该期限排除）。不连库、不重算；没有评估事件（`research.labels: []`）时 `strategies` 为空数组；缺 `events.jsonl` 或事件损坏为 `invalid_artifact`。形状由 `cli/tool/testdata/factor_analysis.golden.json` 与 `factor_analysis_multi_horizon.golden.json`（浮点取 9 位小数）固定，字段表见 bandoc `cli_json.md`。 |
| `tool compare-backtests LEFT_DIR RIGHT_DIR` | `equal` 与可选的 `difference`。 |

`tool market-snapshot --venue V --type spot|linear|inverse|option [--out @path] [--datadir D]`：从存储的品种主表写出 `venues.<V>.market_snapshot` 可加载的快照文件（默认 `@market_snapshot/<V>_<type>.json`，必须在 BanDataDir 内），输出 `schema_version`、`backend`、`venue`、`market_type`、`path`、`sha256`、`markets`、`pending`（缺事实的品种，永不为 `null`）；没有任何可导出的品种时 `invalid_arguments` 并列出缺的事实。

`tool symbols`、`markets`、`calendar`、`ranges`、`sid` 与 `kline ranges` 从数据目录的配置和显式 `--config` 读取数据库地址。可用 `--no-default` 跳过默认文件。非标准数据库端口需声明 `database.db_type`。它们经 `cmdkit.QueryCatalog` 直连数据库（TimescaleDB 会话为 `default_transaction_read_only`），不启动 QuestDB、不初始化 schema、不跑迁移、不初始化交易所，读错误只返回固定文案（不含 URL）。`tool symbols/markets/calendar/ranges/sid` 的 `data` 均带 `schema_version`（读模型契约版本，见 [02 §15](02_data_storage.md)）与 `backend`（`questdb`/`timescale`），列表永不为 `null`；JSON 形状由 `cli/tool/testdata/catalog_payloads.golden.json` 的黄金测试固定，变更须评估 `schema_version`。额外错误码：`not_found`、`invalid_arguments`（含非法 `--cursor`、未配置的 `--market`）。

省略 `--json` 时，`series list` 继续返回原始数组，`compare-backtests` 继续返回顶层 `version/equal/difference` 或 `version/error`，`validate` 和 `explain` 继续返回原编译结果。原有 `--version` 保留文本输出。

#### 机器可读的进度与错误

- **进度行**：`backtest --progress-format json [--progress-fd N]` 把 `RunOptions.ProgressJSON/ProgressFD` 交给 `entry`，`RunOptions.progressSink` 用 `cliui.NewProgressSink` 挂到回测的 `PBar`（`StagedPrg`）上，没有另建进度器；`--prg PREFIX` 的文本行不变，Web 工作区仍按 `uiPrg: <rate>` 解析。`phase` 为阶段名，`done/total` 以 `core.StepTotal` 为单位，`ts` 为墙钟毫秒（时钟经 `time.Now` 函数值注入）。仅时序回测上报进度。`StagedPrg.SetProgress` 对 `minIntvMS` 节流，但最后一阶段（`runBT`）完成时总进度置为精确的 1 且总会通知，所以短回测也有 `init` 与 `pct=1` 两行；`sink` 自己再按 200ms 节流（`rate<1` 时）。`--separate` 逐策略回测时 `policyProgress` 把第 i/n 个策略的进度映射到 `(i+rate)/n`（`runForkedBackTest` 挂同一个 sink）。`--progress-fd N`（N>2）经 `cliui.DupProgressFD` 复制出进程私有描述符再写（`ProgressFlag.Validate` 同样只复制探测），绝不用 `os.NewFile(N)` 直接包装继承的号码：那个 `*os.File` 被回收时的 finalizer 会关闭该号码，而此时号码可能已被无关文件（如执行租约的锁文件）复用，关闭会丢掉 flock，放进第二个写者（`TestProgressWriterCollectionKeepsLeaseFence`）。契约测试 `entry/progress_json_e2e_test.go`（真实库）断言 ≥2 行、`pct` 单调不减、最后一行为 1。
- **`--json` 的 stdout**：带 `--json` 的命令只在 stdout 写 JSON 文档。`cli.App.RunCmd` 给上下文打 `cmdkit.WithProcessStreams`，`ExecuteContext` 在 `SetJSONQueryInvocation` 判定为 `--json` 调用时调用 `cmdkit.ReserveJSONStdout`：命令树的输出改为原始 stdout，`os.Stdout` 与全局日志（banexg `log`，默认写 stdout）改指 stderr。内嵌调用（`Execute`/`ExecuteContext` 无该标记）不换进程流。`cli/json_stdout_test.go` 遍历命令树中所有带 `json` 标志的命令，断言 stdout 恰为一个 JSON 文档，并在真实库上断言 `db-migrate --apply --json`。
- **致命错误行**：`cmdkit.ClassifyError` 按优先级映射：`QueryError` 自带码 → `UsageError`（flag 错误经根命令 `SetFlagErrorFunc`、`Validate` 错误经 `cmdkit.Command`、cobra 参数文本前缀）→ `orm.DBError.Kind`（`db_backend/not_found/conflict/not_visible/schema/canceled`）→ 类型化 `config.Issue`（`bad_config` + `detail`/`field`）→ `*errs.Error` 的 `core.Err*` 码（`coreCodes`）→ `context` 取消/超时 → `internal_error`。退出码表为 `cmdkit.FatalCodes`/`Exit*`：1 内部、2 用法/查询、3 配置、4 数据库、5 网络、6 IO、7 取消超时、8 鉴权、9 交易风控。消息单行、无调用栈、连接串遮蔽。非 JSON 模式仍是 `Error: …` 与退出码 1。
- **契约测试**：`cli/tool/testdata/validate_config.golden.json`、`validate_config_live.golden.json`、`version_shape.golden`、`pkg/cliui/testdata/progress_json.golden`、`cli/cmdkit/testdata/fatal_json.golden`（`UPDATE_GOLDEN=1 go test` 重新生成）；`TestValidateConfigNeverEchoesSecrets` 与 `fatal_process_test.go` 断言凭据不出现在任何输出中。

#### `instrument import-rules`

`banbot instrument import-rules (--in FILE | --from-venue VENUE) [--format yaml|csv] [--venue V] [--since T] [--dry-run]` 为品种写入历史规则版本（`entry/instrument_rules.go`，实现见 02 §10）。`--in` 读文件、不联网；`--from-venue` 经 `venue.MarketHistoryProvider` 能力拉取历史市场表（场所未实现时报错）。输出一行汇总（rows、instruments、written、replaced、unchanged、unknown、rejected），有被拒行（生效时间不早于当前版本等）时以非零退出。

文件格式（YAML 与 CSV 等价，时间可写日期、RFC3339 或 epoch 秒/毫秒，每行从该时刻起生效，直到下一行或当前版本）：

```yaml
venue: binance
rules:
  - {symbol: "BTC/USDT:USDT", from: 2022-01-01, min_notional: 5, min_qty: 0.001, qty_step: 0.001, tick: 0.1}
  - {symbol: "BTC/USDT:USDT", from: 2023-06-01, min_notional: 100}
```

```csv
venue,symbol,from,min_notional,qty_step,taker
binance,BTC/USDT:USDT,2022-01-01,5,0.001,0.0004
```

可用事实列：`tick`、`lot`、`qty_step`、`min_qty`、`max_qty`、`min_notional`、`min_buy_qty`、`buy_qty_step`、`multiplier`、`margin_rate`、`max_leverage`、`maker`、`taker`；未给出的事实继承前一版本。YAML 键严格校验，未知键报错。

### 4.2 时序/因子统一回测 `backtest`
1. `cli/research` 的 `backtest` 命令调用 `entry.Backtest`（`strategy_run.go`）：`config.LoadSpec` 后 `runBacktestEngines`：`engineForSpec`（单引擎取注册引擎，多引擎组合为 `Composite`）→ `Engine.Plan(spec, CommandBacktest)`（资源无关校验，Web 预检 `ValidateBacktestRunSpec` 共用）→ `Engine.Backtest`。
2. 因子引擎：`unifiedFactorBacktestOutputContext`（`engine_factor_backtest.go`）→ `prepareFactorStorageInputs`（`factor_storage.go`）→ 写 `config.yml`、`resolved.json`、`events.jsonl`（`O_EXCL`）→ 有 `ReplayGuest`（混合）走 `runMixedFactorConfigs`，纯因子走 `runFactorConfigs`（events.jsonl 一侧经 `bufferedEventFile` 1MiB 缓冲，stdout 一侧仍逐事件即时写出——bansite 依赖 stdout 的 decision 事件取进度与起算时间；缓冲在 `finishUnifiedFactorBacktest` 的 `Sync` 中先 flush 再关文件，覆盖正常/错误/panic 展开路径，字节与顺序不变） → `finishUnifiedFactorBacktest`写 `run.json`，状态为 `complete` 或 `incomplete`。`--separate` 与自定义 sink（`FactorSinkFactory`）对混合运行报错。
3. 时序引擎：`runTimeSeriesBacktest`（`runtime_entry.go`）→ 若 `args.Separate` 则按 policy 逐个运行 → `runExplicitBackTestOnce`→ `session.withRuntime(ProfileBacktest)` → `opt.NewBackTest`（`backtest.go`）→ `BackTest.RunContext`（`backtest.go`）。

纯时序回测可通过 `backtest --order-lifecycle`在报告目录生成 `order-lifecycle.jsonl`，开关落在 `BackTest.OrderLifecycle` 字段。每行包含订单 ID（字符串）、事件类型与可空的 Unix 毫秒时间戳。事件来自订单创建回调和模拟成交、终止回调。分拆订单按各自 ID 记录，只有实际观察到的事件才会出现。文件省略信号时间、数量与父子关联。写入使用 64 KiB 缓冲并在报告成功后发布。采集关闭时不访问诊断文件。启用后遇到诊断文件错误仅记告警，回测和主报告继续。回测结束时还原订单管理器回调并停用策略订阅，运行时关闭时回收订阅注册。

开发 Web 的 `GET /api/dev/bt_order_lifecycle?task_id=&order_id=&result=` 按订单 ID 读取已完成的报告。`result` 是从 0 开始的报告索引，默认 0。订单列表查询传入 `include_result_index=true` 可取得同序的 `result_indices`。响应包含 `events` 和 `truncated`，最多返回 128 条事件。缺少文件、文件早于主报告或无匹配订单时返回 404。

### 4.2.1 启动架构（RunPlan / Launcher）

- **计划**：`NewRunPlan(spec, Command)` 把 `Spec` 与命令（`backtest`/`optimize`/`trade`/`data`/`storage`）变成纯数据 `RunPlan`：`Profile`（`backtest`/`trial`/`live`/`data`/`storage`，决定运行模式、是否带场所、时钟起点是时间范围起点还是当前时间）、`Engine`（`Engine.Plan(spec, CommandTrade)` 的引擎名）、`Topology`（`hub`/`embedded`，混用报错）、账户与场所、`Services`（`Profiles`、`Notifier`、`Crons`、`Dashboard`、`VerifyAccounts`）。合法性规则在 `config/run_plan.go`（`ValidateLiveEnv`、`ValidateLiveTopology`、`ValidateLiveRunPlan`、`UnregisteredTimeSeries`，类型化错误 `RunPlanError{Rule}`），CLI 与 Web 预检（`InspectBacktestRunSpec`）共用。
- **回放类**：`session.withRuntime(profile, snapshot, fn)` 取代“取 `TimeRange.StartMS` → `newRuntime` → `defer Shutdown`”的重复片段；`Runtime.Shutdown()` = `Close` + `Join`。
- **实盘**：每个机器人由“计划（`planFactorLive`/`planTimeSeriesExecution`，纯校验）→ 装配（`assembleFactorLive`/`assembleTimeSeriesExecution`/`timeSeriesHubRobot`/`factorHubRobot`，只接线，返回 `LiveRobot`）→ `Launcher.Open`（compose → attach（通知、`LogFile`、忽略配置键告警）→ verify → 品种缓存与 sync → prepare（内嵌账户启动：报价源、策略绑定、资本、订单恢复、对账）→ bind（时序 job）→ start（`LiveShell`、脚本宿主、仪表盘 API、启动回调、`NotifyStarted`））→ 引擎循环（run）→ `LiveHandle.Shutdown`”组成。Hub 机器人（`TopologyHub`）不持有凭据，verify 阶段按计划跳过。
- **仪表盘**：`live` 不依赖 `web`；`Launcher` 经 `live.WebAPIStarter`（默认 `startDashboardAPI` → `web.StartApi`）启动服务器。

### 4.3 实盘 `trade`
1. `cli/live` 的 `trade` 命令调用 `entry.Trade`（`strategy_run.go`）：`--dry-run` 只对因子/混合有效（改写为 events 模式后走 `runBacktestEngines`）。其余走引擎无关的实盘驱动 `runTrade`（`engine_live.go`）：`engineForSpec` → `Engine.Plan(spec, CommandTrade)` → `runLive`。
2. `runLive`：`LiveEngine.PrepareLive`（资源无关：校验、`planFactorLiveRun`/`buildTimeSeriesLiveConfigs`、解析提供方工厂、`decideHub` 决定拓扑，`claimAccounts` 以校验后的配置确定账户）→ 开会话 → `openVenues`（内嵌：`ensureVenues`；Hub：公共快照与公共场所）→ `StartProfiles` → 对 `EnginePlan.Accounts` 逐个 `BindLive`（内嵌：提供方绑定 + `prepareMixedLiveBinding`；Hub：公共绑定 + `registerRobotHubAccount`）→ 每账户一个 goroutine 执行 `Engine.Live`，首个结束者取消其余并汇总错误 → `closeSession`（Hub 客户端 → Process → 绑定 `Close` → 会话）。所有账户都在任何机器人启动前绑定完成；混用 Hub 与内嵌提供方报错（`liveProviderTopology`）。
3. 账户归属：`EnginePlan.Accounts` 是引擎交易的账户；`Composite` 中每个账户属于第一个交易它的部分（宿主因子引擎优先），其余引擎的策略挂入该账户（`prepareMixedLiveBinding`，时序策略经 `TSOrderMgr` 并入因子账户的 SharedAccount）；没有因子策略的时序账户由时序引擎独立运行（`runTimeSeriesExecutionAccount` / Hub 为 `runTimeSeriesHubAccount`）。
4. 因子账户：内嵌 `runFactorsLiveWithStartup`（`checkFactorLiveBinding`/`planFactorLive` → `assembleFactorLive`（`SharedExecutionOptions`、适配器、Hub 本地桥）→ `Launcher.Open` → `runEmbeddedFactorEngines`（`AccountSink`、`runner.NewLive`）），Hub `runFactorHubAccount`（`engine_factor_hub.go`）。规则在 `config.ValidateLiveRunPlan`（因子 dry_run Hub 要求 `funding_policy: explicit-zero`、dry_run 禁用内嵌适配器、时序策略必须已注册；与 Web 预检共用 `config.UnregisteredTimeSeries`）。时序 dry_run 账户持有永续时 `funding_policy` 取 `venue-rate`（Hub 的 `paperFundingFeed` 按场所公布的资金费率结算，场所无费率源时记警告并按零）或 `explicit-zero`。
5. 纯时序：prod/dry_run 且声明了 `execution` 时运行；缺少声明时报错（规则在 `timeSeriesLiveRoute`）。`runExplicitTradeSpecContext`（`NewRunPlan` 先校验）与 `planFactorLiveRun` 开头调用 `rejectUnsupportedLiveEnv`：`env: test` 报 `testnet live trading is not supported by the execution path; use env: dry_run or prod`；市场类型不在启动时拒绝，品种在账户注册时逐个接受或拒绝（`account_venue.go:accountUnits`）。内嵌 dry_run 的时序账户报 `dry_run requires Hub paper execution`。

### 4.3.1 策略引擎（Engine / Composite）

- **接口**：`Engine{Name, Plan, Backtest, Live}`。`Plan(spec, cmd)` 是资源无关的校验（不开会话、运行时或连接；`NewRunPlan`、Web 预检和命令入口共用）；`Backtest(ctx, *BacktestEnv)` 回放；`Live(ctx, *LiveEnv, account)` 运行一个账户的机器人。实盘引擎另实现 `LiveEngine{PrepareLive, BindLive}`。引擎的每次运行状态放在 `LiveEnv.SetState/liveState`，引擎本身是无状态单例。
- **注册**：`RegisterEngine(name, engine)`（`internal/registry`，重复注册报错）把引擎绑定到 `run_policy[].engine` 的取值。内置 `factor`、`time_series`；新增引擎（统计套利、期权等）只需注册，`NewRunPlan`、回测/实盘驱动与 Web 预检无需改动。配置层的 `engine` 取值白名单在 `config/policy.go`。
- **Composite**：`run_policy` 含多个引擎时 `engineForSpec` 返回 `Composite`。回放：拥有历史时钟的 `ReplayHost`（因子）承载，其余引擎作为 `ReplayGuest` 经 `joinReplay` 把每账户消费者挂到同一 `sharedReplay`（一个进程账户、一个事件时钟，同一 SharedAccount 看到全部订单）。实盘：账户归第一个交易它的部分（见 4.3）。
- **时序引擎的独立性**：`Plan` 在 `len(spec.Engines()) <= 1` 时才要求时序独立运行的前置条件（历史可读、execution 声明）；混合运行里时序历史经因子存储读取、账户是因子账户。

#### execution 路径机器人（时序 Hub/内嵌、因子、混合）的启动与运行辅助
1. 启动前：`rejectLiveOut` 拒绝 `--out`（实盘路径不写结果目录，接受它只会静默无产物）；`warnIgnoredExecutionConfig` 对 `ignoredExecutionConfigKeys` 列出的键各记一条告警，不使启动失败（现有配置常带这些键）。
2. 被忽略的键（仅当值被用户改动时报告，零值与加载器填入的默认值不报）：`pairlists`（仅当旧路径下它会选品，即没有静态 `pairs`（根级或任一 `run_policy`）或 `pairmgr.force_filters` 为真）、`pairmgr.cron`、`min_open_rate`（≠0.5）、`charge_on_bomb`、`margin_add_rate`（≠0.66）、`put_limit_secs`（≠180）、`odbook_ttl`（≠500）、`account_pull_secs`（≠60）、`bt_in_live`（`cron` 非空）。它们在 execution 路径上不起作用，完整清单见 `05_biz_orders_live.md`「支持矩阵」。
3. 账户体检：内嵌 provider 的机器人在 `Launcher` 的 verify 阶段失败时终止启动（`Services.VerifyAccounts`）；Hub 机器人没有凭据，该阶段按计划跳过，体检在 Hub 侧账户注册时进行（见 `05_biz_orders_live.md`）。这是显式决定：Hub 路径的“无体检”不是遗漏。
4. 通知：`attachRuntimeNotifications` 在 runtime 建立后后台启动通知渠道（使 Telegram 命令从启动起可用）并把异常告警 core 并入 logger，`NotifyStarted` 发启动状态消息，返回的函数须在 runtime 的 Close/Join defer 之后 defer（先执行），以 3 秒上限等待 `bot stop` 消息入会话。通知前端是 `runtime.Notifier`：容量 256 的队列，满则丢弃并告警，单 worker 独占对 rpc `Session` 的全部调用（含可能慢或 panic 的渠道启动）；渠道启动失败只告警并禁用通知。成交通知由订单管理器回调 `Runtime.OrderNotifyCallback` 构建（`orders.NewOrderMessage`）并入队，非阻塞，故在管理器锁下调用也安全。信号推送挂在同一回调：`Runtime.pushSignalOrder`（`runtime/signal_push.go`；`buildSignalMsg` 在 `NewSignalOrderMsg` 之后用 `Symbols.BySID` 与 `MarketFor` 经 `ApplySignalInstrument` 补齐品种身份字段，格式见 05 文档与 bandoc「通知」）仅在 `Core.EnvReal` 且 `signal_push.enable` 有 secret、账户/策略命中过滤时，用 `orders.NewSignalOrderMsg` 构造并入队 `channel.SignalPusher`。`local_id` 按腿：入场 `base+"#enter"`，出场 `base+"#exit#"+ExitAt`（`base` = `orders.signalOrderBase`：`symbol|sid|策略|方向|入场标签|入场创建时间`，含 sid，同一符号在两个市场不会撞 id）（部分平仓与母单同 `Key()`，靠 `ExitAt` 区分），出场带 `entry_local_id`；仅 leg 已 `Closed` 且 `Filled>0`。`max_delay_secs` 优先级：`strat.Info("max_delay_secs", …)`（请求字段 `EnterReq.Infos`）> `TradeStrat.SignalMaxDelaySecs` > `signal_push.max_delay_secs` > 0（`orders.ResolveSignalMaxDelay`）。`margin_mode`（""/cross/isolated）来自 `strat.Info("margin_mode", …)`（请求字段 `EnterReq.Infos["margin_mode"]`）（`orders.SignalMarginMode` 归一化，订单本身不记录保证金模式，未声明或非法则为空串，不猜测）。`NotifyStarted` 会重发未平仓订单的入场腿。
5. 多账户：每个账户有自己的 runtime 配置；`mixedLiveAccountConfig` 经 `config.CopyNotifications` 带入通知段，`type: telegram` 渠道（一个 bot token 在一个进程内只能有一个命令监听）只保留给「第一个可交易账户」（`NoTrade` 之外按账户名排序最小者；只有一个账户时即该账户），其他账户去掉并告警；wework、mail 等仅出站渠道对每个账户都启用。
6. 维护任务：`startExecutionRobotCrons`（见 `05_biz_orders_live.md`「execution 路径的维护任务」）。同时把 `rt.SetSeriesObserver` 接到 `(*LiveShell).PublishSeries`（仪表盘实时图表；无 API server 时空操作）和延迟监控的收数状态。

#### 开发端受管模拟盘

`/trade` 向导在回环地址且设置 Web Basic Auth 密码的开发服务上可用，所有请求校验本机连接和请求来源。管理范围是当前工作区内的单个受管子进程。配置源可以是当前二进制注册的时序策略、完成回测的配置快照或成功优化试验的参数与策略。历史产物由当前二进制执行，预检明确显示该限制。部署使用当前工作区的数据库、行情服务地址 `spider_addr`、唯一的 `markets` 条目（须有市场类型与交易场所，研究与部署的 `markets` 必须一致；Hub 能否服务该市场由部署预检判定）与 Hub 执行配置，限定已注册且就绪的模拟账户。模拟账户声明必须有 bcrypt `api_server.pwd_hash`，并且没有交易所凭据。

生成的配置将策略绑定至选定账户，设置 `env: dry_run`、Hub provider 及回环只读 dash。配置预览脱敏。`entry/ui_deploy.go` 复用时序实盘配置校验，检查数据库、已加载的公开市场元数据、指定模拟账户的 Hub 状态及一条行情样本。启动前再次检查预检证据、二进制摘要和 dash 端口。预览 ID 有效 15 分钟，也是启动幂等键。

受管进程通过同一二进制的 `trade --no-default` 启动。配置和记录在数据目录的私有 `deploy/runs/<id>` 下，机器人使用稳定的 `deploy/robot` 数据目录以保留投影检查点。dash 通过启动日志与本机 ping 确认监听后提供登录链接。进程输出映射为有界的脱敏诊断项。停止发送 SIGTERM，通过现有生命周期 journal 展示机器人阶段，Hub 保留账户执行所有权。正常完成停机的子进程返回退出码 0，运行时和订阅错误仍上报。运行终态、诊断和 lifecycle 可在开发服务重启后按 ID 查询。服务意外退出时，恢复记录提示子进程状态未知，文件租约避免重复启动，恢复端不向未知 PID 发信号。

实盘预览要求另选目标账户和环境，展示账户绑定、Hub 执行和资金费配置的脱敏差异与人工检查单。生产权限、审计和行情由操作者单独确认。目标环境 `test` 标记为现有执行路径不支持。向导仅提供模拟盘启动。

部署选项和预检校验开发服务启动时记录的二进制摘要。向导在创建子进程前再次校验摘要。重新构建当前二进制后，需要重启开发服务并重新预览。受管启动等待仪表盘就绪最多 30 秒。超时后请求子进程优雅停止，子进程退出后记录并保留启动失败原因。

**导出实盘部署包。** 与上面的模拟盘向导独立，不要求回环地址与 Web 密码，沿用开发 Web 自身的鉴权，POST 与下载校验同源。请求体严格解码（上限 8 KiB，未知字段拒绝）：`os`（`linux|windows`）、`arch`（`amd64|arm64`）、可选 `server_host`（裸域名或 IP，无协议、端口、路径）、`port`（默认 8000）、`username`（默认 `bot`，`[A-Za-z0-9][A-Za-z0-9_.-]{0,31}`）、`role`（`read|trade|admin`，默认 `trade`）、`include_secrets`（默认 `false`）、`captcha`（`pow|turnstile|none`，默认 `pow`；未传但给了 `turnstile` 参数时按 `turnstile`，`pow` 与 `turnstile` 参数同时给出、或值非法返回 400，`none` 不写验证码配置）、`turnstile{site_key,secret_key}`。`pow` 时导出配置写入 `api_server.pow_captcha: {enable: true}`，包内 README 说明内置验证码默认启用、无需注册任何服务，Turnstile 为可选。创建响应为 `{"data":{"task_id","access":{"username","key","address_hint","connection_code"}}}`。`key` 是 `bbk_` 加 256 位随机数的 base64url，明文只出现在这一次响应中；服务端、任务状态、日志和包内只保存 cost 12 的 bcrypt 哈希。`connection_code` 为 `banbot-connect:v1:` 加无填充 base64url(JSON `{"u","k","h"}`)，`h` 在未提供 `server_host` 时省略。

构建与开发端「编译代码」共用 `BeginBuild` 准入，同时最多一个构建，其余返回 409；超时 10 分钟，可经取消接口中止；任务同时登记为任务中心的 `build` 任务。二进制由 `go build -trimpath -ldflags "-s -w"` 在进程工作目录（当前策略工程的 main 包）以 `CGO_ENABLED=0 GOOS GOARCH` 交叉编译，依赖均为纯 Go（SQLite 使用 modernc），因此包含当前注册的全部策略，并不依赖目标平台的 C 工具链。配置来源为工作区合并后的 YAML 原文：强制 `env: prod`、`time_start` 取导出时刻，移除 `bt_*`、`time_end`、`timerange`、`historical_coverage`、`llm_models`、账户级 `api_server`、交易所 `proxy` 与 `test` 凭据，`execution` 的状态路径改写为数据目录下 `$execution/…`；任何键名含 secret/passw/pwd/token/api_key 等的字符串、`database` 与通知渠道中的 URL 在 `config.yml` 中替换为 `${BANBOT_<路径>}` 环境变量占位（原有 `${VAR}` 引用保留），可交易账户缺少凭据时补占位。`include_secrets=true` 时真实值仅写入 `config.local.yml`（0600），README 顶部带警告。`api_server` 写入 `0.0.0.0`、给定端口、随机 JWT 密钥、单个用户（其 `acc_roles` 覆盖全部可交易账户）与由 `server_host` 生成的 `CORS_origins`；`turnstile` 提供密钥时写入 `config.local.yml`，否则 `secret_env: BANBOT_TURNSTILE_SECRET`。输出到 YAML 前对字面 `$` 转义为 `\u0024`，避免加载器的环境变量展开破坏 bcrypt 哈希。

zip 顶层为 `banbot-live/`：二进制、`config.yml`、可选 `config.local.yml`、`data/`、Linux 的 `start.sh`、`banbot.service`、`install-service.sh`、`banbot.env.example` 或 Windows 的 `start.bat`、`install-service.ps1`、`env.bat.example`，中英文 README，`MANIFEST.json`（版本、时间、平台与文件哈希）和 `SHA256SUMS`。条目名为固定常量并经规范化校验，脚本 0755、配置 0600。包与构建临时目录位于数据目录 `deploy-packages/`（0700），启动与每次新建时清理超过 24 小时的内容。下载只接受内存任务表中 `ready` 状态且 ID 为 26 位小写字母数字的任务，文件路径取自任务而非请求，并复核位于该目录且为普通文件。

受管子进程只接收服务端设置的 `BanStratDir`，以及父进程已设置的 `LANG`、`LC_ALL`、`LC_CTYPE`、`LC_MESSAGES`、`TZ`。数据目录通过命令行传入。

文件树隐藏数据目录中的 `deploy` 与 `deploy-packages`。文件编辑拒绝访问该目录及其别名。`file_op` 和 `new_strat` 将操作路径限制在策略根目录内并拒绝符号链接。移动、复制、重命名和删除也拒绝包含私有部署目录的路径。

回测和优化试验的配置快照读取供详情、草稿和部署预检共用，大小上限为 512 KiB。回测优先读取任务内保存的配置，缺失时从任务报告目录回读。磁盘快照从数据目录打开，只接受普通文件，拒绝报告路径中的符号链接。

开发端通用下载和回测配置、HTML、策略文本从数据目录或策略根目录逐级打开普通文件，拒绝路径中的符号链接。下载与 HTML 响应直接使用已打开的文件句柄，下载文件名采用 MIME 附件编码。

### 4.4 Hub 守护进程 `hub`（别名 `spider`）
1. `runHubWith`（`hub.go`）→ `openExplicitEntrySession` → `publicHubSnapshot`：仅允许 prod/dry_run，要求配置了 `markets`，清空 `accounts`、`venues`、各市场的 `options` 与 `run_policy`。
2. 以 Data 模式创建公共 Runtime，`identityRuntime` 把“场所 id + 市场类型”映射到该 Runtime 的市场视图或派生的子数据 Runtime。
3. `hub.NewHubWithRecovery` 恢复账户状态（`accounts.json`），`ListenHubUnix` 监听私有 socket（默认 `<datadir>/execution/hub.sock`），`feeds.start` 接入 spider 的闭合 K 线事件。
4. `spider.RunLiveSpider` 对外提供行情（默认 `127.0.0.1:6789`）。`RunForever` 阻塞在 Accept，运行时 context 取消（`cli/cli.go:installSignalHandler` 捕获 SIGINT/SIGTERM）时由 `context.AfterFunc` 调用 `spider.Stop`，进程才会退出；退出时 `HubServer.Close` 删除私有 socket。`trade` 经同一信号处理器取消 context。

### 4.5 超参优化 `optimize` / `bt-opt`
1. `RunOptimize`（`optimize.go`）先由 `newOptSettings` 把命令参数解析为 `optSettings{workbench, seed}`（工作台设置来自隐藏参数 `--workbench-spec`（JSON 或 `@文件`）），再 `runOptimize`：`TrialRunner.Prepare` 开一个基础运行时（同步一次市场），建立 `BarWindowCache`，并以数据计划预取历史（`BackTest.PrepareData`，不回放）。
2. 所有试验在同一进程内执行：每个试验 `Runtime.Fork` 出独立运行时（共享场所会话、市场、存储、已同步的品种目录、杠杆档位；独立 `core.State`、时钟、策略、订单、钱包），经 `BarWindowCache` 读历史窗口（缓存行只读，每个读者拿到逐行浅拷贝，`Values` 映射不修改）。`--parallel`（默认 `min(核数, 8)`）是同时评估的试验数，所有策略组共享这些槽位；`--concur` 是同时优化的策略组数，多组时每组写自己的 `<out>.N` 日志。
3. `optAndPrint` → `optForGroup` → `optForPol`：采样器由 `opt/search` 注册表按 `--sampler` 名构造（未知名称返回参数错误）。每轮 `Ask(parallel)` 一批试验，在槽位上并行评估，再**按 ask 顺序**写日志与 `trials.jsonl`，最后按同一顺序 `Tell`；因此给定种子与 `--parallel` 的运行可复现，同参数的单个试验结果与并行度无关，也与同参数的普通回测一致。`--sampler-seed`（默认 0）种子化所有采样器（bayes 的随机阶段与模型探索也使用由它派生的随机源）；策略超参按名字排序后交给采样器。bayes 的模型阶段只在上一批全部 `Tell` 后才 `Ask`（一次一个）。
4. 结束后 `calcBestBy` 选出最优，写回 `pol.Params`，最终 `collectOptLogWithHints` 汇总。

**试验记录**：每个优化日志 `<log>` 旁有结构化的 `<log>.trials.jsonl`（`createOptLog` 在新一轮开始时清空），它是 collect-opt 与滚动优化缓存（`pickFromExists`）读取的唯一数据源，文本日志只是人读渲染。每个 trial 一行 `trial.Record`（`internal/trial`，`opt.WorkbenchTrial` 是其别名；因子研究的 `TrialLedger.Records()` 输出同一形状，字段 `metrics.extra`/`out_of_sample` 仅研究账本使用，缺省不落盘，旧文件按宽松读取）：`id`、`status`（ok/insufficient/failed）、`params`（整型参数已取整）、`score`、`metrics`（含 ulcer/upi）、`detail`（相对日志目录的 `detail/<id>.json`），并带定位字段 `batch`（每个源 run_policy 一次 `optAndPrint`）、`seq`（日志内的段序号：每次 `optForPol` 或 union 评估）、`section`（`name[:l|:s]/tfs/pairs`）、`phase`（`union` 表示多空同时运行的评估，参数为空）与 `source`（`policySourceKey`）。collect-opt 按 batch/seq 重建多空/both/union/main 分段，复用同一选择逻辑；缺 `.trials.jsonl` 的日志视为无缓存（滚动优化重跑）或报错（collect-opt）。开发 Web 读取同一批文件的试验行，union 行也会出现在其中（`group` 为 `N · union`）。

`/optimize` 以开发端配置或请求中的 YAML 快照提交时序策略任务，返回 `ormu.Task` ID。任务类型为 `optimize`，相同 `Idempotency-Key` 返回同一任务。工作台以独立队列启动 `optimize` 或 `bt-opt`，两类队列共用回测进程名额。优化调度保留一个名额给回测调度。策略并发指同时优化的策略组数量，试验并行度由 `--parallel` 控制。取消与回测共用任务状态校验、所有权检查及持久化状态转换。优化保留进程树终止，以覆盖策略评估子进程。

工作台设置（任务输出路径和参数约束，`WorkbenchOptions`）由 `sched.OptimizeArgv` 写入任务目录的 `workbench.json`，经隐藏参数 `--workbench-spec @<path>` 交给 worker 进程。采样区间须落在策略声明的范围内。网格对显式值做笛卡尔积，每组最多 256 个组合。工作台 worker 进程内的试验并行执行，日志与试验详情保持原格式。任务目录为 `<datadir>/optimize/<run>/`，其中 `results/*.trials.jsonl` 每次评估一行，记录参数、得分、指标和状态。试验失败记录原因，零成交标为样本不足。运行中进度按完整试验行数估算，终态由子进程退出或取消决定。

结果页可按策略组、窗口、状态过滤试验并按指标排序。双参数热力图固定其它参数，单元格打开对应试验。滚动结果从 `results/windows.jsonl` 读取训练和测试区间、实际入选参数、当窗新增成交数，以及截至该窗的累计测试指标。

### 4.6 Web 开发回测任务

开发 Web 的任务、构建、数据工具和 WebSocket 日志统一写入该实例的 logger。WebUI 的日志面板读取同一实例的日志文件。

`/tasks?id=` 可以直接打开下载、导入、构建、回测或优化。接口使用开发端的回环监听或 Basic Auth，数据目录决定工作区边界。列表按任务 ID 倒序分页，详情根据任务与本实例对子进程的所有权计算可取消状态。日志预览读取工作区内固定报告文件的尾部或已保存的构建输出，每份最多 32 KiB，屏蔽凭据字段与 URL 用户信息。维护任务显示固定阶段事件。未生成报告的回测子进程失败可提供命令输出。构建详情只暴露目标平台和输出文件名，文件被删除或替换后下载失效。

开发首页读取 `GET /api/dev/onboarding/status`，显示数据目录、数据库、行情、策略和首次回测的状态，并将用户引导至安装说明、配置、行情缺口、示例策略、构建和回测。运行配置或存储未就绪时，开发服务可进入仅设置模式，研究路由、任务调度和 MCP 等待重启后重新初始化。开发布局先读取 `GET /api/dev/setup/mode`，仅在服务开放研究路由时连接开发 WebSocket。

浏览器只保存最近一次经开发端确认的回测或下载任务类型、任务 ID 和工作区标识。首页按当前工作区匹配记录，通过现有详情接口重新确认后生成站内续接链接。无可续接记录时，首页也可验证并打开服务端返回的最近回测。

`strategy_catalog` 和开发 MCP 的 `list_strategies` 以 `factor_strategies` 返回因子定义声明，保留 `definitions` 的名称数组。MCP `get_strategy_params` 接受因子目录 ID，或传入注册名和 `engine: factor`。裸名称重名时沿用时序策略的查询结果。

新建回测页用声明生成数值、布尔、文本和枚举控件。`POST /api/dev/factor_params_draft` 从最后指定 `run_policy` 的 YAML 配置层读取策略和显式参数。添加策略或应用参数后只返回该层的编辑器草稿。草稿只写入用户编辑的值，保留现有的 `params.k` 别名及 YAML 中其他策略。可选文本清空时删除相应键。表达式策略以及引用、锚点或合并而无法安全修改的节点可从 YAML 编辑器修改。普通提交仍将有效配置交给与 CLI 共用的因子校验。

开发 Web 和实盘面板共用浏览器时区偏好，缺省取浏览器所在设备的时区。K 线和时序页面把本地输入转换成 Unix 毫秒后提交，图表用同一时区格式化时间轴和提示。Web 回测表单生成绝对时间边界，服务端按 UTC 时刻查询。运行命令的日志时间含数值偏移，Web 日志面板可按浏览器偏好换算带偏移的时间。CLI 配置加载时也为进程级 Banexg 和 Banta 日志安装相同的展示时区。

1. 提交任务时保存有效配置快照、命令参数与独立输出目录。`sched.Scheduler`（`backtest.Handlers.NewScheduler` 创建）领取排队任务后交给 `sched.Executor`（`DevDeps.BacktestExecutor`，entry 默认注入 `entry.InProcessBacktests`，环境变量 `BANBOT_BACKTEST_EXECUTOR=subprocess` 改回子进程）：进程内执行按任务 `task.Args` 解析 `backtest` 子命令参数，在同一进程的共享基础运行时的 fork 上运行（场所会话、品种目录、存储与历史行情窗口缓存按“市场/场所/数据目录/数据库”分组共享，研究的多个试验因此复用同一份行情；分组空闲 5 分钟后关闭），每个任务拥有自己的 logger，仅写任务目录的 `out.log`（带缓冲，格式同子进程，不写 stdout），进度经 `BTResult` 进度条回调节流写库，取消以 ctx 中断，panic 转为任务失败；因子引擎、`--mode`、无 `--out` 的任务返回 `sched.ErrNotInProcess`，任务行回到排队态并以 `os.Executable() backtest <task.Args>` 子进程启动（继承 `BanDataDir`、`BanStratDir` 并解析 `uiPrg` 进度）。两条路径共用租约、状态转移与结果收集。进程退出或执行返回后收集结果，统一因子报告使用 `report.CollectUnifiedTask`。
2. `cancel_backtest` 接收 `task_id`。排队任务直接进入已取消状态（`status: 5`）。对本实例的运行中任务，持久化取消状态后发送中断，3 秒后强杀仍在运行的进程。重复取消返回相同状态。已取消的任务不采集或提供报告，配置快照仍可用于新建。
3. `backtest_snapshot?task_id=…&config=true` 返回已保存的配置及独立运行标记。`rerun_backtest` 接收 `task_id`，原样复用已登记的配置和参数，使用新目录中的配置及输出路径。导入的旧报告从归档配置重建参数。新建页允许编辑预填配置并查看改动。
4. `run_backtest_grid` 使用与 `run_backtest` 相同的编辑配置，附上 `grid` 参数映射。单策略可直接使用参数名。多策略用 `run_policy.<从零开始的索引>.params.<名称>` 指定时序策略。服务器验证全部组合，最多 64 项，将参数写入独立 YAML 后在同一事务登记任务。返回 `batchId` 和任务 ID 列表。列表按批次折叠，`backtest_batch?batch_id=…` 提供完整任务 ID 列表。
5. `compare_metrics?ids=…` 按所选顺序对比 2 至 8 个任务，返回输入摘要、差异字段和绩效指标。策略版本取可用的研究版本声明或归档源码摘要。费用取已保存的配置，实际费用可用时列为指标。缺失指标为 `null`，独立策略运行的汇总仅显示订单数。对比页以第一项为差值基准，并在至少两项有可比较的资产曲线时复用 `compare_assets`。

`GET /api/dev/bt_signals` 和只读 MCP 工具 `get_backtest_signals`（同一个操作，`Layout.Signals`）共用回测信号读取逻辑，按任务报告目录顺序读取首个 `signals.jsonl`。两者接收 `task_id`，可按 `symbol`、`timeframe` 和事件时间 `time_ms` 筛选，时间窗为 `[start_ms, end_ms)`。返回 `available`、可用时的 `version` 和按文件顺序排列的 `records`。旧报告缺少该文件时返回 `available: false` 和空数组。当前支持版本 1，无法解析的文件头、未知版本和扫描到的畸形记录会报错。

`limit` 默认 100，最多 500。每页最多扫描 1 MiB 的记录，单行缓冲区为 64 KiB。若有未扫描的内容，即使当前页没有匹配项也会返回 `next_cursor`。继续查询时使用相同筛选条件，将该十进制字符串原样传入 `cursor`，直到响应省略 `next_cursor`。游标对应同一份报告的字节偏移。

预检按显式时序策略的品种、周期和请求时间窗读取当前数据运行时登记的本地 K 线区段，并按周期解析到物理存储周期。返回半开区间缺口和无法核实的条目。`data_checked` 表示覆盖查询完整执行，可同时存在缺口。动态品种、因子归档、扩展时序、预热和跨数据库的覆盖不能据此确认。界面可从缺口进入数据详情并经现有下载预览启动下载。数据页可以按 K 线区段或用户选定时间窗预填时序回测，沿用原提交与配置校验。

回测详情的运行信息展示登记时间窗、可用的版本和配置成本、实收手续费及开发 Web 记录的子进程墙钟耗时。配置指纹是规范化 YAML 的 SHA-256。输入快照指纹包含配置摘要、可用源码版本证据、运行版本和任务范围，行情数据内容不参与摘要。缺少配置或源码证据时指纹为空，界面将其标为未知。

资产图与采样回撤共享一个绝对时间窗，可传给订单重叠区间查询和订单分析 K 线。原资产图保留完整指标。回测详情与对比页支持以当地数据库的单品种完整日线收盘价计算持有收益，相对窗口内第一根有效收盘价归一化。基准省略交易费用、滑点、资金费和杠杆，可导出 UTC 时间戳和收益率 CSV。对比基准窗口取第一项回测。

`GET /api/dev/bt_logs`（`cursor`、`limit`）读取任务目录内的 `out.log`，可选 `start_ms`、`end_ms` 将资产选区应用为半开区间。筛选识别日志正文中明确的回放时刻（如选品刷新、钱包事件或迟到数据），行首保留进程时间。旧版无偏移的日志按 UTC 解读，新版正文没有时区偏移时使用任务配置保存的命名时区。清除选区后查看原始日志。响应的 `next_cursor` 是向前翻阅的字节游标（到文件头时为空），每页读取最多 32 KiB，筛选时额外回查不超过 64 KiB 以对齐完整行。响应 `status` 区分 `missing`、`empty`、`unparseable`、`no_match` 和 `ok`，中间页无匹配时仍可继续翻阅。

时序回测详情的分析页使用 `GET /api/dev/bt_signals` 读取可选的信号与模拟成交记录。事件表按品种和周期筛选，用原样游标翻页，并可筛选没有关联订单 ID 的信号。拒绝原因直接显示，接受信号按账户、品种、周期、进出场动作和订单 ID 关联后续模拟成交，出场还须匹配标签。仍有分页时，带订单 ID 但尚未关联成交的信号保留未确认状态。历史报告缺少记录时显示「无信号记录」。K 线图分别开关策略信号与模拟成交，成交开关也控制原有订单标记。信号按 `bar_ms` 定位，模拟成交按 `time_ms` 定位，图层请求使用半开毫秒区间。新建回测的完整配置参考提供 `bt_record_signals: true` 的 YAML 示例。

分析页可以从当前开发端本地数据源叠加 `DataSeries.Values`。K 线支持输入附加列名，自定义时序使用已注册源及其周期。界面使用当前 K 线的 SID 和时间窗经 `/api/kline/series` 分页查询，每个区间最多 20,000 条源记录。每根 K 线的半开区间取最后一条观测，有限数值画在独立纵轴，NULL、缺字段和非数值留空。原始取值表可查看所有返回记录的时间及字段值，区分缺字段、NULL、数字、文本、布尔和 JSON。大整数以原精度显示，绘图坐标使用浏览器数值精度。

时序报告详情可以导出绩效指标、当前分组指标、订单与累计成交的 CSV 或 JSON。订单和累计成交沿用订单查询的筛选及排序，每次最多 10,000 笔匹配订单。累计成交一行对应订单的进场或出场，取快照中大于零的累计成交量、均价、手续费和最后更新时间。模拟成交事件可在分析页单独导出，沿用资产选区及订单品种、策略筛选，每次最多扫描 50 个信号页。旧报告未保存信号时仍可从订单快照查看累计成交。导出仅使用明确列出的字段，CSV 文本字段会转义公式前缀。对比页的指标导出包含各任务数据和相对于第一项的差值。

详情资产页和对比页由报告中的 `dailyEquity` 计算月度收益热图、30 日滚动 Sharpe 和日收益分布。相邻 UTC 日末权益的前值须大于零，缺日不补值。月度收益是可用日收益的复利，边界月可能为部分月份，含内部缺口的月份留空。滚动 Sharpe 用连续 30 个日收益、样本标准差、零无风险利率及 √365 年化。旧报告缺少逐日权益或可用样本时显示原因。对比页还可导出这些收益统计及基准指标。

对比页按精确 UTC 收盘时间对齐逐日权益和持有基准，以各自第一个共同收盘点为基准，在首末共同收盘点间计算收益之差（百分点）。跟踪误差及信息比率用相邻对齐日的超额日收益，样本标准差按 √365 年化。跟踪误差需要至少两个样本，信息比率还要求波动率大于零。面板显示每项任务的共同区间与计算口径。

优化结果表和热力图可进入已保存的试验报告。新试验记录当次策略与根品种的配置快照，供编辑器叠加到优化任务配置并设置训练时间窗。旧试验用已登记的组、参数和优化配置重建草稿。试验报告展示已有绩效与可用资产点，逐笔订单由新提交的独立回测产生。

回测详情可打开 `/optimize?from_backtest=<任务 ID>`。`GET /api/dev/bt_optimize_draft?task_id=` 从已完成回测的配置快照预填脱敏 YAML 和绝对时间窗，并返回来源任务 ID、可用的策略修订、数据源和输入摘要。显式提交 `POST /api/dev/run_optimize` 时，使用 `source_task_id` 和编辑后的单份内联配置。服务端仅在原 YAML 位置还原保留的凭据占位符，再按普通优化流程验证并排队。试验和 K 线区段沿用 `opt_trial_draft` 与 `bt_data_draft`，同时返回试验 ID 或区段标识及时间窗。任务来源可经 `/tasks?id=` 返回任务中心。完成的回测可从任务中心或报告详情打开 `/trade?source=backtest&task_id=<任务 ID>`，预选部署向导的来源。预检和启动各由用户触发。

`opt_trial_draft` 与 `bt_data_draft` 返回脱敏回测 YAML，以及试验 ID 或区段标识与时间窗。数据区段页面仅传工作区的 `@config.yml` 和可选的 `@config.local.yml` 配置标识。提交 `run_backtest` 或 `run_backtest_grid` 时，服务端在单份内联 `@config.yml` 的原位置还原保留的凭据引用。引用保存在当前开发服务进程内，最多保留 64 份草稿，每份有效期一小时。重启、过期或淘汰后需要重新打开草稿。

试验视图显示 `*.trials.jsonl` 记录的训练区间、参数和试验指标来源。仅有一条训练起止完全匹配的 `windows.jsonl` 记录时，显示该滚动窗口的测试区间与跳过状态。测试区间归属于窗口，测试参数及累计指标在窗口表中展示。试验详情注明其独立结果文件来源。普通回测详情标记实际读取的 `run.json` 或 `detail.json`，独立回放的时间范围在运行输入中展示，缺失的训练或测试区间显示为未记录。

普通时序回测配置 `bt_record_signals: true` 后，通过 32 KiB 缓冲将记录写入报告目录内的临时文件，完成报告后原子发布为 `signals.jsonl`。默认关闭。优化、只备数据、因子回测以及取消或失败的运行不发布该文件。写入失败仅记录告警。

JSONL 第一行为 `{"version":1}`。后续行的 `kind` 为 `signal` 或 `fill`，均带有品种、周期、策略、账户、方向、进出场动作、标签 `reason` 和毫秒时间 `time_ms`。信号记录带有策略 bar 的起始毫秒 `bar_ms`（可得时）、准入状态和拒绝原因。排队信号的时刻取分派该批请求之前的模拟时钟，策略 API 直接处理的请求取当时的模拟时钟。订单 ID 以字符串数组表示。成交记录提供实际模拟成交量和价格，并保留保护单和平仓的成交标签。接受只表示请求通过准入，独立成交记录说明其后是否有模拟成交。

### 4.7 实盘 API
1. `/api/bot` 和实盘图表接口默认复用 JWT、当前用户和允许 IP 校验。请求头为 `X-Authorization: Bearer <JWT>`。`/api/kline` 含 CSV 的上传、列表及数据接口。浏览器在 `/api/ws/ohlcv` 子协议中提供 `banbot.ohlcv.v1` 与 `bearer.<JWT>`，服务器仅协商固定协议，连接在 JWT 到期时关闭。
2. `/api/login` 检查密码及 `allow_ips`，签发 HS256 JWT，默认有效 168 小时。登录响应为 `{name, token, env, markets, accounts}`，`markets` 是运行时各市场的 `core.MarketRef` 清单（`label`、`profile`、`data_venue`、`trade_venue`、`type`）；`/api/bot/statistics` 同样带 `markets`，没有 `exchange`/`market` 字段。用户配置及账户自动生成用户均可用 `pwd_hash` 存储 bcrypt 哈希，客户端仍提交原密码，最多 72 字节。可运行 `htpasswd -nB -C 12 banbot` 交互生成哈希，复制冒号后的值并删除 `pwd`。`pwd_hash` 优先，旧 `pwd` 以固定长度摘要做常量时间比较，使用旧值时服务启动日志提示迁移。脱敏配置隐藏两种凭据。公开的 `/api/ping` 无需凭据，`/api/strat_call` 保持以请求中的密码 token 认证，兼容同一 bcrypt 配置。
   登录加固（`web/live/access/login_guard.go`、`turnstile.go`、`auth.go`，配置校验 `config/api_security.go`）：
   - 限流锁定：进程内按客户端 IP 与用户名两个维度统计失败，窗口内（`login_guard.window_seconds`，默认 900）失败达 `max_failures`（默认 5）后锁定 `lock_seconds`（默认 30）秒，之后每次锁定翻倍，封顶 `max_lock_seconds`（默认 3600）；锁定窗口满后计数衰减，成功登录清零该 IP 与用户名的计数。锁定期间返回 429、`Retry-After` 头和 `too many attempts, retry after N seconds`，且即使密码正确也不放行、锁定期间的请求不再计数。全站每分钟尝试数超过 `global_per_minute`（默认 120）同样返回 429（验证码失败也计入）。两个维度各最多跟踪 10000 个键，满后先清过期项，再淘汰最久未见的未锁定项，已锁定项不被淘汰。不存在的用户名与错误密码的计数、状态码（401 `invalid username or password`）和 bcrypt 耗时一致（对不存在的用户做一次同 cost 的假比较）。`/api/strat_call` 用独立的、仅按 IP 的同类限流（token 失败 5 次锁定），不占登录配额。
   - 客户端 IP：默认 `c.IP()` 即直连地址。`api_server.trusted_proxy_header` 配置后（如 `CF-Connecting-IP`、`X-Forwarded-For`）才读取该头，多值取最右一项（可信代理追加的值），不是合法 IP 时回退直连地址。该头只能在服务确由可信代理转发、且代理会覆盖或追加该头时开启，直接暴露公网时开启会让客户端伪造 IP 绕过限流和 `allow_ips`。限流、`allow_ips`、日志、JWT 中间件使用同一个客户端 IP。
   - Cloudflare Turnstile：`api_server.turnstile.{enable,site_key,secret_key,secret_env}`，密钥优先取环境变量 `secret_env`，其次 `secret_key`；启用时缺 `site_key` 或密钥，启动和配置加载均报错，不静默放行。`GET /api/auth_options`（公开，`Cache-Control: no-store`）返回 `{"captcha":"none|pow|turnstile","turnstile":{"enabled":bool,"site_key":string},"pow":{"enabled":bool,"max_number":int}}`，未启用时 `site_key` 为空串、`pow.max_number` 为 0。`login` 与 `auth_options` 的启用方案判定相同（`captchaMode`）。启用后 `POST /api/login` 体可带 `turnstile_token`，先于密码比对向 `https://challenges.cloudflare.com/turnstile/v0/siteverify` 以表单（`secret`、`response`、`remoteip`）校验，单次 5 秒超时，网络错误或 5xx 最多尝试 2 次，仍无结论则拒绝登录。验证码失败不计入密码失败次数。
   - 内置 PoW 验证码（`web/live/access/pow_captcha.go`，配置 `api_server.pow_captcha.{enable,max_number,ttl_seconds,challenge_per_minute}`，默认 300000/120/30，范围 [1000,5000000]/[30,600]；与 `turnstile` 同时启用时 `Validate` 报错）：ALTCHA v1 风格的固定协议，不引入第三方库。`GET /api/captcha_challenge`（公开，`no-store`，未启用 404）无状态颁发 `{"algorithm":"SHA-256","challenge":hex(sha256(salt+number)),"maxnumber":N,"salt":"<32hex>?expires=<unix>&","signature":hex(hmac-sha256(SecretKey,challenge))}`，`number` 随机取自 `[0,N]` 且不返回；`SecretKey = HMAC-SHA256(jwt_secret_key, "banbot-pow-captcha")`。颁发按 IP 每分钟限 `challenge_per_minute`（固定窗口，最多 10000 个 IP 窗口，满时先清过期再随机淘汰），超限 429+`Retry-After`，成功颁发计入登录全局限速；IP 取法同 `Core.ClientIP`。登录体 `pow_token` = 标准 base64(JSON `{algorithm,challenge,number,salt,signature}`)，≤2048 字节；在密码比对前校验：算法 `SHA-256`、HMAC 常量时间比较、`expires` 存在且未过期、`sha256(salt+number)` 常量时间等于 `challenge`、`number∈[0,5000000]`，最后用进程内防重放集合保证同一 `signature` 只能用一次（上限 20000，TTL 为 `expires`+5 秒；满时先清过期项，再淘汰最旧项，内存有界）。未带 `pow_token` 403 `captcha_required: pow_token is required`；校验失败 403 `captcha_failed: captcha verification failed`；失败不计入密码失败次数，但计入全局限速。自适应加难：`loginGuard.ipPenalty` 取该 IP 在 `window_seconds` 内的 `n = min(3, 锁定级别 + 失败数 // ceil(max_failures/2))`，颁发时 `maxnumber × 2^n`（最多 8 倍、不超过 5000000）。PoW 只抬高每次猜密码的算力成本，不证明是人，须与锁定、强密钥和 HTTPS 一起使用；`postStratCall` 不涉及验证码。
   - 错误响应沿用 `op.ErrHandler`，正文为统一 JSON 错误信封 `{"error":{"code","field","message"}}`（见「Web Operation 层」）：无 token 403，`message` 为 `captcha_required: captcha token is required`；校验失败 403 `captcha_failed: captcha verification failed`；Cloudflare 不可达、响应异常或服务端密钥无效 503 `captcha_unavailable: ...`；锁定或全局限速 429 `too many attempts, retry after N seconds`；用户名或密码错误 401 `invalid username or password`。前端读取信封的 `message`，按其是否包含 `captcha_required` / `captcha_failed` / `captcha_unavailable` 识别。登录与 `auth_options` 响应带 `Cache-Control: no-store`。日志记录 IP 与用户名（不含密码和验证码 token）：失败、锁定、验证码失败为 warn，成功为 info，含 `ip=` 字段便于 fail2ban。
   - 凭据强度：`jwt_secret_key` 为空时 `api_server.enable: true` 仍拒绝启动（既有行为）；短于 32 字符时仅警告并建议用 `openssl rand -base64 48` 生成，不拒绝以免破坏已有部署。明文 `pwd` 启动时按用户警告。JWT 中间件仅接受 HS256/HS384/HS512，拒绝 `none`，校验 `exp`。可复用的凭据生成见包 `web/credential`：`GenerateAccessKey()`（`bbk_` + 256 位 base64url）、`HashPassword(plain)`（bcrypt cost 12，拒绝空串和超过 72 字节）、`GenerateJWTSecret()`（384 位 base64url）。
3. execution 机器人（时序、因子、混合）在恰有一个账户时启动本 API（`accountDashboardConfig`）。账户接口要求 `X-Account`，`WrapAccount` 从当前用户配置的 `acc_roles` 检查账户归属。
4. 写路由始终校验账户角色（无开关）：`exit_order`、`close_exchange_position`（`/close_exg_pos`）、`delay_entry` 和会更新跟踪止损的 `calc_profits` 要求 `trade` 或 `admin`，`refresh_wallet` 和 `start_trade_download` 要求 `operate` 或 `admin`，`open_gate`（POST）要求 `operate`、`trade` 或 `admin`。角色在解码输入之前检查（`web/live/common/ops.go` 的 `AccountWriteOp`），写路由只接受 JSON 请求体。角色值忽略大小写。其它角色仍可读取其账户数据。
   `/api/strat_call` 只向回调及后续订单处理传递具有 `trade` 或 `admin` 权限的账户。只读仪表盘凭据调用该接口时返回 403。
5. `/api/bot/performance` 接收 Unix 毫秒的 `start` 和 `stop`，兼容旧版的 Unix 秒参数。日、周、月分组使用查询的 `timezone`，缺省跟随服务端设置。周从当地日期的周一开始。订单分组统计和下载交易记录接口将无偏移的起止时间按请求的 `timezone` 或服务端展示时区解析为 Unix 毫秒。
6. `GET /api/bot/equity_curve`（账户鉴权，只读，与 `/performance` 同权限）读取实盘权益曲线，数据由 `equity_snapshot` 表提供（记录机制见 [05](05_biz_orders_live.md)「实盘权益曲线」）。参数 `kind=bot|exchange`（缺省 `bot`，其他值返回 400）、`start_ms`/`end_ms`（毫秒，0 不限）、`max_points`（缺省 600，上限 2000）。该接口即 MCP `get_equity_curve`。响应 `{kind, currency, interval_ms:300000, available:{bot, exchange}, base?, points}`：`bot` 的点为 `{t, v, pnl, open}`，`v = base + pnl`，并返回 `base`；`exchange` 的点只有 `{t, v}`（账户权益），无 `base`。`available.bot` 为任务存在，`available.exchange` 为真实环境；不可用时仍返回 200 且 `points` 为空。查询时在末尾追加一个不入库的「现在」点（落在 `start`/`stop` 内且晚于最后一条记录），因此刚启动、尚无记录时 bot 序列也有一个点；没有历史且账户权益不可读时 base 退化为 0。点数超过 `max_points` 时按等间隔下采样，保留首尾点和全局极值及其相邻点。Hub 网关的只读工具集（MCP `get_*`/`list_*`）不含该接口。

#### 仪表盘状态与刷新

- 总览的停机与收尾进度通过账户鉴权的 `GET /api/bot/lifecycle` 读取当前和上一次运行。响应包含机器人记录 `robot` 和可读时的 Hub 账户宿主记录 `owner`。启动、断连、恢复、异常、停止及收尾证据使用 Unix 毫秒并按仪表盘时区展示。上一次缺少停止时间时显示「中断」。
- 显式订阅 `/api/bot/ws?topics=lifecycle` 时，首包、机器人记录变化及 Hub 宿主周期提示触发重取。它用同一账户授权规则，断开后由现有 WebSocket 客户端重连和轮询。
- 总览的进程、行情、执行连通与对账信号链接到 `/dash/log?topic=process|market|connection|reconciliation`，策略信号跳到同页的任务进度表。日志主题对已加载的文本按关键词筛选，保留实时刷新与向前翻页。连接与对账主题页有执行面板入口。
- 流水和交易历史工具先查询账户鉴权的 `GET /api/bot/private_exchange_data`。Hub 账户显示由 Hub 所有者查询的说明。旧节点缺少该路由时使用执行状态探测，模拟运行显示独立说明。

- `GET /api/bot/order_halt`（`get_order_halt`）读取下单速率熔断状态（`order_halt`、`can_reset`），`POST /api/bot/order_halt`（`reset_order_halt`，`web/live/orders/ops_control.go`）由管理员以 `{"action":"reset"}` 复位，内嵌账户直接调用 `SharedAccount.ResetOrderHalt`，Hub 账户经 `HubClient.OrderHaltStatus/ResetOrderHalt`；熔断状态存入账户存储，重启后仍熔断，见 `06_execution.md`；结算宿主无法调度的应收以类型化警告 `receivable_no_pay_time` 出现在 `exec_status.settlement.warnings`。
- `GET /api/bot/open_gate`（`get_open_gate`）读取账户开仓闸门 `{allow_open, reasons:[{code, since_ms, until_ms, by, note}]}`（原因码 `operator`/`loss_stop`/`maintenance_margin`/`order_rate_halt`，见 `06_execution.md`），`POST /api/bot/open_gate`（`set_open_gate`，`web/live/orders/ops_control.go`）请求体 `{"allow_open":bool,"note"?}`（`allow_open` 必填，`note` ≤200 字符），要求账户角色 `operate`、`trade` 或 `admin`（`common.AccountWriteOpAny`，解码前检查），写入记入远程审计（`open_gate`/`closed|open`），无绑定执行账户时 404；响应同 GET。关闭后新入场被拒绝并带类型化原因 `entries_closed`，平仓/止损止盈/只减仓照常；状态存入账户存储，重启后保持。启动配置键 `entry_gate.allow_open`。
- `GET /api/bot/exec_status` 返回进程、行情、执行连通、对账、策略五项信号（`normal`、`stalled`、`error`、`unknown` 及 Unix 毫秒时间），以及开仓闸门 `entry_gate`（`allow_open`、`reasons`）、执行账本明细、恢复阶段、最近成功对账（`last_reconciliation`）、最近一次亏损熔断（`last_loss_stop`）和可用的 sender PID。`settlement`（结算投递状态，`degraded`、Hub 记录 `hub` 与本机宿主 `robot`，二者按 Go 字段名输出）、`order_halt`（内嵌 execution 账户的下单速率保护：`halted`、`since_ms`、`sent`、`limit`、`window_ms`）和 `roll_failures`（旧腿平仓失败的移仓，`rolls.RollFailures`：`order_id`、`from`、`to`、`strategy`、`reason`、`tries`、`qty`、`at_ms`）。行情由最近一次非预热收数判定，阈值为 15 秒和最短观测周期的两倍，两者取较大者。旧 Hub 保留可读取的账本与恢复信息。`/dash/exec` 请求 `GET /api/bot/hub_diagnostics?factor_targets=1`（`get_hub_diagnostics`，不缓存）：同一份状态加账本积压与机器人、执行宿主的关停证据（`diagnostics`），原 `exec_status?diagnostics=1` 已拆出。
- `/dash/exec` 显示当前机器人节点及账户，并以 `diagnostics=1` 扩展执行状态请求。服务端校验 JWT 账户权限及执行绑定，从现有账户快照读取在途订单、未确认订单及未归属的非零头寸计数，从生命周期记录读取机器人及 Hub 所有者的当前与上次运行证据。响应禁止缓存，只返回已知生命周期标签，不返回凭据、文件路径、RPC 错误或其他账户。未归属头寸及未确认订单是账本证据，精确的场所对账失败原因与机器人发件箱积压不在现有快照中。账本与停机证据区分缺失、未启用和离线，页面单独显示鉴权失败。
- 执行页另用 JWT 调用所选机器人的 `GET /api/bot/version`。旧节点或读取失败时版本显示未知，切换节点、账户或令牌后丢弃迟到响应。命令面板用「版本」或 `Version` 查找执行页。
- `strategy_jobs` 按品种、周期与策略列出最近处理的 K 线收盘时间 `last_bar_ms` 及预计下一根收盘时间 `expected_bar_ms`。连续交易市场根据已观测到的收盘加一周期计算预计值。下一根收盘逾期达到 `max(15 秒, 一周期)` 才标记停滞，追上最近已结束的 K 线后恢复。无观测、非连续交易日历和非 K 线任务保留未知。总览在任一任务停滞时显示停滞，有任务且全部正常时显示正常，其余情况显示未知。
- `GET /api/bot/risk_summary` 返回标记价可用时的仓位名义金额与总敞口、账本可推导的保证金占用、距运行时峰值的回撤，以及账户入场状态。内嵌模式可从熔断采样记录读取 UTC 当日峰值和暂停截止时间。缺少依据的字段返回 `null`，页面以空值或未知状态呈现。
- `GET /api/bot/ws?topics=orders,balance,jobs,logs,execution` 使用同一 JWT 和账户鉴权。浏览器在子协议列表提供 `banbot.events.v1`、`bearer.<JWT>` 和 `account.<无填充 base64url UTF-8 账户>`。响应仅协商固定协议，每帧为 `{topic:"events",data:{topics,snapshot?,seq?,change?}}`，下文字段位于 `data`。每次连接首包带 `snapshot: true`，客户端重取订阅主题的 HTTP 快照。后续订单和余额变动消息携带连接内递增的 `seq`，订单通知的 `change` 含字符串 `order_id` 和 `order_kind`（`strat.OdChg*`）。客户端跳过重复及旧序号，遇到跳号刷新快照。断线时自动重连并每 5 秒轮询。
- 订单与执行主题每 2 秒发送无序号的兜底刷新提示，余额和任务每 6 秒发送，日志文件元数据变化时发送日志提示。订单页在当前筛选和分页游标上更新机器人订单，任务通知更新手动入场任务列表。总览以即时订单通知更新统计，以余额通知更新余额与统计，周期统计保留 6 秒刷新频率。交易所订单和仓位按页面操作查询。策略任务页刷新任务及操作权限时保留编辑草稿。日志页拉取最新尾部并在重叠时合并历史。
- `POST /api/bot/exit_order` 的请求体为 `{"order_id":"<ID|all>","idempotency_key"?}`，部分失败回包保留 `closeNum`、`failNum` 和 `errMsg`。同一命令使用相同 `Idempotency-Key`（头或 `idempotency_key` 字段）重试时回传原始计数并标记 `idempotent`，单笔省略键时由订单 ID 派生。计数反映订单管理器的返回结果，成交以订单查询为准。
- 订单页的开仓、平仓和盈亏更新，策略任务页的参数与启停操作，以及总览的延迟入场和余额刷新在对应控件附近显示双语回执。平仓显示处理与失败计数，交易所仓位平仓还显示已知成交数。重放标记来自现有接口的 `idempotent` 字段；开仓回执表示请求已提交。回执只保留在当前页面与登录会话中，切换节点、账户或 JWT 会清空回执并丢弃迟到结果。界面用本地化状态表示失败与权限不足，不展示这些操作的原始错误文本。
- 登录配套仪表盘后，图表向选中的机器人发送 JWT。旧客户端可通过 `allow_unauthenticated_chart_api: true` 恢复公开访问。该开关同时开放 CSV 上传，适用于已有外层鉴权的部署或本机兼容迁移。在默认设置下，无登录的独立图表页面不能读取实盘数据。
6. `GET /api/bot/ops` 提供账户写权限、入场暂停截止时间和任务参数定义。四个 POST 路由（`remoteControlOps()`，仅 REST 的 `op.Operation`） `force_enter`、`set_job_params`、`set_job_enabled`、`set_entry_pause` 要求账户角色为 `admin`，经 `RemoteCommandService` 校验、限频和审计。HTTP 调用可传 `Idempotency-Key` 或 JSON `idempotency_key`。手动开仓确认展示账户、任务、方向及金额。
7. `GET /api/bot/remote_audit` 和 `/dash/audit` 查询当前账户的最近操作，支持 `source`、`actor`、`action` 筛选，默认最近 100 条，最多 200 条。响应的 `dropped` 字段和页面展示本次运行中该节点所有账户因队列满而丢弃的审计记录总数。
8. 策略任务、订单、K 线、时序、日志、审计和执行页的关联链接携带节点地址、账户、标的及绝对毫秒时间窗，并在可用时携带周期、策略、SID 和订单 ID。仪表盘仅从已登录的节点和账户解析链接身份。订单详情使用已有生命周期接口。关联审计从当前账户最多 200 条最近记录中匹配订单 ID 或任务身份。关联日志从已载入的进程日志按时间、标的或显式订单 ID 匹配，可向前分页。时序页从节点的标的目录解析 SID，优先打开对应 K 线序列，可切换到已有自定义数据源。

#### 只读定时巡检

- `banbot inspect --config <文件>` 从独立进程按配置轮询固定节点及账户。它使用现有 JWT 和 `X-Account` 调用 `exec_status`、`remote_audit`、`log` 及可选的 `kline/series` GET。节点清单即白名单，HTTP 限字面回环 IP，远程使用 HTTPS，HTTP 客户端禁用代理和重定向。每目标使用独立环境变量提供 JWT，批次串行执行并为每目标设置请求总超时。
- 行情、策略、对账、熔断由执行快照判定。策略规则使用 `last_bar_ms`、`expected_bar_ms` 与节点的停滞状态。执行快照的非终态订单附带可用时的 `observed_at_ms`（原订单意图的行情观测时间），巡检以它近似订单年龄。审计的 `dropped` 是节点进程累计计数，日志探针读取最多 4 KiB，仅用读取结果判断日志文件是否存在。
- 时序探针针对显式配置的连续交易 K 线 SID、周期和回看根数，在可见性宽限之后检查已收盘的 UTC 时间槽，仅查询存量数据。磁盘探针仅支持同机字面回环节点显式配置的文件系统，在 Linux 和 macOS 读取普通用户可用空间比例。缺少字段、读取失败和无法判定的信号列为证据不足。
- 进程将每个账户的最新结果原子写到该节点的 `results_dir` 下，文件名为账户字符串的 SHA-256 十六进制值加 `.json`。启用 `BANBOT_INSPECT_RESULTS_DIR` 的实盘服务用 `GET /api/inspect_result?account=...` 返回同账户报告，复用 JWT、账号角色与机器人账户校验。仪表盘 `/dash/inspect` 在当前节点显示最新报告；告警链接按来源 origin 和账户匹配浏览器已登记的节点。远程部署可用该节点可见的专用挂载目录共享快照。服务端结果接口只读。
- 常驻模式可通过 `--services-config` 配置 RPC 企业微信或邮件会话。告警含节点、账户、UTC 快照时间、规则和回跳链接。每个节点和账户在 `results_dir` 下按组合摘要保存一个去重文件，最多读取 4 KiB，仅记录已知规则的最近登记时间。每轮移除已恢复或达到 `repeat_after` 的记录，证据不足时保留尚未过期的记录。`silence_until` 前暂停该目标的投递。
- 去重记录经同目录临时文件同步后原子替换，再交给异步通知队列。重启时保留结果目录，单个目标由一个常驻进程写入。状态不可读、损坏或写入失败时，记录错误并暂停目标当轮告警，其余目标及快照继续处理。`--once` 只执行一批巡检并发布快照。
- 可选 `--summary-model` 需要所选模型的 `agent_share_trading_data: true`。模型只接收规则代码和计数，摘要作为文本显示，模型输出不参与规则或通知。摘要默认关闭，巡检不启动交易运行时。

#### 仪表盘重启配置

- `GET /api/bot/config_edit` 读取 `display_timezone` 和 `show_lang_code` 的运行值。具有当前账户 `admin` 角色且账户可交易时，接口另返回已保存的覆盖值和文件名。逐字段的 `provenance` 区分默认通知语言、可识别的运行时区覆盖和缺少来源信息的启动值，并标明保存值缺失、匹配、有差异或不可读取。运行快照不保留配置文件的逐字段来源。设置页只展示白名单字段。
- 管理员提交 `POST /api/bot/config_edit_preview`，请求体为 `{"changes":{"display_timezone":"Asia/Shanghai"}}`。服务端只接受 IANA 时区（含 `UTC`、`Local`）和 `zh-CN`、`en-US` 两种通知语言，返回字段差异及绑定用户、账户和文件版本的 10 分钟预览 ID。
- `POST /api/bot/config_edit_apply` 接受 `preview_id` 与 `idempotency_key`，后者也可通过 `Idempotency-Key` 头发送。服务端使用共享原子配置写入边界，将白名单值和审计记录一并写入数据目录下按机器人与账户区分的 `ui-config-*.yml`。文件中的 `# config_edit` 注释记录操作者、账户、时间、字段及幂等键哈希。重复确认返回已提交结果，过期或基线变化返回冲突。
- 配置在操作员以页面展示的 `-config @ui-config-….yml` 作为最后一层配置重启机器人后生效。CLI `-tz` 优先于 YAML 展示时区。运行中的快照、启动源文件和浏览器时区偏好各自保留。

#### 订单详情与平仓预览

- 实盘机器人订单和时序回测订单详情共用生命周期表。实盘通过账户鉴权的 `GET /api/bot/order_lifecycle?id=` 读取持久化事件，需由机器人只读打开对应账户的 execution SQLite 账本。回测可从可选文件读取委托创建和成交事件，从分析页查看已采集的策略信号时间。其余信息来自订单快照，包括累计成交、止损止盈价格及退出标签。命令受理时刻单独展示，未记录的时间留空。已知时间可点击查看对应 K 线。
- 两处详情使用 `GET /api/kline/order_excursion` 读取本地已收盘行情，计算相对入场成交均价的无杠杆价格偏移。MAE 与 MFE 均为非负比例，使用仓位方向、完整持仓 K 线的最高最低价和两端成交均价。时间范围使用订单腿已记录的成交更新时间，部分成交历史可能只保留累计更新时间。行情缺口、无完整 K 线、无有效成交或超出 1,000 根上限时指标为空。
- 两处订单页按需计算已平仓交易诊断。回测使用 `/api/dev/bt_order_summary` 的当前筛选，实盘使用账户鉴权的 `/api/bot/trade_summary`（`get_trade_diagnostics`，参数 `start_ms`/`end_ms`/`symbols`/`strategy`/`side`/`enter_tag`/`exit_tag`，响应为裸对象），最多处理 10,000 条。持仓时长取两条订单腿记录的成交时间差。回撤以累计已实现盈亏计量，同毫秒平仓先求和，按深度列出前十段及其恢复时刻。纳入盈亏计算的订单报价币种不同或未知时，金额回撤为空，持仓时长仍可读取。
- 交易所订单和持仓页签通过 `GET /api/bot/private_exchange_data` 检查 Hub 账户凭据范围。Hub 机器人显示凭据说明。
- `GET /api/bot/close_preview` 在 JWT 与账户鉴权下返回账户和影响项。机器人订单使用 `source=bot&order_id=<ID|all>`，持仓使用 `source=position&symbol=<标的>&side=<long|short>&amount=<数量>` 或 `source=position&symbol=all`。机器人订单按已成交减已退出的数量和可用行情估算名义金额及未实现盈亏。交易所持仓将现有名义金额与未实现盈亏按平仓比例折算。缺少价格或必要字段时返回 `null`。确认后仍由 `exit_order` 或 `close_exg_pos` 按执行时状态提交。

#### WebSocket Hub

`web/wshub` 是三个 WebSocket 的唯一实现：K 线（`/api/ws/ohlcv`，`base.WsHub`）、实盘仪表盘事件（`/api/bot/ws`）和开发端状态（`/api/dev/ws`）。

- **`Hub[K comparable]`**：持有客户端与按 `K` 键的订阅表（K 线用 `int32` sid，其余用 `string`）。`Admit`/`Serve` 接纳连接并启动该客户端独立的写协程；`Subscribe`/`Unsubscribe` 管理订阅；`Publish(key, frame)` 对订阅者、`Broadcast(frame)` 对全部客户端、`Client.Send(frame)` 对单个客户端入队。帧在发布方只序列化一次，所有接收者共享同一份字节。
- **有界且不阻塞**：每个客户端有容量 64 的队列。入队从不阻塞发布方：队满丢弃该客户端最旧的帧，其余客户端不受影响；队列持续溢出超过 10 秒或单次写超过 5 秒的客户端被断开并移出 Hub。`Close` 先拒绝新连接再关闭套接字，`Join` 等待写协程与 `Serve` 的处理函数。核心不依赖 fiber，`FiberConn` 适配 `gofiber/contrib/websocket`。
- **生命周期约定**：fiber 在处理函数返回后回收 `*websocket.Conn`，之后任何读写都是数据竞争。因此 `Serve` 在处理函数返回后先 `Client.Close`（置关闭标志、移出订阅、`Conn.Close` 以截止时间打断阻塞的读写），再等待该客户端写协程退出才返回；写协程取到帧后若客户端已关闭则不再写。`FiberConn`（`NewFiberConn`）在 `Close` 后拒绝新的写入，避免写入重设已被 `Close` 置为过期的写截止时间。所有 WebSocket 处理函数（K 线、仪表盘事件、开发端）都必须经 `Hub.Serve` 持有连接，处理函数内的控制帧（Ping/Close）只能由处理函数自身协程发送。
- **主题声明**：`wshub.Topic[M]{Name, Doc}` 一次声明主题名与负载类型，线上每帧为 `{"topic":<名>,"id"?:<请求 id>,"data":<M>}`。K 线 `series`（`base.SeriesTopic`，数据为 `{series,secs,upd}`）与 `error`；仪表盘 `events`（`DashboardEvent`）；开发端 `status`、`heavyPrg`、`btPrg`。`go generate ./web/opgen` 由 `base.WsTopics()`、`dev.WsTopics()`、`live.WsTopics()` 生成 `web/ui/src/lib/ws.gen.ts`（主题联合、负载类型、`DevFrame`/`LiveFrame` 判别联合），`opgen` 测试对比已提交文件。
- **各端用法**：K 线客户端发 `{"action":"subscribe"|"unsubscribe","sid"|"symbol","market"}` 订阅 `series`；开发端所有客户端接收全部主题，发 `{"action":"status","id":…}` 得到带同一 `id` 的 `status` 帧；仪表盘事件按连接生成（订单/余额变动、周期快照），经该连接的 `Client.Send` 入队，Ping 仍直接写控制帧。

#### Web Operation 层与 OpenAPI

`web/op` 是 Web 接口的单一事实源。一个 `op.Operation[D, In, Out]{Meta, Handle(ctx, deps, In) (Out, error)}` 经 `Bind(deps)` 得到 `op.Op`，再投影到各入口：

- **元数据 `op.Meta`**：`Name`（MCP 工具名与 OpenAPI `operationId`）、`Summary`、`Method`/`Path`（REST 绑定，缺省 GET，`Path` 为空即仅 MCP）、`Level`（`Read`/`Operate`/`Trade`，研究端为 `Read`/`Run`/`Edit`，顺序相同）、`Idempotent`、`Exposure`（`ExposeLocal`/`ExposeRemote`/`ExposeGateway`，缺省本地+远程 MCP）、`Paging{Max, Default}`、`MaxBytes`（MCP 结果上限，缺省 512KB）、`NoStore`（响应带 `Cache-Control: no-store`）。
- **输入结构体 tag**：`json`（MCP 参数与请求体字段名）、`query`（GET 查询名，可与 `json` 不同，如 `from` 对 `from_ms`）、`validate`（go-playground，另有自定义 `tf` 时间周期与 `symbol` 品种；`required`/`min`/`max`/`gte`/`lte`/`oneof` 同时写入 JSON Schema）、`jsonschema`（说明文字）。交叉字段规则实现 `Validate() error`。`Paging` 要求输入有 `limit` 整型字段，超过 `Max` 返回 `invalid_argument`（字段 `limit`），为 0 时取 `Default`。
- **适配器**：`op.Fiber(router, FiberOptions{Principal, Before}, ops...)` 解码（GET/DELETE 读查询，其余严格解码 JSON 请求体，未知字段 400）、校验、检查 `Principal.Level >= Meta.Level`、调用处理函数并编码；错误由适配器自己写成统一信封，嵌入到别的 Fiber 应用也一致。`op.MCP(registry, ops...)` 以同一输入 schema 注册工具，参数走同一解码与校验路径，同一输入两个入口得到相同的 `code`/`field`/`message`；MCP 结果超过 `MaxBytes` 返回 `invalid_argument`。`op.WithAccount(ops...)` 要求主体带账户。`op.OpenAPI(DocInfo, mounts...)` 由同一批 schema 生成 OpenAPI 3.1（JSON Schema 2020-12，`$defs` 提升为 `components.schemas`，每个操作带 `x-level`、`x-idempotent`、`x-exposure`，错误引用共享 `Error` schema；`Mount.Headers` 声明如 `X-Account` 的请求头）。
- **主体 `op.Principal{User, Actor, Account, Level, Roles, Verified, IP, Origin}`**：REST 由 `FiberOptions.Principal` 解析（实盘 `requestPrincipal` 不校验账户，`accountPrincipal` 复用 `WithStatusAccount` 校验 `X-Account`），MCP 由传输层写入请求上下文（键 `op.PrincipalKey`），实盘的 `McpIdentity(ctx)` 读取同一类型。`Principal.Can(account, level)` 判断等级与账户范围。
- **统一错误模型**：`mcp.ToolError`（别名 `op.APIError`）是各入口共用的错误：`Code`（`invalid_argument`、`unauthorized`、`forbidden`、`not_found`、`conflict`、`in_progress`、`rate_limited`、`unavailable`、`internal`）、`Field`、`Reason`（HTTP 中为 `message`）、可选 `Status`。`mcp.StatusOfCode` 是 Code 到 HTTP 状态的唯一表，`mcp.CodeOfErrs` 是 `errs.Code` 到 Code 的唯一表（`CodeParamInvalid`/`CodeParamRequired`/`CodeNotSupport`/`ErrBadConfig`/`Invalid*` 为 `invalid_argument`，`CodeDataNotFound`/`CodeOrderNotFound` 为 `not_found`，`CodeRateLimit` 为 `rate_limited`，其余默认 `internal`），`mcp.CodeOfStatus` 处理 `*fiber.Error`。`op.ErrHandler`（开发端与实盘共用）输出 `{"error":{"code","field","message"}}`，`RetryAfterMS` 非零时设置 `Retry-After`；MCP 回复仍用 `{error:{code,stage,field,reason,retryable,retry_after_ms}}`，内部错误的细节只在 HTTP 保留。
- **网关暴露**：转发白名单没有手写名单。网关自己的工具注册声明 `ExposeGateway`（账户读）、`ExposeGatewayWrite`（审批请求）、`ExposeGatewayApprovalRead`（读取自己的审批，任一写授权即可）与 `ExposeGatewayOperate`（operate 级令牌可转发的写），`gateway.NewContract()` 从中得到 `AccountReads()`、`WriteActions()`、`OperateActions()`、`IsWriteAction` 等查询，配对令牌、令牌文件校验和节点 hello 都用它。机器人侧的操作在自己的 `Meta.Exposure` 声明相同标记，`LiveMCPRegistry` 启动时用 `checkGatewayContract` 比对：网关要求的读缺失或双方不一致会 panic；写工具依赖配置，可缺失但不得标记不一致。`TestGatewayContractToolsAreRegisteredAtTheRightLevel` 与 gateway 包的 `TestContractComesFromRegistrations` 检查工具已注册、读为 `Read` 级、写至少 `Operate` 级。网关 `list_orders` 的翻页与机器人一致：`source.next_cursor` 作为 `cursor` 传回。
- **TypeScript**：`go generate ./web/opgen` 由 `dev.OpMounts()` 与 `live.OpMounts()` 生成 `web/ui/src/lib/api.gen.ts`（每个 REST 操作的 `<Dev|Live><Name>Input/Output` 类型、`devOperations`/`liveOperations` 表）。REST 输入字段使用 query 名（GET）或 JSON 名（其他）。修改操作后必须重新生成，`opgen` 的测试对比已提交文件。

#### 路由鉴权审计表

默认拒绝由三层保证，新增路由无法绕过：鉴权中间件（实盘 JWT `AuthMiddleware`；开发端 `NewGuardedApp` 的 Basic Auth 或回环主机名加全局同源写检查）、`op.Fiber` 适配器（`Principal.Level >= Meta.Level`，且 `FiberOptions.Principal` 为 nil 时只允许 `Read` 级操作，否则挂载时 panic）、账户归属（`WrapAccount`、`AccountPrincipal`：`X-Account` 必须在登录的 `acc_roles` 内且为本机器人服务的账户）。流式回复（报告页、文件下载）实现 `op.Reply`（`op.Stream`、`op.Document`），由适配器在解码、校验与等级检查通过后写出，因此与 JSON 路由同样受保护。

实盘 `/api` 路由（`web/live/route_audit_test.go` 的 `liveRouteTable` 是权威清单，`TestLiveRoutesAreClassified` 要求每条已注册路由都有分级，`TestLiveRoutesRefuseUnauthenticatedForeignAndUnderprivileged` 逐路由断言）：

| 分级 | 路由 | 等级 / 账户检查 | 断言 |
| --- | --- | --- | --- |
| public | `GET /ping`、`/auth_options`、`/captcha_challenge`；`POST /login`、`/strat_call`、`/connect/exchange` | 无登录；路由自己验凭据（用户名密码加登录锁定与验证码、API 密码加 `strat_call` 限流与写角色、一次性配对码） | 不得返回 401 |
| user | `/kline/*`（`all_inds`、`calc_ind`、`csv/list`、`csv/data`、`data_sources`、`hist`、`order_excursion`、`series`、`symbols`）、`/ws/ohlcv`、`/bot/version`、`/bot/connect/tokens`、`/bot/connect/revoke` | 需要登录，不绑定账户（行情数据；令牌只列出/撤销当前用户自己创建的）。`api_server.allow_unauthenticated_chart_api` 打开时仅 `/kline/*` 与 `/ws/ohlcv` 免登录 | 无令牌或未知用户 401 |
| user-write | `POST /kline/csv/upload` | 登录且需要任一账户的 `operate`/`trade`/`admin` 角色（`requireAnyWriteRole`）；即使图表读取免登录，上传仍需登录 | 只读角色 403（`TestLiveCSVUploadNeedsWriteRole`） |
| account | 全部 `GET /bot/*`（余额、订单、统计、收益、日志、配置、审批/脚本只读、`ws` 等）、`GET /inspect_result?account=`、`POST /bot/agent/model_test` | 登录且 `X-Account`（`inspect_result` 用查询 `account`）在 `acc_roles` 内、属于本机器人；读类操作 `Level: Read`，仪表盘主体等级为最高 | 无令牌 401、无授权账户 403、缺 `X-Account` 为 4xx |
| account-write | `calc_profits`、`close_exg_pos`、`delay_entry`、`exit_order`、`force_enter`、`set_entry_pause`、`set_job_enabled`、`set_job_params`（`trade`）；`refresh_wallet`、`start_trade_download`（`operate`）；`open_gate`（`operate` 或 `trade`） | `AccountWriteOp`：要求该角色或 `admin`，在解码输入之前检查 | 只读角色 403（含无授权账户 403） |
| account-self | `kill_switch`、`order_halt`、`config_edit_preview/apply`、`approval/{approve,reject,verify}`、`script_approvals/*`、`script_preauth*`、`settings_notifications_test`、`connect/code`、`agent/chat`、`agent/ui_result`、`/mcp` | 账户归属由适配器检查；角色在处理函数内判定（管理员加密码、写角色，或 MCP 令牌等级与 Agent 的 MCP 等级封顶），各自的专项测试（`approval_api_test`、`script_preauth_api_test`、`order_halt_api_test`、`config_edit_test`、`connect_api_test`、`agent_api_test`、`mcp_*_test`）覆盖角色拒绝 | 无令牌 401、无授权账户 403 |

开发 `/api/dev` 路由只有一个信任等级（机器所有者）：每个请求先过 `NewGuardedApp`（设置密码时全部要 Basic Auth，无密码时仅回环主机名；写请求与 WebSocket 升级强制同源），再由 `op.Fiber` 以 `base.OwnerPrincipal`解析。`web/dev/route_audit_test.go` 遍历 `RegAPI` 注册的全部路由：无凭据或错误用户 401，带正确凭据的跨来源或 `Sec-Fetch-Site: cross-site` 写请求 403，无密码时非回环主机名 403。CSV 上传（multipart）、WebSocket 升级、`strat_call`（自由 JSON 体）与 Agent SSE 对话是仍手写的路由，均在上表或同源守卫之内。

#### 实盘审批包

`web/approval` 承载实盘审批领域，不导入 fiber 和 `web/live`，包内无可变全局：`Store`（`live-approvals.sqlite` 账本：`Create`/`Get`/`GetByKey`/`List`/`Transition`/`Reconcile`/`Verify`/`Unresolved`/`DailyUsage`/`WindowUsage`/`PausedApproval`，`List` 以账本行号为键集游标，`MaxListLimit=50`）、策略函数（`Violation`、`ActionLevel`、`Fingerprint`、`TargetWithin`、`PreviewWithin`、`ReasonCode`）、进程间派发守卫文件锁和 `Service`。`Service` 由 `approval.New(Options, Ports)` 创建，`Ports` 由宿主（`safeguard.approvalPorts`）提供运行时服务：远程命令服务子集 `Remote`、用户表与 MCP 等级、未平仓订单及其锁、行情价、时钟、默认账户、`DryRun`/`CoreReady` 与熔断触发。`Service` 提供 `Request`（建立审批申请，幂等键去重）、`Decide`（批准并异步派发或拒绝；管理员密码经宿主传入的 `authenticate` 回调校验）、`Verify`、`Lookup`、`ReadPreview`、`CurrentCheck`、`ReconcileAll`/`StartReconciliation`、`View`/`Detail`/`Rules`（类型化视图 `View`、`RulesView`）。错误统一为 `mcp.ToolError`：未找到 `not_found`、状态冲突 `conflict`、额度 `rate_limited`、熔断与 `principal_paused` 为 `forbidden` 加状态 423。`web/live/safeguard` 只保留适配：`approval_ops.go`（REST 与 MCP 操作）、`approval.go`（审批服务初始化与 `approvalPorts`）、`killswitch_api.go`（熔断状态文件绑定与熔断 REST 操作）。审批列表和脚本审批列表是 `{cursor, limit}` → `{items, next_cursor}` 游标分页；仪表盘 `dash/approvals.ts` 的 `refreshApprovals` 与脚本页的 `loadApprovals` 经 `lib/dash/paging.ts` 的 `loadAllPages` 沿 `next_cursor` 逐页读取（页数预算 20，超出时 `next_cursor` 保留，审批页的「加载更多」调用 `loadMoreApprovals` 继续），重复游标或后续页失败时保留已读条目。写工具（`set_trading_switch`、`close_order`、`close_all_orders`、`force_enter`、`set_job_params`、`set_job_enabled`）与 `get_operation`、`list_operations` 是 `Safeguard.WriteOps` 中的 MCP 专用操作，`Exposure` 声明 `ExposeGatewayWrite`；`list_operations` 使用 `{cursor, limit}` → `{items, next_cursor}`。仪表盘决定类路由等级为 `Read`，管理员身份、密码重验、申请人不得自批均在处理函数内判定。


**统一游标分页**：所有列表操作声明 `Meta.Paging{Max, Default}`，输入内嵌 `op.PageIn{cursor, limit}`，输出为 `op.Page[T]{items, next_cursor}`（可再带 `total` 等字段）。游标是不透明字符串；位置游标由 `op.IntCursor`（十进制偏移或 ID 的 base64url）生成，`op.ParseIntCursor` 解码，`op.NewPage` 按 `limit+1` 探测下一页。MCP 适配器把 `next_cursor` 复制到结果的 `source.next_cursor`。已按此分页的开发端操作：`symbols`（≤ 5000）、`symbol_gaps`（≤ 1000）、`series_ranges`/`get_data_coverage`（≤ 500）、`data_audit_reports`（≤ 512）、`factor_research/artifact`（≤ 25）。

**开发 Web 包布局（`web/dev/`）**：`common.Core` 是全部领域共用的服务（数据运行时 `Data`、路径、SQLite 注册表、调度器 `Sched`、状态与 WebSocket 广播、报告服务、`McpWrites` 幂等、构建/维护准入 `Admit`/`ClaimMaintenance`、任务中心查询、`Bind`/`ReadMeta`/`WriteMeta` 操作辅助与 MCP 任务视图辅助）；领域包各有 `Handlers{*common.Core, 同级依赖}`，依赖方向为 `common ← data ← editor`、`common ← backtest ← research ← deploy`、`tasks` 读 `data`/`editor`。`data`：品种/序列/诊断/下载与维护工具/命令面板与 MCP K 线数据工具；`editor`：策略编辑、构建、脚本运行与 MCP 脚本工具；`backtest`：回测提交、调度器、报告与 artifact、对比与复现、MCP 回测工具与任务状态；`research`：优化、草稿、研究工作流与因子研究；`tasks`：统一任务中心；`deploy`：托管模拟盘、部署包、配置向导、连接令牌。回测任务视图由 `backtest.New` 安装到 `Core.LoadTaskView`，`data` 的下载工具经它渲染任务状态（避免 `data → backtest` 依赖）。MCP 提示词是各包 `prompts/*.md` 的嵌入文件，经 `mcp.RegisterPromptFile` 注册。根包 `dev` 提供 `RegAPI`、`MCPRegistry`、`OpMounts` 汇总与对外别名（`BacktestInspection` 等）。`web/dev` 全树非测试代码 ≤5000 行（当前约 4000，每包 ≤1000，`TestWebAdapterPackagesStaySmall`）：回测报告/文件/artifact 操作表在 `workspace/btops`，错误映射、操作元数据辅助、MCP 参数/幂等/资源/提示词、命令行与 MCP 监听在 `workspace/devapi`，开发端 WebSocket 在 `workspace/devws`，诊断守卫在 `workspace/httpguard`；这些包不依赖 `web/dev`，`dev/common.Core` 与各领域 `Handlers` 只做依赖装配与单行委托。所有 dev 路由经 `op.Fiber` 且以 `base.OwnerPrincipal` 解析主体（`op.Fiber` 对未给 `Principal` 的 >Read 操作在挂载时 panic）。

**工作区包（`web/workspace/`）**：与 HTTP/MCP 无关、依赖显式传入的业务包。`workspace/deploy` 是托管模拟盘部署（`Manager` 运行器：子进程、私有配置/资产/日志/租约、运行记录与恢复；`Paper` 服务：预览配置生成与检查、预览存储、启动/停止、转实盘配置差异）；`workspace/setup` 是工作区配置（YAML 节点编辑、多层配置草稿与表单字段、连接探测、首检状态）；`workspace/pkg` 是实盘部署包构建（配置脱敏生成、zip 组装、后台构建任务）；`workspace/deploy.LocalRequest` 判断部署路由请求（仅回环、同源、写请求仅小 JSON；`Allow()` 返回拒绝状态码，只读取适配层传入的请求事实）、`Summary` 是 Agent 可见的运行视图；`web/connect.Service.TokenVerifier`/`WithExchange` 给 MCP HTTP 监听接入研究 API 密钥与配对兑换；`workspace/fail` 是各包共用的无传输层错误（状态、消息、字段）；`workspace/editor` 是策略工程的文件侧（`Project`：工程根、`ParsePath` 把 `$`/`@` 与相对路径限定在工程或数据目录并排除私有目录、`ReadText`/`WriteText` 带修订摘要的文本读写、`FileOp` 文件操作与符号链接/私有目录守卫、`Tree` 文件树、`SourcePath` 把 MCP 工具路径限定在工程内并解析符号链接、`GoBuild` 交叉编译、`NewStrategy` 与 `WriteAgentScaffold` 策略模板和 Agent 脚手架；失败为带 HTTP 状态的 `*editor.Error`，`mcp.Classify` 按其 `HTTPStatus()` 归类；路径包含判断复用 `workspace/task.PathWithin`）；`workspace/runcfg` 把一次 Web 回测请求的配置输入快照到私有临时目录（`Prepare`，高级路径按原文件基准改写为绝对路径）并校验时序回测必填项（`ValidateTimeSeries`）；`workspace/strategy`（`Describe`）读取已注册策略的参数声明；`workspace/symbols` 读取已存储品种的视图（`ReadDetail` 覆盖区间与复权因子、`ReadGaps` 缺口、`ReadBars` OHLCV 行、`Connect` 绑定品种目录的存储会话）。`web/dev` 只做路由、鉴权与错误映射。
已迁移为操作的路由：`/api/kline` 的 `hist`、`symbols`、`data_sources`、`series`、`all_inds`、`calc_ind`；开发端 `symbol_info`、`symbol_gaps`、`symbol_data`、`strategy_catalog`、`series_ranges`、`palette`、`script/{list,history,runs,get,run,confirm_preview,activate,rollback,disable}`、`data_source_capabilities`、`data_series_diagnostics`、`connect/{code,tokens,revoke}`；实盘 `/api/bot` 的 `version`、`risk_summary`、`palette`、`script/{list,history,runs,get}`、`agent/order`、`kline/{data_sources,series}`、`connect/{code,tokens,revoke}` 与公开的 `/api/connect/exchange`。开发端回测域（`web/dev/backtest/ops_bt*.go`、`web/dev/research/ops_optimize.go`、`web/dev/tasks/ops_tasks.go`）已全部迁移为操作：`bt_tasks`、`bt_options`、`bt_detail`、`bt_orders`、`bt_order_summary`、`bt_config`、`bt_strat_tree`、`bt_strat_text`、`bt_order_lifecycle`、`bt_logs`、`bt_signals`、`logs`、`update_note`、`del_bt_reports`、`backtest_preflight`、`run_backtest`、`backtest_snapshot`、`cancel_backtest`、`rerun_backtest`、`run_backtest_grid`、`backtest_batch`、`compare_metrics`、`compare_backtest_results`、`bt_benchmark`、`bt_research_curve`、`bt_factor_timeline`、`bt_data_draft`、`bt_optimize_draft`、`opt_*`、`run_optimize`、`cancel_optimize`、`download_task` 与任务中心。仅界面使用的路由声明 `NoMCP`，同名 MCP 工具（`list_backtests`、`get_backtest_summary` 等）经 `op.RegisterTool`/`op.Tool` 注册为只含 MCP 的操作，沿用 `mcp.Source` 报告任务与游标。流式响应返回 `op.Reply`：`bt_html` 与 `compare_assets` 返回供界面按 URL 嵌入框架的 HTML 页，`download` 返回二进制附件（`btops.Host.FileOps`，经 `Handlers.ReportFileOps` 挂载），文件仅经 `Layout.OpenReportFile`/`OpenWorkspaceFile` 读取（拒绝链接与非常规文件）。
- **回测分页游标**：`bt_orders`（同时是只读 MCP 工具 `get_backtest_orders`；游标是排序后行的偏移，回包另有 `total`，页码表格用 `offsetCursor((page-1)*limit)` 跳页，`limit` 上限 1000）与 `bt_signals`（游标是信号文件字节偏移）同样使用 `op.PageIn`/`op.Page`。`bt_factor_timeline`、`get_backtest_factor_timeline` 与 `get_backtest_order_lifecycle` 使用决策或事件偏移游标；`get_optimize_trials`（REST `opt_trials`）的试验与滚动窗口两个列表共用一个复合游标（base64url 的 `{t,w}`）和同一个 `limit`（≤ 500，默认 100），任一列表未读完即返回 `next_cursor`。`search_backtest_logs` 的 `limit` 是每页扫描的字节窗口（≤ 32768，默认 8192）。
- **响应约定**：操作返回裸输出对象，纯写入返回 `{ok:true}`（`op.Ack`）；前端经 `withData`（`web/ui/src/lib/netio.ts`）把裸对象读成 `data`。
- **`op.Tool`**：MCP 专用工具的过渡写法，保持 `mcp.Register` 签名，输入 schema、严格解码与权限由操作层提供，结果原样传递；新接口应写成带 `In`/`Out` 结构体的 `op.Operation`。
- **`web/workspace`**：不依赖 Fiber 与 `web/dev` 的业务子包。错误词汇见下方 `workspace/fail`。`workspace/report` 含回测日志分页与回放时刻识别（`ReadLogPage`、`ReplayTime`）和日志子串搜索 `SearchLog`，同时是回测报告读取器：`Layout`（任务路径与报告目录解析、`os.Root` 受限文件读取）、`Service`（经 `Deps` 注入任务查询、数据源与品种视图：列表、详情、订单分页与汇总、配置与策略快照、对比、权益曲线、HTML 页与合并资产页）、统一报告 `run.json`（`Unified`）与因子时间线、订单生命周期、信号、日志、卡片曲线，以及网格展开（`ExpandGrid`/`GridYAML`/`GridLimit`）与批次标记（`BatchInfo`）；`Layout` 的路径解析转调 `workspace/task` 的报告路径约束；读取器返回 `ErrNotFound`/`ErrCancelled`/`ErrUnavailable`/`ErrConflict`/`ErrUnprocessable`/`*ArgError`，由 `common.ReportErr` 映射为 404/409/503/409/422/400；`Delete`/`TaskOptions`/`DisplayLocation` 负责报告删除、任务筛选项与显示时区；`Layout.Determinism` 比对两个已完成回测的报告目录。`workspace/artifact` 含回测 artifact 的全部业务：`Store`（显式 `Deps`：数据库连接、输出目录、任务目录解析、配置装载、幂等凭据 `Ticket`、调度通知）负责 `SubmitBatch`（批量与参数网格，单事务写入全部任务行与幂等回执后才通知调度）、`Rerun`（按已保存配置重跑）、`ReadBatch`，以及受 `os.Root` 约束并拒绝符号链接的读取器（`ReadConfig`、`ConfigSnapshot` 脱敏、`ReportSnapshot`、`OrderEvents`、`OpenFactorEvents`、`FactorTimeline`）；参数网格与统一报告复用 `workspace/report`；`ValidateConfigs`/`ValidateRuns` 校验内联 YAML；错误为带 `Kind` 的 `*artifact.Error`，由 `web/dev` 映射为 `APIError`。`workspace/setup` 的表单字段类型来自配置键的 struct tag（`config.LookupField`）。回测调度、优化派发、执行租约与启动恢复见下列 `task`、`task/sched`、`optimize`、`scriptrun` 条目。
  - `workspace/task`：任务状态生命周期（`StatusCancelled`、`StatusInterrupted`、`Lifecycle`）、模式常量（`ModeBacktest` 等、`CenterMode`）、日志脱敏与读取（`SafeText`、`LogTail`、`ReadLog`、`ResearchLog`、`RecordFailureLog`）、失败摘要；任务参数（`BacktestArgs`、`RerunArgs`、`OptimizeArgs`、`OptimizeRunArgs`，一律 `--flag` 形式；`workspace/report.BacktestArgs` 只在其上追加因子引擎的 `/run` 输出目录，不另建拼装逻辑）与旧行迁移（`NormalizeArgs`、`MigrateLegacyArgs`，幂等）；报告路径约束（`ResolveReportRoot`、`BaseDir`、`ReportDirs`、`PathWithin`）；报告发现与回写（`CollectResults`、`CollectTask`、`CollectSeparate`）；任务状态触发器与读取（`EnsureStatusLog`、`LoadStatus`、`WaitStatus`）；任务中心列表（`ListCenter`、`Row`）；幂等提交键存储（`Submission`）；构建任务记录与产物校验（`BuildInfo`）；数据维护任务详情（`Maintenance`、`MaintenanceFailure`）。
  - `workspace/task/sched`：回测调度器（`Scheduler`：队列、最多 3 个并发回测、进度节流写库、结果收集、取消与强杀宽限 `CancelGrace`；`Executor` 接口承载进程内执行，`Deps.Executor` 为空时每个回测一个子进程，执行器返回 `ErrNotInProcess` 时回退到子进程）、优化派发与启动（`StartOptimize`、`EnqueueOptimize`、`OptimizeLaunch`）、执行租约（`Lease`，数据目录 `.dev-task-executions` 下的 flock/句柄继承文件锁，跨平台）与启动恢复（`Recover`：先迁移旧参数，再把执行者已不存在的 running 行标为 interrupted，仍被子进程持锁的行后台复查）。另含回测提交（`SubmitBacktest`：快照内联配置、按配置哈希分配输出目录、`backup` 归档旧报告、单事务写行与幂等回执后入队；`SubmitReruns`：批量/重跑单事务写入）与数据维护运行（`TrackMaintenance`/`MaintenanceRun`：下载/导入任务的阶段、进度、记录数与终态写库，`CancelMaintenance`/`CanCancelMaintenance`）。失败以 `*Fault`（`ErrNotFound`/`ErrConflict`/`ErrInvalid`/`ErrBusy`/`ErrUnavailable`）返回，由适配层映射状态码。`Deps` 含上下文、WaitGroup、任务库连接、日志、目录、配置快照与装载函数（`PrepareConfigs`/`LoadSpec`）、进度推送、报告读取器与 info 装饰函数。
  - `workspace/optimize`：优化请求校验为启动计划（`PrepareLaunch`）、试验与窗口结果读取（`ReadResults`、`ReadDetail`）；只经 `opt` 的公开 API。
  - `workspace/scriptrun`：脚本运行任务：`Runner`（`Submit` 幂等入队与异步执行、`Status`、`Cancel`、`Result`、`CanCancel`）与落盘结果分页（`WriteResult`、`ReadPage`、`ViewOf`）。
- **`workspace/data`**（包名 `data`，导入时别名 `wdata`）：存储数据服务，依赖显式传入的 `*data.RuntimeDeps`。`AuditReader`（数据审计报告的目录、大小与并发上限）、`SourceCapabilities`/`SeriesDiagnostics`（数据源能力与单序列 schema、覆盖、值）、`PreviewDerived`（派生序列声明的编译与绑定预览）、`PlanDownload` 与 `DownloadAvailable` 等下载规则、`SeriesInfo`/`SeriesSchema`/`QuerySeries`（MCP 序列读取，分页游标为末行时间）、`Palette`（命令面板检索）、`CheckTool`/`ToolPlan`/`ToolProgress`/`ToolFolder`（数据工具参数校验、计划文本、进度阶段、数据目录内的导出导入文件夹）、`AuditReader.ListFrom`/`ReadReport`/`AuditFailure`（审计报告分页与状态映射）、`PreviewDerivedFields`。`web/dev/data/ops_diag.go` 把它们挂成操作并映射错误（`common.WsBind` 统一把工作区错误映射为 API 错误），任务表与调度（`StartTool` 的任务登记、`submitSeriesDownload`）留在 `web/dev/data`。
- **`workspace/research`**：因子与研究服务。`ValidateExpression`/`EditDraft`/`EditParams`（因子表达式校验与 YAML 草稿编辑，只返回文本）、`FactorJobs`（因子研究子进程任务：一次一个、32 个任务目录上限、结果分页，依赖 `FactorDeps` 注入数据目录、后台工作登记与进程组配置）、`Space`/`WithRun`/`SelectProtocol`（研究 run 目录边界、工作区校验与协议选择）、`Workflow`（研究 MCP 工具的参数类型 `RunArgs`/`InitArgs`/`StageArgs`/… 与 `Init`/`Stage`/`Advance`/`Audit` 等流程；`Backtests` 把服务端回测任务适配为研究后端）、`DraftSecrets`/`RedactOptimize`/`RestoreOptimize`/`Evidence`/`DraftConfigPaths`/`DraftSource`（回测与优化草稿的凭据脱敏、占位符还原与来源标识；还原只接受同源请求，缓存一小时、最多 64 项）、`ParamsArgs.Check`/`CheckJobID`（因子参数与任务 ID 校验）、`BarSource`（审计用执行 K 线）、`OptimizeDraft`/`DataDraft`/`TrialDraft`（回测与优化草稿的 YAML 变换）、`BacktestCoverage`/`CoverageGaps`、`Benchmark`/`HoldBenchmark`、`WithRuntime`（研究运行元数据；配置与输入指纹使用 `workspace/report` 的 `ConfigFingerprint`/`InputFingerprint`）。
- **`workspace/fail`**：工作区服务的单一错误词汇：`*fail.Error` 带 `Kind`（invalid/not_found/unavailable/conflict/busy/forbidden/failed）、`Stage`、`Field`、`Reason`，可带显式 HTTP 状态（`New`/`WithStatus`）与表单字段原因（`WithFields`）。`web/dev/common.WorkspaceError` 是唯一映射：有显式状态按状态（REST 保留状态、表单字段进 `details`），否则按 `Kind` 映射为 `mcp.ToolError`；其余包不引入 Fiber 或 MCP。
- **数据与研究 MCP 工具**：`get_series_schema`、`query_series`（`Paging` ≤ 998，超出报 `invalid_argument`）、`submit_data_download`、`run_data_maintenance`、全部 `research_*` 与 `get_strategy_research_guide` 都是带 `validate` 标签与类型化输出的 `op.Operation`（`web/dev/data/mcp_data*.go`、`web/dev/research/mcp_research_tasks.go`、`web/workspace/devapi/resources.go`）。`research_*` 经 `runOp` 打开并关闭 run，run 目录按 `Space.RunPath` 限定在项目上级目录或 `--research-root` 下。
开发端仍手写的 Fiber 路由，都经与操作路由相同的鉴权（`base.BasicAuth`/`base.LoopbackOnly`）与 `base.SameOriginWrites` 同源中间件，各自原因：`/ws` 与 `/api/ws`（WebSocket）、`/api/kline` 的 CSV 上传（multipart）、Agent 对话（`agent.Server.Mount`，SSE 流式，另挂 `devapi.AgentLocalGuard` 做回环与来源检查）。`bt_html`、`download`、`compare_assets`、`task_artifact` 与部署包下载返回 `op.Reply`，仍是操作。MCP HTTP 与 stdio 传输由 `web/mcp` 提供。
实盘端已迁移的路由（与 MCP 工具同一定义）：`/api/kline/*` 同上；实盘 `/api/bot` 的 `version`、`risk_summary`、`palette`、`script/{list,history,runs,get}`、`agent/order`、`kline/{data_sources,series}`、`connect/{code,tokens,revoke}`、账户读写（`bot_info`、`balance`、`account_snapshot`、`stg_jobs`、`today_num`、`statistics`、`task_pairs`、`group_sta`、`performance`、`equity_curve`、`orders`、`exchange_orders`、`exchange_positions`、`incomes`、`close_preview`、`trade_summary`、`exec_status`、`hub_diagnostics`、`lifecycle`、`exs_map`、`private_exchange_data`、`order_detail`、`order_lifecycle`、`factor_state`、`remote_audit`、`log`、`ops`、`order_halt`、`kill_switch`（`get_kill_switch_status`/`update_kill_switch`）、`force_enter`、`set_job_params`、`set_job_enabled`、`set_entry_pause`（`remote_*`，管理员角色，先于输入解码判定）、`config`（YAML 文本为 `{yaml}`）、`config_edit*`、`settings_notifications*`、`refresh_wallet`、`calc_profits`、`exit_order`、`close_exg_pos`、`delay_entry`、`start_trade_download`、`trade_download`）与公开的 `/api/connect/exchange`、`/api/ping`、`/api/auth_options`、`/api/captcha_challenge`、`/api/login`（`Access.PublicOps`，经 `RequestPrincipal`，限速错误携带 `Retry-After`，应答 `Cache-Control: no-store`）及 `/api/inspect_result`（`get_inspect_report`，查询串 `account` 决定账户，Agent 的 `get_inspect_result` 只报告发现代码与计数）；仅 MCP 的操作（无路径）有 `get_config`、`query_series`、`get_kill_switch`、`trip_kill_switch`、`get_inspect_result`。`Meta.NoStore` 的路由在成功与失败应答上都带 `Cache-Control: no-store`。写路由不接受查询串，带请求体时声明的 `Content-Type` 必须是 JSON（415），`Principal.IdempotencyKey` 承载 `Idempotency-Key` 头。实盘端仍手写的路由及原因：`POST /api/strat_call`（请求体是策略自定义的自由 JSON，经 `OnPostApi` 回调，自带限速与令牌校验）、`/api/bot/ws` 与 `/api/ws` 的 WebSocket、`/api/mcp`（MCP HTTP 传输，`mcpTokenAuth` 先认 API 密钥再回落 JWT）、网关读取与网关链路（协议端点）、Agent 对话（SSE 流）、`openapi.json`（返回预生成文档，经账户状态鉴权）；它们与操作路由共用 JWT 鉴权和账户检查。

| 获取文档 | 鉴权 | 内容 |
| --- | --- | --- |
| `/api/dev/openapi.json` | 继承开发 WebUI 的 Basic Auth。启用 `--password` 时用户名为 `banbot`。未配置密码时限本机回环监听。 | `/api/dev/*` 与 `/api/kline/*` 的全部已迁移操作 |
| `/api/bot/openapi.json` | `X-Authorization: Bearer <JWT>`、用户 IP 规则和 `X-Account`。账户须在用户角色内，并符合当前机器人账户绑定。 | `/api/bot/*`、`/api/bot/kline/*`、`/api/kline/*` 与 `/api/connect/exchange` 的全部已迁移操作；账户相关操作声明必填的 `X-Account` 请求头，`version` 只校验 JWT 和 IP |

文档为 OpenAPI 3.1.0，`info.version` 与 BanBot 发行版本独立（当前 `2.0.0`）。文档在服务启动时由已挂载的操作生成，路由与文档不会漂移；测试核对每个带路径的操作都在文档中、文档中的路由都已挂载，并用输出 schema 校验真实响应。

- `GET /api/bot/palette?q=` 校验 JWT、`X-Account` 和节点账户边界，从该账户的主策略任务快照查找策略任务及其标的，并返回该账户的入口。单次最多 24 条。响应带 `Cache-Control: no-store`，同时返回日志、配置、流水和工具的页面能力标记。模拟实盘与需要 Hub 私有凭据的节点隐藏流水及工具入口。

### 4.8 通知
1. 业务调用注入的 `notify.Notifier.Notify`（`RuntimeDeps.Notifications`，实现为 `channel.Session`，首次调用惰性 `Start`）：用 `webhook[type]` 模板渲染 payload（`FormatWithMap`），写入 `name`。
2. 每个渠道的 `WebHook.Send`（`webhook.go`）按过滤条件入队；`doSend`按 `min_intv_secs`/`retry_delay` 节流，失败消息保留重试。
3. Telegram 有两种模式：仪表盘模式（`initDashBot`，`telegram.go`，通过 banconn 中转 `telegram_cmd`）与自建 bot 模式（`initCustomTgBot`）。
4. 异常日志：`ExcNotify`（`exc_notify.go`）作为 zap core 挂接，按调用位置聚合后由会话聚合器延迟发送。
5. Telegram 和异常通知的时间使用通知会话的展示时区。回测文字报告和订单导出使用运行时展示时区，供资产合并读取的无偏移图表标签按 UTC 编码。
6. `GET /api/bot/settings_notifications` 校验 JWT 和机器人账户范围，返回当前账户可见的通知渠道编号、类型、作用范围、启用状态及测试权限。编号对应当前启动配置中的列表位置。账户管理员可用 `POST /api/bot/settings_notifications_test` 发起一批测试。请求只接受 JSON `idempotency_key`，由 `RemoteCommandService` 进行进程内去重、限频和审计。响应禁止缓存。
7. 测试入口按当前账户的渠道白名单和覆盖配置选择目的地，直接测试邮件、企业微信和自建 Telegram Bot，独立于异步通知队列及事件过滤。它逐渠道报告 `sent`、`failed` 或 `skipped` 及脱敏原因。禁用渠道、未知渠道和无法验证接收结果的 Telegram 官方中转均跳过。成功表示服务商接受，超时后投递状态可能未知。实盘 MCP 工具清单仅提供既有操作。

### 4.9 前端静态资源
`ServeStaticAt`（`web/ui/run.go`）：`uidist/index.html` 不存在或 `version.txt` 与 `core.UIVersion` 不一致时，调用 `downNewUI`下载 `releases/download/{UIVersion}/dist.zip`（简体中文环境优先 Gitee），解压到 `uidist`。

前端页面结构、主题与外壳、导航分组、数值与时间格式、命令面板、K 线图与各页行为约定见 [web/ui/README.md](../../web/ui/README.md)。与后端契约相关的约束：

- 机器人连接信息保存在 localStorage 的 `dash` 键（`BotTicket`：地址、用户名、token、账户、`needs_login`），不保存密码；token 失效（账户请求返回 401）时标记 `needs_login`，程序不会用保存的凭证后台自动重登。登录前读 `GET /api/auth_options`，按 `captcha`（`none|pow|turnstile`）渲染验证码，登录体带 `pow_token` 或 `turnstile_token`；内置 PoW 在浏览器内求解（`src/lib/dash/pow.ts`），token 在 salt 的 `expires` 前 10 秒作废并重新出题。
- 部署包导出对话框（`ExportPackage.svelte`）：创建响应里的访问密钥只留在内存，不写 localStorage、URL 或日志；每 1.5 秒轮询 `deploy_package_status`。
- `/dash/board`：资金与持仓面板读 `GET /account_snapshot`，快照不可读时退回 `/balance`；运行告警取自 `exec_status` 的 `settlement`/`order_halt`/`roll_failures`；权益曲线读 `GET /equity_curve`（选择按账户存 localStorage `banbot-dash-curve:<账户 id>`，404/405 视为旧版机器人）。
- AI 安全面板 `/dash/ai/safety` 经 `kill_switch`、`approvals`、`script_approvals`、`script_preauth*` 操作；状态由 `src/lib/dash/ai-safety.ts` 每 20 秒轮询（页面不可见时暂停）。
- 命令面板的动态结果来自开发端 `GET /api/dev/palette` 与实盘 `GET /api/bot/palette`；切换节点、账户或令牌会清除仪表盘面板状态。


- 开发端 `/setting` 默认显示配置表单，通过 `/api/dev/setup/config` 加载字段及摘要，显示配置来源、保存值、运行值和生效时机。保存只提交变更与摘要。切换账户保留非账户普通字段草稿并清除凭据输入。新账户默认禁止交易。API 密钥的替换针对所选交易所的生产环境配置。尚无运行策略且当前二进制已经注册时序策略时，表单可添加一条首个回测策略，并在没有模拟钱包配置时设置起始余额。
- 密码字段仅在明确替换时可输入。设置模式下，回测开始日期提示新数据目录需要填写 `time_start`，例如 `20260101`。`time_end` 可选。高级 YAML 通过 `/api/dev/setup/yaml` 读取及提交 `local` 或 `base` 文件，使用摘要检测并发修改。设置页面使用开发端认证，凭据以掩码或环境变量引用展示。


开发端数据诊断页 `/data/diagnostics` 使用 `GET /api/dev/data_derived_diagnostics` 预览派生表达式或 JSON 声明，展示声明与流标识、来源腿和字段、对齐规则及预热根数。依赖 Go 策略回调的声明可使用已编译策略的 `internal inspect-data-plan`。

`/data` 的数据源目录显示历史可见性与下载能力，覆盖摘要可携带标的、周期和区间跳到 `/data/series`。序列页可单独读取 schema，也可按 SID 检查区间并查看原值。成功提交下载后显示可重新打开的任务链接。窄屏表格在各自容器内滚动。

序列查询结果可在浏览器下载 CSV，时序数据页的导出标签页和命令面板的「导出时序数据」打开 `/data/series?view=export`。导出读取已返回的至多 1,000 行及所选字段，沿用 `data_series_diagnostics` 的工作区访问边界。固定列 `time_ms,end_ms,closed` 后按投影顺序追加 `values.<字段>`。单元格用 JSON 字面值表达数值、字符串、布尔、对象和 `null`，保留大整数十进制文本，未提供的字段留空。

`/data/diagnostics/audit` 使用 `GET /api/dev/data_audit_reports` 按暂存归档文件名或证据时间窗筛选报告。`?id=<报告ID>` 使用 `GET /api/dev/data_audit_report` 打开已有刷新审核或资金费报告，展示计数、来源和 JSON 证据。时间筛选使用界面显示时区。运维人员将 CLI 的 JSON 输出保存至实例数据目录 `audit-reports/<ID>.json`，该目录下的报告共享给有权访问该开发端实例的用户。接口省略原始暂存路径与资金费账户标识。读取上限为每份 4 MiB，单次目录扫描最多 512 个条目与 32 MiB 文件内容。

### 开发端 MCP

`banbot mcp` 通过 stdio 复用开发 Web 的运行时装配，协议消息走 stdout，诊断走 stderr。`banbot web` 默认在独立的 `net/http` 监听器提供 Streamable HTTP `/api/mcp`，默认地址为 `127.0.0.1:8001`。使用 `--mcp-port` 可改端口，`--mcp=false` 关闭。默认端口被占用时仅告警并继续启动 Web，显式指定 `--mcp` 或 `--mcp-port` 时占用则启动失败。设置 `web --password` 时，MCP 的每个请求使用同一组 Basic Auth 凭据，用户名为 `banbot`。

stdio 初始化需要可用的研究配置和运行时。无效配置或无法装配运行时会终止启动并返回脱敏错误。仅开发 Web 提供配置恢复模式。

`mcp config --client` 输出 Claude Code、Claude Desktop、Cursor 的 JSON 或 Codex TOML。配置使用绝对二进制、项目、数据和可选 YAML 路径。安装和卸载只有显式指定 `--apply` 才写入，单独指定 `--dry-run=false` 仍预览。Claude Code 写项目 `.mcp.json`，其它客户端写用户配置。安装只编辑带归属标记的 `banbot` 条目，保留其它条目，写入前保存原文件备份。Codex 的管理区块之外保留原文本。配置根目录、客户端子目录和目标文件拒绝符号链接，目标须为普通文件。已存在的非管理同名条目及无法合并的配置返回错误。生成内容只有启动参数与管理标记。

生成的 stdio 配置默认启用 `--read-only`。该模式的工具集由注册表声明派生（`Registry.ReadOnly()`：等级为 `read` 且对本地传输暴露）；不启动研究调度器，并在注册时移除提交、下载、取消、源码写入和构建工具。`--allow-research-run` 生成现有研究任务模式的配置，仍关闭源码写入和构建。`--project-dir` 显式设置策略项目目录。手动调用原 stdio 命令仍沿用原权限。诊断启动指定策略二进制，检查目录、协议、工具清单和策略注册，可用 `--strategy` 检查注册名。研究模式的诊断允许等级不高于 `run` 的研究工具（`mcpResearchProfileTool` 按注册表等级判定）；工具是否只读先看服务端声明的 `readOnlyHint`，缺失时按研究注册表中同名工具的等级。诊断省略子进程日志及工具错误正文。

#### 外部策略研究支持包

`research/` 内嵌 [strategy-research](../../research/strategy-research/SKILL.md)、参考、可选分析工具及工作区模板。`banbot research init SOURCE RUN_DIR --config YAML --markets JSON --protocol PRESET_OR_FILE` 冻结源码、基础配置与市场快照，暂存后发布 schema 3 的私有 Go 工作区。`research install` 发布技能。现有因子回放参数继续有效。

`protocol.json` 包含当前声明式协议、带理由的修改历史和相对默认路径的偏离。协议描述阶段开关、必需和可选 phase、试验预算、目标指标、候选周期、训练和留出窗、压力档、复验数量及评级阈值。`default` 提供完整路径，`smoke` 缩减预算，`light` 启用转换、编译、探测和报告。`timeframes_changed` 对应候选周期列表变化，`screen_minimum_reduced` 对应筛选下限低于默认值。读取旧 schema 3 协议时会修正合并标签，已有审计和指标可用原始证据重新生成与登记。已完成试验可按历史协议核对，当前协议决定必需证据。冻结输入、留出顺序、trial ID 和路径边界始终校验。

初始化在原子发布的 `run.json` 中记录 `research_snapshot.init_binary_sha256` 与 `research_snapshot.skill_tree_sha256`，分别对应初始化程序和实际安装的技能树。技能摘要按目录深度优先、同层名称字节序遍历文件，对每个文件依次写入相对 POSIX 路径、NUL、内容 SHA-256 小写十六进制和换行，再对整段计算 SHA-256。试验记录单独追踪用于回测的工作区二进制。

MCP `research_*` 调用与 CLI 共用 schema 3 清单校验及阶段、矩阵、复验和验收函数。回测适配器复用 DevServer 预检、提交、任务查询及摘要，MCP 单次推进一步，运行进程与工作区二进制摘要不一致时返回结构化错误。规划操作 `replace_failed` 归档终态失败记录并以新 ID 补跑，归档仍占矩阵预算。`--research-root` 可允许额外的 run 根。只读查询进入 stdio 白名单。`get_strategy_research_guide` 返回技能内容及可用参考。

单独向 `research_plan` 的 `plan` 或 `banbot research plan RUN_DIR PLAN.json` 提交 `{"withdraw":{"id":"试验 ID","reason":"撤销理由"}}` 可撤销无提交或产物的矩阵行。预检落盘后的行保留原输入与任务恢复入口。撤销记录的时间、理由和原行写入 `matrix-withdrawals.json`，由矩阵写入确认撤销，后续规划会处理未完成的历史写入。撤销释放预算，ID 可重新规划。推进遇到不符合当前协议且可撤销的行时提示使用此操作。

`research audit` 从时序账本复算费用、归因、UI、UPI、前缀、成本与成交时序，并比对冻结费率和可配对的压力入场。在线价域使用与 `query_series` 共用的数据层，单根查询（含连接获取）各有 5 秒超时，整个审计遵从调用上下文。在线审计同步执行，耗时随待查询 K 线数量增加，取消或超时后可用相同参数重新计算。离线 `research check` 重算并比对发布的指标、评级与报告证据，列出缺少二进制或数据源时跳过的检查。`research register-metrics` 写入每 run 指标登记，可由 `research summary --registered` 汇总。`research prune` 用可恢复的收据清理工作区二进制和未引用的冗余试验结果，并压缩大体积信号和可见性证据。产物路径由 `os.Root` 限制，写操作使用 SQLite 事务互斥和原子发布。

`verify_fills.py`、`coverage.py`、`random_entry_baseline.py` 随技能安装，分别用于补充成交分析、TimescaleDB 覆盖检查和随机入场基准。`run_io.py` 提供分析文件读写，`mcp_stdio.py` 为成交工具提供可选的只读行情连接。Go 自动核查读取时序 `detail.json`、订单 CSV 和信号日志。统一因子引擎的组合账本使用原有报告路径。

工作区研究指南要求短跑核对生效的初始权益和到期回调的实效。固定保护价按实际订单保留恰触与未触一档的对照。能在最短持仓门槛内到期的策略需核对实际入场成交、到期准入和退出成交。覆盖不足记入研究报告。见 [回放](../../research/strategy-research/references/replay.md#试验协议)和 [BanBot API](../../research/strategy-research/references/banbot-api.md#按策略核对首笔)。

#### 一键连接（配对码与令牌）

共享包 `web/mcp/pairing` 提供令牌存储（仅存 SHA-256，字段 id/label/level/audience/scope/owner/created/expires/last_used/revoked，JSON 文件 0600、目录 0700，进程内加锁并在文件变化时重载）、一次性配对码（80 位、15 分钟、内存存放、成功或失败均不可重放，按来源 8 次失败锁 5 分钟并有全局上限）、TTL 策略（`read` 7 天、`operate` 24 小时、`trade` 8 小时，`operate`/`trade` 上限 24 小时）、条目命名（`banbot-research`、`banbot-live-<name>`、`banbot-fleet`）和一句话提示词模板 `BuildPrompt`（只含配对码，中英文；提示 Agent 用 `bot mcp connect <code> --client X --apply --skills` 一次性完成兑换、写配置、装 skills 与自检，中途不向用户确认）。创建令牌或配对码要求 `Creator.Human`（仅由已认证的人的路径设置）且级别不超过 `Creator.MaxLevel`，否则返回 `ErrNotHuman`/`ErrLevelExceeded`，研究端不接受 `trade`。令牌前缀 `bbk_`，只是通道，不绕过实盘审批与真实账户限制。

统一交换接口 `POST {base}/api/connect/exchange`，请求 `{code, preview?}`，响应 `{server_name,url,auth:{type,token},level,role,node?,account?,expires_at}`；`preview:true` 只返回将授予的内容而不消耗配对码、不含令牌。研究端交换接口挂在 `--mcp` 监听器上（`web/live/access/connect_api.go`），实盘端为公开的 `/api/connect/exchange`（`web/live/access/connect_api.go`）。管理接口：研究端 `POST /api/dev/connect/code`、`GET /api/dev/connect/tokens`、`POST /api/dev/connect/revoke`（沿用 Web 登录与同源检查）；实盘端 `POST /api/bot/connect/code`（JWT，账户 `admin`，body 带 `password` 重新验证，级别不超过 `min(api_server.mcp.level, 用户 mcp_level)`，scope 默认当前账户）、`GET /api/bot/connect/tokens`（仅自己创建的）、`POST /api/bot/connect/revoke`。创建响应 `{code,expires_at,token_ttl_seconds,level,role,client,server_name,url,prompt}`。MCP 传输接受 `Authorization: Bearer bbk_...`：研究端经 `Registry.LocalHTTPWithTokens`（令牌级别只会收窄路由级别，非回环仍受 Basic/只读规则），实盘端经 `mcpTokenAuth`（仅用于 `/api/mcp`，以创建者身份运行，受用户 `allow_ips`、`mcp_level`、`acc_roles`、令牌 scope 与 `mcp.level` 约束，无 JWT 过期/验证标记，因而不能审批、创建令牌或访问其它仪表盘接口）。

CLI：`bot mcp connect <code|URL> [--client auto|…] [--from BASE] [--apply|--yes] [--token-env V] [--scope user|project] [--skills]` 先预览（不消耗配对码），应用时先对所有目标做预检再兑换，令牌写入用户级客户端配置（0600）与 `~/.banbot/mcp/<name>.token`，并记录 `connections/<name>.json`（不含令牌）；服务端返回的 MCP 主机必须与签发主机一致，非本机明文 http 须 `--allow-insecure-http`。`bot mcp install --role/--name/--url/--token-env/--token-file/--scope --client auto|vscode|gemini|windsurf|…` 复用同一安全编辑器（拒绝符号链接、锁文件、备份、原子替换），HTTP 条目仅在名称为 `banbot-*` 且 URL 以 `/api/mcp` 结尾时视为受管，其它同名条目保留并报错；Codex 用 `# BEGIN/END BANBOT MCP <name>` 标记块；项目级配置写明文令牌须 `--force`。客户端格式：Claude Code `{type:http,url,headers}`（用户级 `~/.claude.json`、项目级 `.mcp.json`）、Cursor `{url,headers}`、VS Code `.vscode/mcp.json` 的 `servers`（`type:http`，已核实）、Gemini CLI `~/.gemini/settings.json` 的 `httpUrl`+`headers`（已核实，headers 中环境变量展开未核实）、Windsurf `~/.codeium/windsurf/mcp_config.json` 的 `serverUrl`+`headers`（未核实）、Claude Desktop 经 `npx mcp-remote` 桥接（未核实）、Codex `url`+`bearer_token_env_var`/`http_headers`。`bot mcp doctor --url/--name` 检查 HTTP 握手、服务名前缀 `banbot`、工具集（非只读白名单工具计入可写）和令牌有效期。`bot mcp token create|list|revoke` 管理本机研究端令牌，提升到 `operate` 需要交互式终端。`bot mcp skills install` 把内嵌 skills 写入 Claude Code/Codex 的 skills 目录（其它客户端需 `--dir`），不覆盖手写目录。安装脚本在 `scripts/install/`（`install.sh`、`install.ps1`，支持 dry-run、校验 `checksums.txt`、不默认使用 sudo），依赖 Release 附带 `banbot_<tag>_<os>_<arch>.tar.gz`（Windows `.zip`）与 `checksums.txt`，由 `.github/workflows/release-binaries.yml` 在推送 `v*` 标签时构建上传（可手动触发补发）；Release 缺少这些资产时安装脚本会 404。

每个 MCP 工具在 `tools/list` 里带 `annotations.readOnlyHint`（等于其权限级别是否为 `read`），客户端和 `bot mcp doctor` 据此区分只读与可变更工具；旧服务端没有该声明时 doctor 回退到只读白名单。`bot mcp doctor --name <条目> --client <客户端>` 在握手通过后还会确认该客户端自己的配置文件里确实包含该条目（`generic`/`auto` 无固定文件则跳过）。

`mcp scaffold --apply` 在含普通文件 `main.go` 和 `go.mod` 的策略项目中补齐 `AGENTS.md` 与只读 `.mcp.json.example`。已鉴权的 `POST /api/dev/new_strat` 可通过 `agent_scaffold: true` 启用同一行为。开发 UI 默认不勾选。脚手架保留已有普通文件，拒绝符号链接及其它特殊文件。

Claude Code 插件和独立 skills 位于 [packaging/mcp](../../packaging/mcp/README.md)。生成器使用 `kb/skills` 内嵌工作流生成两个目录，支持只检查漂移。离线 CI 冒烟解析三种客户端配置，并通过 stdio 运行开发工具、任务调度器和 SQLite 状态存储。回测子进程使用可控 fixture。

`web/mcp.Registry` 经官方 Go SDK 提供工具发现、JSON Schema、参数校验和调用。研究权限按 `read < run < edit` 累加。`read` 可查询策略、配置 schema、预检、数据、任务与报告。`run` 可提交回测、优化、下载，重跑、批量提交和取消研究任务。`edit` 可保存已有 Go 源码及构建。本机 stdio 和直连回环 HTTP 默认 `run`，`--mcp-write` 开启 `edit`。专用 HTTP 监听器绑定回环地址，带转发标记或来自非回环连接的请求需要 Basic Auth，权限为 `read`，会话与本机隔离。外部反向代理须保留转发标记，例如 `Forwarded` 或 `X-Forwarded-For`。

源码写入要求读取时返回的摘要。源码和显式构建目标解析符号链接后仍须位于策略项目根目录内，默认构建输出沿用当前可执行文件路径。时序查询透传 `DataSeries.Values`，K 线扩展列通过 `fields` 选择，自定义序列默认返回全部注册字段。

工具结果保留 `StructuredContent`、文本副本、`isError` 和 `source`，另带服务器生成的 `request_id`。固有来源字段包括版本、时区、任务 ID、Unix 毫秒时间窗和分页游标。失败保留 `stage`、`field`、`reason`，新增 `code`、`retryable`、`retry_after_ms`。稳定错误码为 `invalid_argument`、`not_found`、`forbidden`、`conflict`、`in_progress`、`rate_limited`、`unavailable` 和 `internal`。调用已经登记但无权访问的工具返回 `forbidden`，未登记的工具返回 `not_found`。HTTP 鉴权失败使用 HTTP 状态码。

提交操作要求 `idempotency_key`。同一数据目录内相同操作、键与参数的重试返回原任务或批次，参数不同返回 `conflict`。`get_task` 按持久任务 ID 返回 `stage`（`queued`、`running`、`succeeded`、`failed`、`cancelled`、`interrupted` 或 `unknown`）、原有 `progress`、`terminal`、`updated_at_ms`、`artifacts` 和 `retry_suggestion`。SQLite 伴随表记录状态和进度更新时间，旧任务缺少历史更新时可为 `null`。客户端提供 `_meta.progressToken` 和 `wait_ms`（1–5000）后，可在单次请求内接收 `notifications/progress`，断线后按同一 ID 轮询。stdio 成功任务响应的 `notice` 提示宿主退出会中断在运行任务。中断是终态，客户端可按 `retry_suggestion` 使用新幂等键提交替代任务。开发 HTTP 检查参见 [scripts/mcp-smoke/README.md](../../scripts/mcp-smoke/README.md)。

原生资源由 `resources/list`、`resources/templates/list`、`resources/read` 提供。静态 URI 包括 `banbot://knowledge/v1/{en|cn}/{topic}` 与 `banbot://config/v1/schema`。已授权研究客户端可在当前数据目录内通过 `banbot://reports/v1/backtests/{task_id}/config` 和 `/summary` 读脱敏快照，报告 URI 的 `summary` 对应首个结果。`banbot://reports/v1/optimizations/{task_id}/trials` 返回优化试验首屏，后续读取使用工具 `get_optimize_trials`。工作流提示由 `prompts/list` 和 `prompts/get` 提供，开发端含 `backtest_review`、`optimization_review`，实盘端含 `readonly_inspection`。

#### Web UI 覆盖工具

两端的工具描述统一以 `[research]` 或 `[live]` 开头（`Registry.LabelDescriptions`，在注册完成后调用，可重复调用），便于同时挂载两个服务的 Agent 区分。这些工具与 REST 路由共用同一核心：已迁移的读工具直接是 `op.Operation`（`op.MCP` 注册，见「Web Operation 层」），其余工具调用从 REST 处理器抽出的核心函数（`xxxCore(ctx, …)`），REST 路由是其薄包装。核心返回的错误按统一错误表映射（`ToolError` 原样保留，`errs.Error` 按 `CodeOfErrs`，实盘读核心中无分类的内部错误报告为 `unavailable`）。写工具使用 `mcp.Idempotency`（进程内账本，256 条，同键同参数重放首个成功结果，异参 `conflict`，失败不缓存）。

研究端（`web/dev/{data/mcp_kline,data/mcp_data_maint,backtest/mcp_bt_manage,deploy/ops_setup,deploy/mcp_deploy,research/ops_factor}.go`，在 `mcp_coverage.go` 汇总注册）：

| 工具 | 级别 | 说明 |
|---|---|---|
| `get_kline`、`get_indicator_catalog`、`calc_indicator` | read | K 线读取（参数 `market` 可选，为运行时市场标签，缺省在全部市场内查找 `symbol`；范围至多 1500 根，即 `base.KlineToolOp`）与纯计算指标（至多 5000 行）。 |
| `list_symbols`、`get_data_coverage`（与 `GET series_ranges` 同一操作）、`submit_data_download` | read、read、run | 品种页（`market` 标签可选，按 SID 排序，每项为 `SymbolView`）、按 `source`/`timeframe`/`sid` 查询存储覆盖，`submit_data_download` 以 `market` 标签（运行时有多个市场时必填）、`pairs`、`periods` 排队幂等下载。 |
| `get_symbol_info`、`get_symbol_gaps` | read | 品种数据范围与缺口分页（按 `id`（sid）选品种，`limit` ≤ 1000；缺口按品种所在表族与存储周期的 `bar_<family>_<tf>` 范围行查询，市场由品种决定）。 |
| `run_data_maintenance` | edit | `export`/`import`/`purge`/`correct`，任务化，`folder` 须在数据目录内；`purge`/`correct` 的 `market` 为市场标签（多市场运行时必填）。不带 `confirm` 只返回计划（`wdata.StartTool` 的非强制路径），`confirm=true` 加 `idempotency_key` 才创建任务；下载仍用 `submit_data_download`。 |
| `get_backtest_benchmark`、`get_opt_trial_detail`、`get_task_artifact` | read | 基准对比、优化 trial 详情、构建产物名称与大小（不返回文件）。 |
| `update_bt_note`、`delete_bt_reports` | edit | 备注（≤ 2000 字符）与删除已结束回测（≤ 50 个；运行中拒绝；先不带 `confirm` 列出目标）。 |
| `create_strategy`、`manage_strategy_file` | edit | 新建策略（固定模板，不生成 agent 脚手架）；`.go` 文件重命名或删除（删除须 `confirm`）。 |
| `get_onboarding_status`、`get_setup_config`、`get_setup_yaml` | read | 首检状态与脱敏配置，密钥保持脱敏；与对应 REST 路由是同一个 Operation。 |
| `preview_setup_config`、`apply_setup_config`、`test_setup` | read、edit、run | 配置 YAML 编辑须先预览（校验与行 diff，不写入）再 `confirm=true` 应用，摘要过期返回 `conflict`；`test_setup` 的 `target` 为 `database` 或 `market`（可带 `market` 标签），检查数据库或该市场数据场所的公开行情连通性。校验共用 `setup.Service` 的 YAML 准备流程。 |
| `factor_validate`、`factor_draft`、`factor_params_draft` | read | 因子表达式编译、草稿编辑与参数草稿，只返回文本。 |
| `factor_research_submit`、`factor_research_status`、`factor_research_artifact` | run、read、read | 因子研究任务，须开启研究开关（未开启返回 `forbidden`），一次一个任务，结果分页。 |
| `get_deploy_options`、`preview_deploy`、`start_deploy`、`stop_deploy` | read、run、edit、edit | 仅模拟盘部署，注册在回环认证注册表（同 `list_deployments`）。`start_deploy` 不带 `confirm` 返回脱敏预览，`confirm=true` 才启动，实盘账户由预览服务拒绝。 |
| `get_deploy_package_status` | read | 只读服务器包构建状态。不提供包创建：响应带一次性访问密钥，不能进入模型上下文。 |

研究端 `--read-only` 工具集由注册表声明派生（`Registry.ReadOnly()`：等级 `read` 且对本地传输暴露），上表所有 read 工具自动在内（`factor_research_*`、`get_deploy_package_status` 仍受研究开关约束）；研究档诊断（`mcpResearchProfileTool`）放行等级不高于 `run` 的工具，`test_setup` 与 `factor_research_submit` 属其中；`cli/mcp/mcp_coverage_test.go` 断言只读集合与声明等级一致。模型外发白名单（`web/agent/privacy.go`）只含元数据：`get_onboarding_status`、`get_symbol_gaps`、`get_symbol_info`、`get_indicator_catalog`、`factor_validate`，`factor_research_submit/status` 只回传任务 ID 与状态，其余结果（配置、K 线、报告、部署预览）仅在浏览器可见。

实盘端的读工具与仪表盘路由是同一批 `op.Operation`（`web/live/{portfolio,orders,dashboard,gwlink}/ops_*.go`，`get_kline` 在 `mcp_kline.go`）：REST 经 `Core.AccountPrincipal`（写操作再按账户角色检查），MCP 经 MCP 身份。`get_equity_curve`（直接调用 `ReadEquityCurve`）、`get_today_stats`、`get_statistics`、`get_group_stats`（`group_by` 为 `symbol`、`strategy`、`enter_tag`、`exit_tag`）、`get_task_pairs`、`list_incomes`（`/incomes`，收益与返佣页的收益历史，`type` 如 `REALIZED_PNL`，`next_cursor` 编码下一窗口的起点）、`list_exchange_orders`（`/exchange_orders`）、`get_exchange_positions`、`get_close_preview`（平仓前预览，不平仓）、`get_trade_download`、`get_notification_status`（只返回渠道状态，不含凭据）、`get_kline` 均为 `read`；`refresh_wallet` 与 `start_trade_download`（须 `idempotency_key`）为 `operate`。`close_exchange_position`、`apply_config_edit`、`test_notification` 与 `calc_profits` 未提供：它们须经审批流（新增审批动作，属审批模块），且 `calc_profits` 会更新订单浮盈与移动止损，并非只读；通知测试按既有约定仅限仪表盘管理员。实盘写工具（`refresh_wallet`、`start_trade_download`）只读取交易所数据，不下单。

#### 脚本 MCP 工具与确认

脚本工具由 `web/scriptmcp` 提供，开发端与实盘端共用同一实现（`web/live/safeguard/mcp_script.go`），并注册到各自的 `mcp.Registry`；实盘只读网关不含任何脚本工具（`gateway.IsAccountRead` 白名单不包含）。存储、版本注册表、Providers、审批与审计经 `scriptmcp.Env` 注入：开发端默认使用 `<data_dir>/scripts` 文件库（`Backend` 适配 `script.Store` 与 `script.Registry`），实盘端由 `entry` 在运行时装配时经 `scriptmcp.BindLiveEnv` 绑定宿主接线模板（`scriptmcp.LiveEnvOf` 读取），未绑定则不注册脚本工具。`GetKB`/`get_kb` 的 `script` 主题由 `script.Specs()` 生成槽位契约，样例在 `kb` 测试中经 `script.Compile` 验证。

| 工具 | 级别 | 说明 |
|---|---|---|
| `script_api_ref` | read | 槽位契约（入口、输入输出、能力上限、超时）、能力说明、限制和样例，数据取自 `script.Specs()`，可按 `slot` 过滤 |
| `script_validate` | read | 只编译，返回 meta、哈希、能力；用户可修复的失败作为 `ok:false` 结果返回，带 `error.hint` 与 `suggestion` |
| `script_run` | run | 校验加试跑一步完成，恒为 dry run（通知、意图、UI 命令只捕获）。入参为 `source` 或 `name`+`version`，加 `slot`、`params`、`input`、`asof_ms`。同步预算约 8 秒、结果约 1 MiB（非 research/ui 槽位按槽位自身预算试跑）。research/ui 超时或结果过大时返回 `limit` 与 `task_id`（经 `scriptmcp.Env.TaskSubmitter` 提供的任务档提交，幂等键由请求内容派生），未提供返回 `unavailable`；`async:true` 直接走任务档 |
| `put_script` | edit | 校验后追加版本，返回 `version` 与 `hash`；源码相同于最新版本时不新增 |
| `get_script`、`list_scripts`、`get_script_history`、`get_script_runs` | read | 读取版本源码、列表（含 `active`）、历史和最近运行记录（游标分页，`source.next_cursor`） |
| `activate_script`、`rollback_script`、`disable_script` | edit | 先调用 `script.Confirm`：`Blocked` 返回 `forbidden` 并带 `blocked_why`；`Required` 在研究端返回 `confirmation_required`、`fingerprint`、原因与预览提示，用户同意后以相同参数加 `confirm_fingerprint` 重发；实盘端交给 `Env.Approver`（`web/live/safeguard` 的 `liveScriptApprover`：生成待批准项，返回 `approval_id`、`approve_path`，只有 admin 输入密码经 `POST /api/bot/script_approvals/approve`（体含 `id` 与 `password`）才执行），未接入审批通道的节点返回 `unavailable`，不接受指纹回填；真实账户含 trade 且无覆盖该脚本哈希的预授权规则时 `Blocked`；无需确认则直接生效并在结果里附 `notify_user` 提示 |

| `propose_script_preauth` | edit | 实盘端专有：提出预授权规则提案（脚本、哈希、品种、carrier、`max_cost`、每日名义与次数、`valid_hours`≤168、`reduce_only`），只生成待批准项，返回 `approval_id` 与限额摘要；Agent 无法创建或批准规则 |
| `list_script_preauth`、`revoke_script_preauth` | read / operate | 列出规则（含当日用量、待批准提案）；撤销规则（降权，允许 Agent） |

实盘预授权 REST（`web/live/safeguard/script_preauth_ops.go`，前缀 `/api/bot`，均为 `op.Operation`，输入体用 JSON，错误为统一信封）：`GET /script_preauth[?script=&include_inactive=1]`（`list_script_preauth_rules`）返回 `{enabled, real_account, can_create, items[], kill_switch, latched, paused, max_valid_hours}`；`POST /script_preauth`（`create_script_preauth`，admin + `password`）创建规则，体 `{script, hash, carrier?, symbols[], max_cost, daily_max_notional, daily_max_count, reduce_only?, valid_hours | valid_until_ms, valid_from_ms?, password}`；`POST /script_preauth/revoke {id}`（`revoke_preauth_rule`，写角色）；`POST /script_preauth/resume {password}`（`resume_script_trading`，admin，熔断复位后恢复脚本交易）；`GET /script_approvals?cursor=&limit=`（`list_script_approvals`）返回 `{items[], next_cursor?, pending_count, can_approve, ttl_seconds}`，提案与激活/回滚审批按创建时间倒序，非 admin 只见自己的，`limit` 最大 100（缺省 50）；`POST /script_approvals/approve {id, password}`（admin，不得自批）与 `POST /script_approvals/reject {id}`（admin）。Agent 工具 `propose_script_preauth`（`edit`，网关写转发）、`list_script_preauth`、`revoke_script_preauth` 是 `scriptPreAuthAgentOps` 中的 MCP 专用操作，返回类型化对象（提案含 `summary`、`tell_user`）。

开发端 `edit` 级别随 `--mcp-write` 开启（`web` 默认开启，`--mcp-write=false` 关闭；`mcp` stdio 默认关闭），实盘端 `edit` 对应 `trade` 级别且 `script_run` 对应 `operate`。写工具要求 `idempotency_key`（1–128 字节，无空白），同键同参数重放原结果（进程内账本，限 2048 条），异参返回 `conflict`；`--read-only` 集合由等级派生，脚本读工具（`script_api_ref`、`script_validate`、`get_script`、`list_scripts`、`get_script_history`、`get_script_runs`）为 `read` 级自动在内；研究档诊断（`run` 级及以下）额外放行 `script_run`。指纹覆盖环境、操作类型、脚本哈希、槽位、能力清单、meta 订阅与周期、触发的品种、周期与 cron。每次状态变更、拒绝和等待用户确认都写审计（默认日志，可由 `Env.Audit` 接入）。

浏览器助手对脚本工具的外发规则在 `web/agent/privacy.go`：未开启交易数据外发时，`script_run` 只向模型返回结构、摘要、错误与修复建议，输出、日志、通知与意图留在浏览器；`get_script_runs` 去除输出与日志；契约、源码、版本与确认预览不含交易数据，原样外发。

脚本管理页 REST（`web/live/safeguard/script_api.go` 的 `ScriptOps()`：`scriptmcp.ReadOps` 与 `scriptmcp.WriteOps`，均为 `op.Operation`，写操作为仅 REST（`NoMCP`），研究端沿用开发鉴权）：`GET /api/dev/script/{list,history?name=,get?name=&version=}`，`POST /run`（`{name,version?|source,slot,params}`，用户可修复的失败以顶层 `error` 返回）、`/confirm_preview`（`{kind,name,version}` 返回 `ConfirmDecision`）、`/{activate,rollback,disable}`（`{name,version,confirmed}`，需要确认时 `confirmed` 为 false 返回 409，`Blocked` 返回 403，登录用户即确认人）。实盘端 `GET /api/bot/script/{list,history,get}`（`web/live/safeguard/script_api.go`）只读，沿用账户状态鉴权；节点未安装脚本环境时 `list`/`runs` 返回空数组，其余返回 404。两端另有 `GET /script/runs?name=&limit=&before=`（`limit` 默认 50、最大 200，`before` 为运行 ID 游标，复用 `get_script_runs` 的 `RunLog`，返回 `{data: RunRecord[]}`）。`list` 项含 `auto_rolled_back`（当前状态是否为最近一次自动回滚的结果，真时带 `auto_rolled_back_at_ms`、`auto_rolled_back_from`），`active.activated_ms` 与 `history` 项的 `activated_ms`（仅生效版本）取自 `index.json` 的 `activatedMS`；`history` 项含 `author`。自动回滚事件由 `script.Shared` 的 `RecordAutoRollbacks` 写入 `<name>/events.json`（最多 50 条，原子写）。`confirm_preview` 的 `ConfirmDecision` 另含与 `reasons`/`preview_hints` 平行的 `reason_codes`/`hint_codes` 及 `blocked_code`。`script_run` 的 Providers 与任务档一致：数据读取加一个对订单、持仓、余额报告不可用的 `Querier`；`ctx.orders` 尚未按 `asof` 过滤，research 槽的 `query` 能力因此不可用于回测式复现。

`list_tasks` 按任务 ID 倒序读取任务中心，可按 `mode` 和数值 `status` 过滤，翻页将 `source.next_cursor` 传为 `cursor`。`get_task_center_status` 用 `task_id` 查询单条记录，`banbot://tasks/v1/{task_id}/status` 提供同一状态快照。覆盖回测、优化、构建、数据下载和导入，返回 ID、类型、状态、阶段、进度和创建时间。日志、参数、配置和文件路径不在该视图中。`--read-only` 包含这两个工具（它们的等级为 `read`）。

`list_deployments` 和 `get_deployment` 读取托管模拟部署最近 50 条记录或指定 `id` 的状态，返回 ID、账户、状态和可用的退出码。仅当开发 Web 在回环地址启用密码保护及部署功能时，直接连接回环 MCP HTTP 的认证客户端可发现和调用。转发请求、stdio 和浏览器助手无此入口。

开发 UI 从助手的下载任务引用进入 `/data/download?id=`，使用 `GET /api/dev/download_task` 读取 `data_download` 类型的任务。页面展示品种、周期、创建时间、数据时间窗和状态，运行中每三秒刷新，并可打开任务中心的同一任务。确认执行的 `POST /api/dev/data_tools` 下载和导入返回 `task_id`，分别以 `data_download`、`data_import` 写入数据目录的 SQLite。MCP 下载的任务与幂等索引在同一事务提交。

维护任务详情记录阶段、综合进度、最近保存时间、写入记录数和最多八条固定事件代码。下载阶段为 `preparing` → `downloading` → `completed`，导入阶段为 `preparing` → `importing` → `updating_ranges` → `completed`。失败或取消保留最后执行阶段，并追加 `failed` 或 `cancelled`。记录数统计存储写入返回的已接收 K 线行，包含覆盖写入，不代表数据库的净增行数或 QuestDB WAL 的即时可见行数。旧任务的计数可能缺失。界面可按 `failure_code` 显示归档读取、归档兼容性、存储、交易所、数据选择或超时等错误类别，详细原因保留在开发服务日志。

取消仅作用于当前实例正在执行的任务，重复取消返回原取消状态。下载在请求、批次和所有权等待边界检查取消，导入在归档预检之后及数据块和范围处理边界检查取消。正在执行的交易所 REST 调用、写入或归档预检可能先完成。已写入的数据保留，运行槽位在后台退出后释放。数据库记录可在重启后查询，异常退出的运行中任务不会自动续跑。

- `cancel_task` 接收 `task_id`，通过 Web 取消服务处理排队或由当前实例运行的回测、优化、数据下载导入和脚本运行；与 REST `POST cancel_task` 是同一操作。重复取消返回同一状态。
- `rerun_backtest` 从已保存的配置快照新建任务。`submit_backtest_batch` 接收内联配置列表，`submit_backtest_grid` 展开时序数值参数网格，单批最多 64 个任务。批次收据和任务原子写入，`get_backtest_batch` 按 `batch_id` 查任务 ID。
- `get_backtest_config_snapshot` 和 `get_backtest_report_snapshot` 提供脱敏产物。`get_backtest_order_lifecycle` 和 `get_backtest_factor_timeline` 支持按结果索引查询和有界翻页，旧产物缺失可单独辨认。
- `search_backtest_logs` 按 `cursor`（字节游标）和 `limit`（字节窗口）分页搜索日志。失败任务优先搜索脱敏的子进程输出 `command-error.log`，缺失时搜索报告日志 `out.log`。
- `compare_backtests` 接收 2 至 8 个互异的 `task_ids`，沿用 `compare_metrics` 的输入差异和指标，`metric_deltas` 按任务顺序给出相对首项的差值。缺失指标的差值为 `null`。
- `compare_backtest_results` 是只读工具，接收 `left_task_id` 和 `right_task_id`，沿用开发 API 的任务状态和文件范围校验，返回规范化产物比较结果。
- `submit_optimize` 复用工作台服务，要求 `idempotency_key`，可用实例配置或内联 YAML。重试同一键返回原任务 ID。`get_task` 可查询优化状态。`get_optimize_trials` 返回进度、试验和滚动窗口，按不透明 `cursor` 与 `limit` 分页（两个列表同步前进）。运行中的结果会随子进程输出增长，终态结果可稳定分页。

### 浏览器助手

开发端 `/agent` 与仪表盘 `/dash/agent` 提供 Agent 设置，从导航或助手面板进入。页面展示模型配置状态、交易数据外发状态、当前账户、可见工具及权限上限。仪表盘窄屏顶栏将机器人列表和添加入口显示为图标，截断过长的账户名称。开发端的浏览器工具目录在 HTTP MCP 关闭时仍可查看。设置 API 与 `mcp config/install` 共用 Go 配置生成器，页面提供 Claude Code、Codex 与 Cursor 片段。开发 HTTP 使用已启用的回环监听地址，本机 stdio 示例默认使用 `--read-only`，须填写本机二进制、项目和数据目录的绝对路径。实盘 HTTP 在浏览器内将所选机器人地址（含代理路径前缀）填入服务端生成的片段。认证头通过客户端环境变量注入。

两端在各自 API 前缀下提供 `GET /agent/settings` 与无请求体的 `POST /agent/model_test`。设置响应包括 `model_configured`、`share_trading_data`、`account`、`level`、`tools` 与 `mcp`。开发请求沿用 Web Basic Auth 或无密码的回环访问，并拒绝跨源浏览器请求。实盘请求沿用 JWT 和当前账户授权。连通性测试使用助手选中的服务端模型，发送一条固定消息，使用助手的并发配额，受模型超时和 10 秒上限约束。结果仅含 `ok` 和 `reason`，失败原因区分未配置、凭据拒绝、限频、繁忙、超时、服务不可用和其他模型错误。

`web/agent` 按 `llm_models` 配置键排序使用第一项有效配置，经 Eino 流式接口与 `web/mcp.Registry` 循环交互。单请求最多 8 轮模型调用、12 次工具调用，超时上限为 90 秒且可由模型配置缩短。开发 Web 沿用 `--mcp-write` 决定源码编辑与构建工具的可用性。无模型配置时，状态接口返回配置引导。

实盘 `/api/bot/agent/{status,chat,order}` 沿用 JWT 和当前账户校验，助手工具沿用 MCP 权限上限。助手与直接 MCP 调用共用审批服务和当前登录用户身份。助手拒绝带 `confirm` 字段的写工具调用，通过 `tool_result` 事件将完整预览发给浏览器，即使开启交易数据外发，模型也只收到 `confirmation_required`、`approval_id` 和 `approval_url`。决定由仪表盘审批页提交。

默认关闭交易数据外发。关闭时，服务端将订单、余额、持仓、风险、日志、时序、报告及操作预览等工具结果保留在浏览器。模型侧可接收已审核的配置、目录、知识、覆盖结果和任务状态等字段。实盘页面上下文也留在浏览器。用户输入的聊天消息仍发送给模型。需共享时，在实际选用的 `llm_models.<模型>.agent_share_trading_data` 设为 `true` 并重启。状态接口和面板显示当前设定，浏览器在设定切换时分开保存对话；旧对话保留在开启外发的历史中。

页面 UI 通道：聊天请求可带 `ui:{v:1,ops:[...]}`，表示页面能执行 `ui_cmd`。仅在协商成功时，`web/agent` 才向模型提供 `ui_navigate`、`ui_set_watchlist`、`ui_add_overlay`、`ui_highlight`、`ui_clear` 与 `agent_result_page`；这些工具不进 MCP 注册表。旧页面不带 `ui`，模型看不到这些工具，若强行调用则返回 `{applied:false,reason:"no_ui_session"}`。调用时服务端校验参数（只接受已知键、`tf` 格式、最多 500 项、参数不超过 32KB），发出 SSE 事件 `ui_cmd{id,op,args}`（`id` 为随机 128 位，op 为 `navigate`、`setWatchlist`、`addOverlay`、`highlight`、`clear`、`openPage`、`focusItem`、`prefillForm`、`openTaskPanel`），等待页面经 `POST /agent/ui_result {id,applied,reason,detail}` 回传，最长 10 秒，超时为 `ui_timeout`。结果接口按账户匹配待决命令，未知或他人账户的 `id` 返回 404。命令只做展示，从不下单、提交或批准；实盘页拒绝 `ui_set_watchlist`、`ui_prefill_form`、`ui_open_task_panel`（`readonly_live`，实盘端不向模型提供这些工具）。导航类工具：`ui_open_page{route,id}` 只接受固定路由名（研究端 `backtest_item`（须数字 `id`）、`backtest`、`backtest_new`、`tasks`、`strategy`、`data`、`optimize`、`factor`、`deploy`、`script`、`setting`；实盘端 `order`（可选数字 `id`）、`approvals`（可选 `[A-Za-z0-9_-]{1,64}` 的 `id`）、`script`、`setting`），不接受 URL 或路径，页面再经 `lib/agent/uiroutes.ts` 映射为应用内路径并用 `goto` 打开；`ui_focus_item{kind,id}` 在当前页高亮一行（`opt_trial`、`order`、`approval`、`bt_task`、`factor_draft`、`symbol`），页面用 `registerFocusTarget` 登记，未登记返回 `no_target`；`ui_prefill_form{form,fields}` 只把草稿填入当前页已打开的表单（`backtest_new` 的 `yaml`、`factor` 的 `config`，其余表单页面未登记时返回 `form_not_open`），`fields` 至多 32 个标量（字符串、数字、布尔），键为 `[a-z][a-z0-9_.]{0,63}`，不提交；`ui_open_task_panel` 打开 `/tasks`。无页面处理器时返回 `ui_op_unsupported`，无会话时仍为 `no_ui_session`。模型只收到 `applied` 与 `reason`，页面返回的 `detail` 仅在开启交易数据外发时才给模型。模型可见的工具结果超过 64KB 时，服务端按单次对话暂存（单项最多 4MB、最多 4 项），返回首页和 `ref`，模型用 `agent_result_page{ref,offset,limit}` 以 UTF-8 边界分页读取（单页最多 16KB）；浏览器事件仍受 64KB 上限。页面侧的 `{markers,overlays,series,symbols,table}` 结果协议与 K 线映射见 [web/ui/README.md](../../web/ui/README.md)「行为约定」。

聊天请求的 `context` 除页面、任务、品种和时间窗外，还可带 `selection{kind,id}` 与 `draft{kind,summary}`。`selection.kind` 为 `opt_trial`、`factor_draft`、`order`、`approval`、`compare_batch`、`data_source`、`symbol`、`bt_task`、`bt_draft`，`id` 匹配 `[A-Za-z0-9_.:/@,+-]{1,128}`；`draft.kind` 为 `backtest_yaml`、`optimize`、`factor`、`deploy`，`summary` 不超过 2000 字节，非法值使整个请求返回 400。未开启交易数据外发时，实盘端整个页面上下文（含选中项）不进入模型，研究端保留选中项但去掉 `draft.summary`。前端 `lib/agent/context.ts` 在上报前裁剪，优化页上报所选 trial，回测新建页上报 YAML 草稿摘要，因子页上报所选策略序号与配置摘要，对比页上报批次或任务 ID，实盘订单与审批页上报所选 ID。

聊天文本按开发端地址或实盘机器人、账户与用户保存在浏览器。工具事件仅保存在打开的面板内，审批记录由服务器持久化。回测、优化和下载引用跳转到对应任务，实盘订单引用经 `GET /api/bot/agent/order?id=` 读取当前账户下的订单详情。`list_skills` 与 `get_skill` 通过开发 MCP 注册表提供嵌入工作流。

### 报表的交易日与基础货币

报表按**品种自己的交易日**分组、金额统一为**账户基础货币**、年化因子取自**日历**，不再假设 UTC 日 / 24x7 / 365：

- 交易日：`Instrument.Calendar().TradingDay(ts)`（收盘时刻属于当日；两交易日之间取下一交易日，实盘“今日”取上一交易日）。`ormo.TradingDate(cal, ts, prev)` 是封装；`groupByDates` 的日分组、`web/live/portfolio` 的 `get_today_stats`（`/today_num`，今日完成/持仓盈亏）与 `get_statistics`（`/statistics`，日盈亏序列 → 期望值/最大回撤）都按订单品种的交易日。24x7 日历（加密货币）的交易日就是 UTC 日，行为不变。
- 日收益网格：`ormo.NewDayGrid(startMS, endMS, cals...)` = 各日历交易日的并集（含 24x7 成员则每个 UTC 日）；`ormo.CalcDayReturns` 在网格上计算单品种订单的日收益（入场日到出场日逐日，非本品种交易日的网格日沿用上个收盘 → 收益 0）。单位网格仍为 epoch 周期且全部品种为 24x7、或时间框架不是 `1d` 时，用 `ormo.CalcUnitReturnsConv`（单币种账户逐位等于 `CalcUnitReturns`）。
- 基础货币：订单结算币取 `InOutOrder.Currency()`（账本 `OrderLedger.Currency`），`ormo.BaseConv{Base, Rate}`（`biz.RuntimeDeps.BaseConv` 构造：固定 `fx_rates` → 存储的 FX 序列在订单时刻的汇率 → 钱包当前汇率）。每单按其出场时刻汇率折算；基础币或无币种订单不折算。报表的初始权益（`wallet_amounts` 折算）先取运行时价格（基准币与 `pegged_currencies` 为 1），无价格再用同一 `BaseConv` 在首单时刻折算（含固定 `fx_rates`），仍无汇率则报 `no valid runtime price for wallet currency`。**缺汇率不按 0、也不静默跳过**：该币种订单被排除出金额合计并记入 `BTResult.FXUnavailable` / `RowPart.FXUnavailable` / `TradeSummary.FXUnavailable` / `/today_num`、`/statistics` 的 `fxUnavailable`，文本报告多一行 `FX Unavailable (excluded)`。`SummarizeTradesIn(orders, conv)` 不解析符号字符串，订单须同币种或传入 `conv`。
- 年化因子（唯一入口 `opt/metrics.AnnualFactor(endMS, cals...)` → `calendar.DaysPerYear`）：**组合的日频序列建立在所有涉及品种交易日的并集上，因子 = 并集每年的日期数（过去 365 个日期内至少一个日历开市的日期数，按 365 折算）**；只有一个市场时等于该市场每年交易日数（美股约 252、A 股约 243），含 24x7 品种恒为 365（与旧行为逐位一致）。`stats` 的夏普/索提诺只有 `*By`/`*Smart`/`*Adv`（及 `Dec*`）形式，没有默认 252：调用方必须显式给出周期数；`offline.CalcFilePerfs` 用文件自身的采样（观测数 / 已过年数）年化，采样未知时输出未年化的逐期比率。它用于 `CalcMeasuresByReal(.., "1d", factor, ..)`（`BTResult.AnnualDays` 输出，非 365 时指标表显示 `Trading Days / Year`）、`metrics.MeasuresByCurve(curve, factor)` 的 Sharpe/Sortino。
- 观测日收益与分项费用（`opt/result_extras.go`，`BTResult` 内嵌 `DetailExtras`，`detail.json` 版本 1 的增量字段，恒输出、空为 `[]`）：`dailyReturns` 由 `DailyUlcer.ObservationReturns(obsCals)` 在 `collectUlcer` 里从 `dailyEquity` 取观测日（与 `AnnualFactor` 同一日期集：含非 24x7 日历时只留并集交易日，初始权益是基准无收益）相邻收盘的简单收益，前值 ≤ 0 记 0；`metrics.MeasuresByReturns(returns, annualDays)` 用调用方给的年化因子算 Sharpe/Sortino（组合站点用组合日历的 `annualDays`，不用 365）。`feeBreakdown` 由 `collect` 里的 `feeAccumulator` 把每单 `Ledger().EnterFees/ExitFees`（`ormo.FeeItems`）按 `orderBaseRate` 折算累加，`unitemised` = 费用合计（`ExOrder.FeeQuote`）减去分项和（账本没有分项的订单），故六项之和等于 `TotFee`；`daily[]` 把入场费记在入场成交、出场费记在出场成交所在交易日（`ormo.TradingDate` 按品种日历）。`ReplayParams.AnnualDays` 为 0 时仍按 365 年化（离线重放不带日历，调用方应传 `detail.json` 的 `annualDays`）。web/ui 的收益热图、滚动 Sharpe 与对比页跟踪误差仍用常数 √365 年化 `dailyEquity`（`web/ui/src/lib/results/return-stats.ts`），非 24x7 市场口径偏差，需随前端重新打包（`UIVersion`）改为读 `annualDays`。
- 年化来源：`detail.json` 的 `annualDaysSource` 说明 `annualDays` 怎么来的（只增字段，`schema_version` 仍为 1，永远输出）：`calendar`（所有涉及品种的日历都已解析，含 24x7 的 365）、`calendar_unresolved`（有非加密品种没有可解析的日历：`calendar_id` 为空，或命名的日历未装载，`Instrument.Calendar()` 退回 24x7，年化按 365 算）、`calendar_uncovered`（日历有但未覆盖回测末尾）、`no_orders`、`no_bars`（没有订单/K 线，年化取默认 365）。每个未解析的日历 id 在一次回测内只 WARN 一次（`Calendars.Ensure` 对空 id 的非加密品种、`lazyLoad` 对命名但缺失的 id、报告对出现在订单里的品种）。是否在预检阶段硬失败：命名但没有覆盖回测窗口的日历本来就由 `Calendars.Ensure` 报错（`calendars [...] do not cover`）；空 `calendar_id` 的非加密品种只会来自 `Factless()`/迁移行，离线主表模式已用 `ErrFactsMissing` 拒绝，其余路径保持 WARN + 可机读的来源，由调用方决定是否接受。
- 评分报告：`detail.json` 的 `tfScoreMisses`（只增、无低分品种时省略）列出最后一次加载中 K 线评分低于 `min_tf_score` 的品种：`policy`、`symbol`、`minTfScore`、`scores`（周期 → 评分，空表示没有存储 K 线）、`action`（`dropped` 无 Job，`kept_fixed_pool` 见 [04](04_strategy_runtime.md)）。
- Ulcer：`dailyEquity` 仍逐 UTC 日采集；含非 24x7 品种时，`collectUlcer` 经 `calendarUlcer` 只保留 UTC 日期是并集交易日的收盘（初始权益总计入），周末/假日的重复收盘不稀释指数。`UlcerPerformanceIndex` 的年数是日历时间（365.2425 天/年），不随市场变化。
- 拒单：`BTResult.RejectCounts`（`detail.json` 的 `rejectCounts`，无拒单为 `{}`；`dumpDetail` 先 `normalizeDetailShape`，把 `fxUnavailable`、`rejectCounts`、各分组（含行的 `fxUnavailable`）、`drawDowns`、`entLabels`、`entDatasets`、`tfHits` 的 nil 变为空值，文件形状固定；`liquidated*`、`fundShortage`、`ulcerSource`、行的 `market/asset/settle/profitShare` 仍按“出现时才有”省略）按类型化原因码计数（封闭列表 `rule.RejectCodes()`，常量定义在 `market/rule/reject_codes.go`，`strat.Reject*`、`ledger.Reject*`、`rolls`/`orders` 的换月码都是它的别名；文档表由 `TestReportsDocListsEveryRejectCode` 对照），优先取策略状态的计数器（`Enter` 预检、账本拒绝、Hub 丢弃），其次订单管理器的 `RejectCounts()`（键 `symbol code`，按 code 汇总），都没有时退化为历史订单的 `Info[Reject]`；文本报告 `Rejections` 行。
- `web/base/order_excursion.go`：非 24x7 品种的 K 线网格取 `Grid.NextBucket`（`cal.Bind(周期毫秒)`）（跳过午休/休市日），24x7 仍为 epoch 对齐。

## 5. 配置项与外部依赖

### 5.1 Spec / 配置键（与本模块直接相关）
- `run_policy[].engine`：`time_series` 或 `factor`（`config/policy.go`）。
- `execution.mode`：`weights` 或 `events`，因子回测默认 `events`（`engine_factor_backtest.go`）。
- `execution.live_provider`：`banexg` / `hub` / 空值走 Hub；其他值走注册的内嵌绑定（`engine_factor_live.go`）。
- `execution.ts_facade` 已移除：键仍在 `config/shallow.go` 的 `accountExecutionKeys` 白名单中，仅为让 `config/advanced.go:validateAdvanced` 在 `execution` 或 `accounts.<名>` 下出现时（任何取值）报错 `... was removed: the shared order facade no longer exists ... delete this key`，而不是通用的未知字段错误。`runTimeSeriesExecutionAccount`（`engine_ts_embedded.go`）对内嵌生产时序机器人（`env: prod` 且 `live_provider` 为注册的自定义内嵌名，非空、非 `banexg`/`hub`；混合机器人的时序账户同样走此函数）恒走 Hub 门面：`BorrowAccount` 取得账户 → `hub.NewEmbeddedHub(ctx, 账户, 1s)` → `tsHubLocalBridge` → 以 `HubOrderBridge`（`LocalAccount`）构造 runtime（不传 `SharedOrderBridge`）；`EmbeddedHub` 在 runtime 关闭之后关闭，账户仍由原借用者/构建者关闭。时序订单在回测、实盘与 Hub 下都由同一个 `biz/orders.TSOrderMgr` 管理：混合回放经 `runtime.Options.SharedOrderBridge`（仅 `Mode=backtest` 被接受），实盘一律经 Hub 订单桥（`HubOrderBridge`）。同账户混合因子+时序的内嵌机器人（`runFactorsLiveWithStartup`，`engine_factor_embedded.go`）对时序部分走同一 Hub 门面：先 `BorrowAccount` + `NewEmbeddedHub` + `tsHubLocalBridge`，runtime 以 `SharedExecution` + `HubOrderBridge` 构造；因子 runner 仍直接使用 runtime 借用的同一账户（策略 ID 与 TS 桥不同）。账户报价源保持新鲜：桥的 `QuoteContext` 是 `adapter.Observe`，runtime 以它注册账户报价（首次注册生效），**不**套 `account.ReuseRecentQuotes`，因为因子 runner 经 `account.WithQuoteNotBefore` 要求报价观测时间不早于其可执行时间（`factor/account/account_sink.go`）；只有纯时序账户（`runTimeSeriesExecutionAccount`）使用复用包装。默认 socket Hub 下的混合账户（`runFactorHubAccount`）经 `robotTSHubBridge` 让时序部分走 Hub 机器人桥，与纯时序 Hub 机器人一致。带 `"Imported":true` 或 `"Migrated"` 标记的 journal（旧共享检查点导入的产物）被 `TSOrderMgr.loadJournal` 拒绝，须先平仓、撤单并删除该 journal；管理器构造中的 panic 由 `bindTimeSeriesJobs`（纯时序与混合账户都经它绑定 job）转为该账户的启动错误。runtime 自行停止（`rt.Context().Done()`）即结束账户循环，管理器有错误时同时冻结账户。
- `execution.sender_lease_dir`、`execution.store`（`engine_ts_embedded.go` 预检使用；`env: dry_run` 同样要求二者，缺失即报 `requires a durable live ledger`）。相对路径相对于声明该键的配置文件所在目录解析（`Spec.ResolvePath`；`$`/`@` 前缀相对数据目录）。
- `data.pit_policy`：归档的可见性策略（`factor_config.go`，默认 `available-at`）。
- `api_server` 包含 `bind_ip`、`port`、`jwt_secret_key`、`trusted_proxy_header`、`login_guard.{max_failures,window_seconds,lock_seconds,max_lock_seconds,global_per_minute}`、`turnstile.{enable,site_key,secret_key,secret_env}`、`pow_captcha.{enable,max_number,ttl_seconds,challenge_per_minute}`、`CORS_origins`、`allow_unauthenticated_chart_api` 和 `users[].{user,pwd,pwd_hash,allow_ips,acc_roles,exp_hours}`。账户下的 `api_server` 支持 `{pwd,pwd_hash,role}`。
- 实盘 MCP 配置为 `api_server.mcp.{enable,level}` 与 `api_server.users[].mcp_level`。端点默认关闭，启用后权限按全局和当前用户的最低上限计算。默认级别为 `read`，`acc_roles` 验证账户归属，MCP 动作用 `mcp_level` 分级。写审批另需配置 `api_server.mcp.approvals`，见 [配置项](01_foundation.md#配置项与外部依赖)。
- `rpc_channels.*`：`type`、`msg_types`、`accounts`、`keywords`、`retry_delay`、`min_intv_secs`、`disable`、`proxy`；Telegram 另有 `token`、`chat_id`。
- `llm_models.*`：`api_type`（`glm-plan` 或 OpenAI 兼容）、`name`、`base_url`、`api_key`、`timeout`、`timeout_rate`、`concurrency`、`temperature`、`payload`。

### 5.2 CLI 参数（节选）
- 通用：`--datadir`、`--config`（可多次）、`--config-data`、`--no-default`、`--logfile`、`--level`、`--max-pool-size`、`--dlock`、`--cpu-profile`、`--mem-profile`（:6060）、`--net-off`。
- `optimize` / `bt-opt`：`--sampler`（默认 `bayes`，`cli/opt`）、`--opt-rounds`、`--concur`、`--parallel`、`--picker`、`--each-pairs`、`--review-period`、`--run-period`、`--alpha`、`--pair-picker`。
- `web` 使用 `--host`（默认 `127.0.0.1`，Docker 下为 `0.0.0.0`）和 `--port`（默认 8000）。`localhost` 和回环地址可省略 `--password`。其它绑定地址必须指定密码。设置密码时，含 K 线、CSV 和 WebSocket 的开发端路由共用 Basic Auth，且同样套用上述全局同源检查（跨站携带凭据的写请求返回 403），不发送任何 CORS 头，用户名固定为 `banbot`，密码摘要以常量时间比较。认证失败返回 `401` 和 `WWW-Authenticate: Basic realm="BanBot WebUI"`。
- `hub`：`--execution-socket`（绝对路径，受 Unix socket 路径长度限制，见 `06_execution.md`）。
- `web --open`（默认开）：`runWebWithFactory` 经 Fiber `OnListen` 钩子在监听成功后调用 `cliui.OpenBrowser` 打开 WebUI（系统语言为 zh-CN 时带 `/zh-CN`）；`base.OpenURL` 仅在回环地址、非 Docker、有桌面会话（Windows/macOS，或其他系统设置了 `DISPLAY`/`WAYLAND_DISPLAY`）时返回地址，否则不打开。
- `web` 的 MCP 参数为 `--mcp`（默认开）、`--mcp-port` 和 `--mcp-write`（默认开）。`mcp` stdio 接受 `--datadir`、`--project-dir`、`--config`、`--config-data`、`--tz`、`--logfile`、`--level` 和权限参数 `--read-only` 或 `--mcp-write`。
- `hub` 与含时序策略的 `trade` 的配置必须含 `time_start`：`Config.Apply`（`config/overrides.go`）在 `run_policy` 为空或含时序策略时要求时间范围，缺少 `time_start`/`timerange` 时返回 `` `time_start` in yml is required ``。
- 因子与时序：`backtest --mode weights|events`、`trade --dry-run --live-provider`。

### 5.3 环境变量
- `BanDataDir`、`BanStratDir`：Web 回测子进程继承（`workspace/task/sched`）。
- 子进程不经环境变量传递控制面设置：工作台 worker 的参数由 `sched.OptimizeArgv` 生成，设置写入任务目录的 `workbench.json` 并以 `--workbench-spec @<path>`（隐藏）传入；机器人生命周期日志默认开启，`--no-lifecycle`（隐藏）关闭；订单生命周期用 `backtest --order-lifecycle`。`entry` 不读取这类环境变量。

### 5.4 外部服务
- banbot 官网 token 接口 `https://www.banbot.site/api/banconn/token`（`notify/channel/telegram_transport.go`），用于 Telegram 仪表盘模式。
- 发布资源 GitHub / Gitee `dist.zip`（`web/ui/run.go`）。
- Telegram Bot API、企业微信 API、SMTP、通用 Webhook。
- 交易所（经 banexg，间接经 biz/execution 使用）。
- `go build`（开发 Web 的构建接口，`web/workspace/editor` 的 `GoBuild`）与 `go tool dist list`需要本机 Go 工具链。

## 6. 与其他模块的交互边界

- `entry` → `config`（Spec、Snapshot）、`runtime`（Process、Runtime）、`biz`、`strat`、`data`、`live`、`opt`、`execution`、`factor/runner`、`web`、`notify/channel`。`entry` 是唯一做装配的地方，下游组件通过 `RuntimeDeps` 接收依赖。
- `opt` → `biz`（订单管理、钱包）、`strat`（任务与策略状态）、`data`（第三方序列）、`orm/ormo`（订单）、`config`。`opt` 通过 `BacktestFactory` 与 `entry` 解耦。
- `web/dev` → `opt`（以子进程方式运行回测）、`orm/ormu`（任务、报告）、`config`、`data`（`RuntimeDeps`）。
- `web/live` → `biz.RuntimeDeps`、`strat`、`orm/ormo`、`exg`（下载交易记录）、`base`（K 线与 WebSocket 复用）。
- `notify/channel` → `config`、`notify`、`pkg/banio`（仪表盘 ClientIO）、`btime`；不依赖 `biz`，订单/钱包/脚本经 `notify` 端口由 `runtime` 装配注入。
- `web/agent/model` → `config`（`config.LLMModelConfig`）；仅 `web/agent` 与 `cli/tool/inspect.go` 使用，`config` 不依赖它。
- 进程级状态与静态注册表（均为 `internal/registry`，重复注册报错、`MustRegister` 用于 init、需要时 `Unregister`）：`notify/channel` 的渠道注册表（`RegisterChannel`）与 webhook 客户端/企业微信凭据缓存（`GetOrCreate`）、`opt` 的 `RegisterPairPicker`/`RegisterFactor` 注册表与 `opt/search` 采样器/选择器与 `entry` 的 `factorLiveBindings`。命令组/命令属于 `cli.App`，熔断开关、进程登记、脚本注册表（`script.SharedSet`，同一 `Root` 内按数据目录共享）属于 `entry.Root`；`entry` 的脚本主机状态（运行时依赖 `deps`、`allow_real_account`、预授权守卫及其锁）归 `scriptShared`，由 `Root` 持有，不再是包级变量。
- 边界规范：`AGENTS.md` 要求交易所差异全部在 banexg 内处理，本模块不含交易所分支。

## 7. 扩展与修改指南

### 7.1 新增 CLI 命令
- 在 `cli/<group>` 中定义命令的 `Options`（嵌入 `cmdkit.Common` 与所需 flag 组，实现 `Bind`/`Validate`），用 `cmdkit.Command` 构造命令，再在 `registerBuiltInCommands`（`cli/cli.go`）中挂载；或在嵌入场景用 `App.AddCommand`/`AddCommandFactory`。
- 配置型命令应通过 `openExplicitEntrySession*` 装配（得到 `config.Spec`、`runtime.Process`、市场与 `Runtime`）；配置只经快照读取，`config` 包没有保存配置的包级变量。
- 别名直接设置 `cobra.Command.Aliases`。注意 `cmp_orders`、`collect_opt` 等别名挂在 `tool` 组下，不会出现在根命令。
- 若 Web 工作区要回放某命令的参数，须按 `--flag value` 写入任务记录，并同步更新 `cli/cli_test.go` 的“工作区任务参数可被 cobra 解析”测试（`TestWorkspaceTaskArgsParseAsCobraFlags`）。
- 面向 worker 的内部开关用隐藏 flag（如 `--workbench-spec`、`--no-lifecycle`），不要新增环境变量通道。

### 7.2 新增或替换因子实盘 provider
- 用 `RegisterFactorLiveBinding(name, factory)`（`engine_factor_live.go`）注册，factory 必须返回完整的 `FactorLiveBinding`（账户、传输、`TS.Bridge`、Absence、funding 校验）。
- 只需 stock SDK 能力时，用自定义名注册 `entry.NewBanexgLiveBinding`（`embedded_banexg_binding.go`）并设 `execution.live_provider: <名>`，账户即走内嵌执行路径。内嵌入口（`engine_ts_embedded.go`）：拒绝已声明的 `leverage`（须在交易所侧设置）；Bridge `QuoteContext` 与账户注册的报价源均经 `account.ReuseRecentQuotes(adapter.Observe, EmbeddedQuoteReuse)` 包装（1 秒内同品种复用），因子路径仍抓取新报价；入口自身不轮询资金费，由账户私有报告 worker 恢复（见 `06_execution.md`）。
- 时序账户复用同一绑定结构（`prepareMixedLiveBinding`），新增字段需同时考虑 `runTimeSeriesExecutionAccount` 的校验（`engine_ts_embedded.go` 起）。

### 7.3 新增优化采样器
- 在 `opt/search` 用 `RegisterSampler(name, factory)` 注册（实现 `Sampler`：`Ask(n)`/`Tell`，结果按 ask 顺序告知）；`cli/opt` 中 `--sampler` 的帮助文本和 bandoc 的优化指南同步更新。
- 不要用 `panic` 处理非法名称。

### 7.4 新增回测报告指标
- 在 `BTResult`（`result.go`）中增加字段，由 `ReportDeps`（`NewReportDeps(biz.RuntimeDeps)`）提供数据；不要引入包级状态。
- 若影响 `run.json` 或报告结构，同步检查 `web/workspace/task/collect.go`、`web/workspace/report/unified.go` 的结果收集与前端读取。

### 7.5 新增开发 Web API
- 新接口优先写成 `op.Operation`（入参结构体用 `json`/`query`/`validate` tag），加入 `DevServer.readOps()`/`apiMounts()`，`RegAPI` 用 `op.Fiber` 挂载；需要 MCP 工具时用 `op.MCP` 注册同一个操作。随后运行 `go generate ./web/opgen`。流式回复（文件、HTML 页）让处理函数返回 `op.Reply`（`op.Stream`/`op.Document`），仍是 `op.Operation`；只有 WebSocket 升级与 multipart 上传在 `RegAPI` 直接登记 Fiber 处理器。
- 处理用户路径时必须做包含校验：参考 `workspace/task` 的 `PathWithin` 与 `filepath.IsLocal`。`editor.Project.ParsePath`/`FileOp` 等文件操作入口必须经过该校验，禁止路径穿越与符号链接逃逸。

### 7.6 新增实盘 API
- 账户维度接口写成 `common.AccountOp(h, meta, fn)`（`web/live/common/ops.go`，函数签名带账户、入参结构体、出参结构体），加入所属领域包的操作列表（`dashboard.DashboardOps` 同时是 MCP 工具，`orders.DashboardOnlyOps`/`orders.ControlOps`/`safeguard.ConfigEditOps` 仅 REST，`dashboard.ToolOps` 含仅 MCP 的工具；汇总在 `gwlink.Link.ApiMounts`），写操作用 `common.AccountWriteOp` 声明角色，运行 `go generate ./web/opgen`；新增路由必须同时在 `web/live/route_audit_test.go` 的 `liveRouteTable` 登记分级，否则 `TestLiveRoutesAreClassified` 失败；仍手写的路由（`strat_call`、WebSocket、MCP HTTP、网关协议端点、Agent 对话）放在 `RegApiBiz` 下并使用 `WrapAccount`；公开接口放 `Access.PublicOps`（`access/auth.go`，经 `RegApiPub` 挂载，`/strat_call` 除外）。只读历史曲线类接口（如 `equity_curve`）用 `OrderReadConn` 读订单库，不占用写连接。
- `/api/kline` 与 `/api/ws` 仅放共用图表接口，两组可由实盘兼容配置公开。账户动作使用 `/api/bot` 及对应角色校验。

#### 实盘 MCP

`POST /api/mcp` 使用实盘 API 的同一监听地址。每个请求携带 `X-Authorization: Bearer <JWT>` 和 `X-Account`，复用 JWT 用户、允许 IP、账户权限及单账户机器人校验。`MCP-Client-Name` 可指定审计客户端名，缺省使用 `User-Agent`，两者皆空时使用 `mcp`。注册入口在 `web/live/access/mcp_auth.go`，工具通过 `web/mcp.Registry` 直接调用 live 服务。

| 最低级别 | 工具 | 写审批 `actions` 值 |
| --- | --- | --- |
| `read` | `get_bot_info`、`get_balance`、`get_account_snapshot`、`list_orders`、`get_performance`、`list_strat_jobs`、`get_config`、`tail_log`、`get_exec_status`、`get_hub_diagnostics`、`get_risk_summary`、`query_series`、`list_exchange_orders`、`list_incomes`、`get_exchange_symbols`、`get_private_exchange_data`、`get_operation`、`list_operations`、`get_inspect_result`、`get_order_detail`、`get_order_lifecycle`、`get_shutdown_progress`、`get_factor_state`、`get_trade_diagnostics`、`query_audit` | |
| `read` | `get_kill_switch` | |
| `operate` | `trip_kill_switch` | |
| `operate` | `set_trading_switch`、`close_order` | `pause_entries` / `resume_entries`、`close_order` |
| `trade` | `close_all_orders`、`force_enter`、`set_job_params`、`set_job_enabled` | `close_all_orders`、`force_enter`、`set_job_params`、`enable_job` / `disable_job` |

MCP 级别控制工具发现与调用。写工具仅在启用审批、运行时为 `dry_run` 且精确规则放行时创建审批记录。传入 `confirm: true` 会被拒绝。`idempotency_key` 为 1–128 字节，不能包含空白或控制字符。节点、账户和申请人相同的同键、同动作、同参数请求返回原审批，异参返回冲突。预览响应包括 `account`、`node`、`action`、`confirmation_required`、`approval_id`、`approval_url`、`expires_at_ms`、`preview` 和 `status`。审批有效期为两分钟。账户入场开关支持恢复或暂停 1 至 168 小时。

读结果的 `source` 包含版本、时区及适用的任务 ID、时间边界和下一页游标。列表统一用 `{cursor, limit}` → `{items, next_cursor}`（`op.PageIn`/`op.Page`，上限由 `Meta.Paging` 声明，超出为 `invalid_argument`；`source.next_cursor` 与回包同值）：`list_orders`（`web/live/portfolio.BotOrder`，同样用于 `order_detail` 与 Agent 订单读取）的每项除订单字段与 `curPrice` 外带 `enter_intent` 与（有出场腿时）`exit_intent`（`ormo.LegIntent`：`is_exit`、`position_side`，引擎在创建腿时的角色，不由站点推断），其游标是上一页最后订单 ID（按 ID 倒序），`query_series` 的游标是上一页最后一行时间（保留原始 `Values`），`tail_log` 的 `limit` 是字节数、游标是向文件头方向的偏移（回包另有 `start`），诊断类（`get_order_lifecycle`、`get_factor_state`、`query_audit`）的游标是偏移，内容是机器人的进程日志。配置工具只公开运行概要及所选账户的禁交易标记。

新增诊断读取当前授权账户的订单、成交统计、因子状态、停机快照和远程命令审计。`get_order_lifecycle`、`get_factor_state` 和 `query_audit` 传 `offset` 与 `limit` 分页，单页最多 200 条。审计覆盖最近 200 条匹配记录并省略调用者字段。

#### 审批 JSON API

已认领的审批在写入前仍受有效期和紧急阻断约束。若平仓批次已提交部分目标，回执保留 `partial` 状态和逐目标结果。

恢复开仓成功时，审批详情回执用 `entry_until_ms: 0` 表示已允许开仓。仪表盘用当前语言展示回执、Hub 证据和审批原因，预览中的内部目标指纹只用于服务端复核。

`/api/bot/approvals` 使用仪表盘 JWT 和 `X-Account`。账户 `admin` 可查看当前节点与账户的审批记录，其余用户仅可查看自己申请的记录。审批人必须是区别于申请人的同账户 `admin`，批准及拒绝均需重新输入审批人自己的仪表盘密码。

| 路由 | 契约 |
| --- | --- |
| `GET /api/bot/approvals?cursor=&limit=`（`list_approvals`） | 游标分页（`next_cursor`，`limit` 最大 50，缺省 50，按账本行倒序），每项（含详情与决定响应，类型 `approval.View`）另有 `rule_ref`（匹配规则 id，未匹配为 null）、`daily_used{notional,calls}`（申请人当日已用）、`daily_limit{notional,calls}`（规则未配置日限额时为 null）与稳定的 `reason_code`（有 `reason` 时给出：`kill_switch`、`principal_paused`、`daily_limit`、`rule_order_limit`、`rule_cumulative_limit`、`rule_reduce_only`、`rule_not_active`、`rule_symbol`、`rule_strategy`、`rule_param`、`preview_changed`、`approval_expired`、`authorization_changed`、`targets_unconfirmed`、`execution_unconfirmed`、`dispatch_interrupted`、`remote_command_limit`，其余为 `other`），`reason` 文本不变。返回 `enabled`、`can_approve`、`can_verify`、`pending_count`、`real_account`、`kill_switch`、`items` 与 `next_cursor`。`pending_count` 统计未过期的待审批记录。 |
| `GET /api/bot/approval_rules`（`list_approval_rules`，同一操作也是 MCP 工具） | 当前账户适用的审批规则只读视图（任意可访问该账户的登录用户，不含密钥，`Cache-Control: no-store`）：`{account, real_account, approvals_enabled, kill_switch, slippage_buffer, ttl_seconds, window_seconds, rules[]}`。每条规则 `{id:"rule-N", index, principal, account, actions[], pairs[], strategies[], max_order, max_cumulative, daily_max_notional|null, daily_max_calls|null, max_calls, max_in_flight, valid_from_ms|null, valid_until_ms|null, reduce_only, allow_symbols[]|null, allow_params|null, status:"active|not_started|expired", used_today:{notional,calls}, used_window:{notional,calls}}`。用量由 `approval.Store` 的 `DailyUsage`/`WindowUsage` 汇总，与派发认领事务扣额用同一查询（UTC 日，已失败/失效/过期/拒绝的不计；窗口为滚动 1 小时，所有状态都计）。MCP 同名只读工具 `list_approval_rules`（`read`）返回相同内容（`data` 即该对象），实盘 Agent 的模型可直接看到（仅限额，不含持仓）。 |
| `GET /api/bot/approval?id=`（`get_approval`） | 按 32 位小写十六进制 ID 读取详情，包括预览、状态、时间戳、可用的回执、`evidence` 和 `reconciliation`。 |
| `POST /api/bot/approval/approve`、`POST /api/bot/approval/reject`（`approve_approval`、`reject_approval`） | 请求体 `{id, password}`，`password` 非空。批准先持久化派发状态再异步执行。拒绝记录 `rejected`。 |
| `POST /api/bot/approval/verify`（`verify_approval`） | 使用相同密码校验。与申请人不同的同账户 `admin` 可将尚待人工核实的记录标记已核实。响应返回更新后的详情。账本中同一事务写入核实人、时间和独立审计行。 |

不可见或无效 ID 返回 `404`，权限不足或禁止批准返回 `403`，密码无效返回 `401`，请求体无效返回 `400`，过期、状态冲突或预览失效返回 `409`，超限返回 `429`，审批库故障返回 `503`。阻断时，已初始化审批库的记录仍可读取，符合条件的管理员仍可拒绝待审批记录或核实结果。

对账结论 `reconciliation.conclusion` 为 `executed`、`not_executed` 或 `needs_review`。结论包含 `source` 和 `checked_at_ms`，人工核实后包含 `verified_by` 和 `verified_at_ms`。人工标记保留 `unknown` 和原结论。已核实记录可查阅，重复核实返回 `409`。

#### 真实账户审批与熔断

默认关闭。`api_server.mcp.allow_real_account: true` 且 `approvals.enable`、单一可交易账户同时满足时，`web/live/safeguard` 才对真实账户放行（`ApprovalEnvOK`；`ApprovalDryRun` 仍只表示模拟盘，脚本环境依赖其原意）。放行的闸门：审批服务初始化、`Service.ReconcileAll`、`GET approvals` 的 `enabled`/`can_approve`、`verify`、批准与派发的 `authorize`、`Service.Request`、`DispatchApprovedMCP` 与 `checkMCPBoundary`。任一前置条件缺失或规则缺少硬限额时，启动日志逐条给出原因并保持关闭，不阻止 API 启动。配置键与限额见 [配置项](01_foundation.md#配置项与外部依赖)。

- **额度**：`max_order`（单笔）、`max_cumulative`（滚动一小时）校验在 `approval.Violation`；`daily_max_calls`、`daily_max_notional`（UTC 日）在 `approval.Store.Transition` 的派发认领事务内检查，并发批准不会超额。`failed`、`stale`、`expired`、`rejected` 释放日额度，`dispatching`、`unknown` 继续占用至对账。名义金额含滑点缓冲，批准前与每笔写入前用最新价重算，超出已批准预览即 `stale`（`preview_changed`），违反规则则 `failed`，原因形如 `rule_order_limit`、`rule_reduce_only`、`rule_not_active`、`rule_param`。
- **自动保护**：真实账户上，存在未核实的 `unknown`，或 `dispatching` 超过两分钟的审批时，该申请人的新请求与批准返回 `principal_paused`（HTTP `423`），由管理员 `verify` 后解除。对账只认订单管理器、远程幂等结果和审计证据，没有证据保持 `unknown` 并发 `unknown` 通知。连续失败触发熔断见配置键说明。
- **熔断**：`GET /api/bot/kill_switch`（`get_kill_switch_status`，`Safeguard.KillSwitchOps`）返回 `{on, reason, by, at_ms, can_trip, can_reset, block_marker, approvals_enabled, real_account}`。`POST /api/bot/kill_switch`（`update_kill_switch`，请求体 `action` 为 `trip|reset`，`reason`、`password` 有长度上限）请求体 `{"action":"trip","reason":"…"}`（任意 `admin`/`operate`/`trade` 账户角色）或 `{"action":"reset","password":"…"}`（仅 `admin`，重新输入自己的密码；真实账户上 `blocked` 配置或 `mcp-approvals.block` 仍存在时返回 `409`）。其它状态码：无写角色触发 `403`，密码错 `401`，缺密码或未知动作 `400`。`GET /api/bot/approvals` 另附 `real_account` 与 `kill_switch`。MCP 工具 `get_kill_switch`（`read`）、`trip_kill_switch`（`operate`，参数 `reason`）供 Agent 自我保护，没有复位工具。熔断期间 MCP/脚本写入、审批创建、批准（`423 kill_switch`）和派发（`kill_switch`，批次中途触发时后续目标不再提交）均被拒绝；仪表盘与 Telegram 的人工平仓不受影响。真实账户启动时 `blocked` 配置或阻断文件存在即触发熔断，运行中文件出现由 10 秒对账循环触发。
- **真实账户上的写工具**：`force_enter` 必须有正的 `legal` 单笔与累计上限并要求交易对有当前价，`reduce_only` 规则不放行；`set_job_params` 仅限策略声明区间，规则可用 `allow_params` 进一步限定；`close_*` 只减仓；`resume_entries`、`enable_job` 同样受熔断约束。

MCP 申请人可用 `list_operations` 发现同一节点与账户内自己最近的 50 条审批记录，字段为 ID、动作、状态、创建和到期时间。再用 `get_operation` 的 `id` 参数查询详情。状态包括 `pending`、`rejected`、`expired`、`stale`、`dispatching`、`succeeded`、`failed`、`partial` 和 `unknown`。`unknown`、`partial` 或由订单管理器结案时，详情展示可用的本地 Hub 证据。账户级审计查询省略审批 ID。批准、拒绝和人工核实均由仪表盘提交。查询与对账均不触发派发。执行和持久化细节见 [MCP 写入审批](05_biz_orders_live.md#mcp-写入审批)。

`get_inspect_result` 和 `banbot://live/v1/inspector/latest` 读取 `X-Account` 选定账户已保存的巡检快照。未配置或无快照时返回 `available: false`。有快照时返回采集时间、已知巡检代码与计数，区分巡检发现和不可用项。读取不触发巡检。

#### 独立只读 MCP 网关

`banbot mcp gateway --config /path/to/gateway.json` 只加载网关 JSON，监听默认 `127.0.0.1:8010`，仅允许数字回环地址。非回环监听须显式设置 `behind_trusted_proxy: true`，并在部署网络中限制为仅可信代理可达。`POST /api/mcp` 使用无会话的 Streamable HTTP JSON 响应，每个请求携带 `Authorization: Bearer <token>`，带 `Origin` 的请求被拒绝。远程客户端通过 HTTPS 反向代理接入。

网关配置包含 `listen`、`audience`、`token_file` 及 1 至 32 个 `nodes`。每个节点有唯一 `id`、`url` 和独立凭据来源 `token_env` 或 `token_file`。URL 必须为 HTTPS origin 或数字回环地址的 HTTP origin。网关拼接固定的 `/api/mcp/gateway-read`，禁用代理环境变量及重定向。`timeout_ms` 默认 3000，范围 1–15000。`max_concurrency` 默认 4，范围 1–16。`max_page_size` 默认 100，范围 1–200。`cache_ttl_ms` 默认 2000，范围 0–30000，设为 0 时禁用缓存。

客户端令牌清单只存 SHA-256 摘要。每条记录绑定 `subject`、`audience`、`issued_at`、`expires_at` 及 `grants` 节点到账户列表。令牌最长有效期由网关配置 `max_token_hours` 决定（默认 24，范围 1–720，即最长 30 天），超出的记录使清单无效；每次请求重读清单并检查 `revoked_sha256`，文件不可读或无效时拒绝请求。记录可选 `write_actions`（节点到写工具名列表，键必须出现在 `grants`），见下文写申请透传。客户端令牌不得带节点令牌前缀 `bbn_`。部署者用原子替换更新清单。节点凭据加载于进程启动时，轮换需重新加载节点入口和网关。

机器人通过 `api_server.mcp.gateway_read` 启用独立节点入口，配置 `token_env` 或 `token_file` 和 `grants` 主体到账户列表。只为显式绑定在单账户运行时的账户服务。节点独立校验专用凭据、原始主体、账户和工具白名单，账本绑定的账户也须一致。每节点同时最多处理四次读取。脱敏配置省略 `gateway_read`。普通仪表盘及嵌入式 MCP 继续使用原有 JWT 鉴权。

`list_nodes` 列出客户端获准的节点和账户及各节点配额。其余工具要求显式 `node`、`account`，包括 `get_bot_info`、`get_balance`、`list_orders`、`get_performance`、`list_strat_jobs`、`get_exec_status`、`get_risk_summary`。余额读取现有快照，账本估值依赖本地价格。订单省略策略自定义元数据，策略版本限定在账户的任务范围，未平订单按品种、周期和策略一次遍历计数。订单使用顶层 `source.next_cursor` 作为下一页的 `cursor`，游标为 `null` 表示已到末页。成功结果的 `data` 包含 `node`、`account`、节点开始读取的 UTC 时间 `data_at`、网关完成取数的 UTC 时间 `updated_at`、`cached`、节点 `source` 及节点 `data`。旧节点的 `data_at` 为 `null`。

节点读取使用网关发来的 UTC 截止时间，同时限制本地执行最多 3 秒，SQLite 订单读取沿用这一 context。未发送截止时间的网关使用节点本地上限。网关与节点分别校验绩效查询时间窗，最多 31 天。节点最多读取 5,000 条匹配订单和 10,000 条关联子订单，超额时返回 `read_limit`，可缩短查询时间或筛选交易对。范围内的查询使用全部匹配结果计算绩效。

缓存按节点、令牌摘要、主体、账户、工具和参数隔离，每节点最多八个成功结果，每个节点响应最多 1 MiB。命中时网关先校验客户端令牌，再向节点确认当前授权。节点拒绝授权时，立即清除该节点相同主体和账户的全部缓存，并丢弃该次授权失效前发起的在途结果。节点不可用时返回错误。通过确认的缓存结果保留原始 `data_at` 和 `updated_at`。旧节点收到确认请求后执行完整读取，网关返回最新结果并标记 `cached: false`。缓存确认计入网关节点并发配额。节点调整授权后需重新加载节点入口配置。

网关工具错误使用共用 MCP 错误契约。过载返回 `rate_limited`，超时或不可用节点返回 `unavailable`，两者都提供重试标记与间隔。节点错误详情在网关内脱敏。Docker 镜像与配置见 [docker/gateway.md](../../docker/gateway.md)。

##### 反向注册节点（`banbot.node.v1`）

网关配置可加 `node_token_file`（节点令牌清单，文件缺失视为空清单）使机器人主动出站注册，静态 `nodes` 拉取模式与之并存，二者至少配置一个，注册节点 ID 不得与静态节点相同。`GET /api/node/ws`（WebSocket，子协议 `banbot.node.v1`）用 `Authorization: Bearer bbn_…`（无法设头时可用 `bearer.<token>` 子协议）认证；带 `Origin` 的请求被拒绝。WebSocket 路径不受 `Serve` 的 Read/WriteTimeout 约束：升级后清除连接期限，改用帧级读写期限与心跳。

节点令牌清单为 `{"node_tokens":[{sha256,node_id,accounts,label,dashboard_url,issued_at,expires_at}],"revoked_sha256":[]}`，只存 SHA-256，最长 366 天，与客户端令牌清单分文件、分前缀（节点 `bbn_`、客户端建议 `bbc_`），且不得与静态节点凭据相同。`banbot mcp gateway node-token issue --file F --node-id ID --account A [--label L --dashboard-url U --days 90]` 创建并仅打印一次明文；`node-token revoke --file F --node-id ID` 撤销该节点全部令牌。握手后每 5 秒复检令牌，撤销、过期、节点或账户变化会发送 `bye{code:"revoked"}` 并断开。

帧为单个 JSON 文本帧（≤2 MiB）`{type,id,...}`：
- `hello`：节点先发 `{v:1,node_id,label,accounts,dashboard_url,bot_version,write_actions,max_inflight}`，`node_id`/`accounts` 须落在令牌绑定内，否则 `bye{code:"rejected"}`；网关应答 `{v:1,node_id,label,accounts,ping_interval_ms,offline_after_ms,max_inflight,server_time_ms}`。令牌清单中的 `label` 优先于节点自报的 label。
- `req`（网关到节点）：`{id,name,arguments,subject,account,authorize_only,write,deadline,nonce,ts}`。`id` 为连接内唯一，`res` 靠 `id` 关联，可乱序并发。
- `res`（节点到网关）：`{id,status,ack,body}`，`status` 沿用只读 HTTP 端点语义（200、204 加 `ack:true`、400、403、409、413、429、500），`body` 为 `mcp.Result` 加 `data_at`。
- `ping`/`pong`：网关每 15 秒 ping，超过 45 秒无任何帧判离线；节点同样以 45 秒无帧判断网关失联。`bye{code,reason}` 任一方可发。

同一 `node_id` 再次上线时，网关向旧连接发 `bye{code:"replaced"}` 并断开。离线时清除该节点缓存，在途请求返回可重试 `unavailable`（`stage:"offline"` 或 `execution`）。每次上线新建节点对象，并发槽取节点 `max_inflight` 与 4 的较小值，沿用只读路径的缓存与授权确认逻辑。`list_nodes` 每项含 `node`、`label`、`mode`（`pull`/`link`）、`online`、`last_seen`、`accounts`、`write_actions`（令牌被授予的写工具）及限额。

机器人侧 `api_server.mcp.gateway_link`：`enable`、`url`（`wss://` 来源，仅回环允许 `ws://`，`https://` 自动转 `wss://`）、`node_id`、`label`、`token_env`/`token_file`（须为 `bbn_` 节点令牌，且不得等于 `jwt_secret_key`）、`dashboard_url`、可选 `grants`（主体到账户白名单，空表示接受网关已授权的任何主体）、`write_actions`（接受转发的写工具，空表示不接受写）。仅在运行时绑定单账户时启用，多账户机器人每账户运行一个节点进程各用一个节点 ID 与令牌。连接实现位于 `web/live/gwlink/gateway_link.go`，指数退避 1 秒至 60 秒并带抖动，稳定 30 秒后复位，令牌每次连接重新读取。脱敏配置省略 `gateway_link`。读请求复用 `registry.Call(mcp.Read)`，只放行 `gateway.IsAccountRead` 工具，沿用 `gateway_read` 的账户、账本绑定与错误脱敏规则。

##### 聚合只读工具

`get_fleet_overview`（在线状态、余额、风险）、`get_fleet_risk`、`list_fleet_orders`（每节点最近订单，`status`、`limit≤50`）并发扇出（全局并发 8，且各自占用节点并发槽），可用 `nodes` 限定子集。结果 `{partial, nodes:[{node,account,label,online,last_seen,data_at,data,error}]}`；节点离线、忙或失败时该项带 `error`、`partial:true`，其他节点结果照常返回。

##### 写申请透传

令牌 `write_actions` 非空时网关额外暴露写申请工具：`set_trading_switch`、`close_order`、`close_all_orders`、`force_enter`、`set_job_params`、`set_job_enabled`、`propose_script_preauth`、`trip_kill_switch`，以及 `get_operation`、`list_operations`（任一写授权即隐含）。工具集为封闭集合，网关不提供也不转发 approve、reject、execute 或重置熔断。`trip_kill_switch` 作为自我保护允许经网关触发。网关拒绝 `confirm:true`。

转发帧带 `write:true`、随机 `nonce` 与 `ts`。机器人先校验 `ts` 与（以 hello 的 `server_time_ms` 校正后的）本地时间相差不超过 60 秒，再对帧 `id` 与 `nonce` 做两分钟去重（重复返回 409），然后按 `write_actions` 配置放行，最后以 `mcp.Trade` 调用本地注册表。申请人为 `gateway:<subject>`（actor 为 `gateway:<subject>/<node_id>`），由本机 `api_server.users` 中同名用户与 `approvals.rules` 的 `principal` 决定能否建立申请，审批仍须本地管理员在 dashboard 完成。响应中的 `approval_url` 由网关改写为 `dashboard_url`（令牌清单优先，其次 hello）加原路径，并附 `approval_notice`；无 `dashboard_url` 时去掉该链接。写调用超时返回可重试错误，以 `idempotency_key` 安全重试。节点错误只保留 `code/stage/field/reason`（截断）。静态拉取节点不支持写。

##### 配对令牌

网关配置 `pairing_file`、`public_url`（对外来源）与 `admin_token_env`/`admin_token_file` 后启用 `web/mcp/pairing` 令牌：`POST /api/connect/exchange` 兑换一次性配对码（限速由配对包负责，`behind_trusted_proxy` 时取最后一个 `X-Forwarded-For`）；`POST /api/connect/code` 需管理员令牌，请求体为 `pairing.CodeRequest`（`level`、`client`、`ttl_hours`、`lang`、`label`、`scope`=节点 ID），返回 `pairing.CodeResponse`（含可粘贴提示词、`server_name:"banbot-fleet"`、`url:<public_url>/api/mcp`）。命令行 `banbot mcp gateway pair --config F --level read|operate|trade --client C [--node N]` 调用后者。配对令牌受众为 fleet，按注册节点令牌清单授予账户，`scope` 为空表示全部注册节点，不覆盖静态拉取节点。`operate` 授予 `set_trading_switch`、`close_order`、`trip_kill_switch`、`get_operation`、`list_operations`，`trade` 授予全部写申请工具，`read` 无写入。令牌寿命受 `max_token_hours` 限制，每次请求由配对包校验与撤销。

协议 serverInfo 名与客户端条目名一致：研究端 `banbot-research`，单机器人 `banbot-live-<账户名>`，网关 `banbot-fleet`（`mcp.Registry.SetServerName`），`banbot mcp doctor` 接受 `banbot` 与 `banbot-*`。

### 7.7 新增通知渠道
- 实现 `Channel`（内嵌 `WebHook` 即得队列与生命周期），在 `init` 中 `RegisterChannel("<type>", factory)`；工厂拿到 `Deps`（`Session`、`Mailer`）与配置项，无需改 `buildChannels`。
- 字段解析参考 `webHookItem`（`webhook.go`）。模板变量由 `FormatWithMap` 渲染，`msg` 中的 `account`、`type`、`name` 可用。

### 7.8 修改前端 web/ui
- 新增或调整页面时沿用 `src/lib/ui/` 的页面骨架与 `src/style.css` 的令牌，不写死色值；导航入口在两端 `+layout.svelte` 的 `navGroups` 中登记。新增文案用 `node scripts/add-msg.mjs <key> "<中文>" "<English>"` 同步写入两种语言。
- Dashboard 导航在 `dry_run` 账户下显示订单和配置，隐藏返佣和工具。订单页 `/dash/order` 在此模式下仅显示机器人订单。
- 前端修改后需编译打包，并更新 `core/data.go` 中的 `UIVersion`（AGENTS 通用要求），否则已部署的 `uidist` 不会被替换。
- 提交前 `npm run lint`（prettier + eslint，0 错误）、`npm run check`、`npm run build` 与 `node --test` 的纯函数/脚本测试（`src/**/*.test.mjs`、`scripts/*.test.*`）须全部通过；eslint 禁用须带理由并限定到行。
- 前端 API 请求集中在 `src/lib/netio.ts`；页面路由与行为约定见 [web/ui/README.md](../../web/ui/README.md)。

### 7.9 新增 LLM 提供方
- 在 `createChatModelFromConfig`（`web/agent/model/model.go`）按 `api_type` 分支；非 OpenAI 兼容协议参考 `glm.go` 实现 `model.ToolCallingChatModel`。

### 7.10 易踩坑
- 发布版本使用 `git tag`，先修改 `core/data.go` 的 `Version`。
- 工作台与回测任务仍以子进程运行 `banbot optimize|backtest`；优化进程内部不再起子进程。
- Web 回测任务通过 `strings.Split(task.Args, " ")` 构造子进程参数（`workspace/task/sched/backtest.go`），路径中不能含空格。
- QuestDB WAL 为写后读模型。`entry/series.go` 已使用 `series.WaitForSeriesCoverageVisible` 等待可见性，新增“写入后立即判断/删除/重命名”的逻辑必须同样等待。
- 实盘路径不应绕过订单管理器与 `account.SharedAccount`，否则会破坏账户归属与对账。
- `cli`、`entry`、`web`、`notify/channel` 的后台 goroutine 经 `internal/goroutine`（`Go` 受运行管辖，`Detached` 尽力而为，`Capture`，`Sink` 汇报 panic）启动；`context.Background()`/`TODO()` 只出现在组合根（`main.go`、`cli/`、`entry/`），`web`、`notify/channel` 等下层沿用调用方的 ctx；时间走 `btime` 或注入的函数值，直接 `time.Now` 须在 `internal/archtest/xc7_timenow_allowlist.txt` 登记（`TestGoroutineLauncher`、`xc7_test.go` 守卫）。
- **`*errs.Error` 与 `error` 不可混用**（仓库级门禁 `scripts/typednil_test.go` 见 `01_foundation.md`「常见易踩坑」；新增违规必须修复或登记白名单）：`rt.NewFactorLiveProvider`、`live.NewShell`、`shell.StartWebAPI` 返回 `*errs.Error`。把它的结果赋给 `error` 类型变量（例如函数里已有的 `err`）会把 nil 指针变成非 nil 的 `error` 接口，机器人在启动后立即以空错误退出。必须用专用变量（如 `providerErr`、`traderErr`、`apiErr`）接收；`entry/typed_nil_error_test.go` 对 `engine_ts_hub.go`、`engine_ts_embedded.go` 中 `NewFactorLiveProvider` 的赋值做了静态检查。
- 时序机器人的运行循环（`runTimeSeriesHubAccount`）返回前会记录原因告警 `time-series robot stopping: ...`：`entry context ended`（入口 context 取消）、`runtime ended`（runtime 结束，带 `hubRobotRuntimeError`）或 `market data subscription ended`（行情订阅出错）。取消会被上游当作正常停止，排查退出原因看这条日志。

## 8. 已知限制与设计取舍

- 受管模拟盘的市场限制：`deploy.SoleMarket`（`web/workspace/deploy/market.go`）要求配置恰有一个市场且写明 `type` 与下单场所（`TradeVenue()`），任意市场类型都通过，该市场能否纸面交易由部署预检的检查项判定；`managedConfig`（`paper.go`）要求研究与部署的 `markets` 相同，`deploy_process_storage.go` 用它校验进程规格。一个机器人对应一个下单场所会话，运行记录、日志身份与转实盘评审都按这个市场命名，因此多市场不支持、暂无放宽排期；`env: test` 同上被执行路径拒绝（见 06）。
- 实盘 MCP 在 Fiber 的同端口路由使用无会话 Streamable HTTP 的 JSON 响应。GET 和 DELETE 返回 405，不提供 SSE 推送或 stdio。审批写入默认仅支持 `RuntimeDeps` 的 `dry_run` 运行时，真实账户须按下文「真实账户审批」显式开启，否则仅可读取。

- dry_run 的 paper 成本由 `entry/hub_robot_config.go:registerRobotHubAccount` 写入账户注册：纯时序账户（全部 `runner.Config.StrategyID` 为空）在 `Manifest.Costs.FeeRate` 为 0 时取 `configuredTakerFee`（账户 broker 会话的 `venues.<场所 id>.fees.<type>.taker`，可被该场所同类型市场的 `options.fees` 覆盖），未配置则为 0 并告警；含因子策略的账户沿用策略的 `fee_rate`/`slippage_rate`。滑点不另设：Hub 的 dry_run 使用 `PaperBidAsk` 按买一/卖一成交。费率属于注册内容，变更后既有 dry_run 账本因注册不一致而拒绝启动。

- `/api/kline`、`/api/csv/upload`、`/api/ws` 位于 JWT 鉴权分组之外（内置 UI 不携带认证头）。部署时应绑定 `127.0.0.1` 或在反向代理处认证；不要把需要登录的接口挂到这些分组下。
- Telegram 授权依赖上游通道，没有 banbot 内部白名单。
- 进程级状态：`notify/channel` 的渠道注册表、`opt` 的注册表与 `entry` 的 `factorLiveBindings`（`internal/registry`）；命令注册表属于 `cli.App`，熔断开关、进程登记与脚本接线属于 `entry.Root`（`entry/root.go`）。
- 在 macOS 上临时目录经 `/var`→`/private/var` 符号链接，路径比较类测试需先做 `EvalSymlinks`。
- 因子-only 的 Hub 机器人（没有时序任务，`HubOrderBridge` 未设置）在 `entry/engine_factor_hub.go` 绑定只读的 `orders.HubAccountReader`（`05_biz_orders_live.md`），`ExecutionAccountBalance` 因此判定为 execution 账本支持：`/balance`、`/refresh_wallet` 返回账本每币种现金与账户权益。`web/live/common/runtime.go` 的 `Core.UnboundAccount` 仅在 data 模式运行时既无订单管理器、也无 execution 绑定（含读取器）时为真，余额、订单、交易所数据类接口才返回 `ErrNoAccountBinding`。读取器只读、不提供订单管理器；运行时没有订单管理器时 `/exit_order` 返回 `ErrNoOrderManager`。
- **仪表盘在 execution 路径上的行为**（`web/live/common`、`web/live/portfolio`，`trader.ExecutionAccountBalance` 判定）：
  - 余额（`/balance`、`/refresh_wallet`）与统计的账户总值取自 execution 账本：`items` 每个币种一行（`symbol`、`total`、`upol`、`free`、`used`、`total_fiat`、`frozen`、`unsettled`、`receivable`、`rate`，`total_fiat` 按账户基准币折算，无汇率为 0，`rate` 为 null），`free` 为现金扣除订单冻结与保证金（Hub 快照无保证金明细时，由账户可用额 `Available` 反推基准币行的保证金），`total` 为账户权益（结算现金 + 持仓估值）；账本不可读时退回结算币种一行。没有按币种的钱包可刷新。模拟账户（`VenueBalances.Ledger()` 非空）的 `/balance` 同样直接取账本现金；只有真实账户且无 execution 账本时才是场所余额的逐币种快照（`walletItems`）。
  - `GET /account_snapshot`（MCP `get_account_snapshot`）返回账户的账本视图 `ledger.AccountView`（`execution/ledger/account_view.go`）：`account`、`source`（`ledger` 模拟账本、`execution` 内嵌 execution 账户、`hub` 远端 Hub 快照、`wallet` 真实账户场所余额）、`positions_available`、`buckets_known`（今/昨/可卖是否已知）、`base`、`equity`（无法估值时为 null，缺失项见 `missing_rates`/`missing_marks`）、`cash[]`（`currency`、`total`、`free`、`frozen`、`unsettled`、`receivable`、`margin`、`unrealized`、`rate`、`total_base`、`free_base`）、`positions[]`（`instrument`、`symbol`、`currency`、`long`/`short`：`qty`、`sellable`、`today`、`yesterday`、`frozen`、`locked`、`cost`、`avg_price`；`mark`、`value`、`value_base`、`unrealized`、`unrealized_base`、`buckets_assumed`）。内嵌账户由 `SharedAccountBorrow.AccountView` 读 `Store.BookView`，`margin` 由规则集按默认杠杆计（全额现金品种为 0，缺标记价为 null），模拟账本由 `AccountLedger.AccountView`（`margin` 含各持仓杠杆），Hub 只有账户快照（`account.SnapshotAccountView`：按方向的有符号数量，无今/昨/可卖，无汇率时外币 `rate` 为 null）。缺少标记价或汇率的金额为 null，不按 0 计。
  - `/orders`：历史取订单库（Hub 归档行），未平仓订单取内存投影的副本（它们不在订单库中）。
  - `/exit_order` 经 `RemoteCommandService` 走时序订单管理器。
  - `/close_exg_pos` 一律拒绝（仓位归 execution 账户，不允许绕过账本直接下单）。
  - Hub 机器人不持有账户凭据，`/exchange_orders`、`/exchange_positions`、`/incomes`、`/start_trade_download`、`/trade_download` 拒绝；内嵌 provider 路径仍可用。
  - `live.RegisterBotAPI` 把上述路由挂到任意 fiber 路由上（鉴权委托给调用方，请求被标记为 delegated 以通过 `WrapAccount`），供嵌入与测试；机器人使用带鉴权的 `StartApi`。
- Hub 时序订单的 facade ID 为 52 位随机正整数，保证在按 float64 读取数字的 JSON 消费方（浏览器）中精确。
- 仪表盘配置页的账户入场开关即时生效，控件旁展示操作回执。两个白名单字段可单独保存为重启覆盖。任务参数热更依赖策略的明确确认，重启后按启动配置初始化。
