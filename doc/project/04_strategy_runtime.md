# 模块介绍：时序策略引擎与运行时（strat / runtime / runtime/plan）

> 描述当前源码的实现；函数名以源码为准。
> 范围：`strat/`（SDK：`TradeStrat`/`StratJob`/选项式下单/数据事件；子包 `strat/engine`：`State`、Job 注册表与轮换、批量池；`strat/kit`、`strat/perf`、`strat/examples`、`strat/migrate`）、`script/stratjs`（策略侧适配）、`runtime/`（Process→Runtime 所有权、构造、停机、时序实时订阅安装）、`runtime/plan/`（数据计划编译）。

## 定位与职责

- **strat/**：策略域。定义策略接口（`TradeStrat` 配置与回调表）、运行上下文（`StratJob`，每个 策略 × 周期 × 品种 一个）、数据视图（`DataEvent`/`DataHub`）、信号意图（作者经 `Enter/Exit` 选项下单，引擎内部以 `EnterReq`/`ExitReq` 请求值入队，只入队不下单）、策略注册与实例化、Job 加载/轮换/卸载、动态增删品种（`engine.UpdatePairs`）、批量执行池（`BatchState`）。其中 `State`、Job 注册表与稠密派发表、轮换、批量池、执行状态记账都在子包 `strat/engine`（策略作者不可见）。策略层不 import `biz`，下单经 `FuncProcessOrders` 回调注入（`strat/execution_state.go`）。
- **runtime/**：`Process -> Runtime` 所有权树。`Process` 持有跨 Runtime 共享资源（账户 owner、共享账户、SID allocator 与 registry、scheduler 认领）；`Runtime` 组合各领域 typed state，负责构造、停机、Join、重置。另含 TS/因子实时订阅安装（`InstallTimeSeriesLive`）与 TS 桥接（`BindFactorTSJobs`）。
- **runtime/plan/**：无资源的“数据计划”编译。在局部 `core.State`、`btime.ClockState`、冻结 universe 的 `catalog.Catalog` 上实例化策略并调用 `OnSymbols`/`OnStartUp`/`OnDataSubs`，输出 semantic plan（所需 K 线与自定义序列、unsupported 项）。不连交易所、不下单，只使用自己创建的局部状态。

## 目录/文件地图

| 文件 | 作用 |
| --- | --- |
| `strat/types.go` | `TradeStrat`（内嵌 `Spec` 声明式配置与 `Handlers` 回调）、`StratJob`、内部请求值 `EnterReq`/`ExitReq`、`JobEnv`、`BatchMap`、`OdChg*` 常量 |
| `strat/spec.go` | `Spec` 的类型化成员：`Timeframe`、`WsKind`、`Refine`（`RefineTo/RefineSplit/RefineRange`、`Selector`）、`Spec.Clone/Validate` |
| `strat/order_opts.go` | 选项式下单：`Side`（`Long/Short/Both`）、值类型 `Opt` 与全部选项构造函数、`StratJob.Enter/Exit`（构建 `EnterReq/ExitReq` 后走 `submitEnter/submitExit`；互斥选项组与作用域在 `optInfoTable`）、`ResolveEnter/ResolveExit`（构造而不入队，供测试与工具） |
| `strat/facets.go` | 作者面分面：`StratJob.Orders()/Feeds()/Facts()/Wallet()` 返回持有 Job 指针的值视图（`JobOrders/JobFeeds/JobFacts/JobWallet`），访问器可内联、零分配；方法体在 `base.go`、`data_access.go`、`job_facts.go`、`job_roll.go`、`job_option_bond.go`、`account_state.go`、`derived.go`、`fin_*.go` |
| `strat/job_engine.go` | `JobEngine`：`strat.Kernel(job, strathooks.Mint())` 返回的引擎侧入口，只保留必须读 Job 未导出状态的逐 bar 步骤（`SetData`/`InitBar`/`UpdateOrders`/`BeforeBar`/`AfterBar`、`DeliverMain/DeliverData`、`FlushEvents`、数据 hub 初始化、派生流发布、基本面推进、`EnqueueEntry/Exit` 等诊断入口）与 `ExecutionSnapshot`、`RuntimeConfig()`（完整运行配置的引擎侧读取，`TradeStrat.runtimeConfigFor` 不导出）；`engine.Job.Eng()` 是其唯一常规入口，由 `strat/engine` 驱动，策略不使用。令牌门控见「策略 SDK 与引擎边界」 |
| `strat/host.go` | `Host`：SDK 向引擎要的每运行时服务端口（配置/账户簿/符号目录/Core 句柄、默认账户、账户指标与峰值净值、账户桥、失败开单与拒单计数、请求观察、连续合约映射、`Exchange`、临时 BarEnv、内联派生声明、基本面存储与运行结束时间、债券加载器），由 `strat/engine.State` 实现（`strat/engine/host.go`）；`strat` 不 import `strat/engine`。无 Host 的 Job（检查 Job、字面量）取中性值 |
| `strat/spi.go` | 引擎构造策略时用的入口：`TradeStrat.BindRuntime/RuntimeExplicit`、`CloneTradeStrat` |
| `strat/event.go` | `EventKind`（`EvtSessionOpen/SessionClose/DayRoll/CorpAction/ContractRoll/Suspend/Resume/OrderRejected/RollClose`）、`Event`、`Rejection`、按主 bar 驱动的 `BeforeBar/AfterBar` 事件跟踪 |
| `strat/sizing.go` | 基础货币定仓：`Notional/Cost/Risk` 到数量的换算与规则预检（`probeEntry`），见「核心类型与接口」 |
| `strat/sid_keys.go`、`strat/engine/sid_keys.go` | `EnvKey`/`JobKey`（sid + 周期，注册表的键）、`Key(ins, tf)`、`EnvSid(env)`；engine 侧的有序遍历（`orderedEnvKeys/orderedJobKeys`）与展示名 `pairName` |
| `strat/roll_market.go`、`strat/engine/roll_*.go` | 连续合约换月的策略侧：`RollClose`（`EvtRollClose` 载荷，阶段 `deferred/forced/failed`）与 `JobEngine.NotifyRollClose`；`State` 记录换月表（`roll_line.go`）、生效合约（`roll_map.go`）、各合约最近原始 bar 与拒单观察（`roll_market.go`，供 biz 的换月状态机读取）、`TakeRollEntries`（`roll_take.go`） |
| `strat/bar_history.go` | `BarHistory`：每个 Job 的已收盘 bar 记录（行程压缩的 barNum/起止时间，InitBar 记录），`StratJob.Local` 的每 Job 存储；`strat/kit` 据此重建日内追踪器 |
| `strat/kit/` | 会话算法纯函数：`OpeningRange(WithOpts)`、`SessionRange`、`PrevDayOHLC`、`PrevNDaysStats`、`DualThrustBands`、`RBreakerLevels(By)`、`MinutesSinceOpen/ToClose`，首参 `*strat.StratJob`；追踪器放在 Job 的 `Local` 存储，状态按 Job 隔离 |
| `strat/perf/` | Job 绩效评分（`Score`、`CalcJobPerfs`）：只依赖 `config`/`core`/`stats`，`State.CalcJobScores` 调用 |
| `script/stratjs/` | JS 策略适配（`js:<name>`），见下文“脚本策略” |
| `strat/engine/state.go` | `State`（策略域 typed 状态）、`NewState`/`NewStateWithEnv`/`BindEnv`/`BindRuntimeOnce` 等绑定、`Reset`、`NewStrategy`/`NewStrategyChecked`；策略实例、Job、订阅注册表只存在于 `State` 实例 |
| `strat/engine/state_accessors.go` | `State` 的 job 注册表读写、快照（`CollectJobs`、`LookupJob`、`SetJobMap`）、env/version 访问 |
| `strat/engine/state_ext.go` | `State` 的每实例扩展槽 `Ext/SetExt/LoadOrStoreExt`（脚本宿主存放其中） |
| `strat/engine/reject.go` | 拒单统一出口：`NotifyOrderRejected/NotifyRequestRejected`、`RejectCounts`/`RejectCountsBySymbol` |
| `strat/engine/order_request_observer.go` | `State.SetOrderRequestObserver`：普通时序回测在回放边界绑定。策略 API 直接拒绝的入场/出场请求、无持仓的出场请求以及转为保护单的限价出场从这里导出；正常入队的请求由订单管理器记录；预热不产生记录；实盘不设置 |
| `strat/engine/account_metrics.go`、`bridge.go`、`bond.go`、`derived.go` | `BindAccountMetrics`/净值峰值 `ObserveAccountEquity`；`BindAccountBridge`（账本视图）；`SetBondLoader`；`ConfigureDerivedJob`（外部绑定的 Job 注册派生流） |
| `strat/engine/tf_score_report.go` | `TfScoreReport`/`TfScoreMiss`：最近一次加载中低于 `min_tf_score` 的品种及各周期评分 |
| `strat/engine/registry.go` | 引擎侧包装 `engine.UnregisterStrategy/RegisterStrategyResolver/ReplaceStrategy`（带令牌） |
| `strat/common.go` | 进程级静态策略注册表（`internal/registry` 值）：`RegisterStrategy` 与 `AddStratGroup` 遇到已占用的名字一律 panic（不覆盖、不遮蔽内置）；令牌门控的引擎入口 `ReplaceStrategy`（`Registry.Set` 原子替换，并发查找不会看到空档）、`UnregisterStrategy`、`RegisterStrategyResolver`（同前缀原子替换；引擎侧包装在 `strat/engine/registry.go`）；`GetStrategyFactory`、`LookupFactory`（先查工厂表快照，再按前缀走解析器，`Resolve/Prepare` 收到发起解析的 `Host`）、`PrepareStratPolicy`、`InvokeFactory`（工厂参数错误包装）、`UpdateOrders`/`InitBar`、`CheckCustomExits`、`GetJobInOutNum`、`OrderEventTime`；`State` 创建时快照工厂表。`strat/engine/common.go`：`CheckPolicy`（无 Runtime 的 policy 校验）、订单事件 `State.FireOdChange`、历史订单与 Job 评分 `State.CalcJobScores` |
| `strat/base.go` | `StratJob` 开单/平仓校验与入队（`submitEnter`/`openOrder`（按阶段拆为 `gateEntryDirection`/`checkEnterReqValues`/`resolveEnterPrice`/`sizeEntryCost`/`applyEntryStopLoss`/`applyEntryTakeProfit`/`finishLimitEntry`）、`submitExit`/`closeOrders`）、仓位查询、`Orders().SetStopLoss`、回撤平仓 `drawDownExit`、自定义退出 `customExit` |
| `strat/account_state.go` | `StratJob.Wallet()` 只读账户状态（`Equity`、`Available`、`Drawdown`、`MarginMode`：`margin_mode` 的解析结果，全额支付品种为空）、`FuncAccountMetrics` 绑定与峰值净值（HWM）跟踪 |
| `strat/execution_state.go` | `ExecState`（每 Job 一把细粒度锁，持有订单列表、计数、请求队列、开仓上限、预热标志、上一根 bar 结束时间、最优价表等全部私有执行状态；回调事件序号、换月暂存、`PairRemovalPending`；`enqueueEntry/Exit`）；队列排空/订单处理互斥/`ProcessRuntimeOrders`/`WithOrderEvent` 在 `strat/engine/job_exec.go` |
| `strat/job_engine_exec.go` | `JobEngine` 的执行状态方法，引擎唯一的访问口：`SetWarmUp`、`SetOpenLimits`、`SetOrderCounts/OrderCounts/AddOrderCount`、`SetProjectedOrders`、`DropEntryRequests`、`FinishOrderProcessing`、`CheckMS`、`LastBarEndMS/SetLastBarEndMS`、`TakeRollEntries`、`RescaleLevels`、`SetRequests`、`SetOrderExtreme/OrderExtreme`、`PendingEntryCount`、`SubmitEnter/SubmitExit`；`engine.Job` 的同名方法包装它们 |
| `strat/engine/main.go` | Job 生命周期：`State.LoadJobs`（加载、轮换、info 订阅注册）、`State.ExitJobs`、`State.ensureJob/prepareJobs`（`jobPass`：按账户准备、`publish`/`cancel` 成对）、`State.resetJobs*`；`loadJobs` 按阶段拆为 `loadJobsRun`（`loadPolicy`/`admitPair`/`retireJobs`），`UpdatePairs` 的 `applyPairUpdate` 由 `pairUpdate` 分阶段执行（`pair_update.go`）、`FinalizePairRotation`、WS 订阅注册（`RegisterWsJob`、`regWsJob`） |
| `strat/engine/pair_update.go` | 运行中增删品种：`engine.UpdatePairs(stgy, req)` → `applyPairUpdate`，含 `PairUpdateHooks`（`SubWarmPairs`、`ExitOrders` 与可选的 `Core/StrategyState/SymbolState/Exchange` 覆盖） |
| `strat/engine/series_port.go` | `series` 端口的实现：`State`（`series.StrategyState`：`ResetEnv`、`HasDerivedSubscriptions`、`SymbolCatalog`、`NewIsolated`、`WsJobs`）、`StratJob`（`series.DataJob`：`DataSubs`/`Fundamentals`；`series.WsJob`：`OnWsTrades/OnWsDepth/OnWsSeries`，内含订单数量越权告警）、`DataJobs`；data 经这些接口调用策略，不 import strat |
| `strat/engine/data.go` | 实盘 WS 订阅的 Job 注册表（`WsSubJobRegistry`，不可变快照，`State.NewWsSubJobRegistry(symbols)`） |
| `strat/data_event.go` | `DataRole`（`Main/Info/Custom/Derived/Trades/Depth/Live`）、`DataEvent`（Job 复用的单一载荷）、`FnOnData`、`RouteData`、`JobEngine.DeliverMain/DeliverData` |
| `strat/data_access.go` | `NewDataSub(info)`、`StratJob.Data(sub)`、只读跨品种/跨周期 K 线参考订阅 `Feeds().Ref`/`NewRefKlineSub` 与环境读取 `Feeds().Env` |
| `strat/data_subs.go` | 订阅收集 `CollectDataSubs*`（只读 `OnDataSubs`；`CollectWsSubs(job)`/`WsSubKind(sub)` 把 `Feeds().Ws` 声明的推送订阅交给引擎，推送流没有 feed）；K 线字段并集 `State.CollectKlineSubFields` 与注册表读写锁助手在 `strat/engine/data_subs.go`（结果按 (symbols,sid,tf) 与读取该流的 job 集合记忆，job 集合变化时重算；`KlineSubFieldsShared` 返回共享只读切片供逐 bar 热路径使用）、订阅 key 编解码在 `series.DataSubKey/ParseDataSubKey` |
| `strat/datahub.go` | `DataHub`（timeframe:source:sid 三级视图，默认保留长度对齐 `max(1500, NumTaCache, WarmupNum+100)`）、`DataFields`（K 线/OHLCV 完整 `*ta.BarEnv` 同步、序列/原始值/NULL 语义、`SetMaxCache`）、`AllReady` |
| `strat/examples/` | 内置示例策略（组 `examples`，`cli/cli.go` 空导入注册）：`ma_cross`（只用通用 API：基础货币金额、`Rules().ShortAllowed`、`OnEvent` 记录拒单）、`quality_stock`（`FinSub` 基本面、`MinutesSinceOpen/ToClose`、`Exposure().Long.Sellable`、`EvtDayRoll/CorpAction`）；场景测试 `biz/trader/scenario_examples_test.go` |
| `strat/fin_sub.go` | 基本面时点视图的订阅声明：`FinSub(statement, period, fields...)`、`Feeds().RefFin`、`IsFinSub`、`CollectFinSubs` |
| `strat/fin_view.go` | `FinView`（Job 对一个报表视图的时点游标与类型化读取）、`Feeds().Fin(sub)`、推进点 `advanceFin`、向 `DataHub` 发布当前报告 |
| `strat/fin_store.go` | `FinStore`：基本面时间线缓存（`FinDemand`/`FinLoadFunc`/`FinSyncFunc`/`FinStorageLoader` 定义在 `series`）：按需装载 `Ensure`、`Refresh`、`Demands`，钩子 `SetLoader/SetSync`；`State` 的 `LoadFundamentals/LoadJobFundamentals/RefreshFundamentals/FinDemands/SetFinLoader/SetFinSync` 在 `strat/engine/fin_store.go` |
| `data/fundamentals/fin_sync.go` | `EnsureFundamentals`（按能力同步，受下载开关约束）、`FundamentalsDownloadAllowed`、`InstallFundamentals`（把 `State` 接到存储与同步） |
| `data/fundamentals/fin_sched.go` | `FinScheduler`：实盘按市场收盘后的每日同步与时间线刷新 |
| `data/fundamentals/fin_down.go` | `DownFundamentals`/`FinDownReport`：`series fin-down` 工具的下载与按报表汇总 |
| `strat/engine/batch_state.go` | `BatchState`：同一时间戳的主/辅 Job 批量池，`TakeReady` 决定何时批量执行并在确定性回测下按 `BarPriority(barMS, symbol, seed)` 中性哈希序排列 `MainJobs` |
| `strat/batch_rebalance.go` | `RebalanceBatchWeights`、`InverseVolWeights`、`BarPriority`（稳定 import 集合的一部分；直接用 job 的内核，不经 `engine`）：`OnBatchJobs` 跨品种目标名义权重两阶段调仓器（先平/减释放保证金、后按金额降序开/补仓并附带个币止损止盈）与 `NATR` 波动率倒数风险平价配权 |
| `strat/engine/goods.go` | 品种周期评分（`State.CalcPairTfScores`、`calcKlineScore`）与 policy 品种组（`State.RelayPolicyGroups`） |
| `strat/output_state.go` | 策略文本输出缓冲（`WriteOutput` 的 Snapshot/Drain）。带日期的输出从策略时钟取时，按运行时展示时区格式化。 |
| `runtime/runtime_build.go` | `Process.NewRuntime` 的构造阶段：`runtimeBuild`（resolveOptions → `resolveStorageNamespace` → `initSIDRegistry` → `resolvePairs` → `coreOptions`/core.State → `symbolCatalog` → `acquireScheduler` → `resolveRuntimeAccounts` → `assemble` → 可选 `bindFenced` → `composeExec` → `trader.BindRuntimeDeps` → 通知会话 → `register`），失败时 `abort` 关闭半成品、`cleanup` 释放已取得的共享依赖 |
| `runtime/runtime.go` | `Process`、`Options`、`Runtime`、`NewProcess`、`Stop`/`Close`/`Join`、`OnClose`/`OnCloseWait`、`EnterCallback`/`LeaveCallback`、`BizDeps`/`DataDeps`（直接用 Runtime 的 `*rtenv.Env` 构造 biz/data 依赖） |
| `runtime/exec.go` | `Exec` 接口与 `sharedExec`/`hubExec` 实现（`localExec` 在 `local_exec.go`）：`validateExecOptions` 依次调用 `validateHubBridgeOptions/validateHubMarketDataOptions/validateFencedExecOptions/validateSharedBridgeOptions/validateOwnerFoundationOptions` 校验选项组合，`composeExec` 取得 owner/共享账户/风控与报价注册并返回唯一的 `Exec`；`Exec.binding()` 给出 biz 的 `ExecBinding` |
| `runtime/lifecycle.go` | `lifecycle` 值类型：关闭相位 `closePhase`、停止所有权、调度器停止记录（`OnCloseWait` 钩子存放在 `core.State` 的 `shutdown.Stack` join 阶段）、回调租约计数；`Runtime` 只做状态转移要求的副作用（取消、停调度器、重置状态） |
| `runtime/shared_account.go` | `Process.BorrowAccount`、共享账户 `acquireSharedAccount`/`closeSharedAccounts` |
| `runtime/time_series_live.go` | `InstallTimeSeriesLive`：TS 实时订阅安装、`EnvironmentEnded` 回调 |
| `runtime/ts_jobs.go` | `BindFactorTSJobs`：把 TS Job 绑定到 Runtime 的 StratJob 注册表与 Trader（需 `Exec.bridge()` 非空）；阶段为 `checkTSJob`、`expandTSJobSubs`、`registerTSJobSubs`、`activateTSManager` |
| `runtime/live_hooks.go` | execution 路径上原 `LiveShell` 在 `trader.Trader` 周围承担的职责：批量回调触发、策略停机钩子、`strat_perf` 加载、实盘序列观察者 `SetSeriesObserver`；状态存于 `Runtime.svc`（`runtimeServices`，与 perf tracker、`Notifier`、signal pusher 同一把锁），由停止钩子清空 |
| `runtime/perf_update.go` | execution 路径的 `strat_perf` 逐单得分：`Runtime.observeClosedOrder`（由 `OrderNotifyCallback` 在每次成交回调中调用）把已完全平仓的订单克隆入容量 256 的队列，单 worker 维护每 job（策略+品种+周期）的内存环（容量 `max_od_num`，非正时 1000），按 lot 键去重，再对私有 `OrderState` 调用未改动的 `strat.CalcJobScores`；首次处理某 job 时从订单库已归档行预载（仅 Hub 路径有归档）；实盘模式下每次计算后 `DumpPerfs` 写 `strat_perfs.yml`；该 job 未启用 `strat_perf` 时不创建 tracker/goroutine/环，也不读库；队列满则丢弃并告警；按 `Runtime` 存入注册表，由停止钩子释放 |
| `runtime/order_notify.go` | `Notifier`：execution 路径通知的异步前端（容量 256 的队列，满则丢弃，单 worker 独占对 `channel.Session` 的调用）、`OrderNotifyCallback`、`ExcNotifyCore`、`NotifyStarted`/`NotifyShutdown` |
| `runtime/local_exec.go` | `localExec`（本地账户组合，`fenced` 表示生产 SDK 写入被围栏）与围栏发送器（`FencedSender`）的绑定选项与校验 |
| `runtime/factor_state.go` | `FactorState`：因子回放组件的生命周期（Stop/Join） |
| `runtime/live_shell.go`、`live_crons.go`、`notification_session.go`、`signal_push.go`、`script_signal.go`、`script_signal_reader.go` | execution 路径实盘壳 `LiveShell`（仪表盘 API 句柄、调度器句柄、关停相位；不下单、不驱动数据 provider）与其定时任务（`runtimeRunGate` 防重入）、通知会话 `newNotificationSession`、信号推送（`signal_push` 配置，仅真钱实盘）、脚本信号 `StartScriptSignal` 及其只读 K 线读取器 |
| `runtime/shared_live.go`、`shared_sources*.go`（含 `shared_sources_ts.go`、`shared_sources_mapping.go`、`shared_sources_update.go`）、`ts_jobs.go` 中因子段 | 因子实时订阅安装、代际切换（归因子模块，本文只列边界） |
| `runtime/plan/types.go` | `RequestV1`、`SemanticPlanV1`、`PolicyV1`、`RequirementV1`、`UnsupportedV1`、`OutputV1`，哈希域常量 |
| `runtime/plan/inspect.go` | `DecodeRequest`、`Inspect`（主入口）、`collectSemanticPlan`/`collectJob`、SHA256 摘要 |

## 核心类型与接口

- **`TradeStrat`**（`strat/types.go`）：策略定义，内嵌 `Spec`（声明式、可序列化：`Name`、`Version`、`WarmupNum`、`OdBarMax`、`MinTfScore`、`StakeRate`、`DrawDownExit`、`HedgeOff`、`StopEnterBars`、`EachMaxLong/Short`、`OrderOnRotation`、`StopLoss/TakeProfit/LocalStopLoss/LocalTakeProfit`、`TimeFrames`、`RunTimeFrames []Timeframe`、`RefineTF Refine`、`Outputs`、`SignalMaxDelaySecs`，无函数、无 `interface{}`，`Spec.Validate` 校验）与 `Handlers`（`OnStartUp`、`OnDataSubs`（唯一的订阅入口：`Feeds().Ref/Ws/Derive`…）、`OnSymbols`、`OnBar`、`OnData`、`OnCheckExit`（`func(*StratJob, *ormo.InOutOrder) []Opt`，nil 保留订单，否则返回 `Exit` 选项，引擎把 `OrderID` 与方向强制为该订单）、`OnOrderChange`、`OnEvent`、`OnBatchJobs/OnBatchInfos`（批量模式由回调是否设置推断，无 `BatchInOut/BatchInfo` 开关）、`PickTimeFrame`、`GetDrawDownExitRate`、`OnPostApi`（`func(caller *ApiCaller, msg, jobs)`：`ApiCaller` 只有 `User` 与调用方在所传 job 的账户上的角色 `Roles`，不含 API 令牌）、`OnShutDown`（每个 Job 停止时调用一次，与 `OnStartUp` 对应）），`Policy` 与私有运行时绑定字段留在 `TradeStrat`。Go 1.26 的复合字面量不能直接写提升字段，字面量写作 `TradeStrat{Spec: strat.Spec{…}, Handlers: strat.Handlers{…}}`。当 YAML `run_policy[i].refine_tf` 未设置时，策略声明的 `Spec.RefineTF`（`RefineTo("5m")`、`RefineSplit(12)`、`RefineRange(3, 6)`，经 `Refine.Selector()` 转成运行时选择器）在 `State.newStrategy`、`State.ensureJob` 与 `engine.Of(job).BindRuntimeState` 中自动写入策略级默认撮合周期并由 `State.RefineTimeFrame` 解析（显式 `run_policy[i].refine_tf` 优先覆盖）。`OnBar` 是主周期 K 线的语法糖，与 `OnData` 可同时设置：主周期事件交给 `OnBar`，其余事件交给 `OnData`。运行期实例按 policy 克隆（`strat/engine/state.go:NewStrategy` → `CloneTradeStrat`，`Spec.Clone` 深拷贝切片）。
- **`StratJob`**（`strat/types.go`）：运行上下文。导出字段仅 `Strat`、`Env`、`DataHub`、`Ins`、`TimeFrame`、`Account`、`More`（每 Job 自定义状态）；导出方法恰为 `Data/Enter/Exit/Facts/Feeds/IsBacktest/IsLive/IsRealLive/IsWarmUp/NowMS/Orders/Position/Wallet`。订单列表、计数、请求队列、开仓上限（`Spec.EachMaxLong/Short` 的有效值）、预热标志、上一根 bar 时间与最优价表都是私有执行状态，策略经 `Orders().List/Count/Lists`、`Orders().PendingEntries/PendingExits`（已排队未提交的请求数，只读计数，持细粒度锁读 `len`，无分配）、`IsWarmUp()` 读取，引擎经 `strat.JobEngine`（`strat/job_engine_exec.go`，`engine.Job` 包装）读写；`strat/facets_test.go` 的 `TestStratJobExportsNoMutableState`（导出字段）、`TestStratJobMethodSurface`（导出方法恰为上述 13 个，且没有 `Eng`）、`TestFacetsDoNotAllocate`（分面访问器零分配）与 `internal/archtest/sdk_surface_test.go` 的 `TestStrategySDKHasOneWayPerThing`（`StratJob` 不导出可变状态；`Handlers.OnPairInfos/OnStratExit`、`Spec.WsSubs/BatchInOut/BatchInfo` 这些已移除的重复机制不得回来）守卫。私有字段 `rt`（`*Runtime`：`Host`（引擎，`strat.Host` 接口）、`Core`、`Clock`、`Prices`、`Symbols`、`Exchange`，一次加载中创建的 Job 共用同一个值，`engine.Job.BindRuntimeState/BindRuntimeMarket` 经 `SetRuntime` 发布新值，内容不变时不分配），`flags`（`jobFlags` 位集，原子读写）：首个 `SetData` 的 `bindData` 一次性配置数据 hub 并写入 `jobFlagBound`/`jobFlagEvents`，其后 `SetData` 只做 hub 更新与基本面推进，`wantsEvents()` 读该标志位（绑定前回退到检查 `Strat.OnEvent`；Job 的 `Strat` 在绑定后不得替换；日历是否 24x7 不缓存，因为 `Instrument.Calendar()` 可被换出），并通过原子指针懒创建 `ExecState`（每 Job 一把细粒度锁，`strat/execution_state.go`）。读写可变执行状态走 `Eng().ExecutionSnapshot()` 与 `engine.Of(job)` 上的 typed 方法；只读账户资金与风控状态通过 `Wallet().Equity()`、`Wallet().Available()`、`Wallet().Drawdown()` 查询（`strat/account_state.go`）；无前视日内区间与历史日线极值通过 `strat/kit` 的纯函数访问（`kit.OpeningRange(job, …)` 等，追踪器放在 `job.Local`，`InitBar` 把每根 bar 记入 `job.BarHistory()`，kit 首次调用时据此重建，预热后首根即就绪）。
- **`EnterReq` / `ExitReq`**（`strat/types.go`）：引擎排队、记日志（`GetZapFields`）并交给 biz 订单管理器的**内部请求值**，不是作者 API（作者只用 `Enter/Exit` 选项，见下“请求类型”）；预先构造的请求（远程命令、批量再平衡、JS 脚本意图、测试）经 `engine.Of(job).SubmitEnter(req)` / `SubmitExit(req)` 入队。字段保留 `RiskRate`、`Stop-Limit`（`Stop > 0` 与 `Limit > 0`）、`TakeProfits []TakeProfitTarget`（含 `MoveSLToBreakeven`）、`OCOGroup` 等。选项到字段的对应：side→`Short`、`Cost`→`CostRate`、`Notional`→`LegalCost`、`Risk`→`RiskRate`、`StopLossDist`→`StopLossVal`、`TakeProfitDist`→`TakeProfitVal`、`TakeProfitLadder`→`TakeProfits`、`Trail`→`ActivationPrice`+`CallbackPct`、`OCO`→`OCOGroup`、`Rate`→`ExitRate`、`OnSide`→`Dirt`、`UnfilledOnly`→`UnFillOnly`、`Info`→`Infos`、`Quiet`→`Log=false`。`Clone()` 与 `GetZapFields()` 在 `strat/common.go`，新增字段必须同步。`CommandID` 为幂等键：空时由 `WithOrderEvent` 上下文派生为 `<事件ID>/entry/<序号>`（`strat/execution_state.go`）。
- **`DataEvent` / `DataRole` / `RouteData`**（`data_event.go`）：`OnData(job, *DataEvent)` 是单一数据入口，`DataRoleMain=1`（主 K 线）、`Info=2`（辅助 K 线）、`Custom=3`（自定义序列）、`Derived=4`（派生序列）、`Trades=5`（`Feeds().Ws(WsTrade, …)` 逐笔推送）、`Depth=6`（盘口）、`Live=7`（实时 K 线行）；`DataEvent` 还带 `Env`（K 线事件的 `*ta.BarEnv`）、`Trades`、`Depth`、`Row/View`。事件是 Job 自带的一个复用值（`StratJob.evt`，每次投递重置，零分配），仅在回调内有效。`OnWsTrades/OnWsDepth/OnWsSeries` 是 `series.WsJob` 端口，内部构造事件后调用 `OnData`。`RouteData` 每个事件至多调用一个角色处理器。`RouteData` 每个事件至多调用一个角色处理器。
- **`DataHub` / `DataFields`**（`datahub.go`）：`timeframe → source → sid` 三级视图，默认历史截断上限与主周期 `BarEnv` 对齐（`max(1500, NumTaCache)`，绑定 `StratJob` 时取 `max(1500, NumTaCache, WarmupNum+100)`，该下限只在 Job 的数据绑定时（`newJobDataHub`、加载 Job、首个 `SetData` 的 `bindData`）提升一次，逐事件路径不再计算或加锁，亦可通过 `DataHub.SetMaxCache`/`DataFields.SetMaxCache` 显式调整）。当事件为 K 线源（`source == "kline"`）或含标准 OHLCV 字段时，`DataFields` 内部维护并同步推进完整的 `*ta.BarEnv`（`Open/High/Low/Close/Volume/Quote/BuyVolume/TradeNum` 全非 nil，可通过 `df.BarEnv()` 或 `df.Series("close").Env` 直接用于 `ta.MFI`/`ta.WillR`/`ta.HeikinAshi`/`ta.ATR` 等指标），逐 bar 推进按 `seriesNames` 顺序的 `seriesList` 直接追加（不装箱），同时完整保留 `DataSeries.Values` 自定义扩展列与 `rawMap` 显式 nil（区分缺失与 NULL）语义。`Feeds().Ref(symbol, tf, warmupNum...)`（`NewRefKlineSub`）经 `Catalog.Lookup` 按“任务所属市场、runtime 全部市场、任务场所的参考数据”的顺序解析只读 `*orm.Instrument`（规则见“已知限制”；仅注册 `accInfoJobs` 辅助行情源，不创建交易 `StratJob`），配合 `Feeds().Env(symbol, tf)` 直接读取对应 `*ta.BarEnv`（未到达首根 bar 前返回 nil）。`AllReady()` 只检查当前时间会收盘的周期。
- **日历与事件时钟**：`Feeder` 的粗粒度加载器读取 `CoarseTimeframe(cal, 最细订阅周期)`——全天候或订阅了日内周期时为 1h，时段日历且最细周期 ≥1d 时直接读已存的 1d；聚合、预热与开桶延迟（批量合成 `pipeline.Policy.BatchSynthesis`）全部经 `exs.Calendar()` 的 `Grid`（`Calendar.Bind(tfMS)`）的 `Slot`/`Align`/`BarEnd`/`Next`。回调时钟取 `cal.BarEnd`，回放堆（`histFeederHeap`）按各 feeder 下一行的 `EndMS` 排序，同一时刻不同品种按 `BarPriority`、同品种按 feeder 顺序：任何 bar 在其 `EndMS` 之前不可见，最细周期缺数据的区间由粗粒度加载器的 bar 驱动调度（[02](02_data_storage.md)「5. 回测回放」），粗周期 bar 也在自身 `EndMS` 送达，时段市场日线（标签为当地零点）在收盘时刻才送达。`DataHub.AllReady` 对时段日历的流用 `cal.ClosesAt(tf, curMS)` 判断该周期此刻是否收 bar，全天候流仍按 epoch 网格。
- **基础货币定仓**（`strat/sizing.go`）：`Notional/Cost/Risk` 选项（请求字段 `LegalCost/CostRate/RiskRate`） 与 stake 配置均为**账户基础货币**金额；`openOrder` 经 `AccountBridge.UnitValue` 把单位价值换成基础货币（FX、乘数、反向合约）后做成交量上限，再用 `AccountBridge.ProbeEntry`（biz 实现：`rule.CanOpen`、`RoundQty`、`CheckNotional`、`QtyFromCost`、FX 汇率）预检。最小下单量完全由规则集决定。仅 `Rules().AdjustableLeverage`（规则集保证金模式 `leverage`）的品种使用杠杆，其余强制 1；`Short` 由规则集 `ShortAllowed` 决定。
- **拒单统一出口**：预检拒绝（`no_short`、`below_lot`、`fx_unavailable`、`rounds_to_zero` 等）与账本/订单层拒绝（`surfaceReject`、hub 丢弃）都经 `State.NotifyOrderRejected/NotifyRequestRejected` 计入 `State.RejectCounts()`（按原因）并以 `EvtOrderRejected` 在该 Job 下一根主 bar 回调前投递。`Enter/Exit` 只对格式错误的请求（含止损止盈方向错误）与开仓被禁用（`Orders().CanOpen` 为假）返回 `*errs.Error`；业务拒绝不返回错误。
- **Job 事实与事件**（`strat/job_facts.go`、`strat/event.go`）：`job.Facts().Rules()`（只读 `Rules` 视图）、`job.Facts().Cal()`、`TradingDay()`、`IsOpen()`、`job.Facts().Exposure()`（经 `AccountBridge.Exposure` 读账本：多空数量、今仓/昨仓/可卖、均价、浮盈及折算基础货币）。`TradeStrat.OnEvent(s, evt)` 接收 `EvtSessionOpen/SessionClose/DayRoll/CorpAction/ContractRoll/Suspend/Resume/OrderRejected/RollClose`：由 `StratJob.BeforeBar/AfterBar`（biz `onAccountDataSeriesJob` 调用）按主 bar 驱动，预热 bar 只推进状态不投递，回测与实盘顺序一致（拒单、日切、开盘、停牌/复牌、bar 回调、收盘）；除权/换月事件在 `ApplyAdjEvent` 末尾同步投递，`AdjEvent.Warmup` 的不投递。
- **按日历调度**：`StratJob.Facts().Cal()`、`kit.MinutesSinceOpen(job)`、`kit.MinutesToClose(job)`（`strat/kit/job.go`）给出当前 bar 结束时刻距当日开盘/收盘（半日市为提前收盘）的分钟数，全天候与非交易日返回 `ok=false`；`OpeningRange`/`SessionRange` 等 UTC 固定窗口工具保持不变，用于用户自定义窗口。
- **策略可用设施总览**（全部是通用 API，不含市场分支；示例见 `strat/examples`：`examples:ma_cross`、`examples:quality_stock`）：

| 设施 | 签名 / 位置 | 含义 |
| --- | --- | --- |
| 品种 | `job.Ins *orm.Instrument`（`Ins.ID` 即 sid） | 当前品种；同一代码在两个市场是两个 `Ins`、两个 job；市场标签用 `Catalog.MarketOf(ins).Label` |
| 规则 | `job.Facts().Rules() Rules` | `ShortAllowed`、`SellLockDays`（T+N）、`Lot/QtyStep/MinQty/MinNotional/Tick`、`Multiplier/Inverse/Fractional`、`AdjustableLeverage/MaxLeverage`、`PriceLimit/LimitUpPct/LimitDownPct`；`Known=false` 表示无规则集；回测中读取当前 bar 时间（`Env.TimeStop`）生效的规则版本（`Catalog.RuleSetAt`，见 02 §10），实盘与无历史版本时为当前规则 |
| 日历 | `job.Facts().Cal() *calendar.Calendar`、`TradingDay() (int32, bool)`、`IsOpen() bool`、`MinutesSinceOpen()`/`MinutesToClose() (float64, bool)` | 品种自己的交易日历；全天候市场 `Cal()=calendar.FullDay`、两个分钟数 `ok=false` |
| 持仓 | `job.Facts().Exposure() (Exposure, bool)` | 账本多/空：`Qty/Sellable/Today/Yesterday/AvgCost/Unrealized/UnrealizedBase`，`Currency/Base/Mark/BaseKnown`，`Net()`；真实账户无账本时 `ok=false` |
| 订单持仓（策略视角） | `Orders().List/Count/Lists/PendingEntries/PendingExits`、`Position(side, tag)`、`Orders().AvgPrice(side, tag)`（`side` 为 `strat.Long/Short/Both`）、`Wallet().Equity/Wallet().Available/Wallet().Drawdown`（基础货币；`Wallet().Available` 全仓为权益减初始保证金，逐仓为现金减预留保证金，见 05） | 订单列表口径，与账本持仓分开 |
| 下单 | `Enter(side, opts...)`、`Exit(opts...)`（`Orders()` 没有开平仓方法） | `Notional/Cost/Risk/stake_amount` 为**账户基础货币**金额，框架换算数量；`Amount` 为数量；`Leverage` 仅 `AdjustableLeverage` 品种有效；格式错误与开仓被禁用返回 `error`，业务拒绝走 `EvtOrderRejected` |
| 事件 | `TradeStrat.OnEvent(job, *Event)` | `EvtSessionOpen/SessionClose/DayRoll/CorpAction/ContractRoll/Suspend/Resume/OrderRejected/RollClose`；`Event{Kind, TimeMS, Day, Warmup, Corp *orm.AdjEvent, Reject *Rejection, Roll *RollClose}`；回测与实盘同序，预热不投递 |
| 拒单原因 | `Rejection.Reason`（`State.RejectCounts()` 按原因计数） | `rule.Reason` 码：`below_lot/below_min_qty/below_min_notional/no_short/not_sellable/exceeds_sellable/suspended/close_only/limit_up/limit_down/bad_input`；框架码：`fx_unavailable/value_unavailable/insufficient_funds/rounds_to_zero` |
| 行情与参考数据 | `job.Env`（主周期 `ta.BarEnv`）、`job.Data(sub)`、`Feeds().Ref/Feeds().Env`、`OnDataSubs`+`FinSub/Feeds().RefFin`+`job.Feeds().Fin(sub)` | K 线、任意序列（`DataSeries.Values`）与时点基本面；见 6b |
| 选品 universe | `run_policy[].universe`（`config.UniverseConfig`，覆盖该策略所在市场的 universe）、`run_policy[].markets` | 策略可交易的品种集合由 `goods` 的 universe 与过滤器产生（见 [03](03_exchange_goods.md)），`OnSymbols` 在其结果上再选；成员、基本面、期权链等 producer/filter 属 03 |
| 连续合约 | `job.Facts().Mapped() *orm.Instrument`、`EvtContractRoll`、`Exit` 按信号品种过滤（`ExitReq.SignalSid`） | job 绑定连续合约（`Combined`）时信号在拼接序列、订单在真实合约；见 6a |
| 复权事件 | `State.AddAdjEventSub`、`EvtCorpAction`、`Event.Corp` | 除权/换月在 bar 投递前同步到策略；见 6a |
| 期权 / 债券 | `job.Facts().Option()`、`job.Facts().OptionChain(q)`、`job.Facts().Bond()`、`job.Facts().YieldCurve(ins, atMS)` | 见 6c |
| 状态与生命周期 | `job.More`、`OnStartUp/OnBar/OnData/OnOrderChange/OnCheckExit/OnShutDown` | 每 job 的自定义状态与回调 |
- **`State`**（`strat/engine/state.go`）：策略域 typed 状态。内嵌共享的 `*rtenv.Env`（`Core/Clock/Config 快照/Symbols/Markets/Storage` 字段经提升可用，嵌入名为 `runtimeEnv`，因为 `State.Env(key)` 是 BarEnv 查找；`BindEnv`/`CanBindRuntime`/`RuntimeBindingsMatch`/`BindRuntimeOnce`/`NewStateWithEnv` 都以 `*rtenv.Env` 为入参，`RuntimeEnv()` 取回；Env 永不为 nil；品种的场所由 `exchangeOf(ins)` 取其市场的 `PaperExchange`，品种不属于任何市场时由唯一的市场服务，多市场下为 nil）、账户与订单状态（`runtimeAccounts`、`runtimeOrders`、`orderProcessor`、`accountMetrics` 及按账户维护的净值峰值 `accountPeakEquities`）；注册表均以品种 sid 为键而非代码字符串：`accJobs`（账户 → `EnvKey{Sid, TF}` → 策略名 → Job）、`accInfoJobs`（账户 → `JobKey{Strat, Sid, TF}` → 辅助 Job）、`pairStrats`（sid → 策略名 → 策略）、`envs`（`EnvKey` → `BarEnv`，`BarEnv.Data["sid"]` 保存 sid，`strat.EnvSid(env)` 读取，`MarketType` 为 `Instrument.Kind`）、`versions`、`forbidJobs`（`EnvKey` → 策略名）、`wsSubJobs`（消息类型 → sid → Job）；`Warms` 为 sid → 周期 → 预热数，`OnBatchInfos`/`BatchReady.InfoJobs` 的 `JobEnv` 按 sid，批量任务键为 `BatchTaskKey(sid, info)`。遍历这些表时按旧的字符串标签序（`代码_周期`，辅助 Job 为 `策略_代码`）再按 sid 排序（`orderedEnvKeys/orderedJobKeys/SortedSids`），回测结果与旧实现一致；同一代码在两个市场是两个 sid、两个 Job。展示名用 `State.pairName(ins)`（多市场且同名时为 `label@symbol`）；并维护不可变快照与 dirty bit：`registrySnapshot`/`infoRegistrySnapshot` 的读取路径无锁（先读 dirty 再读 `atomic.Pointer`），重建在写锁内完成；主 Job 快照同时携带稠密派发表 `jobDispatch`（账户 → 按 `sid-minSid` 数组下标 → 少量周期扫描，sid 分散时退化为 sid 哈希），`JobMapView`/`LookupJob` 的 bar 路径经它取得 `EnvKey` 对应的 Job 表而不做三层 map 哈希；每次注册表写入后下一次读取重建整张表（copy-on-write）。`State` 持有每 `State` 扩展槽（`Ext/SetExt/LoadOrStoreExt`，脚本宿主存放其中，见「脚本策略」）。`NewState()` 创建时快照进程级策略工厂表；`NewStateWithEnv` 同时绑定一个 Runtime 的 Env。没有包级注册表或默认 `State`，nil `State` 的入口返回错误（`NewStrategy` 为 panic）。
- **`BatchState` / `JobEnv` / `BatchMap` / `BarPriority`**（`batch_state.go`、`types.go`）：批量执行池，键为时间戳+市场组；`TakeReady(currMS, deterministic)` 返回就绪组（确定性模式下等待所有有效任务后按组 key 排序输出）。存在有效 K 线时间戳时，组内任务按与 `replay.BarPriority` 一致的 64 位 FNV-1a+avalanche 中性哈希优先级 `(BarPriority(barMS, symbol, bt_bar_order_seed), taskKey)` 排列交给 `OnBatchJobs`（可通过 `BatchState.SetBarOrderSeed` 或运行时配置 `BTBarOrderSeed` 指定种子，无 K 线时间戳的纯合成桩回退字典序），消除字母靠前品种在资金受限时的系统性优先偏差。
- **`RebalanceBatchWeights` / `BatchRebalanceOpts` / `BatchRebalanceResult` / `InverseVolWeights`**（`strat/batch_rebalance.go`，属 SDK 稳定面）：`OnBatchJobs` 跨品种组合调仓与风险平价工具。`RebalanceBatchWeights` 以 `Wallet().Equity()` 为分母按市价名义敞口对比 `targetWeights`（支持 `MaxGrossExposure` 超限等比缩放与同号 `DriftThreshold` 免调仓缓冲带，默认 `0.02`），严格分两阶段执行：第一遍全平清零项、全平反手旧仓并按 `ExitRate` 部分减仓超配项以先行释放保证金；第二遍按待开 `LegalCost` 降序（同额以 `BarPriority` 及品种名决胜）经 `submitEnter` 开新仓或同向补仓（减仓/平仓经 `submitExit`），碎单按 `MinCost`（基础货币，计入 `SkippedDustCount`）跳过，其余由规则集拒绝（`below_lot`/`below_min_notional`），并可挂载 `StopLossRate`/`TakeProfitRate`/`CallbackPct`/`Leverage` 个币保护单。`InverseVolWeights` 每根 bar 无条件推进各品种 `ta.NATR` 缓存并以 `signal / NATR` 归一化至 `targetGross`。
- **`PairUpdateReq` / `PairUpdateResult` / `PairUpdateHooks`**（`pair_update.go`）：动态品种更新的入参、结果与外部钩子（`SubWarmPairs` 必需；`ExitOrders` 在 `CloseOnRemove` 时必需；`Core`、`StrategyState`、`SymbolState`（`*catalog.Catalog`）、`Exchange` 为可选覆盖）。
- **`FuncProcessOrders` / `BindOrderProcessor`、`FuncAccountMetrics` / `BindAccountMetrics`**（`execution_state.go`、`account_state.go`）：订单处理器与账户资金读取器由 `biz/trader/job_orders.go` 在组装阶段一次性绑定（owner 必须是同一 `Trading` 指针）。
- **`Process` / `Options` / `Runtime`**（`runtime/runtime.go:Process`、`Options`、`Runtime`）：`Process` 为资源 owner（`runtimes`、`sharedAccounts`、`symbolAllocators`、`sidRegistries`、`schedulerClaims`）；`Options` 为构造参数（Storage、Markets、Config、Scheduler、AccountOwnerKey、SharedExecution、FencedExecution 等；`Markets` 是 `market.NewMarkets` 的结果，或用 `market.MarketsOf` 包装已有会话；`Symbols` 是绑定了这些市场的 `catalog.Catalog`，接受任意 scope 的品种、不做身份准入）；`Process` 另持熔断开关 `kill`（`core.KillSwitch`：`WithKillSwitch` 与同一进程根的其它 Process 共享，缺省自带私有开关，经 `rtenv.Env.Kill` 到达每个 Runtime）、`ProcessSet`（`WithProcessSet`）、账户 owner 注册表与围栏发送器；`Runtime` 内嵌共享只读的 `*rtenv.Env`（`Core`、`Clock`、`Config` 快照、`Symbols`、`Storage`（借用）、`Markets`（场所会话为借用）、`Kill`），另有 `Market`（`marketstate.MarketState`）、`Batch`、`Strategies`、`Orders`、`Trading`、`Accounts`（`rtenv.AccountBook`）、`Cron`、`Notifications`（`channel.Session`）、`FactorState`（可选）、`Catalog`（数据源目录）、`exec`（`Exec`，构造后不变）与 `life`（`lifecycle`）。运行状态不放进 `context.Context`，也没有包级运行时：Runtime 之间的隔离来自各自持有的 typed state。`Runtime.MarketOf(ins)` 返回品种的市场（`Symbols.MarketFor`）。
- **`plan.RequestV1` / `OutputV1`**（`runtime/plan/types.go`）：JSON 严格解码（`DisallowUnknownFields`，拒绝尾随内容）。`MarketSymbolV1` 以 `sid`/`venue`/`symbol` 标识品种并带契约形态 `asset`/`kind`/`inverse`：`venue` 作为 `Instrument.Scope`（也是已配置市场读取该品种的数据场所），`market` 是列出该品种的已配置市场标签（不在配置 `markets` 中则报错）；旧键 `exchange`/`exg_real` 已删除，严格解码会拒绝它们（`market_universe_sha256` 也随字段名变化）。`RequirementV1.JobMarket/TargetMarket` 同为市场标签（`frozenUniverse.label(ins)`，冻结 universe 之外为空）；传给 `ta.NewBarEnv` 的市场参数也是该标签。输出的 `SemanticPlanSHA256` 为版本化域分隔哈希。

## 策略 SDK 与引擎边界

- **策略作者面**：`strat` 导出的策略 API 是 `TradeStrat`（`Spec` + `Handlers`）、`StratJob` 的 SDK 方法集（顶层 `Enter/Exit/Data/Position` 与运行模式谓词，加四个分面）、`DataEvent`、选项式 `Enter/Exit`、`Event`、`DataSub/FinSub/Feeds().Derive`、`strat.RegisterStrategy/AddStratGroup`。`StratJob` 仍是具体类型，回调直接调用方法，没有按 bar 的接口分派。SDK 方法分组（共 9 个直接方法 + 四个分面，导出方法恰为 13 个）：顶层 `Enter/Exit`、`Data(sub)`、`Position(side, tag)`、`IsLive/IsBacktest/IsRealLive/IsWarmUp/NowMS`；`Orders()`（`CanOpen/Count/List/Lists/On/PendingEntries/PendingExits/AvgPrice/AvgCost/SetStopLoss/SetTakeProfit/RollEntry`，方向参数为 `strat.Side`）；`Feeds()`（`Ref/Ws/Env/Derive/Fin/RefFin/TmpEnv`）；`Facts()`（`Rules/Cal/TradingDay/IsOpen/Exposure/Continuous/Mapped/RollPolicy/ContractSymbols/Option/OptionChain/Bond/YieldCurve`）；`Wallet()`（`Equity/Available/Drawdown/MarginMode`）。会话算法不在 `StratJob` 上，见 `strat/kit`。
- **引擎面**：`strat/engine`（包名 `engine`，import `strat`，`strat` 不 import 它，由 `internal/archtest` 守卫）持有 `State`（实现 `strat.Host`）、job 注册表与稠密派发表、`WsSubJobRegistry`、轮换与 pair update、批量池、基本面装载、执行状态记账。biz、runtime、opt、data、goods、entry、web 引用 `engine.State/NewState/NewBatchState/FinalizePairRotation` 等；对单个 Job 的引擎操作经 `engine.Of(job)`（零分配值包装，内嵌 `*StratJob`）：订单处理锁（`BeginOrderProcessing/EndOrderProcessing/FinishOrderProcessing`）、队列（`DrainOrderRequests/DropEntryRequests/SetProjectedOrders/SetOrderCounts/TakeRollEntries/HoldRollEntry`）、运行时绑定（`BindRuntimeState/BindRuntimeMarket/OpenOrdersSnapshot`）、`series.DataJob/WsJob` 端口（`DataSubs/Fundamentals/OnWsTrades/OnWsDepth/OnWsSeries`）。必须读 Job 未导出状态的逐 bar 步骤（`SetData/InitBar/UpdateOrders/BeforeBar/AfterBar/DeliverMain/DeliverData`、派生流发布等）仍是 `engine.Of(job).Eng()`（`strat.JobEngine`，`strat/job_engine.go`，经 `internal/strathooks.Token` 守卫，其它模块不可达）上的少量入口。SDK 对引擎的反向需求只经 `strat.Host` 接口（`strat/host.go`）。`strat` 不 import `biz`（`biz` 已 import `strat`，import 环由编译器拒绝）、`strat/engine` 与 `script`，`data`/`execution` 不 import `strat`（`internal/archtest/layers_test.go` 的 `sidewaysForbidden`）。
- **令牌门控与稳定 import 集合（策略作者视角）**：`strat` 整包在稳定 import 集合内，但其引擎侧导出（`Kernel`/`JobEngine`、注册表改动入口 `ReplaceStrategy/UnregisterStrategy/RegisterStrategyResolver`、`NewJob/NewPlanJob/NewDataHub`、`InvokeFactory/LookupFactory/PrepareStratPolicy/CloneTradeStrat`、`Collect*Subs`、`CheckCustomExits` 等，名单见 `internal/sdkset` 的 `EngineOnly()`）不属于稳定面，按符号检查 import 的宿主会拒绝它们。其中 `Kernel`、`ReplaceStrategy`、`UnregisterStrategy`、`RegisterStrategyResolver` 还要求 `internal/strathooks.Token`：令牌类型在 `internal` 包、带不可导出字段，只有本模块的 `strathooks.Mint()` 能产生有效值，策略项目拿不到；零值（泛型推断可得）与 `struct{}{}` 在运行时 panic。作者只能 `RegisterStrategy/AddStratGroup` 注册自己的策略（重名 panic，不能替换或遮蔽已有定义）并使用 SDK 面；取不到交易所句柄、凭据、完整配置（`runtimeConfigFor` 不导出）、存储句柄与执行写入者。稳定集合本身（包清单、按符号收窄的包（`core` 只含超参分布、下单词汇常量 `OdDirt*`/`OrderType*`/`AmtDust` 与纯函数 `IsLimitOrder`/`SplitSymbol`）、外部模块 banta/gonum 纯计算包与 banexg/zap/gonum `optimize` 的收窄名单）由 `internal/sdkset` 定义，`tool sdk-imports [--json]` 导出；导出名快照 `internal/sdkset/sdk_import_set.txt`，有意变更用 `UPDATE_SDK_SURFACE=1 go test ./internal/archtest/ -run TestSDKImportSetSurface` 重新生成并同步 bandoc `strat_api_migration`。守卫（`internal/archtest`）：`TestSDKImportSetSurface`、`TestEngineOnlyNamesExistAndStayOutOfTheSnapshot`、`TestSDKExportMatchesGuard`（导出与守卫一致）、`TestSDKExamplesUseStableImports`/`TestSDKDocsUseStableImports`/`TestSDKImportTableMatchesGuard`（示例与文档的 import 与 bandoc 表）、`TestStrategySDKHasOneWayPerThing`，以及可达面守卫 `TestSDKReachabilityDenyList`/`TestSDKStableSurfaceDoesNotTouchDeniedPackages`/`TestReachWalkerFindsEveryShape`/`TestSDKExternalModulesAreClean`（从稳定符号沿结果类型、导出字段与方法、容器元素、回调参数求不动点，触到交易所句柄与凭据、完整配置、存储/数据库句柄、`execution/*` 写入者、`rtenv`、进程根、`os.File/Root`、流句柄（`io.Writer`/`io.Reader` 系接口、`io/fs.FS`、`bufio`、`log.Logger`、`os.Process`：作为参数由作者传入不算，取得其值才算）、`strathooks.Token` 即失败；带令牌参数的函数与 `JobEngine` 按门控处理；例外只在 `sdk_reach_allowlist.txt`，只许减少，现 1 项 `JobWallet.MarginMode`；`TestReachGuardRejectsExchangeSymbolsOfBanexg` 证明给 `banexg` 名单加入 `Venue`/`Exchange`/`NewHttpClient` 会被拒绝；`TestReachGuardRejectsStreamHandles` 证明 gonum `optimize.NewPrinter` 因 `Printer.Writer`（进程标准输出）被拒绝，故 `optimize` 按符号收窄且不含 `Printer`/`NewPrinter`）。守卫机制归 [01](01_foundation.md)「internal/archtest 守卫一览」；信任边界与宿主侧必需检查见 bandoc `guide/strat_custom.md#sdk_trust`（边界不防御 `reflect`/`unsafe`/`//go:linkname`，宿主须拒绝这些 import）。
- **请求类型**：`EnterReq/ExitReq` 是引擎与 biz 订单管理器消费的稳定内部请求值；`Enter/Exit` 在 SDK 边界把值类型 `Opt` 列表转换成它们（互斥选项组：尺寸 `Amount/Cost/Notional/Risk`、止损 `StopLoss/StopLossDist`、止盈 `TakeProfit/TakeProfitDist`；作用域错误和冲突在入队前返回参数错误），调用点只分配请求本身；`strat.ResolveEnter/ResolveExit` 构造而不入队。止损止盈默认值只来自 `Spec.StopLoss/TakeProfit`（相对入场价的比例）与逐单选项（逐单选项优先，阶梯止盈忽略 `Spec.TakeProfit`），`Spec.LocalStopLoss/LocalTakeProfit` 选择本地价格监控（回测与实盘）。
- **并发契约**：同一 `StratJob` 的所有回调与方法由一个 goroutine 串行调用；不同 Job 可并行（`ParallelOnBar`，每个 Job 一个 goroutine）；实盘 WS 推送（`DataRoleTrades/Depth/Live`）在数据 goroutine 上投递，与该 Job 的 bar 回调并发，同时被推送与 bar 回调访问的策略状态须自行同步，推送事件是独立分配的值。`TradeStrat/Spec` 由全部 Job 共享且只读，逐品种状态放 `StratJob.More`；`OnData` 的 `*DataEvent` 属于 Job 且被复用，仅在回调内有效。`strat/engine/concurrency_test.go` 用 `-race` 固化。
- **示例**：`strat/examples` 的七个策略各示范一种模式并带测试：`ma_cross`、`multi_tf`（辅助周期 `DataRoleInfo`）、`session_breakout`（`kit.OpeningRange` + `EvtDayRoll`）、`rank_pick`（`OnBatchJobs` 跨品种排名，`biz/trader/scenario_examples_patterns_test.go`）、`ws_flow`（`Feeds().Ws` 推送）、`derived_spread`（`Feeds().Derive`）、`quality_stock`（基本面）；JS 版在 `script/stratjs/examples/ma_cross.js`。

## 关键流程

### 派生订阅

- `Feeds().Derive` 和 `strat.NewDeriveSub` 声明表达式（语法由与因子表达式共用的前端 `pkg/exprlang` 解析；腿引用、标量函数目录与严格 NaN 语义由 `orm/derive` 定义）。注册任务时解析腿并发布派生订阅快照。轮换清除退出任务的派生注册及仅用于计算的腿订阅。采集专用腿不触发辅助回调。只有实际的腿进入数据订阅计划，`runtime/plan` 为它们输出 `derived_leg` 需求。
- Trader 在普通行情回调之后把闭合腿交给派生 hub，经 K 线流键索引分发。hub 按规格共享求值并保留仍有订阅者的状态。回测由 feeder drain 边界处理缺腿，实盘和 dry_run 由所属 Runtime 的时钟推进。结果先写入任务的 DataHub，再触发 `OnData` 的 Derived 分支。
- 派生行送入 `OnBatchInfos`，`JobEnv.Data` 为字段视图，OHLC 模式另外提供 `JobEnv.Env`。派生回调的交易意图沿用辅助数据的显式订单处理方式。

### 1. 策略注册与实例化
1. 工厂注册：`RegisterStrategy` / `AddStratGroup`（`strat/common.go`），快照用 `snapshotStratFactories`。
2. 运行期 `State.NewStrategy` / `State.NewStrategyChecked`（`strat/engine/state.go`）：按 `pol.ID()+ToYaml` 缓存；经 `strat.InvokeFactory` 调用工厂 → `CloneTradeStrat` → 默认值（`MinTfScore=0.75`、`StopLoss`、`RunTimeFrames`、`OdBarMax`）→ 绑定 runtime 依赖（`TradeStrat.BindRuntime`：配置、账户簿、Core、Clock）。找不到策略工厂（包括未激活的 `js:` 策略），或工厂通过 `pol.Require`/`Requiref` 或显式非 `runtime.Error` panic 拒绝参数时，归一为 `*config.BadParamError`（`core.ErrBadConfig`）：`*Checked` 返回 `*errs.Error` 且不写入策略缓存，无后缀 `NewStrategy` 抛出 `*config.BadParamError`。真正的 Go `runtime.Error`（空指针、越界、除零、类型断言失败等）原样向上 panic。
3. 没有 Runtime 时用 `engine.CheckPolicy(pol)`（`strat/engine/common.go`）校验 policy：在一次性 `State` 上构造策略，把工厂声明的超参定义 `MergeDefsFrom` 到调用方 pol（保证 `HyperParams()` 可用），并在 pol 未设 `RefineTF` 时写入策略默认值。
4. `State.CalcPairTfScores`（`goods.go:allAllowTFsForStateChecked`）与 `State.LoadJobs`（`main.go:loadJobs`，含 `PairDup` 专属参数）均调用 `NewStrategyChecked` 向上透传 `core.ErrBadConfig`；`runtime/plan/inspect.go:makeStrategy` 调用 `NewStrategyChecked`，参数约束错误以 `[BadConfig] <msg>` 记入 `Unsupported`（`constructor_panic`），真实 `runtime.Error` 仍由 `recover` 保留原始 `runtime error:` 文本。

### 脚本策略（`js:<name>`，`script/stratjs/adapter.go`）
- **工厂解析**：适配器在 `script/stratjs`（包名 `stratjs`），`strat` 不 import `script`。`engine.RegisterStrategyResolver(prefix, strat.StrategyResolver{Resolve, Prepare})`（包装 `strat.RegisterStrategyResolver`，后者需令牌；`common.go`）是进程级前缀解析表；`stratjs.Register()` 显式注册 `js:` 解析器（幂等，`runtime.Process.SetScriptHost` 与 `entry/script_host.go` 调用，不靠 `init`）。`State.newStrategy` 先调 `PrepareStratPolicy`（把脚本哈希写入 `pol.More["script_hash"]`，使 `pol.ID()+ToYaml()` 随脚本内容变化而 `ID()` 不变），工厂表未命中时再走前缀解析器，所以 Runtime 创建后才激活的脚本也可见。`Resolve/Prepare` 接收发起解析的 `strat.Host`（即该 `*State`），从它的 `stratjs.Host` 取版本源，所以两个 `State` 可以拥有不同的脚本源：`Host{源, 通知器, 授权器}`（读写锁保护）经 `State.Ext/SetExt/LoadOrStoreExt`（`strat/engine/state_ext.go`，包外的每 `State` 扩展槽）存放，`stratjs.Attach(state, host)` 挂接（引用共享：宿主后续的 setter 对所有挂接它的 `State` 可见），`stratjs.SetSource/SetTradeAuthorizer(state, …)` 与 `Host.SetNotifier` 作用于该 `State` 自己的宿主；`runtime.Process.SetScriptHost(*stratjs.Host)` 设置其后创建的 Runtime 在 `NewRuntime` 中挂接的宿主，`entry/script_host.go` 的 `installScriptHost` 为每个数据目录构建一个宿主并注入会话的 `Process`。没有包级脚本宿主；`stratjs.NewRegistrySource(reg)` 适配 `script.Registry`。策略槽的入口名只在 `script.StrategyEntries()`（`script/slots.go`）定义一次，引擎与适配器共用。示例脚本 `script/stratjs/examples/ma_cross.js` 同时是适配器测试的输入。
- **构造**：只读 meta，不执行 JS。槽位须为 strategy，`onData`/`onBar` 二选一；`meta.timeframes/warmup/version/subs` → `TimeFrames/WarmupNum/Version/OnDataSubs`；带范围的 `meta.params` 经 `Def/DefInt` 声明超参。
- **回调**：`OnData/OnBar/OnOrderChange/OnCheckExit` 是固定闭包；每次调用 `resolve()` 读取 Registry 当前版本，与构造时版本比较 `timeframes/warmup/subs/回调集合`，兼容则热切换，否则保持旧版本并记一次告警。`ctx.state` 与 `stateVersion` 按 `*StratJob` 存在 Go 内存（`StratJob.More` 不被检查点保存，脚本状态也不进检查点，重启靠预热重建）；调用串行化于 Job 状态锁。
- **意图**：`scriptIntentSink` 实现 `script.IntentSink`，把请求构造成 `EnterReq/ExitReq` 后调用 `engine.Of(job).SubmitEnter/SubmitExit`（即原有校验与入队），`CommandID=js/<name>/<hash12>/<event>/<seq>`；拒绝只记日志，不算脚本失败。`Host.SetTradeAuthorizer` 注入 `func(stratjs.TradeRequest) (release, error)`：请求含账户、品种、承载策略 `js:<name>`、`Real` 与名义金额估计（`legalCost`，否则 `amount*价格`，再乘杠杆；未给出则为 0），`entry/script_host.go:scriptTradeAuthorizer` 对真实账户调用 `control.ScriptPreAuthGuard.CheckIntent`（`biz/control`：规则、额度预占、熔断、`allow_real_account`），订单未入队时调用 `release` 归还额度；非真实账户（回测、纸面、dry_run）只检查 `KillSwitchPaused`；真实账户实盘在未注入授权器时默认拒绝；`Host.SetNotifier` 注入 `ctx.notify` 投递（策略层不依赖 biz/rpc）。
- **失败保护**：调用失败 → 实盘 `stratjs.Source.ReportFailure`（Registry 连续 N 次自动回滚）；回测中调用失败直接 panic 中止本次回测（不上报、不回滚）；成功 → `ReportSuccess`；`onCheckExit` 失败返回 nil 走默认止损。
- `DataFields.RawValues()` 提供事件字段 map 的浅拷贝，供脚本 `ctx.bar` 使用；`onData` 路径只在脚本读取 `ctx.bar` 时才调用它。
- **热路径性能**（`script/stratjs/adapter.go`、`script/ctx.go`、`script/engine.go`）：`scriptJobState`（受 `mu` 保护）为 `onData`/`onBar` 各持有一份整个 Job 复用的 Input map，其中 `bar/event/position/orders` 是 `script.Lazy`（读取时才构造），`ctx.ta` 是 `*script.Module`（`taHost{env}` 为接收者，指标方法每个运行时只建一次对象）；`Math.random` 种子经 `CallInput.SeedFunc` 惰性计算；`evKey` 只在提交意图时格式化；意图/通知 sink 随 Job 状态复用；`Granted` 为包级切片。引擎侧 `ctx` 是每运行时复用的动态对象，超时定时器、`callState` 复用，能力集为位掩码。信息 bar、订单回调、`onCheckExit`、`migrate` 等冷入口仍每次新建 Input map。`ctx.ta.*` 参数错误抛出可捕获的 `TypeError`（不会触发 host panic 丢弃运行时）。`BenchmarkJSDualMA`/`BenchmarkNativeDualMA`（`script/stratjs/bench_test.go`）用同一份 K 线比较 `examples/ma_cross.js` 与原生 DualMA，`TestJSDualMAOverheadBound`（`script/stratjs/ratio_test.go`，非 `-race`）守住 JS/原生耗时比（上限 6x）与每 bar allocs（上限 65）。

### 2. 加载 Job（`strat/engine/main.go` `State.LoadJobs` → `loadJobs`）
`LoadJobs` 要求非空的 `*State` 与 `*ormo.OrderState`，否则返回错误；`core.State`/`catalog.Catalog` 一律取 `State` 绑定的 Env，不作为参数传入，也没有“指定交易所”参数：品种的场所由其所在市场（`exchangeOf`）决定。
1. 整体持有 `lockJobsWriteForState`，结束后再回调 `OnShutDown` 与 WS 退订（`main.go` 附近的 defer），避免回调在锁内执行。
2. 备份并重建周期映射（`ReplaceTimeFrameState`）并清空撮合周期表（`ReplaceOrderMatchTfs`）；`resetJobsLocked` 将旧 Job 设为禁开。
3. 对每个 `RunPolicy`：`NewStrategy` → `getPolicyPairs`（品种解析） → `policyMarketPairs`（只保留属于该策略 `run_policy[].markets` 的品种，省略 `markets` 时不过滤；无市场列出的品种由唯一的市场服务而保留） → `callSymbols`（`OnSymbols`） → 对每个品种 `PickTimeFrame` 选周期 → 若 `pair_params` 对该品种有专属参数（`RunPolicyConfig.PairDup(market, symbol)`）则重新 `NewStrategy` → `State.ensureJob`（`strat/engine/main.go`）。
4. `State.ensureJob`（经 `prepareJobs`）：Job 按（策略、市场、品种、周期、账户）创建，不交易该品种所在市场的账户被跳过（`MarketCtx.TradedBy(account)`）；为其余每个允许开单的账户创建 `StratJob`（共用一个 `strat.Runtime`：Host、core、时钟、目录、所在市场的场所），调用 `OnStartUp`，然后 `CollectDataSubs` 注册辅助订阅到 `accInfoJobs`，并为 K 线订阅初始化 `BarEnv`。若有自定义非 K 线辅助订阅但没有 `OnData`/`OnBatchInfos`，或完全没有消费回调，直接 panic。
5. 轮换清理（`main.go`，`exitOds`）：开仓上限均为 -1（`SetOpenLimits`）的旧 Job 若仍有入场则保留并跟踪，否则 `SetPairRemovalPending` 并进入待清理列表；`accInfoJobs` 中已移除的项被剔除。
6. 返回 `pairTfs`（供数据订阅端使用）与 `accExitOds`（需要外部平仓的订单）。

### 3. 单根 K 线事件（调用方：`biz/trader/trader.go`，本模块提供的顺序）
1. 主周期：`job.SetData(evt)`（更新 `DataHub`，复制最新事件的原始值并发现新增自动序列，内置 K 线序列仅注册一次；随后把基本面时点视图推进到该事件的结束时间，见 6b）→ `JobEngine.SetWarmUp(isWarmup)` → `job.InitBar(curOrders)`（`strat/common.go`：更新 `CheckMS/LastBarEndMS`、必要时 `UpdateOrders`；实盘丢弃上一轮未处理请求并打 WARN，回测静默丢弃）。
2. `OnData(DataRoleMain)`；若设置了 `OnBatchJobs` 则入批量池，并保留该 Job 自己的入场/出场到批量回调之后。
3. 非预热时：`CheckCustomExits`（`common.go`，对 `CanClose()` 订单调用 `OnCheckExit`/回撤平仓） → `odMgr.ProcessOrders(job)`（经 `strat/engine/job_exec.go` 的 `ProcessRuntimeOrders` 回到 `biz`，完成撮合或提交）。
4. 辅助周期：`onAccountInfoSeries`（`biz/trader/trader.go`）对订阅该 key 的 Job 调用 `SetData` 与 `Eng().DeliverData(DataRoleInfo, …)`（投递 `OnData`，事件带该品种/周期的 `Env`），已在主路径处理过的 Job 通过 `handledJobs` 去重。
5. 批量：`BatchState.TakeReady` 就绪后调用 `OnBatchJobs`/`OnBatchInfos`（`biz/trader/jobs.go`）。
6. execution 支撑的账户（`TSOrderMgr`）：`UpdateByDataSeries` 先把已收盘非预热 bar 交给策略侧结算宿主（`observeLedgerBar`）：推进日历日切与除权，并在 dry_run 把该品种的市场状态（bar 自带的 `limit_up/limit_down` 价格带、状态列、日历时段）经 `paperMarketSink` 发给纸面场所（内嵌账户直达借用账户，远程账户走 Hub 的 `settle-market` 路由），使纸面成交与回测撮合使用同一套守卫；真实账户没有该 sink。见 [05](05_biz_orders_live.md) §5b。

### 4. 开单意图（`Enter` → `strat/base.go:submitEnter` → `openOrder`）
1. 基础校验（`openOrder`）：`Tag` 非空；`gateEntryDirection`：规则集 `ShortAllowed` 为假的品种开空以 `no_short` 经 `EvtOrderRejected` 拒绝（不返回错误），`Orders().CanOpen(short)`（`Spec.EachMaxLong/Short` 的有效开仓上限与运行时禁开）为假时返回开仓被禁用的错误；`checkEnterReqValues`：NaN/Inf、`Risk`（`[0, 1]`）与 `Trail` 回调率（`[0.05, 50]`）范围、`Limit/Stop` 非负有限，显式 `OrderTypeMarket` 时拒绝 `Limit > 0`。
2. 价格：预热期用 `Env.Close`，否则 `currentPrice(side)`；限价取更优价；同时设置 `Stop > 0` 与 `Limit > 0` 时保留 `Stop-Limit` 双参数（触发价已越过时退化为限价挂单）。
3. 金额（`sizeEntryCost`，仅在 `Amount` 与 `LegalCost` 都未指定时执行）：若 `Risk > 0` 且解析出有效止损价（`|enterPrice - slPrice| > 0`），按 `LegalCost = (s.Wallet().Equity() * req.RiskRate) / (|enterPrice - slPrice| / enterPrice)` 计算并受账户/请求最大杠杆与 `max_stake_amt` 封顶；否则按 `LegalCost = 基准金额 × StakeRate × CostRate` 计算；随后经 `open_vol_rate` 封顶（以最近 5 根均量与单位基础货币价值折算）；金额舍入为零报 `rounds_to_zero`，最小下单量由规则集决定（`probeEntry`）；`Rules().AdjustableLeverage` 为假的品种 `Leverage` 置 0。
4. 止损：`StopLossDist`（`StopLossVal`）> `StopLoss` > `Spec.StopLoss`（`strat/base.go:resolveStopLossPrice`）；方向错误返回错误。`Spec.LocalStopLoss` 时写入 `ormo.OdInfoLocalStopLoss` 标记，实盘不在远端交易所预挂止损/追踪条件单，但回测与实盘均继续保留本地价格监控止损。
5. 止盈：指定 `TakeProfitLadder`（`TakeProfits`）时校验各级 `Price/Val/Rate` 与 `ExitRate`（总和不超过 1，且与单级止盈互斥，忽略 `Spec.TakeProfit`）；否则按 `TakeProfitDist` > `TakeProfit` > `Spec.TakeProfit`（`strat/base.go:resolveTakeProfitPrice`）解析并校验方向；`Spec.LocalTakeProfit` 时写入 `ormo.OdInfoLocalTakeProfit` 标记仅本地监控止盈。
6. `enqueueEntry`（`strat/execution_state.go:enqueueEntry`）：预热期返回 false（调用方仍得到 nil）；否则追加到私有入场队列并增加内部未完成订单计数（`Orders().Count` 只读订单列表，不含已入队请求）。

### 5. 平仓意图（`Exit` → `strat/base.go:submitExit` → `closeOrders`）
1. 同向无订单直接返回 nil；`Tag` 必填。
2. 限价退出在有利侧（平多 `Limit<现价`、平空 `Limit>现价`）转为该订单的限价止损（`SetStopLoss`），不入队（`base.go`）。
3. 其余 `enqueueExit`（`execution_state.go`）。

### 6. 订单事件与回调
- 订单状态变化经 `state.FireOdChange(acc, od, evt)` 先投递账户回调，再投递通配回调。分发读取锁内取得的切片范围，回调期间追加的注册从下一次分发开始生效。`OrderEventTime` 决定事件时间戳。
- `trader.InitOdSubs` 在触发 `HedgeOff` 与 `OnOrderChange` 前刷新 `StratJob.UpdateOrders`，并在回调后调用 `ProcessOrders(job)`（`SimBroker.ProcessOrders` 完成入单/出单后同步刷新 `StratJob` 订单快照），支持 `refine_tf` 子周期成交时在 `OnOrderChange` 中读取最新持仓快照并即时入队反向网格限价单或止盈单。
- `OdChg*` 常量（`strat/types.go`）：`OdChgNew/Enter/EnterFill/Exit/ExitFill/OrderChanged`。
- 已创建订单的未成交终止一律触发 `OnOrderChange(OdChgExitFill)`（`Enter.Filled == 0`，`ExitTag` 为原因，`Info[Reject]` 为账本拒绝码）：成交时账本/市场拒绝（`SimBroker.rejectEntry`：`insufficient_funds` → `force_exit`，其余 → `fatal_err`）、限价入场 `StopBars` 超时（`ent_expire`）、OCO 败者（`oco_cancel`）、策略撤销未成交入场（其 `ExitReq.Tag`）、回测收尾（`bot_stop`）；与 `EvtOrderRejected` 并行投递，二者都会送达。Hub 对应 `deliverDrops`/`deliverPending`，共享账户路径的真实撤销/拒绝为 `OdChgOrderChanged`。出场被账本拒绝（T+N 未到可卖等）不终止订单，不触发 `OnOrderChange`。回归：`biz/trader/order_end_notify_test.go`。

### 6a. 复权变化与预热重放（`data/feeder_adjust.go`、`strat/engine/adjust_event.go`、`orm/adjust.go`）

K 线只存原始价。有因子线（`orm.FactorLine`，`Queries.GetFactorLine(sid)`：股票的累计后复权因子、连续合约的换月表）的品种，feeder 在 bar **进入时**按市场的 `markets.<label>.adjust`（none/pre/post，默认 pre）调整：预热读取、`onNewData` 的基础 bar、粗粒度加载器、缺口补齐都先过 `FeederAdjust.apply`，因此聚合、预热缓存与回调处于同一价格空间。

- **pre（动态前复权）**：锚点是 feeder 已吸收的最新因子点，`price(t) = raw(t) × F(t)/F(锚)`；最新一段比例为 1，行原样返回（无拷贝、无分配、`Values` 无 `factor` 键），所以最新 bar 即原始可成交价，且不使用锚点之后的因子（无前视）。无因子线的品种（全部加密品种）每批只多一次空判断。
- **post**：`raw × F(t)`，历史不变。**none**：不调整。
- 被调整的行是拷贝：价格类字段乘价格比、数量类字段乘 `S(锚)/S(t)`（只有拆分/配股改变股数）、金额类与其余字段不变；字段类别是数据（表族列定义 `BarField.Adj` + `orm.RegisterFieldAdjRule` 注册的扩展列规则）。`Values["factor"]` 为已应用的价格比，`DataSeries.Adj` 带段信息；`DataSeries.RawFloat(key)` 还原原始值。事后拼接到已调整 bar 上的落库扩展列经 `AdjInfo.ScaleValue` 进入同一空间。

因子在时间 T 生效时（除权日、换月；实盘还包括下载器稍后才落库的因子，feeder 每 60s 运行时钟重读一次因子线），回测与实盘走同一段代码（`adjustIncoming` → `reAnchor`），在跨越 T 的那根 bar 投递之前：

1. 同批中早于 T 的 bar 先按旧锚点投递。
2. 换月事件不触发 `OnEnvEnd`：持仓处理由订单管理器的换月处理器完成（`05`§5b），顺序为价位换算之后、`EvtContractRoll` 与预热重放之前。
3. 每个因子点生成一个 `orm.AdjEvent`（`Sid`、`TimeMS`、`Kind`=corp_action/roll、`PrevFactor`/`Factor`、`PriceRatio`=旧/新、`ShareRatio`、`Actions`=该除权时刻的 `corp_action` 行、`PrevSubID`/`SubID`、`Mode`、`LevelRatio`、`Replayed`），交给 `engine.State.ApplyAdjEvent`：
   - 该品种 job 的价位（`JobEngine.RescaleLevels`：最优价表与未提交的入场/出场请求的限价、触发价、止损止盈价与距离）与该品种未平订单的挂起价位（`ormo.InOutOrder.RescalePriceLevels`：未成交入场的 `Stop`/`InitPrice`/`Enter.Price`、未成交出场价、止损止盈触发状态、阶梯止盈未完成档、追踪止损的激活价与最优价）乘 `LevelRatio`。规则对拆分、分红、换月相同：价位保持与价格序列的相对位置，即乘 旧因子/新因子（2 拆 1 为 0.5，现金分红为 (收盘−每股现金)/收盘，换月为新旧合约价比）；post 下价格空间不动，`LevelRatio`=1。数量、已成交价、资金不动，由执行账本依据同一事件重述。
   - `Replayed` 为真时清空所有 job 中该品种的 DataHub K 线视图（`DataHub.ResetSid`，含其他品种 job 对它的订阅）。
   - 通知 `State.AddAdjEventSub` 注册的观察者；随后调用 feeder 的 `OnAdjEvent`。
4. pre 且已预热：未闭合聚合桶、`Latest`、延迟桶换算到新空间，丢弃预热缓存，对所有已预热周期按最大预热根数重读并重放预热窗口（`WarmTfs(T, nil, nil)`：指标环境 `Reset`，bar 以 `IsWarmUp=true` 投递，不产生订单），之后恢复回测时钟与各周期游标。post/none 不重放（post 历史不变；none 不调整，但价位仍按 `LevelRatio` 换算）。
5. 触发 bar 正常投递。

只有该品种的 feeder、环境、视图与价位被触及。订单、撮合、持仓始终使用原始价：pre/none 下投递的最新 bar 就是原始价；post 下撮合须用 `RawFloat`。

#### 连续合约任务（`strat/job_roll.go`）

策略的 job 绑定连续合约（`Combined`）：K 线、指标、信号都在拼接序列上；订单、持仓、成交落在真实合约上（`05`§5b）。`Facts().Mapped()` 返回当前生效的合约（非连续合约为 `job.Ins`，首根 bar 前为 `nil`）；换月事件（`orm.AdjEventRoll`）移动映射并投递 `EvtContractRoll`，`Event.Corp`（`AdjEvent`）含 `PrevSubIns/SubIns`。订单带 `SignalSid/SignalSymbol`（`ormo.InOutOrder.SignalSid()/SignalSymbol()`，`Info` 键同名，`orm/ormo/signal.go`），job 按信号品种拥有订单，`Exit` 与 `ExitReq.SignalSid` 按它过滤。feeder 的换月只做数据与价位换算（`data/feeder_adjust.go`）。`data.NewSourceSeriesFeeder`/`FeederSource` 让测试与宿主不接数据库运行真实 feeder。


### 6b. 时点参考数据：策略中的基本面（`strat/fin_*.go`、`data/fin_*.go`）

基本面不是行情流：不注册 `DataSource`，不经 feeder/provider 回放，不参与预热 bar 计数，也不逐 bar 查库。策略对它的读取是“时点视图”：Job 持有游标，游标读 Runtime 内共享的不可变时间线（`fin.FinTimeline`，表与时点规则见 `02_data_storage.md` §12）。回测与实盘走同一段代码。

**声明**：在 `OnDataSubs` 返回 `strat.FinSub(statement, period, fields...)`，即 `DataSub{Source: fin.FinSource(statement, period), TimeFrame: "event", Frequency: event, Fields}`。`period` 为空是默认视图（财报为最新已发布报告，估值为日度快照），`ttm`/`annual`/`quarter` 为其它视图；同一报表的两个视图是两个 source。`Ins` 为空指 Job 自己的品种，`Feeds().RefFin(symbol, statement, period, fields...)` 指向同一 venue 的其它品种（不需要该品种的 K 线订阅）。`fields` 可以是标准字段名，也可以是来源的长尾字段；不写则为该报表的标准字段。未知报表或该报表没有的视图在声明时 panic。

**与行情订阅的边界**：`CollectDataSubs*` 返回的是 Job 的“供数计划”（要补齐、预热、回放的流），不包含基本面视图；`CollectFinSubs(job)` 单独返回它们（已绑定品种、source 规范化）。因此 info Job 注册、预热计算、policy 周期分组、K 线字段并集都不会见到 `event` 周期的基本面订阅。数据层对直接传入的订阅用 `fin.IsFinSource` 判别：`DataSourceCatalog.CompileSubscriptionPlan` 跳过这类请求（不成为计划中的流），`collectRuntimeDataSubs` 不把它们当第三方序列补齐。

**时间线缓存（`State.fin`）**：键为 `FinKey{Source, Sid}`，同一视图同一品种的时间线被所有 Job、所有账户共享，跨品种刷新保留，`State.Reset` 清空。读路径无锁：比较代际计数并读快照 map；装载与刷新构造新 map 后原子替换。每个视图记录已装载的字段并集、品种与窗口：
- 新品种只读该品种；新字段或更大的窗口重读该视图的全部品种；没有任何行的品种得到空时间线（`FinView.OK()==false`），不是错误。
- 批量装载：`strat.LoadJobFundamentals(ctx, jobs, startMS, endMS)`（每个视图一次查询）。`source.SeriesRuntime.Ensure` 在补齐第三方序列之前调用它（回测在首根 bar 之前经 `opt` 的 `syncThirdPartySeriesRange` 到达），窗口为 `[startMS - 各 Job 主周期预热, endMS]`；实盘 `State` 不设上界。
- 按需装载：Job 的第一个事件（或第一次 `Feeds().Fin`）发现视图未装载时装载自己的视图，窗口起点为该事件的结束时间，回测上界为配置的 `TimeRange.EndMS`。回测中装载失败 panic（声明了基本面的回测不能在没有它的情况下运行）；实盘记录错误并在下一个事件重试。
- 财报视图总是读入全部历史（上期、同比需要）；日度视图（估值）从窗口起点前 45 天读起。

**推进点**：`StratJob.advanceFin(tMS, warmUp)` 是基本面对 Job 变为可见的唯一位置，`tMS` 为正在处理的事件的结束时间。它由 `StratJob.SetData`（每个事件，`dataEndMS(evt)`）和 `StratJob.InitBar`（每根主周期 bar，`Env.TimeStop`；只实现 `OnBar` 的策略其主周期 bar 不经过 `SetData`）调用，都在策略回调之前。没有基本面订阅的 Job 共享空状态，代价是一次指针比较。
- 时间前进：每个视图 `cursor.Advance(tMS)`，无新发布时是一次比较、零分配；当前报告变化时向 Job 的 `DataHub` 发布一条 `DataSeries{Source, Sid, TimeFrame:"event", TimeMS: pubMS, EndMS: pubMS+1, Closed, IsWarmUp, Values}`，`Values` 是时间线上该行的共享只读 map（`DataFields` 只复制它）。
- 时间回退（复权重锚后的预热重放、较慢流的事件）：`SeekTo(tMS)`；当前报告与已发布的不同则重建该视图（清空 `DataFields`，从头按发布时间重放到 `tMS`），重放的 bar 看不到其结束之后发布的报告。Job 的第一个事件也走这条路径，因此 `DataFields` 的序列从一开始就是“截至当时的历次当前报告”。
- 代际变化（装载或刷新替换了时间线）：视图换到新时间线并在 `tMS` 处重建。
- 发布不经过 `DataHub.Set`：视图的 `DataFields` 标记为 `pit`，不推进 hub 的事件时间，`AllReady` 跳过它。

**读取**：`job.Feeds().Fin(sub) *FinView`（指针在 Job 生命周期内稳定，nil 安全）与 `job.Data(sub) *DataFields`（当前报告的字段，加 `period_end`、`period`、`currency`、`pub_ms`；各字段的序列为历次当前报告）。`FinView`：`OK`、`Field(name) int`、`At(idx)`、`Float(name)`、`Prev`/`YoY`/`Growth`/`YoYGrowth`（及 `*At(idx)` 形式）、`Lag(k, name)`、`PeriodEnd`、`PubMS`、`Period`、`Currency`、`NowMS`、`AgeMS(nowMS)`、`Fresh(maxAgeMS)`、`Fields`、`Data`、`Instrument`。`Field` 的下标是视图自己的字段序（声明顺序），在 Job 生命周期内不变，与时间线的列序无关；视图只暴露自己声明的字段。时点语义全部来自 `fin.FinCursor`：当前报告是已发布的期末最新的报告期的最新版本；旧报告期的重述不会成为当前报告，但自其发布时刻起改变 `Prev`/`YoY`。TTM 是 `ttm` 视图（存储行，发布时间为四个季度中最晚者）。

**同步**（`data/fundamentals/fin_sync.go`）：`EnsureFundamentals(ctx, deps, instruments, statements, nowMS)` 对每个品种取其市场的数据 venue（`deps.For(ins)`），仅当该 venue 具备 `banexg.FundamentalsFetcher` 能力且未 `NetDisable` 时调用 `fin.SyncFundamentalsDue`（按水位节流），最多 4 个品种并行，返回有新增行的品种数。`FundamentalsDownloadAllowed` 为假时不下载：Runtime 的 `NetDisable`，或回测中的 `bt_no_kline_download`。它尽力而为，从不使运行失败。`InstallFundamentals(deps)` 由 `NewHistProvider`/`NewLiveProvider` 调用（隔离的订阅代际不安装，每个 `State` 只装一次）：把 `State` 的装载器指向 Runtime 的存储，并安装同步钩子——`State` 装载此前未读过的品种之前先同步它们。所以一次运行的首次装载（回测在装载时间线之前，实盘在启动时）会先同步；同步从不挂在 K 线下载路径上。

**实盘调度**（`data/fundamentals/fin_sched.go`）：实盘 Runtime 的同步钩子第一次被调用时启动一个 `FinScheduler`（随 `deps.context()` 结束）。它每分钟检查一次 `State.FinDemands()`，按（品种日历，报表集合）分组；每组在该市场当日最后一个时段收盘后 `FinSyncDelayMS`（30 分钟）到期一次（午间休市不算收盘；全天候市场或日历未覆盖时为 00:00 UTC 后 30 分钟）。到期时以 4 小时的最小间隔同步该组，然后调用 `State.RefreshFundamentals`：重读已装载的视图，仅替换行数或最新发布时间变化的时间线（行只追加），因此其它进程写入的行也会被读到。一组首次出现时只登记不同步（装载它的那次已同步过）。

### 6c. 期权与债券的策略接口（`strat/job_option_bond.go`）

- `job.Facts().Option()`：`OptionFacts`（右、行权价、到期、乘数、行权方式、交割方式、解析后的标的），方法 `Years/Intrinsic/Price/Greeks/ImpliedVol` 绑定 `pricing` 的 Black-Scholes-Merton；`job.Facts().OptionChain(catalog.OptionChainQuery)` 默认以本品种（或本期权的标的）为标的、以当前时间为时点返回期权链。
- `job.Facts().Bond()`：`BondView`（`AccruedPct/Yield/CleanPrice/ModifiedDuration/Convexity/YearsToMaturity/CarryPct`），条款来自 `bond_info` 序列（`State.SetBondLoader` 可替换）；`job.Facts().YieldCurve(ins, atMS)`：按期限插值的收益率曲线。
- 账户侧同 `job.Facts().Exposure()`；下单照常 `Enter`（空头期权由规则集保证金模型准入，缺模型时以 `no_margin_model` 拒绝）。策略选链用 universe `producer: option_chain`（`goods/producers_option.go`，参数 `underlying/min_days/max_days/moneyness_low/moneyness_high/strike_low/strike_high/right/tf`，标的价取刷新时点前最后一根已收盘 K 线）。

### 7. 动态增删品种（`TradeStrat.UpdatePairs` → `applyPairUpdate`，`pair_update.go`）
1. hooks 只取自 `PairUpdateReq.StrategyState.PairUpdateHooks()`；`StrategyState` 为空或该 `State` 未安装 `SubWarmPairs` 时返回错误。
2. 新增：计算周期评分、`ensureJob`，若 `CollectWsSubs` 有推送订阅则注册 WS；记录 admission。
3. 删除：`SetOpenLimits(-1,-1)`；若 `CloseOnRemove`，`SetPairRemovalPending(true)`、从 WS 退订、收集订单；释放写锁后调用 `OnShutDown`、退订回调、`hooks.ExitOrders`；再次加锁删除无未决订单的 Job。
4. 最后 `SubWarmPairs(allWarms, true)` 同步数据订阅。
5. 有未决订单的 Job 保留在 `accJobs`，由 `FinalizePairRotation`（`main.go`）在终态订单事件后删除（`biz/trader/jobs.go` 调用）。

### 8. 停机
- `Runtime.Stop`：`exec.stop()`（共享账户借用的 `Stop`）→ `stopScheduler()` → `Core.Stop()`（按注册逆序触发 `OnClose` 钩子，即 `core.State.OnExit` 的 `internal/shutdown.Stack`）。非阻塞、可重入；所有权判定在 `lifecycle.beginStop`。
- `Runtime.Close` → `closeOwned`：`lifecycle.beginClose` 决定本次调用是同步 owner、异步 owner（持有回调租约时先 Stop）、等待者还是仅记录请求；owner 依次：Stop → `lifecycle.beginJoin` → `Core.JoinExit` 执行 `OnCloseWait` 钩子（LIFO，晚于全部 `OnClose` 钩子，等调度器排空；provider、socket、通知会话的 Join 都注册在这里）→ `endJoin` → 等待回调租约 `callbackWait` → 依次 `Market/Symbols/Batch/Strategies/Orders/Trading.Reset()` → `Core.Close()`。`Storage` 与 `Markets` 的场所会话为借用，不关闭。
- `Process.Close`（`runtime.go`）：标记 closed 并等在建 Runtime 完成 → 停账户 owner → 关闭全部 Runtime 并 Join → 账户 owner Join → 关闭共享账户 → 关闭 SID registry → 注销活动 Process。`Process.Stop` 只发布取消（停账户 owner 与各 Runtime 的 `Stop`）。
- 正常 runner 路径：entry 先 `t.Run()` 返回再 `rt.Close()`；live 的 `LiveShell` 外壳在停止时执行关停相位：先取消并关闭 `LiveProvider`（handler 准入关闭、socket 停止并等待已接纳的 handler），再 Join，保证 `t.Run()` 返回后 provider、socket 与 trader 回调都已 join；`Runtime.Close` 本身不拥有全部 live goroutine，该保证依赖 runner 的接线。

- execution 路径（`BindFactorTSJobs` 绑定的 Runtime）的策略停机钩子由 `runtime/live_hooks.go:bindLiveHooks` 以 `OnCloseWait` 注册一次：`runStrategyShutdown` 先等回调租约（此时 provider 已不再投递行情），再调用 `State.ExitJobs`（逐 Job `OnShutDown`、退订 WS），早于 `Strategies.Reset`。

### 9. Runtime 构造（`runtime/runtime_build.go` `Process.NewRuntime`）
1. `beginRuntimeConstruction`（与 `Process.Close` 互斥）→ 校验 `Options`（Hub/Shared/Fenced 组合规则；`validateRuntimeMarkets` 要求每个场所会话的适配器给出非空 id 且与场所 id 一致）。
2. 确定存储 namespace（`runtimeStorageNamespace`）、SID registry（`initSIDRegistryOwned`，仅在 `Database.SIDRegistryURL` 配置时）、`initSymbolAllocator`（按 namespace 复用 `SIDAllocator`）。
3. 构造 `core.State`、`btime.ClockState`、`catalog.Catalog`（`NewCatalogWithAllocatorForVenue`、`BindStorage`、`BindExSymbolRecoveryDir`；有市场时 `BindMarkets(opts.Markets)`）、`scheduler`（`claimScheduler`）；`core.State.Markets = opts.Markets.Refs()`。未显式给出 `Options.Pairs` 时活动品种取配置 `pairs` 的原始写法，待 `SyncMarkets` 解析后重新发布。
4. 构造 `Runtime{...}`：`Accounts` 为 `rtenv.NewAccountBook(runtimeAccounts)`（账户配置克隆与其锁），`Strategies: engine.NewState()`、`Batch: strat.NewBatchState()`、`Orders: ormo.NewOrderState()`、`Trading: biz.NewTradingState()`。
5. 可选：围栏执行（`bindFencedVenues`：按场所会话包装并用 `Markets.Rebind` 换入）；随后 `composeExec` 按选项选出唯一的 `Exec`——无 owner 且无 Hub 为 `localExec`；`AccountOwnerKey`（`accountOwners.Acquire`）与可选共享执行（`acquireSharedAccount` + 风控/报价注册）为 `sharedExec`；`HubOrderBridge`/`HubMarketData` 为 `hubExec`（嵌入式 Hub 的 `embedded` 持有同一个 owner 与借用）。
6. `trader.BindRuntimeDeps(runtime.BizDeps())`（`biz/trader/trader.go`）：这是 `engine.State` 绑定 Runtime 的 `Env` 与 `Accounts/Orders` 的实际位置（事务式、可重复调用且幂等），订单处理器经 `biz/trader/job_orders.go:bindRuntimeOrderProcessor`（回调 `orders.ProcessJobOrders`）、账户资金读取器经 `biz/trader/account_metrics.go` 绑定。随后创建通知会话（`newNotificationSession`）并 `register`。
7. 登记到 `p.runtimes` 并注册活动 Process；`Process` 已关闭则回滚。

### 9-fork. 派生运行时（`runtime/fork.go` `Runtime.Fork`）
`Fork(ForkOptions{Config, StartAt, Logger, AdmissionPairs})` 从一个已同步市场的运行时派生独立运行时，供超参优化试验、`--separate` 逐策略回测与轮动接力使用（`biz.RuntimeDeps.Forker` 是 opt 侧入口，`ForkDeps`）。**共享**（由基础运行时或会话持有，派生者关闭时不动）：场所会话与 `Markets`、`Storage` 与 SID 分配器、已同步的 `catalog.Catalog`（`Options.SharedSymbols`：品种主表、市场表、规则历史、杠杆档位）；**独立**（派生者新建并随它关闭）：`core.State`、时钟、配置快照（克隆）、`MarketState`、策略/订单/钱包状态、数据源 `Catalog`、调度器。派生者的 `SyncMarkets` 只把自身配置里的品种名解析到共享目录（`symbolsSynced`），不再重复同步。仅无账户所有者、Hub 桥、围栏发送器的普通运行时可 Fork；基础运行时须先 `SyncMarkets`。共享目录的运行时（`symbolsShared`）关闭时不 `Reset` 目录。入口会话另按 `symbolsKey`（`marketsKey` + 运行模式 + 数据目录 + 规则历史策略）缓存回测与数据运行时的已同步目录（`explicitEntrySession.symbols`），会话内后续运行时用 `Options.SharedSymbols` 复用，不再同步。

### 9a. 启动同步（`runtime/markets.go` `Runtime.SyncMarkets`）

每个带市场的 Runtime 在选品与任何消费者启动之前执行一次（`entry` 的 `syncRuntime` 调用，随后初始化各场所的杠杆档位）；没有市场时直接返回。

1. `Symbols.SyncMarkets`：各市场加载场所品种表并从行情场所同步证券主表，规则权威是下单场所（见 [02](02_data_storage.md)「市场绑定与启动同步」）。只有实盘刷新已存事实；任何运行模式都会新增主表未知的品种并补齐无事实的品种（从旧目录迁移来的行），所以新库或迁移后的库上下面的名称解析也能成功，事实入库后离线运行同样可用。
2. `Symbols.ResolveConfigSymbols(cfg)`：把 `pairs`、`run_policy[].pairs`、`pair_params` 的键解析为规范代码，写回该 Runtime 的配置快照；这是快照补全的唯一时点，之前没有代码读取品种列表。
3. 活动品种来自配置时用解析后的 `pairs` 重新 `Core.SetPairs`。
4. 校验每个准入品种都属于某个市场（`Symbols.SymbolExchange`），并能被该场所解析（`venue.ResolveRuntimePriceSymbol`）。

运行期的品种更新（`strat/engine/pair_update.go` `resolvePairNames`）同样在策略的各个市场内解析名字（`label@symbol` 指定市场），`PairUpdateReq.Add/Remove` 是名字，内部按品种 sid 增删，`PairUpdateHooks.SubWarmPairs` 接收 `map[int32]map[string]int`；运行时的价格、ban、订阅、订单簿等状态同样按 sid（`core.State`、`com.PriceState`、`orm` 的 `Sub1mSymbol(ins)`、`data.Provider.holders`、`SeriesWatcher.jobs`）。订单身份 `InOutOrder.key()` 在 `Sid>0` 时追加 `|sid`，同代码在两个市场的订单互不相同。轮动加入的品种在打分前必须有场所（`requirePairVenues`/`pairScoreVenue`：显式场所、品种所属市场的行情场所或唯一市场），否则返回 `ErrExgNotInit`。

### 10. 时序实时订阅安装（`runtime/time_series_live.go` `InstallTimeSeriesLive`）
1. 前置：`BindFactorTSJobs`（`ts_jobs.go`）已绑定 Job 与订阅，且 `Exec.bridge()` 非空。Job 绑定时将 `BindRuntimeState/BindRuntimeMarket` 写入 Job，并把 Job 放入 `Strategies` 的 `jobMap/infoJobMap`。
2. 每个订阅校验 SID 与 `Symbols` 中的身份一致；`Catalog.CompileSubscriptionPlan` 生成计划（`RequireManagedLive=true`）。
3. `provider.PrepareSubscriptionPlan` → `Activate`；`OnClose(installation.Stop)`、`OnCloseWait(Join)`。
4. `timeSeriesLiveSink.EnvironmentEnded`：进入回调租约后交给 `biz.GetOdMgr(...).OnEnvEnd(row)`；失败则冻结共享执行并 `Stop()`。

### 11. 数据计划编译（`runtime/plan/inspect.go` `Inspect`）
1. `validateRequest` → `NormalizeRunPolicies` → 用 `InitialSymbols` 与时间范围构造 `config.Spec`。
2. 局部 `core.State`（`WithMode(ModeBacktest)`、`WithNetDisable(true)`）、`btime.ClockState`、从 `MarketUniverse` 冻结的 `catalog.Catalog`（`NewCatalogForVenue(按标签第一个市场的行情场所)` + `SetInstruments`）；`MarketSymbolV1` 带可选的 `base/quote/settle`（回填到品种字段，参考符号的短名据此按 job 的计价币种解析，非空时计入 universe 哈希）；请求配置须带 `markets` 并通过 `NormalizeMarkets`，`core.State.Markets()` 由配置直接填充；`engine.NewStateWithEnv` 的 Env 不带场所会话。配置中的品种名对应按标签顺序第一个“行情场所与市场类型同冻结 universe 条目一致”的市场下的品种。
3. `collectSemanticPlan`：对每个 policy 调用 `makeStrategy`（panic 捕获）→ `OnSymbols` → 校验品种与周期 → 对每个 Job 调用 `collectJob`：`strat.NewPlanJob`（`strat/plan_job.go`：`PlanJob.Job` 是交给启动回调的 `*StratJob`，其 `Runtime.Plan` 指回 PlanJob，`fin` 固定为 `finNone`，无数据；`Enter/Exit/SetStopLoss/SetTakeProfit` 被拒绝并按 `OpenOrder/CloseOrders/SetAllStopLoss/SetAllTakeProfit` 记入 `PlanJob.Effects()`；参考品种解析在规划 Job 上不创建/下载品种。`StratJob` 不含任何检查字段，`SetData`/`InitBar`/`UpdateOrders` 事件路径无检查分支，真实 Job 的 `Runtime.Plan` 恒为 nil）→ 只调用 `OnStartUp` 与 `OnDataSubs`（`collectPolicy/selectSymbols/collectPolicyJobs/collectJob`）→ 生成 `RequirementV1`。不支持的情形记入 `Unsupported`，代码有 `constructor_panic`、`callback_panic`、`policy_filters_require_runtime_data`、`forced_pair_filters_require_runtime_data`、`pick_timeframe_requires_scores`、`invalid_max_pair`、`invalid_symbol`、`symbol_outside_snapshot`、`invalid_timeframe`、`startup_order_effect`、`invalid_subscription`、`unsupported_source`。
4. `collectFrameworkRequirements` 补充框架级需求（pair 列表等）；`canonicalizePlan` 排序去重；计算三类 SHA256。
5. 存在 `Unsupported` 时返回 output 与错误。

### 12. 策略源码迁移器（`strat/migrate`，`tool migrate-strategy`）

官方 `go fix` 式迁移器，把 v0.9.6 API 的策略 Go 源码改写到当前 API，实现 `bandoc/*/guide/strat_api_migration.md` 的全部机械行（`rows.go` 的 `RowRules` 把每行 Old 单元格前缀映射到规则 id；`TestEveryTableRowHasARule` 解析表并要求每行有规则、每个条目对应一行；`TestFieldRowsMigrate` 逐行把 3.2/3.3 的字段行交给迁移器并核对 New 列选项；`TestGuideLanguagesAgree` 保证中英表一致）。

- 只读语法（`go/parser`），不做类型检查；在 AST 位置上做文本替换（注释与排版保留），多遍至不动点（幂等），改写后 `gofmt`，`fixImports` 补 `strat/kit`、`strat/engine` 并在 `core` 未被使用时删除。Spec/Handlers 字段名取自 `reflect(strat.Spec/Handlers)`，所以新增字段自动归位。
- 策略 job 靠声明识别：`*strat.StratJob` 形参、结构体字段、对 job 切片/映射的 range；其他接收者不改写。
- 不能机械改写的位置（表中 `manual:` 行及非字面量形态，如动态构造的请求、`Short: expr`、`OnInfoBar/OnWs*`）不改，作为 `skipped`（规则 `manual` 或所属规则）带 `file:line` 报告；需留意的语义变化（`OnStratExit`→`OnShutDown`、方向包 `strat.Side`）进 `review`。表中 `info:` 行是行为说明，无需改写。
- 稳定集合外的名字（`stableset.go`，规则 `outside-stable-set`）：迁移结束后扫描最终源码里的每个 `pkg.Name`，凡不在稳定 import 集合内（`StableName`，以 `internal/sdkset` 为准）且未被同一行的 `manual` 项报告的，逐处进 `skipped`（`file:line`、限定名、import 路径，常见名字带替代提示，如 `orders.ProcessJobOrders`、`btime.UTCStamp`、`colls.KeysOfMap`、`corr.CalcCorrMat`）。这些文件可能仍能编译，但按符号检查 import 的宿主会拒绝；每次运行都报告（不依赖本次是否有改写）。`strat` 包里只报告 `EngineOnly()` 名单内的名字。
- 夹具：`strat/migrate/testdata/old`（banstrats 的 `ma/`、`grid/` 与迁移前一提交的 `strat/examples`），`testdata/new` 是黄金输出与 `skipped.txt`；`TestMigratedSamplesCompile` 把迁移结果放进模块内临时目录并 `go build`（导入已解散 `utils` 的文件及依赖它们的文件，即 `grid/`，在 `compileExcluded` 中列明真实原因）。job 成员读取的接收者按 `pass.isJob` 识别：标识符、选择器、括号，以及 job 集合的索引（`jobs[0].IsWarmUp`，集合来自参数/字段/`var`/`:=` 的 `[]*strat.StratJob`、`map[…]*strat.StratJob` 声明及 `make`/字面量，`pass.colls` 记嵌套深度，`TestIndexedJobMembersAreMigrated`）。
- 语料（`testdata/corpus/old`，77 个旧策略文件，其中 17 个是从未在任何 SDK 上编译通过的夹具缺陷：banstrats 的 `ma/`、`grid/`，以及 `repo/`、`tl/` 两组独立文件）：`TestCorpusCompiles` 迁移后按编译单元编译——`ma`、`grid` 各作为一个包（错误按文件位置归属），`repo/*`、`tl/*` 每个文件一个包——并给出编译通过数的下限（`corpusCompileFloor`）、其中不越出稳定集合的下限、编译失败却无任何报告站点的上限；`CORPUS_FILES=1` 逐文件列出失败原因，`CORPUS_ONE=组/文件.go CORPUS_SRC=1` 的 `TestCorpusShowOne` 显示单个文件的迁移结果与站点。
- `ws_handlers.go`（规则 `ws-handlers`）：函数字面量形态的 `OnWsTrades/OnWsDepth/OnWsKline` 并入 `OnData` 的角色守卫（`DataRoleTrades/Depth/Live`；已有 `OnData` 函数时守卫插在函数体开头，`strat.RouteData` 时增加 `Trades/Depth/Live` 项，否则新建 `OnData`），参数改为取自事件的声明（只声明函数体用到的名字），不再用到的 `banexg` 导入删除；非函数字面量或 `RouteData` 已有同名角色时报告 `manual`。`env_data.go`（规则 `env-data-syncmap`）：`*ta.BarEnv`（形参、变量声明、`x := ….Env`）上的 `env.Data[k]` 读写/`delete` 改 `sync.Map` 的 `Load/Store/Delete`。`JobEnv` 映射键 `string`→`int32` 仅在函数体只遍历值/取长度时改写，读键则 `manual`；`core.MinStakeAmount` 在持有 job 的函数内改 `s.Facts().Rules().MinNotional` 并给复核提示；`.ExSymbol` 字段读取改 `.Ins`，由 `s.Symbol`/`.ExSymbol`/`.Ins` 赋值得到的变量上读取已删除字段（`Market` 等）报告 `manual`（此检查在迁移后的文本上运行，避免改名那一遍的站点丢失）。`batch_weights.go`（规则 `batch-weights-key`）：传给 `RebalanceBatchWeights/InverseVolWeights` 的局部 `make(map[string]float64)` 映射改 `map[int32]float64`、键 `job.Symbol.Symbol` 改 `job.Ins.ID`（映射还有其他用法时报告 `manual`）。`orm.GetExSymbolCur(sym)` 在持有 job 的函数内改为内联闭包 `s.Feeds().Ref(sym, "").Ins`（未解析即 `ID == 0` 时返回 error，`x, err :=` 的写法保持有效），`orm.ExSymbol` 类型改 `orm.Instrument`。`Item.Suggest`（JSON `suggest`，`Report.schema_version` 2）是站点的替换建议，空表示原因已说明做法。
- 逐文件容错：读取/解析/写入失败的文件进 `Report.Failed`（`path`、`error`，不含源码文本）并跳过，其余文件继续；`tool migrate-strategy` 在输出报告后以状态码 1 退出（`cmdkit.QueryExit`）。
- `moves.go`（规则 `package-moves`、`data-sub-fields`）：`btime` 时段函数→`calendar`（同名同签名；锚点常量展开为分钟数并保留旧名注释）、`biz.ProcessJobOrders`→`orders`、`entry.RunCmd`→`cli.RunCmd`（`main.go` 只导入 `entry`、不导入 `strat` 时也会处理）、`strat.StratMake[k]=f`→`RegisterStrategy`、`DataSub{ExSymbol:}`→`Ins:`、已拆散 `utils` 的符号（`utils_moves.go`）→新包；`removedAPIs`/`manualJobMethods` 把已移除全局量（`core.MinStakeAmount`、`orm.GetExSymbolCur`、`exg.*`、`s.GetStakeAmount()` 等）和 `s.Entrys` 等作为 `manual` 站点逐处报告。`Short: expr` 的 `EnterReq` 在语句前提升 `side` 变量；`s.Symbol`→`s.Ins`；`Dirt: d` 变量→`OnSide(Side(d))`；方向常量外层的数值转换（`float64(core.OdDirtShort)`）先剥去再判定方向（`unconvert`），直接得到 `strat.Short`；具名辅助函数的 `strat.DataEvent` 形参改指针。
- 目标核对（`targets_test.go`）：`TestEmittedImportPathsExist` 要求迁移器源码里出现的每个导入路径（常量、`utilsMoves` 目标、文本）都是模块内存在的包且包名等于改写写入的限定名（仅旧 API 输入路径 `utils`、`exg` 例外）；`TestEmittedSymbolsExist` 要求每个可能写出的 `pkg.Symbol`（`utilsMoves`、`btimeMoved`、`kitFuncs`、`engineIdents`、选项表、`p.sel` 名、文本里的限定调用）和 facet/引擎方法目标真实存在。引擎内核方法 `SetData`/`InitBar` 改写为 `engine.Of(s).Eng().X`；`RebalanceBatchWeights`/`InverseVolWeights` 留在 `strat`（键由 symbol 改为 sid，作为 manual 报告）。
- 语料回归：`testdata/corpus/old/{ma,grid,repo,tl}`（77 个真实旧策略，按来源包分组），`TestCorpusCompiles` 逐文件迁移后在仓库外的临时模块中各自独立编译，`corpusCompileFloor` 只升不降（当前 38/77，`corpusCompileFloor` 为 38；其余是需人工处理的 `manual` 站点、夹具自身缺陷或依赖 banta 变更），`corpusSilentCeiling` 限制“编译失败且迁移器无任何报告”的文件数，`corpusStableFloor`（当前 35）是“能编译且不含稳定集合外名字”的文件数下限。`TestCorpusStaysInStableSet`（`stable_set_test.go`）按出现次数列出迁移后语料里仍在稳定集合外的名字（`corpusOutsideCeiling` 只降不升，当前 15）。`TestEveryRuleFires`（`rules_fire_test.go`）要求 `Rules()` 的每条规则在语料、`testdata/old` 样例或 `ruleFixtures` 小夹具上至少触发一次（`rulesNotCovered` 只能带理由登记，当前为空）；`engine-types` 只处理 `strat.State`、`NewState`、`NewBatchState`、`FinalizePairRotation`、`CheckPolicy`、`DataJobs`，批量再平衡函数已留在 `strat` 包，故 `RebalanceBatchWeights`/`InverseVolWeights` 是 manual 站点（权重键改为 sid）。`TestMechanicalRewrites` 固定几条无需人工的改写：`Infos: m`（map 变量，前置选项列表）、`OnPairInfos: nil`/`WsSubs: nil`、字符串形式的 WsSubs 种类、省略类型的 `[]*strat.DataSub{{ExSymbol: x}}`、持有 Job 的函数内的 `core.LiveMode`。
- 稳定 import 集合的机器可读导出：`cli/tool/sdk_imports.go`：`tool sdk-imports [--json]`，`--json` 为带 `schema_version` 的 `sdkset.Export`（包与符号清单；golden：`cli/tool/testdata/sdk_imports.golden.json`，`UPDATE_GOLDEN=1` 重新生成）。集合的定义与守卫见「策略 SDK 与引擎边界」；迁移器的 `targets_test.go` 以同一份清单校验它写出的符号。
- `cli/tool/migrate_strategy.go`：`tool migrate-strategy [--dry-run] [--json] DIR`，`--json` 为带 `schema_version` 的 `Report`（`failed` 列表见上；golden：`cli/tool/testdata/migrate_strategy.golden.json`）。

## 配置项与外部依赖

- **RunPolicy（`config.RunPolicyConfig`）**：`stake_rate`（覆盖 `StakeRate`）、`min_tf_score`（覆盖 `MinTfScore`；`0` 保留所有有评分的品种，用于固定品种池；未设沿用策略值。低于阈值的品种不建 Job，并以 WARN 列出（含阈值与各周期评分）；**例外**：固定品种池（`Config.FixedPool`：策略 `pairs`，或顶层 `pairs` 且没有 `pairlists`/`force_filters`/策略 `filters`）且候选周期只有一个（`TradeStrat.SoleTimeFrame`，无 `PickTimeFrame`）时，评分无周期可选，有评分但低于阈值的品种仍以该周期建 Job（`tfScoreMisses[].action = kept_fixed_pool`）；`bt_legacy_tf_score`/`bt_compat: v0.9` 恢复一律剔除，没有评分（无存储 K 线）的品种也仍被剔除。每次加载的低分品种由 `State.TfScoreReport()` 给出（策略、品种、`min_tf_score`、各周期评分、`dropped`/`kept_fixed_pool`），回测中全部品种被剔除时 `RefreshJobs` 返回 `ErrBadConfig`（`no pairs to run: N pairs were removed by the K-line score ...`，逐个品种列出评分），不再只有通用的 `no pairs to run`；`PickTimeFrame` 回调自行决定周期，不受此阈值约束）、`order_bar_max`、`stop_loss`（数值或 `"5%"`）、`run_timeframes`、`max_pair`、`pair_params`（触发 `PairDup` 重新实例化）、`refine_tf`、`filters`（`runtime/plan` 中会报 unsupported）。
- **Config 快照与常量**：`OrderBarMax`（默认 500）、`BTLegacyIntrabar`（读 `State` 绑定的 Runtime 配置）、`PairMgr.PosOnRotation`（轮换时是否继续持仓）、`Database.SIDRegistryURL` / `Database.AutoCreate`（SID 权威）。
- **Runtime Options**：`Storage`、`Markets`（场所会话为借用）、`Scheduler`/`SchedulerBorrowed`、`Catalog`、`SourcePlanOptions`、`StorageNamespace`、`DataDir`、`StrategyDir`、`FencedExecution`、`SharedExecution`、`SharedMarketData`、`SharedSymbols`/`KeepSymbols`、`SharedOrderBridge`（仅 `Mode=backtest`，即混合回放：`TSOrderMgr` 经进程内 `ReplayHub` 运行，同步 committer）、`HubOrderBridge`（实盘/dry_run 的时序订单桥，含混合账户）、`AccountOwnerKey`。
- **外部包**：`banta`（`ta.BarEnv`、`ta.Series`）、`banexg`（交易所接口与 `OdSide*`）、`orm`（`Catalog`、`Instrument`、`DataSeries`、`Subscription`、`SIDAllocator`、`SymbolSIDRegistry`）、`biz`（订单管理、Trader、`RuntimeDeps`）、`data`（`LiveProvider`、`DataSourceCatalog`、`SubscriptionPlan`）、`com`（`Scheduler`、`PriceState`、`MarketState`）、`btime`、`factor/runner`（FactorState）、`execution`（账户 owner、共享账户）。

## 与其他模块的交互边界

- **strat -> biz（单向）**：策略不 import `biz`。订单处理经 `BindOrderProcessor` 注入；`biz` 通过 `State` 的 `Get/Version/GetStratPerf/AddAccFailOpens/RefineTimeFrame` 查询策略；`biz/trader/trader.go` 驱动 `SetData/SetWarmUp/InitBar/OnData/CheckCustomExits/ProcessOrders` 的事件顺序。
- **runtime -> biz**：`Runtime.BizDeps()` 用同一个 `Env` 直接构造 `*biz.RuntimeDeps`；`trader.BindRuntimeDeps` 完成一次性绑定；`NewTrader`、`GetOdMgr`。
- **runtime -> data**：`DataDeps()`（`data.NewRuntimeDeps(r.Env, ...)`）、`LiveProvider`、订阅计划。
- **live / entry / opt -> runtime**：构造与关闭由调用方负责（`entry` 先关 Process 再释放自建 Storage 与场所会话；`opt` 每轮创建并释放 Runtime；回测的 `trader.RefreshJobs` 调用 `State.LoadJobs`/`State.ExitJobs`/`FinalizePairRotation`）。
- **runtime/plan <- entry/web**：只读 Inspect；不得依赖其副作用，`Inspect` 只读写自己创建的局部 `core.State`/`ClockState`/`catalog.Catalog`/`engine.State`。
- **进程级内容**：只有静态注册表是进程级的（`RegisterStrategy`/`AddStratGroup`/`RegisterStrategyResolver` 的工厂与解析器），不含运行状态；每个 `State` 创建时取工厂快照。策略实例、Job、Env、订单订阅、版本号与 `core.State` 的周期/撮合状态都按 Runtime 隔离，只能经显式传入的 `State` 访问。

## 扩展与修改指南

- **新增 `TradeStrat` 字段或回调**：改 `strat/types.go`；若回调参与启动/订阅阶段，还需在 `runtime/plan/inspect.go` 的 `collectJob`/`call*` 中加入调用（否则 Inspect 不会覆盖，计划可能漏订阅）。同时更新 `kb/kb_ts_cn.md` 与 `kb/kb_ts_en.md` §3.1。
- **新增 `EnterReq`/`ExitReq` 字段**：改结构体 → 增加对应 `Opt` 构造函数与 `optInfoTable` 项 → `openOrder`/`closeOrders` 校验与使用 → `Clone()` 与 `GetZapFields()`（`common.go`）。漏掉 `Clone` 会导致异步日志与 `CommandID` 丢失。
- **新增订单事件类型**：`types.go` 增加 `OdChg*` → `common.go:FireOdChange`、`OrderEventTime` → 各调用方（`biz`）。
- **修改 Job 生命周期**：三段逻辑在 `main.go`（创建 → 轮换清理 → info 注册），与 `pair_update.go`、`FinalizePairRotation` 协同。`PairRemovalPending` 与 `jobHasOutstandingOrders` 的语义必须保持一致，否则会出现“已删 Job 仍接收终态事件”或“空 Job 永久残留”。
- **修改注册表**：所有 `accJobs/accInfoJobs/wsSubJobs` 写入必须在 `lockJobsWriteForState`/`lockInfoJobsWrite` 内完成，并设置对应 snapshot dirty bit；读取优先用 `*View`/`Snapshot` 方法。
- **新增 Runtime 组件**：在 `NewRuntime` 中构造，用 `OnClose(stop)` 与 `OnCloseWait(join)` 注册；不要在 `closeOwned` 之外重置状态；若持有借用资源，不要在 `Runtime` 内关闭它。
- **只有一条路径**：核心入口是 `*State` 的方法，核心状态、目录、市场都取 `State` 绑定的 `Env`（没有 `...WithState` 后缀、重复的 core/symbols 参数和“指定交易所”参数）；新增函数不得引入包级状态或对 nil `State` 的隐式默认值，缺依赖时返回错误。
- **易踩坑**：
  - 请求只在当前事件内有效；预热期 `Enter` 静默丢弃并返回 nil。
  - `Orders().List`/`Orders().Count` 是快照，同一回调内刚开的单看不到。
  - `More` 只保存每品种可变数据；超参放 `pol.Def` 并只读。
  - 回调内禁止阻塞 IO、禁止访问其他 Job 的包级状态；跨品种汇总用 `OnBatchJobs`。
  - `Dirt` 零值是 `Both`，只平多/空必须显式设置 `core.OdDirtLong/Short`。
  - `Inspect` 中 `Enter/Exit` 等会被标记为 unsupported，不要在 `OnStartUp` 等启动回调中下单。

## 已知限制与设计取舍

- **execution 路径的实盘钩子**（`runtime/live_hooks.go`，由 `BindFactorTSJobs` 末尾的 `bindLiveHooks` 和 `feedFactorTS` 触发；`feedFactorTS` 先调 `publishSeries`、`batchFeed`，再 `UpdateByDataSeries` 与 `Trader.FeedDataSeries`）：
  - 批量回调：绑定时若有策略设置了 `OnBatchJobs` 或 `OnBatchInfos`，才启用。预热行在新 bar 结束时同步 `trader.TryFireBatches(…, warmup=true)`（`biz/trader/jobs.go`）（预热不下单，并推进 `LastBatchMS`）；实盘行布置延迟 `core.DelayBatchMS` 的定时器，到点后以当前时钟触发，仍有未完成周期则同样延迟重试；定时器在 runtime 停止时取消，回调受回调租约保护并回收 panic。
  - `SetSeriesObserver(fn)`：每条非预热行（`Values` 为拷贝）以 `spider.SeriesMsg` 形态经容量 256 的有界队列交给单个 worker，队列满则丢行，慢观察者不拖慢行情，panic 被回收。入口层把它接到 `(*LiveShell).PublishSeries`（仪表盘实时图表）与 K 线延迟监控的收数进度（`entry/execution_robot.go:startExecutionRobotCrons`）。
  - `strat_perf`：绑定时调用 `config.LoadPerfsWithCoreState`（未启用或文件不存在时无效）；逐单得分更新由 `runtime/perf_update.go` 完成（见上表与 `05_biz_orders_live.md`）。`strat_perfs.yml` 的 job 键为 `策略_sid_周期`（`core.KeyStratSidTf`，sid 为品种 sid，不再是品种名）；旧格式文件的条目不会匹配任何 job，被忽略。
- **动态品种（`UpdatePairs`）在 execution 路径不可用**：`PairUpdateHooks` 只在回测安装（`opt/backtest.go` 调 `Strategies.SetPairUpdateHooks`），`applyPairUpdate` 在 `SubWarmPairs` 缺失时返回 `pair updates are not available in this runtime: …`，品种在启动时固定、须写入配置。

- 基本面时点视图：`FinView` 只暴露订阅声明的字段，没有报告币种折算；`DataFields.IsWarmUp` 是最近一次发布时所在事件的预热标记，不随每根 bar 更新。按需装载在 Job 的第一个事件内同步执行同步与查询（大品种池应走批量装载）。execution 实盘路径（`InstallTimeSeriesLive`）不经过 `SeriesRuntime.Ensure`，其基本面由各 Job 的首个事件按需装载。
- 负止盈价会被改写为 `enterPrice*0.001`，随后方向校验报 “takeProfit must > enterPrice”，不视为未设置。
- 当前品种的附加数据源订阅也会触发 `OnDataSubs`，策略必须实现对应的 `OnData` 处理。
- 不属于任何已配置市场的品种是参考数据：只能在回测中经 `OnDataSubs` 作为 K 线参考订阅，不交易、不计入回测账户；交易标的须能在策略的市场内解析，否则返回配置错误。
- 引用符号（`Feeds().Ref/Feeds().Env/Feeds().Derive` 腿）经 `Catalog.Lookup`：先在 job 所属市场内（短名按该市场 quote 偏好展开），再在 runtime 全部市场（`label@symbol` 指定市场），最后在 job 所属场所的参考数据里找；同一符号被多个市场列出且无法判定时报“ambiguous”错误并保持未解析。不做 crypto 简写改写。`BarEnv.MarketType` 是品种所属市场的标签。
- `NewStrategy` 的日志依赖 `state.Core`，所有入口必须先 `BindEnv`；`Runtime.OnClose` 依赖 `Core` 已设置。
- `BindFactorTSJobs` 会对传入的 `subs` 写入默认 `Source`。
- `Strategies`/`Orders` 的绑定位于 `biz/trader/trader.go`、`biz/trader/job_orders.go` 与 `biz/trader/account_metrics.go`；`biz/orders/job_orders.go` 只提供被绑定的 `ProcessJobOrders`。
- 本地拼接的连续合约的实时行情（把合约的实时 bar 重标到连续合约并监视映射合约）未接入：实盘/模拟盘需要连续合约自己的数据到达。
- 信任边界与稳定 import 集合的守卫见「策略 SDK 与引擎边界」。
