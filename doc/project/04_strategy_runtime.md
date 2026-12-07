# 模块介绍：时序策略引擎与运行时（strat / runtime / runtimeplan）

> 依据：当前工作树源码（2026-11-09）。参考 `doc/runtime_context.md`、`kb/kb_ts_cn.md`、`kb/kb_ts_en.md`，文档内容以源码为准。
> 阅读范围：`strat/` 中 types、state、common、base（开单/平仓主路径）、main（加载与轮换）、execution_state、pair_update、batch_state、data_event、datahub 核心、data_subs；`runtime/runtime.go` 的所有权、构造、停机与回调准入，`time_series_live.go`、`shared_legacy_live.go`、`shared_account.go`、`factor_state.go`；`runtimeplan/inspect.go` 主流程。
> 未逐行精读（只看签名与调用关系）：`strat/goods.go`、`strat/state_accessors.go`、`strat/data.go` 的 WS 注册表、`strat/output_state.go`、`strat/datahub.go` 的字段更新细节、`strat/base.go` 中价格/金额换算段、`runtime/shared_sources*.go` 与 `shared_live.go`（因子实时订阅，归因子模块）、`runtimeplan` 的需求收集细节。

## 定位与职责

- **strat/**：策略域。定义策略接口（`TradeStrat` 配置与回调表）、运行上下文（`StratJob`，每个 策略 × 周期 × 品种 一个）、数据视图（`DataEvent`/`DataHub`）、信号意图（`EnterReq`/`ExitReq`，只入队不下单）、策略注册与实例化、Job 加载/轮换/卸载、动态增删品种（`PairUpdateManager`）、批量执行池（`BatchState`）。策略层不 import `biz`，下单经 `FuncProcessOrders` 回调注入（`strat/execution_state.go:14-25`）。
- **runtime/**：`Process -> Runtime` 所有权树。`Process` 持有跨 Runtime 共享资源（账户 owner、共享账户、SID allocator 与 registry、scheduler 认领）；`Runtime` 组合各领域 typed state，负责构造、停机、Join、重置。另含 TS/因子实时订阅安装（`InstallTimeSeriesLive`）与 legacy 桥接（`BindFactorLegacyJobs`）。
- **runtimeplan/**：无资源的“数据计划”编译。在局部 `core.State`、`btime.ClockState`、冻结 universe 的 `orm.SymbolState` 上实例化策略并调用 `OnSymbols`/`OnStartUp`/`OnPairInfos`/`OnDataSubs`，输出 semantic plan（所需 K 线与自定义序列、unsupported 项）。不连交易所、不下单、不安装全局状态。

## 目录/文件地图

| 文件 | 作用 |
| --- | --- |
| `strat/types.go` | `TradeStrat`、`StratJob`、`EnterReq`、`ExitReq`、`JobEnv`、`BatchMap`、`OdChg*` 常量 |
| `strat/state.go` | `State`（策略域 typed 状态）、`NewState`/`BindRuntime*`、`Reset`、`NewStrategy`/`NewStrategyChecked`、legacy 包级全局视图 `legacyState` |
| `strat/state_accessors.go` | `State` 的 job 注册表读写、快照（`CollectJobs`、`LookupJob`、`SetJobMap`）、env/version 访问 |
| `strat/common.go` | 策略注册表（`RegisterStrategy`/`GetStrategyFactory`）、`New`/`NewChecked`（legacy 实例化与工厂参数错误包装）、`UpdateOrders`/`InitBar`、`CheckCustomExits`、订单事件 `FireOdChange`、历史订单与 Job 评分、fail-open 计数 |
| `strat/base.go` | `StratJob` 开单/平仓校验与入队（`OpenOrder`/`openOrder`、`CloseOrders`/`closeOrders`）、仓位查询、`SetAllStopLoss`、回撤平仓 `drawDownExit`、自定义退出 `customExit` |
| `strat/script_strat.go` | 脚本策略适配（`js:<name>`）：`StrategyResolver` 前缀工厂、`ScriptSource`/`ScriptRegistrySource`、固定闭包回调（`onData/onBar/onOrder/onCheckExit`）、意图→`EnterReq/ExitReq` 入队、`ctx.ta` 指标表（`RegisterScriptTA`）；见下文“脚本策略” |
| `strat/account_state.go` | `StratJob` 只读账户状态（`AccountEquity`、`AvailableBalance`、`AccountDrawdown`）、`FuncAccountMetrics` 绑定与峰值净值（HWM）跟踪 |
| `strat/intraday_session.go` | 按 `StratJob` 隔离的无前视日内会话与多日区间组件：`OpeningRangeTracker`/`StratJob.OpeningRange(WithOpts)`、`SessionRangeTracker`/`StratJob.SessionRange`、`PrevPeriodTracker`/`StratJob.PrevDayOHLC`/`PrevNDaysStats`、`DualThrustBands`、`RBreakerLevels(By)` |
| `strat/execution_state.go` | Job 执行状态（`executionStateMu`）、请求队列（`enqueueEntry/Exit`、`DrainOrderRequests`）、订单处理互斥（`Begin/FinishOrderProcessing`）、`ProcessRuntimeOrders`、`WithOrderEvent`（CommandID 派生） |
| `strat/main.go` | Job 生命周期：`LoadStratJobs*`（加载、轮换、info 订阅注册）、`ExitStratJobs*`、`ensureStratJob*`、`resetJobs*`、`FinalizePairRotation`、WS 订阅注册（`regWsJob*`） |
| `strat/pair_update.go` | 运行中增删品种：`TradeStrat.UpdatePairs` → `PairUpdateManager.Apply`，含 `PairUpdateHooks`（外部注入的 SubWarmPairs/ExitOrders/LookupSymbol） |
| `strat/data.go` | 实盘 WS 订阅的 Job 注册表（`WsSubJobRegistry`，不可变快照）及 legacy 包级入口 |
| `strat/data_event.go` | `DataRole`、`DataEvent`、`FnOnData`、`RouteData`、`validateDataCallbacks`（OnData 与 OnBar/OnInfoBar 互斥） |
| `strat/data_access.go` | `NewDataSub(info)`、`StratJob.Data(sub)`、只读跨品种/跨周期 K 线参考订阅 `RefKlineSub`/`NewRefKlineSub` 与环境读取 `RefEnv` |
| `strat/data_subs.go` | 订阅收集 `CollectDataSubs*`（合并 `OnPairInfos` 与 `OnDataSubs`）、K 线字段并集 `CollectKlineSubFields*`（结果按 (symbols,sid,tf) 与读取该流的 job 集合记忆，job 集合变化时重算；`KlineSubFieldsShared` 返回共享只读切片供逐 bar 热路径使用）、订阅 key 编解码 |
| `strat/datahub.go` | `DataHub`（timeframe:source:sid 三级视图，默认保留长度对齐 `max(1500, NumTaCache, WarmupNum+100)`）、`DataFields`（K 线/OHLCV 完整 `*ta.BarEnv` 同步、序列/原始值/NULL 语义、`SetMaxCache`）、`AllReady` |
| `strat/batch_state.go` | `BatchState`：同一时间戳的主/辅 Job 批量池，`TakeReady` 决定何时批量执行并在确定性回测下按 `BarPriority(barMS, symbol, seed)` 中性哈希序排列 `MainJobs` |
| `strat/batch_rebalance.go` | `RebalanceBatchWeights`、`InverseVolWeights`：`OnBatchJobs` 跨品种目标名义权重两阶段调仓器（先平/减释放保证金、后按金额降序开/补仓并附带个币止损止盈）与 `NATR` 波动率倒数风险平价配权 |
| `strat/goods.go` | 品种周期评分（`CalcPairTfScores*`、`calcKlineScore`）与 policy 品种组（`RelayPolicyGroups*`） |
| `strat/output_state.go` | 策略文本输出缓冲（`WriteOutput` 的 Snapshot/Drain）。带日期的输出从策略时钟取时，按运行时展示时区格式化。 |
| `runtime/runtime.go` | `Process`、`Options`、`Runtime`、`NewProcess`/`NewRuntime`、`Stop`/`Close`/`Join`、`OnClose`/`OnCloseWait`、`EnterCallback`/`LeaveCallback`、`BizDeps`/`DataDeps` 投影 |
| `runtime/shared_account.go` | `Process.BorrowAccount`、共享账户 `acquireSharedAccount`/`closeSharedAccounts` |
| `runtime/time_series_live.go` | `InstallTimeSeriesLive`：TS 实时订阅安装、`EnvironmentEnded` 回调 |
| `runtime/shared_legacy_live.go` | `BindFactorLegacyJobs`：把 legacy TS Job 绑定到 Runtime 的 StratJob 注册表与 Trader |
| `runtime/live_hooks.go` | execution 路径上原 `CryptoTrader` 在 `biz.Trader` 周围承担的职责：批量回调触发、策略停机钩子、`strat_perf` 加载、实盘序列观察者 `SetSeriesObserver`；状态按 `Runtime` 存入注册表，由停止钩子释放 |
| `runtime/perf_update.go` | execution 路径的 `strat_perf` 逐单得分：`Runtime.observeClosedOrder`（由 `OrderNotifyCallback` 在每次成交回调中调用）把已完全平仓的订单克隆入容量 256 的队列，单 worker 维护每 job（策略+品种+周期）的内存环（容量 `max_od_num`，非正时 1000），按 lot 键去重，再对私有 `OrderState` 调用未改动的 `strat.CalcJobScoresWithState`；首次处理某 job 时从订单库已归档行预载（仅 Hub 路径有归档）；实盘模式下每次计算后 `DumpPerfs` 写 `strat_perfs.yml`；该 job 未启用 `strat_perf` 时不创建 tracker/goroutine/环，也不读库；队列满则丢弃并告警；按 `Runtime` 存入注册表，由停止钩子释放 |
| `runtime/order_notify.go` | `Notifier`：execution 路径通知的异步前端（容量 256 的队列，满则丢弃，单 worker 独占对 rpc `Session` 的调用）、`OrderNotifyCallback`、`ExcNotifyCore`、`NotifyStarted`/`NotifyShutdown` |
| `runtime/legacy_execution.go` | legacy 发送器（LegacySender）绑定选项与校验 |
| `runtime/factor_state.go` | `FactorState`：因子回放组件的生命周期（Stop/Join） |
| `runtime/shared_live.go`、`shared_sources*.go`、`shared_legacy_live.go` 中因子段 | 因子实时订阅安装、代际切换（归因子模块，本文只列边界） |
| `runtimeplan/types.go` | `RequestV1`、`SemanticPlanV1`、`PolicyV1`、`RequirementV1`、`UnsupportedV1`、`OutputV1`，哈希域常量 |
| `runtimeplan/inspect.go` | `DecodeRequest`、`Inspect`（主入口）、`collectSemanticPlan`/`collectJob`、SHA256 摘要 |

## 核心类型与接口

- `State.SetOrderRequestObserver` 供普通时序回测在回放边界绑定。策略 API 直接拒绝的入场和出场请求、无持仓的出场请求，以及转换为保护单的限价出场从这里导出。正常入队的请求由订单管理器记录。预热不产生信号记录。

仪表盘和实盘 MCP 通过远程命令服务定位时序任务。参数修改仅接受策略声明的数值参数，调用既有 `OnPostApi`，由策略回调同步应用并设置 `applied`。任务暂停控制新入场，继续处理既有提交和退出。细节见 [远程命令](05_biz_orders_live.md#8-远程命令web--telegram--cli--mcp)。

策略进度按账户读取主任务注册表。`StratJob.LastBarEndMS` 复用 `InitBar` 已有的执行状态锁读取 K 线结束时间，读取工作由仪表盘请求触发。

- **`TradeStrat`**（`strat/types.go`）：策略定义。配置字段（`WarmupNum`、`MinTfScore`、`StopLoss`、`StakeRate`、`EachMaxLong/Short`、`OrderOnRotation`、`BatchInOut/BatchInfo`、`RunTimeFrames`、`RefineTF`、`WsSubs` 等）与回调（`OnStartUp`、`OnDataSubs`、`OnSymbols`、`OnData`、`OnCheckExit`、`OnOrderChange`、`OnBatchJobs/OnBatchInfos`、`OnWs*`、`PickTimeFrame`、`GetDrawDownExitRate`、`OnShutDown`、`OnStratExit`）。当 YAML `run_policy[i].refine_tf` 未设置时，策略声明的 `TradeStrat.RefineTF`（如 `"5m"`、`12`、`"3-6"`）在 `State.newStrategy`、`ensureStratJobWithExchange` 与 `StratJob.BindRuntimeState` 中自动写入策略级默认撮合周期并由 `State.RefineTimeFrame` 解析（显式 `run_policy[i].refine_tf` 优先覆盖）。`OnBar`/`OnInfoBar` 为旧接口，与 `OnData` 同设会在构造时 panic（`strat/data_event.go:validateDataCallbacks`）。运行期实例按 policy 克隆（`strat/state.go:NewStrategy` → `cloneTradeStrat`）。
- **`StratJob`**（`strat/types.go`）：运行上下文。公开字段（`Env`、`DataHub`、`Entrys/Exits`、`LongOrders/ShortOrders`、`OrderNum/EnteredNum`、`MaxOpenLong/Short`、`CloseLong/Short`、`ExgStopLoss/ExgTakeProfit`、`LongSLPrice/ShortSLPrice`、`LongTPPrice/ShortTPPrice` 等、`More`）保持策略兼容；私有字段绑定 `symbols`、`strategyState`、`runtimeCore`、`runtimePrices`、`runtimeClock`，并通过原子指针懒创建 `executionStateMu`（每 Job 一把细粒度锁，`strat/execution_state.go`）。读写可变执行状态应走 `ExecutionSnapshot()` 与 typed 方法；只读账户资金与风控状态通过 `AccountEquity()`、`AvailableBalance()`、`AccountDrawdown()` 查询（`strat/account_state.go`）；无前视日内区间与历史日线极值通过按 Job 隔离的 `OpeningRange`、`SessionRange`、`PrevDayOHLC`、`PrevNDaysStats`、`DualThrustBands`、`RBreakerLevels` 访问（`strat/intraday_session.go`，`InitBar` 自动记录预热期 bar 时间跨度以支持预热后首根即就绪）。
- **`EnterReq` / `ExitReq`**（`strat/types.go`）：信号意图。`Tag` 必填（入场；有订单时的平仓），`EnterReq.RiskRate` 支持按账户权益风险比例自动定仓；支持同时指定 `Stop > 0` 与 `Limit > 0`（`Stop-Limit` 触发限价入场）、多级阶梯止盈 `TakeProfits []TakeProfitTarget`（含 `MoveSLToBreakeven` 保本移损）以及 `OCOGroup` 挂单互斥取消组。`Clone()` 与 `GetZapFields()` 在 `strat/common.go`，新增字段必须同步。`CommandID` 为幂等键：空时由 `WithOrderEvent` 上下文派生为 `<事件ID>/entry/<序号>`（`strat/execution_state.go`）。
- **`DataEvent` / `DataRole` / `RouteData`**（`data_event.go`）：`DataRoleMain=1`（主 K 线）、`DataRoleInfo=2`（辅助）、`DataRoleCustom=3`（自定义序列）、`DataRoleDerived=4`（派生序列）。`RouteData` 每个事件至多调用一个角色处理器。
- **`DataHub` / `DataFields`**（`datahub.go`）：`timeframe → source → sid` 三级视图，默认历史截断上限与主周期 `BarEnv` 对齐（`max(1500, NumTaCache)`，绑定 `StratJob` 时取 `max(1500, NumTaCache, WarmupNum+100)`，亦可通过 `DataHub.SetMaxCache`/`DataFields.SetMaxCache` 显式调整）。当事件为 K 线源（`source == "kline"`）或含标准 OHLCV 字段时，`DataFields` 内部维护并同步推进完整的 `*ta.BarEnv`（`Open/High/Low/Close/Volume/Quote/BuyVolume/TradeNum` 全非 nil，可通过 `df.BarEnv()` 或 `df.Series("close").Env` 直接用于 `ta.MFI`/`ta.WillR`/`ta.HeikinAshi`/`ta.ATR` 等指标），逐 bar 推进按 `seriesNames` 顺序的 `seriesList` 直接追加（不装箱），同时完整保留 `DataSeries.Values` 自定义扩展列与 `rawMap` 显式 nil（区分缺失与 NULL）语义。`StratJob.RefKlineSub(symbol, tf, warmupNum...)` 按当前任务交易所与市场自动规范化符号并在 `SymbolState` 中解析/Ensure 只读 `*orm.ExSymbol`（仅注册 `accInfoJobs` 辅助行情源，不创建交易 `StratJob`），配合 `StratJob.RefEnv(symbol, tf)` 直接读取对应 `*ta.BarEnv`（未到达首根 bar 前返回 nil）。`AllReady()` 只检查当前时间会收盘的周期。
- **`State`**（`state.go:29`）：策略域 typed 状态。绑定 `Core/Clock/Config/Symbols/Exchange`、账户与订单状态（`runtimeAccounts`、`runtimeOrders`、`orderProcessor`、`accountMetrics` 及按账户维护的净值峰值 `accountPeakEquities`）；注册表 `accJobs`（账户 → envKey → 策略名 → Job）、`accInfoJobs`（辅助订阅）、`pairStrats`、`envs`、`versions`、`forbidJobs`、`wsSubJobs`；并维护不可变快照与 dirty bit。`legacyState`（`state.go:515`）是包级全局变量的兼容视图，`IsLegacyState` 用于分支。
- **`BatchState` / `JobEnv` / `BatchMap` / `BarPriority`**（`batch_state.go`、`types.go:89,100`）：批量执行池，键为时间戳+市场组；`TakeReady(currMS, deterministic)` 返回就绪组（确定性模式下等待所有有效任务后按组 key 排序输出）。存在有效 K 线时间戳时，组内任务按与 `data.BarPriority` 一致的 64 位 FNV-1a+avalanche 中性哈希优先级 `(BarPriority(barMS, symbol, bt_bar_order_seed), taskKey)` 排列交给 `OnBatchJobs`（可通过 `BatchState.SetBarOrderSeed` 或运行时配置 `BTBarOrderSeed` 指定种子，无 K 线时间戳的纯合成桩回退字典序），消除字母靠前品种在资金受限时的系统性优先偏差。
- **`RebalanceBatchWeights` / `BatchRebalanceOpts` / `BatchRebalanceResult` / `InverseVolWeights`**（`batch_rebalance.go`）：`OnBatchJobs` 跨品种组合调仓与风险平价工具。`RebalanceBatchWeights` 以 `AccountEquity()` 为分母按市价名义敞口对比 `targetWeights`（支持 `MaxGrossExposure` 超限等比缩放与同号 `DriftThreshold` 免调仓缓冲带，默认 `0.02`），严格分两阶段执行：第一遍全平清零项、全平反手旧仓并按 `ExitRate` 部分减仓超配项以先行释放保证金；第二遍按待开 `LegalCost` 降序（同额以 `BarPriority` 及品种名决胜）调用 `OpenOrder` 开新仓或同向补仓，自动跳过 `< core.MinStakeAmount` 的碎单并可挂载 `StopLossRate`/`TakeProfitRate`/`CallbackPct`/`Leverage` 个币保护单。`InverseVolWeights` 每根 bar 无条件推进各品种 `ta.NATR` 缓存并以 `signal / NATR` 归一化至 `targetGross`。
- **`PairUpdateReq` / `PairUpdateResult` / `PairUpdateHooks`**（`pair_update.go:19,31,39`）：动态品种更新的入参、结果与外部钩子（`SubWarmPairs` 必需；`ExitOrders` 在 `CloseOnRemove` 时必需；`LookupSymbol`）。
- **`FuncProcessOrders` / `BindOrderProcessor`、`FuncAccountMetrics` / `BindAccountMetrics`**（`execution_state.go`、`account_state.go`）：订单处理器与账户资金读取器由 `biz/job_orders.go` 在组装阶段一次性绑定（owner 必须是同一 `Trading` 指针）。
- **`Process` / `Options` / `Runtime`**（`runtime/runtime.go:Process`、`Options`、`Runtime`）：`Process` 为资源 owner（`runtimes`、`sharedAccounts`、`symbolAllocators`、`sidRegistries`、`schedulerClaims`）；`Options` 为构造参数（Storage、Exchange、Market、ExtraMarkets、Config、Scheduler、AccountOwnerKey、SharedExecution、LegacyExecution 等，`Process.NewRuntime` 在配置了 `ExtraMarkets` 时向 `Symbols.AllowExtraMarkets` 注入同交易所附加市场身份）；`Runtime` 字段见 `doc/runtime_context.md` §2 表格，关键的有 `Core`、`Clock`、`Market`、`Symbols`、`Storage`（借用）、`Batch`、`Strategies`、`Orders`、`Trading`、`Cron`、`Exchange`（借用）。
- **`runtimeplan.RequestV1` / `OutputV1`**（`runtimeplan/types.go`）：JSON 严格解码（`DisallowUnknownFields`，拒绝尾随内容）。输出的 `SemanticPlanSHA256` 为版本化域分隔哈希。

## 关键流程

### 派生订阅

- `StratJob.DeriveSub` 和 `strat.NewDeriveSub` 声明表达式。注册任务时解析腿并发布派生订阅快照。轮换清除退出任务的派生注册及仅用于计算的腿订阅。采集专用腿不触发辅助回调。只有实际的腿进入数据订阅计划，`runtimeplan` 为它们输出 `derived_leg` 需求。
- Trader 在普通行情回调之后把闭合腿交给派生 hub，经 K 线流键索引分发。hub 按规格共享求值并保留仍有订阅者的状态。回测由 feeder drain 边界处理缺腿，实盘和 dry_run 由所属 Runtime 的时钟推进。结果先写入任务的 DataHub，再触发 `OnData` 的 Derived 分支。
- `BatchInfo` 可将派生行送入 `OnBatchInfos`，`JobEnv.Data` 为字段视图，OHLC 模式另外提供 `JobEnv.Env`。派生回调的交易意图沿用辅助数据的显式订单处理方式。

### 1. 策略注册与实例化
1. 工厂注册：`RegisterStrategy` / `AddStratGroup`（`strat/common.go:945-958`），快照用 `snapshotStratFactories`。
2. 运行期 `State.NewStrategy` / `State.NewStrategyChecked`（`state.go`）：按 `pol.ID()+ToYaml` 缓存；经 `invokeStratFactory` 调用工厂 → `cloneTradeStrat` → `validateDataCallbacks` → 默认值（`MinTfScore=0.75`、`StopLoss`、`RunTimeFrames`、`OdBarMax`）→ 绑定 runtime 依赖（`runtimeConfig/Accounts/Core/Clock/runtimeExplicit`）。找不到策略工厂（包括未激活的 `js:` 策略），或工厂通过 `pol.Require`/`Requiref` 或显式非 `runtime.Error` panic 拒绝参数时，归一为 `*config.BadParamError`（`core.ErrBadConfig`）：`*Checked` 返回 `*errs.Error` 且不写入策略缓存，无后缀 `NewStrategy`/`New` 抛出 `*config.BadParamError`。真正的 Go `runtime.Error`（空指针、越界、除零、类型断言失败等）原样向上 panic。
3. legacy 路径使用 `common.go` 的 `New` / `NewChecked`，缓存在包级 `cacheStrats`（命中时跳过工厂，会把上一个 Policy 的超参定义 `MergeDefsFrom` 到调用方 pol，保证 `HyperParams()` 可用）；两套实现的默认值逻辑重复。
4. `CalcPairTfScores*`（`goods.go:allAllowTFsForStateChecked`）与 `LoadStratJobs*`（`main.go:loadStratJobsWithExchange`，含 `PairDup` 专属参数）均调用 `NewStrategyChecked` 向上透传 `core.ErrBadConfig`；`runtimeplan/inspect.go:makeStrategy` 调用 `NewStrategyChecked`，参数约束错误以 `[BadConfig] <msg>` 记入 `Unsupported`（`constructor_panic`），真实 `runtime.Error` 仍由 `recover` 保留原始 `runtime error:` 文本。

### 脚本策略（`js:<name>`，`strat/script_strat.go`）
- **工厂解析**：`RegisterStrategyResolver(prefix, StrategyResolver{Resolve, Prepare})`（`common.go`）。`State.newStrategy`/`newLegacyStrategy` 先调 `prepareStratPolicy`（把脚本哈希写入 `pol.More["script_hash"]`，使 `pol.ID()+ToYaml()` 随脚本内容变化而 `ID()` 不变），工厂表未命中时再走前缀解析器，所以 Runtime 创建后才激活的脚本也可见。`SetScriptSource(src)` 安装版本源并注册 `js:` 解析器；`NewScriptRegistrySource(reg)` 适配 `script.Registry`。
- **构造**：只读 meta，不执行 JS。槽位须为 strategy，`onData`/`onBar` 二选一；`meta.timeframes/warmup/version/subs` → `TimeFrames/WarmupNum/Version/OnPairInfos`；带范围的 `meta.params` 经 `Def/DefInt` 声明超参。
- **回调**：`OnData/OnBar/OnOrderChange/OnCheckExit` 是固定闭包；每次调用 `resolve()` 读取 Registry 当前版本，与构造时版本比较 `timeframes/warmup/subs/回调集合`，兼容则热切换，否则保持旧版本并记一次告警。`ctx.state` 与 `stateVersion` 按 `*StratJob` 存在 Go 内存（`StratJob.More` 不被检查点保存，脚本状态也不进检查点，重启靠预热重建）；调用串行化于 Job 状态锁。
- **意图**：`scriptIntentSink` 实现 `script.IntentSink`，调用 `job.OpenOrder/CloseOrders`（即原有校验与入队），`CommandID=js/<name>/<hash12>/<event>/<seq>`；拒绝只记日志，不算脚本失败。`SetScriptTradeAuthorizer` 注入 `func(ScriptTradeRequest) (release, error)`：请求含账户、品种、承载策略 `js:<name>`、`Real` 与名义金额估计（`legalCost`，否则 `amount*价格`，再乘杠杆；未给出则为 0），`entry/script_host.go` 的实现调用 `biz.CheckScriptIntent`（规则、额度预占、熔断、`allow_real_account`），订单未入队时调用 `release` 归还额度；真实账户实盘在未注入授权器时默认拒绝，非真实账户只受熔断暂停约束；`SetScriptNotifier` 注入 `ctx.notify` 投递（策略层不依赖 biz/rpc）。
- **失败保护**：调用失败 → 实盘 `ScriptSource.ReportFailure`（Registry 连续 N 次自动回滚）；回测中调用失败直接 panic 中止本次回测（不上报、不回滚）；成功 → `ReportSuccess`；`onCheckExit` 失败返回 nil 走默认止损。
- `DataFields.RawValues()` 提供事件字段 map 的浅拷贝，供脚本 `ctx.bar` 使用。

### 2. 加载 Job（`strat/main.go:57 LoadStratJobsWithState` → `loadStratJobsWithExchange` `main.go:90`）
1. 显式状态下整体持有 `lockJobsWriteForState`，结束后再回调 `OnShutDown` 与 WS 退订（`main.go:105-120` 附近的 defer），避免回调在锁内执行。
2. 备份并重建 `TimeFrame` 与 `OrderMatch` 映射；`resetJobsWithStateLocked` 将旧 Job 设为禁开。
3. 对每个 `RunPolicy`：`NewStrategy` → `getPolicyPairsWithStrategyState`（品种解析） → `callStratSymbolsWithExchange`（`OnSymbols`） → 对每个品种 `pickTimeFrame` 选周期 → 若 `pair_dup` 有专属参数则重新 `NewStrategy` → `ensureStratJobWithRuntimeState`（`main.go:728`）。
4. `ensureStratJobWithRuntimeState` / `ensureStratJobWithExchange`：为每个允许开单的账户创建 `StratJob`（绑定 `symbols`/`strategyState`/`runtimeCore`/`runtimeExchange`），调用 `OnStartUp`，然后 `CollectDataSubs` 注册辅助订阅到 `accInfoJobs`，并为 K 线订阅初始化 `BarEnv`。若有自定义非 K 线辅助订阅但没有 `OnData`/`OnInfoBar`/（`BatchInfo`+`OnBatchInfos`），或完全没有消费回调，直接 panic。
5. 轮换清理（`main.go:281-` 起，`exitOds` 于 `:293`）：`MaxOpenLong==MaxOpenShort==-1` 的旧 Job 若仍有入场则保留并跟踪，否则 `SetPairRemovalPending` 并进入待清理列表；`accInfoJobs` 中已移除的项被剔除。
6. 返回 `pairTfs`（供数据订阅端使用）与 `accExitOds`（需要外部平仓的订单）。

### 3. 单根 K 线事件（调用方：`biz/trader.go`，本模块提供的顺序）
1. 主周期：`job.SetData(evt)`（更新 `DataHub`，复制最新事件的原始值并发现新增自动序列，内置 K 线序列仅注册一次）→ `job.SetWarmUp(isWarmup)` → `job.InitBar(curOrders)`（`strat/common.go:380`：更新 `CheckMS/LastBarMS`、必要时 `UpdateOrders`；实盘丢弃上一轮未处理请求并打 WARN，回测静默丢弃）。
2. `OnData(DataRoleMain)`；若 `BatchInOut` 则入批量池。
3. 非预热时：`CheckCustomExits`（`common.go:420`，对 `CanClose()` 订单调用 `OnCheckExit`/回撤平仓） → `odMgr.ProcessOrders(job)`（经 `job_orders.go:16 ProcessRuntimeOrders` 回到 `biz`，完成撮合或提交）。
4. 辅助周期：`onAccountInfoSeries`（`biz/trader.go:883`）对订阅该 key 的 Job 调用 `SetData` 与 `OnData(DataRoleInfo)`（或旧接口 `OnInfoBar`），已在主路径处理过的 Job 通过 `handledJobs` 去重。
5. 批量：`BatchState.TakeReady` 就绪后调用 `OnBatchJobs`/`OnBatchInfos`（`biz/biz.go:541`）。

### 4. 开单意图（`strat/base.go:OpenOrder` → `strat/base.go:openOrder`）
1. 基础校验：`Tag` 非空；`CanOpen(short)`（`MaxOpenLong/Short`、现货禁止开空，`strat/base.go:CanOpen`）；NaN、`RiskRate`（`[0, 1]`）与 `CallbackPct`（`[0.05, 50]`）范围；显式 `OrderTypeMarket` 时拒绝 `Limit > 0`。
2. 价格：预热期用 `Env.Close`，否则 `currentPrice(side)`；限价取更优价；同时设置 `Stop > 0` 与 `Limit > 0` 时保留 `Stop-Limit` 双参数（触发价已越过时退化为限价挂单）。
3. 金额：未显式指定 `Amount` 与 `LegalCost` 时，若 `RiskRate > 0` 且解析出有效止损价（`|enterPrice - slPrice| > 0`），按 `LegalCost = (s.AccountEquity() * req.RiskRate) / (|enterPrice - slPrice| / enterPrice)` 计算并受账户/请求最大杠杆与 `max_stake_amt` 封顶；否则按 `LegalCost = 基准金额 × StakeRate × CostRate` 计算；随后统一经 `open_vol_rate` 与 `MinStakeAmount` 约束。
4. 止损：`StopLossVal` > `StopLoss` > `LongSLPrice/ShortSLPrice` > `TradeStrat.StopLoss`（`strat/base.go:resolveStopLossPrice`）；方向错误返回错误。`ExgStopLoss=false` 时写入 `ormo.OdInfoLocalStopLoss` 标记，实盘不在远端交易所预挂止损/追踪条件单，但回测与实盘均继续保留本地价格监控止损。
5. 止盈：指定 `TakeProfits` 时校验各级 `Price/Val/Rate` 与 `ExitRate`（总和不超过 1，且与单级 `TakeProfit` 互斥）；未指定 `TakeProfits` 时按 `TakeProfitVal` > `TakeProfit` > `LongTPPrice/ShortTPPrice`（`strat/base.go:resolveTakeProfitPrice`）解析并校验方向；`ExgTakeProfit=false` 时写入 `ormo.OdInfoLocalTakeProfit` 标记仅本地监控止盈。
6. `enqueueEntry`（`strat/execution_state.go:enqueueEntry`）：预热期返回 false（调用方仍得到 nil）；否则追加 `s.Entrys` 并 `OrderNum++`。

### 5. 平仓意图（`base.go:527 CloseOrders` → `closeOrders:544`）
1. 同向无订单直接返回 nil；`Tag` 必填；`CloseLong/CloseShort` 为 false 时报错。
2. 限价退出在有利侧（平多 `Limit<现价`、平空 `Limit>现价`）转为该订单的限价止损（`SetStopLoss`），不入队（`base.go:586-635`）。
3. 其余 `enqueueExit`（`execution_state.go:291`）。

### 6. 订单事件与回调
- 订单状态变化经 `FireOdChange`/`FireOdChangeWithState` 先投递账户回调，再投递通配回调。分发读取锁内取得的切片范围，回调期间追加的注册从下一次分发开始生效。`OrderEventTime` 决定事件时间戳。
- `biz.InitOdSubs` / `biz.InitOdSubsWithRuntimeDeps` 在触发 `HedgeOff` 与 `OnOrderChange` 前刷新 `StratJob.UpdateOrders`，并在回调后调用 `ProcessOrders(job)`（`OrderMgr.ProcessOrders` 完成入单/出单后同步刷新 `StratJob` 订单快照），支持 `refine_tf` 子周期成交时在 `OnOrderChange` 中读取最新持仓快照并即时入队反向网格限价单或止盈单。
- `OdChg*` 常量（`strat/types.go`）：`OdChgNew/Enter/EnterFill/Exit/ExitFill/OrderChanged`。

### 7. 动态增删品种（`TradeStrat.UpdatePairs` → `PairUpdateManager.Apply`，`pair_update.go:166`）
1. 解析 hooks（显式状态用 `State.PairUpdateHooks()`，否则全局 `pairUpdateMgr`）；校验 `SubWarmPairs`。
2. 新增：计算周期评分、`ensureStratJobWithRuntimeState`，若有 `WsSubs` 注册 WS；记录 admission。
3. 删除：`SetOpenLimits(-1,-1)`；若 `CloseOnRemove`，`SetPairRemovalPending(true)`、从 WS 退订、收集订单；释放写锁后调用 `OnShutDown`、退订回调、`hooks.ExitOrders`；再次加锁删除无未决订单的 Job。
4. 最后 `SubWarmPairs(allWarms, true)` 同步数据订阅。
5. 有未决订单的 Job 保留在 `accJobs`，由 `FinalizePairRotation`（`main.go:942`）在终态订单事件后删除（`biz/biz.go` 在 `:195/231/357/436` 调用）。

### 8. 停机
- `Runtime.Stop`（`runtime.go:1236`）：`sharedExecution.Stop()` → `stopScheduler()` → `Core.Stop()`（触发注册的 `OnClose` 钩子）。非阻塞、可重入。
- `Runtime.Close`（`runtime.go:1294`）→ `closeOwned`（`runtime.go:1379`）：Stop → 执行 `OnCloseWait` 钩子（provider/socket/notification join）→ 等待回调租约 `callbackWait` → `Dump.Close` → 依次 `Market/Symbols/Batch/Strategies/Orders/Trading.Reset()` → `Core.Close()`。`Storage` 与 `Exchange` 为借用，不关闭。
- `Process.Close`（`runtime.go:424`）：标记 closed → 关闭全部 Runtime 并 Join → 关闭账户 owner 与共享账户 → 关闭 SID registry。`Process.Stop` 只发布取消。
- 正常 runner 路径：entry 先 `t.Run()` 返回再 `rt.Close()`；live 的 `CryptoTrader` 外壳在停止时执行关停相位（见 `doc/runtime_context.md` §4）。

- execution 路径（`BindFactorLegacyJobs` 绑定的 Runtime）的策略停机钩子由 `runtime/live_hooks.go:bindLiveHooks` 以 `OnCloseWait` 注册一次：`runStrategyShutdown` 先等回调租约（此时 provider 已不再投递行情），再调用 `strat.ExitStratJobsWithState`（逐 Job `OnShutDown`、退订 WS，再逐策略 `OnStratExit`），早于 `Strategies.Reset`。`legacy` 全局状态的 Runtime 不执行。

### 9. Runtime 构造（`runtime/runtime.go:614 Process.NewRuntime`）
1. `beginRuntimeConstruction`（与 `Process.Close` 互斥）→ 校验 `Options`（Hub/Shared/Legacy 组合规则、交易所身份）。
2. 确定存储 namespace（`runtimeStorageNamespace`）、SID registry（`initSIDRegistryOwned`，仅在 `Database.SIDRegistryURL` 配置时）、`initSymbolAllocator`（按 namespace 复用 `SIDAllocator`）。
3. 构造 `core.State`、`btime.ClockState`、`orm.SymbolState`（`BindStorage`、`BindExSymbolRecoveryDir`）、`scheduler`（`claimScheduler`）。
4. 构造 `Runtime{...}`（`runtime.go:875`）：`Strategies: strat.NewState()`、`Batch: strat.NewBatchState()`、`Orders: ormo.NewOrderState()`、`Trading: biz.NewTradingState()`。
5. 可选：legacy 执行（`bindLegacyExchange`）、账户 owner（`accountOwners.Acquire`）、共享执行（`acquireSharedAccount` + 风控/报价注册）。
6. `biz.BindRuntimeDeps(runtime.BizDeps())`（`biz/trader.go:151`）：这是 `strat.State` 绑定 `Core/Clock/Config/Symbols/Exchange/Accounts/Orders` 的实际位置，并由 `biz/job_orders.go:30` 绑定订单处理器。
7. 登记到 `p.runtimes` 并注册活动 Process；`Process` 已关闭则回滚。

### 10. 时序实时订阅安装（`runtime/time_series_live.go:14 InstallTimeSeriesLive`）
1. 前置：`BindFactorLegacyJobs`（`shared_legacy_live.go:16`）已绑定 Job 与订阅，且存在 `sharedOrderBridge`。Job 绑定时将 `BindRuntimeState/BindRuntimeMarket` 写入 Job，并把 Job 放入 `Strategies` 的 `jobMap/infoJobMap`。
2. 每个订阅校验 SID 与 `Symbols` 中的身份一致；`Catalog.CompileSubscriptionPlan` 生成计划（`RequireManagedLive=true`）。
3. `provider.PrepareSubscriptionPlan` → `Activate`；`OnClose(installation.Stop)`、`OnCloseWait(Join)`。
4. `timeSeriesLiveSink.EnvironmentEnded`：进入回调租约后交给 `biz.GetOdMgrWithState(...).OnEnvEnd(row)`；失败则冻结共享执行并 `Stop()`。

### 11. 数据计划编译（`runtimeplan/inspect.go:42 Inspect`）
1. `validateRequest` → `NormalizeRunPolicies` → 用 `InitialSymbols` 与时间范围构造 `config.Snapshot`。
2. 局部 `core.State`（`RunModeBackTest`、`NetDisable=true`）、`btime.ClockState`、从 `MarketUniverse` 冻结的 `SymbolState`，并 `strat.NewStateWithRuntime(..., nil exchange)`。
3. `collectSemanticPlan`：对每个 policy 调用 `makeStrategy`（panic 捕获）→ `OnSymbols` → 校验品种与周期 → 对每个 Job 调用 `collectJob`：`NewInspectionJob`（effect 钩子记录被禁止的 `OpenOrder/CloseOrders/UpdateOrders/InitBar` 等调用）→ `OnStartUp`/`OnPairInfos`/`OnDataSubs` → 生成 `RequirementV1`。
4. `collectFrameworkRequirements` 补充框架级需求（pair 列表等）；`canonicalizePlan` 排序去重；计算三类 SHA256。
5. 存在 `Unsupported` 时返回 output 与错误。

## 配置项与外部依赖

- **RunPolicy（`config.RunPolicyConfig`）**：`stake_rate`（覆盖 `StakeRate`）、`min_tf_score`（覆盖 `MinTfScore`；`0` 保留所有有评分的品种，用于固定品种池；未设沿用策略值。低于阈值的品种不建 Job，并以 WARN 列出；`PickTimeFrame` 回调自行决定周期，不受此阈值约束）、`order_bar_max`、`stop_loss`（数值或 `"5%"`）、`run_timeframes`、`max_pair`、`pair_params`（触发 `PairDup` 重新实例化）、`refine_tf`、`filters`（`runtimeplan` 中会报 unsupported）。
- **全局/Config**：`config.OrderBarMax`（默认 500）、`config.Data.BTLegacyIntrabar`（仅非 explicit 路径）、`core.MinStakeAmount`（5.5）、`PairMgr.PosOnRotation`（轮换时是否继续持仓）、`Database.SIDRegistryURL` / `Database.AutoCreate`（SID 权威）。
- **Runtime Options**：`Storage`、`Exchange`（借用）、`Scheduler`/`SchedulerBorrowed`、`Catalog`、`SourcePlanOptions`、`StorageNamespace`、`DataDir`、`StrategyDir`、`Dump`、`LegacyExecution`、`SharedExecution`、`SharedOrderBridge`（仅 `Mode=backtest`，即混合回测的 `SharedOrderMgr`）、`HubOrderBridge`（实盘/dry_run 的时序订单桥，含混合账户）、`AccountOwnerKey`。
- **外部包**：`banta`（`ta.BarEnv`、`ta.Series`）、`banexg`（交易所接口与 `OdSide*`）、`orm`（`SymbolState`、`DataSeries`、`Subscription`、`SIDAllocator`、`SymbolSIDRegistry`）、`biz`（订单管理、Trader、`RuntimeDeps`）、`data`（`LiveProvider`、`DataSourceCatalog`、`SubscriptionPlan`）、`com`（`Scheduler`、`PriceState`、`MarketState`）、`btime`、`factor/runner`（FactorState）、`execution`（账户 owner、共享账户）。

## 与其他模块的交互边界

- **strat -> biz（单向）**：策略不 import `biz`。订单处理经 `BindOrderProcessor` 注入；`biz` 通过 `State` 的 `Get/Version/GetStratPerf/AddAccFailOpens/RefineTimeFrame` 查询策略；`biz/trader.go` 驱动 `SetData/SetWarmUp/InitBar/OnData/CheckCustomExits/ProcessOrders` 的事件顺序。
- **runtime -> biz**：`Runtime.BizDeps()` 投影（`runtime.go:1088`）；`biz.BindRuntimeDeps` 完成一次性绑定；`NewTraderWithRuntimeDeps`、`NewRuntimeNotifications`、`GetOdMgrWithState`。
- **runtime -> data**：`DataDeps()`（`runtime.go:1124`）、`LiveProvider`、订阅计划。
- **live / entry / opt -> runtime**：构造与关闭由调用方负责（`entry` 先关 Process 再释放自建 Storage/Exchange；`opt` 每轮创建并释放 Runtime；回测的 `biz.RefreshJobsWithRuntimeDeps` 调用 `LoadStratJobsWithState`/`ExitStratJobsWithState`/`FinalizePairRotation`）。
- **runtimeplan <- entry/web**：只读 Inspect；不得依赖其副作用，`Inspect` 不安装包级 globals（但 `makeStrategy` 仍可能访问 `config.Data` 等非 explicit 路径）。
- **包级兼容 facade**：`strat/state.go:525-` 的 `legacyState` 将 `Versions/Envs/AccJobs/PairStrats/cacheStrats` 等包级变量作为视图；`core` 的 `LegacyTimeFrameStateSnapshot`/`ReplaceLegacyOrderMatchTfs` 同理。新代码应只使用显式 `State`。

## 扩展与修改指南

- **新增 `TradeStrat` 字段或回调**：改 `strat/types.go`；若回调参与启动/订阅阶段，还需在 `runtimeplan/inspect.go` 的 `collectJob`/`call*` 中加入调用（否则 Inspect 不会覆盖，计划可能漏订阅）；若与 `OnData` 存在互斥，改 `validateDataCallbacks`（`data_event.go:50`）。同时更新 `kb/kb_ts_cn.md` 与 `kb/kb_ts_en.md` §3.1。
- **新增 `EnterReq`/`ExitReq` 字段**：改结构体 → `openOrder`/`closeOrders` 校验与使用 → `Clone()` 与 `GetZapFields()`（`common.go:189,227,288,307`）。漏掉 `Clone` 会导致异步日志与 `CommandID` 丢失。
- **新增订单事件类型**：`types.go` 增加 `OdChg*` → `common.go:FireOdChange`、`OrderEventTime`（`common.go:910`）→ 各调用方（`biz`）。
- **修改 Job 生命周期**：三段逻辑在 `main.go`（创建 → 轮换清理 → info 注册），与 `pair_update.go`、`FinalizePairRotation` 协同。`PairRemovalPending` 与 `jobHasOutstandingOrders` 的语义必须保持一致，否则会出现“已删 Job 仍接收终态事件”或“空 Job 永久残留”。
- **修改注册表**：所有 `accJobs/accInfoJobs/wsSubJobs` 写入必须在 `lockJobsWriteForState`/`lockInfoJobsWrite` 内完成，并设置对应 snapshot dirty bit；读取优先用 `*View`/`Snapshot` 方法。
- **新增 Runtime 组件**：在 `NewRuntime` 中构造，用 `OnClose(stop)` 与 `OnCloseWait(join)` 注册；不要在 `closeOwned` 之外重置状态；若持有借用资源，不要在 `Runtime` 内关闭它。
- **注意两条路径**：`IsLegacyState` 分支（包级全局）与 explicit 分支（`State` 实例）并存。新代码只写 explicit 分支；修改共用函数时两条分支都要验证。
- **易踩坑**：
  - 请求只在当前事件内有效；预热期 `OpenOrder` 静默丢弃并返回 nil。
  - `GetOrders`/`GetOrderNum`/`LongOrders` 是快照，同一回调内刚开的单看不到。
  - `More` 只保存每品种可变数据；超参放 `pol.Def` 并只读。
  - 回调内禁止阻塞 IO、禁止访问其他 Job 的包级状态；跨品种汇总用 `OnBatchJobs`。
  - `Dirt` 零值是 `Both`，只平多/空必须显式设置 `core.OdDirtLong/Short`。
  - `Inspect` 中 `OpenOrder` 等会被标记为 unsupported，不要在 `OnStartUp` 等启动回调中下单。

## 已知限制与设计取舍

- **execution 路径的实盘钩子**（`runtime/live_hooks.go`，由 `BindFactorLegacyJobs` 末尾的 `bindLiveHooks` 和 `feedFactorLegacy` 触发；`feedFactorLegacy` 先调 `publishSeries`、`batchFeed`，再 `UpdateByDataSeries` 与 `Trader.FeedDataSeries`）：
  - 批量回调：绑定时若有策略同时设置 `BatchInOut && OnBatchJobs` 或 `BatchInfo && OnBatchInfos`，才启用。预热行在新 bar 结束时同步 `TryFireBatchesWithRuntimeDeps(…, warmup=true)`（预热不下单，并推进 `LastBatchMS`）；实盘行布置延迟 `core.DelayBatchMS` 的定时器，到点后以当前时钟触发，仍有未完成周期则同样延迟重试；定时器在 runtime 停止时取消，回调受回调租约保护并回收 panic。
  - `SetSeriesObserver(fn)`：每条非预热行（`Values` 为拷贝）以 `data.SeriesMsg` 形态经容量 256 的有界队列交给单个 worker，队列满则丢行，慢观察者不拖慢行情，panic 被回收。入口层把它接到 `(*CryptoTrader).PublishSeries`（仪表盘实时图表）与 K 线延迟监控的收数进度（`entry/execution_robot.go:startExecutionRobotCrons`）。
  - `strat_perf`：绑定时调用 `config.LoadPerfsWithCoreState`（未启用或文件不存在时无效）；逐单得分更新由 `runtime/perf_update.go` 完成（见上表与 `05_biz_orders_live.md`）。
- **动态品种（`UpdatePairs`）在 execution 路径不可用**：`PairUpdateHooks` 只在回测安装（原安装方旧 `CryptoTrader.Init` 已删除），`Apply` 在 `SubWarmPairs` 缺失时返回 `pair updates are not available in this runtime: …`，品种在启动时固定、须写入配置。

- `strat.LoadStratJobsWithRuntimeState` 为导出 API，仓库内无调用方，保留供外部使用。
- 负止盈价会被改写为 `enterPrice*0.001`，随后方向校验报 “takeProfit must > enterPrice”，不视为未设置。
- 当前品种的附加数据源订阅也会触发 `OnDataSubs`，策略必须实现对应的 `OnData` 处理。
- 时序回测的交易标的使用主市场。额外市场行情通过 `OnDataSubs` 声明为参考订阅，交易标的列表出现额外市场标的会返回配置错误。
- `runtimeMarket` 在 Job 绑定 `symbols` 且 `Symbol.Market` 与 `Env.MarketType` 都为空时返回空串，现货禁空检查不生效。
- legacy `strat.New` 复用 `pol.RunTimeframes` 切片并在缓存命中时修改 `obj.Policy`，并发不安全；`NewStrategy` 则克隆。
- `NewStrategy` 的日志依赖 `state.Core`，所有入口必须先 `BindRuntime`；`Runtime.OnClose` 依赖 `Core` 已设置。
- `BindFactorLegacyJobs` 会对传入的 `subs` 写入默认 `Source`。
- `Strategies`/`Orders` 的绑定位于 `biz/trader.go` 与 `biz/job_orders.go`，修改绑定逻辑需同时查看两个包。
