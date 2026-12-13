# 架构评审：strat / runtime / runtimeplan / script / config / core / btime / com / utils / audit / internal

## 状态总览

状态口径：已完成 / 部分完成 / 未做（未排期或进行中，写明原因）/ 不做（有意决策）。波次与分支见 [progress.md](progress.md)，目标态与现状见 [../architecture.md](../architecture.md)。

| 编号 | 状态 | 波次 / 分支 | 说明 |
|---|---|---|---|
| FND-1 | 已完成 | W3-ENV | `rtenv.Env` 取代 5 处依赖袋 |
| FND-2 | 已完成 | W5-SDK、W7-STRATENGINE、W9-SDKFACET | `State`/注册表/轮换在 `strat/engine`（`strat` 不得 import engine）；StratJob 直接方法 12 个 + 值类型 facet `Orders()/Feeds()/Facts()/Wallet()`；引擎内核经 `internal/strathooks` 令牌门控 |
| FND-3 | 已完成 | W3-ENV、W3-BACKEND | `With*`/`AtRoot`/`ForBackend` 后缀移除 |
| FND-4 | 已完成 | W4-EXEC | `runtime.Exec`(local/shared/hub) + `lifecycle`；legacy 文件因仍承载独有行为，折叠重命名而非删除 |
| FND-5 | 已完成 | W1-STRAT | StratJob 派发快速路径 |
| FND-6 | 已完成 | W3-ENV | `core.Mode` 枚举，`core.State` 拆分 |
| FND-7 | 已完成 | W1-STRAT、W2-NOTIFY、W8-DEFS、W10-GLOBALS | `scriptHost` 等入 Runtime；以 Runtime 为键的 live hooks/notifier/perf/signal map 收为 `Runtime.svc`，随 Runtime 关闭清理 |
| FND-8 | 已完成 | W6-CONFIG / refactor/w6-config | `Raw → Spec` 两层；`CmdArgs` 留在 config；历史快照只读宽松解析 |
| FND-9 | 已完成 | W4-EDGES | `utils` 解散为 banio/stats/fsx/textx/colls/sysx/cliui/notify/mail |
| FND-10 | 已完成 | W5-SDK、W9-SDKFACET | `OnData`、`Spec/Handlers`、选项式 `Enter/Exit`、示例策略即测试；作者面按 facet 组织（直接方法 12 个，facet 内联零分配，测试守护） |
| FND-11 | 已完成 | W5-SDK、W8-SCRIPT | JS 适配器迁 `script/stratjs`；预编译 Callable，JS/原生比约 15×→4× |
| FND-12 | 已完成 | W1-STRAT, W10-LIFECYCLE | 热路径不再读检查标志；`strat.PlanJob` 取代 `NewInspectionJob`，`StratJob` 不再有 `inspect` 字段，`InitBar/UpdateOrders/SetData` 无检查分支 |
| FND-13 | 已完成 | W4-EDGES, W10-LIFECYCLE, W10-STORECLONE | btime 会话原语并入 calendar，`com` 拆为 `marketstate`/`sched`，audit 上移；关停钩子统一为 `internal/shutdown.Stack`（LIFO、带 ctx、错误合并、幂等；`OnCloseWait` 汇合列表并入其 join 阶段，W10-STORECLONE），`core.ExitCalls/AddExitCall/RunExitCalls/StopAll` 全局删除；`internal/lifecycle` 实为进程转换日志，保留 |

范围规模（非测试 LOC）：strat 15.8k、runtime 4.8k、runtimeplan 1.0k、script 3.6k、config 6.5k、core 2.1k、utils 5.7k、btime 0.9k、com 0.6k、audit 0.3k。
基线：最近提交已移除进程级运行模式与全局时钟。本文按用户更新后的口径撰写：不考虑兼容与改动大小，每条给出理想终态。硬约束：`DataSeries.Values map[string]any` 不变；banbot 不写交易所特判；状态走显式依赖；性能损失 ≤10%（目标 ≤5%，优先收益）。

## 总评

- 全局时钟和运行模式标志确实清除：`strat`、`runtime`、`core`、`com`、`config` 的非测试代码里只剩 3 处 `time.Now()`，`strat` 内仅 `strat/base.go:157`（无时钟时的兜底）。
- 剩余的进程级状态不多，但不一致：`strat/script_strat.go:131 scriptHost`、`script/shared.go:13 sharedByDir`、`core.Cache`（`core/common.go:19`）、`core.Ctx/StopAll/ExitCalls`、`com.PriceExpireMS`、`runtime/runtime.go:100 activeProcesses`、`strat/common.go:758 stratResolvers`、`config.DataDir/stratDir`、`orm.SetDefaultConfig/SetDefaultRun`。
- 显式依赖设计在方向上正确，但已长成"胖依赖袋"。三个投影类型各自重复列出 Core/Clock/Config/Symbols/Storage/Markets，`strat.State` 与 `StratJob` 又各自拷贝一份：
  - `biz.RuntimeDeps` 24 字段，`data.RuntimeDeps` 约 17 字段，`goods.RuntimeDeps` 约 14 字段。
  - `runtime.Runtime` 约 45 个字段，另有 `runtime.go` 1556 行、45 个函数。
  - `strat.State` 约 60 字段、12 把锁、117 个方法；`StratJob` 142 个方法。
  - `TradeStrat` 内含 7 个 `runtime*` 绑定字段。

---

## FND-1 依赖袋重复：Core/Clock/Config/Symbols/Storage/Markets 在 5 处复制
- 证据：
  - `runtime/runtime.go:1133-1165`（`BizDeps()` 手工逐字段拷贝 24 项）。
  - `biz/trader.go:48`、`data/runtime_deps.go:40`、`goods/types.go:24` 各自重复同一组核心字段。
  - `strat/state.go:36-65`（`State` 内 Core/Clock/Config/Symbols/Markets/runtimeAccounts/runtimeOrders）。
  - `strat/types.go:55-60`（`TradeStrat` 7 个 runtime 字段）。
  - `strat/types.go:156-161`（`StratJob` 的 symbols/strategyState/runtimeCore/runtimePrices/runtimeClock/runtimeExchange）。
  - `BindRuntimeMarket`/`BindRuntimeState` 反复把同一批指针绑进各层。
  - `BizDeps()` 的注释自己承认"防止新增依赖被静默丢掉"，说明这个投影本身就是遗漏风险。
- 问题：
  - 同一事实有多份拷贝，Config/Clock 是否同源只能靠约定保证。
  - 新增依赖要改 4～5 处。
  - `RuntimeDeps` 里混有业务能力（`CorpActions` 函数、`Callbacks`、`SharedExecution`、`HubOrderBridge`）。每个包拿到的都是超集，不是真正的窄接口。
  - 大量 `nil` 守卫（`d == nil || d.Core == nil`）散布在访问器里。
- 建议方案：
  1. 在 `core`（或新建无依赖的叶子包 `rt`）定义一个只读核心句柄：
     ```go
     type Env struct { // 构造后不可变，Runtime 创建一次
         Core *State; Clock *btime.ClockState; Cfg *config.Snapshot
         Symbols *orm.Catalog; Storage *orm.Storage; Markets *exg.Markets
     }
     ```
  2. `biz`/`data`/`goods`/`strat` 各自只定义 `type Deps struct{ *rt.Env; /* 本包独有的 2～5 项 */ }`。
  3. 禁止包间互相引用对方的 `RuntimeDeps`（目前 `data.DataDeps` 由 `biz.RuntimeDeps.DataDeps()` 投影，方向倒置）。
  4. `Runtime` 直接持有 `*Env`，不再手工逐字段拷贝。
  5. `StratJob` 只保留一个 `*jobCtx`（指向 State 内的共享、不可变结构），其余绑定字段全部删除。
- 收益：新增依赖改一处；消除同源漂移；省掉每个 job 约 6 个指针。
- 性能影响：持平。热路径多一次间接寻址，可通过 `StratJob` 热字段缓存一个 `*Env` 抵消。预计 ±1%。
- 风险/工作量：L，机械迁移为主，改动跨 biz/data/goods/strat/runtime。
- 优先级：P0

## FND-2 strat 包过大，`State`/`StratJob`/`TradeStrat` 是上帝对象
- 证据：
  - strat 总计约 15.8k 行，其中 `main.go` 1433 行、`intraday_session.go` 1270、`script_strat.go` 1175、`base.go` 1132、`common.go` 1034、`state.go` 1016。
  - `StratJob` 142 个方法，导出方法包含：
    - 策略专用算法 `DualThrustBands`、`RBreakerLevels(By)`、`OpeningRange(WithOpts)`、`PrevDayOHLC`、`PrevNDaysStats`、`SessionRange`、`MinutesSinceOpen`、`MinutesToClose`。
    - 执行内部方法 `BeginOrderProcessing/EndOrderProcessing/FinishOrderProcessing`、`DrainOrderRequests`、`DropEntryRequests`、`SetProjectedOrders`、`SetOrderCounts`、`TakeRollEntries`。
    - 数据 API：`Fin`、`RefFinSub`、`OptionChain`、`YieldCurve`、`Bond`、`Option`。
  - `State` 117 个方法，12 把以上的锁（`jobsMu`/`infoJobsMu`/`envMu`/`policyMu`/`refineMu`/`cacheMu`/`tmpEnvLock`/`wsUnwatchMu`/`pairHooksMu`/`adjEventMu`/`mappedMu`/`rejectObsMu`…）。
  - 同一包里混装了 CLI（`strat/main.go:1341 ListStrats`、`NewListStratsCommand`，依赖 cobra）、绩效评分（`common.go` 的 `CalcJobScores/CalcJobPerfs`）、盘中会话计算、连续合约换月（`roll_*`、`job_roll.go`）、财务视图（`fin_*`）、期权/债券。
  - 并发控制：`StratJob` 暴露 `executionStateMu atomic.Pointer`（`strat/types.go:167`）与 `BeginOrderProcessing`，这是把锁协议泄漏到策略可见的结构上。
- 问题：
  - 策略作者面对 142 个方法看不出哪些是稳定 API，哪些是引擎内部方法。
  - 引擎内部方法导出只是为了让 biz 调用，造成事实上的公开面。
  - 编译与测试粒度太粗。strat 依赖 14 个内部包，却被 biz、runtime、opt 全部依赖。
- 建议方案：把一个包拆成"策略 SDK"和"引擎"两部分。
  - `strat`（SDK，仅策略作者可见）：
    - `TradeStrat`、`StratJob` 的只读视图、`EnterReq/ExitReq`、`Event`、`DataSub/DataFields`。
    - `StratJob` 收敛为小接口 `Ctx`（约 25 个方法：`Ins/Account/OpenOrder/CloseOrders/Orders/Position/Data/Event/Rules/Cal…`）。
  - `strat/engine`（或 `stratrt`）：job 注册、轮换、批量、pair update、执行状态、`State`。biz/runtime 只引用它，对策略不可见。
  - `strat/ta`（或 `stratkit`）：把 `DualThrustBands`、`RBreakerLevels`、`OpeningRange`、`PrevDayOHLC` 等会话算法改成 `func OpeningRange(ctx strat.Ctx, ...)` 的纯函数，放到 `intraday_session.go`。策略按需 import，核心接口不再增长。
  - CLI（`ListStrats`）上移到 `entry`。
  - 绩效评分（`CalcJobPerfs` 等）移到 `core` 或新建 `perf` 包，因为它们只依赖 `PerfSta`。
  - `State` 内部用 per-account 的分片（accJobs 按账户分锁）替代 12 把全局锁，并把 registry 快照统一成一个 `atomic.Pointer[registry]`（目前 jobs/info 各有一份 dirty 快照）。
- 收益：策略 API 面缩小约 70%；内部重构不再破坏用户；strat 引擎包编译与测试独立。
- 性能影响：持平或略优。`Ctx` 若为接口则每次回调多一次间接调用（约 1～2ns，对比整条 OnBar 链可忽略）；推荐保持 `*Job` 具体类型，仅用嵌入组织方法集，避免接口分派。
- 风险/工作量：L。需要同步改 `strat/examples`、banstrats 与文档。
- 优先级：P0

## FND-3 `...WithState / WithExchange / WithRuntimeDeps` 命名与重复参数是迁移残留
- 证据：
  - 全仓库约 168 个函数名带 `With(Runtime)?(State|Deps|Exchange|RuntimeState|RuntimeDeps)`，其中本评审范围内 33 个。
  - `strat/main.go:28` `LoadStratJobsWithState(strategyState, runtimeState *core.State, symbols *orm.Catalog, ...)`：`strategyState` 里已有 `Core` 和 `Symbols`，函数体先判 nil 再回填（`main.go:37-42`）。随后 `loadStratJobsWithExchange` 又加一个 `exchange` 参数，实际取自 `strategyState.PairUpdateHooks().Exchange`。
  - `strat/main.go:643-659`：`ensureStratJobWithRuntimeState → ensureStratJobWithExchange → prepareStratJobsWithExchange` 三层转发。
  - `strat/common.go`：`FireOdChangeWithState`、`AddAccFailOpensWithState`、`CalcJobScoresWithState(strategyState, coreState, orderState, ...)`。
  - `orderStates ...*ormo.OrderState` 可变参数被当作必填使用（`len(orderStates)==0` 报错）。
- 问题：
  - 无状态版本早已删除，后缀没有区分意义。
  - 参数冗余容易传入不同源的 `core.State` 与 `strategyState.Core`，把"同源"变成运行时约定。
  - 可变参数当必填，是 API 误导。
- 建议方案：全部改成 `(*State).Method`。依赖只从 `State`（或 FND-1 的 `Env`）取。去掉 `WithState/WithExchange` 后缀与可变参数。交易所按品种经 `Markets.MarketOf(ins).DataExchange()` 解析，不再传 `exchange`（该参数在一个多市场运行时本来就是歧义的）。
- 收益：约 168 个函数签名简化；错误来源（不同源状态）从设计上消除。
- 性能影响：持平（参数减少反而略有收益）。
- 风险/工作量：M，机械重构，编译器兜底。
- 优先级：P1

## FND-4 `runtime.go` 与 runtime 包职责过载；legacy 与 shared 双轨
- 证据：
  - `runtime/runtime.go` 1556 行，`Runtime` 约 45 个字段，其中有 12 个内部状态位（`closePhase/stopActive/closeRequested/schedulerStopping/schedulerStopped/closeWaiters/closeWaitNotify/closeDone/stopDone`…）散落在 `Runtime` 本体。
  - `sharedMarketData/hubMarketData/sharedOrderBridge/hubOrderBridge/sharedExecution/accountOwner` 六个互斥的执行模式字段，`BizDeps()` 里还要做互斥判断（`if r.hubOrderBridge != nil { bridge = nil }`）。
  - 双轨文件：`legacy_execution.go`（234）、`shared_legacy_live.go`（184）、`shared_sources_legacy.go`（183）与 `shared_live.go`、`shared_sources*.go`、`time_series_live.go` 并存。
  - `Runtime.Accounts map` + `accountsMu`（`runtime.go:590-592`）：可变账户状态与不可变 Snapshot 并列，锁指针被传给 Trader/Wallet/Strategy 三处。
  - `Runtime.EnterCallback/LeaveCallback`（准入屏障）的语义被放进 `data.CallbackTracker`，Runtime 本体当作 callback 跟踪器。
- 问题：
  - 执行模式（本地/共享账户/Hub）以字段组合表达，不是类型。组合状态空间是 2^n，难以证明合法。
  - 生命周期状态机与业务装配耦合在同一文件。
  - legacy 路径与新路径并行维护，是任何后续改动的双倍成本。
- 建议方案：
  1. 引入 `type Exec interface{...}`，三个实现（`localExec`、`sharedExec`、`hubExec`）。`Runtime` 只持有一个 `exec Exec`，`BizDeps()` 直接取其 `Bridge()`。
  2. 抽出 `lifecycle`（独立小类型）：`closePhase`、等待者、callback 计数；`Runtime` 内嵌 `lifecycle` 值，不暴露 9 个裸字段。
  3. 删除 legacy 三个文件，把本地账户路径作为 `localExec`，和 shared/hub 同一接口。
  4. 可变账户状态（`StakePctAmt`）收归 `AccountBook`（带自己的锁），Trader/Wallet/Strategy 共享一个指针，不再传 `*sync.RWMutex`。
- 收益：`runtime.go` 降到约 600 行；执行模式非法组合在类型层不可表达；少一整条维护线。
- 性能影响：持平（均为冷路径）。
- 风险/工作量：L，需要回归 hub/shared 的大量测试（runtime 测试 16k 行可作为护栏）。
- 优先级：P0

## FND-5 StratJob 热路径：每根 bar 的间接与重复工作
- 证据：
  - `strat/datahub.go:718 SetData`：每个事件都执行 `s.defaultDataHubLimit()`、`DataHub.raiseMinCache(minLimit)`，并检查 `dataHubConfigured`、`s.fin != finNone`。
  - `strat/event.go:171 BeforeBar/AfterBar`：每根 bar 调用 `wantsEvents()`、`Cal()`（可能构造 `facts`）、`TradingDay(end-1)`、24x7 判断。
  - `StratJob` 约 40 个字段混放热数据（`CheckMS/LastBarMS/OrderNum/EnteredNum/IsWarmUp`）与冷数据（各类 TP/SL 默认值、`facts`、`ev`、`fin`）。
  - `strat/main.go`、`state.go`：job 按 `map[string]map[EnvKey]map[string]*StratJob` 三层 map 查找（`accJobs`）；`registry` 快照每次写后重建。
  - 约束：`DataSeries.Values map[string]any` 不变，所以每个字段读取仍是 map 查找；不能走 typed OHLCV 快速路径。
- 问题：
  - 逐 bar 的固定开销与"是否订阅了事件/财务/派生数据"无关。
  - map 层级多，job 派发需要多次哈希。
- 建议方案（不触碰 `Values`）：
  1. 在 job 绑定时一次性算出 `flags uint8`（wantsEvents/hasFin/hasDerived/needs24x7），`SetData/BeforeBar/AfterBar` 首行 `if flags==0 { fast path }`。
  2. `defaultDataHubLimit` 与 `raiseMinCache` 改为配置变更时更新，不在每个事件执行。
  3. 用 `[]*jobSlot`（按 sid×tf 预分配的稠密索引）替代三层 map 作为 bar 派发表；账户维度保留在 slot 内的小切片。写时 copy-on-write 整张表（已有快照机制可复用）。
  4. `StratJob` 热/冷字段拆成 `hot` 与 `*coldState`，让一次派发只触碰 1～2 条 cache line。
  5. 为 `strat/architecture_dualma_benchmark_test.go` 与 `core_signals_perf_test.go` 增加 `-benchmem` 门禁，设 bar/op 与 alloc/op 阈值。
- 收益：预期每 bar 派发成本下降 5～15%，策略数×品种数大时更明显。
- 性能影响：正收益（预估，需用现有 benchmark 与 `scripts/perf` 验证）。
- 风险/工作量：M。
- 优先级：P1

## FND-6 `core.State` 混杂：派生冗余字段 + 与业务耦合的状态
- 证据：
  - `core/runtime_state.go:33-35` 同时存在 `RunMode string`、`LiveMode bool`、`BackTestMode bool`、`EnvReal bool`、`RunEnv string`。`SetRunMode` 在更新字符串的同时设置两个布尔值，三者可能被外部直接写成不一致。
  - 公开可写字段 `Pairs []int32`、`ConcurNum`、`NumTaCache`、`ParallelOnBar`、`CPUProfile`、`MemProfile`、`NetDisable`、`SysLang`、`StopAll func()`、`BotRunning`，同时又有 `flagsMu` 保护的访问器。文档称"并发读写需走访问器"，但字段是公开的。
  - 把绩效统计（`jobPerfs/stratPerfSta`）、ban/no_enter、订单簿 `odBooks`、订单撮合开关、模拟撮合计数器放在同一个 `State`。973 行、62 个函数。
  - `core.State` 内持有 `Logger`、`LogFile`、`SysLang`（UI 语言）和 `CPUProfile/MemProfile`（进程 profiling 开关），这些不是 Runtime 状态。
  - `NetDisable`/`ConcurNum` 同时存在于 `orm.DefaultRun`（`orm/default_config.go`）。
- 问题：布尔模式位冗余；公开字段与访问器双入口；职责混杂导致 `core` 成为所有包的"万能参数"。
- 建议方案：
  - `RunMode` 用 `type Mode uint8`（Live/Backtest/Data/Other）一个字段，`IsLive()/IsBacktest()` 为方法。`EnvReal` 由 `RunEnv` 派生。
  - 拆分为：`core.Run`（Mode/Env/StartAt/ctx/stop/exit hooks，不可变 + 取消）、`core.Admission`（pairs/ban/no_enter/tf hits）、`core.PerfBook`（JobPerf/PerfSta）、`core.Books`（odBooks）。`Env`（FND-1）里持有各自的指针，各模块只拿所需的一块。
  - 把所有公开可变字段改成私有 + 构造期 `Options` 注入；热读字段（`ParallelOnBar`、`ConcurNum`）在构造时固化，无需锁。
  - `CPUProfile/MemProfile/SysLang/LogFile` 移到 entry 的进程配置。
- 收益：状态机一致性；各模块依赖面缩小；去掉 `flagsMu` 在热路径上的读锁。
- 性能影响：正收益或持平（热读字段去锁）。
- 风险/工作量：M。
- 优先级：P1

## FND-7 残留进程级状态：模式不一致，且部分属于"伪全局"
- 证据：
  - `strat/script_strat.go:131 var scriptHost atomic.Pointer[...]`：`SetScriptSource/SetScriptNotifier/SetScriptTradeAuthorizer` 为进程级单例（含 CAS 自旋 `updateScriptHost`），`strat/script_strat.go:147` 同时向全局表注册 `js:` resolver。两个并行 Runtime 无法拥有不同的脚本源或不同的授权器。
  - `script/shared.go:13 sharedByDir sync.Map`：按目录全局共享 store/registry，进程内所有宿主共用；`Shared()` 无关闭路径。
  - `strat/common.go:758 stratResolvers` 与 `RegisterStrategy/AddStratGroup`：注册表（只读后可接受），但可变（`UnregisterStrategy` 存在）。
  - `core/common.go:19 var Cache *ristretto.Cache` + `Setup()`：仅 `rpc` 使用，却放在 `core`。`GetCacheVal` 在 `Cache==nil` 时会 panic。
  - `core.AddExitCall/RunExitCalls`、`core.Ctx/StopAll`：注释自称 "legacy facade"。
  - `com/price.go:4 var PriceExpireMS = int64(60000)`：可变包级变量。
  - `com.Cron()`（`com/cron.go:51`）进程级 cron 单例仍存在，与 `NewScheduler` 并存。
  - `runtime/runtime.go:100 activeProcesses`：为信号处理保留，是合理的最小全局，但应放进 entry。
  - `config.DataDir/stratDir`、`orm.SetDefaultConfig/SetDefaultRun`、`rpc.defaultCfg`：文档第 9 节已列出，都是"无 Runtime 命令行工具"的后门。
- 问题：与"状态走显式依赖，无进程级回退"的目标相矛盾；`scriptHost` 与 `sharedByDir` 会让并行回测之间互相影响（例如授权器、脚本版本激活）。
- 建议方案：
  1. 脚本宿主：`ScriptHost{Source, Notifier, Authorizer}` 作为 `strat.State` 的字段，在构造 Runtime 时注入，`js:` resolver 通过 `State` 解析（resolver 接口加 `*State` 参数）。
  2. `script.Shared(dir)` 改成 `script.Hub`，由 `Process` 持有并 `Close`，Runtime 借用。
  3. 删除 `core.Cache`/`Setup`，由 `rpc.Session` 自己持有缓存；删除 `AddExitCall/RunExitCalls/Ctx/StopAll`，统一用 `State.OnExit`/`Process.OnClose`。
  4. `PriceExpireMS` 改为 `PriceState` 构造选项（带默认值常量）。
  5. 删除 `com.Cron()`；`config.DataDir/stratDir` 与 `orm.Default*` 留给 CLI 工具层 `entry`，由其显式构造一个 Env 传下去，`orm` 内的无选项辅助函数全部删掉。
  6. 增加 `go vet`-级门禁：自定义 analyzer（或 `scripts/` 里的 AST 检查）禁止新增非 const、非只读表的包级 `var`。
- 收益：并行 Runtime 的隔离从"约定"变成"类型保证"；消除 CAS 自旋与 nil 缓存 panic。
- 性能影响：持平。
- 风险/工作量：M。
- 优先级：P1

## FND-8 config 分层过多：UnifiedConfig → RunSpec → Config → Snapshot，另有 shallow/advanced/migration
- 证据：
  - 文件：`unified.go` 627、`run_spec.go` 489、`shallow.go`、`advanced.go`、`migration.go`、`runtime_config.go`、`snapshot.go`、`markets.go` 506、`biz.go` 1481（79 个函数）、`types.go` 463。`Config` 结构体约 84 行字段（`config/types.go:38`），`RunPolicyConfig` 约 26 行。
  - 至少 4 种视图并存：`UnifiedConfig`（v2）、`Config`（"旧 TS 视图"）、`RunSpec`（只读 + origins）、`Snapshot`（再深拷贝）。`RunSpec.RuntimeSnapshot()` 仅取 time_series 策略，因子路径另有一套。
  - `Snapshot.value` 通过 `cloneSnapshotConfig` 手写逐字段深拷贝（`snapshot.go:57-80+`），新增字段若漏掉会共享可变状态。
  - `Config` 同时承担 YAML 绑定、CLI 覆盖（`Apply`）、运行时默认值（`NormalizeRuntime`）、通知（`CopyNotifications` 与 `Clone` 刻意不带通知段）。
  - `biz.go` 内含目录解析、语言包全局（`langMsgs`）、`Desensitize`、`StaticPairs`、`ParseConfig` 等不相关职责。
  - 校验分三处：`advanced.go` 白名单、`markets.go` 的 `NormalizeMarkets`、`shallow.go` 的 `removedRootKeys/marketKeys`；键清单以字符串切片/`strings.Fields` 手工维护（`shallow.go:19-20,148-163`），与结构体 tag 分离。
- 问题：同一份配置有 4 个形态、3 套校验、手写深拷贝。迁移期的"旧 TS 视图"名称已不符合现状（因子也使用它）。
- 建议方案：
  1. 单一类型链：`Raw`（YAML 解析，保留来源）→ `Spec`（校验 + 默认值，不可变，含 origins/hash）。运行时直接持有 `*Spec`。`Snapshot` 与 `Config` 合并为 `Spec` 的只读视图，不再有第二次深拷贝。
  2. 不可变性靠类型保证：`Spec` 的字段全部私有 + 访问器，或把嵌套结构做成值类型；可变部分（`StakePctAmt`）并入 FND-4 的 `AccountBook`。删除手写 `cloneSnapshotConfig`。
  3. 校验统一由结构体 tag 驱动（`yaml` 标签 + 一个 `schema` 描述，已知键、类型、枚举）：`shallow.go/advanced.go` 的键白名单从 tag 反射生成，同时生成文档 JSON Schema。
  4. 拆分 `biz.go`：目录解析 → `config/paths.go`；语言包 → `rpc`/`i18n`；`CmdArgs` → entry。
  5. 引擎差异（`time_series`/`factor`）以 `Spec.Policies[i].Engine` 区分，不再有单独的 TS 视图投影。
- 收益：配置读取链从 4 层降到 2 层；新增配置键一处声明；校验与文档不再漂移。
- 性能影响：冷路径，持平；启动时少一次深拷贝。
- 风险/工作量：L。需要同步文档、WebUI 配置编辑与 MCP 的 schema。
- 优先级：P1

## FND-9 `utils` 是杂物箱：大块领域代码应迁到使用方
- 证据（非测试 LOC / 使用方）：
  - `banio.go` 1661：仅 `data/spider.go`、`data/watcher.go`、`orm/kline.go` 使用（`utils.ServerIO/ClientIO/BanConn`）。
  - `email.go` 349：仅 `rpc/email.go` 使用。
  - `file_util.go` 690：含 XLSX（引入 excelize 依赖，`utils.ReadXlsx` 仅 1 处调用）、gob、CSV、K 线转字符串。
  - `asset_score.go` 283、`correlation.go` 241（含图片渲染，`CalcCorrMat/GenCorrImg` 只在 `biz/tools.go`、`goods/filters.go` 用）。
  - `metrics.go`/`ulcer.go`/`num_utils.go`（含 KMeans，仅 `strat/common.go`、`opt/reports.go`）。
  - `biz_utils.go`：`PrgBar/StagedPrg`（进度条，被引用 57 次，实际是 CLI 展示）、`FillOHLCVLacks`。
  - `utils/index.go` 的 `Setup()` 设置 `core.SysLang`；`tf_utils.go` 的 `init()` 向 banexg 注册 `ws` 周期（包导入即有副作用）；`btime/main.go` 的 `init()` 设置 `time.Local=UTC`（同类副作用）。
  - `utils` 依赖 `btime`、`calendar`、`core`，因此 `utils` 不是真正的叶子包。
- 问题：任何改动 utils 的小函数都触发全量重编；二进制引入不必要的依赖（excelize、图片库）；包名没有语义。
- 建议方案：
  - `banio` → 独立包 `banio`（或 `net/banio`），`data` 与 `orm` 引用；`utils/banio` 的 `NewClientIOWithState` 之类使用 core.State 的入口改成接口参数。
  - `email` → `rpc/mail`。
  - 统计与风险指标（Sharpe/Sortino/Ulcer/回撤/KMeans/相关性/评分）→ `stats`（纯数学，无依赖）。相关性图片渲染移到 `opt`/`biz` 的报告层。
  - 文件与 CSV/XLSX/gob → `fsx`；XLSX 读取放进调用方（1 处）或用 build tag 隔离。
  - 进度条 → `entry/term` 或 `cliui`。
  - 周期换算（`TFToSecs`、`AlignTfMSecs`，使用频次最高，约 40+23+13 处）→ 与 `btime` 或 `calendar` 合并成 `tf` 包；`utils.TFToSecs` 这类每个调用点只需一个函数名。
  - 泛型集合助手（`MapKeys/KeysOfMap/ValsOfMap/PopMapVal/UniqueItems`）直接用标准库 `maps/slices`，其余内联。
  - 所有 `init()` 副作用改为显式 `Register()`，由 entry 调用。
- 收益：依赖图变清晰、编译更快、二进制更小；包名自解释。
- 性能影响：持平。
- 风险/工作量：M，纯移动重命名，gofmt/gofix 可批量完成。
- 优先级：P2

## FND-10 StratJob / TradeStrat API 人体工学：回调型 struct 与"能力散落"
- 证据：
  - `TradeStrat`（`strat/types.go:25-84`）有 20 个函数字段（`OnPairInfos/OnDataSubs/OnSymbols/OnStartUp/OnBar/OnData/OnInfoBar/OnWsTrades/OnWsDepth/OnWsKline/OnWsData/OnBatchJobs/OnBatchInfos/OnCheckExit/OnOrderChange/OnEvent/GetDrawDownExitRate/PickTimeFrame/OnPostApi/OnShutDown/OnStratExit`），再混入 20+ 个配置字段（`StopLoss/StakeRate/BatchInOut/WsSubs map[string]string/RefineTF interface{}`…）。
  - `OnWsTrades/OnWsDepth/OnWsKline/OnWsData` 四个回调分别对应数据类型，而 `OnData` 与 `DataSub` 已是统一数据模型，存在重叠。`OnInfoBar` 与 `OnData(RoleInfo)` 也重叠。
  - `RefineTF interface{}`、`StratJob.More interface{}`、`WsSubs map[string]string` 弱类型。
  - `EnterReq` 约 40 个字段（Stop/Limit/OCOGroup/RiskRate/TakeProfitVal…）一个平面结构，大量字段互斥（`Amount` vs `LegalCost` vs `CostRate` vs `RiskRate`）。
  - 示例仅 `ma_cross.go`、`quality_stock.go`、`continuous_doc.go`（共 251 行），新手很难看到常用写法。
  - `strat.BindRuntimeMarket/BindRuntimeState` 对外导出，要求外部调用顺序正确。
  - `core.State.ParallelOnBar` 存在（`biz/trader.go:404`），说明 OnBar 可被并行调用；策略作者无从得知哪些 `StratJob` 方法线程安全。
- 问题：回调与数据类型一对多重叠；弱类型字段；请求结构互斥字段缺乏约束；并发契约不明。
- 建议方案：
  1. 回调合并为单一数据入口：`OnData(ctx *Job, ev *DataEvent)`，`DataEvent` 内含 `Role/Source/Sub/Series`，K 线（主周期/辅助周期）、逐笔、深度、自定义序列全部走它。保留 `OnBar` 作为 K 线主周期的语法糖。`OnWs*` 与 `OnInfoBar` 删除或由适配层生成。
  2. 配置与回调分离：`Spec`（纯数据，可序列化，用于校验与 UI）+ `Handlers`。`RefineTF`/`WsSubs` 改为类型化（`[]Timeframe`/`[]WsSub`）。
  3. 下单请求用选项：`job.Enter(strat.Long, strat.Cost(1.5), strat.StopLoss(price), strat.Tag("x"))`，或把 `EnterReq` 拆为 `Size`（oneof Amount/Cost/Rate/Risk）+ `Protect`（SL/TP/Trail）+ `Route`（OCO/Limit/Stop）。互斥组合在类型上不可表达。
  4. 在 `Ctx` 文档里明确并发契约，`ParallelOnBar` 下 job 只被一个 goroutine 持有（每 job 单线程，job 间并行），并用 race 测试固化。
  5. 在 `strat/examples` 增加 6～8 个覆盖典型模式（多周期、衍生数据、事件、批量、脚本）的最小策略，同时作为文档样例与回归测试。
- 收益：策略作者的心智模型从"20 个回调 + 142 个方法"降到"1 个数据入口 + 1 个小 Ctx"；错误配置在编译期暴露。
- 性能影响：持平或正收益。单入口可在绑定时预解析路由表，避免每 bar 多个 nil 判断；`Enter` 选项式调用有分配，需用 `EnterReq` 池或值类型避免（冷路径下单频率远低于 bar 频率）。
- 风险/工作量：L，破坏性变更，需要迁移 banstrats 与 `script_strat` 适配。
- 优先级：P1

## FND-11 script 与 strat 的双向缠绕：脚本策略 1175 行适配器放在 strat
- 证据：
  - `strat/script_strat.go` 1175 行、55 个函数，含适配器、授权钩子、通知、`scriptHost` 全局。
  - `script/engine.go` 804、`script/ctx.go` 607、`script/slots.go`（固定槽位 research/ui/filter/signal/strategy/entry_filter/portfolio）。`script` 本身不 import 任何 banbot 包（叶子，良好），`strat` import `script`。
  - `script/engine.go:41 strategyEntries` 与 `strat/script_strat.go:67 scriptEntryNames` 与 `script/slots.go` 的槽位规格是三份并行的入口名表。
  - `script/hosts` 是只读数据面，但脚本信号（`live/scriptsignal`）、过滤器、选品又各有独立宿主。
- 问题：脚本策略与原生策略是两个并行实现，`strat` 为脚本承担了通知、授权、版本解析；入口名在三处重复。
- 建议方案：
  - 把 `script_strat.go` 迁到 `script/strat`（或 `stratjs`）包，作为"把 JS 脚本适配为 `strat.TradeStrat` 的工厂"，通过 `strat.RegisterResolver` 向 `State` 注入，`strat` 不再 import `script`。
  - 入口名与槽位只在 `script/slots.go` 定义一次，其余引用它。
  - 对热路径：JS 回调每 bar 一次 goja 调用。预先编译 `goja.Callable` 句柄、复用 `Runtime`，参数对象用 `ObjectTemplate`（若可用）或预绑定的 getter，避免每 bar 构造 map。需要基准：以 `dualma` 的 JS 版对比原生版，设定最大倍数门槛。
- 收益：strat 与 script 解耦；脚本策略可独立演进；入口名唯一来源。
- 性能影响：持平，JS 路径有优化空间（预编译句柄）。
- 风险/工作量：M。
- 优先级：P2

## FND-12 runtimeplan.Inspect 复制一份装配路径
- 证据：`runtimeplan/inspect.go` 928 行；`doc/runtime_context.md §3` 称 Inspect "创建局部 Core、Clock、Symbols 和 strat.State，只在这些局部状态上收集需求"。`strat/types.go:215 NewInspectionJob` 与 `StratJob.inspectEffect func(string)`（`types.go:162`）把"检查模式"作为标志塞进真实 job；`SetData` 里有 `s.inspectEffect == nil` 的分支（`datahub.go:730`）。
- 问题：Inspect 模式用"同一类型 + 标志位"实现，真实 job 的热路径上带着检查分支。装配逻辑需要在 Inspect 和真实 Runtime 两处保持一致，已出现 `cfgOf`/`runtimeExplicit` 之类的兜底（`strat/types.go:60`、`strat/main.go:1319`）。
- 建议方案：把"计划编译"定义成对 `strat.State` 的一个 `Planner` 接口实现：`Planner` 收集订阅需求，不构造 `Env/DataHub`；真实 Runtime 用 `Executor`。`StratJob` 去掉 `inspectEffect`，检查模式使用独立的 `PlanJob`（实现同一 `Ctx` 接口，`OpenOrder` 等返回 no-op，记录副作用）。这样热路径不含检查分支。
- 收益：热路径少几个分支；装配只有一个事实来源。
- 性能影响：正收益（极小）。
- 风险/工作量：M。
- 优先级：P2

## FND-13 其他小型可简化点（合并为一条，避免琐碎）
- `btime`：`session_helpers.go`/`calendar_helpers.go`（UTC 日切、Killzone、`SessionUTC0/Asia/London/NewYork/USCash/CME` 等写死的会话原语）与 `calendar/` 包重叠，且包含具体交易所/时区名称的会话。应收敛到 `calendar`（数据驱动），`btime` 只留时钟与时间解析。符合"banbot 内不写交易所特判"的精神。
- `audit/`：339 行，只读，职责清晰；`audit/market.go` 与 `goods` 中的平盘检测可能重复，建议确认后合并。
- `internal/lifecycle`：与 `core.State.OnExit` 的退出钩子重叠；统一到 `Process` 生命周期。
- `com`：`PairCopiedState`、`PriceState`、`Scheduler` 三个不相关的东西放在 `com`（"common"）里，建议重命名为 `market`（价格/进度）与 `sched`（调度器）。
- 优先级：P2，工作量 S～M。

---

## 优先级汇总

| 优先级 | 编号 | 主题 |
|---|---|---|
| P0 | FND-1 | 依赖袋收敛为单一 `Env` |
| P0 | FND-2 | strat 拆 SDK / 引擎，缩小 `StratJob` |
| P0 | FND-4 | Runtime 执行模式类型化，去 legacy，生命周期抽出 |
| P1 | FND-3 | 去掉 `WithState/WithExchange` 与冗余参数 |
| P1 | FND-5 | 热路径：flags 快速路径、稠密派发表、热冷拆分 |
| P1 | FND-6 | `core.State` 拆分，Mode 枚举化 |
| P1 | FND-7 | 清除残留进程级状态（scriptHost、sharedByDir、Cache 等） |
| P1 | FND-8 | config 分层从 4 层降到 2 层，tag 驱动校验 |
| P1 | FND-10 | 策略 API：单一数据入口、类型化配置、选项式下单 |
| P2 | FND-9 | utils 解散，大块移到使用方 |
| P2 | FND-11 | 脚本策略适配器迁出 strat |
| P2 | FND-12 | Inspect 模式与真实 job 分离 |
| P2 | FND-13 | btime/com/audit/internal 的小整理 |

建议顺序：FND-7 与 FND-3（低风险、为后续铺路）→ FND-1/FND-6（`Env` 与 `core` 拆分）→ FND-4 → FND-2/FND-10（API 破坏性变更一次完成）→ FND-5（基于新结构做热路径优化，并用 `scripts/perf` 5% 门禁验证）→ FND-8/9/11/12/13。

## 不建议改动

- `DataSeries.Values map[string]any` 与"不引入 typed OHLCV 快速路径"：硬约束，FND-5 的优化均不触碰它。
- `context.Context` 只传取消与 deadline、不提供 typed context key / service locator：当前设计正确，FND-1 的 `Env` 也应是显式字段，而不是 `ctx.Value`。
- `core.State` 的准入快照用 `atomic.Pointer` 整体替换（热路径只做一次 atomic load）：设计良好，应保留。
- `Process` 持有共享 `SIDAllocator`、账户 owner、scheduler claim 的所有权模型：边界清楚，只需按 FND-4 做类型化，不要改语义。
- `script` 包不依赖任何 banbot 包的叶子结构，以及槽位化的输入输出契约：保持。
- `audit/`（339 行，只读）、`internal/testutil`：体量小、边界清楚，不值得动。
- QuestDB WAL 可见性相关逻辑：属于 AGENTS.md 的受保护规则，本评审范围内不要为了整洁而改动。
- `btime.ClockState` 每 Runtime 独立时钟、`UTCStamp/UTCTime` 真实时间：上次提交的结果，方向正确。
