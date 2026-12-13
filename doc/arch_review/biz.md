# biz/ + live/ 架构评审（只读）

## 状态总览

状态口径：已完成 / 部分完成 / 未做（未排期或进行中，写明原因）/ 不做（有意决策）。波次与分支见 [progress.md](progress.md)，目标态与现状见 [../architecture.md](../architecture.md)。

| 编号 | 状态 | 波次 / 分支 | 说明 |
|---|---|---|---|
| BIZ-1 | 已完成 | W5-TSORDER、W11-TSORDER / refactor/w11-tsorder | `SharedOrderMgr` 已删除，只剩一个 `TSOrderMgr`：生命周期/投影/阶梯/准入同一份，提交语义在 `tsCommitter` 之后（`journalCommitter` 实盘；`replayCommitter` + 进程内 `ReplayHub` 混合回放），模式差异只剩 `Relay`/`LeverageChange` 两个能力；规则合一（回测与实盘一套规则，实盘行为变更清单见 `doc/project/05_biz_orders_live.md` §10a）；TP 触发时机决定：阶梯每观察 bar 一档，入场 StopBars 按观察到的 feed bar 计数 |
| BIZ-2 | 已完成 | W1-MATCH + W2-SIM / refactor/w2-sim | `LocalOrderMgr` 更名 `SimBroker` 并去掉实盘分支；撮合按 [match_decision.md](match_decision.md) 保持与 Paper 分离，这是有意决策 |
| BIZ-3 | 已完成 | W4-EXEC / refactor/w4-exec；W7-WEBPKG、W8-BOUNDARY 续 | `biz.Account` + 可选钩子；web/live 改用 `DashboardLedger` 等抽象 |
| BIZ-4 | 已完成 | W1-BIZ / refactor/w1-biz | 账户预解析 `accountRunSet`，每 bar 零 map 查找 |
| BIZ-5 | 已完成 | W7-BIZPKG / refactor/w7-bizpkg | 拆为 `biz/{dashboard,account,rolls,orders,trader}` 与 `control`，tools 进 `tools/dataio`，gRPC 特征服务进 `data/feaserver`；`bizDirection` 守护 |
| BIZ-6 | 已完成 | W1-BIZ、W2-NOTIFY、W3-ENV、W10-BIZFIN | 注册表与 killGuard 等已改为实例/Runtime 字段；W10-BIZFIN 清掉 `biz/orders`、`biz/trader`、`control` 最后 5 个进程级互斥/池/表（`globals_allowlist.txt` 中这三个包不再有条目） |
| BIZ-7 | 已完成 | W3-ENV / refactor/w3-env | `rtenv.Env` + 各包窄 Deps，指针传递；`TestNoEnvMutationThroughValueCopies` 守护 |
| BIZ-8 | 已完成 | W10-BARPOLICY / refactor/w10-barpolicy | `BarPolicy`（`biz/trader/bar_policy.go`）：BeforeBar/粗周期回退/换月对账/过期/日志/并行度由 `NewTrader` 一次选定的 `backtestPolicy`/`livePolicy`/`plainPolicy` 承担；`feedClosedSeries`→`feedAccounts`→`runAccount` 只有一条流水线，串/并行只差调度（`fanOut`，失败取最小 key），回测永远串行且排序 |
| BIZ-9 | 已完成 | W4-EXEC + W8-BOUNDARY | `BanWallets`→`VenueBalances`；`account.MetricsOf` 为唯一的 AccountMetrics 映射；估值读取路径合并 |
| BIZ-10 | 已完成 | W5-TSORDER、W8-LONGFN | 远程命令改为命令表；`projectSnapshot`/`poll` 等已拆；全仓圈复杂度 ≤40 由 `TestComplexity` 守卫（例外登记在 `complexity_allowlist.txt`，上限只许下降） |
| BIZ-11 | 已完成 | W1-BIZ | 死代码与 legacy 开关已删 |
| BIZ-12 | 已完成 | W7-BIZPKG、W10-BIZFIN | 账户体检在 `preflight`；`live` 包已删除：外壳 `LiveShell`、cron 任务注册表、脚本信号接入并入 `runtime`（`live_shell.go`/`live_crons.go`/`script_signal*.go`），信号内核提升为 `script/signal` |
| BIZ-13 | 已完成 | W1-BIZ | 回测热路径分配与锁已清理 |

范围：`biz/`（非测试约 28k 行，82 个文件）、`live/`（含 `live/scriptsignal`，约 5.4k 行）。
评审口径按最新指示：不把历史包袱、兼容性、改动大小当约束，每条都给出理想终态。
硬约束：`DataSeries.Values map[string]any` 不变、banbot 内不写交易所专属逻辑、状态经显式 deps 传递；性能损失 ≤10%，最好有收益。
边界：`execution/` 和 `strat/` 由其他评审负责，这里只讲 biz 与它们交界的部分。

## 总体判断

（W11-TSORDER 后已解决）原先 biz 有三套订单管理器：`LocalOrderMgr`（回测撮合 + 账本，现 `SimBroker`）、`SharedOrderMgr`（已删除）、`TSOrderMgr`。现在只有 `SimBroker` 与唯一的 `TSOrderMgr`（committer 区分实盘/回放）。

三者都是 `strat.EnterReq/ExitReq` 到 `execution` 命令的翻译层，各自带有投影和检查点，业务逻辑重复。
`RuntimeDeps` 里的绑定形态判断 `HubOrderBridge/SharedExecution/SharedOrderBridge != nil` 散落在 14 处。
对具体管理器类型的断言（`.(*LocalOrderMgr)` 等）在 biz 非测试代码中有 16 处。
新增一种账户形态，就要改一遍这些散点。

---

## BIZ-1 订单管理器没有统一内核：Shared / Hub 两套投影与入单逻辑并行（P0，L）

证据：
- `biz/shared_order_mgr.go` 2377 行，其中 `projectSnapshot` 462 行、`exitOpenOrders` 308 行、`enterOrder` 172 行、`UpdateByDataSeries` 136 行。
- `biz/hub_*.go` 合计 4796 行：`poll` 367 行、`enterLocked` 226 行、`viewLocked` 145 行、`eventCostsLocked` 127 行。
- 两边各自实现了同一件事：把 execution 已提交事件流折叠为 facade 订单，包括手续费分摊、保护单/TP 阶梯、OCO 兄弟撤单。
- TP 阶梯的重复有明文：`ts_order_ladder.go:106` 写着 "resolve mirrors resolveSharedTPLadder"。
- `ts_order_ladder.go:144` 的 "exactly as sharedProtectionSpecsForOrder" 同样如此。
- 命令哈希共用的 `sharedHash` 定义在 `ts_order_mgr.go:951`，名字叫 shared，实现却放在 hub 文件里，说明边界已经混了。
- `biz/hub_order_legacy_import.go` 373 行，专门导入 SharedOrderMgr 的旧命令；`SharedOrderMgr` 的投影名叫 `legacy-projection`。

问题：同一语义有两份实现，修一个 bug 要改两处，两处行为只能靠测试对齐。
`projectSnapshot` 和 `poll` 是 400 行级别的超长函数，没法单测内部步骤。
两条路径还各有一套检查点格式和 journal，持久化也是双份。

理想终态：
- 只保留一个时序订单门面 `TSOrderMgr`，由一个 `Projection`（事件流到订单视图的折叠器）和一个 `Submitter` 接口（命令发往哪里）组成。
- 回测的共享账户、实盘内嵌 Hub、远端 Hub，只是 `execution.HubPort` 和 `Store` 的不同实现，由 execution 层提供，biz 里不再有三个管理器类型。
- 投影按步骤拆成纯函数：事件分页、lot 折叠、费用分摊、视图构建、回调派发。每个步骤可单测。
- 保护单/TP 阶梯的计划（`hubLotPlan` / `sharedProtectionSpecs`）下沉到 execution 或一个 biz 内部的 `ladder` 包，只存一份。
- 检查点格式统一为 Hub journal；Shared 的 `sharedTSCheckpoint` 并入。`hub_order_legacy_import.go` 随之删除。

收益：约 3k 到 4k 行重复代码消失；行为只有一份真相；新账户形态零改动 biz。
性能：回测热路径走 Local 路径，不受影响。共享账户回放路径原本每次命令都要 `mutate` 整个 checkpoint，统一后可改为增量应用，预期持平或更快。
风险/工作量：L。需要用 `bt_baseline` golden 和混合回放测试做回归；journal 格式变更意味着实盘需要一次性迁移或空仓切换。
优先级：P0。

---

## BIZ-2 `OrderMgr` 基类只服务回测，却背着实盘分支（P0，M）

证据：
- 基类 `OrderMgr`（`biz/odmgr.go`，1903 行）只被 `LocalOrderMgr` 内嵌，没有第二个使用者。
- 基类里有 `isLive()`/`isEnvReal()`/`exchangeFor()`/`ensureLatestPrice()`。命中位置：`odmgr.go:924,1104,1280,1299,1540`、`odmgr_local.go:127,672,853`。
- `LocalOrderMgr.UpdateByDataSeries` 开头 `if o.isEnvReal() || o.isLive() ... return nil`（`odmgr_local.go:127`），说明实盘早已不走它，这些分支是死代码或半死代码。
- `isBacktest()` 的判断散在 23 处（`odmgr.go`、`odmgr_local.go`、`odmgr_ledger.go`、`bar_gap.go`、`roll_close.go`、`backtest_*.go`）。每次都是 `o.runtimeCore != nil && o.runtimeCore.BackTestMode`。
- `LocalOrderMgr.EditOrder` 在 `odmgr.go:1172` 是空函数。
- `InitLocalOrderMgrWithRuntimeDeps`（`odmgr_local.go:44`）名字叫 Local，实际是三路工厂（先判断 Hub，再判断 Shared，最后才建 Local），而且被 `entry/mixed_factor_live.go:265`、`runtime/shared_legacy_live.go:127` 的实盘路径调用。

问题：
- 命名骗人，阅读者以为 Local 在实盘也有用。
- 回测热路径里每次下单还要过实盘判断。
- `OrderMgr` 的 `walletDeps RuntimeDeps` 是整份 deps 值拷贝，增加了隐式耦合。

理想终态（已实施，见 `doc/project/05_biz_orders_live.md`；撮合不与 `PaperAdapter` 统一，见 `match_decision.md`）：
- 删除基类，把 `LocalOrderMgr` 改名为 `SimBroker`，职责只有一个：回测/模拟撮合 + 账本接线。构造时就确定回测模式，没有 `isLive/isEnvReal` 分支。
- `IOrderMgr` 按能力拆为 `OrderSubmitter`、`BarProcessor`（含 `OnEnvEnd`）、`OrderCloser`（`ExitAndFill`/`CleanUp`）；`ExitAndFill` 被 Trader/roll 在三种管理器上调用，故留在公共接口，`RelayOrders` 进入回测专用的 `OrderRelayer`/`SimOrderMgr`。实施中发现：原基类还被 Hub/Shared/时序准入当作“入场准入门”使用（`allowOrderEnterWithCounts`、`accountLeverage`），这部分抽为 `entryGate`（`biz/entry_gate.go`），其实盘告警日志保留。
- 工厂按账户种类拆为 `InitSimOrderMgr`、`InitTSOrderMgr`、`InitSharedOrderMgr`，实盘调用方用 `InitBridgeOrderMgr`（有 Hub 桥用 Hub，否则共享账户；两者皆无则 panic，不再静默回落到本地回测管理器）。
- `exchangeFor` 取杠杆这类逻辑，改为在 `EnterReq` 入口前由 Account 层解析好杠杆再传入，SimBroker 内不碰交易所对象。

收益：热路径少约 20 处条件判断和一层方法间接；代码约减 300 行；命名与职责一致。
性能：预期正收益（去掉 per-call 的 `runtimeCore` 解引用和分支），在 `BenchmarkBacktestBaseline` 上估计 1% 到 3%。
风险/工作量：M；有 golden 基线保护。
优先级：P0。

---

## BIZ-3 账户形态判断与具体类型断言散落各处，缺少 `Account` 抽象（P0，M）

证据：
- 判断 `HubOrderBridge/SharedExecution/SharedOrderBridge != nil` 在 14 处：`account_metrics.go:28,31,506,508,674,727,729`、`ts_account_reader.go:70`、`ts_order_mgr.go:197,198`、`odmgr_local.go:45,49`、`live/tools.go:121,125`。
- 管理器类型断言 16 处：`trader.go:829,1010,1026`、`bar_gap.go:207`、`biz.go:176`、`determinism.go:226`、`backtest_lifecycle.go:23,38`、`remote_command_script.go:199`、`remote_command_approval.go:299`、`ts_account_reader.go:206` 等。
- `account_metrics.go` 把"读权益"做成 4 种形态的 if 链：Shared、Hub、HubAccountReader、Wallet。其中 `readRuntimeAccountMetrics(deps RuntimeDeps, ...)` 以值传递方式拷贝整个 `RuntimeDeps`（约 30 个字段）。
- `observeAccountsEquity` 每根 bar、每个账户都执行 `lookupHubAccountReader(*t.runtime)`：一次 struct 值拷贝加一次 `sync.Map.Load`。

问题：每新增一种账户形态（比如券商网关账户），要改 14 处判断；Trader 里对 `*LocalOrderMgr` 的断言是"回测专属钩子"泄漏到分发层。

理想终态：
- 定义 `type Account interface`，每个账户注册一个实例，包含：`Orders() IOrderMgr`、`Metrics() AccountMetrics`、`Hooks`（可选的 `BarObserver`、`EquityObserver`、`Settler`、`Closer`，用可选小接口实现）、`Kind`。
- `TradingState` 存 `map[string]*Account`（或在 bind 时冻结成切片），替代 `orderManagers` + `wallets` 两张表，以及全局 `sync.Map` 的 `hubAccountReaders/hubTSReaders/hubSettleManagers`（见 BIZ-6）。
- Trader 只调用 `account.OnBar(evt)` 之类的钩子，不再断言类型；账户的 metrics 读取走接口方法，不再 if 链。
- `RuntimeDeps` 用指针传递，不再值拷贝。

收益：新增账户形态是局部改动；Trader 分发更干净；每 bar 少掉 `RuntimeDeps` 值拷贝与 `sync.Map` 查找。
性能：预期正收益（见 BIZ-4 的账户预解析）。
风险/工作量：M。
优先级：P0。

---

## BIZ-4 Trader 逐 bar 分发：重复解析账户、重复持锁（P1，M）

证据：
- `trader.go:feedClosedSeries` 127 行，混合了：K 线空洞守卫、退市清扫、价格登记、连续合约移仓、到期保护、账户撮合、权益观察、延迟计算。
- 每根 bar、每个账户重复执行：`executionAccountConfigs`（map 查询）→ `cfg.NoTrade` 判断 → `t.accountName(account)`（读 `Core.EnvReal`）→ `t.orderManager(account)`（`registryMu.RLock` + map 查询）→ `t.openOrders(account)`（又一次 accountName + map）。
- 同一根 bar 在 `feedClosedSeries`、`feedClosedSeriesSerial`、`observeAccountsEquity`、`feedReferenceKline` 里各自展开一次 for-account 循环，每次都重复上述解析。
- `allOrderManagers()` 在每个连续合约 roll 的 bar 上复制整张 map（`trader.go:~830`，`OrderManagersSnapshot`）。
- `LocalOrderMgr.UpdateByDataSeries` 每次有挂单时新建 `curMap := make(map[int64]bool)`（`odmgr_local.go:~140`），并且按 `-od.ID` 当第二个键，是一个临时 map 做集合用。

问题：回测吞吐关键路径上，N 账户 × 多次重复解析；超长函数不利于验证性能不变量。

理想终态：
- Trader 在 bind 或账户集合变化时，生成不可变的 `[]accountRun`：`{name, cfg, mgr, openOds, lock, wallet, hooks}`，用 atomic 指针替换（版本号变化才重建）。每根 bar 只遍历这个切片，零 map 查询、零 RLock。
- `feedClosedSeries` 拆为阶段流水线：`preBar`（gap/delist/price）、`rolls`、`match`（按账户）、`strategy`（派发）、`post`（权益）。每个阶段是命名方法，便于 benchmark 单测。
- `curMap` 改为按 `evt.Sid` 对订单做一次扫描，用切片判重（订单数通常 <32）或复用 `sync.Pool` / 实例级的缓冲 map（clear 后复用）。
- `allOrderManagers()` 在 roll 路径上直接用 `[]accountRun`，不复制 map。

收益：回测每 bar 的账户相关开销显著下降，预期 `BenchmarkBacktestBaseline` 与 `BenchmarkSessionMarketDaily` 有 3% 到 8% 提升（需实测）；多账户场景收益更大。
性能：正收益。
风险/工作量：M；需注意账户在运行中动态加入（实盘）时的重建时机。
优先级：P1。

---

## BIZ-5 `biz` 承担了不属于它的职责：工具、审批、审计、gRPC 数据服务（P1，M）

证据：
- `biz/tools.go` 1575 行，是离线工具：zip K 线导入（`loadZipSeriesWithRuntimeDeps` 210 行）、一致性检查（`TestKLineConsistencyWithRuntimeDeps` 206 行，名字叫 Test 却在非测试文件里）、相关性（`calcCorrelation` 168 行）、历史回放（`runHistSeries` 127 行）、订单缓存。
- 远程命令一族 `remote_command*.go`、`remote_audit.go`、`script_preauth.go`、`killswitch_guard.go` 合计约 2964 行，是控制面/治理层，与订单管理器没有依赖方向上的必然关系。
- `biz/data_server.go` 285 行（gRPC FeaFeeder，端口 `:6789`，收发上限 100MB 硬编码）、`aifea.pb.go`/`aifea_grpc.pb.go` 约 600 行生成代码，属于数据服务。
- `biz/telegram_order_manager.go`、`dashboard_events.go`、`equity_curve.go`、`account_metrics.go`（738 行）是展示/观测层。
- `live/tools.go` 141 行又做了一层平仓封装，转调 `biz.RemoteCommandService`。

问题：`biz` 成了 82 个文件的大杂烩，编译单元大；高频改动（工具、审批）会触发订单核心包重编；依赖方向不清。

理想终态（包拆分）：
- `biz/trader`（Trader、派生序列、分发）、`biz/orders`（SimBroker、TSOrderMgr、账本接线）、`biz/ledger`（AccountLedger、BanWallets 视图）、`biz/rolls`（连续合约）。
- `control/`（remote_command、approval、audit、preauth、killswitch），只依赖 `orders` 的接口。
- `tools/dataio`（tools.go 离线工具，改成 CLI 子命令入口，不进运行时包）。
- `data/feaserver`（gRPC 特征服务），配置项化端口和消息上限。
- `live/tools.go` 并入 `control`，`live` 只留进程外壳。

收益：依赖方向清晰；增量编译更快；运行时二进制可通过 build tag 排除离线工具。
性能：无运行时影响。
风险/工作量：M（机械搬迁为主，注意 `doc/project` 同步）。
优先级：P1。

---

## BIZ-6 进程级全局注册表与"以 runtime 指针为键的 sync.Map"（P1，S-M）

证据（违反"状态经显式 deps、无进程全局回退"的约定，且存在泄漏风险）：
- `ts_account_reader.go:42 hubAccountReaders sync.Map // *TradingState`、`:162 hubTSReaders`。
- `ts_settle.go:182 hubSettleManagers sync.Map // *TradingState`。
- `remote_command_script.go:111 scriptControllers sync.Map // *core.State`。
- `dashboard_events.go:46 dashboardSubscriptions sync.Map`。
- `remote_audit.go:77 remoteAuditWriters`。
- `killswitch_guard.go:40 killGuard`（全局单例）与 `killswitch_guard.go:51 approvalNotifier`（全局原子指针）。
- `script_preauth.go:176 scriptPreAuthDefault`（"process default"）。
- `data_server.go:21 featureGenerators`（全局 map + 锁）。
- `determinism.go:35 singleAccountSeqs sync.Map`：缓存迭代器，仅为避免分配。

问题：与文档承诺的"没有包级订单管理器、钱包或任务注册表"不一致；同一进程内多 runtime（opt 并行回测）时靠指针键隔离，runtime 销毁后条目不会自动清理（需要 release 函数配合，调用方遗漏即泄漏）；测试要清理全局。

理想终态：
- 这些全部变成 `RuntimeDeps`（或 BIZ-3 的 `Account`）上的显式字段：`Account.Reader`、`Account.SettleHealth`、`Deps.ScriptController`、`Deps.Dashboard`（事件总线）、`Deps.Audit`、`Deps.KillGuard`、`Deps.PreAuth`、`Deps.Notifier`、`Deps.FeatureGenerators`。
- 生命周期随 runtime 的 `Close`，不需要 release 函数。
- `singleAccountSeqs` 随 BIZ-4 的 `[]accountRun` 一并消失。

收益：消除隐式全局依赖和泄漏面；runtime 隔离是结构性的。
性能：`sync.Map.Load` 从每 bar 热路径移除，轻微正收益。
风险/工作量：S-M，逐个替换。
优先级：P1。

---

## BIZ-7 `RuntimeDeps` 是大型可变袋子，并被值拷贝（P1，M）

证据：
- `trader.go:48` `RuntimeDeps` 约 25 个字段，含 3 个互斥的"账户形态指针"（`HubOrderBridge`/`SharedExecution`/`SharedOrderBridge`）和运行态对象。
- 以 `deps RuntimeDeps`（值）传参的函数在 biz 内 22 个文件、约 50 处，包括 per-bar 路径 `readRuntimeAccountMetrics(*t.runtime, ...)`、`lookupHubAccountReader(*t.runtime)`、`OrderMgr.walletDeps RuntimeDeps`（`odmgr.go:87`，结构体内嵌一整份副本）。
- 构造函数名里到处是 `WithRuntimeDeps`/`WithState`（每个入口都有这个后缀），表明上一次重构留下了命名噪音。
- 另有 `runtimeDepsBindMu` 全局锁（`trader.go:43`）用于 bind 的事务性。

问题：值拷贝意味着副本可能与原对象不一致（可变字段，比如 `Accounts` map、`DefaultAccount`）；3 个互斥指针靠约定保证只有一个非空；包含 Config/Core/Clock 等不同变化频率的状态。

理想终态：
- `RuntimeDeps` 拆为不可变的 `Env`（Core/Clock/Config/Symbols/Markets）和可变的各个子系统句柄（`Orders`、`Strategies`、`Trading`），整体用 `*Runtime` 指针传递。
- 账户形态不再是 deps 的字段，而是 BIZ-3 里每个 `Account` 的 `Kind`；互斥关系由类型保证。
- 去掉 `WithRuntimeDeps`/`WithState` 后缀，构造函数变成 `Runtime` 的方法。
- `OrderMgr.walletDeps` 改为持有 `*Runtime`，或只持有它真正使用的几个接口。

收益：消除值拷贝与隐含不一致；API 面更短；互斥状态由类型系统保证。
性能：正收益（热路径不再拷贝）。
风险/工作量：M（机械但面广）。
优先级：P1。

---

## BIZ-8 回测与实盘的分叉点：用运行时标志判断，而不是策略对象（P1，M）

证据：
- Trader 中 `backtestMode()`/`liveMode()`/`parallelOnBar()` 分支遍布 `feedClosedSeries`、`feedClosedSeriesSerial`、`onAccountDataSeriesJob`，例如 `trader.go:~820`（`!t.backtestMode() && exs.Combined && FirstRollCheck`）、`:~855`（liveMode 才算 `barExpired`）、`:957`（`t.liveMode()` 才生成 `accOdArr` 日志）。
- 并行/串行两条分发路径 `feedClosedSeriesParallel`（`:1048`）和 `feedClosedSeriesSerial`（`:947`）、`onAccountDataSeriesParallel`（117 行）与 `Serial` 平行实现。
- 移仓：`roll_state.go` 的 `rollBook` 已经是共享状态机，`localRoll`/`liveRoll` 实现 `rollExec` 接口，并有测试 `TestRollBacktestAndLiveProduceTheSameEventsAndPositions` 证明两路一致。这是正确做法，值得推广。

问题：移仓是"一个核心 + 两个执行器"的好例子，但 Trader 的其余分叉仍是 if 链。

理想终态：
- 把 Trader 的运行模式差异抽成 `BarPolicy` 接口：`BeforeBar`（gap/delist 仅回测）、`Delay`（barExpired 仅实盘）、`Parallelism`（串行/并行）、`Logging`。
- `Trader.feedClosedSeries` 只写一遍流水线，模式差异由 policy 注入；并行与串行共享同一个 `runAccount(account, ...)`，只是调度器不同（`for` vs `errgroup`）。
- 其他适合"共享内核 + 执行器"的地方：BIZ-1 的投影，`SimBroker` 与 `TSOrderMgr` 的准入（`admitTimeSeriesEntry` 已经共享，见 `ts_admission.go`）。

收益：消除重复分发代码；每个策略对象可单独测试。
性能：接口调用在 per-bar 层面（非 per-order），开销可忽略；去掉重复判断后持平或略好。
风险/工作量：M。
优先级：P1。

---

## BIZ-9 `AccountLedger` / `BanWallets` / `account_metrics` 的三层账户视图重叠（P2，M）

证据：
- `ledger.go` 1395 行、`wallet.go` 906 行、`account_metrics.go` 738 行、`account_view.go`、`ts_account_reader.go` 218 行，各自提供某种"账户权益/可用/敞口"读取。
- `BanWallets` 是 ledger 的只读视图（文档承认），同时对真实账户读场所余额快照，一个类型两种语义。
- `account_metrics.go` 里 `snapshotToAccountMetrics` 138 行把多种来源转成 `strat.AccountMetrics`。

问题：同一个概念（账户估值）有 `Ledger.Value`、`Wallet.accountMetrics`、`readHubAccountMetrics`、`readSharedAccountMetrics`、`HubAccountReader.read` 五条读取路径。

理想终态：`AccountValuation` 接口只有一个：`Snapshot() AccountMetrics`，由 BIZ-3 的 `Account` 暴露；`BanWallets` 退化为"真实账户的余额缓存"，名字改为 `VenueBalances`，与模拟 ledger 分开类型。`strat.AccountMetrics` 的转换集中在 execution 的 `AccountSnapshot` 一处。

收益：减少约 600 到 800 行转换代码；语义清楚。
性能：中性。
风险/工作量：M。
优先级：P2。

---

## BIZ-10 超长函数与可测性（P2，S-M，随 BIZ-1/2 顺带）

证据（biz 非测试，行数）：`projectSnapshot` 462、`poll` 367、`exitOpenOrders`（Shared）308、`enterLocked`（Hub）226、`fillPendingOrdersPass` 200、`enterOrder`（OrderMgr）193、`tryFillTriggers` 188、`ExitOpenOrders`（OrderMgr）170、`remote_command.run` 159、`NewTSOrderMgr` 150。

问题：这些函数混合了校验、准入、命令构造、持久化和通知，难单测。

理想终态：入单拆为 `validate → admit → size → build command → submit → record`；撮合拆为 `match → fill → book → notify`。每步纯函数或小方法；`remote_command.run` 改为命令表（命令名到处理器的注册表）。

收益：覆盖率和可维护性；review 成本下降。
性能：中性。
风险/工作量：S-M。
优先级：P2。

---

## BIZ-11 死代码与命名噪音（P2，S）

证据：
- `biz/time_series_projection.go`（173 行，`TimeSeriesProjectionConsumer`）在非测试代码中没有调用，只有 `time_series_projection_test.go` 使用。
- `LocalOrderMgr.EditOrder` 空函数（`odmgr.go:1172`）。
- `ledger_option_bond.go:123 var _ = banexg.AssetBond` 仅为保留导入。
- "legacy" 在 biz 非测试文件中出现 149 次（`hub_order_legacy_import.go`、`legacy-projection`、`legacyIntrabar`、`legacyApproxFunding` 等），多数是已不再需要兼容的开关。
- `Trader.FeedSeries` 只是 `FeedDataSeries` 的别名（`trader.go:667`）。
- `shared_account.go` 是 `execution.SharedAccount` 的别名转发文件。

理想终态：删除上述死代码；"legacy" 开关要么升格为正式配置、要么删除；别名文件去掉，调用方直接引用 execution 类型。

收益：约 600 行以上；减少误导。
性能：无。
风险/工作量：S。
优先级：P2。

---

## BIZ-12 `live/` 包定位：外壳过薄，建议并入运行时装配（P2，S）

证据：
- `live/crypto_trader.go`（260 行，"execution 机器人借用的外壳"）、`execution_crons.go`（100 行）、`runtime_cron.go`（312 行）、`account_check.go`（414 行）、`tools.go`（141 行）、`script_signal*.go`（约 770 行）。
- 文档自述："不再有行情循环、订单管理器注册与账户同步"，名字 `CryptoTrader` 也与"不含交易所专属逻辑"的目标不符。
- `live/scriptsignal` 734 + 164 + 169 + 137 + 100 + 51 行，内核只依赖 `script` 契约、`com`、`core`，边界干净，这是好设计。

理想终态：
- `CryptoTrader` 改名为 `LiveShell`（或并入 runtime 装配层），去掉 crypto 字样。
- cron 任务统一成"任务注册表"（`runtime_cron.go` 与 `execution_crons.go` 合并），`account_check.go` 属于启动前检查，可并入 execution 或 `preflight` 包。
- `live/scriptsignal` 保持不动（可提升到 `script/signal`）。

收益：目录更少、命名更准。
性能：无。
风险/工作量：S。
优先级：P2。

---

## BIZ-13 性能微项：回测热路径上的分配与锁（P2，S）

证据：
- `LocalOrderMgr.ProcessOrders` 回测下每次 `simMu.Lock()`（`odmgr_local.go:105`）；串行回测里这把锁没有竞争，但仍有 lock/unlock 成本，且 `defer`。
- `feedClosedSeriesSerial` 在 live 路径用 `fmt.Sprintf` 构造 `accOdArr` 日志，已被 `liveMode()` 保护，OK。
- `observeAccountsEquity` 用 `sync.Pool` 取 `[]*InOutOrder` 快照（已优化过，见 `account_metrics.go:72`），说明团队已有热点意识；剩余未优化点主要是 BIZ-4 所述的解析重复。
- `executionStratJobs(jobs, t.runtime)`（每 bar 每账户）需要确认回测下是否仍排序分配（`determinism.go` 有缓存 `cachedOpenOrders`，已处理）。

理想终态：`simMu` 只在并行 on-bar 模式下启用（构造时选择 `noopLocker`/`sync.Mutex`，通过 BIZ-2 的构造期确定）；其他项合入 BIZ-4。

收益：小（<1%），但零风险。
优先级：P2。

---

## 不建议改动

- `rollBook` + `rollExec`（`roll_state.go`，`localRoll`/`liveRoll`/`hubRollStore`）：已经是"共享状态机 + 可替换执行器"，并且有回测/实盘一致性测试，是其他重构的范本，不要动。
- `determinism.go` 的稳定遍历和 `cachedOpenOrders` 增量补丁：服务 golden 基线，已是热点优化成果。
- `DataSeries.Values map[string]any`：不引入 typed OHLCV 快速路径（硬约束）；Trader 现有路径已遵守。
- `ts_admission.go` 的 `admitTimeSeriesEntry`：Shared/Hub 已共用，保持（BIZ-1 里作为内核的一部分保留）。
- `live/scriptsignal` 内核：边界干净，只依赖小接口。
- `ts_order_lock_unix.go`/`_windows.go`、写者租约 fencing 和 journal 的 QuestDB 可见性处理：与 AGENTS.md 的 WAL 规则相关，重构时只能整体搬迁，不能顺手改语义。
- `aifea*.pb.go` 生成文件：不手改，只在 BIZ-5 里整体迁移位置。

## 建议执行顺序

1. BIZ-11（清死代码，几乎无风险）和 BIZ-6（去全局），先降噪。
2. BIZ-2（拆基类）+ BIZ-3（Account 抽象）+ BIZ-7（Runtime 指针化）+ BIZ-4（账户预解析）一起做，每步用 `TestBacktestBaselineGolden` 和 `BenchmarkBacktestBaseline`/`BenchmarkSessionMarketDaily` 卡性能。
3. BIZ-1（统一 TS 订单内核）是最大块，放在 2 之后，需要 journal 迁移方案。
4. BIZ-5（包拆分）、BIZ-8、BIZ-9、BIZ-10、BIZ-12、BIZ-13 随后。
