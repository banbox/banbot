# 业务核心模块：biz / 订单管理 / 钱包 / 共享账户 / live

> 描述当前源码的实现，行号仅作定位参考。
> 规约参考：`AGENTS.md`（banexg 统一交易所差异；`DataSeries.Values` 不得收窄；QuestDB WAL 写后读需等待可见性）。
> 多市场与账户路由见本章 §5a；运行时所有权（`Process -> Runtime`）见 [04](04_strategy_runtime.md) 与 [01](01_foundation.md)；执行侧账本、owner 与 Hub 见 [06](06_execution.md)。

## 定位与职责

- **业务层按依赖方向拆成编译器强制的包**（`internal/archtest/layers_test.go` 的 `bizDirection`，由 `TestLayerRules` 经 `bizUpward` 判定）：`biz/dashboard` < `biz/account` < `biz`（共享运行时状态）< `biz/control` | `biz/dataio` < `biz/rolls` < `biz/orders` < `biz/trader`。包只能导入排在自己之前的包；同级的 `biz/control` 与 `biz/dataio` 互不导入，`biz/control` 与 `biz/orders` 双向互不导入。业务层对 execution 只导入 `execution/account`、`execution/ledger`、`execution/dnum` 与回测撮合核 `execution/sim`（`TestBizDoesNotImportExecutionInternals` 禁止 `execution/store|hub|venue`），不导入 `notify/channel`（`sidewaysForbidden`）。
  - `biz/dashboard`：按运行时和账户分发只读的订单/余额变动流（`Hub`/`Stream`/`Change`），不依赖其他业务包。
  - `biz/account`：账户的记账与估值层——`AccountLedger`（模拟账户账本，每账户一个 `ledger.Book`）、`VenueBalances` 读视图、`Account`（订单管理器 + 钱包 + 估值来源 + 可选钩子）、订单管理器契约 `IOrderMgr` 与审批证据类型；只依赖 `biz/dashboard`，不认识 `RuntimeDeps`（钱包经 `WalletEnv` 取运行时句柄，账户经 `OpenOrderSource`/`AccountValuation` 取未平订单与权益来源）。
  - `biz`（根包，共享运行时状态）：`RuntimeDeps`、`TradingState`（按账户的管理器/钱包注册表与泛型服务槽 `SlotOf[T]`）、`ExecBinding` 与 Hub/Shared 桥配置、`Forker`、`NotificationTester`、批量平单 `CloseAccOrders`；不包含任何订单管理器或策略分发。
  - `biz/control`：控制面——远程命令、审批、审计、脚本预授权、熔断守卫、Telegram 订单管理器、CLI 平仓 `CloseOrders`；只依赖 `biz` 与 `biz/account` 的接口，不导入 `biz/orders`。
  - `biz/rolls`：连续合约换月状态机（`RollBook` 与 `RollExec`/`rollStore` 接口、`LiveRoll`、对账与状态查询），不依赖具体订单管理器。
  - `biz/orders`：订单管理器与订单内核——`SimBroker`（回测/模拟）、`TSOrderMgr`（唯一的时序订单管理器）、时序投影/阶梯止盈/准入（`ts_*`、`EntryGate`）、意图桥、检查点与接管、回测确定性辅助、回测换月旧腿 `localRoll`。
  - `biz/trader`：`Trader`（K 线/数据系列分发、派生序列、批量回调、每 bar 账户快照 `accountRunSet`、估值来源选择）、任务刷新与批量任务、权益曲线、回测订单生命周期采集；依赖以上全部。
  - 离线工具与 gRPC 服务不在运行时包内：`biz/dataio`（K 线导入导出、清理、聚合、相关性、历史回放、交易所订单缓存）、`data/feaserver`（gRPC 特征服务，监听地址与消息上限可配置）、`entry/datadir`（数据目录初始化与嵌入的默认配置/文案）、`entry/preflight`（实盘启动前账户体检）。
- **biz**（上述包合称）：交易执行核心。包括 `Trader`、订单管理器（本地回测 `SimBroker`；实盘/dry_run/混合因子+时序回放的 `TSOrderMgr`，内嵌或 Hub 远端，混合回放经进程内 `ReplayHub` + 同步 committer；实盘与 dry_run 一律经 execution 模块）、模拟账户账本 `AccountLedger`（每账户一个 `ledger.Book`，回测记账的唯一入口，见「9. 账本与钱包视图」）与只读钱包视图 `VenueBalances`、共享账户检查点/接管/迁移、连续合约移仓与到期保护（`biz/rolls`、`biz/orders/roll_close.go`）、远程命令（web/telegram/cli/mcp/script 平仓、入场、任务控制与交易开关）、审计、时序命令桥与投影、回测确定性辅助。
- **runtime 中的 live 部分**：execution 机器人借用的外壳 `LiveShell`（仪表盘 API、scheduler、关停相位，`runtime/live_shell.go`）、运行时定时任务与 execution 机器人任务注册表（`runtime/live_crons.go`）、脚本信号接入（`runtime/script_signal*.go`；内核在 `script/signal/`）。启动前账户体检在 `entry/preflight`，平仓工具在 `biz/control`。外壳不含行情循环、订单管理器注册与账户同步。
- 边界原则：biz 只有一条显式路径，状态经 `biz.RuntimeDeps`（`Core`、`Clock`、`Market`、`Strategies`、`Orders`、`Trading`、`Config`、`Symbols`、`Exchange`、`Notifications` 等）传入；没有包级订单管理器、钱包或任务注册表，缺依赖时返回错误或中性值。运行时服务（Hub 读取器、结算管理器、仪表盘流、脚本控制器、审计写入器、脚本预授权守卫）挂在 `TradingState` 上随运行时释放：由拥有该服务的包经 `biz.SlotOf[T](trading)` 取槽（`orders` 的 Hub 账户读取器与结算管理器、`biz/control` 的脚本控制器/审计写入器/预授权守卫），`TradingState` 本身不引用上层类型，`Reset` 清空全部槽；每 bar 账户快照由 `trader` 经 `TradingState.Snapshot/SetSnapshot` 缓存。通知经 `RuntimeDeps.Notifications`（`notify.Notifier` 端口，biz 不导入 `notify/channel`）注入；脚本预授权守卫经 `control.ScriptPreAuthOf(trading)` / `control.BindScriptPreAuth` 存取。熔断开关 `core.KillSwitch` 属于进程根（见「真实账户审批与熔断」），经 `rtenv.Env.Kill` 到达 biz；订阅它的 `EnableKillSwitchPersistence` 守卫与 `ScriptPreAuthGuard` 是实例，`KillSwitch.Subscribe` 无退订，停止后守卫变为惰性。
- 跨包可实现的钩子必须是导出方法：管理器的可选能力（`account.BarObserver`、`KindedMgr`、`OrderObservable`、`PositionCloser`、`OrderStamper`、`ApprovalEvidencer`、`ApprovedCloser`、`IdentityExiter`）由 `account.NewAccountOf` 在构造时一次解出，Trader 与远程命令只调接口，不断言具体管理器类型。

## 目录/文件地图

下表按包列出非测试文件；测试与被测代码同包，共用夹具的集成测试（`bt_baseline_test.go`、`live_fake_venue*_test.go`、`scenario_*_test.go`、钱包与订单管理器测试等）位于 `biz/trader`，因为它们需要同时构造 `SimBroker`、钱包与 `Trader`。

### biz/dashboard/

| 文件 | 作用 |
|---|---|
| `biz/dashboard/dashboard_events.go` | 按运行时和账户分发只读的订单与余额变动通知（`Hub.Subscribe`、`Hub.StreamFor`、`Stream.Publish`），供实盘 Web 订阅；`TradingState.SubscribeDashboardChanges(account, orders, balance)` 是其入口，变动流存于 `TradingState.dashboard` |

### biz/account/

| 文件 | 作用 |
|---|---|
| `biz/account/account.go` | `Account`（名称、`Kind` = `AccountSim/Shared/Hub`、订单管理器、`*VenueBalances`、`Metrics()`）与管理器的可选能力接口（见上）；`NewAccountOf` 在构造时解出钩子，估值来源 `AccountValuation` 与未平订单来源 `OpenOrderSource` 由上层注入 |
| `biz/account/order_mgr.go` | 能力接口 `OrderSubmitter`（入单/出单）、`BarProcessor`（`ProcessOrders`/`UpdateByDataSeries`/`OnEnvEnd`）、`OrderCloser`（`ExitAndFill`/`CleanUp`），三者合成 `IOrderMgr`；`OrderRelayer`（`RelayOrders`）与 `SimOrderMgr`（`IOrderMgr`+`OrderRelayer`）为回测专用 |
| `biz/account/approval.go` | `RemoteApprovalEvidence`：Hub journal 为一次审批给出的证据（命令 ID、订单 ID、状态） |
| `biz/account/wallet.go` | `VenueBalances`：账户余额的**只读视图**与真实账户的场所余额缓存（`AccountLedger` 是独立类型，共享/Hub 账户不在此估值，见 `Account.Metrics`）。模拟账户（回测/dry_run 的 `SimBroker`）读 `AccountLedger`（`ledger.Book`）；真实账户读场所余额快照（`UpdateWalletByBalances`）。`ItemWallet` 是每币种快照（`Available`/`Pendings`/`Frozens`/`UnrealizedPOL`/`Withdraw`，场所快照另有 `Reported`/`VenueTotal`），不承担记账；估值、可用、净值、提款全部来自账本与 FX 提供者 |
| `biz/account/ledger.go` | `AccountLedger`：每个模拟账户一个内存 `ledger.Book`（品种账本 id = 十进制 sid），懒注册品种、准入/定量（`CheckEntry`/`CheckExit`）、成交（`FillEntry`/`FillExit`/`BookFact`）、事件（`ObserveBar`/`ObserveFunding`/`SettleFundingTo`/`ObserveAdjEvent`/`Advance`，委托 `ledger.SettleEmitter`）、估值（`Value`/`FreeFunds`/`Balances`/`Exposure`）、强平判定（`LiquidationDue`）；`ledgerFX` 汇率提供者 |
| `biz/account/account_view.go` | `AccountLedger.AccountView`/`VenueBalances.AccountView`：模拟账本的每币种现金（含按各持仓杠杆的保证金）与每品种持仓视图（`ledger.AccountView`，今/昨/可卖与 `Exposure` 同源） |
| `biz/account/ledger_option_bond.go` | `AccountLedger` 的债券与期权条款：`SetBondInfo`（债券条款来源，默认在 `Bind` 传入的运行时 ctx 下读 `bond_info` 序列，未同步或未绑定 ctx 则拒绝）、`bondTerms`、`optionTerms`（期权标的须在品种目录内，缺行权价/类型/到期报错）、应计利息与交收日换算。回测账本使用；实盘/dry_run 的 `Store` 账户支持单腿期权与债券（`execution/store/store_optbond.go`，见 `06_execution.md`「债券与期权账本」） |
| `biz/account/ledger_inst.go` / `ledger_exposure.go` | 账本品种注册项 `LedgerInst`（原始价换算）与 `AccountLedger.StratExposure`（策略可见敞口） |
| `biz/account/account_metrics.go` | 钱包权益读取：`Account.walletMetrics`、`VenueBalances.AccountMetrics/MetricsWith`、未平订单快照 `SnapshotOpenOrdersSlice` 与增量浮盈缓存 `IdOrderCache` |
| `biz/account/wallet_shortage.go` | 资金不足事件日志 |

`VenueBalances` 经 `Bind(WalletEnv)` 取运行时句柄（目录、市场、时钟、价格、配置、账户簿、仪表盘 hub）；`biz.BindWalletOf(w, deps)` 由运行时构造该环境。

### biz/（根包：共享运行时状态）

| 文件 | 作用 |
|---|---|
| `biz/deps.go` | `RuntimeDeps` 定义（内嵌共享的 `*rtenv.Env`，加 `Data`、`Market`、`Batch`、`Strategies`、`Orders`、`Trading`、`Accounts`、`Catalog`、`Callbacks`、`Notifications`、`DefaultAccount`、`Forker` 等）及其只读访问器；`ValidateTraderRuntimeDeps`/`RequireRuntimeDeps`/`ValidateRuntimeStateBindings` |
| `biz/deps_accounts.go` | `RuntimeDeps` 的账户辅助：`AccountsRenamed`/`AccountKey`（模拟运行时把全部执行账户映射到默认账户）、`OpenOrdersOf`（钱包估值的未平订单来源）、`BaseConv`（报表按账户基础币种折算：固定 `fx_rates`、已存 FX 序列、钱包汇率，缺汇率为不可用） |
| `biz/runtime_deps.go` | `RuntimeDeps.DataDeps()`（返回 Runtime 绑定的 `Data`）、按品种/符号取市场的辅助 |
| `biz/runtime_logger.go` | RuntimeDeps 的 logger 取值 |
| `biz/runtime_state.go` | `TradingState`：按账户注册 OrderManager / Wallet（`SetOrderManager`/`OrderManager`/`Wallet`/`LookupWallet`/快照）与仪表盘 hub；`Reset` 释放注册表与全部服务槽，没有以运行时指针为键的包级 `sync.Map` |
| `biz/runtime_slots.go` | `Slot[T]`/`SlotOf[T](state)`：按服务类型取运行时服务槽（Hub 读取器、结算管理器、脚本控制器、审计写入器、预授权守卫由各自的包存取）；`Snapshot/SetSnapshot/Version` 是 trader 的每 bar 账户快照缓存与版本 |
| `biz/exec_binding.go` | `ExecBinding`：runtime 交给 biz 的执行组合（`HubOrderBridge`/`SharedExecution`/`SharedOrderBridge` 三个字段由 `LocalExec`/`SharedExec`/`HubExec` 构造函数保证合法组合，字段经 `RuntimeDeps` 提升可读）；`ExecKind()`（`ExecLocal/Shared/Hub`）、`ExecBridge()`、`OwnerAccount()` |
| `biz/hub_bridge.go` / `biz/shared_bridge.go` | `HubOrderBridgeConfig`、`SharedOrderBridgeConfig`/`SharedStrategyBinding` 及其 `Validate`（纯数据，`ExecBinding` 的字段类型） |
| `biz/order_registry.go` | 按 `TradingState` 查询管理器的 `GetOdMgr`/`GetAllOdMgr`、`CleanUpOdMgr` |
| `biz/close_orders.go` | 批量平单 `CloseAccOrders`（`close_on_stuck`、CLI 平仓共用） |
| `biz/init_wallets.go` | `InitFakeWallets`：按 `wallet_amounts` 初始化模拟账户 |
| `biz/ledger_binding.go` | `DashboardLedger`（`RuntimeDeps.DashboardLedger`）：仪表盘读取的执行账本绑定——借用的共享账户、Hub 账户或因子-only Hub 读取器（`HubReaderBinding`，由 `orders.HubAccountReader` 绑定时发布到 `TradingState` 槽），以及 `ExecutionBacked`/`RemoteLedger`/`LedgerBridge` 能力查询，handler 不自行检查 `SharedExecution`/`HubOrderBridge` |
| `biz/fork.go` / `biz/notification_tester.go` | `Forker`/`ForkSpec`（派生独立运行时的端口）与设置页通知测试端口 `NotificationTester` |

### biz/control/

| 文件 | 作用 |
|---|---|
| `biz/control/remote_position_mode.go` | `RemoteActionSetPositionMode`：交易所账户持仓模式的显式切换（执行体由调用方给出，经 `SharedAccountBorrow.SwitchPositionMode` 在账户 owner 内运行；审计字段 `position_mode`/`position_mode_before`），见「持仓模式」 |
| `biz/control/remote_command.go` | `RemoteCommandService`：`run` = 校验 `validateCommand` → 准入 `admit`（幂等/限频）→ 审批 → 执行 → 记录 `record`；动作表 `newRemoteActionTable`（`internal/registry`，动作名 → `remoteAction{run, digest}`）；平仓与交易开关 |
| `biz/control/remote_command_script.go` | 脚本动作：`script_activate/disable/rollback`（控制信号运行器）与 `script_enter/exit/set_stop`（脚本与规则的交易意图）；`RemoteScriptController` 接口、`BindScriptController`、账户模式与交易闸门 |
| `biz/control/rule_controller.go` | 站点托管规则的 `RuleController` 接口与 `BindRuleController`/`RuleControllerOf` |
| `biz/control/remote_command_approval.go` | MCP 写入审批的派发：`DispatchApprovedMCP`、`checkMCPBoundary`、审批平仓与审批入场暂停（见「MCP 写入审批」） |
| `biz/control/remote_command_enter.go` | `force_enter`（`runForceEnter`）与账户入场暂停 `set_entry_pause`（`runEntryPause`、`EntryPauseUntil`） |
| `biz/control/remote_command_job.go` | 策略任务控制：`RemoteJobID`/`RemoteJobControl`、`set_job_params`、`set_job_enabled`（`runJobControl`、`JobControls`） |
| `biz/control/remote_audit.go` | 远程命令审计：`RemoteAuditRecord`、异步写入队列与 JSONL 文件、按账户查询；`RecordControlEvent` 记控制面事件（急停、订单停机复位、开仓开关、脚本预授权），来源取请求实际出处（网页 `web`、Agent 工具 `mcp`、运行时自行触发 `system`）；`RecordAdvicePush` 记推送的姿态（`advice` 字段） |
| `biz/control/script_preauth.go` | 脚本预授权守卫 `ScriptPreAuthGuard`：规则存储、全局闸门、意图预留（`CheckIntent`/`ScriptReservation`）、随熔断闩锁；`ScriptPreAuthOf`/`BindScriptPreAuth` 存取运行时的守卫 |
| `biz/control/killswitch_guard.go` | 熔断守卫：`CheckKillSwitch(k, source)`、`EnableKillSwitchPersistence(k, dataDir, notifier)`、`NotifyApproval` |
| `biz/control/remote_notification_test_action.go` | 设置页通知测试动作 |
| `biz/control/telegram_order_manager.go` | 实现 `notify.OrderManagerInterface`，Telegram 命令转 `RemoteCommandService`；实盘订单列表先 `RefreshLatestPriceAt`，只用 `PriceExpireMS` 内的价格算浮盈，没有则不显示盈亏；`NewRuntimeWalletInfoProvider` 提供钱包端口；`runtime.newNotificationSession` 把二者装入 `channel.Session` |
| `biz/control/trade_close.go` | CLI/运维平仓 `CloseOrders` 经 `RemoteCommandService` 执行；只接受已绑定 execution 账户（内嵌 `SharedExecution` 或 Hub 桥）的 runtime，否则报 `closing orders requires a bound execution account`；经账户管理器的 `ExitOrder` 平仓（`account.IdentityExiter`：Hub/Shared），不触碰交易所原始持仓 |

审批对管理器的访问只经 `account` 的接口：`ApprovedCloser`（`SimBroker` 冻结并提交已批准的整笔平仓）、`IdentityExiter`（Hub/Shared 以订单身份副本提交）、`ApprovalEvidencer`（Hub journal 证据）。

### biz/rolls/

| 文件 | 作用 |
|---|---|
| `biz/rolls/roll.go` | `RollPositions`（移仓处理器）、`RollBookOf`、`PlaceRollEntries` |
| `biz/rolls/roll_state.go` | `RollBook` 驱动与 `RollLeg` 记录（`pending_close` → `closed_pending_open` → `done`/`failed`，`Phase()`）、`RollExec`/`rollStore` 接口、内存存储 `MemRollStore` |
| `biz/rolls/roll_live.go` | 实盘执行器 `LiveRoll`（预检后经 Hub 发送；命令 ID `RollExitCommand`） |
| `biz/rolls/roll_reconcile.go` | `ReconcileRolls`：重启后按状态续跑 |
| `biz/rolls/roll_status.go` | `RollFailures`：失败腿状态查询 |

### biz/orders/

| 文件 | 作用 |
|---|---|
| `biz/orders/backtest_signals.go` | 普通时序回测的可选信号记录。按批在分派请求前取模拟时钟和策略 bar，随后记录准入结果、拒绝原因与订单 ID。模拟成交来自本地订单事件中的正成交量，取消未成交单不会生成成交标记 |
| `biz/orders/determinism.go` | 回测确定性：**所有**回测（`RuntimeDeps.OrderedBacktest()` / `OrderedBacktestFor`，与 `bt_strict` 无关）按稳定键（账户名/job key/开仓时间+ID）遍历 map；品种间同 bar 先后由 `data/replay/driver_hist.go` 回放堆的哈希序决定（`bt_bar_order_seed`，issue 112，BtFeatureLevel 6），本文件只负责单品种内部的稳定顺序（`ExecutionOpenOrders` 先抽取（开仓时间, ID）键再排序，避免比较器内重复取值；收盘 bar 循环经 `biz/trader` 的 `closedBarOpenOrders`、策略 job 同步经 `syncJobOrders` 取序，二者共用订单管理器的 `CachedOpenOrders`：缓存上次结果，仅当成员相同且键严格递增（即等于重新排序）时复用；成员只增删少量（≤8）时由上次结果打补丁（`patchExecutionOrder`），其余回退全量排序，结果恒等于重新排序；返回的切片只读）；`bt_strict` 仅再控制重放覆盖与兼容钱包语义（`RuntimeDeps.StrictBacktest`） |
| `biz/orders/job_orders.go` | `ProcessJobOrders`：策略异步回调发起下单；绑定订单处理器与账户资金读取器 |
| `biz/orders/ts_account_reader.go` | `HubAccountReader`：Hub 账户的只读缓存视图（仅 `Snapshot` 与 `VisibleQuote` 查询），因子-only Hub 机器人经 `BindHubAccountReader` 绑定，时序 Hub 机器人经 `HubTSAccountReader` 惰性构建；`orderStamp`/`TSOrderMgr.OrderStamp` 是缓存失效用的原子镜像（见「Hub 账户读取器」） |
| `biz/orders/odmgr.go` | `SimBroker` 的入单、出单（`ExitOpenOrders`）、利润、追踪止损、`LocalExit`、`RecordFundingSeries` 与价格/时钟辅助；`runtimeOrderConfig` 与 `MakeRuntimeOrderConfig`；`fireOdChange`；对 `account.SimOrderMgr` 的编译期断言 |
| `biz/orders/entry_gate.go` | `EntryGate`：机器人进程内的入场数量准入（账户 `max_open_orders`、每 bar `max_simul_open`、品种封禁、账户禁入期）与配置快照访问器。`SimBroker` 嵌入，时序准入（`ts_admission.go` 的 `admitTimeSeriesEntry` 与限额读取）用 `newEntryGate` 单独构造；`live` 字段在构造时定，仅控制实盘告警日志。它不是 execution 层的账户开仓闸门（见「核心类型与接口」的 `EntryGate` 条） |
| `biz/orders/odmgr_local.go` | `SimBroker`：回测/模拟撮合（挂单、止损止盈、限价超时、清仓） |
| `biz/orders/bar_gap.go` | 回测 K 线空洞阈值 `BarGapExceeded/BarGapExceededOn`（守卫 `Trader.guardBarGap` 在 `biz/trader/bar_gap.go`，`ExitTagDataGap`）与退市平仓 `ExitDelisted`/`SweepDelisted`（`ExitTagDelist`）；定价与成交时间规则委托 `execution/sim/backtest_rules.go` |
| `biz/orders/ts_projection.go` | `TSOrderMgr` 的投影纯函数：`LotTotals.fold`（lot 的入场/出场数量与手续费折叠）、`feeKindOf`（手续费更正归属）、`unreadDelta.add/rewind`、`enterProgress`/`exitProgress`（订单状态）、`protectionInfo`（止损/止盈触发视图）；不读 store、时钟或管理器 |
| `biz/orders/ts_ladder.go` | 阶梯止盈计划 `TpLadder`（解析、当前档位保护规格 `TpSpec`、推进、过小档位合并、保本止损 `tightenStop`/`stopTightened`）与 `protectionSpecs`；`HubLotPlan.Ladder` 持有该计划（回放与实盘同一份） |
| `biz/orders/ts_command.go` | `commandBody`：命令内容的规范 JSON，Shared 存其 SHA-256，Hub journal 存原文，同一 ID 重放必须内容一致 |
| `biz/orders/ts_loss_stop.go` | `fatal_stop` 的 execution 路径实现：`timeSeriesLossStop` 把配置换算为 `store.LossStopPolicy`（非法条目报错，回测不启用），`applyLossStopPause` 把 owner 的暂停截止时间写入本 runtime 的 `NoEnterUntil`（不缩短已有开关）。`TSOrderMgr` 构造时登记策略，每次开仓准入前同步状态 |
| `biz/orders/ts_order_archive.go` | 已平仓订单的只读归档：`PrepareTimeSeriesOrderTasks`/`EnsureTimeSeriesOrderTask`（启动前为全部账户、绑定时为本账户创建/加载订单库任务，见「订单历史任务」；后者由 `runtime.BindFactorTSJobs` 调用；失败只告警）、`orderArchiver.archive`（把已平仓投影经 `ormo.OrderState.ArchiveOrder` 写入订单库，失败后按运行时时钟退避 30 秒重试）。只有实盘/Hub 的 `TSOrderMgr` 归档；混合回放（同步 committer）不归档：其视图不含成交均价与盈亏 |
| `biz/orders/bar_grid.go` | 订单管理器的 bar 网格算术：轮次键、N 根 bar 之后、已交易 bar 数、bar 的真实开始/结束（时段日历感知，全天候为 epoch 公式） |
| `biz/orders/ts_admission.go` | `timeSeriesRoundMS`（时段品种的准入轮次，写入 `TimeSeriesMetadata.RoundMS`）；`admitTimeSeriesEntry`：execution 支撑的时序管理器共用的开仓数量准入（`max_open_orders`、`max_simul_open`、策略 `MaxOpen`/`MaxSimulOpen`），`TSOrderMgr`（实盘与回放）调用它；计数状态由 journal 持久化；计数在克隆的 map 上推进，只有放行才写回，通过准入后被拒的入场不占用 bar 名额。保存的限额与配置不一致时采用配置值覆盖并 WARN（旧→新），因为构造时已用 `SetAdmissionPolicy` 把配置限额推给 owner |
| `biz/orders/ts_order_mgr.go` | `TSOrderMgr`：唯一的时序订单管理器（实盘、dry_run、混合回放同一类型）：journal 持久化（经 committer）、写者租约 fencing、命令冻结与重放、入口/出口、`RelayOrders`；`NewTSOrderMgr` 按 `HubOrderBridgeConfig.Replay` 选择 committer |
| `biz/orders/ts_journal_witness.go` | `journalWitness`：最近一次成功落盘的字节与页末被跳过保存的兜底。`checkDriftLocked` 每 `journalDriftEvery`（10 秒）在轮询协程上序列化 journal 并与最近落盘字节比较，不同就记一条 ERROR（只含差异所在的段/字段名与数量，不含值）并落盘；审计（仅测试：`WithJournalAudit` 选项、`EnableJournalAudit`）则在每次被跳过的保存都比较，把首个违例留给 `AuditJournal`（见「journal 何时落盘」） |
| `biz/orders/ts_committer.go` | `tsCommitter` 接口（`read/save/background/now/archives/capabilities/release/sessionID/facadeOrderID`）与两个实现：`journalCommitter`（文件 + flock + fsync + 后台协程，实盘/Hub）与 `replayCommitter`（内存、同步发送、无协程、模拟时钟、确定性 ID，混合回放）；实盘/dry_run 的订单 ID 为 `hubFacadeOrderID`：按 journal 会话取 4 位前缀，后接 journal 自己的订单序号（`OrderSeq`，不回收），如 `4821000017`，远大于数据库自增 ID，同一 journal 内不重复、重启后不变（接管订单仍由策略与 lot 哈希派生）；`tsCapabilities` 是仅有的模式差异（见「统一管理器与 committer 能力」） |
| `biz/orders/ts_replay.go` | 混合回放的驱动：`advanceReplay` 观察待成交的 feed 并以模拟发送时间推进 owner 的挂单（`ObservePendingFeed` + `AdvancePendingExecution`），不使用墙钟 |
| `biz/orders/ts_order_lifecycle.go` | `TSOrderMgr.ReadOrderLifecycle`：订单详情的 execution 持久事实读取（委托 `account.ReadOrderLifecycle`） |
| `biz/orders/ts_order_projection.go` | Hub 投影：`poll` = `fetchPage`（取页并校验序列）→ 逐事件 `foldEventLocked`/`foldLotLocked`（折叠为 `HubProjectedLot`，嵌入 `LotTotals`）→ 保存/投递回调/推进游标 → `settlePageLocked`（最新定义、阶梯/OCO、视图、入场结束） |
| `biz/orders/ts_order_enter.go` | Hub 入单：`enterLocked` = `validateEntryLocked`（声明/路由/命令重放）→ `normalizeEntryLocked`（默认类型/杠杆/限价）→ `admitEntryLocked`（准入、阶梯计划、NAV）→ `buildEntryLocked`（命令身份、定量、owner 命令；低于最小量则丢弃并归还身份）→ `submitEntryLocked`（先冻结落盘再提交） |
| `biz/orders/ts_order_view_state.go` | Hub 视图的策略可见状态：利润/极值、策略 Info 暂存与重放、显式减仓范围 |
| `biz/orders/ts_order_edit.go` | Hub 改单：转为 PendingCommand 冻结后发送 |
| `biz/orders/ts_order_ladder.go` | Hub 路径的阶梯止盈与 OCO：机器人侧在既有 owner 命令之上编排（`HubLotPlan`/`TpLadder`/`HubFollowup`，`orchestrateLocked`），见「Hub 阶梯止盈与 OCO」 |
| `biz/orders/ts_callback_orders.go` | `refreshJobForCallback`：回调前给 job 装入「开放订单注册表 + 本次事件订单」的视图（Hub 只在一页投影结束时才发布注册表） |
| `biz/orders/order_notify.go` | `NewOrderMessage`：成交腿的 entry/exit 通知载荷构建，`live` 路径与 execution 路径共用；`NewSignalOrderMsg`/`ApplySignalInstrument`：站点信号消息（`notify.SignalOrderMsg`，`signal_version` 4）的构建：`NewSignalOrderMsg` 填订单与腿字段、`sid` 及腿意图 `is_exit`/`position_side`（取自 `ormo.LegIntent`：`ormo.EnterIntentOf`/`ExitIntentOf`，角色即创建腿时持久化的 `ExOrder.Enter`，出场腿恒为 reduce-only，`position_side` 取订单方向；`orm/ormo/leg_intent.go`），`ApplySignalInstrument` 用目录品种与服务它的市场标签/交易场所填 `market`、`venue`、`asset`、`kind`、`scope`、`base`、`quote`、`multiplier`（`amount`/`filled` 一个单位的价值：线性加密永续/交割恒为 1，不取场所合约面值；品种未知时留空，不猜）。`symbol` 是品种规范代码，仅在同一 `scope` 内唯一，多市场下接收方须以 `sid` 或 `(scope, symbol)` 识别。字段只追加，版本 1 的 JSON 字段名与值不变（`TestSignalOrderMsgGoldenJSON` 固定整条 JSON） |
| `biz/orders/ts_price_tick.go` | 时序请求的价格 tick 取整：`roundToTick`、`roundEntryLimits`、`exitTick` |
| `biz/orders/ts_order_lock_unix.go` | journal 独占文件锁（flock / LockFileEx） |
| `biz/orders/intent_bridge.go` | 引擎请求值 `strat.EnterReq`/`ExitReq`（由 `Enter/Exit` 选项构造）翻译为 `ledger.EligibleIntent`，数量换算与风控上限 |
| `biz/orders/time_series_command_bridge.go` | 时序策略请求封装为可持久化 `account.PendingCommand` |
| `biz/orders/ts_types.go` | 时序管理器的小类型：`TSJobIdentity`、准入计数状态 `tsEntryAdmission`/`tsEntryLimits`/`tsAdmissionState`、feed 键 `tsFeedKey(sid, 周期)`、`errTSEntryRejected` 与 `tsBridgeError` |
| `biz/orders/odmgr_ledger.go` | `SimBroker` 与账本的接线：`bookEntry`/`bookExit` 把成交写入账本并回填订单（数量、逐项费用、已实现盈亏、币种）、`surfaceReject`（类型化拒单写入 `Info[Reject]` 与 `RejectCounts`）、`marketState`（撮合用的涨跌停/时段/停牌状态）、`loadFunding`/`settleFunding`（资金费结算点的登记与成交前结清）、`advanceLedger`/`observeClose`/`OnLedgerEvent`（事件按数量归属到订单；到期/退市/行权/到期平仓/兑付把仓位清零后，由 `settleExit` 给出订单的离场标签与单价并关闭记录：`expiry`（期权为内在价值，物理交割期权的到期平仓为期权最近价）、`exercise`（期权腿按内在价值，标的腿只在账本）、`redeem`（债券，按每 100 面值的兑付价）、`delist`）、`checkLiquidation`、近似资金费 |
| `biz/orders/backtest_lifecycle.go` | `SimBroker.ObserveBacktestOrders`：纯时序回测的订单生命周期采集（`biz/trader` 的 `ObserveLocalBacktestOrders` 包装它，见「3. 订单事件」） |
| `biz/orders/account_impl.go` | 管理器实现 `account` 的钩子：`AccountKind`（Sim/Shared/Hub）、`SimBroker` 的 `FreezeApprovedExit`/`PostApprovedExit`、Hub/Shared 的 `SubmitsByIdentity` 与编译期断言 |
| `biz/orders/shared_metrics.go` | `ReadSharedAccountMetrics`、`snapshotToAccountMetrics`：借用账户/Hub 快照 → 经 `exacct.ValueSnapshot`（估值在 execution 一处）与 `account.MetricsOf`（唯一的 `strat.AccountMetrics` 转换）得到指标；只补行情价与默认保证金率 |
| `biz/orders/roll_close.go` | 回测换月执行器 `localRoll`（`SimBroker.RollBook()`）与 `rollCloses`：旧合约原始 K 线上的受保护撮合 |
| `biz/orders/hedge.go` | `applyHedgeOff`、`flushCallbackOrders`（execution 路径回调后的 HedgeOff 与请求冲刷，见「订单事件」）、`CloseSideOrders` |
| `biz/orders/approval_evidence.go` | `TSOrderMgr.McpApprovalEvidence`：审批所需的 Hub journal 证据 |
| `biz/orders/corp_catchup.go`、`order_guard.go`、`strat_bridge.go` | 重启后的除权补齐事件源；提交保护与未知订单期限；策略 `ProbeEntry`/`UnitValue`/`Exposure` 桥与拒单上报 |
| `biz/orders/ts_roll.go`、`ts_settle.go`、`ts_order_send.go`、`ts_order_entry_end.go`、`ts_order_takeover.go` | Hub 路径的换月/结算宿主、异步发送、入场结束与接管 |

### biz/trader/

| 文件 | 作用 |
|---|---|
| `biz/trader/trader.go` | `Trader`、`NewTrader`/`BindRuntimeDeps`；`FeedDataSeries` 分发与 `feedClosedSeries` 流水线；`barCtx.feedAccounts/runAccount` 账户策略回调 |
| `biz/trader/bar_policy.go` | `BarPolicy`：运行模式差异的唯一出口（`backtestPolicy`/`livePolicy`/`plainPolicy`）与并行调度器 `fanOut` |
| `biz/trader/derived.go` | Trader 的派生序列 hub，按流索引闭合腿，按规格共享求值和对齐，向已注册的账户任务分发 |
| `biz/trader/jobs.go` | 选币 `RefreshPairs`、任务刷新 `RefreshJobs`；订单事件订阅 `InitOdSubs`；批量任务 `AddBatchJob`/`TryFireBatches` |
| `biz/trader/account_run.go` | 每 bar 的账户快照 `accountRunSet`：按名称排序的 `[]accountRun`（账户键、实际账户名、配置、`*Account`、订单管理器、`BarObserver`、未平订单 map 与锁）加全部已登记管理器 `[]managerRun`；`runtimeAccountRuns` 只比较版本（`TradingState.Version`、`OrderState.OpenGeneration`、账户数、`AccountsRenamed`、默认账户，且快照属于同一 Runtime 的任一 `RuntimeDeps` 视图）并在变化时重建，经 `TradingState.SetSnapshot` 缓存；账户名取自 `AccountBook` |
| `biz/trader/account_metrics.go` | 账户实时权益、可用余额与峰值回撤读取：唯一入口 `Account.Metrics()`——`runtimeValuation` 在构造 `Account` 时按执行组合选出估值来源（`sharedValuation`：借用账户账本；`hubValuation`：`HubAccountReader`；无则 `VenueBalances`/`AccountLedger` 钱包），注入 `engine.State` 并在非预热 K 线推进时更新账户 HWM；`runtimeAccountFor` 解出账户 |
| `biz/trader/determinism.go`、`bar_gap.go`、`job_orders.go`、`backtest_lifecycle.go` | Trader 侧：收盘 bar 的有序未平订单、K 线空洞守卫与退市清扫的账户遍历、订单处理器绑定、纯时序回测的订单生命周期采集 `ObserveLocalBacktestOrders` |
| `biz/trader/strategy_equity.go` | 实盘/模拟账户的分策略、分市场日净值读取：`ReadStrategyEquity`（库读取）与纯函数 `BuildStrategyEquity`，见「实盘权益曲线」 |
| `biz/trader/equity_curve.go` | 实盘权益曲线：`CollectEquityInputs`（本 bot 订单净盈亏 + 账户权益读数）与 `EquityRecorder`（逐账户定时写 `equity_snapshot`），见「实盘权益曲线」 |
| `biz/trader/bt_baseline_test.go` | 回测引擎基准：合成行情下走完整 Trader→策略→订单管理→钱包路径；`TestBacktestBaselineGolden` 对比 `testdata/bt_baseline` 的订单明细与权益曲线（数值相对容差 1e-7，`BANBOT_UPDATE_BASELINE=1` 重建），`BenchmarkBacktestBaseline` 度量同一负载。改动回测撮合或记账必须保持其通过 |
| `biz/trader/session_market_bench_test.go` | 会话市场每根 bar 成本基准：50 个 A 股式品种（上海双时段、手数 100、T+1、`limit_up/limit_down` 列、首个品种一次 2 拆 1）每品种一个 `data.SeriesFeeder`，`examples:ma_cross`；`BenchmarkSessionMarketDaily`（250 日×50）、`BenchmarkSessionMarket1m`（4 日×240 分×50），自带 `ns/bar`，与加密基线（`BenchmarkBacktestBaseline`，6 个永续）对照；`TestSessionMarketWorkload` 保证负载有成交 |
| `biz/trader/core_signals_exact_test.go` | 单品种均线交叉回测，用固定 SHA-256 校验订单与权益文本的每个字节；设置 `BANBOT_CORE_SIGNALS_EXACT_DIR` 可将原始输出写入已有的临时目录，用于跨版本比较；`runExactCore(exactOpts)` 是同一套搭建的参数化入口（品种、合约规格、配置、策略、自备 K 线），返回文本、订单与最终钱包总额 |
| `biz/trader/bt_compat_equiv_test.go` | `bt_compat: v0.9` 对 v0.9.7 真实重跑的逐列等价回归（夹具 `testdata/v0.9.7_equiv/`，见 01 §旧引擎等价），以及默认下出场价取整到 tick 的约束 |

### 离线工具、gRPC 服务与启动辅助

| 文件 | 作用 |
|---|---|
| `biz/dataio/tools.go` | 离线工具：zip K 线导入、日历导入、K 线导出/清理/聚合、相关性、历史回放、交易所订单缓存（gob；条件单历史查询返回 `CodeNotSupport` 的市场视为没有条件单，普通订单照常下载） |
| `data/feaserver/server.go` | gRPC FeaFeeder 服务 `DataServer`：监听地址与收发消息上限由 `Options{Address, MaxMsgBytes}` 配置（默认 `:6789`、100MB；CLI `data-server --listen --max-msg-mb`）；特征任务实现登记在 `DataServer` 实例上（`RegisterFeaGenerator`/`GetFeaGenerator`/`SnapshotFeaGenerators`） |
| `data/feaserver/aifea.pb.go` / `aifea_grpc.pb.go` | 生成代码（`doc/aifea.proto`，不纳入人工维护） |
| `entry/datadir/datadir.go` | `InitDataDirWith(dir, sample, pwdHash)`（`InitDataDirAt` 即无示例、无登录用户）：写入嵌入的默认配置与文案，仅当目录里没有 `config.yml`/`config.local.yml`；模板为 `env: dry_run`、`config.yml` 里 `api_server.users` 为空；登录用户 `ban`（`default`/`user1` 的 admin）只写进 `config.local.yml`，`entry.RunInit` 为新工作区生成随机口令（`web/credential.GeneratePassword`），写 bcrypt `pwd_hash`，明文只向终端打印一次、不进日志；`PickSample` 按执行 `init` 的二进制实际注册的策略选示例 `run_policy`（`ma:demo`，否则 `examples:ma_cross`，都没有则空列表并提示）；`config.yml`、`config.local.yml`、`zh-CN/`、`en-US/`（两份 `messages.json` key 集合一致，各 154 个）嵌入该包；`config.local.yml` 的 `accounts` 凭据块（`${BNB_API_KEY}`/`${BNB_API_SECRET}`）以注释提供，全新安装无需环境变量即可回测，实盘取消注释并导出变量（`TestFreshInitNeedsNoEnvironmentForBacktest`） |
| `entry/preflight/account_check.go` | 启动前账户体检：`VerifyLiveAccounts` 对运行时市场集合绑定到券商的每个账户、在其交易的每个场所会话（每个市场类型一个）上运行 `checkAccountTypes`，返回错误（内嵌 provider 机器人失败即终止启动）；`CheckAccount` 对显式交易所返回无副作用的 `AccountCheckReport`（Hub 生产账户注册用）。检查项：交易/提币/IP 权限、余额与 `wallet_amounts` 对比、持仓/账户/保证金模式；`AccountCheckReport` 另给结构化的 `AccountMode`/`MarginMode`/`TradeAllowed`/`WithdrawAllowed`/`IPAny`。`account_report.go`：`checkAccountTypes` 是实盘启动与 `tool check-account` 共用的唯一实现（按市场类型逐个检查，含 `wallet_amounts` 下限规则）；`CheckAccounts` 为 `tool check-account` 的只读体检（见 08 文档） |

### runtime 中的 live 外壳 / 定时任务 / 脚本信号（非测试文件）

| 文件 | 作用 |
|---|---|
| `runtime/live_shell.go` | `LiveShell`：execution 机器人借用的外壳。`NewShell` 绑定 `trader.Trader` 与 lifecycle；`StartWebAPI(start WebAPIStarter)`/`PublishSeries` 管理仪表盘 API 句柄（`runtime` 不依赖 `web`：服务器由 entry 经 `WebAPIStarter` 启动，`SeriesPublisher` 是它向外暴露的最小接口）；`schedulerForRun`/`currentTimeMS` 供维护任务取用；`runtimeShutdownLifecycle` 把停止/等待钩子接入 `runtime`；关停相位 `runShutdownPhases`（先逆序 stop 再 join）。不下单、不驱动行情 provider |
| `runtime/live_hooks.go` | execution 路径的运行时钩子 `liveHooks`（`BindFactorTSJobs` 末尾的 `bindLiveHooks`）：加载策略绩效、批量回调触发、策略关停钩子、向仪表盘转发行情行的观察者队列 |
| `runtime/script_signal.go` / `script_signal_reader.go` / `script_rules.go` | `StartScriptSignal`：把 `script/signal` 信号运行器与本账户的 `RuleHost` 接入运行时（注册表订阅、远程命令控制器、Telegram 提供者、通知与意图出口、订单成交事件、REST K 线拉取、公共行情） |
| `script/signal/` | 信号运行器内核（`runner.go` 触发与队列；`effects.go` 通知、限额、去重与交易意图闸门；`guard.go` 止损守卫；`host.go` 托管规则 `RuleHost`；`replay.go` 历史回放；`journal.go` 事件日志；`ledger.go` 限额账本；`reader.go` 已收盘 K 线读取器；`market.go` 行情/资金费率；`state.go`/`kv.go`/`activations.go` 存储；`botapi.go` 机器人规则 API 的 JSON 类型）；只依赖 `script` 契约与小接口 |
| `biz/orders/advice_review.go` | `TSOrderMgr.AdvicePositions`：在订单锁内复制未平 lot 的只读视图，锁外取报价，供逐单复核 |
| `runtime/advice_review.go`、`advice_review_snapshot.go`、`advice_review_guard.go`、`advice_apply.go` | 逐单复核（默认只记录；`review.apply` 时交给引擎改动模拟盘订单），见「AI 建议服务」 |
| `runtime/advice_supervisor.go`、`advice_gate.go`、`advice_snapshot.go` | `dry_run` 账户的 AI 建议服务 `AdviceService`：定时提问、开仓闸门、给模型看的快照，见「AI 建议服务」 |
| `runtime/live_crons.go` | 维护任务的唯一注册点：`StartExecutionRobotCrons`/`ExecutionRobotCronOptions`/`registerExecutionRobotCrons`（execution 路径的任务集合，见「execution 路径的维护任务」）与各任务实现，cron 注册（`*WithRuntime` 版本）：小时线补齐 `fetchHourKlinesFromWithRuntime`、市场加载、K 线延迟监控（含 `close_on_stuck`）、10 分钟收数汇总、策略输出落盘；`runtimeRunGate` 防止同一任务重入；`sendRuntimeMessage` |

均为非测试文件；测试见 `runtime/live_*_test.go` 与 `runtime/script_signal_test.go`。

## 核心类型与接口

- **`Trader`**（`biz/trader/trader.go`）：持有 batchState、按需构建的派生序列 hub 与 `runtime *RuntimeDeps`。构造 `NewTrader` 校验绑定并按运行模式选定 `BarPolicy`（直接构造的 `Trader` 由 `policy()` 按运行时现推，零大小值无分配），`BindRuntimeDeps` 由组合根一次性绑定。
- **`RuntimeDeps`**（`biz/deps.go`）：内嵌共享的 `*rtenv.Env`（Core、Clock、Config、Symbols、Storage、Markets），加 `Data`（Runtime 用同一 Env 构造的 `*data.RuntimeDeps`）、Market、Batch、Strategies、Orders、Trading、Accounts、Catalog、Callbacks、Notifications、DefaultAccount 等 biz 独有句柄。全程以指针传递；`SimBroker` 绑定时在派生的 Env 上保留自己的副本（补齐缺省的 Core/Clock/Market 不回写调用方）。
- **`TradingState`**（`biz/runtime_state.go`）：`orderManagers` / `wallets` 两张按账户注册表（`Wallet` 懒创建，`LookupWallet` 只读不分配）。`Reset` 不关闭管理器，调用方须先等回调结束；上层包的服务经 `SlotOf[T]` 挂在其上，`Reset` 一并清空。
- **`IOrderMgr`**（`biz/account/order_mgr.go`）：`OrderSubmitter`（`EnterOrder`、`ExitOpenOrders`、`ExitOrder`）+ `BarProcessor`（`ProcessOrders`、`UpdateByDataSeries`、`OnEnvEnd`）+ `OrderCloser`（`ExitAndFill`、`CleanUp`）。`RelayOrders` 不在其中：回测驱动经 `SimOrderMgr` 类型断言调用（`TSOrderMgr` 也实现 `OrderRelayer`，由 `Relay` 能力放行）。
- **`runtimeOrderConfig`**（`biz/orders/odmgr.go`）：绑定时从 `RuntimeDeps.Config` 拷贝的不可变快照；`MakeRuntimeOrderConfig` 填默认值（LimitVolSecs=10、BTNetCost=15）。
- **被拒记录**：策略状态启用 `EnableRefusalLog` 时，入场闸门把每个拒绝原因记入 `refusal.Refusal`（`EntryGate.recordRefusals`，时序 owner 的 `admission_limit` 静默拒绝由 `TSOrderMgr.noteAdmissionRefusal` 记录），供 `GET /api/bot/refused_entries`。冻结命令前的入场失败（`noteEntryFailure`）和失败请求后丢弃的排队入场（`noteUnprocessed`）同样记录，已冻结的命令与结果未知的订单不记。
- **`EntryGate`**（`biz/orders/entry_gate.go`）：入场数量准入与配置快照（`RuntimeCfg`、`Clock`、`RuntimeCore`、`WalletDeps`、每 bar 计数 `simulOpen`/`simulOpenSt`）。`SimBroker` 嵌入它；时序准入（`ts_admission.go`）用 `newEntryGate` 构造独立实例，对 journal 持久化的计数套用同一套规则（`allowOrderEnterWithCounts`）。**两个“entry gate”要分清**：本类型在机器人进程内按配置限额（`max_open_orders`、`max_simul_open`、策略 `MaxOpen`/`MaxSimulOpen`）、品种封禁与本 runtime 的禁入期（`NoEnterUntil`，含 `set_entry_pause` 与亏损熔断同步来的暂停）裁决单个入场请求，不落盘、拒绝时静默；execution 层的账户开仓闸门（`execution/store/entry_gate.go`、`execution/account/entry_gate.go`，状态 `EntryGateStatus`）由账户 owner 持久化并对该账户的所有机器人生效，合并操作员关闭、亏损熔断、维持保证金与下单速率熔断四个原因，拒绝码 `entries_closed`，见 [06](06_execution.md)「订单提交失败策略与下单速率保护」中的“开仓闸门”。
- **下单租约**（`internal/botlease`、`entry/live_supervise.go`、`execution/account/lease.go`）：托管方经环境变量 `BanBotLeaseFile`（JSON `{"epoch":N,"expires_at_ms":M}`，原子替换续写）与 `BanBotRunEpoch`（本进程的代次）约束实盘机器人；两者未设时不做任何检查。过期时默认只放行只减仓与保护单（`BanBotLeaseExpiredExits=all_exits` 放行全部平仓单），规则见 [06](06_execution.md)「下单租约」。文件中代次与本进程不同即被取代：`runSupervised` 每秒检查并取消运行，以 `lease_superseded`（退出码 3）结束，不再发送任何订单或撤单，也不把持仓报为无人看护。
- **运行状态文件**（`internal/botstatus`）：环境变量 `BanBotStatusFile` 指定时，进程把当前状况原子写成 `{"conditions":[{"code","key","message","params","since_ms","updated_ms","resolved_ms"}]}` 供托管方展示；code 为 `lease_expired`、`lease_superseded`、`positions_unmanaged`、`start_waiting`、`hub_degraded`、`hub_unavailable`（外部账户订单服务连不上或重启后没有本账户：出场单与止损单发不出去、入场暂缓；客户端自行重新登记，成功即解除；见 `execution/hub/HUB.md`）、`source_down`、`stop_edit_failed`、`round_skipped`、`fee_pending`（迟到手续费，见 [06](06_execution.md)）。已解除的保留 24 小时；新进程启动时解除上一进程的状况，`positions_unmanaged` 除外（启动成功才解除）。`stops_unwatched`（key＝品种）：软件止损靠实时行情触发，行情中断（场所或网络故障）期间价格越过止损又回来时不会补触发——这是软件止损的固有缺口风险，需要跳空保护应使用场所侧保护单；实盘 `TSOrderMgr` 收到迟到超过 3 分钟的已收盘 K 线时记下该时间窗与价格区间，若某笔持仓的止损落在区间内就置此状况，消息给出起止时间、区间与止损价（`biz/orders/ts_unwatched.go`）。
  - **用户可见字段不含调用栈与主机路径**（`internal/publictext`）：状况文件的 `message`/`params`、规则事件日志的 `message`/`detail`（`FileJournal`/`MemJournal` 及写入宿主日志前）、规则通知与 `notify` 渠道字段、止损改单失败的 `reason`、致命错误行（`--json`）的 `message`/`params`、Telegram 回复中的错误，一律去掉 `\n  at …`/goroutine 堆栈并把绝对路径缩为文件名；完整内容只在日志里。
  - `message` 是给人读的英文句子，`params` 是同一状况的结构化字段（只增字段；解除后去掉；文件超过 60 KiB 时从最旧的状况起丢弃，读者上限 64 KiB），各 code 的字段：`lease_expired`{`reason`,`epoch`}、`lease_superseded`{`epoch`,`lease_epoch`}、`positions_unmanaged`{`positions`}、`start_waiting`{`attempt`,`positions`}、`hub_degraded`{`what`}（封闭取值：`reads`（账户数据读不到）、`clock`（主机与场所时钟偏差）、`projection`、`apply pending command`、`apply exit`（订单所有者持续失败的操作））、`hub_unavailable`{`what`（`unreachable`|`registration`）}（key＝账户名）、`source_down`{`source`,`retrying`}、`round_skipped`{`stage`,`error`}、`stop_edit_failed`{`order_id`(字符串),`action`(`stop_loss`|`take_profit`|`trailing`),`protective`,`correlation_id`,`reason`}、`stops_unwatched`{`symbol`,`from_ms`,`to_ms`,`low`,`high`,`order_id`,`side`(`long`|`short`),`size`,`stop_price`,`crossed`,`positions`[{`order_id`,`side`,`size`,`stop_price`,`crossed`}，最多 5 个],`position_count`}（顶层持仓字段与句子所述一致，为最后一个被越过的持仓）。同一 code 的另一形态：退出被下单租约或场所最小单量保留（[06](06_execution.md)「下单租约」），key＝`lease:<account>@<venue>/<currency>:<instrument>`（`venue` 为 `VenueSessionIdentity`），字段 {`reason`:`lease_lapsed_exit_held`|`exit_below_venue_minimum`,`account`,`venue`,`currency`,`symbol`,`instrument`,`exit_count`,`exits`[{`strategy`,`lot`,`kind`(`stop_loss`|`take_profit`|`trailing`|`exit`),`side`(`long`|`short`),`reason`(该行的原因，同上两值),`held_steps`(整数，本节拍扣下的合约步数；价格已回来而整体冻结时没有),`trigger_price`(字符串，有保护价时)}，最多 5 个]}，没有 `stop_price`/时间窗字段，按 `reason` 区分。续租时价格已回来而未迟发的保护另置一条，key＝`rearmed:<account>@<venue>/<currency>:<instrument>:<strategy>`，字段 {`reason`:`lease_lapsed_stop_rearmed`|`exit_below_venue_minimum`,`account`,`venue`,`currency`,`symbol`,`instrument`,`strategy`,`lot`,`kind`,`side`,`from_ms`,`crossed_to_ms`(最后一次仍越过),`to_ms`,`low`,`high`,`price`,`stop_price`(数字，有保护价时),`crossed`:true}。
  - **启动拒绝 `start_refused`**（key＝reason，`internal/startfail`、`cli/cli.go:reportStartRefusal`）：`params` {`reason`,`code`(致命码),`fields`(有时)}；同样的 `reason`/`params` 也在 `--error-format json` 的致命行里（`cmdkit.FatalError`，其余字段不变；非启动拒绝的失败没有 `reason`）。外部 `bot hub` 内发生的拒绝只向机器人传类别码，原因在 Hub 进程的报告里（进程内 Hub 保留完整原因）。

    | reason | params（`fields`） |
    |---|---|
    | `venue_no_testnet` | `field` |
    | `old_contract_units` | `instrument`,`symbol`,`stored_contract_size`,`contract_size` |
    | `instrument_mismatch` | `instrument` |
    | `ledger_cash_mismatch` | `venue_cash`,`ledger_cash`,`difference`,`currency` |
    | `ledger_position_mismatch`、`ledger_order_absent` | 无 |
    | `money_scale_conflict` | `instrument`,`scales`[两个] |
    | `registration_change_refused` | `changes`[{`field`,`config_key`,`subject`,`registered`,`declared`,`rule`,`verdict`,`reason`}]（原“四种登记基线不符”即各 `rule`） |
    | `account_check_failed`、`position_mode`、`capital_floor` | `accounts`[{`account`,`market_type`,`code`(`position_mode_*`\|`capital_below_floor`\|`not_checked`\|`check_failed`),`message`,`capital`{`code`,`currency`,`capital`,`balance`,`floor`,`below_floor`,`ledger_exists`,`message`}(有时)}]；reason 优先级：持仓模式、资金下限、其它 |
    | `account_check_peer_failed` | 无 |
    | `capital_exceeds_balance` | `declared`,`settled_cash`（字符串） |
    | `leverage_tiers_not_loaded` | `account`,`venue` |
    | `lease_superseded`、`lease_bound`、`account_in_use`、`paper_not_flat`、`policy_cancellation_recovery_required`、`clock_skew`、`unsupported_by_ledger` | 无 |

    新增错误类型/哨兵须在 `entry/testdata/start_reasons.txt` 声明是否为启动拒绝（`TestEveryErrorDeclaresItsStartReason`）。
- **`SimBroker`**（`biz/orders/odmgr_local.go`）：回测/模拟订单管理器，不服务实盘或 dry_run 账户（后者由 `TSOrderMgr` 负责）。没有未绑定模式：价格、时钟、品种、钱包、订单状态与配置快照在绑定时由 `RuntimeDeps` 注入；运行模式在绑定时一次读出为 `Backtest` 字段，撮合路径不逐次读 `Core` 的运行模式。附 `simMu`（仅在 `Core.ParallelOnBar` 时由 `simParallel` 启用）、`stopBacktest`。回测撮合与 dry_run 的 `PaperAdapter` 保持分离（输入模型不同：bar 路径 vs 实时盘口），OHLC 撮合核在 `execution/sim`。
- **一个时序订单管理器 `TSOrderMgr`**（`biz/orders/ts_order_mgr.go`）：生命周期、投影、阶梯止盈/OCO、状态机、准入全部是同一份实现；提交与传输语义在 `tsCommitter` 之后（`ts_committer.go`）：`journalCommitter`（实盘/dry_run/Hub：journal 文件 + flock + fsync，先落盘后发送，后台协程）与 `replayCommitter`（混合回放：内存、内联同步发送、无协程、模拟时钟、确定性 ID）。时序账户只有这一个管理器；提交先持久化后发送（persist-before-send：命令先冻结写入 journal，再交给发送协程）。详见「统一管理器与 committer 能力」。
- **`TSOrderMgr` 的字段与桥配置**（`biz/orders/ts_order_mgr.go`）：`Journal HubOrderJournal`（整体 JSON 落盘，文件锁在 `journalCommitter`）、`delivery hubDeliveryOwner`（投递所有权，见「3. 订单事件」）、`stamp orderStamp`（见「Hub 账户读取器」）。`HubOrderBridgeConfig` 要求绝对 `StatePath`；`Client` 的类型是 `hub.HubPort`（`*HubClient` 经 socket，或 `*LocalHubPort` 进程内），`Validate` 与 `NewTSOrderMgr` 用 `HubPortNil` 拒绝 nil 及装在接口里的 typed-nil（`*HubClient`/`*LocalHubPort`）。
  - **运行期故障策略**（`account.DegradedError`：`ErrHubRequestFailed`、`ErrHubOperationFailed`、场所瞬时错误如 EOF/超时/连接重置/5xx/429/结果未知；凭证被拒 `account.AuthError` 与取消不在内）：机器人不因此退出，持仓继续被看护。
    - 错误类别不丢失：Hub 失败只跨边界传 banexg 错误码（响应头 `Ban-Hub-Failure-Code`，`account.HubFailure`）；`ts_types.go:tsBridgeError` 保留该码，只有请求/配置本身错误（`hubConfigError`）才是 `ErrBadConfig`。
    - 后台读（快照、`poll`、行情 bar 上报、`BindJobs` 首次拉取）失败即告警重试，持续 1 分钟记一次 Error（`ts_degrade.go:hubOutage`），不写 `LastError`。
    - 入场：冻结命令之前读不到盘口/账户（含只有 ticker 兜底价）时拒绝该入场（`refuseStaleEntryLocked`，拒单原因 `account_not_ready`，返回无错误）；冻结之后的失败按原命令身份重发，不盲目新发订单。
    - 发送通道（`ts_order_send.go:nextCommandLocked`）：每个策略一条通道，策略之间互不等待（owner 只要求单个策略的序号递增）。通道内按序号发送；只有发送已经失败（以及排在其后）的命令可以被等级更高的命令越过：时序出场 > 改单/止损/撤单 > 入场。因此持续失败的入场不会拖住任何出场、止损与撤单；失败的出场不会被任何命令越过，也不会有新入场越过它。越过即意味着被越过的入场序号低于 owner 已接受的序号，owner 不会再接受它。梯形止盈/OCO 后续命令直接发送，因此本策略有未发出的出场、改单或首次入场时推迟到下一轮（`freezeFollowupLocked`）。
    - 失败入场的归宿（`confirmEntry`）：仅当信号未过期（`account.StaleEntry`：超过 max(2×周期, 2 分钟)）且 owner 的策略序号未超过它时按原身份重发；否则不再发送，改读 owner 状态（投影、挂单簿、账户 lot）：owner 持有该 lot 则记为已接受（由 owner 按 client order id 对账），否则以 `stale_entry` 拒单结束该入场。过期但尚无更高序号被接受时，再等一个 Hub 调用超时（30s）才认定缺失。owner 侧对已接受入场的过期重放不再恢复发送（`replayPendingCommand`）。出场按 owner 实际持有的 lot 定量，从未成交或从未建立的入场不会产生出场单。
    - `ProcessOrders` 中某个请求遇到瞬时失败不阻挡队列里后续请求；`biz/trader.Trader.tolerate` 在实盘/模拟盘清除数据回调里的瞬时失败。配置风格为限价的出场读不到价格时改为市价（`marketExitWithoutPrice`）。
    - 发送协程每次只尝试一次，失败的命令按 1s 起翻倍、上限 30s 退避后重发（`afterSendLocked`；订单服务丢失 `ErrHubUnavailable` 时上限 5s）；改单仍按 `hubEditAttempts` 限次丢弃（订单服务丢失期间不计次）。启动时的 `ResumeCommands` 按同样的通道各尝试一次，不阻塞启动；只有同步桥（`SyncSend`，回放与测试）在调用内用 `retryHub` 等待。持续失败 1 分钟记一次 Error 并置 `hub_degraded` 状态（后台读同此，`botstatus`），恢复时解除。
    - 改单前读不到 owner 的挂单定义或账户（什么都没冻结）时，按请求时的值另行重试（`ts_edit_retry.go`，1s 起、约两分钟），同一订单同类的更新改单取代它；止损/止盈/追踪止损最终未生效（含发送三次后丢弃）记 Error 并置 `stop_edit_failed` 状态（按订单一条，按改单种类分别记录：同类改单成功才解除该类，全部解除后状况消失；同时有保护性与止盈失败时 `params` 描述保护性的那条），owner 原有保护继续生效；`protective` 为 true 表示止损或追踪止损；`correlation_id` 在状况与规则事件间一致，同一订单同类持续失败沿用同一个；持有该订单的托管规则另记同名日志事件（`strat/engine.State.FireStopEditFailed` → `script/signal.Runner.OnStopEditFailed`）。
    - 运行因其他原因结束且仍有持仓时，返回 `account.UnmanagedPositionsError`（`entry/unmanaged.go`），记 Error 并发状态通知；致命错误行保留原因的 code，`detail` 为 `positions_unmanaged`。因子与混合运行按账户账本 lot 计数（`unmanagedLots`）；`runSupervised` 再从本进程持有的账本兜底计数，并置 `positions_unmanaged` 状态。
    - 启动遇到断网：任一机器人进入交易循环之前的瞬时失败，若本进程持有的账本里有未平仓 lot，则整个启动按 2s 起翻倍（上限 30s）重试，总预算 210 秒（`entry/live_supervise.go`），期间置 `start_waiting` 状态；仍失败则按上条报无人看护。
  - `LocalAccount`（内嵌生产时序机器人，以及同账户混合因子+时序机器人的时序部分，唯一的门面，见 `08_entry_opt_web_rpc.md`；混合账户中因子 runner 直接使用同一借用账户，策略 ID 与 TS 桥互不相同）：`Client` 必须是进程内端口（实现 `exacct.InProcessPort`，即 `*LocalHubPort`），且服务的是本 runtime 已借用的 `SharedExecution` 账户。`NewTSOrderMgr` 仅当 `LocalAccount` 且 `deps.SharedExecution.AccountKey()` 等于 `Account` 时允许 `SharedExecution != nil`；`SharedOrderBridge` 恒须为空。此时没有 Hub 宿主观察公共 feed，`UpdateByDataSeries` 对已收盘且非预热的 bar 调用 `ObservePendingFeed`（feed 为 `PendingFeedID(tsFeedKey(sid, 周期))`），使 `StopBars` 过期推进，随后照常 `poll`；账户指标直接读该账户一次（`biz/trader/account_metrics.go`，使用桥的品种与标记价），不经端口。
  - `runtime.NewRuntime` 对 `LocalAccount` 桥的准入条件（`runtime/exec.go:validateHubBridgeOptions`）：`SharedExecution` 非空、`AccountOwnerKey` 等于桥的 `Account`、`SharedOrderBridge`/`FencedExecution` 为空、`HubMarketData=false`、`SharedMarketData=true`、`Env=prod` 且 `Mode=live`，并通过 `bridge.Validate()`；否则报错 `local-account Hub bridge requires one production runtime borrowing the bridged account`。`SharedOrderBridge` 本身只在 `Mode=backtest` 被接受，其他模式报错 `shared order bridge (mixed replay) is backtest-only`。非 `LocalAccount` 的 Hub 桥仍要求无 `SharedExecution`/`SharedOrderBridge`/`FencedExecution`/`AccountOwnerKey`/`SharedMarketData`。
- **`HubProjectedLot`**（`biz/orders/ts_order_projection.go`）：`Record`、`Entered/Exited`、成本/费用/已实现盈亏、`Terminal`。
- **ormo 订单模型**：`InOutOrder`（`orm/ormo/order.go`（按职责拆为 `order.go` 模型与信息、`order_lifecycle.go` 入出场与盈亏、`order_trigger.go` 止盈止损、`order_persist.go` 持久化、`order_records.go` 子订单行、`order_query.go` 读取、`order_calc.go` 统计））、`ExOrder`、`IOrder`、`TriggerState`、`OrderState`。
- **报表辅助**（`orm/ormo/dayreport.go`）：`BaseConv`（基础货币折算，缺汇率返回 `ok=false`）、`DayGrid`/`NewDayGrid`、`TradingDate`、`CalcDayReturns`、`CalcUnitReturnsConv`；规则见 `08_entry_opt_web_rpc.md` “报表的交易日与基础货币”。`trade_summary.go` 的币种来自订单账本币种，不解析符号字符串。
- **`ormo.OrderState.ArchiveOrder`**（`orm/ormo/archive.go`）：把一个已平仓订单视图复制为订单库的新历史行（自增 ID，入场/出场腿归属同一任务，不修改传入视图），按 `Info["archive_key"]` 与平仓时间去重；未成交或未平仓的视图返回 0。
- **`TimeSeriesEntryPayload`**（`biz/orders/time_series_command_bridge.go`）：持久化与投递的入场载荷。
- **`RemoteCommand` / `RemoteCommandService`**（`biz/control/remote_command.go`）：含 seen 幂等表与 lastHit 限频表。
- **`IntentBridgeContext` / `EntryIntentBridge` / `ExitIntentBridge`**（`biz/orders/intent_bridge.go`）。
- **`LiveShell`**（`runtime/live_shell.go`）：嵌入 `trader.Trader`，另持 `dataDeps`、`apiServer`、`scheduler`、`runtime`（`RuntimeLifecycle`）、`shutdownJoins/Stops`。构造 `NewShell` 要求 `deps.Callbacks` 实现 `RuntimeLifecycle` 且 `deps.Markets` 至少有一个市场，否则拒绝。
- **`RuntimeLifecycle`**（`runtime/live_shell.go`）：`Context()`、`OnClose(fn)`（取消阶段执行）、`OnCloseWait(fn)`（等待阶段执行）。实现方为 `runtime.Runtime`，经 `runtimeShutdownLifecycle` 以 `ShellLifecycle` 交给 entry 注入的 `WebAPIStarter`（默认 `web.StartApi`）。
- **关停两段式**：`OnClose` 注册的停止钩子在取消阶段运行；`runShutdownPhases`（由 `OnCloseWait` 注册）调用 `stopAndJoinRegisteredResources`，逆序先 stop 后 join。关停开始后再注册的钩子立即执行。
- **`runtimeRunGate`**（`runtime/live_crons.go`）：包装 `sync.Mutex`，`run` 用 `TryLock`（重入则跳过本次 cron）。
- **`accCheckResult`**（`entry/preflight/account_check.go`）：权限三元组（`*Allowed`/`*Known`）、IP、持仓/账户/保证金模式、余额摘要与读到的余额（`balances`，供多市场类型的资金下限使用）、`errors`（触发禁用）与 `warns`（仅告警）。
- **`TradeCloseRequest` / `TradeCloseResult`**（`biz/control/trade_close.go`）：CLI 平仓请求（Accounts/Pairs/Strategies 过滤、Exchange、Confirmed）与结果计数。

## 关键流程

下载交易所订单与检查 K 线一致性的工具使用 Unix 毫秒查询。报告和日志中的起止时间按所属运行时的展示时区格式化。`stake_pct` 的动态单笔额度日志使用结构化时间字段。

### 1. 启动与运行时绑定

1. 组合根在 `entry`：`openExplicitEntrySession`（`entry/runtime_entry.go`）由 `Spec`（`ForRuntime()` 归一化后）创建 `runtime.Process`，用 `market.NewMarkets` 创建该运行的市场与场所会话，再由 `Process.NewRuntime` 构造 `Runtime` 并执行 `Runtime.SyncMarkets`（`Core`/`Clock`/`Market`/`Symbols`/`Strategies`/`Orders`/`Trading`…）。biz 没有进程级装配函数；`datadir.InitDataDirAt(dir)` 只初始化数据目录。
2. `runtime/runtime_build.go` 在 `composeExec` 之后调 `trader.BindRuntimeDeps`，绑定后设置订单 trades 路径 `orders_<name>.db`。
3. 实盘与 dry_run：由 `entry` 构造 execution 机器人（`TSOrderMgr` / 内嵌 `LocalAccount` 桥），`runtime.NewShell` 只提供外壳；订单对账与恢复属于 execution 账户 owner（见 `06_execution.md`）。交易场所没有测试环境时 `env: test` 在启动时被拒绝（见「支持矩阵」）。
4. 选币与任务（回测）：`biz/trader/jobs.go:RefreshPairs` → `goods.RefreshPairList` → `Strategies.CalcPairTfScores`；`RefreshJobs` → `Strategies.LoadJobs`。轮出的 pair 经 `odMgr.ExitAndFill` 平仓。execution 实盘路径的 pair 在启动时固定，不做轮动。

### 实盘停机记录

- 时序、因子与混合机器人的账户运行在 `entry` 记录启动时间、停机请求和原有退出清理的结果。机器人停机停止并等待原有组件，撤单、订单终态查询和仓位核实显示「未执行」。Hub 机器人和账户宿主分别记录。
- `internal/lifecycle` 在 `<datadir>/execution/robot-lifecycle/` 按机器人和账户身份保存当次、上次各最多 64 条事件。文件使用独占锁和原子替换。重启后，上次缺少停止时间表示记录中断。文件写入错误由观测层处理。设置 `BANBOT_LIFECYCLE=off` 可关闭本进程采集。

### 2. 数据系列到策略

- `biz/trader/trader.go:FeedDataSeries`→ `ResolveDataSeriesSymbol` → `feedClosedSeries`（取一次 `accountRuns()` 快照，依次 `BarPolicy.BeforeBar` 空洞/退市守卫、`registerBarPrices`、`rollStage` 换月与到期保护、`matchStage` 各账户 `UpdateByDataSeries`、`observeAccountsEquity`、`onEnvSeries`、`Expired`）→ `barCtx.feedAccounts`（每个账户一次 `runAccount`）→ `onAccountDataSeriesJob`（OnData/OnBar → 批量任务 → CheckCustomExits → ProcessOrders）。
- 不属于任何已配置市场的品种是参考数据，只在回测中作为 K 线参考订阅。序列符号须归当前运行时所有（`ResolveDataSeriesSymbol`：带 scope 的品种须在运行时目录中，且被运行时某个市场的场所列出（`OnRuntimeVenue`）；品种在所有市场之外（`OutsideMarkets`）时只放行回测中的 K 线；无 scope 的自定义来源序列只按 SID 归属校验）；历史回放按品种 sid 登记，参考标的可与某个市场的品种同名，二者是两个 sid，各自一份 feeder。参考 K 线更新参考环境和信息订阅，同一收盘时刻的批量信息回调一起处理，不进入回测记账（`Trader.IsAuxiliaryMarketSeries`）。订单撮合与账户价格由各品种所属市场的行情驱动。
- 非 K 线系列：`feedDataOnlySeries`→ `deliverDataOnlySeries`。
- 批量：`biz/trader/jobs.go:AddBatchJob`（延迟 `core.DelayBatchMS`）→ `TryFireBatches`；warmup 时不下单。
- 致命熔断：`trader.go:onAccountInfoSeries`中 `env.VNum > 1000` 且持续新增时 `setBotRunning(false)`。

### 3. 订单事件

纯时序回测可选生命周期文件通过 `ObserveLocalBacktestOrders` 包装已有的创建回调，并订阅成交与终止回调。采集器只读订单视图，按实际订单 ID 记录已观察的阶段，同一写入器在锁内复用编码缓冲。信号采集直接将关联订单 ID 写入 JSONL。实盘详情按当前账户和策略解析开放投影的 `shared_lot` 或历史行的 `archive_key`，再查询 execution 账本的持久事实。归档行 ID 与开放投影 ID 独立。

确定性回放按实际入场时间与 ID 排序开放订单。最多 32 笔订单的排序键使用栈上缓冲，调用方仍收到独立的订单切片。

- `biz/trader/jobs.go:InitOdSubs` → 每账户 `deps.Strategies.AddOdSub` → LookupJob → 实盘刷新最新价 → HedgeOff 时 CloseSideOrders → `OnOrderChange` → ProcessOrders → FinalizePairRotation。
- execution 支撑的管理器（`TSOrderMgr` 的 `deliverPending`）不经上述订阅，自行派发：`strat.FireOdChange` → （Hub 先 `refreshJobForCallback`）→ `applyHedgeOff`（`HedgeOff` 策略在入场成交事件上平掉反向订单，`CloseSideOrders`，标签 `core.ExitTagHedgeOff`）→ `OnOrderChange`，整段在 `job.WithOrderEvent(事件ID, …)` 内执行；随后 `flushCallbackOrders` 在管理器互斥锁之外立即提交回调里排队的请求并收尾轮出的 pair（`ProcessOrders` 的递归调用在 drain 进行中立即返回，由外层 drain）。请求的命令 ID 由事件 ID 派生，投递在确认（`AdvanceProjection`）前崩溃重放时复用同一 ID，不会重复下单。
- Hub 投递所有权（`ts_order_projection.go` 的 `hubDeliveryOwner`、`acquireDelivery`/`releaseDelivery`）：折叠投影（`poll`）与执行策略回调（`deliverPending`、`deliverDrops`）同属一个所有权，同一时刻只由一个协程持有，持有者以协程 id 记录（`hubGoroutineID`，取自 `runtime.Stack` 的首行）。其他协程（`run` 的定时轮询、行情回调、API 调用）在 `acquireDelivery` 中等待持有者释放后再做自己的工作，因此每个公开调用返回时，调用前已提交的事实都已折叠且回调已执行；等待期间管理器关闭则返回 `ctx` 错误。持有者自己经回调重入（`deliver` 内 `flushCallbackOrders` 提交的请求，或策略在回调里直接调用管理器）时所有权嵌套、不等待，由段标志决定行为：`polling` 为真时内层 `poll` 直接返回（外层 `poll` 继续折叠），`draining` 为真时内层 `deliverDrops` 直接返回（外层 drain 取走新入队的丢弃项）；在 `poll` 之外的丢弃回调里触发的 `poll` 照常执行。回调因此不会并发、不会乱序。等待所有权和执行回调时都不持有 `m.mu`；回调不得阻塞等待另一个会调用管理器的协程。
- 未成交入场的终止（`biz/orders/ts_order_entry_end.go`）：`SimBroker` 对入场后未成交即终止的订单只触发 `OdChgExitFill`（`Status == Delete`，`ExitTag` 为原因），Hub 路径与之对齐，不发同一转换的 `OdChgOrderChanged`（`poll` 对已终止未成交 lot 的 `OrderState` 事件不投递）。原因→标签：限价超时（owner 定义 `Entry.State == Expired`，或定义已消失且请求带 `StopBars`）→ `core.ExitTagEntExp`；OCO 败者（owner 的 `oco-*` 接受事件，或机器人 `/oco` 撤销）→ `oco_cancel`；策略对未成交入场的出场请求 → 该请求的 `Tag`（按事件命令 ID 在 journal 的 `Commands` 中取；与回测一致，只有此情形额外调用 `m.callback`，其余原因只触发策略回调）；owner 终止（隔离，接受事件带 `Rejected` 码）→ `force_exit`，码入 `Info["status_msg"]`；无法判别 → `force_exit`（`status_msg` 为 `entry ended`）。原因在重放接受事件时记入 `HubProjectedLot.EndTag/EndReason/EndCancel/EndMS`；整页回放完成后 `MarkEntryEndLocked` 判定“持仓为零、无成交且定义已撤销/消失”，管理器在提交入场后自建的占位 lot（`HubProjectedLot.Provisional`，尚无任何已回放的 owner 事件）不判定为终止——提交前取得的旧投影页可能在占位建立后才被应用，其中查不到该 lot 的定义；该 lot 的首个回放事件清除标记。同一次 `saveLocked` 写入 `EndNotified` 与 `PendingDeliveries`（ID `end/<策略>/<lot>`），经 `deliverPending` 派发，因此重启/重放后恰好一次。升级前的 journal（无 `EndNotifyInit`）首次整页回放只标记已终止的 lot，不补发。部分成交后撤销剩余部分不属此情形（视图为 `FullEnter`）。开放订单注册表仍保留这类 Delete 视图（带 `ExitTag` 与未成交的出场腿），但 `publishJobsLocked`/`refreshJobForCallback` 只发布 `Status < InOutStatusFullExit` 的订单，`CloseOrders` 跳过终态，所以它不会作为开放订单出现在策略的订单列表中。
- Hub 管理器丢弃的入场（`enter`）：尺寸不合规（`size_rejected`）、阶梯/OCO 无法表达（`ladder_unsupported`）→ `fatal_err`；owner 拒绝入场（`sendLocked`，含重启时 `ResumeCommands` 重发被拒）：`venue_minimum` → `fatal_err`，其余封闭码（`risk_limit`、`limit_off_tick`、`spot_short`、`self_cross`、`account_not_ready`、`stale_entry`，以及账户开仓闸门的 `entries_closed` 与下单速率熔断的 `order_halted`）→ `force_exit`。管理器合成 Delete 状态订单（请求的品种/周期/策略/方向/入场标签/请求数量与价格，已分配时含订单 ID，`Info["reject_code"]`、`status_msg` 为原因）写入 journal 的 `EntryDrops` 发件箱，`enter` 在 `m.mu` 之外经 `deliverDrops` 派发 `OdChgExitFill`（先派发后移除；在投递所有权下执行，其他协程正在轮询或派发时等待其结束再派发剩余项，所以 `enter` 返回时自己的丢弃回调已执行；drain 不嵌套；回调内排队的请求由所在的 `ProcessOrders` drain 或 `deliver` 内的 `flushCallbackOrders` 提交）；`poll` 开头也会派发遗留项（重启后）。回测里不产生订单也不回调的准入拒绝（`max_open_orders`/`max_simul_open`、禁入开关、亏损停止暂停，owner 的 `admission_limit`）在 Hub 保持静默，`enter` 仍返回 `nil, nil`。
- `RemoteCommandService.CloseOrders` 跳过已处于终态（`Status >= InOutStatusFullExit`）的订单：execution 路径的开放订单注册表保留终态投影。
- 仪表盘订阅接收本地订单提交与成交、内嵌与 Hub 时序订单投影通知。内嵌与 Hub 时序投影同时对携带账本分录的事实发出余额通知，本地成交也提示刷新余额。Hub 正常轮次在订单视图更新后发送该页通知，ACK 失败时仍发送已观察到的事实。按运行时及账户隔离订阅，使用投影事件 ID 和订单身份做有界去重，积压时断开订阅以便重新查询快照。 无事件订阅的进程只检查原子计数，跳过订阅表与发布锁，钱包余额同步跳过比较。

### 4. 策略意图进入订单管理器

- 策略入场请求（`strat.EnterReq`）：`ts_order_enter.go` → `BridgeEntryReq`（`biz/orders/intent_bridge.go`）：Amount 优先，否则 LegalCost，再否则 StrategyNAV×StakeNAVFraction×CostRate（CostRate 为 0 视为 1；`StakeNAVFraction` 来自 `stake_pct/100`，为 0 时取 `stake_amount ÷ 该策略资本`，资本 = `entry/ts_capital.go:timeSeriesCapital`：单策略为账户初始净值 × `capital_weight`，多策略按权重划分、未设权重者平分剩余；同账户有多个时序策略时，未设权重的策略 `stake_pct` 按「账户初始净值 ÷ 策略本金」放大以保持相对账户资本（上限为该策略全部本金；纯时序回测仍是单一共享钱包），见 `entry/engine_mixed_live.go`）；入场时策略 NAV = 策略合成现金 + 该策略各 lot 的 `VirtualLot.EquityValue(中间价)`，`TSOrderMgr` 在回放与实盘同口径（现金结算品种的 lot 加市值，永续等于未实现盈亏）；超出 MaxNotional 报错（不截断）；`Intent.Evaluate` 校验。出场：`BridgeExitReq`先 `ExitSelection.Select`，再按 Amount（先减持仓再撤挂单）或 ExitRate 计算。 按成本定量时用订单价（`sizingPrice`）：等待中的限价/触发价按该价，市价或已穿越市价的限价按参考价（与 `SimBroker` 的 `EntryInitPriceWith` 一致）；名义上限与场所最小名义同口径。
- 时序命令桥：`ts_order_mgr.go` → `BridgeTimeSeriesEntryCommand`（`time_series_command_bridge.go`）复用 `BridgeEntryReq`，清空 StopBars/CreatedBar（由 owner 按持久化 feed 进度绑定）；出场 `ts_order_mgr.go` → `BridgeTimeSeriesExitCommand`。命令在重试间必须保持稳定的 lot 与 CommandID。 请求未指定 `OrderType` 且配置 `order_type` 为限价类时，`enter` 默认补上限价类型与 `DefaultLimitPrice`；纯触发入场（`Stop > 0 && Limit == 0`）不补，保持触发后市价，避免变成限价贴近现价、触发后永远无法成交的 Stop-Limit。

### 5. 回测/模拟撮合（SimBroker）

- 子周期观察进度以品种和周期为结构化键，保存该流已观察到的最晚收盘时间。
- `odmgr_local.go:UpdateByDataSeries` → `fillPendingOrdersAll`（回调中新开单，最多 30 轮）→ `FillPendingOrdersPass`（经 `SimBroker.EffectiveMatchTimeFrame` 解析 `refine_tf` 子周期或决策时钟（见下“辅助周期决策的因果撮合”）撮合，若合成单测未推送子周期 bar 则自动回退主周期且不重复撮合；经 `sim.OHLCProfile.MatchPendingGuarded` 以**原始价**（喂入价 ÷ `AdjFactor`）撮合，`marketState` 提供 bar 自带的 `limit_up`/`limit_down`（缺失/NULL = 不设防）、品种日历的时段状态与停牌状态：封涨停的买单、封跌停的卖单、非交易时段与停牌 bar 不成交，同一根 bar 内多笔非 OCO 待成交挂单按 `(fill.TimeMS, fill.Rate, origIdx)` 时间先后顺序成交，bar 内由 `OnOrderChange` 新建的挂单经 `OHLCProfile.matchMidBarPending` 仅在创建时刻加 `bt_net_cost` 之后的剩余 bar 路径上按严格因果序匹配；待成交子单在 `evt.EndMS <= CreateAt`（如收盘时刻创建、而 refine bar 恰在该时刻结束）时跳过该 bar，下一根 bar 才撮合；`SimBroker.UpdateByDataSeries` 在入场未成交（`Status < InOutStatusPartEnter`）时不推进跟踪止损；支持 `Stop-Limit` 先按触发价激活再按限价成交或转为挂单；对同一 `(Account, Symbol, Strategy, OCOGroup)` 的待入场挂单组由 `matchOCOPendingGroup` 按 bar 内 OHLC 路径触发先后选出最早成交腿并由 `cancelOCOSiblings` 立即撤销其余未成交兄弟单）→ `fillPendingEnterWithBar`（`bookEntry`：`AccountLedger.CheckEntry` 准入与定量 → `FillEntry`，随后 `od.ResolveTakeProfits`）或 `fillPendingExitWithBar`（`bookExit`：`CheckExit` → `FillExit`，`finishOrder`）。账本拒绝的入场单以 `Info[Reject]` 记录原因并取消（`rejectEntry`：`localExit` 后触发 `OdChgExitFill`，与 `EvtOrderRejected` 并行；限价入场超时、OCO 败者、策略撤销同样触发 `OdChgExitFill`，回归 `biz/trader/order_end_notify_test.go`）；账本拒绝的出场（如 T+1 未到可卖）撤销本次出场，订单保持持仓。
- 待成交入场单与出场单的候选成交价为 NaN 或 ±Inf 时，`SimBroker` 在更新订单或钱包、调用价格精度或计算费用之前返回错误。错误包含标的、候选成交价、成交时间，以及有 bar 时的时间、OHLC 和成交进度。非 OCO 的已匹配挂单在按序执行且通过价格校验后清除入场触发价。OCO 组在排序或更新组内订单前校验所有已匹配候选的成交价。
- 止损止盈与阶梯止盈：`TryFillTriggers` → `MatchProtection`；若配置多级 `TakeProfits`（`ormo.TPLadderState`），按入场成交均价解析 `Val/Rate` 并按盈利方向由近及远逐级触发，部分平仓经 `CutOrder` 切分退出并在 `MoveSLToBreakeven` 为真时调用 `InOutOrder.TightenSLToBreakeven` 将剩余仓位止损收紧至不差于入场均价，随后在同一 bar 剩余价格路径上继续评估后续止盈级或保本止损。`TryFillTriggers` 接收完整撮合 bar 与起始进度 `afterRate`，未开启 `bt_legacy_intrabar` 时在内部裁剪剩余段，并把剩余段内的成交进度换算回整根 bar；保护单成交时间不早于订单入场成交时间。
- bar 内歧义裁决（`bt_intrabar_policy`，`config.Config.IntrabarAdverse()`，`bt_compat: v0.9` 恒为 legacy；`runtimeOrderConfig.IntrabarAdverse`）：默认 `adverse`；`legacy` 的合成路径按 bar 颜色排序（`OHLCProfile.PriceRange/MarketRate`，颜色含收盘信息）。`adverse` 的悲观窗口以 `bt_intrabar_adverse_tf`（周期 A，`Config.IntrabarAdverseTF()`，默认 5m，`bar`/`0` 为空串＝整根 bar；`runtimeOrderConfig.adverseTF/adverseSecs`）为分辨率，按撮合 bar 周期 T 分三档（`adverseModeOf`，`biz/orders/odmgr_adverse.go`）：T == A（或 A 为整根 bar）→ 整根 bar；T < A → 不施加裁决（`adverseOff`，legacy 顺序，`refine_tf` 细化后的撮合落在这里或上一档，不重复悲观）；T > A → 子 bar 窗口（窗口是 T bar 内首个其价格范围包含入场价〔成交价，按滑点放宽〕的 A 子 bar，`adverseEntryIndex`：只看库内数据，不用合成路径给出的入场时间，因为真实止损可能早于该时间；重放止盈档后从该档成交时间所在子 bar 起扫描）。`runPendingAction` 对 bar 内入场成交且档位非 off 的订单置 `fullBarAfterEntry`（并经 `barActionItem.fullBar` 带到 `followProtection` 产生的 actTrigger），`followProtection` 与 `triggerStep` 调用 `adverseStopFill`。整根 bar 档：常规匹配未命中止损时用整根 bar（非入场之后的剩余路径）匹配止损，命中则以止损价、紧随入场的成交进度（`max(入场进度, 止损进度)`）成交，且优先于同 bar 止盈。子 bar 档（`adverseSubFill`）：读入场 bar 内 A 周期的库内 K 线（`adverseSubBars`：`SubBarSource`/默认 `deps.ConnFor` + `series.GetSeries`，按 (sid, bar 时间, T) 缓存；只在止损/止盈价落在入场 bar 范围内时才读，无入场的 bar 不读），该子 bar 的整个范围对止损悲观（合成入场时间落在该子 bar 内时，止盈只看其后的剩余路径；止损优先），其后的子 bar 逐根按各自路径匹配止损/止盈，结果替换常规匹配（可以是“均未触及”）；成交进度/时间用 `OHLCProfile.RateAt/TimeAt` 换算回 T 的坐标。A 周期缺根（固定时长网格上数量不足 `(T 起止)/A`）或极值与 T 的 bar 不吻合（容差 `adverseSubBarTolerance`）时，先用 1m K 线补齐缺失的 A 桶（`mergeAggregatedSubBars`：按 A 边界对齐，只用完整的 1m 序列聚合，A 为 1m 或不是 1m 整数倍时不聚合）；仍不完整、无存储、周期不整除，或没有任何子 bar 包含入场价（按订单计一次，`noteNoEntryBar`）则退回整根 bar，并计入 `PathStats.AdverseFallbackBars`（`AdverseWindowStats`；distortion 告警 `ADVERSE_FALLBACK_WHOLE_BAR`）。`adverseArmTrailing`（`peekProtectionMatch`、`followProtection`、`triggerStep` 开头调用）对追踪止损做同类裁决：窗口触及激活价（`OdInfoActivePrice`）、同窗口触及其后的止盈价、且未触及已武装的止损时，以激活价调用 `UpdateTrailing` 提前武装追踪止损（止损价 = 激活价×(1-回撤)），之后按普通止损匹配（止损优先于止盈）；本 bar 入场的订单在子 bar 档以入场子 bar 为窗口，已持仓订单仍以整根 bar 为窗口（不读子 bar）。已持仓订单的止损/止盈匹配与 legacy 路径（`bt_legacy_intrabar`）不受影响。测试：`biz/trader/intrabar_policy_test.go`、`biz/trader/intrabar_adverse_tf_test.go`（注入 `SimBroker.SubBars`）。
- 限价超时：按 `OdInfoStopAfter` 调 `localExit`（`ExitTagEntExp`）。`applyEntryLimitInfo` 对限价/Stop-Limit 入场单在 `StopBars` 为 0 时取 `stop_enter_bars`；只有触发价（`Stop`）而无限价的纯 Stop 入场单只在显式 `StopBars > 0` 时登记 `OdInfoStopAfter`，不套用 `stop_enter_bars`，`expireStaleLimitEntries` 对这类订单（`od.Stop > 0` 且带 stop-after）同样按到期撤单，与 Hub 路径（`create.StopBars` 与限价无关）一致。
- 按数量/比例部分平仓时先平哪个订单（`compareExitOrders`）：止盈或只退已入场时按已入场价值降序；否则先按未成交价值降序，再按已入场价值升序、入场时间、ID。价值按 `InitPrice` 计：现货与正向为 数量×价格（比较精确到分），反向（币本位）为 张数×面值/价格（结算币，精确到 1e-8；未成交订单还没有账本估值项时面值取市场 `ContractSize`）。
- 回调三处触发：`FillPendingEnter`、`fillPendingExit`、`TryFillTriggers` 在 `SimBroker.withSimFillContext` 中以当次模拟成交时间与成交价作用域触发 `callBack(od, isEnter)` 与 `strat.FireOdChange`（`biz/orders/odmgr.go:fireOdChange`，管理器未绑定策略状态时不派发），随后恢复当前 bar 收盘时钟与价格，使 `OnOrderChange` 内追加的反向限价单/平仓单具备因果创建时间戳且无前视泄漏。`SimBroker.canClose` 按 `baseMatchTimeFrame`（撮合周期，若本次退出请求带更细的 `DecisionTF` 则取之；或模拟撮合回调态 `inSimOrderMatch`）判定可平仓时点：入场成交后已交易 0.9 根 bar（按成交时刻起算，所以 bar 内第 30 秒之后成交的限价单要晚一根 bar 才能被策略 `Exit` 平掉；这是有意的最短持有保护，非撮合 bug）。
- 辅助周期决策的因果撮合（回测）：订单撮合只用决策时刻之后才形成的 bar。策略在辅助（Info/`Ref`/`OnBatchInfos`）周期回调里 `Enter/Exit` 并调用 `orders.ProcessJobOrders` 时，回调期间 `strat.ExecState.DecisionTF` 为该事件周期（`trader.go:onAccountInfoSeries`、`jobs.go:withDecisionTF` 经 `engine.Job.WithDecisionTF` 设置）；`processJobOrders` 取出请求时把它写入 `EnterReq/ExitReq.DecisionTF`，若比订单当前撮合周期更细，`SimBroker.stampDecisionTF` 记录该 `(策略, 品种)` 的**决策时钟**（取最细者）并开启该周期的撮合开关。此后 `baseMatchTimeFrame = min(refine_tf, 决策时钟)`，该 `(策略, 品种)` 的所有订单（含主周期回调创建的入场单与止损/止盈）都在该周期 bar 上撮合，成交价取自决策时刻之后的细周期 bar，成交时间戳与所用价格同一时刻，且不再出现“按已收盘整根粗 bar 的 O/H/L/C 合成路径定价、却把时间记成回调时刻”的前视。决策来自其他品种的辅助序列、本品种没有该细周期 bar 时（`EffectiveMatchTimeFrame` 回退到粗周期），在 bar 内（`CreateAt ∈ [bar.TimeMS+1s, bar 结束)`）创建的订单由 `SimBroker.deferToNextBar` 跳过该粗 bar，下一根 bar 的开盘才撮合。仅在辅助周期回调中调用 `Enter/Exit` 而不调用 `ProcessJobOrders` 的请求，在下一次主周期 `ProcessOrders` 取出，创建时间即主周期 bar 收盘，天然因果。不带决策周期的订单（主周期回调、没有 Info 订阅的策略）撮合不变，回归 `biz/trader/decision_tf_test.go`、`bt_baseline_test.go` 金样。`bt_compat: v0.9` 不复现旧的前视行为。
- 同 bar 内资金校验的因果序（回测）：各品种的 bar 事件按品种依次撮合，先处理的品种可能在 bar 内较晚的时刻止盈/平仓并释放保证金，而后处理品种在 bar 开盘附近的入场校验不应看到这笔尚未发生的资金。`SimBroker.bookExitWith` 在回测中记录每次平仓使账户可用资金（`AccountLedger.FreeFunds`，基准币）的增量与成交时间（`AccountLedger.NoteRelease`，保留 2 天）；`bookEntry` 在 `CheckEntry` 前用 `SetEntryAsOf(fillMS)` 声明入场成交时间，保证金品种的可用资金扣除成交时间晚于入场的释放额（`releasedAfter`），之后清除。成交价、成交时间戳与平仓顺序都不变，只有资金校验的可见性按时间排序；同 bar 内没有资金竞争的场景结果不变。现金品种（`li.Cash`，T+N 可用资金）未纳入。回归 `biz/trader/decision_tf_test.go:TestSameBarTakeProfitDoesNotFundEarlierEntries`。
- 同 bar 内入场资金校验的标记价与现货释放（回测）：已处理品种的标记价（`LedgerInst.marks`，由 `ObserveBar` 记录最近 4 个收盘与其 bar 结束时间）是该 bar 的收盘，后处理品种在 bar 开盘附近的入场校验不可知。`CheckEntry` 在 `SetEntryAsOf` 生效时，对保证金（全仓）持仓按“入场成交时间之前最近一次已观测收盘”重估可用资金（`markCorrection`：对 `positionExposure` 在现价与时点价下的未实现盈亏与初始保证金做差；该 bar 内才开出的仓位在其首个收盘前按成本价计，反向合约与逐仓不修正），单品种、无跨品种竞争时没有晚于入场时间的收盘，修正为 0（`maxObsMS` 快路径，不增加耗时）。现货（`li.Cash`）的卖出释放现金同样记录（`NoteCashRelease`，按结算币种），入场校验扣除成交时间晚于入场者。策略在事件收盘时刻读取的 `Equity()` 与强平判定使用的标记不早于未处理品种的上一收盘，不含未来价格，保持不变（盘中强平仍不模拟）。回归 `TestSameBarCloseMarkDoesNotLendFundsToEarlierEntry`、`TestSameBarSaleDoesNotFundEarlierPurchase`。`bt_compat: v0.9` 同样生效。
- bar 内合成路径的价格范围：`OHLCProfile.PriceRange/MarketRate` 的预回调幅度 `pa` 取 `0.3×(O-L)`（阳线，向上）/`0.3×(H-O)`（阴线，向下）并夹到该方向可走的距离（阳线 `min(.., H-O)`，阴线 `min(.., O-L)`），路径因此始终在 `[Low, High]` 内且单调分段；`LegacyIntrabar` 的 `pa=0` 不变。回归 `TestPriceRangeStaysInsideBar`（随机 OHLC 与 rate 下价格及剩余高低点不出界）。`bt_compat: v0.9` 同样生效。
- 入场后保护单的同 bar 时序（回测）：`runPendingAction` 在入场成交后不再同步调用 `TryFillTriggers`，而是 `followProtection` 用与 `triggerStep` 相同的路径切片（入场 `fillBarRate` 之后）预判止盈/止损命中；命中且可成交时生成带 `afterRate` 的 `actTrigger`，按其价格路径位置（`compareBarActions`，与 `sortBarActions` 同序）插回当前 bar 的剩余 action 队列，使 `OnOrderChange(ExitFill)` 发生在路径时间点，策略在其中撤兄弟挂单不会早于兄弟单本应成交的时点（兄弟 Stop 单先成交）。未命中/不可成交时仍立即 `TryFillTriggers`（保留 Hit 标记副作用）；冻结回放顺序或无 evt 时保持同步。无同 bar 竞争的订单序列与原先一致；释放记账仍在实际成交时间（`NoteRelease`）。回归 `TestProtectionFillOfNewEntryDoesNotCancelEarlierSibling`。
- 可立即成交限价单的 maker/taker（回测）：`EnterOrder`/`exitOrder` 下单时若限价已穿越下单时参考价（买价>=参考价/卖价<=参考价，参考价为 `priceSafeExp`/`priceExp` 的当时价；带 Stop 的入场不判定）记 `OdInfoMktLimitEnter/Exit`；成交时 `takerLimitFill` 对此类订单若成交价不等于限价（即以开盘/市价成交）则按 taker 费率、叠加 `bt_slippage_bps` 不利滑点（不超过限价、不出 bar 范围）并记 `OdInfoTakerEnter/Exit`；挂单后价格回落、以限价成交的仍为 maker。止盈限价与挂在价外的限价单不受影响。回归 `TestMarketableLimitPaysTakerFee`。
- bar 网格（`biz/orders/bar_grid.go`）：订单管理器里的 bar 结束时刻取 bar 自身的 `EndMS`，“N 根 bar 之后”按品种日历期望的 bar 计数，不用 `TimeMS + tf` 或 `N × tf`。`barRoundMS`（开仓轮次键，`max_simul_open` 按轮计数：`nowMS` 时尚未收盘的 bar 的标签，收盘时刻即下一根，午休/夜间/周末后也是）、`barsAheadEndMS`（`stop_enter_bars`/`EnterReq.StopBars` 的 `StopAfter`：`nowMS` 起第 N 根开始交易的 bar 的结束时刻，已在交易的 bar 不计）、`barsElapsed`（`canClose`：两个时刻之间交易过的 bar 数，首尾两根按其交易时间占比计）、`SeriesEndMSForMatch`/`seriesBarOpenMS`（事件缺 `EndMS` 时按日历取结束；日线及以上的 bar 从首个时段开始，夜盘时早于标签）、`gapConfirmDelayMS`（见 `06_execution.md`）。全天候品种（及无品种时）逐值等于原 epoch 公式。`ormo.InOutOrder.SetEnterLimit` 重算 `StopAfter` 与 `KeyAlign` 仍按固定周期。
- 跨数据缺口的待成交单从首根可用 bar 的开盘时刻起参与撮合。开盘前已满足延迟条件的市价单以该 bar 开盘价作为滑点前价格，限价单和止损入场单从该 bar 的进度 0 开始检查触发。
- 无自定义标签的止损出场，标签沿用 v0.9.7 语义：候选成交价处按订单方向的价差结果扣除入场/出场手续费后 `>= 0` 为 `sl_take`，否则 `stop_loss`；不含资金费与账本收益，且不改写订单利润字段（`SimBroker.stopExitIsGain`，回归 `TestStopExitTagIgnoresFunding`）。
- 滑点：`SimBroker.ohlcProfile()` 按 `bt_slippage_bps` 构造 `OHLCProfile.SlippageBps`；市价单、市价止损入场、止损/止盈出场及强平类出场（`ExitAndFill`）、运行结束的最终平仓（`CleanUp` 的 bot_stop，`planPendingAction` 无 bar 分支按最后价）按不利方向加滑点，止损不优于开盘跳空价；限价单不加滑点。
- 资金费：真实结算点（存储表 `funding_rate_8h` 或回放流的 `funding_rate`，`RecordFundingSeries`/`loadFunding`）登记到账本（`AccountLedger.ObserveFunding`，同一时刻去重），由 `SettleEmitter` 按结算时刻的持仓、以最近收盘价为标记价的名义价值入账（多头正费率扣款、空头收款），`OnLedgerEvent` 按数量归属到该品种的未平订单 `OrderLedger.Funding` 并写 info `funding`、`funding_mode=real`。结算按成交时刻归属：账本时钟只推进到 bar 起点（`advanceLedger`），而成交时刻落在 bar 内（收盘决策的市价单在下一根 bar 开始后 `bt_net_cost` 秒成交，触发单在 bar 中途成交），且场所结算时刻带毫秒级抖动；因此 `bookEntry`/`bookExit` 记账前先调 `settleFunding`（`AccountLedger.SettleFundingTo` → `SettleEmitter.AdvanceFunding`）结清该品种截至成交时刻的结算点，使一笔订单恰好承担 `(入场成交, 出场成交]` 内的结算：入场成交之前的结算点遇到空仓不入账，出场成交之前的结算点记给出场前的持仓。`loadFunding` 在品种首次注册时登记账本时钟（`AccountLedger.ClockMS`，当前 bar 起点）之后的全部存量结算点，而不是当前时刻之后的：注册发生在 bar 结束后，首笔成交却落在 bar 内。品种首笔成交所在的 bar 尚未结束、还没有收盘价时，账本把首笔成交价交给发射器（`SettleEmitter.ObserveFill`，`bookTrade`）作为资金费的备用标记价（不是收盘价，不影响估值与 `LastPrice`），使该 bar 内持仓经过的结算点按入场成交价计入而不是因无标记价被跳过。两次成交之间的结算点由下一根 bar 的 `advanceLedger` 入账，标记价是该 bar 之前最近一根的收盘价。存量结算只读到回测截止（`< TimeRange.EndMS`）。品种没有真实结算记录时，出场腿经 `settleApproxFunding` 按 `bt_funding_apr` 计 `入场名义 × 年化 × 持仓年数`（多头支付、空头收取；`bt_legacy_approx_funding: true` 时只扣多头），以现金入账并标 `funding_mode=approx`。资金费不并入出场手续费：`Exit.Fee` 只含规则集算出的费用，资金费是 `Profit` 的独立项。
- 数据空洞与退市（`bt_gap_bars>0` 且非实盘）：`Trader.feedClosedSeries` 在登记新 bar 价格前调用 `guardBarGap`——上一根 bar 结束到新 bar 开始的缺口同时超过 `bt_gap_bars` 个周期与 `bt_gap_min_hours`（默认 48）小时时，该标的未平订单以最后已知价格强平（tag `data_gap`）；`sweepDelistedAll` 每 6 小时模拟时间扫描一次，按同一规则把数据已终止的标的强平（tag `delist`），`CleanUp` 开头也会执行。`delist` 成交时间取该标的最后有效 bar 的时间（`PriceState.GetLastBarTimeAt`），保证金、持仓时长与 `max_open_orders` 槽位随之释放；`data_gap` 在数据恢复时触发，成交时间为 `min(最后 bar + 确认延迟, 恢复时间)`（`gapFillTime`；确认延迟 = `max(bt_gap_bars×周期, bt_gap_min_hours)`），不早于最后 bar。成交价由 `applyExitPolicy` 决定：`data_gap` 取最后收盘价与缺口后首根开盘价中对持仓更差者（`ExitReq.GapNextOpen/GapRecoverMS`），`delist` 取最后收盘价再按 `bt_delist_penalty_bps` 向不利方向偏移；之后仍叠加 `bt_slippage_bps`。缺口按品种交易日历计（`BarGapExceededOn`，`biz/orders/bar_gap.go`）：全天候品种是上述墙上时间公式；时段日历只数日历期望的缺失 bar（`orm.MissingBars`），午休、夜间、周末、节假日不触发，时段内缺 bar 超过 `bt_gap_bars` 根且墙上时间超过 `bt_gap_min_hours` 才触发；模板日历（节假日未知）整日缺失不计。
- 入场后伪时间 +1ms（`makeLocalAfterEnter`），使同一时刻的多笔订单有确定的先后。
- 账本事件：每根 bar 先 `advanceLedger`（把 `SettleEmitter` 到期的事件写入账本：换日、期货逐日盯市、资金费、隔夜利息、分红除权/派息、拆股、配股、到期/退市现金了结、付息，见 `06_execution.md`），撮合后 `observeClose` 记录原始收盘价与结算价。账户无任何未平订单时 `Trader.feedClosedSeries` 仍对 `SimBroker` 调 `UpdateByDataSeries(nil, evt)`，账本照常随时钟推进（换日、T+N 资金交收、派息）。品种由首笔订单懒注册，注册时立即按当前 bar 起点（`AccountLedger.ClockMS`，由 `Due` 记录）推进发射器，使其日历的当前交易日在首笔成交之前确立（否则首次换日会把当日开的仓误记为昨仓并提前解除 T+N 卖出锁）。公司行动来自 `engine.State.AddAdjEventSub` 的 `orm.AdjEvent`（`ObserveAdjEvent`）。拆股按 `ShareRatio` 重述订单数量与均价；到期/退市以结算价无手续费平掉订单记录（tag `expiry`/`delist`）。
- 强平：`checkLiquidation` 在账户权益（按各持仓杠杆计）跌到维持保证金时触发（`AccountLedger.LiquidationDue`）；账户无法估值（缺标记价或汇率）时不强平并告警。

- **每根 bar 的固定开销规则**（回测热路径，基线 `BenchmarkBacktestBaseline` 与 `BenchmarkSessionMarket*` 守护）：账户解析一次放进 `accountRunSet`（`feedClosedSeries`、串/并行分发、`observeAccountsEquity`、`feedReferenceKline`、空洞守卫、换月路径都遍历它，每 bar 零 map 查询、零 `registryMu`，换月路径也不复制管理器 map；注册表、钱包、`Orders.Reset`、账户数或账户名映射变化才重建；实盘动态加入账户时 `SetOrderManager`/`Wallet` 创建会提升 `TradingState.ver`）；`Trader.feedClosedSeries` 的各账户未平订单是栈上小切片（`accountOrders`，按快照下标索引），没有订单结束时直接复用有序快照而不是复制；`feedAccounts` 只在实盘日志里统计本品种订单数；`barCtx` 按值传递且不持有调用方栈指针，串行路径无分配，`fanOut` 仅在并行策略下创建；`FillPendingOrdersPass` 的动作表、OCO 去重键与候选集用栈缓冲，排序用 `slices.SortStableFunc`；策略作业名排序用栈缓冲；订单变更订阅回调经 `CachedOpenOrders` 复用上次排序；`VenueBalances.accountMetrics(…, wantAvailable=false)` 让每根 bar 的权益高水位观察不计算可用资金（`FreeFunds`）；账本标记价经 `LedgerInst.closeRef` 直接读发射器的收盘价单元，不按 id 查表。期望的拒绝（`open order disabled`/`close order disabled` 与 `OpenOrder/CloseOrders` 的参数校验）返回不带调用栈的 `*errs.Error`（`errs.NewMsgNoStack`；哨兵错误在包内共享，调用方不得包装或修改），避免每根 bar 一次的栈捕获开销。`orm.BarFamilyFor` 对加密/无资产类别直接返回加密族，`ResolveOHLCV` 逐字段读取，不扫规则表。账本权益仍随持仓数线性：每根 bar 若有持仓的标记价变化就重估全部持仓（`Book.Value`），50 个同时持仓的会话市场里这是单根 bar 成本的主要部分。

### 5a. 多市场与下单场所路由

- **账户 ↔ 下单场所**：一个执行账户 = 账户名 × 一个 broker 的一个场所会话。`accounts.<name>.venue` 指定 broker，`accounts.<name>.market_type` 指定市场类型；两者未指定时取配置中唯一的会话，多个场所或同一场所多个市场类型而账户未绑定是类型化配置错误（`config.Config.BindAccount`，`entry/account_venue.go:resolveAccountVenue` 与 `validate-config --for live` 的 `inspectVenueBinding` 共用）。账户键的 `VenueSessionIdentity` 为 `<venue>/<type>/<env>`，场所无市场类型时为 `<venue>/<env>`（`venueSessionIdentity`）。不同市场类型的会话身份不同（`binance/spot/prod` 与 `binance/linear/prod`），同一场所的现货与合约账户各有账本、journal 与发送者租约（`store.SenderIdentity(AccountKey)` 含场所会话身份与账户名）；一个账户跨会话不被支持（统一账户的钱包不由 banbot 拆分，各账户的资本与风险上限自行划分）。
- **会话**：`explicitEntrySession.ensureVenues` 为配置的全部市场建立场所会话；每个账户的 Runtime 持有全部市场（读数据），只有其 broker 的市场 `Accounts` 含该账户（`accountMarketsView`）。数据场所可以不同于 broker：品种描述取自 broker 元数据，K 线取自数据场所。
- **品种注册**（`accountUnits` / `bindingUnits`）：账户按声明逐个解析品种；`execution.instruments` 的条目只写 `id` 时由 broker 元数据 + 市场规则 profile 派生带规则的描述，写全单位时按原样使用并与元数据比对。不属于该账户市场的品种、无 broker 市场的品种（`errs.CodeNotSupport`）与账本不能承载的品种（`*ledger.UnsupportedError`：实物交割的合约（期权除外）、结算币种不同于账户结算币种、无法解析标的的期权）逐个记入 `refused` 并告警，不阻止账户启动。账户结算币种取其品种共同的结算币种，否则取 `base_currency`（`settlementDomain`）；资金费策略只在账户含永续品种时要求。
- **下单时路由**（`biz/orders/ts_order_mgr.go:RouteLocked`）：入场先查 `HubOrderBridgeConfig.Refused`，再按 `Catalog.MarketOf(品种)` → `MarketCtx.TradeExchange()` 与 `TradedBy(账户)` 判定；被拒的订单返回 `errs.CodeNotSupport`（账本原因附带 `*ledger.UnsupportedError`），记 WARN，不发送、不冻结账户，其他品种照常交易。
- **旧发送器**：生产 Runtime 的每个交易场所会话各有一个 `venue.FencedExchange`（`runtime.bindFencedVenues`），账户只在自己 broker 的会话上拥有 sender；写请求指向其他会话的账户或缺省账户不在该场所交易时返回 `errs.CodeParamInvalid`。
- **仍限单一场所**：混合回放（`replayMixedEngines`）、K 线维护类命令行工具（`runtimeToolQueries`、`biz/dataio/tools.go` zip 导入、复权因子计算）与 dev 接口未指定市场标签时使用 `Markets.Sole`。

### 5b. 连续合约：信号与成交分离、移仓、到期保护（`biz/rolls/roll.go`、`biz/trader/trader.go`）

- **成交落在真实合约**：策略在连续合约上运行，`Trader.contractBar` 给订单管理器当前生效合约的原始 bar（价格、成交量未调整，`Sid/Ins` 为该合约），策略仍看到连续 bar。订单、持仓、费用、账本都在真实合约上。
- **移仓处理器** `rolls.RollPositions`（`SimBroker`、`TSOrderMgr` 的 `ObserveAdjEvent` 调用；回测、内嵌与远程 Hub 的实盘/dry_run 同一函数）按 `run_policy[].roll`：`auto`（默认）与 `close_only` 以标签 `core.ExitTagRoll`（`roll`）平掉旧合约订单（今/昨仓偏移按规则集，计两腿手续费）；`auto` 再以相同方向、数量、入场标签在新合约重开，止损止盈按 `PriceRatio` 换算。新入场单被持有到新合约第一根 bar 定价后才走正常准入；新腿被拒时策略收到带入场标签的 `EvtOrderRejected`，旧腿保持已平。`manual`：只更新映射并投递 `EvtContractRoll`，订单留在旧合约。
  - **回测旧腿**（`biz/orders/roll_close.go`，`SimBroker.RollBook()`）：旧腿是挂在换月 bar T 的平仓单，由 `Trader.feedClosedSeries` 在 T 用旧合约该 bar 的**原始** K 线（`storedRollBar` 经 `data.RuntimeDeps.ConnFor` 取旧合约所属市场的行情会话读取）走受保护撮合（`MatchPendingGuarded`，涨跌停/停牌/时段生效），成交价为该 bar 开盘价加滑点。不成交则每根后续连续 bar 在旧合约原始 bar 上重试，至多 `markets.<label>.roll.close_retry_bars` 根（0=默认 `config.DefaultCloseRetryBars`=5，负数不重试）；用尽后按最后价强平并 WARN，策略收到 `EvtOrderRejected`（code `roll_close_deferred`）。T 无旧合约 bar 时立即按最后价平并 WARN。新腿在旧腿成交的同一根 bar 以新合约开盘价成交（入场单创建时间回填为 T 的开盘，见 `BackdateRollEntry`），旧腿未平时新腿被持有，故两腿之间既无空仓 bar 也无重叠 bar。
  - **实盘/dry_run**：数据层（`data/live/live_continuous.go`）订阅映射到的真实合约，按换月表在 bar 时间重新标注为连续序列，并与回测同一条 feeder 路径产生 `AdjEvent`、重缩放、预热重放与 `EvtContractRoll`；换月表日常同步见 `02`。移仓走统一状态机（见下“移仓状态机”）：旧腿先预检再发送，确认平仓后才下新腿，两腿之间存在敞口空档（旧腿发出到确认之间，量级为一根 bar 内）。
  - **移仓状态机**（`biz/rolls/roll_state.go`、`roll_live.go` 与回测执行器 `biz/orders/roll_close.go`）：回测（`SimBroker`）与 `TSOrderMgr`（实盘 Hub 与混合回放）共用一个驱动 `RollBook`，每个（账户、策略、`SignalSid`、旧→新合约）一条 `RollLeg` 记录，状态 `pending_close` → `closed_pending_open` → `done`/`failed`；差异只在执行器 `RollExec`（回测 `localRoll` 在旧合约原始 K 线上撮合，实盘 `LiveRoll` 预检后经 Hub 发送，在本 bar 内最多等 `LiveRoll.ConfirmWait`（零值=`DefaultRollConfirmWait`=3s）确认平仓，超时记为待定并由下一根 bar 结算）与持久化 `rollStore`（回测为内存 `MemRollStore`，`TSOrderMgr` 为日志 `RollIntents` 的 `hubRollStore`，重启后在任何状态续跑）。尝试按“交易时段内的 bar”计数（同一根 bar 不重复、其他周期的 bar 不计、休市 `out_of_session` 不计）；推迟（封板方向与平仓方向相同、停牌、时段外、可重试拒绝）每 bar 至多重试一次，至多 `roll.close_retry_bars`（默认 5）次，每次推迟投递 `EvtRollClose{stage=deferred}`；不可重试的拒绝立即失败。用尽后：回测按旧合约最后价强平（`stage=forced`，`roll_close_deferred` 拒绝）；实盘持仓保留在旧合约，投递 `EvtRollClose{stage=failed}` 与 `EvtOrderRejected{roll_close_failed}`，ERROR 告警一次，该仓位停止自动移仓（到期保护仍在）；`roll.on_close_fail: retry_next_session` 则在下一交易日重新给一轮重试。旧腿第 n 次尝试的命令 ID 为 `RollExitCommandID`（首次）与其 `-r<n>` 后缀，新腿为 `RollEntryCommandID`，重启不会重发。**换月决策读已提交状态**：`RollPositions` 只在换月 bar 读一次 Job 的订单视图，之后不重试（持仓会留在旧合约直到到期保护），所以对 `TSOrderMgr`（`PublishFreshJobs`）先把日志已提交的事实折叠进订单库并发布给各 Job，再读视图，滞后的投影不会漏掉已确认成交的旧腿。**部分成交规则**：旧腿只成交一部分时不开新腿，继续按 bar 重试剩余；终结（完成、用尽或失败）时新腿只开 `ClosedQty`（已平数量），不多开。
  - **实盘预检**（`ledger.Instrument.PreCheck`、`MarketableLimit`，`biz/rolls/roll_live.go` `QuoteOf`）：来源依次为旧合约最近一根原始 K 线的 `limit_up/limit_down`（同一交易日）、banexg 统一接口的价格限制快照（`PriceLimitFetcher`，缺失时用 `TickerFetcher` 的上下限；按 `symbol|交易日` 缓存，空结果也缓存，请求失败不缓存；无场所名分支）、最新价（K 线收盘价，没有时每次向场所读当前 ticker，不缓存：它给平仓限价定价）、停牌与时段（`calendar.SessionAt`）。已知封板（卖平遇跌停、买平遇涨停）、停牌或时段外则不发送，记一次推迟；限价未知则照常发送。可成交限价对齐最小变动价位并夹在涨跌停带内。普通实盘出入场未接入该预检（现有 Guard 已覆盖）。
  - **敞口空档与策略视角**：换月事件到达时 `EvtContractRoll` 只投递一次，`job.Facts().Mapped()` 立即指向新合约；旧腿确认平仓前持仓仍在旧合约，此后才在新合约开仓；推迟期间敞口停留在旧合约；用尽（实盘）则一直停留。
  - **Hub 托管账户**：`TSOrderMgr` 在 `initTSOrderMgr` 注册 `ObserveAdjEvent`；订单落在 `job.Facts().Mapped()` 合约上并以 `OdInfoSignalSid` 标记归属连续合约（`hubJobTarget/hubOwnsOrder/jobOfOrderLocked`），退出按 `job.Facts().ContractSymbols()`（Hub 按合约与策略选单，不按 SignalSid 过滤）。换月表命名但账户未声明（`accounts.<name>.execution.instruments`）的合约，`BindJobs` 返回 `errs.CodeNotSupport`，其余未声明合约只告警；对未声明合约下单返回类型化错误。旧腿平仓与新腿入场命令的 ID 由旧腿订单号派生（`strat.RollExitCommandID/RollEntryCommandID`），到期保护的平仓同理，重放不会产生第二笔单。
  - **重启幂等**：新腿在旧腿发出前写入 Hub 日志（`HubRollIntent`，`RollIntents`），入场请求有结果后标记 `Placed`。进程重启后第一根实盘 bar 由 `ReconcileRolls`（`biz/rolls/roll_reconcile.go`，`engine.State.FirstRollCheck` 保证每进程每序列一次）按状态重建：仍有未平订单在生效合约以外的合约上（生效时间后重启：预热吸收了换月点，没有事件），用 `engine.State.RollPath` 从换月表重建 `AdjEvent` 并运行同一处理器；日志里未完成的新腿重新持有（`StratJob.HoldRollEntry` 按 CommandID 去重）；使用状态机的管理器以记录本身续跑，不重放该路径。生效前重启无需处理，换月事件照常到达。
  - **股票/企业行动结算**：内嵌 Hub 账户（`LocalAccount`）经 `exacct.SettleHost`（`execution/account`）处理除权与日历日切（`ts_settle.go` 的 `TSOrderMgr.SettleHost`/`observeLedgerBar`，每根已收盘非预热 bar 调 `host.ObserveBar`）；远程 Hub 账户用同一个 `SettleHost`，只是 apply/source 换成 `exacct.RemoteSettle`（`/v1/settle-event`、`/v1/settle-state`），投递失败时宿主降级（`TSOrderMgr.SettleHealth`、`orders.BoundSettleHealth`，状态接口与日志可见）并每 5 秒重试，启动时 `checkSettleTransport` 探测协议版本（`ErrSettleUnsupported`/`ErrSettleProtocol` 为启动错误）；没有 `SettlePort` 的测试替身端口只告警一次。
  - **纸面场所的行情状态（paper 对等）**：策略侧的结算宿主同时是纸面场所撮合守卫的输入：每根 bar 把该品种的市场状态（bar 自带 `limit_up/limit_down` 价格带、品种状态列、日历时段）经 `paperMarketSink` 发给纸面场所，使 dry_run 与回测用同一套撮合守卫（涨跌停、停牌、时段）。落点：内嵌账户为借用账户自身（`SharedAccountBorrow.IsSimulated()` 时），远程账户为 Hub 的 `settle-market` 路由（`RemoteSettle.MarketSink()`，宿主 `SoftMarketState`：投递失败只告警并在下一根 bar 重发，不使 bar 失败；未变化的状态不重发）；仅 `env: dry_run` 生效，真实账户无此 sink（`nil`，从不是带类型的 nil）。
- **到期保护** `expiryGuard`：定期期货（`Kind` future、非 `Combined`、`Expiry>0`）有未平仓且距到期不足 `markets.<label>.roll.guard_days` 个交易日（`tradingDaysLeft`，24x7 市场按自然日；默认 1，负数关闭）时，以市价平仓，标签 `core.ExitTagExpiryGuard`（`expiry_guard`），在检测到的那根 bar 收盘价成交，不留到实物交割；账本的到期现金了结（标签 `core.ExitTagExpiry`=`expiry`）仍是现金交割合约的最后兜底。`auto` 下通常由换月表（`expiry_days`）更早移仓。
- **内嵌实盘的除权事件**：`TSOrderMgr` + `SettleHost` 经 `SettleHost.ScheduleCorpActions` 与回测账本相同的转换 `account.CorpActionsOf` 登记除权日事件（分红先记应收、派息日转现金，拆股重述数量与成本）；Hub 托管账户（内嵌与远程）经同一宿主处理。


### 6. 支持矩阵

生产实盘与 dry_run 一律经 `execution` 模块（`TSOrderMgr`、Hub、内嵌 `LocalAccount` 桥）；回测是 `SimBroker` + `AccountLedger`（`ledger.Book`，由 `TestBacktestBaselineGolden`/`TestBacktestCryptoGolden` 守护）。execution 路径不提供余额/仓位轮询、触发单校验、选币轮动 cron、钱包快照写入。配置与能力分三类：**支持**；**拒绝**（启动或请求时返回明确错误）；**忽略**（配置键被忽略，启动时由 `entry/execution_robot.go:ignoredExecutionConfigKeys` 告警，不阻止启动）。以后把某项迁入 `execution`，先读本表的迁移说明。

| 能力 | 状态 | 当前行为 | 迁入 execution 需要做什么 |
|---|---|---|---|
| 对冲（双向）持仓模式 | 支持（`accounts.<名>.position_mode`，默认 `oneway`） | 一套策略：`preflight.EvaluatePositionMode`（启动 gate、Hub 注册、`tool check-account`、Dashboard 共用）。`oneway` 只接受单向账户，`hedge` 只接受双向账户，`auto` 随账户；场所不声明 `PositionModeCaps.Hedge` 而账户为双向时报 `position_mode_unsupported`，模式未报告报 `position_mode_unknown`（失败即关闭）。生效模式为 `hedge` 时合约品种追加规则层 `position: {mode: hedge}`（`entry/position_mode.go:positionModeLayer`，Hub 机器人经 `HubInstrumentMarket.Override` 发送同一层），按多/空两腿记账，下单带 `positionSide`，banexg 在 Binance 双向模式下不发 `reduceOnly`；会话证明与品种形状不符（净仓永续配双向证明）适配器构造时拒绝。切换：Dashboard 看板「持仓模式」（POST `/position_mode`，admin 角色，经 `RemoteCommandService` 审计、账户 owner 串行执行，要求账本无持仓与在途单，切换后回读并重跑检查，返回 `restart_required`），或停机后 `tool position-mode --account <名> --set oneway\|hedge` | 持仓互相对冲时（同品种多空同时持有）账户保证金与敞口仍按净仓计；仅 Binance（含 Aster）实盘声明 `VerifyExecution`，OKX/BingX 只有检查与切换能力，无执行适配 |
| 现货与现金类品种（加密现货、股票、ETF、债券） | 支持（按品种） | 账户注册品种时由下单场所元数据与市场的规则 profile 派生账本描述（`entry/account_venue.go:accountUnits`）；`valuation: spot`，不带杠杆，做空与 T+N 可卖量由规则集裁决（`*ledger.OrderRejection`） | 借贷（保证金现货）未建模 |
| 反向与带到期日的合约 | 支持（按品种）；时序 dry_run/实盘持反向合约的账户，`base_currency` 须等于结算币（金额不做汇率换算；`resolveTSExecution` 按声明静态报 `execution_settlement_ambiguous`，`completeTimeSeriesAccount` 按场所品种复核），`base_currency` 全配置唯一，故一份配置只能交易一种结算币的反向合约 | `inverse_perpetual`/`inverse_future`/`linear_future` 由 `InstrumentFromBanexgMarket` 派生并注册；实物交割合约在 `env: prod` 注册时按品种以 `*ledger.UnsupportedError` 拒绝（`ledgerSupports`）；单腿期权与债券实盘/dry_run 均支持（标的由场所市场 `underlying` 解析，解析不到则类型化拒绝），不影响同账户其他品种 | 多腿/反向期权、组合保证金、提前行权/被指派（场所快照解释不了，对账冻结）；实物交割期权到期的入标的交割由场所快照解释（实盘设 `exercise_policy: exercise`），见 `06_execution.md` |
| 交易所原生止损/止盈/追踪 | 支持 | 入场请求的 `StopLoss/TakeProfit/TakeProfits/CallbackPct/ActivationPrice` 转为 execution 保护单；`protection_mode` 缺省随 `order_mode`：`local` 为 `software`（引擎监控），`exchange_first` 为 `native_preferred`；`native_preferred` 在单一经济 lot 独占品种且适配器证明条件单能力时挂交易所条件单，banexg 适配器目前声明无原生条件单能力（`NativeConditionalCapabilities`），故回退本地监控，请求与实际落点分别记在 `PendingOrder.ProtectionPlacement`（`Requested/Effective/Reason`）；追踪止损总是本地 | 已在 execution 内（`protection.go`、`pending_native.go`）；下单落点见 `06_execution.md`「下单策略」 |
| 单笔订单杠杆不同于账户 | 拒绝（live 与 dry_run 一致） | `TSOrderMgr` 报 `Hub leverage changes are unsupported`（与生效的账户杠杆比较，未配置时为 1）；杠杆只能在账户声明（owner 经 `SetLeverage` 应用，内嵌 provider 不支持） | 把杠杆纳入保护/准入的逐 lot 属性，并让 owner 按 lot 切换或限制 |
| 分档杠杆（按名义价值自动截断并缩量） | 拒绝 | 不自动适配；超出档位的下单由交易所拒绝并作为错误返回 | owner 读取分档表，下单前截断杠杆并按比例缩量，保证金预算同步 |
| 测试网（`env: test`） | 支持（场所有测试环境时） | 与 `prod` 同一条执行路径，账户身份、发送者租约、凭据（`accounts.<name>.test`）与通知标注都与生产分开；交易场所没有测试环境时启动报 `venue_no_testnet`，从不回落到生产主机。详见 `06_execution.md` 已知限制 |
| 保证金模式（`margin_mode`） | prod：支持（按品种经 banexg `MarginModeSetter.SetMarginMode` 设置）；dry_run：`isolated` 拒绝，`cross` 支持 | `entry/hub_robot_config.go` 仅在显式配置时把模式写入每个保证金品种的 `BanexgInstrument.MarginMode`，`BanexgAdapter.ApplyLeverage` 在杠杆之前调用 `SetMarginMode`；交易所无该能力时 `isolated` 启动报错（`cross` 视为交易所默认，忽略）；dry_run 的 `Store` 模拟账户只有全仓记账，配置 `isolated` 启动报错；现货忽略；未配置不触碰交易所 | `Store` 账户的逐仓记账（预留保证金、单仓强平） |
| 爆仓扣费（`charge_on_bomb`） | 忽略 | 告警；仅回测/模拟钱包使用 | 账本在强平事件上扣除残余保证金 |
| 资金不足时的最小开仓比例（`min_open_rate`） | 忽略 | 非默认值（0.5）时告警；仅回测账本的入场缩量使用（见「9. 账本与钱包视图」），execution 路径的数量由 `BridgeEntryReq` 与 owner 的风险预算决定 | owner 准入在预算不足时按比例缩量而不是拒绝 |
| 选币轮动（`pairlists`、`pairmgr.cron`） | 忽略 | 告警（`pairlists` 仅在没有静态 `pairs`（根级或时序策略级）或 `pairmgr.force_filters` 为真时告警）；execution 路径的 pair 在启动时固定 | 订阅计划与账本支持运行中增删品种，被移出品种的持仓平仓 |
| 动态 `UpdatePairs` | 拒绝 | 请求时返回 `pair updates are not available in this runtime…`（`strat/engine/pair_update.go`） | 同上，并把 `PairUpdateHooks` 接到 execution 订阅 |
| 致命亏损熔断（`fatal_stop`） | 支持（语义变化） | 由账户 owner 按权益回落度量并持久化暂停（`ts_loss_stop.go`），不按已平仓订单亏损求和 | 已在 execution 内；窗口与口径见 `06_execution.md` |
| 接管策略（`take_over_strat`） | 支持 | owner 对有完整证据的外部开仓/加仓自动接管（见 §10），经 `ts_order_takeover.go` 呈现为策略订单；证据不全的外部持仓保持隔离，不生成跟踪单 | 已在 execution 内 |
| 改单 | 支持 | `ts_order_edit.go` 支持限价入场/出场、止损、止盈、追踪的改单；不直接修改交易所条件单 | 已在 execution 内 |
| 仪表盘手动入场 | 支持 | 时序任务经 `engine.Of(job).SubmitEnter` 和账户订单管理器提交市价或限价请求，可附止损。`NoTrade` 和无订单管理器的只读机器人拒绝 | 使用现有时序订单桥和账户准入 |
| 仪表盘策略任务入场控制 | 支持 | 以账户、品种、周期与任务标识定位时序任务。暂停保存当前方向限制并阻止新入场，恢复还原原限制。既有挂单、持仓退出和策略回调继续处理 | 使用现有任务开仓限制 |
| `close_on_stuck` | 支持 | 延迟监控经 `CloseAccOrders` 调用账户管理器 `ExitOrder`，只覆盖 runtime 已注册管理器的账户 | 多账户 runtime 需为每个账户注册管理器 |
| 钱包快照落库 | 拒绝（不写入） | 无钱包快照表；权益曲线由 `equity_snapshot` 记录 | 由账户 owner 周期写入余额快照 |
| `--out`（实盘结果目录） | 拒绝 | `rejectLiveOut` 报错 | 实盘不写结果目录，无对应产物 |


### 持仓模式（单向 / 双向）

**映射。** banbot 的 `ledger.Instrument.Hedged()` 来自规则集：`net` 品种一条净持仓，订单不带 `positionSide`；`hedge` 品种两条独立腿（`SidePosition`），下单带 `positionSide`，owner 自己对冲：账户持有相反一侧时，增仓单先以平仓标志平掉相反一侧再开仓（等价于“平一边、开另一边”，由账本完成，不需要在场所侧另做单向模拟）。场所账户模式必须与品种形状一致：

| 品种 \ 场所账户 | 单向 | 双向 |
|---|---|---|
| net（`position_mode: oneway`） | 正常；平仓单带 `reduceOnly` | 订单缺 `positionSide` 被拒（Binance -4061），快照出现 `Hedged` 持仓；检查在启动前报 `position_mode_mismatch`，适配器也拒绝 |
| hedge（`position_mode: hedge`） | 带 `positionSide` 的订单被拒；检查报 `position_mode_mismatch` | 正常；每单带 `positionSide`，不带 `reduceOnly` |

**策略。** `accounts.<名>.position_mode`：`oneway`（默认，安全）/ `hedge` / `auto`（账户是什么就用什么；dry_run 为 `oneway`）。`auto` 在启动时读取一次交易所模式并据此塑形品种，之后账户被改成另一种模式不会让运行中的品种改形，需重启。banexg 以 `PositionModeCaps`（`Hedge`、`SwitchNeedsFlat`、`SwitchNeedsNoOrders`）与 `PositionModeFetcher/Setter` 能力暴露场所差异，banbot 不写场所特例：Binance（含 Aster）fapi/dapi `positionSide/dual`（-4059 视为已在该模式、-4067/-4068 为 `CodePositionModeConflict`），OKX `posMode`（59000 为冲突），BingX `positionSide/dual`；其余场所不声明，不做检查。

**检查输出。** `tool check-account`（`schema_version` 3）每个合约市场类型多出 `position_policy` 与 `position_issue`（`code`、`message`、`policy`、`reported`、`switch_to`、`switchable`）；同一问题以 `[code] message` 并入 `errors`。问题码：`position_mode_mismatch`、`position_mode_unsupported`、`position_mode_unknown`。启动 gate（内嵌）与 Hub 注册返回同一问题与文案。契约样例由引擎自己的检查路径对离线场所替身生成：`entry/preflight/position_mode_samples_test.go` 的 `TestCheckAccountPositionModeSamples` 调用 `preflight.CheckAccounts`（`samplePositionVenue`/`switchableSampleVenue` 替身，不下单），为单向账户、双向账户和三种问题码各写一个 `testdata/check_account_position_mode/<名>.golden.json`（`schema_version` 3 的 `data`），逐字节比对，另断言关键字段并严格解码进 `AccountsReport`；`UPDATE_GOLDEN=1` 重新生成。CLI 没有离线模式（`tool check-account` 总是连场所），这些 golden 文件就是该契约的样例。

**切换。** 必须是显式操作，从不自动：Dashboard 看板「持仓模式」面板（`GET/POST /position_mode`；dry_run 账户没有交易所账户，读取按策略给出模拟模式（默认单向）且拒绝切换，写入要求 `admin` 角色；经 `biz/control.RemoteActionSetPositionMode`，进入审计、幂等、限速与熔断检查）。执行执行账户时经 `SharedAccountBorrow.SwitchPositionMode` 在账户 owner 的单写者内运行：账本有持仓（含外部持仓与任一侧）或在途单时直接返回 `ErrPositionModeBusy`，否则调适配器切换并回读，再重算检查。拒绝带类型化原因（`details.reason`）：`open_positions_or_orders`、`no_permission`、`unsupported`、`hub_robot`（远端 Hub 机器人没有场所会话，需在 Hub 主机上切换）、`venue_refused`。切换成功返回 `restart_required`：运行中机器人的品种按旧模式构造，需重启。启动 gate 在 Dashboard 之前运行，被 gate 拒绝的进程没有 Dashboard，因此 gate 的失败文案同时指向 `tool position-mode --account <名> --set oneway|hedge`（取账户发送租约，机器人运行中时以 `account_in_use` 失败，应改用 Dashboard；场所在有持仓或挂单时拒绝；租约键 = `store.SenderIdentity({Venue.SessionIdentity(env, 会话数), 账户})`，与生产机器人的围栏发送器相同）。

**取舍。** 原生双向可交付但仅限 Binance 实盘（唯一实现 `VerifyExecution` 的场所族）；不做场所侧“单向模拟”，因为 hedge 品种的账本已经做同样的事（先平后开）。未验证：真实账户上的切换、-4059/-4067/-4068 与 OKX 59000 的真实返回均只用离线测试替身与文档验证；OKX、BingX 的设置接口依据文档。

**杠杆分档与权限未知（决策）。** 实盘（`live`）有账户时，账户的杠杆分档加载失败（凭据缺失除外）不再回退默认分档，启动失败（`entry/runtime_entry.go:initLeverageBrackets`）；回测、数据命令与无凭据场景仍用默认分档。场所不报告交易权限时放行并记 `trade_permission_unknown` 告警。

### 7. 熔断

- 账户 owner 按权益回落度量并持久化暂停状态（`TSOrderMgr` 构造时登记 `ts_loss_stop.go` 的策略），不按已平仓订单亏损求和；暂停同时是账户开仓闸门的 `loss_stop` 原因，见 `06_execution.md` 的“亏损熔断”与“开仓闸门”。

### 8. 远程命令（web / telegram / cli / mcp）

- Telegram 单笔平仓解析订单 ID 后经 `TelegramOrderManager.CloseOrder` 调用 `RemoteCommandService.CloseOrders`，使用 `telegram_close` 标签并标记已确认。服务校验账户和 `NoTrade`，执行幂等检查、限频和审计。`prepareBotClose` 从 `deps.Orders` 取活动订单，经 `CloseAccOrders(deps.Trading, …)` 调用该账户的订单管理器；`deps.Orders` 为空或该账户未注册管理器时返回错误。
- 带键平仓按来源、操作者、账户、动作和幂等键查找结果。同键异参拒绝，执行中的同键请求返回进行中。跨过平仓执行边界后，同键重试返回原始成功数、失败数和错误，包含部分失败及零笔确认的错误。订单查找等执行前失败可用同键重试，仍受限频约束。单笔默认使用订单 ID 派生键，无键全部平仓每次按当时的活动订单执行。需要继续平仓时先核实在途委托与仓位，再以新键和明确目标发起新命令。幂等结果保存在当前服务进程内。
- 全部平仓 `CloseAllOrders` 置 `All:true, Confirmed:true`。交易开关 `DisableTrading`/`EnableTrading` → `runTradingSwitch`（`SetNoEnterUntil`）。
- `force_enter` 要求显式确认、运行中的时序任务和正数报价币金额。它遵守任务方向限制、账户的入场开关及订单管理器准入。请求被拒时命令返回 400 与原因、审计记 `error`，不缓存幂等结果：`OpenOrder` 内的规则拒绝取 `JobEngine.Refusal(req)`；入场准入、尺寸下限/上限、止盈阶梯与账户 owner 的拒绝由 `TSOrderMgr.WatchEntry(commandID)`（`biz/orders/ts_entry_watch.go`）按本请求上报原因码（结果 `RemoteCommandResult.Rejected`）。owner 在 5 秒内未答复时按已提交返回；owner 接受之后交易所才给出的拒绝体现在订单视图，并且手动开单（`EnterTag=user_open`）的任何入场拒绝（含 owner 事后终止）都经 `reportEntryRejected` 发一条 `exception` 通知（`status: manual_entry_rejected`，走已配置的通知渠道；仪表盘不弹窗）。其余情况返回提交状态，成交以订单视图为准。带幂等键的请求生成稳定的订单命令 ID，Hub 可用现有日志防止重复执行。
- `set_job_params` 校验策略声明的数值参数及范围、整数约束，然后调用该策略的 `OnPostApi`。消息含 `action: set_job_params` 和 `params: map[string]float64`，`jobs` 只包含指定账户下的一个任务。策略回调用自身的并发保护应用参数，成功后置 `msg["applied"] = true`。任务页展示已确认的值。
- `set_job_enabled` 暂停或恢复任务入场。账户级 `set_entry_pause` 允许暂停 1 至 168 小时或清除手动暂停。任务控制、参数展示覆盖值和手动账户开关为运行时状态。
- 新动作的幂等键按来源、操作者、账户和动作分隔，同键异参会被拒绝。审计向启用的 Info 日志输出结构化字段，并将记录非阻塞地提交给运行时共享的 1024 条队列。后台每 64 条或每 100 毫秒批量追加到数据目录下的 `logs/remote-audit-<节点标识哈希>.jsonl`，每秒同步有写入的文件。队列满时丢弃新记录并累加计数，后台汇总写错误日志，持久化异常也写错误日志。运行时停止时（writer 未关联 `core.State` 时为进程退出回调 `core.State.OnExit`）关闭队列、刷完已接收记录并同步文件。运行时命令服务根据配置快照预先计算路径。节点标识由机器人名称、环境、市场、交易所与 API 地址构成。JSONL 记录动作状态、账户和目标，查询先等待已入队记录追加，再按账户读取。
- 审计文件重新打开后，首次追加会补齐缺失的行分隔符，保留历史字节并让新记录独立成行。首次文件同步成功后，在系统支持时同步日志目录及其父目录。
- 仪表盘通知测试使用 `test_notifications` 动作，沿用远程命令服务的幂等、每操作者每秒限频和审计。每进程同时受理一批，已完成请求以原渠道结果响应同键重放。审计保存已接受、失败和跳过的渠道计数，渠道配置与服务商原始错误留在投递边界内。

#### MCP 写入审批

- `RemoteCommandService.DispatchApprovedMCP` 仅接受 `RuntimeDeps` 中的 `dry_run` 非真实交易运行时。普通命令入口拒绝未经服务端审批的 MCP 写入。执行审计来源为 `mcp`，操作者为 `JWT用户名/客户端名`，浏览器助手使用 `browser-agent`。命令服务按 JWT 用户和内部动作限频，每秒最多一次，单笔和全部平仓共用 `close_order`。账户写入仍受 `NoTrade` 和订单管理器约束。
- 预览固定动作、参数和目标。平仓最多 100 笔，按订单 ID 排序，名义金额为未退出的已成交量乘可用报价，按报价币汇总。手动入场按 `legal` 记录请求金额。策略任务预览绑定品种、策略、周期及任务控制状态，账户入场开关绑定当前暂停截止时间。
- 审批和派发前重新验证策略、权限及完整预览。入场请求入队、策略开关更新、参数回调、账户入场开关更新和每笔平仓提交前，在交易锁外读取紧急阻断文件。读取后若无法立即取得交易锁，等待后重新读取。随后在交易锁内复核账户权限、有效期和目标状态，账户入场开关在同一把锁下比对并更新。已经通过阻断检查的目标可继续派发，批次中的下一笔目标单独检查。普通订单处理不读取审批状态。
- 平仓仅逐笔提交已审批的订单 ID，重新核对方向、状态、数量和名义金额。正数量平仓携带当前已核准的数量上限，零数量只允许撤销未成交部分。批次中途失效时，已经提交的目标仍保留在 `partial` 回执中。手动入场命令 ID 为 `approval/<审批 ID>`，平仓命令 ID 还附加 `/<订单 ID>`。回执里的 `submitted` 表示提交，成交以订单视图为准。
- 服务端在数据目录下的 `live-approvals.sqlite` 以 SQLite `synchronous=FULL` 和立即写事务提交审批、额度占用、派发状态、回执、对账结论及人工核实。派发在认领至记录回执期间持有对应审批的进程间文件锁，进程退出时系统释放该锁。无本地执行者的 `dispatching` 暂显示为 `unknown`；判定前会重读审批行（执行者先提交回执再退出活动集，且在认领提交前已登记），因此读到旧的 `dispatching` 副本不会把刚结束的派发误报为中断。
- 启用审批的 dry_run API 在启动时及每 10 秒对账，每批最多 64 条。订单证据以审批命令 ID 和账户读取本地 Hub 日志。手动开仓需要 Hub 回执才能确认下游执行。全量平仓提交可由远程幂等结果或带审批 ID 的审计确认。控制命令可用远程幂等成功结果及审计，派发前拒绝或限频可由审计确认。读取最近 1 MiB 的完整远程审计记录，历史无审批 ID 的审计无法归因。订单提交或接受以命令回执为准，成交以订单视图为准。
- 有证据时将 `dispatching` 或 `unknown` 归结为已执行或未执行，全部目标明确的混合结果保留逐目标 `partial` 回执。证据不足的中断派发在认领两分钟后归为待人工核实并释放并发额度。原审批 ID、派发时间、滚动调用及名义金额额度保留。待人工核实的结果在派发后一小时内继续查证，人工标记后停止。对账只读取命令及订单管理器证据，写入审批账本及核实审计。Hub 自身冻结命令恢复沿用原有命令 ID 和序号。接口见 [实盘 MCP](08_entry_opt_web_rpc.md#实盘-mcp)。

#### 真实账户审批与熔断

- **总开关**：`api_server.mcp.allow_real_account` 默认 `false`。`RemoteCommandService.approvalEnvOK` 对 `dry_run` 恒放行；真实账户（`RunEnv != dry_run` 或 `EnvReal`）仅在 API 层 `InitApprovals` 校验通过后调用 `SetRealAccountApprovals(true)` 才放行，并且该运行时仍须恰有一个可交易账户（`DispatchApprovedMCP` 与 `checkMCPBoundary` 每次复查；进程内每个账户各有运行时，因此多账户进程里每个账户各自满足），不再按进程内账户总数拒绝；多个可交易账户时，审批日志（`dry_run` 与真实账户）按账户分目录 `<数据目录>/approvals/<账户>`。`MCP` 来源未经服务端审批仍在 `run` 入口被拒绝。
- **统一熔断**：`core.KillSwitch`（`Trip/Reset`）是进程根 `entry.Root` 持有的实例，经 `rtenv.Env.Kill` 到达其名下的每个 Runtime（`runtime.Process` 缺省自带私有开关，`WithKillSwitch` 共享）；`RemoteCommandService`、审批域（`approval.Ports.Kill()`）、`safeguard` 与 `ScriptPreAuthGuard` 都读同一个实例，两个互相独立的进程根互不影响。`biz/control/killswitch_guard.go` 的 `CheckKillSwitch(deps.Kill, source)` 在 `RemoteCommandService.run` 入口（来源 `mcp`、`script`）与 `checkMCPBoundary` 拒绝写入，审计状态 `rejected`。来源 `web`、`telegram`、`cli` 的人工操作（含平仓）不受影响。状态由 `EnableKillSwitchPersistence(k, dataDir, n)` 写入 `<data_dir>/kill-switch.json`（0600，临时文件加 fsync 加重命名），启动时若为开则重新触发；文件损坏按触发处理（fail closed）。触发与复位经 `NotifyApproval` 发送 `approval_notify`，并以 `source=system` 写入远程审计。已触发的开关再次 `Trip` 保留首次原因与时间，不通知订阅者。
- **通知**：`NotifyApproval(notifier, event, account, text, extra)` 异步调用传入的 `notify.Notifier`（调用方传 `deps.Notifications`，nil 则丢弃），文本只含 ID、动作、申请人、币种金额和原因。消息类型 `approval_notify` 在 `notify/channel/webhook.go` 带内置模板，`event` 取值：`requested`、`approved`、`rejected`、`rule_limit`、`dispatch_succeeded`、`dispatch_failed`、`dispatch_partial`、`unknown`、`reconciled`、`kill_switch_tripped`、`kill_switch_reset`。审批类与熔断事件在模拟（文本带 `[dry run]`，`dry_run=true`）与真实账户都发送；审批类事件带 `approval_url`（配置了 `api_server.mcp.gateway_link.dashboard_url` 时为绝对地址，否则为仪表盘路径），`requested` 的文本也含该链接。


#### 脚本信号运行器与脚本动作

- **触发**：`script/signal.Runner` 管理 slot=signal 且已启用的脚本。四类触发：bar（启用配置的 `pairs`×`timeframes`，缺省取 meta.timeframes / meta.subs；bar 收盘并等待 `core.DelayBatchMS` 后触发 `onBar`，激活前已收盘的 bar 不补触发，停顿后只触发最新一根）、cron（6 段，秒在前，经运行时调度器，回调只入队，上一轮未结束则跳过，触发 `onBar`）、tick（`tick_ms`≥1000，触发 `onTick`，同品种已有排队时不再入队）、订单事件（`order_events`=`enter_fill`/`exit_fill`/`enter_rejected`，触发 `onOrder`，同一订单同一成交量只触发一次）。`enter_rejected` 是提交后无任何成交即结束的开仓（低于最小下单量、余额不足、场所拒单等），账户内订阅它的每个脚本都会收到，`ctx.order.reason` 给出原因；提交方另记一条带 `rejected:true` 的 `failed` 事件并发通知（`runner.go:noteRejected`，订单号记于 `ledger.go:ruleLedger.Opened`）。`ctx.enter` 返回时 `ctx.state` 已提交，需要撤销的脚本在 `onOrder` 里处理。`pairs=["$positions"]` 表示触发时刻有可见未平订单的品种（不能开仓）。`order_filter{strategy,side}` 限定脚本看得到、碰得到的订单。无法兑现的启用值（未声明的 param、缺少对应触发器的入口等）在 `Apply` 时拒绝。
- **并发**：每个脚本一个队列（默认 64，满则丢弃并计数）和一个工作协程，因此单脚本串行；脚本之间并发，全局信号量限制同时运行的脚本数（默认 4），单次调用超时默认 5s，等待 K 线最多 20s。失败、panic、超时只影响该脚本；`data_missing` 不计为脚本失败。失败经 `registryFailures` 汇报到 `script.Registry`（只算当前 live 版本），连续失败达阈值由注册表自动回滚（只回到曾经生效过的版本，没有则停用），运行器通过注册表订阅热切换到回滚后的版本，无需重启。运行中新增、更新、移除脚本通过 `Apply/Remove/Sync` 完成，正在执行的调用沿用启动时的版本。
- **已收盘 K 线读取**（`script/signal/reader.go`，REST 拉取函数在 `runtime/script_signal_reader.go`）：先读本地存储（只读，不下载）。首次缺失 5 秒后，对该 {品种,周期,bar} 最多一次经交易所 REST 拉取窗口（走 banexg 限速，并发上限 2），结果只返回给脚本，不写 K 线表。回放用 `NewHistoryReader`：本地不足时直接 REST 补齐。`ctx.data.ticker/funding` 由 `signal/market.go` 读本运行时市场的公共接口，行情缓存 2 秒、资金费率 1 分钟（两者都绕过 banexg 的磁盘响应缓存，币安 24h 行情默认缓存 30 分钟），现货资金费率为 null。
- **通知**：`ctx.notify` 经 `notify.Notifier` 发送 `script_notify` 消息（脚本名、版本、哈希前 8 位、品种、周期、级别、正文）。无 `webhook.script_notify` 配置时使用内置模板（`channel.DefaultWebhook`）；渠道的 `msg_types` 若有白名单需加入 `script_notify`。按脚本+品种节流（默认 60s），被抑制的条数附在下一条消息上；运行器自身的失败与交易被拒通知使用独立的节流键。
- **交易意图**：`ctx.enter/exit/setStop` 不直接下单。运行器依次做：可见性与范围（订单须通过 `order_filter`，品种在启用范围内，每次调用最多 3 个开仓/按品种平仓）、去重（开仓按 脚本/品种/方向/bar 或分钟，按订单平仓按订单号，实盘 60 秒后订单仍在则重发，setStop 按价格）、冷却/once/max_fires（逐个开仓判定、按下单品种计冷却；只压开仓与通知，不压平仓和收紧止损）、账户每日开仓次数与名义额（仅规则，默认 20 次、5×最大 max_cost）、本地闸门（`trade` 授权、账户非只读/接管/NoTrade、熔断、`script.Confirm(run_effects)`、真钱账户须有人工预授权规则）。开仓为预写：去重标记、once/冷却计数与账户额度先落盘再发送，写不下即拦截；确定未下单才撤回（引擎已接收但随后报错的开仓保留记录、不重发）。同一调用内只要有开仓/平仓意图已发出，其 `ctx.state`/`ctx.kv` 即保留，另一意图被拒不使脚本重发已下的单。同一 `dry_run` 下的新版本保留本 bar 已开仓标记。`dry_run` 启用只记录 `would_*` 事件。通过后生成 `script_enter/exit/set_stop` 远程命令（`Source=script`，`CommandID=<script|rule>/<id>/<哈希前12位>/<事件>/<序号>/<品种>` 兼作幂等键）。`RemoteCommandService` 在执行前独立复查：预授权、熔断、确认、入场金额不超过 `max_cost`；入场经承载策略任务走 `runForceEnter` 路径，但以 `SubmitEnter` 提交，须经过建议闸门（见 [04](04_strategy_runtime.md)「建议闸门」；人工 `force_enter` 不经过），被拒时返回 `Rejected` 原因；按订单号平仓/改止损要求订单在本账户且品种一致（不限策略、不需 carrier），按品种平仓只平 carrier 的订单；`set_stop` 只在收紧时调用 `SetStopLoss`。规则意图在交易所测试网不需要预授权；规则开仓时账户杠杆超过 `max(1, max_leverage)` 拒绝；意图里的 `leverage` 参数只接受账户当前杠杆（bot 不按单调整杠杆），且规则不得超过 `max(1, max_leverage)`。账户由 execution Hub 服务（live 与 dry_run 都是）即可交易，只有没有订单管理器或 `no_trade` 的账户按只读处理（`control/remote_command_script.go:ScriptAccountMode`）。执行结果的 `OrderIDs` 回给运行器，写进事件的 `order_id` 并让止损守卫只盯该单；失败原因只含错误码与消息，不带调用栈。事件里的 `order_id` 是订单未平时的投影 ID（与 `positions()`、`onOrder` 一致，JSON 中为字符串）；平仓后历史订单用另一个归档行 ID，按 `info.shared_lot` 对应。任一开仓/平仓意图未能执行时，该次调用写入的 `ctx.state/kv` 整体丢弃；被拒的 `set_stop` 不丢弃状态。
- **控制动作**：`script_activate/disable/rollback` 的幂等键默认为 `script:<id>:<哈希>:<动作>:<代数>`，代数在每次状态变化后递增（相同请求重试被去重，状态变化后的重复请求会重新执行）；限频按脚本单独计（同一脚本 100ms，不同脚本互不影响），`script_enter/exit` 不限频（由幂等 CommandID 与运行器单次上限约束）。启用需 `Confirm(activate)`：含 trade 的启用在 dry_run 需 `Confirmed`，真实账户在无有效预授权规则（或 `allow_real_account=false`、熔断）时 Blocked，有规则时仍需 `Confirmed`；停用永不被阻止。需要确认而未确认时向通知渠道发送预览（`script_notify`，提示去 Web/MCP 确认；Telegram 没有审批原语，不能确认）。动作写入既有远程审计（附 `script/script_hash/script_symbol/script_command_id`）。`BindScriptController` 把控制器绑定到运行时的 `*TradingState`，同一运行时的所有 `RemoteCommandService` 都能找到它。
- **失败事件的结构化字段**：`failed`/`blocked` 事件的 `message` 仍是句子；系统产生的 `failed` 另带 `detail.code`：`ledger_unreadable`、`positions_unreadable`、`order_rejected`（另有 `action`、`reason`）、`data_missing`、`script_failed`、`host_too_slow`、`stop_guard_unavailable`、`stop_guard_order_unknown`、`stop_guard_positions_unreadable`，`blocked` 的 `stop_guard_suspended`；带出错文本的附 `detail.error`。止损保护强平的 `state` 事件带 `detail.state=guard_closing`、`detail.stop`。
- **止损改单失败（`script/signal/outcome.go:OnStopEditFailed`）**：规则所有订单的止损/止盈改动最终未生效时，在每个相关规则的日志记 `stop_edit_failed`（`level=error`、`order_id`、`detail.reason`/`action`/`protective`/`correlation_id`，取值同状态文件）并按规则通知渠道推送；原保护继续生效。
- **规则失效告知（`script/signal/host.go`）**：可交易（非 dry_run）规则被自动停用、被同步移除或新版本无法运行时，记事件 `protection_lost`（`detail.reason`=`auto_disabled`/`removed`/`version_rejected`/`starved`（主机过载，规则未被求值，`outcome`/超时分责见 `script/README.md`），`detail.exits_only`）并立即发通知（不节流）。新版本被拒时保留上一版本以“只平不开”方式运行（`Spec.ExitsOnly`，重启后仍保留），规则状态为同步错误，直到某版本被接受或规则移除。`Kill` 不等待进行中的同步；`Remove`/`Stop` 对不返回的调用最多等 `Options.StopWait`（默认 10 s）后放弃其结果。回放限 20 个品种、5 个周期，交易机器人同时只跑一个。规则或止损守卫造成的平仓记 `closed` 事件（含盈亏）并通知（`script/signal/outcome.go`）。
- **止损守卫（`script/signal/guard.go`）**：止损以订单所有方（执行 Hub）为准：`ctx.query.positions()` 的 `stopPrice` 与 `set_stop` 读 Hub 持有的保护（`biz/orders/ts_order_stops.go:ProtectedStops/MoveStop`；停机过程中也读，规则宿主的“bot is stopping”通知据此计数持仓止损），`set_stop` 只在 Hub 确认持有新止损后报成功，否则意图失败；该路径不改写与策略协程共享的订单对象。带止损的开仓在发送前登记守卫；订单号来自提交结果，或事后由 `IntentSink` 的 `EntryResolver` 按开仓命令解析；认不出订单号时绝不按品种/方向/载体相似度认领他单，超过一个守卫周期记错误事件提示人工核对。规则事件带订单的 `shared_lot`（`Position.SharedLot` 即 `ctx.query.positions()` 的 `sharedLot`）。
- **脚本预授权（`biz/control/script_preauth.go`）**：真实账户上脚本开仓的唯一放行条件；只降低风险的动作另有放行（`script_owned.go`）：开仓在排队前把（账户、脚本、命令 id、订单号）写入同一库的 `script_orders`（写不下即拒单），脚本对自己开的仓做 `exit`/收紧 `setStop` 时，预授权缺失、过期、撤销或 `allow_real_account=false` 都不拦截（按品种平仓只平自己开的单）；熔断、人工暂停与只读账户仍拦截，开仓从不放行。按订单号的意图用该订单自身的策略作预授权 `carrier`。规则 `ScriptPreAuth` 存于脚本目录（`config.ResolveScriptDir`：`BanScriptDir`，缺省 `<data_dir>/scripts`）的 `script-preauth.sqlite`（`BEGIN IMMEDIATE` 事务，重启不丢），字段：id、脚本名与程序哈希（哈希变化即失效）、账户、`carrier`（空为不限）、品种白名单（不接受通配）、`max_cost`（单笔名义）、`daily_max_notional`、`daily_max_count`（按 UTC 日）、`reduce_only`（只允许平仓）、`valid_from/valid_until`（至多 7 天）、`created_by`（人工）、`proposed_by`（Agent 提案人）、状态 `active/revoked/expired`。`CheckIntent(intent, account, script, hash, notional, carrier)` 依次校验：`allow_real_account`、熔断（触发时由 `KillSwitch.Subscribe` 的订阅者置位锁存，复位不自动恢复，须人工 `POST /script_preauth/resume`）、规则存在且哈希一致、有效期、carrier、品种、动作与 `reduce_only`、入场名义金额已知且不超 `max_cost`，最后在同一事务内检查并预占每日额度与次数；返回 `ScriptReservation`，订单未入队时 `Release()` 归还。平仓意图需要有效规则但不占额度。拒绝返回结构化 `ScriptIntentDenied{code,reason,rule_id}`（`no_rule/hash_mismatch/rule_expired/symbol_not_allowed/max_cost_exceeded/daily_notional_exceeded/daily_count_exceeded/real_account_disabled/kill_switch/...`），同一账户+脚本+原因每分钟最多发一次 `script_notify`。三处共用：策略槽（`entry/script_host.go` 向共享的 `stratjs.Host` 注入 `SetTradeAuthorizer`）、信号运行器（`Options.PreAuth/Paused` 只做粗闸门）与 `RemoteCommandService.runScriptIntent`（逐意图预占）。`script.Confirm` 的 `PreAuthorized` 来自规则存在性；含 trade 的激活指纹额外覆盖账户、carrier、max_cost、被替换版本哈希与预授权规则 id，批准时重算指纹，规则被撤销或脚本变化则视为过期。创建规则与批准提案只能由 admin 重新输入密码完成（`web/live/safeguard/script_preauth_ops.go`，复用 `checkPassword`），Agent 只有 `propose_script_preauth`、`list_script_preauth`、`revoke_script_preauth`（`web/live/safeguard/mcp_script_preauth.go`）；待批准项（提案与需确认的激活/回滚）保存在进程内存，TTL 10 分钟（`scriptProposalTTL`），重启后丢弃。
- **状态与恢复**：本地脚本的 `ctx.state` 按脚本与 {品种,周期}（托管规则按品种）存于脚本目录的 `signal/state/<id>.json`，只在调用成功且交易意图未失败时写入，meta.stateVersion 变化时丢弃旧状态；`ctx.kv` 按脚本存于 `signal/kv/<id>.json`（`signal/kv.go:FileKVStore`，同样只在成功后写入，不随 stateVersion 丢弃），停用脚本时两者一并删除；`ctx.query` 由 `runtime/script_signal_query.go` 绑定到启用账户（持仓为内存中的未平订单，订单历史限当前任务，余额取账户钱包），读其他账户报错；`ctx.ta` 由 `stratjs.BarsTA` 在本次已收盘 K 线上重放计算；入场意图的参数由 `applyIntentArgs` 校验（不支持的参数或非正数直接拒绝该意图），`stopLossPct`/`takeProfitPct` 在 `control/remote_command_enter.go:runForceEnter` 按限价或现价换算成价格距离，无法设置止损时不开仓；订单 journal 只覆盖订单/账户，不含脚本状态。启用配置（账户、pairs、周期、cron、能力、承载策略、max_cost、是否已确认）存于 `activations.json`；重启时对每条记录读取注册表的 live 版本并重新启用（真实账户上交易仍被闸门拒绝）。每个脚本只有一条启用记录、归一个账户：多账户进程中只有该账户的 runtime 运行它，其他账户启用同一脚本被拒（`ErrActivationOwned`，须先停用；任一账户都可停用）；注册表停用脚本时记录一并删除。
- **Telegram**：`/scripts` 列出当前账户已启用脚本与最近运行状态；`/script_off <id>` 经 `RemoteCommandService`（`script_disable`，来源 `telegram`）停用。不提供启用命令，含交易能力的启用与变更只能在 Web/MCP 确认。

#### 站点托管规则（`RuleHost`）

- 每个运行时为本账户开一个 `signal.RuleHost`（目录 `<脚本目录>/signal/rules/<账户>/`：`host.json`、`state/`、`kv/`、`ledger/`、`events*.jsonl`），与本地脚本运行器分开，不进脚本注册表。接口为 `PUT/GET /api/bot/rules`、`GET /api/bot/rules/events?after=&limit=`、`POST /api/bot/rules/replay`、`POST /api/bot/rules/kill`（`web/live/safeguard/rules_api.go`，JSON 见 `script/signal/botapi.go`），不是 Agent 工具。
- `PUT` 是完整期望集：源码须编译通过且 `meta.name`、哈希与声明一致；每条规则至多 20 个品种；含 `trade` 的规则须有 `expires_ms`（至多 30 天）且非 dry_run 时须 `confirmed`。不合格的规则在返回里标 `error`，其余照常运行。移除规则不删除其状态。过期规则停止触发。
- 超时但未用 CPU 的调用不计失败，该豁免有上限（见 `script/README.md`“超时分责”）。
- 连续 5 次运行失败自动停用该版本（事件 `auto_disabled`，哈希变化或规则从期望集移除后解除，不回滚版本）。
- 基础设施故障不计失败（`script/signal/outage.go:RuleHost.Suspend`）：错误带 `script.ErrHostUnavailable`（读订单止损价时 Hub 不可达或未登记账户），或 `Options.Unavailable` 报告账户所需服务不可用（机器人的 `TSOrderMgr.HubLost`，即 `HubClient.Lost`）时，规则暂停而不停用：记一次 `suspended` 事件并通知，状态为同步错误 `signal.SuspendedText`，期间照常触发但失败不计数。服务可用且 30 秒内没有此类失败后记 `resumed` 事件并通知。暂停状态随 `host.json` 保存，重启不重复通知。
- `kill` 持久置位：规则继续求值与通知，但一切交易动作与止损守卫暂停，不动已有持仓；只有带 `resume:true` 的 `PUT` 解除。进程熔断 `core.KillSwitch` 同样生效。
- 事件日志只追加，序号单调且跨重启（空日志从当前毫秒时间起号），单文件约 5MB、保留 3 段。种类：`notice/submitted/blocked/failed/would_enter/would_exit/would_set_stop/auto_disabled/suspended/resumed/state`；同类拒绝与失败 10 分钟内只记一次，止损事件仅在移动 ≥0.1% 时记。
- 止损守卫：带 `stopLoss/stopLossPct` 的实际开仓成交后，订单上没有止损则每隔 2 秒重设，3 次无效即按订单号平仓；价格越过止损超过 0.3% 持续 60 秒而订单仍在（触发单被场所拒绝等）同样强制平仓。守卫持久化，随规则过期仍继续。
- 日志事件的结构化原因（`script/signal/refusal.go`，`message` 不变）：`blocked.detail` 带 `code`，限额类另带 `limit`、`limit_value`、`current`。`code`：`no_trade_capability`、`read_only_account`、`trade_paused`、`no_preauthorization`、`no_intent_sink`、`not_confirmed`、`blocked_by_policy`、`unsupported_action`、`max_leverage`、`stop_needs_order`、`no_symbol`、`positions_scope_no_entry`、`symbol_outside_pairs`、`exit_needs_order_id`、`entry_needs_carrier`、`max_intents_per_run`、`exits_only_version`、`once`、`cooldown`(limit `cooldown_sec`)、`max_fires`、`account_entries_per_day`(limit `max_entries_per_day`)、`account_daily_notional`(limit `max_daily_notional`)、`limits_unreadable`、`limits_unwritable`、`positions_unreadable`、`order_not_visible`、`order_mismatch`。执行端拒绝的意图，`failed.detail` 带 `code`（账本拒绝码，或 `invalid_request`、`not_authorized`、`insufficient_funds`、`rate_limited`、`network`、`order_rejected`、`intent_refused`）与 `error`。`auto_disabled` 与带原因的 `protection_lost` 的 `detail` 带 `code`（`script_<kind>`：`syntax`|`meta`|`capability`|`timeout`|`runtime`|`output`|`data_missing`|`limit`，否则 `script_failed`；`starved` 为 `host_too_slow`）与 `error`。
- 回放（`signal.Replay`）：虚拟时钟、强制 dry_run、状态全在内存、不通知；最多 5000 次求值、1000 条事件，主机过载而未被求值的调用不计入求值与错误，单列 `starved_evaluations` 并写进 `incomplete`；读 K 线与跑脚本各限 30 秒（首次测试的下载不占脚本时间；K 线在时限内没到齐时结果的 `incomplete` 写明数据仍在加载、稍后重试）。tick 规则按 1m 收盘近似（`approximate`）；资金费率无历史（返回 null 并在 `notes` 说明）；`$positions` 与订单事件规则需给合成持仓（杠杆 1、无手续费、止损按触发价成交）。结果的 `actions` 按动作（`enter`/`exit`/`set_stop`）给出 `{accepted, refused, reasons}`（`reasons`：该动作前 3 个不同的拒绝原因，无拒绝时省略；没发出过的动作不在表中；`accepted>0` 且 `refused>0` 即部分被拒）：`refused` 是被激活配置拒绝的意图（如带 `order_filter` 时 `ctx.exit` 不带 `orderId`）；规则自身的冷却/次数上限、同一动作的重复、不收紧的止损、合成持仓平掉之后的意图两边都不计。引擎本身不给“通过”结论；托管方据此要求规则要做的动作确实被接受过。
- **停机与恢复**（`script/signal/downtime.go`）：`alive.json` 每 5 秒记一次心跳。有生效的交易规则或止损时，停机记 `state` 事件（`state:"stopping"`）并通知；重新启动后记 `state:"restarted"`（停机起止、是否正常退出、规则、持仓，以及每个带止损持仓在停机期间的高低价与是否穿过止损；穿过时级别为 `error`）。启动后立即按现价重新检查止损；有交易能力且不需承载策略的 bar 规则补算最后一根已收盘 bar。
- **限制**：止损是 bot 进程内的软件止损（当前场所适配器不提交条件单），bot 停机、崩溃或断网期间不保护；守卫与订单事件规则只在 bot 运行时工作；停机期间的订单事件与更早的 bar 不补触发。停机本身的告警只能由 bot 之外的监控给出。
- `BanScriptManaged=1`：本 bot 由站点托管脚本，MCP/Web 的 `put_script/activate_script/rollback_script` 与 `script_activate/rollback` 远程命令拒绝，停用仍可用（Telegram 只有停用）。缺省关闭。

### 9. 账本与钱包视图

- 模型：一个模拟账户一个 `ledger.Book`（`AccountLedger`），所有市场共用，记账规则只来自品种的 `rule.RuleSet`（现金/保证金模式、T+N、今昨仓、手数、费用表、乘数、反向合约）。`InOutOrder` 仍是策略侧记录，数量、逐项费用（`OrderLedger.EnterFees/ExitFees`：佣金/印花税/过户费/交易所费）、资金费与分红（`Funding`/`Income`）、结算币种都取自账本，存于 `Info[Ledger]`（`orm/ormo/ledger.go`）。`VenueBalances` 不记账。
- 定量：`stake_amount`（基础货币名义金额；`stake_pct` 经 `VenueBalances.TryUpdateStakePctAmt` 折成 `rtenv.AccountBook` 里该账户的 `StakePctAmt`，总资产变化超过 20% 才更新，再乘 `stake_rate`、受 `max_stake_amt` 限制（账户的上限替换根级上限，账户未设置时沿用根级），见 `strat/base.go:runtimeStakeAmount`）→ FX → 品种结算币种 → `rule.QtyFromCost`（按手数/步长向下取整）。价格一律用原始价；订单上的止损止盈等价位仍在喂入价空间。
- 策略可见可用余额（`VenueBalances.MetricsWith`）默认只扣已成交持仓；根级 `pending_entry_reserve: true`（默认 false，`VenueBalances.reservesPendingEntries`）时再扣 `AccountLedger.PendingEntryNeed(open)`：已创建未成交入场单（`Status=Init`、无 `ExitTag`、`Enter.Filled=0`）按成交时同样的数量与价格口径算出的初始保证金（全额支付品种为全额）加入场手续费，由订单列表推导，成交、拒单、撤单自动释放；成交时的资金检查（`CheckEntry`）不受影响，仍看全部资金。
- 爆仓检测的盘中不利价（`bt_liquidation_intrabar`，`Config.LiquidationIntrabar()`，默认开，`false` 或 `bt_compat: v0.9` 退回只看收盘价，仅回测）：关闭时 `updateProfitAndWallets → CheckLiquidation` 只按已观察的收盘价估值。开启后改走 `CheckLiquidationAt(evt)` → `checkLiquidationIntrabar`：对当前撮合 bar（含 refine 细周期 bar）的品种取不利价（`AccountLedger.AdverseMark`：净多取 low，净空取 high），与同一 bar 结束时刻已处理品种的不利价（`SimBroker.liqMarks`）一起经 `AccountLedger.LiquidationDueIntrabar` 临时覆盖标记价（`LedgerInst.advMark`，返回时恢复标记与缓存，其他逻辑不会看到不利价），按原规则判定全仓 `LiquidationDue` 与逐仓 `IsolatedDue`（逐仓经 `liquidateIsolatedSids` 平仓，仍按最后价）。保守：bar 内才入场的持仓也按整根 bar 的不利价计。测试：`biz/trader/liquidation_intrabar_test.go`。
- 回测路径统计（`biz/orders/path_stats.go`，`SimBroker.PathStats()`）：成交时记录入场/出场次数、在入场 bar 内离场与止损止盈触发离场的笔数、每笔成交名义占所在 bar 计价币成交额的比例（`Participation`）、辅助周期决策次数（`decisionStamps`）与 `bt_volume_cap_pct` 截断次数；`bt_volume_cap_pct`（`Config.VolumeCapRate()`，默认 0 关，`bt_compat` 恒关）在 `bookEntry` 把入场数量截到 `rate × bar 成交额 / 价格`，余量低于最小手数由账本按 `below_lot` 拒绝。`opt` 的 `collectDistortion` 读它。负的止损/止盈阈值（`Spec.StopLoss/TakeProfit`、`EnterReq.StopLossVal/TakeProfitVal`、策略 `stop_loss`）由 `StratJob.absThreshold` / `engine` 取绝对值并经 `State.AddParamWarning` 记 `NEG_STOP_PARAM`。
- 在途入场保证金（`bt_reserve_pending_margin`，`Config.ReservePendingMargin()`，`bt_compat: v0.9` 恒关，默认关（`bool`；设计意图：挂单只在本地记录、快成交时才提交，可同时挂很多单，先成交者胜，其余由 StopBars 或余额不足自动取消；本开关是可选严格模式，不是修复）；与只影响策略可见余额的 `pending_entry_reserve` 无关，两者可独立开启）：`SimBroker.reservePendingEntry` 在 `enterOrder` 里对新的限价/触发入场单（回测、保证金品种、非可立即成交的限价）调用 `AccountLedger.PendingEntryFits`：该单的初始保证金加入场手续费（口径同 `PendingEntryNeed`）必须不超过 `FreeFunds` 减其余在途入场单的 `PendingEntryNeed`，否则不建单，以 `insufficient_funds_pending`（`rule.CodeInsufficientFundsPending`）报给策略并计入 `rejectCounts`，同时记缺资 `entry_reject`。占用由订单列表推导，成交（转为持仓保证金）、撤销、到期自动释放；用下单时刻的账本，不看之后的 bar。成交时的 `CheckEntry` 不变（仍看全部自由资金），故在途单合计受下单时门槛约束。现金（全额支付）品种不受影响。测试：`biz/trader/reserve_pending_margin_test.go`。
- 资金检查：现金品种（`Margin().Mode == "cash"`）看结算币种的已结算现金购买力，不自动换汇；保证金品种看账户汇总的自由保证金 `FreeFunds` = 权益 − 全额持有的现金品种市值 − 各持仓按其杠杆的初始保证金（跨币种按基础货币汇总，浮盈可用）。**保证金模式 `margin_mode`**（`cross` 默认 / `isolated`，`config/margin_mode.go`：`markets.<标签>` > `accounts.<名>` > 根级；现金品种、期权与债券忽略；解析在 `VenueBalances.isolatedModeOf`，品种注册时固化为 `LedgerInst.Isolated`，不支持按单或按策略切换，因为同账户同品种只有一个净持仓）：逐仓品种在开仓时预留自己的保证金（`LedgerInst.reservedMargin`：按持仓均价、开仓杠杆的初始保证金；入场手续费计入准入所需资金 `entryNeed`，成交时从现金扣除），`FreeFunds` 额外减去逐仓持仓的浮动盈亏，即现金 − 预留保证金（全仓持仓照旧，混合账户两者并存）；`Balances().Margin` 对逐仓是预留额。策略可见的 `AvailableBalance` 默认不扣已创建未成交的入场单（`pending_entry_reserve` 关闭时）：与 v0.9.7 一致，资金只在成交时（`CheckEntry`）占用，回归用例见 `biz/trader/pending_reserve_test.go`。显式 `Amount` 与按 `LegalCost` 定量的入场在两种模式下都走 `CheckEntry`（不足缩量或 `insufficient_funds`），不会像 v0.9.7 那样透支。强平：全仓沿用 `LiquidationDue`（账户权益 < 维持保证金，账户整体破产，回测终止）；存在逐仓持仓时该判定只看全仓部分（权益 − 逐仓预留与浮动盈亏 vs 全仓维持保证金，无逐仓时与原值逐字节相同）；逐仓持仓由 `SimBroker.liquidateIsolated` 判定（`AccountLedger.IsolatedDue`：预留保证金 + 浮动盈亏 < 该持仓的规则集维持保证金，沿用杠杆分档），以最后价（含滑点）强平该品种订单，标签 `liquidation`，账户继续；`bookExitWith` 对逐仓出场调用 `AccountLedger.CapLoss`，亏损超出该次平仓对应的预留保证金部分以存入账本并计入订单 `Ledger().Income`、info `margin_cap`，使单仓亏损不超过其保证金。手续费与资金费都结算到账户现金，不占用也不消耗持仓保证金。`StratJob.MarginMode()` 向策略暴露（全额支付品种返回空）。实盘与 dry_run 见「支持矩阵」。不足时按 `min_open_rate` 缩量，否则拒单。净持仓品种有反向成交轮次时（`biz/account/ledger.go:CheckEntry`、`NetBookOf`），订单中使本方向不超过反向量的部分不需资金、不缩量不拒单；超出部分须与本方向已开轮次一起可支付，净持仓占用的保证金计作资金，`PendingEntryFits` 同此口径。缺资记录（`wallet_shortage.go`）：入场拒绝 `entry_reject`、缩量 `entry_reduced` 计入 `VenueBalances.FundShortage()`，每类首次 WARN、其余 Debug，明细上限 `FundShortageEventMax`（1000）。
- 时点规则：回测加载了规则历史时，`AccountLedger.Instrument` 给描述符装配 `RulesAt`（按时间取 `Catalog.RuleSetAt`）与全部历史规则集；`CheckEntry`/`CheckExit`/`FillExit`（`AtMS=ledger.clockMS`）、`QtyFromCost`、入场需求、成交价取整与手续费按 bar 时间的规则版本判定，保证金估值与结算仍用基础规则。
- 拒单：`CheckOrder` 的 `*ledger.OrderRejection`（规则原因，如 `below_lot`/`not_sellable`/`no_short`/`insufficient_funds`）与本层的 `fx_unavailable`/`value_unavailable` 由 `surfaceReject` 写入 `od.Info[Reject]`（`InOutOrder.Reject()`），每种原因首次 WARN，其余 Debug，`SimBroker.RejectCounts()` 汇总。`surfaceReject` 同时调用 `SimBroker.reportRejection` → `engine.State.NotifyOrderRejected`，策略经 `EvtOrderRejected` 收到并计入 `State.RejectCounts()`；入场前的 strat 预检由 `biz/orders/strat_bridge.go` 的 `stratBridge`（`AccountBridge` 实现）完成，不注册账本品种。
- 开平方向：单向且允许做空的品种（净持仓）以 `OffsetNone` 成交，由账本净额；其余品种的出场走 `CheckOrder(Reduce)`，账本给出平今/平昨腿。模拟成交中 `HedgeOff` 策略在净持仓品种上的入场成交时，先以同一时间与价格平掉本任务的反向轮次（标签 `hedge_off`），再对入场做资金检查；入场本身不过品种规则时不平，反向轮次按规则不可平时保持打开；已平轮次的回调在入场成交（或拒绝）之后投递（`biz/orders/odmgr_ledger.go:bookEntry`、`closeOpposite`）。同一订单 id 的多次成交共享最低佣金状态（最低佣金跨部分成交只收一次）。回测结束的强制平仓（`forceClose`）以事实入账（`BookFact`，不受可卖数量限制，info `forced_close`）。
- 估值：`AccountLedger.Value()` = `Book.Value(marks, fx)`，标记价取 `SettleEmitter` 记录的最后原始收盘价。汇率提供者 `ledgerFX`：配置 `fx_rates`（固定汇率，键 `FROM/TO`）→ 目录中报价该货币对的品种价格（现货优先、正向优先、sid 最小）→ 已存储的 `fx_rate` 序列（`refdata.FXRates.Rate(from,to,tsMS)`，按运行时钟取 as-of 值，无 `fx_rate` 行时退回数据场所 BASE/QUOTE 日收盘，经基准货币三角换算；运行时有 `Storage` 与 `Symbols` 时在 `VenueBalances.Bind` 接入）；查不到即“不可用”，绝不按 0 计：订单被拒（`fx_unavailable`/`value_unavailable`），取值接口回退到最近一次有效值并告警一次，`VenueBalances.Unpriced()` 列出缺失的汇率与标记价。
- 拆单：`SimBroker.CutOrder` 把拆出部分四舍五入到品种数量步长（不足半步返回 nil，等于整单时返回原单）；`InOutOrder.CutPart` 按比例拆分账本项（费用、资金费、成交腿）。策略的部分平仓（`ExitReq.Amount`/`ExitRate`，`exitOrder`）不足半步时不成交、订单原样保持持仓，并经 `noteReject` 记为一次 `below_lot` 拒绝（计入 `RejectCounts()` 与 `EvtOrderRejected`，首次 WARN），但不写 `od.Info[Reject]`（订单本身未被拒绝）。阶梯止盈某一级不足半步时该级直接视为完成，不计拒单。
- 真实账户：`VenueBalances` 只是场所余额快照（`SyncBalancesWith`/`FetchBalance` → `UpdateWalletByBalances`，`WalletStaleMS=1h`），execution 账户的余额与权益由账户 owner 的账本给出（`account_metrics.go`）。已应用的金额变化时向仪表盘发布余额刷新通知。口径按 banexg 的 `Free+Used=Total`：`Total` 是含浮动盈亏的权益（`ItemWallet.Total(true)`），现金是 `Total − UPol`（`Total(false)`），`Available` 是场所 `Free`，`Used()` 是场所 `Used`（保证金、冻结、场所不让用的浮盈亏），不要在其上再加浮动盈亏；跨币种抵押时 `Free` 可大于 `Total`。权益与可用资金指标直接取 `Total`/`Free`，不叠加订单浮盈；`EquityWithOrders` 传入订单且场所给出 `UPol` 时用现金加订单浮盈（订单标记价更新更快）。全零的币种覆盖已显示的金额。期权市场在某些场所（binance）没有余额接口，`FetchBalance` 返回 `not_support`，不回退到现货余额。
- 策略侧只读查询走 `VenueBalances.AccountMetrics`；今昨仓与可卖数量经 `AccountLedger.Exposure(sid)`（`Exposure{Long/Short, LongSellable/ShortSellable, LongToday/ShortToday, LongYesterday/ShortYesterday}`，按 sid 读账本持仓，品种未成交过为零值）。
- 多币种：账本按币种分桶，`AccountLedger.Balances()` 返回每币种 `LedgerBalance{Free, Margin, Unsettled, Unrealized, Withdrawn}`（`Free` 为已结算现金减该币种占用保证金，`Unsettled` 含 T+N 回款与已宣告应收），`VenueBalances.Items` 的 `ItemWallet`（`Available`/`Pendings`/`Frozens`/`UnrealizedPOL`/`Withdraw`）由它按账本版本派生，不做币种间自动换汇；折算到基础币种只经 `ledgerFX`，估值在 `Unpriced()` 非空时不可用。`VenueBalances.SetWallets` 以 `wallet_amounts` 给模拟账户注资（清空账本含持仓）。
- 债券与期权（`ledger_option_bond.go`）：账本支持带条款的债券（应计利息、付息、到期兑付；条款来自 `bond_info` 序列，经账本目录的存储读取（`series.SeriesStoreOf`），未同步的债券拒绝注册；买入时支付、卖出时收到的应计利息（`LedgerFill.Accrued`）计入订单 `Ledger().Income`，与付息抵消，订单利润与账户现金一致；到期作废的期权以价格 0 平仓，`CalcProfit` 对已成交的出场单按其均价 0 计算，不回退到入场价）与单腿欧式期权（标的须在品种目录内），用于回测；实盘/dry_run 的 `Store` 账户用同一套 `Book` 记账支持单腿期权与债券（到期/行权/空头保证金、应计、付息、兑付，lot 归属与“场所事实优先”规则见 `06_execution.md`「债券与期权账本」）。

### 10. journal 与接管

- 加载/保存：`TSOrderMgr.loadJournal` 经 committer `read/save` 读写 `HubOrderJournal`（实盘为带锁文件，混合回放为内存；回放的 session 取自写者 epoch，order id 取自 journal 序号，两次运行一致）。
- 接管：只在 Hub 路径（`ts_order_takeover.go:adoptTakeoversLocked`）读投影页的 `Takeovers`（owner 的 `AutoTakeoverRecords`），范围是配置的 `take_over_strat` 且本机器人声明了该策略；对未知 lot 生成投影订单（Tag=`EnterTagThird`，`SourceInfo` 标记 `external_takeover`，订单 ID 由策略与 lot 哈希稳定派生）；候选 job 为 0 时下一轮 poll 重试。回测不接管外部持仓（回放账户没有外部成交记录）。
- **自动外部接管（owner 侧事实，`execution/store/auto_takeover.go`、`execution/account/banexg_external.go`）**：每笔被证明的外部开仓/加仓成为新的独立 lot，记录成本基础、手续费、资金费与来源（`AutoTakeoverRecord`）；未知的私有成交回报只是线索（`ExternalOrderHint` 只含身份，不含数量与费用），owner 再取完整的终态订单并校验成交 ID、数量、成本与手续费，重放幂等；不晚于启动基线（`live-capital-bootstrap-v1`）的成交不计；场所持仓快照不提供获取历史，反向手动成交与强平须人工归属；活动或不确定订单存在时不接管；接管后必须通过完整对账才解除冻结、恢复发送。细节见 `06_execution.md`。
- **外部平仓**：未配置接管时账户冻结，管理员在风控页“与交易所对齐”后 owner 写 `ExternalReduction`，投影把对应订单记为平仓，成交价/盈亏/手续费、平仓时间与交易所订单号取自场所成交，退出标签 `third`（见 06）。
- **账户告警**：实盘机器人启动后每 15 秒读取账户风控冻结状态，每次冻结（含启动即冻结）向通知通道发一条 `exception` 消息（`entry.watchRiskFreeze`）；账户层带 `account.AlertKey` 标记的 ERROR 日志（止盈/止损/出场单被场所撤销或拒绝，启动恢复阶段发现的停机期间撤单同样在内）经 `attachRuntimeNotifications` 挂在进程日志上的过滤 core 转发到同一通道。同一批事件另存为账户记录 `store.ExitAlert`（保留最新 20 条，见 06），随 `DashboardAccountStatus.ExitAlerts` 经 Hub 路由可读：独立 Hub 进程本身没有通知通道，Hub 机器人由 `watchRiskFreeze` 转发 24 小时内的记录；`/dash/risk` 与 `/dash/board` 展示 24 小时内的记录（`exec_status.exit_alerts`、`risk_summary.exit_alerts`）。
- journal 带 `Imported`/`Migrated` 标记的记录在启动时被明确拒绝；`TSOrderMgr` 不导入任何其它管理器的检查点，换管理器的账户须先平仓/撤单并删除机器人 journal。
- 订单门面的分层：投影纯函数（`ts_projection.go`、`ts_ladder.go`）、命令体（`ts_command.go`）与管理器本体只有一份；回放与实盘的差别全部收在 `tsCommitter`（见下节）。事件来源都是 owner 的 `TimeSeriesProjection` 页，命令去向都是 `ApplyPendingCommand`/`ApplyTimeSeriesExit`（回放走进程内 `ReplayHub`）。

### 10a-0. journal 何时落盘

落盘入口有两个（一次写入 = 序列化 + 临时文件 + fsync + rename + 目录 fsync，`JournalSaves()` 计写入次数；committer 的 `save` 返回写入的字节，管理器把它记为 `witness.last`，只有保存成功才更新）：

- `saveLocked` 是持久化点（先落盘后发送、事件折叠后先落盘再执行回调/推进 Hub 游标、页末有入场结束回调待交付时）：无条件写入，不看标记，所以“先落盘后发送/先落盘后交付”不依赖任何一处修改是否标记。保存失败时把 journal 重新标脏（调用方可能已在保存前修改过）。
- `saveIfChangedLocked` 只用于通常无事可写的两处：页末结算后的保存（无入场结束回调时，由 `settleAndSavePage` 选择 `saveLocked` 或它）与 `adoptTakeoversLocked` 末尾。它只在 journal 可能与已落盘内容不同时才写；空闲 tick 不做任何文件 I/O。凡之后要发送或交付的步骤一律用 `saveLocked`。

`saveIfChangedLocked` 的判定用 `TSOrderMgr.Mu`（`tsMutex`）上的“已落盘”标记：

- journal 只在持 `Mu` 时被修改。`Mu.Lock()`（默认）获取时即标记“可能已变”；`Mu.LockClean()`/`TryLockClean()` 只给不改 journal、或在每处修改处自行调用 `markDirtyLocked()` 的临界区用。`tsMutex` 不嵌入 `sync.Mutex`，没有绕过标记的获取方式。只读路径一律 `LockClean`（已逐个核对被调函数没有写 journal 的）：交付所有权、`fetchPage`、发送协程选命令、`SubmitState`、bar 标价、`LastError`、`deliver` 取 job、`PublishJobs`、`rollExitWorking`、`RollBook` 的 `Owns`、`PendingRollEntries`、`McpApprovalEvidence`。
- 只有保存成功才清除标记。任何临界区一旦保存过，区内之后的 `saveIfChangedLocked` 也照写（区内保存之后仍可能再改，例如编排阶梯时先冻结保存、发送后再清 `Cmd`）；持 `Lock()` 的区结束（`Unlock`）时还会重新标记“可能已变”，所以变更后的下一个空闲 tick 至多再写一次。被跳过的保存意味着 journal 自上次成功落盘以来没有变化，即已持久；漏标记最多推迟页末结算自身字段（视图/展示状态、计划清理）的落盘，不会让命令或回调先于落盘。
- 页末结算（`settlePageLocked`）及其调用的函数在 `LockClean` 下运行，凡修改 journal 且之后没有 `saveLocked` 的地方都显式标记：`Record` 变化（`reflect.DeepEqual`）、`Terminal` 变化、`Archived`、`EndNotifyInit`、入场结束字段（`MarkEntryEndLocked`）、`ExitSig/ExitFull`、`StratInfo` 排空、`MaxPftRate/MaxDrawDown`、接管 lot 创建、已结束 lot 的跟单清理。阶梯/OCO 编排的其它改动（冻结、发送结果、计划标志）都以 `saveLocked` 结尾，保存过的区页末必写，所以不再另标；`PendingDeliveries` 追加不标记：页末返回交付时 `settleAndSavePage` 走 `saveLocked`。
- 回放 committer 的 `save` 为空操作（不返回字节，没有兜底），规则相同。

**兜底**：每 `journalDriftEvery`（10 秒，每个管理器一次，在轮询协程上，从不在发送路径）一次被跳过的页末保存会序列化 journal 并与最近落盘字节比较。相等只花一次序列化和比较（200 个 lot 约 0.4 ms、3000 次分配，分摊到 100ms 的空闲轮询约 +2% 时间、+5% 分配）；不等说明某处修改漏了标记：记一条 ERROR（`hub journal changed without being marked`，`differs` 列出差异的段/字段类别如 `Lots[].Terminal x3`，只有名字和数量），并立即落盘，之后恢复空闲。所以漏标记的最坏后果是内存领先磁盘至多约 10 秒、日志里有一条可定位的错误，而不是无限期。选 10 秒是因为每 tick 一次序列化的代价约等于整个空闲轮询，而被标记保护的只是页末结算自身的展示字段（owner 可重新推出）。

- 测试：`ts_journal_save_test.go`（空闲不写、失败保留标记（含 `LockClean` 区内失败、持久化点失败）、标记后恰好写一次、崩溃前只有已落盘内容、区内二次保存必写、持久化点不看标记必写、未标记的修改被审计抓到）；`ts_journal_marks_test.go`（每处标记一个用例：空闲的页末结算接到“只经快照/待定单/记录/策略暂存写入”的单项变化，必须恰好保存一次且文件等于内存；去掉对应标记即失败）；`ts_command_retention_test.go`（已完成命令按边界移除且标记恰好保存一次、未完成/开放订单/计划/未交付回调的命令不驱逐、超上限先去最旧、只剩未完成命令时不驱逐而告警计数、被移除 ID 重放被拒（同进程与重启后）、审批证据在保留期内可得且之后为 `hub_expired`、改单不留墓碑、墓碑过期与封顶、旧 journal 无新字段可加载并起算、扫描限速；`BenchmarkSettlePageCommandHistory`）；`ts_order_retention_test.go`（已结算视图不重建、被触及时重建、移除与墓碑恰好保存一次且文件等于内存、被引用的 lot 不移除、重新触及后保留重新计时、迟到事件被忽略、重启后只恢复未结算 lot、墓碑过期、回放全部保留）；`ts_journal_witness_test.go`（兜底：未标记修改在间隔内被写入并记录一次、未变化不写、失败保存不移动基线、日志只含名字；`BenchmarkSkippedSave`）；`live_idle_save_test.go`（持仓空闲轮询 0 次落盘）；时序 fake venue 与 hub 夹具用 `WithJournalAudit` 构造（启动阶段也审计），结束时 `AuditJournal` 必须为空。新增修改 journal 的代码若在 `LockClean` 临界区内且之后没有 `saveLocked`，必须调用 `markDirtyLocked()` 并补一个 `ts_journal_marks_test.go` 用例。

### 10a. 统一管理器与 committer 能力

只有一份订单规则；回放与实盘的差别只剩 committer 的提交方式和两个显式能力（`tsCapabilities`，零值 = 实盘规则）：

| 能力 | 回放 committer | 实盘 committer |
|---|---|---|
| `Relay`（`RelayOrders`：把旧订单的剩余量按当前被动价在新管理器下重挂） | 允许 | 拒绝（实盘换仓须走显式接管策略） |
| `LeverageChange`（单笔订单杠杆不同于账户杠杆） | 允许 | 拒绝（在分配额度之前，账本不变） |

另有回放专用的执行属性（不是订单规则）：`FailFast`（owner 瞬时错误立即上抛，不无限重试）、`SettledLotsFrozen`（已归档终态 lot 不再重建视图）、`AckedOrderChangesOnly`（回放仅对 `Acknowledged/Partial/Canceled/Rejected` 派发 `OdChgOrderChanged`，保持回测的“先受理后成交”回调序）、`PageAdvance`（投影页只在页末向 owner 确认一次游标）。管理器内除此之外没有按运行模式分支。回放驱动用 `SharedAccount.SetReplay`：自治 tick 在推进模拟场所之前先令到期入场失效并修剪已结束的挂单定义。

**回放与实盘共用的订单规则**（同一份管理器实现，实盘上线前先在 dry_run 验证）：

| 规则 | 行为 | 配置键 |
|---|---|---|
| 默认下单类型作用于出场 | 出场未指名类型时套用配置的类型；限价风格无价格时取报价被动侧（多头取卖一，空头取买一）或 `DefaultLimitPrice` 回调，回调返回 ≤0 报错 | `order_type` |
| 入场默认限价 | 套用 `order_type`；限价无价格时同样取被动侧或 `DefaultLimitPrice` | `order_type` |
| 入场默认失效 | 限价入场（非 relay）未设 `StopBars` 时取配置值，按已观察的 feed 收盘 bar 计数；纯 Stop 入场只在显式 `StopBars` 时失效 | `stop_enter_bars` |
| 入场/出场不等待他人投递 | 入口立即返回已提交的视图，未投递的回调由正在运行或下一次 drain 投递 | 无 |
| `OnEnvEnd` 出场 | 机器人在该品种没有未结 lot 且无未知 lot 时不发送 | 无 |
| 只挂单（post-only）出场视图 | 显示 `limit_maker` | 无 |
| 回调 Info | 成交回调的 `Info["shared_cumulative_fee"]` = lot 累计手续费 | 无 |
| 部分撤销未成交入场 | 视图 `Enter.Amount` 缩到 owner 当前入场数量 | 无 |

Hub owner 规则（回放与实盘相同）：准入按登记者键、取最严格限制且拒绝返回 `(nil, nil)`（不报错）；入场 `StopBars` 只数已观察的 feed 收盘 bar；订单视图每次轮询重建为新对象（不原地修改）；带 `OrderID` 的出场强制 `Force`；`DefaultLimitPrice` 在实盘由 Hub 客户端提供；不支持的改单动作只告警并跳过，不冻结账户；owner 的拒绝/冻结与 fencing 语义、journal 先落盘后发送对两种 committer 相同。

混合回放的时序特点：入场 `StopBars` 按观察到的 feed bar 而非决策间隔内的报价 bar 计数；入场到期在推进模拟场所之前处理；阶梯止盈每个观察 bar 最多触发一档（下一档在下一根 bar 重新武装，`TestReplayLadderFiresOneRungPerObservedBar`）；订单 ID 由 journal 序号确定，session 取写者 epoch。

### 11. 远端 Hub 与共享执行（Hub / Shared）

- 选择：`biz/orders/odmgr_local.go` 的 `InitBridgeOrderMgr` = `InitTSOrderMgr`，要求 `deps.ExecKind() == ExecHub`（远端 Hub、内嵌 `LocalAccount` 桥、回测的进程内 `ReplayHub` 都是 `ExecHub`；内嵌桥的 runtime 同时有 `SharedExecution`），否则 panic；无此类账户的 runtime 用 `InitSimOrderMgr`。
- Hub 下单（facade 订单 ID 为 52 位随机正整数，浏览器按 float64 读取仍精确）：`TSOrderMgr.EnterOrder` → `enterLocked`（`ts_order_mgr.go`：幂等 hash、准入 `admitTimeSeriesEntry`、`BridgeTimeSeriesEntryCommand`、`saveLocked`、`sendLocked`）。命令“先冻结后异步发送”（`enterLocked` 内先 `saveLocked`，再 `submitLocked` 交给唯一的发送协程 `sendLoop`，`ts_order_send.go`）：策略回调从不等待场所 I/O，发送协程按序号顺序对 owner 调用且不持 `m.mu`，失败按增长间隔重试同一冻结命令；owner 受理前订单为 pending、结果未知为 unknown，通过 `TSOrderMgr.SubmitState(orderID)` 读取（订单对象与策略共享，发送协程不改写其 Info），`trackUnknownLocked` 在超过 `order_guard.unknown_deadline_secs` 时向策略给出一次 `venue_unknown_outcome`（订单仍由 owner 按 client order id 对账，永不重发）。`HubOrderBridgeConfig.SyncSend` 仅供确定性测试使用（调用方等待 owner 应答，同时不运行发送协程的重发，避免被拒命令在后台再次被 owner 拒绝一次）。失败类别与自动重试规则见 `06_execution.md` “订单提交失败策略”。
- Hub 投影：`run`（100ms ticker）→ `poll`（`ts_order_projection.go`）→ 逐事件 fold、`saveLocked`、`deliverPending`（`ts_order_projection.go`）→ `AdvanceProjection`（`ts_order_projection.go`）。持仓归零、入场不会再成交且当前页已完整回放的 lot，其视图经 `orderArchiver` 归档一次，结果记入 journal 的 `HubProjectedLot.Archived`；归档行使用订单库自增 ID，`Info["archive_key"]`（账户键 + 策略 + lot）保证重复调用与重启后不产生第二行。**已结算 lot**（`HubProjectedLot.settled()`：终态且已归档，或从未成交且入场结束已通知）的视图在页末结算中只建一次（内存标记 `viewSettled`，不入 journal）：之后每页跳过，直到有事件触及（`seatLotLocked`）、`Record` 变化、终态变化、存在该 lot 的 `Plans` 条目或策略 `SetInfo` 暂存写入为止，此时在该页重建。跳过的视图其 `Info["shared_checkpoint"]` 保持建视图时的游标（该字段只写不读，仅作信息）。**保留规则**（`ts_order_retention.go`，仅实时 committer；回放 committer 的 `KeepSettledLots` 为真，全部保留）：lot 在完整页上已结算且未被触及满 `settledLotRetention`（1 小时，按 committer 时钟，进程内计时，重启后重新计时）时从 `Journal.Lots` 移除，同时删除开仓订单表项、`Backoff`、暂存的 `SetInfo`，清理只被已移除 lot 引用的 `OrderKinds/FillTotals`，并在 `Journal.Retired`（lot 键到移除时间，可省略字段）留墓碑，保留 `retiredLotMemory`（30 天）后由 `forgetRetiredLocked`（至多每 10 分钟一次）清除。被未交付回调（`PendingDeliveries`/`EntryDrops`）、未完成命令、`Plans` 引用或有暂存 `SetInfo` 的 lot 不移除。对已移除 lot 仍到达的事件在 `foldEventLocked` 中被忽略（不新建带部分合计的 lot、不再通知入场结束）；接管重新持有同一 lot 时清除墓碑。已移除 lot 的历史由订单库（`archive_key` 幂等）和 owner 存储提供；重启只需要未结算 lot、游标与墓碑。**已完成命令的保留**（`ts_command_retention.go`，同一页末结算、仅实时 committer、至多每 `commandSweepEvery`（1 分钟）扫描一次，空闲页只做一次时间比较）：`Journal.Commands` 是命令幂等（同一 key 不执行两次）、重启续发（未完成命令）与审批证据的依据。命令完成时（`finishCommandLocked`）记 `HubFrozenCommand.DoneMS`（committer 时钟，可省略字段；旧 journal 无该字段的已完成命令在首次扫描时记为当前时间，从此起算）。已完成命令满 `finishedCommandRetention`（24 小时）移除，表超过 `maxJournalCommands`（5000）时从最旧的已完成命令起提前移除。永不移除：未完成命令；所属订单仍有未结算 lot、未交付回调（`PendingDeliveries`/`EntryDrops`）或未完成命令的命令；其 lot 仍有 `Plans` 条目的命令。例外是已完成的改单（`edit`）：其 ID 由管理器生成、不会被重放、完成后无人读取，只按年龄移除且不留墓碑。若移除后表仍超过上限（剩下的全是未完成或仍开放的命令），不驱逐，只记类型化告警（`code=journal_commands_over_cap`，至多每 10 分钟一条）并累加 `CommandCapHits()`。移除的 entry/exit 命令在 `Journal.RetiredCommands`（命令键到移除时间，可省略字段）留墓碑，保留 `retiredCommandMemory`（30 天，与 lot 墓碑同）、至多 `maxRetiredCommands`（2 万，超出时从最旧起清除，约 1.2 MB），由 `forgetRetiredLocked` 的同一间隔清理。带墓碑的 `CommandID` 再次到达时 `enter`/`exit` 返回 `ErrCommandRetired`，不再执行（命令被丢弃前的重放仍按原样返回缓存结果）；`McpApprovalEvidence` 对带墓碑的键返回 `Status: hub_expired`（`ApprovalEvidenceExpired`，审批侧不据此裁决，状态保持），保留期内仍给出 `hub_pending/hub_acknowledged/hub_rejected`。24 小时的取值：重放与审批确认都发生在分钟级（重启后同一 bar 重发、操作员确认待审批项），一天留足余量又不携带交易历史；5000 条约 2 MB（每条约 0.45 KB）。所有移除都调用 `markDirtyLocked`（突变证明测试见 `ts_command_retention_test.go`）。实测（页末结算 + 保存，journal 含 N 条一天前已完成命令，空闲页分配数 42 不变、不写盘）：N=10k/100k 的 journal 由 4.4 MB/44.6 MB 降到 0.33 MB/0.68 MB（墓碑封顶 2 万），一次真实保存由约 20–29 ms/110–177 ms 降到约 10–15 ms（主要是 fsync）。实测（每页，2 个开仓 lot 加 N 个已结算 lot）：N=20/200/2000 由 130 µs/1.5 ms/13.9 ms、1220/11485/114094 次分配降到 14 µs/32 µs/237 µs、80 次分配；journal 文件在保留期后只剩未结算 lot 与墓碑（每个墓碑约 30 字节，N=2000 时由 1.84 MB 降到约 60 KB，且 30 天后墓碑也清除）。启动：`NewTSOrderMgr`：flock → 校验 journal identity → `ClaimStrategyWriter` fencing → `ResumeCommands`。
- 开仓或平仓提交收到 `account.ErrStaleStrategyWriter` 时立即返回错误。冻结命令保持未完成，后续重发或提交新命令时仍受 owner 的写者顺序校验。
- 实盘订单视图的 `Enter/Exit.OrderID` 是服务该腿的最后一笔场所订单号（journal 字段 `EntryOrderID`/`ExitOrderID`，取自 `OrderState` 事件），`FeeType` 为结算币种；回放视图不填。订单详情里市价单挂单价显示“市价”，未设置的价格显示 `-`。
- Hub 订单视图（`viewLocked`，`ts_order_view_state.go`）：每次轮询由 journal 重建，对策略的语义与回测订单对齐。① 利润：未平仓（含部分平仓）视图 `Profit` = 已实现 + 资金费 + 剩余数量按标记价的浮盈 − 手续费，`ProfitRate` = `Profit / (Enter.Average × Enter.Filled × 合约面值)`（反向合约分母为 `Enter.Filled × 合约面值 / Enter.Average`，入场/出场均价与浮盈按 `06_execution.md`「合约估值单一入口」换算。反向合约的入场/出场均价取成交价的调和均价：账本名义按结算币精度（BTC 8 位）舍入，用它反推会偏百万分之几，故 lot 另累计未舍入的 `EntryExact`/`ExitExact`，与账本名义相差超过 1000 个最小单位（接管或旧 journal 缺部分成交）时退回账本名义；盈亏仍取账本值）；标记价取 `UpdateByDataSeries` 最近一根 bar 的收盘价，其次 runtime 的最后 bar 价，均未知时保持仅已实现；完全平仓视图取账本结果（与归档行同口径）。`MaxPftRate`/`MaxDrawDown` 是存于 `HubProjectedLot` 的运行极值（规则同 `UpdateProfits`，含 `LegacyOrderMetrics`），随 journal 持久化，回调克隆同样携带。② 策略 Info：`SetInfo` 经视图上的 `SetInfoHook` 暂存（只取 `infoMu`，可在回调内调用），下次重建时落入 `HubProjectedLot.StratInfo` 并随 journal 保存、重放到每个重建视图和回调克隆；系统键（`shared_*`、`exit_tags`、止损止盈触发器、`ormo.OdInfo*`）不会被覆盖；值须可 JSON 序列化，否则仅 WARN 一次并只保留在当前对象上；重启后值为 JSON 形态（数字为 float64）；条目随 lot 保留（lot 不被删除）。③ 显式减仓：`ExitTag` 仅在该命令覆盖受理时的全部持仓（`ExitFull`，受理时判定并存入 lot）或无减仓数量信息时暴露；部分减仓不设 `ExitTag`，标签记入 `Info["exit_tags"]`，剩余仓位 `CanClose()` 仍为真；之后由保护全平则取保护标签。④ 入场部分成交后剩余被撤销/过期（或 `Filled`）时，数量取已入场量，视图为 `FullEnter`。
- 混合回放：`InitTSOrderMgr`（`HubOrderBridgeConfig.Replay`）→ 同一 `poll`/`deliverPending`；每根 bar 由 `advanceReplay`（`ts_replay.go`）观察 feed 并以模拟时钟推进 owner 挂单，随后同步 `Poll`，回调在调用线程内派发。
- 改单：Hub `EditOrder`（`ts_order_edit.go`）→ `editLocked`（乐观并发 `CommandRevision`，冻结键 `<strat>/edit/<id>`）；改单监听（`OrderState.SetSoftwareEditListener`）只由 `TSOrderMgr` 安装，回测订单的改单直接生效在订单对象上。
  - 入口闸门 `ormo.fireOdEdit`：监听器仅对 `Status > Init` 的订单触发；带 `Info["shared_lot"]` 的 Hub 订单（含 `Init` 的未成交挂单）只要有 ID 就转发，因此未成交限价入场上的 `SetEnterLimit`/`SetStopLoss`/`SetTakeProfit`/追踪修改都会到达 owner（owner 对未成交 lot 接受 `edit_limit` 与 `set_protections`，后者替换待生效的保护规格，成交后启用）。
  - 命令 ID 带后缀 `/edt`（`hubFollowupEdit`，同 `/lad`、`/oco` 约定）；`poll` 对 `StrategyAccepted` 事件只在 ID 非后续命令/非改单时投递 `OdChgEnter`/`OdChgExit`，改单不触发“订单创建”回调（与 `SimBroker` 一致），重启与重放后同样成立。
  - 改单（`ts_order_edit.go`）：同一 lot 的多次改单合并或在 owner 最新定义与 revision 上重建，各字段以最后一次设置为准，未改的保护原样带回；过不了保护校验的新改单单独拒绝，合并后被 Hub 拒绝时去掉最新改动重发较早的改动（`HubEdit.Prior`）；`HubFrozenCommand.Edit`（仅存 journal）记录本次改的字段。复核设定的止损（`HubEditTrigger.Floor`）与后续改单合并时，更松的策略止损（更远、取消、更小比例）不覆盖它。最终无法生效时记 ERROR、订单视图回到账户实际值，并以 `EvtOrderRejected`（`protection_not_applied` / `order_edit_not_applied`）通知策略。改单失败不停止机器人；journal 保存与 writer 序号分配错误仍致命。保护限价（`StopLossLimit`/`TakeProfitLimit`）按 `PriceTick` 取整，触发价不取整。
- **Hub 账户读取器**（`HubAccountReader`，`biz/orders/ts_account_reader.go`）：`Account.Metrics()` 对共享账户、Hub 桥、读取器绑定三种运行时都经 execution 账户读取（`runtimeValuation`（`biz/trader/account_metrics.go`）先判 `SharedExecution`，再判 `HubOrderBridge`，最后判读取器）。
  - **只读**：一次刷新（`fetch`）对 Hub 做一次 `Snapshot`，并对每个有持仓的品种取一次 `VisibleQuote` 求中间价作标记价，再由 `snapshotToAccountMetrics` 换算；从不发送命令、认领 writer 或写 journal。刷新请求挂在运行时 ctx 上，单次超时 3 秒（`hubAccountReaderTimeout`）；失败返回空指标（`Valid=false`）。
  - **两类绑定**：因子-only Hub 机器人（无时序订单管理器）在 `entry/engine_factor_hub.go` 中 `binding.TS == nil` 时经 `AfterCompose` 调用 `BindHubAccountReader`：读取器存入 `TradingState` 的 `SlotOf[HubAccountReader]` 槽，同时发布 `biz.HubReaderBinding`（`DashboardLedger` 用），运行时已有执行绑定（`ExecKind() != ExecLocal`）或重复绑定则报错，返回的 release 解除绑定。时序 Hub 机器人由 `HubTSAccountReader` 在 `SlotOf[HubTSReaderEntry]` 槽里按运行时惰性缓存一个读取器，桥配置指针变化时重建。`BoundHubAccountReader` 依次返回二者。
  - **缓存与失效**（`Read`）：缓存 TTL 1 秒（`hubAccountReaderTTL`），用所属运行时的时钟度量（`runtimeClock`，`SetClock` 可替换；没有时钟的读取器不缓存）。失败的结果同样缓存一个 TTL。因此策略权益读取与逐 bar 权益观察共享一次 `Snapshot`，亚秒级回调（如 `OnTick`）看到的账户指标最多滞后 1 秒。时序读取器另带 stamp（`hubOrderStamp`）：经 `TradingState.RangeOrderManagers` 遍历本机器人实现 `account.OrderStamper` 的管理器（即 `TSOrderMgr`），把各自的 `Journal.Serial`（命令序号）与 `Journal.Cursor`（已应用的账本游标）分别求和；stamp 与缓存时不同即提前失效，所以自己发出命令或轮询应用了账本变化后，下一次读取必然刷新。因子-only 读取器没有 stamp，只按 TTL。
  - **stamp 只读原子量**：`TSOrderMgr.OrderStamp` 读 `orderStamp` 的三个原子量——序号、游标（写入点在持 `Mu` 时用 `publish` 发布：载入 journal、冻结入场、`saveLocked`、轮询推进游标）与在途发送计数 `sending`（`sendLocked` 调用 Hub 期间非零）——不取 `Mu`，逐 bar 读取路径零分配。轮询持 `Mu` 落盘 journal（fsync）不是命令，既不让读取等待，也不使缓存失效；只有命令正发往 Hub（`sending` 非零）时 stamp 不可信（`ok=false`）：本次读取照常向 Hub 刷新并返回，但结果不入缓存。
  - **仪表盘**：`ExecutionAccountBalance` 对读取器绑定返回其结算币种并标记 `remote`，仪表盘因此对因子-only Hub 机器人给出余额（见 `08_entry_opt_web_rpc.md`）。
  - **测试**：`runtime/hub_ts_account_reader_test.go`（`TestHubTSAccountMetricsCachedAndMatchFreshRead`：TTL 内一次 RPC、成交后与新读一致；`TestHubTSAccountReaderIgnoresPollLockAndDoesNotAllocate`：管理器的 `Mu` 被持有（轮询落盘时的状态）期间读取命中缓存、不增加 RPC 次数、零分配；`TestHubTSAccountMetricsHungHubBounded`：Hub 无响应时读取有界）与 `runtime/hub_account_reader_test.go`（因子-only 绑定与解绑）。

#### Hub 阶梯止盈与 OCO（`ts_order_ladder.go`）

owner 的 lot 只有一个止盈；OCO 组由 owner 在挂单推进中执行互斥（`execution/account/pending_oco.go`，见 `06_execution.md`），`TSOrderMgr` 在机器人侧用既有命令编排阶梯止盈并补发 OCO 撤销：

- **创建**：`enterLocked` 在 `newHubLotPlan` 中解析 `TakeProfits`（`Val/Rate` 相对参考价：`Limit`，否则 `Stop`，否则中间价；阶梯按价格由近及远排序）与 `OCOGroup`（组名随创建命令写入 `PendingCreateSpec.OCOGroup`，由 owner 持有）；某级解析出非正价格则拒绝入场（`hubDropLadder`，经 `queueRequestDropLocked` 以 `ladder_unsupported` 通知策略，告警 `entry rejected: take-profit ladder / OCO group cannot be expressed on the Hub path`），不静默丢弃。第一级随创建命令作为 lot 的止盈（`BridgeTimeSeriesEntryCommand` → `ladderSpecsFromBase`），其 `Rate` 是占「剩余仓位」的比例（与回测 `SimBroker` 一致，末级且总比例 ≥ 0.999 时为 1）。计划存入 journal 的 `Plans`（键为 `hubLotKey`），进行中的后续命令存入 `Followups`；后者刻意不进 `Commands`，因为通用重发路径把发送失败视为机器人致命错误，这对入场是对的，对派生的后续命令是错的。
- **对账**：`poll` 在一页投影完整回放后调用 `orchestrateLocked`，逐 lot 比较「journal 认为应安装的」与「owner 报告的」，所以丢失或被拒的命令会在后续轮询中重算。
  - 阶梯：owner 报告当前级已执行（`ProtectionDone` + 已结算的出场且仍有持仓，且 owner 的止盈规格等于本级规格，防止同一次执行被重复计数）→ `advance`（`Remaining` 减去该级 `ExitRate`，下一级生效，`MoveSLToBreakeven` 置 `BEPending`）→ 发送 `set_protections`（命令 ID 后缀 `/lad`），重建完整保护集：止损/追踪沿用原值，止盈换成当前级，保本待办时把止损收紧到不差于入场均价（只收紧不放宽）。`BEPending` 以 owner 实际止损为准清除，命令被拒或丢失时标志保留；入场均价未知时推迟并退避。
  - OCO（机器人侧补充）：owner 已在其 tick 内撤销同 tick 可执行的多余成员与「已有成交成员」的未成交兄弟；机器人在组内任一成员入场有成交（`Entered > 0`、持仓非零或 owner 已有成交步数）后，向同组（策略、品种、组名）其余未成交成员发送 `cancel_entry`（后缀 `/oco`，元数据 `ExitTag=oco_cancel`）；已撤销/过期的成员只记 `OCOCancelled`。
  - 微小级合并（`SkipTinyRungs`）：非末级的一级若按剩余持仓取整后为 0 个数量步，owner 会把它当作「未配置止盈」，故该级不安装，其份额与保本请求并入下一级且不减少 `Remaining`（累计总量不变）；末级平掉全部剩余、永不跳过。记告警 `hub ladder rung below one quantity step merged into the next rung`。
  - `Val/Rate` 级在创建时按参考价估算，观察到入场成交后用真实成交均价重解一次（`Resolved`），此前触发的价位只是估算。
- **重试**：后续命令先写 journal 再发送，ID 稳定、带写者 epoch/序号。发送失败用同一冻结内容重试（丢失 ACK 时返回原回执，不会二次减仓），间隔 0.5s、1s；累计 `HubFollowupAttempts`（3）次失败后放弃（已生效命令的重放必成功，所以失败说明 owner 未应用），并以指数退避（500ms 起，上限 30s，仅存于内存）后从 owner 最新状态重算新命令。owner 拒绝或发送失败从不使机器人退出，只有 journal 保存与写者序号错误会。
- **清理**：`PruneLocked` 删除已归档/终态的 lot、入场命令被拒的 lot、已撤销且从未成交的 OCO 败者的计划；OCO 成员在仍有未决同组兄弟时保留。
- **改单**：lot 带阶梯时，对其止盈的单级改单被拒绝（否则会悄悄替换剩余各级）。
- **owner 语义带来的已知差异**（混合回放与实盘同一实现；与回测 `SimBroker` 相比）：
  - 同一 tick 内多个 OCO 成员都可执行时，owner 只保留一个（`oco_simultaneous`）；只有已受保护（已有成交、场所订单、预留或出场）的成员不会被撤销，多个成员都已有成交时全部保持成交（owner 记 WARN），`cancel_entry` 只发给未成交成员。
  - `set_protections` 会清空 owner 对该 lot 的保护运行状态（含追踪止损锚点），所以每次换级都会让追踪止损重新起算。
  - `Val/Rate` 级在入场成交被观察到之前不精确（见上）。
  - 阶梯/止损出场在 Hub 视图中没有「某一级」的出场标签（`ExitTag` 只来自显式出场命令或 OCO 撤销）。

#### 时序请求的价格 tick 取整（`ts_price_tick.go`）

owner 在准入时拒绝不是价格 tick 整数倍的订单价（`limit_off_tick`，`06_execution.md`），机器人对被拒的新入场只能丢弃；策略常用 `均价 × 1.0003` 之类的价格，所以两个 execution 管理器在冻结前按品种 `PriceTick` 就近取整（`roundToTick`）：

- 入场（`roundEntryLimits`）：`Limit`、`StopLossLimit`、`TakeProfitLimit` 及每个 `TakeProfits[i].Limit`。
- 出场（`exitTick`）：`ExitReq.Limit`，tick 取 `pairs` 指定的单一品种，否则取被指订单的品种，否则取唯一声明品种；跨多个品种时不取整。
- 限价改单：Hub `editLocked` 的入场/出场限价。
- 不取整：触发价（`Stop`、`StopLoss`、`TakeProfit`、阶梯各级 `Price`、追踪激活价），它们只与行情比较，可落在 tick 之间。

#### AI 建议服务（`runtime/advice_*.go`）

`ai_advice.mode` 为 `shadow`/`paper` 的 `dry_run` 账户由 `NewRuntime` 末尾的 `bindAdviceService` 在第一根 bar 之前建立服务并 `State.BindAdvice`。任何一步失败时，`paper` 中止启动；`shadow` 绝不妨碍交易：记错误日志、收回已启动的部分、什么也不绑定，照常交易，`AdviceOf` 得到只报告 `Status().Failed` 的 `failedAdvice`（`Store()` 为 nil）。`off`、回测，以及 `IsReal()` 或 `env` 为 prod/test 时什么也不建：没有 goroutine、文件或 Ext；真实账户若仍带着该配置，`paper` 下未绑定的闸门拒绝新开仓，平仓工具照常可用。决策核心与存储见 [12](12_llm_advice.md)，闸门语义见 [04](04_strategy_runtime.md)「建议闸门」。`AdviceOf(deps)` / `Runtime.Advice()` 取服务，`entry/dashboard_advice.go` 把它接到看板与 MCP。

- **一轮**（`trigger`→`round`→`ask`）：`startAdvice` 注册 `@every <posture.every>` 并立即问一轮，除非上次运行留下的姿态足以撑过下一轮。每策略一问，最多 4 个并发，每问最长 2 分钟；上一轮未结束则跳过并计数。成功的姿态从落库起生效；失败、超时、panic 或没有近期已收盘 bar（`no_data`）都不改旧姿态，由它到期，之后新开仓以 `advice_stale` 拒绝。任何一问失败后（不论旧姿态是否仍有效），只对失败的策略按 30 秒、2 分钟、8 分钟的间隔各补问一次；用完后若仍有未到期的姿态，在其到期前 2 分钟与到期时各再问一次并重新开始这些间隔（`askAgain`、`nextRetry`；等待不短于 `every` 的留给下一轮，期间有新一轮即作罢）。补问同样占预算，且当天剩余次数须仍够定时提问（`spare`），否则作罢。失败原因为 `<稳定代码>: <说明>`（`questionError`），写入日志与 `Status().LastError`：调用失败取 `llm.CallError.Code`，其余取记录状态（`invalid` 为 `invalid_answer`）。`Status().Postures[]` 的 `bars`/`bars_wanted` 是上一问中 bar 最少的品种的根数与期望根数（48）；不为提问回补历史，库里有多少就问多少。预算用尽时熔断到该提问所属 UTC 日结束，原因在 `Status().Breaker`。
- **运行身份**：每条记录带 `identity`，即 JSON 数组 `[配置 name, 账户]`（`adviceIdentity`）。恢复、状态、读取、打分、导出与清理都只涉及本身份；没有身份的记录不属于任何机器人。每日预算不分身份，由共用数据目录的全部机器人与账户合用：`Status().Usage` 计本身份，`SharedUsage` 计全部。`name` 为空时 `paper` 在 `ValidateAdviceLive` 拒绝启动，`shadow` 启动时告警。名称与账户都相同的两个机器人仍无法区分（策略也相同时由订单日志锁拒绝）。
- **重启**：`restore` 取回本身份仍有效的姿态，只限与当前模型条目、`posture.source`、影子与否相同，且有效期不长于当前 `ttl` 的。可见时间超前时钟 60 秒以上的记录是在错误时钟下写入的，不恢复，否则更新的回答都会被当作旧的；超前量见 `Status().ClockLeadMS`。运行中时钟被校正时同样处理：每轮开始与每次发布姿态时丢弃可见时间超前 60 秒以上的姿态（`adviceGate.forgetFuture`），止于一天之后的熔断也随之解除（`resting`），下一问即得到有效姿态。
- **预算是否够用**：每日提问数为 24 小时 ÷ `every`（进一）× 受约束策略在各账户上的数目（`Config.AdviceQuestions`）。`calls_per_day` 须再多出四分之一，并为每个策略与账户加上 `AdviceRetries`（3）次补问，不足时 `paper` 在 `ValidateAdviceLive` 拒绝启动，`shadow` 启动时告警；只按本机器人的配置计算，提示中说明上限由同一数据目录的机器人合用。`posture.ttl` 小于两倍 `every` 时启动告警（`AIAdviceConfig.ShortPosture`）。token 无法事先得知：回答后若按该问用量推算一天会超过 `tokens_per_day`，告警一次。
- **闸门**（`adviceGate`）：交易协程上只查内存中的时间轴。`paper` 用 `Timeline`；`shadow` 用 `ShadowTimeline`，算出本会如何、计数，然后一律放行。每笔在姿态下的开仓得到 `EntryID`，记在对该方向限制最严的那条姿态名下，结果与订单 ID 经容量 1024 的队列由一个 goroutine 批量写入 `outcomes` 表（影子标 `hypothetical`）；启动时与此后每天删除本身份早于 `outcome_days`（默认 180 天）的行。队列满或写入失败即丢弃并计入 `dropped_notes`，不影响交易。
- **快照**（`adviceSnapshots`）：只读库中在提问时刻已收盘的 bar（前复权，经 `DataSeries.Values` 通用读取全部数值列），不碰策略正在使用的序列。行情：每品种周期最近 48 根的 1/5/20/全程收益、每根波动、区间位置、距高点、其余列相对均值的偏离，以及有价格的品种（`priced`）的上涨比例与收益中位数，没有价格的不计入；逐一描述至多 20 个、读取至多 60 个，有持仓的在前；最新 bar 迟于 max(3 根, 15 分钟) 视为无数据。账户：权益相对峰值、持仓方向、敞口与盈亏比例；金额只在 `share_account_data` 时给出。另有可开方向、提问间隔与有效期。不含新闻、策略名、账户名或密钥，也不含以往回答的 `reason`。
- **推送**（`posture.source: push`）：不建模型后端、不提问；`PushPosture` 核对账户、策略与品种，其余由决策核心校验。新推送取代同策略同品种的上一条推送，也可以更宽；返回被取代的记录 ID 与是否更宽（`advice.Pushed`）。
- **提议开仓**（`ai_advice.propose.enabled`，`shadow`/`paper`）：`newAdviceProposer` 建 `aientry.Proposer`（`biz/aientry/proposer.go`），闸门与它合成 `proposingGate` 一起 `BindAdvice`；未开启时端口不实现 `ProposalPort`。构造对 `IsReal()` 或 prod/test 报错；构造失败 `paper` 中止启动。`posture.source: off` 时（仅提议）闸门放行一切、`View` 不覆盖、不提问姿态。
  - 自带一个 `advice.Engine`（`paper` 为 `ModePaper`，`shadow` 为 `ModeShadow`），与姿态共用存储；每日上限为 `propose.budget`（默认 100 次、200000 token、2 美元；独立预算类 `propose`，不占复核与姿态额度），另有 `calls_per_run`（只计实际发给模型的提问）与 `usd_per_run`（入队时按 `Engine.Estimate` 的最大费用预留、发送前复查，不会超出上限）。模型条目无单价时不设美元上限。
  - 交易协程只冻结输入并入队（16），4 个 worker 提问；截止时间取 `deadline` 与该 bar 下一次收盘前 1 秒中较早者，下一根 bar 仍无回答即 `timeout`、不开仓。worker 取到问题时剩余时间不足一次调用（`max(min(1s, deadline/4), 本次运行最快回答耗时)`）记 `no_time`、状态 `abandoned`，不发给模型、不计失败。队列满、熔断（只计发出的调用，每根 bar 至多计一次，有回答的 bar 不计；连续 5 根 bar 失败，10 分钟起翻倍至 2 小时，原因为代码 `questions_failing`）、单次运行上限、姿态优先（`posture_priority`：姿态轮次进行中先等它结束，其他姿态麻烦直接放弃；调用中出现则取消）用 `Engine.Decline` 记录原因码。非本服务账户返回 `not_covered`，不写记录（导出只含一个账户）。
  - 记录与 `outcomes` 由单独 goroutine 写（队列 1024）。因运行自身原因没用上的 `ok` 回答（迟到、`bar_expired`、`stale_bar`、结束时未交付）改为 `expired` 并带原因码，回放同样不开仓；回放能自行复现的拒绝（复权、价格走出范围）只记 `outcomes`。进场的记录经闸门得 `EntryID`，订单号写回 `outcomes` 与记录（`EffectPassed`）；从未进场的记 `dropped`/`blocked`。提议开仓不送逐单复核。
  - `Status().Propose`（`aientry.Status`）：发出的模型调用（`asked`）、回答、`none`、失败、开仓订单数、按原因的未开仓数、最近原因、熔断、本次运行用量与写入失败的决定数（`store_failed`，这些决定的裁决一律不用）。
  - AI 提议的开仓不交给逐单复核器。
- **逐单复核**（`adviceReviewer`，`ai_advice.review.entries` 或 `exits_every` 开启，`shadow`/`paper` 下）：询问模型“会怎么做”，写记录与 `outcomes` 行，不持有任何改单手段、不向闸门返回值。自带一个 `advice.Engine`（与姿态共用存储；仅 `review.apply` 且 `paper` 时为 `ModePaper`，其余为 `ModeShadow`），复核记录进不了姿态时间轴。开启时构造函数对 `IsReal()` 或 prod/test 报错。
  - **姿态优先**：复核与姿态用同一供应商账户时会分走速率与配额，而取不到姿态会让 `paper` 拒绝开仓。因此在下列情况下不发起复核、并每 20ms 检查、取消在途调用（`adviceSupervisor.postureTrouble`）：任一引擎近 15 分钟内被供应商以限流、配额或过载拒绝（`provider_quota`）；仅 `posture.source: builtin` 时还有：某策略最近一次提问失败（`posture_failing`）、姿态轮次进行中（`posture_priority`，开始前先等其结束）、某策略没有生效姿态（`posture_missing`）。`review.model` 可指定独立的模型条目；`paper` 下与姿态同条目时启动告警。已经用掉的供应商额度无法收回，只有独立的密钥能完全隔离。
  - 构造失败（模型条目无法建立等）只记错误日志，姿态照常；`Status().Review.Unavailable` 给出原因。
  - 开仓：闸门把每笔受约束的开仓交给复核（`EntryID`；没有生效姿态时也给），记下请求的值副本（至多 256 条、保留 1 分钟），`EntryOrdered` 只在内存中判断并入队（容量 64，满则丢弃计数），在交易协程上不做 I/O、不持跨 I/O 的锁、恢复 panic。`paper` 拒绝的开仓当场计 `posture_blocked`；`shadow` 的订单是真实的，一律复核。不问：周期短于 5 分钟或非 K 线、带辅助决策周期的作业；没有成为订单的计 `no_order`。同一策略、品种、方向两问至少相隔 max(一根 bar, 15 分钟)。截止时间取 `deadline` 与该 bar 下一次收盘中较早者。
  - 持仓：`exits_every>0` 时调度器每分钟 `poke`，单独的 goroutine 读 `AdvicePositions`；每个持仓按开仓起的整 `exits_every` 提问一次（启动时已过的节拍不补），浮亏到止损距离一半（无止损时到 3 倍波动）再问一次；同一持仓两问至少 15 分钟、每日至多 12 次。时钟被往回校正超过 60 秒时丢弃这些记账。
  - 2 个 worker；预算（`review.budget`，与姿态分开，美元上限默认 4、模型无单价时不设）随 UTC 日逐步开放（起始 15%），持仓提问至多用其中 60%；连续 5 次失败熔断 10 分钟起、翻倍到 2 小时，与姿态熔断互不影响。超时、超预算、无数据、读不到持仓、panic 一律跳过并按种类与原因计数（`Status().Review.Skipped`、`SkippedByKind`）。
  - 快照：提问时冻结，只含已收盘 bar（开仓时最多等 5 秒刚收盘的那根）的通用特征（列名限字母数字下划线）、订单或持仓自身参数与账户比例（金额仅 `share_account_data`），不超过 8 KiB；不含 `tag`、策略与账户名、以往 `reason`。开仓的 `posture_ratio` 是真实订单的比例（`shadow` 恒为 1，影子姿态本会留下的比例另为 `hypothetical_posture_ratio`，没有生效姿态记 `posture: none`）；`positions_on_instrument` 不含被复核的订单。
  - 回答本身的 `outcomes` 行恒为 `hypothetical`，订单按 `history_key` 关联；持仓复核在回答到达时重读平仓价与持有比例。
  - **生效**（`advice_apply.go`，`review.apply`）：`adviceReviewer` 实现 `engine.ReviewPort`（绑定见 `bindAdviceService`；改单规则见 [04](04_strategy_runtime.md)「复核生效」）。状态 `ok` 且要求改动的回答按策略、品种、周期暂存（至多 512 条，超出 `expired_queue_full`；作业超过 3 个周期没有 bar 记 `expired_no_bar`、取走时过旧记 `expired_stale`，停止时记 `expired_run_ended`），提问失败什么都不做。持仓提问的截止时间不晚于下一根 bar 收盘；快照另带 `entry_bar_ms`、`entry_seq` 供回放定位；因速率或预算没有提问的开仓另写一条 `over_budget`（`not asked:`）记录（`advice.Engine.NotAsked`）。放宽止损被拦下写一行 `stop_held`（`applied.held`）。结果由单独 goroutine 写 `apply` 行并（`paper`）`Mark` 记录的 `effect`。状态 `review` 另有 `apply`、`applied`（`veto`/`close`/`shrink`/`reduce`/`stop`/`held`）与按原因的 `dropped`。熔断只计实际发出的提问。
- **关停**：`OnClose` 取消进行中的提问，`OnCloseWait` 等待全部 goroutine、写完排队的记录后关闭存储。

#### execution 路径的维护任务（`runtime/live_crons.go`）

execution 机器人由 `entry/execution_robot.go:startExecutionRobotCrons` 在 provider 就绪后调用 `runtime.StartExecutionRobotCrons`（失败只记告警，不停止交易），并启动 runtime 自己的 scheduler（随 `Runtime.Close` 停止）。只注册仅依赖公共行情与 runtime 自身策略状态的任务：小时线补齐（`fetchHourKlinesFromWithRuntime`）、市场重载、K 线延迟监控、收数汇总、策略输出落盘（有运行配置时），以及 AI 建议的定时提问（`startAdvice`，未启用时什么也不做）。另外在订单库可用（`deps.Orders` 非空）时注册权益曲线记录（见「实盘权益曲线」）。选币轮动、致命亏损检查、触发单校验、余额/仓位轮询、钱包快照、实盘与回测对比不在该路径注册，对应配置键的处理见「支持矩阵」。`close_on_stuck`：延迟监控判定停滞后经 `biz.CloseAccOrders(deps.Trading, account, …)` 平仓，账户管理器即 `TSOrderMgr`（`ExitOrder`，`ExitTagDataStuck`、`Force`）；只处理 runtime 已注册管理器的账户（默认账户），其余账户记错误日志。

K 线延迟监控只在交易时段内告警：时段日历品种的收数进度登记为下一根期望 bar 的标签（`Grid.Next`，`entry/execution_robot.go`、`runtime/shared_sources_update.go`），`runtime/live_crons.go` 在该标签晚于当前时间时不计延迟，延迟从 `max(最后到达时间, 下一根期望 bar)` 起算；`web/live/dashboard/status_api.go` 的 stale 判定同样顺延。

- `ExecutionRobotCronOptions.HourOnlySymbols`：最细订阅周期为 1h 及以上的品种集合（provider 只监听亚小时 K 线，它们的实盘 bar 只能来自小时线补齐任务）。execution provider 的符号状态是隔离的，不会列出它们，入口用 `hourOnlySymbolsFromSubs` 从旧订阅（仅 K 线源）算出，并与 `rt.Symbols.GetHourOnlySymbols()` 取并集；为 nil 时回退 runtime 符号状态。没有旧订阅的纯因子入口因此得不到小时线补齐。
- `ExecutionRobotCronOptions.Received`（`marketstate.PairCopiedState`）：延迟监控读取的收数进度（最后一行到达时间；按 pair 的 bar 结束与周期）。入口用 `rt.SetSeriesObserver` 的非预热行更新它，因为 execution provider 的行情状态与 trader 隔离，读 trader 的状态会永久报超时，并经 `close_on_stuck` 平掉所有订单。为 nil 时不注册延迟监控。

#### 实盘权益曲线

`orm/ormo/equity_snapshot.go` 在订单 SQLite（`orders_<name>.db`）里维护 `equity_snapshot` 表：主键 `(task_id, ts_ms)`，列 `bot_pnl`、`bot_equity`、`account_equity`（可空）、`currency`、`open_orders`、`open_attr`（TEXT，可空，见下）。键用 `task_id`（重启后沿用）。任务归属见下文「订单历史任务」。表用 `CREATE TABLE IF NOT EXISTS` 在每次写入前确保存在，旧库首次写入即建表，只读查询遇到无表按无数据处理；早于 `open_attr` 的表在首次写入时 `ALTER TABLE … ADD COLUMN open_attr TEXT` 升级（`EnsureEquitySnapshotTable` 幂等），尚未被写入端升级的库读取时退回不含该列的查询，旧行的 `open_attr` 为 NULL。

- 机器人序列：`bot_pnl` = 本任务已平仓订单（`iorder.status` 为 `InOutStatusFullExit`）的 `Profit` 之和 + 内存中未平仓订单的 `Profit` 之和，忽略充提和本 bot 以外的交易。基准资金 `base` 由首次记录固定为「账户当时权益 − 当时 bot 累计盈亏」，之后 `bot_equity = base + bot_pnl`；每行的 `bot_equity − bot_pnl` 恒等于 base，因此不另存 base。首次记录时账户权益不可读则不写，等下一轮。
- 持仓拆分：每行的 `open_attr` 是该时刻持仓订单 `Profit` 按策略与按市场的和，JSON `{"s":{策略:盈亏},"m":{市场:盈亏}}`（键排序，无策略名/市场归 `unknown`，市场取 `deps.MarketForSymbol`），只含有持仓的组，两个映射各自之和等于 `bot_pnl` 的持仓部分；空仓为 `{}`（拆分已知且为空），NULL 表示该行没有拆分（改动前写入的行）。它与 `bot_pnl` 在 `CollectEquityInputs` 同一趟遍历持仓订单（按订单 ID 排序求和，结果与 map 遍历序无关）里得到，不读 K 线、不多一次查询。逐行存而不是只存日末，是因为某一天的日末点是不晚于日末的最后一行（任意一个 5 分钟行），读取时无法事先知道哪一行；每行通常只有 1～5 个组、约百字节，14 天后按小时抽稀时保留行自带拆分，增长可忽略。
- 账户序列：仅真实环境（`core.EnvReal`）写 `account_equity`，取 execution 账本权益（`trader.ExecutionAccountBalance`，Hub/共享账户同一路径）或钱包 `AccountMetrics.Equity`（钱包路径先 `RefreshIfStaleWith`）；同步失败只告警，该点 `account_equity` 为空，机器人序列照常记录。dry_run 不写该列，其模拟权益只用于锚定 base。
- 记录：`runtime.StartExecutionRobotCrons` 创建 `trader.EquityRecorder`，启动后立即异步记一次，之后 cron `20 */5 * * * *` 每 5 分钟一次，停机时（`registerShutdownStop`）再记一次（不触发钱包同步）。记录器时间戳只用传入时钟或运行时时钟（二者皆无则构造 panic），读写使用运行时 ctx 的 `WithoutCancel`（停机终态记录不被取消）。记录器对多账户逐个记录，相互独立，失败只记日志。
- 共享过的任务（`TaskOwner.SharedSince>0`）：`bot_pnl` 只加本账户的订单（`ClosedProfitSumOf`），基准资金只取 `ts_ms>=SharedSince` 的行（`LoadEquityBaseSince`，没有则按本账户当时权益重新锚定）；此前混合记录的点保留在曲线里。
- 保留：每个任务至少每小时（记录时顺带）清理一次，14 天内保留全部，更早的每小时只留第一条，超过 2 年的删除；清理幂等。
- 读取见 [08](08_entry_opt_web_rpc.md)「实盘 API」的 `GET /api/bot/equity_curve`。
- 分策略/分市场日净值：`trader.ReadStrategyEquity(ctx, conn, taskID, StrategyEquityArgs)` 返回与回测 `detail.json.strategyEquity` 同形的 `metrics.StrategyEquity`（形状见 [08](08_entry_opt_web_rpc.md)）。日网格取 `equity_snapshot` 的 UTC 日（每天取不晚于日末的最后一行，当前未完日取其最后一行，`NowMS>0` 再追加实时点：权益 = 曲线基数 + `NowBotPnL`），权益是 bot 曲线的 `bot_equity`，`initial` 是曲线基数。贡献由 `orm` 里该任务的全部订单与该行的 `open_attr` 算：已平仓订单自平仓时刻起计入其 `Profit`（精确；有拆分的日子以该快照的读数时刻 `ts_ms` 为界，日末前但晚于快照的平仓不计，避免与拆分重复）；有拆分的行（`open_attr` 非 NULL）把当日持仓盈亏按拆分归到各策略与各市场（按键排序累加），不再逐单估值，`unattributed` 为 0；实时点取订单当前 `Profit`（与 bot 曲线同口径）；Dashboard 读取时用 `CollectEquityInputs.OpenAttr` 作实时点的拆分（`NowOpen`），因为执行账户的持仓订单只在内存、订单库里没有。没有拆分的旧行：`StrategyEquityArgs.OpenValue(order, 日末)` 若给出则逐单估值，否则过去某日的持仓盈亏只知总额（`bot_equity - initial - 已平仓利润`），该日所有持仓订单属同一策略（或同一市场）则整额归它，否则留在 `unattributed`。`unattributed` 因此只含：浮点舍入；订单库里已不存在或事后改写的订单（曲线记快照时的值）；改动前写入、没有拆分且当日多个策略（市场）同时持仓的快照的持仓盈亏。充提不进 bot 曲线，所以不在其中。和不变式始终精确。序列是订单 `Profit` 之和（与 bot 曲线一样不做汇率换算，一个账户一种币）。读取不重读 K 线。

#### 订单历史任务

**升级行为**：旧版本各账户共用的历史按下述认领规则归属；旧权益快照只归 owner 且可能混有多账户；账户改名即新账户；分进程运行时先启动且自己没有订单的 owner，在订单所属账户启动前仍能看到旧订单（与改名无法区分）。`InitLiveTasksWithState` 期望一次传入 dry_run 的全部账户：认领结果依赖账户集合。

订单库里一次运行的历史属于一个 `bottask`（`orm/ormo/task_identity.go`，`mode='live'`）：

- 真实环境（`prod`、`test`）：每账户一个 `<bot>/<账户>`。
- dry_run：每账户一个。第一个占有机器人名任务 `<bot>` 的账户（其 `bottask.info` 记 `TaskOwner{account}`，单账户机器人即它）继续用它，其余账户用 `dry_run:<bot>/<账户>`。模拟与真实任务名不同，模拟账户转 `prod` 后从空历史开始。
- 没有 owner 的 `<bot>` 任务（来自各账户共用一个任务的版本）：归本次运行账户（按名称排序）中第一个在其订单 `archive_key` 里出现过的账户，都没出现则归第一个；不移动、不改写任何行。该任务已有订单或权益快照，且本次运行不止一个账户、或订单行同时点名 owner 与别的账户时，另记 `shared_since`：之后读这个任务按账户过滤。
- 非 owner 账户在 `<bot>` 任务里有自己的订单时，其任务 `info` 记 `earlier_task`；订单读取（`GetOrders`、`AccountTaskPairs`、`ClosedProfitSumOf`，含归档去重、统计、AI 建议评分）由 `taskHistory` 把那些行并入本账户历史（`order_lifecycle` 同样放行）；权益快照不并入。账户出现订单时若 `<bot>` 任务尚未标记 `shared_since`（按账户分进程、后启动者），当场补记；已在运行的 owner 进程在下一次 `CollectEquityInputs`（记录器每 5 分钟、权益查询）重读任务后按账户过滤。owner 记下后不再变化，账户改名即是一个新账户。
- `InitLiveTasksWithState` 在一个 `BEGIN IMMEDIATE` 事务里查找、认领、创建，同时启动的账户与进程得到一致结果。实盘驱动在启动各账户机器人之前对全部跑时序策略的账户调用一次（`entry/engine_live.go:prepareOrderHistory` → `orders.PrepareTimeSeriesOrderTasks`；失败只告警，机器人各自重试）；`live close-order` 用全部可交易账户调用它。
- 只读查找用 `ormo.FindLiveTask`（不创建、不认领；无自己任务的账户在 `<bot>` 任务里有订单时返回它；`access.accountToShow` 用它决定是否列出已移除账户）。

### 12. live 外壳生命周期（runtime/live_shell.go）

1. 组合根（`runtime`）创建 `Runtime`，经 `NewShell` 绑定：`trader.NewTrader` → 校验 `deps.Markets` → `bindShellRuntime` 注册 `OnCloseWait(runShutdownPhases)`，scheduler 取自 lifecycle（若实现 `Scheduler()`）或 `deps.Scheduler`。
2. 入口调用 `StartWebAPI`（`api_server` 启用时启动仪表盘；停止/等待钩子经 `runtimeShutdownLifecycle` 注册），再按需 `startup` 钩子、`StartExecutionRobotCrons`；`PublishSeries` 把行情行推给仪表盘订阅者。
3. 账户检查：内嵌 provider 的机器人由 `entry/launcher.go` 的 `Launcher.verify` 调 `preflight.VerifyLiveAccounts`（`Hooks.Verify` 可替换，仅测试使用），任一账户出错即返回 `live account check failed: …` 并终止启动（execution 管理器不识别 `NoTrade`，故不用置位方式）。规则：
   - 检查对象由市场集合决定：运行时市场把账户绑定到某个券商会话即检查，与账户簿中有无该账户的配置、是否标 `no_trade` 无关；账户交易的每个会话（每个市场类型一个）都检查，与 `tool check-account` 同一实现（`checkAccountTypes`）。
   - 以账户为单位：任一市场类型失败则整个账户失败，不存在“通过的市场照常交易、失败的被忽略”。
   - 检查无法执行即失败（fail closed）：场所不可达、凭据被拒、市场表加载失败、余额或权限读取失败、运行时状态缺失（`deps`/`Core` 为空）。日志与错误文本去掉调用栈并遮蔽账户凭据。
   - 只有无可交易之物才不检查：非真实运行（`dry_run`，`Core.IsReal()` 为假；`test` 环境按真实检查）；没有任何带券商的市场绑定该账户（记 Info 日志）。
   - `wallet_amounts` 资金下限：每个账户只与自己结算币种的资本比较（`config.Config.AccountWallet`：`accounts.<名>.wallet_amounts` 优先，否则根级；结算币种由 `AccountSettlement` 从账户的品种和 `base_currency` 静态得出，品种未知时退回根级整张表）。账户只声明一个市场类型时该类型钱包须达到资本的 1/3；声明多个时取各类型钱包中最大的一个比较（统一账户在每个类型上报告同一余额，相加会重复计数；配置不在钱包间拆分金额），不达标则各声明类型均失败。`tool check-account` 与启动用同一函数。
   - 同一次运行的各账户机器人并发启动，`verifyGate`（`entry/launcher.go`，`LiveEnv.start` 为内嵌拓扑创建）使任何机器人在全部账户通过检查之前不越过 verify 阶段；一个失败或运行取消即放行其余机器人并使其报错退出。
   - 实际启动路径上，一个执行账户只驱动一个场所会话：绑定多个市场类型的账户在 `resolveAccountVenue` 即被拒绝（`one execution account drives one venue session`），到不了 verify；多类型检查因此主要服务于 `tool check-account` 与直接调用 `VerifyLiveAccounts` 的装配。

   Hub 真实环境（`prod`/`test`）账户注册时由 `entry/hub_account_check.go:verifyHubProductionAccountFor` 调 `preflight.CheckAccount`（无副作用；机器人声明了账户资本 `HubAccountConfig.AccountCapital` 时，建立账户声明的那次注册按同样的 1/3 下限比较结算币余额；账户已有声明时（Hub 重启后的再注册）不比较，下限不挡退出单与止损单，开仓仍受账本的资金检查约束；账外资金变动使账本与账户现金对不上时，启动对账仍拒绝注册），在构造适配器、账本之前执行。声明资本大于真实现金的另一半在账本创建处：`account.BootstrapDeclaredCapital` 以哨兵错误 `account.ErrCapitalExceedsBalance` 拒绝（命令行归为 `low_funds`，`detail: capital_exceeds_balance`）；`tool check-account` 事先给出同一问题的类型化 `capital_issue`（`entry/preflight/capital_issue.go`，说明与 1/3 下限的关系；有账本时只是警告），实盘启动里它只是警告。Hub 检查的硬错误：无交易权限（交易所报告时）、余额/账户权限拉取失败、持仓模式不符合 `HubAccountConfig.PositionMode`（即该账户的 `position_mode`，机器人注册时随配置发送；判定与内嵌启动相同，见「持仓模式」）；仅告警：允许提币、IP 不受限、交易所未报告交易权限（`trade_permission_unknown`：权限未知时放行，无权限的 Key 只会让订单被交易所明确拒绝，不拦启动）。Hub 账户接受 `prod`、`test` 与 `dry_run`（`decodeHubAccountConfig`）；`!core.RealEnv(env)` 的提前返回只对应无凭据的 `dry_run`，`prod` 与 `test` 都做账户检查。不重复的项：保证金模式（`marginAware=false`）。干跑（dry_run）账户无凭据，不检查。
4. 停止：`Runtime.Close` 取消 → `OnClose` 停止钩子；`runShutdownPhases` 逆序执行 stop 与 join 钩子。外壳不做清理收尾（订单管理器、策略、通知由 `Runtime` 自己关闭）。

仪表盘从 `PublishSeries` 记录非预热行情到达时间，沿用对应运行时的进程状态。执行状态从内嵌账户或 Hub 账本快照读取。仅绑定 `HubAccountReader` 的因子机器人通过 `DashboardLedger` 的只读传输查询虚拟持仓、在途单与 Hub 支持的执行状态。状态和风险查询沿用账户鉴权。

## 配置项与外部依赖

- **配置键**（`config/types.go`，默认值见 `config/runtime_config.go`）：`base_currency`、`take_over_strat`、`order_type`、`limit_vol_secs`（默认 10）、`stop_enter_bars`、`max_open_orders`、`max_simul_open`、`bt_net_cost`（秒，`odmgr_local.go` 乘 1000）、`bt_legacy_intrabar`、`bt_legacy_approx_funding`、`bt_slippage_bps`、`bt_funding_apr`、`bt_gap_bars`、`bt_gap_min_hours`、`bt_delist_penalty_bps`、`fatal_stop_hours`（默认 8）、`leverage`、`wallet_amounts`、`accounts[*].leverage/margin_mode/max_open_orders/no_trade`、`markets.<标签>.margin_mode`、`margin_mode`、`close_on_stuck`。`charge_on_bomb`、`min_open_rate`、`pairlists`、`pairmgr.cron`、`bt_in_live` 在 execution 路径被忽略并告警，见「支持矩阵」。
- **运行时快照**：`runtimeOrderConfig`（含 `IntrabarAdverse/SlippageBps/gapBars/gapMinHours/fundingApr/legacyApproxFunding/delistPenaltyBps`） 与 `RuntimeDeps.Config.View()`；biz 不读 `config` 包级变量。
- **策略级**：`RunPolicyConfig.MaxOpen` / `MaxSimulOpen`（`strat.TradeStrat.Policy`）。
- **环境变量**：数据目录 `BanDataDir`（由 `config.ResolveDataDir` 解析后传给 `datadir.InitDataDirAt(dir)`）。`biz/*`、`biz/control`、`biz/dataio` 中其余文件无 Getenv。
- **交易所（banexg）**：execution 适配器（`execution/venue/banexg_adapter.go`）使用 `FetchOpenOrders`、`FetchPositions`、`CreateOrder`、`CancelOrder`、`SetLeverage`、`FetchBalance` 等；参数 `ParamAccount`、`ParamClientOrderId` 等。`exg/venue` 仅保留 `BuildClientOrderID`（经 banexg 能力接口，回退 legacy 格式）。
- **存储**：K 线与 QuestDB/Timescale（`orm`）；交易订单 `(*ormo.OrderState).Conn(write)`（SQLite `ormo.DBName`，`orm/ormo/base.go`，连接池由 `OrderState` 的 `sqlitex.Registry` 持有；订单只能经所属 `OrderState` 读写，未绑定 `OrderState` 的 `InOutOrder.Save(ctx)` 返回错误；实盘写库在 ctx 的值下执行但不随其取消（订单行先于下单落库，须写完），回测只改内存；`SimBroker` 用绑定的运行时 ctx）；交易所订单缓存 gob 文件 `{DataDir}/exgOrders/{exg}_{market}_{account}_{apiKey前5位}.gob`（`biz/dataio/tools.go`）；Hub journal JSON 文件（绝对路径 `StatePath`）。
- **通知/远控**：Telegram（`notify/channel/telegram.go`，secret 需为 UUID4；`config/desensitize.go` 的公开配置剔除 token）；i18n：`entry/datadir` 嵌入并合并文案，`notify/channel/telegram_runtime.go` 的 `langMsg` 取用。
- **gRPC**：`data/feaserver/server.go`，`Options{Address, MaxMsgBytes}`，默认 `:6789`、收发上限 100MB；`data-server` 命令的 `--listen`、`--max-msg-mb` 覆盖（`cli/tool` 的 `data-server` 选项 `Listen`/`MaxMsgMB`）。
- **配置文件中的敏感示例**：`entry/datadir/config.yml` 中的数据库 URL 与 `corp_secret` 为示例值，不是真实凭据。

## 与其他模块的交互边界

- **被调用方**：`entry/runtime_tools.go`（`feaserver.NewDataServer`）、`entry/engine_mixed_support.go`、`runtime/runtime.go`、`runtime/shared_live.go`、`runtime/live_crons.go`、`biz/control/trade_close.go`（`CloseAccOrders`）、`opt/backtest.go`、`web/live/*`、`notify/channel/telegram.go`（经 OrderManagerInterface）。
- **依赖方**：`execution/account` 的能力接口与记录词汇（`HubPort`、`SettlePort`、`RecordStore`、`SettleHost`、`ValueSnapshot`、`CommittedEvent`、`PendingCommand`、`SharedAccountBorrow` 等；biz 不导入 `execution/store|hub|venue`，由 `TestBizDoesNotImportExecutionInternals` 守卫）、`execution/ledger`/`dnum`（`EligibleIntent`、`ExitSelection`、`Book`）与 `execution/sim`（`OHLCProfile`，仅 `biz/orders` 的回测撮合）、`strat`（StratJob 的 DrainOrderRequests / FinishOrderProcessing、FireOdChange、CalcJobScores）、`orm` / `orm/ormo`（订单与钱包快照）、`data`（DataDeps、DataSeries）、`goods`、`exg`、`marketstate`（PriceState）、`btime`（ClockState）、`core`（State、常量、ExitTag）、`banexg`。
- **runtime(live 外壳) → biz**：`LiveShell` 只做装配与编排，不含订单状态机。通过 `trader.Trader`/`RuntimeDeps`、`biz.CloseAccOrders`、`control.NewRemoteCommandService` 调用；启动前体检在 `entry/preflight`。
- **live → strat/data**：`strat.DrainOutputs`；`data/live.DownEmitHourKlines`（小时线补齐）、`dp.GetJobs("ohlcv")`。
- **entry → web / live → notify/channel**：`entry/launcher.go:webStarter` 给出启动器（默认一个运行会话共享一个 `web.Server`，各账户经 `Attach` 挂载，端口只绑定一次），`LiveShell` 只持有 `SeriesPublisher`（`PublishSeries`）；消息经 `sendRuntimeMessage`（`runtime/live_crons.go`）发往 `deps.Notifications`。
- **依赖 runtime 的契约**：`RuntimeLifecycle`（Context、OnClose、OnCloseWait）与 `data.CallbackTracker`（EnterCallback/LeaveCallback）。这两者由 `runtime.Runtime` 提供；
- **交易所差异**：`biz/` 与 `runtime/live_*` 的生产代码没有按交易所名的分支（交易所差异在 banexg）；`TestBanexgConcreteTypesAreNeverAsserted` 另外禁止对 banexg 具体类型做断言。

## 扩展与修改指南

- **新增实盘行为**：实盘订单语义在 `execution` 模块与 `TSOrderMgr`（`06_execution.md`）。把「支持矩阵」中的某项迁入 execution 前，先读该项的迁移说明。交易所差异只能在 banexg 适配层实现，不能在 biz 加分支。
- **新增订单管理器方法**：需同步实现 `SimBroker`、`TSOrderMgr` 两类（`EditOrder` 只有 `TSOrderMgr` 有）。
- **新增订单配置**：加入 `runtimeOrderConfig` 与 `MakeRuntimeOrderConfig`（`odmgr.go`），访问器只读该快照。
- **撮合/止损/强平**：三处都要调 `callBack` 与 `fireOdChange`，漏一处回调不一致。修改订单字段后置 `DirtyMain`/`DirtyEnter`/`DirtyExit`/`DirtyInfo`，否则不落库。
- **新增远程动作**：`biz/control/remote_command.go` 加常量、在 `newRemoteActionTable` 注册 `remoteAction{run, digest}`、写 runner 方法；注意 `resolveIdempotency` 与限频。Telegram 新命令：先在 `notify/channel/telegram_commands.go` 的命令表注册，再加入 `notify.OrderManagerInterface`（`notify/ports.go`），实现走 `RemoteCommandService.Run`，不要直接调 ormo。
- **新增/移动业务包内的符号**：先看依赖方向（`internal/archtest` 的 `bizDirection`）。跨包被实现的钩子须是导出方法并定义在使用方所在的低层包（`account` 的接口）；运行时服务不要加到 `TradingState` 字段，用 `biz.SlotOf[T]` 由拥有它的包存取；不要给被 JSON/gob 序列化的结构体加导出字段（跨包访问用方法）。
- **改回测记账**：记账只在 `biz/account/ledger.go`/`biz/orders/odmgr_ledger.go` 经 `ledger.Book` 完成，`biz/account/wallet.go` 是只读视图。改动后检查 `biz/trader/bt_baseline_test.go`（黄金回归，`BANBOT_UPDATE_BASELINE=1` 重录，`BANBOT_BASELINE_DIR` 可指向另一组结果做对比）、`scenario_*_test.go`、`wallet_*_test.go`。
- **改实盘/dry-run 下单与换月重启**：`live_fake_venue_test.go`（harness 在 `live_fake_venue_harness_test.go`）经真实 `TSOrderMgr`、内嵌 Hub、sqlite 执行库和确定性假券商（无网络）端到端覆盖：两个市场分属不同券商且数据场所不等于券商、连续合约信号落在映射合约并在换月时发出两腿（命令 ID 由旧腿派生）、换月中途重启只补缺失的腿、分红/拆股只重述账本一次（含重复投递与重启）、执行结果未知（`CodeExecutionUnknown`）不自动重发且按客户端 ID 对账。已知限制：除权日与派息日之间重启，派息事件不会重新排程。
- **改 Hub journal 结构**：必须 bump `Bridge.Version`，否则旧 journal 被静默接受（`loadJournal` 的身份校验只比较 `Version`、`Account`、`WriterID` 与必备字段是否存在，不校验结构）；回放 committer 的 journal 只在内存，不需要迁移。
- **改 K 线/数据系列处理**：只有一条流水线（`feedClosedSeries` → `feedAccounts` → `runAccount`）；模式差异改 `BarPolicy`（`bar_policy.go`），不要在流水线里加 `IsLive/IsBacktest` 判断。串行与并行的区别只在调度（账户与作业层的 `for` 对 `fanOut`）。所有回测（不仅 strict）强制串行且按 key 排序（`OrderedBacktestFor`）。
- **易踩坑**：
  - 不要新增包级状态或无依赖入口：订单管理器用 `GetOdMgr(deps.Trading, account)`，任务用 `deps.Strategies`，活动订单用 `deps.Orders`，品种的场所用 `deps.Symbols.MarketOf(ins)`（行情 `DataExchange()`、下单 `TradeExchange()`、模拟成交 `PaperExchange()`），账户的场所用 `deps.Markets.AccountExchange(account)`，市场身份用 `deps.Core.Markets`。
  - 订单管理器与钱包按品种取场所，不持有“运行时的交易所”：`SimBroker.ExchangeFor` 取品种所属市场的规则场所（精度、杠杆档位）；回测的手续费、保证金与维持保证金来自品种的 `rule.RuleSet`，`marketTypeOf(ins)` 按品种及其市场回答现货/合约/反向；多市场下无市场收录的标的得到 `nil` 场所并报 `ErrExgNotInit`，不猜测。真实账户余额快照的合约口径（`contractMarket`：场所把保证金报为已用余额）取自账户所交易的市场（`accountTradesContracts`；未绑定任何市场的模拟/测试账户按全部市场判断），余额同步走 `Markets.AccountExchange(account)`，仅数据市场（无 broker）返回 typed not-supported 错误。
  - 能力缺失即降级：账户体检读不到持仓时保证金模式记为未知；账户没有交易场所时体检跳过该账户并告警。
  - 工具入参携带 `Markets`：K 线导出/清理/聚合/复权导出遍历全部市场的品种（`marketInstruments` / `resolveInMarkets`），`RunHistSeries` 按品种从其市场的数据场所下载，`NewExgOrderSet` 使用账户的交易场所；zip K 线导入（`KlineLoadRuntimeDeps`）因归档按单一场所的市场 id 命名而要求 `Markets.Sole`。gRPC 数据服务按请求的 (场所, 市场类型) 选择 Runtime 中对应的市场。`live` 的市场表重载定时任务遍历 `Markets.Venues()`，脚本信号按标的所属市场的数据场所拉取 REST K 线。
  - 确定性遍历用 `determinism.go` 的 `ExecutionMapKeys` / `ExecutionStratJobs`；回测中 map 迭代后用 `SortMapOrdersForBacktest`。
  - `priceExp` 无价格时直接 panic（`odmgr.go`）。
  - `ExitOpenOrders` 会改写传入的 `req.Force`（`odmgr.go`），`CloseAccOrders` 用 Clone 规避。
  - `ProcessOrders` 必须经 `FinishOrderProcessing` 结束（`odmgr.go`），否则留下活跃 drain。
  - `WithOrderEvent` 只设置 provenance，不做去重（`strat/engine/job_exec.go`）。
  - 时序路径必须保留 CommandID 与 lot 以支持重试幂等。
  - `BridgeEntryReq` 的 `MaxNotional` 为必填；`LegalCost` 不乘杠杆。
  - 锁顺序：先 `od.Lock()`，再取 openOrders 锁；不要在持 openOrders 锁时取 od 锁。

## 已知限制与设计取舍

- execution 路径的机器人（时序 `entry/engine_ts_hub.go`、`entry/engine_ts_embedded.go`，因子/混合 `entry/engine_factor_hub.go`、`entry/engine_factor_live.go`）构造 `LiveShell` 外壳后由 `Launcher` 的 start 阶段调用 `StartWebAPI`（外壳没有独立的初始化步骤）；`api_server` 配置经 `accountDashboardConfig` 传入，每个账户的 robot 都挂接到会话共享的同一个 API 服务器（见 [08](08_entry_opt_web_rpc.md) 的 `apiServer`/`Fleet`），不再逐账户占用端口。
- execution 路径的订单历史只包含 `TSOrderMgr` 归档的已平仓订单；归档行的 `ProfitRate` 由 `orderArchiver.archive` 按 `Profit / (Enter.Average × Enter.Filled × 合约面值)` 补算（投影只带已实现盈亏），`MaxPftRate`、`MaxDrawDown` 取视图的运行极值。订单列表对已平仓订单不按当前价重估，直接使用成交均价。
- 时序入场的数量在机器人侧由 `BridgeEntryReq` 推出；小于品种 `min_steps` / `min_notional`（按 `Notional(steps, 参考价)` 计）或超出策略 `MaxNotional` 的入场，在冻结命令之前被丢弃并记告警 `entry rejected: size below the tradable minimum or above the strategy allowance`，不占用命令序号。owner 在净额后若真实残量低于最小值，返回 `ledger.ErrVenueMinimum`；`sendLocked` 把该命令标记为 `Done` 且 `Rejected`（`HubFrozenCommand.Rejected`），此后不再重发，重启时 `ResumeCommands` 也跳过它。owner 对新入场（`PendingCreate`）的封闭码拒绝（`account.HubRejectCodes`：`limit_off_tick`、`risk_limit`、`spot_short`、`self_cross`、`admission_limit`、`account_not_ready`（账户未对账）、`entry_before_unfreeze`（提交后账户解除过冻结，见 `06_execution.md`）、`stale_entry`（信号已过期）、`entries_closed`（账户开仓闸门关闭）、`order_halted`（下单速率熔断），见 `06_execution.md`）同样处理：丢弃入场并记告警 `hub rejected an entry; it is dropped, not retried`，机器人继续运行，`enter` 返回 `nil, nil`；机器人用 `account.RejectionCode` 识别，不解析错误文本。退出收到这些码时不丢弃，仍按错误失败（保持 fail-closed，避免持仓无人管理）；改单的处理见「改单」；`venue_minimum` 对退出同样丢弃（`exit` 返回 `nil, nil`），但退出只在残量低于 `min_steps` 时才会得到它：仅减仓的腿不检查 `min_notional`，贬值后的小残量照常提交由场所裁决。`enterLocked` 在 `sendLocked` 返回被拒后把 `journal.Admission` 恢复为发送前的值并保存：被 owner 拒绝的入场不占用该 bar 的开单名额（`CommandID` 重试走缓存命令时，`Rejected` 命令直接返回被拒，不再发送）。重启时 `ResumeCommands` 对每条未完成的冻结命令先记 INFO `hub resends a frozen command`（含订单 ID、种类，有信号时间时含 `age`），再重发；信号已过期的入场由 owner 以 `stale_entry` 拒绝。原因：冻结命令在 journal 中先冻结后发送，若一个被 owner 持续拒绝的命令一直保持未完成，会阻塞其后全部命令，并使机器人每次重启都因重发失败而退出。

- execution 路径的 `strat_perf` 逐单得分由 `runtime/perf_update.go` 更新（见 `04_strategy_runtime.md`），而不是 `SimBroker.finishOrder`。与回测路径的差异：历史窗口是内存环而非订单库全量；混合回放不归档，环从空开始，只有实盘/Hub 路径可从已归档行预载；投影订单无平均入场价时按 `InitPrice`/`Enter.Price` 估算 `ProfitRate`。预载逐账户进行：dry_run 的共享历史任务里，归档键指向别的账户名的行被跳过（`GetOrdersArgs.Account`，`max_od_num` 窗口按过滤后的行计），没有归档键的行保留。这也适用于只配置一个账户的 dry_run 机器人：账户改名或移除第二个账户后，记在另一账户名下的已平仓订单不再用于预载，下次启动时该任务的仓位缩放系数可能随之改变。
- execution 路径的回调派发不做 `InitOdSubs` 订阅路径在 `OnOrderChange` 之前对最新价的实盘刷新（`prices.RefreshLatestPriceAt`）。
- `TSOrderMgr` 的订单视图由 `poll` 投影得出（100ms 周期）：回调里冲刷的出场请求提交后，视图要到下一次投影才反映。
- Hub 订单视图是重建对象而非回测中持久的同一对象：策略对 `od` 的字段直接赋值（非 `SetInfo`）会在下次投影丢失；`ProfitRate` 等按 bar 收盘价与最近视图刷新计算，浮盈精度为 bar 级；`MaxDrawDown` 沿用回测 `UpdateProfits` 的定义；重启后 `Info` 中的策略值是 JSON 形态。
- 阶梯止盈/OCO 在混合回放与实盘是同一实现，已知差异（owner 语义）见「Hub 阶梯止盈与 OCO」。
- 未成交入场终止的回调（见 §3）与回测的剩余差异：开放订单注册表保留带标签的 Delete 视图（不进入策略订单列表）；owner 隔离终止与无法判别的原因统一为 `force_exit`；策略用 `ExitRate<1` 只撤销部分未成交数量而入场继续时，其标签会作为该订单之后终止的候选原因，可能把稍后的超时误标为该标签；丢弃入场的回调为先派发后移除（崩溃于两者之间可能重复一次）。
- `runtime.StartScriptSignal` 由 `entry/script_host.go` 的 `(*Root).startScriptHost` 在 trader 与脚本注册表就绪后、`StartWebAPI` 之前调用（需要运行时绑定的 `LiveShell` 与数据目录）；运行时未绑定数据目录时脚本保持禁用，未启动运行器时 `script_*` 动作返回 "script runner is not available in this runtime"。
- 信号脚本开仓需要承载策略任务；`ctx.enter` 支持 `cost/limit/stopLoss/stopLossPct/takeProfit/takeProfitPct/leverage`（`leverage` 只接受账户杠杆），其他参数拒绝。真实资金账户的脚本与规则交易没有人工预授权即拒绝。
- 注册表的自动回滚回调在持有注册表锁时触发；订阅回调只做热更新，移除脚本异步完成。
- Telegram 订单管理器固定 `Confirmed: true`，因此远程命令的二次确认对 Telegram 通道不生效。
- `RemoteCommandService` 的幂等记录（seen）无淘汰。
- 配置示例文件中的数据库 URL、`corp_secret` 仅为示例值。
- Hub 端口不提供 `SettlePort`（仅测试替身）时企业行动不结算，只告警一次；实盘旧腿与新腿之间有敞口空档，涨跌停预检依赖 K 线 `limit_*` 或场所快照，二者都没有则照常发送；重试用尽后需人工处理或等待到期保护；`rank>=2` 的换月按日决定；不支持 panama/加法复权（`02`）。
