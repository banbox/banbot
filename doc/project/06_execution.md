# execution 模块：执行 / 账户服务层

> 基准：当前工作区源码（`execution/` 下 116 个非测试 `.go` 文件，另有子包 `execution/dnum`）。
> 阅读范围：全部声明与 doc 注释已逐一核实；`adapter.go`、`account_service.go`、`account_service_reports.go`、`hub.go`、`hub_rpc.go`、`banexg_adapter.go`（Submit/Reports）、`ledger.go`（ApplyFill 入口）、`store.go`、`coordinator.go`（入口）、`account_owner.go` 为逐行阅读；其余文件以声明、注释与调用关系核实，细节以源码为准。
> 已有配套文档：`execution/HUB.md`（Hub 现状与切换边界）、`execution/RECOVERY.md`（拒单后迟到成交的安全边界与事故流程）、`execution/TS_MIGRATION.md`（时序策略迁移）、`execution/CROSSVENUE.md`（跨场模拟盘）、`execution/OPTIONS.md`（现金欧式期权）。本文不重复其全部细节。

## 定位与职责

- 为策略（TS / factor / 混合）提供**账户级**执行：虚拟仓位（`VirtualLot`）、可执行意图（`EligibleIntent`）、组合计划（`Plan`）、真实订单（`StoredOrder`）、成交账本、现金与风险冻结。
- **单写入者**：同一物理账户只有一个 `AccountOwner`，所有本地写入串行（`AccountHandle.DoLocal`）。网络写入只能经 `OwnerExecutor`，并通过持久化的 `Prepared -> Sending -> ...` 状态机保证"先落库、后发送"。
- **持久化**：生产为 SQLite（`store.go`、`storage_*.go`，表结构见 `storage_schema.go`，当前 `exec_schema` 版本 4）；模拟/回测为进程内 `MemoryStore`（两者实现同一个类型化 `repository`）；`PaperAdapter` 可选 durable 日志。
- **宿主形态**：`SharedAccount`（进程内共享服务）+ `SharedAccountBorrow`（借用者，每个 Runtime/机器人一个）；独立进程的 `Hub`（`hub.go`）通过本机 Unix socket 的 RPC（`hub_rpc.go`）对外提供账户级命令。
- **不负责**：交易所 SDK 细节（属于 banexg，本包只经 `banexg_*.go` 适配）；策略信号与目标计算；行情拉取（只消费 `VisibleQuote`/`ExecutionObservation`）；回测 OHLC 撮合的历史假设仅在子包 `execution/sim`（`sim` 导入 `execution`，反向不成立；`execution` 本身不依赖 `orm`，由 `internal/archtest` 守卫）中以兼容视图消费。

## 目录/文件地图

以下按文件前缀归类（括号内为主要类型/函数，不穷举）。

### 账户服务与生命周期（`account_*`、`account_service*`）
| 文件 | 作用 |
|---|---|
| `account_owner.go` | `AccountKey`（venue 会话/账户/结算域三元组）、`AccountRegistry`、`AccountHandle`、`OwnerToken`；串行化与 Stop/Join |
| `account_service.go` | `SharedExecutionOptions`（`adapterBound` 构造期校验适配器，不用 reflect）、`SharedAccount`（含 `pendingQuoteState` 字段，非全局表）、`SharedAccountBorrow`；`Reconcile`、`RecoverPersisted`、`Submit`/`Send`/`Rebalance*`、`Close` |
| `account_report_worker.go` | 私有报告循环的三个对象：`freezePolicy`（失败是否冻结、写错误通道与生命周期）、`reconciler`（资金费恢复、挂单刷新、场所对账、待执行推进，瞬时读取故障只跳过）、`reportWorker`（流、节拍与单条报告的分派） |
| `account_service_reports.go` | 私有报告流建立 `StartReportsContext`/`StartObservedReports`、`ReportErrors`、`FreezeFailure`、`ApplyExternalPosition`、`ApplyFunding` |
| `account_transient.go` | 瞬时读失败分类 `transientAccountReadError`、`ErrAccountQuoteNotVisible`、停摆日志/限流暂停 `transientOutage`，及对账/资金费节拍常量 |
| `account_service_policy.go` | 账户报价、`AccountRisk`、`RegisterAccountQuotes`、绑定校验 `ValidateAccountBindings` |
| `account_service_state.go` | 借用者的只读/受控访问器（`WithState`、`ReadQuote`、`AdvancePaperQuote`） |
| `lifecycle.go` / `order_lifecycle.go` | 启动观测与订单详情读取：`RecoverStartupOrders`/`ReconcileStartup` 把恢复与对账结果记入 `internal/lifecycle` 日志；`ReadOrderLifecycle`（`OrderLifecycle`、`OrderLifecycleKey`）在独立 SQLite 只读连接上读取订单的命令受理、提交/撤单尝试、委托状态与成交入账（上限 1 秒、512 条匹配事实，不经账户执行队列） |
| `dashboard_status.go` | 内嵌与 Hub 的账户只读状态。读取就绪标志、持久化账本的 sender 所在进程 PID、账本快照前最多 64 条已提交事件中的成功对账时间，以及检查点保留的最近一次亏损熔断。内嵌风控页还读取当日权益峰值。Hub 通过 `dashboard-status` 与 `dashboard-targets` RPC 提供该状态和最新已接受计划的目标子集。 |
| `account_bootstrap.go` | `BootstrapCapital`：一次性导入已结算现金与策略分配 |
| `account_recovery.go` | `RefreshWorkingOrders`：周期性修复漏掉的流更新，并撤销过期挂单 |
| `account_policy.go` | `AccountPolicy`：不可变账户策略注册（限额、策略上限不可改） |
| `loss_stop.go` | 账户亏损熔断：`LossStopPolicy`（多个"窗口 + 最大亏损率" + 暂停时长，可替换）、`LossStopStatus`；`SetLossStopPolicy`、`LossStopStatus`（borrow / `Hub` / `HubClient` 同名）。权益口径：结算现金 + 全部持仓按可见中间价估值，已实现盈亏、手续费、资金费与浮亏全部计入 |

### 交易所适配（`adapter.go`、`banexg_*.go`、`legacy_sender.go`、`market*.go`）
| 文件 | 作用 |
|---|---|
| `adapter.go` | `ExecutionAdapter` 接口、`AdapterCapabilities`、`SubmitReceipt`、`QueryResult`、`VenueSnapshot`；`OwnerExecutor` 的 `Send`/`Cancel`/`Recover`/`ApplyTrade`/`ApplyFill` |
| `banexg_adapter.go` | `BanexgAdapter`（能力校验 `NewBanexgAdapter`、`Submit`、`Cancel`、`Query`、`Snapshot`、`Reports`、`Observe`、`MigrationSnapshot`）；`BanexgInstrument.Leverage` 为注册时声明的品种固定杠杆，`ApplyLeverage` 逐品种设置到交易所，未成功前 `Submit` 拒绝发单。`OrderIntent.Offset` 非空时以 `banexg.ParamOffset`（`open`/`close`/`close_today`/`close_yesterday`）发出并不再附带 `ParamReduceOnly`；`Snapshot` 把每个方向的持仓与今仓量放入 `VenueSnapshot.Buckets`（净量仍在 `Positions`），余额请求带 `banexg.ParamSettledCash`。注册时以 `*UnsupportedError` 拒绝：期权、结算币种不等于账户 `SettlementDomain` 的品种、双向持仓品种但会话证明缺 `TwoSidedPositions`。`Submit` 的订单类型只有 `market`/`limit`，post-only 意图以 `limit` + `banexg.ParamPostOnly` 发出（banbot 内部订单风格名 `core.OdTypeLimitMaker` 不传给 banexg，见 `core.VenueOrderType`） |
| `banexg_transport.go` | `BanexgExecutionTransport`：把整次 SDK 调用绑定到 owner 上下文 |
| `banexg_external.go` | 外部（非本策略）订单的恢复 `RecoverExternal`、`RecoverExternalReport` |
| `banexg_funding.go` | 资金费与现金恢复 `RecoverCash` |
| `banexg_instrument.go` | `InstrumentFromBanexgMarket(id, market, settlement, BanexgRules)`：任意资产类别的 `banexg.Market` 经 `exg.RuleSpec` → 注入的 `RuleResolver` 得到 `*rule.RuleSet`，再由 `NewInstrument` 派生 `Instrument`（现货/股票/ETF/债券、正反向永续与交割合约、保证金外汇/CFD）。`BanexgRules` 携带场所 id、解析函数、日历 id 与品种级 `rule.Patch`；本包不读配置。数量步长、手数、tick、乘数、最小值、结算币种全部来自规则集（股票的 `Precision.Amount` 只是股数步长，整手与最小买入量由规则集给出）。期权市场由 `Strike`/`OptionType`/`Expiry` 与 `BanexgRules.UnderlyingID`（标的的账本 id，由调用方从目录解析）构造 `EuropeanOption`（行权方式与交割方式取自规则集事实，未知交割按现金到期内在价值）；缺标的返回 `*UnsupportedError`；债券（`market.Bond`）由 `BondTerms` 构造（`BanexgRules.Zone` 为日期所在时区） |
| `banexg_limit_price.go` | `DefaultLimitPrice`：基于分钟成交量与盘口的被动限价；盘口时间戳同样经 `observedBookMS` 判定 |
| `quote_reuse.go` | `ReuseRecentQuotes(fetch, maxAge)`：按品种复用最近一次成功的有效报价（`maxAge` 内且未过 `ValidUntilMS`），并发读取共用一次抓取，失败不缓存；`EmbeddedQuoteReuse`（1 秒）供内嵌时序入口与混合账户使用。需要“某时刻之后观测”的报价的调用方用 `WithQuoteNotBefore(ctx, atMS)` 标记（因子 runner 以目标可执行时间标记），缓存报价早于该时刻时重新抓取；`SharedAccountBorrow.VisibleQuote` 把该标记从调用方传给账户报价源 |
| `legacy_sender.go` | `LegacySender`/`LegacyExchange`：旧 TS 实现的 SDK 写操作门控（OS 租约 + owner） |
| `market_stream.go` | `StartBanexgMarketStream`：账户级盘口订阅，驱动报价与模拟成交；REST 快照与 websocket 唤醒订阅均请求 `accountQuoteDepthLevels`（5 档），场所报该档位无效（`CodeParamInvalid`）时退回 SDK 默认深度；同一品种的 REST 快照间隔不小于 min(TTL/4, 1s) |
| `market.go` | `Quote`、`FundingObservation`（引擎中立的观测值） |

### 意图、计划与订单（`intent*.go`、`coordinator.go`、`rebalance.go` 等）
| 文件 | 作用 |
|---|---|
| `intent.go` | `EligibleIntent`（条件、触发、预留、成交、取消的本地状态机）、`ExitSelection` |
| `intent_store.go` | 意图/快照读写、`StrategyCheckpoint`、`StrategyAcceptedEvent`、`StrategyTotals` |
| `ledger_types.go` | `Instrument`、`Plan`、`OrderIntent`、`StoredOrder`、`FillReport`、`VirtualLot`、`CashEvent`、`AccountSnapshot`、`RealOrderState` 等核心类型 |
| `coordinator.go` | `Coordinate`：按账户快照与目标计算每个品种的增减量；`SubmitEligible` |
| `rebalance.go` | `PrepareRebalance*`（校验 → `rebalance_plan.go` 纯规划 → 单事务提交）、`CombinedRebalance`、`PreparedRebalance`；内部对冲在中间价成交，只为真实残量建单；同一策略在同一计划内平多头 lot 与空头 lot（两侧都是退出意图，如“全部平仓”或多头止盈与空头止损同 tick 触发）也在内部互抵，两个 lot 同价平仓、不产生场所订单，其余同策略相反意图（双向开仓、翻转）仍以 `self_cross` 拒绝；净额后任一真实腿低于品种 `MinSteps`、或增加敞口的腿（含翻转的增加部分）低于 `MinNotional` 时在准备阶段（尚未提交任何状态）返回 `ErrVenueMinimum`；仅减少净持仓的腿（`ReduceOnly`）不检查 `MinNotional`（场所对 reduce-only 豁免最小名义额，由场所裁决，确定性拒绝记为 `Rejected`），`PrepareOrder` 同此规则，因此止损/退出不会因持仓贬值至最小名义额以下而被拒或冻结账户 |
| `strategy_rebalance.go` | `StrategyRebalance`（Full/Patch 两种目标更新）、`PrepareStrategies*` |
| `strategy_writer.go` | `ClaimStrategyWriter`：策略写者 epoch CAS 认领。新命令的 epoch 或序号不符合当前写者状态时返回 `ErrStaleStrategyWriter` |
| `order_policy.go` | `OrderPolicy`：提交与内部撮合的划分（近价限价才可挂单、独占 lot 规则） |
| `protection.go` | `PositionProtection`（软件止损/止盈/追踪）的准备与评估 |
| `conditional.go` | `ConditionalOrder`/`ConditionalReservation`：原生休眠减仓单及其能力证明 |
| `risk.go` | `validatePlanReservation`：发送前按最新权益复核组合预留 |
| `exposure.go` | 确认敞口、预留敞口（`reservedCarriedExposure`） |
| `attempt.go` | `OrderAttempt`：提交/撤单/恢复的不可变审计记录 |
| `quantity.go` | `QuantitySteps`、`AllocateSteps`：步长取整与按需求比例分配 |
| `limit_price.go` | 被动限价算法（与交易所无关的纯函数） |
| `sim/ohlc_profile.go`（包 `execution/sim`） | 回测用 OHLC 撮合（历史延迟、对齐、止损限价顺序；`SlippageBps` 与 `Slip` 对市价类成交加单边不利滑点）。bar 内进度与时间的换算由 `ohlcClock` 完成：全天候品种（或 bar 无品种/无 `EndMS`）是 `bar.Time` 起一个固定周期，与原公式逐值相同；时段日历品种从 bar 的真实开盘（日线为首个时段，夜盘时早于零点标签）到 bar 自身的 `EndMS`，只计时段内的交易时间，成交时刻不会落在午休/夜间，在 bar 收盘时刻或之后创建的订单不在该 bar 撮合。`ProtectionTime`（保护单成交时刻，自收盘倒推）、`CutBar`、`OHLCBarOpenMS` 用同一时钟；各方法的 `tfSecs` 参数仍是名义周期 |
| `sim/backtest_rules.go` | 回测记账规则的无状态浮点函数：资金费（`FundingPoint`、`MergeFundingPoints`、`RealFundingCost`、`ApproxFundingCost`）、数据空洞与退市强平定价（`GapConfirmDelayMS(cal, lastMS, tfMS, gapBars, minHours)`：全天候为 `gapBars × tfMS`，时段日历为 `lastMS` 之后日历期望的第 `gapBars` 根 bar 的结束时刻，二者都不短于 `minHours`；`GapExitPrice`、`DelistExitPrice`、`GapFillTime`）、爆仓与亏损补保证金判定（`LiquidationBreached`、`MarginWithLossTopUp`）；订单与钱包状态由调用方（当前为 `biz.SimBroker`）持有，实盘不使用 |

### 待执行（pending）
| 文件 | 作用 |
|---|---|
| `pending_registry.go` | `PendingDefinition`、`LoadPendingBook`、`SeedPendingBook`、`AdvancePendingExecution`（账户自主节拍） |
| `pending_order.go` | `PendingOrder`：单个经济 lot 的入场/保护状态 |
| `pending_command.go` | `PendingCommand`（创建、退出、撤入场）及其 `ApplyPendingCommand` |
| `pending_controller.go` | 挂单推进：撤单、保护、入场的统一规划 |
| `pending_coordination.go` | `CoordinatePending`：输出策略级绝对目标 |
| `pending_feed.go` | 公共时钟（feed）的观测、过期与挂单绑定 |
| `pending_native.go` | 原生保护单的放置、撤销、成交同步 |
| `pending_revocation.go` | 冲突预留撤销（新合约不可继承单 lot 的挂单许可） |
| `pending_sequence.go` | `sequenceOpposite`：同策略相反方向增量/减量在自成交（`self_cross`）拒绝后的跨 tick 排序；`PendingOrder.ReductionHolds` 为其持久化的优先级计数 |
| `pending_oco.go` | OCO 入场组：`PendingCreateSpec.OCOGroup` → `PendingOrder.OCOGroup`/`OCOSeq`；`validOCOGroup`、`nextOCOSeq`、`SharedAccount.resolvePendingOCO` |
| `pending_isolation.go` | `isolateRejections`：自主 tick 中把可归因的入场拒绝隔离为单个入场的终止，而不是冻结账户 |

### 策略政策与时序（`policy_*`、`time_series_*`、`checkpoint_page.go`、`projection.go`）
| 文件 | 作用 |
|---|---|
| `policy_acceptance.go` | `PolicyAcceptance`/`PolicyReceipt`/`PolicyEvidence`；原子接受与恢复（`AcceptPolicyBatchContext`、`ResumePolicyContext`） |
| `policy_reconcile.go` | `CancelPolicyEntriesContext`：先结算入场单再冻结退出锚点 |
| `time_series_legacy.go` | `SharedAccountBorrow.BindTimeSeriesLegacy`：给由 `SharedOrderMgr`（直接写挂单账本、无 create 命令）创建的 lot 补上机器人 create 命令本应提交的时序元数据，使 Hub 机器人可选中、投影并退出它；幂等，不改变归属、数量、成本与保护（`TimeSeriesLegacyBinding`，含 OCO 组与未成交入场的 `TimeSeriesLegacyEntryClock`） |
| `time_series_takeover.go` | `BindTimeSeriesTakeover`（借用者、`Hub`、`HubClient` 同名）：自动接管的 lot 获得与机器人 create 命令相同的展示元数据，可被时序出场选中并投影 |
| `time_series_command.go` | `TimeSeriesExitCommand`、`TimeSeriesMetadata`（`RoundMS`：机器人按品种时段日历给出的开仓轮次标签，全天候为 0）、`ApplyTimeSeriesExit`（账户内统一分配数量预算） |
| `admission_policy.go` | 账户级开仓准入（`max_open_orders`、`max_simul_open`），各机器人以写入者 id 登记、owner 取最严；`admissionRound` 给出 `max_simul_open` 的计数轮次：有 `RoundMS` 用它（owner 不持有日历），否则按 `CreatedMS` 落在周期的 epoch 网格上 |
| `time_series_projection.go` | `TimeSeriesProjectionRequest/Page`；借用者、Hub、RPC 三种 `TimeSeriesProjectionPort` 实现 |
| `projection.go` | `EventsAfter`、`ProjectionCursor`、`AdvanceProjection`（游标式投影） |
| `checkpoint_page.go` | `StrategyCheckpointsAfter`：按前缀分页读取检查点 |

### Hub（`hub*.go`、`HUB.md`）
| 文件 | 作用 |
|---|---|
| `hub.go` | `Hub`、`HubAccountRegistration/Binding/Factory`；`Register`、`use`（借用）、`Close`；目标命令的幂等与 epoch 校验 |
| `hub_rejection.go` | 拒绝分类：`RejectedError`（封闭码 `limit_off_tick`/`risk_limit`/`spot_short`/`self_cross`/`admission_limit`/`account_not_ready`/`stale_entry`，`Scope` 仅 owner 内部归因、不经 RPC）、`venueMinimumError`、`hubRejectionCode`（决定哪些失败以固定码回传）；下单规则拒绝 `*OrderRejection` 的封闭码集 `orderRejectCodes`（全部 `rule.Reason` 与账本码）、`IsRejectionCode`、`hubRejection`（机器人侧还原） |
| `hub_route.go` | Hub 命令的泛型路由：`hubRoute[Req,Resp]`（名称、Hub 处理函数、`withEntryRejections`/`withUnsupported` 选项）、`hubReply[Resp]`（`Result` + 可选 `hubFault`）、`hubFault`（只含固定码与标志：`Rejected`、`CancellationRecovery`、`EvidenceChanged`、`SendFailed`、settle 版本）。服务端失败映射只在 `hubRoute.execute`（allowlist 拒绝码、`ErrVenueMinimum`/`ErrStaleStrategyWriter`、恢复标志，其余一律通用失败，原始错误只交给 `SetErrorObserver`，路径形如 `/v1/<name>`），客户端还原只在 `hubFault.err`；`callHub[Req,Resp]` 按 `HubClient` 是否带 `local` 走 socket 或进程内直调 |
| `hub_routes.go` | 全部 37 条路由的声明（每条命令独立的请求/响应类型，账户命令请求为 `hubAccountCmd[T]`）与 `hubRouteTable()`（socket 分发表） |
| `hub_clone.go` | `hubCloner[T]`：按类型一次性编译的深拷贝，语义对齐 JSON 视图（丢弃未导出与 `json:"-"` 字段，`omitempty` 空值为 nil；`any` 内的动态类型保持不变；`time.Time`/`dnum.Dec` 按不可变值复制，其余自带编码的类型走 JSON 回环） |
| `hub_rpc.go` | `HubServer`（Unix socket，`POST /v1/<name>`，JSON）、`hubRoute.endpoint`（严格解码：请求体上限 4MiB、禁止未知字段、禁止尾随数据）、`HubClient`（一个长连接 `http.Transport`，空闲连接上限 16，类型化方法各为一次 `callHub`）。失败原因不随 RPC 返回（可能含凭据；客户端只见 `hub operation failed; inspect account recovery state before retrying`），由 `SetErrorObserver` 交给宿主：`entry/hub.go` 把操作路径与错误写入 Hub 本机日志 |
| `settle_remote.go` | 远程 Hub 结算事件传输（P12-2）：`SettleEnvelope`/`SettleOutcome`、`SettleProtocolVersion`、类型化错误 `SettleProtocolError`/`ErrSettleUnsupported`/`SettleDeliveryError`、`SharedAccountBorrow.ApplySettle`（唯一应用路径，记录 `SettleStatus`）、`Hub.ApplySettleEvent/SettleState/SettleStatus`、`SettlePort`、`RemoteSettle`（超时 10s、1s→30s 退避）、`SettleHealth` |
| `hub_port.go` | 能力接口 `HubOrders`/`HubQueries`/`HubPolicies`（合成 `HubPort`，`biz.HubOrderMgr`/`HubAccountReader` 所用）与 `HubOperations`（合成 `HubAccountAPI`）；`*Hub`、`*HubClient`、`*LocalHubPort` 均有编译期断言。`LocalHubPort`（`NewLocalHubPort(hub)`，nil 返回 nil）不经序列化：对请求与响应各做一次 `hubCloner` 深拷贝后直接调用路由的 Hub 处理函数（不与 owner 共享指针/切片/map），套用同一份失败映射与观察者；无请求体故无 4MiB 上限；调用带 30s 超时。`hub_route_test.go` 对每条路由在 socket 与进程内两条路径上运行并要求结果与错误类别一致；`Close` 不释放 Hub |
| `hub_recovery.go` | `NewHubWithRecovery`：凭据无关的恢复登记（重启后等待重新认证） |

### 债券与期权账本（`bond.go`、`book_exercise.go`、`book_margin.go`、`book_events.go`）

- **债券**：`BondTerms{Face, Coupon, Freq, IssueMS, MaturityMS, DayCount, QtyUnit, Zone}`（来自 banexg `BondInfo` / `bond_info` 序列，不来自代码）。`QtyUnit` 为 `face`（数量为面值单位，价格按每 100 面值，乘数 0.01）或 `bonds`（数量为张数，乘数 Face/100）；空表示数据源未声明，回退到 profile 的面值约定并以 `Known()==false` 标示。价格口径由规则 `settlement.accrued` 决定（净价报价：买方另付应计利息）。`Trade.Accrued` 是成交按交收日计的应计利息总额：现金流出 = 净价 × 数量 × 乘数 + 应计，持仓 `Accrued` 随头寸携带，卖出时按比例归还。`Book.SetValuationTime` + `AccruedInterest(id, atMS)` 给出估值日应计（15 分钟缓存），`AccountValue.Accrued` 单列，`Unrealized` 与 `PositionValue` 为净价口径，`Equity` 含应计。日算法 ACT/ACT、ACT/365F、ACT/360、30/360 系列见 `pricing/`（11_pricing.md）；零息券/贴现券 `Coupon=0` 无应计，到期按 100 兑付。
- **事件**：`Coupon`（`PerUnit`；`PayAtMS > AtMS` 时在登记日声明应收，`Receivable.Accrued` 记入已买入的应计份额）→ `CouponPay`（付息日现金到账；收入 = 票息 − 买入时支付的应计）；`Redeem`（到期日按面值 100 兑付，需债券条款且已到期，未收回的应计从已实现盈亏中扣除）。`SettleEmitter.Track` 对带 `Bond` 的品种按条款排期票息与兑付，登记日偏移来自 `settlement.coupon_record_days`（任何 profile 均未设置，默认付息日当天）。
- **期权**：`EuropeanOption{UnderlyingID, Right, Strike, ExpiryMS, Exercise, Delivery, UnderlyingStressMax}`。权利金：多头全额支付无保证金；空头保证金取场所金额（保证金模式非 cash 时），否则规则集 `margin.option`（`OptionMargin.PerUnit`：权利金 + max(Rate×标的价 − 虚值额, Floor×(看涨取标的价/看跌取行权价))，是 FINRA 4210(f)(2)(A)/Cboe 公式的**近似**，数值为未核实的 profile 默认），都没有则 `CheckOrder` 以 `RejectNoMarginModel` 拒绝、`AccountValue.MarginUnknown` 报告，不会按 0 计。空头估值需要标的价（`RejectUnderlyingUnavailable`，估值缺标的加入 `MissingMarks`）。
- **到期**：现金交割按标的 fixing 的内在价值结算（`EventExpiry`）；实物交割按 `settlement.exercise_policy`：`auto_close`（默认）在到期时点以期权最近成交价平仓（`EventExpiryClose`，日志注记 "closed before physical delivery"）；`exercise` 行权入标的（`EventExercise`：期权腿按内在价值平仓、标的腿按行权价成交并以 fixing 建仓，标的须已登记、为现货估值且同结算币种，空头方需 `short_allowed`），行权失败回退为平仓。美式期权由持有方以显式 `EventExercise`（`Price` 为标的价，`Steps`）提前行权，欧式返回 `ErrExerciseNotPossible`。未知交割按现金。
- **实盘/`Store` 账户**（`store_optbond.go`、`bond.go`、`venue_settle.go`）：期权与债券与 `Book` 同一套记账（`Store` 把 `Book` 事件结果归属到策略 lot，账户仓位由 `Book` 重述）。支持：期权多空开平、空头保证金准入（`Store.admitShortOption` 只提供端口，判定是纯函数 `optionMargin.AdmitShort`（`option_admission.go`）：场所金额 > profile 公式 > `RejectNoMarginModel`，标的价取自账户登记的行情，缺则 `RejectUnderlyingUnavailable`，现金不足 `RejectInsufficientFunds`）、盯市、`Expiry`/`ExpiryClose`/`Exercise`；债券成交现金含应计利息（`fillAccrued`，成交按 T+N 结算日计息，需要交易日历：`SharedExecutionOptions.Calendars`/`Store.SetCalendars`，无日历的 T+N 债券成交为 `ErrCalendarUnknown`；场所回报的 `FillReport.Accrued` 优先；`BondTerms.QuoteMode=dirty` 时成本 = 报价成本 − 应计）、`Coupon`（登记日声明应收 `rcvattr/<事件>`）→`CouponPay`（付息日，含登记日早于付息日）、`Redeem`、零息债。已结算（`Position.Closed`）的品种拒绝新订单与成交。无声明压力上界的空头期权，抵押品取行权名义值。
- **归属规则**：持有人 = 数量非零的 lot + 外部仓位（策略 ""），按（策略, lot）排序；每笔每单位金额在同方向内按数量比例分配，每一侧只舍入一次、余额单位按最大余数分配；解释不了的金额进未分配余额（`<事件>Residual`）；平仓类事件（`Redeem`/`ExpiryClose`/`Exercise`）对每个 lot 精确；它们只等待已发出的订单（`*WorkingStateError`），未终结的挂单本定义不阻塞（结算后的品种拒绝新活动），拆股/配股才因挂单本活动 lot 阻塞。`CouponPay` 付给登记日持有人（记录 `rcvattr`），`份额 − 买入应计` 计入 `lot.Income`。行权/被指派：期权 lot 按内在价值平仓（仅已实现），标的按行权价现金交割进每策略的交割 lot `delivery:<期权id>`（成本取 fixing）；外部持有人、标的不是整数步长或空头无标的可交付时返回 `ErrExerciseNotPossible`，发射器回退为 `ExpiryClose`。
- **场所事实优先**：`Store.ExplainVenueSettlement`（`venue_settle.go`，`SharedAccountBorrow.reconcile` 在对账前调用）用与发射器相同的确定性事件 id 入账场所快照所证明的事件，金额逐项相符才入账，不猜测：(1) 场所已付票息——持仓债券中，付息日晚于账本最后已切换交易日（`SettleState.Days`）、`coupon:<id>:<付息日>` 尚未入账的票息，取使现金差额等于 持仓 × 每单位票息（按币种刻度舍入）的最长前缀（最后一期票息随兑付到账，场所没付则前缀为空）；(2) 债券到期兑付（`redeem:`，面值 100，现金差额先扣兑付额再匹配最后一期票息）；(3) 现金交割期权到期（`expiry:`，单个期权按现金差额还原整 tick 的内在价值，作废为零现金）；(4) 实物交割期权到期（事件 id 取账户 `exercise_policy` 对应的排期 id：`exercise:`/`expclose:`）：作废（标的无变化且无现金，`exercise` 策略记 `Exercise` 于行权价、`auto_close` 记 `ExpiryClose` 价 0），或交割（标的持仓变化 = 张数×乘数、现金 = 行权价×标的数量且方向相符；场所不报告 fixing，取标的最近行情，不在价内则取价内一个 tick，记 `Exercise`）。之后到达的本地排期事件得到 `ErrEventReused`，`SettleHost.Tick` 对这些种类视为已完成；先到的本地事件使场所报告无需解释。`SettleEmitter` 对债券票息只排期早于其开始跟踪该日历时刻（首次推进或账本最后已切换日 0 点）之后的付息日，历史票息不会记给当前持有人。解释不了的（提前行权/被指派、数量仅减少、多个期权合并差额、与上述不符的现金）不入账，对账以类型化的现金/仓位不一致冻结账户。实盘实物交割期权应设 `settlement.exercise_policy: exercise`：`auto_close` 在到期时点按最近价平仓，场所随后交割时账本与场所不一致，冻结。
- **不支持（均为类型化错误）**：反向期权、多腿组合与组合保证金、提前行权/被指派（对账冻结）、`Hub` 进程无交易日历时 T+N 债券成交（`ErrCalendarUnknown`）、场所未列出标的的期权（`UnsupportedError`，`entry.withUnderlying` 只在场所 `GetMarket(market.Underlying)` 可解析时填 `UnderlyingID`）。未经真实券商验证：保证金公式、费用与应计口径均基于夹具场所。

### 账本、结算与期权（`ledger*.go`、`settlement.go`、`*_settlement.go`、`option*.go`）
| 文件 | 作用 |
|---|---|
| `ledger_fill.go` | `planFill`（一笔场所成交在冻结分配间的纯计划：成本/费用/应计利息拆分、lot 更新、已实现盈亏、现金与按提交顺序排列的过账 `Entries`）、`planAccountFill`（Book 记账之后真实账户仓位、重分类与过账的纯计划）、`lotAccrued`；只依赖输入与 lot 加载回调，不接触存储 |
| `ledger_rules.go` | 策略 sleeve 账本的共用规则（非算术部分）：资金费计息窗口 `FundingAccrualMS`（上限 `MaxFundingAccrualMS`、年长 `FundingYearMS`）、净额取下限判定 `FundingNetUnfloored`、现货免资金费/禁空 `FundingExempt`/`ShortForbidden`、滑点方向 `SlipDirection`、费率校验 `ValidCosts`、爆仓核销净值 `WriteOffNAV`；两个 `Ledger` 实现只在数值类型上不同 |
| `ledger_funding.go` | `fundingAccrual`：资金费近似（BtFeatureLevel 13 净多头口径，按计费步归并、带符号项对 0 取下限、缺 bar 腿在持空头时补项）；项一律以 float64 计，返回应记的现金增量，由各 `Ledger` 以自己的数值类型入账 |
| `ledger_sleeve.go` | `Ledger` 接口（`Mark`/`Trade`/`Funding`/`Liquidate`/`State`）与 `LedgerState`；`Sleeve`：float64 快速实现（因子回放的账本，含现货守卫、PIT 退市平仓与惩罚/退款/缺口损失、终局清算 `CloseTerminal`、`SleeveObserver` 归因钩子） |
| `ledger_book.go` | `BookLedger`：以 `Book`（dnum、整数步长 1e-8、8 位小数）承载同一 `Ledger` 语义；规则与资金费累加与 `Sleeve` 共用，两者对同一脚本的 NAV/费用/资金费一致到十进制舍入（`ledger_parity_test.go`） |
| `ledger_env.go` | `LedgerEnv`：账户层注入的行情端口（FX 汇率、交易日历、标的行情）；`Store` 只通过 `UseEnv`/`Env()` 持有一个引用，不再自带 FX/日历/行情回调；`NewSharedAccount` 创建并按 `SharedExecutionOptions` 装配 |
| `instrument_model.go` | 每品种策略接口 `Valuation`（估值/盈亏/成交现金）、`MarginModel`（保证金、风险总量、空头准入）、`SettlementModel`（结算周期、默认做空/资金费、债券应计）、`Lifecycle`（有效期、终结事件），由 `Instrument.model()` 按估值类型与条款选择（零大小值，无分配）；`bookInst` 在登记时缓存 `cashSettled/spot/inverse`，`Book.trade` 保持线性/现货快路径 |
| `option_admission.go` | `ShortAdmission` 与 `optionMargin.AdmitShort`：空头期权准入的纯判定 |
| `rebalance_plan.go` | `prepareRebalance` 的纯规划段：`validateRebalance`、`planRebalance`（逐品种校验、携带目标、组合预算）、`planCrossing`、`planLegOrders`、`planConditionalOrders`；提交段在 `rebalance.go`（`commitRebalance`） |
| `pending_command_plan.go` | `applyPendingCommand` 的纯修订函数（`admitPendingGate`、`planPendingCreate`、`reviseEntry`、`reviseExit`、`pendingCommandCheckpoints`） |
| `pending_tick_plan.go` | `advancePendingDefinitions` 的纯步骤（有行情子集、减仓保持、自主计划标识、按策略拆分更新） |
| `order_reopen.go` | 受审计的运维命令 `OrderReopen`：把被拒后又收到成交的订单经 `EventReopen` 从 `Rejected` 移到 `Unknown`，同事务写 `OrderReopen` 事件日志（命令与被覆盖的状态/尝试）与恢复尝试记录；`Store.ReopenRejectedOrder`、`OwnerExecutor.ReopenRejectedOrder`、`Hub.ReopenRejectedOrder`、Hub 路由 `order-reopen`；web 运维入口尚未接入 |
| `ledger.go` | `ApplyFill`（校验 `deriveFillIncrement` → 纯 `planFill`/`planAccountFill` → 同事务提交 `commitFillPlan`/`commitAccountFill`：去重、高水位、分配、lot、现金、费用、账本、检查点）、`ApplyCashEvent`、`Snapshot` |
| `instrument.go` | `NewInstrument(InstrumentSpec)`：由 `*rule.RuleSet` 派生 `Instrument`（估值模型、结算币种、步长、tick、乘数、最小值、版本 = 规则声明的哈希 `rule-…`）；`Hedged`/`UsesOffsets`/`SellLockDays`/`MarginLiquidates`；`Plain()` 返回同单位、无规则的普通描述；`UnsupportedError`/`ErrUnsupported`、`ErrRulesUnbound` |
| `book_types.go` / `book.go` | 多资产账户账本 `Book`：按币种的现金簿、按方向的今/昨/冻结/锁定仓位、逐单 `FeeState`、应收、日志 `BookEntry`；`ApplyTrade`、快照 `Snapshot`/`RestoreBook` |
| `book_events.go` | `Book.Apply(BookEvent)`：出入金、换汇、换日、逐日盯市、资金费、隔夜利息、分红（除权日应收→派息日现金）、拆股送股、配股、到期/退市现金结清、付息、场所持仓报告 |
| `option.go` | 描述符取规则：`Instrument.rulesAtTime(atMS)` 在 `RulesAt` 非空且 `atMS>0` 时取该时点的规则集，否则取 `Rules`；`CheckOrder` 以 `OrderRequest.AtMS`（缺省账本最近事件时间）调用，手续费同理。`NewInstrument` 在有 `History` 时取各版本最细的数量步长与价位 |
| `book_valagg.go` | 增量估值：`Book.TrackMarks`、`MarkMoved`、`VerifyValue`/`DiffValues`（见“多资产账本”的增量估值） |
| `book_view.go` | `Book.Value(marks, fx)`（基准币种估值，缺汇率/标记价即“不可用”；`TrackMarks` 的账本走增量路径，否则等同 `ValueFull`）、`CheckOrder`/`PlaceOrder`/`CloseOrder`（规则检查、类型化拒绝、平仓拆腿、冻结） |
| `account_view.go` | 账户只读视图 `AccountView`（`CashView`/`PositionView`/`SideView`）：`Book.AccountView`、`Store.AccountView`、`SharedAccountBorrow.AccountView`、`SnapshotAccountView`（供 `web/live` 的 `/account_snapshot`） |
| `book_store.go` | `Book` 接入 `Store`：`BindInstruments`、`ApplyBookEvent`、`BookView`、`BookJournal`/`BookJournalPage`；成交、净仓、现金三个汇聚点的同步；`admitByRules`、`offsetLegs` |
| `market_guard.go` | 撮合守卫：`MarketState`、`BarLimits`、`Instrument.GuardFill`、`LiquidationDue`（Paper 与回测共用） |
| `sim/guard.go` | `OHLCProfile.MatchPendingGuarded`：在 bar 匹配结果上套用 `GuardFill` |
| `settlement.go` | 内部撮合 `ApplyInternalMatch`、资金费 `ApplyFunding`、外部持仓 `ApplyExternalPosition`、对账 `Reconcile` |
| `external_attribution.go` | `AttributeExternal`：把隔离的外部持仓明确归属给策略（不自动解冻） |
| `auto_takeover.go` | `AutoTakeoverExternal`：仅对有完整成交证据的隔离账本做接管 |
| `terminal_settlement.go` | `ApplyTerminalSettlement`：永久现金结清（无成交报价） |
| `option.go` / `option_expiry.go` | `Instrument` 估值契约辅助（`IsSpot`/`IsOption`/`IsCashSettled`/`ShortAllowed`/`HasPerpetualFunding`、`Collateral`、`tradeCash`）：`spot` 按 `1.0 * Notional` 全额占用抵押且按买卖成交额增减结算现金、禁止裸卖空、不收付永续资金费；现金欧式期权的 payoff、抵押与到期结算（仅研究/模拟） |

### 模拟盘与跨场（`paper*.go`、`crossvenue.go`）
| 文件 | 作用 |
|---|---|
| `paper.go` | `PaperAdapter`：确定性本地撮合（滑点、tick 取整、费用、挂单按可见买卖价触发）。带规则集的品种：`SetMarketState` 提供涨跌停价、状态、时段，停牌（或只平状态下的开仓）拒单，时段外/集合竞价/涨跌停封板不成交（限价单继续挂单，市价单拒单）；费用改用规则集逐项计算并写入 `FillReport.Fees`；`MarkToMarket` 做逐日盯市（变动盈亏入现金、成本移到结算价）。持仓按净额记账 |
| `paper_funding.go` | `ApplyPaperFunding`：模拟资金费 |
| `paper_persistence.go` | `NewDurablePaperAdapter`：可选的模拟场 SQLite 操作日志与回放；不成交的报价只在内存生效并延迟记录，下一次任何日志操作前合并为一条 `quotes` 操作（每品种仅保留最新一条，按品种 ID 排序，证明在整批应用后计算）；成交报价仍逐条记 `quote`；旧版每报价一条的 `quote` 日志照常回放；崩溃只丢报价新鲜度 |
| `paper_history.go` | `BindStore`：冷历史读穿透 |
| `crossvenue.go` / `CROSSVENUE.md` | `CrossVenuePaper`：独立 SQLite 的跨场现货模拟（非 Store，不共享永续 lot） |

### 存储与迁移（`store*.go`、`storage_*.go`、`migration.go`、`archive.go`）

订单详情通过 `ReadOrderLifecycle` 在独立 SQLite 只读连接上核对账户和策略 lot 元数据，并读取已持久化的命令受理、提交及撤单尝试、委托状态和成交入账。查询上限为一秒及 512 条匹配事实，且可能扫描同账户的历史事件。查询不经过账户执行队列。提交与撤单请求使用尝试开始时间，确认和交易所撤单状态的时间保持为 `null`。累计回报的价格可能是均价，逐笔明细省略该价格。内存账本和无法读取 SQLite 文件的机器人使用订单快照。
| 文件 | 作用 |
|---|---|
| `store.go` | `Store`：SQLite 账户级记录门面；`OpenStoreWithLeaseDir`、`SavePlan`、`PrepareOrder`、`Order`、`Plan` |
| `store_lock.go` / `store_lock_unix.go` / `store_lock_windows.go` / `store_lock_other.go` | 发送方租约（`SenderIdentity`、`acquireSenderLeases`）；Unix 用 `flock`，Windows 用 `LockFileEx`，其他平台为空实现 |
| `storage_transaction.go` | `storeTxn`（`repo` + Book 过账会话 `bk`）：统一提交边界（`commit`/`readRecord`） |
| `repository.go` | 类型化领域仓库 `repository`（账户/策略/订单/分配/Lot/持仓/事件/检查点/计划/迁移分接口，行类型 `orderRow` 等）；不再有操作枚举与 `[]any` 参数；单行读取缺失返回 `sql.ErrNoRows` |
| `repository_sql.go` | SQLite 实现 `sqlRepo`：每条固定语句经 `stmtCache`（Store 级预编译，事务内用 `tx.StmtContext` 绑定，首次使用的语句在事务内临时 prepare，事务间补齐）与强类型 Scan；SQL 只在这里 |
| `repository_memory.go` | 内存实现 `memRepo`（同一契约，撤销日志整体回滚；可选冷历史）；`repository_contract_test.go` 对两种实现跑同一套契约测试 |
| `orderfsm.go` | 真实订单状态机（含 `EventReopen`：仅 `Rejected`→`Unknown`）：`orderStep(state, OrderEvent, OrderFacts) -> (next, OrderEffects, error)` 是唯一的转移表；`Send`/`acknowledge`/`ApplyFill`/`Cancel`/`Recover`/撤销未发送订单都经 `moveOrder`/`transitionOrder` 写状态，非法转移返回 `*IllegalTransitionError`（`errors.Is(err, ErrIllegalTransition)`）；`orderfsm_test.go` 穷举全部状态×事件 |
| `storage_schema.go` | 建表与 v1 → v4 迁移（影子校验后再删除旧表） |
| `storage_memory.go` / `storage_memory_records.go` | 内存记录模型（`memoryRecord`、索引、撤销日志辅助），供 `memRepo` 使用 |
| `storage_history.go` | 模拟账户冷历史（可选，仅回测输出，不是重启快照） |
| `recovery_page.go` | 启动恢复的分页订单枚举 |
| `migration.go` | 旧版（legacy）迁移表的只读访问（`Migration`、`LegacySource`）与类型 |
| `archive.go` | `ArchiveCommittedEvents`：已提交事件导出为分块 Gob + manifest（审计，不是恢复快照） |

### 订单提交失败策略与下单速率保护（`submit_policy.go`、`pending_refusal.go`）

一张表定义所有提交失败类别（代码 `SubmitPolicyTable`、`submit_policy.go` 头注释同表）：

| 失败类别 | 判定（适配器报告） | 自动重试 | 对策略的呈现 |
| --- | --- | --- | --- |
| 业务拒绝 `refused` | `SubmitReceipt{Rejected, Reason}`：场所针对本次请求作答且未创建订单（资金/保证金不足、涨跌停、不可交易、手数/最小金额、禁止做空、T+N、reduce-only、精度、账户受限、持仓模式） | 永不重试 | 一次类型化拒绝（`EvtOrderRejected`，原因 `venue_*`），对应 pending 入场/退出终结 |
| 限流/临时错误 `throttled` | `*SubmitThrottled`（场所明确限流/临时封禁，未创建订单） | 带抖动的指数退避，同一 client id；次数与总时长有上限（`order_guard.throttle_*`） | 用尽后订单以 `venue_throttled` 终结，一次类型化失败 |
| 结果未知 `unknown` | 其他错误（`CodeExecutionUnknown`、超时、写入后网络错误、5xx） | 永不重发；订单为 Unknown，阻断普通提交，由 owner 按 client order id 对账 | 订单视图为 pending/unknown（`HubOrderMgr.SubmitState`）；超过 `order_guard.unknown_deadline_secs` 后一次类型化失败 `venue_unknown_outcome`（订单仍为 Unknown，继续对账） |
| 熔断 `halted` | 账户下单速率保护跳闸（`order_guard.max_orders`/`window_secs`） | 不发送，直到显式 `ResetOrderHalt`；熔断状态存入账户存储，重启后仍熔断 | 订单被 `order_halted` 拒绝；`SharedAccount.OrderHalt()`（含 `Reason`、`Restored`）与状态接口 `order_halt` 可见，ERROR 日志一次 |

保护性退出（止损/止盈触发）被业务拒绝后：按 `order_guard.protection_retry_secs` 间隔重新触发，最多 `protection_attempts` 次，用尽后放弃并给出类型化拒绝；入场与普通退出被拒绝即终结，下一个策略信号才会重新入场。换月旧腿平仓被拒绝按同一规则处理：不会以毫秒节奏重发旧腿按 bar 节奏做有界重试（见下“换月旧腿拒绝分类”）。

实现要点：`OwnerExecutor.Send` 对 Prepared 订单先过 `SubmitGuard.admit`（滑动窗口速率保护，跳闸后状态 `OrderHalt` 在拒绝触发订单前经 `OnTrip` 写入账户存储，见下“熔断持久化”），再 `submitWithPolicy`（限流重试同一 client id）。订单以 `Rejected` 结束时，`sendPreparedRebalance` 收集被拒订单，`endRefusedPending`（`pending_refusal.go`）在同一事务中终结对应 pending 入场/退出（保护性退出走 `ProtectionRefusals/ProtectionRetryAtMS` 的有界保持）并提交 `StrategyAcceptedEvent{Rejected: code}`；robot 侧 `hub_order_projection.go` 把它投影成 `NotifyOrderRejected`。根因记录：此前被场所拒绝的订单不终结 pending 条目，20ms 的 owner tick 每次重新规划（计划 ID 含 `now`），复现为 2 秒内 111 次下单（`biz/live_fake_venue_retry_test.go`）。配置键 `order_guard` 见 `config/types.go:OrderGuardConfig`，`biz/order_guard.go` 转换为 `SubmitGuardConfig`。

熔断持久化（`execution/order_halt.go`）：熔断记录是账户存储里 `account-risk` 伪策略的检查点 `order-halt-v1`（`orderHaltRecord`：`halted`、`since_ms`、`sent`、`limit`、`window_ms`、`reason`，复位后为 `halted=false` 加 `reset_at_ms`/`reset_by`），SQLite 与内存存储走同一路径（内存账户随进程消失）。`NewSharedAccount` 在返回前 `bindOrderHalt`：读出已存的熔断并 `SubmitGuard.restore`（`OrderHalt.Restored=true`，ERROR 日志），读取失败则启动失败；`OnTrip` 在 `haltMu` 下写记录（写失败只记 ERROR，内存熔断仍有效）。`SharedAccount.ResetOrderHalt(ctx, by)` 同在 `haltMu` 下先写存储再 `guard.Reset()`，写失败保持熔断并返回错误；未熔断时为空操作。入口：Web `GET/POST /api/bot/order_halt`（`web/live/order_halt_api.go`，管理员，复位记入远程审计 `order_halt`/`reset`；`exec_status.order_halt` 同时覆盖内嵌账户与 Hub 账户）、Hub 协议 `/v1/order-halt`（`Hub.OrderHaltStatus`）与 `/v1/reset-order-halt`（`Hub.ResetOrderHalt`、`HubClient.ResetOrderHalt`）。不持久化：限流退避（一次提交内至多 `ThrottleTotal` 的等待，场所未创建订单；重启后订单要么仍 Prepared 以全新预算重发，要么已 Sending/Unknown 永不重发）与发送窗口计数（只统计最近 `Window` 的发送，熔断状态本身已落盘）。

两腿开平标志：账本 `offsetLegs`（先 `boundInstrument` 绑定规则，pending 定义里还原出的品种没有规则集，此前导致 Hub 退出单丢失开平标志）按 `rule.SplitClose` 切分今/昨，`OrderIntent.Offset` 经 `banexg.ParamOffset` 下发；双向持仓品种另带 `banexg.ParamPositionSide`（`hedgedPositionSide`：开仓买多卖空，平仓卖多买空），banexg `ParseOrderOpts` 保留场所有字段的那一个（`dropRedundantHedgeOpt`）。时序退出命令新增 `SignalSID`，owner 只匹配该连续品种信号开出的 lot。

## 核心类型与接口

- **`AccountKey`**（`account_owner.go`）：`VenueSessionIdentity` + `Account` + `SettlementDomain`，三者必须非空且无首尾空白。是账户的唯一身份，与 Runtime 无关。
- **`AccountRegistry` / `AccountHandle` / `OwnerToken`**（`account_owner.go`）：进程内的账户所有者。`Acquire` 返回借用句柄；`DoLocal` 串行执行本地工作；`Stop` 关闭准入，`Join` 等待已接受工作。注释明确：`DoLocal` 不是网络写入 API。
- **`ExecutionAdapter`**（`adapter.go`）：`Capabilities`、`Submit`、`Cancel`、`Query`、`Snapshot`。约定：适配器返回报告而非同步回调；不得从瞬时错误推断"权威不存在"。
- **`AdapterCapabilities`**：`PostOnly`、`QueryClientID`、`AuthoritativeNotFound`、`StableTradeID`、`CumulativeReports`。能力必须被证明，不由交易所名称或 `HasApi` 推断。
- **`QueryResult`**：`Found`、`Authoritative`、`Complete`（数量/成本/费用与成交完整，含确认的零成交单）、`Receipt`、`Canceled`。
- **`OwnerExecutor`**（`adapter.go`）：绑定 owner、Store、Adapter 与操作上下文；默认 15 秒超时，与调用方截止时间取较早者。
- **`SharedExecutionOptions`**（`account_service.go`）：`Memory`、`StorePath`、`SenderLeaseDir`、`Adapter`、`Timing`（`ExecutionTiming`：`ReportTick` 5s、`ReconcileInterval` 30s、`ReconcileRacePause` 500ms，零值取默认，测试经选项注入，无包级可变变量）、`AuthoritativeSnapshot`（复合证明：快照包含全部挂单含原生条件单）、`TakeoverStrategy`。
- **`SharedAccount`** / **`SharedAccountBorrow`**（`account_service.go`）：前者由 Process 持有，拥有 Store、Executor 与报告循环；后者按借用者隔离准入，`Release` 后拒绝所有调用。
- **`Store`**（`store.go`）：所有记录的门面；写入经 `commit`，读取经 `readRecord`。
- **`Plan`**（`ledger_types.go`）：`Sequence`（账户级递增）、`DecisionMS`、`ExpiresMS`、`Intents`、`Targets`、`CarriedIntents/Targets`、`RiskValidUntilMS` 等。
- **`OrderIntent` / `StoredOrder` / `RealOrderState`**（`ledger_types.go`）：真实订单状态 `Prepared`、`Sending`、`Acknowledged`、`Partial`、`Filled`、`Unknown`、`CancelPending`、`Canceled`、`Rejected`。`Sending`/`Unknown`/`CancelPending` 阻止普通增减仓。
- **`EligibleIntent` / `IntentState`**（`intent.go`）：`PendingCondition`、`Eligible`、`Reserved`、`Partial`、`Filled`、`Expired`、`Canceled`。本地 `Cancel` 不等于交易所撤单。
- **`VirtualLot` / `FillAllocation`**：策略虚拟仓位与成交到意图的分配记录。
- **`Instrument`**（`ledger_types.go`、`instrument.go`）：账本的品种描述。`Valuation` 为 `spot`（现金类：加密现货、股票、ETF、债券）、`linear_perpetual` / `linear_future`（按乘数的线性合约；保证金外汇/CFD 为不带资金费的 `linear_perpetual`）、`inverse_perpetual` / `inverse_future`、`cash_european_option`。`Rules *rule.RuleSet` 不序列化；版本以 `rule-` 开头的描述必须带规则集，否则 `ErrRulesUnbound`。无规则集的普通描述（测试与尚未迁移的宿主）按原有平坦模型处理。
- **`Book`**（`book*.go`）：账户级多资产账本，确定性状态机，不读时钟。事件按 ID 幂等（同 ID 不同内容返回 `ErrEventReused`），失败的事件整体回滚。详见下文“多资产账本”。
- **`FillReport`**：`EventID`（幂等键）、`OrderID`、`Steps`、`Price`、`Cost`、`Fee`、`Cumulative`、`AuthoritativeSnapshot`、`Offset`（场所回报的开平标志）、`Fees`（费用分项，合计须等于本次增量费用）等；增量与累计两种模式不可在同一订单内混用（`ledger.go` `ApplyFill` 注释）。
- **`CashEvent` / `CashPosting`**（`ledger_types.go`）：`CapitalTransfer`、`ExternalCashChange`、`Funding`、`Fee`、`Liquidation`、`Reconciliation`。
- **`AccountSnapshot`**（`ledger_types.go`）：结算域币种的现金、未分配现金、策略合计、lot、检查点、冻结标志；其他币种与估值见“多资产账本”的多币种归属。
- **`PendingDefinition` / `PendingOrder` / `PendingCommand`**（`pending_*.go`）：账户自主推进的挂单账本；命令带 `StrategyEpoch` 与 `StrategySequence` 的乐观版本。
- **`StrategyRebalance` / `CombinedRebalance` / `PreparedRebalance`**：策略级目标 → 账户级计划 → 已持久化的准备结果。
- **`PolicyAcceptance` / `PolicyReceipt` / `PolicyEvidence`**（`policy_acceptance.go`）：策略政策的原子接受与重放证据。
- **`Hub` / `HubAccountFactory` / `HubAccountBinding`**（`hub.go`）：账户生命周期独立于机器人连接；`Binding` 必须提供 `Shutdown`（停止并 join 后再关闭存储与传输）。
- **`HubServer` / `HubClient`**（`hub_rpc.go`）：Unix socket 服务与客户端；命令只在 `hub_routes.go` 声明一次（名称、请求/响应类型、Hub 处理函数），服务端按名称分发，`HubClient` 的类型化方法各为一次 `callHub`。`*Hub`、`*HubClient`、进程内的 `*LocalHubPort` 同为 `HubAccountAPI` 的实现；`HubPort`（`hub_port.go`，`HubOrders`+`HubQueries`+`HubPolicies`）是机器人侧最小接口，`biz.HubOrderBridgeConfig.Client` 的类型即 `HubPort`。
- **`BanexgStreamReport`**（`banexg_adapter.go`）：私有流只产生"唤醒提示"（`OrderID`、`UnassignedExchangeID`、`ExternalOrder`、`AccountChanged`），不直接改账。
- **`PaperAdapter`**（`paper.go`）、**`CrossVenuePaper`**（`crossvenue.go`）：模拟撮合与跨场模拟。

## 多资产账本（`Book`）

`Book` 是账户现金与持仓的明细账，全部行为由 `rule.RuleSet` 的数据驱动，没有交易所或市场名称分支。

- **数值模型**（`execution/dnum`）：包内所有金额、价格、数量、费率统一用 `dnum.Dec`（精确十进制：整数系数 × 10^指数，加减取较小指数、乘法指数相加，语义与 `shopspring/decimal` 一致）。系数放得进 `int64` 时整个运算不分配（加减乘比较、`Round`/`RoundCeil`/`RoundFloor`/`Floor`/`Ceil`、`InexactFloat64`、`NewFromFloat` 的最短十进制、JSON/文本编码、`MulDivInt` 的 128 位中间值）；系数溢出 `int64`、指数差超过 18 位或没有快速路径的运算（`Div`/`QuoRem`/`DivRound` 等）回退到 `shopspring/decimal` 再转回，结果与 shopspring 逐位相同，所以快速路径只是优化而非近似。`rule` 仍是 `float64` 并对齐到网格，账本只在边界把它转成 `Dec`（费用先按币种精度 `Round`）。持久化与 JSON 仍是去尾零的十进制文本，存储内容含义不变；`tradePrint`（事件指纹）用 `Canonical()` 形式，等值的不同指数写法指纹相同。`Dec` 与 `decimal.Decimal` 的互转为 `FromDecimal`/`.Decimal()`，仅用于需要任意精度或第三方接口的边界。`dnum_test.go` 以随机与对抗输入（1e-8 步长的大数量、1e-10 的小价格、1e13 名义金额、反向合约、1e-6 费率、`Int64` 边界）逐项与 shopspring 对拍（`DNUM_SEED=n` 换种子）；构建标签 `dnumslow` 关闭全部快速路径（每个运算都交给 shopspring），用 `go test -tags dnumslow ./execution/ ./biz/` 可把整套账本测试与黄金回测在两种算术下各跑一遍，结果必须一致。
- **热路径**：`Book.Value` 逐品种缓存估值（标记价、数量、成本不变则复用，原地更新不分配），遍历现金簿与持仓时不排序、不分配；日志条目只在有消费者（`Journal` 回调、`KeepJournal` 或 `Store`）时构造；`NoDedup` 的账本不计算事件指纹。`Book.Apply` 只在去重开启时才计算内容指纹；内部事件名（`order:<id>` 等）只在有日志消费者时拼接；`AccountLedger.FreeFunds` 与 `Value` 一样按账本版本缓存。基准（`go test -bench 'BookTrade|BookValue' ./execution/`）：一笔成交 0 次分配、约 0.23 µs（改前 40 次、约 0.65 µs），25 个持仓换一个标记价后的估值约 1.1 µs、0 次分配。`BenchmarkBacktestBaseline`（22352 根）约 131–141 ms、1.39M 次分配、88 MB（P6-3 时 164 ms、2.29M；重构前 HEAD 约 150–160 ms、2.34M、167 MB）。回测里每笔成交（入场或出场）的账本记账约 0.8 µs（`bookEntry`+`bookExit` 合计约 8.5 ms/次回测，约 10.4k 笔成交），`Book.Value` 约 9 ms/次回测，没有任何采样落在 shopspring 回退路径。

- **现金簿** `CashAccount`（每币种）：`Available`、`Frozen`（挂单占用）、`Unsettled`（T+N 卖出回款，按日历分批）、`Receivable`（已除权未派息）。`BuyingPower(reuse)` 在规则允许时含未结算回款；`Withdrawable()` 不含未结算与冻结。账户基准币种由 `BookOptions.Base` 指定。
- **持仓** `Position`：`Long`/`Short` 两个 `SidePosition`（`Today`、`Yesterday`、`Frozen`、T+N 锁 `Locks`、成本 `Cost`、买入应计利息 `Accrued`），`Sellable() = Total - Locked - Frozen`。单向模式只用一侧并在反向成交时先平后开；双向模式（规则集 `Hedged()`）两侧独立。
- **换日** `EventRollDay{Calendar, TradingDay}`：今仓转昨仓、锁定天数减一、未结算现金到期转可用。账本不读时钟，交易日由调用方（日历）给出；同一日历的交易日必须递增。夜盘成交记入其所属的下一个交易日（先结算、换日，再成交）。
- **成交** `ApplyTrade(Trade)`：开仓进今仓；平仓按 `Offset` 消耗对应仓位桶。逐笔费用由 `rule.Fee` 计算，每个订单一个 `FeeState`（最低佣金在多次部分成交间只收一次），分项记入 `FeeBreakdown`（佣金/税/过户/交易所/其他）与日志；费用币种按规则集。现金类按成交额收付（债券另加应计利息，成本为净价），合约类只结算已实现盈亏与费用，反向合约以标的币种计。`Trade.Venue` 为真时成交是场所事实，不校验锁与桶容量。
- **平仓桶未知**（`CoverKnown()` 为 false，如只有单一平仓标志的交易所）：账本不断言场所消耗了哪个桶。模拟按“先开先平”（昨仓先于今仓）记账，其中必须来自今仓的部分按平今费率计费，结果标记 `Assumed`，`FeeAlt` 给出今仓优先时的费用（费用上界/下界），持仓标记 `BucketsAssumed`；实盘以场所持仓报告 `EventVenuePosition`（`VenueSide{Total, Today, TodayKnown}`）重述今/昨桶并清除该标记，总量不一致返回 `ErrPositionMismatch`。
- **结算事件**（`Book.Apply`，全部幂等并写日志）：`EventMarkToMarket`（逐日盯市：变动盈亏入现金，成本移到结算价）、`EventFunding`（永续资金费）、`EventSwap`（外汇/CFD 隔夜利息，多空各自的每单位金额）、`EventDividend`/`EventDividendPay`、`EventSplit`（数量与每单位成本重述，零头按给定价格折现）、`EventRights`（配股缴款入仓）、`EventExpiry`/`EventDelist`（按结算价现金结清并关闭持仓）、`EventCoupon`（付息，先冲减买入时支付的应计利息）、`EventDeposit`/`EventWithdraw`/`EventConvert`。规则集不适用的事件返回 `ErrNotApplicable`。
- **增量估值**（`book_valagg.go`）：`Book.TrackMarks()` 的账本（`biz.AccountLedger` 的模拟账户）按结算币种维护持仓市值、浮盈、初始/维持保证金、应计利息的运行和，`Value` 只重估自上次以来变化的持仓，并在每次调用时把每个币种的和折算一次（O(币种数)，汇率变化无需通知）。持仓变化的来源：事件（`clearUndo` 时的撤销表，提交和回滚都计）、`Register`、`MarkMoved(id)`（调用方在任一标记价变化时通知，标的价变化会连带以它为标的的空头期权）、`SetValuationTime`（估值时间的 15 分钟桶变化时重估全部债券）。调用方承诺 `Value` 始终使用同一个 `Marks`，并在下一次 `Value` 前报告所有标记价变化；`AccountLedger` 在 `ObserveBar`/`ObserveMark` 通知，并对没有已观测收盘价、标记价取自运行时最近 K 线价的品种每次估值前通知（`ledgerInst.fallback`）。精确性：十进制和与加和顺序无关，加减一个持仓的贡献与从头求和值相同（指数表示可能不同，同全量路径本就随 map 顺序而变）；缺标记价/汇率的“不可用”语义、`MissingMarks`（含重复的缺标的）、`MarginUnknown` 与全量路径一致。`ValueFull` 是原来的全量重算，保留为参照：`BANBOT_VERIFY_VALUE=1`（或 `execution.VerifyValue`）让每次增量 `Value` 与它比较，不等则 panic；`book_valagg_test.go` 随机成交（含被拒回滚）、资金费、隔夜利息、拆股、到期、标记价缺口、汇率缺口、估值时间、重复登记，逐步断言相等。未 `TrackMarks` 的账本（`MarkTable` 测试、`account_view`）行为不变。
- **估值** `Book.Value(marks, fx)`：现金、应收、持仓市值/未实现盈亏、初始与维持保证金按注入的 `FXRates` 折算到基准币种。缺任一汇率或标记价时 `Available=false`、金额字段全部为零值并列出 `MissingRates`/`MissingMarks`，`Amount()` 返回 `ok=false`——“不可用”不是 0。
- **强平** `AccountValue.LiquidationDue()`：只比较权益与规则集声明的维持保证金；现金账户（股票、债券、现货）维持保证金恒为 0，不会被强平；估值不可用时返回 `ErrValueUnavailable` 而不是强平结论。
- **下单检查** `CheckOrder(OrderRequest)`：状态（停牌/只平）、做空许可、`RoundQty`（整手、零股只能随清仓卖出）、`RoundPrice`（分档 tick）、`CheckNotional`、可卖量、资金；平仓按 `rule.SplitClose` 拆成带 `Send`（订单标志）与 `Bucket`（仓位桶）的腿。拒绝为 `*OrderRejection{Code, Rule}`，`Code` 取 `rule.Reason` 的字符串或 `insufficient_funds`、`session_closed`、`unknown_instrument`、`position_closed`、`expired`、`price_off_tick` 等账本码（期权空头另有 `no_margin_model`、`underlying_unavailable`，经 Hub 作为类型化入场拒绝返回，不重试）。`PlaceOrder` 另外冻结可卖量或资金，`CloseOrder` 释放。
- **在 `Store` 中**：`Book` 的记录保存在检查点命名空间 `account-book`（`cash/<币种>`、`pos/<品种>`、`ord/<订单>`、`rcv/<事件>`、`days`、日志 `jnl/<事件>/<序号>`），SQLite 与内存两种后端相同，随所在事务提交或回滚；内存冷历史只把日志项移出热区。三个汇聚点保持两本账一致：`ApplyFill` 把成交（含 `Offset`、费用分项）记入 `Book`，`writeActual` 把其余路径（单向品种的外部持仓、终结结算、期权到期）的净仓变化同步进 `Book`，`commitEventCash` 把事件现金变化中尚未由成交或账本事件记入的部分记入 `Book` 的对应币种。不变量：`Book` 每个币种的现金合计（可用+未结算）等于该币种的策略现金 + 未分配余额 − 重分类，结算域币种同时等于账户结算现金；`Book` 净仓等于 `exec_position` 也等于各 lot 与外部持仓之和。
- **`Store` 的规则绑定**：持久化的 `Instrument` 不含规则集。`Store.BindInstruments` 按 ID+版本登记带规则的描述，`readOrder` 读出订单时重新绑定；未绑定的 `rule-` 版本返回 `ErrRulesUnbound`。durable 模拟场回放提交操作时同样经 `Store` 重新绑定，所以要先 `BindInstruments` 再绑定模拟场。
- **`Store` 的准入与拆单**：`PrepareOrder` 对带规则的品种执行 `admitByRules`（状态、做空、手数/步长、最小金额、可卖量，返回 `*OrderRejection`）；`rebalance.go` 对使用开平标志的品种经 `offsetLegs` 给每条腿加 `OrderIntent.Offset`，减仓腿按 `SplitClose` 在账户今/昨桶上拆成多张订单。`Reconcile` 收到 `AccountReconciliation.Buckets` 时对已绑定且区分今昨或双向的品种重述 `Book` 的桶，方向总量不一致则以 `ErrReconciliationPositionMismatch` 失败。
- **`Store.ApplyBookEvent`**（`store_events.go`）：按 `ev.ID` 幂等，与策略归属在同一事务内提交，失败不留痕迹。`RollDay`、`VenuePosition` 只动 `Book`；`MarkToMarket` 按策略 lot 实现变动盈亏并把 lot 成本移到结算价；`Funding` 委托 `ApplyFunding`（`Amount` 为零时按费率×名义本金计，`FundingSettlement.Modelled`）；`Expiry`/`Delist` 委托 `ApplyTerminalSettlement`（期权走 `ApplyOptionExpiry`），实物交割返回 `*UnsupportedError`；`Convert` 与非结算域币种的 `Deposit`/`Withdraw` 记入对应币种的未分配余额，结算域币种的 `Deposit`/`Withdraw` 返回 `*UnsupportedError`（用 `ApplyCashEvent`）。`SharedAccountBorrow.ApplyBookEvent` 在账户串行域内把同一事件同时作用于账本与模拟场（`PaperAdapter.ApplyBookEvent`），二者同成同败。`BookView` 给出只读的完整 `Book`；`Store.Exposure(instrument)` 返回每个方向的 `SideExposure{Total, Today, Yesterday, Sellable, Frozen, Cost}`；`Book.AccountView(marks, fx)`/`Store.AccountView`/`SharedAccountBorrow.AccountView`（`account_view.go`）给出每币种现金（总额/可用/冻结/未交收/应收，按基准币折算）与每品种持仓（多空数量、可卖、今/昨仓、成本、均价、标记价、市值与浮盈，含基准币值），`SnapshotAccountView` 由 `AccountSnapshot` 构造不含今/昨/可卖的同形视图；`BookJournal(eventID)`/`BookJournalPage` 读日志。
- **收益归属（`Swap`、`Coupon`、`Dividend`）**：按事件发生时持有该品种的 lot 归属，隔离中的外部持仓视为未分配余额的 lot。同方向内按持仓量比例分配：先把该方向的总额舍入到币种精度，各 lot 取截断份额，剩余的最小货币单位按余数从大到小逐个分配（余数相同按策略、lot ID 顺序）。lot 合计与账户实际金额的差（内部对冲使账户净仓小于 lot 合计、或场所给出的总额）记入未分配余额，账目种类为 `Book<事件>Residual`。分红在除权日把各 lot 份额存为应收（`rcvattr/<事件>`，`AccountSnapshot.Receivables`），`DividendPay` 按该份额付给除权日的持有人，与之后的买卖无关。
- **拆股与配股（`Split`、`Rights`）**：每个 lot 的新数量为 `floor(数量×比例)`；账户实际持有量超出各 lot 向下取整之和的整数步，按小数部分从大到小逐个分给 lot（相同时按策略、lot ID 顺序），使 lot 合计仍等于账户持仓。lot 成本总额不变（每单位成本随比例重述）；应得数量多于所持的 lot 按事件价格收到零头现金并让出相应成本，多得一步的 lot 按同一价格支付并计入成本，舍入尾差归最大的收款 lot。配股数量按多头 lot 持仓比例分配，各自按认购价缴款入成本。**在途状态**：该品种未发出的 `Prepared` 订单被取消；存在已发出未终结的订单、或挂单账本中有活动入场/退出/原生保护单时，事件以 `*WorkingStateError`（`errors.Is(err, ErrWorkingState)`）拒绝且不做任何改动，由宿主撤单恢复后重放。静止的挂单定义随 lot 重述：`Desired` 取新数量，拆股时保护规格的价格（触发位、距离、限价、激活价）除以比例并取整到 tick，未完成的保护触发被清除以便下一拍按新数量重建。此前计划的目标数量由 `restate/<品种>` 记录在下一次合并计划时换算（等于 lot 旧数量的目标取 lot 新数量，其余按比例向下取整）；策略层的目标与价格需自行按新单位重发。
- **多币种归属**（`store_currency.go`）：结算域币种沿用 `exec_account`/`exec_strategy`；其他币种的策略现金、未分配余额、重分类、费用与资金费保存在 `attr/<币种>`，其账户现金即 `Book` 的 `cash/<币种>`，入账时不换汇。成交、费用、资金费、内部撮合、外部持仓、终结结算、盯市与上述事件都按品种的 `SettlementCurrency` 入对应币种；`CashEvent.Currency` 指定非结算域币种的资金事件。`AccountSnapshot` 增加 `Base`、`Currencies []CurrencyCash`、`Receivables`、`MissingRates`；`StrategyCash()` 给出按 `FXRates` 折算到基准币种的策略现金（含应收），`Valued(inst)` 给品种挂上折算率，`Instrument.RiskGross`/`Collateral`/`BaseNotional` 与 `VirtualLot.EquityValue` 因此以基准币种计，风险预算（`Coordinate`、`validatePlanReservation`、合并计划的 NAV 与总敞口）全部在基准币种下评估。汇率经 `SharedExecutionOptions.FX`（`Store.SetFXRates`）注入；缺汇率时 `Equity`、`Valued` 返回 `ErrValueUnavailable`，不按 0 估值。没有注入汇率的账户在 `RegisterAccountQuotes` 以 `*UnsupportedError` 拒绝非结算域币种结算的品种。`exec_ledger` 的金额以事件品种的结算币种计。
- **双向实际持仓**：规则集 `Hedged()` 的品种，`ApplyFill`、`ApplyExternalPosition`（`ExternalPositionEvent.Offset`）、终结结算与盯市的账户侧已实现盈亏和现金取自 `Book` 按开平标志记账的结果，`exec_position` 记录 `Sides{LongSteps, ShortSteps, LongBasis, ShortBasis}`，`SignedSteps` 为净额，未实现盈亏按两侧分别计算。策略 lot 仍是带符号的单向量，lot 与账户已实现盈亏之差记入重分类。owner 的订单按净额协调：账户持有反向一侧（外部或已归属的持仓）时，增仓腿先以对应桶的平仓标志冲销反向一侧再开仓（该订单仍增加净仓，故不是 `ReduceOnly`）。`Reconcile` 以 `AccountReconciliation.Buckets` 核对两侧总量与今仓。
- **`PaperAdapter` 的规则品种**（`paper_book.go`）：带规则集的品种以账本 `Position` 持有（两侧、今/昨桶、T+N 锁），每次成交或事件在以模拟场状态为种子的临时 `Book` 上执行，成功后吸收。使用开平标志或双向的品种按标志严格撮合对应桶，桶或持仓不足时回执为 `Rejected`；其余规则品种以 `Trade.Venue` 记账（准入由 owner 负责）。费用由规则集计算，`FeeState` 随订单保留，`SetLiquidity(instrument, steps)` 限制单次成交量后订单分多次成交（首笔在提交时，其余在后续报价到达时，市价单余量按对手价），最低佣金整单只收一次；后续成交的 `EventID` 为 `paper-fill:<订单>#<序号>`。`RollDay(calendar, day)`、`ApplyBookEvent`、`SetLiquidity` 与提交、报价一样写入 durable 日志并可撤销、回放；`Snapshot` 给出 `Buckets`；非结算域币种的现金按币种保存（`Cash(currency)`）。`SharedExecutionOptions.Instruments` 在绑定适配器前执行 `BindInstruments`，durable 模拟场据此回放规则品种的订单。
- **撮合守卫**（`market_guard.go`）：`MarketState{LimitUp, LimitDown, Status, Session, OutOfSession}` 全部由调用方数据给出（`BarLimits` 读 `DataSeries.Values` 的 `limit_up`/`limit_down` 列，`SessionState` 读日历）。`Instrument.GuardFill` 返回允许/顺延/拒绝及原因码；`OHLCProfile.MatchPendingGuarded` 在原有 bar 撮合结果上应用守卫。无规则集的品种不受守卫影响。现有撮合没有成交量上限。
- **事件发射器**（`settle_emitter.go`）：`SettleEmitter` 是回测（`biz.AccountLedger`）与实盘/dry_run（`execution.SettleHost`）共用的唯一账本事件来源，自身不持有账本状态、非并发安全（在账户串行段内驱动）。输入：`Track(SettleInstrument)`（规则集、日历、到期/退市时间、债券与期权条款；`SetDelist` 事后设置退市时间）、`ObserveBar`/`ObservePrice`/`ObserveSettle`（原始收盘价与结算价）、`ObserveFill`（首笔成交价：品种尚无收盘价时作资金费的备用标记价，不进入 `LastPrice`）、`ObserveFunding`（永续资金费点）、`SetSwap`（隔夜利息）、`AddCorpAction`/`LoadCorpActions(CorpEventSource)`（分红、拆股、配股）、`AddCoupon`、`Schedule`。`Advance(nowMS, emit)` 按时间顺序发出到期事件：日历交易日切换（`RollDay`，夜盘归属下一交易日）、切换前的期货逐日盯市（`MarkToMarket`，取结算价，缺失回退收盘价）、`Funding`、`Swap`、`Dividend`→`DividendPay`、`Split`（零头按除权前最后收盘价现金了结）、`Rights`、`Coupon`、`Expiry`/`Delist`（现金了结）。事件 id 确定（如 `roll:<日历>:<日>`），重复发出由账本按 id 幂等；`SetRolled` 以账本已切换的交易日为起点，`NextMS` 给出下一个已知事件时刻。无持仓的品种不发事件。`AdvanceFunding(id, nowMS, emit)` 只发出单个品种在 `nowMS` 及之前到期的 `Funding` 事件（按时间顺序，其余事件留在队列等待 `Advance`）：成交时刻落在 bar 内的宿主在记一笔成交前调用，使资金费按成交前的持仓结算（见 05「资金费」）。

## 关键流程

以下为主要调用链（`文件:函数`）。

1. **账户上线（Hub 或进程内）**
   `hub.go:Hub.Register`（先持久化身份，再调用 factory）→ 宿主 factory 构造 `NewSharedAccount`（`account_service.go`，打开 Store 与发送租约）→ `RecoverPersisted`（`account_service.go`，逐个 `OwnerExecutor.Recover`）→ `StartReportsContext`（`account_service_reports.go`，启动唯一私有报告循环）→ `Reconcile`（`account_service.go`，权威快照对账，成功才置 `ready`）。
   旧 `__legacy_bridge` 检查点只由 `biz/hub_order_legacy_import.go` 首次启动时一次性导入 Hub journal。

2. **策略目标下单（TS / factor）**
   机器人 `HubClient.ClaimStrategyWriter` → `strategy_writer.go:ClaimStrategyWriter`（epoch CAS）→ `HubClient.RebalanceStrategy` → `hub.go:RebalanceStrategy`（请求哈希与 `hub-target:<PlanID>` 检查点保证重试幂等，报价在首次接受时冻结）→ `strategy_rebalance.go:PrepareStrategiesWithCheckpoints` → `rebalance.go:PrepareRebalance`（`coordinator.go:Coordinate` 计算；内部对冲在中间价成交；只为真实残量生成 `OrderIntent`，同一事务写入计划与检查点）→ `account_service.go:sendPreparedRebalance` → `adapter.go:OwnerExecutor.Send`。

3. **发送（`OwnerExecutor.Send`，`adapter.go`）**
   先做只读预检（执行时间、post-only 能力、条件单能力、组合预留 `risk.go`）→ 事务内：确认 `Prepared`、意图仍可用、计划未过期且仍为最新序号、冻结标志、无不确定订单、递增 `Attempt` 并落 `Started` 审计、状态置 `Sending` → **事务提交后**才调用 `Adapter.Submit` → `acknowledge`（写 `ExchangeID` 与状态，之后逐条 `ApplyFill`）。
   失败路径：提交错误或上下文取消 → `markUncertain`（写 `Unknown`，使用 `context.Background()` 确保持久化）。`Unknown/Sending/CancelPending` 永不被本方法重发。例外：`BanexgAdapter.Submit` 在调用方上下文未取消、且 SDK 错误为 `definiteSubmitRefusal` 认定的统一码（`CodeOrderRejected`、`CodeInsufficientFunds`、`CodeInsufficientMargin`、`CodeReduceOnlyRejected`、`CodePrecisionViolation`、`CodeRiskLimit`、`CodeOrderWouldTrigger`，均只由交易所对该请求的明确错误响应映射而来）时返回 `SubmitReceipt{Rejected: true}`（无场所身份、零成交），`acknowledge` 写 `Rejected`，不留不确定订单、不阻塞后续发送。超时、网络、取消、限频、5xx、`CodeExecutionUnknown`、`CodeDuplicateRequest`、`CodeParamInvalid`、未归类的 `CodeExchangeError` 等仍为 `Unknown`。

4. **成交入账（`ledger.go:ApplyFill`）**
   事务内：事件 ID 去重 → 读取订单（拒绝 `Prepared`/`Rejected` 订单的成交，见 RECOVERY.md）→ 期权已结算检查 → 价格 tick 校验 → 增量/累计模式一致性 → 按分配更新 lot、现金、费用、账本与检查点。失败整体回滚，不消耗事件 ID。

5. **撤单（`OwnerExecutor.Cancel`）**
   持久化 `CancelPending` 与审计 → `Adapter.Cancel` → `Adapter.Query` 取得完整的最终成交快照 → `acknowledge` → `Canceled`。撤单未确认、查询不完整时保持 `CancelPending`，由恢复流程处理；带 `ExchangeID` 的 `CancelPending` 订单允许再次 `Cancel`（重发场所撤单后仍走权威查询），`Unknown`/`Sending`/无 `ExchangeID` 仍被拒绝。`BanexgAdapter.Cancel` 把统一码 `CodeOrderNotFound`/`CodeOrderNotCancelable`（场所上订单已成交/已撤/已过期）视为「场所状态已终态」，返回 `(true, nil)`，由随后的权威查询落定真实终态（已成交则入账成交）；查询不权威或不完整时仍保持 `CancelPending`。

6. **恢复（`OwnerExecutor.Recover`，`adapter.go`）**
   `Sending` 先转 `Unknown` → 用稳定 client ID 查询 → 权威"不存在"且零成交 → `Rejected`；有成交但历史不完整 → 报错保持冻结；查询结果 `Complete` 后 `acknowledge`。`ApplyTrade`（累计模式）只触发权威查询，避免重复计入。

   启动观测记录订单恢复开始和结果，以及现有对账里的订单终态和仓位核实。仍在工作的已发送订单、未决订单或缺少证据时，订单终态显示「未确认」。未发送的 `Prepared` 不计入终态核实。

7. **私有报告循环（`account_service_reports.go:StartReportsContext` 建流，`account_report_worker.go:reportWorker.run` 运行）**
   首次进入瞬时读取故障、恢复成功、私有报告流关闭和 worker 冻结写入生命周期记录。Hub 宿主将记录保存在所属账户目录的 `lifecycle.json`，由私有 Unix socket 的 `/v1/lifecycle` 按账户只读返回。Hub 宿主关闭时停止并等待原有组件，三项交易收尾动作显示「未执行」。

   实盘与 dry_run 账户（`entry/hub_account.go`）都启动；独立 goroutine，每 5 秒一个节拍：账户已对账且距上次全量快照不足 `ExecutionTiming.ReconcileInterval`（30 秒）时，节拍只执行 `AdvancePendingExecution`；否则（含账户变动唤醒、订单报告、瞬时故障中）执行全量快照 `RefreshWorkingOrders` → `Reconcile` → `AdvancePendingExecution`（余额、持仓、全部普通/条件挂单）。资金费 `RecoverCash` 不再每节拍拉取：对账返回已结算的现金不符（`ErrReconciliationCashMismatch`）时按需拉取并重试对账一次，其余情况至多每 5 分钟（`fundingRecoveryInterval`）一次，瞬时失败后退避 30 秒；真实不符（如外部划转）仍冻结账户。对账与刚刚刷新的挂单之间场所状态变化（挂单在两步之间成交或撤销）会产生 `ErrReconciliationOrderAbsent`（本地挂单不在权威快照）或 `ErrReconciliationPositionMismatch`；worker 对此重新执行 `RefreshWorkingOrders` + 对账，最多 `reconcileRaceAttempts`（3）次、间隔 `reconcileRacePause`（500ms，可被上下文取消），仍不一致才走冻结。流事件分三类：外部订单（`RecoverExternalReport`）、账户变动（全量对账）、订单事件（`Recover` 后对账）。
   - **瞬时读失败不冻结**：网络失败、超时、限流、临时封禁、场所繁忙、结果不确定、`context.DeadlineExceeded` 与 `ErrAccountQuoteNotVisible`（账户盘口尚不可见或过期）经 `transientAccountReadError` 识别后，本节拍跳过、worker 继续运行，账户在恢复前保持未就绪（新入场以 `account_not_ready` 拒绝）；开始时记 WARN，持续超过 1 分钟记 ERROR（一次），恢复时记 INFO。限流按场所 Retry-After（缺省 30 秒）暂停定时与账户变动触发的对账。
   - **其余错误仍 fail-closed**：任一步失败经 `FreezeFailure` 持久化风险冻结并上报 `ReportErrors`，每次冻结都记 ERROR `account frozen by the private report worker`（含原因与错误）；worker 自身停止期间因取消或释放而中断的步骤不冻结账户。其中 `AdvancePendingExecution` 的计划准备被拒时，先按下一节第 8 步的排序与隔离处理；只有这两步都无法消解的错误（未归类错误、提交之后的错误、减仓或未经 owner 准入的入场所致的拒绝）才作为该步失败冻结账户。

8. **挂单自主推进**
   `pending_registry.go:AdvancePendingExecution`（账户级节拍，不依赖借用者存活）→ `pending_controller.go:AdvancePendingEntries`/`AdvancePendingProtections`（先结算撤单的最终成交，再构建目标）→ `pending_coordination.go:CoordinatePending` → 与策略目标统一经 `Coordinate` 发送。`advancePendingDefinitions`（`pending_registry.go`）在计划被拒时分两层处理，命令准入与自主 tick 共用同一规划器，但只有自主 tick（`commandPlanID == ""`）执行隔离与减仓互让：
   - **OCO 入场组**（`pending_oco.go`）：`resolvePendingOCO` 在 `AdvancePendingProtections` 之后、`CoordinatePending` 之前执行，自主 tick 与命令准入共用（同一 `advancePendingDefinitions`），所以被撤销的同组成员不会成为目标（不触发自成交或风险拒绝）。组按（策略、品种、组名）划分，组名须规范（非空、无首尾空白、≤128 字节、无控制字符），`PendingCreate` 带非法组名被拒；`OCOSeq` 在创建时取账户挂单簿内最大序号加 1，用于按创建先后排序，无组名时必须为 0。仅当某组有至少两个成员且至少一个入场仍开放时才读存储，无 OCO 的计划不受影响。两条规则：(1) 组内任一成员已有成交（lot 持仓非零或 `FilledSteps > 0`）时，其余仍开放的未成交兄弟被撤销，原因 `oco_filled_sibling`；(2) 否则，同一 tick 内入场均「可执行」的成员只保留一个，其余撤销，原因 `oco_simultaneous`。可执行性由 owner 自己评估：在副本上按同一策略与排他性推进入场后再严格评估（挂在场所的限价是委托而非可执行）。保留者取已受保护者（有成交、场所订单、预留或出场）中序号最小者，否则取可执行者中 `OCOSeq` 最小（再按 lot ID）；受保护成员永不被撤销。多个成员都已有成交时全部保留并记 WARN。每个被撤销成员写入检查点 `pending-oco:<lot>`（`Reason`、`Group`、`Instrument`、`Winner`、`AtMS`）及一条 `Rejected` 为该原因的接受事件（`CommandID` 为 `oco-<原因>-<now>`），与计划同一提交；机器人侧 `BridgeTimeSeriesEntryCommand` 把 `EnterReq.OCOGroup` 写入 `PendingCreateSpec.OCOGroup`。
   - **同策略相反增量排序**（`pending_sequence.go`）：只在准备返回 `self_cross` 后触发，已能正常准备的计划不受影响。同一策略的两个 lot 仅在两侧都是退出意图（且 lot 不同）时可内部对冲（`settlement.go:ApplyInternalMatch`，各 lot 仍各自结算）；其余同策略相反意图不能互相对冲（会在冻结中间价上无成交地实现盈亏），因此按每品种每策略处理：减仓（含翻转的减仓部分）的 lot 不被延迟；减仓全部同向时，对侧纯增仓的 lot 被保持（目标重置为已投影数量，约束去除，`Desired` 与入场生命周期不动，下一 tick 重新评估）；无减仓而双向增仓时保留最小 lot ID 所在方向；两侧都是减仓时，仅自主 tick 保留优先级最高的一侧、延迟另一侧本 tick，命令准入下保持拒绝。优先级为该 lot 减仓已被连续延迟的 tick 数（`ReductionHolds`，大者优先），其次最小 lot ID；被延迟的 lot 计数加一，执行后清零，标记只对紧接着的下一个 tick 生效。无饥饿：压过它的 lot 必然至少被延迟过同样次数，会先执行并离开，新冲突的 lot 从 0 起算。
   - **隔离**（`pending_isolation.go`）：排序之后仍被拒时，仅对确定性、提交前的拒绝（`limit_off_tick`、`risk_limit`、`spot_short`、`venue_minimum`；`self_cross` 不隔离，联合错误不隔离）生效。只允许排除"已被 owner 准入（`CommandRevision > 0`）、仅增加持仓（新入场或加仓）、入场仍开放、无 `ReservedSteps`、无在途场所订单"的 lot；减仓、翻转、已有场所订单或预留的 lot、从未经准入的入场都不可排除。有 `Scope.Lot` 时精确排除该 lot；否则按 `Scope` 的策略与品种缩小候选，取账本顺序中最后一个（老 lot 优先保留）；`venue_minimum`（仅来自低于 `MinSteps` 或增仓腿低于 `MinNotional`）只在同品种内选择。每次排除后重新准备，最多 8 次（`isolationBudget`），每次准备原子回滚。被排除的入场在与计划同一提交内终止：`Canceled`、`Entry.State=Canceled`、`Desired` 与 `FilledSteps` 置为已持有数量、预留与 `VenueLimit` 清空，并写检查点 `pending-isolated:<lot>`（载荷含 `Code`、`Instrument`、`AtMS`）与 `StrategyAcceptedEvent`（`Kind=EntryIntent`，`CommandID=isolated-<code>-<ms>`，`Rejected=<code>`），随后记告警日志。不能归因、无候选或预算耗尽时返回原错误，沿用失败即冻结。
   - 仅回测使用的 `SharedOrderMgr`（实盘/dry_run 的时序部分一律是 `HubOrderMgr`）不经 owner 准入（`ApplyPendingCommand`）而直接写入挂单账本，其 `PendingDefinition.CommandRevision` 恒为 0，因此其入场不是隔离候选，拒绝仍会冻结。

9. **策略政策**
   `hub_policy.go:AcceptPolicyBatch` → `policy_acceptance.go:AcceptPolicyBatchContext`（证据校验、计划接受、状态与检查点同事务，报价冻结）；重放使用 `PolicyEvidence`/`ResumePolicy`；入场撤销 `policy_reconcile.go:CancelPolicyEntriesContext`，Hub 侧经 `hub_policy_cancel.go` 持久化后再撤。

10. **亏损熔断（`loss_stop.go`）**
    owner 在私有报告循环每个周期（及每次 `LossStopStatus` 查询）采样一次账户权益，样本按 `max(1 分钟, 最长窗口/360)` 分桶并只保留最长窗口内的历史，与策略状态同存于 `account-risk/loss-stop-v1` 检查点。对每个窗口取"窗口起点之前最近的样本"作基准；该样本过旧或不存在时改用窗口内最早的样本（度量区间只会缩短，不会超出配置窗口）。`(基准权益 - 当前权益)/基准权益` 达到阈值即写入 `PausedUntilMS = now + PauseMS`；暂停期间不重复触发、不延长。任一持仓缺少有效标记价时跳过本次采样，既不触发也不解除。熔断只暂停新开仓：owner 持久化并对所有机器人给出同一状态，机器人侧在准入时据此拒绝（见下方限制）。

10. **到期与结算**
    `option_expiry.go:ApplyOptionExpiry`、`terminal_settlement.go:ApplyTerminalSettlement`：在同一账户串行边界内关闭全部归属与实际仓位；存在未决订单时拒绝结算（避免"已结算仓位被迟到成交复活"）。

11. **投影与导出**
    `projection.go:EventsAfter` 按账户顺序读取已提交事件；`AdvanceProjection` 推进游标；消费者需按事件 ID 去重。`archive.go:ArchiveCommittedEvents` 将已提交事件导出为分块文件，不删除账本。

12. **模拟盘**
    `paper.go:PaperAdapter.Submit` → `submitLocked`（市价即时成交或按可见价挂单）→ `AdvanceQuote`（仅后续的可见盘口触发挂单）；`NewDurablePaperAdapter` 额外写入账户 SQLite 的操作日志并支持回放。
    dry_run 的 Hub 账户与生产账户运行同一个私有报告循环（步骤 7）：`PaperAdapter.Reports` 是永不产生事件、随上下文结束而关闭的私有流（模拟成交已由 `Submit` 与 `AdvancePaperQuote` 在同一串行段内经 `Recover` 入账，无需唤醒），`Snapshot` 提供现金、净持仓与挂单的权威快照，`PaperAdapter` 没有 `RecoverCash`（模拟资金费由 `ApplyPaperFunding` 在同一事务内入账）。因此 `RefreshWorkingOrders`、`Reconcile`、`AdvancePendingExecution`、熔断采样与失败即冻结在 dry_run 与实盘一致；回测与因子回放（内存存储、无报告循环）不变。

## 配置项与外部依赖

配置由 `entry/`、`runtime/` 读取后装配，本包只接收结构体（YAML 结构体位置见 `entry/execution_config.go`、`entry/hub_*.go`）。

- `live_provider`：机器人执行来源，取值包括 `banexg`、`hub`（省略时默认走 Hub）。Hub 为 `hub` 时缺失则 fail-closed，不回退到本地发送。
- `execution.hub_socket`：Hub Unix socket 路径，默认 `<datadir>/execution/hub.sock`；socket 目录不得 group/world 可写（`hub_rpc.go:ListenHubUnix`）。
- `execution.sender_lease_dir`：生产账户必填，且必须与旧发送方使用的绝对目录完全一致（`HUB.md`，`store_lock.go`）。
- `env`：Hub 账户仅接受 `prod` 或 `dry_run`（`hub.go:hubRegistrationHash`）。`dry_run` 当前显式要求零资金费。
- `banbot hub --datadir <abs> [--execution-socket <abs>]`：启动 Hub（`spider` 为别名）。Hub 不从 YAML 读取账户凭据，凭据随机器人的 `Register` 请求提供（不得回显/记录）。
- 存储路径：生产为绝对路径 SQLite 文件（`SharedExecutionOptions.StorePath`）；内存模式仅限模拟场，且 `HistoryPath` 只能用于回测输出。
- 账户注册内容（`entry/hub_account.go:HubAccountConfig`）：`Exchange` 为账户的 broker；会话的市场类型取自账户键的 `VenueSessionIdentity`（`<venue>/<type>/<env>` 或 `<venue>/<env>`）；`Markets`（按品种代码）记录派生描述所用的规则 profile 与 K 线的数据场所/类型。宿主接受账本支持的全部 `Valuation`，对带规则版本的描述用自己的 broker 元数据、同一 profile 与日历重新派生并按版本比对，再经 `SharedExecutionOptions.Instruments` 在打开 store 后、绑定场所前执行 `Store.BindInstruments`；期权、实物交割合约与结算币种不同于账户的品种以 `*execution.UnsupportedError` 拒绝注册。公共 K 线 feed 钉在品种市场的数据场所上（`hub_feed.go`）。宿主账户只建 broker 会话（`exg.MarketOptions.TradeOnly`）。
- 除权事件宿主（`SettleHost.ScheduleCorpActions`）：内嵌实盘/dry_run 与回测账本经同一转换 `biz.CorpActionsOf` 登记除权日事件；Hub 托管账户不支持日历品种结算。
- 账本时间事件（`execution/settle_host.go`）：`SettleHost` 用 `SettleEmitter` 产生带规则品种的日切与结算事件（描述符上的债券/期权条款随 `Track` 传入；`SetDelist(symbol, ms)` 登记退市时间，`SharedOrderMgr`/Hub 内嵌宿主在构建时按目录里的 `DelistMs` 调用，到点按最后收盘价现金了结持仓；不设 `Holdings`，空仓品种的事件由账本视为无操作），由宿主提供的 `apply` 在账户串行段内调用 `Store.ApplyBookEvent`（`entry/ledger_host.go` 的 `ledgerSink`）；`ObserveBar` 把 K 线行的 `limit_up`/`limit_down`/`status` 与日历时段写入模拟场 `PaperAdapter.SetMarketState`。重启续接：宿主的计划队列只在内存里，所以 `SetSource(SettleSource)` 在首次推进前从账本读取 `SettleState`（`Store.SettleState`、`PaperAdapter.SettleState`；构造器 `StoreSettleSource` 经账户串行段取 Store，`SharedOrderMgr`、Hub 内嵌宿主与 `entry/ledger_host.go` 的 `ledgerSource` 都接入）：每个日历的最后已切换交易日用 `SettleEmitter.SetRolledAt` 作起点（停机期间错过的交易日逐日补发 `RollDay`，T+N 卖出锁与未结算现金按日老化；仍在进行的交易日保留其收盘盯市），每笔未付应收（`Receivable.PayAtMS` 由 `Dividend` 事件的 `PayAtMS` 写入并随 Book 持久化）按付款日补排 `DividendPay`（id `paydue:<应收 id>`，与数据层重复推送的 `divpay:` 事件谁先到谁付款，另一个得到 `ErrNoReceivable` 被忽略）。无 `PayAtMS` 的旧应收只告警、不付款。来源读取失败时推进整体失败并在下个 tick 重试，不凭猜测的状态发事件。到期/退市/债券票息由 `Track` 按描述符重新排期，事件 id 幂等；除权日事件由数据层只在除权日推送一次（预热重放不下发），所以宿主另有 `SetCorpSource(CorpEventSource)`：恢复时从各日历最后已切换交易日 0 点起至当前，经 `SettleEmitter.LoadCorpActions` 补载 corp_action 库中的分红/拆股/配股（内嵌 Hub 经 `RuntimeDeps.CorpActions` 或 `Storage` 读取，`biz/corp_catchup.go`），停机期间越过的除权日在重启后补声明/补重述；事件 id 确定，已应用的重复被账本吸收，内容不同的重复（拆股零头价）按已应用忽略。补载按重启时的持仓声明，不回溯停机期间的持仓变动；没有 corp_action 库的宿主（`entry` 的 Hub 进程、`SharedOrderMgr`）不补载。两个驱动方：(1) 内嵌执行的 `biz.SharedOrderMgr.UpdateByDataSeries` 对每根已收盘、非预热的 K 线调用 `ObserveBar`（日历取自 `Catalog.Calendar`，结算价取 bar 的 `settle`，缺失回退收盘价），即实盘/dry_run 的 bar 驱动日切与盯市；(2) 远程 Hub 见下“远程 Hub 结算事件”；Hub 进程自带的宿主只按墙钟（落后 15 分钟）兜底推进全天候品种。
- 成交回报：banexg 订单只有一个手续费金额，适配器以总额写入 `FillReport.Fee`（带规则品种的分项由账本按规则集计算）；场所回报的开平标志与委托不同时写入 `FillReport.Offset`，`Instrument.UsesOffsets()` 的委托以 `banexg.ParamOffset` 发送。
- 结果未知的交易请求：适配器与 `LegacyExchange` 的下单/改单一律 `ParamRetry: 0`（忽略调用方与场所配置的重试次数）；`banexg.CodeExecutionUnknown`、超时与网络错误不属于 `definiteSubmitRefusal`，订单进入 `OrderUnknown` 并阻塞该账户后续发送，由 `Query(clientID)` 按客户端订单号对账，从不重发。
- 保证金模式：`margin_mode`（显式配置时）由机器人写入 `BanexgInstrument.MarginMode`（保证金品种；现金类声明即拒绝），`NewBanexgAdapter` 要求交易所的 `banexg.MarginModeSetter` 能力（`isolated` 缺能力即注册失败，`cross` 缺能力则忽略），`ApplyLeverage`（杠杆前）逐品种调用 `SetMarginMode`，失败则订单保持阻塞；`dry_run` 的纸面账户拒绝 `isolated`（`Store` 账本只有全仓记账）。本地模拟账本的逐仓记账见 05。
- 杠杆配置：`leverage`（`accounts.<name>.leverage` 优先于根级，1–125 的整数）由机器人在 `registerRobotHubAccount` 中写入每个保证金品种的 `BanexgInstrument.Leverage`（现金类品种不带杠杆，声明即拒绝），随账户注册；`entry/hub_account.go` 校验 `margin_rate >= 1/leverage` 并在账户上线时调用 `ApplyLeverage`，失败即注册失败。只影响交易所保证金倍数，不改变名义金额；零值不触碰交易所设置，也不改变既有账户的注册内容。内嵌 provider 路径拒绝声明杠杆；请求级逐单 `Leverage` 与声明值不同时由时序管理器拒绝。
- 熔断配置：沿用 `fatal_stop`（`分钟: 亏损率`）与 `fatal_stop_hours`（默认 8），由时序订单管理器启动时换算为 `LossStopPolicy` 并登记到账户；同一账户的多个机器人应配置一致，后登记者覆盖。回测不启用。
- 超时（硬编码）：`OwnerExecutor` 默认 15s；`HubClient` 30s（`hub_rpc.go:NewHubClient`）；`HubServer` 读 15s、写 30s（`hub_rpc.go`）；报告 drain 15s（`account_service_reports.go:privateReportJoinTimeout`）；报告节拍 5s，全量场所快照 30s（`ExecutionTiming.ReconcileInterval`）。
- 外部依赖：`github.com/banbox/banexg`（`go.mod` 用 `replace` 指向本地 `../../banexg/bridge`）、`github.com/shopspring/decimal`（仅作 `dnum` 的溢出回退与任意精度边界）、`modernc.org/sqlite`、`golang.org/x/sys/unix`（flock）、`golang.org/x/sys/windows`（LockFileEx）。

## 与其他模块的交互边界

- **biz/**：订单管理与桥接层（`odmgr*.go`、`shared_*.go`、`hub_order_*.go`、`intent_bridge.go`、`time_series_*_bridge.go`）通过 `SharedAccountBorrow` 与 `HubClient` 调用本包；这是策略侧的主要入口。
- **runtime/**：`shared_account.go` 管理 `SharedAccount` 的生命周期与借用，`legacy_execution.go` 包装旧 TS 发送路径，`runtime.go` 装配。
- **entry/**：Hub 启动（`hub.go`、`hub_account.go`、`hub_registration.go`、`hub_feed.go`）、各策略的执行装配（`factor_*.go`、`time_series_*.go`、`mixed_factor_live.go`）、执行接管（`execution_takeover.go`）与配置（`execution_config.go`）。
- **factor/runner/**：`account_sink.go`、`live_policy.go`、`policy_run.go`、`policy_scope.go` 使用政策接受与账户 sink。
- **banexg（外部 SDK）**：只能经 `banexg_adapter.go`、`banexg_*.go`、`legacy_sender.go` 访问；`banexg_transport.go` 规定 SDK 调用必须在 owner 上下文中同步执行。
- **orm（`DataSeries` / `SeriesOHLCV`）**：仅 `execution/sim` 在回测撮合中读取 OHLC 兼容视图；执行核心不依赖 OHLC 字段，符合 AGENTS.md 中"DataSeries.Values 为统一模型"的约束。
- **时序投影**：策略通过 `TimeSeriesProjectionPort` 获得投影，三种实现（借用者、Hub 本地、Hub RPC）语义一致（`time_series_projection.go`）。

## 扩展与修改指南

- **接入新交易所能力**：先在 banexg 中实现并确认 SDK 行为；在 `BanexgAdapter` 中只做能力证明与字段映射（`Capabilities`、`NativeConditionalCapabilities`），不得在本包或 biz 中写交易所分支（AGENTS.md 规约）。能力未证明时返回明确错误而非降级。
- **新增订单状态或状态迁移**：修改 `ledger_types.go`（`RealOrderState`）与 `orderfsm.go` 的转移表（并更新 `orderfsm_test.go` 的期望表），再检查 `repository_sql.go` 与 `repository_memory.go` 中按状态过滤的查询（活动订单、未决订单计数）和 `storage_memory.go:terminalOrder`；两种仓库实现必须通过 `repository_contract_test.go`。
- **修改持久化结构体**：`payload` 为 JSON。`pending_order.go` 注释明确字段名需兼容既有检查点；新增字段应使用可选默认值，并考虑旧检查点的读取路径（`storage_schema.go`）。结构性变更需递增 `exec_schema` 版本并提供影子校验迁移。
- **新增存储操作**：在 `repository.go` 增加类型化方法，同时在 `repository_sql.go`（语句与 Scan）与 `repository_memory.go`（内存语义）实现，并在 `repository_contract_test.go` 补契约用例；涉及冷历史时补充 `storage_memory.go`/`storage_history.go` 的记录映射。
- **新增 Hub RPC**：在 `hub_routes.go` 增加一个 `newHubRoute(name, handler)`（独立的请求/响应类型；新入场类命令加 `withEntryRejections`，老 Hub 可能不认识的命令加 `withUnsupported`）并登记到 `hubRouteTable()`，在 `hub_rpc.go` 加类型化的 `HubClient` 方法、在 `Hub` 实现处理函数；`hub_route_test.go` 的 `routeCases` 必须覆盖新路由（否则测试失败）。涉及状态变更的命令必须携带 writer epoch 与 sequence，并保证相同命令的重试幂等（参照 `hub.go:RebalanceStrategy`）。
- **修改风控/组合预留**：`coordinator.go:Coordinate`、`risk.go:validatePlanReservation`、`exposure.go` 三处需同步；发送前复核（`Send`）不可删除。
- **新增市场规则**：改 `rule` 的 profile 或 banexg 的元数据，不在本包按交易所/市场名称分支；`Book` 只读取 `RuleSet` 的访问器。新增结算事件需同时实现 `Book.Apply` 分支、`eventPrint` 幂等指纹、日志项，并决定 `Store.ApplyBookEvent` 是支持还是显式拒绝。
- **修改撮合语义**：回测专用逻辑在 `sim/ohlc_profile.go`（价格路径）与 `sim/backtest_rules.go`（资金费、空洞/退市定价），实盘/模拟可见报价逻辑在 `intent.go:Evaluate`、`paper.go`；不要让 OHLC 未来区间进入可见报价路径（`sim/ohlc_profile.go` 注释）。
- **必须遵守的约束**：
  - 网络写入只能经 `OwnerExecutor`，且必须在持久化 `Sending` 之后；不得在存储事务内做网络 IO。
  - 不确定结果一律写 `Unknown`/`CancelPending` 并保持冻结，不得以"未找到"推断拒单（除非适配器证明 `AuthoritativeNotFound`）。
  - 增量与累计成交报告不可在同一订单内混用。
  - 不得为绕过恢复而直接修改 SQLite 订单状态（见 `RECOVERY.md`）。
  - 每个写路径都要能在崩溃重放后幂等。
- **测试**：`execution/*_test.go` 覆盖大部分路径（如 `hub_test.go`、`account_service_reports_test.go`、`adapter` 相关用例）。修改后至少运行 `go test ./execution/...`，涉及 Hub/报告的改动建议加 `-race`。

## 已知限制与设计取舍

- 实盘提交的限制（P11-1）：① （已由 P12-3 解除，见“换月旧腿拒绝分类”。）② 遗留发送器不重试也不受速率保护。③ （已由 P12-2 解除，见“远程 Hub 结算事件”。）④ 速率保护状态与发送协程的退避只在内存，重启复位。⑤ 对真实券商/场所的限流、拒绝码映射与双向持仓下单只用离线假场所验证。

- **多资产账本的未实现项（均以 `*UnsupportedError` 或文档明示）**：实物交割（`EventExpiry` 对 `Delivery=physical` 的合约报错并保留持仓）；融券成本未建模。场所现金对账只核对结算域币种（`VenueSnapshot.Cash` 是单一金额），其他币种的现金以 `Book` 为准；`BanexgAdapter` 仍拒绝非结算域币种结算的品种。双向持仓下账户保证金与敞口的风险计算仍按净仓；owner 自己的订单不会主动建立两侧同时持仓。拆股/配股时带活动订单的品种被拒绝而不是自动重述订单。

- **owner 每个 lot 只有一个止盈**：多级止盈由机器人侧 `biz/hub_order_ladder.go` 用 `set_protections` 编排；OCO 的同 tick 互斥与「已有成交则撤销兄弟」由 owner 执行（`pending_oco.go`），机器人仍在观察到成交后补发 `cancel_entry`（见 `05_biz_orders_live.md`）。`set_protections` 替换完整保护集，并清空该 lot 的保护运行状态（`Order.Protections`、`ProtectionLevels`、`ProtectionDone`，含追踪止损锚点）、撤销该 lot 的原生保护单。
- **账户行情要求本机时钟与交易所基本同步**：`market_stream.go:observedBookMS` 拒绝时间戳比本机接收时间晚超过 `accountClockSkewMS`（1 秒）或早于 `QuoteTTL` 的盘口；晚于接收时间但在容差内的盘口按接收时间观测（`AtMS = ReceivedMS`）。该判定适用于所有账户报价读取：行情流（`accountBookQuote`）、`BanexgAdapter.Observe`（内嵌 Bridge/因子报价）与默认限价盘口（`banexg_limit_price.go`）；本机时钟慢于交易所几百毫秒不会使上述读取失败。本机时钟比交易所慢 1 秒以上时，Hub 账户注册会以 `invalid or stale account depth timestamp` 失败（Hub 日志可见）；执行路径使用原始系统时钟，不做 NTP 偏移修正，部署主机必须保持时钟同步。

- **亏损熔断由机器人侧准入执行**，owner 不拒绝已到达的开仓命令：时序命令在机器人 journal 中先冻结后发送，被 owner 拒绝且机器人不会丢弃的冻结命令（见下条）会阻塞后续全部命令。因此 owner 负责度量与持久化暂停状态，`biz` 的时序管理器在冻结命令之前查询状态并拒绝。因子目标仓位路径不受熔断约束。
- 亏损熔断按权益变化度量，外部出入金会被计为权益变化（出入金本身已使账户风险冻结，需显式对账）。

- **时序回测不运行在本包的账户路径上**。实测（内存账本 + `PaperAdapter`，单个持仓）每根 bar 约 0.77 ms、1.15 万次分配；`biz.SimBroker` + `AccountLedger` 的基准为每个 bar 事件约 8 µs（含 4 个策略、约 25 个持仓）。差距约两个数量级，来自每根 bar 的事务化检查点与 decimal 快照，不是可调优项。因此回测保留浮点引擎，两者只共享 `ohlc_profile.go` 与 `backtest_rules.go` 的规则函数。

- **owner 拒绝分类**（`hub_rejection.go`、`hub_rpc.go`）：`PrepareRebalance` 在单个本地事务内准备计划时返回的拒绝没有留下回执、修订、计划或挂单定义，机器人不可原样重发。封闭码为 `limit_off_tick`（贡献者限价不在 tick 上）、`risk_limit`（超出策略/账户总敞口、NAV 或保证金预算，状态相关）、`spot_short`（不可做空的品种出现空头目标）、`self_cross`（同计划同策略相反意图，两侧都是退出的除外，那种情形内部互抵）、`admission_limit`（账户准入策略拒绝新入场）、`account_not_ready`（新入场到达时账户未对账，如瞬时故障或冻结期间；只拒 `create`，其余命令仍为硬错误）、`stale_entry`（时序 `create` 的信号时间 `Metadata.CreatedMS` 早于 max(2×周期, 2 分钟)，`ws` 或无法解析的周期取 2 分钟；已接受的命令重放仍幂等，只拒首次准入）；`RejectedError.Scope`（策略、lot、品种、意图类型）只供 owner 内部归因，从不序列化。服务端按 `hubRejectionCode` 选择回传码：`ErrVenueMinimum`（`venueMinimumError` 带品种，`errors.Is` 仍成立）对任意路径回传 `venue_minimum`；封闭码只对 `pending-command` 路由的 `PendingCreate`（`withEntryRejections`）回传，因为退出、改单、保护变更被拒可能来自同一联合计划里的另一个 lot，丢弃它会让持仓无人管理，这些仍走 409 与固定文本（`hub operation failed; ...`）。回传形式为 `hubFault.Rejected`（固定码，不含错误文本），`HubClient` 还原为 `ErrVenueMinimum` 或 `*RejectedError`（`errors.Is` 按码相等）；未知码还原为固定文本的通用错误；服务端对这些被拒仍调用 `SetErrorObserver` 的观察者。**下单规则拒绝**（`*OrderRejection`：`below_lot`、`below_min_qty`、`below_min_notional`、`limit_up`/`limit_down`、`not_sellable`/`exceeds_sellable`（T+N）、`no_short`、`suspended`、`close_only`、`bad_input`，以及账本码 `insufficient_funds`、`session_closed`、`unknown_instrument`、`position_closed`、`expired`、`price_off_tick`）与 owner 拒绝走同一通道：`RejectionCode` 识别二者，RPC 回传其固定码，`HubClient` 还原为 `*RejectedError{Code}` 且可 `errors.As` 为 `*OrderRejection`（品种不经 RPC）；owner 自主节拍中 `isolatedCode` 按品种隔离被拒入场，账户不冻结。机器人对这些码的处理见 `05_biz_orders_live.md`。
- **准入期 tick 校验**（`pending_command.go:checkOrderPriceTick`、`time_series_command.go`）：`PendingCreate`（入场限价 `Conditions.Limit` 与各保护的 `Limit`）、其余 `PendingCommand`（`Limit`、`Exit.Conditions.Limit`、`Protections[].Limit`，先于任何撤单或写入）与 `ApplyTimeSeriesExit` 的 `Conditions.Limit` 在准入时检查，非 tick 整数倍返回 `limit_off_tick`；否则它只会在自主 tick 中反复失败并冻结账户。只检查可能成为真实或场所订单价格的订单价；触发价、止损/止盈触发位、追踪激活价只与行情比较，不要求在 tick 上。原生条件单放置时若触发价或限价不在 tick 上，不放原生单，回退本地保护并记原因 `conditional_price_off_tick`（`pending_native.go`）。
- Hub 私有 socket 是 Unix domain socket，路径受操作系统长度限制（macOS 约 104 字节，Linux 约 108 字节）；`ListenHubUnix` 要求绝对路径、父目录不得对组/其他用户可写，且不会删除已存在的路径。`HubServer.Close` 在关闭 Hub 后删除自己创建的 socket。数据目录较深时用 `--execution-socket` / `execution.hub_socket` 指向短路径。
- **写者顺序拒绝**：owner 以固定码 `stale_strategy_writer` 回传 `ErrStaleStrategyWriter`，Unix socket 与进程内端口均还原为同一错误。已接受的开仓或平仓命令仍可按原身份重放，回执检查先于写者顺序校验。
- Hub RPC 默认 30s 超时，多腿计划按腿串行提交，腿数较多时可能超过超时。
- Hub 投影、回调为 at-least-once 语义，消费方需幂等；journal 重建时需关注事件去重。
- `Reconcile` 不得冻结本地持有的 `CancelPending` 订单。
- **私有成交报告早于提交回执**（`banexg_adapter.go:storedIdentity`）：报告带有我方 client ID 与回执尚未记录的交易所订单 ID（市价单瞬时成交）时归属于该订单，仅作唤醒、权威状态由恢复查询；已记录的两个不同交易所 ID 仍冲突。

### 远程 Hub 结算事件（P12-2）

- **发射器位置**：留在有日历、K 线、结算价与除权库的策略/数据进程，仍是同一个 `SettleHost`（与内嵌账户同一逻辑、同一事件 ID、同一顺序），远程只增加传输：`RemoteSettle.Apply` 把每个 `BookEvent` 经 `/v1/settle-event` 交给 Hub 账户，`/v1/settle-state` 读账本持久化的结算状态（最后换日、未付应收）供 `SetSource` 续接，`/v1/settle-status` 读送达记录。理由：Hub 没有日历/行情/除权库，复制一份会产生第二条数据通路；事件是 (账本状态, 数据) 的纯函数，任何进程算出的事件相同。`BookEvent` 原样携带，新增事件类型无需改协议。
- **幂等与多发送者**：事件 ID 由发射器确定（品种+类型+交易日/时间，账户即 Hub 账户），落在 `Store` 事件表（SQLite 与内存），不含发送者；`Store.ApplyBookEvent` 重复即空操作，同 ID 内容不同给 `event_reused` 码，不适用给 `not_applicable` 码（`SettleOutcome.Err()` 还原为宿主原有的分类，行为与内嵌一致）。多个机器人各跑一个宿主，每个事件只应用一次；`SettleStatus.Duplicates` 计数、`Senders` 记录诊断用发送者。
- **顺序**：Hub 在账户串行段内按到达顺序应用；单个宿主逐条同步发送且按时间排序，账本拒绝倒退的 `RollDay`。成交与日切同在串行段：晚于日切才上报的成交记入新交易日（T+N 锁从上报算起，只会晚解锁，不会早解锁）。
- **补发与有界**：宿主恢复时从 Hub 读 `SettleState`，错过的交易日逐日补发、未付应收按 `PayAtMS` 补排（无付款日的旧应收先由 `resolvePayTime` 解析：股息按除权日到除权库取付款日，票息仅当债券票息表列有该日期；解析不了的不入账、不按猜测日期支付，以 `SettleWarning{Code: receivable_no_pay_time}` 记入 `SettleHealth.Warnings`，状态接口 `settlement.warnings` 与 WARN 日志可见；除权库读取失败则暂停结算 tick）、除权库补载；每次 tick 最多 2000 条（`settleTickBudget`），余量留到下一次 tick（`SettleHealth.Backlog`）。
- **版本与鉴权**：消息带 `Version`（`SettleProtocolVersion=1`）；版本不符 Hub 回固定码 `settle_protocol`，客户端得到 `*SettleProtocolError`（含双方版本，`errors.Is(ErrSettleProtocol)`）；旧 Hub 对未知路径/字段回 404/400，客户端得到 `ErrSettleUnsupported`；机器人启动时 `Probe`，二者都是启动错误，不静默跳过。鉴权沿用 Hub 的同用户私有 socket。
- **降级可见**：送达失败的事件保持待发并重试（1s 起退避到 30s，单次 10s 超时，退避期间快速失败，不阻塞 bar 循环）；宿主 `Health()` 为 `Degraded`（事件 ID/类型/次数/起始时间/原因，`Err()` 为 `*SettleDeliveryError`），首次失败写 error 日志，机器人侧经 `biz.BoundSettleHealth` 暴露；Hub 侧账本拒绝的事件进入 `SettleStatus.Failing` 且 `Degraded`，随 `dashboard-status` 的 `Settle` 字段给出，同一事件应用成功后清除。
- **墙钟兜底**：Hub 进程自带的宿主（`entry/hub_account.go`，只跟踪全天候品种）经同一 `ApplySettle` 路径，发送者名 `hub-clock`，落后墙钟 15 分钟（`SettleHost.SetLag`），让有 K 线的机器人先发（日盯市需要结算价）；带交易日历的品种 Hub 不跟踪，无启动告警。
- **限制**：Hub 侧失败记录只在内存；实盘没有资金费数据源接入 `SettleHost.ObserveFunding`（方法与传输已具备）；晚报成交不按执行日回溯锁定。

### 换月旧腿拒绝分类与实盘预检（`submit_policy.go`、`live_precheck.go`）

- `RollCloseRetryable(code)` 把旧腿平仓的拒绝码分两类：可重试（涨跌停 `limit_down/limit_up`、`suspended`、`out_of_session`、通用场所拒绝 `venue_refused`、限流/超时/未成交 `unfilled`、发送失败等暂时性原因）在下一根交易时段 bar 重试，新的命令 ID（`-r<n>`）；不可重试（`venue_reduce_only`、权限/品种不可交易等）立即失败并给出类型化事件。分类表在 `submit_policy.go` 的同名注释中，新增拒绝码须同时归类。
- `Instrument.PreCheck(side, opening, LiveQuote, calendar, atMS)` 在有规则集时复用 `GuardFill`（涨跌停、停牌、时段、方向），无规则集时按默认语义；返回 `FillVerdict` 与原因码。`MarketableLimit` 给出对齐最小变动价位、夹在涨跌停带内的可成交限价，带宽未知则不夹。
- 使用方：`biz/roll_live.go` 的 `liveRoll`（换月旧腿与新腿）；回测不用（撮合本身带规则）。

