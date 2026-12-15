# execution 模块：执行 / 账户服务层

> 基准：当前工作区源码（`execution/{dnum,ledger,store,account,hub,venue,sim,testkit}` 八个包）。
> 配套文档：`execution/hub/HUB.md`（Hub 现状与切换边界）、`execution/account/RECOVERY.md`（拒单后迟到成交的安全边界与事故流程）、`execution/venue/CROSSVENUE.md`（跨场模拟盘）、`execution/ledger/OPTIONS.md`（现金欧式期权）；各包 `doc.go` 写明职责与不变式。本文只给包级地图与跨包不变式，细节以源码、各包 `doc.go` 与测试名为准。

## 定位与职责

- 为策略（TS / factor / 混合）提供**账户级**执行：虚拟仓位（`VirtualLot`）、可执行意图（`EligibleIntent`）、组合计划（`Plan`）、真实订单（`StoredOrder`）、成交账本、现金与风险冻结。
- **单写入者**：同一物理账户（`AccountKey`）在进程内只有一个 owner（`AccountRegistry.Acquire` 返回借用它的 `AccountHandle`），所有本地写入串行（`AccountHandle.DoLocal`）。网络写入只能经 `OwnerExecutor`，并通过持久化的 `Prepared -> Sending -> ...` 状态机保证"先落库、后发送"。两条不变式的完整表述与守护测试见「跨包不变式」。
- **持久化**：生产为 SQLite（`execution/store`，表结构见 `store/storage_schema.go`，当前 `exec_schema` 版本 6）；模拟/回测为进程内内存库（`store.NewMemoryStore`；两者实现同一个类型化 `repository`）；`PaperAdapter` 可选 durable 日志。
- **宿主形态**：`SharedAccount`（进程内共享服务）+ `SharedAccountBorrow`（借用者，每个 Runtime/机器人一个）；独立进程的 `Hub`（`execution/hub`）通过本机 Unix socket 的 RPC 对外提供账户级命令。
- **不负责**：交易所 SDK 细节（属于 banexg，由 `execution/venue` 经 `BanexgAdapter` 适配）；策略信号与目标计算；行情拉取（只消费 `VisibleQuote`/`ExecutionObservation`）；回测 OHLC 撮合的历史假设仅在 `execution/sim`（`sim` 导入其余各包，反向不成立；`ledger`/`store`/`account`/`hub`/`venue` 不依赖 `orm`，由 `internal/archtest` 的 `TestExecutionDoesNotDependOnORM` 守卫）中以兼容视图消费。


## 包级地图

`execution/` 有八个包，按依赖方向分层：`internal/archtest/layers_test.go` 的 `executionMayImport` 列出每个包允许导入的 execution 包，`TestExecutionLayering` 据此检查，并要求 `execution/` 下的每个包都已登记。每个包的 `doc.go` 写明职责与不变式，本文不按文件逐条列举。

```
dnum ← ledger ← store ← account ← {hub, venue}        sim、testkit（旁支，可导入以上全部；以上均不得导入 sim 或 testkit）
```

`hub` 与 `venue` 互不导入，`sim` 与 `testkit` 互不导入。整体上 `execution` 位于层 3（`dnum` 为层 2），不得导入 `strat`（`sidewaysForbidden`，`TestLayerRules`）。

| 包 | 职责 | 主要内容 |
|---|---|---|
| `execution/dnum` | 精确十进制 `Dec`（无指针，快路径 int64） | 与 shopspring/decimal 逐运算对拍 |
| `execution/ledger` | 纯内存记账内核：零 I/O、无墙钟 | 领域类型（`AccountKey`、`Plan`、`OrderIntent`、`StoredOrder`、`FillReport`、`VirtualLot`、`EligibleIntent`、pending 订单与公共时钟 feed）；多资产 `Book` 与事件（现金、仓位、保证金、债券、现金欧式期权、增量估值）；品种策略接口 `Valuation`/`MarginModel`/`SettlementModel`/`Lifecycle` 与 `NewInstrument`；`Ledger` 接口及 `Sleeve`（float64 快实现）/`BookLedger`；`LedgerEnv`；订单状态机转移表（`ledger/orderfsm.go`）；纯规划（`PlanFill`、`ledger/rebalance_plan.go`）与结算事件发射 `SettleEmitter`；撮合守卫 `GuardFill` |
| `execution/store` | 账户级持久化 | `Store`（SQLite 与内存）、类型化 `Repository`（`store/repository.go` 契约、`store/repository_sql.go`/`store/repository_sql_buf.go`/`store/repository_memory.go` 实现、契约测试）、建表（仅接受 `exec_schema` 版本 6，其他版本拒绝打开）、事务边界 `Store.Commit`（读为 `ReadRecord`）、发送方租约 `store_lock*.go`、已提交事件归档、冷历史、策略检查点/准入/亏损熔断/熔断等持久化记录 |
| `execution/account` | 账户服务：单写入者与其串行边界内的一切 | `AccountOwner`/`AccountHandle`/`OwnerExecutor`、`SharedAccount`/`SharedAccountBorrow`、报告循环与对账、`ExecutionAdapter` 与 `SimulatedVenue` 契约、pending 引擎（`pending_*`）、时序命令与投影（`time_series_*`）、策略政策（接受、准入、亏损熔断、订单熔断、重开）、提交失败策略 `SubmitGuard`、结算端口 `SettlePort`/`RemoteSettle`、结算宿主 `SettleHost`（`settle_host.go`）、启动恢复、只读状态（账户视图、订单生命周期、仪表盘）、**业务层边界**（`ports.go` 能力接口、`records.go` 记录词汇与 `RecordStore`、`valuation.go` 估值） |
| `execution/hub` | 进程外宿主：把账户经 RPC 提供给其他进程 | `Hub`、`HubServer`（Unix socket）/`HubClient`、`LocalHubPort`（同进程直通）、泛型路由 `hubRoute[Req,Resp]` 与全部命令声明、拒绝码线格式、深拷贝 `HubCloner`、远程结算传输 |
| `execution/venue` | 执行适配器实现 | `BanexgAdapter`（能力证明、提交/撤单/查询/快照、私有报告流、资金费与现金恢复）、`StartBanexgMarketStream`、`FencedSender`、`PaperAdapter`（确定性模拟盘，可选持久日志）、`CrossVenuePaper`、`SettleHost` 构造器（类型在 `execution/account`）；另承载经模拟盘驱动整栈的跨层场景测试 |
| `execution/sim` | 回测专用 OHLC 撮合核与回测记账规则；模拟盘门面 | `OHLCProfile`、`MatchPendingGuarded`、资金费/空洞/退市定价；`paper.go` 以别名/构造器向 factor 暴露 `PaperAdapter`（`NewPaperAdapter[WithFillModel]`）；撮合核不与 `PaperAdapter` 合并 |
| `execution/testkit` | 仅测试用的真实执行栈夹具构造器 | `NewPaperAdapter`/`OpenStore`/`NewHub`/`NewHubClient`/`NewLocalHubPort`/`NewEmbeddedHub`/`ListenHubUnix`/`NewBanexgAdapter`/`NewSettleHost` 及对应类型别名；禁止非测试代码导入 |

调用方直接导入需要的子包（`biz`、`runtime`、`entry`、`factor/runner`、`web/live`、`opt` 等）；`execution/` 根目录没有 Go 代码，也没有门面包。

## 跨包不变式

1. **依赖单向**（`TestExecutionLayering`）：下层不导入上层，`hub` 与 `venue` 互不导入。需要反向时用依赖反转：`ExecutionAdapter`、`SimulatedVenue`（模拟盘的 `ApplyBookEventWith`/`ApplyOptionExpiryWith`/`ApplyTerminalSettlementWith`/`ApplyFundingWith` 在场所锁内先走场所校验与日志，再由 `account` 传入的 commit 回调提交账本侧）定义在 `account`，由 `venue` 实现；纯规划与记账在 `ledger`，`store` 只负责落库。
2. **单写入者**：账户身份是 `AccountKey`。进程内，`AccountRegistry`（由 `runtime.Process` 或 Hub 宿主 `entry/hub_account.go` 持有，零值可用）对每个键只建一个 owner；`Acquire(key)` 返回借用它的 `AccountHandle`，`Release` 只归还句柄、不停止 owner。`AccountHandle.DoLocal(token, fn)` 用 `OwnerToken{Key, Generation}` 校验身份与代数后在 owner 的串行锁内执行 `fn`，所以同一账户的本地写入互斥；`Stop` 关闭准入并取消 owner 上下文，`Join` 等待已接受的工作。`DoLocal` 不是网络写入入口：网络写入只能经绑定了 owner、`Store`、适配器的 `OwnerExecutor`（其每个操作都在 `DoLocal` 内）。注册表刻意没有重开/接管接口，因为进程内的代数检查挡不住另一个进程的网络写入；跨进程由发送方租约（`store/store_lock*.go`，`execution.sender_lease_dir`）与 `venue.FencedSender` 围栏。`Hub` 只借用账户，不改变这一点。守护：`execution/account/account_owner_test.go`（`TestAccountOwnerIdentityReleaseAndGeneration`、`TestAccountOwnerSerializesConcurrentBorrowers`、`TestAccountKeyRequiresCanonicalIdentity`）、`execution/venue/fenced_sender_test.go`（`TestFencedSenderPhysicalAndUpgradeLeases`、`TestFencedExchangeGatesEveryWriteAndResolvesAccounts`）、`runtime/markets_test.go` 的 `TestFencedSenderFencesEveryTradingVenue`。
3. **先落库、后发送**（persist-before-send）：订单先随计划以 `Prepared` 提交到 `store`；`OwnerExecutor.Send` 在一个事务（`claimSend`）内复核前提、递增 `Attempt`、写 `Started` 审计并把状态置为 `Sending`，该事务提交之后才调用 `Adapter.Submit`；回执由 `acknowledge` 落库，出错或上下文取消由 `MarkUncertain` 写 `Unknown`（这两步用 `detachedPersist`，不随操作上下文取消）。状态只经 `ledger/orderfsm.go` 的转移表改变，转移与其依据的事实同一事务提交。`Sending`/`Unknown`/`CancelPending` 永不由 `Send` 重发，由 owner 按 client order id 对账（`Recover`）。守护：`execution/ledger/orderfsm_test.go` 的 `TestOrderStepTable`（转移表）、`execution/venue/group_commit_test.go` 的 `TestGroupCommitKeepsPersistBeforeSend`（发送时刻用独立只读连接断言 `Sending` 行已可见）、`execution/venue/exec_unknown_test.go`（`TestBanexgExecutionUnknownIsReconciledByClientIDNotResent`、`TestFencedExchangeNeverResendsATradingRequest`）、`execution/venue/rejected_late_fill_test.go`。机器人侧 journal 的“先冻结后发送”是另一层同名约定，见 [05](05_biz_orders_live.md)「11. 远端 Hub 与共享执行」。
4. **同一事务**：一笔成交的去重、分配、lot、现金、费用、账本条目与检查点要么全部提交要么全部回滚；内存实现用撤销日志达到同一语义。守护：`TestGroupCommitIsAtomicAndReplaySafe`、`TestGroupCommitCrashMidGroupRecovers`（`execution/venue/group_commit_test.go`）、`execution/store/repository_parity_test.go`、`execution/venue/storage_crash_test.go`。
5. **不依赖 `orm`**：`ledger`/`store`/`account`/`hub`/`venue` 不（传递）依赖 `orm` 与 `execution/sim`（`TestExecutionDoesNotDependOnORM`），行情只经 `VisibleQuote`/`ExecutionObservation` 与 `LedgerEnv` 端口进入。
6. **业务边界收敛为能力接口**（`account/ports.go`、`records.go`、`settle_host.go`、`valuation.go`）：biz 不导入 `execution/store|hub|venue`（`internal/archtest` 守卫 `TestBizDoesNotImportExecutionInternals`）；该规则扩展到所有消费方并含测试文件：只有 `runtime/`、`entry/`、`cmd/`、`execution/**` 可导入这三个包（`TestExecutionInternalsOnlyImportedByRootsAndDomain`），`factor/account`、`factor/runner`、`biz/audit`、`web/live` 等经 `account` 能力接口（`StrategyHub`：writer lease/策略再平衡/政策接受与恢复；`RecoveryReporter`：仪表盘恢复状态）与词汇（`HubRecoveryStatus`、`HubTargetResume/Recovery`、`HubPolicyResume`、`StrategyTotals`、`FundingSettlement`、`PaperFillModel`/`PaperMetrics` 等，`hub`/`venue` 保留别名）工作；需要真实栈作夹具的测试经 `execution/testkit` 构造，`testkit` 不得被非测试代码导入。单账户能力 `Orders`/`Query`/`Policy`/`Projection` 由 `*SharedAccountBorrow` 实现；同一能力按 `AccountKey` 寻址的形态 `HubOrders`/`HubQueries`/`HubPolicies`（组合为 `HubPort`）由 `*Hub`（按键路由到借用账户的多路复用器）、`*HubClient`、`*LocalHubPort` 实现，均有编译期断言。持久化只经 `SharedAccount.Records()`（`RecordStore`：快照、事件页、投影游标、策略检查点、结算状态）与记录词汇别名（`CommittedEvent`、`StrategyCheckpoint`、`LossStopPolicy`、`AdmissionPolicy`、`OrderHalt` 等，唯一定义仍在 `store`）进入 biz；`Store`/`Book` 句柄不返回给 biz。传输端口的 nil 判断与进程内标记经 `Nilable`/`InProcessPort`。逐 tick 行情读取（`VisibleQuote`）保持具体类型/闭包路径，不经接口分派。账户估值（快照 → 权益/可用）集中在 `account.ValueSnapshot`（`valuation.go`，返回 `Valuation`；execution 不导入 `strat`，biz 以 `account.MetricsOf` 一处转换为 `strat.AccountMetrics`）。
7. **线格式不随导出而变**：为跨包而导出的结构体字段一律带 `json:"-"`，`HubCloner` 与 JSON 视图的取舍保持一致（`execution/venue/hub_route_test.go` 的 `TestHubClonerMatchesJSONViewAndDetaches`）。


### 债券与期权账本（`ledger/bond.go`、`ledger/book_exercise.go`、`ledger/book_margin.go`、`ledger/book_events.go`）

- **债券**：`BondTerms{Face, Coupon, Freq, IssueMS, MaturityMS, DayCount, QtyUnit, Zone}`（来自 banexg `BondInfo` / `bond_info` 序列，不来自代码）。`QtyUnit` 为 `face`（数量为面值单位，价格按每 100 面值，乘数 0.01）或 `bonds`（数量为张数，乘数 Face/100）；空表示数据源未声明，回退到 profile 的面值约定并以 `Known()==false` 标示。价格口径由规则 `settlement.accrued` 决定（净价报价：买方另付应计利息）。`Trade.Accrued` 是成交按交收日计的应计利息总额：现金流出 = 净价 × 数量 × 乘数 + 应计，持仓 `Accrued` 随头寸携带，卖出时按比例归还。`Book.SetValuationTime` + `AccruedInterest(id, atMS)` 给出估值日应计（15 分钟缓存），`AccountValue.Accrued` 单列，`Unrealized` 与 `PositionValue` 为净价口径，`Equity` 含应计。日算法 ACT/ACT、ACT/365F、ACT/360、30/360 系列见 `market/pricing/`（11_pricing.md）；零息券/贴现券 `Coupon=0` 无应计，到期按 100 兑付。
- **事件**：`Coupon`（`PerUnit`；`PayAtMS > AtMS` 时在登记日声明应收，`Receivable.Accrued` 记入已买入的应计份额）→ `CouponPay`（付息日现金到账；收入 = 票息 − 买入时支付的应计）；`Redeem`（到期日按面值 100 兑付，需债券条款且已到期，未收回的应计从已实现盈亏中扣除）。`SettleEmitter.Track` 对带 `Bond` 的品种按条款排期票息与兑付，登记日偏移来自 `settlement.coupon_record_days`（任何 profile 均未设置，默认付息日当天）。
- **期权**：`EuropeanOption{UnderlyingID, Right, Strike, ExpiryMS, Exercise, Delivery, UnderlyingStressMax}`。权利金：多头全额支付无保证金；空头保证金取场所金额（保证金模式非 cash 时），否则规则集 `margin.option`（`OptionMargin.PerUnit`：权利金 + max(Rate×标的价 − 虚值额, Floor×(看涨取标的价/看跌取行权价))，是 FINRA 4210(f)(2)(A)/Cboe 公式的**近似**，数值为未核实的 profile 默认），都没有则 `CheckOrder` 以 `RejectNoMarginModel` 拒绝、`AccountValue.MarginUnknown` 报告，不会按 0 计。空头估值需要标的价（`RejectUnderlyingUnavailable`，估值缺标的加入 `MissingMarks`）。
- **到期**：现金交割按标的 fixing 的内在价值结算（`EventExpiry`）；实物交割按 `settlement.exercise_policy`：`auto_close`（默认）在到期时点以期权最近成交价平仓（`EventExpiryClose`，日志注记 "closed before physical delivery"）；`exercise` 行权入标的（`EventExercise`：期权腿按内在价值平仓、标的腿按行权价成交并以 fixing 建仓，标的须已登记、为现货估值且同结算币种，空头方需 `short_allowed`），行权失败回退为平仓。美式期权由持有方以显式 `EventExercise`（`Price` 为标的价，`Steps`）提前行权，欧式返回 `ErrExerciseNotPossible`。未知交割按现金。
- **实盘/`Store` 账户**（`store/store_optbond.go`、`ledger/bond.go`、`store/venue_settle.go`）：期权与债券与 `Book` 同一套记账（`Store` 把 `Book` 事件结果归属到策略 lot，账户仓位由 `Book` 重述）。支持：期权多空开平、空头保证金准入（`Store.admitShortOption` 只提供端口，判定是纯函数 `optionMargin.AdmitShort`（`ledger/option_admission.go`）：场所金额 > profile 公式 > `RejectNoMarginModel`，标的价取自账户登记的行情，缺则 `RejectUnderlyingUnavailable`，现金不足 `RejectInsufficientFunds`）、盯市、`Expiry`/`ExpiryClose`/`Exercise`；债券成交现金含应计利息（`fillAccrued`，成交按 T+N 结算日计息，需要交易日历：`SharedExecutionOptions.Calendars`/`Store.SetCalendars`，无日历的 T+N 债券成交为 `ErrCalendarUnknown`；场所回报的 `FillReport.Accrued` 优先；`BondTerms.QuoteMode=dirty` 时成本 = 报价成本 − 应计）、`Coupon`（登记日声明应收 `rcvattr/<事件>`）→`CouponPay`（付息日，含登记日早于付息日）、`Redeem`、零息债。已结算（`Position.Closed`）的品种拒绝新订单与成交。无声明压力上界的空头期权，抵押品取行权名义值。
- **归属规则**：持有人 = 数量非零的 lot + 外部仓位（策略 ""），按（策略, lot）排序；每笔每单位金额在同方向内按数量比例分配，每一侧只舍入一次、余额单位按最大余数分配；解释不了的金额进未分配余额（`<事件>Residual`）；平仓类事件（`Redeem`/`ExpiryClose`/`Exercise`）对每个 lot 精确；它们只等待已发出的订单（`*WorkingStateError`），未终结的挂单本定义不阻塞（结算后的品种拒绝新活动），拆股/配股才因挂单本活动 lot 阻塞。`CouponPay` 付给登记日持有人（记录 `rcvattr`），`份额 − 买入应计` 计入 `lot.Income`。行权/被指派：期权 lot 按内在价值平仓（仅已实现），标的按行权价现金交割进每策略的交割 lot `delivery:<期权id>`（成本取 fixing）；外部持有人、标的不是整数步长或空头无标的可交付时返回 `ErrExerciseNotPossible`，发射器回退为 `ExpiryClose`。
- **场所事实优先**：`Store.ExplainVenueSettlement`（`store/venue_settle.go`，`SharedAccountBorrow.reconcile` 在对账前调用）用与发射器相同的确定性事件 id 入账场所快照所证明的事件，金额逐项相符才入账，不猜测：(1) 场所已付票息——持仓债券中，付息日晚于账本最后已切换交易日（`SettleState.Days`）、`coupon:<id>:<付息日>` 尚未入账的票息，取使现金差额等于 持仓 × 每单位票息（按币种刻度舍入）的最长前缀（最后一期票息随兑付到账，场所没付则前缀为空）；(2) 债券到期兑付（`redeem:`，面值 100，现金差额先扣兑付额再匹配最后一期票息）；(3) 现金交割期权到期（`expiry:`，单个期权按现金差额还原整 tick 的内在价值，作废为零现金）；(4) 实物交割期权到期（事件 id 取账户 `exercise_policy` 对应的排期 id：`exercise:`/`expclose:`）：作废（标的无变化且无现金，`exercise` 策略记 `Exercise` 于行权价、`auto_close` 记 `ExpiryClose` 价 0），或交割（标的持仓变化 = 张数×乘数、现金 = 行权价×标的数量且方向相符；场所不报告 fixing，取标的最近行情，不在价内则取价内一个 tick，记 `Exercise`）。之后到达的本地排期事件得到 `ErrEventReused`，`SettleHost.Tick` 对这些种类视为已完成；先到的本地事件使场所报告无需解释。`SettleEmitter` 对债券票息只排期早于其开始跟踪该日历时刻（首次推进或账本最后已切换日 0 点）之后的付息日，历史票息不会记给当前持有人。解释不了的（提前行权/被指派、数量仅减少、多个期权合并差额、与上述不符的现金）不入账，对账以类型化的现金/仓位不一致冻结账户。实盘实物交割期权应设 `settlement.exercise_policy: exercise`：`auto_close` 在到期时点按最近价平仓，场所随后交割时账本与场所不一致，冻结。
- **不支持（均为类型化错误）**：反向期权、多腿组合与组合保证金、提前行权/被指派（对账冻结）、`Hub` 进程无交易日历时 T+N 债券成交（`ErrCalendarUnknown`）、场所未列出标的的期权（`UnsupportedError`，`entry.withUnderlying` 只在场所 `GetMarket(market.Underlying)` 可解析时填 `UnderlyingID`）。未经真实券商验证：保证金公式、费用与应计口径均基于夹具场所。


### 订单提交失败策略与下单速率保护（`account/submit_policy.go`、`account/pending_refusal.go`）

一张表定义所有提交失败类别（代码 `SubmitPolicyTable`、`account/submit_policy.go` 头注释同表）：

| 失败类别 | 判定（适配器报告） | 自动重试 | 对策略的呈现 |
| --- | --- | --- | --- |
| 业务拒绝 `refused` | `SubmitReceipt{Rejected, Reason}`：场所针对本次请求作答且未创建订单（资金/保证金不足、涨跌停、不可交易、手数/最小金额、禁止做空、T+N、reduce-only、精度、账户受限、持仓模式） | 永不重试 | 一次类型化拒绝（`EvtOrderRejected`，原因 `venue_*`），对应 pending 入场/退出终结 |
| 限流/临时错误 `throttled` | `*SubmitThrottled`（场所明确限流/临时封禁，未创建订单） | 带抖动的指数退避，同一 client id；次数与总时长有上限（`order_guard.throttle_*`） | 用尽后订单以 `venue_throttled` 终结，一次类型化失败 |
| 结果未知 `unknown` | 其他错误（`CodeExecutionUnknown`、超时、写入后网络错误、5xx） | 永不重发；订单为 Unknown，阻断普通提交，由 owner 按 client order id 对账 | 订单视图为 pending/unknown（`TSOrderMgr.SubmitState`）；超过 `order_guard.unknown_deadline_secs` 后一次类型化失败 `venue_unknown_outcome`（订单仍为 Unknown，继续对账） |
| 熔断 `halted` | 账户下单速率保护跳闸（`order_guard.max_orders`/`window_secs`） | 不发送，直到显式 `ResetOrderHalt`；熔断状态存入账户存储，重启后仍熔断 | 订单被 `order_halted` 拒绝；`SharedAccount.OrderHalt()`（含 `Reason`、`Restored`）与状态接口 `order_halt` 可见，ERROR 日志一次 |

保护性退出（止损/止盈触发）被业务拒绝后：按 `order_guard.protection_retry_secs` 间隔重新触发，最多 `protection_attempts` 次，用尽后放弃并给出类型化拒绝；入场与普通退出被拒绝即终结，下一个策略信号才会重新入场。换月旧腿平仓被拒绝按同一规则处理：不会以毫秒节奏重发，旧腿按 bar 节奏做有界重试（见下“换月旧腿拒绝分类”）。

实现要点：`OwnerExecutor.Send` 对 Prepared 订单先过 `SubmitGuard.admit`（滑动窗口速率保护，跳闸后状态 `OrderHalt` 在拒绝触发订单前经 `OnTrip` 写入账户存储，见下“熔断持久化”），再 `submitWithPolicy`（限流重试同一 client id）。订单以 `Rejected` 结束时，`sendPreparedRebalance` 收集被拒订单，`endRefusedPending`（`account/pending_refusal.go`）在同一事务中终结对应 pending 入场/退出（保护性退出走 `ProtectionRefusals/ProtectionRetryAtMS` 的有界保持）并提交 `StrategyAcceptedEvent{Rejected: code}`；机器人侧 `biz/orders/ts_order_projection.go` 把它投影成 `NotifyOrderRejected`。回归测试 `biz/trader/live_fake_venue_retry_test.go` 保证被拒订单不会因 owner tick 反复重新规划而重复下单。配置键 `order_guard` 见 `config/types.go:OrderGuardConfig`，`biz/orders/order_guard.go` 转换为 `SubmitGuardConfig`。

**开仓闸门（entry gate）**（`execution/store/entry_gate.go`、`execution/account/entry_gate.go`）：账户级“是否允许新开仓”，由账户 owner 执行，对该账户的所有机器人生效。它与业务层的 `orders.EntryGate`（`biz/orders/entry_gate.go`：机器人进程内按 `max_open_orders`/`max_simul_open` 等配置限额做的入场数量准入，不落盘）是两回事，后者见 [05](05_biz_orders_live.md)「核心类型与接口」。

- **状态与原因**：`EntryGateStatus{allow_open, reasons[]}` 由 `MergeEntryGate` 合并四个原因，除操作员记录外不存第二份：`operator`（操作员关闭，`EntryGateRecord` 存为 `account-risk` 的检查点 `entry-gate-v1`，含 `by`/`at_ms`/`note`，重启后仍关闭，只有操作员重新打开）、`loss_stop`（亏损熔断暂停，取自 `LossStopStatus`，带 `until_ms`）、`maintenance_margin`（模拟账户低于维持保证金，暂停 10 分钟，同样经 `LossStopStatus`）、`order_rate_halt`（下单速率熔断，见上表）。
- **新入场命令**：闸门关闭时 `PendingCreate` 在 `AdmitPendingGate` 被类型化拒绝 `entries_closed`（`RejectEntriesClosed`，在 `HubRejectCodes` 内；拒绝前不落盘），策略收到 `EvtOrderRejected` 与订单事件 `reject_code=entries_closed`。
- **计划**：因操作员关闭或亏损/保证金暂停而关闭时（`entryGateClosedNow`；速率熔断不在此列，它在计划准备之前就挡住全部发送），owner 准备的每个计划经 `clampEntries` 收敛为只减仓：会开新 lot 或加仓的目标被压回 lot 已确认持仓，反向目标只减到 0，被压回 lot 的入场约束同被隔离的入场一样丢弃。被压回的目标不静默：不属于待发时序入场的 lot（因子/策略目标）由 `reportGated` 在同一事务提交 `StrategyAcceptedEvent{Rejected: entries_closed}`（命令 id `gated-<planID>`，重放同计划只报一次），并在 `PreparedRebalance.Gated`（`GatedTarget{Strategy, Lot, Instrument, Wanted, Held, Flip}`）返回；flip 的出场腿照常成交、入场腿被报告。
- **已挂起的入场**：自主节拍在闸门关闭时先对尚未发出的待发入场调 `IsolateEntries`（复用隔离的 `excludeCandidate`：撤销定义、丢弃约束、报一次 `entries_closed`），机器人侧经既有路径得到 `EvtOrderRejected` 与订单 `reject_code`。
- **不受影响**：平仓、止损/止盈、只减仓订单与保护单；改单/撤单命令也不是入场。
- **写入与缓存**：`SharedAccount.SetEntryGate(ctx, closed, by, note)` 在 `gateMu` 下先写存储再生效（写失败保持原状并报错），同状态重复设置为空操作。`gateCache`（`OwnerExecutor.Gate`）在 `NewSharedAccount` 一次性载入操作员记录与亏损暂停（读取失败则启动失败），owner 写这两条记录时同步替换；逐命令的 `EntriesOpen`/`entryGateClosedNow` 只做原子读（无存储访问、0 分配，`BenchmarkEntryCommandGate`），没有缓存的裸执行器回退到读存储。
- **入口**：配置键 `entry_gate.allow_open`（`config.EntryGateConfig` → `SharedExecutionOptions.EntryGate`）在 `NewSharedAccount` 返回前应用：`false` 关闭（操作员 `config`），`true` 重新打开此前存储的关闭，省略保持存储状态。Web `GET/POST /open_gate`（`web/live/orders/ops_control.go` 的 `get_open_gate`/`set_open_gate`，写入需 `operate` 或 `trade` 权限，记入远程审计 `open_gate`），状态接口的 `entry_gate` 字段；Hub 账户走路由 `entry-gate`/`set-entry-gate`（`HubClient.EntryGateStatus/SetEntryGate`）。
- **与 `set_entry_pause` 并存**：后者是机器人侧、进程内、有时限的暂停（见 05「8. 远程命令」），不落盘、不在 owner 执行。
- **测试**：`execution/venue/entry_gate_test.go`（`TestEntryGateRefusesEntriesAndLetsExitsThrough`、`TestEntryGateMergesLossStopAndHalt`、`TestEntryGateSurvivesRestart`、`TestEntryGateReportsClampedTargets`、`TestEntryGateEndsPendingEntriesAtTheTick`），路由由 `execution/venue/hub_route_test.go` 的 `routeCases` 覆盖。

熔断持久化（`execution/store/order_halt.go`）：熔断记录是账户存储里 `account-risk` 伪策略的检查点 `order-halt-v1`（`OrderHaltRecord`：`halted`、`since_ms`、`sent`、`limit`、`window_ms`、`reason`，复位后为 `halted=false` 加 `reset_at_ms`/`reset_by`），SQLite 与内存存储走同一路径（内存账户随进程消失）。`NewSharedAccount` 在返回前 `BindOrderHalt`：读出已存的熔断并 `SubmitGuard.restore`（`OrderHalt.Restored=true`，ERROR 日志），读取失败则启动失败；`OnTrip` 在 `haltMu` 下写记录（写失败只记 ERROR，内存熔断仍有效）。`SharedAccount.ResetOrderHalt(ctx, by)` 同在 `haltMu` 下先写存储再 `guard.Reset()`，写失败保持熔断并返回错误；未熔断时为空操作。入口：Web `GET/POST /api/bot/order_halt`（`web/live/orders/order_halt_api.go`，管理员，复位记入远程审计 `order_halt`/`reset`；`exec_status.order_halt` 同时覆盖内嵌账户与 Hub 账户）、Hub 协议 `/v1/order-halt`（`Hub.OrderHaltStatus`）与 `/v1/reset-order-halt`（`Hub.ResetOrderHalt`、`HubClient.ResetOrderHalt`）。不持久化：限流退避（一次提交内至多 `ThrottleTotal` 的等待，场所未创建订单；重启后订单要么仍 Prepared 以全新预算重发，要么已 Sending/Unknown 永不重发）与发送窗口计数（只统计最近 `Window` 的发送，熔断状态本身已落盘）。

两腿开平标志：账本 `OffsetLegs`（先 `BoundInstrument` 绑定规则：pending 定义里还原出的品种没有规则集）按 `rule.SplitClose` 切分今/昨，`OrderIntent.Offset` 经 `banexg.ParamOffset` 下发；双向持仓品种另带 `banexg.ParamPositionSide`（`hedgedPositionSide`：开仓买多卖空，平仓卖多买空）；账户的生效持仓模式决定品种是否双向（`accounts.<名>.position_mode`，见 05 章「持仓模式」），会话证明 `BanexgExecutionProof.TwoSidedPositions`（由 banexg `ExecutionProof` 经 `banexgTransport.Verify` 带出，场所账户为双向模式时为真）与品种形状必须一致：双向品种要求证明，净仓永续配双向证明在构造适配器时以 `ledger.ErrUnsupported` 拒绝；`BanexgAdapter` 同时实现 `account.PositionModeController`（读取与切换场所账户持仓模式），供 `SharedAccountBorrow.SwitchPositionMode` 使用，banexg 的 `github.com/banbox/banexg/order_opts.go`（`Exchange.ParseOrderOpts`）保留场所有字段的那一个（`dropRedundantHedgeOpt`）。时序退出命令带 `SignalSID`，owner 只匹配该连续品种信号开出的 lot。

## 核心类型与接口

- **`AccountKey`**（`ledger/account_owner.go`）：`VenueSessionIdentity` + `Account` + `SettlementDomain`，三者必须非空且无首尾空白。是账户的唯一身份，与 Runtime 无关。
- **`AccountRegistry` / `AccountHandle` / `OwnerToken`**（`account/account_owner.go`）：进程内的账户所有者（owner 本身是未导出的 `accountOwner`）。语义见「跨包不变式」第 2 条。
- **`ExecutionAdapter`**（`ledger/adapter.go`）：`Capabilities`、`Submit`、`Cancel`、`Query`、`Snapshot`。约定：适配器返回报告而非同步回调；不得从瞬时错误推断"权威不存在"。
- **`AdapterCapabilities`**（`ledger/adapter.go`）：`PostOnly`、`QueryClientID`、`AuthoritativeNotFound`、`StableTradeID`、`CumulativeReports`。能力必须被证明，不由交易所名称或 `HasApi` 推断。
- **`QueryResult`**（`ledger/adapter.go`）：`Found`、`Authoritative`、`Complete`（数量/成本/费用与成交完整，含确认的零成交单）、`Receipt`、`Canceled`。
- **`OwnerExecutor`**（`account/adapter.go`）：绑定 owner、Store、Adapter 与操作上下文；默认 15 秒超时，与调用方截止时间取较早者。
- **`SharedExecutionOptions`**（`account/account_service.go`）：`Memory`、`StorePath`、`SenderLeaseDir`、`Adapter`、`Timing`（`ExecutionTiming`，`account/account_transient.go`：`ReportTick` 5s、`ReconcileInterval` 30s、`ReconcileRacePause` 500ms、`ReportJoinTimeout` 15s（停机时等私有 report 源关闭的上限）、`OperationTimeout` 15s（无调用方截止时间时私有流建立的上限）、`Clock`（`account/clock.go`，nil=墙钟；驱动报告 worker、瞬时故障窗口、冻结/停机戳、`SubmitGuard`、`SettleHost`，回测组合根传入模拟时钟），零值取默认，测试经选项注入，无包级可变变量；账户包唯一的 `context.WithoutCancel` 分离点是 `detachedPersist`：场所已应答后的结果落库、幂等风险冻结、停机落库不随操作 ctx 取消）、`AuthoritativeSnapshot`（复合证明：快照包含全部挂单含原生条件单）、`TakeoverStrategy`。
- **`SharedAccount`** / **`SharedAccountBorrow`**（`account/account_service.go`）：前者由 Process 持有，拥有 Store、Executor 与报告循环；后者按借用者隔离准入，`Release` 后拒绝所有调用。
- **`Store`**（`store/store.go`）：所有记录的门面；写入经 `Commit`，读取经 `ReadRecord`（`store/storage_transaction.go`）。
- **`Plan`**（`ledger/ledger_types.go`）：`Sequence`（账户级递增）、`DecisionMS`、`ExpiresMS`、`Intents`、`Targets`、`CarriedIntents/Targets`、`RiskValidUntilMS` 等。
- **`OrderIntent` / `StoredOrder` / `RealOrderState`**（`ledger/ledger_types.go`）：真实订单状态 `Prepared`、`Sending`、`Acknowledged`、`Partial`、`Filled`、`Unknown`、`CancelPending`、`Canceled`、`Rejected`。`Sending`/`Unknown`/`CancelPending` 阻止普通增减仓。
- **`EligibleIntent` / `IntentState`**（`ledger/intent.go`）：`PendingCondition`、`Eligible`、`Reserved`、`Partial`、`Filled`、`Expired`、`Canceled`。本地 `Cancel` 不等于交易所撤单。
- **`VirtualLot` / `FillAllocation`**：策略虚拟仓位与成交到意图的分配记录。
- **`Instrument`**（`ledger/ledger_types.go`、`ledger/instrument.go`）：账本的品种描述。`Valuation` 为 `spot`（现金类：加密现货、股票、ETF、债券）、`linear_perpetual` / `linear_future`（按乘数的线性合约；保证金外汇/CFD 为不带资金费的 `linear_perpetual`）、`inverse_perpetual` / `inverse_future`、`cash_european_option`。`Rules *rule.RuleSet` 不序列化；版本以 `rule-` 开头的描述必须带规则集，否则 `ErrRulesUnbound`。无规则集的普通描述（测试与尚未迁移的宿主）按原有平坦模型处理。
- **`Book`**（`ledger/book*.go`）：账户级多资产账本，确定性状态机，不读时钟。事件按 ID 幂等（同 ID 不同内容返回 `ErrEventReused`），失败的事件整体回滚。详见下文“多资产账本”。
- **`FillReport`**：`EventID`（幂等键）、`OrderID`、`Steps`、`Price`、`Cost`、`Fee`、`Cumulative`、`AuthoritativeSnapshot`、`Offset`（场所回报的开平标志）、`Fees`（费用分项，合计须等于本次增量费用）等；增量与累计两种模式不可在同一订单内混用（`store/ledger.go` `ApplyFill` 注释）。
- **`CashEvent` / `CashPosting`**（`ledger/ledger_types.go`）：`CapitalTransfer`、`ExternalCashChange`、`Funding`、`Fee`、`Liquidation`、`Reconciliation`。
- **`AccountSnapshot`**（`ledger/ledger_types.go`）：结算域币种的现金、未分配现金、策略合计、lot、检查点、冻结标志；其他币种与估值见“多资产账本”的多币种归属。
- **`PendingDefinition` / `PendingOrder` / `PendingCommand`**（`ledger/pending_registry.go`、`ledger/pending_order.go`、`account/pending_command.go`）：账户自主推进的挂单账本；命令带 `StrategyEpoch` 与 `StrategySequence` 的乐观版本。
- **`StrategyRebalance` / `CombinedRebalance` / `PreparedRebalance`**：策略级目标 → 账户级计划 → 已持久化的准备结果。
- **`PolicyAcceptance` / `PolicyReceipt` / `PolicyEvidence`**（`account/policy_acceptance.go`）：策略政策的原子接受与重放证据。
- **`Hub` / `HubAccountFactory` / `HubAccountBinding`**（`hub/hub.go`）：账户生命周期独立于机器人连接；`Binding` 必须提供 `Shutdown`（停止并 join 后再关闭存储与传输）。
- **`HubServer` / `HubClient`**（`hub/hub_rpc.go`）：Unix socket 服务与客户端；命令只在 `hub/hub_routes.go` 声明一次（名称、请求/响应类型、Hub 处理函数），服务端按名称分发，`HubClient` 的类型化方法各为一次 `callHub`。`*Hub`、`*HubClient`、进程内的 `*LocalHubPort` 同为 `HubAccountAPI` 的实现；`HubPort`（定义在 `account/ports.go`，`HubOrders`+`HubQueries`+`HubPolicies`，`hub` 包内为别名）是机器人侧最小接口，`biz.HubOrderBridgeConfig.Client` 的类型即 `account.HubPort`；`Hub`/`HubClient`/`LocalHubPort` 各有对 `account.HubPort` 的编译期断言。
- **`BanexgStreamReport`**（`account/banexg_adapter.go`，由 `venue/banexg_adapter.go` 的私有流产生）：私有流只产生"唤醒提示"（`OrderID`、`UnassignedExchangeID`、`ExternalOrder`、`AccountChanged`），不直接改账。
- **`PaperAdapter`**（`venue/paper.go`）、**`CrossVenuePaper`**（`venue/crossvenue.go`）：模拟撮合与跨场模拟。

## 多资产账本（`Book`）

`Book` 是账户现金与持仓的明细账，全部行为由 `rule.RuleSet` 的数据驱动，没有交易所或市场名称分支。

- **数值模型**（`execution/dnum`）：包内所有金额、价格、数量、费率统一用 `dnum.Dec`（精确十进制：整数系数 × 10^指数，加减取较小指数、乘法指数相加，语义与 `shopspring/decimal` 一致）。系数放得进 `int64` 时整个运算不分配（加减乘比较、`Round`/`RoundCeil`/`RoundFloor`/`Floor`/`Ceil`、`InexactFloat64`、`NewFromFloat` 的最短十进制、JSON/文本编码、`MulDivInt` 的 128 位中间值）；系数溢出 `int64`、指数差超过 18 位或没有快速路径的运算（`Div`/`QuoRem`/`DivRound` 等）回退到 `shopspring/decimal` 再转回，结果与 shopspring 逐位相同，所以快速路径只是优化而非近似。`rule` 仍是 `float64` 并对齐到网格，账本只在边界把它转成 `Dec`（费用先按币种精度 `Round`）。持久化与 JSON 仍是去尾零的十进制文本，存储内容含义不变；`tradePrint`（事件指纹）用 `Canonical()` 形式，等值的不同指数写法指纹相同。`Dec` 与 `decimal.Decimal` 的互转为 `FromDecimal`/`.Decimal()`，仅用于需要任意精度或第三方接口的边界。`dnum/dnum_test.go` 以随机与对抗输入（1e-8 步长的大数量、1e-10 的小价格、1e13 名义金额、反向合约、1e-6 费率、`Int64` 边界）逐项与 shopspring 对拍（`DNUM_SEED=n` 换种子）；构建标签 `dnumslow` 关闭全部快速路径（每个运算都交给 shopspring），用 `go test -tags dnumslow ./execution/ ./biz/` 可把整套账本测试与黄金回测在两种算术下各跑一遍，结果必须一致。
- **热路径**：`Book.Value` 逐品种缓存估值（标记价、数量、成本不变则复用，原地更新不分配），遍历现金簿与持仓时不排序、不分配；日志条目只在有消费者（`Journal` 回调、`KeepJournal` 或 `Store`）时构造；`NoDedup` 的账本不计算事件指纹。`Book.Apply` 只在去重开启时才计算内容指纹；内部事件名（`order:<id>` 等）只在有日志消费者时拼接；`AccountLedger.FreeFunds` 与 `Value` 一样按账本版本缓存。基准（`go test -bench 'BookTrade|BookValue' ./execution/venue/`）：一笔成交 0 次分配、约 0.23 µs，25 个持仓换一个标记价后的估值约 1.1 µs、0 次分配。`BenchmarkBacktestBaseline`（22352 根）约 131–141 ms、1.39M 次分配、88 MB。回测里每笔成交（入场或出场）的账本记账约 0.8 µs（`bookEntry`+`bookExit` 合计约 8.5 ms/次回测，约 10.4k 笔成交），`Book.Value` 约 9 ms/次回测，没有任何采样落在 shopspring 回退路径。

- **现金簿** `CashAccount`（每币种）：`Available`、`Frozen`（挂单占用）、`Unsettled`（T+N 卖出回款，按日历分批）、`Receivable`（已除权未派息）。`BuyingPower(reuse)` 在规则允许时含未结算回款；`Withdrawable()` 不含未结算与冻结。账户基准币种由 `BookOptions.Base` 指定。
- **持仓** `Position`：`Long`/`Short` 两个 `SidePosition`（`Today`、`Yesterday`、`Frozen`、T+N 锁 `Locks`、成本 `Cost`、买入应计利息 `Accrued`），`Sellable() = Total - Locked - Frozen`。单向模式只用一侧并在反向成交时先平后开；双向模式（规则集 `Hedged()`）两侧独立。
- **换日** `EventRollDay{Calendar, TradingDay}`：今仓转昨仓、锁定天数减一、未结算现金到期转可用。账本不读时钟，交易日由调用方（日历）给出；同一日历的交易日必须递增。夜盘成交记入其所属的下一个交易日（先结算、换日，再成交）。
- **成交** `ApplyTrade(Trade)`：开仓进今仓；平仓按 `Offset` 消耗对应仓位桶。逐笔费用由 `rule.Fee` 计算，每个订单一个 `FeeState`（最低佣金在多次部分成交间只收一次），分项记入 `FeeBreakdown`（佣金/税/过户/交易所/其他）与日志；费用币种按规则集。现金类按成交额收付（债券另加应计利息，成本为净价），合约类只结算已实现盈亏与费用，反向合约以标的币种计。`Trade.Venue` 为真时成交是场所事实，不校验锁与桶容量。
- **平仓桶未知**（`CoverKnown()` 为 false，如只有单一平仓标志的交易所）：账本不断言场所消耗了哪个桶。模拟按“先开先平”（昨仓先于今仓）记账，其中必须来自今仓的部分按平今费率计费，结果标记 `Assumed`，`FeeAlt` 给出今仓优先时的费用（费用上界/下界），持仓标记 `BucketsAssumed`；实盘以场所持仓报告 `EventVenuePosition`（`VenueSide{Total, Today, TodayKnown}`）重述今/昨桶并清除该标记，总量不一致返回 `ErrPositionMismatch`。
- **结算事件**（`Book.Apply`，全部幂等并写日志）：`EventMarkToMarket`（逐日盯市：变动盈亏入现金，成本移到结算价）、`EventFunding`（永续资金费）、`EventSwap`（外汇/CFD 隔夜利息，多空各自的每单位金额）、`EventDividend`/`EventDividendPay`、`EventSplit`（数量与每单位成本重述，零头按给定价格折现）、`EventRights`（配股缴款入仓）、`EventExpiry`/`EventDelist`（按结算价现金结清并关闭持仓）、`EventCoupon`（付息，先冲减买入时支付的应计利息）、`EventDeposit`/`EventWithdraw`/`EventConvert`。规则集不适用的事件返回 `ErrNotApplicable`。
- **增量估值**（`ledger/book_valagg.go`）：`Book.TrackMarks()` 的账本（`account.AccountLedger` 的模拟账户）按结算币种维护持仓市值、浮盈、初始/维持保证金、应计利息的运行和，`Value` 只重估自上次以来变化的持仓，并在每次调用时把每个币种的和折算一次（O(币种数)，汇率变化无需通知）。持仓变化的来源：事件（`ClearUndo` 时的撤销表，提交和回滚都计）、`Register`、`MarkMoved(id)`（调用方在任一标记价变化时通知，标的价变化会连带以它为标的的空头期权）、`SetValuationTime`（估值时间的 15 分钟桶变化时重估全部债券）。调用方承诺 `Value` 始终使用同一个 `Marks`，并在下一次 `Value` 前报告所有标记价变化；`AccountLedger` 在 `ObserveBar`/`ObserveMark` 通知，并对没有已观测收盘价、标记价取自运行时最近 K 线价的品种每次估值前通知（`LedgerInst.fallback`）。精确性：十进制和与加和顺序无关，加减一个持仓的贡献与从头求和值相同（指数表示可能不同，同全量路径本就随 map 顺序而变）；缺标记价/汇率的“不可用”语义、`MissingMarks`（含重复的缺标的）、`MarginUnknown` 与全量路径一致。`ValueFull` 是全量重算，作参照：`BANBOT_VERIFY_VALUE=1`（或 `ledger.VerifyValue`）让每次增量 `Value` 与它比较，不等则 panic；`venue/book_valagg_test.go` 随机成交（含被拒回滚）、资金费、隔夜利息、拆股、到期、标记价缺口、汇率缺口、估值时间、重复登记，逐步断言相等。未 `TrackMarks` 的账本（`MarkTable` 测试、`account_view`）每次全量估值。
- **估值** `Book.Value(marks, fx)`：现金、应收、持仓市值/未实现盈亏、初始与维持保证金按注入的 `FXRates` 折算到基准币种。缺任一汇率或标记价时 `Available=false`、金额字段全部为零值并列出 `MissingRates`/`MissingMarks`，`Amount()` 返回 `ok=false`——“不可用”不是 0。
- **强平** `AccountValue.LiquidationDue()`：只比较权益与规则集声明的维持保证金；现金账户（股票、债券、现货）维持保证金恒为 0，不会被强平；估值不可用时返回 `ErrValueUnavailable` 而不是强平结论。
- **下单检查** `CheckOrder(OrderRequest)`：状态（停牌/只平）、做空许可、`RoundQty`（整手、零股只能随清仓卖出）、`RoundPrice`（分档 tick）、`CheckNotional`、可卖量、资金；平仓按 `rule.SplitClose` 拆成带 `Send`（订单标志）与 `Bucket`（仓位桶）的腿。拒绝为 `*OrderRejection{Code, Rule}`，`Code` 取 `rule.Reason` 的字符串或 `insufficient_funds`、`session_closed`（仅 `OrderRequest.Session` 非空时触发，生产路径没有调用方设置它）、`unknown_instrument`、`position_closed`、`expired`、`price_off_tick` 等账本码（期权空头另有 `no_margin_model`、`underlying_unavailable`，经 Hub 作为类型化入场拒绝返回，不重试）。`PlaceOrder` 另外冻结可卖量或资金，`CloseOrder` 释放。
- **在 `Store` 中**：`Book` 的记录保存在检查点命名空间 `account-book`（`cash/<币种>`、`pos/<品种>`、`ord/<订单>`、`rcv/<事件>`、`days`、日志 `jnl/<事件>/<序号>`），SQLite 与内存两种后端相同，随所在事务提交或回滚；内存冷历史只把日志项移出热区。三个汇聚点保持两本账一致：`ApplyFill` 把成交（含 `Offset`、费用分项）记入 `Book`，`WriteActual` 把其余路径（单向品种的外部持仓、终结结算、期权到期）的净仓变化同步进 `Book`，`commitEventCash` 把事件现金变化中尚未由成交或账本事件记入的部分记入 `Book` 的对应币种。不变量：`Book` 每个币种的现金合计（可用+未结算）等于该币种的策略现金 + 未分配余额 − 重分类，结算域币种同时等于账户结算现金；`Book` 净仓等于 `exec_position` 也等于各 lot 与外部持仓之和。
- **`Store` 的规则绑定**：持久化的 `Instrument` 不含规则集。`Store.BindInstruments` 按 ID+版本登记带规则的描述，`ReadOrder` 读出订单时重新绑定；未绑定的 `rule-` 版本返回 `ErrRulesUnbound`。durable 模拟场回放提交操作时同样经 `Store` 重新绑定，所以要先 `BindInstruments` 再绑定模拟场。
- **`Store` 的准入与拆单**：`PrepareOrder` 对带规则的品种执行 `admitByRules`（状态、做空、手数/步长、最小金额、可卖量，返回 `*OrderRejection`）；`account/rebalance.go` 对使用开平标志的品种经 `OffsetLegs` 给每条腿加 `OrderIntent.Offset`，减仓腿按 `SplitClose` 在账户今/昨桶上拆成多张订单。`Reconcile` 收到 `AccountReconciliation.Buckets` 时对已绑定且区分今昨或双向的品种重述 `Book` 的桶，方向总量不一致则以 `ErrReconciliationPositionMismatch` 失败。
- **`Store.ApplyBookEvent`**（`store/store_events.go`）：按 `ev.ID` 幂等，与策略归属在同一事务内提交，失败不留痕迹。`RollDay`、`VenuePosition` 只动 `Book`；`MarkToMarket` 按策略 lot 实现变动盈亏并把 lot 成本移到结算价；`Funding` 委托 `ApplyFunding`（`Amount` 为零时按费率×名义本金计，`FundingSettlement.Modelled`）；`Expiry`/`Delist` 委托 `ApplyTerminalSettlement`（期权走 `ApplyOptionExpiry`），实物交割返回 `*UnsupportedError`；`Convert` 与非结算域币种的 `Deposit`/`Withdraw` 记入对应币种的未分配余额，结算域币种的 `Deposit`/`Withdraw` 返回 `*UnsupportedError`（用 `ApplyCashEvent`）。`SharedAccountBorrow.ApplyBookEvent` 在账户串行域内把同一事件同时作用于账本与模拟场（`PaperAdapter.ApplyBookEvent`），二者同成同败。`BookView` 给出只读的完整 `Book`；`Store.Exposure(instrument)` 返回每个方向的 `SideExposure{Total, Today, Yesterday, Sellable, Frozen, Cost}`；`Book.AccountView(marks, fx)`/`Store.AccountView`/`SharedAccountBorrow.AccountView`（`ledger/account_view.go`）给出每币种现金（总额/可用/冻结/未交收/应收，按基准币折算）与每品种持仓（多空数量、可卖、今/昨仓、成本、均价、标记价、市值与浮盈，含基准币值），`SnapshotAccountView` 由 `AccountSnapshot` 构造不含今/昨/可卖的同形视图；`BookJournal(eventID)`/`BookJournalPage` 读日志。
- **收益归属（`Swap`、`Coupon`、`Dividend`）**：按事件发生时持有该品种的 lot 归属，隔离中的外部持仓视为未分配余额的 lot。同方向内按持仓量比例分配：先把该方向的总额舍入到币种精度，各 lot 取截断份额，剩余的最小货币单位按余数从大到小逐个分配（余数相同按策略、lot ID 顺序）。lot 合计与账户实际金额的差（内部对冲使账户净仓小于 lot 合计、或场所给出的总额）记入未分配余额，账目种类为 `Book<事件>Residual`。分红在除权日把各 lot 份额存为应收（`rcvattr/<事件>`，`AccountSnapshot.Receivables`），`DividendPay` 按该份额付给除权日的持有人，与之后的买卖无关。
- **拆股与配股（`Split`、`Rights`）**：每个 lot 的新数量为 `floor(数量×比例)`；账户实际持有量超出各 lot 向下取整之和的整数步，按小数部分从大到小逐个分给 lot（相同时按策略、lot ID 顺序），使 lot 合计仍等于账户持仓。lot 成本总额不变（每单位成本随比例重述）；应得数量多于所持的 lot 按事件价格收到零头现金并让出相应成本，多得一步的 lot 按同一价格支付并计入成本，舍入尾差归最大的收款 lot。配股数量按多头 lot 持仓比例分配，各自按认购价缴款入成本。**在途状态**：该品种未发出的 `Prepared` 订单被取消；存在已发出未终结的订单、或挂单账本中有活动入场/退出/原生保护单时，事件以 `*WorkingStateError`（`errors.Is(err, ErrWorkingState)`）拒绝且不做任何改动，由宿主撤单恢复后重放。静止的挂单定义随 lot 重述：`Desired` 取新数量，拆股时保护规格的价格（触发位、距离、限价、激活价）除以比例并取整到 tick，未完成的保护触发被清除以便下一拍按新数量重建。此前计划的目标数量由 `restate/<品种>` 记录在下一次合并计划时换算（等于 lot 旧数量的目标取 lot 新数量，其余按比例向下取整）；策略层的目标与价格需自行按新单位重发。
- **多币种归属**（`store/store_currency.go`）：结算域币种沿用 `exec_account`/`exec_strategy`；其他币种的策略现金、未分配余额、重分类、费用与资金费保存在 `attr/<币种>`，其账户现金即 `Book` 的 `cash/<币种>`，入账时不换汇。成交、费用、资金费、内部撮合、外部持仓、终结结算、盯市与上述事件都按品种的 `SettlementCurrency` 入对应币种；`CashEvent.Currency` 指定非结算域币种的资金事件。`AccountSnapshot` 带 `Base`、`Currencies []CurrencyCash`、`Receivables`、`MissingRates`；`StrategyCash()` 给出按 `FXRates` 折算到基准币种的策略现金（含应收），`Valued(inst)` 给品种挂上折算率，`Instrument.RiskGross`/`Collateral`/`BaseNotional` 与 `VirtualLot.EquityValue` 因此以基准币种计，风险预算（`Coordinate`、`ValidatePlanReservation`、合并计划的 NAV 与总敞口）全部在基准币种下评估。汇率经 `SharedExecutionOptions.FX`（`LedgerEnv.SetFX`）注入；缺汇率时 `Equity`、`Valued` 返回 `ErrValueUnavailable`，不按 0 估值。没有注入汇率的账户在 `RegisterAccountQuotes` 以 `*UnsupportedError` 拒绝非结算域币种结算的品种。`exec_ledger` 的金额以事件品种的结算币种计。
- **双向实际持仓**：规则集 `Hedged()` 的品种，`ApplyFill`、`ApplyExternalPosition`（`ExternalPositionEvent.Offset`）、终结结算与盯市的账户侧已实现盈亏和现金取自 `Book` 按开平标志记账的结果，`exec_position` 记录 `Sides{LongSteps, ShortSteps, LongBasis, ShortBasis}`，`SignedSteps` 为净额，未实现盈亏按两侧分别计算。策略 lot 仍是带符号的单向量，lot 与账户已实现盈亏之差记入重分类。owner 的订单按净额协调：账户持有反向一侧（外部或已归属的持仓）时，增仓腿先以对应桶的平仓标志冲销反向一侧再开仓（该订单仍增加净仓，故不是 `ReduceOnly`）。`Reconcile` 以 `AccountReconciliation.Buckets` 核对两侧总量与今仓。
- **`PaperAdapter` 的规则品种**（`venue/paper_book.go`）：带规则集的品种以账本 `Position` 持有（两侧、今/昨桶、T+N 锁），每次成交或事件在以模拟场状态为种子的临时 `Book` 上执行，成功后吸收。使用开平标志或双向的品种按标志严格撮合对应桶，桶或持仓不足时回执为 `Rejected`；其余规则品种以 `Trade.Venue` 记账（准入由 owner 负责）。费用由规则集计算，`FeeState` 随订单保留，`SetLiquidity(instrument, steps)` 限制单次成交量后订单分多次成交（首笔在提交时，其余在后续报价到达时，市价单余量按对手价），最低佣金整单只收一次；后续成交的 `EventID` 为 `paper-fill:<订单>#<序号>`。`RollDay(calendar, day)`、`ApplyBookEvent`、`SetLiquidity` 与提交、报价一样写入 durable 日志并可撤销、回放；`Snapshot` 给出 `Buckets`；非结算域币种的现金按币种保存（`Cash(currency)`）。`SharedExecutionOptions.Instruments` 在绑定适配器前执行 `BindInstruments`，durable 模拟场据此回放规则品种的订单。
- **撮合守卫**（`ledger/market_guard.go`）：`MarketState{LimitUp, LimitDown, Status, Session, OutOfSession}` 全部由调用方数据给出（`BarLimits` 读 `DataSeries.Values` 的 `limit_up`/`limit_down` 列，`SessionState` 读日历）。`Instrument.GuardFill` 返回允许/顺延/拒绝及原因码；`OHLCProfile.MatchPendingGuarded` 在原有 bar 撮合结果上应用守卫。无规则集的品种不受守卫影响。现有撮合没有成交量上限。
- **事件发射器**（`ledger/settle_emitter.go`）：`SettleEmitter` 是回测（`account.AccountLedger`）与实盘/dry_run（`venue.SettleHost`）共用的唯一账本事件来源，自身不持有账本状态、非并发安全（在账户串行段内驱动）。输入：`Track(SettleInstrument)`（规则集、日历、到期/退市时间、债券与期权条款；`SetDelist` 事后设置退市时间）、`ObserveBar`/`ObservePrice`/`ObserveSettle`（原始收盘价与结算价）、`ObserveFill`（首笔成交价：品种尚无收盘价时作资金费的备用标记价，不进入 `LastPrice`）、`ObserveFunding`（永续资金费点）、`SetSwap`（隔夜利息）、`AddCorpAction`/`LoadCorpActions(CorpEventSource)`（分红、拆股、配股）、`AddCoupon`、`Schedule`。`Advance(nowMS, emit)` 按时间顺序发出到期事件：日历交易日切换（`RollDay`，夜盘归属下一交易日）、切换前的期货逐日盯市（`MarkToMarket`，取结算价，缺失回退收盘价）、`Funding`、`Swap`、`Dividend`→`DividendPay`、`Split`（零头按除权前最后收盘价现金了结）、`Rights`、`Coupon`、`Expiry`/`Delist`（现金了结）。事件 id 确定（如 `roll:<日历>:<日>`），重复发出由账本按 id 幂等；`SetRolled` 以账本已切换的交易日为起点，`NextMS` 给出下一个已知事件时刻。无持仓的品种不发事件。`AdvanceFunding(id, nowMS, emit)` 只发出单个品种在 `nowMS` 及之前到期的 `Funding` 事件（按时间顺序，其余事件留在队列等待 `Advance`）：成交时刻落在 bar 内的宿主在记一笔成交前调用，使资金费按成交前的持仓结算（见 05「资金费」）。

## 关键流程

以下为主要调用链（`文件:函数`）。

1. **账户上线（Hub 或进程内）**
   `hub/hub.go:Hub.Register`（先持久化身份，再调用 factory）→ 宿主 factory 构造 `NewSharedAccount`（`account/account_service.go`，打开 Store 与发送租约）→ `RecoverPersisted`（`account/account_service.go`，逐个 `OwnerExecutor.Recover`）→ `StartReportsContext`（`account/account_service_reports.go`，启动唯一私有报告循环）→ `Reconcile`（`account/account_service.go`，权威快照对账，成功才置 `ready`）。
   Hub 机器人 journal 若带有旧共享检查点导入标记（`Imported`/`Migrated`），`TSOrderMgr.loadJournal`（`biz/orders/ts_order_mgr.go`）拒绝启动，须先平仓并删除 journal。

2. **策略目标下单（TS / factor）**
   机器人 `HubClient.ClaimStrategyWriter` → `account/strategy_writer.go:ClaimStrategyWriter`（epoch CAS）→ `HubClient.RebalanceStrategy` → `hub/hub.go:RebalanceStrategy`（请求哈希与 `hub-target:<PlanID>` 检查点保证重试幂等，报价在首次接受时冻结）→ `account/strategy_rebalance.go:PrepareStrategiesWithCheckpoints` → `account/rebalance.go:PrepareRebalance`（`ledger/coordinator.go:Coordinate` 计算；内部对冲在中间价成交；只为真实残量生成 `OrderIntent`，同一事务写入计划与检查点）→ `account/account_service.go:sendPreparedRebalance` → `account/adapter.go:OwnerExecutor.Send`。

3. **发送（`OwnerExecutor.Send`，`account/adapter.go`）**
   先做只读预检（执行时间、post-only 能力、条件单能力、组合预留 `account/risk.go`）→ 事务内：确认 `Prepared`、意图仍可用、计划未过期且仍为最新序号、冻结标志、无不确定订单、递增 `Attempt` 并落 `Started` 审计、状态置 `Sending` → **事务提交后**才调用 `Adapter.Submit` → `acknowledge`（写 `ExchangeID` 与状态，之后逐条 `ApplyFill`）。
   失败路径：提交错误或上下文取消 → `MarkUncertain`（写 `Unknown`，经 `detachedPersist` 脱离操作上下文的取消以确保落库）。`Unknown/Sending/CancelPending` 永不被本方法重发。例外：`BanexgAdapter.Submit` 在调用方上下文未取消、且 SDK 错误为 `definiteSubmitRefusal` 认定的统一码（`CodeOrderRejected`、`CodeInsufficientFunds`、`CodeInsufficientMargin`、`CodeReduceOnlyRejected`、`CodePrecisionViolation`、`CodeRiskLimit`、`CodeOrderWouldTrigger`，均只由交易所对该请求的明确错误响应映射而来）时返回 `SubmitReceipt{Rejected: true}`（无场所身份、零成交），`acknowledge` 写 `Rejected`，不留不确定订单、不阻塞后续发送。超时、网络、取消、限频、5xx、`CodeExecutionUnknown`、`CodeDuplicateRequest`、`CodeParamInvalid`、未归类的 `CodeExchangeError` 等仍为 `Unknown`。

4. **成交入账（`store/ledger.go:ApplyFill`）**
   事务内：事件 ID 去重 → 读取订单（拒绝 `Prepared`/`Rejected` 订单的成交，见 RECOVERY.md）→ 期权已结算检查 → 价格 tick 校验 → 增量/累计模式一致性 → 按分配更新 lot、现金、费用、账本与检查点。失败整体回滚，不消耗事件 ID。`Store.ApplyFills` 是同一 owner 步骤内多笔成交的组提交：全部校验后在**一个**事务（一次 WAL fsync）内按序入账，整体成败；`OwnerExecutor.ApplyTrades` 把无需查询归一的连续成交合并为一组，需要累计归一的成交先冲刷已有分组再单独处理，`acknowledge` 的回执成交也走 `ApplyFills`。组提交不跨发送边界：发送前的 `Sending` 提交、回执内成交都是各自独立的事务，分组只合并「已经在同一步骤内处理」的成交（`venue/group_commit_test.go` 用独立只读连接断言发送时命令行与此前分组均已可见）。

5. **撤单（`OwnerExecutor.Cancel`）**
   持久化 `CancelPending` 与审计 → `Adapter.Cancel` → `Adapter.Query` 取得完整的最终成交快照 → `acknowledge` → `Canceled`。撤单未确认、查询不完整时保持 `CancelPending`，由恢复流程处理；带 `ExchangeID` 的 `CancelPending` 订单允许再次 `Cancel`（重发场所撤单后仍走权威查询），`Unknown`/`Sending`/无 `ExchangeID` 仍被拒绝。`BanexgAdapter.Cancel` 把统一码 `CodeOrderNotFound`/`CodeOrderNotCancelable`（场所上订单已成交/已撤/已过期）视为「场所状态已终态」，返回 `(true, nil)`，由随后的权威查询落定真实终态（已成交则入账成交）；查询不权威或不完整时仍保持 `CancelPending`。

6. **恢复（`OwnerExecutor.Recover`，`account/adapter.go`）**
   `Sending` 先转 `Unknown` → 用稳定 client ID 查询 → 权威"不存在"且零成交 → `Rejected`；有成交但历史不完整 → 报错保持冻结；查询结果 `Complete` 后 `acknowledge`。`ApplyTrade`（累计模式）只触发权威查询，避免重复计入。

   **外部持仓自动接管**（`store/auto_takeover.go:AutoTakeoverExternal`、`account/banexg_external.go`、`entry/execution_takeover.go`）：私有流里无法识别的订单报告只是唤醒提示（`ExternalOrderHint` 仅含身份）；owner 查询完整终态订单，校验成交 ID、数量、成本与费用后才入账，重放幂等，不早于财务基线（启动对账建立）的成交拒绝入账并要求人工恢复（`ValidateExternalRecoveryBaseline`）。接管只处理被隔离的外部仓位中开仓/加仓成交链完整可证的部分（`takeoverSource`：数量、成本、费用与实现盈亏均与成交史吻合，无反向手工成交或强平）：每个这样的外部开仓生成独立的新 lot（`execution-takeover` 策略，lot `external/<hash>`），记录成本、费用与来源事件（`AutoTakeoverRecord`）；仅有持仓快照的存量、存在活动或不确定订单、期权均不接管。接管只改归属，之后仍须成功的权威对账才解除冻结。Hub 路径的策略侧由 `ts_order_takeover.go` 读取记录投影为订单（见 05）。

   启动观测记录订单恢复开始和结果，以及现有对账里的订单终态和仓位核实。仍在工作的已发送订单、未决订单或缺少证据时，订单终态显示「未确认」。未发送的 `Prepared` 不计入终态核实。

7. **私有报告循环（`account/account_service_reports.go:StartReportsContext` 建流，`account/account_report_worker.go:reportWorker.run` 运行）**
   首次进入瞬时读取故障、恢复成功、私有报告流关闭和 worker 冻结写入生命周期记录。Hub 宿主将记录保存在所属账户目录的 `lifecycle.json`，由私有 Unix socket 的 `/v1/lifecycle` 按账户只读返回。Hub 宿主关闭时停止并等待原有组件，三项交易收尾动作显示「未执行」。

   实盘与 dry_run 账户（`entry/hub_account.go`）都启动；独立 goroutine，每 5 秒一个节拍：账户已对账且距上次全量快照不足 `ExecutionTiming.ReconcileInterval`（30 秒）时，节拍只执行 `AdvancePendingExecution`；否则（含账户变动唤醒、订单报告、瞬时故障中）执行全量快照 `RefreshWorkingOrders` → `Reconcile` → `AdvancePendingExecution`（余额、持仓、全部普通/条件挂单）。资金费 `RecoverCash` 不随每个节拍拉取：对账返回已结算的现金不符（`ErrReconciliationCashMismatch`）时按需拉取并重试对账一次，其余情况至多每 5 分钟（`fundingRecoveryInterval`）一次，瞬时失败后退避 30 秒；真实不符（如外部划转）仍冻结账户。对账与刚刚刷新的挂单之间场所状态变化（挂单在两步之间成交或撤销）会产生 `ErrReconciliationOrderAbsent`（本地挂单不在权威快照）或 `ErrReconciliationPositionMismatch`；worker 对此重新执行 `RefreshWorkingOrders` + 对账，最多 `ReconcileRaceAttempts`（3）次、间隔 `reconcileRacePause`（500ms，可被上下文取消），仍不一致才走冻结。流事件分三类：外部订单（`RecoverExternalReport`）、账户变动（全量对账）、订单事件（`Recover` 后对账）。**对账周期对命令可见**（`account/reconcile_cycle.go`）：一次对账由多个独立临界段组成（`RefreshWorkingOrders`/`Recover` 把账户置为未就绪，资金费拉取与 `Reconcile` 随后才恢复就绪），所以 worker 在整个周期（`reconciler.reconcile`、订单事件的 `Recover`+对账、外部订单）内登记一个周期，`ApplyPendingCommand` 与 `ApplyTimeSeriesExit` 在被裁决之前等待它结束（受调用方与账户上下文取消），而不是在两步之间看到“未就绪”而把入场以 `account_not_ready` 拒绝、把退出报硬错误；周期以失败或跳过结束时账户仍未就绪，等待的命令照旧被拒；`beginReconcileCycle` 只由报告 worker（单协程）调用，故同时至多一个周期，`awaitReconcileCycle` 在账户释放时返回 `ErrReleased`。监听器（`NotifyCommitted`）在周期之外执行。回归：`execution/venue/account_transient_test.go` 的 `TestReportWorkerCycleDoesNotRefuseAnEntryArrivingInsideIt`。**节拍内报价过期不冻结**：一个自主节拍对同一报价读多次（收集、账户风险的标记读取、规划），时钟在读取之间前进，收集时有效的报价到规划时可能已过期（`ValidUntilMS <= DecisionMS`）。这类拒绝（`pending order quote stale or unavailable`、`account mark stale or unavailable`、`account marks expired during collection`、`rebalance quote not visible/valid`）统一为类型化的 `ledger.QuoteExpiredError`，`TransientAccountReadError` 视为瞬时：worker 跳过本节拍、下一节拍读取新报价，不冻结账户（冻结账户会让之后每个入场都以 `account_not_ready` 被拒）。命令路径返回同样的错误文本给调用方，语义不变。
   - **瞬时读失败不冻结**：网络失败、超时、限流、临时封禁、场所繁忙、结果不确定、`context.DeadlineExceeded` 与 `ErrAccountQuoteNotVisible`（账户盘口尚不可见或过期）经 `TransientAccountReadError` 识别后，本节拍跳过、worker 继续运行，账户在恢复前保持未就绪（新入场以 `account_not_ready` 拒绝）；开始时记 WARN，持续超过 1 分钟记 ERROR（一次），恢复时记 INFO。限流按场所 Retry-After（缺省 30 秒）暂停定时与账户变动触发的对账。
   - **其余错误仍 fail-closed**：任一步失败经 `FreezeFailure` 持久化风险冻结并上报 `ReportErrors`，每次冻结都记 ERROR `account frozen by the private report worker`（含原因与错误）；worker 自身停止期间因取消或释放而中断的步骤不冻结账户。其中 `AdvancePendingExecution` 的计划准备被拒时，先按下一节第 8 步的排序与隔离处理；只有这两步都无法消解的错误（未归类错误、提交之后的错误、减仓或未经 owner 准入的入场所致的拒绝）才作为该步失败冻结账户。

8. **挂单自主推进**
   `account/pending_registry.go:AdvancePendingExecution`（账户级节拍，不依赖借用者存活）→ `account/pending_controller.go:AdvancePendingEntries`/`AdvancePendingProtections`（先结算撤单的最终成交，再构建目标）→ `account/pending_coordination.go:CoordinatePending` → 与策略目标统一经 `Coordinate` 发送。`advancePendingDefinitions`（`account/pending_registry.go`）在计划被拒时分两层处理，命令准入与自主 tick 共用同一规划器，但只有自主 tick（`commandPlanID == ""`）执行隔离与减仓互让：

   **空闲节拍不写存储**：只有挂单在等待（止损未触发等）时，`CoordinatePending` 每个节拍仍对每个 lot 给出一个零/不变目标，`requests` 非空。自主节拍（`commandPlanID == ""`）经 `PrepareTickStrategies` → `OwnerExecutor.PrepareUnlessUnchanged` 准备：在 owner 的事务内按与正常路径相同的输入规划，若结果无工作（`RebalancePlan.NoWork()`：无条件意图、无待发意图、无协调腿、无条件预留）且决策与最新计划相同（`Plan.SameDecision`：忽略 ID/Sequence/RequestHash/DecisionMS/到期与风险有效期），则不保存计划、不保存 `target-revision:` 校验点（`StrategyCheckpoint.PlanScoped`：只随计划存在的记录）、不发送，`Commit` 在 `PreparedRebalance.Unchanged` 时直接返回。下列情形保守地走完整路径：存在除挂单簿之外的非计划范围校验点、挂单簿有事件/记录、已有同 ID 计划、尚无最新计划、入场闸门关闭且会限幅入场、规划出错。非计划范围的校验点（挂单簿）以 `WHERE payload IS NOT excluded.payload` 的条件 upsert 写入（内存存储在冲突分支比较载荷），内容相同则不弄脏页。因此空闲节拍的写入为 0 行 0 字节，止损穿越的那个节拍照常发送（`TestPendingIdleTickThenCrossingActsOnThatTick`）。实测（SQLite，每节拍）：1/10/100 个挂单由 21.3/21.7/28.2 KB 写入、1.7/5.0/28.3 ms 降到 0 字节、1.0/3.0/12.0 ms。仪表盘的 `DecisionMS` 因此是最近一次真实变化的计划。账户打开时 `Store.PruneIdleTickPlans`（`store/prune_idle_plans.go`，仅 SQLite；内存存储每进程全新）分批删除历史空闲 `pending-tick-*` 计划及其孤立 `target-revision:` 校验点，保留最新计划、被订单/意图引用的计划与命令计划。嵌入式 hub 的 1 秒节拍（`hub/embedded_hub.go`）是完整的准备加发送节拍，与报告 worker 的 5 秒节拍经 `WithState` 串行，单写者不变。回归：`venue/pending_idle_test.go`、`venue/prune_idle_plans_test.go`。
   - **OCO 入场组**（`account/pending_oco.go`）：`ResolvePendingOCO` 在 `AdvancePendingProtections` 之后、`CoordinatePending` 之前执行，自主 tick 与命令准入共用（同一 `advancePendingDefinitions`），所以被撤销的同组成员不会成为目标（不触发自成交或风险拒绝）。组按（策略、品种、组名）划分，组名须规范（非空、无首尾空白、≤128 字节、无控制字符），`PendingCreate` 带非法组名被拒；`OCOSeq` 在创建时取账户挂单簿内最大序号加 1，用于按创建先后排序，无组名时必须为 0。仅当某组有至少两个成员且至少一个入场仍开放时才读存储，无 OCO 的计划不受影响。两条规则：(1) 组内任一成员已有成交（lot 持仓非零或 `FilledSteps > 0`）时，其余仍开放的未成交兄弟被撤销，原因 `oco_filled_sibling`；(2) 否则，同一 tick 内入场均「可执行」的成员只保留一个，其余撤销，原因 `oco_simultaneous`。可执行性由 owner 自己评估：在副本上按同一策略与排他性推进入场后再严格评估（挂在场所的限价是委托而非可执行）。保留者取已受保护者（有成交、场所订单、预留或出场）中序号最小者，否则取可执行者中 `OCOSeq` 最小（再按 lot ID）；受保护成员永不被撤销。多个成员都已有成交时全部保留并记 WARN。每个被撤销成员写入检查点 `pending-oco:<lot>`（`Reason`、`Group`、`Instrument`、`Winner`、`AtMS`）及一条 `Rejected` 为该原因的接受事件（`CommandID` 为 `oco-<原因>-<now>`），与计划同一提交；机器人侧 `BridgeTimeSeriesEntryCommand` 把 `EnterReq.OCOGroup` 写入 `PendingCreateSpec.OCOGroup`。
   - **同策略相反增量排序**（`account/pending_sequence.go`）：只在准备返回 `self_cross` 后触发，已能正常准备的计划不受影响。同一策略的两个 lot 仅在两侧都是退出意图（且 lot 不同）时可内部对冲（`store/settlement.go:ApplyInternalMatch`，各 lot 仍各自结算）；其余同策略相反意图不能互相对冲（会在冻结中间价上无成交地实现盈亏），因此按每品种每策略处理：减仓（含翻转的减仓部分）的 lot 不被延迟；减仓全部同向时，对侧纯增仓的 lot 被保持（目标重置为已投影数量，约束去除，`Desired` 与入场生命周期不动，下一 tick 重新评估）；无减仓而双向增仓时保留最小 lot ID 所在方向；两侧都是减仓时，仅自主 tick 保留优先级最高的一侧、延迟另一侧本 tick，命令准入下保持拒绝。优先级为该 lot 减仓已被连续延迟的 tick 数（`ReductionHolds`，大者优先），其次最小 lot ID；被延迟的 lot 计数加一，执行后清零，标记只对紧接着的下一个 tick 生效。无饥饿：压过它的 lot 必然至少被延迟过同样次数，会先执行并离开，新冲突的 lot 从 0 起算。
   - **隔离**（`account/pending_isolation.go`）：排序之后仍被拒时，仅对确定性、提交前的拒绝（`limit_off_tick`、`risk_limit`、`spot_short`、`venue_minimum`；`self_cross` 不隔离，联合错误不隔离）生效。只允许排除"已被 owner 准入（`CommandRevision > 0`）、仅增加持仓（新入场或加仓）、入场仍开放、无 `ReservedSteps`、无在途场所订单"的 lot；减仓、翻转、已有场所订单或预留的 lot、从未经准入的入场都不可排除。有 `Scope.Lot` 时精确排除该 lot；否则按 `Scope` 的策略与品种缩小候选，取账本顺序中最后一个（老 lot 优先保留）；`venue_minimum`（仅来自低于 `MinSteps` 或增仓腿低于 `MinNotional`）只在同品种内选择。每次排除后重新准备，最多 8 次（`isolationBudget`），每次准备原子回滚。被排除的入场在与计划同一提交内终止：`Canceled`、`Entry.State=Canceled`、`Desired` 与 `FilledSteps` 置为已持有数量、预留与 `VenueLimit` 清空，并写检查点 `pending-isolated:<lot>`（载荷含 `Code`、`Instrument`、`AtMS`）与 `StrategyAcceptedEvent`（`Kind=EntryIntent`，`CommandID=isolated-<code>-<ms>`，`Rejected=<code>`），随后记告警日志。不能归因、无候选或预算耗尽时返回原错误，沿用失败即冻结。
   - 所有时序入场都经 owner 准入（`ApplyPendingCommand`，混合回放走进程内 `ReplayHub`），`CommandRevision` 恒大于 0，不存在绕过准入直写挂单账本、因而不可隔离的入场。

9. **策略政策**
   `hub/hub_policy.go:AcceptPolicyBatch` → `account/policy_acceptance.go:AcceptPolicyBatchContext`（证据校验、计划接受、状态与检查点同事务，报价冻结）；重放使用 `PolicyEvidence`/`ResumePolicy`；入场撤销 `account/policy_reconcile.go:CancelPolicyEntriesContext`，Hub 侧经 `hub/hub_policy_cancel.go` 持久化后再撤。

10. **亏损熔断（`store/loss_stop.go`）**
    owner 在私有报告循环每个周期（及每次 `LossStopStatus` 查询）采样一次账户权益，样本按 `max(1 分钟, 最长窗口/360)` 分桶并只保留最长窗口内的历史，与策略状态同存于 `account-risk/loss-stop-v1` 检查点。对每个窗口取"窗口起点之前最近的样本"作基准；该样本过旧或不存在时改用窗口内最早的样本（度量区间只会缩短，不会超出配置窗口）。`(基准权益 - 当前权益)/基准权益` 达到阈值即写入 `PausedUntilMS = now + PauseMS`；暂停期间不重复触发、不延长。任一持仓缺少有效标记价时跳过本次采样，既不触发也不解除。熔断只暂停新开仓：owner 持久化并对所有机器人给出同一状态，它既是开仓闸门的 `loss_stop` 原因（owner 拒绝新入场、把计划收敛为只减仓，见「开仓闸门」），也由机器人侧在准入时据此提前拒绝（见「已知限制与设计取舍」）。模拟账户的每次 `LossStopStatus`（含报告循环）还做维持保证金检查（`execution/account/maintenance.go`）：`ledger.AccountValue.LiquidationDue`（中间价权益 < 各持仓 `Rules.MaintMargin` 之和）成立时即使没有配置 `fatal_stop` 也写入 10 分钟的开仓暂停（持续触发则顺延，状态写入至多约 5 分钟一次），`LossStopStatus.Reason` 为 `maintenance_margin`（亏损熔断为 `loss_stop`），首次触发记 ERROR；不平仓，缺报价或结算币不一致时不作判定。

11. **到期与结算**
    `store/option_expiry.go:ApplyOptionExpiry`、`store/terminal_settlement.go:ApplyTerminalSettlement`：在同一账户串行边界内关闭全部归属与实际仓位（共享实现：`settleLeg` 关闭单个虚拟/外部仓位、`settlementBook` 加载并校验对账、`settledEvent` 判定持久化的结算身份；期权记名义金额、终结结算记已实现盈亏为现金）；存在未决订单时拒绝结算（避免"已结算仓位被迟到成交复活"）。

12. **投影与导出**
    `store/projection.go:EventsAfter` 按账户顺序读取已提交事件；`AdvanceProjection` 推进游标；消费者需按事件 ID 去重。`store/archive.go:ArchiveCommittedEvents` 将已提交事件导出为分块文件，不删除账本。

13. **模拟盘**
    `venue/paper.go:PaperAdapter.Submit` → `submitLocked`（`prepareSubmit` 校验 → `replaySubmit` 幂等 → `submitPassive` 或 `submitMarketable`，成交价由纯函数 `paperExecutionPrice` 计算；市价即时成交或按可见价挂单）→ `AdvanceQuote`（仅后续的可见盘口触发挂单）；`NewDurablePaperAdapter` 额外写入账户 SQLite 的操作日志并支持回放。
    dry_run 的 Hub 账户与生产账户运行同一个私有报告循环（步骤 7）：`PaperAdapter.Reports` 是永不产生事件、随上下文结束而关闭的私有流（模拟成交已由 `Submit` 与 `AdvancePaperQuote` 在同一串行段内经 `Recover` 入账，无需唤醒），`Snapshot` 提供现金、净持仓与挂单的权威快照，`PaperAdapter` 没有 `RecoverCash`（模拟资金费由 `ApplyPaperFunding` 在同一事务内入账）。因此 `RefreshWorkingOrders`、`Reconcile`、`AdvancePendingExecution`、熔断采样与失败即冻结在 dry_run 与实盘一致；回测与因子回放使用内存存储，不运行报告循环。

## 配置项与外部依赖

配置由 `entry/`、`runtime/` 读取后装配，本包只接收结构体（YAML 结构体位置见 `entry/execution_config.go`、`entry/hub_*.go`）。

- `live_provider`：机器人执行来源。空、`banexg`、`hub` 都走 Hub；经 `RegisterFactorLiveBinding` 注册的自定义名走内嵌执行路径（`env: prod`）。Hub 缺失则 fail-closed，不回退到本地发送。`execution` 与 `accounts.<name>` 可写同一组执行键（`config/advanced.go:accountExecutionKeys`），账户级覆盖全局；已删除的 `ts_facade` 在配置加载时被拒绝。
- `execution.hub_socket`：Hub Unix socket 路径，默认 `<datadir>/execution/hub.sock`；socket 目录不得 group/world 可写（`hub/hub_rpc.go:ListenHubUnix`）。
- `execution.sender_lease_dir`：生产账户必填，且必须与旧发送方使用的绝对目录完全一致（`HUB.md`，`store/store_lock.go`）。租约被占用时 `AcquireStoreLease`/`AcquireSenderLeases` 返回包装 `store.ErrLeaseHeld` 的错误；`tool position-mode` 用同一把物理账户租约（`store.SenderIdentity` + `exgmarket.Venue.SessionIdentity`）排斥运行中的生产机器人。
- `env`：Hub 账户仅接受 `prod` 或 `dry_run`（`hub/hub.go:hubRegistrationHash`）。`dry_run` 须声明 `funding_policy: venue-rate|explicit-zero`（见“资金费、换月、到期”）。
- `banbot hub --datadir <abs> [--execution-socket <abs>]`：启动 Hub（`spider` 为别名）。Hub 不从 YAML 读取账户凭据，凭据随机器人的 `Register` 请求提供（不得回显/记录）。
- 存储路径：生产为绝对路径 SQLite 文件（`SharedExecutionOptions.StorePath`）；内存模式仅限模拟场，且 `HistoryPath` 只能用于回测输出。
- 账户注册内容（`entry/hub_account.go:HubAccountConfig`）：`Exchange` 为账户的 broker；会话的市场类型取自账户键的 `VenueSessionIdentity`（`<venue>/<type>/<env>` 或 `<venue>/<env>`）；`Markets`（按品种代码）记录派生描述所用的规则 profile 与 K 线的数据场所/类型。宿主接受账本支持的全部 `Valuation`，对带规则版本的描述用自己的 broker 元数据、同一 profile 与日历重新派生并按版本比对，再经 `SharedExecutionOptions.Instruments` 在打开 store 后、绑定场所前执行 `Store.BindInstruments`；期权、实物交割合约与结算币种不同于账户的品种以 `*ledger.UnsupportedError` 拒绝注册。公共 K 线 feed 钉在品种市场的数据场所上（`entry/hub_feed.go`）。宿主账户只建 broker 会话（`market.MarketOptions.TradeOnly`）。
- 除权事件宿主（`SettleHost.ScheduleCorpActions`）：实盘/dry_run（内嵌账户与远程 Hub 账户，后者经 `RemoteSettle`）与回测账本经同一转换（`biz/account` 的 `CorpActionsOf`）登记除权日事件；Hub 进程自带的墙钟宿主不跟踪带交易日历的品种（见「远程 Hub 结算事件」）。
- 账本时间事件（`execution/account/settle_host.go`，`venue.SettleHost` 是其别名、`venue.NewSettleHost` 绑定 `BanexgInstrument`/`PaperAdapter`）：`SettleHost` 用 `SettleEmitter` 产生带规则品种的日切与结算事件（描述符上的债券/期权条款随 `Track` 传入；`SetDelist(symbol, ms)` 登记退市时间，Hub 内嵌宿主（含混合回放的 `ReplayHub`）在构建时按目录里的 `DelistMs` 调用，到点按最后收盘价现金了结持仓；不设 `Holdings`，空仓品种的事件由账本视为无操作），由宿主提供的 `apply` 在账户串行段内调用 `Store.ApplyBookEvent`（`entry/ledger_host.go` 的 `ledgerSink`）；`ObserveBar` 在宿主带模拟场时把 K 线行的 `limit_up`/`limit_down`/`status` 与日历时段写入 `PaperAdapter.SetMarketState`（`ObserveBar(ctx, …)` 与 `SetMarketState(ctx, …)` 都带调用方 ctx）；策略侧宿主（`TSOrderMgr.observeLedgerBar` 驱动，`biz/orders/ts_settle.go`）在 dry_run 经 `paperMarketSink` 带模拟场：内嵌账户用 `SharedAccountBorrow.SetMarketState`（仅模拟场生效，经 owner 串行段），Hub 端口用 `RemoteSettle.MarketSink()`（Hub 路由 `settle-market`、端口接口 `account.MarketStatePort`，`HubClient`/`LocalHubPort` 实现；Hub 端口没有该消息则不装 sink）。状态变化才下发（`SettleHost` 按品种记住上次下发值，未变不再写日志）；远端下发失败只告警一次、不使 bar 失败，下一根 bar 重发（`SoftMarketState`）。Hub 自带宿主没有 K 线馈送，状态全部由策略进程的 bar 提供；因此纸面与回测经同一个 `Instrument.GuardFill` 判定时段/竞价/涨跌停/停牌（回测按 bar 起点取时段，纸面按已收盘 bar 的结束时刻取时段，即“成交发生时”的状态）。重启续接：宿主的计划队列只在内存里，所以 `SetSource(SettleSource)` 在首次推进前从账本读取 `SettleState`（`Store.SettleState`、`PaperAdapter.SettleState`；构造器 `RecordSettleSource` 经账户串行段取 `RecordStore`，`TSOrderMgr` 内嵌路径、Hub 内嵌宿主与 `entry/ledger_host.go` 的 `ledgerSource` 都接入）：每个日历的最后已切换交易日用 `SettleEmitter.SetRolledAt` 作起点（停机期间错过的交易日逐日补发 `RollDay`，T+N 卖出锁与未结算现金按日老化；仍在进行的交易日保留其收盘盯市），每笔未付应收（`Receivable.PayAtMS` 由 `Dividend` 事件的 `PayAtMS` 写入并随 Book 持久化）按付款日补排 `DividendPay`（id `paydue:<应收 id>`，与数据层重复推送的 `divpay:` 事件谁先到谁付款，另一个得到 `ErrNoReceivable` 被忽略）。无 `PayAtMS` 的旧应收只告警、不付款。来源读取失败时推进整体失败并在下个 tick 重试，不凭猜测的状态发事件。到期/退市/债券票息由 `Track` 按描述符重新排期，事件 id 幂等；除权日事件由数据层只在除权日推送一次（预热重放不下发），所以宿主另有 `SetCorpSource(CorpEventSource)`：恢复时从各日历最后已切换交易日 0 点起至当前，经 `SettleEmitter.LoadCorpActions` 补载 corp_action 库中的分红/拆股/配股（内嵌 Hub 经 `RuntimeDeps.CorpActions` 或 `Storage` 读取，`biz/orders/corp_catchup.go`），停机期间越过的除权日在重启后补声明/补重述；事件 id 确定，已应用的重复被账本吸收，内容不同的重复（拆股零头价）按已应用忽略。补载按重启时的持仓声明，不回溯停机期间的持仓变动；没有 corp_action 库的宿主（`entry` 的 Hub 进程）不补载。两个驱动方：(1) 策略侧 `TSOrderMgr.observeLedgerBar` 对每根已收盘、非预热的 K 线调用 `ObserveBar`（日历取自 `Symbols.Calendar`，结算价取 bar 的 `settle`，缺失回退收盘价），即实盘/dry_run 的 bar 驱动日切与盯市，内嵌账户与远程 Hub 同一入口（远程传输见下“远程 Hub 结算事件”）；(2) Hub 进程自带的宿主只按墙钟（落后 15 分钟）兜底推进全天候品种。
- 下单摆放策略（`ledger/order_policy.go:OrderPolicy`，键同在 `execution` 与 `accounts.<name>`，由 `entry/execution_config.go` 校验后装入桥接配置）：`order_mode`（`local`|`exchange_first`）、`near_limit_bps`（0..10000，0 或省略取 10）、`protection_mode`（`software`|`native_preferred`，省略时随 `order_mode`：`local`→`software`，`exchange_first`→`native_preferred`）。`local`：远离成交价的限价与休眠的特殊单留在本地；不同策略严格可成交的反向增量先在内部对冲，剩余部分才发往场所；限价距现价在 `near_limit_bps` 内、且该品种仅有一个经济 lot 时才挂到场所（`Admit` 的 `exclusive` 由 `ExclusiveOrderLot` 按账户快照、目标与挂单求得）。`exchange_first` 对独占的限价单取消距离条件。止损、追踪激活与到期从不放宽（`AvailableForSubmission`），场所摆放永不允许在原限价之外内部成交。`native_preferred` 仅在适配器声明原生条件单能力时下原生保护单（发送前预检，`PrepareNativeProtections` 维护其与本地保护的切换）；`BanexgAdapter.NativeConditionalCapabilities` 目前返回全空（SDK 未证明完整的原生条件单恢复与中间价触发参考），故保护回退为本地监控。
- 成交回报：banexg 订单只有一个手续费金额，适配器以总额写入 `FillReport.Fee`（带规则品种的分项由账本按规则集计算）；场所回报的开平标志与委托不同时写入 `FillReport.Offset`，`Instrument.UsesOffsets()` 的委托以 `banexg.ParamOffset` 发送。
- 结果未知的交易请求：适配器与 `FencedExchange` 的下单/改单一律 `ParamRetry: 0`（忽略调用方与场所配置的重试次数）；`banexg.CodeExecutionUnknown`、超时与网络错误不属于 `definiteSubmitRefusal`，订单进入 `OrderUnknown` 并阻塞该账户后续发送，由 `Query(clientID)` 按客户端订单号对账，从不重发。
- 保证金模式：`margin_mode`（显式配置时）由机器人写入 `BanexgInstrument.MarginMode`（保证金品种；现金类声明即拒绝），`NewBanexgAdapter` 要求交易所的 `banexg.MarginModeSetter` 能力（`isolated` 缺能力即注册失败，`cross` 缺能力则忽略），`ApplyLeverage`（杠杆前）逐品种调用 `SetMarginMode`，失败则订单保持阻塞；`dry_run` 的纸面账户拒绝 `isolated`（`Store` 账本只有全仓记账）。本地模拟账本的逐仓记账见 05。
- 杠杆配置：`leverage`（`accounts.<name>.leverage` 优先于根级，1–125 的整数）由机器人在 `registerRobotHubAccount` 中写入每个保证金品种的 `BanexgInstrument.Leverage`（现金类品种不带杠杆，声明即拒绝），随账户注册；`entry/hub_account.go` 校验 `margin_rate >= 1/leverage` 并在账户上线时调用 `ApplyLeverage`，失败即注册失败。只影响交易所保证金倍数，不改变名义金额；零值不触碰交易所设置，也不改变既有账户的注册内容。内嵌 provider 路径拒绝声明杠杆；请求级逐单 `Leverage` 与声明值不同时由时序管理器拒绝。
- 熔断配置：沿用 `fatal_stop`（`分钟: 亏损率`）与 `fatal_stop_hours`（默认 8），由时序订单管理器启动时换算为 `LossStopPolicy` 并登记到账户；同一账户的多个机器人应配置一致，后登记者覆盖。回测不启用。
- 超时（硬编码）：`OwnerExecutor` 默认 15s；`HubClient` 30s（`hub/hub_rpc.go:NewHubClient`）；`HubServer` 读 15s、写 30s（`hub/hub_rpc.go`）；报告 drain 15s（`account/account_service_reports.go:privateReportJoinTimeout`）；报告节拍 5s，全量场所快照 30s（`ExecutionTiming.ReconcileInterval`）。
- 外部依赖：`github.com/banbox/banexg`（`go.mod` 固定版本）、`github.com/shopspring/decimal`（仅作 `dnum` 的溢出回退与任意精度边界）、`modernc.org/sqlite`、`golang.org/x/sys/unix`（flock）、`golang.org/x/sys/windows`（LockFileEx）。

## 与其他模块的交互边界

- **biz/orders/**：订单管理与桥接层（`odmgr*.go`、`ts_*.go`、`intent_bridge.go`、`time_series_*_bridge.go`）通过 `SharedAccountBorrow` 与 `HubClient` 调用本包；这是策略侧的主要入口。
- **runtime/**：`shared_account.go` 管理 `SharedAccount` 的生命周期与借用，`local_exec.go` 的 `fencedSenders` 按物理账户围栏进程内 TS 路径的 SDK 写入，`runtime.go` 装配。
- **entry/**：Hub 启动（`entry/hub.go`、`entry/hub_account.go`、`entry/hub_registration.go`、`entry/hub_feed.go`）、各策略的执行装配（`engine_*.go`）、执行接管（`execution_takeover.go`）与配置（`execution_config.go`）。
- **factor/runner/**：`account_sink.go`、`live_policy.go`、`policy_run.go`、`policy_scope.go` 使用政策接受与账户 sink。
- **banexg（外部 SDK）**：只能经 `venue/banexg_adapter.go`、`banexg_*.go`、`venue/fenced_sender.go` 访问；`venue/banexg_transport.go` 规定 SDK 调用必须在 owner 上下文中同步执行。
- **orm（`DataSeries` / `SeriesOHLCV`）**：仅 `execution/sim` 在回测撮合中读取 OHLC 兼容视图；执行核心不依赖 OHLC 字段，符合 AGENTS.md 中"DataSeries.Values 为统一模型"的约束。
- **时序投影**：策略通过 `TimeSeriesProjectionPort` 获得投影，三种实现（借用者、Hub 本地、Hub RPC）语义一致（`account/time_series_projection.go`）。

## 扩展与修改指南

- **接入新交易所能力**：先在 banexg 中实现并确认 SDK 行为；在 `BanexgAdapter` 中只做能力证明与字段映射（`Capabilities`、`NativeConditionalCapabilities`），不得在本包或 biz 中写交易所分支（AGENTS.md 规约）。能力未证明时返回明确错误而非降级。
- **新增订单状态或状态迁移**：修改 `ledger/ledger_types.go`（`RealOrderState`）与 `ledger/orderfsm.go` 的转移表（并更新 `ledger/orderfsm_test.go` 的期望表），再检查 `store/repository_sql.go` 与 `store/repository_memory.go` 中按状态过滤的查询（活动订单、未决订单计数）和 `store/storage_memory.go:TerminalOrder`；两种仓库实现必须通过 `venue/repository_contract_test.go`。
- **修改持久化结构体**：除下述三类热路径载荷外 `payload` 为 JSON。durable 库中冻结订单定义（`exec_order.payload`）与 `ExchangeFill`、`OrderState` 事件（`exec_event.payload`，另有 `order_id` 列，`OrderState` 事件的 order_id 供订单生命周期查询取代 JSON 提取）使用紧凑二进制编码（`store/payload_codec.go`：首字节 `0x01` 版本、类型标签、varint/规范十进制字段，稀有结构 Option/Bond/Risk/Conditional 内嵌 JSON；内存库仍存 JSON）；给 `OrderIntent`/`Instrument`/`FillReport`/`OrderStateEvent` 加字段必须同步编解码，`payload_codec_test.go` 的反射往返测试会在漏编码时失败。读取方通过 `store.EventJSON` / `EventsAfter` 取 JSON 形式，幂等比较用 `sameEventPayload`/`sameOrderDefinition`（字节相等，旧 JSON 行按解码后规范编码比较）。`OrderState` 事件 ID 为存储字节（durable 为紧凑形式，内存库为 JSON）的 SHA-256，紧凑编码的 map 按键排序因此字节规范；`OrderAttempt` 等非逐笔成交路径的事件仍为 JSON。读取时两种形式都接受。`ledger/pending_order.go` 注释明确字段名需兼容既有检查点；新增字段应使用可选默认值，并考虑旧检查点的读取路径（`store/storage_schema.go`）。结构性变更需递增 `exec_schema` 版本并提供影子校验迁移。
- **每笔成交的 SQL 语句数**：durable 写事务的 `sqlRepo` 带一个 `txBuf`（`store/repository_sql_buf.go`）：读过的账户现金/检查点、策略行、订单行及分配 filled 留在内存（所有 setter 写穿），账户现金与检查点、事件检查点戳、策略行、订单行、账本分录、策略检查点（Book 记录）延迟到事务结束或下一条可能观察它们的语句（不在 `bufferIndependent` 名单内的语句一律先 flush）时各用一条语句写入（多行 INSERT/CASE UPDATE，占位符文本按行数缓存）。`Store.commit` 在 `COMMIT` 前 flush，先落库后发送由 `COMMIT` 决定，语义不变；回滚事务不会写出缓冲。单笔成交 22 条语句，同步骤组提交按每笔约 13 条计（`Store.StatementCount`、`TestFillRunsFewStatements` 守护预算）。两个实现的失败时点不同：对不存在事件的账本分录与非 JSON 策略检查点，durable 实现在事务内（调用处或事务结束时）使事务失败，内存实现在调用处失败。
- **读写分离**：durable `Store` 的写入走唯一的串行写连接（`Store.Transaction`，`synchronous=FULL`，先落库后发送不变）；只读查询（`Snapshot`、`Order`、`Plan`、`EventsAfter`、`OrderAttempts`、检查点分页、`Lot`/`Intent` 等）经 `Store.ReadRecord` 在 4 连接的只读池（`mode=ro` WAL 快照事务）上执行，不排在 Store 互斥锁之后，且读到的是一致的已提交快照；在 `Atomically` 内 `ReadRecord` 并入外层事务。内存库读仍在互斥锁下。
- **空间回收**（`store_space.go`，策略见 [02](02_data_storage.md) 的 `internal/sqlreclaim`）：账户库的 DSN 以 `auto_vacuum(2)`、`journal_size_limit` 打头，新建的库天生是增量 auto-vacuum；`OpenStoreWithLeaseDir` 在持有发送租约、尚无读池和在途订单时调 `reclaim.Prepare`：旧版本的库（`auto_vacuum=0`）一次性经 `VACUUM` 转换（受大小与磁盘空闲限制，原子，崩溃不留半转换文件），并排空空闲页。`PruneIdleTickPlans` 删除了行时随后 `drainSpace`；之后一个维护协程（`Store.Close` 先停止它）每 10 分钟只读检查空闲页，超过阈值才按 1 MiB 一片、每次至多 64 片回收，每片是单写连接上一次短事务，先落库后发送的写入最多等一片，且不在发送路径上。磁盘将满、文件被别的写者占用或库太大不能转换时记日志跳过，不影响账户。`Store.ReclaimSpace(ctx)` 返回本次结果（片数、释放字节、跳过原因）。空闲节拍仍写 0 字节：维护检查只读。
- **两个仓库实现（有意保留）**：`repository` 有 `sqlRepo`（durable，预编译语句 + 写缓冲）与 `memRepo`（同一记录模型，无持久化，带撤销日志与可选冷历史）两个实现。内存实现服务因子回测与 dry run 的每笔成交，单笔 fill 约为 SQLite 的 1/9~1/10（`BenchmarkStoreFill`：约 40µs/321 allocs 对约 370µs/897 allocs），SQLite 即使 `synchronous=OFF` 也只快约 9%（成本在语句执行而非 fsync），故不合并为单实现；漂移由 `store/repository_parity_test.go` 守护：一个脚本在两个实现上调用 `repository` 的每个方法（覆盖检查按接口反射，新增方法无对应步骤即失败），逐步比较结果，再比较读路径回读；`TestRepositoryDurabilityAcrossReopen` 守护 durable 一侧（失败事务与 flush 失败不留痕、提交后重开仍在）。`exec_schema` 只接受当前版本（见包级地图），没有导入表、升级链或迁移接口。
- **新增存储操作**：在 `store/repository.go` 增加类型化方法，同时在 `store/repository_sql.go`（语句与 Scan）与 `store/repository_memory.go`（内存语义）实现，并在 `store/repository_parity_test.go` 的脚本与 `venue/repository_contract_test.go` 补用例；涉及冷历史时补充 `store/storage_memory.go`/`store/storage_history.go` 的记录映射。
- **新增 Hub RPC**：在 `hub/hub_routes.go` 增加一个 `NewHubRoute(name, handler)`（独立的请求/响应类型；新入场类命令加 `WithEntryRejections`，老 Hub 可能不认识的命令加 `withUnsupported`）并登记到 `HubRouteTable()`，在 `hub/hub_rpc.go` 加类型化的 `HubClient` 方法、在 `Hub` 实现处理函数；`venue/hub_route_test.go` 的 `routeCases` 必须覆盖新路由（否则测试失败）。涉及状态变更的命令必须携带 writer epoch 与 sequence，并保证相同命令的重试幂等（参照 `hub/hub.go:RebalanceStrategy`）。
- **修改风控/组合预留**：`ledger/coordinator.go:Coordinate`（阶段：`validateCoordination` → `lotBaselines` → `otherExposure` → `projectOpenOrders` → `planTargets` → `checkStrategyBudgets` → 纯函数 `planExecutionLegs`）、`account/risk.go:ValidatePlanReservation`、`ledger/exposure.go` 三处需同步；发送前复核（`Send`）不可删除。
- **新增市场规则**：改 `rule` 的 profile 或 banexg 的元数据，不在本包按交易所/市场名称分支；`Book` 只读取 `RuleSet` 的访问器。新增结算事件需同时实现 `Book.Apply` 分支、`eventPrint` 幂等指纹、日志项，并决定 `Store.ApplyBookEvent` 是支持还是显式拒绝。
- **修改撮合语义**：回测专用逻辑在 `sim/ohlc_profile.go`（价格路径）与 `sim/backtest_rules.go`（资金费、空洞/退市定价），实盘/模拟可见报价逻辑在 `ledger/intent.go:Evaluate`、`venue/paper.go`；不要让 OHLC 未来区间进入可见报价路径（`sim/ohlc_profile.go` 注释）。
- **必须遵守的约束**：
  - 网络写入只能经 `OwnerExecutor`，且必须在持久化 `Sending` 之后；不得在存储事务内做网络 IO。
  - 不确定结果一律写 `Unknown`/`CancelPending` 并保持冻结，不得以"未找到"推断拒单（除非适配器证明 `AuthoritativeNotFound`）。
  - 增量与累计成交报告不可在同一订单内混用。
  - 不得为绕过恢复而直接修改 SQLite 订单状态（见 `RECOVERY.md`）。
  - 每个写路径都要能在崩溃重放后幂等。
- **测试**：跨层场景测试集中在 `execution/venue/*_test.go`（如 `venue/hub_test.go`、`venue/account_service_reports_test.go`、适配器相关用例），其余各包带自己的单元测试。修改后至少运行 `go test ./execution/...`，涉及 Hub/报告的改动建议加 `-race`。

## 已知限制与设计取舍

- **测试网（`env: test`）**：实盘/模拟盘路径只接受空、`prod`、`dry_run`（`config.ValidateLiveEnv`，`config/run_plan.go`；`entry/runtime_entry.go:rejectUnsupportedLiveEnv`、`entry/run_plan.go`、`entry/engine_ts.go` 共用 `UnsupportedLiveEnvMessage`）。配置层仍认 `env: test`：`AccountConfig.Secret(venue, env)` 选 `accounts.<name>.test`（`config/markets.go`），场所会话选项带 `OptEnv`（`exg/market/market.go`）；Hub 账户注册、纸面与实盘适配没有测试网接线，无排期。
- **混合回放的单市场限制**：`planMixedReplay`（`entry/engine_mixed_replay.go`）经 `Markets.Sole("mixed factor backtest")` 取唯一市场，其 `PaperExchange()` 是共享执行组合与 `rp.exchange`（品种单位、`Info()`、`GetMarket`）的唯一场所；多于一个市场返回 `errs.CodeNotSupport` 并提示只配置要回放的市场。跨场所需要每个账户各自的场所与结算域，目前没有排期。
- 实盘提交的限制：速率保护的发送窗口计数与发送协程的退避只在内存，重启复位（熔断状态本身已落盘，见“熔断持久化”）；对真实券商/场所的限流、拒绝码映射与双向持仓下单只用离线假场所验证。

- **多资产账本的未实现项（均以 `*UnsupportedError` 或文档明示）**：实物交割（`EventExpiry` 对 `Delivery=physical` 的合约报错并保留持仓）；融券成本未建模。场所现金对账只核对结算域币种（`VenueSnapshot.Cash` 是单一金额），其他币种的现金以 `Book` 为准；`BanexgAdapter` 仍拒绝非结算域币种结算的品种。双向持仓下账户保证金与敞口的风险计算仍按净仓；owner 自己的订单不会主动建立两侧同时持仓。拆股/配股时带活动订单的品种被拒绝而不是自动重述订单。

- **owner 每个 lot 只有一个止盈**：多级止盈由机器人侧 `biz/orders/ts_order_ladder.go` 用 `set_protections` 编排；OCO 的同 tick 互斥与「已有成交则撤销兄弟」由 owner 执行（`account/pending_oco.go`），机器人仍在观察到成交后补发 `cancel_entry`（见 `05_biz_orders_live.md`）。`set_protections` 替换完整保护集，并清空该 lot 的保护运行状态（`Order.Protections`、`ProtectionLevels`、`ProtectionDone`，含追踪止损锚点）、撤销该 lot 的原生保护单。
- **账户行情要求本机时钟与交易所基本同步**：`venue/market_stream.go:observedBookMS` 拒绝时间戳比本机接收时间晚超过 `accountClockSkewMS`（1 秒）或早于 `QuoteTTL` 的盘口；晚于接收时间但在容差内的盘口按接收时间观测（`AtMS = ReceivedMS`）。该判定适用于所有账户报价读取：行情流（`accountBookQuote`）、`BanexgAdapter.Observe`（内嵌 Bridge/因子报价）与默认限价盘口（`venue/banexg_limit_price.go`）；本机时钟慢于交易所几百毫秒不会使上述读取失败。本机时钟比交易所慢 1 秒以上时，Hub 账户注册会以 `invalid or stale account depth timestamp` 失败（Hub 日志可见）；执行路径使用原始系统时钟，不做 NTP 偏移修正，部署主机必须保持时钟同步。

- **亏损熔断在两处执行**：owner 度量并持久化暂停状态，并把它作为开仓闸门的原因（`loss_stop`/`maintenance_margin`）：暂停期间到达的新入场命令以 `entries_closed` 拒绝，owner 准备的每个计划（含因子目标仓位）被收敛为只减仓（见「开仓闸门」）。`biz` 的时序管理器另在冻结命令之前同步该状态并在机器人侧准入时拒绝（`biz/orders/ts_loss_stop.go`），使暂停期内的入场不进入 journal；仍然到达 owner 的入场被拒后由机器人丢弃（`entries_closed` 属封闭码），不阻塞其后的冻结命令。
- 亏损熔断按权益变化度量，外部出入金会被计为权益变化（出入金本身已使账户风险冻结，需显式对账）。

- **时序回测不运行在本包的账户路径上**。实测（内存账本 + `PaperAdapter`，单个持仓）每根 bar 约 0.77 ms、1.15 万次分配；`orders.SimBroker` + `AccountLedger` 的基准为每个 bar 事件约 8 µs（含 4 个策略、约 25 个持仓）。差距约两个数量级，来自每根 bar 的事务化检查点与 decimal 快照，不是可调优项。因此回测保留浮点引擎，两者只共享 `sim/ohlc_profile.go` 与 `sim/backtest_rules.go` 的规则函数。

- **owner 拒绝分类**（`ledger/hub_rejection.go`、`account/hub_rejection.go`、`hub/hub_rpc.go`）：`PrepareRebalance` 在单个本地事务内准备计划时返回的拒绝没有留下回执、修订、计划或挂单定义，机器人不可原样重发。封闭码（`account/hub_rejection.go` 的 `HubRejectCodes`）为 `entries_closed`（账户开仓闸门关闭，见「开仓闸门」）、`order_halted`（下单速率熔断）、`limit_off_tick`（贡献者限价不在 tick 上）、`risk_limit`（超出策略/账户总敞口、NAV 或保证金预算，状态相关）、`spot_short`（不可做空的品种出现空头目标）、`self_cross`（同计划同策略相反意图，两侧都是退出的除外，那种情形内部互抵）、`admission_limit`（账户准入策略拒绝新入场）、`account_not_ready`（新入场到达时账户未对账，如瞬时故障或冻结期间；只拒 `create`，其余命令仍为硬错误）、`stale_entry`（时序 `create` 的信号时间 `Metadata.CreatedMS` 早于 max(2×周期, 2 分钟)，`ws` 或无法解析的周期取 2 分钟；已接受的命令重放仍幂等，只拒首次准入）；`RejectedError.Scope`（策略、lot、品种、意图类型）只供 owner 内部归因，从不序列化。服务端按 `HubRejectionCode` 选择回传码：`ErrVenueMinimum`（`VenueMinimumError` 带品种，`errors.Is` 仍成立）对任意路径回传 `venue_minimum`；封闭码只对 `pending-command` 路由的 `PendingCreate`（`WithEntryRejections`）回传，因为退出、改单、保护变更被拒可能来自同一联合计划里的另一个 lot，丢弃它会让持仓无人管理，这些仍走 409 与固定文本（`hub operation failed; ...`）。回传形式为 `HubFault.Rejected`（固定码，不含错误文本），`HubClient` 还原为 `ErrVenueMinimum` 或 `*RejectedError`（`errors.Is` 按码相等）；未知码还原为固定文本的通用错误；服务端对这些被拒仍调用 `SetErrorObserver` 的观察者。**下单规则拒绝**（`*OrderRejection`：`below_lot`、`below_min_qty`、`below_min_notional`、`limit_up`/`limit_down`、`not_sellable`/`exceeds_sellable`（T+N）、`no_short`、`suspended`、`close_only`、`bad_input`，以及账本码 `insufficient_funds`、`session_closed`、`unknown_instrument`、`position_closed`、`expired`、`price_off_tick`）与 owner 拒绝走同一通道：`RejectionCode` 识别二者，RPC 回传其固定码，`HubClient` 还原为 `*RejectedError{Code}` 且可 `errors.As` 为 `*OrderRejection`（品种不经 RPC）；owner 自主节拍中 `IsolatedCode` 按品种隔离被拒入场，账户不冻结。机器人对这些码的处理见 `05_biz_orders_live.md`。
- **准入期 tick 校验**（`account/pending_command.go:checkOrderPriceTick`、`account/time_series_command.go`）：`PendingCreate`（入场限价 `Conditions.Limit` 与各保护的 `Limit`）、其余 `PendingCommand`（`Limit`、`Exit.Conditions.Limit`、`Protections[].Limit`，先于任何撤单或写入）与 `ApplyTimeSeriesExit` 的 `Conditions.Limit` 在准入时检查，非 tick 整数倍返回 `limit_off_tick`；否则它只会在自主 tick 中反复失败并冻结账户。只检查可能成为真实或场所订单价格的订单价；触发价、止损/止盈触发位、追踪激活价只与行情比较，不要求在 tick 上。原生条件单放置时若触发价或限价不在 tick 上，不放原生单，回退本地保护并记原因 `conditional_price_off_tick`（`account/pending_native.go`）。
- Hub 私有 socket 是 Unix domain socket，路径受操作系统长度限制（macOS 约 104 字节，Linux 约 108 字节）；`ListenHubUnix` 要求绝对路径、父目录不得对组/其他用户可写，且不会删除已存在的路径。`HubServer.Close` 在关闭 Hub 后删除自己创建的 socket。数据目录较深时用 `--execution-socket` / `execution.hub_socket` 指向短路径。
- **写者顺序拒绝**：owner 以固定码 `stale_strategy_writer` 回传 `ErrStaleStrategyWriter`，Unix socket 与进程内端口均还原为同一错误。已接受的开仓或平仓命令仍可按原身份重放，回执检查先于写者顺序校验。
- Hub RPC 默认 30s 超时，多腿计划按腿串行提交，腿数较多时可能超过超时。
- Hub 投影、回调为 at-least-once 语义，消费方需幂等；journal 重建时需关注事件去重。
- `Reconcile` 不得冻结本地持有的 `CancelPending` 订单。
- **私有成交报告早于提交回执**（`venue/banexg_adapter.go:storedIdentity`）：报告带有我方 client ID 与回执尚未记录的交易所订单 ID（市价单瞬时成交）时归属于该订单，仅作唤醒、权威状态由恢复查询；已记录的两个不同交易所 ID 仍冲突。

### 远程 Hub 结算事件

- **发射器位置**：留在有日历、K 线、结算价与除权库的策略/数据进程，仍是同一个 `SettleHost`（与内嵌账户同一逻辑、同一事件 ID、同一顺序），远程只增加传输：`RemoteSettle.Apply` 把每个 `BookEvent` 经 `/v1/settle-event` 交给 Hub 账户（dry_run 另有 `/v1/settle-market`：`RemoteSettle.MarketSink()` 把纸面成交守卫用的价格带/状态/时段交给 Hub 的模拟场，同一协议版本、旧 Hub 返回 `ErrSettleUnsupported` 时只告警），`/v1/settle-state` 读账本持久化的结算状态（最后换日、未付应收）供 `SetSource` 续接，`/v1/settle-status` 读送达记录。理由：Hub 没有日历/行情/除权库，复制一份会产生第二条数据通路；事件是 (账本状态, 数据) 的纯函数，任何进程算出的事件相同。`BookEvent` 原样携带，新增事件类型无需改协议。
- **幂等与多发送者**：事件 ID 由发射器确定（品种+类型+交易日/时间，账户即 Hub 账户），落在 `Store` 事件表（SQLite 与内存），不含发送者；`Store.ApplyBookEvent` 重复即空操作，同 ID 内容不同给 `event_reused` 码，不适用给 `not_applicable` 码（`SettleOutcome.Err()` 还原为宿主原有的分类，行为与内嵌一致）。多个机器人各跑一个宿主，每个事件只应用一次；`SettleStatus.Duplicates` 计数、`Senders` 记录诊断用发送者。
- **顺序**：Hub 在账户串行段内按到达顺序应用；单个宿主逐条同步发送且按时间排序，账本拒绝倒退的 `RollDay`。成交与日切同在串行段：晚于日切才上报的成交记入新交易日（T+N 锁从上报算起，只会晚解锁，不会早解锁）。
- **补发与有界**：宿主恢复时从 Hub 读 `SettleState`，错过的交易日逐日补发、未付应收按 `PayAtMS` 补排（无付款日的旧应收先由 `resolvePayTime` 解析：股息按除权日到除权库取付款日，票息仅当债券票息表列有该日期；解析不了的不入账、不按猜测日期支付，以 `SettleWarning{Code: receivable_no_pay_time}` 记入 `SettleHealth.Warnings`，状态接口 `settlement.warnings` 与 WARN 日志可见；除权库读取失败则暂停结算 tick）、除权库补载；每次 tick 最多 2000 条（`SettleTickBudget`），余量留到下一次 tick（`SettleHealth.Backlog`）。
- **版本与鉴权**：消息带 `Version`（`SettleProtocolVersion=1`）；版本不符 Hub 回固定码 `settle_protocol`，客户端得到 `*SettleProtocolError`（含双方版本，`errors.Is(ErrSettleProtocol)`）；旧 Hub 对未知路径/字段回 404/400，客户端得到 `ErrSettleUnsupported`；机器人启动时 `Probe`，二者都是启动错误，不静默跳过。鉴权沿用 Hub 的同用户私有 socket。
- **降级可见**：送达失败的事件保持待发并重试（1s 起退避到 30s，单次 10s 超时，退避期间快速失败，不阻塞 bar 循环）；宿主 `Health()` 为 `Degraded`（事件 ID/类型/次数/起始时间/原因，`Err()` 为 `*SettleDeliveryError`），首次失败写 error 日志，机器人侧经 `orders.BoundSettleHealth` 暴露；Hub 侧账本拒绝的事件进入 `SettleStatus.Failing` 且 `Degraded`，随 `dashboard-status` 的 `Settle` 字段给出，同一事件应用成功后清除。
- **墙钟兜底**：Hub 进程自带的宿主（`entry/hub_account.go`，只跟踪全天候品种）经同一 `ApplySettle` 路径，发送者名 `hub-clock`，落后墙钟 15 分钟（`SettleHost.SetLag`），让有 K 线的机器人先发（日盯市需要结算价）；带交易日历的品种 Hub 不跟踪，无启动告警。
- **限制**：Hub 侧失败记录只在内存；实盘没有资金费数据源接入 `SettleHost.ObserveFunding`（方法与传输已具备）；晚报成交不按执行日回溯锁定。

### 换月旧腿拒绝分类与实盘预检（`account/submit_policy.go`、`ledger/live_precheck.go`）

- `RollCloseRetryable(code)` 把旧腿平仓的拒绝码分两类：可重试（涨跌停 `limit_down/limit_up`、`suspended`、`out_of_session`、通用场所拒绝 `venue_refused`、限流/超时/未成交 `unfilled`、发送失败等暂时性原因）在下一根交易时段 bar 重试，新的命令 ID（`-r<n>`）；不可重试（`venue_reduce_only`、权限/品种不可交易等）立即失败并给出类型化事件。分类表在 `account/submit_policy.go` 的同名注释中，新增拒绝码须同时归类。
- `Instrument.PreCheck(side, opening, LiveQuote, calendar, atMS)` 在有规则集时复用 `GuardFill`（涨跌停、停牌、时段、方向），无规则集时按默认语义；返回 `FillVerdict` 与原因码。`MarketableLimit` 给出对齐最小变动价位、夹在涨跌停带内的可成交限价，带宽未知则不夹。
- 使用方：`biz/rolls/roll_live.go` 的 `LiveRoll`（换月旧腿与新腿）；回测不用（撮合本身带规则）。


### 纸面交易与回测能力矩阵（A 股、港股、期货、加密货币）

“纸面”指 `env: dry_run`：Hub 账户 + `PaperAdapter`（`execution/venue/paper*.go`），策略侧订单管理器 `TSOrderMgr`；“回测”指 `SimBroker` + `AccountLedger`。二者都经 `ledger.Book` 记账、都用同一套规则集（`market/rule/resolver.go` 合并 profile → 类别/产品 → 场所事实 → 品种 → 补丁）。以下每格都由代码核对；未能证明的写 `UNVERIFIED`。括号内给出依据所在的文件（不带行号）；`*.yml` 指 `market/rule/profile/profiles/` 下的内嵌规则 profile，“banexg 的 …”指外部模块 `github.com/banbox/banexg` 内的路径。用户版见 `bandoc/zh-CN/guide/paper_matrix.md`。

**可用性**（逐市场）：

| 市场 | 受管模拟盘（开发端部署预览） | `dry_run` 账户（`bot trade`） | 前提与限制 |
|---|---|---|---|
| A 股 | 配置满足“唯一市场、有市场类型与下单场所”即通过选择（`SoleMarket`，`web/workspace/deploy/market.go`），否则得到 `research and deployment market must match`（`web/workspace/deploy/paper.go`）；有无下单场所由部署预检决定 | 需要实现 `OrderTrader` 的下单场所（配置校验 `config/markets.go`，市场运行时 `exg/market/market.go`）；banexg 中仅 tiger 列有 A 股（互联互通）交易，该券商下单端到端 `UNVERIFIED`；纸面账户一侧由 `TestPaperAShareEndToEndGuards`（`execution/venue/paper_ashare_e2e_test.go`，模拟场所，覆盖竞价/午休/停牌/涨跌停守卫、手数、T+1、费用、账本，SQLite 与内存两种账本）核实，登记在 `cn_stock.yml` 的 `evidence.paper`；仅 tushare 的市场只能研究与回测（`entry/account_venue.go`） | 不放宽 `OrderTrader` 检查：它不是单纯的检查——Hub 的纸面报价流开在下单场所会话上（`StartBanexgMarketStream`，`entry/hub_account.go`），tushare 只有轮询 K 线、没有盘口（banexg 的 `exchanges/tushare/biz_ticker.go`），放宽后纸面没有可成交的报价；要支持 tushare 数据的 A 股模拟盘，需要“纸面报价取自数据场所/收盘价”的新设计 |
| 港股 | 同 A 股的选择规则（须有可下单场所） | 可：longbridge 或 tiger；没有代码路径拒绝；手数须由场所给出（`market/rule/profile/profiles/hk_stock.yml`） | 纸面成交按下单场所实时盘口撮合（`execution/venue/market_stream.go`） |
| 国内/美国期货 | 市场须写明 `type`（读配置值而非场所默认，省略即拒绝）并有下单场所（tqsdk / tradovate） | 可 | 日盯市需要带 K 线的机器人进程发事件（`biz/orders/ts_settle.go`），Hub 自带宿主只覆盖全天候品种（`entry/hub_account.go`）；tqsdk 在 banexg 中标注未经实盘验证 |
| 加密现货 | 可选择（不要求 `type: linear`），能否运行由预检决定；未经端到端验证（`UNVERIFIED`） | 可 | |
| 加密永续（linear） | 可：已端到端验证的受管形态；另需 `env: dry_run`、仅 `time-series` 引擎、恰一个账户、无凭据的纸面账户（`entry/ui_deploy.go`、`web/workspace/deploy/paper.go`） | 可：`funding_policy` 为 `venue-rate`（默认，真实资金费）或 `explicit-zero`（见“资金费、换月、到期”） | 杠杆与保证金率声明必填（`entry/hub_account.go`） |

全局约束：`env` 只接受 `prod`/`dry_run`，`test` 被拒（`config/run_plan.go`、`entry/hub_account.go`）；`dry_run` 只走 Hub（`entry/engine_ts.go`）；一个账户只能绑定一个下单场所会话（`entry/account_venue.go`）；`CrossVenuePaper` 是仅现货的研究 API，未接入 `entry`/`config`（`execution/venue/CROSSVENUE.md`）。

**订单类型**（所有市场相同，不按市场拒绝）：

| 类型 | 纸面 | 回测 |
|---|---|---|
| 市价 / 限价 | 支持；被 `GuardFill` 推迟的市价单直接拒绝（`execution/venue/paper.go`），限价单挂单待后续报价（`execution/venue/paper.go`） | 支持；被推迟的订单保持挂单（`biz/orders/odmgr_local.go`） |
| 只做 maker（`limit_maker`） | 穿越盘口的限价被拒（`execution/venue/paper.go`） | 按限价处理（`execution/sim/ohlc_profile.go`） |
| 入场 Stop / Stop-Limit | 支持，锁存触发（`execution/ledger/intent.go`） | 支持（`execution/sim/ohlc_profile.go`） |
| 止损/止盈、追踪止损 | 软件保护，非场所原生（`execution/ledger/protection.go`；追踪 `execution/ledger/intent.go`） | 支持（`biz/orders/odmgr.go`） |
| OCO | 支持，由账户 owner 执行（`execution/account/pending_oco.go`） | 支持（`biz/orders/odmgr_local.go`） |
| 有效期 TIF | 无该字段，仅 `StopBars`/`ExpiresAtMS`（`execution/ledger/ledger_types.go`） | 无，`StopBars`（`biz/orders/odmgr.go`） |
| 场所原生条件单 | 模拟场不实现 `NativeConditionalAdapter`（`execution/ledger/conditional.go`） | 不建模 |

`ExitReq` 没有 Stop 字段，止损出场只能经入场的 `StopLoss`（`strat/types.go`）。

**做空**（拒绝码 `no_short`，`strat/base.go`）：A 股、港股、加密现货不可（`cn_stock.yml`、`hk_stock.yml`、`crypto.yml`；Hub 准入 `execution/ledger/coordinator.go`、`execution/store/book_store.go`；回测 `market/rule/ruleset.go`、`biz/orders/odmgr.go`）；国内/美国期货、加密永续可（`cn_future.yml`、`us_future.yml`、`crypto.yml`）。净持仓市场的纸面成交带 `Venue=true`，跳过场所内的做空与锁定检查，准入是唯一闸门（`execution/venue/paper_book.go`、`execution/ledger/book.go`）。

**T+N、交收、平今**：

| 市场 | 纸面 | 回测 |
|---|---|---|
| A 股 | 可卖锁定 1 天、资金 T+1 可取且当日可再买（`cn_stock.yml`）；`not_sellable`/`exceeds_sellable` 由 Hub 准入拒绝（`execution/store/book_store.go`）；场所自身不查锁定（`execution/ledger/book.go`）；`PaperAdapter` 无逐笔资金闸（`execution/venue/paper_book.go`），资金约束来自账户声明的资本、`margin_rate`、`max_virtual_gross`（`execution/ledger/coordinator.go`） | 开仓加锁定批次（`execution/ledger/book.go`），`Sellable = Total - Locked - Frozen`（`execution/ledger/book_types.go`），日切老化锁定与未交收现金（`execution/ledger/book_events.go`），入场按购买力并计复用（`biz/account/ledger.go`） |
| 港股 | 锁定 0，资金 T+2、当日可再买（`hk_stock.yml`），机制同上 | 同上 |
| 国内期货 | 锁定 0，双向持仓，平仓方式默认 `close`，上期所/能源中心由场所报告 `close_today`（`cn_future.yml`；banexg 的 `github.com/banbox/banexg/exchange_rules.go`）；按标志撮合并在桶不足时拒绝（`execution/venue/paper.go`）；逐日盯市（`cn_future.yml`） | `rule.SplitClose`（`market/rule/ruleset.go`、`execution/ledger/book_view.go`、`execution/ledger/book.go`）；平仓方式为 `close` 时平今费被低估（`market/rule/ruleset.go`） |
| 美国期货 | 锁定 0、净持仓、无平今（`us_future.yml`），逐日盯市 | 同 |
| 加密 | 锁定 0、资金 T+0（`crypto.yml`） | 同 |

**手数、最小变动价位、最小量**：

| 市场 | 纸面 | 回测 |
|---|---|---|
| A 股 | 手 100、步长 1、零股须一次清仓、tick 0.01（ETF 0.001、债券手 10）（`cn_stock.yml`），场所覆盖：主板 100/100、科创板 200/1、北交所 100/1（banexg 的 `github.com/banbox/banexg/exchange_rules.go`）；Hub 下单量只向下取整到 1 股步长，准入再把偏离手数的数量拒为 `below_lot`（`biz/orders/intent_bridge.go`、`execution/store/book_store.go`） | `RoundQty` 向下取整到手数网格；减仓仅在卖出全部可卖量时可含零股（`market/rule/ruleset.go`、`execution/ledger/book_view.go`）；成交价取分档 tick（`biz/orders/odmgr_ledger.go`） |
| 港股 | 手数必须来自场所，缺失时网格为 1 股（`hk_stock.yml`、`exg/rulemap/rulespec.go`）；纸面价格与限价按最细档 tick 取整/校验（`execution/ledger/instrument.go`、`execution/venue/paper.go`、`execution/account/pending_command.go`） | 分档 tick `RoundPrice`（`market/rule/ruleset.go`） |
| 国内/美国期货 | 手 1、步长 1、最小 1、不含零股（`cn_future.yml`、`us_future.yml`）；tick 与乘数来自场所，缺 tick 时构造品种失败（`execution/ledger/instrument.go`） | 同规则 |
| 加密 | 步长、tick、`min_qty`、`min_notional` 来自场所精度与限制（`exg/rulemap/rulespec.go`） | 同，另在开仓时 `CheckNotional`（`market/rule/ruleset.go`）；历史 bar 时点的规则按 `bt_rules_before_first`（`config/types.go`） |

**涨跌停**：A 股 profile 为 `price_limit: lock`（`cn_stock.yml`）。带区间来自 `ledger.BarBand(inst, values)`（`execution/ledger/market_guard.go`，回测与纸面共用）：bar 行的 `limit_up/limit_down` 列优先（`orm/bar_family.go`，逐侧）；缺失的一侧在规则集声明了百分比（`Spec.LimitUpPct/LimitDownPct`，场所给出：banexg 的 `github.com/banbox/banexg/exchange_rules.go` 的 A 股板块规则与 china 期货适配器 `exchanges/china` 的 `LimitChgPct`）且行带参考价（期货 `pre_settle`，股票 `pre_close`）时，按 `RuleSet.PriceBand(ref)` 推导 `ref×(1±pct)`，每侧四舍五入到最近 tick；无百分比或无参考价则该侧未知（0）——这是数据缺口，不虚构数值（美国期货没有百分比数据，CME 动态限价未建模）。封板时买在涨停/卖在跌停及越界价都不成交（`market/rule/ruleset.go`）。回测在 `MatchPendingGuarded` 中执行并推迟成交（`execution/sim/guard.go`、`biz/orders/odmgr_local.go`）。纸面同一个 `Instrument.GuardFill`：`PaperAdapter` 的守卫（`execution/venue/paper.go`）读 `SetMarketState` 写入的状态，状态由策略侧结算宿主 `SettleHost.ObserveBar` 在每根已收盘 bar 经 `paperMarketSink` 送入（内嵌账户直接调用，Hub 端口走路由 `settle-market`，见“账本时间事件”），Hub 自带宿主没有 K 线馈送；`TestPaperAndBacktestAgreeOnMarketGuards`、`TestBacktestPaperPriceBandParity`（`execution/sim/paper_parity_test.go`）用同一 bar 行与订单断言两种模式同成交/同不成交。差异：被推迟的市价单在纸面直接被拒、在回测保持挂单（限价单两边都保持挂单）。港股、加密 `none`（`hk_stock.yml`、`crypto.yml`）；期货 profile 为 `lock`（`cn_future.yml`、`us_future.yml`），期货 K 线族没有限价列，带区间只来自“百分比 + `pre_settle`”推导。

**交易时段与日历**：

| 市场 | 纸面 | 回测 |
|---|---|---|
| A 股 | tushare 日历只含 09:30–11:30、13:00–15:00，无集合竞价与半日市（banexg 的 `exchanges/tushare/biz_equity.go`）；时段/竞价由纸面成交的 `GuardFill` 守卫（状态由策略侧宿主按 bar 结束时刻的日历时段送入，见“涨跌停”），换月预检也读取日历（`biz/rolls/roll_live.go`） | 非连续时段或竞价时成交推迟（`execution/ledger/market_guard.go`、`biz/orders/odmgr_local.go`、`biz/orders/odmgr_ledger.go`）；止损同守卫（`biz/orders/odmgr_local.go`） |
| 港股 | 备用时段 09:30–12:00、13:00–16:00（banexg 的 `github.com/banbox/banexg/mic.go`），longbridge 提供节假日与半日（`exchanges/longbridge/biz_ticker.go`）；是否列竞价 `UNVERIFIED` | 同 A 股的守卫 |
| 国内期货 | 夜盘归属其结算的交易日（banexg 的 `exchanges/tqsdk/calendar.go`、`market/calendar/calendar.go`、`execution/ledger/settle_emitter.go`）  | 同 A 股的守卫；夜盘算成 bar 时段（`market/calendar/calendar.go`） |
| 美国期货 | profile 仅 `continuous`（`us_future.yml`）；CME 时段来源 `UNVERIFIED`（banexg 的 `github.com/banbox/banexg/mic.go` 无期货交易所），无时段时日历 id 为交易所（`exg/calendarsync/calendar.go`）  | 日历范围不足时 `Ensure` 报错（`orm/calendars.go`） |
| 加密 | 7×24（`exg/calendarsync/calendar.go`），无时段状态 | `sessionState` 对 7×24 日历无状态（`biz/orders/odmgr_ledger.go`） |

通用：时段外的行情行不会被丢弃，`Grid.Slot` 把它并入收盘/下一根 bar（`market/calendar/grid.go`），节假日不记为缺口（`biz/orders/bar_gap.go`）。`CheckOrder` 的 `session_closed` 只在 `OrderRequest.Session` 非空时触发，生产路径没有调用方设置它（`execution/ledger/book_view.go`、`biz/account/ledger.go`）。交易日切换用同一个 `SettleEmitter`（`execution/ledger/settle_emitter.go`）：回测在 `advanceLedger`（`biz/orders/odmgr_ledger.go`），纸面由 bar 驱动的 `observeLedgerBar`（`biz/orders/ts_settle.go`），Hub 墙钟宿主落后 15 分钟且只覆盖全天候品种（`entry/ledger_host.go`）。

**费用**（纸面与回测同一 `market/rule/fee.go`；纸面规则品种走 `bookFillLocked`→`Book.ruleFee`，`execution/venue/paper.go`、`execution/venue/paper_book.go`、`execution/ledger/book.go`；回测 `biz/account/ledger.go`）：A 股佣金 0.025%、最低 5 元，卖出印花税 0.1%（2023-08-28 起 0.05%），过户费 0.002%（2022-04-29 起 0.001%），ETF 免印花税/过户费，债券 0.005% 无最低（`cn_stock.yml`）；港股佣金 0.03%、最低 3 港元，双边印花税（上取整）、交易费、证监会与会财局征费、结算费（`hk_stock.yml`）；国内期货佣金 0.01%，`IF/IH/IC/IM` 0.0023%、平今 0.023%，`rb` 0.01%（`cn_future.yml`，平今费仅当出场标志为 `CloseToday` 且有平今费率时使用，`market/rule/fee.go`）；美国期货每张佣金 0.85 + 交易所费 1.38 + NFA 0.02（2026-07-01 起 0.01），微型股指 0.25 + 0.35（`us_future.yml`）；加密现货 0.1%、永续吃单 0.05%/挂单 0.02%（`crypto.yml`）。每单最低费用按订单只收一次（`FeeState`，`market/rule/fee.go`、`execution/ledger/book.go`、`execution/venue/paper.go`）。回测按 bar 时间取带生效日期的费率；纸面按成交的墙钟时间。`venues.<id>.fees` 只替换 `rate_from: spec` 的佣金组件，且仅在场所担保费率时生效（`market/rule/fee.go`）；加密适配器读取它（banexg 的 `exchanges/binance/biz.go`），A 股/港股/期货适配器不读，键被接受但无效，改用 `markets.<标签>.rules`。`dry_run` 纯时序账户的平费率 `venues.<id>.fees.<type>.taker` 只用于未绑定规则的简单品种（`entry/hub_robot_config.go`）。

**保证金与强平**：

| 市场 | 纸面 | 回测 |
|---|---|---|
| A 股、港股、加密现货 | 现金账户（`cn_stock.yml`、`hk_stock.yml`、`crypto.yml`） | 同；现金品种不强平（`biz/account/ledger.go`） |
| 国内期货 | 固定保证金率 12%、逐日盯市（`cn_future.yml`）；`margin.maint_is_init: true`：未声明维持保证金时维持＝初始（交易所只有一档保证金，权益低于占用保证金即强平）；`LossStopStatus` 对模拟账户同时做 `LiquidationDue` 检查（`execution/account/maintenance.go`，权益取中间价估值，维持保证金取各持仓 `Rules.MaintMargin` 之和），触发时写入 10 分钟的开仓暂停（持续触发则顺延，状态写入至多约 5 分钟一次，原因 `maintenance_margin`，首次 ERROR 日志），不平仓；缺报价或结算币不一致时不作判定 | 同规则；强平判定 `LiquidationDue` 需维持保证金为正（`execution/ledger/book_view.go`、`market/rule/ruleset.go` `MaintMargin`），期货有（`maint_is_init`），回测终止于 `ErrLiquidation`（`opt/backtest.go`） |
| 美国期货 | 10%（`us_future.yml`）；维持保证金低于初始且按品种而异，profile 不虚构数值：仅取场所事实 `MarginSpec.MaintLong/MaintShort`（banexg 中 tiger、alpaca 提供，tradovate 与 china 适配器不提供）；无数据即无维持要求，**数据缺口** | 同左；无维持要求时仅 NAV≤0 终止回测 |
| 加密永续 | `mode: leverage`，默认 1×、最大 20×、维持 0.5%（`crypto.yml`）；杠杆按账户固定、注册时设置（`entry/hub_robot_config.go`） | 全仓默认；权益低于维持保证金即爆仓并终止（`biz/orders/odmgr_ledger.go`），`charge_on_bomb` 重置钱包继续（`opt/backtest.go`），逐仓支持（`biz/orders/odmgr_ledger.go`） |

纸面的统一约束：准入用账户声明的 `margin_rate`、`max_account_margin`、`max_virtual_gross`，不用 profile 的保证金率（`execution/ledger/coordinator.go`、`execution/account/risk.go`；`entry/hub_account.go` 要求必填）；`charge_on_bomb` 告警后忽略（`entry/execution_robot.go`）；纸面没有强平成交：模拟账户由亏损熔断路径做维持保证金检查（见上“国内期货”行与亏损熔断一节），触发时只暂停开仓，不平仓；非 prod 拒绝逐仓（`entry/hub_robot_config.go`）；prod 注册拒绝对冲持仓（`execution/venue/banexg_adapter.go`），纸面本身支持开平标志桶（`execution/venue/paper.go`、`execution/venue/paper_book.go`）。

**资金费、换月、到期**：

| 市场 | 纸面 | 回测 |
|---|---|---|
| A 股、港股 | 无资金费/换月；退市按最后收盘价现金了结（`biz/orders/ts_settle.go`、`execution/ledger/settle_emitter.go`） | 目录 `DelistMs` 与数据空洞清扫（`biz/account/ledger.go`、`biz/orders/bar_gap.go`） |
| 国内/美国期货 | 逐日盯市取 bar 的 `settle` 列，缺失回退收盘价（`execution/ledger/settle_emitter.go`）；到期按结算价了结，实物交割为 `Unsupported`（`execution/ledger/settle_emitter.go`、`execution/ledger/book_events.go`）；换月复用 `RollPositions`，实盘/纸面旧腿先预检时段与涨跌停（`biz/rolls/roll_live.go`），至多重试 `close_retry_bars` 根（默认 5，`config/roll.go`），失败保留旧仓并发 `EvtRollClose`；到期保护默认提前 1 个交易日（`biz/trader/trader.go`） | 同发射器与盯市；换月旧腿重试用尽则按旧合约最后价强平（`biz/orders/roll_close.go`）；到期保护同样运行（`biz/trader/trader.go`） |
| 加密永续 | 取场所真实资金费率（`funding_policy: venue-rate`，dry_run 默认；`explicit-zero` 为显式的零资金费选择）：Hub 的 `paperFundingFeed`（`entry/hub_paper_funding.go`，仅 dry_run）每 60 秒经 banexg `FundingFetcher` 读 `FetchFundingRateHistory`（已结算费率）与 `FetchFundingRate.MarkPrice`（缺失回退纸面报价中间价），每笔新结算生成与回测相同的 `ledger.BookEvent`（id `ledger.FundingEventID`＝`fund:<品种>:<毫秒>`、`EventFunding`、Rate、Price＝标记价），经 `SharedAccountBorrow.ApplyBookEvent` 同时记入模拟场与账本（`Book.applyFunding`，回测同一实现；事件 id 保证幂等）。游标从 Hub 启动时刻起，停机期间错过的结算不补记（当时持仓未知），按观察到结算时持有的仓位计费，滞后至多一个轮询周期；场所没有资金费率能力时回退为零并记一条 WARN（账户、场所、策略），写 `explicit-zero` 则只记一条 INFO。因子引擎在 dry_run Hub 上仍须 `explicit-zero`（`config/run_plan.go`）。`ApplyPaperFunding` 仍只被因子 sink 使用 | 真实 `funding_rate` 序列，缺失时才用 `bt_funding_apr` 近似（`biz/orders/odmgr.go`、`biz/orders/odmgr_ledger.go`） |
| 加密交割 | 到期/退市经 `Track`（`execution/ledger/settle_emitter.go`），无资金费与日盯市 | 同 |
| 外汇隔夜掉期 | `forex` profile 声明了掉期（`forex.yml`），但 `SetSwap` 没有生产调用方（`execution/ledger/settle_emitter.go`），两种模式都不计掉期 | 同 |

**公司行为**（分红、拆股、配股；A 股、港股适用，期货只有换月，加密无）：纸面与回测经同一转换 `CorpActionsOf`（`biz/account/ledger.go`）。纸面：`ObserveAdjEvent` → `ScheduleCorpActions`（`biz/orders/ts_roll.go`），除权日记应收、付款日 `DividendPay`（`execution/ledger/settle_emitter.go`、`execution/ledger/book_events.go`），拆股 `applySplit`（`execution/ledger/book_events.go`），重启后 `SetCorpSource` 按各日历最后已切换交易日起补载（`biz/orders/ts_settle.go`、`execution/account/settle_host.go`、`biz/orders/corp_catchup.go`）；远程 Hub 经 `RemoteSettle` 送达，失败每 5 秒重试（`biz/orders/ts_settle.go`）。回测：`AdjEvent` → `AccountLedger.ObserveAdjEvent`（`biz/orders/odmgr_local.go`、`biz/account/ledger.go`），只对有复权因子线的品种触发（`data/feeder_adjust.go`），未登记的品种跳过（`biz/account/ledger.go`），无补载。价格复权两种模式共用 `data/feeder_adjust.go`（默认前复权，按 `markets.<标签>.adjust`，实盘每 60 秒重载因子线）。分红不扣预提税（`biz/account/ledger.go`）；tushare 只提供税前分红与送转，不提供配股（banexg 的 `exchanges/tushare/biz_equity.go`）；港股数据源覆盖 `UNVERIFIED`（eodhd、tiger 实现了 `FetchCorpActions`）；期货的复权是换月事件（`orm/adjust.go`）。

**纸面与回测的已知差异（核对中发现）**：

1. 纸面与回测经同一 `GuardFill` 守卫时段、集合竞价、涨跌停与停牌；纸面状态由运行策略的进程按已收盘 bar 送入（回测按 bar 起点取时段，纸面按已收盘 bar 的结束时刻），只有收到 bar 的品种才有守卫，Hub 墙钟兜底宿主不送。
2. 纸面市价单被守卫推迟时直接拒绝，回测保持挂单。
3. 纸面 A 股按 1 股步长取整，准入把偏离手数的数量拒为 `below_lot`；回测向下取整到手数（代码阅读，未运行）。
4. 纸面价格按港股最细档 tick 取整，回测用分档 tick。
5. 纸面场所不查 T+1 与逐笔资金，准入是唯一闸门；回测在撮合侧查购买力。
6. `dry_run` 永续资金费按场所真实费率记账（`venue-rate`），不补记 Hub 停机期间错过的结算、按观察到结算时的持仓计费；回测按历史或近似资金费计。
7. 期货涨跌停带在两种模式经同一推导（行情列优先，否则 `pre_settle×(1±百分比)`）；维持保证金：国内期货＝初始（`maint_is_init`），回测强平终止、纸面暂停开仓不平仓；美国期货没有涨跌幅百分比与维持保证金数据（数据缺口）。
8. 隔夜掉期、外汇以及加密以外的资金费没有接入任何模式。
9. 纸面保证金准入用账户声明的 `margin_rate`，不反映 profile 的 12%/10%。
