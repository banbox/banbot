# execution/ 架构评审（只读，目标架构口径）

## 状态总览

状态口径：已完成 / 部分完成 / 未做（未排期或进行中，写明原因）/ 不做（有意决策）。波次与分支见 [progress.md](progress.md)，目标态与现状见 [../architecture.md](../architecture.md)。

| 编号 | 状态 | 波次 / 分支 | 说明 |
|---|---|---|---|
| EXE-1 | 已完成 | W7-EXE / refactor/w7-exe | `dnum ← ledger ← store ← account ← {hub, venue}`，`sim` 并列；`TestExecutionLayering`，根包无文件 |
| EXE-2 | 有意保留两个实现（W12-EXE2 复核） | W3-LEDGER、W12-EXE2 | 类型化 `repository` 的内存与 SQLite 两个实现；W12-EXE2 实测三个方案后仍保留两者：单一核心/写穿方案让实盘读路径失去并发只读快照、SQLite 调参最多快约 9%，见本节“W12-EXE2 复核”。已删除两实现中无生产调用的 15 个方法，并以逐方法对拍测试守护漂移 |
| EXE-3 | 已完成 | W3-LEDGER、W4-EXECORE | `ledger.Apply` 纯函数 + 单次提交；Store 移出行情/日历/FX（`LedgerEnv`） |
| EXE-4 | 已完成 | W2-SIM / refactor/w2-sim | 回测撮合迁入 `execution/sim`，execution 不再依赖 orm |
| EXE-5 | 已完成 | W2-HUB / refactor/w2-hub | 泛型类型化 RPC，同进程直通（本地调用 2–6×）；线协议变更 |
| EXE-6 | 已完成 | W8-BOUNDARY、W9-BOUNDARY2 | runtime/entry/cmd/execution 之外（含测试文件）不再 import `execution/{store,hub,venue}`（`TestExecutionInternalsOnlyImportedByRootsAndDomain` 读取 TestImports/XTestImports）；测试经 `execution/testkit` 构建真实执行栈 |
| EXE-7 | 已完成 | W3-LEDGER、W4-EXECORE | `orderfsm` 全状态×事件表 + 穷举测试；validate→plan→commit；被拒后迟到成交的人工重开命令 |
| EXE-8 | 已完成 | W2-SIM | 包级全局入实例 |
| EXE-9 | 已完成 | W4-EXECORE | `dnum.Dec` 去指针 |
| EXE-10 | 已完成 | W4-EXECORE | `Instrument` 估值/保证金/结算策略接口，线性/现货保留快速路径 |
| EXE-11 | 已完成 | W8-STORE、W10-ORDERSTATE | WAL 读池与同 tick 组提交；ExchangeFill/OrderState 紧凑二进制（schema v6）；SQLite 写事务缓冲使单笔 fill 35→22 条语句（`TestFillRunsFewStatements` ≤24），StoreFill/SQLite 约 −29% |
| EXE-12 | 已完成 | W7-EXE | 各包 `doc.go` 与 06_execution.md 按包维护 |

范围口径：不受向后兼容/改动大小约束，可破坏 API、持久化格式、包布局。硬约束不变：单写者、先持久化后发送、banbot 内无交易所特定逻辑、性能损失 ≤10%（倾向提升）。

## 基线数据
- execution/ 共 277 个文件：131 个非测试 .go，约 37.9k 行；测试约 29.5k 行。**单个扁平 package**，另有子包 dnum（887 行）。
- 方法数最多的类型：Store 157、SharedAccountBorrow 86、SharedAccount 75、Book 74、PaperAdapter 58、Hub 46、HubClient 40。
- 外部引用 execution 的包：biz 75 处、runtime 59、entry 47、factor/runner 32、web/live 16。
- 引用 execution 的 biz 文件仅 10 个，但接口面很宽：biz 用到的符号约 40+ 个，包括 StrategyID、AccountSnapshot、PendingDefinition、Book 事件、OHLCProfile 等。
- 超长函数：memoryRead 516 行、prepareRebalance 428 行、StartObservedReports 289 行、applyTimeSeriesExit 286 行、applyPendingCommand 264 行、advancePendingDefinitions 262 行、ApplyFill 255 行、PrepareStrategiesWithCheckpoints 250 行、Book.trade 242 行、StartBanexgMarketStream 230 行、serveHTTP 215 行。
- 本次 `go build ./execution/...` 通过。`go vet`/`go test` 运行较慢，未取得结果，不作为依据。

---

## EXE-1 单一扁平包拆成分层子包（P0，L）
**证据**
- 131 个文件、六七个相互独立的子系统混在同一 package：
  - 记账内核：`book*.go`、`instrument.go`、`bond.go`、`option*.go`、`quantity.go`
  - 持久化：`store*.go`、`storage_*.go`
  - 账户服务：`account_*.go`、`pending_*.go`、`policy_*.go`、`time_series_*.go`
  - 交易所适配：`banexg_*.go`、`adapter.go`、`market_stream.go`
  - Hub/RPC：`hub*.go`、`settle_remote.go`
  - 模拟与回测：`paper*.go`、`ohlc_profile.go`、`backtest_rules.go`、`market_guard.go`、`crossvenue.go`
- 本包只依赖 calendar、exg、internal/lifecycle、orm、pricing、rule、dnum。
- 外部使用者因此被迫依赖整个 37k 行的包，例如 biz 为了 OHLCProfile 而引入 Hub 与 banexg 适配。

**问题**
- 任何子系统改动都会让全包重编。
- 内部依赖方向没有编译期约束。例如 Book 理应不知道 Store，但 `store_events.go`、`ledger.go` 与 Book 互相穿透，`storeTxn` 里有 Book 的 posting 状态（`bookCash`/`bookSynced`/`bookSeq` 等）。
- 测试种子难以复用。

**目标架构**
```
execution/dnum                 保留
execution/ledger  (Book、Instrument、bond/option、Event、AccountView)   纯内存记账内核，零 I/O 依赖
execution/store   (Store、records、SQLite/内存后端、schema、租约锁)      只依赖 ledger
execution/account (AccountOwner、SharedAccount/Borrow、pending、policy、time-series、settle host、recovery)
execution/venue   (ExecutionAdapter 接口 + banexg 适配、market_stream、legacy_sender)
execution/hub     (Hub、Server、Client、Port、wire types)
execution/sim     (Paper、CrossVenue、OHLCProfile、backtest_rules、market_guard)
```
- 依赖单向：`ledger <- store <- account <- {hub, venue, sim}`。
- `ExecutionAdapter` 接口放在 account 侧定义，由 venue 与 sim 实现，依赖反转。

**收益**
- 增量编译缩短。
- 依赖方向由编译器保证。
- biz 只导入 `ledger` 和 `sim`。

**性能影响**：无。包拆分不改变运行时代码，内联在包边界上可能略有损失，热路径函数都在同包内。
**优先级** P0。**工作量** L（机械迁移加上拆开少数循环引用）。

---

## EXE-2 内存存储后端是对 SQL 语义的手写重实现，应删除，改为 SQLite `:memory:` 或抽象成真正的 Repository（P0，L）
**证据**
- `storage_memory_ops.go` 的 `memoryRead` 516 行，`memoryWrite` 另约 130 行，用 93 个 `case op…` 手写复刻 `storage_sql.go` 中 97 个 SQL 语句的语义。
- `storage_memory.go` 有 `memoryState` 内含 9 个手工索引 map，`storage_history.go`（265 行）实现冷历史溢出到 SQLite。
- 部分读取分支仍用 SQL 片段拼接字符串，例如 `visitHistory(" AND k1>? ... ORDER BY k1 LIMIT ?")`，同时又遍历内存记录，是两套实现的混合。
- `storeTxn` 同时持有 `sql *sql.Tx`、`reader`、`memory`，每个 `Exec/Query` 内部分支。
- 此外还有 `storage_transaction.go` 里的 reflect Scan、`argString/argInt` 动态类型转换。

**问题**
- 每增加一个操作需要写两遍，且两者行为不一致时只有对拍测试能发现。这是先持久化后发送状态机正确性的最大隐患之一：回测与实盘走了不同的存储实现。
- 动态类型转换和 `[]any` 参数导致分配。

**目标架构**
- 定义领域级 `Repository` 接口（`Orders`、`Lots`、`Events`、`Cash`、`Checkpoints`、`Plans` 等强类型方法），而不是 `storageOperation + []any`。
- 只保留一个 SQLite 实现。回测使用 `file::memory:` 加 WAL 关闭、synchronous=OFF；热路径用预编译语句和强类型 Scan。
- 若要保留纯内存后端，也必须是 Repository 的完整实现并与 SQLite 共用同一套契约测试。
- 删除 `memoryRead/Write`、`storageOperation` 枚举、reflect Scan 和 `storage_history.go` 的溢出逻辑。

**收益**：约减少 1.5k 行，消除双实现漂移，让回测验证的就是实盘用的存储语义。
**性能影响**：需要实测。内存后端的 `BenchmarkStoreFill` 已有 MemoryStore/SQLite 两个子基准。SQLite 内存模式单事务通常是几十微秒，强类型 Scan 与预编译语句去掉 reflect 和 `[]any` 分配后，实盘路径应更快；回测路径可能略慢。建议先用现有基准量化，若回测超过 10% 损失，保留 Repository 的纯内存实现但与 SQLite 共用契约测试。
**风险/工作量** L。**优先级** P0。

**W12-EXE2 复核（结论：保留两个实现，不是遗漏）**
- 测量（`BenchmarkStoreFill`，同机、`-benchmem`）：内存约 40µs/321 allocs，SQLite 约 370µs/897 allocs（≈9×，与此前“约 7×”同量级）。内存实现服务因子回测与 dry run 的每笔成交，换成 SQLite 会让其按成交数线性变慢。
- 方案 (b) 调 SQLite 使其足够快：`synchronous=OFF` 仅把 SQLite 单笔 fill 从约 380µs 降到约 350µs（−9%），说明成本不在 fsync 而在 22 条语句的执行与纯 Go 驱动，与目标内存路径（无语句）仍差一个数量级；`:memory:` 同理。不可行。
- 方案 (a) 单一内存核心 + SQLite 写穿：内存路径本就是“无持久化”，不会更快；但 durable 路径要把账户全量记录常驻内存（现用冷历史只在内存实现里存在）并让只读快照读内存，失去 WAL 只读连接池的一致快照与不阻塞写者的读（W8-STORE），且写入仍要逐条 SQL；为删约 600 行读语句而改动先落库后发送的读路径，风险大于收益。不做。
- 实际收敛：1) 删除两实现中无生产调用的方法（`AccountGenesis/SetAccountGenesis`、`AllocatedSteps`、`InsertActualPosition`、`InsertLot`、`InsertImportedOrder/Allocation`、`InsertStrategy`、`PlanIntent`、`InsertEvent`（并入 `InsertOrderEvent`）、旧版导入的写入与计数 5 个方法），内存库的旧版导入表读恒为不存在；2) `store/repository_parity_test.go`：一个脚本在两实现上调用接口的**每个**方法并逐步比较结果（反射覆盖检查，新方法无对应步骤即失败），再比较读路径回读；该测试已确认两实现在约 130 步上一致，仅有的已知差异是文档化的：对不存在事件的过账、超额分配等约束在 SQLite 于事务结束时失败、在内存于调用处失败（事务均失败）。
- 持久化语义不变：先落库后发送、`COMMIT` 前 flush、崩溃恢复路径未改；`TestRepositoryDurabilityAcrossReopen` 与既有恢复测试通过。

---

## EXE-3 Store 是 157 方法的 God type，且领域记账与持久化事务交织（P0，L）
**证据**
- `Store` 在 store.go、store_events.go（1052 行）、store_currency.go、store_optbond.go、store_bond.go、ledger.go、terminal_settlement.go、intent_store.go 等十余个文件里分布方法。
- `Store` 结构体混合：db/memory 句柄、关闭状态机、租约、`bound` 工具标的表、`fx`、`quotes` 回调、`cals` 日历。
- `ApplyFill` 255 行同一函数里完成去重、高水位、分配、lot、现金、费用、账本、检查点，并且夹带 Book 同步。
- `storeTxn` 中混入 `book`、`event`、`bookCashFx` 等记账状态。

**问题**
- 记账规则（Book）与持久化（Store）的边界被 `storeTxn` 打破，无法单独对 Book 做性质测试，也无法替换持久化。
- Store 持有行情回调和日历属于错层。

**目标架构**
- 事件溯源式：`ledger.Apply(state, event) -> (state', effects)` 为纯函数（Book 已基本具备）；Store 只做 `Append(event batch) + 快照`，在同一事务内写入事件与派生行。
- 把 `ApplyFill` 拆为：校验/去重 → `ledger` 纯计算出 postings → 单个 `repo.Commit(postings)`。
- 行情/日历/FX 由 account 层注入 ledger 的 `Env`，Store 不持有。

**收益**：可测试性、复用（回测可不经 Store 直接用 ledger）、`ApplyFill` 可读。
**性能影响**：中性。拆分后 postings 一次性构造再批量写入，可减少事务内往返；需用 `BenchmarkStoreFill` 守住。
**风险/工作量** L，涉及先持久化后发送的正确性，需要现有 crash/recovery 测试（`storage_crash_test.go` 等）全部保持通过。**优先级** P0。

---

## EXE-4 回测/模拟专用代码放错层，并污染实盘包（P1，M）
**证据**
- `paper.go` 708、`paper_book.go` 440、`paper_persistence.go` 518、`ohlc_profile.go` 792、`backtest_rules.go`、`market_guard.go`、`crossvenue.go` 529，合计约 3.5k+ 行。
- 文档自述 `backtest_rules.go` 的“订单与钱包状态由调用方（当前为 `biz.LocalOrderMgr`）持有，实盘不使用”。
- `execution` 里同时存在 `PaperAdapter`（实现 ExecutionAdapter）和 biz 内的 `LocalOrderMgr` 两套回测撮合路径，另外还有 `OHLCProfile` 被 biz 直接使用（6 处）。

**问题（按 `match_decision.md` 修正）**：只有两条真正的撮合路径且输入模型不同——回测是 bar 路径模型（`OHLCProfile`，float64，无持久化），dry_run 是实时盘口（`PaperAdapter`，dnum，先落库）。`PaperAdapter` 不使用 `OHLCProfile`，三处重叠的说法不成立；真正的问题是回测专用代码（`ohlc_profile.go`、`backtest_rules.go`、`MatchPendingGuarded`）放在实盘包里，使 `execution` 依赖 `orm`。

**目标架构（已实施）**
- 不把回测并入 `PaperAdapter`（估算内存版 +27%、落盘版约 16 倍，且缺口、OCO、会话时钟等语义无法表达），也不抽共享撮合内核（会计内核 `Book` 与 `GuardFill`/`MarketState` 已共享）。
- `execution/sim`：`OHLCProfile`、回测记账规则与 `MatchPendingGuarded` 迁入，`sim` 导入 `execution`，反向不成立；`internal/archtest` 断言 `execution` 的依赖不含 `orm`/`execution/sim`。
- 浮点规则函数留在 sim 内，仅用于回测近似，不得进入 ledger。

**收益**：实盘包去掉 `orm` 依赖与约 1k 行回测专用代码。
**性能影响**：无（跨包调用同一批导出值方法，基准 A/B 对比）。**工作量** M。**优先级** P1。

---

## EXE-5 Hub RPC 手写路由与重复的 wire 类型（P1，M）
**证据**
- `serveHTTP` 215 行单个 `switch r.URL.Path`，37 个 `/v1/*` 路由；`HubClient` 40 个手写方法（`hub_rpc.go` 848 行），`hubRPCRequest/Response` 为“所有字段的并集”结构体（含 Registration、Contributor、Snapshot、Recovery 等可空指针）。
- `HubPort` 接口仅 15 个方法，`HubClient` 有 40 个，`LocalHubPort` 为了保证与 socket 路径一致，把每次调用 JSON 编码后经 `serveHTTP` 再解码（同进程也是一次完整 HTTP+JSON 往返）。
- `settle_remote.go` 又单独发明了 `callSettle` 通道。

**问题**
- 每加一个命令要改四处：Hub 方法、请求/响应并集、serveHTTP case、HubClient 方法，漏改只能靠测试发现。
- 请求/响应并集结构体无类型安全，`DisallowUnknownFields` 之外没有强制约束。
- 内嵌路径（EmbeddedHub，生产内嵌时序机器人）为了“拷贝语义”也走 JSON，序列化纯属开销。

**目标架构**
- 以泛型注册表声明路由：`rpc.Register[Req, Resp](mux, "snapshot", hub.Snapshot)`，客户端 `rpc.Call[Req, Resp](c, "snapshot", req)`，每个命令一个独立的 Req/Resp 类型，消除并集结构体与 switch。
- 错误映射（allowlist 拒绝码、restricted 通用失败）放在 server 与 client 各一处的中间件。
- 同进程路径用“深拷贝而非序列化”的直通实现；JSON 往返只保留在契约测试里验证两者等价。
- 传输可换成长连接（Unix socket 上的帧协议或 gRPC over UDS），避免每次调用的 HTTP 头解析。

**收益**：新增命令改动点从 4 处降为 1 处；去掉 ~600 行样板；内嵌路径去掉 JSON 编解码。
**性能影响**：正向。内嵌/本地路径取消 JSON 往返，socket 路径用二进制或复用连接，预计 RPC 延迟下降 30% 以上（需实测）。
**风险/工作量** M。**优先级** P1。

---

## EXE-6 过宽的外部接口面：biz 等直接依赖大量具体类型，应在边界收敛为能力接口（P1，M）
**证据**
- biz 用到 `execution.` 符号 40+ 种，包括 `PendingDefinition`、`PositionProtection`、`BookEvent`、`OHLCProfile`、`Store`（7 处）、`SettleHost`；runtime 59 处、entry 47 处。
- `SharedAccountBorrow`（86 方法）既是借用者又提供只读访问器、报告循环、投影、时序入口。`HubPort` 只覆盖 15 个，说明只有 Hub 路径做了收敛。
- 同一能力有多种并行实现：`SharedAccountBorrow`、`Hub`、`HubClient` 三者都有 `SetLossStopPolicy`、`LossStopStatus`、`BindTimeSeriesTakeover`、`TimeSeriesProjection`，文档称为“同名”（06_execution.md 多处）。

**问题**：能力散落在三个类型上，每次加能力要改三处，且没有共同接口约束它们保持一致。

**目标架构**
- 定义按能力划分的小接口：`Orders`（Apply*Command）、`Query`（Snapshot/Quote/Risk）、`Policy`（LossStop/Admission/Writer）、`Projection`，在 account 层各自一个。
- `SharedAccountBorrow`、`Hub` 和 `HubClient` 都实现同一套接口（Hub 是“按 AccountKey 路由到 Borrow”的多路复用器）；biz 只依赖接口。
- 持久化层类型（Store、Book、StrategyCheckpoint）不再对外暴露，biz 用只读视图（已有 `AccountView`）。

**收益**：biz 与 execution 的耦合从“具体类型”降为“能力接口”，可单独 mock，Hub 本地/远程切换无感知。
**性能影响**：接口调用的动态分派开销可忽略（非逐 tick 热路径；逐 tick 的行情读取除外，需保证 `VisibleQuote` 走具体类型或内联）。
**工作量** M。**优先级** P1。

---

## EXE-7 超长函数与恢复/报告循环的复杂度（P1，M）
**证据**：见基线中的超长函数列表。`StartObservedReports` 289 行（account_service_reports.go）同时承担：私有报告订阅、对账节拍、瞬时错误分类（`account_transient.go`）、冻结判定、日志去重、`go func` 启动。`prepareRebalance` 428 行、`applyTimeSeriesExit` 286 行、`applyPendingCommand` 264 行、`advancePendingDefinitions` 262 行各自是一个“长流程里夹杂所有分支”的函数。RECOVERY.md 自述存在“无受支持的运维命令重开被拒订单”的已知缺口（`Recover` 跳过零成交被拒且无交易所标识的订单）。

**问题**：恢复路径是正确性最关键的代码，却缺少显式状态机；各种恢复规则（拒绝后迟到成交、OCO 取消、pending-isolated、冻结）散落在多个文件里靠文档约束。

**目标架构**
- 订单状态转移表化：`RealOrderState × Event -> (NewState, Effects)`，集中在 `account/orderfsm.go`，所有写路径（Send/Ack/Fill/Cancel/Recover）通过同一张转移表，非法转移返回类型化错误并有穷举测试。
- 长函数拆成“校验 → 规划（纯函数，返回计划）→ 提交（单事务）”三段，规划段可纯函数测试。
- 报告循环拆成独立的 `ReportWorker`（订阅）、`Reconciler`（对账）、`FreezePolicy`（冻结决策）三个对象。
- 为被拒后迟到成交提供受支持的“人工确认重开”命令（需事件日志记录），替代当前仅靠文档的禁止清单。

**收益**：正确性可穷举验证，函数可读性大幅提升。
**性能影响**：无。**风险** 中（改动在恢复路径，需配合 crash 测试）。**工作量** M-L。**优先级** P1。

---

## EXE-8 全局状态与隐式耦合（P2，S）
**证据**
- `pending_registry.go:445 var pendingQuoteStates sync.Map // weak.Pointer[SharedAccount] -> *pendingQuoteState`：以弱指针为键的全局表，把本应属于 SharedAccount 的字段放进全局。
- 可变包级变量：`reconcileRacePause`、`privateReportTick`、`privateReconcileInterval`（为了让测试改写），以及 hub_rejection.go 的 `hubRejectCodes`、`orderRejectCodes`（init 时构建）。
- `reflect` 用于 nil 接口判断（`account_service.go:61`、`banexg_adapter.go:86`）。

**问题**：全局表使生命周期不透明，测试需要改全局变量，并发测试不可并行。

**目标架构**：`pendingQuoteState` 成为 SharedAccount 字段；节拍参数进入 `SharedExecutionOptions.Timing`（含测试用的 fake clock）；nil 判断改为构造期校验，不用 reflect。
**收益**：可并行测试，无隐式生命周期。**性能影响**：无或略正（去掉 sync.Map 查找）。**工作量** S。**优先级** P2。

---

## EXE-9 dnum 热路径：Dec 结构体 24 字节且含指针，影响拷贝与 GC（P2，M）
**证据**：`type Dec struct{ m int64; e int32; b *big.Int }`，大小 24 字节（含对齐），带指针字段导致任何含 Dec 的切片/结构体都需要 GC 扫描。文档说明“coefficient fits int64 时不分配”，快路径设计合理，且有对拍测试（`dnum_test.go` 与 shopspring 交叉校验）和基准。回退路径到 shopspring/decimal 会分配。
**问题**：含 Dec 的大结构（Instrument、lot、Position、BookEntry）整体带指针；大数回退很少触发却让所有值都付出指针成本。
**目标架构**
- 把 big 回退放到旁路：用 `int128`（`m hi/lo`）覆盖实际范围，超出时 panic 或返回溢出错误（账本数值不应超 38 位十进制），使 Dec 成为 16-24 字节的纯值类型，无指针。
- 保持对拍测试，确认语义与 shopspring 一致的部分。
**收益**：GC 扫描减少、Book/Store 快照拷贝更便宜；Dec 比较与哈希可直接按位。
**性能影响**：预期正向，需 `BenchmarkBookTrade`/`BenchmarkAddMulRound` 验证；若 int128 乘除慢于 int64 快路径，需保留 int64 快路径。
**风险**：语义边界（溢出时的行为）。**工作量** M。**优先级** P2。

---

## EXE-10 Book 与 Instrument 的多资产特例散落（P2，M）
**证据**：Book 74 方法，`book.go` 1122 行；债券（`bond.go`、`store_bond.go`）、期权（`option.go`、`option_expiry.go`、`book_exercise.go`、`store_optbond.go`、`venue_settle.go`）、现金币种（`store_currency.go`）、保证金（`book_margin.go`）各自有 `Store` 侧与 `Book` 侧的并行代码；`Book.trade` 242 行；`Instrument` 33 方法（`IsSpot/IsOption/IsCashSettled/...`）用谓词分支代替多态。
**问题**：新增资产类型要在 Book、Store、SettleEmitter、venue_settle 四处各加分支。
**目标架构**：`ledger.Instrument` 以“估值/保证金/结算模型”策略接口组合（`Valuation`、`Margin`、`Settlement`、`Lifecycle`），Book 只按接口驱动；债券/期权/永续各实现一组策略，规则集（`rule.RuleSet`）选择实现。Store 不再有 `store_optbond.go`/`store_bond.go`，只存 Book 事件。
**收益**：新增资产类别零侵入；删除 Store 侧的并行分支（约 600+ 行）。
**性能影响**：接口分派在 `Book.trade` 热路径上增加一次间接调用，可由“线性/现货”快路径特化抵消；需用 `BenchmarkBookTrade` 守住 ≤5%。
**工作量** M-L。**优先级** P2。

---

## EXE-11 持久化事务粒度与热路径开销（P2，S-M）
**证据**：每个 `ApplyFill` 一次 SQLite 事务，同事务写 fill 去重、allocation、lot、cash、ledger、checkpoint、book postings（`opInsertPosting` 等多条语句）；`storeTxn.Query` 对 SQLite 路径用 `context.WithoutCancel` 加 rows 包装（为绕开 modernc v1.39.1 的 bug）；`readRecord` 用 `s.mu.Lock()` 全局互斥串行所有读；订单与事件 payload 是 JSON 文本列（`payload TEXT`）。
**问题**：JSON 文本 payload 在热路径上需要序列化/反序列化；所有读取在 Store 级互斥下串行（尽管有单写者，只读查询如 `ReadOrderLifecycle` 另开了只读连接，说明已有绕行需求）。
**目标架构**
- 实盘读写分离：写连接串行，读连接池用 WAL 快照并发（`ReadOrderLifecycle` 的模式推广为通用只读视图）。
- payload 改为紧凑二进制编码（或 JSONB 与关键列冗余），热点字段（state、filled、fee）已有独立列，保持。
- 批量事件（同一 tick 多笔 fill）合并为组提交，减少 fsync 次数。
- 升级 modernc.org/sqlite 以去掉 WithoutCancel 变通；或换用 CGO 版本。
**收益**：读不再阻塞写；降低每笔 fill 的 CPU/分配。
**性能影响**：正向，预期 ApplyFill 吞吐提升（需 BenchmarkStoreFill 实测）。**风险** 中（持久化格式变化，需迁移）。**优先级** P2。

---

## EXE-12 文档/代码规模失衡：06_execution.md 以文件名列表维护，易漂移（P2，S）
**证据**：doc/project/06_execution.md 390 行，表格逐文件描述，其中多条超过 1000 字符（如 `banexg_instrument.go` 行、债券与期权段落），实际承担了规格说明的角色；同时还有 execution/ 下 5 个独立 .md（HUB.md 421 行等）。AGENTS.md 要求文档同步更新，扁平 131 文件意味着每次重构都要改表格。
**目标架构**：随 EXE-1 拆包，每个子包一个 `doc.go` 说明职责与不变式，project 文档只保留包级地图和跨包不变式（单写者、先落库后发送、WAL 规则），行为细节放在测试名与包文档里。
**收益**：文档维护成本下降，漂移风险降低。**性能影响**：无。**工作量** S。**优先级** P2。

---

## 不建议改动
- **单写者 AccountOwner 与 `DoLocal` 串行模型**：是正确性基础，只做拆包不改语义。
- **先落库后发送的 Prepared→Sending 状态机语义本身**：可重构实现（EXE-7 表化），不得改变转移规则。
- **`DataSeries.Values map[string]any` 与 dnum 作为统一数值类型**：不引入 typed 快路径；EXE-9 只改内部表示，不改语义。
- **banexg 适配层对交易所无关的约束**：保持所有场所差异只在 banexg。
- **dnum 与 shopspring 的对拍测试、SQLite 事务内去重/高水位逻辑**：保留。
- **本地 Unix socket 与 4MiB 上限、禁止未知字段、失败原因不回传的安全策略**：EXE-5 只换实现，不放松。
