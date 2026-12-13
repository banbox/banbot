# 回测撮合 / dry_run 撮合：统一与否的决策报告

范围：原目标态方案（git 历史中的 `doc/architecture_refactor_plan.md`）§5.A 行“回测撮合”，结果见 [../architecture.md](../architecture.md) §3.A，对应 BIZ-2（`biz.md`）与 EXE-4（`execution.md`）。
结论先行：**不要把回测撮合并入 `PaperAdapter`（方案 A）；也不需要新建共享“撮合内核”包（方案 B）——内核早已存在并且只被回测使用，会计内核早已统一。推荐方案 C′：保持两条路径分离，只做一次零性能影响的包搬迁（`ohlc_profile.go`/`backtest_rules.go`/`MatchPendingGuarded` → `execution/sim`），并修正 EXE-4 的前提。**

## 1. 现状地图

### 1.1 回测路径（bar 驱动，全部在进程内、float64、无持久化）

```
Trader.FeedDataSeries -> LocalOrderMgr.UpdateByDataSeries(biz/odmgr_local.go:126)
  advanceLedger (day roll / funding / corp action)        odmgr_ledger.go:425
  fillPendingOrdersAll -> fillPendingOrdersPass (:286)    逐单决定动作 actTrigger/actPending/actOCO
     matchPending (:562) -> execution.OHLCProfile.MatchPending[Guarded]   <- 纯函数“内核”
     protections: peekProtectionMatch/tryFillTriggers -> OHLCProfile.MatchProtection
     排序: fillBarRate -> fillMS -> 原始序（冻结回放除外），OCO 组、StopAfter 超时
  fillPendingEnterWithBar / fillPendingExitWithBar
     bookEntry/bookExit (odmgr_ledger.go:177) -> AccountLedger.FillEntry/FillExit
        -> execution.Book.ApplyTrade (dnum, 规则化费用/仓位桶/保证金)   <- 与 PaperAdapter 同一个 Book
     withSimFillContext(把时钟回拨到成交时刻) -> callBack/fireOdChange（策略回调）
```

- 决定“是否触发、成交价、成交时刻”的只有 `execution/sim/ohlc_profile.go`（`OHLCProfile`，纯值接收者，零分配，无 I/O）和 `market_guard.go` 的 `MatchPendingGuarded`（涨跌停/停牌/时段）。
- `backtest_rules.go` 是无状态浮点函数（缺口平仓价、退市价、资金费近似、强平判断）。
- `LocalOrderMgr` 自己只做：订单状态（`ormo.InOutOrder`）、OCO、排序、SL/TP 梯度、回调、滑点配置装配。

### 1.2 dry_run 路径（quote 驱动，Hub 里，dnum，持久化）

```
entry/hub_account.go:285  dry_run -> execution.NewDurablePaperAdapter(.., PaperBidAsk) -> SharedAccount
market_stream (banexg 实时 bid/ask) -> PaperAdapter.AdvanceQuote(paper.go:647)
  quoteFillsLocked: 对 pending 里的限价单做 “ask<=limit / bid>=limit” 触及判断（dnum）
  fillLocked: 费用 = 名义*fee（无规则）或 bookFillLocked -> Book（有规则）；支持 SetLiquidity 部分成交
  mutatePaperLocked: 每次 submit/quote(成交)/cancel 写 SQLite journal（先持久化后返回）
上层：Hub / SharedAccount / pending_* 负责条件单、OCO、止损等“订单语义”，PaperAdapter 只是模拟“交易所”
```

**关键事实：`PaperAdapter` 完全不使用 `OHLCProfile`，也没有 bar 输入。** 它模拟的是交易所（只认可见的 bid/ask，不支持止损单/OCO/条件单，这些在上层 Hub 的 `pending_*`、`conditional.go` 实现）。EXE-4 所说“Paper、OHLCProfile、LocalOrderMgr 三处重叠”不成立：只有两条真正的撮合路径，且输入模型不同（OHLC 路径模型 vs 实时盘口），OHLCProfile 属于回测这一侧。

## 2. 语义差异表

| 维度 | 回测（LocalOrderMgr + OHLCProfile） | dry_run（PaperAdapter） |
|---|---|---|
| 输入 | `SeriesOHLCV` bar（可含会话日历/EndMS） | `VisibleQuote`（bid/ask/AtMS/ReceivedMS/ValidUntil） |
| 日内路径 | 假设 O→H→L→C 或 O→L→H→C（`LegacyIntrabar` 开关），按 rate 0..1 推时间 | 无；成交只发生在“后一个可见 quote”触及时 |
| 触发 | 限价：low/high 触及并有开盘改善；止损入场：`StopEntryTriggered`；止损限价：触发后再检查限价能否成交；中途 bar 激活（matchMidBarPending，只用因果剩余部分） | 限价：`ask<=limit`/`bid>=limit`；无止损/OCO（上层 pending 实现） |
| 成交价 | 限价改善到开盘；市价=路径价（rate 对应）；止损=不优于缺口开盘；滑点 `SlippageBps` 单边只作用于市价类 | 市价=ask/bid×(1±slip) 并向不利方向取整到 tick；限价=限价取整 |
| 成交量 | 一次全成（无部分成交），数量由账本按 stake/规则定 | 全成，或 `SetLiquidity` 部分成交（每单手续费最低/封顶跨部分计一次） |
| 费用 | `Book` 规则费用（佣金/印花/过户…），maker/taker 由订单类型定 | 有规则→同一个 `Book`；无规则→`cost*fee` 平费率 |
| 数值 | 价格/时间 float64，进 `Book` 时 `dnum.NewFromFloat`，ledger 内 dnum | 全程 dnum |
| 资金费 | `loadFunding` 历史点位 / 近似 APR（`backtest_rules.go`） | `paper_funding.go` 场所上报式 |
| 缺口/退市/强平 | `bar_gap.go`、`roll_close.go`、`LiquidationBreached` | 无 bar 概念；强平在账户服务 |
| 持久化 | 无（`InOutOrder` 内存；仅 isLive 才 Save） | 每次 submit/成交/撤单一次 SQLite 事务（journal），幂等 payload 比对 |
| 锁 | 开单锁 + simMu，单写线程 | `PaperAdapter.mu` + Store 事务 + 文件锁 |
| 排序/确定性 | 同 bar 内按 rate→time→ID，golden 固定 | 按 ID 字符串排序 |
| 回调 | 成交时回拨时钟并同步回调策略（可嵌套触发新单，上限 30 层） | 无回调；Owner 之后恢复/落账 |

两者**已经统一**的部分：会计内核 `execution.Book`（回测通过 `AccountLedger` 使用，dry_run 的有规则品种通过 `bookFillLocked` 使用），以及 `Instrument.GuardFill`/`MarketState`（涨跌停、停牌、时段）。

## 3. 度量

环境：Apple M6，Go 1.27.3，共享负载机器，`-count=6` 取中位数。新增基准文件：`biz/trader/match_bench_test.go`、`execution/venue/match_bench_test.go`。

### 3.1 回测各层成本（现有基准 + 新基准）

| 基准 | 中位数 | allocs/op |
|---|---|---|
| `BenchmarkBacktestBaseline`（22352 bar、5226 单） | 约 238 ms（见 §3.4） | 约 1.35M |
| `BenchmarkTSOHLCProfile`（路径价+触发率） | 3.5 ns | 0 |
| `BenchmarkMatchKernelBars` 限价挂单未成交 | 13 ns | 0 |
| 同上 限价成交 / 市价 / 止损限价 | 14 / 15 / 18–20 ns | 0 |
| `BenchmarkLocalMatchResting/limit/256`（每单每 bar，含 ledgerInst、守卫） | 约 67 ns | 整次 pass 1 次分配 |
| `BenchmarkLocalMatchResting/protected/256`（持仓 SL/TP 未触发） | 约 75 ns | 同上 |
| `BenchmarkBookTrade`（一次 Book 成交） | 257 ns | 0 |
| `BenchmarkClosedBarOpenOrders/cached/256` | 1.65 µs | 1 |

pprof（`BenchmarkBacktestBaseline`）：`OHLCProfile` 相关栈合计 **0.9%** CPU；`fillPendingOrdersPass` 累计 18%，其中入场成交 6.5%、`Book.ApplyTrade` 约 3.6%、`tryFillTriggers` 3.6%；其余大头是运行时分配/GC（madvise 30%，与撮合无关，来自整套引擎的 1.35M 次分配）。结论：**撮合“判断”本身在回测里已经是噪声级，成本在订单状态、账本、回调。**

### 3.2 dry_run（PaperAdapter）各层成本

| 基准 | 中位数 | allocs/op |
|---|---|---|
| `PaperQuoteScan/memory/256`（256 个挂单、1 个不成交 quote） | 约 35 ns/单 | 2（整次） |
| `PaperQuoteScan/journal-sqlite/256` | 约 80 ns/单（延迟写 quote，不落盘） | 1 |
| `PaperQuoteFill/memory`（挂单 submit + 一次成交 quote） | **约 6.2 µs** | 55 |
| `PaperQuoteFill/journal-sqlite` | **约 376 µs**（279–588 µs，另有 3.8 ms 离群） | 308 |

pprof 归因：
- 落盘版：约 72% CPU 在 `commitPaperLocked` -> SQLite WAL `pwrite`/commit 系统调用（先持久化后返回的设计成本，不可优化掉，也不应该在回测里付）。
- 内存版：约 44% 是 GC/分配；分配大户是 `execution.payload`（对 Instrument/Intent 做 `json.Marshal` 用于幂等比对，约占 alloc 的 36%）、`submitLocked`、`TerminalSettlement.identity`。这是 dry_run 自身可优化项，不在本次范围。
- 扫描（不成交的 quote）并不慢：30–80 ns/单，与回测挂单扫描同量级。**慢在“成交”而不在“匹配”。**

### 3.3 若回测改走 PaperAdapter 的估算

基线约 10.4k 次成交（5226 单×进出）、每次 run 约 238 ms：
- 内存版 Paper 成交 6.2 µs × 10.4k ≈ **+64 ms，约 +27%**（远超 10% 硬停）。
- 落盘版 ≈ 10.4k × 376 µs ≈ **+3.9 s，约 16 倍**。
- 且 PaperAdapter 无法表达：OHLC 日内路径、止损/止损限价缺口规则、OCO、SL/TP 梯度、中途 bar 激活、会话时钟、冻结回放顺序、成交时刻回拨回调、复权因子价格空间。要补齐就是把 `OHLCProfile`+`LocalOrderMgr` 整个塞进 Paper，等于方案 C 加一层包装。

### 3.4 回测基线中位数

`BenchmarkBacktestBaseline`：6 次运行 209/206/217/259/263/395 ms，中位数约 238 ms/run（22352 bar，约 10.7 µs/bar），1,353,750 allocs/op（分配数稳定，可作精确回归指标）。

## 4. 方案评估

**A 全量统一到 `execution/sim`（Paper 为唯一撮合）**：否决。输入模型不同（bar 路径 vs 盘口），§3.3 估算 +27%（内存）到 16 倍（落盘），语义缺口大，且需要重做 golden。

**B 共享纯函数“撮合内核”供两边调用**：不成立。
- 回测侧的内核就是 `OHLCProfile`，已是 13–20 ns、0 分配的纯函数，被 `biz` 直接调用；再包一层只会增加间接层（不会有性能收益，也不会改变 0.9% 的占比）。
- dry_run 侧的“内核”只是 `ask<=limit` 的 dnum 比较和 tick 取整，约 30 ns/单；用 bar 路径模型喂实时 quote 在语义上是错误的（实盘有真实盘口，OHLC 路径只是对未知路径的近似）。
- 两边真正可共享的东西（`Book`、`Instrument.GuardFill`、`MarketState`、规则费用）**已经共享**。因此没有做 `execution/simcore` 原型：没有可抽取的重复逻辑，原型只能是同名搬运，没有证据价值。

**C 完全分离（现状）**：对性能最安全，但留着两个问题：(1) `execution` 为了回测代码依赖 `orm`；(2) EXE-4/BIZ-2 文档与事实不符。

**C′（推荐）= C + 一次纯搬迁 + 去死分支**
1. 搬迁 `execution/sim/ohlc_profile.go`、`backtest_rules.go`、`market_guard.go` 中的 `MatchPendingGuarded` 到新子包 `execution/sim`（`sim` 依赖 `execution`，反向不依赖）。`execution` 中只有这两个文件 import `orm`，搬走后实盘包去掉 `orm` 依赖。
2. 性能论证：`biz` 已跨包调用 `execution.OHLCProfile`；搬到 `sim` 仍是跨包调用同一批导出值方法，内联与逃逸行为不变。验收仍以基准为准。
3. BIZ-2 保留（拆 `OrderMgr` 基类的实盘分支），但与撮合统一无关，独立推进。

## 5. 原型/接线结论

没有改动生产代码：未证明有可接线的内核，且搬迁属于第二波。本次提交只有基准与报告；仅把两个测试辅助函数（`setupLocalCleanupTest`、`newCompleteTraderForTest`）的参数从 `*testing.T` 放宽为 `testing.TB` 以便基准复用。黄金测试 `TestBacktestBaselineGolden` 在改动前后通过。

## 6. 第二波实施计划

文件（与 `biz/orders/odmgr_local.go` 的并行修改协调，先合并他们的热点改动再动 import）：
1. 新建 `execution/sim/`：`ohlc_profile.go`、`backtest_rules.go`、`guard.go`（`MatchPendingGuarded`），连同 `ohlc_profile_test.go`、`ohlc_profile_session_test.go`、`backtest_rules_test.go`、`market_guard_test.go` 里涉及 OHLC 的用例。`BarLimits`/`MarketState`/`FillVerdict`/`GuardFill` 留在 `execution`（Paper 也用）。
2. 改 import：`biz/orders/bar_gap.go`（4）、`biz/orders/odmgr_local.go`（21）、`biz/orders/odmgr.go`（3）、`biz/orders/bar_grid_test.go`（2）。`execution.OHLCOrder` 等改为 `sim.OHLCOrder`。
3. `go list -deps ./execution` 断言不含 `orm`（加一个依赖守卫测试）。
4. 文档：`doc/project/README.md` §3 登记 `execution/sim`，对应模块文档更新；`execution.md` EXE-4、`biz.md` BIZ-2、`architecture_refactor_plan.md` §5.A 该行改为“回测撮合：保持 biz 与 execution 分离，`OHLCProfile` 迁入 `execution/sim`，不并入 PaperAdapter”。
5. 可选（独立收益，非统一）：dry_run 自身优化 `execution.payload` 的 JSON 幂等比对（内存版 55 allocs/fill，约 36% 分配）；回测 `fillPendingOrdersPass` 每次 1 次 144 B 分配。

测试与门槛：
- `go build ./...`、`go vet ./biz ./execution/...`、`go test -count=1 ./biz ./execution/...`。
- 金标：`TestBacktestBaselineGolden`、`TestBacktestMarginModeCrossParity`、`odmgr_local_profile_test.go`/`odmgr_local_intrabar_test.go` 全部逐位一致，不得更新 golden 文件。
- 性能：`BenchmarkBacktestBaseline`、`BenchmarkLocalMatchResting`、`BenchmarkMatchKernelBars`、`BenchmarkTSOHLCProfile` 搬迁前后 A/B/A/B，`-count>=6`，要求 ≤2% 且 allocs/op 不变。

## 7. 风险与未决

- 基准在共享机器上有噪声（PaperQuoteFill 的 sqlite 数据出现 3.8 ms 离群），数量级结论稳健，百分比以 A/B 复测为准。
- 估算 §3.3 假设回测每次成交付一次 submit+quote 成交成本，未实测把回测接到 Paper 上（因为语义缺口使其无法等价）。
- 如果将来需要“dry_run 用历史 bar 回放”，应作为 `sim` 的 bar 驱动适配器单独设计，而不是改 PaperAdapter。
