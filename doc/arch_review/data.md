# data/ exg/ goods/ calendar/ rule/ pricing/ 架构评审（只读）

## 状态总览

状态口径：已完成 / 部分完成 / 未做（未排期或进行中，写明原因）/ 不做（有意决策）。波次与分支见 [progress.md](progress.md)，目标态与现状见 [../architecture.md](../architecture.md)。

| 编号 | 状态 | 波次 / 分支 | 说明 |
|---|---|---|---|
| DATA-1 | 已完成 | W3-PIPE / refactor/w3-pipe | `data/pipeline.BarAssembler` 回测/实盘共用，等价性测试；1m→最细周期组装保留在实盘 ingress（同一 BarAssembler 类型） |
| DATA-2 | 已完成 | W1-DATA / refactor/w1-data | feeder 热路径克隆与接口调用收敛；`syncSymbolState` 仍在 SetSeek/SubTfs |
| DATA-3 | 已完成 | W8-WIRE / refactor/w8-wire | 按 sid 哈希的固定 mailbox；spider↔bot 二进制帧 |
| DATA-4 | 已完成 | W7-DATAPKG / refactor/w7-datapkg | `data/{source,replay,live,spider,fundamentals,pipeline,sector,feaserver}`，tools 移出；根包保留 `RuntimeDeps` 与 feeder 核心（白盒耦合） |
| DATA-5 | 已完成 | W3-PIPE | `FeederSet` + `Driver`，去掉泛型 Provider |
| DATA-6 | 已完成 | W1-DATA、W3-ENV、W10-GLOBALS | 已实例化；引用同步“近期已同步”记忆改为调用方持有的 `RefSyncMemo`；RefData 缓存现挂在各 `orm/catalog.Catalog` 上（`Catalog.Attachment`），随 Catalog 释放，不再有进程级 `catalogRefs` |
| DATA-7 | 已完成 | W1-DATA / W1-INFRA | `internal/lock`：生产 `sync.Mutex`，`-tags deadlock` 切 go-deadlock |
| DATA-8 | 已完成 | W7-DATAPKG | spider `stream[T]` + `gapMonitor` |
| DATA-9 | 已完成 | W3-PIPE | 订阅安装状态机 |
| DATA-10 | 已完成 | W7-DATAPKG | goods 单一 `Filter.Apply(*FilterContext)` |
| DATA-11 | 已完成 | W8-EXG / refactor/w8-exg、W11-BANEXG / refactor/w11-banexg | banbot 侧拆为 `exg/{venue,market,calendarsync,rulemap}` 并有守卫；banexg 删除 `BanExchange` 全接口（`Venue` 核心 + 能力接口，目录 `AllMarkets`/`CurrencyByCode`，`AccountDownloadCapability`/`ArchiveURLCapability`/`MarketHistoryProvider`/`MarketSetter` 迁入），banbot 删除 `VenueExchange`/`BotExchange` 与 `GetExg()` 后门，新增“不断言具体交易所类型”守卫；`RuleSource`/`calendar_id` 规则有意留在 banbot（映射到 banbot 自有类型，见 [architecture.md](../architecture.md) §6） |
| DATA-12 | 已完成 | W8-CAL / refactor/w8-cal | `Calendar.Bind(tf) Grid`，ms 单口径，24x7 算术快路径 |
| DATA-13 | 已完成 | W8-CAL | `rule` 解析→校验→展开→冻结，YAML 移 `rule/profile`；`TestPurePackagesImportStdlibOnly` |

范围规模：data 非测试约 15.9k 行（provider.go 1733、feeder.go 1560、spider.go 1366、subscription_plan.go 1181、tools.go 954），测试 13k 行；exg 3.0k；goods 4.0k；calendar 1.7k；rule 2.4k；pricing 1.1k。
依赖核查：calendar、pricing 仅用标准库，rule 仅多一个 yaml.v3，三者均未导入 banbot 其他包，这一约束目前成立。exg/goods/data 内除 exg/biz.go:25 的一条 OKX 注释外，没有交易所特化逻辑。
评审口径：按用户最新指示，不把兼容性和改动大小当约束，每条给出理想终态。硬约束仍是 DataSeries.Values map[string]any、双库对等、banbot 内不放交易所逻辑、calendar/rule/pricing 保持纯净，以及性能损失 ≤10%。

---

## DATA-1 回测与实盘两套"每品种处理管线"应合并为单一 SeriesPipeline
- 优先级：P0；工作量：L
- 证据：
  - 实盘一条消息要经过三段聚合与补洞：`SeriesWatcher.onSpiderSeries`（watcher.go:575-668）做 `fillLacksWithRuntimeDeps`、`buildAggSeries`、`PairTFCache.getFinishes`；`LiveProvider.deliverSeries`（provider.go:1405-1475）做 wait-bar 判定；`SeriesFeeder.onNewData`（feeder.go:788-905）和 `feedDerivedState` 再聚合一次。
  - 回测走 `DBSeriesFeeder.RunBatch` → `onNewData`，另有 `deferOpenBucket`、`coarseBatch`、`onCoarseData`、`hour` loader 等分支。
  - `PairTFCache` 同时是 watcher 的 job 状态和 feeder 的周期状态（feeder.go:28-40）。其中 `WaitBar`/`Latest`/`pend` 三套"未完成 bar"语义分散在 watcher、provider（`Feeder.WaitData`）、feeder 三处，共 28 处引用。
  - feeder.go 的 `onNewData` 115 行，`SubTfs` 104 行，`SetNext` 106 行，`HistProvider.SubWarmPairs` 110 行。
- 问题：同一语义"源 bar 到来 → 补洞 → 聚合到目标周期 → 判断闭合 → 回调"实现了三遍，只是触发方式不同。live 与 backtest 行为差异（如 isolated、coarse lead、hour loader）只能靠大量布尔分支和 `deps.isBacktest()` 维持，bug 常出在两条路径不一致的地方。
- 理想终态：
  1. 新建 `data/pipeline`，核心是 `BarAssembler`：每个（品种，目标周期）一个，输入是"源 bar 序列，含 closed 标志"，输出是"闭合 bar 序列"。只持有 `open bucket` 一个状态，用 calendar 的 bucket 定义判断闭合。
  2. 回测 feeder 和实盘 ingress 都只做"产生源 bar"：回测来自分页读库，实盘来自 spider 消息。它们共用同一个 assembler 和同一个 `Emit` 出口（复权、enrich、`CloneWithExSymbol`、回调）。
  3. wait-bar 的"近似完成"启发式（provider.go:1455-1474）下沉为 assembler 的一个策略对象，仅实盘注入。
  4. spider 端已按订阅周期推送，watcher 只做路由和 sid 解析，不再聚合。
  5. `PairTFCache` 拆成 assembler 状态，不再兼任 watcher job。
- 收益：删除约 600-800 行重复逻辑，回测实盘一致性可由同一组测试覆盖，"回测通过实盘不一致"这一类问题从结构上消除。
- 性能影响：中性到正向。assembler 状态是平坦结构，可预分配 `[]*DataSeries` 复用；回测路径省掉 `[]*DataSeries{evt}` 包装和第二次 Clone（见 DATA-2）。
- 风险：高，是 data 的核心；需先固化 golden 测试（现有 feeder_*_test 可复用），再分阶段替换。

## DATA-2 逐 bar 路径的重复克隆、分配和接口调用
- 优先级：P0（有性能收益）；工作量：M
- 证据：
  - 回测每根源 bar 在 `RunBatch`（feeder.go:1195）做一次 `CloneWithExSymbol`，并用 `[]*orm.DataSeries{evt}` 新建切片；`fireCallBacks`（:425）对每根闭合 bar 再 Clone 一次。`DataSeries` 浅拷贝约 100+ 字节，一根 bar 两次堆分配。
  - `fireCallBacks` 每次调用都执行 `enrichStoredKlineFieldsWithRuntimeDepsAndReader` → `KlineSubFieldsShared`（strat/data_subs.go:231，RWMutex、遍历 `accInfoJobs`、字段拼 key）→ `enrichKlineFieldRows`。后者每次分配 `extraFields`，并反复调用 `isDefaultKlineField`。默认字段场景下这部分是纯开销。
  - 堆调度 `histFeederHeap.Less`（provider.go:959）每次比较要走两次接口调用 `getNextMS`。`DBSeriesFeeder.getNextMS` 内含 `coarseLeads()`，其中 `f.deps.isBacktest()` 解引用链加 `h.GetRow()`。heap.Pop/Push 每步 O(log N) 次 Less，N 为品种数。
  - `syncSymbolState()`（feeder.go:1063-1092）在 `SetSeek`、`SubTfs`、`CallNext`、`RunBatch` 每次调用都做 6 路指针回填。这是构造期没有保证依赖一致的补丁，在热路径上被反复执行。
  - `deps.timeRange()`、`isLive()`、`isBacktest()` 每次回调取一遍，实际都是 run 期常量。
- 问题：热路径上有 O(bar) 的无意义分配和间接调用，同时依赖初始化顺序的补丁污染了热路径。
- 理想终态：
  1. feeder 构造时一次性解析并冻结 `feedMode{backtest, live, isolated, referenceMarket, timeRange, calendar, klineFieldPlan}`，热路径只读结构体字段。
  2. `klineFieldPlan` 在订阅/策略集变化时（已有 jobs 集合版本）重算；默认字段时 `needEnrich=false`，整段 enrich 一次布尔判断跳过。
  3. 只在"出口"克隆一次，且仅当 bar 要被下游持有时克隆。回测可由 loader 直接产出带 `Ins`、`Sid`、`TimeFrame` 的行，无需再 Clone。
  4. 堆项缓存 `nextMS`：只在被 Pop 的 feeder 推进后重算一次（它是唯一变化的项），`Less` 只比较缓存的 int64 和预计算 hash，不走接口。
  5. 删除 `syncSymbolState`，构造函数保证 `symbols/deps` 一致。
- 收益：回测每 bar 少 2-3 次堆分配、少若干次锁和 map 查找。预计回测 CPU 5-15% 的下降，目标是整体性能收益而非损失。
- 性能影响：正向。
- 风险：中，需用 `BenchmarkFeedNoFactors`（feeder_adjust_test.go:545）等基准验证。

## DATA-3 实盘每条消息 spawn goroutine 且持有 per-sid 互斥，spider 链路用 JSON 逐条编解码
- 优先级：P1；工作量：M
- 证据：
  - `deliverSeries`（provider.go:1429-1442）`handleNewRows` 每次 `go func()`，靠 `ingressLocks sync.Map` 里 per-sid `sync.Mutex` 保序，即"先加锁再 spawn goroutine 到 goroutine 内解锁"。
  - `onSpiderSeries` 每条消息 `strings.Split(key,"_")` 解析 Action，再 `utils2.Unmarshal` JSON 解 `NotifySeries`（含 `Values map[string]any`，数字经 `JsonNumDefault`）。spider 端 `Broadcast(&IOMsg{Action: fmt.Sprintf(...), Data: NotifySeries})` 逐条 JSON 编码，`watchKLines` 的 handleSubKLines 每次 `fmt.Sprintf` 拼 Action。
- 问题：
  - goroutine-per-message 加锁转移的模式脆弱（admission token、`lockOwned` 双 defer），且 goroutine 数无上界。
  - JSON 对 int/float/NULL 的区分靠 `JsonNumDefault` 约定。AGENTS.md 要求保留 Values 的类型和 NULL 语义，JSON 是潜在偏差源。
  - key 拼接再切分是无意义开销。
- 理想终态：
  1. ingress 改为 per-sid 的有序 mailbox。按 sid 哈希到固定 N 个 worker，每个 worker 一个 channel，天然保序，无需 per-sid 锁和 sync.Map，goroutine 数恒定。
  2. spider 协议改为带 schema 的二进制帧：帧头固定字段 `{kind, venue_id, market_id, sid, tfSecs, interval}`，Values 用带类型标记的紧凑编码（int64/float64/string/bool/null/json），一次订阅协商字段表，避免每行重复 key。Action 字符串改成整数 topic id。
  3. `Values map[string]any` 保持为运行时模型，只改线格式。
- 收益：延迟更稳定，消除 goroutine 暴涨风险，类型语义有明确定义，传输体积缩小。
- 性能影响：正向。
- 风险：中，涉及 spider 和 bot 版本同步升级，破坏协议兼容（已被允许）。

## DATA-4 data 包职责过宽，应拆分为多个包
- 优先级：P1；工作量：L（机械为主）
- 证据：data 39 个非测试文件、约 15.9k 行、`RuntimeDeps` 33 个方法。同包里混有：
  - 回放（feeder、provider 中的 Hist 部分、hist_series_feeder）
  - 实盘接入（provider 中的 Live 部分、watcher、live_*、subscription*）
  - 采集进程（spider、spider_feed、common）
  - 数据源框架与内置源（series_source、source_catalog、func_source、funding/open_interest/price_kline、refseries_*）
  - 基本面（fin_down、fin_sync、fin_sched）
  - 离线工具（tools.go 954 行：tick 转换、ZIP、绩效指标计算，仅被 entry/biz 命令调用）
  - 逐笔归档（ws_loader、ws_feeder）
  provider.go 同时含 Provider 泛型、HistProvider、LiveProvider、enrich 逻辑（:1478-1665）、堆调度。
- 问题：任何改动都落在同一个大包里，包内循环依赖无法被编译器约束；`tools.go` 的 CSV 绩效计算（Sharpe、Sortino、Ulcer）与数据接入毫无关系。
- 理想终态（包边界由编译器强制）：
  - `data/source`：`DataSource`/Catalog/Func 源/内置源（funding、oi、price kline、refseries）。是对外扩展点，不依赖 feeder。
  - `data/replay`：回放（feeder、堆调度、coarse）。
  - `data/live`：LiveProvider、watcher、ingress、revision、continuous、generation、subscription plan。
  - `data/spider`：LiveSpider 和 Miner，仅依赖 source 与 orm，不依赖 live。
  - `data/pipeline`：DATA-1 的 assembler 与出口，replay 和 live 共用。
  - `data/fundamentals`：fin_*。
  - `cmd/tools`（或 `tools/`）：tick 转换、perf 计算，移出库包。
  - `RuntimeDeps` 拆成按包的小接口（`Clock`、`Catalog`、`KlineStore`、`Venues`），各包只声明自己需要的窗口，不再共享一个 33 方法的大结构。
- 收益：编译期依赖方向可检查，测试可局部运行，新人入口清晰。
- 性能影响：无。
- 风险：中，改动量大但机械；建议在 DATA-1 之后或之前一次性完成。

## DATA-5 Provider[T] 泛型与 Hist/Live 两个 Provider 的继承关系不清，建议改为组合加策略
- 优先级：P1；工作量：M
- 证据：`Provider[T]`（provider.go:88）是持有 holders map、读写锁、`opMu` 的泛型壳，`HistProvider`（:303-800）和 `LiveProvider`（:997-1360）各自实现 `SubWarmPairs`/`UnSubPairs`/`LoopMain`/`DataSourceCatalog()`，签名相同但逻辑分叉；`IProvider` 接口只有 4 个方法。`warmJobs`、`collectMarketWarmupCallbacks` 里还有 `deadlock.Mutex` 的局部使用（provider.go:261）。
- 问题：泛型参数 T 只在两种实现里分别取 `IHistDataFeeder`/`IDataFeeder`，泛型带来的复用有限，却让类型签名难读（`Provider[IDataFeeder]` 作为接收者，Go 语法上是参数化名而非具体类型，令人误解）。
- 理想终态：`FeederSet`（holders、warm、订阅差分，与模式无关）加 `Driver` 接口（`Drive(ctx)`），回测 Driver 是堆调度，实盘 Driver 是 mailbox 消费。`Provider = FeederSet + Driver`，预热逻辑只有一份。去掉泛型。
- 收益：减少约 300 行；回测/实盘的预热行为不再分叉。
- 性能影响：中性。
- 风险：中。

## DATA-6 进程级全局状态与测试注入变量
- 优先级：P2；工作量：S-M
- 证据：
  - data：`sourceDefinitions`（source_catalog.go:47）、`refSeriesSynced sync.Map`（refseries_runner.go:99，按 storage identity 做 key，说明作者已意识到它跨 Runtime）、`deferOpenBuckets`（feeder.go:988，仅测试用开关）、四个 `*LivePollInterval` 包级变量（funding_rate_source.go:20 等）。
  - goods：`filterRegistry`、`producerRegistry`（均加 RWMutex）、`catalogRefs sync.Map`（以 weak.Pointer 为 key 缓存 RefData）、`scriptFilterHost atomic.Pointer`。
  - exg：`nameClientOrderCaps`（client_order.go:47，deadlock.Mutex 保护的全局 map）。
  - 注册表（factory）属于 init-time 注册，可保留，但上面其余几类是运行期状态或测试开关。
- 问题：与 Runtime 隔离的设计目标（RuntimeDeps 不读进程全局）不一致；`refSeriesSynced` 的 key 拼接是在全局表里手工做隔离。
- 理想终态：
  1. `refSeriesSynced`、`catalogRefs`、`nameClientOrderCaps` 挪成 Runtime 持有的字段。
  2. 轮询间隔、`deferOpenBuckets` 改为构造期 option（`SourceOptions{PollInterval}`），测试通过 option 注入。
  3. `scriptFilterHost` 作为 `goods.RuntimeDeps.ScriptHost` 字段传入，删除全局安装函数。
  4. 保留 init-time 的 factory 注册表，但标注为"只读定义"。
- 收益：多 Runtime 并存时不再有隐式共享；测试并行更安全。
- 性能影响：无。
- 风险：低。

## DATA-7 go-deadlock 用于生产热路径互斥
- 优先级：P2；工作量：S
- 证据：data/spider.go:172-180（`lockBarState`、`lockBarLasts`、`PairSubs.m`）、common.go:19、ws_loader.go:51、provider.go:261、exg/client_order.go:48。`deadlock.Mutex` 每次加解锁记录 goroutine 栈和持有关系（调试库，开销明显高于 sync.Mutex）。biz 的基准里已经显式 `deadlock.Opts.Disable = true`，说明开销已被感知。
- 问题：spider 的 `watchKLines` 回调每条 ws 消息会拿 `lockBarLasts` 两次，是高频路径。
- 理想终态：生产代码统一 `sync.Mutex`；死锁检测改用构建 tag（`-tags deadlock` 时把别名指向 go-deadlock），一个 `internal/lock` 包提供 `lock.Mutex` 别名。
- 收益：spider 和 ingress 路径锁开销下降，且不丢失调试能力。
- 性能影响：正向。
- 风险：低。

## DATA-8 Spider 的 Miner 里四套 watch 模板重复，应抽象成 Stream[T]
- 优先级：P2；工作量：M
- 证据：spider.go `watchTrades`(645)、`watchPrices`(699)、`watchOdBooks`(745)、`watchKLines`(807-943) 都是同一个模板：`PairSubs.GetNewSubs` → `exchange.WatchXxx` → `retryWaits` 成败登记 → `setStatus` → `workers.Add` → goroutine 读 channel（`readSpiderBatch` 或直接 select）→ `Broadcast`，退出时 defer 复位状态。约 300 行里 70% 重复。`watchKLines` 的 `handleSubKLines` 还内嵌 EMA、`NumSet` 统计和告警，职责混杂。
- 理想终态：`type stream[T any] struct{ subs *PairSubs; watch func(pairs []string)(chan T, error); encode func(T)(topic, payload); name string }`，统一处理订阅、重试、状态、worker 生命周期、退出清理；kline 的间隔监控抽成独立 `gapMonitor`。新增一类行情（如 funding/OI 推送）只写 `watch` 与 `encode` 两个函数。
- 收益：约减 200 行，新增数据类型是加一个声明而非复制 100 行。
- 性能影响：中性。
- 风险：低。

## DATA-9 订阅 Plan 与 Live 安装生命周期（subscription_plan.go 1181 行）和 live_generation 应收敛
- 优先级：P2；工作量：M
- 证据：subscription_plan.go 1181 行含计划编译、预热校验（`warmupLive`/`verifiedLiveWarmup`）、安装状态机（`SubscriptionInstallation`，`prepareLivePlan` 113 行）、`activate` 冲刷 pending；live_generation.go 355 行再做一轮 provider 代际创建、`isolateSubscriptionDeps`（复制各市场品种与场所别名）。`IsolatedSubscriptions` 布尔值渗入 feeder（feeder.go:73、88 等多处 `isolated` 分支）。
- 问题：隔离靠"复制 deps"和 feeder 内的 isolated 分支实现，使 feeder 逻辑里出现"假如处于隔离订阅则允许乱序、保留较新的 WaitBar"一类特例。
- 理想终态：隔离订阅就是一个独立的 `FeederSet` + 独立 assembler 实例（DATA-1/5 完成后天然成立），feeder 内删除 `isolated` 判断；`SubscriptionInstallation` 用显式状态机（Planned→Warming→Verified→Active→Closed）表示，每个转移一个函数，拆成 plan.go / install.go / warmup.go。
- 收益：feeder 的特例分支消失，状态机可单测。
- 性能影响：中性。
- 风险：中。

## DATA-10 goods 过滤器接口三层包装
- 优先级：P2；工作量：S-M
- 证据：`IFilter.Filter`（types.go:16）加 `RuntimeFilter.FilterWithRuntimeDeps` 加私有 `filterWithRuntimeDeps`，在 filters.go 里每种过滤器都有三个同名方法，其中 `Filter(symbols, ts)` 仅返回 `errNeedRuntime`（出现 20 次，filters.go 13 次、fin_filter 2、membership 5）。filters.go 900 行，混有 Age/Volume/Price/RateOfChange/Correlation/Volatility/Spread/Block/Offset/Shuffle 十种过滤器和成交量统计辅助（`symbolVols`、`loadBars`、`stakeAmount`）。goods.RuntimeDeps 约 15 个字段，与 data.RuntimeDeps 在语义上重叠（Core/Clock/Config/Symbols/Storage/Markets/Exchange）。
- 理想终态：
  1. 单一接口 `Filter.Apply(ctx *FilterContext, pairs []string, timeMS int64) ([]string, error)`，删除无 deps 的旧入口与 `errNeedRuntime`。
  2. filters.go 按类别拆成 filter_volume.go、filter_price.go、filter_stat.go（相关性、波动率）、filter_list.go（block、offset、shuffle），共享辅助移入 `bars.go`。
  3. `FilterContext` 复用 DATA-4 中定义的小接口，不再另造一个 RuntimeDeps。
- 收益：约减 150 行样板，新增过滤器只需实现一个方法。
- 性能影响：无（选币为低频路径）。
- 风险：低。

## DATA-11 exg 包把"交易所适配外壳"和"市场/日历/规则装配"混在一起
- 优先级：P2；工作量：M
- 证据：exg 3016 行，含 `VenueExchange`（venue.go，30 多个 notSupported 转发方法）、`BotExchange` 能力探测（ext.go）、`Markets`/`MarketCtx`（market.go 756 行，市场装配、账户映射、规则补丁、日历 ID）、`CalendarSyncer/Loader`（calendar_sync.go 547 行，把 banexg 日历变成 calendar.Calendar）、`rulespec.go`（banexg.TradeRules 到 rule 包的映射表）。`Capability[T]` 通过逐层 unwrap（ext.go:45-75）找能力，调用点分散。
- 问题：
  - `VenueExchange` 把新式 `banexg.Venue` 适配成旧式 `BanExchange` 全接口，大量方法只是返回 not supported，是兼容层。
  - exg 既是适配层又是装配层，依赖方向容易反转（goods、data 均依赖 exg）。
- 理想终态：
  1. banexg 侧提供按能力拆分的小接口（`OHLCVFetcher`、`OHLCVWatcher`、`Trader`、`FundingSource`、`CalendarSource`、`RuleSource`），banbot 一律按能力获取（`exg.Capability[T]`），淘汰全能 `BanExchange` 和 `VenueExchange` 适配层。该改动落在 banexg（符合"禁止在 banbot 写交易所特化"原则）。
  2. exg 拆成 `venue`（能力获取）、`market`（Markets/MarketCtx）、`calendarsync`、`rulemap` 四个包。
  3. `data.DataSource` 的内置源（funding、OI、price kline）改为依赖具体能力接口，扩展新市场（股票、期货、外汇）时只需实现对应能力。
- 收益：新增市场类型不再需要实现 40 个方法；能力缺失在编译期或注册期暴露，而不是运行期 `NotSupported`。
- 性能影响：无（非热路径）。
- 风险：高，涉及 banexg 联动。

## DATA-12 calendar 包：Bar 系和 Bucket 系两套并行 API 应统一
- 优先级：P2；工作量：M
- 证据：calendar 导出方法 40+：grid.go 的 `Align/BarEnd/NextBar/PrevBar/BarCount/BarsBack/Slot/SlotDone/BarOpen/FirstBar/BarsAhead…`（毫秒 tfMS 口径）与 bucket.go 的 `Bucket/NextBucket/PrevBucket/BarsBetween/ExpectedBars/StartOfBars`（秒 tfSecs 口径）并存，grid 通过 `c.session(tfMS)` 转换后再委托 bucket；Full-day 另有 `FullDay` 单例和 `Full()` 分支。已有 bench_test.go，说明性能受到关注。
- 问题：同一概念两套单位（ms/secs）、两套命名，调用方（data、orm、strat）必须选择；每次 grid 调用多一层 `session()` 转换和 `NextBucket` 三返回值。
- 理想终态：
  1. 对外只暴露一套以 `TF`（强类型 `type TF struct{ms int64}`）为参数的 API，`TF` 在订阅期预解析，内部持有 `*tfIndex` 指针，热路径免去 `index(tfSecs)` 的 map/锁查找。
  2. `Full()` 日历提供内联的算术快速路径（`ts - ts%tfMS`），不进入 index。
  3. `Calendar.Bind(tf) Grid` 返回绑定了周期的轻量对象，`grid.BarEnd(start)`、`grid.Next(start)`。feeder 在构造时 Bind 一次。
- 收益：API 面积减半；feeder 每 bar 少 2-3 次 index 查找。
- 性能影响：正向，保持包纯净。
- 风险：中，调用点多（需全仓替换）。

## DATA-13 rule 与 pricing 保持现状为主，仅需小调整
- 优先级：P2；工作量：S
- 证据：rule/ruleset.go 846 行，`build` 函数 152 行；profile 通过 `embed.FS` 加载 yaml（需 yaml.v3，是 rule 唯一外部依赖，也与"纯 stdlib"表述略有出入，文档应写明）。pricing 各文件 ≤453 行，只依赖标准库，结构清晰。
- 理想终态：
  - rule 的 `build` 拆成"解析 → 校验 → 展开 → 冻结"四个纯函数；yaml 解码留在 `rule/profile` 子包，核心 `rule` 包只处理 Go 结构体，使 rule 主体真正纯 stdlib。
  - pricing 不动。
- 收益：纯净性约束可被编译器验证。
- 性能影响：无。
- 风险：低。

---

## 不建议改动
1. 不要移除或收窄 `DataSeries.Values map[string]any`，也不要引入 typed OHLCV 快速路径；DATA-2 的收益全部来自减少克隆、锁和间接调用，不碰数据模型。
2. 不要在回测里用多 goroutine 加速 feeder（provider.go:858 注释已说明更慢且结果略不一致）；堆调度保持单线程，确定性优先。
3. `BarPriority` 哈希排序（issue 112）保持原样，仅按 DATA-2 缓存比较键。
4. calendar、pricing 的现有算法和测试（含 bench）不改，只做 API 收敛（DATA-12）。
5. 注册表式的数据源 factory 和过滤器 factory 保持 init-time 注册，只是不再向其中塞运行期状态。
6. 不要为统一 DB 路径而弱化 QuestDB 可见性等待、表替换前校验（AGENTS.md 规则）；data/ 内对 QuestDB 的写后读逻辑不应简化。
7. 回测里 `deferOpenBucket`（合并未闭合桶以减少逐根合成）是一个有效的性能优化，应在 DATA-1 中原样保留为 assembler 的批量合成策略。
