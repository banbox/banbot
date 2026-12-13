# core 包

core 包提供了系统核心的数据结构、常量和错误定义。

## 运行态

任务级可变核心状态由 `core.State` 表示，并由 `runtime.Runtime` 在创建任务时持有。它包含运行模式和环境、交易对与市场状态、订单簿、任务性能以及该任务自己的取消信号。组件通过 Runtime 注入的具体状态或依赖投影访问这些数据；任务的市场取 `State.Markets() []MarketRef`（按标签排序，创建任务时设定一次），交易对、禁入时间、订单簿和任务性能只有 `*State` 方法，没有包级变量。

包级只保留进程级内容：`Ctx`、`SysLang`、`Version`/`UIVersion`。它们对整个进程生效，不提供任务间隔离；运行模式与环境（`core.Mode`、`core.EnvKind`，经 `State.Mode()`、`IsLive()`、`IsBacktest()`、`IsReal()` 读取）以及 `NetDisabled()`、`ConcurNum()`、`NumTaCache()`、`ParallelOnBar()` 没有包级变量，只在 `core.State` 上，构造时由 `core.NewState(parent, opts...)` 的 Option（`WithMode`、`WithEnv`、`WithNetDisable`、`WithConcurNum`、`WithNumTaCache`、`WithParallelOnBar`、`WithLogger`、`WithMarkets`、`WithStartAt`）固定，读取不加锁。

## 核心结构体

### Param
参数配置结构体，用于定义和管理系统中的参数值，特别适用于超参数搜索场景。

字段说明：
- `Name string` - 参数名称
- `VType int` - 参数值类型，可以是：
  - `VTypeUniform(0)` - 均匀线性分布
  - `VTypeNorm(1)` - 正态分布
- `Min float64` - 参数最小值
- `Max float64` - 参数最大值
- `Mean float64` - 均值（在正态分布类型时有效）
- `IsInt bool` - 是否为整数类型
- `Rate float64` - 正态分布的比率参数，默认为1。值越大，随机值越趋向于Mean

### PerfSta
策略性能统计结构体，用于记录某个策略针对所有交易标的的统计信息。

字段说明：
- `OdNum int` - 订单数量
- `LastGpAt int` - 上次执行聚类的订单数量
- `Splits *[4]float64` - 分割点数组，用于性能分组
- `Delta float64` - 对总利润进行对数处理前的乘数

### JobPerf
任务性能结构体，用于记录策略在特定品种（sid）和时间周期上的表现。

字段说明：
- `Num int` - 订单数量
- `TotProfit float64` - 总利润
- `Score float64` - 开单倍率，小于1表示需要减少开单量，最低为 `PrefMinRate`(0.001)；开单金额按此倍率缩放（`GetAmount(amount float64) float64`），最小开单量由品种规则集（手数/最小名义金额）决定

## State 的市场与品种状态 {#state}

`core.State` 中与品种相关的状态全部以 sid（`orm.Instrument.ID`，`int32`）为键；同一代码在两个市场是两个 sid。

### MarketRef
任务中一个已配置市场的身份，纯数据（日志、报告、Web 载荷使用）；实时市场上下文（场所会话、账户）是 `market.MarketCtx`。

- `Label string` - 市场标签（`markets` 配置的键）
- `Profile string` - 规则档案
- `DataVenue string` - 数据场所 id
- `TradeVenue string` - 交易场所 id，空表示仅研究/回测
- `Type string` - 场所内的市场类型，空表示场所默认

`State.Markets() []MarketRef` 按标签排序、创建任务时设定一次；`MarketRefs()`、`MarketLabels() []string`、`MarketRef(label string) (MarketRef, bool)` 读取。

### 品种准入与禁入
- `Pairs []int32`、`SetPairs(pairs, additionalAllowed []int32)`、`PairEnabled(sid int32) bool`、`AdmissionPairs() []int32`、`SetAdmissionPair(sid int32, enabled bool)`：任务当前的品种集合与下单准入
- `SetPairBanUntil(sid int32, untilMS int64)`（非正值清除）、`IsPairBanned(sid int32, nowMS int64) bool`、`BannedPairs() []int32`：品种禁入时间
- `SetNoEnterUntil(account string, untilMS int64)`（非正值清除）、`NoEnterUntilFor(account string) (int64, bool)`：账户级禁止开单时间
- `SetStrategyTimeFrame(strategy string, sid int32, timeframe string)`、`StrategyTimeFrame(strategy string, sid int32) (string, bool)`：策略在某品种上选定的周期
- `AddTfPairHits(timeFrame string, sid int32, count int)`、`DrainTfPairHits() map[string]map[int32]int`：按周期与 sid 统计收到的K线数
- `GetOdBook(sid int32) (*banexg.OrderBook, bool)`、`SetOdBook(sid int32, book *banexg.OrderBook)`：订单簿缓存
- `OnExit(call func())`：注册该任务的退出回调，`Stop()` 之后注册会立即执行；`OnExitCtx(call shutdown.Hook)` 注册带关停 ctx 并返回 error 的回调。回调按注册的逆序执行，单个失败不跳过其余

## 核心功能方法

### State.Sleep
`(s *State) Sleep(d time.Duration) bool` 带有中断检查的休眠；`NewStateWith(opts...)` 在无需父 context 时创建状态。`Fail(err)` 记录首个致命后台错误并取消 context，`Fault() error` 读取它。

参数：
- `d time.Duration` - 休眠时长

返回：
- `bool` - 是否被中断(true表示正常休眠完成，false表示被中断)

## 性能统计方法

性能统计归属任务的 `*core.State`，以下均为其方法。

### State.PerfSta
`(s *State) PerfSta(strategy string) *PerfSta` 获取策略性能统计信息；`SetPerfSta(strategy string, sta *PerfSta)` 写入。

参数：
- `strategy string` - 策略名称

返回：
- `*PerfSta` - 性能统计对象

### State.JobPerf
`(s *State) JobPerf(key string) *JobPerf` 按 `KeyStratSidTf` 生成的键读取任务性能（返回副本）；`SetJobPerf(key string, perf *JobPerf)` 写入，`PerformanceSnapshot()` 返回两张表的副本。

### State.DumpPerfs
`(s *State) DumpPerfs(outDir string)` 导出该任务的性能统计数据到文件。

参数：
- `outDir string` - 输出目录路径

## 工具方法

### IsFiat
判断是否为法币代码。

参数：
- `code string` - 货币代码

返回：
- `bool` - 是否为法币

### KeyStratSidTf
`KeyStratSidTf(stagy string, sid int32, tf string) string` 生成一个任务性能记录的键 `<策略>_<sid>_<周期>`；sid 是品种身份，同一代码在两个市场各有一条记录。

参数：
- `stagy string` - 策略名称
- `sid int32` - 品种 sid
- `tf string` - 时间周期

返回：
- `string` - 组合后的键名

### MarshalYaml
将对象序列化为YAML格式。

参数：
- `v any` - 要序列化的对象

返回：
- `[]byte` - 序列化后的字节数组
- `error` - 错误信息

### FormatPairGroups
按键分组格式化交易对用于日志，交易对原样输出，不解析品种。

参数：
- `items map[string][]string` - 待分组的项目

- `doSort bool` - 是否排序（会原地排序输入切片）

返回：
- `string` - 分组结果的字符串表示

### SplitSymbol

`SplitSymbol(pair string) (base, quote, settle, identifier string)` 按 `/`、`:`、`-` 解析通用符号，例如 `BTC/USDT:USDT`。交易所特殊符号使用绑定的交易所解析能力，不要据此推断交易所身份。

### SplitDigits
`SplitDigits(s string) []string` 按非数字字符切分，返回其中连续数字段，如 `"2006-01-02"` 得到 `["2006","01","02"]`。

## 数值工具

### Ema
指数移动平均。`NewEMA(alpha float64) *Ema` 创建；`Update(val float64) float64` 更新并返回当前值：当前值为 0 时直接取 `val` 作为首值，否则 `Val = Val*(1-alpha) + val*alpha`；输入为 NaN/Inf 时返回 NaN 且不更新。`Reset()` 清零。

### NumSet
按时间桶收集多个 key 的数值。`NewNumSet(alignUnit int64, callback func(int64, map[string]float64)) *NumSet` 创建；`Update(stamp int64, key string, val float64)` 把 `stamp` 按 `alignUnit` 对齐，进入新的时间桶时用上一桶的时间戳和数据调用 `callback`。

## 参数生成方法

### PNorm
创建正态分布参数。

参数：
- `min float64` - 最小值
- `max float64` - 最大值

返回：
- `*Param` - 参数对象

### PNormF
创建带有均值和比率的正态分布参数。

参数：
- `min float64` - 最小值
- `max float64` - 最大值
- `mean float64` - 均值
- `rate float64` - 比率

返回：
- `*Param` - 参数对象

### PUniform
创建均匀分布参数。

参数：
- `min float64` - 最小值
- `max float64` - 最大值

返回：
- `*Param` - 参数对象

## 订单相关方法

### IsLimitOrder
判断是否为限价单。

参数：
- `t int` - 订单类型

返回：
- `bool` - 是否为限价单

### VenueOrderType
`VenueOrderType(odType string) (string, bool)` 把 banbot 的订单类型换成 banexg 订单类型及是否 post-only；`OdTypeLimitMaker`（`"limit_maker"`）换为 `banexg.OdTypeLimit` 加 post-only。

## 常量

- 运行模式/环境：`RunModeLive/BackTest/Data/Other`、`RunEnvProd/Test/DryRun`
- 方向：`OdDirtShort(-1)`、`OdDirtBoth(0)`、`OdDirtLong(1)`；订单类型：`OrderTypeEmpty/Market/Limit/LimitMaker`
- 复权：`AdjNone(1)`、`AdjFront(2)`、`AdjBehind(3)`
- websocket 订阅：`WsSubKLine`、`WsSubDepth`、`WsSubTrade`
- 退出标签 `ExitTag*`：含 `ExitTagRoll`（`roll`，连续合约持仓移到下一合约）、`ExitTagExpiryGuard`（`expiry_guard`，合约到期前 N 个交易日平仓）、`ExitTagExpiry`（`expiry`，账本在到期时了结）、`ExitTagExercise`（`exercise`）、`ExitTagRedeem`（`redeem`）、`ExitTagStopLoss`、`ExitTagTakeProfit`、`ExitTagTrailingStop`、`ExitTagLiquidation`、`ExitTagPairDel` 等
- 回测爆仓原因：`LiquidationMargin`（`margin_liquidation`）、`LiquidationEquityDepleted`（`equity_depleted`）

## 系统控制方法

### KillSwitch
Agent 写操作总闸，是一个实例（`NewKillSwitch() *KillSwitch`），由进程根对象（`entry.Root`）创建并经 `rtenv.Env.Kill` 交给它名下的全部 Runtime：同一进程根下任一账户触发都停止全部 Agent 写入，独立的进程根（测试、嵌入宿主）互不影响。`(*KillSwitch).Trip(reason, by) KillSwitchState` 停止 Agent 驱动的真实账户写入（重复调用保留首次的原因与时间），`Reset(by)` 恢复，`State()` 与 `Tripped()` 读取，`Subscribe(fn func(KillSwitchState))` 订阅变化（回调同步执行，不得阻塞，无退订）。nil 开关永远不会触发。`KillSwitchState{On, Reason, By, AtMS}`。

## 相关职责

价格读写属于 marketstate：使用 Runtime.Market.Prices 的 PriceState 方法（GetPriceSafeExpAt/SetPriceAt/SetPricesAt，明确 nowMS，按 sid 或 `*orm.Instrument` 寻址），爬虫K线推送进度使用 Runtime.Market.PairCopied。策略分组打印使用 Runtime.Strategies（`strat/engine` 的 State）的 `PrintStratGroups()`。CountDigit(text string) int 在 core，统计字符串中的 Unicode 数字字符。

State 管理 admission/performance/cancel（见 [State 的市场与品种状态](#state)）；Runtime 注入具体 state。见[marketstate](marketstate.md)、[runtime](runtime.md)。嵌入式宿主可用 `NewState(parent context.Context, opts ...Option) (*State, *errs.Error)` 创建独立状态，`State` 提供 `Context()`、`Done()`、`Sleep(d)`、`Stop()`、`Close()`。
