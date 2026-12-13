# strat 包

strat 包提供了交易策略相关的功能定义和实现。

## 主要结构体

### TradeStrat
交易策略的核心结构体，定义了策略的基本属性和行为。

公开字段：
- `Name string` - 策略名称
- `Version int` - 策略版本号
- `WarmupNum int` - 预热所需的K线数量
- `OdBarMax int` - 回测查找未完成持仓最多向前模拟的bar数，默认500；`run_policy.order_bar_max`优先
- `MinTfScore float64` - 最小时间周期质量，默认0.75
- `WsSubs []WsSub` - websocket 推送订阅：`WsSub{Kind: strat.WsKline|WsTrade|WsDepth, Pairs}`，`Pairs` 为空表示当前品种；推送进入 `OnData`（`DataRoleLive/Trades/Depth`）
- `DrawDownExit bool` - 是否启用回撤退出
- `HedgeOff bool` -关闭合约双向持仓
- `BatchInOut bool` - 是否在主周期 `OnData(RoleMain)`/`OnBar` 后批量执行入场/出场
- `BatchInfo bool` - 是否在辅助周期 `OnData(RoleInfo)` 后执行批量处理
- `StakeRate float64` - 相对基础金额开单倍率
- `StopLoss float64` - 此策略打开所有订单的默认止损比率（不带杠杆）
- `StopEnterBars int` - 限价入场单超时K线数
- `OrderOnRotation string` - 品种被轮换移出后的旧任务：`open`表示有订单时仍允许继续开单；平仓与否见`pairmgr.pos_on_rotation`
- `EachMaxLong int` - 每个交易对最大做多订单数，-1表示禁用
- `EachMaxShort int` - 每个交易对最大做空订单数，-1表示禁用
- `TimeFrames string` - 逗号分隔的时间周期；`RunTimeFrames` 为空时拆分后作为允许运行的周期
- `RunTimeFrames []Timeframe` - 允许运行的时间周期；未提供时使用当前 Runtime 配置快照中的默认周期
- `RefineTF Refine` - 策略默认的订单撮合周期：`strat.RefineTo("5m")`、`RefineSplit(12)`、`RefineRange(3, 6)`；`run_policy[].refine_tf`显式配置时优先
- `Outputs []string` - 策略输出的文本文件内容，每个字符串是一行
- `Policy *config.RunPolicyConfig` - 策略运行配置
- `SignalMaxDelaySecs int32` - 此策略推送信号的最大跟单延迟秒数，0 使用 `signal_push.max_delay_secs`；单个订单可用 `EnterReq.Infos["max_delay_secs"]` 覆盖
- `OnDataSubs`: 声明 K 线扩展列或自定义时序数据订阅
- `OnData`: 单一数据入口 `func(s *StratJob, ev *DataEvent)`，`DataEvent{*DataFields, Role, Symbol, Env, Trades, Depth, Row, View}`；`Role` 为 `DataRoleMain`（主周期）、`DataRoleInfo`（辅助 K 线）、`DataRoleCustom`（自定义时序）、`DataRoleDerived`（派生表达式序列）、`DataRoleTrades`（逐笔）、`DataRoleDepth`（盘口）或 `DataRoleLive`（实时 K 线，可能未收盘）；事件由任务复用，仅在回调内有效
- `OnBar`: 主周期 K 线的语法糖；设置后主周期事件交给它，其余事件仍进 `OnData`

没有辅助或自定义订阅时直接赋值 `OnData`。需要过滤时使用 `RouteData(DataHandlers{...})` 按角色分别处理事件。`OnData` 与 `OnBar` 可同时配置。`TradeStrat` 由 `Spec`（声明式配置，可序列化）与 `Handlers`（回调）内嵌组成，字面量写作 `TradeStrat{Spec: strat.Spec{...}, Handlers: strat.Handlers{...}}`。同一个 `StratJob` 的回调在同一 goroutine 内串行，不同任务可并行。

### StratJob
策略任务实例，负责执行具体的交易操作。

公开字段：
- `Strat *TradeStrat` - 所属策略
- `Env *ta.BarEnv` - K线环境
- `Entrys []*EnterReq` - 入场请求列表
- `Exits []*ExitReq` - 出场请求列表
- `LongOrders []*ormo.InOutOrder` - 做多订单列表
- `ShortOrders []*ormo.InOutOrder` - 做空订单列表
- `Ins *orm.Instrument` - 当前运行的品种（`Ins.ID` 即 sid；同一代码在两个市场是两个品种、两个任务）
- `Facts().Mapped() *orm.Instrument` - 连续合约任务当前生效的真实合约（非连续合约即 `Ins`，首根 bar 前为 `nil`）；订单带 `SignalSid()/SignalSymbol()`，`Orders().Close` 与 `ExitReq.SignalSid` 按信号品种过滤，见[连续合约](../guide/strat_custom.md#continuous)
- `TimeFrame string` - 当前运行的时间周期
- `Account string` - 当前任务所属账号
- `TPMaxs map[int64]float64` - 订单最大盈利时价格
- `OrderNum int` - 所有未完成订单数量
- `EnteredNum int` - 已完全/部分入场的订单数量
- `CheckMS int64` - 上次处理信号的时间戳，13位毫秒
- `LastBarMS int64` - 上一根K线的结束时间戳，13位毫秒
- `MaxOpenLong int` - 最大开多数量，0不限制，-1禁止开多
- `MaxOpenShort int` - 最大开空数量，0不限制，-1禁止开空
- `CloseLong bool` - 是否允许平多
- `CloseShort bool` - 是否允许平空
- `ExgStopLoss bool` - 默认true，止损作为条件单提交到交易所；false时不预挂条件单，改为本地价格监控（回测与实盘均生效），`CallbackPct`追踪止损同理
- `LongSLPrice float64` - 开仓时默认做多止损价格
- `ShortSLPrice float64` - 开仓时默认做空止损价格
- `ExgTakeProfit bool` - 默认true，止盈作为条件单提交到交易所；false时改为本地价格监控
- `LongTPPrice float64` - 开仓时默认做多止盈价格：`EnterReq`未指定`TakeProfit/TakeProfitVal`时使用，指定`TakeProfits`时忽略；须高于入场价
- `ShortTPPrice float64` - 开仓时默认做空止盈价格，须低于入场价
- `IsWarmUp bool` - 当前是否处于预热状态
- `More interface{}` - 策略自定义的额外信息
- `DataHub`: 按 `(source, sid, timeframe)` 缓存最新事件和窗口数据

公开方法（开平仓与止损止盈方法的用法见[策略指南](../guide/strat_custom.md)）：
- 顶层：`Enter(side, opts...)`、`Exit(opts...)`（选项式下单）、`Data(sub *DataSub) *DataFields`（订阅数据视图，`sub.Ins`为空时取当前品种）、`Position(dirt float64, enterTag string) float64`、`IsLive()`、`IsBacktest()`、`IsRealLive()`、`NowMS()`。
- 四个分面，均为持有任务指针的小值视图（零分配、访问器可内联）：`Orders()`、`Feeds()`、`Facts()`、`Wallet()`。
- `Orders()`：`Open(req *EnterReq) *errs.Error`、`Close(req *ExitReq) *errs.Error`、`CanOpen(short bool) bool`、`Count(dirt float64) int`、`List(dirt float64) []*ormo.InOutOrder`、`AvgPrice(dirt float64, enterTag string) float64`、`AvgCost(odList ...*ormo.InOutOrder) float64`、`SetStopLoss(dirt float64, args *ormo.ExitTrigger) *errs.Error`、`SetTakeProfit(...)`（`args`为nil取消；`dirt`为0（双向）且同时持有多空订单时panic）、`Lists()`、`On(symbol string)`、`RollEntry(od *ormo.InOutOrder, qty, priceRatio float64) *errs.Error`。用法见[策略指南](../guide/strat_custom.md)。
- `Feeds()`：`Ref(symbol, timeframe string, warmupNum ...int) *DataSub`（只读K线参考订阅；`symbol`为空或`_cur_`为当前品种；省略`warmupNum`取`TradeStrat.WarmupNum`；包级`NewRefKlineSub(s, symbol, timeframe, warmupNum...)`等价）、`Env(symbol, timeframe string) *ta.BarEnv`（参考行情的同步K线环境，首根K线到达前为nil）、`Derive(tf, expression string, aliases ...Legs) *DataSub`（派生表达式序列订阅，`Legs` 为 `map[string]string`，把别名映射到品种）、`Fin(sub *DataSub) *FinView`、`RefFin(symbol, statement, period string, fields ...string) *DataSub`（时点基本面，包级`FinSub(statement, period string, fields ...string) *DataSub`声明，见[自定义数据](../guide/custom_data.md)）、`TmpEnv(...)`。
- `Facts()`：`Rules() Rules`、`Cal() *calendar.Calendar`、`TradingDay() (int32, bool)`、`IsOpen() bool`、`Exposure() (Exposure, bool)`（品种规则、交易日历与持仓事实，见下文[通用事实](#facts)；`kit.MinutesSinceOpen/MinutesToClose` 见下）；`Continuous() bool`、`Mapped() *orm.Instrument`、`RollPolicy() string`、`ContractSymbols() []string`（连续合约任务）；`Option() (OptionFacts, bool)`、`OptionChain(q catalog.OptionChainQuery) ([]catalog.OptionContract, error)`、`Bond() (*BondView, bool, error)`、`YieldCurve(ins *orm.Instrument, atMS int64) (*pricing.Curve, *errs.Error)`（期权/债券：`OptionFacts.Price/Greeks/ImpliedVol/Intrinsic`、`BondView.AccruedPct/Yield/CleanPrice/ModifiedDuration/Convexity/CarryPct`）。
- `Wallet()`：`Equity() float64`（账户权益，余额+浮动盈亏，账户基础货币；预热或账户读数未就绪时回退为初始资金/默认开单金额，不会为0或NaN）、`Available() float64`（可用余额/保证金，不可用时为0）、`Drawdown() float64`（相对运行以来权益峰值的回撤比例，`[0,1]`，预热期为0）、`MarginMode() string`。
- `kit.OpeningRange(s *StratJob, anchorMinutesUTC, rangeMinutes int) OpeningRangeSnapshot`、`kit.OpeningRangeWithOpts(s *StratJob, anchorMinutesUTC, rangeMinutes int, opts OpeningRangeOptions) OpeningRangeSnapshot`、`kit.SessionRange(s *StratJob, startMinUTC, endMinUTC int) SessionRangeSnapshot` —— 以上会话算法在 `strat/kit` 包中，是以`*StratJob`为首参的纯函数
- `kit.PrevDayOHLC(s *StratJob, anchorMinutesUTC int) (PrevOHLC, bool)`、`kit.PrevNDaysStats(s *StratJob, anchorMinutesUTC, nDays int) (PrevNDaysSummary, bool)`（`nDays`为1~366）
- `kit.DualThrustBands(s *StratJob, anchorMinutesUTC, nDays int, k1, k2 float64) (upper, lower, dayOpen float64, ok bool)`
- `kit.RBreakerLevels(s *StratJob, anchorMinutesUTC int) (RBreakerSnap, bool)`、`kit.RBreakerLevelsBy(s *StratJob, anchorMinutesUTC int, f1, f2, f3 float64) (RBreakerSnap, bool)`
- 引擎侧方法（`ProcessRuntimeOrders`、`ExecutionSnapshot`、`PendingEntryCount`、`SetData`、`InitBar`、`BeginOrderProcessing`、`IsWarmUpState`、`OrderCounts` 等）不在 `StratJob` 上，由 biz/runtime 通过 `engine.Of(job)`（`github.com/banbox/banbot/strat/engine`，其 `Eng()` 返回逐 bar 内核；内核由 internal 令牌守卫，其它模块不可达）调用，策略不应使用。预热状态用字段 `IsWarmUp`。

日内方法的锚点为UTC当日分钟数，状态按任务独立、无未来函数：区间在`Ready`/`Completed`之前`High/Low`等为0；`Applicable=false`表示周期不适用（1d及以上、与区间未对齐，或周期粗于区间且未开启`AllowSingleBarFallback`）。

### 通用事实：Rules / Exposure / Event {#facts}

以下设施不含任何市场分支，同一策略代码在加密货币、美股、A股、期货上原样运行，差异只来自配置与规则集。

`Rules`（`job.Facts().Rules()` 的返回值，只读副本）：

| 字段 | 含义 |
| --- | --- |
| `Known bool` | 品种有规则集；为 false 时其余字段是中性值 |
| `ShortAllowed bool` | 可以开空；为 false 时 `Orders().Open(Short)` 被拒（`no_short`） |
| `SellLockDays int` | T+N 的 N：买入的数量 N 个交易日后可卖，0 = 当日可卖 |
| `Lot, QtyStep, MinQty, MinNotional, Tick float64` | 手数、数量步长、最小数量、最小名义金额、最小价位 |
| `Multiplier float64`、`Inverse bool`、`Fractional bool` | 每单位价值、币本位、是否允许不足一手 |
| `AdjustableLeverage bool`、`MaxLeverage float64` | 杠杆是否由调用方选择；最大杠杆（0 未知） |
| `PriceLimit bool`、`LimitUpPct, LimitDownPct float64` | 涨跌停锁价及常规涨跌幅 |

`Exposure`（`job.Facts().Exposure()`，读账户账本，而非策略自己的订单列表；真实账户无账本时 `ok=false`）：`Long`、`Short` 为 `PositionSide{Qty, Sellable, Today, Yesterday, AvgCost, Unrealized, UnrealizedBase}`（`Sellable` 已扣除 T+N 锁定与挂单占用；`Unrealized` 为结算币，`UnrealizedBase` 为基础货币），另有 `Currency`（结算币）、`Base`（基础货币）、`Mark`、`BaseKnown`，以及方法 `Net()`。

日历：`Cal()` 返回品种自己的交易日历（全天候市场为 `calendar.FullDay`）；`TradingDay()` 返回当前 bar 所属交易日（YYYYMMDD，日历所在时区）；`IsOpen()` 市场是否开盘；`MinutesSinceOpen()` 当前 bar 结束时刻距当日开盘的分钟数；`MinutesToClose()` 距当日最后收盘（半日市为提前收盘）的分钟数，收盘 bar 为 0；全天候与非交易日 `ok=false`。

`Event`（`TradeStrat.OnEvent(s, evt)` 的参数，回测与实盘同序同内容，预热 bar 不投递）：

| 字段 | 含义 |
| --- | --- |
| `Kind EventKind` | `EvtSessionOpen`（交易日开盘）、`EvtSessionClose`（收盘）、`EvtDayRoll`（新交易日）、`EvtCorpAction`（除权除息，价位已重标，历史随后重放）、`EvtContractRoll`（连续合约换月，`Corp.PrevSubIns/SubIns` 为旧/新合约）、`EvtSuspend` / `EvtResume`（停牌/复牌）、`EvtOrderRejected`（入场或出场被拒） |
| `TimeMS int64`、`Day int32` | 边界时刻；会话/日事件的交易日 |
| `Corp *orm.AdjEvent` | `EvtCorpAction` / `EvtContractRoll` 的调整事件 |
| `Reject *Rejection` | `EvtOrderRejected`：`Reason`（见下）、`Enter`、`Short`、`Tag`、`OrderID`、`Cost`（基础货币）、`Qty`、`Price`、`Msg` |

每根主 bar 的投递顺序：排队的拒单、`EvtDayRoll`、`EvtSessionOpen`、`EvtSuspend/EvtResume`、`OnData/OnBar`、`EvtSessionClose`；`EvtCorpAction/EvtContractRoll` 在跨越除权/换月的那根 bar 之前投递。拒单原因 `Rejection.Reason`：规则集码 `below_lot`、`below_min_qty`、`below_min_notional`、`no_short`、`not_sellable`、`exceeds_sellable`、`suspended`、`close_only`、`limit_up`、`limit_down`、`bad_input`，以及框架码 `fx_unavailable`（基础货币换不成结算币）、`value_unavailable`（账户无法估值）、`insufficient_funds`、`rounds_to_zero`（金额舍入为零）。每种原因计入 `State.RejectCounts()` 并出现在回测报告中；`Orders().Open` 只对格式错误的请求返回错误，业务拒绝统一走 `EvtOrderRejected`。

内置示例：`examples:ma_cross`（均线交叉，只用通用 API）与 `examples:quality_stock`（基本面+会话时段+T+1 可卖量的股票示例），源码见 `strat/examples`，配置见 `doc/config.yml` 示例 5。

### DataSub
时序数据订阅信息。

公开字段：
- `Source string` - 数据源名称；空值等同 `kline`
- `Ins *orm.Instrument` - 绑定标的
- `TimeFrame string` - 数据源基础周期
- `WarmupNum int` - 初始化预热数量
- `Fields []string` - 需要读取的字段
- `SeriesFields []string` - 维护为`banta.Series`的字段，并自动加入读取投影；详见[自定义时序数据](../guide/custom_data.md)

### DataHub
运行时数据缓存。`Get(tf, source, sid)` 返回处理后的 `DataFields`，`AllReady()` 判断当前事件时间上应闭合的全部订阅是否已经更新。自定义数据的订阅和消费示例请参阅[自定义时序数据](../guide/custom_data.md)。

`OnBatchJobs` 仅接收主周期任务，并由 `BatchInOut` 开启；辅助周期任务进入 `OnBatchInfos`，由 `BatchInfo` 开启。

### JobEnv
在OnBatchInfos中表示某个额外品种数据的job

公开字段：
- `Job *StratJob` - 策略任务实例
- `Env *ta.BarEnv` - 指标运行环境
- `Sid int32` - 品种 sid（`OnBatchInfos` 的 map 键）
- `Symbol string` - 品种显示名
- `Data *DataFields` - 派生序列批次的字段视图

### BatchState / BatchMap

`BatchState` 持有单个 trader 的批量队列和回测批次时间。使用 `NewBatchState` 创建实例，`AddTask` 入队（任务键由 `BatchTaskKey(sid int32, info bool)` 生成）、`TakeReady(currMS, deterministic) ([]BatchReady, int)` 取出到期批次、`PendingCount` 查询、`Reset` 清空。所有回测均使用确定性批次顺序：同一根K线内主批次 jobs 按 `BarPriority(barMS, symbol, seed)` 的中性哈希顺序排列（不是品种字母序；无有效K线时间时才按品种键排序），种子取配置 `bt_bar_order_seed`（默认0），也可用 `SetBarOrderSeed(seed uint64)` 在该实例上指定，`BarOrderSeed() (uint64, bool)` 读取。实盘批次不保证顺序；资金竞争时应自行按策略得分排序。

`func BarPriority(barMS int64, symbol string, seed uint64) uint64` 返回品种在某根K线时间下的中性、可复现优先级（越小越先），可在回调中用于排序时的平局裁决。

`BatchMap` 是队列内部的一个时间周期任务组，不是进程共享的市场状态。

公开字段：
- `Map map[string]*JobEnv` - 任务映射
- `TFMSecs int64` - 时间周期毫秒数
- `ExecMS int64` - 执行批量任务的时间戳，每收到新的标的，推迟几秒；超过DelayBatchMS未收到，开始执行

### PairSub
交易对订阅信息。

公开字段：
- `Pair string` - 品种代码，或 `label@symbol` 指定市场
- `Market string` - 可选的市场标签；未指定时先在任务自身品种的市场查找，再查任务的其他市场（多个市场都有该代码时报错并要求指定标签）
- `TimeFrame string` - 时间周期
- `WarmupNum int` - 预热数量

### EnterReq
开仓请求结构体。

公开字段：
- `CommandID string` - 稳定请求身份；事件回调可派生。幂等执行取决于订单管理器。
- `Tag string` - 入场信号（必填）
- `StratName string` - 策略名称
- `Short bool` - 是否做空
- `OrderType int` - 订单类型
- `Limit float64` - 限价单入场价格，指定时订单将作为限价单提交；与`Stop`同时设置时为Stop-Limit入场
- `Stop float64` - 入场触发价（不是止损），做多订单时价格上涨到触发价才入场（做空相反）
- `OCOGroup string` - OCO挂单组标识：组内任一挂单入场成交后，同（品种、策略、组）其余未成交挂单被撤销
- `CostRate float64` - 开仓倍率，默认按配置1倍，用于计算LegalCost（基础货币金额 = 默认开单金额 × CostRate）
- `RiskRate float64` - 单笔止损亏损占`Wallet().Equity()`的比例，`[0,1]`；未指定`Amount`/`LegalCost`且有止损价时，`LegalCost = Wallet().Equity() × RiskRate ÷ (|入场价-止损价| ÷ 入场价)`，受杠杆（现货1倍）和`max_stake_amt`封顶；无止损时退回默认开单金额×`CostRate`
- `LegalCost float64` - 本单花费，**账户基础货币（`base_currency`）金额**，与品种的计价/结算币无关；框架按汇率、乘数（含反向合约）、保证金与规则集的手数/步长换算成数量；指定时忽略CostRate
- `Leverage float64` - 杠杆倍数，仅规则集为可调杠杆（`Rules().AdjustableLeverage`）的品种有效，其他品种忽略
- `Amount float64` - 入场标的数量（股数/币数/合约张数），指定时不再按金额换算，但仍须落在品种的手数/步长上（否则被拒）
- `StopLossVal float64` - 入场价格到止损价格的距离，用于计算StopLoss
- `StopLoss float64` - 止损触发价格；默认在交易所提交止损条件单，`ExgStopLoss=false`时仅本地监控
- `StopLossLimit float64` - 止损触发后的限价（0为市价）；`StopLoss`为0时同时作为触发价
- `StopLossRate float64` - 止损退出比例，0表示全部退出，需介于(0,1]之间
- `StopLossTag string` - 止损原因
- `TakeProfitVal float64` - 入场价格到止盈价格的距离，用于计算TakeProfit
- `TakeProfit float64` - 止盈触发价格；默认在交易所提交止盈单，`ExgTakeProfit=false`时仅本地监控
- `TakeProfitLimit float64` - 止盈触发后的限价（0为市价）；`TakeProfit`为0时同时作为触发价
- `TakeProfitRate float64` - 止盈退出比率，0表示全部退出，需介于(0,1]之间
- `TakeProfitTag string` - 止盈原因
- `TakeProfits []TakeProfitTarget` - 多级阶梯止盈；不能与`TakeProfit`/`TakeProfitVal`/`TakeProfitLimit`同时使用，设置后`LongTPPrice/ShortTPPrice`不再生效
- `StopBars int` - 入场限价单超过多少个bar未成交则取消
- `ClientID string` - 用于设置提交到交易所的ClientOrderID尾部部分。
- `ActivationPrice float64` - 追踪止损激活价格，0为立即生效；仅`CallbackPct>0`时有效
- `CallbackPct float64` - 追踪止损回撤百分比（单位%，1.5即1.5%），0关闭，非零须在`[0.05, 50]`内；实盘优先使用交易所原生追踪单，不支持或被拒绝时降级为本地监控
- `Infos map[string]string` - 用于保存到订单的额外信息
- `Log bool` - 失败时自动记录日志

`Stop` 与 `Limit` 同时设置为 Stop-Limit 入场：价格触及 `Stop` 后以 `Limit` 挂限价单，`Stop` 已被当前价越过时直接按 `Limit` 挂限价单。`OrderType` 为 `core.OrderTypeMarket` 时不能设置 `Limit`。`StopLossVal`/`TakeProfitVal` 是价格差而非比例。预热期间不会入队；返回 nil 不代表已经成交。`Orders().Close` 仅排队；特定方向的有利侧限价退出会转成订单止损限价，而不是立即成交。

### TakeProfitTarget
阶梯止盈的一级。

公开字段：
- `Price float64` / `Val float64` / `Rate float64` - 三选一（须大于0）：绝对触发价；距入场成交均价的价差；相对入场成交均价的比例。同时给出时`Price`优先，其次`Val`；`Price`须位于盈利方向
- `Limit float64` - 触发后的限价，0为市价
- `ExitRate float64` - 本级平掉初始仓位的比例，`(0,1]`；仅一级且为0时按1处理；各级之和不得超过1
- `MoveSLToBreakeven bool` - 本级成交后，把剩余仓位的止损收紧到不差于入场价（不放宽更紧的止损）
- `Tag string` - 本级退出原因

各级按距入场价由近到远依次触发。

### ExitReq
平仓请求结构体。

公开字段：
- `CommandID string` - 稳定请求身份；相同ID和内容的请求重放时不会重复提交
- `Tag string` - 退出信号
- `StratName string` - 策略名称
- `EnterTag string` - 只退出入场信号为EnterTag的订单
- `Dirt int` - 方向(core.OdDirt*)，多/空/双向；零值即双向。同时持有多空订单且设置`Limit`时必须显式指定
- `OrderType int` - 订单类型
- `Limit float64` - 限价单退出价格，指定时订单将作为限价单提交
- `ExitRate float64` - 退出比率，默认100%即所有订单全部退出
- `Amount float64` - 要退出的标的数量，指定时ExitRate无效
- `OrderID int64` - 只退出指定订单
- `UnFillOnly bool` - True时只退出尚未入场的部分
- `FilledOnly bool` - True时只退出已入场的订单
- `Force bool` - 是否强制退出
- `Log bool` - 失败时自动记录日志
- `SignalSid int32` - 只退出属于该连续品种的订单（`InOutOrder.SignalSid()`），0 不限

## 策略管理相关方法

策略实例、任务、订单订阅和评分都属于任务的 `*engine.State`（`github.com/banbox/banbot/strat/engine`，`Runtime.Strategies`，依赖中为 `deps.Strategies`）；包级只有策略注册表（`RegisterStrategy`/`AddStratGroup`），`engine.NewState()` 在创建时对已注册工厂取快照。`engine.NewStateWithEnv(env *rtenv.Env)` 创建并绑定任务共享的 Env；`LoadJobs`、`ExitJobs`、`FireOdChange`、`CalcPairTfScores` 等入口是 `*State` 的方法，核心状态与品种目录取自 Env，品种的场所由其所在市场决定。任务与指标环境以 `EnvKey{Sid int32, TF string}` 为键（`Key(ins, tf)` 构造），辅助任务以 `JobKey{Strat, Sid, TF}` 为键；同一代码在两个市场是两个 sid。

### State.NewStrategy
`(state *State) NewStrategy(pol *config.RunPolicyConfig) *TradeStrat` 在该状态的缓存中创建交易策略实例；状态为 nil 或策略参数被拒绝时 panic。`NewStrategyChecked(pol) (*TradeStrat, *errs.Error)` 改为返回 BadConfig 错误。`CheckPolicy(pol *config.RunPolicyConfig) *errs.Error` 只校验配置。

参数：
- `pol *config.RunPolicyConfig` - 策略运行配置

返回：
- `*TradeStrat` - 交易策略实例

### State.Get
`(s *State) Get(sid int32, stratID string) *TradeStrat` 根据品种 sid 和策略ID获取策略实例。

参数：
- `sid int32` - 品种 sid（`orm.Instrument.ID`）
- `stratID string` - 策略ID

返回：
- `*TradeStrat` - 交易策略实例，如果不存在则返回 nil

### State.GetStratPerf
`(s *State) GetStratPerf(sid int32, stratID string) *config.StratPerfConfig` 获取策略性能配置；策略未单独配置时取该状态的配置快照。

参数：
- `sid int32` - 品种 sid
- `stratID string` - 策略ID

返回：
- `*config.StratPerfConfig` - 策略性能配置

### AddStratGroup
添加策略组。

参数：
- `group string` - 策略组名称
- `items map[string]FuncMakeStrat` - 策略创建函数映射

## 订单管理相关方法

### State.JobMaps
`(s *State) JobMaps(account string) map[EnvKey]map[string]*StratJob` 获取指定账户的所有策略任务（副本）；只读遍历可用 `JobMapsView(account)`，返回的映射不得修改。单个键用 `JobMap(account, key)` / `JobMapView(account, key)`。

参数：
- `account string` - 账户名称

返回：
- `map[EnvKey]map[string]*StratJob` - 按（sid、周期）和策略名分组的任务映射

### State.InfoJobMap
`(s *State) InfoJobMap(account string) map[string]map[JobKey]*StratJob` 获取指定账户的信息策略任务（副本）；只读遍历可用 `InfoJobMapView(account)`。

参数：
- `account string` - 账户名称

返回：
- `map[string]map[JobKey]*StratJob` - 按订阅键和 `JobKey` 分组的信息任务映射

### State.AddOdSub
`(s *State) AddOdSub(acc string, cb FnOdChange)` 添加订单变更订阅。

参数：
- `acc string` - 账户名称
- `cb FnOdChange` - 订单变更回调函数

### FireOdChange
`FireOdChange(state *State, acc string, od *ormo.InOutOrder, evt int)` 触发订单变更事件。

参数：
- `state *State` - 所属任务的策略状态
- `acc string` - 账户名称
- `od *ormo.InOutOrder` - 订单对象
- `evt int` - 事件类型

## 性能计算相关方法

### CalcJobScores
`CalcJobScores(strategyState *State, coreState *core.State, orderState *ormo.OrderState, account string, sid int32, tf, stgy string) *errs.Error` 计算策略任务得分；三个状态任一为 nil 时返回错误。

参数：
- `account string` - 账户名称
- `sid int32` - 品种 sid
- `tf string` - 时间周期
- `stgy string` - 策略名称

返回：
- `*errs.Error` - 错误信息

### CalcJobPerfs
计算策略任务性能。

参数：
- `cfg *config.StratPerfConfig` - 性能配置
- `p *core.PerfSta` - 性能统计对象
- `perfs []*core.JobPerf` - 性能数据列表

### CalcDrawDownExitRate
计算回撤退出比率。

参数：
- `maxChg float64` - 最大变化率

返回：
- `float64` - 计算得到的退出比率

## 系统管理相关方法

### LoadStratJobs
`LoadStratJobs(strategyState *State, runtimeState *core.State, symbols *catalog.Catalog, pairs []*orm.Instrument, tfScores map[int32]map[string]float64, orderStates ...*ormo.OrderState) (Warms, map[string][]*ormo.InOutOrder, *errs.Error)` 把策略任务加载到所属任务的策略状态；策略状态及其订单状态必须提供。

参数：
- `pairs []*orm.Instrument` - 品种列表
- `tfScores map[int32]map[string]float64` - 按 sid 的时间周期得分映射，可由 `CalcPairTfScores(state, symbols, exchange, pairs)` 得到

返回：
- `Warms` - 即 `map[int32]map[string]int`：每个 sid 各周期所需的预热K线数
- `map[string][]*ormo.InOutOrder` - 按账户的订单映射
- `*errs.Error` - 错误信息

### ExitStratJobs
`ExitStratJobs(strategyState *State)` 退出该状态下的所有策略任务。

## 因子引擎集成

TradeStrat 是时序域，因子图和组合在 factor/runner。

[因子 API](factor.md) / [指南](../guide/factor.md)

## 回调与任务方法

```go
OnStartUp     func(s *StratJob)
OnDataSubs    func(s *StratJob) []*DataSub
OnData        func(s *StratJob, ev *DataEvent)
OnBar         func(s *StratJob)
OnSymbols     func(items []string) []string
OnCheckExit   func(s *StratJob, od *ormo.InOutOrder) *ExitReq
OnOrderChange func(s *StratJob, od *ormo.InOutOrder, chgType int)
OnEvent       func(s *StratJob, evt *Event)
OnBatchJobs   func(jobs []*StratJob)
OnBatchInfos  func(tf string, jobs map[int32]*JobEnv)
OnPostApi     FnOnPostApi
OnShutDown    func(s *StratJob)
OnStratExit   func()
```

`OnEvent` 事件类型：`EvtSessionOpen/SessionClose/DayRoll/CorpAction/ContractRoll/Suspend/Resume/OrderRejected`；`evt.Reject.Reason` 为拒单原因码（`no_short`、`below_lot`、`not_sellable`、`suspended`、`fx_unavailable`、`insufficient_funds` 等），同时计入 `RejectCounts()`；预热期不投递。`EnterReq` 的金额均为账户基础货币。`job.Facts().Rules()/Cal()/IsOpen()/TradingDay()/Exposure()` 提供品种规则、日历与持仓事实。

`OnOrderChange` 的 `chgType` 为 `OdChgNew`、`OdChgEnter`、`OdChgEnterFill`、`OdChgExit`、`OdChgExitFill`、`OdChgOrderChanged`（真实订单被确认、修改或撤销，无成交）。

**未成交即终止的订单**：`Orders().Open` 返回 `nil` 表示订单已创建；之后若它未成交就结束，`OnOrderChange` 会收到 `OdChgExitFill`（`od.Enter.Filled == 0`，`od.ExitTag` 为原因），同时账本拒绝仍以 `EvtOrderRejected` 投递，两者都会送达。原因标签：成交时账本拒绝（`insufficient_funds` 为 `force_exit`，其余如 `below_lot`、`below_min_notional`、`limit_up`、`suspended` 为 `fatal_err`；`od.Reject()` 为拒绝码）、限价入场超时 `ent_expire`、OCO 败者 `oco_cancel`、策略自己撤销未成交入场则为其 `ExitReq.Tag`。实盘 Hub 路径对齐（Hub 丢弃/被 owner 拒绝/超时撤销的入场同样只触发 `OdChgExitFill`），共享账户路径的真实订单撤销/拒绝触发 `OdChgOrderChanged`。因此用“待成交标志”的策略应在 `OdChgEnterFill` 与 `OdChgExitFill` 两种事件上清除标志。

其他回调：`OnPairInfos func(s *StratJob) []*PairSub`；另有`GetDrawDownExitRate CalcDDExitRate`和`PickTimeFrame PickTimeFrameFunc`。

以上为回调字段签名，省略其他配置字段。`OnData` 与 `OnBar` 可同时设置。用 `RouteData(DataHandlers{Main: ..., Info: ..., Custom: ..., Derived: ...})` 区分事件；事件的 `DataFields` 已更新。`DataSub` 是 `orm.Subscription` 的别名。

`job.Data(sub)` 返回订阅视图，`DataHub.Get(tf, source, sid)` 返回相同身份的数据；未到达时应检查 nil。`RawValue(name) (any, bool)` 区分缺失与显式 NULL，`Series(name)` 提供数值指标窗口。不要把自定义字段统一转成 float64。

`job.Enter(side, opts...)`、`Exit(opts...)`（选项式下单，选项为值类型：`Tag/Amount/Cost/Notional/Risk/Leverage/Limit/Stop/OCO/StopLoss/StopLossDist/TakeProfit/TakeProfitDist/Trail/OnSide/EnterTag/Rate/...`，尺寸选项至多一个，冲突返回参数错误）、`job.Orders().Open(req)`、`CloseOrders(req)`（结构体形式）、`SetAllStopLoss(dirt, trigger)`、`SetAllTakeProfit(dirt, trigger)` 均返回 `*errs.Error`。`ProcessRuntimeOrders()` 返回 `(entered, exited []*ormo.InOutOrder, err *errs.Error, bound bool)`，只处理当前 job 的请求；bound=false 表示未绑定显式 Runtime。不要直接追加 Entrys/Exits。跨事件读取执行状态可用 `ExecutionSnapshot()`，其中订单指针仍是借用。

`OnBatchJobs` 中的开平仓请求在回调后由框架自动提交（预热期除外）；`OnBatchInfos` 中的开平仓请求不会自动提交，只记录WARN。

`RegisterStrategy(name, factory)` 注册完整名称，`AddStratGroup` 注册分组。运行中任务从 `rt.Strategies.CollectJobs()` 或 `LookupJob(account string, key EnvKey, strategy string)` 获取。动态修改品种时必须在 `PairUpdateReq.StrategyState` 传入所属 `rt.Strategies`；参见[策略指南](../guide/strat_custom.md)。

### UpdatePairs
`engine.UpdatePairs(s *TradeStrat, req PairUpdateReq) (*PairUpdateResult, *errs.Error)` 在运行中增删品种。`PairUpdateReq{Strat, StrategyState, Core, Exchange, Add, Remove, CloseOnRemove, ForceAdd, Reason}`；`Add`/`Remove` 为品种代码（在该策略的每个市场中查找）或 `label@symbol`（指定市场）；`Strat`为空时取接收者，不等于接收者则返回错误。`PairUpdateResult{Added, Removed, Skipped, ExitOrders, Warnings}`。仅回测可用：实盘与 dry_run 的 execution 路径中品种在启动时固定，调用返回 `pair updates are not available in this runtime…` 错误。

### 批量调仓
`RebalanceBatchWeights(jobs []*StratJob, targetWeights map[int32]float64, opts BatchRebalanceOpts) BatchRebalanceResult` 在 `OnBatchJobs` 中把各任务的持仓调整到目标权重（键为 sid，值为占 `Wallet().Equity()` 的带符号名义比例：正为多、负为空、0 或缺省为平仓）：先平仓/减仓释放保证金，再按金额从大到小开仓/加仓。`BatchRebalanceOpts{Tag, DriftThreshold, MaxGrossExposure, StopLossRate, TakeProfitRate, CallbackPct, Leverage, MinCost}`，`MinCost` 为账户基础货币金额。`InverseVolWeights(jobs []*StratJob, signals map[int32]float64, atrPeriod int, targetGross float64) map[int32]float64` 按 `1/NATR` 把方向信号换算为 `Σ|w| == targetGross` 的权重。

### 参数校验
策略构造函数中可用`pol.Require(cond bool, msg string)`和`pol.Requiref(cond bool, format string, args ...any)`校验参数；不满足时该策略构造失败并按BadConfig（配置错误）报告，不会被缓存，普通运行时错误不会被改写为配置错误。
