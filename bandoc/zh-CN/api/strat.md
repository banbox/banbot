---
title: "strat 包"
---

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
- `DrawDownExit bool` - 是否启用回撤退出
- `HedgeOff bool` -关闭合约双向持仓
- `StakeRate float64` - 相对基础金额开单倍率
- `StopLoss float64` - 此策略打开所有订单的默认止损，相对入场价的比率（不带杠杆）；单笔 `StopLoss`/`StopLossDist` 选项优先
- `TakeProfit float64` - 所有订单的默认止盈，相对入场价的比率；单笔 `TakeProfit`/`TakeProfitDist`/`TakeProfitLadder` 选项优先（阶梯止盈忽略它）
- `LocalStopLoss bool` - 止损改为本地价格监控，不在交易所预挂条件单（回测与实盘均生效，`Trail` 追踪止损同理）
- `LocalTakeProfit bool` - 止盈同理
- `StopEnterBars int` - 限价入场单超时K线数
- `OrderOnRotation string` - 品种被轮换移出后的旧任务：`open`表示有订单时仍允许继续开单；平仓与否见`pairmgr.pos_on_rotation`
- `EachMaxLong int` - 每个交易对最大做多订单数，-1表示禁用（唯一的单品种开仓数限制）
- `EachMaxShort int` - 每个交易对最大做空订单数，-1表示禁用
- `TimeFrames string` - 逗号分隔的时间周期；`RunTimeFrames` 为空时拆分后作为允许运行的周期
- `RunTimeFrames []Timeframe` - 允许运行的时间周期；未提供时使用当前 Runtime 配置快照中的默认周期
- `RefineTF Refine` - 策略默认的订单撮合周期：`strat.RefineTo("5m")`、`RefineSplit(12)`、`RefineRange(3, 6)`；`run_policy[].refine_tf`显式配置时优先
- `Outputs []string` - 策略输出的文本文件内容，每个字符串是一行
- `Policy *config.RunPolicyConfig` - 策略运行配置
- `SignalMaxDelaySecs int32` - 此策略推送信号的最大跟单延迟秒数，0 使用 `signal_push.max_delay_secs`；单个订单可用 `strat.Info("max_delay_secs", "...")` 覆盖
- `OnDataSubs func(s *StratJob) []*DataSub`: 唯一的数据订阅入口：K 线扩展列、自定义时序、其他周期/品种（`s.Feeds().Ref(symbol, timeframe, warmup...)`）、派生序列与 websocket 推送（`s.Feeds().Ws(strat.WsTrade|strat.WsDepth|strat.WsKline, pair)`，pair 为 `""` 或 `_cur_` 表示任务自身品种；推送订阅需要 `OnData`）
- `OnData`: 单一数据入口 `func(s *StratJob, ev *DataEvent)`，`DataEvent{*DataFields, Role, Symbol, Env, Trades, Depth, Row, View}`；`Role` 为 `DataRoleMain`（主周期）、`DataRoleInfo`（辅助 K 线）、`DataRoleCustom`（自定义时序）、`DataRoleDerived`（派生表达式序列）、`DataRoleTrades`（逐笔）、`DataRoleDepth`（盘口）或 `DataRoleLive`（实时 K 线，可能未收盘）；事件由任务复用，仅在回调内有效
- `OnBar`: 主周期 K 线的语法糖；设置后主周期事件交给它，其余事件仍进 `OnData`

`DataEvent` 的方法：`IsKline()`、`IsMain()`、`IsPush()`、`LiveBar() *banexg.Kline`。内嵌的 `DataFields` 提供 `DoneMS/TimeMS/Source/Sid/Symbol/TimeFrame/Closed/IsWarmUp` 字段与 `Float64/Int64/String/Raw/RawValue/RawValues/Has/Series(name)`、`BarEnv()`。

没有辅助或自定义订阅时直接赋值 `OnData`。需要过滤时使用 `RouteData(DataHandlers{...})` 按角色分别处理事件。`OnData` 与 `OnBar` 可同时配置。`TradeStrat` 由 `Spec`（声明式配置，可序列化）与 `Handlers`（回调）内嵌组成，字面量写作 `TradeStrat{Spec: strat.Spec{...}, Handlers: strat.Handlers{...}}`。同一个 `StratJob` 的回调在同一 goroutine 内串行，不同任务可并行。

### StratJob
策略任务实例，负责执行具体的交易操作。

公开字段：
- `Strat *TradeStrat` - 所属策略
- `Env *ta.BarEnv` - K线环境
- `Ins *orm.Instrument` - 当前运行的品种（`Ins.ID` 即 sid；同一代码在两个市场是两个品种、两个任务）
- `TimeFrame string` - 当前运行的时间周期
- `Account string` - 当前任务所属账号
- `More interface{}` - 策略为单个任务保存的自定义状态
- `DataHub`: 按 `(source, sid, timeframe)` 缓存最新事件和窗口数据

任务的其余状态（订单列表、计数、请求队列、开仓上限、预热标志、上一根K线时间、最优价格）均为私有，通过下面的分面读取。`Facts().Mapped() *orm.Instrument` 是连续合约任务当前生效的真实合约（非连续合约即 `Ins`，首根 bar 前为 `nil`）；订单带 `SignalSid()/SignalSymbol()`，`Exit` 按信号品种过滤，见[连续合约](../guide/strat_custom.md#continuous)。

公开方法（开平仓与止损止盈方法的用法见[策略指南](../guide/strat_custom.md)）：
- 顶层：`Enter(side, opts...)`、`Exit(opts...)`（选项式下单，见[下单选项](#order-options)）、`Data(sub *DataSub) *DataFields`（订阅数据视图，`sub.Ins`为空时取当前品种）、`Position(side Side, enterTag string) float64`、`IsLive()`、`IsBacktest()`、`IsRealLive()`、`IsWarmUp() bool`、`NowMS()`。
- 四个分面，均为持有任务指针的小值视图（零分配、访问器可内联）：`Orders()`、`Feeds()`、`Facts()`、`Wallet()`。
- `Orders()`：`CanOpen(short bool) bool`、`Count(side Side) int`、`PendingEntries() int` / `PendingExits() int`（`Enter` / `Exit` 已排队、尚未提交的请求数）、`List(side Side) []*ormo.InOutOrder`、`AvgPrice(side Side, enterTag string) float64`、`AvgCost(odList ...*ormo.InOutOrder) float64`、`SetStopLoss(side Side, args *ormo.ExitTrigger) *errs.Error`、`SetTakeProfit(...)`（`args`为nil取消；`side`为`strat.Both`且同时持有多空订单时panic）、`Lists()`、`On(symbol string)`、`RollEntry(od *ormo.InOutOrder, qty, priceRatio float64) *errs.Error`。`side`取`strat.Long`、`strat.Short`或`strat.Both`；`Count(strat.Both)`为未完成订单数。用法见[策略指南](../guide/strat_custom.md)。
- `Feeds()`：`Ref(symbol, timeframe string, warmupNum ...int) *DataSub`（只读K线参考订阅；`symbol`为空或`_cur_`为当前品种；省略`warmupNum`取`TradeStrat.WarmupNum`；包级`NewRefKlineSub(s, symbol, timeframe, warmupNum...)`等价）、`Ws(kind WsKind, pair string) *DataSub`（websocket 推送：`WsTrade`、`WsDepth`、`WsKline`，推送以 `DataRoleTrades/Depth/Live` 进入 `OnData`）、`Env(symbol, timeframe string) *ta.BarEnv`（参考行情的同步K线环境，首根K线到达前为nil）、`Derive(tf, expression string, aliases ...Legs) *DataSub`（派生表达式序列订阅，`Legs` 为 `map[string]string`，把别名映射到品种）、`Fin(sub *DataSub) *FinView`、`RefFin(symbol, statement, period string, fields ...string) *DataSub`（时点基本面，包级`FinSub(statement, period string, fields ...string) *DataSub`声明，见[自定义数据](../guide/custom_data.md)）、`TmpEnv(...)`。
- `Facts()`：`Rules() Rules`、`Cal() *calendar.Calendar`、`TradingDay() (int32, bool)`、`IsOpen() bool`、`Exposure() (Exposure, bool)`（品种规则、交易日历与持仓事实，见下文[通用事实](#facts)；`kit.MinutesSinceOpen/MinutesToClose` 见下）；`Continuous() bool`、`Mapped() *orm.Instrument`、`RollPolicy() string`、`ContractSymbols() []string`（连续合约任务）；`Option() (OptionFacts, bool)`、`OptionChain(q catalog.OptionChainQuery) ([]catalog.OptionContract, error)`、`Bond() (*BondView, bool, error)`、`YieldCurve(ins *orm.Instrument, atMS int64) (*pricing.Curve, *errs.Error)`（期权/债券：`OptionFacts.Price/Greeks/ImpliedVol/Intrinsic`、`BondView.AccruedPct/Yield/CleanPrice/ModifiedDuration/Convexity/CarryPct`）。
- `Wallet()`：`Equity() float64`（账户权益，余额+浮动盈亏，账户基础货币；预热或账户读数未就绪时回退为初始资金/默认开单金额，不会为0或NaN）、`Available() float64`（可用余额/保证金，不可用时为0）、`Drawdown() float64`（相对运行以来权益峰值的回撤比例，`[0,1]`，预热期为0）、`MarginMode() string`。
- `kit.OpeningRange(s *StratJob, anchorMinutesUTC, rangeMinutes int) OpeningRangeSnapshot`、`kit.OpeningRangeWithOpts(s *StratJob, anchorMinutesUTC, rangeMinutes int, opts OpeningRangeOptions) OpeningRangeSnapshot`、`kit.SessionRange(s *StratJob, startMinUTC, endMinUTC int) SessionRangeSnapshot` —— 以上会话算法在 `strat/kit` 包中，是以`*StratJob`为首参的纯函数
- `kit.PrevDayOHLC(s *StratJob, anchorMinutesUTC int) (PrevOHLC, bool)`、`kit.PrevNDaysStats(s *StratJob, anchorMinutesUTC, nDays int) (PrevNDaysSummary, bool)`（`nDays`为1~366）
- `kit.DualThrustBands(s *StratJob, anchorMinutesUTC, nDays int, k1, k2 float64) (upper, lower, dayOpen float64, ok bool)`
- `kit.RBreakerLevels(s *StratJob, anchorMinutesUTC int) (RBreakerSnap, bool)`、`kit.RBreakerLevelsBy(s *StratJob, anchorMinutesUTC int, f1, f2, f3 float64) (RBreakerSnap, bool)`
- `strat.Bars(s) *BarHistory`、`strat.Local(s, key, mk func() any) any`：供 `strat/kit` 等 SDK 扩展包保存每任务的K线记录与状态，策略代码通常不需要。
- 引擎侧方法（`ProcessRuntimeOrders`、`ExecutionSnapshot`、`PendingEntryCount`、`SetData`、`InitBar`、`BeginOrderProcessing`、`OrderCounts`、`SubmitEnter/SubmitExit` 等）不在 `StratJob` 上，由 biz/runtime 通过 `engine.Of(job)`（`github.com/banbox/banbot/strat/engine`，其 `Eng()` 返回逐 bar 内核；内核由 internal 令牌守卫，其它模块不可达）调用，策略不应使用。`StratJob` 的导出方法仅有 `Data, Enter, Exit, Facts, Feeds, IsBacktest, IsLive, IsRealLive, IsWarmUp, NowMS, Orders, Position, Wallet`。

策略代码只导入稳定 import 集合（[自定义策略](../guide/strat_custom.md#sdk_imports)）；`strat/engine` 是引擎，不是作者接口。日志用 `github.com/banbox/banexg/log` 与 `go.uber.org/zap`：`log.Info/Warn/Error(msg, zap.String(...)…)`。

日内方法的锚点为UTC当日分钟数，状态按任务独立、无未来函数：区间在`Ready`/`Completed`之前`High/Low`等为0；`Applicable=false`表示周期不适用（1d及以上、与区间未对齐，或周期粗于区间且未开启`AllowSingleBarFallback`）。

### 通用事实：Rules / Exposure / Event {#facts}

以下设施不含任何市场分支，同一策略代码在加密货币、美股、A股、期货上原样运行，差异只来自配置与规则集。

`Rules`（`job.Facts().Rules()` 的返回值，只读副本）：

| 字段 | 含义 |
| --- | --- |
| `Known bool` | 品种有规则集；为 false 时其余字段是中性值 |
| `ShortAllowed bool` | 可以开空；为 false 时 `Enter(strat.Short, ...)` 被拒（`no_short`） |
| `SellLockDays int` | T+N 的 N：买入的数量 N 个交易日后可卖，0 = 当日可卖 |
| `Lot, QtyStep, MinQty, MinNotional, Tick float64` | 手数、数量步长、最小数量、最小名义金额、最小价位 |
| `Multiplier float64`、`Inverse bool`、`Fractional bool` | 每单位价值、币本位、是否允许不足一手 |
| `AdjustableLeverage bool`、`MaxLeverage float64` | 杠杆是否由调用方选择；最大杠杆（0 未知） |
| `Margined bool` | 按保证金持仓（合约）；全额品种为 false，忽略 `margin_mode` |
| `PriceLimit bool`、`LimitUpPct, LimitDownPct float64` | 涨跌停锁价及常规涨跌幅 |

`Exposure`（`job.Facts().Exposure()`，读账户账本，而非策略自己的订单列表；真实账户无账本时 `ok=false`）：`Long`、`Short` 为 `PositionSide{Qty, Sellable, Today, Yesterday, AvgCost, Unrealized, UnrealizedBase}`（`Sellable` 已扣除 T+N 锁定与挂单占用；`Unrealized` 为结算币，`UnrealizedBase` 为基础货币），另有 `Currency`（结算币）、`Base`（基础货币）、`Mark`、`BaseKnown`，以及方法 `Net()`。

日历：`Cal()` 返回品种自己的交易日历（全天候市场为 `calendar.FullDay`）；`TradingDay()` 返回当前 bar 所属交易日（YYYYMMDD，日历所在时区）；`IsOpen()` 市场是否开盘；`kit.MinutesSinceOpen(job) (float64, bool)` 当前 bar 结束时刻距当日开盘的分钟数；`kit.MinutesToClose(job) (float64, bool)` 距当日最后收盘（半日市为提前收盘）的分钟数，收盘 bar 为 0；全天候与非交易日 `ok=false`。

`Event`（`TradeStrat.OnEvent(s, evt)` 的参数，回测与实盘同序同内容，预热 bar 不投递）：

| 字段 | 含义 |
| --- | --- |
| `Kind EventKind` | `EvtSessionOpen`（交易日开盘）、`EvtSessionClose`（收盘）、`EvtDayRoll`（新交易日）、`EvtCorpAction`（除权除息，价位已重标，历史随后重放）、`EvtContractRoll`（连续合约换月，`Corp.PrevSubIns/SubIns` 为旧/新合约）、`EvtSuspend` / `EvtResume`（停牌/复牌）、`EvtOrderRejected`（入场或出场被拒）、`EvtRollClose`（换月时旧腿的平仓被推迟、强平或放弃） |
| `TimeMS int64`、`Day int32` | 边界时刻；会话/日事件的交易日 |
| `Corp *orm.AdjEvent` | `EvtCorpAction` / `EvtContractRoll` 的调整事件 |
| `Roll *RollClose` | `EvtRollClose`：`Stage`（`RollStageDeferred/Forced/Failed`）、`Reason`、`Try`、`Bars`、`OrderID`、`From`、`To`、`Tag`、`Short`、`Qty` |
| `Reject *Rejection` | `EvtOrderRejected`：`Reason`（见下）、`Enter`、`Short`、`Tag`、`OrderID`、`Cost`（基础货币）、`Qty`、`Price`、`Msg` |

每根主 bar 的投递顺序：排队的拒单、`EvtDayRoll`、`EvtSessionOpen`、`EvtSuspend/EvtResume`、`OnData/OnBar`、`EvtSessionClose`；`EvtCorpAction/EvtContractRoll` 在跨越除权/换月的那根 bar 之前投递；`EvtRollClose` 在任务的下一个投递点到达。拒单原因 `Rejection.Reason`：规则集码 `below_lot`、`below_min_qty`、`below_min_notional`、`no_short`、`not_sellable`、`exceeds_sellable`、`suspended`、`close_only`、`limit_up`、`limit_down`、`bad_input`，下单换算码 `fx_unavailable`（基础货币换不成结算币）、`value_unavailable`（账户无法估值）、`insufficient_funds`、`rounds_to_zero`（金额舍入为零），以及账本码 `session_closed`、`unknown_instrument`、`position_closed`、`expired`、`price_off_tick`、`no_margin_model`、`underlying_unavailable`。各码的含义见[拒单统计](../guide/reports.md#rejects)；完整闭集在代码中的单一来源是引擎侧的 `rule.RejectCodes()`（`market/rule`，每项为 `RejectCode{Code, Layer}`，`Layer` 为 `rule`、`sizing`、`ledger` 或 `roll`）。每种原因计入 `State.RejectCounts()` 并出现在回测报告中；`Enter` 只对格式错误的请求返回错误，业务拒绝统一走 `EvtOrderRejected`。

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

`OnBatchJobs` 仅接收主周期任务，设置它即开启主周期批量模式，各任务自己的入场/出场会保留到批量回调执行之后；辅助周期任务进入 `OnBatchInfos`，设置它即开启辅助周期批量处理。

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

### 下单选项 {#order-options}
下单只有一套词汇：`job.Enter(side, opts...)` 与 `job.Exit(opts...)`，`side` 为 `strat.Long` 或 `strat.Short`，每个选项都是 `strat` 包函数构造的值。同组选项互斥（数量：`Amount/Cost/Notional/Risk`；止损：`StopLoss/StopLossDist`；止盈：`TakeProfit/TakeProfitDist`），同时给出返回参数错误。预热期间不会入队；返回 nil 不代表已经成交。

入场选项（`Enter`）：
- `Tag(s)` - 入场信号（必填）
- `Amount(n)` - 入场数量（股、币、张）；不由金额推算，但必须落在品种的手数/步长网格上，否则被拒
- `Cost(rate)` - 相对默认开单金额的倍率（基础货币金额 = 默认开单金额 x rate），默认1倍
- `Notional(v)` - 本单花费，**账户基础货币（`base_currency`）**金额，与品种报价/结算币无关；框架按汇率、合约乘数（含反向合约）、保证金与手数/步长规则换算为数量
- `Risk(rate)` - 止损处承担的 `Wallet().Equity()` 比例，`[0,1]`；有止损价时开单金额 = `Wallet().Equity() x rate / (|入场价 - 止损价| / 入场价)`，受杠杆（现货1倍）与 `max_stake_amt` 约束；无止损时回退为默认开单金额 x `Cost`
- `Leverage(x)` - 杠杆倍数；仅对规则集允许调杠杆的品种（`Rules().AdjustableLeverage`）生效
- `Limit(price)` - 限价入场价；与 `Stop` 同时设置为 Stop-Limit 入场
- `Stop(price)` - 入场触发价（不是止损）：买单价格涨到该值入场（卖单相反）
- `OCO(group)` - OCO 挂单入场组：组内一单成交后，同（品种、策略、组）的其余未成交入场被撤销
- `StopLoss(price)`、`StopLossDist(dist)` - 止损触发价，或其距入场价的价差（价差而非比例）
- `StopLossLimit(price)` - 止损触发后的限价（0为市价）；未给止损价时也作为触发价
- `StopLossRate(rate)`、`StopLossTag(tag)` - 止损平仓比例 `(0,1]`（默认全平）与止损原因
- `TakeProfit(price)`、`TakeProfitDist(dist)`、`TakeProfitLimit(price)`、`TakeProfitRate(rate)`、`TakeProfitTag(tag)` - 止盈同理
- `TakeProfitLadder(rungs...)` - 由 `TakeProfitTarget` 组成的多级阶梯止盈；不能与其它止盈选项同时使用，且忽略 `Spec.TakeProfit`
- `Trail(activation, callbackPct)` - 追踪止损：激活价（0为立即激活）与回调百分比（单位%，1.5表示1.5%，范围`[0.05, 50]`）；实盘优先使用交易所原生追踪单，不支持或被拒时回退本地监控
- `StopBars(n)` - 入场单超过该K线数未成交则撤销。限价/Stop-Limit 入场单未设置时取 `stop_enter_bars`；只有触发价（`Stop`）、没有限价的纯 Stop 入场单同样生效，但只在显式设置 `StopBars` 时才会过期，不套用 `stop_enter_bars`
- `ClientID(id)` - 提交到交易所的 ClientOrderID 尾部
- `Info(k, v)` - 存入订单的附加字符串信息（可重复）
- `OrderType(t)` - 订单类型；`core.OrderTypeMarket` 时不能设置 `Limit`
- `CommandID(id)` - 稳定的请求标识；重放相同 ID 与载荷不会二次提交
- `Quiet()` - 失败时不自动记录日志

止损止盈的默认值来自 `Spec.StopLoss`、`Spec.TakeProfit`、`Spec.LocalStopLoss`、`Spec.LocalTakeProfit`，单笔选项优先。`Stop` 与 `Limit` 同时设置为 Stop-Limit 入场：价格触及 `Stop` 后以 `Limit` 挂限价单，`Stop` 已被当前价越过时直接按 `Limit` 挂限价单。

`strat.EnterReq` / `strat.ExitReq` 是引擎排队与写日志用的内部请求值（远程命令、批量再平衡、脚本意图与测试构造它们，经 `engine.Of(job).SubmitEnter(req)` / `SubmitExit(req)` 提交），策略不应使用。`strat.ResolveEnter(side, opts...)` / `ResolveExit(opts...)` 构造 `Enter`/`Exit` 将入队的请求。选项与请求字段对应：side -> `Short`，`Cost` -> `CostRate`，`Notional` -> `LegalCost`，`Risk` -> `RiskRate`，`StopLossDist` -> `StopLossVal`，`TakeProfitDist` -> `TakeProfitVal`，`TakeProfitLadder` -> `TakeProfits`，`Trail` -> `ActivationPrice`+`CallbackPct`，`Rate` -> `ExitRate`，`OnSide` -> `Dirt`，`UnfilledOnly` -> `UnFillOnly`，`Info` -> `Infos`，`Quiet` -> `Log=false`。

### TakeProfitTarget
阶梯止盈的一级。

公开字段：
- `Price float64` / `Val float64` / `Rate float64` - 三选一（须大于0）：绝对触发价；距入场成交均价的价差；相对入场成交均价的比例。同时给出时`Price`优先，其次`Val`；`Price`须位于盈利方向
- `Limit float64` - 触发后的限价，0为市价
- `ExitRate float64` - 本级平掉初始仓位的比例，`(0,1]`；仅一级且为0时按1处理；各级之和不得超过1
- `MoveSLToBreakeven bool` - 本级成交后，把剩余仓位的止损收紧到不差于入场价（不放宽更紧的止损）
- `Tag string` - 本级退出原因

各级按距入场价由近到远依次触发。

### 平仓选项
`job.Exit(opts...)` 仅排队退出意图；特定方向的有利侧限价退出会转成订单止损限价，而不是立即成交。
- `Tag(s)` - 退出信号
- `Amount(n)` - 目标退出数量，指定后 `Rate` 无效
- `Rate(r)` - 退出比例，默认100%全部退出
- `Limit(price)` - 限价退出价
- `OrderType(t)`、`CommandID(id)`、`Quiet()` - 同入场
- `EnterTag(s)` - 仅退出入场信号为该值的订单
- `OnSide(side)` - `strat.Long`、`strat.Short` 或 `strat.Both`（默认）；同时持有多空订单且设置 `Limit` 时必须显式指定
- `OrderID(id)` - 仅退出指定订单
- `UnfilledOnly()` / `FilledOnly()` - 仅退出未成交部分 / 仅退出已成交订单
- `Force()` - 强制退出

## 策略管理相关方法

本节及其后的订单管理、性能计算、系统管理各节是引擎 API（`strat/engine`，不在稳定 import 集合内），供嵌入宿主使用。策略实例、任务、订单订阅和评分都属于任务的 `*engine.State`（`github.com/banbox/banbot/strat/engine`，`Runtime.Strategies`，依赖中为 `deps.Strategies`）；包级只有策略注册表（`RegisterStrategy`/`AddStratGroup`），`engine.NewState()` 在创建时对已注册工厂取快照。`engine.NewStateWithEnv(env *rtenv.Env)` 创建并绑定任务共享的 Env；`LoadJobs`、`ExitJobs`、`FireOdChange`、`CalcPairTfScores` 等入口是 `*State` 的方法，核心状态与品种目录取自 Env，品种的场所由其所在市场决定。任务与指标环境以 `EnvKey{Sid int32, TF string}` 为键（`Key(ins, tf)` 构造），辅助任务以 `JobKey{Strat, Sid, TF}` 为键；同一代码在两个市场是两个 sid。

### State.NewStrategy
`(state *State) NewStrategy(pol *config.RunPolicyConfig) *TradeStrat` 在该状态的缓存中创建交易策略实例；状态为 nil 或策略参数被拒绝时 panic。`NewStrategyChecked(pol) (*TradeStrat, *errs.Error)` 改为返回 BadConfig 错误。包级函数 `engine.CheckPolicy(pol *config.RunPolicyConfig) *errs.Error` 只校验配置。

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

### State.FireOdChange
`(state *State) FireOdChange(acc string, od *ormo.InOutOrder, evt int)` 触发订单变更事件。

参数：
- `state *State` - 所属任务的策略状态
- `acc string` - 账户名称
- `od *ormo.InOutOrder` - 订单对象
- `evt int` - 事件类型

## 性能计算相关方法

### State.CalcJobScores
`(strategyState *State) CalcJobScores(orderState *ormo.OrderState, account string, sid int32, tf, stgy string) *errs.Error` 计算策略任务得分；三个状态任一为 nil 时返回错误。

参数：
- `account string` - 账户名称
- `sid int32` - 品种 sid
- `tf string` - 时间周期
- `stgy string` - 策略名称

返回：
- `*errs.Error` - 错误信息

### CalcJobPerfs（`strat/perf` 包）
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

### State.LoadJobs
`(strategyState *State) LoadJobs(pairs []*orm.Instrument, tfScores map[int32]map[string]float64, orderState *ormo.OrderState) (strat.Warms, map[string][]*ormo.InOutOrder, *errs.Error)` 把策略任务加载到所属任务的策略状态；策略状态及其订单状态必须提供。

参数：
- `pairs []*orm.Instrument` - 品种列表
- `tfScores map[int32]map[string]float64` - 按 sid 的时间周期得分映射，可由 `state.CalcPairTfScores(pairs)` 得到

返回：
- `Warms` - 即 `map[int32]map[string]int`：每个 sid 各周期所需的预热K线数
- `map[string][]*ormo.InOutOrder` - 按账户的订单映射
- `*errs.Error` - 错误信息

### State.ExitJobs
`(strategyState *State) ExitJobs()` 退出该状态下的所有策略任务。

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
OnCheckExit   func(s *StratJob, od *ormo.InOutOrder) []Opt
OnOrderChange func(s *StratJob, od *ormo.InOutOrder, chgType int)
OnEvent       func(s *StratJob, evt *Event)
OnBatchJobs   func(jobs []*StratJob)
OnBatchInfos  func(tf string, jobs map[int32]*JobEnv)
OnPostApi     FnOnPostApi
OnShutDown    func(s *StratJob)
```

`OnEvent` 的事件类型、每根 bar 的投递顺序与 `evt.Reject.Reason` 拒单原因码见[通用事实](#facts)；预热期不投递。

`OnPostApi` 的类型是 `func(caller *ApiCaller, msg map[string]interface{}, jobs map[string]map[string]*StratJob) error`，处理发给该策略的 `POST /api/strat_call` 以及仪表盘/MCP 的参数更新命令。`caller.User` 是通过认证的 API 用户名（或命令的发起者），`caller.Roles` 是调用方在 `jobs` 中各账户上的角色（账户 -> `trade`/`admin`；只带发起者的命令为空）；`msg` 是去掉令牌后的请求体，`jobs` 为账户 -> `品种_周期` -> job。策略得不到 API 令牌、客户端地址和其他账户的角色。

`OnOrderChange` 的 `chgType` 为 `OdChgNew`、`OdChgEnter`、`OdChgEnterFill`、`OdChgExit`、`OdChgExitFill`、`OdChgOrderChanged`（真实订单被确认、修改或撤销，无成交）。

**未成交即终止的订单**：`Enter` 返回 `nil` 表示订单已创建；之后若它未成交就结束，`OnOrderChange` 会收到 `OdChgExitFill`（`od.Enter.Filled == 0`，`od.ExitTag` 为原因），同时账本拒绝仍以 `EvtOrderRejected` 投递，两者都会送达。原因标签：成交时账本拒绝（`insufficient_funds` 为 `force_exit`，其余如 `below_lot`、`below_min_notional`、`limit_up`、`suspended` 为 `fatal_err`；`od.Reject()` 为拒绝码）、限价入场超时 `ent_expire`、OCO 败者 `oco_cancel`、策略自己撤销未成交入场则为其 `Exit` 的 `Tag`。实盘 Hub 路径对齐（Hub 丢弃/被 owner 拒绝/超时撤销的入场同样只触发 `OdChgExitFill`），共享账户路径的真实订单撤销/拒绝触发 `OdChgOrderChanged`。因此用“待成交标志”的策略应在 `OdChgEnterFill` 与 `OdChgExitFill` 两种事件上清除标志。

`OnCheckExit` 返回 nil 保留订单，否则返回 `Exit` 选项，如 `[]strat.Opt{strat.Tag("timeout"), strat.Rate(0.5)}`，引擎会把订单 ID 与方向强制为该订单。`OnShutDown` 在任务停止（品种被轮换移出或运行时关闭）时对每个任务运行一次，与 `OnStartUp` 对应。其他回调：`GetDrawDownExitRate CalcDDExitRate`和`PickTimeFrame PickTimeFrameFunc`。

以上为回调字段签名，省略其他配置字段。`OnData` 与 `OnBar` 可同时设置。用 `RouteData(DataHandlers{Main: ..., Info: ..., Custom: ..., Derived: ...})` 区分事件；事件的 `DataFields` 已更新。`DataSub` 是 `orm.Subscription` 的别名。

`job.Data(sub)` 返回订阅视图，`DataHub.Get(tf, source, sid)` 返回相同身份的数据；未到达时应检查 nil。`RawValue(name) (any, bool)` 区分缺失与显式 NULL，`Series(name)` 提供数值指标窗口。不要把自定义字段统一转成 float64。

`job.Enter(side, opts...)`、`Exit(opts...)`、`SetStopLoss(side, trigger)`、`SetTakeProfit(side, trigger)` 均返回 `*errs.Error`；数量选项至多一个，冲突返回参数错误。`engine.Of(job).ProcessRuntimeOrders()` 返回 `(entered, exited []*ormo.InOutOrder, err *errs.Error, bound bool)`，只处理当前 job 的请求；bound=false 表示未绑定显式 Runtime。跨事件读取执行状态可用 `ExecutionSnapshot()`，其中订单指针仍是借用。

`OnBatchJobs` 中的开平仓请求在回调后由框架自动提交（预热期除外）；`OnBatchInfos` 中的开平仓请求不会自动提交，只记录WARN。

`RegisterStrategy(name, factory)` 注册完整名称，`AddStratGroup` 注册分组。运行中任务从 `rt.Strategies.CollectJobs()` 或 `LookupJob(account string, key EnvKey, strategy string)` 获取。动态修改品种时必须在 `PairUpdateReq.StrategyState` 传入所属 `rt.Strategies`；参见[策略指南](../guide/strat_custom.md)。

### UpdatePairs
`engine.UpdatePairs(s *TradeStrat, req PairUpdateReq) (*PairUpdateResult, *errs.Error)` 在运行中增删品种。`PairUpdateReq{Strat, StrategyState, Core, Add, Remove, CloseOnRemove, ForceAdd, Reason}`；`Add`/`Remove` 为品种代码（在该策略的每个市场中查找）或 `label@symbol`（指定市场）；`Strat`为空时取接收者，不等于接收者则返回错误。`PairUpdateResult{Added, Removed, Skipped, ExitOrders, Warnings}`。仅回测可用：实盘与 dry_run 的 execution 路径中品种在启动时固定，调用返回 `pair updates are not available in this runtime…` 错误。

### 批量调仓
在 `strat` 包中，属于稳定 import 集合。

`RebalanceBatchWeights(jobs []*StratJob, targetWeights map[int32]float64, opts BatchRebalanceOpts) BatchRebalanceResult` 在 `OnBatchJobs` 中把各任务的持仓调整到目标权重（键为 sid，值为占 `Wallet().Equity()` 的带符号名义比例：正为多、负为空、0 或缺省为平仓）：先平仓/减仓释放保证金，再按金额从大到小开仓/加仓。`BatchRebalanceOpts{Tag, DriftThreshold, MaxGrossExposure, StopLossRate, TakeProfitRate, CallbackPct, Leverage, MinCost}`，`MinCost` 为账户基础货币金额。`InverseVolWeights(jobs []*StratJob, signals map[int32]float64, atrPeriod int, targetGross float64) map[int32]float64` 按 `1/NATR` 把方向信号换算为 `Σ|w| == targetGross` 的权重。

### 参数校验
策略构造函数中可用`pol.Require(cond bool, msg string)`和`pol.Requiref(cond bool, format string, args ...any)`校验参数；不满足时该策略构造失败并按BadConfig（配置错误）报告，不会被缓存，普通运行时错误不会被改写为配置错误。

## 其余稳定导出 {#stable-rest}

`strat` 与 `strat/kit` 中属于稳定 import 集合、上文未单独介绍的名称：

| 名称 | 说明 |
| --- | --- |
| `JobOrders`、`JobFeeds`、`JobFacts`、`JobWallet` | 四个分面的值类型，由 `Orders()/Feeds()/Facts()/Wallet()` 返回，无需自行构造 |
| `Side`（`Long`、`Short`、`Both`）、`Timeframe`（`string` 的别名）、`Refine`、`Legs`、`Warms`、`FnOnData`、`FuncMakeStrat` | 策略定义与回调使用的基础类型；`FuncMakeStrat` 是 `func(pol *config.RunPolicyConfig) *TradeStrat` |
| `NewDataSub(info *orm.SeriesInfo) *DataSub`、`IsFinSub(sub *DataSub) bool`、`WsSubKind(sub *DataSub) (WsKind, bool)` | 由独立序列定义生成订阅；判断订阅是否为时点基本面、是否为 websocket 推送及其类型 |
| `FinView` | `Feeds().Fin(sub)` 返回的时点基本面游标：按名称读取的 `Float`、`Prev`、`YoY`、`Growth`、`YoYGrowth`、`Lag(k, name)`；先用 `Field(name) int` 解析再按索引读取的 `At`、`PrevAt`、`YoYAt`、`GrowthAt`、`YoYGrowthAt`、`LagAt`；以及 `OK()`、`PeriodEnd()`、`Period()`、`PubMS()`、`Currency()`、`AgeMS(nowMS)`、`Fresh(maxAgeMS)`、`Fields()`、`Data()`。nil 视图可安全调用，尚无已发布报告时返回 NaN / false / 0 |
| `OrderEventTime(od *ormo.InOutOrder, evt int) int64` | 订单回调对应的交易所时间戳 |
| `BatchRebalanceResult`、`BatchRebalanceAction`、`BatchRebalanceActionKind` | `RebalanceBatchWeights` 的返回值：`Equity`、`RawGrossExposure`、`EffectiveGrossExposure`、`ScaleFactor`，计数 `ClosedCount`、`ReducedCount`、`ReversedCount`、`OpenedCount`、`ScaledInCount`、`SkippedDriftCount`、`SkippedDustCount`、`ErrorCount`，以及按执行顺序的 `Actions`（`Symbol`、`Kind`、`Short`、`PrevWeight`、`TargetWeight`、`DeltaWeight`、`ExitRate`、`LegalCost`、`Err`）；`Kind` 为 `RebalanceActionClose`（`close`）、`RebalanceActionReduce`（`reduce`）、`RebalanceActionOpen`（`open`）或 `RebalanceActionScaleIn`（`scale_in`） |
| `DefaultBatchRebalanceTag`（`rebalance`）、`DefaultBatchDriftThreshold`（0.02）、`DefaultBatchATRPeriod`（14） | `BatchRebalanceOpts` 与 `InverseVolWeights` 对应参数留空时的默认值 |
| `RejectFXUnavailable`、`RejectValueUnavailable`、`RejectInsufficientFunds`、`RejectRoundsToZero` | 下单换算阶段的拒单原因码常量 |
| `FailOpenCostTooLess`、`FailOpenBadDirtOrLimit`、`FailOpenNanNum`、`FailOpenBadStopLoss`、`FailOpenBadTakeProfit`、`FailOpenBarTooLate`、`FailOpenNoEntry`、`FailOpenNumLimit`、`FailOpenNumLimitPol` | 引擎统计入场被拦截次数时使用的原因名 |
| `DefaultDataHubCache`（1500） | `DataHub` 每个序列默认保留的历史长度，`DataHub.SetMaxCache(limit)`、`DataFields.SetMaxCache(limit)` 调整 |
| `OptionFacts`、`BondView`、`BondFacts` | `Facts().Option()` / `Facts().Bond()` 返回的条款与定价视图；`BondFacts` 是 `refdata.BondFacts` 的别名 |
| `RegisterStrategy(name string, factory FuncMakeStrat)`、`GetStrategyFactory(name string) (FuncMakeStrat, bool)` | 注册、读取进程级策略定义 |
| `kit.NewOpeningRangeTracker(anchorMinutesUTC, rangeMinutes int) *OpeningRangeTracker`、`kit.NewOpeningRangeTrackerWithOpts(anchorMinutesUTC, rangeMinutes int, opts OpeningRangeOptions)`、`kit.NewSessionRangeTracker(startMinUTC, endMinUTC int) *SessionRangeTracker`、`kit.NewPrevPeriodTracker(anchorMinutesUTC, maxDays int) *PrevPeriodTracker`、`kit.CalcRBreakerLevels(prev PrevOHLC) RBreakerSnap`、`kit.CalcRBreakerLevelsBy(prev PrevOHLC, f1, f2, f3 float64) RBreakerSnap` | 会话函数背后的跟踪器与纯计算，自行驱动 K 线时使用 |

以下名称同在稳定集合内，但只有引擎装配与宿主用到，策略代码不需要：`Host`、`AccountBridge`、`EntryProbe`、`EntryVerdict`、`AccountMetrics`、`FuncAccountMetrics`、`FuncProcessOrders`、`ExecState`、`PlanJob`、`FinStore`、`FinKey`、`InlineDerivedCache`、`NewDeriveSub`、`DerivedSubscription`、`DerivedRegistration`、`DerivedRegistry`、`DerivedConsumer`、`EnvSid`、`RollEntryRequest`、`RollEntryCommandID`、`RollExitCommandID`、`EnterReq`、`ExitReq`。
