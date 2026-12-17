---
title: "strat Package"
---

The strat package provides trading strategy-related functionality definitions and implementations.

## Main Structures

### TradeStrat
Core structure for trading strategy, defines basic properties and behaviors of a strategy.

Public fields:
- `Name string` - Strategy name
- `Version int` - Strategy version number
- `WarmupNum int` - Number of candlesticks needed for warmup
- `OdBarMax int` - Max bars a backtest simulates forward to find unfinished positions, default 500; `run_policy.order_bar_max` takes precedence
- `MinTfScore float64` - Minimum time frame quality, default 0.75
- `DrawDownExit bool` - Whether to enable drawdown exit
- `HedgeOff bool` - turn off future hedge mode
- `StakeRate float64` - Relative basic amount billing rate
- `StopLoss float64` - Default stop loss for all orders opened by this strategy, as a ratio of the entry price (without leverage); a per-order `StopLoss`/`StopLossDist` option wins
- `TakeProfit float64` - Default take profit for all orders, as a ratio of the entry price; per-order `TakeProfit`/`TakeProfitDist`/`TakeProfitLadder` options win (a ladder ignores it)
- `LocalStopLoss bool` - Monitor the stop loss locally by price instead of resting an exchange conditional order (backtest and live; a `Trail` stop behaves the same)
- `LocalTakeProfit bool` - Same for take profit
- `StopEnterBars int` - Timeout candlestick number for limit entry orders
- `OrderOnRotation string` - Old job after its symbol is rotated out: `open` keeps allowing new orders while it holds orders; whether positions are closed is set by `pairmgr.pos_on_rotation`
- `EachMaxLong int` - Maximum number of long orders per trading pair, -1 to disable (the only per-pair open-count limit)
- `EachMaxShort int` - Maximum number of short orders per trading pair, -1 to disable
- `TimeFrames string` - Comma-separated time periods; split into the allowed running periods when `RunTimeFrames` is empty
- `RunTimeFrames []Timeframe` - Allowed running time periods; when omitted, the default comes from the current Runtime configuration snapshot
- `RefineTF Refine` - Strategy default order-matching timeframe: `strat.RefineTo("5m")`, `RefineSplit(12)`, `RefineRange(3, 6)`; an explicit `run_policy[].refine_tf` takes precedence
- `Outputs []string` - Content of the text file output by the strategy, where each string is one line
- `Policy *config.RunPolicyConfig` - Strategy running configuration
- `SignalMaxDelaySecs int32` - Max follow delay in seconds of this strategy's pushed signals, 0 uses `signal_push.max_delay_secs`; one order overrides it with `strat.Info("max_delay_secs", "...")`
- `OnDataSubs func(s *StratJob) []*DataSub` - The single data-subscription mechanism: K-line extension columns, custom series, other timeframes/instruments (`s.Feeds().Ref(symbol, timeframe, warmup...)`), derived series and websocket push streams (`s.Feeds().Ws(strat.WsTrade|strat.WsDepth|strat.WsKline, pair)`; pair `""` or `_cur_` is the job's own instrument; push streams need `OnData`)
- `OnData`: the single data entry `func(s *StratJob, ev *DataEvent)`, with `DataEvent{*DataFields, Role, Symbol, Env, Trades, Depth, Row, View}`; `Role` is `DataRoleMain` (primary timeframe), `DataRoleInfo` (auxiliary K-line), `DataRoleCustom` (custom series), `DataRoleDerived` (derived expression series), `DataRoleTrades`, `DataRoleDepth` or `DataRoleLive` (live K-line, may be unclosed); the event is reused by the job and valid only during the callback
- `OnBar`: sugar for the main-timeframe K-line; when set, main events go to it and everything else still reaches `OnData`

`DataEvent` methods: `IsKline()`, `IsMain()`, `IsPush()`, `LiveBar() *banexg.Kline`. The embedded `DataFields` provides the fields `DoneMS/TimeMS/Source/Sid/Symbol/TimeFrame/Closed/IsWarmUp` and `Float64/Int64/String/Raw/RawValue/RawValues/Has/Series(name)`, `BarEnv()`.

Assign `OnData` directly when there are no auxiliary or custom subscriptions. Use `RouteData(DataHandlers{...})` to handle events per role when filtering is required. `OnData` and `OnBar` may be set together. `TradeStrat` embeds `Spec` (declarative, serializable configuration) and `Handlers` (callbacks); write literals as `TradeStrat{Spec: strat.Spec{...}, Handlers: strat.Handlers{...}}`. All callbacks of one `StratJob` run serially on one goroutine; different jobs may run in parallel.

### StratJob
Strategy task instance, responsible for executing specific trading operations.

Public fields:
- `Strat *TradeStrat` - Parent strategy
- `Env *ta.BarEnv` - Indicator environment
- `Ins *orm.Instrument` - Currently running instrument (`Ins.ID` is the sid; the same symbol in two markets is two instruments and two jobs)
- `TimeFrame string` - Current running time frame
- `Account string` - Account to which the current task belongs
- `More interface{}` - Per-job custom state of the strategy
- `DataHub` - Caches the latest events and window data by `(source, sid, timeframe)`

Everything else of the job (order lists, counters, request queues, open limits, warm-up flag, last bar time, best prices) is private; read it through the facets below. `Facts().Mapped() *orm.Instrument` is the contract in effect for a continuous-instrument job (`Ins` itself when not continuous, `nil` before the first bar); orders carry `SignalSid()/SignalSymbol()` and `Exit` filters by the signal instrument, see [continuous futures](../guide/strat_custom.md#continuous).

Public methods (see the [strategy guide](../guide/strat_custom.md) for usage of order and stop/take-profit methods):
- Top level: `Enter(side, opts...)`, `Exit(opts...)` (option-style orders, see [Order options](#order-options)), `Data(sub *DataSub) *DataFields` (subscription data view; a nil `sub.Ins` means the current symbol), `Position(side Side, enterTag string) float64`, `IsLive() bool`, `IsBacktest() bool`, `IsRealLive() bool`, `IsWarmUp() bool`, `NowMS() int64`.
- Facets, each a small value view of the job (allocation-free, inlined accessors): `Orders()`, `Feeds()`, `Facts()`, `Wallet()`.
- `Orders()`: `CanOpen(short bool) bool`, `Count(side Side) int`, `PendingEntries() int` / `PendingExits() int` (requests queued by `Enter` / `Exit` and not yet submitted), `List(side Side) []*ormo.InOutOrder`, `AvgPrice(side Side, enterTag string) float64`, `AvgCost(odList ...*ormo.InOutOrder) float64`, `SetStopLoss(side Side, args *ormo.ExitTrigger) *errs.Error`, `SetTakeProfit(...)` (nil `args` cancels; panics when `side` is `strat.Both` and long and short orders exist at once), `Lists()`, `On(symbol string)`, `RollEntry(od *ormo.InOutOrder, qty, priceRatio float64) *errs.Error`. `side` is `strat.Long`, `strat.Short` or `strat.Both`; `Count(strat.Both)` is the number of unfinished orders. See the [strategy guide](../guide/strat_custom.md) for orders and stop/take-profit.
- `Feeds()`: `Ref(symbol, timeframe string, warmupNum ...int) *DataSub` (read-only K-line reference subscription; empty or `_cur_` symbol means the current symbol; an omitted `warmupNum` uses `TradeStrat.WarmupNum`; the package-level `NewRefKlineSub(s, symbol, timeframe, warmupNum...)` is equivalent), `Ws(kind WsKind, pair string) *DataSub` (websocket push stream: `WsTrade`, `WsDepth` or `WsKline`; pushes arrive in `OnData` as `DataRoleTrades/Depth/Live`), `Env(symbol, timeframe string) *ta.BarEnv` (synchronized K-line environment of a reference stream, nil until its first bar arrives), `Derive(tf, expression string, aliases ...Legs) *DataSub` (derived expression series subscription; `Legs` is a `map[string]string` mapping aliases to instruments), `Fin(sub *DataSub) *FinView`, `RefFin(symbol, statement, period string, fields ...string) *DataSub` (point-in-time fundamentals declared with the package function `FinSub(statement, period string, fields ...string) *DataSub`, see [Custom Time-Series Data](../guide/custom_data.md)), `TmpEnv(...)`.
- `Facts()`: `Rules() Rules`, `Cal() *calendar.Calendar`, `TradingDay() (int32, bool)`, `IsOpen() bool`, `Exposure() (Exposure, bool)` (instrument rules, trading calendar and position facts, see [Generic facts](#facts) below; `kit.MinutesSinceOpen/MinutesToClose` below); `Continuous() bool`, `Mapped() *orm.Instrument`, `RollPolicy() string`, `ContractSymbols() []string` (continuous-instrument job); `Option() (OptionFacts, bool)`, `OptionChain(q catalog.OptionChainQuery) ([]catalog.OptionContract, error)`, `Bond() (*BondView, bool, error)`, `YieldCurve(ins *orm.Instrument, atMS int64) (*pricing.Curve, *errs.Error)` (options and bonds: `OptionFacts.Price/Greeks/ImpliedVol/Intrinsic`, `BondView.AccruedPct/Yield/CleanPrice/ModifiedDuration/Convexity/CarryPct`).
- `Wallet()`: `Equity() float64` (account equity, balance + unrealized PnL in the account base currency; during warmup or before an account reading is available it falls back to the initial capital / default stake amount and is never 0 or NaN), `Available() float64` (available balance / margin, 0 when unavailable), `Drawdown() float64` (drawdown ratio versus the equity peak since the run started, in `[0,1]`, 0 during warmup), `MarginMode() string`.
- `kit.OpeningRange(s *StratJob, anchorMinutesUTC, rangeMinutes int) OpeningRangeSnapshot`, `kit.OpeningRangeWithOpts(s *StratJob, anchorMinutesUTC, rangeMinutes int, opts OpeningRangeOptions) OpeningRangeSnapshot`, `kit.SessionRange(s *StratJob, startMinUTC, endMinUTC int) SessionRangeSnapshot` (the session algorithms live in `strat/kit` as pure functions of the `*StratJob`)
- `kit.PrevDayOHLC(s *StratJob, anchorMinutesUTC int) (PrevOHLC, bool)`, `kit.PrevNDaysStats(s *StratJob, anchorMinutesUTC, nDays int) (PrevNDaysSummary, bool)` (`nDays` is 1-366)
- `kit.DualThrustBands(s *StratJob, anchorMinutesUTC, nDays int, k1, k2 float64) (upper, lower, dayOpen float64, ok bool)`
- `kit.RBreakerLevels(s *StratJob, anchorMinutesUTC int) (RBreakerSnap, bool)`, `kit.RBreakerLevelsBy(s *StratJob, anchorMinutesUTC int, f1, f2, f3 float64) (RBreakerSnap, bool)`
- `strat.Bars(s) *BarHistory`, `strat.Local(s, key, mk func() any) any`: per-job bar record and state for SDK extension packages such as `strat/kit`; strategy code rarely needs them.
- Engine-side methods (`ProcessRuntimeOrders`, `ExecutionSnapshot`, `PendingEntryCount`, `SetData`, `InitBar`, `BeginOrderProcessing`, `OrderCounts`, `SubmitEnter/SubmitExit`, ...) are not on `StratJob`; biz and runtime call them through `engine.Of(job)` (`github.com/banbox/banbot/strat/engine`, whose `Eng()` returns the per-bar kernel; the kernel is gated by an internal token and not reachable from other modules), and strategies must not use them. The exported methods of `StratJob` are exactly `Data, Enter, Exit, Facts, Feeds, IsBacktest, IsLive, IsRealLive, IsWarmUp, NowMS, Orders, Position, Wallet`.

Strategy code imports only the stable import set ([Custom strategy](../guide/strat_custom.md#sdk_imports)); `strat/engine` is the engine, not an author interface. Logging uses `log.Info/Warn/Error(msg, zap.String(...)...)` from `github.com/banbox/banexg/log` and `go.uber.org/zap`.

Intraday methods take anchors as UTC minutes of the day; state is kept per job and has no lookahead: range values such as `High/Low` are 0 before `Ready`/`Completed`, and `Applicable=false` means the timeframe does not fit (1d or coarser, not aligned to the range, or coarser than the range without `AllowSingleBarFallback`).

### Generic facts: Rules / Exposure / Event {#facts}

None of these has a market branch: the same strategy code runs unchanged on crypto, US stocks, A-shares and futures; only the configuration and the rule set differ.

`Rules` (returned by `job.Facts().Rules()`, a read-only copy):

| Field | Meaning |
| --- | --- |
| `Known bool` | the instrument has a rule set; when false the other fields are neutral values |
| `ShortAllowed bool` | a short may be opened; when false `Enter(strat.Short, ...)` is rejected (`no_short`) |
| `SellLockDays int` | N of T+N: a quantity bought is sellable N trading days later, 0 = same day |
| `Lot, QtyStep, MinQty, MinNotional, Tick float64` | board lot, quantity step, minimum quantity, minimum notional, price tick |
| `Multiplier float64`, `Inverse bool`, `Fractional bool` | value of one unit, inverse (coin-margined), quantities below one lot allowed |
| `AdjustableLeverage bool`, `MaxLeverage float64` | leverage is the caller's choice; maximum leverage (0 unknown) |
| `Margined bool` | positions are margined (contracts); false for fully paid instruments, which ignore `margin_mode` |
| `PriceLimit bool`, `LimitUpPct, LimitDownPct float64` | daily price lock and the regular band |

`Exposure` (`job.Facts().Exposure()`, read from the account ledger, not from the strategy's own order list; `ok=false` for a real account without a ledger): `Long` and `Short` are `PositionSide{Qty, Sellable, Today, Yesterday, AvgCost, Unrealized, UnrealizedBase}` (`Sellable` excludes the T+N lock and quantity reserved by working orders; `Unrealized` is in the settlement currency, `UnrealizedBase` in the base currency), plus `Currency` (settlement), `Base` (base currency), `Mark`, `BaseKnown` and the method `Net()`.

Calendar: `Cal()` is the instrument's own trading calendar (`calendar.FullDay` for around-the-clock markets); `TradingDay()` is the trading day (YYYYMMDD in the calendar's zone) of the current bar; `IsOpen()` tells whether the market is open; `kit.MinutesSinceOpen(job) (float64, bool)` is the number of minutes from the day's open to the end of the current bar; `kit.MinutesToClose(job) (float64, bool)` from the end of the current bar to the last close of the day (the early close on a half day), 0 on the closing bar; both return `ok=false` around the clock and outside trading days.

`Event` (the argument of `TradeStrat.OnEvent(s, evt)`; same order and content in back-test and live, never delivered for warm-up bars):

| Field | Meaning |
| --- | --- |
| `Kind EventKind` | `EvtSessionOpen` (the trading day opens), `EvtSessionClose` (it closed), `EvtDayRoll` (a new trading day), `EvtCorpAction` (split/dividend: price levels were rescaled, history is replayed next), `EvtContractRoll` (a continuous contract rolled), `EvtSuspend` / `EvtResume`, `EvtOrderRejected` (an entry or exit was refused), `EvtRollClose` (the close of the old leg of a roll was deferred, forced or abandoned) |
| `TimeMS int64`, `Day int32` | boundary instant; trading day of session and day events |
| `Corp *orm.AdjEvent` | the adjustment event of `EvtCorpAction` / `EvtContractRoll` |
| `Roll *RollClose` | `EvtRollClose`: `Stage` (`RollStageDeferred/Forced/Failed`), `Reason`, `Try`, `Bars`, `OrderID`, `From`, `To`, `Tag`, `Short`, `Qty` |
| `Reject *Rejection` | `EvtOrderRejected`: `Reason` (below), `Enter`, `Short`, `Tag`, `OrderID`, `Cost` (base currency), `Qty`, `Price`, `Msg` |

Delivery order per main bar: queued rejections, `EvtDayRoll`, `EvtSessionOpen`, `EvtSuspend/EvtResume`, `OnData/OnBar`, `EvtSessionClose`; `EvtCorpAction/EvtContractRoll` arrive before the bar that crosses the ex-date or roll; `EvtRollClose` arrives at the job's next delivery point. `Rejection.Reason` values: the rule-set codes `below_lot`, `below_min_qty`, `below_min_notional`, `no_short`, `not_sellable`, `exceeds_sellable`, `suspended`, `close_only`, `limit_up`, `limit_down`, `bad_input`, the sizing codes `fx_unavailable` (the base currency cannot be converted to the settlement currency), `value_unavailable` (the account cannot be valued), `insufficient_funds`, `rounds_to_zero` (the amount rounds to zero quantity), and the ledger codes `session_closed`, `unknown_instrument`, `position_closed`, `expired`, `price_off_tick`, `no_margin_model`, `underlying_unavailable`. [Rejection counts](../guide/reports.md#rejects) explains each code; the single source of the closed list in code is the engine-side `rule.RejectCodes()` (`market/rule`; each entry is a `RejectCode{Code, Layer}` whose `Layer` is `rule`, `sizing`, `ledger` or `roll`). Each reason is counted in `State.RejectCounts()` and shown in the back-test report; `Enter` returns an error only for malformed requests, business refusals always arrive as `EvtOrderRejected`.

Built-in examples: `examples:ma_cross` (MA cross, generic API only) and `examples:quality_stock` (fundamentals + session times + T+1 sellable quantity); source in `strat/examples`, configuration in example 5 of `doc/config.yml`.

### DataSub
Time-series subscription information.

Public fields:
- `Source string` - Data source name; an empty value is equivalent to `kline`
- `Ins *orm.Instrument` - Bound trading symbol
- `TimeFrame string` - Data source base timeframe
- `WarmupNum int` - Initial warmup count
- `Fields []string` - Fields to read
- `SeriesFields []string` - Fields maintained as `banta.Series` (also added to the read projection); see [Custom Time-Series Data](../guide/custom_data.md)

### DataHub
Runtime data cache. `Get(tf, source, sid)` returns processed `DataFields`, and `AllReady()` determines whether all subscriptions that should be closed at the current event time have been updated. See [Custom Time-Series Data](../guide/custom_data.md) for subscription and consumption examples.

`OnBatchJobs` receives main-timeframe jobs only; setting it enables main-timeframe batch mode, which holds each job's own entries/exits until the batch callback ran. Auxiliary-timeframe jobs go to `OnBatchInfos`; setting it enables auxiliary batch processing.

### JobEnv
Represents a job for additional product data in OnBatchInfos.

Public fields:
- `Job *StratJob` - Strategy job instance
- `Env *ta.BarEnv` - Indicator runtime environment
- `Sid int32` - Instrument sid (the key of the `OnBatchInfos` map)
- `Symbol string` - Display name of the instrument
- `Data *DataFields` - Field view of derived-series batches

### BatchState / BatchMap

`BatchState` owns the batch queue and backtest batch time of one trader. Create one with `NewBatchState`; `AddTask` enqueues (task keys come from `BatchTaskKey(sid int32, info bool)`), `TakeReady(currMS, deterministic) ([]BatchReady, int)` takes the due batches, `PendingCount` queries and `Reset` clears. All backtests use deterministic batches: within one bar, main jobs are ordered by the neutral hash `BarPriority(barMS, symbol, seed)` (not alphabetically; key order is used only when no valid bar time exists). The seed is the `bt_bar_order_seed` setting (default 0); `SetBarOrderSeed(seed uint64)` pins one on that instance and `BarOrderSeed() (uint64, bool)` reads it. Live batch order is not guaranteed; sort by strategy score when entries compete for funds.

`func BarPriority(barMS int64, symbol string, seed uint64) uint64` returns a symbol's neutral, reproducible priority at a bar time (lower runs first); it can be used to break ties when sorting in a callback.

`BatchMap` represents one timeframe task group inside the queue, rather than process-shared market state.

Public fields:
- `Map map[string]*JobEnv` - Task mapping
- `TFMSecs int64` - Time frame milliseconds
- `ExecMS int64` - Timestamp for executing batch tasks, delayed by a few seconds upon receiving a new target; execution starts when delay exceeds DelayBatchMS without receiving new targets

### Order options {#order-options}
Orders have one vocabulary: `job.Enter(side, opts...)` and `job.Exit(opts...)`, where `side` is `strat.Long` or `strat.Short` and every option is a value built by a function of package `strat`. Options of one group are mutually exclusive (size: `Amount/Cost/Notional/Risk`; stop loss: `StopLoss/StopLossDist`; take profit: `TakeProfit/TakeProfitDist`); giving two returns a parameter error. Warmup does not enqueue requests; a nil return does not mean a fill.

Entry options (`Enter`):
- `Tag(s)` - Entry signal (required)
- `Amount(n)` - Entry quantity (shares, coins, contracts); not derived from an amount, but must lie on the lot/step grid of the instrument (else it is rejected)
- `Cost(rate)` - Opening ratio of the default stake (base-currency amount = default stake x rate), default 1x
- `Notional(v)` - Spend of this order as an amount in the **account base currency (`base_currency`)**, whatever the instrument is quoted or settled in; the framework converts it with the FX rates, multiplier (inverse contracts included), margin and the lot/step rules into a quantity
- `Risk(rate)` - Share of `Wallet().Equity()` risked at the stop loss, `[0,1]`; with a stop price the cost is `Wallet().Equity() x rate / (|entry - stop| / entry)`, capped by leverage (1x for spot) and `max_stake_amt`; without a stop it falls back to the default stake amount x `Cost`
- `Leverage(x)` - Leverage ratio; only effective for instruments whose rule set has adjustable leverage (`Rules().AdjustableLeverage`)
- `Limit(price)` - Entry price of a limit order; with `Stop` it makes a Stop-Limit entry
- `Stop(price)` - Entry trigger price (not a stop loss): buy orders enter when the price rises to it (vice versa for sell orders)
- `OCO(group)` - OCO pending-entry group: when one entry in the group fills, the other unfilled entries of the same (symbol, strategy, group) are cancelled
- `StopLoss(price)`, `StopLossDist(dist)` - Stop loss trigger price, or its distance from the entry price (a price difference, not a ratio)
- `StopLossLimit(price)` - Limit price after the stop triggers (0 = market); also the trigger price when no stop loss is given
- `StopLossRate(rate)`, `StopLossTag(tag)` - Stop loss exit ratio in `(0,1]` (default full exit) and its reason
- `TakeProfit(price)`, `TakeProfitDist(dist)`, `TakeProfitLimit(price)`, `TakeProfitRate(rate)`, `TakeProfitTag(tag)` - Same for take profit
- `TakeProfitLadder(rungs...)` - Multi-stage take-profit ladder of `TakeProfitTarget`; cannot be combined with the other take-profit options and ignores `Spec.TakeProfit`
- `Trail(activation, callbackPct)` - Trailing stop: activation price (0 = active immediately) and callback percent (unit %, 1.5 means 1.5%, within `[0.05, 50]`); live prefers the exchange's native trailing order and falls back to local monitoring when it is unsupported or rejected
- `StopBars(n)` - Number of bars after which an unfilled entry order is cancelled. Limit and stop-limit entries default to `stop_enter_bars` when unset. A pure Stop entry (a trigger price, no limit) honours it too, but expires only when `StopBars` is set explicitly; `stop_enter_bars` does not apply to it
- `ClientID(id)` - Trailing part of the ClientOrderID submitted to the exchange
- `Info(k, v)` - Additional string information stored on the order (repeatable)
- `OrderType(t)` - Order type; `Limit` cannot be combined with `core.OrderTypeMarket`
- `CommandID(id)` - Stable request identity; replaying the same ID and payload does not submit a second action
- `Quiet()` - Do not log failures automatically

Stop-loss and take-profit defaults come from `Spec.StopLoss`, `Spec.TakeProfit`, `Spec.LocalStopLoss` and `Spec.LocalTakeProfit`; per-order options win. Setting both `Stop` and `Limit` makes a Stop-Limit entry: once price reaches `Stop`, a limit order rests at `Limit`; if `Stop` has already been crossed, the limit order is placed directly.

`strat.EnterReq` / `strat.ExitReq` are the internal request values the engine queues and journals (remote commands, the batch rebalancer, script intents and tests build them and hand them to `engine.Of(job).SubmitEnter(req)` / `SubmitExit(req)`); strategies must not use them. `strat.ResolveEnter(side, opts...)` / `ResolveExit(opts...)` build the request an `Enter`/`Exit` would queue. Option to request field: side -> `Short`, `Cost` -> `CostRate`, `Notional` -> `LegalCost`, `Risk` -> `RiskRate`, `StopLossDist` -> `StopLossVal`, `TakeProfitDist` -> `TakeProfitVal`, `TakeProfitLadder` -> `TakeProfits`, `Trail` -> `ActivationPrice`+`CallbackPct`, `Rate` -> `ExitRate`, `OnSide` -> `Dirt`, `UnfilledOnly` -> `UnFillOnly`, `Info` -> `Infos`, `Quiet` -> `Log=false`.

### TakeProfitTarget
One stage of a take-profit ladder.

Public fields:
- `Price float64` / `Val float64` / `Rate float64` - Exactly one is needed (greater than 0): absolute trigger price; price distance from the entry fill average; ratio relative to the entry fill average. `Price` wins when several are given, then `Val`; `Price` must be on the profit side
- `Limit float64` - Limit price after the trigger, 0 = market
- `ExitRate float64` - Share of the initial position closed at this stage, `(0,1]`; 0 is treated as 1 with a single stage; the stages must sum to at most 1
- `MoveSLToBreakeven bool` - After this stage fills, tighten the remaining position's stop loss to no worse than the entry price (a tighter stop is not loosened)
- `Tag string` - Exit reason for this stage

Stages trigger from nearest to farthest from the entry price.

### Exit options
`job.Exit(opts...)` queues an exit intent; an exit limit on the favorable side is converted to an order stop-loss limit rather than filled immediately.
- `Tag(s)` - Exit signal
- `Amount(n)` - Target quantity to exit; `Rate` is invalid when specified
- `Rate(r)` - Exit ratio, default 100% means all orders exit
- `Limit(price)` - Exit price of a limit order
- `OrderType(t)`, `CommandID(id)`, `Quiet()` - As for entries
- `EnterTag(s)` - Only exit orders with this entry signal
- `OnSide(side)` - `strat.Long`, `strat.Short` or `strat.Both` (default); must be set explicitly when both long and short orders exist and `Limit` is set
- `OrderID(id)` - Only exit the specified order
- `UnfilledOnly()` / `FilledOnly()` - Only exit the unfilled portion / only filled orders
- `Force()` - Force exit

## Strategy Management Methods

This section and the order-management, performance and system-management sections after it are engine API (`strat/engine`, outside the stable import set) for embedding hosts. Strategy instances, jobs, order subscriptions and scores belong to the task's `*engine.State` (`github.com/banbox/banbot/strat/engine`; `Runtime.Strategies`; `deps.Strategies` in dependencies). The package level holds only the strategy registry (`RegisterStrategy`/`AddStratGroup`); `engine.NewState()` snapshots the registered factories when it is created. `engine.NewStateWithEnv(env *rtenv.Env)` creates a state bound to the shared Env of a task; `LoadJobs`, `ExitJobs`, `FireOdChange`, `CalcPairTfScores` and the other entry points are methods of `*State` that take the core state and the symbol catalog from that Env, and an instrument is served by the venue of its market. Jobs and indicator environments are keyed by `EnvKey{Sid int32, TF string}` (built with `Key(ins, tf)`), side-input jobs by `JobKey{Strat, Sid, TF}`; one symbol in two markets is two sids.

### State.NewStrategy
`(state *State) NewStrategy(pol *config.RunPolicyConfig) *TradeStrat` creates a trading strategy instance in this state's cache; it panics on a nil state or rejected policy parameters. `NewStrategyChecked(pol) (*TradeStrat, *errs.Error)` returns a BadConfig error instead. package-level `engine.CheckPolicy(pol *config.RunPolicyConfig) *errs.Error` only validates the configuration.

Parameters:
- `pol *config.RunPolicyConfig` - Strategy running configuration

Returns:
- `*TradeStrat` - Trading strategy instance

### State.Get
`(s *State) Get(sid int32, stratID string) *TradeStrat` gets a strategy instance by instrument sid and strategy ID.

Parameters:
- `sid int32` - Instrument sid (`orm.Instrument.ID`)
- `stratID string` - Strategy ID

Returns:
- `*TradeStrat` - Trading strategy instance, nil if it does not exist

### State.GetStratPerf
`(s *State) GetStratPerf(sid int32, stratID string) *config.StratPerfConfig` gets the strategy performance configuration, falling back to this state's configuration snapshot when the strategy has none of its own.

Parameters:
- `sid int32` - Instrument sid
- `stratID string` - Strategy ID

Returns:
- `*config.StratPerfConfig` - Strategy performance configuration

### AddStratGroup
Add strategy group.

Parameters:
- `group string` - Strategy group name
- `items map[string]FuncMakeStrat` - Strategy creation function mapping

## Order Management Methods

### State.JobMaps
`(s *State) JobMaps(account string) map[EnvKey]map[string]*StratJob` gets all strategy jobs of an account (copies); for read-only traversal use `JobMapsView(account)`, whose maps must not be modified. For one key use `JobMap(account, key)` / `JobMapView(account, key)`.

Parameters:
- `account string` - Account name

Returns:
- `map[EnvKey]map[string]*StratJob` - Job mapping grouped by (sid, timeframe) and strategy name

### State.InfoJobMap
`(s *State) InfoJobMap(account string) map[string]map[JobKey]*StratJob` gets the information strategy jobs of an account (copies); for read-only traversal use `InfoJobMapView(account)`.

Parameters:
- `account string` - Account name

Returns:
- `map[string]map[JobKey]*StratJob` - Information job mapping grouped by subscription key and `JobKey`

### State.AddOdSub
`(s *State) AddOdSub(acc string, cb FnOdChange)` adds an order change subscription.

Parameters:
- `acc string` - Account name
- `cb FnOdChange` - Order change callback function

### State.FireOdChange
`(state *State) FireOdChange(acc string, od *ormo.InOutOrder, evt int)` triggers an order change event.

Parameters:
- `state *State` - Strategy state of the owning task
- `acc string` - Account name
- `od *ormo.InOutOrder` - Order object
- `evt int` - Event type

## Performance Calculation Methods

### State.CalcJobScores
`(strategyState *State) CalcJobScores(orderState *ormo.OrderState, account string, sid int32, tf, stgy string) *errs.Error` calculates strategy job scores; it returns an error when any of the three states is nil.

Parameters:
- `account string` - Account name
- `sid int32` - Instrument sid
- `tf string` - Time frame
- `stgy string` - Strategy name

Returns:
- `*errs.Error` - Error information

### CalcJobPerfs (package `strat/perf`)
Calculate strategy job performance.

Parameters:
- `cfg *config.StratPerfConfig` - Performance configuration
- `p *core.PerfSta` - Performance statistics object
- `perfs []*core.JobPerf` - Performance data list

### CalcDrawDownExitRate
Calculate drawdown exit rate.

Parameters:
- `maxChg float64` - Maximum change rate

Returns:
- `float64` - Calculated exit rate

## System Management Methods

### State.LoadJobs
`(strategyState *State) LoadJobs(pairs []*orm.Instrument, tfScores map[int32]map[string]float64, orderState *ormo.OrderState) (strat.Warms, map[string][]*ormo.InOutOrder, *errs.Error)` loads strategy jobs into the owning task's strategy state; the strategy state and its order state are required.

Parameters:
- `pairs []*orm.Instrument` - Instrument list
- `tfScores map[int32]map[string]float64` - Time frame score mapping by sid, obtainable from `state.CalcPairTfScores(pairs)`

Returns:
- `Warms` - i.e. `map[int32]map[string]int`: warmup bar count needed per sid and timeframe
- `map[string][]*ormo.InOutOrder` - Order mapping by account
- `*errs.Error` - Error information

### State.ExitJobs
`(strategyState *State) ExitJobs()` exits all strategy jobs of that state.

## Factor-engine integration

TradeStrat is time-series; factor graphs and combination live in factor/runner.

[Factor API](factor.md) / [Guide](../guide/factor.md)

## Callbacks and job methods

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

The kinds of `OnEvent`, the delivery order per bar and the `evt.Reject.Reason` rejection codes are described under [Generic facts](#facts); events are never delivered during warm-up.

`OnPostApi` has the type `func(caller *ApiCaller, msg map[string]interface{}, jobs map[string]map[string]*StratJob) error`; it handles a `POST /api/strat_call` addressed to the strategy and the parameter updates of a dashboard or MCP command. `caller.User` is the authenticated API user (or the actor of the command), `caller.Roles` is the caller's role on each account of `jobs` (account -> `trade`/`admin`; empty for a command that names only its actor); `msg` is the request body without the token and `jobs` is account -> `symbol_timeframe` -> job. A strategy receives neither the API token nor the client address nor the roles on other accounts.

The `chgType` of `OnOrderChange` is `OdChgNew`, `OdChgEnter`, `OdChgEnterFill`, `OdChgExit`, `OdChgExitFill` or `OdChgOrderChanged` (a real order was acknowledged, changed or canceled; no fill).

**Orders that end without a fill**: `Enter` returning `nil` means the order was created; if it then ends unfilled, `OnOrderChange` receives `OdChgExitFill` (`od.Enter.Filled == 0`, `od.ExitTag` is the reason), and a ledger refusal is still delivered as `EvtOrderRejected` too, so both arrive. Reason tags: ledger refusal at fill (`insufficient_funds` gives `force_exit`, others such as `below_lot`, `below_min_notional`, `limit_up`, `suspended` give `fatal_err`; `od.Reject()` holds the code), limit-entry timeout `ent_expire`, OCO loser `oco_cancel`, and the `Exit` `Tag` when the strategy cancels its own unfilled entry. The live Hub path behaves the same (entries dropped, refused by the owner or expired fire only `OdChgExitFill`); the shared-account path fires `OdChgOrderChanged` for a real order that was canceled or rejected. A strategy that tracks a pending flag must therefore clear it on both `OdChgEnterFill` and `OdChgExitFill`.

`OnCheckExit` returns nil to keep the order, otherwise `Exit` options such as `[]strat.Opt{strat.Tag("timeout"), strat.Rate(0.5)}`; the engine forces the order id and side to this order. `OnShutDown` runs once per job when the job stops (pair rotated out or the runtime closes) and is the counterpart of `OnStartUp`. Other callbacks: `GetDrawDownExitRate CalcDDExitRate` and `PickTimeFrame PickTimeFrameFunc`.

These are callback field signatures; other configuration fields are omitted. `OnData` and `OnBar` may be set together. Use `RouteData(DataHandlers{Main: ..., Info: ..., Custom: ..., Derived: ...})` to route events whose `DataFields` are already updated. `DataSub` aliases `orm.Subscription`.

`job.Data(sub)` returns a subscription view; `DataHub.Get(tf, source, sid)` addresses the same identity. Check for nil before data arrives. `RawValue(name) (any, bool)` distinguishes missing from explicit NULL; `Series(name)` provides numeric indicator windows. Preserve custom field types instead of converting everything to float64.

`job.Enter(side, opts...)`, `Exit(opts...)`, `SetStopLoss(side, trigger)` and `SetTakeProfit(side, trigger)` return `*errs.Error`; at most one size option, conflicts return a parameter error. `engine.Of(job).ProcessRuntimeOrders()` returns `(entered, exited []*ormo.InOutOrder, err *errs.Error, bound bool)` and handles only this job; bound=false means no explicit Runtime is bound. `ExecutionSnapshot()` supports reads across event boundaries; its order pointers remain borrowed.

Open/close requests made in `OnBatchJobs` are submitted automatically by the framework after the callback (except during warmup); requests made in `OnBatchInfos` are not submitted automatically and only log a WARN.

`RegisterStrategy(name, factory)` registers a full name; `AddStratGroup` registers a group. Get running jobs from `rt.Strategies.CollectJobs()` or `LookupJob(account string, key EnvKey, strategy string)`. For dynamic pairs the owning `rt.Strategies` must be passed in `PairUpdateReq.StrategyState`; see the [strategy guide](../guide/strat_custom.md).

### UpdatePairs
`engine.UpdatePairs(s *TradeStrat, req PairUpdateReq) (*PairUpdateResult, *errs.Error)` adds or removes symbols at runtime. `PairUpdateReq{Strat, StrategyState, Core, Add, Remove, CloseOnRemove, ForceAdd, Reason}`; `Add`/`Remove` hold symbols (read in every market of the policy) or `label@symbol` (one market); an empty `Strat` defaults to the receiver, and a different one returns an error. `PairUpdateResult{Added, Removed, Skipped, ExitOrders, Warnings}`. Backtest only: on the execution path (live and dry_run) pairs are fixed at startup and the call returns a `pair updates are not available in this runtime…` error.

### Batch rebalancing
Package `strat`; both functions are in the stable import set.

`RebalanceBatchWeights(jobs []*StratJob, targetWeights map[int32]float64, opts BatchRebalanceOpts) BatchRebalanceResult` moves the positions of the jobs toward target weights inside `OnBatchJobs` (keyed by sid; the value is the signed notional fraction of `Wallet().Equity()`: positive long, negative short, 0 or absent flat): it first closes/reduces to free margin, then opens/scales in from the largest amount down. `BatchRebalanceOpts{Tag, DriftThreshold, MaxGrossExposure, StopLossRate, TakeProfitRate, CallbackPct, Leverage, MinCost}`; `MinCost` is an amount in the account base currency. `InverseVolWeights(jobs []*StratJob, signals map[int32]float64, atrPeriod int, targetGross float64) map[int32]float64` converts directional signals by `1/NATR` into weights with `Σ|w| == targetGross`.

### Parameter validation
In a strategy constructor, `pol.Require(cond bool, msg string)` and `pol.Requiref(cond bool, format string, args ...any)` validate parameters; when the condition fails, construction of that strategy fails and is reported as BadConfig (a configuration error) without being cached; ordinary runtime errors are not reclassified.

## Other stable exports {#stable-rest}

Names of `strat` and `strat/kit` that are in the stable import set and not introduced above:

| Name | Description |
| --- | --- |
| `JobOrders`, `JobFeeds`, `JobFacts`, `JobWallet` | The value types of the four facets, returned by `Orders()/Feeds()/Facts()/Wallet()`; never constructed by hand |
| `Side` (`Long`, `Short`, `Both`), `Timeframe` (an alias of `string`), `Refine`, `Legs`, `Warms`, `FnOnData`, `FuncMakeStrat` | Basic types of strategy definitions and callbacks; `FuncMakeStrat` is `func(pol *config.RunPolicyConfig) *TradeStrat` |
| `NewDataSub(info *orm.SeriesInfo) *DataSub`, `IsFinSub(sub *DataSub) bool`, `WsSubKind(sub *DataSub) (WsKind, bool)` | Build a subscription from an independent series definition; tell whether a subscription is point-in-time fundamentals, or a websocket push and of which kind |
| `FinView` | The point-in-time fundamentals cursor returned by `Feeds().Fin(sub)`: reads by name `Float`, `Prev`, `YoY`, `Growth`, `YoYGrowth`, `Lag(k, name)`; reads by index after `Field(name) int` resolved it: `At`, `PrevAt`, `YoYAt`, `GrowthAt`, `YoYGrowthAt`, `LagAt`; plus `OK()`, `PeriodEnd()`, `Period()`, `PubMS()`, `Currency()`, `AgeMS(nowMS)`, `Fresh(maxAgeMS)`, `Fields()`, `Data()`. A nil view is safe to call and returns NaN / false / 0 while no report is published |
| `OrderEventTime(od *ormo.InOutOrder, evt int) int64` | The exchange timestamp of an order callback |
| `BatchRebalanceResult`, `BatchRebalanceAction`, `BatchRebalanceActionKind` | The result of `RebalanceBatchWeights`: `Equity`, `RawGrossExposure`, `EffectiveGrossExposure`, `ScaleFactor`, the counters `ClosedCount`, `ReducedCount`, `ReversedCount`, `OpenedCount`, `ScaledInCount`, `SkippedDriftCount`, `SkippedDustCount`, `ErrorCount`, and `Actions` in execution order (`Symbol`, `Kind`, `Short`, `PrevWeight`, `TargetWeight`, `DeltaWeight`, `ExitRate`, `LegalCost`, `Err`); `Kind` is `RebalanceActionClose` (`close`), `RebalanceActionReduce` (`reduce`), `RebalanceActionOpen` (`open`) or `RebalanceActionScaleIn` (`scale_in`) |
| `DefaultBatchRebalanceTag` (`rebalance`), `DefaultBatchDriftThreshold` (0.02), `DefaultBatchATRPeriod` (14) | Defaults used when the matching parameter of `BatchRebalanceOpts` or `InverseVolWeights` is left empty |
| `RejectFXUnavailable`, `RejectValueUnavailable`, `RejectInsufficientFunds`, `RejectRoundsToZero` | Constants of the sizing-stage rejection codes |
| `FailOpenCostTooLess`, `FailOpenBadDirtOrLimit`, `FailOpenNanNum`, `FailOpenBadStopLoss`, `FailOpenBadTakeProfit`, `FailOpenBarTooLate`, `FailOpenNoEntry`, `FailOpenNumLimit`, `FailOpenNumLimitPol` | Reason names the engine uses when it counts blocked entries |
| `DefaultDataHubCache` (1500) | Default history length a `DataHub` keeps per series; change it with `DataHub.SetMaxCache(limit)` or `DataFields.SetMaxCache(limit)` |
| `OptionFacts`, `BondView`, `BondFacts` | The terms and pricing views returned by `Facts().Option()` / `Facts().Bond()`; `BondFacts` is an alias of `refdata.BondFacts` |
| `RegisterStrategy(name string, factory FuncMakeStrat)`, `GetStrategyFactory(name string) (FuncMakeStrat, bool)` | Register and read a process-wide strategy definition |
| `kit.NewOpeningRangeTracker(anchorMinutesUTC, rangeMinutes int) *OpeningRangeTracker`, `kit.NewOpeningRangeTrackerWithOpts(anchorMinutesUTC, rangeMinutes int, opts OpeningRangeOptions)`, `kit.NewSessionRangeTracker(startMinUTC, endMinUTC int) *SessionRangeTracker`, `kit.NewPrevPeriodTracker(anchorMinutesUTC, maxDays int) *PrevPeriodTracker`, `kit.CalcRBreakerLevels(prev PrevOHLC) RBreakerSnap`, `kit.CalcRBreakerLevelsBy(prev PrevOHLC, f1, f2, f3 float64) RBreakerSnap` | The trackers and pure calculations behind the session functions, for code that drives bars itself |

The following names are in the stable set too but serve only engine assembly and hosts; strategy code does not need them: `Host`, `AccountBridge`, `EntryProbe`, `EntryVerdict`, `AccountMetrics`, `FuncAccountMetrics`, `FuncProcessOrders`, `ExecState`, `PlanJob`, `FinStore`, `FinKey`, `InlineDerivedCache`, `NewDeriveSub`, `DerivedSubscription`, `DerivedRegistration`, `DerivedRegistry`, `DerivedConsumer`, `EnvSid`, `RollEntryRequest`, `RollEntryCommandID`, `RollExitCommandID`, `EnterReq`, `ExitReq`.
