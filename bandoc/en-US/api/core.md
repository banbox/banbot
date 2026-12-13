# core Package

The core package provides system core data structures, constants, and error definitions.

## Runtime State

Task-scoped mutable core state is represented by `core.State` and is owned by `runtime.Runtime` when a task is created. It contains the run mode and environment, symbol and market state, order books, job performance, and that task's own cancellation signal. Components receive this state through Runtime-injected concrete state or dependency projections. The task's markets are `State.Markets() []MarketRef` (in label order, set once when the task is created); pairs, no-entry windows, order books and job performance exist only as `*State` methods, not as package variables.

The package level keeps process-wide items only: `Ctx`, `SysLang`, `Version`/`UIVersion`. They apply to the whole process and provide no isolation between tasks. The run mode and environment (`core.Mode`, `core.EnvKind`, read through `State.Mode()`, `IsLive()`, `IsBacktest()`, `IsReal()`) and `NetDisabled()`, `ConcurNum()`, `NumTaCache()`, `ParallelOnBar()` have no package-level variable: they live on `core.State` only and are fixed at construction by the options of `core.NewState(parent, opts...)` (`WithMode`, `WithEnv`, `WithNetDisable`, `WithConcurNum`, `WithNumTaCache`, `WithParallelOnBar`, `WithLogger`, `WithMarkets`, `WithStartAt`), read without a lock.

## Core Structures

### Param
Parameter configuration structure, used to define and manage parameter values in the system, especially suitable for hyperparameter search scenarios.

Field descriptions:
- `Name string` - Parameter name
- `VType int` - Parameter value type, can be:
  - `VTypeUniform(0)` - Uniform linear distribution
  - `VTypeNorm(1)` - Normal distribution
- `Min float64` - Minimum parameter value
- `Max float64` - Maximum parameter value
- `Mean float64` - Mean value (effective for normal distribution type)
- `IsInt bool` - Whether it's an integer type
- `Rate float64` - Normal distribution rate parameter, default is 1. Higher values make random values tend towards Mean

### PerfSta
Strategy performance statistics structure, used to record statistical information for a strategy across all trading targets.

Field descriptions:
- `OdNum int` - Number of orders
- `LastGpAt int` - Order count at last clustering execution
- `Splits *[4]float64` - Split points array for performance grouping
- `Delta float64` - Multiplier for total profit before logarithmic processing

### JobPerf
Job performance structure, used to record strategy performance on a specific instrument (sid) and time period.

Field descriptions:
- `Num int` - Number of orders
- `TotProfit float64` - Total profit
- `Score float64` - Order multiplier, less than 1 indicates need to reduce order size, at least `PrefMinRate`(0.001); the stake is scaled by it (`GetAmount(amount float64) float64`), and the minimum order size comes from the instrument rule set (lot / minimum notional)

## Market and instrument state of State {#state}

Everything in `core.State` that relates to an instrument is keyed by sid (`orm.Instrument.ID`, `int32`); one symbol in two markets is two sids.

### MarketRef
The identity of one configured market of a task, plain data (for logs, reports and web payloads); the live market context (venue sessions, accounts) is `market.MarketCtx`.

- `Label string` - Market label (the key under `markets` in the configuration)
- `Profile string` - Rule profile
- `DataVenue string` - Data venue id
- `TradeVenue string` - Trading venue id, empty = research / backtest only
- `Type string` - Venue market type, empty = the venue's default

`State.Markets() []MarketRef` is in label order and set once when the task is created; read it with `MarketRefs()`, `MarketLabels() []string` and `MarketRef(label string) (MarketRef, bool)`.

### Instrument admission and bans
- `Pairs []int32`, `SetPairs(pairs, additionalAllowed []int32)`, `PairEnabled(sid int32) bool`, `AdmissionPairs() []int32`, `SetAdmissionPair(sid int32, enabled bool)`: the task's current instrument set and order admission
- `SetPairBanUntil(sid int32, untilMS int64)` (a non-positive value clears), `IsPairBanned(sid int32, nowMS int64) bool`, `BannedPairs() []int32`: instrument no-entry time
- `SetNoEnterUntil(account string, untilMS int64)` (a non-positive value clears), `NoEnterUntilFor(account string) (int64, bool)`: account-level no-entry time
- `SetStrategyTimeFrame(strategy string, sid int32, timeframe string)`, `StrategyTimeFrame(strategy string, sid int32) (string, bool)`: the timeframe a strategy selected for an instrument
- `AddTfPairHits(timeFrame string, sid int32, count int)`, `DrainTfPairHits() map[string]map[int32]int`: received bar counts per timeframe and sid
- `GetOdBook(sid int32) (*banexg.OrderBook, bool)`, `SetOdBook(sid int32, book *banexg.OrderBook)`: order book cache
- `OnExit(call func())`: registers an exit callback of this task; registering after `Stop()` runs it immediately; `OnExitCtx(call shutdown.Hook)` registers a callback that takes the shutdown context and returns an error. Callbacks run in reverse registration order and one failing does not skip the others

## Core Function Methods

### State.Sleep
`(s *State) Sleep(d time.Duration) bool` sleeps with an interrupt check; `NewStateWith(opts...)` creates a state when no parent context is needed. `Fail(err)` records the first fatal background error and cancels the context; `Fault() error` reads it.

Parameters:
- `d time.Duration` - Sleep duration

Returns:
- `bool` - Whether interrupted (true means normal sleep completion, false means interrupted)

## Performance Statistics Methods

Performance statistics belong to the task's `*core.State`; the entries below are its methods.

### State.PerfSta
`(s *State) PerfSta(strategy string) *PerfSta` gets strategy performance statistics; `SetPerfSta(strategy string, sta *PerfSta)` stores them.

Parameters:
- `strategy string` - Strategy name

Returns:
- `*PerfSta` - Performance statistics object

### State.JobPerf
`(s *State) JobPerf(key string) *JobPerf` reads job performance (a copy) by a key built with `KeyStratSidTf`; `SetJobPerf(key string, perf *JobPerf)` stores it and `PerformanceSnapshot()` returns copies of both tables.

### State.DumpPerfs
`(s *State) DumpPerfs(outDir string)` exports this task's performance statistics to a file.

Parameters:
- `outDir string` - Output directory path

## Utility Methods

### IsFiat
Determine if it's a fiat currency code.

Parameters:
- `code string` - Currency code

Returns:
- `bool` - Whether it's a fiat currency

### KeyStratSidTf
`KeyStratSidTf(stagy string, sid int32, tf string) string` builds the key `<strategy>_<sid>_<timeframe>` of one job's performance record; the sid is the identity of the instrument, so one symbol in two markets keeps two records.

Parameters:
- `stagy string` - Strategy name
- `sid int32` - Instrument sid
- `tf string` - Time frame

Returns:
- `string` - Combined key name

### MarshalYaml
Serialize object to YAML format.

Parameters:
- `v any` - Object to serialize

Returns:
- `[]byte` - Serialized byte array
- `error` - Error information

### FormatPairGroups
Formats grouped pairs for logs. Pairs are printed as given; nothing is parsed out of them.

Parameters:
- `items map[string][]string` - Items to group

- `doSort bool` - Sort values (sorts input slices in place)

Returns:
- `string` - String representation of grouped results

### SplitSymbol

`SplitSymbol(pair string) (base, quote, settle, identifier string)` splits generic `/`, `:`, `-` symbols such as `BTC/USDT:USDT`. Use the bound exchange capability for special symbols; this helper does not infer exchange identity.

### SplitDigits
`SplitDigits(s string) []string` splits on non-digit characters and returns the runs of digits, e.g. `"2006-01-02"` gives `["2006","01","02"]`.

## Numeric Utilities

### Ema
Exponential moving average. `NewEMA(alpha float64) *Ema` creates one; `Update(val float64) float64` updates and returns the current value: when the current value is 0 it takes `val` as the first value, otherwise `Val = Val*(1-alpha) + val*alpha`; a NaN/Inf input returns NaN and leaves the state unchanged. `Reset()` clears it.

### NumSet
Collects values of several keys per time bucket. `NewNumSet(alignUnit int64, callback func(int64, map[string]float64)) *NumSet` creates one; `Update(stamp int64, key string, val float64)` aligns `stamp` to `alignUnit` and, when a new bucket starts, calls `callback` with the previous bucket's timestamp and data.

## Parameter Generation Methods

### PNorm
Create normal distribution parameter.

Parameters:
- `min float64` - Minimum value
- `max float64` - Maximum value

Returns:
- `*Param` - Parameter object

### PNormF
Create normal distribution parameter with mean and rate.

Parameters:
- `min float64` - Minimum value
- `max float64` - Maximum value
- `mean float64` - Mean value
- `rate float64` - Rate

Returns:
- `*Param` - Parameter object

### PUniform
Create uniform distribution parameter.

Parameters:
- `min float64` - Minimum value
- `max float64` - Maximum value

Returns:
- `*Param` - Parameter object

## Order Related Methods

### IsLimitOrder
Determine if it's a limit order.

Parameters:
- `t int` - Order type

Returns:
- `bool` - Whether it's a limit order

### VenueOrderType
`VenueOrderType(odType string) (string, bool)` converts a banbot order type into the banexg order type and whether it is post-only; `OdTypeLimitMaker` (`"limit_maker"`) becomes `banexg.OdTypeLimit` with post-only.

## Constants

- Run mode/environment: `RunModeLive/BackTest/Data/Other`, `RunEnvProd/Test/DryRun`
- Direction: `OdDirtShort(-1)`, `OdDirtBoth(0)`, `OdDirtLong(1)`; order types: `OrderTypeEmpty/Market/Limit/LimitMaker`
- Price adjustment: `AdjNone(1)`, `AdjFront(2)`, `AdjBehind(3)`
- Websocket subscriptions: `WsSubKLine`, `WsSubDepth`, `WsSubTrade`
- Exit tags `ExitTag*`: including `ExitTagRoll` (`roll`, the position on a continuous contract moved to the next contract), `ExitTagExpiryGuard` (`expiry_guard`, closed N trading days before the contract expires), `ExitTagExpiry` (`expiry`, settled by the ledger at expiry), `ExitTagExercise` (`exercise`), `ExitTagRedeem` (`redeem`), `ExitTagStopLoss`, `ExitTagTakeProfit`, `ExitTagTrailingStop`, `ExitTagLiquidation`, `ExitTagPairDel` and others
- Backtest liquidation causes: `LiquidationMargin` (`margin_liquidation`), `LiquidationEquityDepleted` (`equity_depleted`)

## System Control Methods

### KillSwitch
Master switch for Agent writes, an instance (`NewKillSwitch() *KillSwitch`) created by the process root (`entry.Root`) and handed to all its Runtimes through `rtenv.Env.Kill`: a trip from any account under one root stops every Agent write of that root, while independent roots (tests, embedded hosts) never affect each other. `(*KillSwitch).Trip(reason, by) KillSwitchState` stops Agent-driven real-account writes (repeated calls keep the first reason and time), `Reset(by)` re-enables them, `State()` and `Tripped()` read it, and `Subscribe(fn func(KillSwitchState))` subscribes to changes (callbacks run synchronously, must not block, and cannot be removed). A nil switch is never tripped. `KillSwitchState{On, Reason, By, AtMS}`.

## Related responsibilities

Price access belongs to marketstate: use the PriceState methods of Runtime.Market.Prices (GetPriceSafeExpAt/SetPriceAt/SetPricesAt with explicit nowMS, addressed by sid or `*orm.Instrument`) and Runtime.Market.PairCopied for the crawler's K-line push progress. Strategy groups are printed with `PrintStratGroups()` of Runtime.Strategies (the State of `strat/engine`). core.CountDigit(text string) int counts Unicode digit characters.

State owns admission/performance/cancellation (see [Market and instrument state of State](#state)); Runtime injects concrete state. See [marketstate](marketstate.md), [runtime](runtime.md). Embedding hosts can create an independent state with `NewState(parent context.Context, opts ...Option) (*State, *errs.Error)`; `State` offers `Context()`, `Done()`, `Sleep(d)`, `Stop()` and `Close()`.
