# banbot Time-Series Strategy Engine Reference (AI Edition)

banbot time-series strategy (`engine: time_series`, default): interfaces, callbacks, order/position APIs, configuration, backtest vs live differences, pitfalls, examples. Baseline: banbot v1.1.1, banta v0.5.2, banexg v1.0.6; for code written for v0.9 or earlier read the migration table in §10.1 first. Cross-sectional factor and statistical arbitrage are separate engines.
Each `(run_policy, timeframe, symbol)` maps to one `*strat.StratJob`, and every bar (or custom data event) triggers one callback.

## 0. Quick Start
```go
// 1) Register: registered name = group:strategy; YAML run_policy[].name must match exactly
func init() { strat.AddStratGroup("demo", map[string]strat.FuncMakeStrat{"ma": MaFn}) } // or strat.RegisterStrategy("demo:ma", MaFn)
// 2) Factory: called once per run_policy, returns *strat.TradeStrat; use pol.Def/DefInt for hyperparameters and pol.Require/Requiref for cross-parameter constraints
// 3) Entry: package main blank-imports the strategy package, then cli.RunCmd()
```

Command `banbot <cmd> --config x.yml` (`--config` is repeatable; `--config-data` inline YAML; `--no-default` ignores the default config files):
- `backtest`: `--timerange 20240101-20250101`, `--timestart/--timeend`, `--pairs BTC/USDT,ETH/USDT`, `--separate` (run each policy separately), `--bt-strict`, `--stake-amount` (overrides stake_amount), `--prg <prefix>`.
- `trade`: live / paper trading (`env: dry_run`).
- `kline down|load|agg|verify|export|purge|adj-calc`, `series down|list`, `data export|import`, `init`, `optimize`/`bt-opt` (§8), `hub`.

## 1. Common Basics
### 1.1 Time and Timeframes
- Timestamps are **int64 milliseconds**. `TimeStart` = start of the current bar; `TimeStop`/`EndMS` = end of the current bar (= start of the next bar).
- Timeframes via `ta.ParseTimeFrame`: `<positive integer><unit>`, units `s m h d w M(month, uppercase) q y`; `m` != `M`. E.g. `1m 5m 1h 4h 1d 1w 1M`.
- `BarEnv.TFMSecs` is the timeframe in milliseconds; `s.Env.BarCount(ms)`: number of bars from ms to the end of the current bar (float64).
- **UTC Virtual Trading Session Primitives (`github.com/banbox/banbot/market/calendar`)**:
  - Anchors are minutes from `00:00 UTC` passed as plain ints (no named constants), e.g. `0`, `8*60`, `13*60+30`.
  - Predefined windows are a data table: `calendar.NamedSession(name) (calendar.UTCSessionWindow{Name, StartMin, EndMin}, ok)` (methods `.Contains(ms)`/`.DurationMinutes()`): `UTC0`, `Asia`(`00:00–08:00`), `London`(`07:00–16:00`), `NewYork`(`13:30–21:00`), `USCash`(`13:30–20:00`), `CME`(`23:00–22:00` cross-midnight), `KillzoneAsia`(`00:00–04:00`), `KillzoneLondon`(`07:00–10:00`), `KillzoneNewYork`(`12:00–15:00`), `KillzoneLondonExit`(`15:00–17:00`).
  - Entry-session / trading-window filters: `calendar.BarInUTCWindow(e.TimeStart, e.TimeStop, startMin, endMin) bool` (true when the bar overlaps the window; always true once the bar is not shorter than the gap between windows, so coarse timeframes never get zero trades from a session filter); weekday filters: `calendar.BarTouchesUTCWeekdays(e.TimeStart, e.TimeStop, time.Monday, ...) bool` (true when the bar covers any of the UTC weekdays, so 1d/3d bars do not depend on the day they open on).
  - Functions: `calendar.InUTCWindow(ms, startMin, endMin) bool` (a single timestamp; half-open `[startMin, endMin)`, wraps across midnight when `startMin > endMin`); `calendar.SessionDayIndex(ms, anchorMinutesUTC) int64` (Euclidean floor division for any anchor trading day); `calendar.SessionStartMS(ms, anchorMinutesUTC) int64`; `calendar.MinutesIntoSession(ms, anchorMinutesUTC) int` (`[0, 1439]`); `calendar.IsNearSessionEnd(e.TimeStart, e.TimeStop, closeMinutesUTC) bool` (timeframe-adaptive EOD flatten check across `<1d` bars, supporting negative buffers like `-15`=`23:45 UTC`; returns `false` for `>=1d`).
- **UTC Calendar, Seasonality, Turn-of-Month, Expiry & Cross-Timeframe DCA Primitives (`github.com/banbox/banbot/market/calendar`)**:
  - Calendar decomposition & month boundaries (zero-allocation, leap-year aware): `calendar.UTCCalendarParts(ms) (year int, month time.Month, day int, weekday time.Weekday, hour, minute int)`, `calendar.IsLeapYearUTC(year) bool`, `calendar.DaysInMonthUTC(year, month) int`, `calendar.DaysFromMonthStartUTC(ms) int` (`0` on the 1st), `calendar.DaysBeforeMonthEndUTC(ms) int` (`0` on the last day of the month, e.g. Feb 28/29 or Mar 31), `calendar.IsTurnOfMonthUTC(ms, lastNDays, firstMDays) bool` (Turn-of-Month window covering the last `lastNDays` or first `firstMDays` calendar days).
  - Weekdays, week-of-month & monthly settlement/expiry: `calendar.DayOfWeekUTC(ms) int` (`0=Sunday..6=Saturday`), `calendar.ISODayOfWeekUTC(ms) int` (ISO `1=Monday..7=Sunday`), `calendar.WeekOfMonthUTC(ms) int` (`1..5` via `(day-1)/7+1`), `calendar.NthWeekdayOfMonthUTC(year, month, weekday, n) int` & `calendar.IsNthWeekdayOfMonthUTC(ms, weekday, n) bool` (e.g. `n=3, time.Friday` for US equity/CME monthly OPEX; returns `0`/`false` if absent), `calendar.LastWeekdayOfMonthUTC(year, month, weekday) int` & `calendar.IsMonthlyExpiryDayUTC(ms, weekday) bool` (e.g. `calendar.IsMonthlyExpiryDayUTC(ms, time.Friday)` for crypto monthly/quarterly options & futures settlement on the last Friday).
  - Seasonal month windows & timeframe-agnostic periodic triggers: `calendar.InMonthRangeUTC(ms, startMonth, endMonth) bool` (`1..12` inclusive; wraps across year-end when `startMonth > endMonth`, e.g. `InMonthRangeUTC(ms, 11, 4)` for the Nov–Apr Halloween / "Sell in May" window); `calendar.IsFirstBarOfPeriodUTC(prevBarMS, curBarMS, period) bool` (`period` supports `"day"`/`"week"`[UTC Monday]/`"month"`/`"quarter"`/`"year"`; track the previous `e.TimeStart` unconditionally in `s.More`, safely returns `false` when `prevBarMS <= 0` or out-of-order, and guarantees exactly one trigger per period across `5m/15m/1h/4h/1d/3d` without missing coarse bars that skip `day == 1` or `hour == 0`).

### 1.2 Symbols and Markets
- Symbols: spot `BASE/QUOTE`, contract `BASE/QUOTE:SETTLE` (delivery contracts carry an extra identifier segment). `core.SplitSymbol(pair) (base, quote, settle, id)`. Configuration and subscriptions also accept a short name (`BTC`, expanded by the `quote` of its market) or `label@symbol` (e.g. `spot@BTC/USDT`).
- Markets are declared in configuration under `markets.<label>` (§1.6); one instance can run several markets and `run_policy[].markets` selects the markets a strategy runs on. The same code listed in two markets is two instruments (two sids, two jobs). For cross-market setups such as spot/perp basis or funding arbitrage, declare the spot and the perp market separately and subscribe the other market with `s.Feeds().Ref("spot@BTC/USDT", tf)`. banexg market type constants `MarketSpot="spot" MarketMargin MarketLinear MarketInverse MarketOption` correspond to `markets.<label>.type`.
- `*orm.Instrument` (`s.Ins` is the current job's instrument): `ID int32` (the sid), `Symbol`, `Scope` (MIC of the listing exchange, else the venue id), `Asset` (`crypto stock etf index future forex cfd bond`), `Kind` (`orm.KindSpot/KindPerp/KindFuture/KindOption`), `Inverse bool`, `Base/Quote/Settle`, `Multiplier/Tick/Lot/MinQty float64`, `ListMs/DelistMs/Expiry int64`, `Combined bool`, `AggRules string`. There is no `Exchange/ExgReal/Market` field; read trading rules from `s.Facts().Rules()` (§3.3).
- Strategies must not contain per-exchange or per-market special-case branches; adapt through `s.Facts().Rules()` and `s.Facts().Cal()`.

### 1.3 Numeric and Unit Conventions
- Prices/amounts are `float64`; not ready = `NaN`;
- Ratio fields: `Spec.StopLoss/TakeProfit`, the options `Risk/StopLossRate/TakeProfitRate/Rate`, `TakeProfitTarget.Rate/ExitRate`, the `Trail` callback (percentage, [0.05,50]); `0.05` = 5% (`Risk(0.01)` = 1% account equity risk), leverage not applied.
- Distance fields: the options `StopLossDist`/`TakeProfitDist` are **price distances** (absolute values, not multiples), e.g. `atr*2`; `StopLoss`/`TakeProfit` and the `Trail` activation are **prices**.
- `InOutOrder.ProfitRate` **excludes leverage** (PnL / entry notional value); `Profit` is the quote-currency amount after fees.
- `core.AmtDust=1e-8`. There is no global minimum order amount: the minimum order comes from the instrument rule set (`s.Facts().Rules().Lot/MinQty/MinNotional`, §3.5). `Notional` is an amount in the account base currency (`base_currency`), `Amount` is the quantity of the asset.
- Quantity units: for spot, linear crypto contracts and crypto options `Amount` is in units of the underlying coin (`Multiplier=1`); coin-margined (inverse) contracts are counted in contracts, `Multiplier` = face value per contract, PnL = face × contracts × (1/entry − 1/exit) in the settlement coin (negated for shorts), and the average price of a position is the harmonic average; `base_currency` must then be the settlement coin (one per config).

### 1.4 banexg Common Types
- `banexg.Kline`: `Time int64`(ms) `Open High Low Close Volume Quote BuyVolume float64` `TradeNum int64` (same as `ta.Kline`); `PairTFKline` = Kline + `Symbol TimeFrame`
- `Ticker`: `Symbol TimeStamp Bid/Ask/BidVolume/AskVolume High/Low/Open/Close/Last BaseVolume/QuoteVolume MarkPrice/IndexPrice`; `Trade`: `ID Symbol Side Type Amount Price Cost Order Timestamp Maker Fee`
- `OrderBook`: `Symbol TimeStamp Asks/Bids *OdBookSide` (`Price []float64`, `Size []float64`; bids descending, asks ascending)
- `Order`: `ID ClientOrderID Status Symbol Type Side Price Average Amount Filled Remaining Cost Fee Timestamp …`; `Position`: `Symbol Side(long/short) Contracts EntryPrice MarkPrice Notional Leverage UnrealizedPnl LiquidationPrice MarginMode …`
- `Market`: `Symbol Base Quote Settle Type Spot Swap Future Linear Inverse Active Taker Maker ContractSize Precision *Precision Limits *MarketLimits`; `Precision`: `Amount Price Base Quote` and `ModeAmount/ModePrice/ModeBase/ModeQuote` (values `banexg.PrecModeDecimalPlace/PrecModeSignifDigits/PrecModeTickSize`); `Balances`: `Free Used Total map[string]float64`, `Assets map[string]*Asset`

Constants: side `OdSideBuy="buy" OdSideSell="sell"`; order types `OdTypeMarket OdTypeLimit OdTypeStopMarket OdTypeStopLimit OdTypeTakeProfitMarket OdTypeTakeProfitLimit OdTypeTrailingStopMarket` (the post-only type is banbot's `core.OdTypeLimitMaker="limit_maker"`); statuses `OdStatusOpen/PartFilled/Filled/Canceled/Canceling/Rejected/Expired` (strings); position side `PosSideLong/Short/Both`; margin `MarginCross/MarginIsolated`; position mode `PosModeHedge/PosModeOneWay`; TimeInForce `GTC IOC FOK GTX GTD PO`.

### 1.5 core Constants
- `core.OdDirt*`: `OdDirtShort=-1 OdDirtBoth=0 OdDirtLong=1`. **The zero value is Both** (`Exit()` without `OnSide` closes all directions by default).
- `core.OrderType*`: `OrderTypeEmpty=0` (market price), `OrderTypeMarket/Limit/LimitMaker`; `core.IsLimitOrder(t)`.
- `core.RunEnvProd="prod" RunEnvTest="test" RunEnvDryRun="dry_run"`.
- Distributions `core.VTypeUniform/VTypeNorm`; `PNorm(min,max)` (mean is the default initial value), `PNormF(min,max,mean,rate)`, `PUniform(min,max)`.
- System exit tags (custom ones allowed): `stop_loss take_profit trailing_stop draw_down bot_stop pair_del force_exit data_stuck liquidation env_end`, etc.

### 1.6 Configuration (common YAML parts)
Layering: data-dir `config.yml` + `config.local.yml`, then overlaid by `--config`. Root keys (all optional):
- `name`, `env`: bot name; prod/test/dry_run
- `markets.<label>` (required, at least one): `venue` (data and orders on the same venue; write `data`+`broker` when they differ), `type: spot|margin|linear|inverse|option`, `kind: spot|perp|future|option`, `quote`, `asset`, `profile` (rule profile: `crypto us_stock hk_stock cn_stock cn_future us_future forex bond`; optional when the label is a profile name)
- `venues.<venue id>`: venue parameters passed to banexg (snake_case→camelCase), e.g. `proxy`, `fees.linear.taker`; `leverage`: default leverage
- `base_currency`, `fx_rates`: account base currency (stake amounts, wallets and equity are expressed in it; optional when every market has the same `quote`); fixed rates such as `{USDT/USD: 1}`
- `stake_amount` / `stake_pct` / `max_stake_amt`: base amount per order (in `base_currency`); percentage (takes precedence over stake_amount); upper limit
- `open_vol_rate`(1): upper ratio of order volume / average volume of the last 5 bars
- `min_open_rate`(0.5): when the balance is below the stake, the order is still opened with the remaining balance if balance/stake is at least this ratio
- `wallet_amounts`: initial backtest wallet, e.g. `{USDT: 10000}`
- `time_start`/`time_end` or `timerange`: data start/end (timestamp/date/datetime)
- `run_timeframes`: allowed timeframes (strategy may override)
- `run_policy`: strategy list, multiple can run simultaneously
- `pairs`/`pairlists`/`pairmgr`: static symbols / dynamic filter chain / scheduled refresh
- `max_open_orders`, `max_simul_open`: global max open orders; max simultaneous new orders within the same bar
- `order_bar_max`(500): max number of bars simulated backward in backtest when searching for "orders still open before start"
- `bt_net_cost`(15 seconds): backtest order latency (simulated slippage)
- `bt_strict`, `bt_no_kline_download`, `bt_legacy_intrabar`, `bt_legacy_order_metrics`: backtest strict / legacy-behavior switches
- `close_on_stuck`(20 minutes): in live trading, close all positions if no bar arrives within the timeout
- `fatal_stop`, `fatal_stop_hours`(8): global loss circuit breaker
- `accounts.<acc>`: `stake_rate stake_pct leverage max_stake_amt max_pair max_open_orders no_trade`; order venue `venue` (optional when all markets share one broker venue); credentials `prod`/`test: {api_key, api_secret}`
- `database`: `url`, `db_type: questdb/timescale` (auto-detected if empty), `auto_create`, `max_pool_size`, etc.
- `api_server`, `rpc_channels`, `webhook`, `mail`: services and notifications
- `ai_advice`: omitted = off; `mode: off|shadow|paper|replay`, `policies`, `posture`, `review`, `propose.enabled`; `env: prod/test` accepts only off (§3.11)

`run_policy[]` keys:
- `name`: registered name `group:strategy`; `engine` defaults to `time_series`
- `markets`: market labels this strategy runs on (one value or a list); omitted = every market, and `pairs` are resolved only inside these markets
- `run_timeframes`: timeframes allowed for this strategy (overrides root level); the legacy key `timeframes` is removed (strict loading rejects it as an unknown key; `tool migrate-strategy` converts it to `run_timeframes`)
- `refine_tf`: matching timeframe: string (`1m`) or integer (multiple relative to the main timeframe, `5` = 1/5)
- `filters` / `pairs`: symbol filter chain (same format as `pairlists` elements) / fixed symbol list
- `max_pair`, `max_open`, `max_simul_open`, `order_bar_max`: limits on symbol count and order count (`order_bar_max` overrides `TradeStrat.OdBarMax`)
- `min_tf_score`: overrides `TradeStrat.MinTfScore`; `0` keeps every pair of a fixed universe regardless of its K-line quality score
- `stake_rate`: order multiplier (>0 overrides `TradeStrat.StakeRate`)
- `stop_loss`: strategy default stop-loss ratio: `0.05` or `"5%"` (overrides `TradeStrat.StopLoss`); integer form (e.g. `5`) errors, 0 is ignored, negative errors
- `dirt`: `any/long/short` (direction restriction)
- `universe`: overrides the instrument universe of the policy markets
- `roll`: position policy at a contract roll, `auto` (default) / `manual` / `close_only`
- `capital_weight`: share of account capital `[0,1]`; `no_review_apply`: AI reviews never change this policy's orders
- `params`: scalar hyperparameters `{name: float}`, read via `pol.Def/DefInt`
- `pair_params`: `{pair: {name: value}}` per-symbol hyperparameters; when present, the factory is **called again** for that symbol, so closure variables are independent per symbol
- `strat_perf`: automatic strategy-symbol performance down-weighting: `enable min_od_num max_od_num min_job_num mid_weight bad_weight`
- Other unknown keys: go into `Policy.More`, read via `pol.More[...]`

Hyperparameters: `pol.Def("name", dv, core.PNorm(lo,hi)) float64`, `pol.DefInt(...) int`. Names must be valid identifiers; values come from `params`, falling back to `dv` when not configured. Validate cross-parameter constraints inside the factory with `pol.Require(cond, msg)` or `pol.Requiref(cond, format, args...)` (e.g. `pol.Require(fast < slow, "require fast < slow")`); when false, the process exits with `Error: [BadConfig] <msg>` so parameter search marks the trial invalid and skips it instead of crashing (do not write ad-hoc `panic(...)`). `pol` is read-only and shared by all jobs; **do not store hyperparameters in structs or `More`**.

### 1.7 Runtime Isolation (v0.5+)
- The factory signature is fixed: `func(pol *config.RunPolicyConfig) *strat.TradeStrat`. Do not keep orders, indicators, or per-symbol state in package-level variables (put them in `StratJob.More`), and do not store Runtime/State objects yourself.

## 2. banta Indicator Library (`github.com/banbox/banta`, alias `ta`)
### 2.1 Call Model
- Inputs and outputs are all `*ta.Series`; each bar is computed only once and cached; repeated calls with the same args on the same bar return the cached result.
- Multi-output indicators return multiple `*Series` (or `.Cols`), received together.
- Reading values: `x.Get(0)` current, `x.Get(1)` previous bar, `x.Get(i)` the i-th bar back. Insufficient data outputs NaN (check with `e.Close.Len()`, or let `WarmupNum` cover the longest period).
- The vector (non-cached) version is in `github.com/banbox/banta/tav` (batch research); strategy callbacks use `ta`.
- Series are bounded: `MaxCache` (= `NumTaCache`, default 1500); when it reaches 1.5×MaxCache, OHLC is Cut back to MaxCache, so history length is typically 1500~2249.
- Custom indicators (computed incrementally per bar, `To` reuses the cache):

```go
func MyMax(obj *ta.Series, period int) *ta.Series {
	res := obj.To("_mymax", period) // derived series cached by (name, period)
	if res.Cached() {
		return res
	}
	if obj.Len() < period {
		return res.Append(math.NaN())
	}
	return res.Append(slices.Max(obj.Range(0, period))) // Range returns most recent first
}
```

### 2.2 BarEnv and Series
```go
type BarEnv struct { // s.Env is the main timeframe; for auxiliary/cross-symbol bars use s.Feeds().Env(symbol, tf) or DataFields.BarEnv()
    TimeStart, TimeStop int64; Exchange, MarketType, Symbol, TimeFrame string; TFMSecs int64
    BarNum, MaxCache, VNum int
    Open, High, Low, Close, Volume, Quote, BuyVolume, TradeNum *Series
}
type Series struct { ID int; Env *BarEnv; Data []float64; Cols []*Series; Time int64; More interface{}; ... }
```

- `Get(i int) float64`: i=0 is the latest, out of range gives NaN
- `Range(start, stop int) []float64`: most recent first, `[start, stop)`; returns a copy
- `RangeValid(start, stop) ([]float64, []int)`: skips NaN, returns values and bar offsets
- `Len() int`: history length (uses the first column if Cols exist)
- `Back(n int) *Series`: shift back n bars: `x.Back(1).Get(0)` = previous bar's value
- `To(name string, v int) *Series`: get/create a derived series by (name, v) (**recommended**)
- `Cached() bool`: whether it has already been computed on this bar
- `Append(v)/Set(v)`: write (`float64/int/[]float64/[]*Series`), for custom indicators only
- `Add/Sub/Mul/Div/Min/Max(obj)`: `obj` is `*Series/int/float32/float64`, returns a derived series
- `Abs()`, `Cut(keep int)`: absolute value; truncate history (afterwards the usable length of `Back/Range` shrinks)
- `Cross(obj) int`, `CrossUp(obj)/CrossDown(obj) bool`: see below
- `CopyTo(e *BarEnv)`: copy to another BarEnv
- `BarEnv.OnBar(barMs,o,h,l,c,v,quote,buyVol,tradeNum) error`/`OnBar2(...)`, `ta.NewBarEnv(exg,market,symbol,tf) (*BarEnv,error)`: build your own BarEnv and feed data (not needed in strategy callbacks)

`Cross`:
- Signed integer: positive = cross up, negative = cross down, 0 = no record; |value|−1 = number of bars since the latest cross. **A cross up on this bar is `1`, then `2,3,…`; cross down `-1,-2,…`**.
- For events use `== 1`/`== -1`; `CrossUp()/CrossDown()` = `Cross>0/<0` is a **state** of "direction of the latest cross".
- Recording starts **from the first time Cross is called on that Series**, history is not replayed; it must be called unconditionally on every bar.
- Comparison target: `Series` (compares `Get(0)`) or a numeric constant (`int`/`float64`, cache key hashes exact `math.Float64bits`, so distinct float constants never collide).
- **Synthetic Bars (Renko / Range / Volume / Dollar Bars)**: store the builder (e.g. `ta.NewRenkoATR(14, 1.0)`, `ta.NewRangeBarPct(0.005)`, `ta.NewDollarBarBuilder(quoteThresh)`) inside `s.More`, and feed `1m`/`5m` main bars via `builder.UpdateFromEnv(e, func(renkoEnv *ta.BarEnv) { ... })`; `onBrick` fires causally for each completed synthetic bar where any `ta.*` indicator can be evaluated on `renkoEnv`.

### 2.3 Indicator List
Conventions: signatures omit the package name. **Go has no default parameters, so you must pass them explicitly** (only the variadic params of `CCI`, `ADX`, `DMI`, `StochF/STOCHF` have implicit defaults); `〔…〕` denotes default/common parameter values.
All standard recursive and sliding-window indicators are O(1)/O(W) incremental state machines, and multi-input caches hash every input `*Series` identity plus exact `math.Float64bits` parameter values (distinct input combinations or float constants never collide); only a few legacy compatibility wrappers marked **(full)** recompute over history (prefer their standard incremental counterparts).

**Price, Composite and Synthetic Bars**

- `AvgPrice(e *BarEnv)`: (H+L+C)/3
- `HL2(h,l)`, `HLC3(h,l,c)`, `HLCC4(h,l,c)`, `OHLC4(o,h,l,c)`: (H+L)/2, (H+L+C)/3, (H+L+2C)/4, (O+H+L+C)/4
- `Abs(a)`, `Change(a)`, `Sub(a,b)`: \|a\|, a−a[1], a−b
- `HeikinAshi(e) (ho,hh,hl,hc *Series)`: Heikin-Ashi candles
- `NewRenkoFixed(brickSize float64)`, `NewRenkoPct(pct float64)`, `NewRenkoATR(atrPeriod int, atrMult float64) *RenkoBuilder`: fixed, percentage, or dynamic ATR Renko builders (feed via `.UpdateFromEnv(srcEnv, onBrick)`)
- `NewRangeBarBuilder(rangeSize float64)`, `NewRangeBarPct(pct float64) *RangeBarBuilder`, `NewVolumeBarBuilder(volumeThreshold float64) *VolumeBarBuilder`, `NewDollarBarBuilder(quoteThreshold float64) *DollarBarBuilder`: causal Range, Volume, and Dollar synthetic bar builders

**Moving Averages and Online Filters**

- `SMA(obj, period)`: simple mean; NaN when valid values are fewer than period
- `EMA(obj, period)`: = `EMABy(obj,period,0)`, α=2/(n+1)
- `EMABy(obj, period, initType int)` 〔0〕: 0: initialize with SMA of the first period bars; 1: initialize with the first valid value
- `RMA(obj, period)`, `SMMA`: = `RMABy(obj,period,0,NaN)`, Wilder α=1/n
- `RMABy(obj, period, initType int, initVal float64)` 〔0, NaN〕: non-NaN initVal is used as the first previous value; otherwise same as EMABy
- `WMA(obj, period)` 〔9〕: linearly weighted, weights 1..n
- `HMA(obj, period)` 〔9〕: WMA(2·WMA(p/2)−WMA(p), √p)
- `DEMA(obj, period)` / `TEMA(obj, period)`: 2·EMA−EMA(EMA) / 3·EMA1−3·EMA2+EMA3
- `T3(obj, period)`: Tillson T3, vFactor fixed at 0.7
- `TRIMA(obj, period)`: SMA(SMA(obj,(p+1)/2), p/2+1)
- `ZLMA(obj, period)`: zero-lag EMA: EMA(obj+obj−obj[(p−1)/2])
- `VIDYA(obj, period)`: variable-length EMA with α=2/(p+1) modulated by \|CMO\|, first value SMA
- `KAMA(obj, period)` 〔10〕: = `KAMABy(obj,period,2,30)`
- `KAMABy(obj, period, fast, slow int)` 〔10, 2, 30〕: adaptive by efficiency ratio ER; NaN when ER is not ready
- `ALMA(obj, period int, sigma, distOff float64)` 〔10, 6.0, 0.85〕: Arnaud Legoux Gaussian-weighted MA
- `McGinleyDynamic(src, period)`: McGinley adaptive dynamic moving average
- `SSF(obj, period)`: Ehlers two-pole SuperSmoother filter
- `Butterworth2(src, period)`, `GaussianFilter(src, period, poles int)`〔poles 1..4〕, `LaguerreFilter(src, gamma float64)`〔0..1〕: 2-pole Butterworth, multi-pole Gaussian, and Ehlers Laguerre low-lag filters
- `Kalman1D(src, processNoise, measNoise float64)`, `KalmanTrend(src, processNoise, measNoise float64) (level, velocity)` 〔common 0.01, 0.1〕: 1D random-walk and 2D local linear trend (level + velocity) online Kalman filters
- `SWMA(obj)`: fixed 4-point weights (1,2,2,1)/6
- `EhlersMAMA(obj, fastLimit, slowLimit float64) (mama, fama)` 〔0.5, 0.05〕: standard Ehlers Hilbert-phase adaptive MAMA/FAMA (legacy `MAMA(obj, fast, slow)` is a simplified compatibility helper (full); prefer `EhlersMAMA`)
- `VWMA(price, vol, period)` 〔20〕: Σ(price·vol)/Σvol, rolling window
- `VWAP(first, second *Series, rest ...*Series)`: cumulative unanchored VWAP; for session-anchored daily/weekly resets use `SessionVWAP`/`SessionVWAPBands`/`WeeklyVWAP` below
- `Sum(obj, period)`: rolling sum, skips NaN; NaN when valid values are fewer than period

**Momentum and Oscillators**

- `RSI(obj, period)` 〔14〕: Wilder RSI 0~100; the first period deltas are initialized with a simple mean
- `RSI50(obj, period)`: RSI−50
- `LaguerreRSI(src, gamma float64)` 〔0.5〕: Ehlers 4-stage Laguerre RSI (`0~100`)
- `ROC(obj, period)` 〔9〕: (close−close[n])/close[n]×100
- `ROCR(obj, period)`: close/close[n] (ratio, not percentage); NaN when the denominator is 0/NaN
- `MOM(obj, period)`: close−close[period]
- `PPO(src, fast, slow, signal int) (ppo, sig, hist)` 〔12, 26, 9〕: Percentage Price Oscillator
- `CMO(obj, period)` 〔9〕: = `CMOBy(obj,period,0)`
- `CMOBy(obj, period, maType int)` 〔9, 0〕: Chande momentum oscillator −100~100; 0 = TA-Lib Wilder smoothing, 1 = TradingView simple sum
- `RMI(obj, period, montLen int)` 〔14, 3〕: relative momentum index 0~100 (RMA smoothing of montLen up/down moves)
- `CRSI(obj, period, upDn, roc int)` 〔3, 2, 100〕: Connors RSI = `CRSIBy(...,0)`
- `CRSIBy(obj, period, upDn, roc, vtype int)` 〔3, 2, 100, 0〕: (RSI + RSI of UpDown + rank)/3; vtype 0 = PercentRank of ROC(1), 1 = ROC(roc)
- `PercentRank(obj, period)`: within the window (period bars, including current), count of prior values ≤ current ×100/period; NaN if insufficient
- `TD(obj)`: DeMark sequential count (compares with 4 bars ago, accumulates in the same direction, resets on reversal), first 4 bars NaN
- `UpDown(obj, vtype int)`: consecutive up/down count; 0 = TradingView convention, 1 = classic ±1 only
- `KDJ(high, low, close, period, sm1, sm2 int) (K, D, RSV)` 〔9, 3, 3〕: RMA smoothing
- `KDJBy(high, low, close, period, sm1, sm2 int, maBy string) (K, D, RSV)` 〔maBy `"rma"`/`"sma"`〕: other maBy values panic
- `Stoch(high, low, close, period)` 〔14〕: 100·(close−LL)/(HH−LL), outputs 50 when the range is 0
- `STOCH(close, high, low, period)` 〔14〕: same as Stoch, **parameter order close,high,low** (do not mix up)
- `StochF(high, low, close, period int, smooth ...int) (fastK, fastD)` 〔smooth omitted or ≤0 = 3〕: fastK raw value, fastD=SMA(K,smooth)
- `STOCHF(close, high, low, period int, smooth ...int)` 〔same as StochF〕: parameter order close,high,low
- `StochRSI(obj, rsiLen, stochLen, maK, maD int) (fastK, fastD)` 〔14,14,3,3〕: RSI→Stoch→SMA(maK)→SMA(maD)
- `WillR(e *BarEnv, period)`, `WillRHL(high, low, close *Series, period int)`, `WilliamsPercent(high, low, close, period)` 〔14〕: Williams %R −100~0 (`WillR` reads `BarEnv`; `WillRHL`/`WilliamsPercent` accept `*Series`)
- `CCI(obj, args ...interface{})` 〔period 20〕: `CCI(close, period)`; `CCI(high, low, close, period)` uses HLC3; (src−SMA)/(0.015·AvgDev)
- `AO(high, low, fast, slow int)`: SMA(HL2,fast)−SMA(HL2,slow)
- `DPO(obj, period)`, `Dpo`: pandas-ta non-centered: close−SMA(close,period) lagged by floor(period/2)+1 bars
- `FisherTransform(high, low, period) (fisher, trigger)` 〔9〕: standard Ehlers 0.33/0.67 smoothed Fisher Transform with 1-bar `trigger` signal line (legacy `Fisher(high, low, period)` is unsmoothed single-line)
- `WaveTrend(high, low, close, chLen, avgLen, maLen int) (wt1, wt2)` 〔10, 21, 4〕: LazyBear WaveTrend oscillator
- `QQE(src, rsiPeriod, sf int, wp float64) (rsiMA, trailing, dir)` 〔14, 5, 4.236〕: Quantitative Qualitative Estimation smoothed RSI trailing bands & direction `±1`
- `ULTOSC(high, low, close, short, medium, long int)` 〔7, 14, 28〕: ultimate oscillator, weights 4/2/1
- `TRIX(obj, period)`: single-bar percentage change of the triple EMA, no signal line
- `TSI(obj, short, long int)`: EMA(EMA(Δ,short),long)/EMA(EMA(\|Δ\|,short),long)×100
- `STC(obj, period, fast, slow int, alpha float64)` 〔12, 26, 50, 0.5〕: Schaff trend cycle 0~100
- `KST(obj, r1,r2,r3,r4, s1,s2,s3,s4 int)` 〔common 10,15,20,30,10,10,10,15〕: Σ wᵢ·SMA(ROC(rᵢ)%, sᵢ), weights 1,2,3,4; **no signal line**
- `CTI(obj, period)` 〔20〕: correlation trend indicator −1~1 (linear-regression correlation)
- `Stiffness(obj, maLen, stiffLen, stiffMa int)` 〔100, 60, 3〕: 0~100: bound=SMA−0.2·StdDev, count bars within stiffLen where close>bound, then EMA(stiffMa)
- `DV2(h, l, c, period, maLen int)` 〔252, 2〕: bounded DV2 0~100, percentile rank of the maLen average (not the backtrader version)
- `ER(obj, period)` 〔8〕: Kaufman efficiency ratio 0~1 = \|net change\|/Σ\|per-bar change\|

**Trend**

- `MACD(obj, fast, slow, smooth int) (macd, signal)` 〔12, 26, 9〕: SMA initialization
- `MACDBy(obj, fast, slow, smooth, initType int)` 〔initType 0〕: 0 = SMA initialization (international convention), 1 = first valid value (Chinese/MyTT convention)
- `ADX(high, low, close, period int, smoothing ...int)` 〔14; smoothing omitted/0 = period〕: classic ADX
- `ADXBy(high, low, close, period, smoothing, method int)` 〔14, 0, 0〕: method 0: RMA-smoothed DX; 1: SMA-smoothed DX
- `WilderDX(high, low, close, period)` 〔14〕: standard Wilder RMA-smoothed directional index DX (legacy `DX` is unsmoothed single-bar (full); prefer `WilderDX`/`ADX`/`DMI`)
- `DMI(high, low, close, period int, smoothing ...int) (+DI, −DI, ADX)` 〔smoothing omitted = period〕: smoothing applies only to ADX, DI uses period
- `PluMinDI(high, low, close, period) (+DI, −DI)`, `PluMinDM(high, low, close, period) (+DM, −DM)` 〔14〕: Wilder convention
- `Vortex(high, low, close, period) (viPlus, viMinus)` 〔14〕: Vortex indicator VI+/VI−
- `Aroon(high, low, period) (Up, Osc, Dn)`, `AroonOsc(high, low, period)`, `AROONOSC`: Up−Dn, −100~100
- `SAR(high, low, step, max float64)`, `PSAR` 〔0.02, 0.2〕: parabolic SAR (TA-Lib convention); returns a **price**
- `Supertrend(high, low, close, period int, multiplier float64)`, `SupertrendDir(high, low, close, period int, multiplier float64) (line, dir)` 〔common 10, 3〕: `Supertrend` returns trend line price; `SupertrendDir` also returns direction (`+1` long / `-1` short)
- `ChandelierExit(high, low, close, period int, mult float64) (longStop, shortStop, dir)` 〔22, 3.0〕: Chandelier trailing stops and ratchet direction `±1`
- `SSLChannel(high, low, close, period) (sslUp, sslDown)` 〔10〕: high/low SMA channel flip lines
- `Alligator(src, jawLen, teethLen, lipsLen, jawOff, teethOff, lipsOff int) (jaw, teeth, lips)` 〔13, 8, 5, 8, 5, 3〕, `Fractals(high, low, n int) (upFractal, downFractal)` 〔2, right-confirmed causal〕: Bill Williams Alligator and Fractals
- `ElderRay(high, low, close, period) (bullPower, bearPower)` 〔13〕, `WaddahAttar(close, fast, slow, bbLen int, bbMult, mult float64) (trend, explosion)` 〔20, 40, 20, 2.0, 150〕: Elder-Ray bull/bear power and Waddah Attar Explosion
- `PMAX(high, low, close, period int, multiplier float64) (line, dir)` 〔common 10, 3〕: EMA(close,period)±mult·ATR(period) ratchet line and direction `±1`
- `Ichimoku(high, low, close, conversion, base, span int) (conv, base, spanA, spanB, lag)` 〔9, 26, 52〕: **spanA/spanB are not shifted forward by base bars** (take `Back(base)` to compare against the current cloud)
- `UTBot(c, atr *Series, rate float64)` 〔rate commonly 1〕: breakout event signal (1=buy, −1=sell, 0=none)
- `LinReg(obj, period)`, `LinRegAdv(obj, period int, angle, intercept, degrees, r, slope, tsf bool)`, `LinearRegAngle(obj, period)`/`LINEARREG_ANGLE`, `Slope(obj, period)`, `RSquare(src, period)`: linear regression endpoint, slope, angle, and R²
- `Correlation(a, b, period)`, `RollingBeta(y, x, period) (beta, alpha)`: rolling Pearson correlation and OLS beta/alpha
- `CHOP(e *BarEnv, period)`, `CHOPHLC(high, low, close *Series, period int)` 〔14〕: Choppiness Index (higher = choppier, lower = trending)

**Volatility, Channels and Session-Anchored VWAP/Pivots**

- `TR(high, low, close)`, `ATR(high, low, close, period)` 〔14〕, `NATR(high, low, close, period)`: true range, Wilder ATR, and percentage ATR
- `StdDev(obj, period)`/`STDDEV` 〔20〕, `StdDevBy(obj, period, ddof int) (stddev, mean)`, `AvgDev(obj, period)`: standard deviation and mean absolute deviation
- `ParkinsonVol(high, low, period)`, `GarmanKlassVol(open, high, low, close, period)`, `YangZhangVol(open, high, low, close, period)`: range-based and jump-adjusted OHLC historical volatility estimators
- `BBANDS(obj, period int, stdUp, stdDn float64) (upper, mid, lower)` 〔20, 2, 2〕: Bollinger Bands
- `Donchian(high, low, period) (upper, middle, lower)`, `DonchianPBand(high, low, close, period)`: Donchian channel and relative band position
- `KeltnerChannel(high, low, close, period int, multiplier float64) (upper, mid, lower)`, `KeltnerWBand(high, low, close, period int, mult float64)`: Keltner channel and relative bandwidth
- `Squeeze(high, low, close, period)`, `SqueezeMomentum(high, low, close, bbLen int, bbMult float64, kcLen int, kcMult float64) (val, squeezeOn)` 〔20, 2.0, 20, 1.5〕: TTM Squeeze flag and LazyBear momentum histogram (`squeezeOn`: `1`=on / `0`=off)
- `SessionVWAP(e *BarEnv, anchorMinutesUTC int)`, `SessionVWAPBands(e *BarEnv, anchorMinutesUTC int, mult float64) (vwap, upper, lower)`, `WeeklyVWAP(e *BarEnv)`: UTC session-anchored daily VWAP / std bands (e.g. `0`, `480`, `810`) and UTC-Monday weekly VWAP (safely degrades to typical price on `>=1d` bars)
- `DailyPivotPoints(e *BarEnv, method string, anchorMinutesUTC int) (p, r1, s1, r2, s2, r3, s3)`: zero-lookahead daily pivots from the prior completed anchored session (`method`: `"classic"`/`"fibonacci"`/`"camarilla"`/`"woodie"`/`"demark"`)
- `Highest/Lowest(obj, period)`, `HighestBar/LowestBar(obj, period)`: highest/lowest over period (including current) and bar offset

**Volume, OrderFlow / CVD and Volume Profile**

- `OBV(close, volume)`: cumulative on-balance volume
- `ADL(env)`, `ADLHLCV(high, low, close, volume *Series)`, `ADOSC(env, fast, slow int)`, `ChaikinOsc(env, shortLen, longLen int)` 〔3, 10〕: Accumulation/Distribution line and Chaikin oscillator
- `CMF(env, period)`, `CMFHLCV(high, low, close, volume *Series, period int)` 〔20〕: Chaikin Money Flow −1~1
- `MFI(e, period)`, `MFIHLCV(high, low, close, volume *Series, period int)` 〔14〕: Money Flow Index 0~100
- `EFI(env, period)`, `EFICV(close, volume *Series, period int)`: Elder Force Index
- `StandardVPCI(close, volume, shortPeriod, longPeriod int)` 〔5, 20〕: standard Buff Dormeier Volume Price Confirmation Indicator (legacy `VPCI(close, volume, period)` is a simplified MA diff (full))
- `RollingVolumeProfile(high, low, close, volume, period, numBins int, valueAreaPct float64) (poc, vah, val)` 〔100, 24, 0.70〕: rolling Volume Profile Point of Control (POC) and Value Area High/Low (VAH/VAL)
- `VolumeDelta(volume, buyVolume)` / `EnvVolumeDelta(e)`, `CVD(volume, buyVolume)` / `EnvCVD(e)`, `RollingCVD(volume, buyVolume, period)` / `EnvRollingCVD(e, period)`, `SessionCVD(e, anchorMinutesUTC int)`: taker net volume delta (`2*BuyVolume - Volume`) and cumulative/rolling/session-anchored CVD
- `TakerBuyRatio(volume, buyVolume, period)` / `EnvTakerBuyRatio(e, period)`, `AvgTradeQuote(quote, tradeNum, period)` / `EnvAvgTradeQuote(e, period)`, `AvgTradeSize(volume, tradeNum, period)` / `EnvAvgTradeSize(e, period)`: rolling taker buy ratio and average trade quote/size

**Rolling Statistics, Fractals/Entropy, Regime Classifiers and Pine State Helpers**

- `ZScore(src, period)`, `Skew(src, period)`, `Kurt(src, period)`, `RollingQuantile(src, period int, q float64)`: rolling z-score, sample skewness, excess kurtosis, and exact quantile (`q=0.5` median)
- `Hurst(src, period)`, `FDI(src, period)`, `ShannonEntropy(src, period, numBins int)` 〔numBins commonly 10〕: rescaled-range Hurst exponent (`<0.5` mean-reverting, `>0.5` trending), Fractal Dimension Index (`1~2`), and normalized 1st-diff Shannon entropy (`0~1`)
- `LorentzianKNN(close, f1, f2, f3, f4 *Series, lookback, k, horizon, stride int)` 〔common 200, 8, 4, 1〕, `RollingKMeans3(src, period, maxIter int) (cluster, lowC, midC, highC)` 〔common 100, 15〕: causal rolling Lorentzian distance k-NN vote and 1D 3-regime k-Means clustering (`cluster`: `0/1/2` low/mid/high)
- `BarsSince(cond)`, `ValueWhen(cond, src, occurrence int)`〔`0` = most recent non-zero non-NaN〕, `Cum(src)`, `Rising(src, length int)`, `Falling(src, length int)`: Pine `ta.barssince` / `ta.valuewhen` / `ta.cum` / `ta.rising` / `ta.falling` stateful primitives

**Patterns and Pivots**

- `PivotHigh/PivotLow(src, left, right int)`: outputs the pivot high/low after confirmation by `right` bars, otherwise NaN, lagging by `right` bars
- `CDL3INSIDE/CDL3LINESTRIKE/CDL3OUTSIDE/CDLENGULFING/CDLHARAMI(open, high, low, close)`: three inside / three-line strike / three outside / engulfing / harami; `100`/`−100`/`0`
- `CDLMARUBOZU(o, h, l, c)`, `CDL3WHITESOLDIERS(o, h, l, c)`, `CDL3BLACKCROWS(o, h, l, c)`, `CDLPIERCING(o, h, l, c)`, `CDLDARKCLOUDCOVER(o, h, l, c)`, `CDLEVENINGSTAR(o, h, l, c)`: marubozu / three white soldiers / three black crows / piercing / dark cloud cover / evening star
- `CDLDOJI(o, h, l, c)`, `CDLDRAGONFLYDOJI(o, h, l, c)`, `CDLGRAVESTONEDOJI(o, h, l, c)`, `CDLHAMMER(o, h, l, c)`, `CDLHANGINGMAN(o, h, l, c)`, `CDLMORNINGSTAR(o, h, l, c)`, `CDLSHOOTINGSTAR(o, h, l, c)`: doji / dragonfly / gravestone / hammer / hanging man / morning star / shooting star

The Chan-theory graph structures in banta's `chanlun.go` (CGraph/CPoint/CPen/CSeg/CCentre/CTrend) are not numeric indicators and are not expanded here.

## 3. Strategy Structure and Callbacks
### 3.1 TradeStrat (Spec + Handlers)

`TradeStrat` embeds two parts: `Spec` (serializable declarative config, no functions, no `interface{}`) and `Handlers` (callbacks). Literal form:

```go
return &strat.TradeStrat{
	Spec:     strat.Spec{WarmupNum: 100, EachMaxLong: 1, RefineTF: strat.RefineTo("5m")},
	Handlers: strat.Handlers{OnBar: func(s *strat.StratJob) { /* ... */ }},
}
```

One strategy is shared by the jobs of all its symbols. All callbacks of one job run serially on one goroutine; different jobs may run in parallel (`ParallelOnBar`); live websocket pushes (`DataRoleTrades/Depth/Live`) run on feed goroutines concurrently with the job's bar callbacks, so state they share must be locked. So callbacks read and write only their own `StratJob` (`s.More`, request queues) and never the `TradeStrat`/`Spec` or shared package variables.

#### Spec

- `Name` (string): written by the framework
- `Version` (int): written to the order's `StgVer`
- `WarmupNum` (int): number of warmup bars; during warmup `IsWarmUp()` is true, and order/exit enqueues are ignored
- `OdBarMax` (int): max bars simulated backward in backtest when searching for unfinished positions; priority `run_policy.order_bar_max` > this field > global `order_bar_max`(500)
- `MinTfScore` (float64): timeframe quality threshold, 0 means 0.75
- `DrawDownExit` (bool): default false; true enables "profit drawdown exit" for fully-entered orders (§4.2)
- `HedgeOff` (bool): disable contract hedge (two-way) positions (one-way mode)
- `StakeRate` (float64): order multiplier (multiplied onto stake); overridden by `run_policy.stake_rate>0`
- `StopLoss` (float64): default stop-loss ratio of the entry price (without leverage); overridden by `run_policy.stop_loss`; a per-order `StopLoss/StopLossDist` option wins
- `TakeProfit` (float64): default take-profit ratio of the entry price; per-order `TakeProfit/TakeProfitDist` options win, a `TakeProfitLadder` ignores it
- `LocalStopLoss`/`LocalTakeProfit` (bool): monitor the stop-loss/take-profit locally by price instead of resting an exchange conditional order (backtest and live; `Trail` follows `LocalStopLoss`)
- `StopEnterBars` (int): cancel a limit entry order not filled within this many bars (0 = disabled)
- `OrderOnRotation` (string): for the old job when a symbol is rotated out: `close` close positions / `hold` keep holding without opening new orders / `open` allow both opening and holding
- `EachMaxLong`/`EachMaxShort` (int): max same-direction orders per symbol (the only per-pair open-count limits); 0 unlimited, -1 forbids that direction
- `TimeFrames` (string): legacy form: comma-separated timeframes
- `RunTimeFrames` ([]Timeframe): allowed timeframes (if empty use `run_policy.run_timeframes`, then `TimeFrames`, then root config)
- `RefineTF` (`strat.Refine`): strategy-level default sub-bar matching timeframe, built with `strat.RefineTo("5m")` (fixed timeframe), `strat.RefineSplit(12)` (equal parts of the run timeframe) or `strat.RefineRange(3, 6)` (range of parts); takes effect when YAML `run_policy[].refine_tf` is unset, which overrides it when set
- `Outputs` ([]string): strategy output text
- `SignalMaxDelaySecs` (int32): max follow delay in seconds of the pushed signals; 0 uses `signal_push.max_delay_secs`

#### Handlers
- `OnStartUp` (`func(*StratJob)`): called once when each job is created; initialize `s.More` here
- `OnDataSubs` (`func(*StratJob) []*DataSub`): **the single subscription mechanism**: auxiliary timeframes/other symbols `s.Feeds().Ref(symbol, tf, warmup...)`, custom/derived series, and websocket push streams `s.Feeds().Ws(strat.WsTrade|strat.WsDepth|strat.WsKline, pair)` (pair `""` or `_cur_` = the job's own instrument; push streams need `OnData`)
- `OnSymbols` (`func([]string) []string`): rewrite the symbol list
- `OnData` (`FnOnData`): **the single data entry** `func(s *StratJob, ev *DataEvent)`: main/auxiliary K-lines, custom and derived series, pushed trades, order books and live K-lines all arrive here (`ev.Role` tells them apart); used with `RouteData`. The event belongs to the job and is reused: valid only during the callback
- `OnBar` (`func(*StratJob)`): sugar for the closed main-timeframe K-line; when set, main events go to `OnBar` and all other events still go to `OnData` (both may be set)
- `OnCheckExit` (`func(*StratJob,*ormo.InOutOrder) []strat.Opt`): called on every main bar (non-warmup) for each fully-entered order with `CanClose()`; nil keeps the order, otherwise return `Exit` options (e.g. `[]strat.Opt{strat.Tag("timeout"), strat.Rate(0.5)}`) and the framework forcibly sets `OrderID` and side to that order
- `GetDrawDownExitRate` (`func(*StratJob,*ormo.InOutOrder,maxChg float64) float64`): drawdown ratio r; `>0` is used, `0` means not set, `<0`/callback unset uses the default table
- `OnOrderChange` (`func(*StratJob,*ormo.InOutOrder,chgType int)`): §3.7
- `OnEvent` (`func(*StratJob, *Event)`): trading-day/session/corporate-action/contract-roll/suspension/rejection events, §3.7
- `OnProposal` (`func(*StratJob, *strat.Proposal)`): the answer to `s.Propose` (§3.11)
- `OnBatchJobs` (`func([]*StratJob)`): all main-timeframe jobs at the same timestamp (setting it enables main-timeframe batch mode, which holds each job's own entries/exits until the callback ran; ordered in deterministic backtests by neutral `strat.BarPriority(barMS, symbol, bt_bar_order_seed)` hash priority rather than alphabetical order)
- `OnBatchInfos` (`func(tf string, jobs map[int32]*JobEnv)`): all auxiliary jobs at the same timestamp (setting it enables auxiliary batch processing); keyed by sid, `JobEnv{Job, Env, Sid, Symbol, Data}`
- `PickTimeFrame` (`func(symbol string, tfScores []*core.TfScore) string`): choose a timeframe for a symbol (default: the first with Score≥MinTfScore)
- `OnPostApi` (`func(*core.ApiClient, map[string]interface{}, jobs) error`): PostAPI callback
- `OnShutDown` (`func(*StratJob)`): the single stop hook, called once per job when it stops (pair rotated out or the runtime closes); counterpart of `OnStartUp`

Registration: `strat.RegisterStrategy(name, fn)`, `strat.AddStratGroup(group, map[string]FuncMakeStrat)`, `strat.GetStrategyFactory(name)`.

### 3.2 Callback Lifecycle (sequence)
1. Factory `fn(pol)` (called again per symbol when `pair_params` exist).
2. For each (timeframe, symbol), create a `StratJob` → `OnStartUp(job)` → `OnDataSubs(job)` (recomputed when the symbol list changes).
3. For each data event (in time order): `job.SetData(evt)` updates `DataFields` (Series appended automatically) and sets the warm-up flag → `OnData(job, DataEvent{Role, Symbol, DataFields})`: `DataRoleMain` main bar, `DataRoleInfo` auxiliary bar, `DataRoleCustom` custom series. After a main bar, if `OnBatchJobs` is set the job enters the batch pool; likewise for auxiliary bars with `OnBatchInfos`.
4. At the end of a main-bar event (non-warmup): `OnCheckExit` and drawdown exits → process the request queue (backtest matching / live submission).
5. Batch: jobs at the same timestamp are collected and then `OnBatchJobs`/`OnBatchInfos` are called together (live has a `DelayBatchMS`=3000ms wait window), then requests are processed.
6. `OnOrderChange(job, od, chg)`: triggered on order creation/entry/exit/real-order changes.
7. Live websocket pushes (`DataRoleTrades/Depth/Live`) are independent of bar driving and also enter `OnData`.
8. Stop: `OnShutDown(job)` once per job when it stops.

- A request is valid only **within the event that triggered it**: it is processed at the end of this event after being enqueued; unprocessed ones are discarded at the next `InitBar` (live WARN `ignore unhandle Entry/Exit`). Requests made in `Info`/`Custom`/`Derived`/push callbacks and `OnBatchInfos` are not processed automatically: call `orders.ProcessJobOrders(s)` inside the callback (`github.com/banbox/banbot/biz/orders`, outside the stable import set), otherwise they are dropped (a backtest reports `AUX_CALLBACK_ORDER_DROPPED`); preferably only store state there and place orders on the main timeframe.
- Warmup: OnData is still called, but order/exit enqueues are ignored and return nil.
- `Enter` may be called multiple times in the same bar producing multiple requests; deduplicate yourself (`s.Orders().Count(strat.Both)` counts existing orders only, not requests queued earlier in the same callback).

### 3.3 StratJob (runtime context for each (strategy, timeframe, symbol))
- `Strat *TradeStrat`: owning strategy
- `Env *ta.BarEnv`: main-timeframe bar environment (`Env.Close/High/Low/Open/Volume/Quote/BuyVolume/TradeNum`, `Env.TimeStop` = end of this bar)
- `DataHub *DataHub`: multi-subscription data view; use `s.Data(sub)` or `data.Series()`
- `Ins *orm.Instrument`, `TimeFrame`, `Account string`: current instrument (symbol name `s.Ins.Symbol`, sid `s.Ins.ID`), timeframe, account
- `More interface{}`: mutable state independent per job (initialize in OnStartUp)

These are all the exported fields. Order lists, counters, request queues, open limits, the warm-up flag, the last bar time and best prices are private and reached through the facets/methods below (engine side: `strat.JobEngine`).

Methods:
- `Enter(side strat.Side, opts ...strat.Opt) *errs.Error` / `Exit(opts ...strat.Opt) *errs.Error`: enqueue open/close, §3.5/§3.6; `IsWarmUp() bool`: whether warming up
- `Orders().List(side strat.Side) []*ormo.InOutOrder`: `strat.Long`, `strat.Short`, or `strat.Both` (all, shorts first); snapshot; `Orders().Lists()` returns (long, short)
- `Orders().Count(side strat.Side) int`: number of unfinished orders on that side (`strat.Both` is long plus short); enqueued, unprocessed requests are not included, count them with `Orders().PendingEntries()/PendingExits()`
- `Position(side strat.Side, enterTag string) float64`: held cost ÷ base stake amount (a multiple, not a quantity); empty `enterTag` doesn't filter
- `Orders().AvgPrice(side strat.Side, enterTag string) float64`: average position price; **panics** when side is `strat.Both`, must be long or short
- `Orders().AvgCost(ods ...*ormo.InOutOrder) float64`: weighted average entry price of the specified orders
- `Orders().CanOpen(short bool) bool`: judged by `Spec.EachMaxLong/Short` and the rule set (an instrument with `Facts().Rules().ShortAllowed=false` cannot be shorted)
- `Orders().SetStopLoss(side strat.Side, args *ormo.ExitTrigger) *errs.Error` / `Orders().SetTakeProfit(...)`: set stop-loss/take-profit triggers for orders on a side; `args=nil` cancels; only applies to orders whose status is between partially-entered and partially-exited; when `args.Rate∈(0,1)`, allocated across orders by total position×Rate; panics when `side=strat.Both` and both long and short exist
- `Orders().On(symbol)`: orders living on that contract; `Orders().RollEntry(od, qty, priceRatio)`: continue an old order on the new contract at a roll (stop/target converted by `priceRatio` = new price / old price), for `run_policy.roll: manual`
- `Data(sub *DataSub) *DataFields`: get a subscription view; `sub.Ins==nil` means the current symbol
- `Feeds().Ref(symbol, timeframe string, warmupNum ...int) *DataSub` (or `strat.NewRefKlineSub(s, symbol, tf, warmupNum...)`): build a read-only auxiliary-timeframe or cross-symbol K-line subscription for `OnDataSubs`. `symbol==""` or `"_cur_"` targets the current `s.Ins`; non-empty symbols such as `"BTC"` or `"BTC/USDT:USDT"` are resolved in the job's own market first (a short name is expanded by that market's `quote`), then in the other markets (`label@symbol` names the market; a name listed by several markets without a label is an ambiguity error), and resolved/ensured as read-only `*orm.Instrument` in the `Catalog` of `orm/catalog` (warmed up and delivered even when absent from trading `pairs`, **without creating a trading StratJob or placing orders on it**); when `warmupNum` is omitted it defaults to `s.Strat.WarmupNum`
- `Feeds().Ws(kind strat.WsKind, pair string) *DataSub`: websocket push stream (`WsTrade/WsDepth/WsKline`) for `OnDataSubs`; pushes arrive in `OnData` as `DataRoleTrades/Depth/Live`
- `Feeds().Env(symbol, timeframe string) *ta.BarEnv`: read the synchronized `*ta.BarEnv` of an auxiliary timeframe or reference symbol directly from `s.DataHub`; returns `nil` before the first bar arrives, and once non-`nil` guarantees `Open/High/Low/Close/Volume/Quote/BuyVolume/TradeNum` are all non-`nil` for `ta.SMA(env.Close, ...)`, `ta.ATR(env.High, env.Low, env.Close, ...)`, `ta.MFI(env, 14)`, `ta.WillR(env, 14)`, `ta.HeikinAshi(env)`
- `Wallet().Equity() float64`: real-time total equity of the owning account (account base currency, cash balance + unrealized PnL); during warmup or before wallet initialization, falls back to configured initial capital or a finite positive `GetStakeAmount(s)` value (never 0); a live account that cannot be valued at current prices returns `core.AmtDust` (risk sizing is then refused) and `Available()/Drawdown()` return 0
- `Wallet().Available() float64`: current available balance / available margin of the owning account (account base currency). Cross (`margin_mode: cross`, the default): equity less the initial margin of all positions (open profit is usable). Isolated: cash less the margin each position reserved when opened (open PnL is not counted)
- `Wallet().MarginMode() string`: margin mode of the job's instrument, `"cross"` or `"isolated"` (config `margin_mode`: `markets.<label>` > `accounts.<name>` > root, default `cross`); `""` for fully paid instruments (spot). Under isolated a position loses at most its margin and a breached position is liquidated alone (`exitTag=liquidation`) while the account runs on; under cross the whole account is liquidated. Strategies that size from `Wallet().Available()`/`Wallet().Equity()` or go all-in behave differently in the two modes
- `Wallet().Drawdown() float64`: current drawdown ratio in `[0, 1]` relative to the account's run-to-date peak equity (High-Water Mark; 0 when no drawdown)
- `GetStakeAmount`: `s.Strat.GetStakeAmount(s)` base stake amount (base currency)
- `Facts().Rules() strat.Rules`: read-only view of the instrument rules: `Known`, `ShortAllowed`, `SellLockDays` (T+N), `Lot`, `QtyStep`, `MinQty`, `MinNotional`, `Tick`, `Multiplier`, `Inverse`, `Fractional`, `AdjustableLeverage`, `Margined`, `MaxLeverage`, `PriceLimit`, `LimitUpPct/LimitDownPct`. Sizing, rounding and admission are done by the framework; a strategy only adapts to it (e.g. pre-filter by `MinNotional`). In a backtest it returns the rule version in force at the current bar's time (historical minimum order size etc.), not today's.
- `Facts().Cal() *calendar.Calendar`, `Facts().TradingDay() (int32, bool)`, `Facts().IsOpen() bool`, `kit.MinutesSinceOpen(s)/kit.MinutesToClose(s) (float64, bool)` (`strat/kit`): trading calendar and sessions of the instrument (around-the-clock markets: `IsOpen` is always true, the minute helpers return `ok=false`); `Facts().Exposure() (strat.Exposure, bool)`: ledger position (`Long/Short.Qty/Sellable`, `Net()`; `ok=false` for a real account without a ledger).
- `Facts().Advice()`: AI market posture (§3.11).
- `IsLive()`/`IsBacktest()`/`IsRealLive()` (real money), `NowMS()` (runtime clock, ms).
- Fundamentals (point in time): declare in `OnDataSubs` with `strat.FinSub(statement, period, fields...)` (`FinIncome/FinBalance/FinCashflow/FinValuation` of `orm/fin`; `period`: `""`, `FinPeriodTTM/Annual/Quarter`) or `s.Feeds().RefFin(symbol, statement, period, fields...)`; read with `s.Feeds().Fin(sub) *strat.FinView` (`Float/Prev/Growth/YoY/Fresh`).
- Bonds/options/futures: `Facts().Bond()`, `Option()` (`Greeks/ImpliedVol/Price`), `OptionChain(q)`, `YieldCurve(ins, atMS)`, `RollPolicy()`, `Mapped()` (contract in effect), `Continuous()`, `ContractSymbols()`.
- **No-lookahead intraday ranges and previous-day extremes (pure functions of `strat/kit`, first argument is the `*StratJob`; state is isolated per job and replays warmup history automatically, no cross-symbol bleed)**:
  - `kit.OpeningRange(s, anchorMinutesUTC, rangeMinutes int) OpeningRangeSnapshot` (and `OpeningRangeWithOpts(..., OpeningRangeOptions{AllowSingleBarFallback})`): tracks the opening `rangeMinutes` ORB (`Open/High/Low/Close/Mid/Width/Volume/BarCount`) of each anchor-aligned day. While forming, `Forming=true, Ready=false`; `Ready=true` ONLY when `TimeStop >= RangeEndMS` and `BarCount >= 1` (`JustCompleted=true` on the completion bar, `InPostRange=true` on subsequent bars); safely returns `Applicable=false, Ready=false` when `TFMSecs >= 1d`, `TFMSecs > rangeMinutes*60000`, or the grid is misaligned with the anchor.
  - `kit.SessionRange(s, startMinUTC, endMinUTC int) SessionRangeSnapshot`: tracks recurring UTC session windows (e.g. `0, 480` Asian Range `00:00–08:00 UTC`, or cross-midnight `1320, 120`); `InSession=true, Completed=false` during the window, then locks `High/Low/Open/Close/Mid/Width/Volume` with `Completed=true` until the next cycle's window starts.
  - `kit.PrevDayOHLC(s, anchorMinutesUTC int) (PrevOHLC, bool)`: returns the previous **fully completed** anchor-aligned trading day's `Open/High/Low/Close/Pivot/Range/Volume` (PDO/PDH/PDL/PDC — Fairy Four Prices), constant throughout the active day with zero lookahead; partial initial day fragments on non-zero anchors are automatically discarded.
  - `kit.PrevNDaysStats(s, anchorMinutesUTC, nDays int) (PrevNDaysSummary, bool)`: rolling statistics (`HH, HC, LC, LL, DualThrustRange, AvgRange(ADR), TotalVolume, AvgVolume, History`) over the past `nDays` completed trading days.
  - `kit.DualThrustBands(s, anchorMinutesUTC, nDays int, k1, k2 float64) (upper, lower, dayOpen float64, ok bool)`: computes `Range = max(HH-LC, HC-LL)` over the past `nDays` completed trading days and outputs today's `dayOpen`, `dayOpen + k1*Range`, `dayOpen - k2*Range` (`<1d` timeframes only).
  - `kit.RBreakerLevels(s, anchorMinutesUTC int) (RBreakerSnap, bool)` (and parameterized `RBreakerLevelsBy(anchor, f1, f2, f3)`): outputs the six standard R-Breaker levels `BBreak > SSetup > SEnter > Pivot > BEnter > BSetup > SBreak` from yesterday's completed `(H, L, C)` plus today's running `TodayOpen/TodayHigh/TodayLow` (`<1d` timeframes only). Standalone `NewOpeningRangeTracker` / `NewSessionRangeTracker` / `NewPrevPeriodTracker` are also exported.

### 3.4 DataEvent / DataFields / DataHub / DataSub
```go
type DataRole uint8 // DataRoleMain=1, Info=2, Custom=3, Derived=4, Trades=5, Depth=6, Live=7
type DataEvent struct {
	*DataFields                 // series fields of K-line/custom/derived events
	Role   DataRole
	Symbol *orm.Instrument
	Env    *ta.BarEnv           // K-line events: the BarEnv of that symbol/timeframe
	Trades []*banexg.Trade      // DataRoleTrades
	Depth  *banexg.OrderBook    // DataRoleDepth
	Row    *orm.DataSeries      // DataRoleLive: pushed row (may be unclosed); View is its OHLCV projection, ev.LiveBar() gives *banexg.Kline
	View   *orm.SeriesOHLCV
}
func (e *DataEvent) IsMain() bool   // main bar
func (e *DataEvent) IsKline() bool  // main or auxiliary bar
func (e *DataEvent) IsPush() bool   // pushed trades/order book/live bar
type DataHandlers struct { Main, Info, Custom, Derived, Trades, Depth, Live FnOnData }
func RouteData(h DataHandlers) FnOnData // at most one handler is called per event
```

`DataFields` (embedded in DataEvent):
- Fields: `DoneMS, TimeMS int64`, `Source string`, `Sid int32`, `Symbol string`, `TimeFrame string`, `Closed, IsWarmUp bool`.
- Methods: `BarEnv() *ta.BarEnv` (complete synchronized `*ta.BarEnv` for K-line/OHLCV streams; `nil` before the first bar or for non-OHLCV streams), `Series(name) *ta.Series` (numeric history series; on K-line streams `Series("close")` is the exact `BarEnv().Close` pointer and `Series("close").Env.High` is always non-nil; nil if absent), `SetMaxCache(limit int)`/`MaxCache() int` (default cache limit `max(1500, NumTaCache, WarmupNum+100)`, so long-period indicators like `SMA(1000)` never get truncated to NaN), `Float64(name)` (latest value; missing/unconvertible gives 0, use `RawValue`/`Has` to distinguish missing), `Int64(name)`, `String(name)`, `Raw(name) any`, `RawValue(name) (any, bool)` (distinguishes missing from explicit nil), `Has(name) bool`, `RawValues() map[string]any` (shallow copy of the latest field map; explicit NULLs and arbitrary types are kept).
- Float fields all become Series by default; when `DataSub.SeriesFields` is non-empty only the listed fields (plus standard OHLCV fields on K-line streams) become Series; custom extension columns and raw/NULL semantics remain readable.

`DataSub` (i.e. `orm.Subscription`):
- `Source string`: data source name; bars `"kline"` (`orm.SeriesSourceKline`); custom series use the registered name
- `Ins *orm.Instrument`: nil = current instrument; for cross-symbol read-only reference bars prefer `s.Feeds().Ref("BTC/USDT:USDT", "1d")` (or `"BTC"`) instead of manual `orm.Catalog` lookups
- `TimeFrame string`: timeframe
- `WarmupNum int`: warmup count for this subscription
- `Fields []string`: raw field projection (bar default `open high low close volume quote buy_volume trade_num`)
- `SeriesFields []string`: fields that need numeric history series
- `Frequency`/`Projection` (advanced, normally leave empty): `bar/event`, `default/all/selected`

- `s.Feeds().Ref(symbol, tf, warmupNum...)` + `s.Feeds().Env(symbol, tf)`: preferred idiom for cross-symbol market regime filters (e.g. reading `BTC/USDT:USDT` `1d` while trading altcoins) and multi-timeframe alignment. Note that `banta` incremental indicators advance once per reference bar: since backtest warmup runs sequentially per symbol, call the `s.Feeds().Env(...)` indicators in the `Info` handler (or at the top of `OnData` before `if !d.IsMain()`, when `d.Closed`) so warmup bars advance the indicator cache, then read `.Get(0)` in `Main`.
- `strat.NewDataSub(info *orm.SeriesInfo) *DataSub`: derive a subscription from custom series info (`Source` = series name).
- `s.DataHub.Get(tf, source, sid)` gets a view; `DataHub.SetMaxCache(limit)` adjusts retained history; `DataHub.AllReady()` checks whether all subscriptions have advanced to the current time.
- Auxiliary-bar signals should be based on `Closed==true` (live WebSocket data may be unclosed).

### 3.5 Entry options (`Enter`)

Orders have one vocabulary, `Enter(side, opts...)` and `Exit(opts...)` (value-type options: no allocation at the call site beyond the request itself):

```go
s.Enter(strat.Long, strat.Tag("ma_up"), strat.Cost(1.5), strat.StopLoss(p), strat.TakeProfitDist(atr*3))
s.Exit(strat.OnSide(strat.Long), strat.EnterTag("ma_up"), strat.Rate(0.5), strat.Tag("trim"))
```

- A misplaced option (`Rate` on an entry), mutually exclusive options given together (`Cost` and `Notional`; `StopLoss` and `StopLossDist`) or `Both` as an entry side return a parameter error before anything is queued.
- `strat.EnterReq`/`strat.ExitReq` are internal request values the engine queues and journals (remote commands, the batch rebalancer, script intents and tests build them and call `engine.Of(job).SubmitEnter/SubmitExit`; the biz order managers consume them); strategies must not use them. `strat.ResolveEnter(side, opts...)`/`ResolveExit(opts...)` build the request an `Enter`/`Exit` would queue.

Entry options:
- `Tag(s)`: **required**, entry signal name; side `strat.Long`/`strat.Short` is the first argument (`Both` is an error)
- `OrderType(t)`: `core.OrderType*`; automatically a limit order when `Limit>0` and unspecified
- `Limit(price)`: limit entry price (`Limit` alone submits a limit order; combining `Stop` and `Limit` submits a `Stop-Limit` entry that triggers at `Stop` and rests as a limit order at `Limit`)
- `Stop(price)`: trigger price: for longs triggers once price rises to it (shorts the opposite); a pure `Stop` already crossed at submission enters at market at once (the take-profit is still validated against the original `Stop`); an explicit limit order type, or a backtest with `bt_legacy_intrabar`, rests a limit at the trigger instead
- `OCO(group)`: One-Cancels-the-Other pending entry group; when any pending entry in the same `(Account, Symbol, Strategy, group)` fills, all other still-unfilled orders in the group are automatically canceled (same-bar straddles trigger the earlier leg along the intrabar OHLC path first)
- Size (**at most one**): `Cost(rate)` order multiplier, default 1 (multiplied onto base amount); `Risk(rate)` per-trade account equity risk ratio `[0, 1]` (e.g. `0.01` risks at most 1% of current `Wallet().Equity()` if the stop-loss triggers), computes the amount from the stop-loss distance when a valid stop-loss is resolved; `Notional(v)` amount in the account base currency (the framework converts it to a quantity by FX rate, contract multiplier and lot); `Amount(n)` asset quantity, not computed from an amount
- `Leverage(x)`: non-zero overrides account leverage (effective only where `Rules().AdjustableLeverage`, ignored otherwise)
- `StopLossDist(d)` (price difference, converted to a stop price) or `StopLoss(price)` (one of): active when >0 (pre-posted on the exchange in live unless `Spec.LocalStopLoss`, then locally price-monitored)
- `StopLossLimit(price)`: stop-loss limit price; when only it is set, the stop price takes this value; `StopLossRate(r)`: exit ratio (0,1], 0=all; `StopLossTag(tag)`: reason
- `Trail(activation, callbackPct)`: trailing stop: activation price, drawdown percentage (`[0.05, 50]`; in live trading, if `callbackPct` exceeds the venue's native callback cap, it automatically falls back to local price-monitored trailing stop)
- `TakeProfitDist/TakeProfit/TakeProfitLimit/TakeProfitRate/TakeProfitTag`: same as stop-loss (distance/price/limit/ratio/reason; pre-posted unless `Spec.LocalTakeProfit`)
- `TakeProfitLadder(rungs...)`: multi-stage take-profit ladder (mutually exclusive with the single take-profit options, ignores `Spec.TakeProfit`); each `TakeProfitTarget{Price, Val, Rate, Limit, ExitRate float64; MoveSLToBreakeven bool; Tag string}` resolves `Val` (distance) / `Rate` (ratio, e.g. `0.02` = +2%) from the actual entry fill price, sorts rungs from nearest to farthest in the profit direction, and partial-exits `ExitRate` of the initial position (total `<= 1`); when `MoveSLToBreakeven=true`, tightens the remaining position's stop-loss to at least the entry fill price
- `StopBars(n)`: cancel an entry order not filled after this many bars (limit / stop-limit: 0 uses `Spec.StopEnterBars`; a pure Stop entry with no limit honours it too but expires only when set explicitly, `Spec.StopEnterBars` does not apply)
- `ClientID(id)`: exchange ClientOrderID suffix; `Info(k, v)`: extra info (written to the order Info, repeatable); `Quiet()`: do not log failures; `CommandID(id)`: framework idempotency ID (leave empty)

Option to request field (what journals and biz managers see): side → `Short`, `Cost` → `CostRate`, `Notional` → `LegalCost`, `Risk` → `RiskRate`, `StopLossDist` → `StopLossVal`, `TakeProfitDist` → `TakeProfitVal`, `TakeProfitLadder` → `TakeProfits`, `Trail` → `ActivationPrice`+`CallbackPct`, `OCO` → `OCOGroup`, `Info` → `Infos`, `Quiet` → `Log=false`.

`Enter` validation:
1. Error if `Tag` is empty, `CanOpen` is false (`EachMaxLong/Short` reached or disabled), any numeric is NaN, `Risk` is outside [0,1], the `Trail` callback is outside [0.05,50], or `Limit` is set with explicit `OrderTypeMarket`. Exception: a short on an instrument with `Rules().ShortAllowed=false` is not an error, it is rejected as `no_short` (see step 3).
2. Entry price: current price (`Env.Close` during warmup); for limit orders take the better price by direction; for `Stop` + `Limit` compute the `Stop-Limit` reference entry price. A live price is at most 5 minutes old; without a current price an entry with stop-loss/take-profit/trailing (including `Spec` defaults) returns an error and is not sent.
3. Amount (when neither `Amount` nor `Notional` is specified): if `Risk>0` and a valid stop-loss is resolved (`|enterPrice-slPrice|>0`), the cost is `(s.Wallet().Equity()*Risk)/(|enterPrice-slPrice|/enterPrice)` (divided by `slPrice` for inverse contracts), capped by max leverage (`Wallet().Equity()*leverage`) and `max_stake_amt`; otherwise cost = base amount×StakeRate×`Cost`; quantity exceeding the last-5-bar average volume×`open_vol_rate` is truncated. There is no global minimum amount: the cost is converted to a quantity (FX rate, multiplier) and checked against the rule set (`Lot/QtyStep/MinQty/MinNotional`); when it falls short `Enter` **still returns nil**, the request is refused and delivered to `OnEvent` as `EvtOrderRejected` (`below_lot`/`below_min_qty`/`below_min_notional`/`rounds_to_zero`, also `no_short`, `fx_unavailable` etc., §3.7). Backtest and paper accounts pre-check inside `Enter`; a real account without a ledger is checked at fill time.
4. Stop-loss priority: `StopLossDist` > `StopLoss` > `Spec.StopLoss` (entry price×(1∓ratio)); wrong direction (long stop ≥ entry price, etc.) → error; `Spec.LocalStopLoss` skips remote pre-posting while keeping local stop-loss monitoring active.
5. Take-profit: when a `TakeProfitLadder` is set, validates each rung and total `ExitRate <= 1`; otherwise resolves `TakeProfitDist` > `TakeProfit` > `Spec.TakeProfit` (`TakeProfitLimit` follows the same rule as StopLossLimit), wrong direction → error.
6. Returns nil on enqueue (the engine processes the request after the callback, so it is not in `Orders().Count` before then); unless `Quiet()`, errors are written to the log. With `ai_advice` configured the entry passes the advice gate before enqueueing: it may be shrunk or refused with `advice_*` (still returns nil, §3.11).

### 3.6 Exit options (`Exit`)
- `Tag(s)`: **required when there are orders**
- `OnSide(side)`: `strat.Long/Short/Both`; the default is Both
- `EnterTag(s)`: only close orders whose entry signal equals this value
- `OrderType(t)`, `Limit(price)`: limit exit (when `Limit>0` it must be a limit type, auto-limit if unset); `limit_maker` on the favorable side (closing long with Limit<price / closing short with Limit>price) is converted into that order's limit stop-loss (tighten only: an equal or tighter existing stop stays; without a current price it stays a post-only exit)
- `Rate(r)`: exit ratio (0,1], 0 is treated as 1; >1 errors
- `Amount(n)`: exit quantity; when specified `Rate` is ignored
- `OrderID(id)`: close only the specified order
- `UnfilledOnly()`/`FilledOnly()`: close only the unentered part / only entered orders
- `Force()`: forced exit
- `Quiet()`, `CommandID(id)`: same as entries

- Returns nil if there are no orders on the side (Tag not checked).
- Both sides with both long and short present and `Limit` specified → error (`OnSide` must be explicit); if only one side has orders that side is chosen automatically.

### 3.7 Order Objects ormo
`*ormo.InOutOrder` (one complete "entry+exit" order): `*IOrder` + `Enter, Exit *ExOrder` (`Exit` may be nil) + `Info map[string]interface{}`.

`IOrder`: `ID, TaskID int64`; `Symbol string`; `Sid int64`; `Timeframe string`; `Short bool`; `Status int64`; `EnterTag, ExitTag string`; `Stop float64`; `InitPrice` (signal price); `QuoteCost` (quote amount); `Leverage`; `EnterAt, ExitAt int64`(ms); `Strategy string`; `StgVer int64`; `MaxPftRate, MaxDrawDown, ProfitRate, Profit float64`; `Info string`.
`ExOrder` (one real/simulated exchange order): `ID, TaskID, InoutID int64`; `Symbol`; `Enter bool`; `OrderType, OrderID, Side string`; `CreateAt, UpdateAt int64`; `Price, Average, Amount, Filled float64`; `Status int64`; `Fee, FeeQuote float64`; `FeeType string`.
Constants: `InOutStatusInit=0 PartEnter=1 FullEnter=2 PartExit=3 FullExit=4 Delete=5` (prefix `ormo.InOutStatus`); ExOrder status `OdStatusInit=0 PartOK=1 Closed=2`.

- `EnterCost()`: Enter.Filled × average price
- `HoldCost()`/`HoldAmount()`: held cost/quantity of the open position
- `CalcProfit(price)`: compute PnL at a price (before fees)
- `UpdateProfits(price)`: refresh Profit/ProfitRate/MaxPftRate/MaxDrawDown
- `CanClose() bool`: whether it can be closed
- `SetStopLoss(*ExitTrigger) *errs.Error`/`SetTakeProfit(...)`: set/modify stop-loss, take-profit; on a filled order a level the price has already passed is accepted and exits at market at once (backtest: first price of the next bar; an error under `bt_legacy_intrabar`); a wrong-side level on an unfilled order is an error
- `SetExitTrigger(key string, args, price)`: generic trigger (key `ormo.OdInfoStopLoss/OdInfoTakeProfit`)
- `GetStopLoss()/GetTakeProfit() *TriggerState`: current trigger state (Hit, OrderId, etc.)
- `SetTrailingStop(callbackPct, activationPrice float64) *errs.Error`: trailing stop
- `SetEnterLimit(price) *errs.Error`: modify the limit price of an unfilled entry
- `SetInfo(key,val)`, `GetInfoFloat64/Int64/String(key)`: order extension info
- `RealEnterMS()/RealExitMS() int64`: actual entry/exit time (ms)
- `Key()/KeyAlign() string`: unique key
- `Clone() *InOutOrder`

`ExitTrigger{Price, Limit, Rate float64; Tag string}`: `Price` trigger price, `Limit` limit price after triggering (0=market), `Rate` exit ratio (0,1] (0=all).

Order events (chgType of `OnOrderChange`, `strat.OdChg*`): `OdChgNew`(0) new order (never dispatched by the engine), `OdChgEnter`(1) entry request, `OdChgEnterFill`(2) entry completed, `OdChgExit`(3) exit request, `OdChgExitFill`(4) exit completed, `OdChgOrderChanged`(5) real order confirmed/modified/canceled (excluding synthetic fills).

**Orders that end without a fill**: `Enter` returning `nil` means the order was created; if it then ends unfilled, `OnOrderChange` receives `OdChgExitFill` (`od.Enter.Filled == 0`, `od.ExitTag` is the reason), and a ledger refusal is still delivered as `EvtOrderRejected` too, so both arrive. Reason tags: ledger refusal at fill (`insufficient_funds` gives `force_exit`, others such as `below_lot`, `below_min_notional`, `limit_up`, `suspended` give `fatal_err`; `od.Reject()` holds the code), limit-entry timeout `ent_expire`, OCO loser `oco_cancel`, and the `Exit` `Tag` when the strategy cancels its own unfilled entry. The live Hub path behaves the same (entries dropped, refused by the owner or expired fire only `OdChgExitFill`); the shared-account path fires `OdChgOrderChanged` for a real order that was canceled or rejected. A strategy that tracks a pending flag must therefore clear it on both `OdChgEnterFill` and `OdChgExitFill`.

Runtime events (`evt.Kind` of `OnEvent`, never delivered during warmup): `strat.EvtSessionOpen/EvtSessionClose/EvtDayRoll/EvtCorpAction/EvtContractRoll/EvtSuspend/EvtResume/EvtOrderRejected/EvtRollClose`; `Event{Kind, TimeMS, Day, Warmup, Corp *orm.AdjEvent, Reject *Rejection, Roll *RollClose}`. For a rejection read `evt.Reject` (`Rejection{Reason, Enter, Short, Tag, OrderID, Cost, Qty, Price, Msg}`); `Reason`: rule codes `below_lot below_min_qty below_min_notional no_short not_sellable exceeds_sellable suspended close_only limit_up limit_down bad_input`, account codes `fx_unavailable value_unavailable insufficient_funds rounds_to_zero bad_trigger` (constants `strat.RejectFXUnavailable/RejectValueUnavailable/RejectInsufficientFunds/RejectRoundsToZero/RejectBadTrigger`); live account layer: `entry_before_unfreeze` (entry submitted before a risk freeze was lifted), `protection_not_applied`/`order_edit_not_applied` (an order edit finally not in force, `Enter=false`); advice gate: `advice_direction advice_stale advice_cooldown advice_scale_zero advice_miss advice_invalid`. `EvtRollClose` reports that the close of the old leg of a contract roll was deferred, forced or abandoned; read `evt.Roll` (`RollClose{Stage, Reason, Try, Bars, OrderID, From, To, Tag, Short, Qty}`, `Stage` is `strat.RollStageDeferred/RollStageForced/RollStageFailed`).

### 3.8 Common Patterns
- Open only once per bar: `s.Orders().Count(strat.Both)==0` (it does not include requests queued earlier in the same callback; track those yourself if needed).
- Trailing stop for shorts: `s.Orders().SetStopLoss(strat.Short, &ormo.ExitTrigger{Price: s.Env.Close.Get(0)+1.5*atr})`.

### 3.9 Cross-Symbol Target-Weight Rebalancing & Inverse-Volatility Sizing (`OnBatchJobs`)
Designed for multi-asset risk-parity trend CTA, cross-sectional selection + per-coin stop-loss hybrids, and leader-laggard (e.g. BTC breakout driving lagging high-beta altcoins) strategies running inside `Handlers{OnBatchJobs: ...}` (keep `EachMaxLong: 0, EachMaxShort: 0` when enabling same-direction scale-in orders):

- The functions below live in the `github.com/banbox/banbot/strat` package (`strat.`), not in `strat/engine`.
- **`strat.RebalanceBatchWeights(jobs []*strat.StratJob, targetWeights map[int32]float64, opts strat.BatchRebalanceOpts) strat.BatchRebalanceResult`**:
  - `targetWeights`: `sid (job.Ins.ID) -> signed target notional fraction of Wallet().Equity()` (e.g. `0.4` = 40% long notional, `-0.3` = 30% short notional, `0` or omitted = flat).
  - `BatchRebalanceOpts`:
    - `Tag string`: entry/exit signal tag (default `"rebalance"`).
    - `DriftThreshold float64`: no-trade weight drift buffer (default `0.02` = 2% of equity; skips micro-adjustments when current and target weights share the **same non-zero sign** and `|target - cur| < DriftThreshold`; opening from flat is never blocked by the drift buffer; pass `< 0` to disable).
    - `MaxGrossExposure float64`: gross exposure cap (`> 0` proportionally scales all target weights down whenever `Σ|w| > MaxGrossExposure`).
    - `StopLossRate` / `TakeProfitRate` / `CallbackPct` / `Leverage float64`: automatically attaches per-symbol protective stop-loss distance (`enterPrice * StopLossRate` via `StopLossDist`), take-profit distance, trailing callback percentage `[0.05, 50]`, and leverage to newly opened / scaled-in orders.
    - `MinCost float64`: entries / top-ups smaller than this amount (account base currency) are skipped and counted in `SkippedDustCount`; `0` filters nothing and leaves dust to the rule set (`below_lot`/`below_min_notional` rejections).
  - **Two-pass execution order**:
    1. Pass 1 scans all `jobs`: closes flat targets (`0`), closes opposite-direction positions on reversals before queueing the full new-side target, and partially closes overweight same-direction positions (`|target| < |cur| - DriftThreshold`) with `Rate((|cur| - |target|) / |cur|)` so margin is released first.
    2. Pass 2 sorts new entries and same-direction top-ups (`|target| > |cur| + DriftThreshold`) by cost `Wallet().Equity() * deltaWeight` **descending** (tie-broken deterministically by neutral `strat.BarPriority(barMS, symbol, seed)` then symbol) before calling `Enter`, skipping dust orders below `opts.MinCost` (`SkippedDustCount`).
  - Returns `BatchRebalanceResult` (`Equity`, `RawGrossExposure`, `EffectiveGrossExposure`, `ScaleFactor`, `ClosedCount`, `ReducedCount`, `ReversedCount`, `OpenedCount`, `ScaledInCount`, `SkippedDriftCount`, `SkippedDustCount`, `ErrorCount`, and chronological `Actions []BatchRebalanceAction`).
- A live account that cannot be valued at current prices only runs flat targets (`0`) and reversal closes; reductions and entries are skipped (WARN).
- **`strat.InverseVolWeights(jobs []*strat.StratJob, signals map[int32]float64, atrPeriod int, targetGross float64) map[int32]float64`**:
  - Given directional/strength `signals` keyed by sid `job.Ins.ID` (the returned weights use the same keys) (e.g. `+1`/`-1`/`0` or continuous scores), `atrPeriod` (`<=0` defaults to `14`), and `targetGross` (e.g. `0.8`).
  - Unconditionally evaluates `ta.NATR(e.High, e.Low, e.Close, atrPeriod)` across every job in `jobs` (preserving incremental RMA cache alignment even when `signal == 0`), weights active legs by `signal / NATR`, and normalizes so `Σ|w| == targetGross`.
- **`strat.BarPriority(barMS int64, symbol string, seed uint64) uint64`**: neutral, reproducible 64-bit per-bar symbol hash priority (lower runs first).

### 3.10 Coarse-Timeframe K-Line Grid & Two-Sided Limit Strategies (`RefineTF` + Causal `OnOrderChange` Replenishment)
Designed for K-line grid, range-reversion, and multi-rung limit ladder strategies on coarse timeframes (`1h`/`4h`/`1d`) that maintain simultaneous buy/sell limit orders and replenish counter-orders immediately upon intrabar fills:
- **Sub-bar matching declaration**: Set `RefineTF: strat.RefineTo("5m")` (or `strat.RefineTo("1m")` / divisor `strat.RefineSplit(12)`; YAML `run_policy[].refine_tf` overrides when set) on `TradeStrat`, keep `EachMaxLong: 0, EachMaxShort: 0` (or set to the grid rung cap), and ensure `max_open_orders` / `max_simul_open` accommodate all resting rungs.
- **Chronological sub-bar progression & `OnOrderChange` replenishment**: Resting `Limit`, `Stop-Limit`, and TP/SL orders submitted in `OnData(Main)` advance sub-bar by sub-bar (`5m`/`1m`) in backtests; multiple rungs triggered within the same sub-bar fill in chronological intrabar timestamp order and fire `OnOrderChange(s, od, strat.OdChgEnterFill)` / `OdChgExitFill`.
- **Synchronized order snapshots & strict causality**: `s.Orders().List/Count` and `s.Position` are refreshed before `OnOrderChange` runs; counter-orders queued via `s.Enter` or `s.Exit` (e.g. `strat.OrderID(od.ID), strat.Limit(tpPrice)`) inside `OnOrderChange` are drained immediately and matched strictly after `fillTime + bt_net_cost` on the remaining sub-bar path and subsequent sub-bars (zero lookahead into pre-fill highs/lows).
- **Bilateral symmetric approximate funding**: On linear perpetual contracts without a loaded `funding_rate` series, `bt_funding_apr` settles symmetrically (under a positive baseline rate, longs pay `+cost` and shorts receive `-cost`, yielding zero net funding drift on equal-notional 1:1 long+short hedges).

```go
// Set RefineTF: strat.RefineTo("5m"), EachMaxLong: 0, EachMaxShort: 0 on TradeStrat:
// 1) OnData(Main) posts multi-level buy/sell limit rungs on 1h closes (or attaches TakeProfit: buyPx + step);
// 2) OnOrderChange immediately submits a counter limit exit / replenishment order when a 5m sub-bar fills a rung:
OnOrderChange: func(s *strat.StratJob, od *ormo.InOutOrder, chgType int) {
	st := s.More.(*gridState)
	if chgType == strat.OdChgEnterFill && strings.HasPrefix(od.EnterTag, "grid_buy_") {
		_ = s.Exit(
			strat.Tag("grid_tp_"+od.EnterTag),
			strat.OrderID(od.ID),
			strat.OnSide(strat.Long),
			strat.Limit(od.Enter.Average+st.step),
		)
	}
},
```

### 3.11 AI advice gate and AI-proposed entries (`ai_advice`, experimental; no effect unless configured)
- Only for `dry_run` (`mode: paper`; `shadow` only records) and backtest replay (`mode: replay`); `env: prod/test` accepts only off. Applies to the strategies in `policies`.
- Gate: asked once per new entry after sizing and before enqueueing; it can only pass, shrink or refuse (`Enter` returns nil, `OnEvent` gets `advice_*`); exits, stops and liquidation are unaffected; manual orders skip it; `Orders().RollEntry` passes through it.
- `s.Facts().Advice() (v strat.AdviceView, ok bool)`: `ok=false` (off, shadow, warmup) means trade as usual; `ok && !v.Active` means new entries are being refused; fields `AllowLong/AllowShort/Scale/Confidence/VisibleMS/ExpiresMS`.
- `review.apply` (paper/replay only): a review may veto/shrink an entry, tighten its stop, reduce or close a position (tag `ai_review`); a stop set by a review can only be tightened by the strategy.
- Proposed entries (`propose.enabled`, the strategy must set `OnProposal`):
  - `s.Propose(strat.ProposeSpec{Tag, Sides, SizeRate, MinStopDist, MaxStopDist, Facts, ValidBars}) (ok bool, reason string)`: only in a non-warmup main-timeframe callback; refused with an order, a queued entry or an unanswered question; needs `strat.ProposalBars` (48) closed bars. `Tag` required; `Sides` defaults to Both; `SizeRate` `(0,1]` default 1; `0<MinStopDist<=MaxStopDist<1` required (stop distance as a share of price); `ValidBars` 1..3 default 1; `Facts` up to 16 numbers, keys `[a-z0-9_]{1,40}`.
  - The answer arrives through `OnProposal(s, p)` before a later main-bar callback: `p.Action()` = `long/short/none`, `p.Reason()` (`strat.Proposal*` codes such as `timeout`, `stale_bar`, `model_none`, replay without a recording `miss`), `p.Ratio()`, `p.StopPrice()`, `p.Note()` (untrusted text).
  - `s.EnterProposal(p, strat.ProposalTakeProfit(price), strat.ProposalExitTag(stopTag, tpTag))` (options optional): size = stake × `SizeRate` × model ratio (subject to `open_vol_rate`), a limit at the current close resting 1 bar, stop at the model's price; usable once; a price that puts the stop out of range returns `stale_price`; errors start with `proposal: <code>`. Example `examples:ai_entry`.

## 4. Order, Stop-Loss/Take-Profit and Position Details
### 4.1 Opening and Closing
- Backtest fill time = order time + `bt_net_cost` seconds, price taken from the subsequent price path (§6).
- Default is market (`OrderTypeEmpty` is the same). `Limit` orders can be combined with `StopBars`; `OrderTypeLimitMaker` requires the resting side (long limit ≤ market, short ≥ market), otherwise errors (Binance futures has no limit_maker, banexg converts to limit+GTX).
- Leverage: the `Leverage` option first, then account `leverage`.
- Position size: fixed base sizing is `stake_amount`/`stake_pct` (account) × `accounts.<acc>.stake_rate` × `run_policy.stake_rate` × `TradeStrat.StakeRate` × `Cost` (capped by `max_stake_amt`, multiplied by `strat_perf` down-weighting); alternatively set the `Risk` option (e.g. `0.01`) with a stop-loss distance for automatic fixed-fractional sizing by `Wallet().Equity()`.
- Closing: default full close at market; `Rate(0.5)` closes half (proportionally per order); filter via `EnterTag`/`OrderID`; `Limit` for limit orders. After a partial close the remaining order is still in `Orders().List`.

### 4.2 Stop-Loss and Take-Profit
- `StopLossDist/TakeProfitDist` (distance) are most commonly used, `StopLoss/TakeProfit` are absolute prices; priority see §3.5. `*Rate` is the exit ratio after triggering (0=all), `*Limit` places a limit order after triggering (otherwise market). Multi-stage take-profit ladders use `TakeProfitLadder(...TakeProfitTarget)` (with optional `MoveSLToBreakeven: true` to move the remaining stop-loss to entry price).
- Trailing stop: `Trail(activation, callbackPct)` (activates once the activation price is reached; drawdown % from the peak, [0.05,50]). Modify at runtime: `s.Orders().SetStopLoss(side, &ormo.ExitTrigger{Price: …})` or `od.SetStopLoss(...)`. A level already passed by the price exits at market at once (§3.7).

**Exchange-side conditional orders**:
- Backtest, `dry_run`: triggered by local simulation, no exchange access.
- Live (`prod`) and live simulation (`dry_run`): protections are handled by the execution path; `execution.protection_mode: software` lets the engine monitor prices (when unset it follows `order_mode`: `local` → `software`, `exchange_first` → `native_preferred`), `native_preferred` prefers exchange conditional orders when the adapter supports them; trailing stops (`CallbackPct`/`ActivationPrice`) are currently monitored by the engine.
- banexg adaptation: Binance (spot/margin STOP_LOSS(_LIMIT)/TAKE_PROFIT(_LIMIT); futures STOP_MARKET/STOP/TAKE_PROFIT_MARKET/TAKE_PROFIT/TRAILING_STOP_MARKET), OKX (algo), Bybit (conditional) are all implemented; unsupported categories/types error on order placement.
- Failure and retry: handled by execution pending commands and recovery. `Orders().SetStopLoss/SetTakeProfit`/`od.SetStopLoss` changes are sent as edit commands.
- `Spec.LocalStopLoss/LocalTakeProfit=true` marks orders for local monitoring: no exchange conditional order is pre-placed and prices are monitored locally (same in backtest and live); otherwise placement is decided by `execution.protection_mode` (see the live trading guide).
- Live order edits: several stop/target/trailing/limit changes of one order are merged or resubmitted against the latest account state; one finally not applied raises `EvtOrderRejected` (`protection_not_applied`/`order_edit_not_applied`) and the previous protection stays.
- Drawdown exit (`DrawDownExit=true`): the framework tracks the max floating-profit ratio maxChg; r comes from `GetDrawDownExitRate` (`>0` used, `0` not set, `<0`/unset uses the default table): maxChg >10% → r=0.15, >4% → 0.17, >2.5% → 0.25, >1.5% → 0.37, >0.7% → 0.5, otherwise disabled. Drawdown price = entry price×(1+maxChg×(1−r)×direction); if the current close has crossed it, close at market with tag `draw_down`, otherwise **override the order's stop-loss trigger with this price** (this replaces the stop-loss you set, and is synced to the exchange in live). Checked only when `OnCheckExit` returns nil.

### 4.3 Long/Short Restrictions
- `Spec.EachMaxLong/EachMaxShort` decide whether new orders can be opened; instruments with `Rules().ShortAllowed=false` (e.g. spot) cannot be shorted. Reversal: call `Exit` and `Enter` in the same callback, processed together at the end of the event.

## 5. Built-in Derivatives Sources (`funding_rate` / `open_interest` / `premium_kline` / `index_kline` / `mark_kline`) and Custom Time-Series Data

- **Built-in `funding_rate` source**: `orm.SeriesSourceFundingRate` (`"funding_rate"`, default timeframe `"8h"`, table `funding_rate_8h`, float field `"rate"` for per-settlement rate such as `0.0001` = +0.01%) is registered by default with zero-lookahead `EndMS = settlement timestamp`. Supports `./bot series list` and `./bot series down --tables funding_rate ...`. Subscribe in `OnDataSubs` via `&strat.DataSub{Source: orm.SeriesSourceFundingRate, TimeFrame: "8h", WarmupNum: 10}` and read `d.Float64("rate")` / `d.Series("rate")` in `Custom`. Linear perpetual backtests automatically settle bilateral order funding across `(RealEnterMS, ExitMS]` when `funding_rate` data exists (long pays +rate / receives -rate; short receives +rate / pays -rate), falling back to `bt_funding_apr` when absent.
- **Built-in `open_interest` source**: `orm.SeriesSourceOpenInterest` (`"open_interest"`, default timeframe `"5m"`, supporting `"5m" "15m" "30m" "1h" "2h" "4h" "6h" "12h" "1d"`, table `open_interest_<tf>`) provides 6 float fields: `"oi"` (open interest quantity/contracts), `"oi_value"` (notional value), `"top_ls_pos_ratio"` (top trader position L/S ratio), `"top_ls_acc_ratio"` (top trader account L/S ratio), `"global_ls_ratio"` (global account L/S ratio), and `"taker_ls_vol_ratio"` (taker buy/sell volume ratio). All fields use `"last"` closing-snapshot resampling, persist missing metrics as explicit `NULL` (`d.RawValue(col)` returns `(nil, true)`, `d.Series(col)` appends `NaN`), and expose `[T-tfMS, T)` with `EndMS = T` (zero lookahead). Subscribe via `&strat.DataSub{Source: orm.SeriesSourceOpenInterest, TimeFrame: "1h", WarmupNum: 20}`.
- **Built-in `premium_kline` / `index_kline` / `mark_kline` OHLC sources**: `orm.SeriesSourcePremiumKline` (`"premium_kline"`, perpetual-vs-index premium/basis rate OHLC, preserving negative basis values such as `-0.0015`), `orm.SeriesSourceIndexKline` (`"index_kline"`, spot index price OHLC), and `orm.SeriesSourceMarkKline` (`"mark_kline"`, contract mark price OHLC) are registered by default (default timeframe `"1m"`, supporting `"1m" "3m" "5m" "15m" "30m" "1h" "2h" "4h" "6h" "8h" "12h" "1d" "3d" "1w" "1M"`, table `<source>_<tf>`) with float fields `"open"`, `"high"`, `"low"`, `"close"` (no volume column; finer stored timeframes resample cleanly via `open=first, high=max, low=min, close=last` with zero-lookahead `[TimeMS, TimeMS+tfMS)`). Subscribe via `&strat.DataSub{Source: orm.SeriesSourcePremiumKline, TimeFrame: "1h", WarmupNum: 20}` and read `d.Float64("close")` / `d.Series("close")` in `Custom`.

### 5.1 Writing Custom Tables (data source/importer/application layer; do not write to the DB in strategy callbacks)
```go
info := orm.NewSeriesInfo("chain_flow", "1h", []orm.SeriesField{{Name: "netflow", Type: "float"}})
store := series.NewSeriesStore(series.NewSeriesRepo(storage)) // series=orm/series; storage: *storage.Storage (orm/storage) of the current Runtime; ins: *orm.Instrument
_ = store.Ensure(ctx, info)
_ = store.Write(ctx, info, ins, &orm.DataRecord{TimeMS: startMS, EndMS: endMS, Values: map[string]any{"netflow": val}})
rows, _ := store.Read(ctx, info, ins, startMS, endMS, 0) // []*orm.DataSeries
v, err := rows[0].FloatValue("netflow")
```
- `SeriesField.Type`: `float int string bool json`. `SeriesStore`: `Ensure/Write/WriteBatch/WriteSeries/Read/Delete/Missing/FillMissing(ctx,info,ins,start,end,fetch)/Coverage`.
- Bar extension columns (per `(sid,time)`): `series.NewKLineSeriesInfo` + `series.NewKLineSeriesStoreWithStorage` (only updates existing bar rows).
- QuestDB WAL tables are asynchronously visible after write: reading immediately after writing may not show the new rows; wait for visibility.

### 5.2 Data Source Registration (automatic backfill and push in backtest/live)
- Package `github.com/banbox/banbot/data/source`: `source.RegisterFuncDataSource(info, fetchHistory, subscribeLive)`: `FetchHistoryFunc func(ctx, sub *strat.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error)`; `SubscribeLiveFunc func(ctx, subs []*strat.DataSub, sink source.DataSink) error` (may be nil).
- `source.RegisterDataSourceFactory(name, func() source.DataSource)`: `DataSource{Info(); FetchHistory(); SubscribeLive()}`.
- Sources without history fetching are unusable in backtest.

### 5.3 Strategy Consumption
```go
// info same as §5.1
OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
    sub := strat.NewDataSub(info)     // nil sub.Ins = current instrument
    sub.WarmupNum = 20
    sub.Fields = []string{"rate"}
    sub.SeriesFields = []string{"rate"}
    return []*strat.DataSub{sub}
},
OnData: strat.RouteData(strat.DataHandlers{
    Custom: func(s *strat.StratJob, d *strat.DataEvent) { /* d.Float64("rate") / d.Series("rate") */ },
    Main:   func(s *strat.StratJob, d *strat.DataEvent) { /* read state from s.More */ },
}),
```
- Custom events go only to `Custom`; `s.Env` does not correspond to them.
- Resample aggregation: built-in `min max last first sum avg mid`, configured with `Instrument.SetAggRules(map[field]rule)`; for special semantics use `orm.RegisterAggRule(name, fn)`.

### 5.4 Derived Series

`s.Feeds().Derive("1h", "BTC-ETH")` emits `value`. Pass `strat.Legs{"a":"BTC", "b":"ETH"}` to declare aliases, or use `strat.NewDeriveSub` for multiple outputs or synthetic OHLC. The runtime subscribes to each leg and shares evaluation across jobs. It aligns closed bars, forward-fills missing legs by default, and exposes the count in `stale`. `FillSkip` drops incomplete bars. Replay handles missing legs at its drain boundary and live uses `MaxWaitMS` (3000 by default). Synthetic OHLC extrema approximate the range.

```go
// Z-score the BTC/ETH log spread using a rolling hedge ratio.
OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
    sub := s.Feeds().Derive("1h", "zscore(log(a)-beta(log(a),log(b),120)*log(b),60)",
        strat.Legs{"a": "BTC", "b": "ETH"})
    sub.WarmupNum = 200
    return []*strat.DataSub{sub}
},
OnData: strat.RouteData(strat.DataHandlers{
    Derived: func(s *strat.StratJob, d *strat.DataEvent) {
        z := d.Float64("value")
        if d.IsWarmUp || d.Int64("stale") != 0 || math.IsNaN(z) || math.Abs(z) <= 2 || s.Orders().Count(strat.Both) != 0 {
            return
        }
        // This job trades BTC. A separate job manages the ETH leg.
        side := strat.Long
        if z > 0 { side = strat.Short }
        s.Enter(side, strat.Tag("spread"))
        _, _, _ = orders.ProcessJobOrders(s)
    },
}),
```

With `OnBatchInfos` set, use `JobEnv.Data` in it to coordinate multiple symbols. Process order requests explicitly as for other auxiliary callbacks.

## 6. Backtest vs Live Differences
- Fill time: backtest = order time + `bt_net_cost` seconds (default 15); live = exchange report (paper trading matches locally).
- Price path: backtest uses `refine_tf` or 1m data; `bt_legacy_intrabar` falls back to the legacy intra-bar path; live uses real-time quotes.
- Historical gaps: `bt_no_kline_download` forbids implicit download; `historical_coverage` configures coverage checks.
- `bt_strict: true` fixes key execution order (reproducible, may be slower), backtest only.
- Live requests not processed before the next bar arrives → discarded with WARN; entries after the bar has expired are skipped (`bar expired`).
- Stop-loss/take-profit: backtest/`dry_run` simulated locally; `prod` uses exchange conditional orders (§4.2).
- Disconnection: `close_on_stuck` (minutes, default 20): close all positions if no bar arrives within the timeout.
- Account: backtest `wallet_amounts`; live uses exchange balances and positions.
- Do not rely on "backtest fill price = current close".
- After a live restart, unfinished orders are re-synced into `Orders().List`; `OnStartUp` runs again and `More` is rebuilt; for state across restarts, write to order `Info` or external storage.

## 7. Key Rules and Common Pitfalls
1. **`OnBar` only receives the main-timeframe K-line; all other data (auxiliary timeframes, custom/derived series, pushed trades/order books/live bars) must go through `OnData` and be told apart by `ev.Role`**; `ev` is an event the job reuses, never keep its pointer. With only `OnData`, distinguish Main from Info with `RouteData` or `ev.Role`..
2. **Compute indicators unconditionally on every bar** and then use `if` to judge (putting them inside a branch misaligns the cached series).
3. **Use `Series.To` for derived series**; do not repeatedly `NewSeries` in callbacks, otherwise the series count grows and triggers the fatal error `series too many … try replace NewSeries with Series.To` and stops the bot.
4. Use `== 1` / `== -1` for `Cross` events (`CrossUp()`/`CrossDown()` is persistent state, see §2.2).
6. **Before comparing Close with Highest/Lowest, apply `Back(1)` first**, otherwise the current close can never break a highest price that includes itself: `e.Close.Get(0) > ta.Highest(e.High, n).Back(1).Get(0)`. Exception: when porting an existing strategy whose **own window already contains the bar being compared** (the original is always false), keep it faithfully without `Back(1)` and comment "as in the source"; use `Back(1)` only to match a source whose window excludes that bar (e.g. `[1]`).
7. `s.Env` is the main timeframe; read auxiliary-timeframe or cross-symbol reference bars via `s.Feeds().Ref(symbol, tf)` + `s.Feeds().Env(symbol, tf)` (or `data.BarEnv()`/`data.Series(...)`), and custom series via `data.Series(...)`/`data.Float64(...)`.
9. `Tag` is required in `Enter`; `Exit` requires `Tag` when there are orders. The default `OnSide` is Both; to close only longs/shorts you must explicitly pass `strat.OnSide(strat.Long)`/`strat.Short`.
10. Hyperparameters are read-only shared: do not write them into `More`; use `pair_params` for per-symbol differences. `More` only stores per-symbol data that changes.
11. `Orders().List/Orders().Count` are snapshot-based: an order just opened with `Enter` in the same callback will not appear; do not reuse slices across events.
13. Do not call exchange APIs/blocking IO in callbacks (use §5 custom series for external data); do not iterate symbols/other jobs via package-level globals (use `OnBatchJobs/OnBatchInfos` for cross-symbol aggregation).
14. Synthetic bar builders (`RenkoBuilder`/`RangeBarBuilder`/`VolumeBarBuilder`/`DollarBarBuilder`) are per-symbol stateful objects: instantiate them once in `OnStartUp` inside `s.More`, never call `New*` on every bar.
16. Check NaN from `Series.Get` (`math.IsNaN(atr)`), especially when `WarmupNum` is not large enough.
17. Jobs of the same symbol with different timeframes are independent Envs; use `DataSub` for cross-timeframe data.
18. `DrawDownExit` overrides the order's stop-loss trigger (§4.2); `Spec.LocalStopLoss` hides remote pre-posting while keeping local stop-loss monitoring active (§3.3); `MAMA/VPCI/DX/Fisher` differ from standard definitions; do not use legacy APIs in new code.
19. **A `TradeStrat` is shared by every symbol of the strategy** (the factory runs once per policy unless `pair_params` is configured): closure variables of the factory body and package-level variables are shared by all symbols. Keep state that changes per symbol (previous signal, peaks, trailing stop level, counters) in a struct assigned to `s.More` in `OnStartUp` and read it with `s.More.(*T)` in the callbacks; never use closure variables or a map keyed by symbol for it.
20. Common compile errors: the instrument is `s.Ins` (`*orm.Instrument`; there is no `s.Symbol`), the symbol name string is `s.Ins.Symbol`, and cross-symbol maps are keyed by the sid `s.Ins.ID` (`int32`); `pol.Params` is `map[string]float64`, hyperparameters are numeric only (0/1 switches), read with `pol.Def/DefInt`, there is no `DefBool/DefStr/core.PInt`; the side argument of `Orders().List/Count/...` is `strat.Side` (`strat.Long/Short/Both`); bar times are `e.TimeStart/TimeStop` and the period is `e.TFMSecs` (no `e.Time/TFSecs`); order types live in `github.com/banbox/banbot/orm/ormo` (`*ormo.InOutOrder`, `*ormo.ExitTrigger`); there is no `Qty` option (quantity `Amount`, amount `Notional`/`Cost`, risk-fractional sizing `Risk`, short = side `strat.Short`); read account equity/available balance/peak drawdown via `s.Wallet().Equity()` / `s.Wallet().Available()` / `s.Wallet().Drawdown()` (no `GetEquity`), and the base stake is `s.Strat.GetStakeAmount(s)`.
21. Logging and imports: strategy code logs with `log.Info/Warn/Error(msg, zap.String(...)...)` from `github.com/banbox/banexg/log` and `go.uber.org/zap` (the engine's own logger and levels); never `fmt.Print`. Besides the packages in the stable import set (bandoc `strat_custom` §Stable import set) a strategy imports only its own packages; `strat/engine` and `biz` are engine internals. Strategy code never holds the exchange handle, the full config or a database handle: read the stake with `s.Strat.GetStakeAmount(s)`, funds with `s.Wallet()`, parameters with `pol.Params`, and use `s.Orders()/Feeds()/Facts()` facets; `orm`, `orm/ormo`, `orm/fin`, `orm/catalog` and `factor/runner` are allowed by listed symbol only (`banbot tool sdk-imports --json`).

## 8. Hyperparameters and Optimization
Declare hyperparameters with `pol.Def/DefInt` (distributions see §1.5; `DefInt` rounds automatically). Enforce cross-parameter constraints (such as `fast < slow`, `maFast < maMid && maMid < maSlow`, `callbackMin <= callbackMax`) inside the factory with `pol.Require(cond, "require ...")` / `pol.Requiref(...)` so invalid sampled combinations exit cleanly with `[BadConfig]` rather than consuming crash retries. `banbot optimize --config x.yml` (there is also `bt-opt` rolling backtest); `--sampler tpe|bayes|random|cmaes|ipop-cmaes|bipop-cmaes` (default bayes), `--opt-rounds` (default 30).

## 9. Complete Examples
### Example A: Single-timeframe EMA Cross + ATR Stop-Loss/Take-Profit

```go
package demo

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func init() {
	strat.RegisterStrategy("demo:ma_atr", MaAtr)
}

// MaAtr: EMA golden cross goes long, death cross goes short, ATR-multiple stop-loss/take-profit.
func MaAtr(pol *config.RunPolicyConfig) *strat.TradeStrat {
	fast := pol.DefInt("fast", 10, core.PNorm(5, 30))
	slow := pol.DefInt("slow", 30, core.PNorm(20, 100))
	pol.Require(fast < slow, "require fast < slow")
	atrLen := pol.DefInt("atrLen", 14, core.PNorm(7, 30))
	slMul := pol.Def("slMul", 2, core.PNorm(1, 4))
	tpMul := pol.Def("tpMul", 4, core.PNorm(2, 8))
	return &strat.TradeStrat{
		Spec: strat.Spec{WarmupNum: slow * 3, EachMaxLong: 1, EachMaxShort: 1},
		Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				e := s.Env
				cross := ta.EMA(e.Close, fast).Cross(ta.EMA(e.Close, slow)) // ==1 only for the golden cross on this bar
				atr := ta.ATR(e.High, e.Low, e.Close, atrLen).Get(0)
				if cross == 1 {
					s.Exit(strat.Tag("golden_close_short"), strat.OnSide(strat.Short))
					s.Enter(strat.Long, strat.Tag("golden_long"), strat.StopLossDist(atr*slMul), strat.TakeProfitDist(atr*tpMul))
				} else if cross == -1 {
					s.Exit(strat.Tag("death_close_long"), strat.OnSide(strat.Long))
					s.Enter(strat.Short, strat.Tag("death_short"), strat.StopLossDist(atr*slMul), strat.TakeProfitDist(atr*tpMul))
				}
			},
		},
	}
}
```

```yaml
run_timeframes: [1h]
pairs: [BTC/USDT:USDT]
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
stake_amount: 100
run_policy:
  - name: demo:ma_atr
    params: {fast: 12, slow: 40}
    stop_loss: 0.1
```

Example A, `MyMax` in §2.1, and the §5 code have passed `go vet`; the rest are interface fragments. Auxiliary timeframes: in the Info handler `return` if `!data.Closed||data.IsWarmUp`, and use `data.Series("close")` (§3.4/§5.3/§10). Timeout exit: in `OnCheckExit` check `s.Env.BarCount(od.EnterAt)>=N` and return `[]strat.Opt{strat.Tag("timeout")}`.

### Example B: Intraday Session Breakout Snippets (ORB / Asian Range London Breakout / Dual Thrust / R-Breaker)

```go
// 1) US Cash ORB (30m opening range from 13:30 UTC, EOD flatten at 20:00 UTC)
orb := kit.OpeningRange(s, 13*60+30, 30)
if calendar.IsNearSessionEnd(e.TimeStart, e.TimeStop, 20*60) {
	s.Exit(strat.Tag("ny_eod"))
	return
}
usCash, _ := calendar.NamedSession("USCash")
if orb.Ready && orb.InPostRange && usCash.Contains(e.TimeStart) && s.Orders().Count(strat.Both) == 0 {
	if c := e.Close.Get(0); c > orb.High {
		s.Enter(strat.Long, strat.Tag("orb_long"), strat.StopLoss(orb.Mid), strat.Risk(0.01))
	} else if c < orb.Low {
		s.Enter(strat.Short, strat.Tag("orb_short"), strat.StopLoss(orb.Mid), strat.Risk(0.01))
	}
}

// 2) Asian Range (00:00–08:00 UTC) London Killzone (08:00–10:00 UTC) Breakout
asia := kit.SessionRange(s, 0, 8*60)
if asia.Completed && calendar.InUTCWindow(e.TimeStart, 8*60, 10*60) && s.Orders().Count(strat.Both) == 0 {
	if e.Close.Get(0) > asia.High {
		s.Enter(strat.Long, strat.Tag("ldn_brk_long"), strat.StopLoss(asia.Low))
	}
}

// 3) Dual Thrust (00:00 UTC rollover, 4 completed days for Range)
if upper, lower, _, ok := kit.DualThrustBands(s, 0, 4, 0.5, 0.5); ok {
	if c := e.Close.Get(0); c > upper && s.Orders().Count(strat.Long) == 0 {
		s.Exit(strat.Tag("dt_rev_short"), strat.OnSide(strat.Short))
		s.Enter(strat.Long, strat.Tag("dt_long"), strat.StopLoss(lower))
	} else if c < lower && s.Orders().Count(strat.Short) == 0 {
		s.Exit(strat.Tag("dt_rev_long"), strat.OnSide(strat.Long))
		s.Enter(strat.Short, strat.Tag("dt_short"), strat.StopLoss(upper))
	}
}

// 4) R-Breaker Six-Level Trend Breakout + Intraday Setup Reversal
if rb, ok := kit.RBreakerLevels(s, 0); ok {
	c := e.Close.Get(0)
	if s.Orders().Count(strat.Both) == 0 {
		if c > rb.BBreak {
			s.Enter(strat.Long, strat.Tag("rb_trend_long"), strat.StopLoss(rb.Pivot))
		} else if c < rb.SBreak {
			s.Enter(strat.Short, strat.Tag("rb_trend_short"), strat.StopLoss(rb.Pivot))
		}
	} else if s.Orders().Count(strat.Long) > 0 && rb.TodayHigh >= rb.SSetup && c < rb.SEnter {
		s.Exit(strat.Tag("rb_rev_to_short"), strat.OnSide(strat.Long))
		s.Enter(strat.Short, strat.Tag("rb_rev_short"), strat.StopLoss(rb.BBreak))
	} else if s.Orders().Count(strat.Short) > 0 && rb.TodayLow <= rb.BSetup && c > rb.BEnter {
		s.Exit(strat.Tag("rb_rev_to_long"), strat.OnSide(strat.Short))
		s.Enter(strat.Long, strat.Tag("rb_rev_long"), strat.StopLoss(rb.SBreak))
	}
}

// 5) Timeframe-safe Monthly DCA + Halloween Seasonal Filter (track prevMS unconditionally in s.More)
prevMS := st.prevMS
st.prevMS = e.TimeStart
if !s.IsWarmUp() && calendar.IsFirstBarOfPeriodUTC(prevMS, e.TimeStart, "month") && calendar.InMonthRangeUTC(e.TimeStart, 11, 4) {
	s.Enter(strat.Long, strat.Tag("monthly_dca_halloween"))
}
```

### Example C: Multi-Symbol Risk-Parity CTA / Lead-Lag Batch Rebalancing (`OnBatchJobs`)

```go
// Set OnBatchJobs on Handlers and keep EachMaxLong: 0, EachMaxShort: 0 to allow same-side scale-ins;
// update per-symbol indicators unconditionally in OnData(Main) into s.More.(*symState), then rebalance in OnBatchJobs:
OnBatchJobs: func(jobs []*strat.StratJob) {
	signals := make(map[int32]float64, len(jobs))
	for _, j := range jobs {
		st := j.More.(*symState)
		if st.ready {
			signals[j.Ins.ID] = st.signal // keyed by sid; e.g. +1/-1/0 trend breakout, or +1 on lagging beta alts after BTC breakout
		}
	}
	weights := strat.InverseVolWeights(jobs, signals, 14, 1.0) // 1/NATR(14) normalized to 1.0x gross exposure
	strat.RebalanceBatchWeights(jobs, weights, strat.BatchRebalanceOpts{
		Tag:              "rp_cta",
		DriftThreshold:   0.03,
		MaxGrossExposure: 1.2,
		StopLossRate:     0.06, // attach 6% per-symbol protective stop-loss to entries
	})
},
```

## 10. Migration
### 10.1 Migrating from v0.9 to v1.0 (multi-market)
| v0.9 | v1.0 |
| --- | --- |
| `s.Symbol` (`*orm.ExSymbol`), `s.Symbol.Symbol` | `s.Ins` (`*orm.Instrument`), `s.Ins.Symbol`; the sid is `s.Ins.ID` |
| `ExSymbol.Exchange/ExgReal/Market` | `Instrument.Scope`, `Asset/Kind/Inverse/Quote/Settle`; in a strategy use `s.Facts().Rules()` instead of testing the market |
| `DataSub.ExSymbol` | `DataSub.Ins`; `s.Feeds().Ref` takes `label@symbol` |
| `orm.GetExSymbol*`, `orm.GetSymbolByID`, `SymbolState` | `Catalog` of `orm/catalog` (`BySID/Lookup/Resolve`); inside a strategy prefer `s.Feeds().Ref` |
| `core.MinStakeAmount`, config `low_cost_action` | removed; the minimum order comes from `s.Facts().Rules().Lot/MinQty/MinNotional` |
| `Enter` returns an error for a too-small amount or a forbidden short | returns nil; `OnEvent` receives `EvtOrderRejected` (`below_lot`/`below_min_qty`/`below_min_notional`/`no_short`…) |
| `RebalanceBatchWeights`/`InverseVolWeights` take `map[string]float64` keyed by symbol | `map[int32]float64` keyed by `job.Ins.ID`; dust threshold `BatchRebalanceOpts.MinCost` |
| `OnBatchInfos(tf, map[string]*JobEnv)`, `strat.Warms map[string]…` | keyed by sid (`map[int32]…`), `JobEnv.Sid` |
| package globals `core.ExgName/Market/IsContract/ContractType`, `config.GetStakeAmount`, `strat.GetJobs/GetEnv`, `biz.GetOdMgr/GetWallets` | removed; use job methods (`s.Ins`, `s.Facts().Rules()`, `s.Strat.GetStakeAmount(s)`, `s.Wallet().Equity()`) |
| `banexg.OdTypeLimitMaker`, `OdTypeStopLoss*`, `OdTypeTakeProfit`, `OdTypeStop` | `core.OdTypeLimitMaker`; `banexg.OdTypeStopMarket/StopLimit/TakeProfitMarket/TakeProfitLimit` |
| config `exchange.name`, `market_type`, `contract_type`, `extra_markets`, `stake_currency`, `accounts.<acc>.<exchange>.<env>` | `markets.<label>.{venue,type,kind,quote}`, `venues.<id>`, `base_currency`, `accounts.<acc>.venue` + `prod/test`; the old keys fail at load |
| `stake_amount`/`Notional` in the quote currency | in `base_currency`; the framework converts by FX rate, multiplier and lot |

### 10.2 Migrating from the old interface
- `OnBar(s)` stays as sugar for the main-timeframe K-line; it can also become `OnData: strat.RouteData(strat.DataHandlers{Main: func(s, _ *strat.DataEvent){…}})`.
- Old `OnInfoBar(s, e, pair, tf)` (removed): move into the `Info` handler of `OnData`; `ev.Env` is the old `e`, `ev.Symbol.Symbol` the `pair`, `ev.TimeFrame` the `tf`; declare `{Source:"kline", TimeFrame: tf}` in `OnDataSubs`.
- Old `OnWsTrades/OnWsDepth/OnWsKline/OnWsData` (removed): declare `s.Feeds().Ws(...)` in `OnDataSubs` and read `DataRoleTrades/DataRoleDepth/DataRoleLive` (`ev.Trades`/`ev.Depth`/`ev.Row`) in `OnData`.
- Flat `TradeStrat{
	Spec: Spec{
		Name:…,
	},
	Handlers: Handlers{
		OnBar:…,
	},
}` literals (removed): write `TradeStrat{Spec: strat.Spec{…}, Handlers: strat.Handlers{…}}`; `RefineTF: "5m"` becomes `strat.RefineTo("5m")`.
- Orders are placed only with `s.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLoss(p))`/`s.Exit(strat.OnSide(strat.Long), strat.Tag("y"))` (at most one size option of `Amount/Cost/Notional/Risk`; conflicts return a parameter error); `Orders().Open/Close` and struct requests are not an author API.
- `s.OpeningRange(…)` and the other session methods (removed): use `kit.OpeningRange(s, …)` from `strat/kit`.
- Other symbols/timeframes are declared with `s.Feeds().Ref(...)` in `OnDataSubs` (nil `Ins` = current instrument); `OnPairInfos`/`PairSub` are removed.
- Legacy `ta.Cross(a, b)`: change to `a.Cross(b)`.

## 11. Script strategies (`js:<name>`, JavaScript, no recompilation)
- Use `name: js:<script>` in `run_policy`; the script must be `slot:'strategy'` with exactly one of `onData(ctx)` / `onBar(ctx)` (both present is a BadConfig), optional `onOrder(ctx)`; `onCheckExit`/`onInfoBar`/`migrate` are enabled only when the engine recognises them. `meta.timeframes/warmup/subs` map statically to `TimeFrames/WarmupNum/OnDataSubs` (no JS runs during Inspect).
- `ctx` fields: `bar` (DataEvent field map, custom columns and NULL preserved; OHLCV map for onBar), `symbol/tf/role/event/position/orders/params/state/asof/backtest/warmup`. Trade only through `ctx.enter({side,tag,stopLossPct,takeProfitPct,leverage,costRate,legalCost,riskRate,amount,limit,stop,orderType,stopBars})` / `ctx.exit({side,tag,rate,limit,enterTag,force})`; they become queued requests (`SubmitEnter/SubmitExit`) with all risk controls intact; `CommandID=js/<name>/<hash12>/<symbol:tf:barMS:role>/<seq>` is replay-idempotent. A script can only trade its own symbol; warmup bars place no orders and send no notices.
- Indicators `ctx.ta`: `sma/ema/rma/wma/rsi/highest/lowest/atr(period[,field])`, `macd(fast,slow,signal[,field])`->`{macd,signal,hist}`, `boll(period,std[,field])`->`{upper,mid,lower}`, `cross(a,b)` (`['sma',5]`/`'close'`/number) -> 1/-1/0, `get(field,back)`. Indicator state lives in the job's `ta.BarEnv`, so **call them unconditionally on every bar**. Extend from Go with `stratjs.RegisterTA(name, fn)` (`script/stratjs`).
- Params: a number in `meta.params` is a default; `{default,min,max,int,dist}` is declared as a hyper-parameter through `RunPolicyConfig.Def/DefInt` and can be overridden by `params:` and the optimizer. Backtests are deterministic: `Backtest=true`, `ctx.asof` = bar end time, `Math.random` seeded from script/symbol/timeframe/time.
- State: `ctx.state` is kept in memory per job (not checkpointed; rebuilt by warmup after restart); a changed `meta.stateVersion` calls `migrate(ctx)` (`ctx.fromVersion/toVersion`), or clears the state when absent.
- Hot update: callbacks are fixed closures that read the Registry's current version on every call, so logic and params switch live without touching open orders; changes to `timeframes/warmup/subs/callback set` are rejected (log `hot update ... rejected`, the old version keeps running) and need a restart or policy reload. The cache key includes `More.script_hash`, so new jobs use the new version; `run_policy[].id` never changes with the version.
- Safety: a failed call queues no intents; live reports `ReportFailure` (auto rollback after N consecutive failures), while **a script error in a backtest aborts the run** (the error names script, pair, timeframe and cause; nothing is reported to the registry or rolled back, so results stay reproducible); a failing `onCheckExit` falls back to the default stop; real-money live accounts reject script trades unless `stratjs.SetTradeAuthorizer` supplies an authorization rule.

## 12. Backtest credibility rules (consistent with `distortionWarnings` in the result)
- `Spec.StopLoss/TakeProfit` and `StopLossDist/TakeProfitDist` must be positive; a negative value is used by its absolute value and reported as `NEG_STOP_PARAM`, so do not rely on it; only 0 disables.
- Keep the strategy timeframe the one of the source/title: do not move a daily / US-equity source to crypto 5m (the meaning of the indicator periods changes).
- Do not depend on an `OdChgNew` callback: the engine never dispatches it; use `OdChgEnter`/`OdChgEnterFill`/`OdChgExit`.
- Orders placed from an auxiliary-timeframe (Info) callback need `orders.ProcessJobOrders(s)` (§3.2), otherwise they are dropped (`AUX_CALLBACK_ORDER_DROPPED`); processed ones are matched on that timeframe and the result carries `AUX_TF_ORDER_DECISION`, so avoid relying on it.
- Do not size with `Wallet().Equity()` times a large factor so that the notional far exceeds the leverage; notional/equity above the configured leverage raises `LEVERAGE_OVER_LIMIT`.
- High-frequency flip or rebalance-every-bar strategies must cover the round-trip cost (fees + slippage); do not set `bt_slippage_bps` to 0 in a backtest (`ZERO_SLIPPAGE` / `HIGH_TURNOVER_LOW_EDGE`).
- Backtest on the main timeframe first; set `refine_tf` (suggest `1m`) only when the result carries a `COARSE_BAR_NO_REFINE` warning (at least 5% of the orders rest on an assumed path inside a bar, including several stop entries or an OCO pair reachable in one bar, typical with stop-loss / take-profit / limit orders / `StopBars` / trailing stops on a 15m or coarser main timeframe). Do not enable it up front: fine-timeframe matching costs a lot of time.
- When the result has `distortionWarnings`, act on each `suggest` (for example `{"refine_tf":"1m"}`) and recheck; never present a result with a high warning as credible return; use `upiIntrabar`, not the daily-equity UPI.
- To compare backtests, read `steadyScore` first (the Steady score, 0–1: higher when the equity rises more steadily, a deep drawdown costs (1−drawdown)², the size of the return is not part of it) and the Sharpe ratio, then check that return and trade count meet your minimum; do not rank by total return or UPI alone.
- Normalise the stop-parameter sign once when reading it (`-math.Abs(v)` or `math.Abs(v)`, one convention throughout); never test the sign to decide whether a stop exists: a negative optimised stop is not "no stop", and `StopLossDist` must receive a positive distance or the stop sits above the entry / never works.
- `strat.Info(key, value string)` stores a string: read it with `od.GetInfoString(key)` + `strconv.ParseFloat`; `GetInfoFloat64`/`GetInfoInt64` also parse a numeric string (0 when it does not parse), so after `strat.Info("sl","0.02")` `od.GetInfoFloat64("sl")` works.
- A pure `Stop` entry (no `Limit`) needs an explicit `StopBars(n)`, and it is re-placed every bar while the condition still holds (the old engine never expired `StopBars` on a pure Stop; do not rely on that).
- An explicit `Amount`/`Notional` is bounded by the margin limit and rejected beyond it (`EvtOrderRejected`); the old engine had no such cap, so do not rely on a hard-coded large quantity.
- Point value, lot size, contract multiplier, MT4 `Point`/pip thresholds and `minimal_roi` ratio tables of non-crypto sources cannot be carried over to crypto as they are: convert to a price ratio or ATR multiple; use `ta.Supertrend`/`ta.SupertrendDir`/`ta.ATR` for Supertrend/ATR and never leave a constant-0 placeholder.
