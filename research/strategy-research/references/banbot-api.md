# Banbot low-level API

Go by the Banbot version resolved by the workspace `go.mod`. Look first at `kb/kb_ts_en.md`, `strat/types.go`, `strat/data_access.go`, `strat/kit/session.go` and `doc/project/04_strategy_runtime.md`. For indicator interfaces check the banta `core.go`, indicator implementations and tests of the corresponding dependency version. The stable import set of a strategy project follows `banbot tool sdk-imports --json`; `strat/engine` is not in it, so wherever `engine.*` is used below it is only for research observation, and prefer the author surface of `strat` and `strat/kit` (`Orders()/Feeds()/Facts()/Wallet()`). Banstrats' `examples/tsfeatures/` has ORB, staged take-profit, equity sizing and rebalancing examples.

## State and events

The Go field of the strategy config is `pol.RunTimeframes` and the YAML key is `run_timeframes`. First check the exact spelling with `rg -n 'type RunPolicyConfig struct|RunTimeframes' <banbot source>/config`. Matching price and trigger rules are concentrated in `execution/sim/ohlc_profile.go`; for the sign of funding and settlement windows see `settleFunding` in `biz/orders/odmgr_ledger.go` and `RealFundingCost` in `execution/sim/backtest_rules.go`. When the strategy must output a visibility trail, look at the signature of `TradeStrat.WriteOutput`.

`strat.RegisterStrategy("ComplexResearch", factory)`. The factory takes `*config.RunPolicyConfig` and returns `*strat.TradeStrat`. Declare defaults and search ranges with `pol.DefInt` and `pol.Def`, and reject invalid combinations with `pol.Require`. Each job is strategy × symbol × timeframe. Put per-symbol state in `job.More` initialized by `OnStartUp`; backtests do not share global strategy state. The modern entry point is `OnData: strat.RouteData(strat.DataHandlers{Main: onMain, Info: onInfo, Custom: onCustom, Derived: onDerived})`, and the old `OnBar`/`OnInfoBar` are mutually exclusive with it. The TA cache should advance continuously on the corresponding bar. Watch `WarmupNum`, the first state at replay start, and symbol change / restart.

- Closures of the same factory may be shared by several jobs. Keep parameters read-only. Compute indicators and `Cross` on every bar outside conditional branches. Judge cross events with `Cross(...) == 1` or `== -1`. For breakout windows use Highest/Lowest on the previous bar. Use `Series.To` for persistent derived series, pass the required parameter keys per the signature of the locked dependency, and check NaN, history length and time alignment.
- Keep the original signal timing. When triggered at close, use `Exit` on the closing event. Intrabar protective orders keep their touch semantics. When porting strict or equality-inclusive price thresholds, keep the evaluation order and comparison operator of the original expression, and before a short run check the counterexamples of an exact touch and the adjacent tick. Traceable execution conventions may be added only when the signal-only original needs them, listed as adaptations. Convert hard-coded time lengths from the timeframe in milliseconds. Convert price distances from the original tick/pip against a typical price or volatility scale, and record the assumption.
- Compile fixes touch only the interfaces involved in the error. Check `s.Ins.Symbol`, `Env.TimeStart/TimeStop/TFMSecs`, the `orm/ormo` order types, the `float64` direction constants, the units of `Amount/LegalCost/CostRate` and the `Short` field. If a run reports `series too many`, first verify the mathematical meaning. Expressions that repeatedly fill the current value may use an algebraically equivalent form; only those that depend on real history become per-bar caches.

## Cross-symbol and multi-timeframe

```go
OnDataSubs: func(j *strat.StratJob) []*strat.DataSub {
    return []*strat.DataSub{j.Feeds().Ref("ETH/USDT:USDT", "1h", 60)}
},
OnData: strat.RouteData(strat.DataHandlers{
    Main: func(j *strat.StratJob, _ *strat.DataEvent) {
        ref := j.Feeds().Env("ETH/USDT:USDT", "1h")
        if ref == nil || ref.TimeStop > j.Env.TimeStop ||
            ref.Close.Len() < 60 || j.Env.TimeStop-ref.TimeStop >= 3600000 {
            return
        }
        // Read ref.Close.Get(0) only after the freshness/visibility checks.
    },
}),
```

Reference market subscriptions are read-only and create no job for placing orders. If two legs close at the same time, cover the alignment of both legs with the actual callback order and checks, and do not assume from the current main callback that the auxiliary event has arrived. Register a trading job for every leg that needs to trade. For a custom stream register `orm.SeriesInfo` first, then declare it with `strat.NewDataSub(info)` and get values with `job.Data(sub)`. Keep the custom fields and NULL of `DataSeries.Values`. Filter by the real availability time and do not match published values back to before the event. See `examples/fundingrate`, `examples/openinterest`, `examples/longshort`. Placing orders from an auxiliary callback requires checking `engine.Of(job).ProcessRuntimeOrders()` (package `strat/engine`) and the consumption path of the main event; prefer deciding in one place in the main callback.

## Intraday sessions

`env.TimeStart` / `env.TimeStop` are the bar open and close timestamps. For fixed UTC sessions use `btime`, and decide explicitly whether the day is assigned by open or close. An opening range can only be used after the full range has closed:

```go
orb := kit.OpeningRange(job, 13*60+30, 30)
if orb.Applicable && orb.InPostRange && orb.BarCount == 6 &&
    job.Env.Close.Get(0) > orb.High {
    // 5m example. Also use per-job session state to limit entry to once a day.
}
```

`SessionRange`, `PrevDayOHLC`, `PrevNDaysStats` provide observed windows, avoiding rebuilding daily aggregates that contain future bars. Across DST use `time.LoadLocation` and the local calendar to get the day's start and end. A fixed UTC anchor cannot represent New York wall-clock time across DST. A `kit.NewOpeningRangeTracker` can be built by local date. Open only after the full opening window is covered, and handle holidays, missing bars, overnight, same-bar entry and exit, and end-of-window liquidation explicitly.

## Orders, exits and portfolios

```go
err := job.Enter(strat.Long, strat.Tag("breakout"), strat.StopLoss(stopPrice), strat.Risk(0.005))
// Reduce by tag / OrderID in the corresponding exit callback or the main callback.
exitErr := job.Exit(strat.Tag("fade"), strat.EnterTag("breakout"), strat.Rate(0.5), strat.FilledOnly())
```

Success of `Enter`/`Exit` means the request was queued (orders are placed only in the option style, such as `job.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLoss(p))`; at most one of the size options Amount/Cost/Notional/Risk). Use `OnOrderChange`, actual order snapshots and order tags to identify fills/cancels. Combine with `OnCheckExit` (returns `[]strat.Opt` exit options; nil keeps the order) for custom per-position exits, and update protection with `Orders().SetStopLoss(strat.Long, trig)`. Entry `Stop` and `Limit` can form a stop-limit, `OCO` controls mutually exclusive resting orders in one group, and `TakeProfitLadder` supports tiered take-profit. Keep `Amount`, `Notional`, `Risk` and price distance apart by unit. A stop-loss is not guaranteed to fill at the trigger price. Use `Wallet().Equity()` and `Wallet().Available()` for risk limits. Position objects and matching state are managed by the runtime.

```go
OnBatchJobs: func(jobs []*strat.StratJob) {
    // Confirm both legs exist, the current closes are aligned, and each leg's market and risk inputs are ready.
    // The key is the sid (job.Ins.ID), not the symbol name.
    weights := map[int32]float64{}
    for _, j := range jobs {
        switch j.Ins.Symbol {
        case "BTC/USDT:USDT":
            weights[j.Ins.ID] = 0.25
        case "ETH/USDT:USDT":
            weights[j.Ins.ID] = -0.25
        }
    }
    result := strat.RebalanceBatchWeights(jobs, weights,
        strat.BatchRebalanceOpts{Tag: "hedge", MaxGrossExposure: 0.5, Leverage: 1})
    _ = result // Record the failed leg; reconcile later from actual fill state.
},
```

Positive and negative weights are long and short notional exposure / equity. Reduce or close before increasing; `InverseVolWeights` can generate volatility weights. Portfolio candidates come from the effective config; first check the trading jobs actually registered. When top-level `pairs` takes effect, the strategy-level `pol.Pairs` may be empty. Use short runs with one leg missing, both legs present and zero signals to distinguish synchronization gating errors from no trading condition. Rebalancing and multi-leg fills have no atomicity guarantee. Handle missing legs, partial fills, exposure overrun, limit order cancellation and failure compensation explicitly. For dynamic symbols look at `engine.UpdatePairs` (`strat/engine`); pure backtests should prefer a reproducible PIT universe.

For cross-sectional ranking / factor graphs use `factor/runner.RegisterDefinition`, `RegisterPortfolioBuilder` or `RegisterFactor`. For pairs and baskets see `RegisterPairs`, `RegisterRollingPairs`, `RegisterBasketsParams` (first parameter `runner.Default()`) in `factor/strategies/statarb` and `banstrats/examples/statarb/`. Use PIT data, rolling estimates, synchronized quotes and the appropriate `weights` / `events` execution ledger. For details see Banbot `doc/project/07_factor_engine.md` and `08_entry_opt_web_rpc.md`. First choose the execution path from the original logic, then confirm the corresponding raw reports can support the audit and UPI computation.

For research-side observation entry points see `opt/backtest_signals.go`, `opt/backtest_lifecycle.go` and `doc/project/08_entry_opt_web_rpc.md`. Signal admission and simulated fill are recorded independently and can be associated by order ID. `engine.Of(job).LastBarEndMS()` provides an observation of execution state. Keep using your own job's data and clock inside callbacks; for the time records of the reference environment and decision inputs see the [causality checks](lookahead.md).

## Check the first trade per strategy

- ORB. Split opening range construction, freezing, entry permission and liquidation into session states. Before the open verify that the previous session's frozen range cannot trigger an entry, and the first bar that allows entry must belong to the current session. The trial run checks the first trade's breakout price, trigger time and daily count. When the source rule requires exiting at the next bar's close, verify the close signal, actual admission and fill on the finest candidate timeframe and check for minimum holding rejections. Use a forced exit only on that closed and expired path when truly required, and use the previous bar, still not exitable, as the counterexample. When the timeframe cannot resolve the opening range or liquidation moment, record that timeframe limitation in the experiment plan.
- Moving averages. First confirm whether it is a cross event or a persistent relation. Advance all moving averages and filter indicators with enough warmup, then compare the previous bar with the current closed values. Spot-check the first trade, reversals and reverse exits.
- Multiple signals. List each input's timeframe, unit, whether required, behavior on missing data and visibility time. Update caches with aligned closed data, keeping the original weights and thresholds. Spot-check one passing and one filtered signal, recording each sub-signal's decision.
- Cross-sectional. Score and rank at the same closing moment over the candidate set knowable at the time, and define missing symbols, ties and switching rules. Spot-check the first selection, the legs actually ordered and the gross exposure. Decisions of one batch record the shared input close moment, and per-leg evidence takes millisecond keys from the actual admission feedback. For hold-to-end strategies verify the entries and daily equity in the prefix per the [causality checks](lookahead.md).
- When a second admission occurs on the same close key, associate each admission and fill by order ID in a short run. The engine admission clock may advance by 1 ms. The visibility record keeps the input close time of the original decision and associates signals by each actual admission millisecond, reviewing the price domain at the actual fill time. Keep an independent comparison of the second trade of the same batch.
- Quantity and protective prices. An explicit quantity in the `Amount` option may reach time-series matching unchanged. Before submitting, round down to the step of this run's frozen market snapshot, and validate the minimum quantity, minimum notional and available margin including fee and price buffers. First verify symbol and market fields against the actual structure of the current snapshot. At explicit run time take precision from the frozen market data and avoid relying on the global exchange. Recompute quantity and price tick in the first short run with an actual entry. The short run checks the entry, protective price, partial exit and remainder of actual orders. If proportional position reduction leaves the prefix quantity unstable because of set summation, compute explicit quantities by contract step in a fixed order, then check the target reduction ratio and the remaining position.
- Order metadata. State the field types and units of the `Info` option. If strings are written to preserve price or integer clock precision, read them with the corresponding string access and explicit decoding, and check missing values, conversion errors and non-finite prices. Connect metadata, order ID and effective protective price with a short run, checking that abnormal fields do not become zero-price orders.
- Fixed protective touch prices. First compute take-profit and stop-loss by the original rules, then freeze the rounding direction adapted to the market price tick, recording the theoretical price, submitted price and effective price. Keep paired evidence by order ID, physical matching bar and extreme of an exact-touch fill and one tick short of a touch, checking fill or survival and the corresponding slippage. Floating-point grid tests may further illustrate rounding, but when the actual ledger does not cover the paired condition, mark the evidence gap.
- Timed exits. In the timeframes or parameter sets that allow entries immediately before the cutoff, connect by order ID the actual entry fill, threshold milliseconds, position still held before expiry, expiry request admission and actual exit fill, verifying that the real holding duration at request time is below the engine threshold. If the frozen expiry rule requires bypassing the filter, use `Force()` only for orders that survive to expiry after same-moment fine-timeframe protective matching. When the actual entry clock cannot reach that boundary, give the clock's lower bound. When the actual ledger lacks evidence, report the coverage gap.
- When batch callbacks carry timed exits, confirm the strategy factory binds `OnBatchJobs` (setting it enables main-timeframe batching). In a short run of the final build artifact connect the actual callback effect, expiry request and fill, and check positions taken over by abnormal end-of-window liquidation. After rebinding, revalidate the same-close-key path with and without protection.
- Scaling in and take-profit ladders. Take the market rules needed for sizing from this run's frozen snapshot, and in a short run check the remaining available margin after the first order and the next admission. Each tier's `ExitRate` in `TakeProfits` has the original position as denominator, so to exit fully with two tiers of half each, fill in `0.5` and `0.5`. When the ratio produces non-integer-step quantities, allocate early reductions in whole steps of the frozen quantity step, handle less than one step per the source rules and leave a legal remainder for the last tier. Verify tier by tier the actual fill, remaining position and quantity conservation when the plan exits fully.
- Closing both directions on one symbol. After the last fine-timeframe matching read the orders still alive, and use `Exit` with `OrderID(id)` and the corresponding `OnSide(side)` for each order. Short runs verify separately that both long and short survive and that one leg was already closed by old protection, aligning exit requests and fills by ID.
- Updating protection on a coarse timeframe. The short run first [checks the same-moment matching order](lookahead.md#same-moment-protective-orders), and uses `verify_fills.py RUN_DIR --primary PROBE_ID --fill-tf 1m` to spot-check the physical 1m price domain at the actual fill time. If only coarse-timeframe matching supports the fill, check fine-granularity coverage, enable the applicable `refine_tf: 1m` and rerun the probe with the same frozen inputs, keeping the before and after fill comparison.
- When protection is first activated or tightened, add to the short run one case whose close has already crossed the new price. Handle it by the order type and semantics of the frozen source: if the close exit condition is already met, submit a market exit from the current closing event. When a fixed limit price must be kept, verify the original frozen price, resting order acceptance and the first fillable event after resting. Protection visibility follows the actual effective time. When the source rule computes the protection distance from the real entry price, associate each entry fill with the effective protective price.
- Resting order expiry. Check the timeout path in a short run by actual order type. Pure stop entries in time-series replay need separate verification of `StopBars`. If automatic expiry does not take effect, cancel the unfilled orders by the source clock after the bar's matching, then refresh per the rules. Keep evidence aligned by order ID of admission, expiry cancellation, a same-bar filled comparison and no later fills.
- Protection state. `Orders().List` returns an observation snapshot. Update protection through the order interface the runtime supports, or in callbacks where the engine provides the real order. The short run compares the effective price after the change, and after staged exits it must still be possible to associate the original entry and its frozen risk scale.
