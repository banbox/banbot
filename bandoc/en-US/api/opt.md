---
title: "opt package"
---

`opt` provides time-series backtesting, hyperparameter/rolling optimization, and report tools. Unified entry separately assembles factor/mixed `backtest`; these time-series optimization APIs do not search factor parameters. See [backtesting](../guide/backtest.md), [optimization](../guide/hyperopt.md), and [rolling backtests](../guide/roll_btopt.md) for CLI use.

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

## Backtest instances

```go
func NewBackTest(
    deps *biz.RuntimeDeps, opts BacktestOptions,
) (*BackTest, *errs.Error)

func NewBackTestLite(
    deps *biz.RuntimeDeps, mode BacktestMode, onBar data.FnDataSeries,
    getEnd data.FnGetInt64, pBar *cliui.StagedPrg,
) (*BackTestLite, *errs.Error)
```

`BacktestOptions{Mode, OutDir, Logger}`: `Mode` is `ModeFull` (a reported run; output goes to `OutDir`, empty allocates one under the data directory) or `ModeTrial` (hyper-optimization trial/research: no progress bars, dumps or scheduler; the result is read from `BTResult`). Supply complete dependencies from the same Runtime; missing required state fails. `BackTest` exposes `Init()`, `RunContext(context.Context)`, `FeedDataSeries(*orm.DataSeries)` and `SetAfterBacktest(callback func(*BackTest))`; the lightweight `FeedDataSeries` returns bool. Private historical-provider and progress fields are not constructor inputs.

Each runner binds its own clock, orders, wallet, and data. One backtest can cover several markets: instruments are identified by sid and read through the data venue of their own market. `orm.DataSeries.Values map[string]any` carries extension fields and type/NULL semantics; do not narrow input to a fixed OHLCV structure.

## Optimization and factories

```go
type BacktestFactory func(
    snapshot *config.Spec, opts BacktestOptions,
) (*BackTest, func(), *errs.Error)

func RunOptimize(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
func RunBTOverOpt(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
func RunRollBTPicker(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
func CollectOptLog(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
func RunSimBT(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
```

These entries require a Snapshot and isolated factory: `NewTrialRunner(factory, parallel)` builds one isolated runtime per run through the factory, `NewSharedTrialRunner(open BaseOpener, TrialRunnerOptions)` forks every run from one base runtime; `TrialRunner.Backtest(snapshot, opts)` returns the backtest, the cleanup and an error. Each factory call creates a Runtime and returns cleanup; release resources after completion and on failure. Derived Snapshots copy intervals, pairs, and policies. Trials must not share mutable account/wallet state.

`RunOptimize` writes an `OutPath` log file and prints selected policy YAML. `RunBTOverOpt` carries balances and accumulates reports across windows. `RunRollBTPicker` writes per-window scores and ranks. `RunSimBT` extracts the traded instruments of each window from a log and replays the windows one by one. `CollectOptLog` sorts and rewrites a single file or recursively collects `.log` files from a directory; see the [optimization guide](../guide/hyperopt.md) for output boundaries.

`OptInfo` holds `Params`, `Score`, direction, trial ID, and `BTResult`; `OptGroup` associates source policy, timeframe, and symbol. `DescGroups(items)` separates nonnegative and negative scores. `AvgGoodDesc(items, startRate, endRate)` averages parameters over a selected rank interval, falling back to negative scores if no nonnegative candidates exist. These are not raw-profit quantiles.

## Reports and result fields

`NewBTResult() *BTResult` creates a result. `NewReportDeps(deps *biz.RuntimeDeps) *ReportDeps` binds the task's configuration, orders, wallet, clock, storage and markets (`Markets`: an instrument is read through the data venue of its market); installing globals is not a substitute.

| Go field / JSON field | Meaning |
| --- | --- |
| `TotProfit` / `totProfit`, `TotProfitPct` / `totProfitPct` | Total profit amount and percentage |
| `WinRatePct` / `winRatePct` | Trade win percentage, not a 0–1 fraction |
| `MaxDrawDownPct` / `maxDrawDownPct` | Maximum drawdown percentage over the full equity path |
| `ShowDrawDownPct` / `showDrawDownPct` | Chart-sampled drawdown, which may differ |
| `SharpeRatio`, `SortinoRatio` | Risk-adjusted return ratios |
| `AnnualDays` / `annualDays` | Annualisation factor of Sharpe/Sortino (daily observations per year), computed by `metrics.AnnualFactor(endMS, cals...)` (`opt/metrics`) from the calendars of the traded instruments: 365 for round-the-clock markets, the trading days per year otherwise |
| `UlcerIndex`, `UlcerPerformanceIndex` | Pointer metrics; may be null when undefined |
| `DailyEquity` / `dailyEquity` | `[UTC day-end milliseconds, equity]`, daily without decimation |
| `DailyReturns` / `dailyReturns` | `[UTC day-end milliseconds, return]` between consecutive closes on the observation days (the dates `annualDays` counts); `metrics.MeasuresByReturns(returns, annualDays) (metrics.ReturnMeasures, error)` (`opt/metrics`) computes `Sharpe`, `Sortino` and `AnnualReturn` with the given annualisation factor |
| `AnnualReturnPct` / `annualReturnPct`, `AnnualReturnDays`, `AnnualReturnMethod`, `AnnualReturnReason` | The annualised return (percent, a pointer, null with a reason when there is no reliable number), the observation days used, the definition name `cagr_observation_days`, the reason it is empty; computed by `metrics.AnnualReturnOf(returns, annualDays) metrics.AnnualReturn` (fields `Rate`, `Days`, `AnnualDays`, `Method`, `Reason`, method `Pct()`), convention in [Backtest reports](../guide/reports.md#sampling) |
| `FeeBreakdown` / `feeBreakdown` | Fees by `commission/tax/transfer/exchange/other/unitemised` in the base currency with per-trading-day `daily[]`; they add up to `totFee` |
| `StrategyEquity` / `strategyEquity` | `*metrics.StrategyEquity` (`opt/metrics`): the cumulative contribution of every strategy and market on the `dailyEquity` day grid and the `unattributed` remainder, `equity = initial + sum(series) + unattributed`; absent from old files. Shape: see the [reports guide](../guide/reports.md#strategy_equity). A live or paper account is read with `trader.ReadStrategyEquity(ctx, conn, taskID, trader.StrategyEquityArgs) (*metrics.StrategyEquity, *errs.Error)` (`biz/trader`; the pure function is `BuildStrategyEquity`) |
| `GapExits`, `DelistExits` | Data-gap/delisting forced-exit counts |
| `GapExitPnlShare`, `DelistExitPnlShare` | Absolute profit sum for those exits divided by all orders' absolute profit sum |
| `FXUnavailable` / `fxUnavailable` | Settlement currencies without an FX rate to the base currency; their orders are excluded from the money totals (`TotProfit`, `TotFee`, `TotCost`), so a non-empty list marks the report as incomplete |
| `RejectCounts` / `rejectCounts` | Refused entries/exits counted by reason code; the keys come from the closed list `rule.RejectCodes() []rule.RejectCode` (`market/rule`; `RejectCode{Code, Layer}` with `Layer` one of `rule`/`sizing`/`ledger`/`roll`), of which `strat.Reject*`, `ledger.Reject*` and the roll codes are aliases; the reason table is in the [reports guide](../guide/reports.md) |
| `FundShortage` / `fundShortage` | Failed margin top-ups and rejected/reduced entries; omitted when there were none |
| `Liquidated` and related fields | Optional liquidation/bankruptcy evidence; see [backtesting](../guide/backtest.md) |

`PlotData` includes `Labels`, `OdNum`, `JobNum`, `Real`, `Available`, `Profit`, `UnrealizedPOL`, `WithDraw`, and `More`. `RowPart` (`opt/report`) holds grouped order counts, profit, cost, risk metrics and the group's `FXUnavailable`. `Orders` is `[]*ormo.InOutOrder` and is not serialized to JSON.

`BTResult.Score()` uses total profit percentage and displayed drawdown; optimization `loss` is its negative. Ordinary backtests return an error and nonzero command exit if `detail.json` cannot be written. Missing output is not success. Liquidation ends normally with a result, so exit code alone does not establish profitability.

## Tool boundaries

Use CLI `tool cmp-orders` or `CompareExgBTOrders(options CompareOrdersOptions, deps CompareOrdersDeps) error`; in `CompareOrdersDeps{Runtime, Identity *orm.Instrument, Logger}` the entry resolves `Identity` from the sid read by `ReadBacktestOrderSID(path)`. Report and tool functions exist only in the form taking `biz.RuntimeDeps`: `BuildBtResult(args, deps)`, `CalcPairStats(pairOrders, startMS, endMS, tf, deps)` (`pairOrders` is `map[int32][]*ormo.InOutOrder`, grouped by sid), `CalcGroupEndProfits(odList, genKey, xNum, deps)`, `DumpEnterTagCumProfits(path, odList, xNum, deps)`, `DumpOrdersCSV(orders, outPath, deps)` and `BtFactors(options BtFactorsOptions, deps)`; pair pickers are registered with `RegisterPairPicker(name, picker)`. `RegisterFactor(name string, factor FactorFunc)` / `GetFactor` / `SnapshotFactors` manage rolling-selection functions for `tool bt-factor`, separate from the native factor runner.

Factor `events.jsonl`, `resolved.json`, `run.json`, and account audit artifacts are distinct from time-series `orders.gob`; its presence or absence cannot establish factor-task success. See [factor API](./factor.md) and [Runtime API](./runtime.md).
