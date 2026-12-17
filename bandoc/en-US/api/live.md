---
title: "live Package"
---

The shell of a live robot lives in the `runtime` package (`runtime/live_*.go`, `runtime/script_signal.go`); there is no separate `live` import path, and the names below such as `LiveShell` belong to `runtime`. It provides the Dashboard API, maintenance cron jobs and script signals; account checks are in `entry/preflight` and the close-order tool in `biz/control`. Order semantics belong to execution and the biz order managers, HTTP request/response handling to web/live and cross-sectional drivers to factor/runner.

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

## CLI entry and execution ownership

`trade` accepts only `env: prod` and `dry_run` and requires explicit execution declarations (durable ledger, sender lease, positive risk limits and so on); any other environment, including `test`, is rejected at startup. An omitted `live_provider`, `banexg` or `hub` selects Hub: `hub` (alias `spider`) starts public data and a private Unix socket. Robots register accounts and consume committed projections without owning private account streams or sender authority. A missing Hub fails without local fallback; `dry_run` can only run as Hub paper execution.

One task can trade several markets. An account registers its declared instruments one by one: spot and cash instruments (crypto spot, stocks, ETFs, bonds), linear/inverse perpetuals and dated contracts can be registered; options, physically delivered contracts and instruments that settle in a currency other than the account's settlement currency are refused per instrument with a warning and do not stop the account from starting. The account settles in the currency its instruments share, otherwise in `base_currency`; its initial capital is `wallet_amounts.<currency>` and must be positive. A funding policy is required only when the account holds perpetuals: production uses `required-stream`, `dry_run` uses `explicit-zero`. Leverage can only be declared on the account and is applied by the Hub account owner; `fatal_stop` is measured by the account owner as an equity drawdown and pauses entries. Factor-containing `trade --dry-run` separately replays historical events; pure time-series does not accept that flag.

Hub account lifetime is independent of robots. Robot Stop/Join closes its own borrow and callbacks; Hub continues committed pending orders/protection. After restart Hub restores credential-free identities and awaits registration authentication, with local protection inactive in the meantime. See [Shared accounts](../guide/execution.md) for operation and failure boundaries.

## LiveShell

`runtime.NewShell(deps *biz.RuntimeDeps) (*LiveShell, *errs.Error)` is the only constructor; `deps.Callbacks` must also implement the same task's `runtime.RuntimeLifecycle` (`Context()`, `OnClose(func())`, `OnCloseWait(func())`), and missing dependencies return an error. `LiveShell` embeds `biz/trader.Trader` and itself places no orders and drives no data provider. `runtime.ShellStartupFunc` (`func(context.Context, *LiveShell) error`) is invoked by entry once the trader exists and before data is fed; pass it through `entry.RunTradeWith(opts RunOptions, startup)`.

| API | Purpose |
| --- | --- |
| `(*LiveShell).StartWebAPI(start WebAPIStarter) *errs.Error` | Start the Dashboard API through the entry-supplied `WebAPIStarter` (`func(ShellLifecycle, *biz.RuntimeDeps) (SeriesPublisher, *errs.Error)`; `runtime` does not import `web`); does nothing when `start` is nil or `api_server` is disabled |
| `(*LiveShell).PublishSeries(msg *spider.SeriesMsg)` (`spider` is `data/spider`) | Push one live row to Dashboard subscribers |
| `(*LiveShell).SetDashboardLifecycle(account, journal, owner)` | Bind the read-only account timeline before `StartWebAPI` |
| `runtime.StartExecutionRobotCrons(trader *LiveShell, dp *data/live.LiveProvider, opts ExecutionRobotCronOptions) *errs.Error` | Register the maintenance jobs and start the task's scheduler |
| `preflight.VerifyLiveAccounts(deps *biz.RuntimeDeps) error` | Startup account checks; failures are returned as an error |
| `preflight.CheckAccount(exchange, account, expected, settleCoins, marginAware) AccountCheckReport` | Check one account on one venue session |
| `control.CloseOrders(deps, TradeCloseRequest) (*TradeCloseResult, *errs.Error)` | Close orders by account, instrument and strategy; `TradeCloseResult{Closed, Failed}` |
| `runtime.StartScriptSignal(trader *LiveShell, opts ScriptSignalOptions) (*ScriptSignal, *errs.Error)` | Start the script signal runner; it stops with the trader |

Trader uses Runtime.Accounts and its lock without mutating Config Snapshot.

## Startup and current records

entry creates Process/Runtime, binds the trader and starts notifications, instance Web API, providers and jobs. The account owner (Hub by default) owns account recovery, private reports and reconciliation. In the account checks, withdrawal permission or unrestricted IP access only produces warnings; the checks do not replace reconciliation. Warmup and current data run on the task's own clock/state.

`StartExecutionRobotCrons` registers only jobs that need public market data and the task's own strategy state: hourly K-line repair, market reload, the K-line delay monitor, the receive summary, the strategy output dump and, when the task has an order state, the live equity curve recorder. `ExecutionRobotCronOptions.HourOnlySymbols` (`func() map[int32]*orm.Instrument`) returns the instruments whose finest subscription is 1h or coarser; `Received *marketstate.PairCopiedState` is the feed progress the delay monitor reads, and nil disables the delay monitor. The scheduler belongs to the Runtime and stops with `Runtime.Close`; a registration failure is auxiliary: callers log it and keep trading. Cron jobs never read another task's state.

## Shutdown contract

`runtime.RuntimeLifecycle` exposes Context, OnClose and OnCloseWait. Cancellation closes batch/provider/socket admission and waits for accepted callbacks/network listeners. The entry then closes/joins Runtime and releases shared dependencies. Custom goroutines need real stop/join registration; Runtime does not automatically own all external work.

## Factors and mixed strategies

Factors use runner.NewLive, Observe/Flush/FlushAt and subscription generations with a caller-provided clock. Mixed strategies can share an account while preserving budgets, targets and TS projections. Real execution requires verified transport, funding evidence and startup reconciliation. Missing capabilities fail without paper fallback.

See [runtime](runtime.md), [biz](biz.md), [Web API](web.md) and the [factor guide](../guide/factor.md).