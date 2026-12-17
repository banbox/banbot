---
title: "runtime Package"
---

runtime assembles task state and resource borrowing. Context carries cancellation, deadlines and I/O lifecycles; concrete state travels through fields, receivers and RuntimeDeps, not Context.Value service lookup.

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

## Process and Runtime ownership

Process owns account registries/shared services, construction/shutdown coordination, scheduler claims and storage-identity SID allocators/registries. One Process can create several Runtimes; an account owner controls physical send authority. This does not authorize arbitrary concurrent sharing of mutable external services.

Runtime embeds one read-only `*rtenv.Env` built at construction (Core, Clock, the read-only Config Snapshot, Symbols, Storage, Markets) and owns Market, Batch, Strategies, Orders, Trading, Catalog, Notifications and optional FactorState. Accounts is a `*rtenv.AccountBook`: account configurations are read-only and the percentage-sized stake amounts (stake_pct) are guarded by the book's own lock. Storage and Markets (the venue sessions) are dependencies, not ownership claims.

## Construction and typed dependencies

- NewProcess() *Process constructs the coordination owner.
- (*Process).NewRuntime(opts Options) (*Runtime, error) creates a task and releases newly acquired resources/claims on construction failure.
- Runtime.BizDeps() returns *biz.RuntimeDeps; Runtime.DataDeps() returns *data.RuntimeDeps; both embed the same `*rtenv.Env` and neither is projected from the other. Use dependencies from the same task for traders, providers and wallets. goods.FilterContext is a separate explicit structure; BizDeps cannot be passed directly to a filter.
- Factor installation uses runner.CloneConfig: configuration containers are copied while Plan/ComputationGroup and callbacks remain borrowed.

`Options.Markets *market.Markets` holds the task's markets (created from root `markets` by `market.NewMarkets`, or wrapping existing venue sessions with `market.MarketsOf(exchanges...)`; nil = a venue-free task) and `Runtime.Markets` keeps them. Venue sessions are created by the caller, may be shared between the markets that use them and stay owned by the caller. `Runtime.SyncMarkets(ctx) ([]*catalog.MarketSyncReport, *errs.Error)` syncs the instrument master of every market and resolves the instrument names in the configuration; `Runtime.MarketOf(ins) *market.MarketCtx` returns the market an instrument belongs to. `Runtime` also provides `Context()`, `Done() <-chan struct{}` and `Scheduler() sched.Scheduler` (equivalent to `Runtime.Cron`). `(*Process).BorrowAccount(key ledger.AccountKey, opts account.SharedExecutionOptions)` borrows a shared account; releasing the borrower does not close the physical account.

`(*Runtime).Fork(ForkOptions{Config, StartAt, Logger, AdmissionPairs, Context}) (*Runtime, error)` derives an independent Runtime for a backtest or data run with a different configuration: venue sessions and markets, storage, the SID allocator and the already-synced instrument catalog are shared with the base Runtime (the fork never closes them), while core state, clock, config snapshot, price/strategy/order state, wallets and ledger, scheduler and data sources are built fresh. Only plain Runtimes without a local account owner, Hub bridge or fenced sender can be forked; the caller owns the fork's `Shutdown`, and the base Runtime must outlive its forks.

Embedding should reuse normal entry assembly. Manual construction needs consistent configuration, clock, symbols, storage, markets, callback owner and accounts; missing fields must not fall back to package globals.

## Embedded lifecycle example

The host supplies consistent configuration, storage and markets in opts. This function demonstrates ownership and shutdown; it does not load strategies or start a trader automatically. Do not call Join from the task’s own shutdown callback.

```go
package embedding

import botruntime "github.com/banbox/banbot/runtime"

func RunTask(opts botruntime.Options, run func(*botruntime.Runtime) error) error {
    process := botruntime.NewProcess()
    defer process.Close()
    task, err := process.NewRuntime(opts)
    if err != nil { return err }
    defer func() { task.Close(); task.Join() }()
    return run(task)
}
```

## Stop, Close and Join

`Stop` closes admission and propagates cancellation only; it does not fully release resources. `(*Process).Stop()` does this for all its Runtimes, `ProcessSet.Stop()` for all active Processes of the set (the process root `entry.Root` hands one set to every Process it creates through `WithProcessSet`; `NewProcess` defaults to a private set), and `StopAndWait()` additionally waits for their cleanup (for process exit); `WithKillSwitch` lets the Processes of one root share its kill switch. There is no package-level Process registry. The resource owner requests shutdown with `Close`, then waits with `Join`. `Join` is a no-op until `Close` is requested. Calling `Close` inside a callback completes shutdown asynchronously; an external owner must call `Join` to avoid waiting on that callback itself. `Close` coordinates stop, registered work, reset and borrow release. `OnClose` registers stop work and `OnCloseWait` registers join work. Application goroutines are included only through callback/lifecycle registration. Web/RPC servers have their own Stop/Join contracts, distinct from Runtime shutdown.

Process.Close waits for tasks/construction and releases shared accounts/registries; the entry then closes its own Storage and venue sessions (`Markets.Close()`). Borrowed schedulers are not stopped. Owned schedulers have one ownership claim. Releasing one account borrower must preserve other strategies' physical-account service.

## Dependency boundary and validation

Task state is reachable only through explicitly passed dependencies: `entry` builds a `runtime.Runtime` and projects it into `biz.RuntimeDeps` / `data.RuntimeDeps` / `goods.FilterContext`. Markets are `deps.Markets` (an instrument's market is `deps.Symbols.MarketOf(ins)`, with its data venue `DataExchange()` and trading venue `TradeExchange()`; an account's venue is `deps.Markets.AccountExchange(account)`), market identities are `deps.Core.MarketRefs()`, symbols are `deps.Symbols`, prices are `deps.Market.Prices`, orders are `deps.Orders`, strategies are `deps.Strategies`, configuration is the `deps.Config` snapshot and the clock is `deps.Clock`; a missing dependency yields an error or a neutral value, never a fallback to process-level state. `Inspect` in `runtime/plan` uses local state.

What stays process-level: core `Ctx` and the version constants (the run mode lives on `core.State` only and there is no package-level simulated clock), the config data directory and language message table, the static registration tables for strategies, data sources and pair pickers, and the kill switch.

See [entry](entry.md), [biz](biz.md), [marketstate](marketstate.md), [notify/channel](rpc.md), [web](web.md) and [factor](factor.md). Local/default/race tests do not certify real database/venue sessions.
