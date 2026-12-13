# Go API reference

Start with [strat](strat.md) to write strategies, [orm](orm.md) and [data](data.md) to add data, and [factor](factor.md) for portfolios and statistical pairs. Ordinary users configure YAML and CLI commands without assembling Runtimes themselves.

## Find an API by purpose

| Package | Purpose |
| --- | --- |
| [strat](strat.md) | Strategies, StratJob, data callbacks and order intents |
| [orm](orm.md) | DataSeries, arbitrary fields, instrument master (Instrument/Catalog), storage and order models |
| [data](data.md) | Sources, subscriptions, historical replay and live data |
| [factor](factor.md) | Factor graphs, expressions, portfolios, research and runners |
| [biz](biz.md) | Order managers, wallets and trading events |
| [goods](goods.md) | Symbol filters and refresh |
| [exg](exg.md) | exg/market (Markets/MarketCtx/Venue), exg/venue (banexg capability access), exg/calendarsync, exg/rulemap |
| [btime](btime.md) | Simulation/live clocks and time conversion |
| [config](config.md) | YAML, Spec, snapshots and path resolution |
| [runtime](runtime.md) | Process/Runtime lifecycle and dependency injection |
| [core](core.md) | Run state, constants and parameter types |
| [marketstate](marketstate.md) | Sid-keyed market prices, crawler progress and schedulers |
| [opt](opt.md) | Backtesting, optimization, rolling replay and reports |
| [live](live.md) | Live shell (`runtime.LiveShell`), maintenance cron jobs and remote-control boundaries |
| [notify/channel](rpc.md) | Task notification sessions, channels and templates |
| [web](web.md) | Development server, live monitoring and authentication |
| [entry](entry.md) | Command extensions, engine routing and resource setup |
| [utils](utils.md) | Packages split out of the former `utils`: fsx, stats, textx, colls, sysx, cliui, banio, sched, notify, calendar |

## Embedding and compatibility APIs

Each backtest, live or optimization task has its own `runtime.Runtime` with a configuration snapshot, clock, a set of markets (`markets` in the configuration) with their instruments, strategies, orders, wallets, subscriptions and notifications. When embedding several tasks, pass dependencies through constructors, receivers or the `BizDeps()`/`DataDeps()` dependencies a Runtime builds (they share one `rtenv.Env`). Use `context.Context` for cancellation and deadlines.

Task state (markets, symbols, prices, orders, strategies, configuration snapshot, clock) is reachable only through explicitly passed Runtime dependencies; no package-level function finds a “current task.” The package level keeps process-wide items only, such as config package variables, the orm default storage used without a Runtime and the registries (there is no package-level run mode or simulated clock). Use the `StratJob` and strategy-bound dependencies inside callbacks. Release borrowed storage, venue sessions and shared accounts according to their owner's lifecycle.

`execution` manages shared accounts, logical ownership, budgets, net execution and recovery. See [Live trading](../guide/live_trading.md) and [Factor guide](../guide/factor.md) for user operations. Do not bypass account execution by calling exchange write APIs directly.

Signatures follow the Banbot version referenced by your strategy project. Rebuild after upgrading; for mismatches, check the dependency version and the corresponding API page.
