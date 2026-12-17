---
title: "Go API reference"
---

Start with [strat](strat.md) to write strategies, [orm](orm.md) and [data](data.md) to add data, and [factor](factor.md) for portfolios and statistical pairs. Ordinary users configure YAML and CLI commands without assembling Runtimes themselves.

## Find an API by purpose

| Package | Purpose |
| --- | --- |
| [strat](strat.md) | Strategies, StratJob, data callbacks and order intents |
| [orm](orm.md) | DataSeries, arbitrary fields, instrument master (Instrument/Catalog), storage, order model and the read-only model (readmodel) |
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

## Stable import set {#stable}

Only the stable import set carries a compatibility promise: a strategy project should import nothing but the packages and symbols in it. It is defined in `internal/sdkset` and its surface is pinned by `internal/archtest`; `banbot tool sdk-imports --json` prints the machine-readable list ([format](../guide/cli_json.md#bot-tool-sdk-imports-json)), and [Custom strategies](../guide/strat_custom.md#sdk_imports) describes what each package admits and what a host must check.

| Import path | Mode | Notes |
| --- | --- | --- |
| `github.com/banbox/banbot/strat` | symbols | [strat](strat.md); all but the engine assembly entry points (`internal/sdkset.EngineOnly`) |
| `github.com/banbox/banbot/strat/kit` | package | [strat](strat.md) |
| `github.com/banbox/banbot/config` | symbols | `RunPolicyConfig` only, see [config](config.md#params) |
| `github.com/banbox/banbot/core` | symbols | `PNorm`, `PNormF`, `PUniform`, `Param`, the constants `OdDirt*`, `OrderType*`, `AmtDust`, the functions `IsLimitOrder`, `SplitSymbol`, see [core](core.md) |
| `github.com/banbox/banbot/orm`, `orm/ormo`, `orm/fin`, `orm/catalog` | symbols | The data model, see [orm](orm.md) |
| `github.com/banbox/banbot/factor/core`, `factor/stat`, `factor/strategies/statarb` | package | [factor](factor.md) |
| `github.com/banbox/banbot/factor/runner`, `factor/research`, `factor/portfolio` | symbols | [factor](factor.md) |
| `github.com/banbox/banbot/market/calendar` | symbols | Session and calendar helpers, see [utils](utils.md) |
| `github.com/banbox/banbot/cli` | symbols | `RunCmd` only, see [entry](entry.md) |
| `github.com/banbox/banta`, `github.com/banbox/banta/tav` | module | Indicator library |
| `gonum.org/v1/gonum/floats`, `gonum.org/v1/gonum/floats/scalar`, `gonum.org/v1/gonum/mat`, `gonum.org/v1/gonum/mathext`, `gonum.org/v1/gonum/stat`, `gonum.org/v1/gonum/stat/distuv` | module | Numeric computation; other gonum packages are not in the set |
| `gonum.org/v1/gonum/optimize` | symbols | The optimizers with their types and constants; `Printer` and `NewPrinter` are not in it |
| `github.com/banbox/banexg`, `github.com/banbox/banexg/errs`, `github.com/banbox/banexg/log`, `go.uber.org/zap` | symbols | Market-data and order vocabulary, `*errs.Error`, the logger and its fields |

Modes: `package` means every exported name of the package is stable; `symbols` means only the listed top-level names and their methods are; `module` is a package of another module whose version is pinned by `go.mod`.

The other pages (`biz`, `data`, `runtime`, `opt`, `live`, `web`, `strat/engine`, the storage and catalog sub-packages of `orm`, ...) and the symbols of the packages above that are not on the list describe the API of the engine and of embedding hosts, without a compatibility promise. Entry points hosts commonly use:

| Entry point | Page |
| --- | --- |
| `orm/readmodel`: read-only catalog, bar, coverage and reference-data reads without a Runtime | [orm](orm.md#readmodel) |
| `config.EnvPolicy` with the parse functions, `config.RedactConfigText` | [config](config.md#embedding) |
| `Compile` and `Diagnose` of `factor/expr` | [factor](factor.md#register) |
| `MeasuresByReturns` of `opt/metrics` | [opt](opt.md) |
| `RejectCodes()` of `market/rule` | [strat](strat.md#facts) |

## Embedding and compatibility APIs

Each backtest, live or optimization task has its own `runtime.Runtime` with a configuration snapshot, clock, a set of markets (`markets` in the configuration) with their instruments, strategies, orders, wallets, subscriptions and notifications. When embedding several tasks, pass dependencies through constructors, receivers or the `BizDeps()`/`DataDeps()` dependencies a Runtime builds (they share one `rtenv.Env`). Use `context.Context` for cancellation and deadlines.

Task state (markets, symbols, prices, orders, strategies, configuration snapshot, clock) is reachable only through explicitly passed Runtime dependencies; no package-level function finds a “current task.” The package level keeps process-wide items only: read-only constant tables and the registries (strategies, factor definitions, ...); there is no package-level configuration, default storage, run mode or simulated clock. Use the `StratJob` and strategy-bound dependencies inside callbacks. Release borrowed storage, venue sessions and shared accounts according to their owner's lifecycle.

`execution` manages shared accounts, logical ownership, budgets, net execution and recovery. See [Live trading](../guide/live_trading.md) and [Factor guide](../guide/factor.md) for user operations. Do not bypass account execution by calling exchange write APIs directly.

Signatures follow the Banbot version referenced by your strategy project. Rebuild after upgrading; for mismatches, check the dependency version and the corresponding API page.
