---
title: "Custom Strategy"
---

You can quickly get familiar with and use our [sample strategy project](https://github.com/banbox/banstrats). Of course, you may have your own trading strategy to test. This page helps you understand how to implement a custom strategy.

## Overview
To start a new strategy, there are only two steps.

First, implement a strategy function of `func Demo1(pol *config.RunPolicyConfig) *strat.TradeStrat`.

Second, you only need to register this strategy in the current go package's `init` function.

Let's see how to implement our custom logic in the strategy function.

:::tip[Develop with your AI client]
Claude Code, Codex, Cursor and other AI clients can write and test strategies against your own project. In the strategy project, run `./bot mcp install --client claude-code --datadir /path/to/research-data --skills --apply` (`--client codex` for Codex): it connects the client to banbot's research tools over MCP and installs the workflow skills that ship with banbot. The `get_strategy_research_guide` tool gives the client the research steps. See [MCP server](../advanced/mcp.md).

Alternatively, use our [online AI assistant](https://www.banbot.site/en-US/backtest/new){target="_self"}.

AI can still make mistakes. Check and understand the strategy code it writes; otherwise the backtests and live trading that follow are meaningless.
:::

:::tip[Statistical arbitrage and cross-sectional strategies]
Time-series strategies can also reuse engine-independent primitives: `NewRollingSpread`/`NewBandTrader` in `github.com/banbox/banbot/factor/stat` (pair-spread z-score with entry/exit/stop hysteresis). For the shortest path to cross-sectional and pairs strategies, see [Multi-factor strategies](./factor.md).
:::

## Stable import set {#sdk_imports}

A strategy project should depend on these packages only. Their exported names are pinned by `TestSDKImportSetSurface` in `internal/archtest` (snapshot `internal/sdkset/sdk_import_set.txt`): a change has to be deliberate and must update [Strategy API migration](./strat_api_migration.md).

To sync an allowlist automatically, read the machine-readable export instead of copying this table: `banbot tool sdk-imports --json` prints `{"version":1,"data":{"schema_version":1,"module":"github.com/banbox/banbot","packages":[...]}}` (`--json` is the standard envelope; without it the command prints one line per package). Each package has `import_path` and `mode`: `package` (the whole exported surface is stable; `symbols` lists it as `{kind, name}`, kind is `func`, `type`, `const`, `var` or `method` with `Type.Method` names), `symbols` (only the top-level `names` and the methods of listed types are stable, e.g. `factor/portfolio`: `PortfolioSpec`, `TargetPortfolio`, ...; `symbols` lists them), or `module` (another module pinned by `go.mod`). The data-model packages (`orm`, `orm/ormo`, `orm/fin`, `orm/catalog`) are `symbols` packages as well: they list the types, constants and few functions strategies use; the storage, catalog and session types are not in them. The export comes from the same definitions the guard enforces, so it cannot drift; `schema_version` changes only when the shape changes.

| Package | Use |
| --- | --- |
| `github.com/banbox/banbot/strat` | Time-series strategies: `TradeStrat`, `Spec`, `Handlers`, `StratJob`, `DataEvent`, order options, `AddStratGroup`, batch target-weight rebalancing `RebalanceBatchWeights` / `InverseVolWeights` |
| `github.com/banbox/banbot/strat/kit` | Job and session helpers of time-series strategies |
| `github.com/banbox/banbot/config` | `RunPolicyConfig` only (the argument of a strategy function) |
| `github.com/banbox/banbot/core` | Symbol-limited: the hyperparameter distributions `PNorm`, `PNormF`, `PUniform` (third argument of `pol.Def/DefInt`) and their type `Param`; the order vocabulary constants `OdDirtShort/OdDirtBoth/OdDirtLong` (int directions such as `ExitReq.Dirt`, the same values as `strat.Short/Both/Long`), `OrderTypeEmpty/Market/Limit/LimitMaker` (the argument of `strat.OrderType(t)`) with `IsLimitOrder`, and `AmtDust`; the pure function `SplitSymbol`. The process state and the other names of `core` are not in it |
| `github.com/banbox/banbot/market/calendar` | Session and calendar helpers: `NamedSession`, `InUTCWindow`, `IsNearSessionEnd`, ... and `Calendar` (the return type of `s.Facts().Cal()`) |
| `github.com/banbox/banbot/cli` | `RunCmd` only (the `main.go` entry) |
| `github.com/banbox/banbot/factor/core` | Factor graph and session (alias `fcore`) |
| `github.com/banbox/banbot/factor/runner` | Factor definition and run API (symbol-limited): `Default()`, `Registry`, `Params`, `Config`, `Run`/`RunMany`, `WriteRunArtifact`, the registration functions and result types; the live assembly (`NewLive`, paper and account sinks, `NewOrmFin`/`NewStorageFin`, `LoadStorageMembership`) is not part of it. `Config.Files` is set by the host only; the file paths of `Run`/`RunMany`/`WriteRunArtifact` are confined to the data directory |
| `github.com/banbox/banbot/factor/stat` | Engine-independent statistics: spreads, hysteresis bands |
| `github.com/banbox/banbot/factor/research` | `ComboSpec` and `Equal` (the return value of a custom factor definition) and `PortfolioDefinition` (the input of a custom portfolio builder, `runner.PortfolioBuilder`); the rest of the research pipeline is not in it |
| `github.com/banbox/banbot/factor/portfolio` | Only the contract of a custom portfolio builder: `PortfolioSpec`, `FrozenBudget`, `PortfolioMode` (`Full`/`Patch`), `Diagnostic`, `TargetPortfolio`, `NewTargetPortfolio`; the portfolio policy engine (`PortfolioPolicy`, allocators, stops, `SelectPortfolio`, ...) is not in it |
| `github.com/banbox/banbot/factor/strategies/statarb` | Registration of pairs, baskets and residual stat-arb (alias `fstatarb`); pass `runner.Default()` first |
| `github.com/banbox/banta`, `github.com/banbox/banta/tav` | Indicator library (a separate module, pinned by `go.mod`) |
| `gonum.org/v1/gonum/floats`, `gonum.org/v1/gonum/floats/scalar`, `gonum.org/v1/gonum/mat`, `gonum.org/v1/gonum/mathext`, `gonum.org/v1/gonum/stat`, `gonum.org/v1/gonum/stat/distuv` | These pure-computation packages of the numeric library gonum (`module` mode, pinned by `go.mod`); both halves of the reachability guard walk them and found no reachable denied capability. Other gonum packages (`graph`, `lapack`, `blas`, `spatial`, `unit`, ...) are not in the stable set, and a host allowlist rejects them |
| `gonum.org/v1/gonum/optimize` | Symbol-limited: the optimizers, line searches, convergence criteria and their types and constants (`Minimize`, `Problem`, `Settings`, `Result`, `NelderMead`, `BFGS`, `LBFGS`, `CmaEsChol`, `Recorder`, ...); `Printer` / `NewPrinter` are not in it (the `Writer` field holds a write handle to the standard output of the process): implement `optimize.Recorder` yourself to record progress |
| `github.com/banbox/banexg/log`, `go.uber.org/zap` | Symbol-limited logging: `log.Debug/Info/Warn/Error(msg, zap.String(...)...)`, `log.With/Ctx`, the same output and levels as the engine; of `zap` only the field constructors and `Field`; `log.Setup`/`ReplaceGlobals`/`SetLevel`/`NewOutCapture` and `zap.Config`/`zap.Open`/`zap.ReplaceGlobals` are not in it (separate modules, pinned by `go.mod`) |
| `github.com/banbox/banexg` | Symbol-limited: the data types of the market and order vocabulary (`Kline`, `PairTFKline`, `Trade`, `Ticker`, `OrderBook`, `Order`, `Position`, `Market`, `Fee`, `Balances`, ...), `NewOrderBook`/`NewQuoteBook` and the constant families (`OdType*`, `OdSide*`, `OdStatus*`, `PosSide*`, `PosMode*`, `Margin*`, `Market*`, `TimeInForce*`, `PrecMode*`); exchange handles and constructors (`Venue`, `Exchange`, `bex.New`, `exchanges/*`), network and other I/O and the mutable package-level maps (`DefReqHeaders`, ...) are not in it |
| `github.com/banbox/banexg/errs` | Symbol-limited: `*errs.Error` (the result of `Enter/Exit`), the `New*` constructors, `CallStack` and the `Code*` constants; the mutable `PrintErr` and `UpdateErrNames` are not in it |
| `github.com/banbox/banbot/orm` | Symbol-limited data model: `Instrument` (`s.Ins`), `DataSeries`, `SeriesInfo`, `NewSeriesInfo`, `RegisterAggRule` and the constant families (`SeriesSource*`, `Field*`, `Kind*`, ...) |
| `github.com/banbox/banbot/orm/ormo` | Symbol-limited: `InOutOrder` (order callback argument), `ExitTrigger`, `InOutStatus*`, `OdInfo*`, ...; the storage types (`OrderState`, `Queries`) are not in it |
| `github.com/banbox/banbot/orm/fin` | Symbol-limited: the statement row views such as `FinView` and the `Fin*` constants; the storage types are not in it |
| `github.com/banbox/banbot/orm/catalog` | `OptionChainQuery` and `OptionContract` only; `Catalog` and its storage are not in it, reference other symbols with `s.Feeds().Ref` |

`factor/research.PortfolioDefinition` holds value types only (the portfolio policy configuration tree, `json.RawMessage`) and the guard found no reachable denied capability, so it is allowed together with the builder contract of `factor/portfolio`; the rest of `factor/portfolio` (the policy engine) and the research pipeline are engine internals.

Every other package (`biz`, `execution`, `runtime`, `opt`, `strat/engine`, ...) is engine internals without a compatibility promise; a strategy that uses them has to adapt on upgrades. `strat/engine` is the engine that runs strategies (`State`, `engine.Of(job)`), not an author interface; the rebalancing helpers `RebalanceBatchWeights` / `InverseVolWeights` authors use live in `strat`.

The extension points beyond strategies are outside the stable set too: [custom commands](../advanced/custom_cmd.md) (`cli.NewApp`, Cobra), [custom data sources and series writes](./custom_data.md) (`data/source`, `orm/series`, `orm/catalog.Catalog`), [universe producers](./universe.md) (`goods`) and [rule profile overlays](./trading_rules.md) (`market/rule/profile`). They are for projects you compile and run yourself and carry no compatibility promise; a host that checks imports against the whitelist rejects them.

### Trust boundary and host checks {#sdk_trust}

A compiled Go strategy runs **in the engine process**; there is no sandbox. What the stable set draws is a boundary on the **values** strategy code can obtain through the allowed symbols, provided the host allows only the stable set and its listed symbols. `internal/archtest` enforces it with a reachability guard (`TestSDKReachabilityDenyList`, `TestSDKStableSurfaceDoesNotTouchDeniedPackages`): go/types follows every symbol of the stable set through result types, exported fields, exported methods and callback parameters to a fixed point and fails on a denied type, listed by type identity: exchange handles and credentials (`banexg.Venue`/`Exchange`/`Account`/`Credential`), the full config (`config.Config` and its account, database, mail and LLM blocks), storage and database handles (`orm/storage`, `qdbx`, `sqlitex`, pgx, `sql.DB`), the execution hub, ledger and account writers (`execution/*`, `rtenv`), the process root and kill switch, `os.Root`/`os.File`, and the engine-only capability token `strathooks.Token`; justified exceptions are listed with a reason in `sdk_reach_allowlist.txt`.

The engine entry points and the registry's mutators are not in the stable set: `strat.Kernel`/`JobEngine`, `UnregisterStrategy`, `ReplaceStrategy`, `RegisterStrategyResolver`/`StrategyResolver`, and `NewJob`, `NewPlanJob`, `NewDataHub`, `InvokeFactory`, `LookupFactory`, `PrepareStratPolicy`, `CloneTradeStrat`, `SnapshotStrategyFactories`, `CheckCustomExits`, `CheckJobInOutNum`, `GetJobInOutNum`, `Collect*Subs` (`internal/sdkset.EngineOnly`). `strat` is therefore exported in `symbols` mode (the list is in `tool sdk-imports --json`). The three that change the registry also need a token only this module can mint: the token type lives in an `internal/` package, has an unexported field, and a zero value or `struct{}{}` is rejected (a panic that takes the same containment path as the strategy's own panics: a bad-parameter error of that strategy in a factory, a goroutine fault of that run while running). `strat.RegisterStrategy` (called from `init`) is author API, but a name that is already taken (a built-in, a group member or another strategy) panics instead of replacing it; only the engine (`engine.ReplaceStrategy`) replaces. `TradeStrat` no longer exports the runtime config; strategies read their stake through `GetStakeAmount` and `Wallet()` and their parameters through `Params`. The archive and artifact paths of the factor `Run`/`RunMany`/`WriteRunArtifact` are confined to the data-directory root the host provides: every file operation goes through an `os.Root` handle (`..`, absolute paths outside it and links leading out of it are refused, and a directory swapped for a link after the check fails closed); it is not resolve-then-open.

The boundary is **not** a sandbox. It holds only when the host also checks the following. The rule is an allowlist: **every import outside the stable set (`tool sdk-imports --json`) is forbidden**; the list below is illustrative, not exhaustive:

- imports: strategy source may import the parts of the standard library the host accepts, the stable set, `banta`, the `banexg`/`log`/`zap` symbols that `tool sdk-imports` lists, and the author's own packages. Of the standard library the host must forbid, among others: `unsafe`, `reflect`, `os` (files and environment), `os/exec`, `os/signal`, `os/user`, `syscall`, `plugin`, `net` and every subpackage (`net/http`, `net/rpc`, `net/smtp`, ...), `runtime` (`Goexit`, ...), `runtime/debug`, `runtime/pprof`, `runtime/cgo`, `debug/*`, `database/sql`, `io/ioutil`, `path/filepath` (`Walk` reads the file system), `expvar`, `flag`, `log/slog` and the standard `log` (they can replace the global output), `go/*`, `testing`; third-party modules are forbidden unless they are in the stable set;
- by symbol: `symbols`-mode packages (including `strat`, `orm`, `orm/ormo`, `orm/fin`, `orm/catalog`, `factor/runner`, `banexg`, `banexg/errs`, `banexg/log` and `go.uber.org/zap`) allow only the symbols in `names`, never the whole package;
- compiler directives and language escapes: forbid `import "C"` (cgo), `//go:linkname`, every compiler directive except `//go:embed`, assembly files (`.s`) and external code generation; `unsafe` and `reflect` apply to third-party packages that wrap them too;
- untrusted strategies run in a separate process, container or user: tokens and types cannot stop same-process code that deliberately bypasses them, and memory, CPU, file and network quotas can only come from the operating system.

`banexg` is now symbol-limited: authors get no exchange constructors, no network clients and no mutable package-level maps. What remains true is that the strategy runs in the engine process, so the host must stop `net`, `os` and `reflect` through the import checks above, not through types.

## Strategy Naming
The recommended naming format is `folder:strategy_name`. You may have many different categories of trading strategies. For easy long-term maintenance, it is recommended to put similar strategies in the same folder. The depth is not limited.

For example:
```text
root
 |-org
 |  |-ma
 |  |  |-demo.go
 |  |  |-trend.go
 | grid
 |  |-inv.go
 |-main.go
```
Above there are two valid strategy groups `ma` and `grid`. You can also continue to create subfolders in `ma` to manage strategies. Note that all strategy groups need to be registered in `main.go` in the root directory. then you can register the strategy in any go file under `ma`:  
```go
func init() {
    // Register the strategy with banbot. You can reference this strategy in the configuration file using ma:demo
    // The `init` function is a special Go function that executes automatically when the package is imported
	strat.AddStratGroup("ma", map[string]strat.FuncMakeStrat{
		"demo": Demo,
	})
}
```
```go
import (
	"github.com/banbox/banbot/cli"
	_ "github.com/banbox/banstrats/org/ma"
	_ "github.com/banbox/banstrats/grid"
)
```

## RunPolicyConfig parameters

The parameter `pol` of the strategy function is an item in the `run_policy` list in the yaml configuration file.

You can get the parameters passed in from the configuration file through `atrLen := pol.Param("atrLen", 9)` so that different parameters can be used for different symbols.
You can also define a hyperparameter using `atrLen := pol.Def("atrLen", 9, core.PNorm(7, 20))`, which works exactly the same as `pol.Param` during backtesting, but when switching to hyperparameter tuning mode, the value of `atrLen` will be randomly generated using a normal distribution with a default value of the mean and upper and lower limits of `(7, 20)`.
You can also replace `core.PNorm` with `core.PNormF` to specify a different mean and multiplier.
Similarly, you can also use `core.PUniform` to specify a uniform linear distribution hyperparameter.

Here are several complete code examples:
```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    atrLen := pol.Param("atrLen", 9)
    atrLen1 := pol.Def("atrLen1", 9, core.PNorm(3, 20))
    atrLen2 := pol.Def("atrLen2", 9, core.PNormF(3, 20, 12, 1))
    atrLen3 := pol.Def("atrLen3", 9, core.PUniform(3, 20))
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: max(int(atrLen), int(atrLen1), int(atrLen2), int(atrLen3)),
        },
    }
}
```
You can set the corresponding policy parameters in `yml`, which will overwrite the default values above:
```yaml
run_policy:
  - name: demo:demo
    params:
      atrLen: 9
      atrLen1: 10
      atrLen2: 11
      atrLen3: 12
    other1: value1
    other2: 123
    other3: 1.23
```

:::caution[Tips]
Each item in the yaml configuration `run_policy` corresponds to a call to the strategy function, generating a strategy with specific parameters.
The same strategy can appear in multiple `run_policy` items, that is, the same strategy function may be executed multiple times.
The `*strat.TradeStrat` returned by the strategy function will be applied to multiple varieties, corresponding to multiple `*strat.StratJob`.
Therefore, any variables related to a single symbol should not be saved in the strategy function, but should be saved through `*strat.StratJob.More`.
The `TradeStrat` and its closures are shared by all symbols and accounts of the strategy, so counters or flags kept in a closure are overwritten by different symbols.
The variables in the strategy function should remain unchanged. Otherwise, it will lead to unexpected states.
:::

### Parameter validation {#require}

Validate parameters in the constructor with `pol.Require(cond, msg)` or `pol.Requiref(cond, format, args...)`. When the condition fails, construction of that strategy fails and is reported as a configuration error (BadConfig) instead of a runtime crash; genuine runtime errors (such as a nil dereference) are not reclassified as configuration errors.
```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    fast := pol.DefInt("fast", 10, core.PNorm(5, 30))
    slow := pol.DefInt("slow", 30, core.PNorm(20, 100))
    pol.Require(fast < slow, "require fast < slow")
    return &strat.TradeStrat{
    	Spec: strat.Spec{
    		WarmupNum: slow * 3,
    	},
    }
}
```

## strat.TradeStrat Strategy Object

`TradeStrat` has two parts: a declarative, serializable `Spec` (configuration) and `Handlers` (callbacks). `OnData` is the single data entry: main and auxiliary K-lines, custom and derived series, pushed trades, order books and live K-lines all arrive there. `OnBar` is sugar for the main K-line; both may be set (main events go to `OnBar`, the rest to `OnData`).

Common public fields of `TradeStrat` (other configuration fields omitted):
```go
type TradeStrat struct {
	Spec     // declarative, serializable config: no functions, no interface{}
	Handlers // callbacks
	Policy *config.RunPolicyConfig // runtime config
}

type Spec struct {
	Name          string // strategy name, set automatically at registration
	Version       int    // strategy version
	WarmupNum     int    // warm-up bars
	OdBarMax      int    // max bars simulated to find unfinished positions in backtest, default 500; run_policy.order_bar_max wins
	MinTfScore    float64 // minimum timeframe quality, default 0.75
	DrawDownExit  bool    // enable drawdown exit (trailing)
	HedgeOff      bool    // turn off futures hedge mode
	StakeRate     float64 // relative stake multiplier
	SignalMaxDelaySecs int32 // signal push: max follow delay in seconds, 0 = signal_push.max_delay_secs; one order overrides it with strat.Info("max_delay_secs", …)
	StopLoss      float64 // default stop-loss ratio of the entry price without leverage; per-order options win
	TakeProfit    float64 // default take-profit ratio of the entry price; per-order options win
	LocalStopLoss bool    // monitor the stop loss locally instead of resting an exchange conditional order
	LocalTakeProfit bool  // same for take profit
	StopEnterBars int     // cancel a limit entry unfilled after this many bars
	OrderOnRotation string // old job after its symbol rotated out: open keeps entries allowed; closing follows pairmgr.pos_on_rotation
	EachMaxLong   int      // max concurrent long orders per symbol, 0 = unlimited
	EachMaxShort  int      // max concurrent short orders per symbol, 0 = unlimited
	TimeFrames    string   // comma-separated run timeframes, used when RunTimeFrames is empty
	RunTimeFrames []Timeframe // allowed run timeframes, default from the runtime config snapshot
	RefineTF      Refine   // default order matching timeframe: strat.RefineTo("5m"), RefineSplit(12), RefineRange(3, 6); run_policy.refine_tf wins when set
	Outputs       []string // text file lines output by the strategy
}

type Handlers struct {
	OnDataSubs          func(s *StratJob) []*DataSub // subscriptions: other timeframes/symbols s.Feeds().Ref(sym, tf, warmup...), websocket pushes s.Feeds().Ws(strat.WsTrade|WsDepth|WsKline, pair), custom/derived series
	OnData              func(s *StratJob, ev *DataEvent) // the single data entry: main/auxiliary K-lines, custom/derived series, trades, order books, live K-lines; ev.Role tells them apart
	OnBar               func(s *StratJob)                // sugar for the main K-line; when set, main events go to it and the rest still reach OnData
	OnSymbols           func(items []string) []string
	OnPostApi           FnOnPostApi // func(caller *ApiCaller, msg, jobs) error: caller holds User and Roles only, no API token
	OnStartUp           func(s *StratJob)            // called before the first run
	OnBatchJobs         func(jobs []*StratJob)                              // all jobs at this time, for batch entries/exits
	OnBatchInfos        func(tf string, jobs map[int32]*JobEnv)             // all info jobs at this time, for batch processing (orders in it are not submitted automatically)
	OnCheckExit         func(s *StratJob, od *ormo.InOutOrder) []Opt        // custom order exit logic
	OnOrderChange       func(s *StratJob, od *ormo.InOutOrder, chgType int) // order update callback
	OnEvent             func(s *StratJob, evt *Event)                       // session/day/corporate action/contract roll/suspension/rejection events
	GetDrawDownExitRate CalcDDExitRate                                      // drawdown exit ratio
	PickTimeFrame       PickTimeFrameFunc                                   // pick a trading timeframe for a symbol
	OnShutDown          func(s *StratJob)                                   // called once per job when it stops (pair rotated out or the runtime closes)
}
```

:::tip[Concurrency contract]
All callbacks of one `StratJob` run serially on one goroutine; jobs of different symbols may run in parallel (`ParallelOnBar`). `TradeStrat` and its closures are shared by every job and are read-only; keep per-symbol state in `StratJob.More`. The K-line `*DataEvent` passed to `OnData` belongs to the job and is reused: valid only during the callback. Live websocket pushes (trades, order books, live K-lines) are delivered on the feed goroutines, concurrently with the job's bar callbacks: state touched by both must be locked by the strategy (see `examples/ws_flow.go`). Recover inside any goroutine a strategy starts itself: the engine cannot catch a panic there and the whole process exits. The developer web UI runs backtests inside the server process by default; set `BANBOT_BACKTEST_EXECUTOR=subprocess` before starting it to have such an error fail only that backtest (a few hundred milliseconds more per run).
:::

:::tip[tip]
`MinTfScore` is a score calculated for each trading pair over a specified period of k-line data, based on factors such as price movement and the proportion of the bar's real body. It is used to filter out trading pairs with insufficient movement or volatility, or to determine the optimal trading period for a pair. The default threshold is set to 0.75, and trading pairs with scores below this threshold will be filtered out. To disable this filter, set the threshold to a very small non-zero value such as 0.0001.
:::

## Simple strategy example

Use the unified callback for new strategies. This complete example registers as `data:demo`. OnData and OnBar may be set together: main events go to OnBar, everything else to OnData. Route auxiliary and custom events with RouteData.

```go
package dataexample

import (
    "github.com/banbox/banbot/config"
    "github.com/banbox/banbot/strat"
    ta "github.com/banbox/banta"
)

func init() { strat.RegisterStrategy("data:demo", Demo) }

func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: 100,
        },
        Handlers: strat.Handlers{
            OnData: strat.RouteData(strat.DataHandlers{
                Main: func(s *strat.StratJob, data *strat.DataEvent) {
                    fast, slow := ta.SMA(s.Env.Close, 5), ta.SMA(s.Env.Close, 20)
                    cross := ta.Cross(fast, slow)
                    if s.IsWarmUp() { return }
                    if cross == 1 {
                        _ = s.Enter(strat.Long, strat.Tag("cross_up"))
                    } else if cross == -1 {
                        _ = s.Exit(strat.Tag("cross_down"))
                    }
                },
            }),
        },
    }
}
```


```go
package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func init() {
	// Register the strategy in Banbot, and use ma: demo in the configuration file to reference this strategy later
	// `init`The function is a special function in Go that will be executed immediately when the current package is imported
	strat.AddStratGroup("ma", map[string]strat.FuncMakeStrat{
		"demo": Demo,
	})
}

func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
	smlLen := int(pol.Def("smlLen", 5, core.PNorm(3, 10)))
	bigLen := int(pol.Def("bigLen", 20, core.PNorm(10, 40)))
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 100,
		},
		Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				e := s.Env
				ma5 := ta.SMA(e.Close, smlLen)
				ma20 := ta.SMA(e.Close, bigLen)
				maCrx := ta.Cross(ma5, ma20)

				if maCrx == 1 {
					s.Enter(strat.Long, strat.Tag("open"))
				} else if maCrx == -1 {
					s.Exit(strat.Tag("exit"))
				}
			},
		},
	}
}
```
> You can use indicators in any callback function, but note that **all indicators must be called unconditionally once in the primary `OnData` handler**; otherwise, indicator calculations may be incorrect.

## banta: Technical Analysis Library
The high-performance indicator library [banta](https://github.com/banbox/banta) is used in banbot. It caches the calculation state of indicators for each bar, which is the key to the high performance of banbot. See the [banta upstream repository](https://github.com/banbox/banta) and [Go API](https://pkg.go.dev/github.com/banbox/banta) for indicators and call signatures.

`banta.BarEnv` and `banta.Series` are two key structures in banta.

`banta.BarEnv` is the operating environment of a technical indicator, which stores information such as the symbol and time period.
A strategy task will require at least one `banta.BarEnv`. If other symbols or time periods are subscribed through `OnDataSubs`, multiple operating environments will be required.
Within one Runtime, jobs can share a BarEnv for the same instrument (sid) and timeframe; different Runtimes have independent environments.

`banta.BarEnv` has several built-in original `Series`, namely: `Open`, `High`, `Low`, `Close`, `Volume`, which respectively save the sequence information of opening price, highest price, lowest price, closing price, and trading volume.

`Series` is a special structure in `banta` for storing serialized data. All technical indicator functions in `banta` receive one or more `Series`, and return a `Series` after calculation.

Current exports also include: `VWMA/VWAP`, `DEMA/T3/TEMA/MAMA/SSF/SWMA/TRIMA/VIDYA/ZLMA`, `DMI/ADX/AROONOSC/DX/SAR/PSAR/Ichimoku/KST`, `StochF/STOCHF/ULTOSC/Fisher/ROCR/TRIX/TSI/DPO/MOM/WilliamsPercent`, `Squeeze/NATR/Supertrend/Donchian/KeltnerChannel/PMAX`, `CMF/ADL/ADOSC/EFI/OBV/VPCI/MFI`, `LinReg/Slope/Correlation/LINEARREG_ANGLE`, `PivotHigh/PivotLow`, and `CDL*` candlestick patterns. Multi-return functions must receive values in the documented order.

You can use `Series.Get(0)` to get the latest value of a series, such as `e.Close.Get(0)` to get the latest closing price;
You can also use `Series.Range(0,5)` to get the 5 most recent values ​​of a series, which returns up to five values as a `[]float64` slice; insufficient history produces fewer.

When performing multiple repeated calculations at the same bar time (such as running the same batch of strategies on multiple accounts in real trading), `Series` will automatically use cached results to avoid repeated calculations.

For the Bollinger Bands indicator `banta.BBANDS`, which returns three parts `upper/mid/lower`, you need to extract them into three sequence objects as follows:
```go
    upper, mid, lower := ta.BBANDS(e.Close, 10, 2, 2)
```
Then you can execute `Get(i)` for `upper/mid/lower` to get the value.

:::tip[Indicator operation tips]
`banta` is an event-driven technical indicator library. The `OnBar` function will be executed once for each candle, which means that each time the technical indicator is called, only the latest value will be updated to `Series`.
Instead of vectorized calculation like `ta-lib`, all historical series are calculated at once.

`Series` saves the latest status of each indicator calculation. When a new candle is received, it will be quickly calculated from the last calculation status without repeating all the data of the series.

For example, `banta.EMA` requires the previous moving average value when calculating, and the `ta-lib` vector indicator library needs to calculate from scratch given the entire column of historical data, while `banta` will only calculate once from the last cached value.
:::
## Custom indicators

You can implement your custom indicator logic quickly and easily, taking `Highest` as an example:
```go showLineNumbers {1}
func Highest(obj *ta.Series, period int) *ta.Series {
	res := obj.To("_hh", period)
	if res.Cached() {
		return res
	}
	if obj.Len() < period {
		return res.Append(math.NaN())
	}
	resVal := slices.Max(obj.Range(0, period))
	return res.Append(resVal)
}
```
The above is a simple technical indicator of the highest value in a specified period. The first 4 lines of all technical indicators are almost similar. A `Series` object is derived from `obj` to save the results.
The `_hh` and `period` parameters are used as hashes here.

In fact, `Series` has a member attribute:
```go
Subs  map[string]map[int]*ta.Series
```
It saves all `Series` derived from this `Series`. In essence, all `Series` in the strategy are derived from the original `Open/High/Low/Close/Volume`.

Since the indicator function only updates one value each time it is called, when the length of lines 6-8 is insufficient, nan is directly returned. Line 9 is the key to this indicator, which calculates the maximum value of the most recent n series and returns it.

## More complex custom indicators

Your custom indicator may sometimes need to cache more intermediate state information. In this case, you can customize the structure and save it in `Series.More`.
```go showLineNumbers {1}
type sumState struct {
	sumVal float64
	addLen int
}

func Sum(obj *ta.Series, period int) *ta.Series {
	res := obj.To("_sum", period)
	if res.Cached() {
		return res
	}
	sta, _ := res.More.(*sumState)
	if sta == nil {
		sta = &sumState{}
		res.More = sta
	}
	curVal := obj.Get(0)
	if math.IsNaN(curVal) {
		// Invalid input value, reset and restart accumulation
		curVal = 0
		sta.sumVal = 0
		sta.addLen = 0
	} else {
		if sta.addLen < period {
			sta.sumVal += curVal
			sta.addLen += 1
		} else {
			oldVal := obj.Get(period)
			if math.IsNaN(oldVal) {
				sta.sumVal = 0
				sta.addLen = 0
			} else {
				sta.sumVal += curVal - oldVal
			}
		}
	}
	if sta.addLen < period {
		return res.Append(math.NaN())
	}
	return res.Append(sta.sumVal)
}
```
The above is an indicator that calculates the sum of the sequences of the most recent n periods. Lines 11 to 39 can actually be replaced by the following line, but the above approach of caching the last calculation result is significantly more efficient than the following two loops.
```go
    // gonum.org/v1/gonum/floats
    return res.Append(floats.Sum(obj.Range(0, period)))
```
## Strategy Warmup

Most indicators have an unstable startup period during which they are either unavailable (NaN) or calculated incorrectly. This can cause inconsistencies because the banbot does not know how long this unstable period should be.
To solve this problem, the `WarmupNum` property can be set for the strategy. This should be set to the maximum number of candlesticks required for the strategy to calculate a stable indicator.

For additional symbols or periods, declare them in the return value of `OnDataSubs` with `s.Feeds().Ref`:
```go
    OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
        return []*strat.DataSub{
            s.Feeds().Ref("_cur_", "1h", 30),
        }
    },
```
The above additional subscription is for the `1h` period candle of the current symbol, and the preheating quantity is 30.

## Use CandleSticks of other periods/symbols {#info_bar}

Your strategy may not only require a single symbol and a single period, but sometimes you may need candlesticks of other periods or other symbols. Subscribe through `OnDataSubs` and receive them in `OnData` with `ev.Role == strat.DataRoleInfo`.

```go
package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

type Demo2Sta struct {
	bigDirt int
}

func Demo2(pol *config.RunPolicyConfig) *strat.TradeStrat {
	smlLen := int(pol.Def("smlLen", 5, core.PNorm(3, 10)))
	bigLen := int(pol.Def("bigLen", 20, core.PNorm(10, 40)))
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 100,
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{
					s.Feeds().Ref("_cur_", "1h", 30),
				}
			},
			OnStartUp: func(s *strat.StratJob) {
				s.More = &Demo2Sta{}
			},
			OnData: func(s *strat.StratJob, ev *strat.DataEvent) {
				if ev.Role != strat.DataRoleInfo {
					return
				}
				e := ev.Env
				m, _ := s.More.(*Demo2Sta)
				ma5 := ta.SMA(e.Close, smlLen)
				ma20 := ta.SMA(e.Close, bigLen)
				m.bigDirt = ta.Cross(ma5, ma20)
			},
			OnBar: func(s *strat.StratJob) {
				e := s.Env
				m, _ := s.More.(*Demo2Sta)
				ma5 := ta.SMA(e.Close, smlLen)
				ma20 := ta.SMA(e.Close, bigLen)
				maCrx := ta.Cross(ma5, ma20)

				if maCrx == 1 && m.bigDirt > 0 {
					s.Enter(strat.Long, strat.Tag("open"))
				} else if maCrx == -1 {
					s.Exit(strat.Tag("exit"))
				}
			},
		},
	}
}
```
The above is a moving average crossover strategy that combines both large and small timeframes. It enters the market only when the short moving average is above the long moving average on the larger timeframe, and the short moving average crosses above the long moving average on the smaller timeframe.

This strategy can be configured in the YML file to run on a `5m` small timeframe, while internally it specifies the subscription to `1h` large timeframe data. In `Ref`, `_cur_` (or an empty symbol) represents the current trading pair. If other trading pairs are needed, you can hardcode the value in this section. The symbol may be written as `label@symbol` to name a market; without a label the symbol is resolved in the market of the current instrument first and then in the other markets of the runtime (an ambiguous name is an error that asks for the label). A symbol that cannot be found is skipped silently.

:::tip[Tip]
The auxiliary K-line event is solely intended for consuming additional candlestick data. Please refrain from opening/closing positions or updating stop-loss orders in the `DataRoleInfo` branch.
:::

## Reference data: other symbols or timeframes {#ref_kline}

Strategies that use `OnData` can declare read-only K-line reference subscriptions with `Feeds().Ref`; no trading job is created for the referenced symbol.

| Method | Description |
| --- | --- |
| `s.Feeds().Ref(symbol, timeframe string, warmupNum ...int) *DataSub` | An empty `symbol` or `_cur_` means another timeframe of the current symbol; `BTC` or `BTC/USDT:USDT` are also accepted and resolved in the market of the current instrument first and then in the runtime's other markets; `label@symbol` (for example `us_stock@AAPL`) names the market and is required when the name is ambiguous. When `warmupNum` is omitted, `TradeStrat.WarmupNum` is used |
| `s.Feeds().Env(symbol, timeframe string) *ta.BarEnv` | The synchronized K-line environment of that subscription; `nil` until its first bar arrives, after which `Open/High/Low/Close/Volume/Quote/BuyVolume/TradeNum` are all available |
| `s.Data(sub *DataSub) *DataFields` | The data view of a subscription; a nil `sub.Ins` means the current symbol |

Each reference bar arrives as an auxiliary (`Info`) event. Calculate indicators in that event and let the main callback only read the result:

```go
type refState struct{ btcUp bool }

func RefDemo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: 100,
        },
        Handlers: strat.Handlers{
            OnStartUp: func(s *strat.StratJob) { s.More = &refState{} },
            OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
                return []*strat.DataSub{s.Feeds().Ref("BTC/USDT:USDT", "1h", 100)}
            },
            OnData: strat.RouteData(strat.DataHandlers{
                Info: func(s *strat.StratJob, d *strat.DataEvent) {
                    env := s.Feeds().Env("BTC/USDT:USDT", "1h")
                    if env == nil { return }
                    s.More.(*refState).btcUp = env.Close.Get(0) > ta.SMA(env.Close, 20).Get(0)
                },
                Main: func(s *strat.StratJob, d *strat.DataEvent) {
                    if s.IsWarmUp() || !s.More.(*refState).btcUp { return }
                    _ = s.Enter(strat.Long, strat.Tag("btc_trend"))
                },
            }),
        },
    }
}
```
For K-line subscriptions, `DataFields.BarEnv()` returns a full `*ta.BarEnv` (likewise non-`nil` only after the first bar, and always `nil` for non-K-line sources), so indicators that need full OHLCV such as `ta.MFI(env, 14)`, `ta.WillR(env, 14)` and `ta.HeikinAshi(env)` can be used directly on reference data.

### Built-in derivatives data

Built-in sources such as funding rate, open interest and mark/index/premium K-lines are subscribed by name in `OnDataSubs` and arrive as `Custom` events; download the data first:
```go
OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
    return []*strat.DataSub{
        {Source: orm.SeriesSourceFundingRate, TimeFrame: "8h", WarmupNum: 3},
        {Source: orm.SeriesSourcePremiumKline, TimeFrame: "1h", WarmupNum: 3},
    }
},
OnData: strat.RouteData(strat.DataHandlers{
    Custom: func(s *strat.StratJob, d *strat.DataEvent) {
        if d.Source == orm.SeriesSourceFundingRate { s.More.(*derivState).funding = d.Float64("rate") }
    },
    Main: func(s *strat.StratJob, d *strat.DataEvent) { /* ... */ },
}),
```
Fields, default timeframes, downloading and backtest semantics of each source are covered in [Custom time-series data](./custom_data); a complete strategy is `derivatives.go` in [banstrats/examples/tsfeatures](https://github.com/banbox/banstrats/tree/main/examples/tsfeatures).

## Intraday session helpers {#intraday}

The `strat/kit` package provides intraday/session statistics without lookahead as pure functions (`kit.OpeningRange(s, ...)`, first argument the `*strat.StratJob`); their state is kept per job (symbol). The engine records every bar of every job, so the first call rebuilds from that record. Anchor arguments are UTC minutes of the day (`0`-`1439`, taken modulo 1440); `calendar.NamedSession(name)` returns named session windows (`StartMin/EndMin`, UTC minutes) such as `NewYork` (13:30-21:00), `London` (07:00-16:00) and `Asia` (00:00-08:00); use their `StartMin` as the anchor.

| Method | Description |
| --- | --- |
| `kit.OpeningRange(s *strat.StratJob, anchorMinutesUTC, rangeMinutes int) OpeningRangeSnapshot` | Opening range over `[anchor, anchor+rangeMinutes)`: `Open/High/Low/Close/Mid/Width/Volume` |
| `kit.OpeningRangeWithOpts(s *strat.StratJob, anchorMinutesUTC, rangeMinutes int, opts OpeningRangeOptions) OpeningRangeSnapshot` | Same; `AllowSingleBarFallback` lets a timeframe coarser than the range fall back to a single bar (`DegradedSingleBar=true`) |
| `kit.SessionRange(s *strat.StratJob, startMinUTC, endMinUTC int) SessionRangeSnapshot` | Range of a recurring session window (may cross midnight, e.g. 22:00-02:00); fields include `Completed/JustCompleted/InSession/InPostSession` |
| `kit.PrevDayOHLC(s *strat.StratJob, anchorMinutesUTC int) (PrevOHLC, bool)` | `Open/High/Low/Close/Pivot/Range/Volume` of the previous complete trading day |
| `kit.PrevNDaysStats(s *strat.StratJob, anchorMinutesUTC, nDays int) (PrevNDaysSummary, bool)` | Statistics over the last `nDays` (1-366) complete trading days: `HH/HC/LC/LL/AvgRange/DualThrustRange/History`, etc. |
| `kit.DualThrustBands(s *strat.StratJob, anchorMinutesUTC, nDays int, k1, k2 float64) (upper, lower, dayOpen float64, ok bool)` | Dual Thrust bands: `dayOpen +/- k x Range` |
| `kit.RBreakerLevels(s *strat.StratJob, anchorMinutesUTC int) (RBreakerSnap, bool)` / `kit.RBreakerLevelsBy(s, anchorMinutesUTC int, f1, f2, f3 float64)` | The six R-Breaker levels plus today's running open/high/low |

Notes:
- Before `Ready` (`Completed` for `SessionRange`) the range values such as `High/Low` are 0, so an unfinished range never leaks; `Applicable=false` means the current timeframe does not fit (1d or coarser, range not aligned to the timeframe, or timeframe coarser than the range without single-bar fallback), and no result will appear.
- With a non-zero anchor, `PrevDayOHLC` and related methods do not treat an incomplete leading day as the previous day; warmup should cover at least one full trading day, and do not trade while `ok` is `false`.
- You need not call them on every bar: the first call rebuilds from the recorded bars; repeated calls within one bar return the same result.
- Without an environment (`s.Env==nil`) they return zero values and `false`.

```go
Main: func(s *strat.StratJob, _ *strat.DataEvent) {
    orb := kit.OpeningRange(s, 13*60+30, 30) // call on every bar
    if !orb.Ready || !orb.InPostRange || s.Orders().Count(strat.Both) > 0 { return }
    if c := s.Env.Close.Get(0); c > orb.High {
        // Stop at the range midpoint, size by risk rate
        _ = s.Enter(strat.Long, strat.Tag("orb_long"), strat.StopLoss(orb.Mid), strat.TakeProfitDist(orb.Width * 2), strat.Risk(0.005))
    }
},
```
The run timeframe must not be larger than the range (e.g. `run_timeframes: [15m]` with a 30-minute range). See `orb.go` in [banstrats/examples/tsfeatures](https://github.com/banbox/banstrats/tree/main/examples/tsfeatures) for a complete example.

## Strategies that run on every market {#multi_market}

One strategy source can run on crypto, US stocks, A-shares and futures: the markets are chosen by the configuration (`markets`, `run_policy[].markets`, `base_currency`, `fx_rates`), the strategy has no market branches. The conventions:

- **Instrument**: `s.Ins` (`*orm.Instrument`) is the current instrument and `s.Ins.ID` its sid; the same symbol in two markets is two instruments and two jobs. In the configuration `label@symbol` (e.g. `us_stock@AAPL`) names the market; in code use `Catalog.Lookup(symbol, market...)`, which returns an "ambiguous" error when several markets list the symbol and no label was given.
- **Amounts are in the base currency**: `strat.Notional/Cost/Risk` and `stake_amount` are amounts in the account `base_currency`, whatever the instrument is quoted in; the framework converts them with the FX rates, multiplier, margin and lot rules into a quantity. The minimum order is decided by the rule set of the instrument (100-share board lot for A-shares, step and minimum notional for crypto); a request below it is rejected (`below_lot`, ...), there is no global minimum amount. `Amount` is a quantity and must still lie on the lot/step grid. `Leverage` only matters for instruments with adjustable leverage (`s.Facts().Rules().AdjustableLeverage`).
- **Rules**: `s.Facts().Rules()` gives `ShortAllowed`, `SellLockDays`, `Lot`, `MinNotional`, ...; open a short only when `s.Facts().Rules().ShortAllowed` is true.
- **Calendar and session**: `s.Facts().Cal()`, `s.Facts().TradingDay()`, `s.Facts().IsOpen()`, `kit.MinutesSinceOpen(s)`, `kit.MinutesToClose(s)` (`ok=false` around the clock), e.g. no entry in the first 30 minutes after the open and flat in the last 10:
  ```go
  if m, ok := kit.MinutesSinceOpen(s); ok && m < 30 { return }
  if m, ok := kit.MinutesToClose(s); ok && m <= 10 { /* close */ }
  ```
- **Position**: `s.Facts().Exposure()` reads long/short quantity, `Sellable` (T+1 lock and working orders deducted), today/yesterday quantity, average cost and open profit (settlement and base currency) from the account ledger; `Orders().List` are the strategy's order view.
- **Events**: set `TradeStrat.OnEvent`; one callback receives every non-market event: `EvtSessionOpen/SessionClose/DayRoll/CorpAction/ContractRoll/Suspend/Resume/OrderRejected/RollClose`. A refusal (`evt.Reject.Reason`, such as `below_lot`, `no_short`, `not_sellable`, `insufficient_funds`; the full list of reason codes is under [Reports · Rejection counts](./reports.md#rejects)) does not make `Enter`/`Exit` return an error; it is delivered as `EvtOrderRejected` and counted in the report's `rejectCounts`. Nothing is delivered during warm-up. Fields and order: strat API.
- **Fundamentals**: declare `strat.FinSub(fin.FinValuation, "", "roe", "pe_ttm")` in `OnDataSubs` and read `s.Feeds().Fin(sub).Float("roe")`: the latest report that was public at the end of the bar, no look-ahead.

Built-in examples (`strat/examples`, strategy names `examples:ma_cross`, `examples:quality_stock`). `ma_cross` uses only the generic API:

```go
func MACross(pol *config.RunPolicyConfig) *strat.TradeStrat {
    fast := pol.DefInt("fast", 5, core.PNorm(3, 10))
    slow := pol.DefInt("slow", 20, core.PNorm(15, 60))
    stake := pol.Def("stake", 0, nil) // base-currency amount, 0 = the configured stake_amount
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: slow + 2,
            EachMaxLong: 1,
            EachMaxShort: 1,
        },
        Handlers: strat.Handlers{
            OnBar: func(s *strat.StratJob) {
                fastMA, slowMA := ta.SMA(s.Env.Close, fast), ta.SMA(s.Env.Close, slow)
                // state-based exit: a refused close (e.g. A-share T+1) is retried on the next bar
                if fastMA.Get(0) < slowMA.Get(0) && s.Orders().Count(strat.Long) > 0 {
                    _ = s.Exit(strat.Tag("ma_down"), strat.OnSide(strat.Long))
                }
                switch ta.Cross(fastMA, slowMA) {
                case 1:
                    if s.Orders().Count(strat.Long) == 0 { _ = s.Enter(strat.Long, strat.Tag("ma_up"), strat.Notional(stake)) }
                case -1:
                    if s.Facts().Rules().ShortAllowed && s.Orders().Count(strat.Short) == 0 {
                        _ = s.Enter(strat.Short, strat.Tag("ma_down"), strat.Notional(stake))
                    }
                }
            },
            OnEvent: func(s *strat.StratJob, evt *strat.Event) {
                if evt.Kind == strat.EvtOrderRejected { log.Warn("order rejected", zap.String("reason", evt.Reject.Reason)) }
            },
        },
    }
}
```

`quality_stock` is the stock example: it enters only when the fundamentals pass (`roe >= min_roe`, `0 < pe_ttm <= max_pe`), not in the first `skip_open` minutes after the open nor in the last `exit_before_close` minutes, sells only `Exposure().Long.Sellable` before the close (T+1-locked shares are carried to the next day), leaves when the fundamentals turn bad, re-arms its once-a-day entry on `EvtDayRoll` and records `EvtCorpAction`/`EvtOrderRejected`. The complete configuration that runs on three markets is example 5 in `doc/config.yml`.

## Continuous futures and automatic rolls {#continuous}

A strategy runs on the continuous instrument: bars, indicators and signals are the stitched, adjusted series of the roll table, while orders, positions and fills live on the actual contracts at raw prices. `job.Facts().Mapped()` returns the contract in effect, `run_policy[].roll` (`auto` / `close_only` / `manual`) decides how positions are handled at a roll, and the strategy learns of a roll and of a rejected new leg through `EvtContractRoll` and `EvtOrderRejected`. Instrument selection, the roll table configuration, roll policies, the expiry guard, the strategy API and examples are in [Continuous futures and automatic rolls](./continuous_futures.md).
