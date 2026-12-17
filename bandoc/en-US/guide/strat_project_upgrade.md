---
title: "Walkthrough: upgrading a v0.9.x strategy project to v1.0"
---

This page walks through the upgrade of a real old strategy project, from `go.mod` to backtest comparison. The rule tables are in [Strategy API migration](./strat_api_migration.md), command options in the [upgrade guide](./upgrade_guide.md), and the configuration and database changes in [Upgrading from v0.9.x](./upgrade_0_4.md).

The example project is banstrats (v0.9.7, about 105 files: `ma/`, `grid/`, `idea/`, `tmp/`, `rpc_ai/`, `adv/`, and factor, statistical-arbitrage and custom-data-source strategies under `examples/`). The mechanical migration rewrote about 45 files and left 592 `manual` sites (551 of them names outside the stable SDK set, most of which still compile). After the manual steps below every package passes `go build`, `go vet` and `go test`, and the time-series strategies backtest. Your own ratio depends on how many removed or moved packages you used.

## 0. Prepare

1. Work on a new branch so every step can be reviewed and reverted.
2. Note the old version (`github.com/banbox/banbot` in `go.mod`). The steps from v0.9.6 on are merged into the migrator; upgrade anything older to v0.9.6 first.
3. Get the target `bot` (`go install github.com/banbox/banbot@v1.0.3` gives a `banbot` executable, or build it yourself). The migrator is a subcommand and needs neither a database nor a network.
4. If the project has old backtest results, **do not use stored results as the baseline** (they may mix engine versions). Before upgrading, rerun the old binary with the same config and data, see step 7.

## 1. Preview the migration

```bash
bot tool migrate-strategy ./myproject --dry-run --diff     # diff only, nothing written
bot tool migrate-strategy ./myproject --dry-run --json > report.json
```

Each file in the report has `status`, the rewrite count `applied` and `sites`. A `manual` site cannot be rewritten mechanically; a `review` site was rewritten but its meaning changed. Count the sites per rule to estimate the work:

```bash
python3 -c "import json,collections as c;r=json.load(open('report.json'))['data'];print(r['summary']);print(c.Counter(s['rule'] for f in r['files'] for s in f.get('sites',[])).most_common())"
```

In a research environment with MCP, call the read-only tool `migrate_strategy_source` on one file (it returns the migrated `source`, the original file `digest` and the three lists, and writes nothing), then save with that `digest` through `save_strategy_source`; the `banbot-migrate-strategy` skill describes the workflow.

## 2. Apply the migration

```bash
bot tool migrate-strategy ./myproject            # in place; add --out DIR to keep the input
git diff --stat
```

The command rewrites syntax only and does not type-check. It exits with `1` while `manual` sites remain, which is normal. Old `.yml` configs are converted too (same rules as `tool config-upgrade`); old backtest configs get `bt_compat: v0.9` appended, see step 7.

## 3. Upgrade dependencies and build

```bash
go get github.com/banbox/banbot@v1.0.3 github.com/banbox/banexg@v1.0.1   # banexg: the version banbot requires
go mod tidy
go build ./... 2>&1 | grep -v '^#'
go vet ./...        # also checks test code
```

The compile errors are the remaining work list. While working you can add `replace github.com/banbox/banbot => ../banbot` to fix against local source; remove it before committing so the project uses the published version.

If `go build` stops at "no required module provides package", the project imports a removed package, see the table in step 4. You can work per package: build each of `go list -e ./...` separately, fix the ones that compile on their own first, then the ones depending on removed packages.

## 4. Manual rewrites

The migrator lists these sites in the report (`manual`, rule `outside-stable-set` and others) but does not rewrite them. The table is what was actually needed for banstrats.

**Instruments and markets**

| Old | New |
| --- | --- |
| `orm.ExSymbol` (`Exchange`, `Market`) | `orm.Instrument` (`Scope`, `Kind`; perpetual `orm.KindPerp`, spot `orm.KindSpot`) |
| `s.Symbol` / `.ExSymbol` | `s.Ins` |
| `exg.*`, `core.MinStakeAmount` | `s.Facts().Rules()` (tick, lot step, minimum notional); a strategy cannot reach the exchange |
| `orm.GetExSymbolCur(sym)` | `s.Feeds().Ref(sym, "").Ins` |
| `strat.Envs[sym+"_"+tf]` | `s.Feeds().Env(sym, tf)`; in an Info callback use the event's `Env` |

**Helpers** (the `utils` package was split up; strategies should not depend on the split-out packages)

| Old | New |
| --- | --- |
| `btime.ToDateStr(ms, core.DefaultDateFmt)` | `time.UnixMilli(ms).UTC().Format("2006-01-02 15:04:05")` |
| `colls.KeysOfMap(m)` | `slices.Collect(maps.Keys(m))` |
| `utils.OpenBrowser(url)` | `cliui.OpenBrowser(url)` |
| `btime.SessionUSCash.Contains(ms)` | `calendar.InUTCWindow(ms, 810, 1200)` (arguments are UTC minutes; convert the old session) |
| `s.Strat.UpdatePairs(strat.PairUpdateReq{...})` | `engine.UpdatePairs(s.Strat, engine.PairUpdateReq{...})` |

**Custom data sources**

| Old | New |
| --- | --- |
| `data.RegisterFuncDataSource(info, fetch, sub)` reading the global `exg.Default` | `source.RegisterDataSourceFactory(name, func() source.DataSource {...})`; a source that needs the exchange implements `BindEnv` and gets it from `env.DataVenue(ins)` |
| `banexg/binance` | `banexg/exchanges/binance` |
| `data.{NormalizeDataSub,DataSink,DataSource}` | `source.*` |
| `orm.NewKLineSeriesInfo`, `orm.NewKLineSeriesStore(info)` | `series.NewKLineSeriesInfo`, `series.NewKLineSeriesStoreWithStorage(info, storage)` |

Data still travels as `DataSeries.Values map[string]any`; custom columns and NULL semantics are unchanged. Do not replace it with fixed fields.

**Factor and statistical arbitrage**

The old `factor` package is split into several packages:

| Old | New |
| --- | --- |
| `factor.{Field,Return,EMA,ZScore,Lag,Node,Plan,...}` | `fcore.*` (`banbot/factor/core`) |
| `factor.{PortfolioSpec,HoldingRule,TransitionRule,...}` | `fportfolio.*` (`factor/portfolio`) |
| `factor.{RollingUniverseConfig,...}` | `finputs.*` (`factor/inputs`) |
| `factor.{VersionStore,...}` | `fstore.*` (`factor/store`) |
| `factor.CryptoSector(s)` | `sector.Crypto(s)` (`data/sector`) |
| `runner.{Pair,PairsSpec,BasketDef,...}` | `statarb.*` (`factor/strategies/statarb`) |
| `runner.RegisterPairs(name, f)` | `statarb.RegisterPairs(runner.Default(), name, f)` (same for `RegisterRollingPairs` etc.) |
| `statistics.BandConfig` | `stat.BandConfig` (`factor/stat`) |
| `runner.Config{Definition: d, InitialNAV: n}` | `runner.Config{DecisionConfig: runner.DecisionConfig{Definition: d}, AccountConfig: runner.AccountConfig{InitialNAV: n}}`; fields are grouped into `DecisionConfig`, `AccountConfig`, `OutputConfig`, `InputConfig`. Promoted fields cannot be used in composite literals (a Go 1.26 error); reading `c.Definition` is unaffected |
| `config.LoadRunSpec(&CmdArgs{...}, false)` | `config.LoadSpec(&config.LoadOptions{...}, false)`, which returns `*config.Spec` |
| `ParseUnifiedYAML(raw, path)` | `spec, err := config.ParseSpec(raw, path, config.EnvDisabled()); u := spec.View()` |
| `spec.Config()`, `u.RunPolicy`, `u.Root.Pairs` | `spec.View()`, `u.Policies`, `u.Pairs` |
| `runner.Config{Chunks: ..., ArtifactPath: ...}` (outside the module) | host-only; use `InputConfig.HistoricalInput` plus the `RunFinished` hook, or run through `bot backtest` |

Replace the decimal type `decimal.Decimal` in factor configuration with `dnum.Dec` (`execution/dnum`).

**Entry point and commands**

| Old | New |
| --- | --- |
| `entry.RunCmd()` | `cli.RunCmd()` (`banbot/cli`) |
| a package registering commands in `init()` with `entry.AddGroup` / `AddCommandFactory` | the package provides `Register(app *cli.App)`; `main` does `app := cli.NewApp(); pkg.Register(app); app.RunCmd()` |
| `config.CmdArgs` | `cmdkit.Common` (command-line flags) |
| single-dash flags (`-timerange=`) | double-dash `--timerange=` |
| `biz.RegisterFeaGenerator(task, fn)` (global) | `(*feaserver.DataServer).RegisterFeaGenerator`, which needs an explicit server instance; the gRPC types `biz.NumArr`, `SubReq`, `AInferClient`, ... come from `data/feaserver` |

**No replacement** (say so in your report; do not fake it): `banbot/llm` (removed), `utils.CalcEnvsCorr` (implement locally with gonum), `opt.Chart` (copy a local chart struct).

## 5. Test code

Old tests that build a `StratJob` from a struct literal must be rewritten. Follow `strat/examples/examples_test.go` and bind to an engine test state:

| Old | New |
| --- | --- |
| `&strat.StratJob{Symbol: ..., CloseLong: true}` | create a state with `engine.NewStateWithEnv(...)` and bind the job; rename `Symbol:` to `Ins:`, delete `CloseLong/CloseShort/MaxOpen*` |
| `job.IsWarmUp = x` | `engine.Of(job).SetWarmUp(x)`; read it as `job.IsWarmUp()` |
| `job.SetData(x)` | `engine.Of(job).Eng().SetData(x)` |
| `stgy.OnData(job, strat.DataEvent{...})` | pass a pointer, `&strat.DataEvent{...}` |
| `len(job.Entrys)`, `job.Entrys[0].Tag` | `engine.Of(job).ExecutionSnapshot().Entrys[0].Tag`; pending entries via `job.Orders().PendingEntries()` |
| `job.LongOrders = x` | `engine.Of(job).Eng().SetProjectedOrders(x, nil)` |
| globals such as `config.StakeAmount = n` | build the state with `config.Config{StakeAmount: n}` |
| `job.OnWsTrades/OnWsDepth/OnWsKline` | `engine.Of(job).OnWsTrades/OnWsDepth/OnWsSeries` |
| asserting `stgy.OnBar == nil && stgy.OnInfoBar == nil` | `OnInfoBar` is merged into `OnData`; drop that condition |
| `strat.New(&config.RunPolicyConfig{Name: n})` | `factory, ok := strat.GetStrategyFactory(n)`, then `factory(&config.RunPolicyConfig{Name: n})` |

When a strategy is deleted (such as `llm_run`), also delete its registry name and the tests that reference it.

## 6. Validate configuration

```bash
bot tool validate-config --for config --config new.yml
bot tool validate-config --for backtest --config new.yml --skip-strategy-names   # add the last flag when the binary does not compile the strategy in
```

- An overlay config (only fragments such as `run_policy`) fails alone with `markets_required` and `base_currency_required`; this is expected. Validate it layered over a base config that supplies `markets` and `base_currency`.
- A migrated `markets` entry needs a `venue`. If the old config had none, the converter produces an invalid market; add `venue` and `quote` by hand.
- The key `time_range` is rejected; write `timerange`.
- Keep strategy and parameter names unchanged so existing configs keep resolving.

## 7. Verify with a backtest

The goal is to prove the **migration did not change strategy behavior**, not that the strategy is profitable.

1. **Run both sides on the same data and config.** The old side uses the pre-upgrade binary and old config; the new side uses the migrated binary and the converted config. A short window (for example 3 months at a 1h main timeframe) is enough.
2. **Keep `bt_compat: v0.9`.** The converter appended it to old backtest configs so the new engine reproduces the old exit prices (not rounded) and equity basis. After the comparison passes you can remove it to get the current defaults (results then differ for the explainable reasons below).
3. **Use the data you already have.** Confirm coverage with `tool bars` or the backtest preflight first, then add `--net-off` to `bot backtest`. Do not let an incomplete range download implicitly.
4. **Compare order by order**: the order count, then time, side, tag and price of the first and last few. Equal counts and entry sequences mean the signals were migrated correctly; look at profit afterwards.
5. When they differ, compare signals first, then fills. The table lists the known, intended differences; treat anything else as a migration bug.

| Observation | Cause |
| --- | --- |
| Exit prices change from fractional to whole ticks | the current default rounds exit prices to the tick (`bt_compat: v0.9` keeps the old behavior) |
| Order amounts become multiples of the lot step; orders below the minimum notional are skipped | v1 constrains orders by instrument rules (lot step, minimum notional). With a small stake a whole symbol can be skipped |
| Entries without enough funds are refused | v1 uses a cross-margin free-funds model; v0.9.7 let the wallet overdraw |
| Funding costs differ | v1 charges funding on the mark notional at each settlement; the backtest needs funding data, otherwise it is 0 |
| Entry time equals fill time | v1 sets `entAt` to the fill time |
| A strategy using unseeded random numbers differs between two runs | unrelated to the engine; seed it and compare again |

## 8. Common problems

- **`go build`: `promoted field ... requires go1.27`**: a composite literal uses a promoted field; write the full nested structure (the factor table in step 4).
- **A command disappeared**: registering commands in `init()` was removed; use `Register(app)` (the entry table in step 4).
- **Startup hangs or the backtest keeps retrying**: a networked start fetches the market table; when the exchange rate-limits or bans the address it retries and extends the ban. Offline, add `--net-off` and make sure the stored instruments have their rule facts (`banbot instrument import-rules`).
- **`facts_pending` / `FactsMissing`**: an instrument has identity but no tick, lot step or minimum notional; sync once online or import the rules.
- **One symbol is silently dropped**: when `stake_amount` is below the symbol's minimum notional the symbol never becomes a job (the log says `pairs and tfScores are required`). Raise the stake.
- **`pairs` for only one market**: with several markets configured, give each market `pairs` or a `universe`, or split into several configs.

## 9. Checklist

- [ ] Working on a new branch; migration and manual edits committed separately
- [ ] `go build ./...`, `go vet ./...` and `go test ./...` all pass
- [ ] `bot tool migrate-strategy ./myproject --dry-run --json` rerun: only `manual` sites you have confirmed can stay
- [ ] Configuration passes `tool validate-config`
- [ ] With the same data and config the old and new engines give the same order counts and entry sequences; every difference maps to a cause in the step 7 table
- [ ] Removed features (such as `llm`) are also removed from the project docs and registry, not left as an empty shell labelled "migrated"
- [ ] Local `replace` removed before committing; the project uses a published `banbot` version
