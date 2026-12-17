---
name: banbot-migrate-strategy
description: "Migrate old-version Banbot strategy Go source to the current API with the official migrator, then build, test and backtest the result."
metadata:
  version: "0.2.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot strategy migration

Use this to move strategy Go source written for an older Banbot (v0.9.x and earlier) to the current strategy API, then prove it still builds, validates and backtests. Reading and previewing are safe; saving over the user's source, bumping `go.mod` and running backtests follow `banbot-risk-confirm`. Work on a git branch so every change is reviewable.

1. Scope the job. List the strategy packages and their `*.yml` configs. Note the old Banbot version in `go.mod`. Read `bandoc/<lang>/guide/strat_api_migration.md` once: it is the full old-to-new table, and every mechanical row is implemented by the migrator.
2. Preview before writing. With research tools, call `migrate_strategy_source` with the project-relative `path`; it returns the migrated `source`, the original file's `digest`, and three lists: `applied` (rewritten), `skipped` (needs a hand edit, with `suggest`) and `review` (rewritten but the meaning changed). It writes nothing. Save an accepted result with `save_strategy_source` using that `digest`. With a shell, run `bot tool migrate-strategy PATH... --diff` for the same preview, then `--out DIR` (keeps the input) or no flag (in place) to apply, and `--json` to get the machine-readable report. A directory is walked recursively; `.yml` files that carry Banbot config keys are converted with the same rules as `config-upgrade`. The command exits 1 while any `manual` site is left.
3. Point the module at the new Banbot. In `go.mod` require the current `github.com/banbox/banbot` and the `banexg` version it needs, run `go mod tidy`, then `go build ./...` and `go vet ./...` (tests included). Build errors are the remaining work list; the migrator is syntax-only and does not type-check.
4. Fix `skipped` sites by their rule, using the guide. The common ones:
   - `outside-stable-set`: the name is not in the stable SDK surface (`bot tool sdk-imports --json`). Replace it with a stable one, or if it is only a helper, copy the few lines locally. Do not import engine internals into a strategy.
   - Removed globals: `exg.*` and `core.MinStakeAmount` become `s.Facts().Rules()` (tick, lot, minimum notional); `orm.GetExSymbolCur` becomes `s.Feeds().Ref(sym, "").Ins`; `s.Symbol`/`ExSymbol` become `s.Ins`; `Market` becomes `Kind`.
   - `OnWs*`/`OnInfoBar` callbacks merge into `OnData` with a role guard; request structs (`EnterReq`/`ExitReq`) become `s.Enter(side, opts...)`/`s.Exit(...)` options; directions use `strat.Side`.
   - Custom data keeps `DataSeries.Values map[string]any`; never replace it with typed fields. Values may be NULL, so treat a missing value as missing, not zero.
   - Moves the migrator reports but does not rewrite: `orm.ExSymbol` → `orm.Instrument` (`Exchange`→`Scope`, `Market`→`Kind`: `orm.KindPerp`/`KindSpot`); `btime.ToDateStr`/`core.DefaultDateFmt` → `time.UnixMilli(ms).UTC().Format(...)`; `colls.KeysOfMap` → `slices.Collect(maps.Keys(m))`; `strat.Envs[...]` → `s.Feeds().Env(sym, tf)` (or the event's `Env`); `s.Strat.UpdatePairs(...)` → `engine.UpdatePairs(s.Strat, engine.PairUpdateReq{...})`; `banexg/binance` → `banexg/exchanges/binance`; `utils.OpenBrowser` → `cliui.OpenBrowser`.
   - Custom data sources: register with `source.RegisterDataSourceFactory(name, factory)`; a source that needs the exchange implements `BindEnv` and reads it from `env.DataVenue(ins)` instead of the removed global `exg.Default`.
   - Factor and stat-arb code: the old `factor` package is split into `factor/core`, `factor/portfolio`, `factor/inputs`, `factor/store`; stat-arb specs and `Register*` live in `factor/strategies/statarb` and take `runner.Default()` first; `runner.Config` fields are grouped (`DecisionConfig`, `AccountConfig`, `OutputConfig`, `InputConfig`), and composite literals must name the group (promoted fields in literals do not compile). `statistics.BandConfig` → `stat.BandConfig`. Config loading is `config.LoadSpec`/`ParseSpec` then `spec.View()`.
   - Entry points: `entry.RunCmd()` → `cli.RunCmd()`; a package that added commands in `init()` now exposes `Register(app *cli.App)` and `main` calls `app := cli.NewApp(); pkg.Register(app); app.RunCmd()`.
   - Tests that built jobs by struct literal: bind the job to `engine.NewStateWithEnv` (see `strat/examples/examples_test.go`); `Symbol:`→`Ins:`, pass `&strat.DataEvent{...}`, `job.IsWarmUp = x` → `engine.Of(job).SetWarmUp(x)`, `job.SetData` → `engine.Of(job).Eng().SetData`, read pending requests from `engine.Of(job).ExecutionSnapshot()`.
   - Removed with no replacement (say so in the report, do not fake): `banbot/llm`, `biz.RegisterFeaGenerator` (now a method on an explicit `feaserver.DataServer`), `utils.CalcEnvsCorr`, direct `runner.Config.Chunks`/`ArtifactPath` outside banbot (use `InputConfig.HistoricalInput`).
   Keep registered strategy names, parameter names and defaults unchanged so existing configs still resolve.
5. Check behavior, not only compilation. Run the package tests. Validate each config with the strict loader (`bot tool config-upgrade` reports what it still rejects). Preview with `get_strategy_params` that every parameter is still declared.
6. Backtest on a short fixed window with data that is already local (`backtest_preflight` first, then `submit_backtest`; follow `banbot-research`). Compare against the same strategy and config run on the old engine, not against stored results from mixed engine versions. Expected, intended differences: cross-margin free-funds accounting, instrument-rule minimums (lot and min notional), funding on mark notional per settlement, entry time equal to fill time. Anything else, such as a changed signal count or a different first trade, is a porting bug: diff the signals first, then fills.
7. Report per strategy: migrated or not, which sites were fixed by hand, residual `review` items, test and backtest results with the window used, and the gaps that could not be ported with the precise reason. Never present an unported strategy as migrated.
