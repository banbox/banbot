---
title: "data Package"
---

`data` manages historical replay, live ingestion, subscription requirements, and source lifecycles, split into sub-packages by responsibility: `data/source` (`DataSource`, the catalog and built-in sources: the extension point for custom data), the root `data` (`RuntimeDeps`, the feeder core `SeriesFeeder`/`DBSeriesFeeder`/`TfSeriesLoader`/`FeederSet`, `BarWindowCache`, `QuerySeries`), `data/replay` (`HistProvider`, `HistSeriesFeeder`, trade replay), `data/live` (`LiveProvider`, `SeriesWatcher`, subscription installation), `data/spider` (`LiveSpider`, `SeriesMsg`/`NotifySeries`), `data/fundamentals` (fundamentals sync) and `data/pipeline` (bar assembly). Type names below carry no package prefix. Providers, feeders, and watchers carry `orm.DataSeries`; both standard K-line fields and extension fields use `Values map[string]any`. `FnDataSeries` and `FuncEnvEnd` are `func(*orm.DataSeries)`.

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

## Generic Time-Series Data

### DataSource and DataSink

```go
type DataSink interface {
    Emit(sub *orm.Subscription, rows []*orm.DataRecord) error
}
type DataSource interface {
    Info() *orm.SeriesInfo
    FetchHistory(ctx context.Context, sub *orm.Subscription, startMS, endMS int64) ([]*orm.DataRecord, error)
    SubscribeLive(ctx context.Context, subs []*orm.Subscription, sink DataSink) error
}
```

`strat.DataSub` is an alias of `orm.Subscription`; function-source callbacks may use it. `FetchHistory` returns records with real intervals for `[startMS,endMS)`; do not invent records to cover unqueried ranges. Emit live batches through `sink.Emit`. Omitting a live function does not enable automatic polling.

Return an error when a fetch fails. Empty rows with nil mean the interval was genuinely queried and contains no data; it may be recorded as covered. Confusing these outcomes prevents later backfill. Keep the Info definition and base timeframe stable after registration.

### PagedHistorySource

```go
type PagedHistorySource interface {
    FetchHistoryPage(ctx context.Context, sub *orm.Subscription,
        startMS, endMS int64, limit int) ([]*orm.DataRecord, error)
}
```

Each page must have strictly increasing timestamps within `[startMS,endMS)` and at most limit rows. An empty page ends the range. `ReadSourceHistory` validates pages before passing them to the consumer. With PageBytes enabled, a source without this interface fails before fetching the entire range; without it, full-range `FetchHistory` remains available. Adapters must still bound network responses and decoder buffers themselves; a page budget is not a process memory limit.

### DataSourceCatalog

`NewDataSourceCatalog()` creates an independent registry. `RegisterDataSource` registers an instance; `RegisterDataSourceFactory(name, factory)` registers a factory for independent instances; `RegisterFuncDataSource(info, fetch, subscribe)` registers a function-source factory automatically. Source names are unique within each catalog.

Package-level `RegisterDataSourceFactory` / `RegisterFuncDataSource` only fill a process-wide static definition table (a duplicate name returns an error); each Runtime builds its own catalog, source instances and status from those definitions with `RuntimeCatalogFromRegisteredSources()`. Register a factory for a complex source and return a fresh instance each time so stopping one task does not stop another.

`GetDataSource`, `ListDataSources`, and `ListDataSourceStatus` are catalog methods and reflect only the owning task's sources; on-demand backfill uses `(*DataSourceCatalog).EnsureSeriesRange(ctx, repo, src, sub, startMS, endMS)`.

### Built-in Sources

`funding_rate`, `open_interest`, `mark_kline`, `index_kline`, `premium_kline`, and the daily reference series `yield_curve`, `swap_rate` and `fx_rate` are registered by the data package through `RegisterDataSourceFactory` at process initialization; custom sources cannot use these names. Constructors are `NewFundingRateDataSource(env Env) *FundingRateDataSource`, `NewOpenInterestDataSource(env) *OpenInterestDataSource`, and `NewMarkKlineDataSource`, `NewIndexKlineDataSource`, `NewPremiumKlineDataSource`, which return `*PriceKlineDataSource`; the reference series have the type `*RefSeriesSource` and are created through the registry only. `env` (implemented by `data.RuntimeDeps`) supplies the network switch, markets, and storage; sources that implement `EnvBinder` are bound to their task by `(*DataSourceCatalog).BindEnv(env)`. See [Custom Time-Series Data](../guide/custom_data.md#built-in-data-sources) for fields, timeframes, and markets.

### SeriesRuntime / SeriesPlan

Traditional TS tasks use `NewSeriesRuntime(env, sink)` and `Plan/Ensure/Apply/ActivateNew` to collect non-primary K-line subscriptions, fill coverage, and activate new sources. `HistSeriesFeeder` replays independent series with K-lines in visibility order. `ThirdPartySeriesBootstrap` is a compatibility alias of `SeriesPlan`.

### SubscriptionPlan

Both engines use `DataSourceCatalog.CompileSubscriptionPlan(ctx, requests, options)` to merge `(source,sid,timeframe)` requirements, preserving consumer required/freshness/warmup requirements, unioning field projections, and taking the maximum warmup.

```go
type SubscriptionPlanOptions struct {
    Namespace string
    AnchorMS, EndMS int64
    PageRows, PrefetchRows int
    PageBytes int64
    RequireManagedLive bool
}
```

`Streams/Subscriptions/SourceMetadata/BudgetReport` expose plan views; `Bootstrap(ctx, repo)` fills history. PageBytes bounds decoded input pages, not process heap memory. Event streams use `FrequencyEvent` and `TimeFrame: "event"`; count-based warmup requires `ObservationWarmupSource.WarmupStart`, rather than multiplying observations by an invented interval.

### Live Installation

`live.PrepareLivePlan(ctx, catalog, plan, sink)` prepares independent subscriptions, warmup, and startup buffering and returns a `*SubscriptionInstallation`; its methods `Activate() error` activates them and `CommitPrepared(commit func() error) error` supplies a commit callback boundary. `live.InstallLivePlan(ctx, catalog, plan, sink)` prepares and activates. Sources requiring managed live operation implement `ManagedLiveSource.SubscribeManaged` and return an independent handle with `Stop()` and `Join() error`; `LiveSourceErrors` can report asynchronous failure.

Startup buffering preserves Values fields, types, and NULL/absent-key distinctions. Do not mutate inputs concurrently after passing them to the sink. Required-source failure, budget overflow, or cancellation fails installation; optional-source failure can instead degrade the installation, so inspect its status. Stop managed subscriptions with `Stop`, then `Join` to wait for producers and admitted callbacks; a callback must not wait for itself. Managed handles use `Stop()` / `Join() error`, unlike `LiveProvider.Stop() *errs.Error` / `Join()`.

## Providers and Feeders

| Current type | Responsibility |
| --- | --- |
| `Feeder` / `SeriesFeeder` | Multi-period input, warmup, aggregation, and callbacks for one symbol |
| `DBSeriesFeeder` | Database replay batches advanced with `GetBatch/RunBatch/CallNext` |
| `TfSeriesLoader` | Reads and seeks one symbol/timeframe |
| `HistSeriesFeeder` | Historical replay of an independent source |
| `HistProvider` | Owns historical feeders and advances by end time |
| `LiveProvider` | Owns live feeders and a `SeriesWatcher` |

Interfaces are `IDataFeeder`, `IHistFeeder`, and `IHistDataFeeder`. Main constructors:

```go
NewSeriesFeeder(deps *RuntimeDeps, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error)
NewDBSeriesFeeder(deps *RuntimeDeps, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error)
NewHistProvider(deps *RuntimeDeps, callBack FnDataSeries, envEnd FuncEnvEnd,
    getEnd FnGetInt64, showLog bool, pBar *cliui.StagedPrg) (*HistProvider, *errs.Error)
NewLiveProvider(deps *RuntimeDeps, callBack FnDataSeries, envEnd FuncEnvEnd) (*LiveProvider, *errs.Error)
```

Providers, feeders and watchers have constructors taking only `*data.RuntimeDeps`; callers must handle the initialization errors they return. Provider subscriptions are keyed by sid: `SubWarmPairs(items map[int32]map[string]int, delOther bool)` (sid → timeframe → warmup bars) and `UnSubPairs(sids ...int32)`, plus `LoopMain`; live resources support `Stop/Join`. `Feeder.CallBack` and `Feeder.OnEnvEnd` both receive DataSeries; the pending value is kept in `pipeline.BarAssembler.WaitBar` (`*orm.DataSeries`, reached through `Feeder.States`).

`RuntimeDeps` embeds the task's shared `*rtenv.Env` (`Core`, `Clock`, `Config`, `Symbols`, `Storage`, `Markets`) and adds `Market`, `Strategies`, `Catalog` and so on; a Runtime builds it with `data.NewRuntimeDeps(env, ...)`. Data is read per instrument from the data venue of its market: `deps.For(ins)`, `deps.ForSymbol(symbol)` and `deps.ForMarket(market)` return the dependency view scoped to that market (`Exchange` is the market's data venue) and share every other service of the task. `deps.IsReference(ins)` reports an instrument outside every market of the task: it is read as reference data only, never drives the backtest clock and cannot be traded.

Strategy authors normally declare `OnDataSubs` and `OnData` without creating providers manually. `DataHub` belongs to the `strat` package and is owned by the job; there is no `data.DataHub` type.

Built-in K-lines read the smallest physical period and aggregate derived periods. Merged projections pass extension fields through the same Values map. Storage enrichment fills absent keys without overwriting explicit NULL. Aggregation follows field rules, and adjustment changes only supported fields without dropping custom fields. For different time ranges, create separate providers or read through `Store.GetSeriesFields` of `orm/series`.

## Spider and Watcher

`LiveSpider` manages one `Miner` per (data venue, venue market type), collecting, storing, and broadcasting data. The current message is `NotifySeries{TFSecs, Interval, Rows []*orm.DataSeries}`; `SeriesMsg` embeds it and adds `Sid/Market/Stream`: `Sid` is the instrument's sid (consumers resolve the instrument from it), `Market` is the label of the instrument's market (empty outside every market), and `Stream` is the spider stream the message came from (`"ohlcv"` carries closed source bars of the spider's own timeframe, which live ingestion turns into feeder bars; anything else or empty is delivered as is). The storage task is `SaveSeries`.

`NewSeriesWatcher(deps, addr)` creates the task's TCP client, with `OnDataMsg func(*SeriesMsg)` receiving series. `WatchJobs(exgName, marketType, jobType string, jobs ...WatchJob)` subscribes; `WatchJob{Ins, Symbol, TimeFrame, Since}` names the instrument with `Ins`: every job is subscribed with the data venue and venue market type of the market that serves its instrument, so one task can watch several markets. Leave `exgName`/`marketType` empty to decide per job; when given, a job of another identity is rejected. `UnWatchJobs(exgName, marketType, jobType string, sids []int32)` cancels them. Spider/Watcher send complete Rows through BanIO. Network payloads use JSON, which does not guarantee integer widths or arbitrary Go types inside maps survive automatically. Strictly typed sources need a schema and decode validation.

## Calendars, Fundamentals, and Reference Data

- `data.EnsureCalendars(deps, instruments) *errs.Error` loads the trading calendars the task needs into `deps.Symbols.Calendars()`. A backtest requires the calendars to cover the configured time range and returns an error otherwise; a live task loads a window around the current time and may call it again periodically to extend it. Instruments that trade around the clock need no calendar.
- `fundamentals.EnsureFundamentals(ctx, deps, instruments, statements, nowMS) int` syncs due fundamentals through the data venue of each instrument's market and returns how many instruments gained rows. It is best effort and never fails a task; nothing is downloaded when `FundamentalsDownloadAllowed(deps)` is false. `fundamentals.DownFundamentals(ctx, deps, instruments, FinDownOptions) (*FinDownReport, *errs.Error)` is the explicit download form (`bot series fin-down`) and returns an error when the network is disabled. A live task starts a `FinScheduler` on its first fundamentals load: once per day for each market, `FinSyncDelayMS` (30 minutes) after that market's last session close.
- `source.SyncReferenceData(ctx, storage, catalog, markets, RefSyncOptions) (*RefSyncReport, *errs.Error)` syncs reference data from the data venues of the markets: group membership (`Groups`, `GroupKinds`), yield curves (`Curves []RefCurve`), FX rates (`FXPairs []RefFXPair`) overnight financing rates (`SwapRates`) and bond terms (`Bonds`, stored as `bond_info`). A failed item does not stop the others; `report.Failed()` returns the failed items. The matching command is `bot series ref-sync`.

## Data Tools

`fsx.FindPathNames` and `fsx.ReadZipCSVs` handle files; the offline tools live in the `cli/tool/offline` package: `offline.RunFormatTick/Build1mWithTicks` handle trades and `offline.CalcFilePerfs` analyzes files. See [Custom Time-Series Data](../guide/custom_data.md) for storage and registration and [Factor API](factor.md) for native factor graphs and backtest/live composition.

Use `bot series list` to inspect registered definitions and `bot series down --tables funding_rate --pairs BTC --timerange 20240101-20250101` for explicit backfill. Here `--tables` selects source names; this CLI does not support event timeframes. See [Series Tools](../advanced/kline_tools.md) for K-lines and coverage repair.
