---
title: "orm Package"
---

The orm package provides database access and data model definition functionality.

**Package layout**: the root `orm` package holds only the runtime model and pure logic (`DataSeries`, `DataRecord`, `SeriesInfo`, `Instrument`, `Subscription`, `BarFamily`, `FactorLine`, ...); the implementation lives in sub-packages: `orm/storage` (`Storage`, `Queries`, `Backend`), `orm/catalog` (`Catalog`, `SIDAllocator`, instrument sync), `orm/series` (`SeriesStore`/`SeriesRepo`, K-line reads/writes, sranges), `orm/adjust` (factor-line and corporate-action storage), `orm/download` (historical download, backfill and auto-fetch reads, corporate-action sync), `orm/refdata` (membership, reference series, FX), `orm/fin` (fundamentals), `orm/calendarstore` (calendar storage), `orm/roll` (roll rules) and `orm/archive` (import/export), `orm/readmodel` (read-only catalog and coverage contract), `orm/sqlitex` (local SQLite helper databases). The `(q *Queries)` methods in the signatures below are methods of the `Store` view of the matching sub-package: `series.On(q).Read(...)`, `catalog.On(q).AddInstruments(...)`, `adjust.On(q).GetFactorLine(...)`, `download.On(q).AutoFetchSeries(...)`; `On(q)` is a zero-cost wrapper of `*storage.Queries`.

## Runtime Storage and Instrument Catalog

Explicit runners inject `storage.Storage` and `catalog.Catalog` into a Runtime. Storage is an explicit connection and backend-capability dependency, while Catalog keeps the task's own instrument catalog (the in-memory view of the instrument master), subscriptions, and recovery directory; the entry point that creates shared external resources is responsible for closing them. orm has no process-wide default storage, connection pool or SeriesStore: every entry point that needs storage takes a `*storage.Storage` (or a `Catalog` bound to one) explicitly.

## Important Structures

### AdjFactor
One stored point of an instrument's adjustment line (table `adj_factors`, `adj_factors_q` on QuestDB): the state from `StartMs` until the next point.

Fields:
- `Sid int32` - Instrument sid
- `SubID int32` - sid of the contract a continuous series trades from `StartMs`; 0 for ordinary instruments
- `StartMs int64` - Ex time or roll time (UTC milliseconds)
- `Factor float64` - Cumulative backward price factor
- `Share float64` - Cumulative share factor; 1 when unknown

### Trading calendar
`(s *Instrument) Calendar() *calendar.Calendar` returns the trading calendar of the instrument; a nil instrument, one that trades around the clock, and one that no catalog has published return `calendar.FullDay`. `(s *Catalog) Calendar(ins *Instrument)` also works for instruments that were not published by that catalog.

### Instrument
One version of an instrument in the instrument master. Identity is `(Scope, Symbol)`: for a listed instrument `Scope` is the ISO 10383 MIC of the listing exchange, otherwise (crypto, OTC) it is the venue id (such as `binance`), and custom or abstract instruments use `ScopeCustom` (`custom`). The same listed instrument reached through several venues is one `Instrument` with one `ID`.

Fields:
- `ID int32` - sid, allocated once per `(Scope, Symbol)`
- `Ver int64` - Version effective time (UTC microseconds); 0 means not persisted yet
- `Symbol string`, `Scope string` - Identity
- `Asset string` - Asset class (banexg `Asset*`: crypto/stock/etf/index/future/forex/cfd/bond); empty means crypto
- `Kind string` - Contract form: `KindSpot`/`KindPerp`/`KindFuture`/`KindOption`; empty means spot
- `Inverse bool` - Whether it is an inverse (coin-margined) contract
- `Product string` - Product root of derivatives
- `Base`, `Quote`, `Settle string` - Base, quote, and settlement currencies (fields, never parsed from the symbol)
- `Multiplier`, `Tick`, `TickLadder`, `Lot`, `MinQty`, `Fractional`, `MarginRate`, `MaxLeverage`, `Maker`, `Taker` - Trading rule facts
- `ListMs`, `DelistMs`, `Expiry int64`, `Strike float64`, `OptType string`, `UnderlyingSid int32` - Listing, delisting, expiry, and option information
- `CalendarID`, `TZ string` - Trading calendar and time zone
- `Status string` - Special status; empty means normal
- `RuleOverrides string` - The instrument's own rule overrides (JSON)
- `Combined bool` - Whether it's a combined instrument
- `AggRules string` - JSON aggregation rules for custom fields
- `Rules InsRules`, `Fees InsFees`, `Margin rule.SpecMargin` - Remaining rule, fee, and margin facts (JSON columns)

Methods: `Key()` returns `scope:symbol`; `IsContract()` reports whether it is a contract (perp/future/option); `Spec()` rebuilds the `rule.Spec`; `ToShort()` returns the display name; `BarFamily()` and `BarTable(timeFrame)` return the bar family and physical table; `Calendar()` returns the trading calendar; `VerTime()` returns the version time; `Clone()`, `SameFacts(o)`; the market type string is needed only at the banexg boundary (`market.MarketTypeOf(kind, inverse)`); everything else uses `Asset`, `Kind`, `Inverse` and the market label (`Catalog.MarketLabel(ins)`).

The master is append-only by version: a new version is written only when a persisted fact changes, and the sid stays the same. `NewInstrument(venueID string, info *banexg.ExgInfo, market *banexg.Market) (*Instrument, error)` builds an instrument from an exchange market (`ID` and `Ver` unset).

### SymbolAlias
Maps an instrument id in some source's own spelling to its sid.

Fields:
- `Sid int32` - Instrument sid
- `Source string` - Source; a venue's alias uses the venue id
- `RawID string` - The source's own code; a venue's alias uses the venue's symbol
- `StartMs`, `EndMs int64` - Valid interval `[StartMs, EndMs)`; `EndMs` 0 means open-ended

### Bar families (BarFamily)
K-lines are stored in a table family chosen by asset form. The physical table is `bar_<family>_<tf>` (`BarTable(family, timeFrame)`), and the stored timeframes are `1m`, `5m`, `15m`, `1h`, `1d` (`StoredKlineTimeframes()`). Besides `open/high/low/close/volume`, each family has its own columns:

| Family | Instruments | Extra columns |
| --- | --- | --- |
| `crypto` (`BarFamilyCrypto`) | Crypto assets, and instruments without an `Asset` | `quote`, `buy_volume`, `trade_num` |
| `stock` (`BarFamilyStock`) | Stocks, ETFs, indices | `amount`, `pre_close`, `limit_up`, `limit_down` |
| `future` (`BarFamilyFuture`) | Futures, and stock/ETF/index options | `amount`, `oi`, `settle`, `pre_settle` |
| `bond` (`BarFamilyBond`) | Bonds | `amount`, `pre_close`, `limit_up`, `limit_down`, `yield`, `accrued` |
| `fx` (`BarFamilyFX`) | Forex, CFDs | none |

`BarFamilyFor(asset, kind string) *BarFamily` and `Instrument.BarFamily()` return the family of an instrument, and `Instrument.BarTable(timeFrame)` its physical table; `BarFamilies()`, `BarFamilyByName(name)`, `ParseBarTable(table)`, `IsBarTable(table)`, `BarTables(timeFrame)`, and `StoredBarTables()` enumerate and parse. Each `BarField` in `BarFamily.Fields` gives the column name, type (`float`/`int`), aggregation rule `Agg` (first/max/min/last/sum), and adjustment scale `Adj` (`AdjScalePrice`/`AdjScaleVolume`/`AdjScaleNone`). `oi` and `settle` are written on the daily bar of their day only; `pre_close`, `limit_up`, `limit_down`, `settle`, `pre_settle`, and `oi` come from the venue's price-limit and settlement capabilities (`EnrichBars`), not from the K-line itself. Column name constants: `FieldAmount`, `FieldPreClose`, `FieldLimitUp`, `FieldLimitDown`, `FieldSettle`, `FieldPreSettle`, `FieldYield`, `FieldAccrued`, `FieldOpenInterest`.

### InsKline
candlestick insertion task structure, used to manage candlestick data insertion operations.

Fields:
- `Sid int32` - Instrument sid
- `Timeframe string` - Time period
- `Ts time.Time` - Task creation time
- `StartMs int64` - Start timestamp (milliseconds)
- `StopMs int64` - End timestamp (milliseconds)

### SRange
Time-series coverage range structure, used to record covered or confirmed no-data ranges for K-lines and custom series.

Fields:
- `Sid int32` - Instrument sid
- `Table string` - Physical time-series table name
- `Timeframe string` - Time period
- `StartMs int64` - Start timestamp (milliseconds)
- `StopMs int64` - End timestamp (milliseconds)
- `HasData bool` - Whether this range contains valid data

### KlineUn
Unfinished candlestick data, containing raw values before the period closes.

Fields:
- `Sid int32` - Instrument sid
- `StartMs int64` - Start timestamp (milliseconds)
- `StopMs int64` - End timestamp (milliseconds)
- `ExpireMs int64` - Expiration timestamp for unfinished K-lines (milliseconds)
- `Timeframe string` - Time period
- `Open float64` - Opening price
- `High float64` - Highest price
- `Low float64` - Lowest price
- `Close float64` - Closing price
- `Volume float64` - Trading volume
- `Quote float64` - Quote volume
- `BuyVolume float64` - Taker buy volume
- `TradeNum int64` - Number of trades

### InfoKline
candlestick data structure with additional information.

Fields:
- `PairTFKline *banexg.PairTFKline` - Base candlestick data
- `Sid int32` - Instrument sid
- `Adj *AdjInfo` - Price adjustment information
- `IsWarmUp bool` - Whether it's warm-up data

### Continuous-futures roll table
An instrument with `Instrument.Combined` is read segment by segment from the contract of each point of the roll table in `adj_factors` (`sub_id` = the segment's contract sid, `factor` = cumulative backward adjustment factor); rows carry `Adj.Instrument` = that contract. The table is derived from the stored per-contract daily bars (`(q *Queries) SyncRollTable(ctx, cont *Instrument, rule RollRule) (*RollSyncResult, *errs.Error)`: append-only, never rewrites stored points, conflicts are reported in `RollSyncResult.Conflicts`) or from the venue (`SyncRollTableFromVenue(ctx, cont, fetcher banexg.ContractChainFetcher, params)`: appends the main contract the venue currently names). The `Kind` of `RollRule{Kind, Rank, LeadDays, ExpiryDays}` is `RollKindLead` (`lead`, the default), `RollKindCalendar` (`calendar`), or `RollKindVenue` (`venue`). `Catalog.ContractsOf(cont)` returns the dated contracts of a continuous instrument, `Catalog.RollRuleOf(ins)` its rule, and `(q *Queries) MappedContract(ctx, cont, atMS)` the contract in effect at a time. Price ratios reuse the adjustment machinery: `factor_new = factor_old x closeOld/closeNew`, honouring `markets.<label>.adjust`; additive/panama is not supported. Config and strategy behaviour: [continuous futures](../guide/strat_custom.md#continuous).

### AdjInfo
Price adjustment information structure, containing detailed information about price adjustments.

Fields:
- `*Instrument` - Instrument information (embedded)
- `Factor float64` - Cumulative backward factor of the segment
- `Share float64` - Cumulative share factor of the segment
- `CumFactor float64` - Price ratio applied to the row
- `VolFactor float64` - Quantity ratio applied to the row
- `StartMS int64` - Start timestamp (milliseconds)
- `StopMS int64` - End timestamp (milliseconds)

### KlineAgg
candlestick data aggregation configuration structure, used to manage candlestick aggregation for different time periods.

Fields:
- `TimeFrame string` - Time period
- `MSecs int64` - Period in milliseconds
- `AggFrom string` - Aggregation source
- `AggStart string` - Aggregation start time
- `AggEnd string` - Aggregation end time
- `AggEvery string` - Aggregation interval
- `CpsBefore string` - Completion deadline
- `Retention string` - Data retention time

### SeriesInfo, DataRecord, and DataSeries

`SeriesInfo{Name, TimeFrame, Binding}` describes the source, timeframe, and physical table. `SeriesBinding` contains `Table/TimeColumn/EndColumn/SIDColumn/Fields`; omitted SIDColumn defaults to `sid`. `NewSeriesInfo` uses `ts/end_ms/sid` and the table name `<name>_<timeframe>` (just `name` when the timeframe is empty). Logical field types are `float/int/string/bool/json`.

```go
type DataRecord struct {
    Sid int32
    TimeMS, EndMS int64
    Closed bool
    Values map[string]any
}
type DataSeries struct {
    Source string
    Sid int32
    TimeMS, EndMS int64
    TimeFrame string
    Closed, IsWarmUp bool
    Values map[string]any
    Ins *Instrument
    Adj *AdjInfo
}
```

DataRecord stores rows; DataSeries carries backtest/live events. Times are milliseconds with `[TimeMS,EndMS)` intervals. Values retain concrete Go types and explicit nil; map lookup distinguishes NULL from an absent key. Storage writes declared schema columns only: int normalizes to int64, float to float64, and JSON uses database encoding. Fixed-column round trips cannot reconstruct original absent keys or every Go type.

Database NULL is read as a present key with a nil value. Full K-line row writes zero-fill an absent key only for the columns a family declares as zero-filled (`quote`/`buy_volume` as 0.0 and `trade_num` as 0 in the crypto family); other absent fields become NULL. Explicit nil does not trigger these missing-key defaults. Undeclared generic-series fields are not persisted.

### Subscription

`orm.Subscription` is an engine-independent dependency; `strat.DataSub` is its alias. Source, Ins, and TimeFrame identify the stream, WarmupNum sets warmup observations, Fields selects raw columns, and SeriesFields selects derived numeric history.

- Frequency defaults to `FrequencyBar`. Irregular data uses `FrequencyEvent` with `TimeFrame: "event"`; K-lines cannot use event frequency.
- Projection defaults to `ProjectionDefault`, or `ProjectionSelected` when Fields are provided. `ProjectionAll` requests all fields. default/all cannot include Fields, and selected requires fields.
- `NormalizeSubscription` validates declarations and requires a valid Ins/SID. Events still need a capable reader, and count-based warmup requires the source to implement `ObservationWarmupSource`.

`StreamKey{Source,SID,TimeFrame}` identifies a stream without a consumer or account. A strategy subscription template can omit Ins; the job fills it before normalization.

### SeriesStore and BoundSeriesStore

```go
store := series.NewSeriesStore(series.NewSeriesRepo(storage))
rates := store.Bind(info, target)
if err := rates.WriteBatch(ctx, rows); err != nil { // []*orm.DataRecord
    return err
}
events, err := rates.Read(ctx, startMS, endMS, limit) // []*orm.DataSeries
if err != nil {
    return err
}
_ = events
```

The snippet assumes initialized Storage, schema, target, ctx, and time bounds. `Bind` retains definition/target pointers without I/O. Supply info/target on SeriesStore, or omit them on the bound store:

| Method | Purpose |
| --- | --- |
| `Ensure` | Ensure schema |
| `Write/WriteBatch` | Write one/batched persistent rows |
| `WriteSeries/WriteSeriesBatch` | Write runtime events |
| `Read` | Read DataSeries |
| `Missing/FillMissing` | Find gaps and fetch missing data |
| `Coverage/UpdateCoverage` | Coverage and confirmed no-data ranges |
| `Delete` | Delete a time range |

`NormalizeDataRecords` skips nil rows, fills Sid=0, rejects foreign SIDs/invalid intervals, and sorts. `RecordToSeries` normalizes source and borrows Values; `RecordsToSeries` skips nil rows. `SeriesToRecord` and `CloneWithExSymbol` do not recursively clone ownership; asynchronous queues must isolate mutable input. `WithSeriesReadByteLimit` bounds decoded pages, not process RSS.

### KLineSeriesStore and K-Line Field Reads

Independent SeriesStore writes complete records. `NewKLineSeriesInfo` / `NewKLineSeriesStoreWithStorage(info, storage)` define/write extension columns on existing K-lines. `Write(ctx,target,rows)` updates existing `(sid,time)` rows in the family table of the target instrument and fails when a target K-line is missing; `Read(ctx,target,startMS,endMS,limit)` reads them, and `EnsureFor(ctx,target)` adds the extension columns to that instrument's family. An extension's Name is a label, not an independent source; subscribe with `Source: "kline"`.

`GetSeries/AutoFetchSeries` return `([]*AdjInfo, []*DataSeries, *errs.Error)`: adjustment info plus unadjusted raw-price series; explicit Queries provide `GetSeriesFields`, `Read`, and batched projections. Omitting fields reads the default K-line fields; an explicit field list selects the projection. Feeders and callbacks retain Values. GetOHLCV/AutoFetchOHLCV below are default K-line compatibility views and cannot transport arbitrary extension columns.

Common field-read signatures are below (`q` belongs to the selected Storage and binds task options through `WithKlineRuntimeOptions`; `limit=0` does not bound rows, so page large requests by time window):

```go
func (q Store) Read(ctx context.Context, req ReadRequest) ([]*DataSeries, *errs.Error)
// Store is series.On(q); ReadRequest{Ins, TimeFrame, Fields, StartMS, EndMS, Limit, WithUnfinished, Raw, Order}
func (q Store) GetSeriesFields(ctx context.Context, exs *Instrument, timeframe string, fields []string,
    startMS, endMS int64, limit int, withUnFinish bool) ([]*AdjInfo, []*DataSeries, *errs.Error)
```

Writes use `series.On(q).Insert(ctx, InsertRequest{TimeFrame, Ins, Rows, AggBig})`; with `Ins` the written range is registered, without it (`Sid` only) just the rows are written.

Pass the required field list to read extension columns. DataSeries queries return raw prices with Adj metadata; they do not apply adjustment automatically. Do not convert to `banexg.Kline` and back when custom fields must be retained.

### Built-in Series Definitions and Constants

The built-in sources expose their source names, default timeframes, and fields as exported constants and constructors for subscriptions and direct reads/writes:

| Name | Description |
| --- | --- |
| `SeriesSourceKline`, `SeriesSourceMarkKline`, `SeriesSourceIndexKline`, `SeriesSourcePremiumKline`, `SeriesSourceFundingRate`, `SeriesSourceOpenInterest` | Source names: `kline`, `mark_kline`, `index_kline`, `premium_kline`, `funding_rate`, `open_interest` |
| `DefaultPriceKlineTF`, `DefaultFundingRateTF`, `DefaultOpenInterestTF` | Default timeframes `1m`, `8h`, `5m` |
| `SeriesSourceBondInfo`, `SeriesSourceFXRate`, `SeriesSourceYieldCurve`, `SeriesSourceSwapRate` | Reference series sources: `bond_info`, `fx_rate`, `yield_curve`, `swap_rate` |
| `SeriesSourceFinIncome`, `SeriesSourceFinBalance`, `SeriesSourceFinCashflow`, `SeriesSourceFinValuation` | Fundamentals sources: `fin_income`, `fin_balance`, `fin_cashflow`, `fin_valuation` |
| `FieldOpenInterest`, `FieldOpenInterestValue`, `FieldTopLSPosRatio`, `FieldTopLSAccRatio`, `FieldGlobalLSRatio`, `FieldTakerLSVolRatio` | `open_interest` field names `oi`, `oi_value`, `top_ls_pos_ratio`, `top_ls_acc_ratio`, `global_ls_ratio`, `taker_ls_vol_ratio` |

```go
NewSeriesInfo(name, timeFrame string, fields []SeriesField) *SeriesInfo
series.NewKLineSeriesInfo(name, timeFrame string, fields []SeriesField) *SeriesInfo
NewFundingRateSeriesInfo(timeFrame string) *SeriesInfo
NewOpenInterestSeriesInfo(timeFrame string) *SeriesInfo
NewPriceKlineSeriesInfo(source, timeFrame string) *SeriesInfo
NewIndexKlineSeriesInfo(timeFrame string) *SeriesInfo
NewPremiumKlineSeriesInfo(timeFrame string) *SeriesInfo
refdata.NewBondInfoSeriesInfo() *SeriesInfo
refdata.NewFXRateSeriesInfo() *SeriesInfo
refdata.NewYieldCurveSeriesInfo() *SeriesInfo
refdata.NewSwapRateSeriesInfo() *SeriesInfo
```

The `New*SeriesInfo` constructors that take a timeframe use the source's default timeframe when given an empty one. Timeframe and field helpers: `OpenInterestTimeFrames()`, `IsOpenInterestTimeFrame(tf)`, `PriceKlineTimeFrames()`, `IsPriceKlineTimeFrame(tf)`, `IsPriceKlineSource(source)`, plus `DefaultOpenInterestFields()` returning default field names and `OpenInterestSeriesFields()`, `PriceKlineSeriesFields()` returning field definitions.

`RegisterFieldAggRule(field, rule string) bool` registers a default aggregation rule name for a field (used when `Instrument.AggRules` has no override); `RegisterAggRule(name string, fn AggRuleFunc) bool` registers a custom rule. Both return false for empty arguments or, for the former, an unknown rule.

### Aggregation and Adjustment

`ResampleSeriesRecords` and `ResampleDataSeries` aggregate fields. `Instrument.AggRules` holds JSON field rules; `RegisterAggRule` adds custom rules. Supported rules include first/last/min/max/sum/avg/mid; unconfigured extension fields use last. first/last retain the selected raw value; numeric rules convert types and apply rule-specific NULL/missing-field validation. An aggregate is not a complete copy of input.

`SeriesOHLCV`, `DataSeries.OHLCV`, and `AsKline` are local compatibility views, not replacements for Values. Feeder adjustment runs when a bar enters the feeder (`markets.<label>.adjust`: none/pre/post; the default pre is dynamic forward adjustment, the newest bar is the raw price). An adjusted row is a copy: price fields are multiplied by the price ratio, quantity fields are converted by the share factor, amount fields and all other fields keep their values. The class of a field comes from the bar family column definition and `orm.RegisterFieldAdjRule`; `Values["factor"]` holds the applied price ratio (absent means 1). Extension columns without a registered rule keep their values.

### QuestDB WAL

Successful INSERT/CTAS may still be unreadable. Dependent flows wait for expected rows, timestamps, ranges, or counts; timeouts retain recovery markers. Verify the replacement table snapshot before a swap; never DROP the old table based on one empty read. Same-process metadata read-after-write should use targeted visibility waits or owner-local caches/locks.

See [Custom Time-Series Data](../guide/custom_data.md) and [Database](../guide/database.md).

## Database Connection Related

### OpenStorage
`storage.OpenStorage` opens a caller-owned connection pool (`*Storage`) from a database config without modifying package-level globals. When a local QuestDB is unreachable it only starts an installed one and otherwise returns `core.ErrStorageBackendMissing` (`storage_backend_missing`); installation is only `storage.InstallQuestDB` (`bot tool install-questdb`).

Parameters:
- `ctx context.Context` - Context object
- `dbCfg *config.DatabaseConfig` - Database configuration
- `dataDir string` - Data directory, used to compute the storage identity
- `opts ...StorageOption` - Optional storage options, e.g. `storage.ReadOnly()` to open read-only

Returns:
- `*Storage` - Storage object; call `Close` when done
- `*errs.Error` - Error information

### Storage.EnsureSchema
`(s *Storage) EnsureSchema(ctx, dbCfg, steps []RefSchemaStep)`: when `dbCfg.AutoCreate` is true, run the QuestDB or TimescaleDB schema initialization/migrations for the storage backend. Within one process each storage identity is migrated successfully at most once, and failures can be retried. `OpenStorage` does not create tables; the command-line runtime entry calls this right after opening storage.

Parameters:
- `ctx context.Context` - Context object
- `dbCfg *config.DatabaseConfig` - Database configuration
- `steps []RefSchemaStep` - Reference-table schema steps; the runtime passes `schemas.RefSteps()`

Returns:
- `*errs.Error` - Migration error information

### Storage.Conn
`(s *Storage) Conn(ctx context.Context) (*Queries, *pgxpool.Conn, *errs.Error)` gets a database connection and query object from that storage; `(s *Catalog) Conn(ctx)` also returns a query handle bound to the catalog.

Parameters:
- `ctx context.Context` - Context object for controlling request lifecycle

Returns:
- `*Queries` - Database query object (`orm/storage`)
- `*pgxpool.Conn` - Database connection object
- `*errs.Error` - Error information

### sqlitex.Registry.Open
`(r *Registry) Open(ctx, src *Source, path string, write bool, timeoutMs int64) (*TrackedDB, *errs.Error)` in `orm/sqlitex` opens a local banbot SQLite auxiliary database (`Source{Name, Schema, Probe, Reapply}` describes the database's DDL). It is only used for local auxiliary state; market and generic time-series data use the configured QuestDB or TimescaleDB (`OpenStorage`).

Parameters:
- `src *Source` - Database kind (name and schema)
- `path string` - Database file path
- `write bool` - Whether writable
- `timeoutMs int64` - SQLite busy timeout and connection hold timeout in milliseconds; an error is logged if the handle is not `Close()`d in time

Returns:
- `*TrackedDB` - A tracked connection handle embedding `*sql.DB`; call `Close()` when done (it does not close the shared underlying pool, which belongs to the `Registry` and is released by `Registry.Close()`)
- `*errs.Error` - Error information

### NewDbErr
`storage.NewDbErr` creates a database error object.

Parameters:
- `code int` - Error code
- `err_ error` - Original error

Returns:
- `*errs.Error` - Formatted error information

## Exchange Related

### LoadMarkets
`catalog.LoadMarkets(state *Catalog, exchange banexg.Venue, reload bool, load MarketLoad)` loads the exchange markets: from the configured market snapshot when the venue has one, else from the exchange; contract venues that return nothing are reloaded for the symbols the catalog already knows. `state` may be nil (no catalog involved). `MarketLoad{Config, DataDir, Core}` is built by `catalog.MarketLoadOf(snapshot, runtimeCore)`.

Parameters:
- `state *Catalog` - Instrument catalog, may be nil
- `exchange banexg.Venue` - Exchange interface
- `reload bool` - Whether to force reload
- `load MarketLoad` - Configuration snapshot, data directory and core state

Returns:
- `banexg.MarketMap` - Market data map
- `*errs.Error` - Error information

## Trading Pair Related

The instrument catalog exists only on a task's `*Catalog` (`Runtime.Symbols`; `deps.Symbols` in strategy and data dependencies). orm has no package-level catalog and no package-level symbol lookup functions. A `Catalog` is the in-memory view of the instrument master. It holds instruments of any number of scopes and venues at once and does not reject instruments by exchange or market; the optional default venue (`NewCatalogForVenue(venue)`, `NewCatalogWithStorage(storage, allocator, venue)`) is used only by `Resolve(symbol)`. Do not mutate shared snapshots returned by `ListVenue`, `BySID`, and related methods. A query handle without a bound catalog returns an error where symbols must be resolved; bind one with `catalog.On(q).WithCatalog(catalog)`. `download.EnsureCurSymbolsWithRuntimeConfig` accepts symbols in the current exchange market table. Register abstract custom symbols with `Catalog.Register`.

### Catalog.BySID
`(s *Catalog) BySID(id int32) *Instrument` gets the current version of an instrument by sid, or nil when absent.

### Catalog.Get
`(s *Catalog) Get(scope, symbol string) *Instrument` looks the identity `(scope, symbol)` up in the cache, or returns nil when absent.

### Catalog.Lookup
`(s *Catalog) Lookup(symbol string, market ...string) (*Instrument, *errs.Error)` finds the instrument a symbol names in the markets bound to the runtime (`BindMarkets`); `market` optionally names market labels, and the symbol may itself be written `label@symbol`. A symbol listed by several markets (two sids) without a label returns `symbol X is ambiguous: markets a, b; pass the market label`; a catalog without bound markets looks the symbol up on its default venue.

### Catalog.Resolve
`(s *Catalog) Resolve(symbol string) (*Instrument, *errs.Error)` is `Lookup` without a market label.

### Pair names in the configuration
`(s *Catalog) FindMarkets(name string, labels []string, prefer ...string) ([]MarketSymbolRef, *errs.Error)` resolves a configured name (full symbol, a short name expanded by the quote preference, or `label@name`) in the markets of `labels` (none = all), in label order; the same symbol in two markets yields one reference each. `ResolveNames(names, labels, prefer...)` returns the matching `[]*Instrument` (name order, sids de-duplicated). `SplitPairName(name) (label, symbol)` / `JoinPairName(label, symbol)` split and write `label@symbol`; `PairName(ins)` is the configured spelling of an instrument (with the label only when several markets list the symbol); `MarketOf(ins)` / `MarketOfSID(sid)` return the market (`*market.MarketCtx`, `.Label` is the market label) that lists it.

### Catalog.ResolveVenue
`(s *Catalog) ResolveVenue(venue, symbol string) *Instrument` returns the instrument a venue trades or quotes under that symbol: the venue's alias first, then the instrument scoped to the venue; nil when absent.

### Catalog.ResolveExchange
`(s *Catalog) ResolveExchange(exchange banexg.Venue, symbol string) (*Instrument, *errs.Error)` resolves a symbol using `exchange.Info().ID` as the venue.

### Catalog.ByAlias
`(s *Catalog) ByAlias(source, rawID string) *Instrument` finds an instrument by a source's own code; `ByAliasAt(source, rawID string, atMS int64)` returns the instrument the code pointed to at a given time (codes are renamed and reused). `Aliases(sid int32) []*SymbolAlias` returns the aliases of one instrument (all of them when `sid` is 0).

### Catalog.ListVenue
`(s *Catalog) ListVenue(venue string) map[int32]*Instrument` gets every instrument a venue lists (scoped to it or aliased by it), keyed by sid; an empty `venue` means every instrument. Use `ListMarket(market)` for the instruments of a configured market, `ListSession(venue, marketType)` when you hold a banexg session, and `SelectVenue(venue, selector)` for export selectors (a market label or `spot/perp/future/option`).

Parameters:
- `venue string` - Venue id

Returns:
- `map[int32]*Instrument` - Mapping from sid to instrument

### Catalog.VenueSymbols
`(s *Catalog) VenueSymbols(venue string) map[string]*Instrument` is `ListVenue` keyed by symbol. `MarketCount(venue string) int` returns the count, and `SymbolCount() int` the number of instruments in the catalog.

### Catalog.VenueOf
`(s *Catalog) VenueOf(ins *Instrument) string` names the venue an instrument is reached through; `OnVenue(ins *Instrument, venue string) bool` reports whether a venue lists it. The `Scope` of a listed instrument is a MIC, not a venue, so use these methods when the venue matters.

### Catalog.Register
`(s *Catalog) Register(ctx context.Context, items ...*Instrument) ([]*Instrument, *errs.Error)` registers custom or abstract instruments that no venue lists (a macro series, a synthetic basket, user data) and returns them with sids assigned. An empty `Scope` becomes `ScopeCustom`; `Asset` defaults to crypto and `Kind` to spot, so set them for what the data is. Registering the same identity again is idempotent; a new version is written when its facts differ.

```go
items, err := catalog.Register(ctx, &orm.Instrument{
    Scope:  orm.ScopeCustom,   // ScopeCustom is also used when empty
    Symbol: "CPI_US",
    Asset:  banexg.AssetIndex, // an index; empty means crypto
})
if err != nil {
    return err
}
target := items[0] // target.ID is the sid
```

### Catalog.SyncVenue
`(s *Catalog) SyncVenue(ctx context.Context, venue banexg.Venue, opts SyncOptions) (*SyncReport, *errs.Error)` updates the instrument master incrementally from a venue's market table: a market the master does not know becomes a new instrument; a known instrument gets a new version only when a persisted fact changed; an instrument the venue stopped listing is marked delisted, and a stale delist time is cleared once it is tradable again; every instrument gets the venue's alias.

`SyncOptions` fields:
- `Markets banexg.MarketMap` - Markets to sync; nil means every market the venue has loaded
- `Covers func(*Instrument) bool` - Which instruments `Markets` is authoritative for (those missing from `Markets` are marked delisted); nil means all of the venue's instruments. Set it when `Markets` is only a subset of the venue
- `KeepFacts bool` - Leave the facts of known instruments untouched; the venue only contributes new instruments, aliases, and listing state
- `Account string` - When set, also loads the leverage brackets of that account
- `KeepCalendar bool` - Keep the calendar id and time zone the master already has while the venue's other facts are merged
- `NowMS int64` - Delist time; 0 means now

`SyncReport` carries the `Added`, `Updated`, `Delisted`, `Relisted`, `Aliased`, and `Linked` (options whose underlying sid was resolved and stored) counts.

### Catalog.RuleSet
`(s *Catalog) RuleSet(sid int32) (*rule.RuleSet, error)` returns the resolved trading rules of an instrument, cached per instrument version. `SetRuleProfiles(resolver *rule.Resolver, profileOf func(*Instrument) string)` sets how rule profiles are resolved; `CalendarOf(sid int32) (id, tz string, ok bool)` returns the calendar id and time zone of an instrument.

### CatalogQueries.LoadVenue
`(q *CatalogQueries) LoadVenue(ctx context.Context, venue string) *errs.Error` loads a venue's instruments from the database (those scoped to the venue, the venue's aliases, and the instruments they point to) into the bound catalog; `LoadAll(ctx)` loads every instrument and alias. Obtain the handle with `catalog.On(q).WithCatalog(catalog)`.

### Point-in-time reads
(`catalog.On(q)`) `ListInstruments(ctx, scope string) ([]*Instrument, error)` returns the current version of every instrument of a scope (empty means all). `ListInstrumentsAt(ctx, scope string, atMS int64)` and `GetInstrumentAt(ctx, sid int32, atMS int64)` return the version in effect at a time: the last version written at or before it; an instrument whose first version is later is returned in that first version; an instrument already deleted at that time is left out. `ListInstrumentVersions(ctx, sid int32)` returns every version of one instrument. `ListInstrumentsByIDs(ctx, sids []int32) ([]*Instrument, error)` is a keyed read of the current versions of the given sids: its cost follows the number of sids, not the size of the instrument table.

### EnsureCurSymbolsWithRuntimeConfig
`download.EnsureCurSymbolsWithRuntimeConfig(ctx context.Context, state *Catalog, exchange banexg.Venue, symbols []string, cfg *config.Config, dataDir string, runtimeCore *core.State) *errs.Error` ensures the given symbols of the current exchange are registered in that catalog, using the task configuration.

Parameters:
- `ctx context.Context` - Context object
- `state *Catalog` - Instrument catalog of the owning task
- `exchange banexg.Venue` - Exchange interface
- `symbols []string` - List of trading pair names
- `cfg *config.Config`, `dataDir string`, `runtimeCore *core.State` - Task configuration, data directory and core state

Returns:
- `*errs.Error` - Error information

### Catalog.EnsureInstruments
`(s *Catalog) EnsureInstruments(ctx context.Context, symbols []*Instrument, exchanges ...string) *errs.Error` ensures the given instruments are loaded and persisted (each needs a `Scope` and a `Symbol`); unknown identities are added and assigned a sid.

Parameters:
- `symbols []*Instrument` - List of instruments
- `exchanges ...string` - Scopes/venues to load as well

Returns:
- `*errs.Error` - Error information

### InitListDatesWithExchange
`download.InitListDatesWithExchange(ctx context.Context, state *Catalog, exchange banexg.Venue) *errs.Error` initializes listing date information for the pairs in that catalog.

### EnsureListDates
`download.EnsureListDates` ensures listing date information for trading pairs is loaded.

Parameters:
- `ctx context.Context` - Context object
- `q *catalog.CatalogQueries` - Query object bound to a catalog
- `exchange banexg.Venue` - Exchange interface
- `exsMap map[int32]*Instrument` - Trading pair mapping
- `exsList []*Instrument` - Trading pair list

Returns:
- `*errs.Error` - Error information

### Catalog.ParseShort
`(state *Catalog) ParseShort(ctx context.Context, exgName, short string) (*Instrument, *errs.Error)` resolves user input with that catalog: a symbol of the venue, or the display name (`ToShort()`) of one of its instruments.

Parameters:
- `exgName string` - Exchange name
- `short string` - Short format trading pair name

Returns:
- `*Instrument` - Trading pair information
- `*errs.Error` - Error information

### MapExSymbolsWithSymbolState
`download.MapExSymbolsWithSymbolState(state *Catalog, exchange banexg.Venue, symbols []string) (map[int32]*Instrument, *errs.Error)` maps a list of trading pair names to trading pair information; a nil `state` resolves nothing.

Parameters:
- `state *Catalog` - Catalog of the owning task
- `exchange banexg.Venue` - Exchange interface
- `symbols []string` - List of trading pair names

Returns:
- `map[int32]*Instrument` - Mapping from sid to instrument
- `*errs.Error` - Error information

## candlestick Data Related

### AutoFetchSeries

The following OHLCV APIs expose fixed-field compatibility views. Use the DataSeries/field queries above for arbitrary extensions and generic series. Auto-fetching (with backfill and unfinished bars) uses `download.On(q).AutoFetchSeries(exchange, exs, timeFrame, startMS, endMS, limit, withUnFinish, pBar)`, which returns `([]*AdjInfo, []*DataSeries, *errs.Error)`; `AutoFetchSeriesWithOptions` additionally takes `storage.KlineRuntimeOptions`.

### GetOHLCV
`download.On(q).GetOHLCV` gets candlestick data (deprecated; new code uses `series.On(q).GetSeries`).

Parameters:
- `exs *Instrument` - Trading pair information
- `timeFrame string` - Time frame
- `startMS int64` - Start time (milliseconds)
- `endMS int64` - End time (milliseconds)
- `limit int` - Limit count
- `withUnFinish bool` - Whether to include unfinished candlesticks

Returns:
- `[]*AdjInfo` - Price adjustment information
- `[]*banexg.Kline` - candlestick data
- `*errs.Error` - Error information

### BulkDownOHLCVWithOptions
`download.BulkDownOHLCVWithOptions` downloads candlestick data in bulk; the download policy and storage come from `options`.

Parameters:
- `exchange banexg.Venue` - Exchange interface
- `exsList map[int32]*Instrument` - Trading pair list
- `timeFrame string` - Time frame
- `startMS int64` - Start time (milliseconds)
- `endMS int64` - End time (milliseconds)
- `limit int` - Limit count
- `prg cliui.PrgCB` - Progress callback
- `options storage.KlineRuntimeOptions` - Kline runtime options of the task

Returns:
- `*errs.Error` - Error information

### FetchApiOHLCVWithOptions
`download.FetchApiOHLCVWithOptions` fetches candlestick data from the exchange API.

Parameters:
- `ctx context.Context` - Context object
- `exchange banexg.Venue` - Exchange interface
- `pair string` - Trading pair name
- `timeFrame string` - Time frame
- `startMS int64` - Start time (milliseconds)
- `endMS int64` - End time (milliseconds)
- `out chan []*banexg.Kline` - Output channel for candlestick data
- `options storage.KlineRuntimeOptions` - Kline runtime options of the task

Returns:
- `*errs.Error` - Error information

### ApplyAdj
`download.ApplyAdj` applies price adjustment factors to candlestick data.

Parameters:
- `adjs []*AdjInfo` - Price adjustment information
- `klines []*banexg.Kline` - candlestick data
- `adj int` - Adjustment type
- `cutEnd int64` - Cutoff time
- `limit int` - Limit count

Returns:
- `[]*banexg.Kline` - Adjusted candlestick data

### FastBulkOHLCVWithSymbolStateAndOptions
`download.FastBulkOHLCVWithSymbolStateAndOptions(state, exchange, symbols, timeFrame, startMS, endMS, limit, handler, options)` fetches candlestick data in bulk. Symbols are resolved with the task's catalog `state *Catalog`; the download policy and query retries use `options storage.KlineRuntimeOptions`.

Parameters:
- `state *Catalog` - Instrument catalog of the owning task
- `exchange banexg.Venue` - Exchange interface
- `symbols []string` - List of trading pair names
- `timeFrame string` - Time frame
- `startMS int64` - Start time (milliseconds)
- `endMS int64` - End time (milliseconds)
- `limit int` - Limit count
- `handler func(string, string, []*banexg.Kline, []*AdjInfo)` - Data processing callback function
- `options storage.KlineRuntimeOptions` - Kline runtime options of the task

Returns:
- `*errs.Error` - Error information

### NewKlineAgg
Create a new candlestick aggregation configuration.

Parameters:
- `TimeFrame string` - Time period
- `AggFrom string` - Aggregation source
- `AggStart string` - Aggregation start time
- `AggEnd string` - Aggregation end time
- `AggEvery string` - Aggregation interval
- `CpsBefore string` - Completion deadline
- `Retention string` - Data retention time

Returns:
- `*KlineAgg` - candlestick aggregation configuration

### SyncKlineTFsWithDeps
`series.SyncKlineTFsWithDeps(opts KlineSyncOptions, deps KlineSyncDeps, pb *cliui.StagedPrg) *errs.Error` synchronizes candlestick data across timeframes, using only the query handle, instruments, and exchange factory supplied in `deps`.

Parameters:
- `opts` - Options (`KlineSyncOptions{Pairs, Force}` / `AdjFactorOptions{OutPath}`)
- `deps KlineSyncDeps` - `Context`, `Queries`, `Symbols []*Instrument`, `ExchangeFactory`, `ConfirmAll`, `Logger`, `Scoped` (`Symbols` are the instruments of one selected market; an empty list is a no-op)
- `pb *cliui.StagedPrg` - Progress bar

Returns:
- `*errs.Error` - Error information

### CalcAdjFactorsWithExchange
`series.CalcAdjFactorsWithExchange(opts AdjFactorOptions, exchange banexg.Venue, calculators ...AdjFactorCalculator) *errs.Error` calculates price adjustment factors with the given exchange.

Parameters:
- `opts` - Options (`KlineSyncOptions{Pairs, Force}` / `AdjFactorOptions{OutPath}`)
- `exchange banexg.Venue` - Exchange interface
- `calculators ...AdjFactorCalculator` - Optional adjustment factor calculators

Returns:
- `*errs.Error` - Error information

## Data Import and Export

`KDataTransferDeps` of `orm/archive` carries the owning `Context`, `Storage`, `Symbols`, `Logger`, `KlineOptions`, and `OnImportStage`.

### ExportKDataWithDeps
`archive.ExportKDataWithDeps(configFile string, outputDir string, numWorkers int, deps KDataTransferDeps, pb *cliui.StagedPrg) *errs.Error` exports all columns of the physical K-line tables (including extension columns written by `KLineSeriesStore`) with their types, NULLs, time gaps, and instrument `Combined`/`AggRules` to protobuf; independent series tables are not included. Archives in the older fixed-field format can still be imported.

Parameters:
- `configFile string` - Configuration file path
- `outputDir string` - Output directory
- `numWorkers int` - Number of workers
- `deps KDataTransferDeps` - Storage and instrument catalog
- `pb *cliui.StagedPrg` - Progress bar

Returns:
- `*errs.Error` - Error information

### ImportDataWithDeps
`archive.ImportDataWithDeps(dataDir string, numWorkers int, deps KDataTransferDeps, pb *cliui.StagedPrg) *errs.Error` imports protobuf K-lines and maps exported instrument IDs to the IDs of the target database.

Parameters:
- `dataDir string` - Data directory
- `numWorkers int` - Number of workers
- `deps KDataTransferDeps` - Storage and instrument catalog
- `pb *cliui.StagedPrg` - Progress bar

Returns:
- `*errs.Error` - Error information

## Utility Functions

### GetDownTF
`series.GetDownTF` chooses the physical download/storage timeframe for a requested timeframe.

Parameters:
- `timeFrame string` - Time frame

Returns:
- `string` - Physical download/storage timeframe
- `*errs.Error` - Error information

`series.GetDownTFFor(exs *Instrument, timeFrame string)` is the form that chooses per instrument.

### GetKlineAggs
`series.GetKlineAggs` gets all candlestick aggregation configurations.

Returns:
- `[]*KlineAgg` - List of candlestick aggregation configurations

## Adjustment and corporate actions

The types are in the root `orm` package; the `(q *Queries)` read/write methods are on `adjust.On(q)` and the `Sync*` functions in `orm/download`.

- `CorpAction{Sid, ExMS, Type, Ratio, Cash, Currency, PayMS}` is one corporate action taking effect at the ex time `ExMS`. `Type` is `CorpDividend` (cash dividend, `Cash` per share), `CorpSplit` (split, reverse split, bonus issue; `Ratio` new shares per old share), or `CorpRights` (rights issue: `Ratio` new shares per old share at price `Cash`). Reads and writes: `(q *Queries) SaveCorpActions(ctx, items)`, `ListCorpActions(ctx, sid, startMS, endMS)`, `DelCorpActions(ctx, sid, keys...)`.
- `SyncCorpActions(ctx, q, exchange, ins, sinceMS, untilMS)` downloads corporate actions from a venue with `banexg.CorpActionFetcher` and upserts them; a venue without the capability returns `errs.CodeNotSupport`. `SyncAdjFactors(ctx, q, exchange, ins, untilMS)` extends the adjustment line of an ordinary instrument from the factors the venue publishes, or derives it from the stored corporate actions when the venue publishes none. `SyncAdjustments(ctx, q, exchange, ins, untilMS)` runs both in order.
- `FactorLine{Sid, Points []AdjPoint}` is the adjustment history of one instrument; `AdjPoint{StartMS, Factor, Share, SubID, Ins}` points ascend by `StartMS`, and the factors are 1 before the first point. `(q *Queries) GetFactorLine(ctx, sid)` returns the shared, read-only line (nil when there are no points); `Adjust(rows, mode, anchorMS)` returns adjusted rows without modifying the input, `Segments(mode, anchorMS, endMS)` returns `[]*AdjInfo`, and `Events(ins, afterMS, untilMS)` returns `[]*AdjEvent`. `(q *Queries) AppendAdjFactors(ctx, sid, points)` appends points and `GetAdjFactors(ctx, sid)` reads the stored points.
- `AdjEvent` tells that the adjustment changed at `TimeMS`: `Kind` is `AdjEventCorpAction` or `AdjEventRoll`, `PriceRatio` converts earlier prices, `ShareRatio` is the number of shares held per share held before, `LevelRatio` is what price levels such as stop-loss and take-profit are multiplied by, `Actions` are the corporate actions of that ex time, and `PrevSubID`/`SubID` are the contracts before and after a roll.
- `ParseAdjMode(name string) (int, error)` maps `none`/`pre`/`post` (`AdjModeNone`/`AdjModePre`/`AdjModePost`) to `core.AdjNone`/`AdjFront`/`AdjBehind`; the empty string is pre. `AdjModeName(mode)` is its inverse. `RegisterFieldAdjRule(field string, scale int) bool` declares the adjustment scale of an extension field.

## Membership and groups

This section is `orm/refdata`; the `(q *Queries)` methods are on `refdata.On(q)`.

- `Membership{Group, Sid, StartMS, EndMS, Weight}` is one interval of an instrument in a group: `EndMS` is exclusive and 0 while it is still a member; `Weight` is a decimal weight, 0 when the source has none. Group names are built by `IndexGroup(symbol)` (`index:000300.SH`), `SectorGroup(scheme, code)` (`sector:SW2021:801010.SI`), and `FlagGroup(flag)` (`flag:risk_warning`); `GroupRiskWarning` and `GroupSuspended` are the built-in flag groups.
- Reads and writes: `(q *Queries) SaveMemberships(ctx, rows)`, `ListMemberships(ctx, group, sids)`, `MembersAt(ctx, group, tMS)` (point-in-time member sids, ascending), `ListMembershipGroups(ctx, prefix)`.
- `SyncMembership(ctx, q, exchange, catalog, group, nowMS) (*MembershipSyncResult, *errs.Error)` downloads the membership of a group incrementally from a venue with `banexg.ConstituentFetcher`; symbols that are not in the catalog are not stored and are listed in `Unknown`.
- `LoadMembershipIndex(ctx, q, groups...)` (an argument ending with `:` is a prefix; without arguments every group is loaded) and `NewMembershipIndex(rows)` build an immutable in-memory index: `Contains(group, sid, tMS)`, `MembersAt(group, tMS)`, `Weight(group, sid, tMS)`, `GroupsOf(prefix, sid, tMS)`, `GroupCode(prefix, sid, tMS)`.

## Fundamentals

This section is `orm/fin`; the `(q *Queries)` methods are on `fin.On(q)`.

- The statements are `FinIncome`, `FinBalance`, `FinCashflow`, and `FinValuation`; `FinTable(statement)` gives the table name (`fin_income`, `fin_balance`, `fin_cashflow`, `fin_valuation`). Stored period kinds (`FinPeriods(statement)`): `quarter`/`annual`/`ttm` for the income and cash-flow statements, `quarter`/`annual` for the balance sheet, `daily` for valuation; the read views add `report` (the latest published fiscal report). `FinSource(statement, period)` is the subscription source name: the table name for the default view, `<table>.<period>` otherwise (such as `fin_income.ttm`).
- `FinRow{Sid, PubMS, PeriodEnd, Period, Currency, Items map[string]float64}` is one published version of one fiscal period, invisible before `PubMS`. Reads and writes: `(q *Queries) SaveFinReports(ctx, statement, sid, rows, nowMS)`, `ListFinRows(ctx, statement, FinListOptions)`, `ReadFinSeries(ctx, statement, ins, startMS, endMS, limit)` (returns `[]*DataSeries` in publication order). These tables are not read or written through the generic `SeriesStore`.
- `SyncFinReports(ctx, q, exchange, ins, FinSyncOptions) (*FinSyncResult, *errs.Error)` downloads incrementally; reports without a publication time are stored only when `AssumePubLagMS` is set.
- Point-in-time reads: `(q *Queries) LoadFinTimelines(ctx, FinLoadOptions) (map[int32]*FinTimeline, *errs.Error)` builds a timeline per instrument, and `FinTimeline.At(tMS)` returns the cursor at that time; `(q *Queries) FinAsOf(ctx, FinAsOfQuery{Statement, Period, Sids, Fields, Times, MaxAgeMS, Mode}) (*FinMatrix, *errs.Error)` returns a times x instruments matrix in one batch. `Fields` are written `<field>` or `<field>@prev|yoy|growth|yoy_growth`; a cell is NaN when no report was visible, the report does not state the field, or it is older than `MaxAgeMS`.

## FX and reference series

This section is `orm/refdata`.

- `fx_rate` (`NewFXRateSeriesInfo()`, field `rate`) is carried by the custom instrument `FXInstrument(base, quote)` (scope `ScopeCustom`, symbol `BASE/QUOTE`) and downloaded by `SyncFXRates(ctx, store, exchange, symbol, ins, startMS, endMS)`.
- `NewFXRates(ctx, FXOptions{Base, Pivots, MaxStaleMS, Aliases, Loader}) *FXRates` is a concurrency-safe in-memory FX provider: `Rate(from, to, tsMS) (float64, bool)`, `Convert(amount, from, to, tsMS)`, `Set`/`Put`, `Refresh(ctx)`. `NewFXStoreLoader(store, catalog, FXStoreOptions{Bars})` reads from storage: `fx_rate` first, and `Bars` only when the pair has no row at all.
- `yield_curve` (`NewYieldCurveSeriesInfo()`) is carried by `YieldCurveInstrument(source, curve, currency)` (symbol `YC:<source>:<curve>`) and downloaded by `SyncYieldCurve(ctx, store, exchange, ins, startMS, endMS)`; `swap_rate` (`NewSwapRateSeriesInfo()`, fields `long`/`short`) is written by `SyncSwapRates(ctx, store, exchange, instruments, nowMS)`.
- Register the custom instruments with `Catalog.Register` to get their sids.

## Option and bond data

- `Catalog.UnderlyingOf(ins)`: the underlying of an option (`UnderlyingSid`, or resolved from the venue's raw underlying id). `Catalog.OptionChain(OptionChainQuery{UnderlyingSid, AtMS, ExpiryFromMS/ExpiryToMS, StrikeLow/StrikeHigh, MoneynessLow/MoneynessHigh, UnderlyingPrice, Right})`: the point-in-time option chain (only contracts listed, not delisted and not expired at `AtMS`).
- `NewBondInfoSeriesInfo()`, `SyncBondInfo(ctx, store, exchange, symbol, ins)`, `LoadBondFacts(ctx, store, ins) (facts, ok, err)`: the bond terms series `bond_info` (`BondFacts`: face value, coupon, frequency, issue/maturity, day count, `QtyUnit`, `QuoteMode`).
- `LoadYieldCurve(ctx, store, ins, atMS) (curve *pricing.Curve, asOfMS int64, err *errs.Error)`: the newest yield curve published as of `atMS` (linear interpolation between the published tenors); `asOfMS` is the start of that row.
- Bonds are stored in the `bond` bar family (`bar_bond_<tf>`: the stock family's columns plus optional `yield` and `accrued`).

## Read-only model (orm/readmodel) {#readmodel}

`readmodel` is the read-only catalog and coverage contract of the database, for tools that only look at a database (`tool symbols|markets|calendar|ranges|sid`, ...) and need no Runtime, Catalog or venue session. Payload version `readmodel.SchemaVersion` (currently 1): existing JSON fields are only added to, never changed; ordering is part of the contract; no database URL, credential or file path is ever emitted.

- `readmodel.Connect(ctx, ConnectOptions{URL, DBType, DataDir}) (*Reader, func(), error)` opens the database through a read-only Storage and returns the close function; a failure is a `*ConnectError` (`Code` is `invalid_config` or `database_unavailable`). `readmodel.On(q *storage.Queries) *Reader` wraps an existing query handle.
- `Reader` methods: `Backend()` (`questdb`/`timescale`), `SearchInstruments(ctx, InstrumentQuery{Scopes, Venues, Assets, Kinds, Market, Keyword, Cursor, Limit}) (*InstrumentPage, error)` (`Scopes` match the instrument scope, `Venues` match the venues that carry it: its scope or an alias source; `Market` takes the result of `NewMarketFilter(label, cfg)`; `Limit` defaults to 100 and is capped at 500, and the next page passes the `Next` of the previous one), `InMarket(ctx, filter, sids...)` (whether instruments belong to a configured market, the same decision as the `Market` filter), `GetInstrument(ctx, sid)`, `ListScopes(ctx)`, `SummarizeMarkets(ctx, markets)`, `ListCoverage(ctx, RangeQuery)`, `ListSegments(ctx, sid, table, timeframe)`, `ListCalendars(ctx)`, `GetCalendar(ctx, id)`, `CalendarDays(ctx, id, from, to)`, `ExportSIDs(ctx, scope)`, `VerifySIDs(ctx, want []SIDEntry)`, `ReadCloses(ctx, CloseQuery{Sid, Timeframe, FromMs, ToMs, EndExclusive, Fields, Limit})` (raw rows of a stored-timeframe table, closed window `[FromMs, ToMs]`, or `[FromMs, ToMs)` with `EndExclusive`, unbounded above when `ToMs` is 0; unaligned rows included, no completeness rule, no adjustment; rows are `orm.DataSeries`, `Values` holds `close` by default and `Fields` selects other columns of the stored table; `Limit` defaults to `DefaultCloseLimit` (100000) and a window with more rows is an argument error), `BarStats(ctx, BarStatQuery{Sid, Timeframe, FromMs, ToMs, GapBars})` (in-database counts of aligned and unaligned rows, first/last aligned label and the gap list of the window `[FromMs, ToMs)`; consecutive rows more than `GapBars` timeframes apart form a gap), `MarketSnapshot(ctx, venue, marketType)` (the market snapshot file and its sha256, built from the instrument master), `SchemaStatus(ctx)`; `CompareSIDs` compares two sid mappings and `ExportRegistrySIDs(ctx, registryURL)` exports the mapping of a SID registry database. Argument errors wrap `readmodel.ErrArgument`. `readmodel.Tables()` returns the logical table and column contract shared by both backends. `SchemaStatus` returns the migration version of the database and the one this build expects (`current_version`, `target_version`, `pending_versions`, `up_to_date`); `Instrument.Venues` are the alias sources (the original venue names); `Reader.WithClock` injects a clock for tests.
- Rules and capabilities: `ProfileOf(name) (*ProfileView, error)` describes the default layer of an embedded rule profile (`name description timezone sessions[]{kind mode} capabilities`, nil for an unknown name) and `ListProfiles()` lists all embedded profiles; `capabilities` is the static declaration of the profile `{adj_factors continuous options fundamentals maturity evidence{e2e rules paper}}`, whose `maturity` (`verified`/`rules_verified`/`declared`) is derived from the evidence test names. `MarketSummary.Rules` is the `ProfileView` of its profile. `ParseSchedule(template) (*Schedule, error)` decodes a calendar template (`CalendarInfo.Schedule`, nil for provider calendars); the profile carries session modes only, the clock times come from the calendar, and a break is the gap between sessions (`CalendarDay.Breaks`, `Schedule.Breaks`).
- Reference data coverage (`refcoverage.go`, every aggregation runs in the database): `FinCoverage(ctx)` is one row per fundamentals statement (`instruments rows first_period_end_ms last_period_end_ms last_published_ms`); `FinInstrumentCoverage(ctx, InstrumentCoverageQuery{Statement, Cursor, Limit})` and `FXCoverage(ctx, InstrumentCoverageQuery)` give the rows and range of each instrument or currency pair, keyed and paged by sid; `MembershipCoverage(ctx, cursor, limit)` gives per group the interval count, open count, bounds and sync watermarks; `ReferenceCoverage(ctx, ReferenceCoverageQuery)` combines the summaries. A missing table reads as empty.
- Bar reads (`bars.go`): `ReadBars(ctx, BarQuery{Sid, Timeframe, StartMs, EndMs, Fields, Limit, Cursor, Order, Adjust, AnchorMs}) (*BarPage, error)` reads closed bars in the half-open window `[StartMs, EndMs)` (`EndMs` 0 is now); `Limit` defaults to 1000, at most 5000; the cursor `v1.<ms>` is keyed by time, so holes do not disturb paging; `Order` is `asc`/`desc`. Rows are `orm.DataSeries`, and `Values map[string]any` keeps custom columns and NULL; empty `Fields` is the bar family's columns, `*` is every column of the stored table (stored timeframes only); a timeframe that is not stored is aggregated from the smaller one, as the engine does.
  - Adjustment: `Adjust` is `none` (the default; unlike the engine's default of forward adjustment), `pre` or `post`, computed by the engine's `FactorLine.Adjust` (`AnchorMs` is the price anchor of `pre`, default the newest factor point); continuous-contract series cannot be adjusted. `AdjustFactors(ctx, sid)` returns the factor points.
  - Unfinished bar and gaps: `UnfinishedBar(ctx, sid, tf)` reads the cached row of the bar still forming (`kline_un`/`kline_un_q`: `Bar`, `StopMs`, `ExpireMs`, `Fresh`) without recomputing or writing, nil when there is none. `BarCoverage(ctx, BarCoverageQuery{Sid, Timeframe, StartMs, EndMs})` returns the spans of the window that are covered (`covered`), checked and empty (`empty`) or never fetched (`gaps`); a non-stored timeframe uses the coverage of its stored sub-timeframe. Backfilling gaps is a write and is not part of the read model: download the missing range with `kline down` and rebuild coverage metadata with `kline repair-ranges` (see [K-line tools](../advanced/kline_tools.md)).
  - Keyed reads: `catalog.On(q).ListInstrumentsByIDs`, instrument search and `ListScopes` are read by the database by key or condition (QuestDB puts `sid IN (...)` inside the `LATEST BY` scan), so the rows read do not depend on the table size.

- Reference-data rows (`refrows.go`, `fx.go`): keyed reads by instrument, group or curve, paged in the database, with the `Next` of one page as the cursor of the next; `Limit` defaults to 100 and is capped at 500, FX reads default to 1000 and are capped at 5000. A missing table reads as empty.
  - `FinRows(ctx, FinRowsQuery{Statement, Sid, Period, Fields, AsOfMS, PubFromMS, PubToMS, EndFromMS, EndToMS, Cursor, Limit}) (*FinRowsPage, error)` reads the published versions of one statement of one instrument, ordered by `(published_ms, period_end_ms, period)`. `AsOfMS` returns only what was published by then (`published_ms <= AsOfMS`); a restatement is a later row of the same period, so a reader replaying history cannot look ahead. It cannot be combined with the publication window `PubFromMS`/`PubToMS` (`[from, to)`). `EndFromMS`/`EndToMS` bound the fiscal period end, and `Period` must be a stored period kind (`annual`, `quarter`, `ttm`, `daily`; empty means all). Rows are `FinRowItem{PeriodEndMS, Period, Currency, PublishedMS, Values map[string]float64}`; a figure that was not published is absent, not 0.
  - `Constituents(ctx, ConstituentsQuery{Group, AtMS, Cursor, Limit}) (*ConstituentsPage, error)` reads the intervals of one membership group (canonical id `<kind>:<id>`, such as `index:000300.SH`), paged by `(sid, start_ms)`. `AtMS > 0` returns the members at that time (intervals are `[start, end)`), 0 returns every interval; a group without any stored interval returns nil, which differs from an empty group. Rows are `Constituent{Sid, Symbol, StartMS, EndMS, Weight *float64}`; `Weight` is nil when the source has none.
  - `YieldCurve(ctx, YieldCurveQuery{Sid, StartMS, EndMS, Cursor, Limit}) (*YieldCurvePage, error)` reads the daily curves of one curve instrument (symbol `YC:<source>:<curve>`) in `[StartMS, EndMS)`; `EndMS` 0 means everything stored. Rows are `YieldCurvePoint{TimeMS, AvailableMS, Tenors map[string]float64}`: yields are decimal, and a curve must not be used before `AvailableMS` (the end of its day).
  - `ReadFXRates(ctx, FXRatesQuery{Base, Quote, StartMs, EndMs, Limit, Cursor}) (*FXRatesPage, error)` reads the daily rates of one currency pair in `[StartMs, EndMs)`, in the stored direction only; rows are `FXRateRow{TimeMs, KnownMs, Rate, Usable}`, and a pair that is not stored is an empty page (`Stored` false; `InverseStored` tells that the opposite pair is stored). `ReadFXQuotes(ctx, FXQuotesQuery{From, To, AtMs, StartMs, EndMs, StepMs, Limit, Cursor, Base, Fixed}) (*FXQuotesPage, error)` returns the conversion rate the engine applies at each time (the `AtMs` list, or the grid from `StartMs` in steps of `StepMs`, one day when the step is 0): the fixed rates `Fixed` (the configured `fx_rates`) first, then the newest stored rate whose day ended by that time, tried direct, inverse and through `Base`. Rows are `FXQuote{AtMs, OK, Rate, Source, Legs}`; `Source` is `FXSourceIdentity`, `FXSourceFixed`, `FXSourceStored` or `FXSourceUnavailable`.

## Calendar store and roll derivation

- `calendarstore.NewCalendarStore(storage)` or `calendarstore.On(q)` provides `LoadCalendar`, `SaveCalendar`, `GetCalendarDays`, `GetCalendarCoverage`, `ListCalendarCoverage`; writes wait for visibility before the coverage advances.
- `roll.DeriveRolls(cal *calendar.Calendar, contracts []RollContract, rule orm.RollRule) ([]RollSwitch, error)` derives roll points from the daily bars of each contract, and `roll.RollPoints(switches, prev)` turns them into adjustment points; `SyncRollTable` persists them on top of this.
- `catalog.Catalog.SyncMarkets(ctx, markets *market.Markets, MarketSyncOptions{Config, DataDir, Core, NowMS}) ([]*MarketSyncReport, *errs.Error)` syncs the instrument master from each market's data venue (the implementation of `Runtime.SyncMarkets`); per-market resolution uses `ResolveIn(market, symbol)`, `FindMarket`, `MarketFor(ins)`, `InMarket(ins, market)`, `MarketSymbols(market)`, `ResolveMarketSymbols`, `DataExchange(ins)`, `TradeExchange(ins)`, `PaperExchange(ins)`.
- `archive.ParseVerifyArgsWithSymbolState(VerifyOptions{Pairs, Tables, BatchSize}, symbols, exchange, market)` and `archive.VerifyDataRangesWithQueries(ctx, q, symbols, args) ([]*VerifyTFResult, *errs.Error)` check that stored data matches its coverage ranges.

## Order model (orm/ormo) {#ormo}

The order a strategy callback receives is an `*ormo.InOutOrder`: the complete record of one entry and its exit. The types and constants of this section are in the stable import set; storage types such as `OrderState` and `Queries` are engine API.

- `InOutOrder` embeds `*IOrder` and adds `Enter`, `Exit *ExOrder` (the exchange orders of the entry and the exit; `Exit` is nil until an exit is requested), `Info map[string]interface{}` and `OCOGroup`. Fields of `IOrder`: `ID`, `TaskID`, `Symbol`, `Sid`, `Timeframe`, `Short`, `Status`, `EnterTag`, `ExitTag`, `Stop`, `InitPrice`, `QuoteCost`, `Leverage`, `EnterAt`, `ExitAt`, `Strategy`, `StgVer`, `MaxPftRate`, `MaxDrawDown`, `ProfitRate`, `Profit`, `Info`. Fields of `ExOrder`: `ID`, `TaskID`, `InoutID`, `Symbol`, `Enter`, `OrderType`, `OrderID`, `Side`, `CreateAt`, `UpdateAt`, `Price`, `Average`, `Amount`, `Filled`, `Status`, `Fee`, `FeeQuote`, `FeeType`.
- Status: `IOrder.Status` is `InOutStatusInit`, `InOutStatusPartEnter`, `InOutStatusFullEnter`, `InOutStatusPartExit`, `InOutStatusFullExit` or `InOutStatusDelete` (`InOutStatusMap` gives the names); `ExOrder.Status` is `OdStatusInit`, `OdStatusPartOK` or `OdStatusClosed`.
- Reads: `Key()`, `HoldAmount()`, `HoldCost()`, `EnterCost()`, `CalcProfit(price float64) float64`, `CanClose()`, `Currency()`, `RealEnterMS()`, `RealExitMS()`, `SignalSid()`, `SignalSymbol()`, `Reject()` (the ledger rejection code, empty when not rejected), `Ledger() *OrderLedger`, `GetStopLoss()` / `GetTakeProfit() *TriggerState`, `GetTakeProfits() *TPLadderState`, `IsLocalStopLoss()`, `IsLocalTakeProfit()`, `GetInfoFloat64` / `GetInfoInt64` / `GetInfoString(key string)`, `Clone()`.
- Changes: a strategy adjusts an order with `job.Orders().SetStopLoss` / `SetTakeProfit` and the `Exit` options and stores extra information with `SetInfo(key string, val interface{})`; `SetStopLoss(args *ExitTrigger)`, `SetTakeProfit`, `SetTrailingStop(callbackPct, activationPrice float64)`, `SetExit`, `LocalExit`, `Save` and the like on the order are called by the engine.
- `ExitTrigger{Price, Limit, Rate, Tag}`: the trigger price, the limit price after the trigger (0 = market), the share to close `(0,1]` (0 = all) and the exit reason. `TriggerState` embeds `*ExitTrigger` and adds `Range`, `Hit`, `OrderId`, `ClientId`, `Old`. `TPLadderState{Rungs, RemainingShare, Resolved}` is the state of a take-profit ladder; a `TPLadderRung` has the fields of `strat.TakeProfitTarget` plus `Done`.
- `OrderLedger{Currency, Multiplier, Inverse, Funding, Income, EnterFees, ExitFees, Legs}` is how the ledger valued and booked the order: `Currency` is the settlement currency of `Profit` and of the fees, and `Funding` (funding and overnight swap, positive = received) and `Income` (dividends, coupons) are part of `Profit`. `FeeItems{Currency, Commission, Tax, Transfer, Exchange, Other}` itemises the fee of one leg and offers `Total()`, `Add`, `Scale`; `LedgerLeg{Enter, Offset, Qty, Price, AtMS, Fee}` is one fill with its open/close flag.
- Keys of `Info`: `OdInfoLegalCost`, `OdInfoStopAfter`, `OdInfoStopBars`, `OdInfoStopLoss`, `OdInfoTakeProfit`, `OdInfoTakeProfits`, `OdInfoCallbackPct`, `OdInfoActivePrice`, `OdInfoTrailingBest`, `OdInfoTrailingID`, `OdInfoLocalTrailing`, `OdInfoLocalStopLoss`, `OdInfoLocalTakeProfit`, `OdInfoOCOGroup`, `OdInfoSignalSid`, `OdInfoSignalSymbol`, `OdInfoClientID`, `OdInfoRetry`, `OdInfoSLTP`, `OdInfoLedger`, `OdInfoReject`, `OdInfoArchiveKey`, and `KeyStatusMsg`. Order action names: `OdActionEnter`, `OdActionExit`, `OdActionLimitEnter`, `OdActionLimitExit`, `OdActionStopLoss`, `OdActionTakeProfit`, `OdActionTrailing`.

## Error kinds {#errors}

A database error is an `*orm.DBError{Kind, Code, Op, Retry, Err}` whose `Kind` (`orm.ErrKind`) is also the sentinel of `errors.Is`: `ErrBackend`, `ErrNotFound`, `ErrConflict`, `ErrNotVisible` (a write-then-read that did not become readable before the deadline; the write may still land, so callers keep their recovery markers and never act destructively on it), `ErrSchema` (a missing or mismatching table or column), `ErrCanceled`, `ErrReadOnly` (a write, schema change or migration through a read-only Storage). Engine-side there are also `ErrMigrationRequired` (a schema setup that would run destructive migration steps without `database.migrate: true`) and `orm.KindOf(err) ErrKind`, which extracts the kind. Driver errors are mapped to kinds by the backend implementations of `orm/storage`.

## Other stable constants and types {#stable-rest}

- Field names `KlineClose` (`close`), `KlineVolume` (`volume`), `KlineBuyVolume` (`buy_volume`), `FieldFactor` (`factor`, the price ratio applied at runtime); `DayMS` is the milliseconds of one day; `SeriesSourceDerived` (`derived`) is the source of derived expression series.
- The codes of `BarField.AggRuleOf`: `BarAggFirst`, `BarAggLast`, `BarAggSum`, `BarAggMax`, `BarAggMin` (matching the rule name in `Agg`); the values of `BarField.Feed`: `BarFeedLimitUpper`, `BarFeedLimitLower`, `BarFeedLimitRef`, `BarFeedSettle`, `BarFeedSettleOI`, `BarFeedPrevSettle`, naming the member of the venue's price-limit or settlement record that fills the column.
- `FrequencyKind` is `FrequencyBar` (`bar`) or `FrequencyEvent` (`event`). Roll reasons: `RollReasonInitial`, `RollReasonLead`, `RollReasonExpiry`, `RollReasonExpired`.
- `orm/fin`: the period constants `FinPeriodAnnual`, `FinPeriodQuarter`, `FinPeriodTTM`, `FinPeriodDaily`, `FinPeriodReport`, `FinTimeFrame` (`event`), and the meta column names `FinColPeriodEnd`, `FinColPeriod`, `FinColCurrency`, `FinColExtra`, `FinColPubMS`. The read view `fin.FinView` is `FinViewCur`, `FinViewPrev`, `FinViewYoY`, `FinViewGrowth` or `FinViewYoYGrowth`; the text form of `FinFieldRef{Name, View, Index}` is `<field>` or `<field>@<view>`. `FinCursor` is a read position on a `FinTimeline` (`Advance(tMS)`, `OK()`, `Get(ref)`, `Float` / `Prev` / `Growth` by column index, `PeriodEnd()`, `PubMS()`, `Currency()`), `fin.FinKey{PeriodEnd, Period}` identifies one fiscal period, and `FinCoverage{FromMS, ThroughMS, HasData}` is the sync watermark.
- `orm/catalog`: `OptionContract{Instrument, Strike, Right, ExpiryMS, Moneyness}` is one entry of an option chain; `Moneyness` is strike divided by the underlying price, 0 when the query gave no underlying price.

## Factor-engine integration

DataSeries.Values retains arbitrary types/NULL/missing keys; RecordToSeries conversion is not asynchronous deep copying. QuestDB visibility waits and replacement verification remain.

[Factor API](factor.md) / [Guide](../guide/factor.md)
