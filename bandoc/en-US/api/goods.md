---
title: "goods Package"
---

The goods package chooses the instruments of every (policy, market): universes, producers and filters.

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

## Runtime-aware filters and pools

`FilterContext` binds selection to one runtime: it embeds the task's shared `*rtenv.Env` (`Core`, `Clock`, `Config`, `Symbols *catalog.Catalog`, `Storage`, `Markets *market.Markets`; the data directory comes from `Config`) and has `ShowLog`, plus the optional `Refs *RefData` (point-in-time cache of memberships and fundamentals), `FX refdata.FXRateFunc` (quote currency to base currency rate, nil uses the rates in the storage) and `LoadBars BarLoader` (replaces the bar reader of turnover rankings). Selection runs per market: each market produces and filters its own instruments from its data venue, and the results are joined in label order. While it walks the markets the package sets `Market *market.MarketCtx` and `Exchange` to the current market and its data venue; a caller sets `Exchange` itself only to work on one venue directly. goods has no package-level filter or pair state and returns an error when a dependency is missing.

`RefreshSelection(deps *FilterContext, timeMS int64) (*Selection, *errs.Error)` is the selection entry and returns a `Selection` per (policy, market). filters have a single entry `Filter.Apply(ctx *FilterContext, pairs, timeMS)`, where `ctx` carries the task state (configuration, symbols, history, venue metadata); producers implement `Producer.Produce(deps, timeMS)` (deps is already scoped to one market; `timeMS` is the refresh time, the simulated clock in a back-test, and a producer must answer with what was true at that time).

Reading a `Selection{AsOfMS, Entries, Skipped}`: `Instruments() []*orm.Instrument` is the union of every entry (a sid once), `Pairs() []string` their symbols (a symbol listed by two markets appears once; use `Instruments` to tell them apart), `ForPolicy(policyID)` and `ForMarket(label)` a policy's or market's part. Each `SelectionEntry{Policy, Market, Source, Instruments, Contracts}` is the instruments one policy trades on one market, with `Source` being `SourcePairs` / `SourceUniverse` / `SourcePairlists`. The source of each (policy, market) has the precedence policy `pairs` > policy `universe` > root `pairs` > market `universe` > default `pairlists`; with none of them the refresh fails with `market X has no pairs or universe`. A futures producer also supplies roll metadata, `Production.Contracts` / `Selection.Contracts()` (`ContractSet`: product, mode, the main contract and the chain), and `DiffContracts(prev, cur)` returns the main-contract changes between two refreshes as `[]RollChange`; goods only supplies the data and does not roll automatically.

## Universes

`NewUniverse(cfg *config.UniverseConfig, rt *config.Config) (*Universe, *errs.Error)` compiles a `universe` configuration: one producer, an optional ranking and the filters that follow; `(*Universe).Select(deps, timeMS) (*Production, *errs.Error)` gives the instruments of the scoped market at that time. The producer is chosen by `UniverseConfig`, at most one:

| Configuration | Produces |
| --- | --- |
| `symbols` | An explicit list of instruments |
| `index` | The members of an index at the refresh time; `IndexGroup(index)` returns its membership group id (`000300.SH` or `index:000300.SH`) |
| `future` | Contracts of futures products: `mode: main` the dominant contract (the continuous contract when the market has one), `mode: chain` the contract chain |
| `producer` + `args` | A producer registered with `RegisterProducer`, or a filter that can produce; the built-in `option_chain` (`OptionChainName`) produces the options of an underlying that are listed and unexpired at the refresh time |
| none | Every instrument the market lists on its data venue |

`top_by` (`amount` / `quote` / `volume`) ranks by the average turnover or volume over `back_period`, `max` keeps the first N, `min_value` is in the account base currency (units for `volume`); `filters` run in order after the producer and the ranking.

```go
goods.MustRegisterProducer("TopGainers", func(args map[string]any) (goods.Producer, *errs.Error) {
    return &topGainers{}, nil
})
```

In `RegisterProducer(name string, factory ProducerFactory) error`, `ProducerFactory` is `func(args map[string]any) (Producer, *errs.Error)`; an empty name, nil factory or duplicate name returns an error, `MustRegisterProducer` panics on error (for `init`), `UnregisterProducer(name)` removes one and `GetProducerFactory(name)` looks a factory up by name.

## Important Structures

### Filter

The interface exposes GetName() string, IsDisable() bool and Apply(ctx *FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error). Market data and configuration come through `ctx` (`FilterContext`); a filter that only transforms the candidate list ignores it. A filter that implements `ConfigValidator` (`Validate() *errs.Error`) is validated after `CreateFilter` decodes its configuration.

### IProducer

Extends Filter and Producer: `Produce(deps *FilterContext, timeMS int64) (*Production, *errs.Error)`, with `Production{Symbols, Contracts}`. It is a filter that can be the first entry of `pairlists` (`VolumePairList`, `MembershipFilter`).

### BaseFilter

Public fields are Name string, Disable bool and AllowEmpty bool. `Disable` is the yaml key `disable` and turns the entry off; `AllowEmpty` does not come from yaml and is true when `pairmgr.cron` is not set (symbols with empty data are kept).

### VolumePairFilter

Registered as `VolumePairList`. Fields: BaseFilter, Limit int, LimitRate float64, MinValue float64, CacheSecs int, BackPeriod string and TopBy string. BackPeriod is a timeframe string counted in the market's trading time (`20d` is 20 trading days). TopBy chooses the ranking value: empty is close*volume of each bar, `amount` / `quote` the turnover stored with the bar (falling back to close*volume), `volume` the traded volume; MinValue is in the account base currency (units for `volume`).

### PriceFilter
Price filter configuration structure.
- `MaxUnitValue float64` - Maximum of the smallest buy unit (buy step / board lot, else the amount precision step) times price, in quote currency
- `Precision float64` - Maximum tick/price ratio; 0 disables this check
- `Min float64` - Minimum price
- `Max float64` - Maximum price

### RateOfChangeFilter

Fields: BaseFilter, BackDays int, Min/Max float64 and CacheSecs int.

### SpreadFilter
Placeholder: currently returns input unchanged; MaxRatio has no filtering effect.
- `MaxRatio float32` - Maximum bid-ask spread ratio relative to price, formula: 1-bid/ask

### CorrelationFilter
Correlation filter.
- `Min float64` - Minimum correlation
- `Max float64` - Maximum correlation
- `Timeframe string` - Time period
- `BackNum int` - Lookback number
- `TopN int` - Take top N
- `TopRate float64` - Maximum result count as a fraction of all symbols (yaml `top_rate`)
- `Sort string` - Sort method

Filtering only happens when `Timeframe` is set, `BackNum` is non-zero, and at least one of `Max`, `TopN` and `TopRate` is non-zero; `BackNum` below 10 is an error.

### VolatilityFilter
Volatility filter using StdDev(ln(close / prev_close)) * sqrt(num), where `num` is the number of daily returns (BackDays-1, fewer when history is short).
- `BackDays int` - Number of candlestick days to look back
- `Max float64` - Maximum volatility score
- `Min float64` - Minimum volatility score

### AgeFilter
Listing time filter.
- `Min int` - Minimum listing days
- `Max int` - Maximum listing days, 0 is unlimited; symbols listed for more than Max days are removed

### BlockFilter
A variety blacklist filter used to filter specified varieties.
- `Pairs []string` - Varieties to be filtered

### OffsetFilter
Offset filter.
- `Reverse bool` - Whether to reverse
- `Offset int` - Offset value
- `Limit int` - Limit count
- `Rate float64` - Rate value

### ShuffleFilter
Random shuffle filter.
- `Seed int` - Random seed

### FundamentalFilter
Fundamentals filter: keeps the instruments whose fundamentals figure lies in a range and optionally ranks them by it. The figure is read point-in-time: at refresh time T only reports published at or before T are visible.
- `Statement string` - Statement: income / balance / cashflow / valuation
- `Period string` - Read view; empty is the latest published report (the daily snapshot for valuation)
- `Field string` - Field, `<field>` or `<field>@prev|yoy|growth|yoy_growth`
- `Min *float64`, `Max *float64` - Written bounds are enforced (0 included); leave a bound out for none
- `MaxAge string` - A figure published longer ago than this is treated as missing
- `Missing string` - Instruments without a usable figure: `drop` (default) / `keep`
- `Sort string`, `Limit int` - Order `asc` / `desc` and keep the first N

### MembershipFilter
Membership filter: selects instruments by the groups they belong to at the refresh time (index constituents, sector classifications, flags). A group is written as its id (`index:000300.SH`, `sector:SW2021:801010.SI`, `flag:risk_warning`) or as a prefix ending with `:`. As the first entry of `pairlists` it is the producer.
- `Include []string` - Keep members of any of these groups
- `Exclude []string` - Then drop members of any of these groups
- `UnknownGroup string` - When a configured group has no stored membership: `error` (default) / `ignore`

### TradedFilter
Keeps the instruments that traded in the last completed session before the refresh time: instruments sharing a trading calendar are compared with each other, and one without a bar, with an older bar or with zero volume is dropped. Outside a back-test the current status of the instrument master is also applied (a suspended instrument is dropped).
- `Timeframe string` - A timeframe in which every traded instrument has a bar per session, default `1d`

### ScriptFilter
Runs a filter-slot script over the candidate instruments; the host belongs to each Runtime's instrument catalog: the entry layer gives it to the Process with `runtime.Process.SetScriptFilterHost`, each Runtime attaches it to its `Catalog` with `goods.AttachScriptFilterHost(catalog, host)` at construction, and it is released with the catalog; a catalog without a host passes the candidates through.
- `Script string` - Script name
- `Params map[string]any` - Script parameters
- `TopN int` - Keep the first N
- `OnError string` - When the script fails: `passthrough` (default, the candidates are returned unchanged) / `empty`

### GetPairFiltersWithConfig
`GetPairFiltersWithConfig(items []*config.CommonPairFilter, withInvalid bool, cfg *config.Config) ([]Filter, *errs.Error)` creates the list of trading pair filters from the task configuration.

Parameters:
- `items []*config.CommonPairFilter` - Filter configuration list
- `withInvalid bool` - Whether to include disabled filters
- `cfg *config.Config` - Task configuration

Returns:
- `[]Filter` - List of filter interfaces
- `*errs.Error` - Error information during creation

### RefreshPairList

`RefreshPairList(deps *FilterContext, timeMS int64) ([]*orm.Instrument, *errs.Error)`
Refresh the owning task's instruments: `RefreshSelection` chooses the instruments of every (policy, market), their union becomes the runtime's instruments, and only the supplied `deps.Core` is updated.

Returns:
- `[]*orm.Instrument` - The selected instruments
- `*errs.Error` - Error information during refresh

### FilterPairs

`FilterPairs(filters []Filter, deps *FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error)` applies already-built filters to the given pairs in order; it returns an error when `deps` or its Symbols/Config/Core is missing. When `deps` is not scoped to one market, every market filters the pairs that belong to it against its own data venue.

### GetSymbolVols

`GetSymbolVols(deps *FilterContext, symbols []string, tf string, num int, endMS int64, withEmpty bool) ([]*SymbolVol, *errs.Error)` reads and sorts the average quote volume of symbols; in `SymbolVol{Symbol, Vol, Price, Rate}`, `Rate` converts the quote currency into the account base currency (0 means 1).

## Registration and explicit calls

This complete example registers a symbol-list filter. Import its package in your strategy project, then select name: KeepBTC in pairlists. The first filter must still be a producer.

```go
package filters

import (
    "strings"
    "github.com/banbox/banbot/goods"
    "github.com/banbox/banexg/errs"
)

type KeepBTC struct { goods.BaseFilter }

func (f *KeepBTC) Apply(_ *goods.FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error) {
    result := make([]string, 0, len(pairs))
    for _, pair := range pairs {
        if strings.HasPrefix(pair, "BTC/") { result = append(result, pair) }
    }
    return result, nil
}

func init() {
    goods.MustRegisterFilter("KeepBTC", func(base goods.BaseFilter) goods.Filter {
        return &KeepBTC{BaseFilter: base}
    })
}
```

`RegisterFilter(name, factory) error` returns an error for an empty name, nil factory or duplicate name, `MustRegisterFilter` panics on error (for `init`) and `UnregisterFilter(name)` removes one; `GetFilterFactory(name string) (FilterFactory, bool)` looks up a registered factory by name. `CreateFilter(cfg, allowEmpty)` returns `(Filter, *errs.Error)` and decodes configuration into the instance. `GetPairFiltersWithConfig(items []*config.CommonPairFilter, withInvalid bool, cfg *config.Config) ([]Filter, *errs.Error)` uses the given configuration. withInvalid includes disabled filters; it does not tolerate unknown names.

Filters all use `Apply`; producers all use `Produce`.

`FilterContext` also has `AllowRetiredPairs bool` and `SkippedPairs []download.SkippedPair`, used only by factor Weights backtests: the first keeps static pairs the exchange no longer lists in the pool when the catalog has their data inside the backtest window; the second is filled by `RefreshPairList` with the static pairs left out because they have no data inside the window.

Embedded applications use `RefreshPairList(deps *FilterContext, timeMS int64)`, returning `([]*orm.Instrument, *errs.Error)`. Supply Core/Clock/Config/Symbols/Storage/Markets and other dependencies from one task. Custom filters implement `Apply(ctx *FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error)`.

CacheSecs of VolumePairFilter and RateOfChangeFilter currently does not control caching. Sort recognizes asc/desc only, and CorrelationFilter is skipped with fewer than four usable series. PriceFilter always uses the latest single 1h K-line close; RateOfChangeFilter and VolatilityFilter use 1d K-lines (BackDays bars). See the [filter guide](../guide/pair_filters.md).
