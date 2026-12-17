---
title: "Symbol Manager"
---

You can specify the list of trading instruments directly in the yaml configuration file through `pairs`, or you can automatically filter the trading list through the instrument manager.

When you use `pairs` to specify the instrument list, the instrument filter is not enabled by default. But you can set `pairmgr.force_filters` to true to enable it and filter the given instrument list.

## Runtime
The pair filters run once at startup and can be refreshed regularly with `pairmgr.cron`; a backtest refreshes on the backtest clock. The refresh keys (`pairmgr.cron`, `pos_on_rotation`, `use_latest`, `force_filters`, `offset` / `limit`) and the behavior in each run mode, including that `pairmgr.cron` and `pairlists` do not apply on the default dry-run / live path, are described in [Universe · When It Is Refreshed](./universe.md#when-it-is-refreshed).

## All supported filters
* VolumePairList
* PriceFilter
* RateOfChangeFilter
* SpreadFilter (placeholder; does not filter)
* CorrelationFilter
* VolatilityFilter
* AgeFilter
* BlockFilter
* OffsetFilter
* ShuffleFilter
* MembershipFilter
* FundamentalFilter
* TradedFilter
* ScriptFilter (script filter: `script`, `params`, `top_n`, `on_error`; the script comes from a filter-slot script; on failure the candidates pass through unless `on_error: empty` is set and empty results are allowed)

The first entry of the yaml filter list must be a filter that produces symbols. The built-in producers are `VolumePairList` (all instruments of the market ranked by turnover) and `MembershipFilter` (the constituents of an index or another group); a custom producer must implement `IProducer`. Any filter can be switched off temporarily with `disable: true` without deleting its configuration.

## Universe (per-market selection)

The source priority, the producers (`symbols`, `index`, `future`, `producer` + `args`, `option_chain`), ranking, refresh timing and back-test point-in-time semantics are described in [Universe](./universe.md); the `main` and `chain` modes of futures are in [Continuous futures](./continuous_futures.md). Filters go in `universe.filters` or the root `pairlists` with the same syntax; their parameters are described in the sections below.

## VolumePairList
Sort/filter currency pairs by volume. When it is the first, it will calculate the volume of all instruments in the period specified by `back_period` and return it in descending order.
```yaml
- name: VolumePairList # Sort all trading pairs by volume value in descending order
  limit: 100 # Take the first 100
  min_value: 100000 # Minimum mean turnover per bar (in base_currency)
  back_period: 3d # Lookback, counted in the market's trading days
  top_by: "" # empty = mean(close*volume); amount/quote use the bar's own turnover; volume uses the traded quantity
```
In markets with a trading calendar (stocks, futures) `back_period` counts trading days (`20d` = the last 20 trading days). With a non-empty `top_by`, `min_value` is converted to the base currency by FX rate, and a missing rate is an error.
## PriceFilter
Allows filtering instrument lists by price.
```yaml
- name: PriceFilter # Price filter
  max_unit_value: 100 # Maximum of (minimum buy unit x price), in the quote currency.
  precision: 0.0015 # Filter trading pairs by price precision, maximum tick/price ratio; 0 disables this check
  min: 0.001 # Minimum price
  max: 100000 # Maximum price
```
## RateOfChangeFilter
Volatility filter.
```yaml
- name: RateOfChangeFilter # Volatility filter
  back_days: 5 # Number of days to review the candle
  min: 0.03 # Minimum price change ratio
  max: 10 # Maximum price change ratio
```
## SpreadFilter
Currently a configuration placeholder: Filter returns its input unchanged and `max_ratio` has no effect. Do not rely on it for liquidity protection.
```yaml
- name: SpreadFilter # Liquidity filter
  max_ratio: 0.005 # Formula: 1-bid/ask, the maximum ratio of bid-ask spread to price
```
## CorrelationFilter
Correlation coefficient filter.
```yaml
- name: CorrelationFilter # Correlation filter
  min: -1 # Used to filter the average correlation between the current currency and the entire market; the default is 0, which means it is not enabled
  max: 1 # Used to filter the average correlation between the current currency and the entire market; the default is 0, which means it is not enabled
  timeframe: 5m # Data period used to calculate correlation
  back_num: 70 # Length of data for calculating correlation review
  sort: asc # Greedily prefer low correlation with already selected symbols
  top_n: 50 # Maximum result count; 0 is unlimited
  top_rate: 0.1 # Maximum result count as a fraction of all symbols; 0 is unlimited
```
The filter only takes effect when `timeframe` is set, `back_num` is non-zero, and at least one of `max`, `top_n` and `top_rate` is non-zero.
## VolatilityFilter
Volatility filter. Formula: StdDev(ln(c_t/c_{t-1})) * sqrt(number of returns), where the number of returns is back_days-1 (fewer when history is short)
```yaml
- name: VolatilityFilter # Volatility filter, formula: StdDev(ln(c_t/c_{t-1})) * sqrt(number of returns)
  back_days: 10 # Number of days to review the candle
  max: 1 # Maximum value of the volatility score. The larger the value, the more it allows for some targets that change very drastically at the 1d level
  min: 0.05 # Minimum value of the volatility score. The smaller the value, the more it allows for some targets that change very little at the 1d level
```
## AgeFilter
Filter by the listing time of the symbol.
```yaml
- name: AgeFilter # Filter by the listing days of the target
  min: 5 # Minimum listing days
  max: 0 # Maximum listing days; 0 is unlimited
```
## BlockFilter
A variety blacklist filter used to filter specified varieties.
```yaml
 - name: BlockFilter
   pairs: [BTC]
```
## OffsetFilter
According to the given offset, take the specified number of symbols. Usually used at the end
```yaml
- name: OffsetFilter # Offset limit selection. Usually used at the end
  reverse: false # true reverses the list before the offset is applied
  offset: 10 # Skip the first 10
  rate: 0 # 0 < rate < 1 keeps that share (rounded), then limit applies
  limit: 30 # Take up to 30
```
## ShuffleFilter
Random shuffle
```yaml
- name: ShuffleFilter # Random shuffle
  seed: 42 # Random number seed, optional
```

## MembershipFilter
Filters by group membership: index constituents, sector classification, flags (risk warning, suspended). Membership is evaluated at the time of the refresh: an instrument added to an index on day T is not part of refreshes before T. A backtest uses its current time and never sees future constituents.

A group is written as its id (`index:000300.SH`, `sector:SW2021:801010.SI`, `flag:risk_warning`, `flag:suspended`) or as a prefix ending with a colon (`sector:SW2021:` means any sector of that classification). The group data must have been synced into the database.
```yaml
- name: MembershipFilter
  include: [index:000300.SH] # keep members of any of these groups
  exclude: [flag:risk_warning, flag:suspended] # then drop members of any of these groups
  unknown_group: error # a group without any stored data: error (default) / ignore (treated as having no members)
```
As the first entry of `pairlists` it produces the universe: the members of the `include` groups at the time of the refresh (without the `exclude` members), restricted to instruments the market's data venue still lists, in symbol order.

## FundamentalFilter
Keeps instruments whose fundamentals figure lies in a range, and can rank by it. The value comes from the latest report **published** at the time of the refresh: in a backtest a report is invisible before its publication time, and a restatement takes effect from its own publication time.
```yaml
- name: FundamentalFilter
  statement: valuation # income / balance / cashflow / valuation
  period: '' # read view; empty = default: latest published report for statements, daily snapshot for valuation; or annual / quarter / ttm
  field: market_cap # field name, optionally with a view: net_income@yoy_growth
  min: 5000000000 # lower bound
  # max: 40 # upper bound. A written bound is enforced (0 included): leave the line out for no limit
  max_age: 10d # a report published longer ago than this counts as no value; default: unlimited for statements, 45d for daily valuation
  missing: drop # instruments without a usable value: drop (default) / keep
  sort: desc # asc / desc: order by the value, ties by symbol
  limit: 100 # with sort: keep the first N
```
The views of `field` (`@prev`, `@yoy`, `@growth`, `@yoy_growth`), the handling of instruments without a usable value, point-in-time semantics and currency are described in [Point-in-time fundamentals](./fundamentals.md#using-in-pair-selection).

## TradedFilter
Keeps instruments that traded in the last completed session, to drop instruments that have been suspended for a while or have no turnover. It compares the last bar before the refresh time among the candidates that share a trading calendar: an instrument whose last bar is older than its peers', or has zero volume, is dropped.
```yaml
- name: TradedFilter
  timeframe: 1d # bar timeframe used for the check, default 1d
```
Bars carry no suspension flag, so a suspension that starts on the refresh day has to be excluded with the `flag:suspended` group of `MembershipFilter`. In live trading, instruments whose current status in the instrument master is suspended are dropped as well.

### Example: index universe, no risk-warning stocks, market-cap and P/E range
```yaml
pairmgr:
  cron: "0 0 1 * * *" # refresh daily
pairlists:
  - name: MembershipFilter
    include: [index:000300.SH]
    exclude: [flag:risk_warning, flag:suspended]
  - name: FundamentalFilter
    statement: valuation
    field: market_cap
    min: 5000000000
  - name: FundamentalFilter
    statement: valuation
    field: pe_ttm
    min: 0
    max: 40
```

## Configuration and data limits

Place filters in the root `pairlists` list. They run in order, followed by `pairmgr.offset`/`limit`. For example:

```yaml
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
pairmgr:
  cron: "0 0 */6 * * *"
  pos_on_rotation: hold
pairlists:
  - name: VolumePairList
    back_period: 3d
    limit: 100
    min_value: 100000
  - name: AgeFilter
    min: 30
  - name: PriceFilter
    precision: 0.0015
  - name: OffsetFilter
    limit: 20
```

`VolumePairList` ranks historical mean(close*volume) per bar and checks minimum order cost. This is not exchange 24-hour turnover; min_value depends on the calculation timeframe. `limit_rate` truncates by proportion before limit caps the count. VolumePairList/RateOfChangeFilter accept `cache_secs` but currently do not implement caching with it; use cron to schedule refreshes.

Static `pairs` bypass configured filters by default, but still undergo market/minimum-order validation. Even with force_filters, the first configured filter must be a producer; subsequent filters process the static pool. Short BTC names expand using the `type` and `quote` of their market; full spot symbols look like BTC/USDT and linear perpetuals like BTC/USDT:USDT.

PriceFilter uses the latest 1h close; `max_unit_value` checks the smallest buy unit times price (the buy quantity step; the board lot of a stock without one; otherwise the amount precision step), not the value of a price tick. RateOfChangeFilter uses daily `(highest-lowest)/lowest`; VolatilityFilter uses a daily return volatility score. Missing history affects selection. Without cron, allow-empty mode may retain symbols; AgeFilter can ban entries until listing age is reached instead of immediately removing young symbols.

CorrelationFilter requires back_num≥10; fewer than four usable series returns the original list. Without sort: asc/desc it preserves input order, so top_n does not automatically choose the lowest correlations. Sorting is greedy, not cluster optimization. Setting only min does not activate filtering: also set max, top_n or top_rate.

ShuffleFilter accepts a reproducible fixed seed. OffsetFilter reverses first only when `reverse: true`, then applies offset, then rate/limit; offset is zero-based and an out-of-range offset returns an empty list. See [goods API](../api/goods.md) for custom registration.
