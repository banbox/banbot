---
title: "Universe"
---

A universe decides which instruments a strategy trades on a market: a producer names the candidates, an optional turnover ranking keeps the first N, and filters run after that in order. This page covers the precedence of instrument sources, the producers, the ranking parameters, when the universe is refreshed, and the point-in-time semantics in back-tests. See [Pair Filters](./pair_filters.md) for the parameters of each filter and [Multi-Market Configuration](./multi_market.md) for how markets are written.

## Where Instruments Come From

Selection runs per (policy, market): every `run_policy` entry decides its source independently on each market it runs on (`run_policy[].markets`, all markets when omitted), highest priority first:

1. the policy's own `pairs` (resolved inside the policy's markets only);
2. the policy's own `universe`;
3. when the policy has neither `pairs` nor `universe`, the root `pairs` that belong to the market;
4. the market's `markets.<label>.universe`;
5. the root `pairlists` (the default universe);
6. otherwise the error `market X has no pairs or universe: write ...` (not raised when the policy does not run on that market).

Notes:

- Fixed instruments on one market do not make other markets fixed.
- A name no market lists, and a misspelled name in `universe.symbols`, are errors; they are never skipped.
- One source of one market is computed once and shared by the policies that use it.
- An error of a policy carries the prefix `run_policy <name>:`; with several markets configured it also carries `market <label>:`.

### Instrument Names and `label@symbol`

A name can be a full symbol (`600519.SH`, `BTC/USDT:USDT`), a short name expanded by the market's `quote` (`BTC`), or `label@name` (`us_stock@AAPL`, `crypto@BTC/USDT`). The same symbol can belong to two markets; they are two independent instruments (two sids, two jobs). A name without a label is resolved in each market of the policy, a name with a label only in that market.

## Configuration

`universe` is written under a market (the default universe of every policy on that market) or under a `run_policy` entry (it overrides the market's).

```yaml
markets:
  crypto:
    venue: binance
    type: spot
    quote: USDT
    universe:                  # no producer: every instrument the data venue lists
      top_by: quote            # rank by turnover
      max: 50                  # keep the first 50
      min_value: 1000000       # minimum average turnover, in base_currency
      back_period: 20d         # look-back window
  cn_stock:
    data: tushare
    asset: stock
    universe:
      index: 000300.SH         # index members as of the refresh time
      top_by: amount
      max: 50
      min_value: 50000000
      back_period: 20d         # the last 20 trading days
      filters:                 # applied in order after the ranking, written like pairlists
        - {name: AgeFilter, min: 60}
        - name: FundamentalFilter
          statement: valuation
          field: pe_ttm
          min: 0
          max: 40
  cn_future:
    data: tushare
    asset: future
    universe:
      future: {products: [rb, ag], mode: main}
venues:
  tushare: {api_key: your-tushare-token}
base_currency: USD
pairmgr:
  cron: "0 0 1 * * *"          # refresh daily
  pos_on_rotation: close
run_policy:
  - name: Demo
    markets: [crypto, cn_stock]             # uses the universe of each of the two markets
  - name: Demo2
    markets: [cn_stock]
    universe: {symbols: [600519.SH, 000001.SZ]}   # the policy's universe overrides the market's
  - name: Demo3
    markets: [cn_future]
    universe:
      future: {product: rb, mode: chain, depth: 3, min_days: 5}
  - name: Demo4
    markets: [crypto, cn_stock]
    pairs: [crypto@BTC/USDT, 600519.SH]     # the policy's pairs win over any universe
```

| Key | Meaning |
| --- | --- |
| `symbols` | Producer: an explicit list of instruments |
| `index` | Producer: the members of an index |
| `future` | Producer: the dominant contract or the contract chain of futures products |
| `producer` + `args` | Producer: a registered producer selected by name, `args` are its settings |
| `top_by` | Ranking: `amount`, `quote` or `volume` |
| `max` | Keep the first N |
| `min_value` | Lower bound of the ranking value; needs `top_by` |
| `back_period` | Look-back window of the ranking; needs `top_by` |
| `filters` | Filters applied in order after the producer and the ranking |

At most one of `symbols`, `index`, `future` and `producer` is set; none means every instrument the data venue lists. The configuration is validated when it is loaded:

| Configuration | Error |
| --- | --- |
| An unknown key | `unknown key "x", expected: symbols, index, future, producer, args, top_by, max, min_value, back_period, filters` |
| Several producers | `set at most one producer, got symbols and index` |
| `args` without `producer` | ``args needs `producer` `` |
| A wrong `top_by` value | `unknown ranking "x", expected one of: amount, quote, volume` |
| `min_value` or `back_period` without `top_by` | `min_value and back_period need top_by` |
| Negative `max` or `min_value` | `max and min_value must not be negative` |
| A malformed `back_period` | `bad period "x", want a number and a unit like 20d or 4h` |

Errors start with the location of the key, such as `markets.cn_stock.universe.top_by: ...` or `run_policy[0].universe: ...`.

## Producers

### All Listed Instruments

Without a producer the candidates are all instruments the data venue lists now and the market accepts (they pass the market's `asset`, `kind` and `settle` filters; the quote currency is limited to the market's `quote`). It is usually combined with `top_by` + `max`.

### `symbols`: Explicit List

Names are resolved inside the market, and a misspelled name is an error. The listed instruments still go through the minimum order cost check before the ranking and the filters.

### `index`: Index Members

Write the index code (`000300.SH`) or the full group id (`index:000300.SH`). The candidates are the instruments that are members of the index at the refresh time; only instruments of this market that the data venue still lists are kept, ordered by symbol. The membership data has to be synced first:

```shell
bot series ref-sync --groups index:000300.SH
```

A group without any stored data fails with `membership group index:000300.SH has no stored rows: sync it, fix the name, or set unknown_group: ignore`.

### `future`: Futures Contracts

| Key | Meaning |
| --- | --- |
| `product` / `products` | Product code (`rb`, `ES`), one or several; required |
| `mode` | `main` (default): the dominant contract of each product; `chain`: the contract chain ascending by expiry |
| `depth` | `chain` only: keep the N nearest contracts, 0 = all |
| `min_days` | `chain` only: drop contracts that expire within N days |

- `main`: when the market has a continuous contract of the product, the continuous contract itself is produced; the strategy runs on it and rolling is done by the roll table, see [Continuous Futures](./continuous_futures.md). When the market has none, the dominant contract of the moment is produced. A product without a dominant contract at the refresh time fails with `product X has no dominant contract at ...`.
- `chain`: only dated contracts are produced, never the continuous contract.
- `depth` and `min_days` under `main` fail with `depth and min_days apply to mode chain only`.

Outside back-tests the data venue is asked for the current contract chain and dominant contract; a venue without a contract chain capability is an error. A back-test never asks the venue (it only lists the contracts trading now): the chain at the refresh time is rebuilt from the listing and expiry dates of the instrument master, the dominant contract is the one with the largest turnover on the previous trading day, and without bars the nearest unexpired contract.

### `producer`: Selected by Name

`producer` is either a custom producer registered with `goods.RegisterProducer` or a pair filter that can produce instruments (`VolumePairList`, `MembershipFilter`; `args` are then the filter's settings).

```yaml
markets:
  cn_stock:
    data: tushare
    asset: stock
    universe:
      producer: MembershipFilter
      args:
        include: ["index:000300.SH", "index:000905.SH"]
        exclude: ["flag:risk_warning", "flag:suspended"]
```

The built-in `option_chain` produces the option chain of an underlying at the refresh time, see [Options and Bonds](./options_bonds.md).

:::tip[Outside the stable import set]
Registering a producer imports the engine package `goods`, which is not in the [stable import set](./strat_custom.md#sdk_imports): it carries no compatibility promise, and hosts that whitelist imports reject it.
:::

A custom producer implements the `goods.Producer` interface and is registered at program start:

```go
type topGainers struct{ n int }

func (p *topGainers) GetName() string { return "top_gainers" }

// deps is scoped to one market; timeMS is the refresh time (the simulated clock in a back-test) and must be answered for
func (p *topGainers) Produce(deps *goods.FilterContext, timeMS int64) (*goods.Production, *errs.Error) {
	symbols := []string{ /* canonical symbols of the market's data venue */ }
	return &goods.Production{Symbols: symbols}, nil
}

func init() {
	goods.MustRegisterProducer("top_gainers", func(args map[string]any) (goods.Producer, *errs.Error) {
		n, _ := args["n"].(int)
		return &topGainers{n: n}, nil
	})
}
```

```yaml
universe:
  producer: top_gainers
  args: {n: 20}
```

A name that is not registered fails with `unknown producer: top_gainers`.

## Ranking and Truncation

`top_by` reads the stored bars, averages the ranking value of each candidate over the bars of the look-back window, and sorts descending:

| `top_by` | Ranking value |
| --- | --- |
| `amount` / `quote` | The turnover the bar carries (the `quote` column for crypto, the `amount` column for stocks and futures); `close * volume` for a bar without turnover |
| `volume` | Traded volume |

- **`back_period`**: counted in the market's own trading time. `20d` is the last 20 trading days (20 daily bars), a period below a day is that many hourly or minute bars; `1d` when omitted. On a market with a trading calendar a period of a week or longer has to be written in days: `1w` and `1M` fail with `back_period "1w" is ambiguous on market cn_stock, which has a trading calendar: count trading days (e.g. 7d)`. See [Calendars and Sessions](./calendar_sessions.md).
- **`min_value`**: for `amount` / `quote` it is an amount in `base_currency`; each instrument's turnover is converted from its quote currency into the base currency before it is compared. For `volume` it is a quantity and nothing is converted. The rate is the stored `fx_rate` series as of the refresh time (sync it with `bot series ref-sync --fx USD/CNY`); a quote currency equal to the base currency needs no rate. A missing rate fails with `fx_unavailable: no CNY/USD rate at ... to value turnover in the base currency`; it is never assumed to be 1.
- **`max`**: with `top_by` the first N of the ranking are kept; without `top_by` the first N in the producer's order.
- An instrument with fewer bars than the window has a ranking value of 0. With `pairmgr.cron` configured, instruments with a value of 0 are dropped; without it they stay.
- After the ranking the minimum order cost is checked: instruments whose minimum order the account's stake cannot buy are dropped.

`pairmgr.offset` and `pairmgr.limit` apply to explicit `pairs` and to `pairlists` only, not to a `universe` (use `max`).

## Filters

`filters` are written like `pairlists` entries and run in order after the producer and the ranking. See [Pair Filters](./pair_filters.md) for the available filters and their parameters, and [Point-in-Time Fundamentals](./fundamentals.md) for the point-in-time semantics of `FundamentalFilter`.

Explicit `pairs` skip the filters by default. With `pairmgr.force_filters: true` the filters of `pairlists` after its first entry are applied to explicit `pairs` as well.

## `pairlists`: the Default Universe

A market without any other source uses the root `pairlists`: its first enabled entry must be able to produce instruments (`VolumePairList`, `MembershipFilter`), the others are filters, and `pairmgr.offset` / `limit` are applied last.

```yaml
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
pairmgr:
  cron: "0 0 */6 * * *"
  offset: 0
  limit: 30
pairlists:
  - name: VolumePairList
    back_period: 3d
    limit: 100
  - name: AgeFilter
    min: 30
```

## When It Is Refreshed

| Key | Meaning |
| --- | --- |
| `pairmgr.cron` | Cron expression of the refresh (6 fields, with seconds) |
| `pairmgr.pos_on_rotation` | When an instrument leaves the universe: `hold` (default) keeps the position and stops new entries, `close` exits the position first |
| `pairmgr.use_latest` | In a back-test without `cron`: whether the instruments are selected as of the latest date |
| `pairmgr.force_filters` | Whether the filters of `pairlists` apply to explicit `pairs` |
| `pairmgr.offset` / `limit` | Skip the first N / keep at most N of explicit `pairs` and of the `pairlists` result |

- **Back-test**: selected once at the start; with `pairmgr.cron` it is refreshed periodically by the simulated clock, each time answering for the refresh time.
- **Live and dry-run of time-series strategies**: the instruments are fixed at start-up and come from the account's `execution.instruments` declaration and the configured `pairs`; `pairmgr.cron` and `pairlists` have no effect and are reported at start-up with the warning `config key is ignored by the execution-backed live path`. See [Live Trading](./live_trading.md).
- Data tools (such as `series fin-down`) without `--pairs` select once by the same rules at the current time.

## Point-in-Time Semantics in Back-Tests

In a back-test with `pairmgr.cron`, every refresh only uses what existed at the refresh time:

- `index`, `MembershipFilter`: a membership is an interval `[added, removed)`. An instrument added at T is not a member before T, and one removed at T is not a member from T on, so different refresh times give different members.
- `FundamentalFilter`: only reports published at or before the refresh time are seen.
- `future`: the contract chain is rebuilt from the listing and expiry state of the instrument master at that time.
- `top_by`: only bars before the refresh time are read.
- `option_chain`: only contracts listed and not yet expired at that time.

"All listed instruments" (no producer) comes from the data venue's current market list (or the snapshot named by `venues.<venue id>.market_snapshot`); delisted instruments that are not in it cannot be selected.

## Relation to the Factor Engine

The `universe` of a factor engine (`engine: factor`) policy is its own rolling universe configuration with different fields, see [Multi-Factor and Cross-Sectional Strategies](./factor.md#point-in-time-rolling-liquidity-universe). The storage replay of a factor strategy decides its root instrument set with the priority of this page too (root `pairs`, market `universe`, `pairlists`); the strategy's own `pairs` replaces it, see [Complete storage replay configuration](./factor.md#complete-storage-replay-configuration).
