---
title: "Multi-Market Configuration"
---

One banbot runtime can research and trade several markets at once: crypto, US stocks, Hong Kong stocks, A-shares, futures, forex and bonds. Markets are declared entirely in the configuration and strategy code carries no market branches. This page is a task-oriented guide: how to declare markets, data and trading venues, accounts and the base currency, and how to move the same strategy to another market by changing configuration only.

The full description of every `markets` key, the default rules and the validation error table live in [Configuration: Markets, Venues and Accounts](./configuration.md#markets-venues-and-accounts); the key table is not repeated here.

## Three concepts

| Concept | Where | Meaning |
| --- | --- | --- |
| Market | `markets.<label>` | A set of instruments plus their rules and calendar. You choose the label; it must match `^[a-z][a-z0-9_]*$` |
| Venue | `venue` / `data` / `broker`, options under `venues.<venue id>` | A data source or trading channel registered in banexg, e.g. `binance`, `tushare`, `eodhd`, `longbridge` |
| Account | `accounts.<name>` | A set of credentials bound to one trading venue; an account without credentials is a paper account |

There is no "current exchange" or "main market": all markets are equal and are processed in label order. Each market picks one embedded rule profile through `profile` (lot, T+N, fees, margin, see [Trading Rules](./trading_rules.md)); the trading calendar of an instrument comes from the metadata of the data venue (see [Trading Calendars and Sessions](./calendar_sessions.md)).

## Declaring a market

A market answers four questions: where bars are read from, where orders go, which rule profile applies, and which of the venue's instruments belong to it. There are three shapes, by how data and trading relate.

### Data and trading on the same venue

Use the `venue` shorthand. Crypto exchanges usually look like this:

```yaml
name: crypto_perp
env: dry_run
markets:
  crypto:  # the label is the embedded profile crypto
    venue: binance  # data and broker are the same venue
    type: linear
    kind: perp
    quote: USDT
venues:
  binance:
    fees:
      linear: {taker: 0.0005, maker: 0.0002}
base_currency: USDT  # optional: derived from quote
leverage: 2
stake_amount: 100
wallet_amounts: {USDT: 10000}
time_start: "20240101"
time_end: "20250101"
run_timeframes: [1h]
run_policy:
  - name: Demo
pairs: [BTC, 'ETH/USDT:USDT']  # BTC expands to BTC/USDT:USDT by quote
accounts:
  main:  # one trading venue only, so venue may be omitted
    prod: {api_key: vvv, api_secret: vvv}
    test: {api_key: vvv, api_secret: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

### A data venue and a separate broker

For stocks and similar markets the data source and the broker are usually two companies: `data` names the venue bars and reference data are read from (it must serve klines), `broker` names the venue orders are sent to (it must support trading). `venue` cannot be combined with `data`/`broker`.

```yaml
name: us_live
env: prod
markets:
  us_stock:  # the label is the embedded profile us_stock
    data: eodhd
    broker: longbridge
    asset: [stock, etf]
venues:
  eodhd:
    api_key: your-eodhd-token
base_currency: USD
stake_amount: 2000
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [AAPL.US, MSFT.US]
accounts:
  main:
    venue: longbridge  # must be the broker of a market
    prod: {api_key: vvv, api_secret: vvv, token: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

The token of a data venue goes under `venues.<venue id>` (e.g. `api_key`); trading credentials go under `accounts`. The credential fields and extra options each venue needs are described in the banexg documentation of that venue.

### A research-only market

A market without `broker` (only `data`) can only be researched and backtested: strategies can subscribe to it, backtest on it and use it as reference data, but it has no trading venue, so a live order fails with `market <label> has no broker: ... can only be researched and backtested`. Accounts cannot name a `venue` in this case.

```yaml
name: ashare_research
env: dry_run
markets:
  cn_stock:  # the label is the embedded profile cn_stock
    data: tushare
    asset: stock
venues:
  tushare:
    api_key: your-tushare-token  # token of the data venue
base_currency: CNY
stake_amount: 20000
wallet_amounts: {CNY: 1000000}
time_start: "20220101"
time_end: "20250101"
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [600519.SH, 000001.SZ]
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

### Labels and profiles

When the label itself is an embedded profile name (`bond`, `cn_future`, `cn_stock`, `crypto`, `forex`, `hk_stock`, `us_future`, `us_stock`) `profile` may be omitted; any other label must name its `profile`. Several markets may use the same profile:

```yaml
markets:
  us:
    profile: us_stock
    data: eodhd
    asset: [stock, etf]
  hk:
    profile: hk_stock
    data: eodhd
    asset: stock
```

`type`, `asset`, `kind`, `quote` and `settle` select which of the venue's instruments belong to the market; empty means no restriction.

### Generating a block and suggested values

`bot tool markets --json` lists the configured markets as catalogue items. `bot tool market-block --item item.json --json` (or `--label us --profile us_stock --data eodhd --asset stock,etf`) turns one item into the minimal valid `markets.<label>` block: `venue` when data and orders use the same venue, otherwise `data` and `broker`; `profile` only when it differs from the label; empty filters are left out. The block is checked by the same rules as the configuration loader (registered venues, klines and trading capabilities, profile, type, filters), so what it prints loads; a rejected item is `invalid_market` with the failing field. The result fields are in the [CLI JSON contract](./cli_json.md#market-and-reference-data-reads).

`bot tool suggest-values --sid N --market LABEL --json` suggests, for a stored instrument and the rule profile of that market, the notional of one lot (lot quantity x contract multiplier x the latest stored closed bar; an inverse contract: face value / price), the minimum order value, a stake amount, the initial margin of one lot (the rule set's own margin model) and a wallet of `--lots` lots. Every figure carries its formula and currency; the output lists the inputs (stored multiplier, lot, minimums, margin rate, the price and the end time of the bar that priced it, `as_of_ms`). They are suggestions, not venue limits and not advice. When an input is missing the value is `null` with a typed reason (`no_price`, `missing_multiplier`, `missing_lot`, `missing_margin`, `missing_input`) instead of a guess. Amounts are in the quote currency and are not converted to `base_currency`; use `tool fx-rates --engine` for that.

## Base currency, FX rates and wallets

- `base_currency` is the base currency: `stake_amount`, `strat.Notional` and other per-order amounts, wallets and account equity are expressed in it, whatever currency an instrument is priced in. The framework converts an amount into an order quantity through the FX rate, the contract multiplier, the margin and the lot.
- Without `base_currency` it is derived only when every market that declares `quote` lists exactly one, they are the same currency and no market is `type: inverse`; otherwise loading fails with `base_currency_required` (nothing to derive it from, e.g. markets priced in different currencies) or `base_currency_ambiguous` (a market lists several `quote` currencies, or a market is coin-margined). `quote` is a filter and the preference order of short names; the engine never silently takes the first one.
- Coin-margined markets (`type: inverse`): positions are margined and settled in the settle coin (for example `BTC`) and the ledger books cash in it (the key of `wallet_amounts` is `BTC`), while `quote` (for example `USD`) is only the pricing currency and does not say which currency equity is expressed in, so `base_currency` must be written. With the settle coin (`BTC`) stake amounts, wallets and equity are in coins; with `USD`/`USDT` they are converted at the pair price, taken from an instrument that quotes the pair (the contract's own `BTC/USD` price) or from `fx_rates`; a missing rate is `fx_unavailable` (see the FX convention).
  In a time-series `dry_run` or live configuration `base_currency` must be the settle coin (for example `BTC`), with `stake_amount` and `wallet_amounts` in coins. `base_currency` is one value per configuration, so such a configuration trades coin-margined contracts of one settle coin only (run BTC- and ETH-margined contracts from separate configurations). A backtest may use `USD`/`USDT` with several settle coins; if the initial funds are coins only, the reported total investment and return percentage are computed at an unknown rate (0) and are unusable, so use the settle coin as `base_currency` when you need the return.
- `fx_rates` are fixed conversion rates, written `"FROM/TO": rate`: 1 FROM is worth that many TO; the opposite direction is the reciprocal. They are meant for pairs no price series covers (e.g. treating `USDT` as 1 `USD`); other pairs use the latest price of an instrument quoting the pair.
- A missing rate is never counted as 0: the affected orders are rejected (`EvtOrderRejected`, reason `fx_unavailable`; `value_unavailable` when the account cannot be valued) and the account value is reported as unavailable.
- `wallet_amounts` is the starting capital of backtests and `dry_run`: keys are currency codes, values the starting balance in that currency. In `prod`/`test` it is the capital allocated to the robot and every account takes the amount of its own settlement currency; how the venue session of an account decides its instruments, settlement currency and capital is described in [Shared accounts and Hub](./execution.md).

```yaml
base_currency: USD
fx_rates: {USD/CNY: 7.2, USDT/USD: 1}  # 1 USD = 7.2 CNY; USDT counts as 1 USD
wallet_amounts: {USD: 100000}
stake_amount: 2000  # stake per order, a USD amount
```

### FX convention

Stored rates are the ordinary series `fx_rate` (timeframe `1d`, field `rate`) of the custom instrument `BASE/QUOTE` (`scope=custom`); `rate` is how many QUOTE one BASE is worth. Every conversion of the engine goes through one lookup (`refdata.FXRates`) with these rules:

- **Which close**: a day's close is usable from the end of that day (`end_ms`, the next 00:00 UTC), not during it, so nothing from the future is used; a lookup at time T takes the newest rate usable at or before T.
- **Weekends and holidays**: a missing day is neither zero nor interpolated; the last known rate carries forward with no staleness limit; times before the first row have no rate. Of several rows at one time the last written wins, and values that are not positive or not finite are dropped.
- **Route**: the same currency is 1; then the stored series `FROM/TO`, then `TO/FROM` (reciprocal); when neither exists the conversion goes through the base currency `base_currency`: `FROM -> base -> TO`, each leg direct then inverse, at the same time. The engine configures no other pivot currency and does not treat a stablecoin as its peg: in a conversion over the stored rates `USDT` and `USD` are two currencies, so either write the pair in `fx_rates` or list the currencies priced 1:1 with `base_currency` in `pegged_currencies` (account valuation counts them as 1; every other currency has no price assumption).
- **Priority**: ledger valuation first looks at the configured `fx_rates` (direct or inverse; they answer only their own pair and are no leg of a triangulation), then at the latest price of an instrument that quotes the pair, and only then at the stored rates (at the runtime clock; in a backtest the time of the current bar). Report conversion (live statistics and backtest reports) looks at `fx_rates`, then at the stored rates, and last at the rate the account wallet currently uses, at the exit time of each order (the entry time while open); one rate per order, no daily revaluation.
- **Missing**: no rate means "unavailable", never 1 and never 0. Sizing and admission return `fx_unavailable` (counted in `rejectCounts`, `EvtOrderRejected`); account valuation with a missing rate has `Available=false` and lists the currencies; in reports the affected orders are excluded and the currency is listed in `fxUnavailable`; the turnover conversion of pair filters raises an `fx_unavailable` error in strict mode and keeps the original currency with a warning otherwise.

The read-only access follows the engine: `bot tool fx-rates --base USD --quote CNY --start-ms ... --end-ms ... --json` returns the stored rows of a pair over a date range, paged (`time_ms` the day start, `known_ms` the instant it becomes usable, `rate`, `usable`); with `--engine` it returns the rate the engine uses at given times (`--at-ms`, or a `--start-ms/--end-ms/--step-ms` grid, default one day) with `source` (`stored`, `fixed`, `identity`, `unavailable`) and the stored rows read (`legs[]`). `--engine` applies the configuration's `fx_rates` and `base_currency` (`--via` overrides the pivot). The "latest instrument price" layer exists only while the engine runs and is not part of the read. Both backends (TimescaleDB, QuestDB) return the same results; nothing is written.

## Running a strategy on chosen markets

`run_policy[].markets` lists the market labels a strategy runs on, as one value or a list; omitted means every market. A label that is not configured fails with `run_policy[0].markets: unknown market "x", configured markets: ...`.

Instruments are decided per (strategy, market), highest priority first:

1. the strategy's own `pairs`;
2. the strategy's own `universe`;
3. the part of the root `pairs` that belongs to the market;
4. the market's `universe`;
5. `pairlists`.

With none of them loading fails with `market <label> has no pairs or universe: ...`. A market that uses `pairs` does not affect the others. See [Universe](./universe.md) for the universe syntax and [Continuous Futures](./continuous_futures.md) for main and continuous contracts.

### Instrument names and `label@symbol`

`pairs`, `run_policy[].pairs` and the keys of `pair_params` accept three forms:

| Form | Example | Resolution |
| --- | --- | --- |
| The venue's full symbol | `BTC/USDT`, `BTC/USDT:USDT`, `600519.SH`, `AAPL.US` | Looked up directly |
| Short name (base currency or code) | `BTC`, `AAPL` | Expanded to one instrument by the market's `quote`, then by `base_currency` |
| `label@name` | `us_stock@AAPL`, `crypto@BTC/USDT` | Resolved inside that market only |

The root `pairs` are looked up in every market in label order; a strategy's `pairs` only in that strategy's markets. The same symbol may belong to two markets: they are two independent instruments (two sids, two jobs). A name without a label takes one instrument in each market that lists it; with a label it takes only that market's. A bare `BTC/USDT` is the full spot name and never expands to the perpetual; write `BTC/USDT:USDT` or the short name `BTC` for the perpetual.

Possible resolution errors:

- `<name> is not an instrument of markets <labels>`: the instrument does not belong to the listed markets.
- ``symbol <name> is ambiguous: markets a, b; pass the market label (`label@<name>` in configuration)``: a place that needs a single instrument met a name shared by several markets without a label.
- `unknown market "x", markets are ...`: the market named by `label@` does not exist.

## Accounts and trading venues

One account drives exactly one **venue session** (a trading venue plus a market type): one ledger, one cash balance, one order stream and one sender lease. Which session an account trades is decided by `venue` and `market_type`. The rule is a single function (`config.Config.BindAccount`) that both the `bot trade` start and `bot tool validate-config --for live` run, so the static check and the start agree:

- `accounts.<name>.venue` is the venue the account trades on. It must be the broker of a market, otherwise loading fails with `accounts.<name>.venue: "x" is not the broker of any market`.
- `accounts.<name>.market_type` (`spot`, `margin`, `linear`, `inverse`, `option`, the `markets.<label>.type`) is the market type the account trades. It is required when the venue trades several market types and optional when it trades one. If no market of the venue has that type, loading fails with `account_market_type_invalid` (a market without `type` uses the venue default and matches no `market_type`: give the market a `type`).
- When the markets have one trading venue only, `venue` may be omitted and the account is bound to it. With several venues, a `market_type` that only one venue has markets of also fixes the venue.
- Everything else has to be written down: with several trading venues the account must name its `venue` (`account_venue_invalid`, field `accounts.<name>.venue`; an account with credentials fails when the configuration loads, a credential-less paper account at `trade` and `validate-config --for live`); with several market types on one venue it must name its `market_type` (`account_market_type_invalid`); markets of one venue and type that open several sessions because their `options` or a `kind: perp/future` filter differ give `account_session_ambiguous`: make the options equal or split the accounts.
- A market with a broker that no account of the run trades: when a `run_policy` runs on it, that policy could never trade it and `validate-config --for live` reports the error `market_without_account` (field `markets.<label>`); when no policy uses it (the policy `markets` leave it out) it is read for data only and the same code is a warning.
- Credentials sit beside `venue` under `prod` (`env: prod`) and `test` (`env: test`), with the fields `api_key`, `api_secret`, `password`, `uid`, `token` and `extra`. The venue declares which are required, and a non-empty block is validated when the configuration loads, e.g. `accounts.main.prod: venue longbridge requires credential token`.

**An account never spans sessions**, so: several venues need one account per venue; spot and futures of one venue need one account per market type, each with its own ledger, capital and sender lease. Venues with a unified account (spot and contracts share one exchange wallet) are not split by banbot: both accounts read the same exchange balance, so divide the allowance yourself with the `execution` capital and risk caps of each account (see [Shared accounts and Hub](./execution.md)). In `prod` and `test` a policy without `account` runs on every tradable account; `dry_run` is the same: a policy without `account` runs on every tradable account (one paper account per venue, each with its own ledger), so a multi-venue paper bot needs one account per venue and no `run_policy` copy per account; write `account` only to run a policy on some accounts (it needs an explicit `engine: time_series`).

Minimal forms (all pass `bot tool validate-config --for live`; the per-account `execution` declaration is in [Shared accounts and Hub](./execution.md)). One venue, one paper account:

```yaml
# bind-example: single-venue
base_currency: USDT
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
accounts:
  default: {}
run_policy:
  - {name: MyStrategy, run_timeframes: [1h]}
```

`dry_run` on several venues: one credential-less paper account per venue (a lone `accounts.default: {}` is refused with `account_venue_invalid`):

```yaml
# bind-example: multi-venue-dry-run
base_currency: USDT
env: dry_run
markets:
  bn: {venue: binance, type: linear, profile: crypto}
  by: {venue: bybit, type: linear, profile: crypto}
accounts:
  bn: {venue: binance}
  by: {venue: bybit}
run_policy:
  - {name: MyStrategy, run_timeframes: [1h]}
```

`prod` on several venues: one account with credentials per venue (`env: test` is the same, with the credentials under `test`). Accounts that settle in the same currency each write their own `wallet_amounts` (the root amount is not split between accounts; sharing it is `execution_capital_shared`):

```yaml
# bind-example: multi-venue-prod
base_currency: USDT
env: prod
markets:
  bn: {venue: binance, type: linear, profile: crypto}
  by: {venue: bybit, type: linear, profile: crypto}
accounts:
  bn: {venue: binance, wallet_amounts: {USDT: 3000}, prod: {api_key: "${BINANCE_KEY}", api_secret: "${BINANCE_SECRET}"}}
  by: {venue: bybit, wallet_amounts: {USDT: 3000}, prod: {api_key: "${BYBIT_KEY}", api_secret: "${BYBIT_SECRET}"}}
run_policy:
  - {name: MyStrategy, run_timeframes: [1h]}
```

Spot plus futures on one venue: one account per market type (both may use the same API credentials; `dry_run` is the same with one account per type, without credentials):

```yaml
# bind-example: same-venue-spot-futures
base_currency: USDT
env: prod
markets:
  spot: {venue: binance, type: spot, profile: crypto}
  perp: {venue: binance, type: linear, profile: crypto}
accounts:
  spot: {market_type: spot, wallet_amounts: {USDT: 3000}, prod: {api_key: "${BINANCE_KEY}", api_secret: "${BINANCE_SECRET}"}}
  perp: {market_type: linear, wallet_amounts: {USDT: 3000}, prod: {api_key: "${BINANCE_KEY}", api_secret: "${BINANCE_SECRET}"}}
run_policy:
  - {name: MyStrategy, run_timeframes: [1h]}
```

Several trading venues, one account per venue:

```yaml
name: mixed
env: dry_run
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
  cn_stock: {data: tushare, asset: stock}  # no broker: research / backtest only
  us_stock: {data: eodhd, broker: longbridge, asset: [stock, etf]}
venues:
  tushare: {api_key: your-tushare-token}
  eodhd: {api_key: your-eodhd-token}
base_currency: USD
stake_amount: 1000
wallet_amounts: {USD: 100000}
time_start: "20240101"
time_end: "20250101"
run_policy:
  - name: Demo
    markets: [crypto]  # runs on the crypto market only
    run_timeframes: [1h]
  - name: Demo
    markets: [cn_stock, us_stock]
    run_timeframes: [1d]
pairs: [BTC, 600519.SH, AAPL.US]  # root pairs resolve in every market; each strategy takes those of its own markets
accounts:
  crypto_acc:
    venue: binance
    prod: {api_key: vvv, api_secret: vvv}
  stock_acc:
    venue: longbridge
    prod: {api_key: vvv, api_secret: vvv, token: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

### Paper accounts

An account with neither credentials nor `venue` is a paper account: in a backtest this one account trades every market (a backtest opens no venue session); `dry_run` binds it like a live account, one account to one venue session: with a single session leave the block empty, with several write `venue`/`market_type` by the rules above:

```yaml
accounts:
  paper: {}
```

An empty or omitted `prod`/`test` block is always legal, so backtests and `dry_run` need no credentials at all.

## Switching markets by configuration only

A strategy that uses only the generic API (base-currency amounts, `s.Facts().Rules()`, `s.Facts().Cal()`, `OnEvent`) runs unchanged on any market; rules and calendars carry the differences. The conventions are described in [Strategies that run on every market](./strat_custom.md#multi_market).

The configuration below runs the built-in example `examples:ma_cross` on crypto, US stocks and A-shares at once, and `examples:quality_stock` on the two stock markets only:

```yaml
name: three_markets
env: dry_run
markets:
  crypto:
    venue: binance
    type: spot
    quote: USDT
    universe: {symbols: [BTC/USDT, ETH/USDT]}
  us_stock:
    data: eodhd
    asset: [stock, etf]
    universe: {symbols: [AAPL, MSFT]}
  cn_stock:
    data: tushare
    asset: stock
    universe: {index: 000300.SH, top_by: amount, max: 20, min_value: 50000000, back_period: 20d}
venues:
  eodhd: {api_key: your-eodhd-token}
  tushare: {api_key: your-tushare-token}
base_currency: USD
fx_rates: {USD/CNY: 7.2, USDT/USD: 1}  # 1 USD = 7.2 CNY; USDT counts as 1 USD
wallet_amounts: {USD: 100000}
stake_amount: 2000  # stake per order, a base_currency (USD) amount; an expensive A-share may not reach one lot (below_lot)
time_start: "20240101"
time_end: "20250101"
run_timeframes: [1h]
run_policy:
  - name: examples:ma_cross
    markets: [crypto, us_stock, cn_stock]
    params: {fast: 5, slow: 20}
  - name: examples:quality_stock
    markets: [us_stock, cn_stock]
    pairs: [us_stock@AAPL, 600519.SH]  # the strategy's own instruments (label@symbol names the market), overriding the universe of these two markets
    params: {min_roe: 0.12, max_pe: 30, skip_open: 30, exit_before_close: 10}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

What differs between the three markets for the same strategy comes entirely from rules and calendars:

| Behaviour | crypto (spot) | us_stock | cn_stock |
| --- | --- | --- | --- |
| Short selling | Not allowed (`no_short`) | Not allowed in a cash account | Not allowed |
| Buy and sell on the same day | Yes | Yes | T+1: what was bought today cannot be sold (`not_sellable`) |
| Minimum buy | The venue's step and minimum notional | 1 share | Multiples of 100 shares (`below_lot` otherwise) |
| Trading hours | Around the clock | Exchange sessions | Exchange sessions with a lunch break |
| Pricing currency | USDT, converted to USD by `fx_rates` | USD | CNY, converted to USD by `fx_rates` |

To move a strategy from one market to another, change only `markets`, `run_policy[].markets`, the instruments (`pairs` or `universe`) and `base_currency`/`fx_rates`.

## Market capability declarations

Each embedded rule profile declares the capabilities of its market and the evidence for them in the `capabilities` block of `market/rule/profile/profiles/*.yml`. A new profile must declare them (test `TestEveryProfileDeclaresCapabilities`), and this table is compared row by row with the declarations by `TestDocsCapabilityTableMatchesDeclarations`. `bot tool capabilities --json` gives the same declarations in machine-readable form together with what a database actually stores.

| profile | time zone | verification | adjustment factors | continuous contracts | option chains | fundamentals |
| --- | --- | --- | --- | --- | --- | --- |
| `bond` | America/New_York | `verified` | no | no | no | no |
| `cn_future` | Asia/Shanghai | `verified` | no | yes | no | no |
| `cn_stock` | Asia/Shanghai | `verified` | yes | no | no | yes |
| `crypto` | UTC | `verified` | no | no | yes | no |
| `forex` | America/New_York | `rules_verified` | no | no | no | no |
| `hk_stock` | Asia/Hong_Kong | `rules_verified` | yes | no | no | yes |
| `us_future` | America/Chicago | `rules_verified` | no | yes | no | no |
| `us_stock` | America/New_York | `verified` | yes | no | yes | yes |

A declaration says the engine has a path for the capability, not that a particular database holds data: the fundamentals, index constituents and FX rates actually stored are in `tool capabilities --coverage`. The verification status is derived from the evidence: `verified` means an end-to-end or equivalence test runs the market on a real database, `rules_verified` means only the rule values are pinned by tests against their sources, and `declared` means a declaration without tests.

## Venue directory

`bot tool venues --json` lists every venue in the banexg registry. The facts come from banexg's own descriptors (capability interfaces, credential fields, whether the constructor accepts the test environment, the verification record); the test `TestDocsVenueTableMatchesRegistry` compares this table row by row with the registry. `role`: `tradable` can place orders (it has the `OrderTrader` capability), `data_only` only serves data. `dry_run`: the venue serves candles, so a dry-run account can use it as its data source; `testnet`: it trades and its constructor accepts `env: test`; `prod`: it can trade on the real venue. Verification: `testnet_verified` placed orders on the venue's test environment (scope per venue), `partly_verified` ran only some authenticated calls, `not_verified` is tested offline only, `not_applicable` is a data source or local rules. A capability does not mean it was verified on the real venue: start on a test environment with small amounts.

| Venue | Asset classes | Role | dry_run | testnet | prod | Verification |
| --- | --- | --- | --- | --- | --- | --- |
| `alpaca` | stock, etf | `tradable` | yes | yes | yes | `testnet_verified` |
| `aster` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `backpack` | crypto | `tradable` | yes | no | yes | `not_verified` |
| `binance` | crypto | `tradable` | yes | yes | yes | `testnet_verified` |
| `bingx` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `bitget` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `bybit` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `china` | future | `data_only` | no | no | no | `not_applicable` |
| `coinbase` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `cryptocom` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `ctrader` | forex, cfd | `tradable` | yes | yes | yes | `not_verified` |
| `databento` | future | `data_only` | yes | no | no | `not_applicable` |
| `deribit` | crypto | `tradable` | yes | yes | yes | `testnet_verified` |
| `dydx` | crypto | `tradable` | yes | yes | yes | `partly_verified` |
| `edgex` | crypto | `tradable` | yes | no | yes | `not_verified` |
| `eodhd` | stock, etf, index | `data_only` | yes | no | no | `not_applicable` |
| `extended` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `gate` | crypto | `tradable` | yes | yes | yes | `testnet_verified` |
| `grvt` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `htx` | crypto | `tradable` | yes | no | yes | `not_verified` |
| `hyperliquid` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `ig` | forex, cfd | `tradable` | yes | yes | yes | `not_verified` |
| `kis` | stock, etf | `tradable` | yes | yes | yes | `not_verified` |
| `kraken` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `kucoin` | crypto | `tradable` | yes | no | yes | `not_verified` |
| `lighter` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `longbridge` | stock, etf | `tradable` | yes | no | yes | `not_verified` |
| `massive` | stock, etf | `data_only` | yes | no | no | `not_applicable` |
| `mexc` | crypto | `tradable` | yes | no | yes | `not_verified` |
| `oanda` | forex, cfd | `tradable` | yes | yes | yes | `not_verified` |
| `okx` | crypto | `tradable` | yes | yes | yes | `testnet_verified` |
| `pacifica` | crypto | `tradable` | yes | yes | yes | `not_verified` |
| `paradex` | crypto | `tradable` | yes | yes | yes | `partly_verified` |
| `saxo` | stock, etf, forex | `tradable` | yes | yes | yes | `testnet_verified` |
| `tiger` | stock, etf | `tradable` | yes | no | yes | `not_verified` |
| `tqsdk` | future | `tradable` | yes | yes | yes | `not_verified` |
| `tradovate` | future | `tradable` | yes | yes | yes | `not_verified` |
| `tushare` | stock, etf, index | `data_only` | yes | no | no | `not_applicable` |
| `ustreasury` | bond | `data_only` | yes | no | no | `not_applicable` |
| `webull` | stock, etf | `tradable` | yes | yes | yes | `not_verified` |
| `zerodha` | stock, etf, future | `tradable` | yes | no | yes | `not_verified` |

Kline volumes of `pacifica` and `extended`: the values downloaded by earlier versions are twice the real ones; delete the stored klines of those symbols and download them again.

Credential fields, default market types, host variants, the capability list and the verification scope are in `tool venues --json`, not in this table.

## Bar timestamps of session markets

Markets with a session calendar (A-shares, US stocks, futures) label bars like this: the timestamp of a daily or longer bar is the local midnight of its first trading day in the calendar's time zone (a Shanghai daily bar is 16:00 UTC of the previous day) and its real close is the end of the last trading session (15:00/16:00 local); an intraday bar starts at the open of the first bar-forming session and is cut at the end of the day (A-share 1h: 09:30, 10:30, 13:00, 14:00). Importers, storage, the time-series engine and the factor engine share this. The factor engine decides at the close of a bar: a daily bar is visible at its close, not at its timestamp. The decision grid of a factor strategy follows the calendar most instruments trade on; instruments on another calendar use `asof` to read the latest closed bar. When an instrument's `calendar_id` is empty or its calendar is not loaded it is treated as a 24x7 UTC day, so daily bars at local midnight miss the decision grid and the run ends with the error `factor_grid_misaligned` (visible in the `run-completed` line of `events.jsonl` and in `issues` of `tool factor-analysis --json`). Fix the `calendar_id`; do not shift the data to UTC midnight.

## Related per-market settings

- `markets.<label>.rules`: rule patches of the market (`class` and per-instrument `symbols`), see [Trading Rules](./trading_rules.md), "Override rules in the configuration".
- `markets.<label>.adjust`: price adjustment of bars at read time, see [Price Adjustment](./adjustment.md) and [Corporate Actions](./corp_actions.md).
- `markets.<label>.universe`: the market's universe, see [Universe](./universe.md).
- `markets.<label>.roll` and `run_policy[].roll`: continuous contract rolls, see [Continuous Futures](./continuous_futures.md).
- Rules and limits of options and bonds: see [Options and Bonds](./options_bonds.md).
- Report currency and annualisation of a multi-market portfolio: see [Reports](./reports.md).

## Common validation errors

These errors are raised while the configuration loads, without network access. The full list is in [Configuration: Common validation errors](./configuration.md#common-validation-errors).

| Case | Error |
| --- | --- |
| No `markets` | `` `markets` is required: declare at least one market, e.g. `markets: {crypto: {venue: binance, type: linear}}` `` |
| `exchange`, `market_type`, `contract_type`, `extra_markets` or `stake_currency` still present | `` `exchange` is no longer a configuration key: ... ``, with the key to use instead |
| Invalid label | `markets.<label>: a market label must match ^[a-z][a-z0-9_]*$` |
| Misspelt key (e.g. `brokr`) | `markets.<label>.brokr is not a configuration key (did you mean "broker"?)` |
| `venue` together with `data`/`broker` | ``markets.<label>: use either `venue` (data and broker are the same) or `data` with an optional `broker`, not both`` |
| No data venue | ``markets.<label>: a data venue is required (`venue` or `data`)`` |
| Venue id not registered | `markets.<label>.data: unknown venue "x", registered venues: ...` |
| The data venue cannot serve klines | `venue "x" cannot serve klines (it lacks the OHLCVFetcher capability), pick a data venue` |
| `venue` names a read-only data source | ``venue "x" cannot trade (it lacks the OrderTrader capability); write `data: x` to research and backtest this market, and add a `broker` to trade it`` |
| The label is not an embedded profile and `profile` is missing | `markets.<label>.profile is required: "<label>" is not an embedded rule profile (...)` |
| Unknown `profile` | `markets.<label>.profile: unknown rule profile "x", embedded profiles: ...` |
| Bad `type` | `markets.<label>.type: unknown market type "x", expected one of: spot, margin, linear, inverse, option` |
| Bad `asset`/`kind` | `markets.<label>.asset: unknown value "x", expected one of: ...` |
| Credentials still nested under the venue name | ``accounts.<name>.<venue>: credentials are no longer nested under the venue name; write `venue: <venue>` with `prod`/`test` beside it`` |
| Misspelt credential key (e.g. `api_keyy`) | `accounts.<name>.prod.api_keyy is not a credential key (known: api_key, api_secret, password, uid, token, extra)` |
| A credential field written under `extra` | `accounts.<name>.prod.extra.<key>: this is a credential field of the block, not an extra` |
| No market has a broker but an account names a `venue` | `accounts.<name>.venue: "x" is not the broker of any market (no market has a broker)` |
