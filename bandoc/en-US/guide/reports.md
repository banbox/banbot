---
title: "Reports: Trading Days and Base Currency"
---

Backtest reports and live statistics are built for multi-market accounts: money is converted to the account's `base_currency`, a "day" follows the trading calendar of each instrument, and the annualization factor comes from the markets actually traded. This page explains how these numbers are computed, which fields a report carries, and how a report flags a missing FX rate.

The accounting rules (stake conversion, cash and margin, fees) are in the [backtest guide](./backtest.md#accounting-model), market and currency configuration in [multi-market configuration](./multi_market.md), and trading calendars in [calendars and sessions](./calendar_sessions.md).

## Related configuration

Reports have no configuration keys of their own. They use the account's base currency, the fixed FX rates and the calendar of the market each instrument belongs to:

```yaml
markets:
  crypto:
    venue: binance
    type: spot
    quote: USDT
  us_stock:
    data: eodhd
    asset: [stock, etf]
  cn_stock:
    data: tushare
    asset: stock
venues:
  eodhd: {api_key: your-eodhd-token}
  tushare: {api_key: your-tushare-token}
base_currency: USD
fx_rates: {USD/CNY: 7.2, USDT/USD: 1}
wallet_amounts: {USD: 100000}
stake_amount: 2000
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [BTC/USDT, AAPL.US, 600519.SH]
```

- `base_currency`: the currency of every money total in a report. When omitted it is derived only if the first `quote` of every market is the same currency.
- `fx_rates`: fixed rates, `"FROM/TO": value` means 1 FROM is worth that many TO; the opposite direction uses the reciprocal.

## Base currency conversion

Every order has its own settlement currency, recorded as `Ledger.currency` in the order's `Info` (CNY for an A-share order, USDT for a USDT-margined contract). Totals convert each order to the base currency:

- Rate time: the exit time of the order; an order that has not exited uses its entry time (open orders in live statistics use the current time).
- Rate sources, in order: a fixed rate of `fx_rates` (direct or inverse) → the locally stored FX series as of that time → the rate the account wallet currently uses.
- No conversion happens when the settlement currency is the base currency, or when the order records no settlement currency.

Converted fields: `totProfit`, `totFee`, `totCost`, the `profitSum` and `costSum` of every group, and the order equity curves behind the group Sharpe, Sortino and Ulcer values. The per-order prices, amounts, fees and profit in `orders.csv` keep the original settlement currency values and are not converted; percentage fields (`profitRate`, `profitPctSum`) do not depend on a currency.

### When a rate is missing {#fx_unavailable}

A currency without a rate is not counted as 0, not counted as 1, and not skipped silently:

- Orders in that currency are left out of the money totals, and `fxUnavailable` in `detail.json` lists the currencies; group rows (the elements of every group list) carry their own `fxUnavailable`. These fields are always present: an empty array `[]` when no rate is missing, never `null` and never omitted.
- The metric table of the text report gains a `FX Unavailable (excluded)` row.
- The live endpoints `statistics` and `today_num` return `fxUnavailable` (`[]` when none is missing).

A non-empty `fxUnavailable` marks the report as incomplete: the totals cover only the orders that could be converted. Add an `fx_rates` entry for the pair, or store its FX series locally with a command such as `series ref-sync --fx USD/CNY`. During a run a missing rate also rejects the affected orders with `fx_unavailable`, see [rejection counts](#rejects).

## Trading days {#trading_day}

A "day" is a trading day of the instrument's calendar, not a UTC day:

- The closing instant belongs to the day that closes; an instant between two trading days (weekend, holiday, after the close) belongs to the next trading day.
- "Today" in live statistics is the latest trading day: while the market is closed "today" is still the previous trading day, and the day rolls at the instrument's own close, not at UTC midnight.
- For a 24x7 market (crypto) the trading day is the UTC day.

Outputs that depend on the trading day:

| Output | Behaviour |
| --- | --- |
| `dateGrps` (groups by date) | The granularity is chosen from the number of orders and the time span (year, quarter, month, week, day, 6 hours, 1 hour). At day granularity orders are grouped by their exit time (the period the profit is realised in); at day granularity the title is the trading day `YYYY-MM-DD` of the order's exit time on its instrument's calendar. `bt_legacy_date_groups` (included in `bt_compat: v0.9`) restores the entry time of v0.9.x |
| Order equity curve of a group | When the orders include an instrument that is not 24x7, the daily curve is built on the union of the instruments' trading days; on a date where one instrument is closed while another trades, the closed one carries its previous close and returns 0 for that day |
| Live `today_num` | `dayDoneNum` and `dayDonePft` count the orders that exited on the current trading day of their instrument |
| Live `statistics` | The daily profit series accumulates realised profit by the trading day of each order's exit time (the same convention as `today_num`) and feeds `expectancy`, `expectancyRatio`, `maxDrawdownPct`, `maxDrawdownVal` |

There is one day convention: **realised profit belongs to the exit day** (the daily series of `today_num` and `statistics`, and the groups of `dateGrps`). Only `bt_legacy_date_groups` or `bt_compat: v0.9` make `dateGrps` group by the entry time of v0.9.x.

The daily series of a mixed portfolio is observed on the union of the trading days of all instruments involved: a date is an observation as soon as one market trades; with a 24x7 instrument every UTC day is an observation.

## Sampling unit of annualized and risk metrics {#sampling}

| Metric | Sampling and annualization |
| --- | --- |
| `annualDays` | The annualization factor: daily observations per year. It is taken on the union of the calendars of the traded instruments: of the 365 dates ending at the backtest end date, the number on which at least one calendar trades, scaled to a 365-day year. A 24x7 market, or any portfolio containing a 24x7 instrument, is always 365; a single market equals its own trading days per year (about 252 for US equities, about 243 for A-shares); 365 when no calendar covers the window |
| `annualDaysSource` | Where `annualDays` comes from, decided in this order, first match wins: `no_bars` (the run replayed no bar, 365), `no_orders` (no order traded, 365), `calendar_unresolved` (a traded instrument has no calendar ID or its calendar is not loaded and counts as always open, so the factor may fall back to 365; one warning per calendar ID), `calendar_uncovered` (the stored calendars cover no date of the year before the run end, 365), `calendar` (every traded instrument has a resolved, covering calendar) |
| `sharpeRatio`, `sortinoRatio` | Computed from the equity curve `plots.real` with a daily target period and `annualDays` (rounded) periods per year. When the curve has far fewer samples than the expected daily observations, the actual sample spacing is used as the period |
| `dailyReturns` | The observation-day returns, rows of `[UTC day-end milliseconds, return]`: the simple returns between consecutive observation-day closes of `dailyEquity`; the observation days are those of `annualDays` (a portfolio with session calendars has the union of trading days only, weekends and holidays produce no zero-return rows) and the first close (the starting equity) is only the baseline. Always written, `[]` when empty. To compose a portfolio Sharpe/Sortino from several reports use the `annualDays` of the composite's own calendars, never 365: `metrics.MeasuresByReturns(returns, annualDays)` (`opt/metrics`) annualises with it and also gives the annualised return on the same convention |
| `annualReturnPct` | The annualised return in percent, on the convention of Sharpe/Sortino: the geometric (compounded) return over the observation days scaled to `annualDays` observation days a year, `((1+r₁)·…·(1+rₙ))^(annualDays/n) − 1`, where `r` are the rows of `dailyReturns` and `n` is `annualReturnDays`. A 242 day market compounds over 242 periods a year, a 24x7 market over 365; calendar days are not used. `null` when there is no reliable number, with the reason in `annualReturnReason`. Always written |
| `annualReturnDays` | The number of observation days `n` that `annualReturnPct` uses (the number of rows of `dailyReturns`). Always written |
| `annualReturnMethod` | The name of the definition, currently always `cagr_observation_days`. Always written |
| `annualReturnReason` | Why `annualReturnPct` is `null`, `""` with a value: `no_observations` (no observation-day return), `too_short` (fewer than 30 observation days, the extrapolation factor is too large), `total_loss` (the equity reached zero or less on an observation day, a loss of 100% or more, liquidation included), `no_annual_days` (`annualDays` is not positive), `overflow` (the compounded result is not a finite number). Always written |
| Group `sharpe`, `sortino` | Computed from the daily equity curve of the group's orders; the factor uses the calendars of those orders |
| `steadyScore` | The Steady score, the default quality score of a backtest: the more steadily the equity rises, the higher; the size of the return is not part of it. `Steady = R² × C/(1+C) × (1−MDD)²`: the bar-level mark-to-market equity is sampled to 100 equal steps and its logarithm taken; `R` is its correlation with time (a score of 0 when it is not positive); `C` is the mean divided by the standard deviation of the log returns of 12 equal consecutive periods of the sampled curve (swings inside a period do not count); `MDD` is `maxDrawDownIntrabarPct` (the full-resolution maximum drawdown: a 20% drawdown multiplies the score by 0.64, a 50% one by 0.25). A profitable backtest scores 0–1; one that ends at or below its start scores its total log return (negative). Without bar observations `plots.real` and `maxDrawDownPct` are used; `null` when the curve has fewer than 13 points. Reports written before it have no such key. Set a minimum return and a minimum number of trades separately before ranking by it |
| `ulcerIndex`, `ulcerPerformanceIndex` | Source `ulcerSource: daily_equity`. `dailyEquity` records one row `[UTC day end ms, equity]` per UTC day and is never decimated. When the portfolio contains an instrument that is not 24x7, only rows whose UTC date is in the union of trading days take part (the starting equity is always the first observation), so repeated weekend and holiday closes do not dilute the index. The years of UPI are calendar time (365.2425 days per year) and do not change with the market |
| `upiIntrabar`, `ulcerIntrabar`, `maxDrawDownIntrabarPct`, `equitySamplingTF`, `upiFloorApplied`; aliases `upiDaily`, `maxDrawDownDailyPct` | Bar-level mark-to-market metrics: after every bar of the finest bar timeframe of the run (main, `refine_tf`, decision/Info subscriptions) the equity is marked at the prices observed so far (open profit included) and Ulcer and the maximum drawdown are accumulated in a stream; `equitySamplingTF` is that timeframe. `upiIntrabar` divides by `max(ulcerIntrabar, 0.5)` percentage points and sets `upiFloorApplied=true` when the floor was used; it is never null. `upiDaily` and `maxDrawDownDailyPct` equal `ulcerPerformanceIndex` and `maxDrawDownPct` (the old definitions, unchanged under `bt_compat` and by default); a daily curve of a strategy that is rarely in the market has Ulcer near 0 and an inflated or null UPI, the bar-level fields are for comparison. |
| `intrabarPolicy`, `intrabarAdverseTF` | The bar-internal ambiguity ruling in effect (`adverse` or `legacy`; `bt_compat` is `legacy`) and the resolution of the adverse ruling: the period of `bt_intrabar_adverse_tf` (default `5m`), or `bar` for the whole bar; absent under `legacy`. |
| Group `ulcerIndex`, `ulcerPerformanceIndex` | Source `ulcerSource: daily_order_equity`, computed from the daily equity curve of the group's orders |

When `annualDays` is not 365, the metric table of the text report gains a `Trading Days / Year` row. Before comparing the Sharpe or Sortino of two reports, check that their `annualDays` match. The `Annual Return %` row of the text report is always written: `12.3% (240 obs days, 242.0/yr)` with a value, `n/a (reason, N obs days)` otherwise. Group rows have no annualised return: a group curve only covers the period of the group's own orders and is based on the starting capital of the whole account, so annualising it gives figures that cannot be compared.

`winRatePct` is a percentage while `winRate` of the live `statistics` endpoint is a 0–1 ratio; the live `expectancy` is sampled per daily profit, not per order.

## Group breakdowns {#groups}

All groups in `detail.json` share one row shape (`title`, `orderNum`, `winCount`, `profitSum`, `profitPctSum`, `costSum`, `sharpe`, `sortino`, `ulcerIndex`, `ulcerPerformanceIndex`, `ulcerSource`, `fxUnavailable`):

| Field | Group key |
| --- | --- |
| `pairGrps` | Instrument symbol, sorted by Sharpe descending |
| `dateGrps` | Date (see [trading days](#trading_day)) |
| `enterGrps` | `strategy:enter tag` |
| `exitGrps` | `strategy:exit tag` |
| `profitGrps` | Profit rate range |
| `marketGrps` | Market label (`unknown` for an instrument no market serves), by profit descending |
| `assetGrps` | Asset class (`crypto`, `stock`, ...; `unknown` when not known), by profit descending |
| `settleGrps` | Settlement currency (the currency of the order's ledger, else the instrument's `settle`, `quote`), by profit descending |
| `policyGrps` | Strategy name (the contribution of each strategy in a portfolio / multi-strategy report), by profit descending |

The last four (`marketGrps`, `assetGrps`, `settleGrps`, `policyGrps`) are contribution groups: besides the row fields above, every row has `profitShare` (its `profitSum` divided by the sum of `profitSum` over all rows of the group list, so the shares add up to 1; negative for a losing row; omitted when the sum is 0), and the rows of `marketGrps`/`assetGrps`/`settleGrps` also carry `market`/`asset`/`settle`. These groups do not compute `sharpe`, `sortino` or Ulcer (0 or null); use `pairGrps` for per-instrument risk measures. The rows of `pairGrps` also carry `market`, `asset` and `settle`, so they can be re-aggregated by these dimensions. Without orders these groups are empty arrays `[]`.

### schema_version of detail.json {#detail_schema}

The top-level `schema_version` of `detail.json` is the version of the file structure: currently `1`; a file without it is version 0 (written before versioning, its fields are a subset of version 1). Version 1 only appends to the old fields: `schema_version`, `marketGrps`, `assetGrps`, `settleGrps`, `policyGrps`, `dailyReturns`, `feeBreakdown`, `strategyEquity`, `annualReturnPct`, `annualReturnDays`, `annualReturnMethod`, `annualReturnReason`, and `market`, `asset`, `settle`, `profitShare` on group rows. Existing fields keep their names and meaning; a newer reader gives fields missing from an old file their zero value. A written file has a fixed shape: list and object fields (the group lists, `drawDowns`, `entLabels`, `entDatasets`, `tfHits`, `fxUnavailable`, `rejectCounts`, `dailyReturns`, `feeBreakdown.daily`) are always present and are `[]` or `{}` when empty, never `null`; only fields documented as appearing conditionally (such as `liquidated*`, `fundShortage`, `ulcerSource`, and `market`/`asset`/`settle`/`profitShare` on group rows) can be absent.

## Daily equity per strategy and per market {#strategy_equity}

`strategyEquity` in `detail.json` (version 1, an appended field, absent from old files) gives the cumulative contribution of every strategy and every market on the same day grid as `dailyEquity`, to draw the contribution curve of each strategy in a portfolio. It reads no K-lines and replays no group, so it costs almost nothing.

```json
{
  "schema_version": 1,
  "currency": "USDT",
  "initial": 1000,
  "dates": [1700006400000, 1700092800000],
  "equity": [1000, 1017],
  "strategies": {"series": {"trend": [0, 10], "revert": [0, 2]}, "unattributed": [0, 5]},
  "markets": {"series": {"crypto_main": [0, 10], "cn_stock": [0, 2]}, "unattributed": [0, 5]},
  "sum_rule": "equity[i] = initial + sum(strategies.series[*][i]) + strategies.unattributed[i] = initial + sum(markets.series[*][i]) + markets.unattributed[i]"
}
```

- `dates` and `equity` equal the two columns of `dailyEquity` row by row (the start row and the provisional last row included).
- `series` are cumulative contributions, not equity levels: add `initial` for a level. The strategy is the order's strategy, the market is the label of the instrument's market, `unknown` when there is no name.
- The contribution is the net profit (fees and funding included, in the order's own currency) of the group's orders closed by the day end plus the open profit of its orders still held then; it is converted to the base currency at the day-end rate, a currency without a rate is left out.
- Sum rule: for `strategies` and for `markets` alike, `equity[i] = initial + sum(series[k][i]) + unattributed[i]` holds exactly on every day.
- The floating profit of the orders still open at a day end is read in the same pass as the account's daily equity and attributed to the strategy and market of each order; it never lands in `unattributed`. `unattributed` is the remainder and holds only what no order owns, exactly:
  - Backtest (account equity): deposits, withdrawals, transfers; interest on idle cash; fees or funding that no order carries; FX revaluation (cash in a non-base currency moving with the rate); a currency without a rate (the amounts of its orders are not converted); the equity zeroed by a liquidation; float rounding.
  - Live/paper (the bot curve; deposits are not in it): float rounding; orders that no longer exist in the order database or were rewritten afterwards; the floating profit of days on which several strategies (markets) held open orders, in snapshots written before the split existed.
  For an order-driven account it is about 0.
- Fees and funding stay with the order, so they are charged to its strategy and market and are not listed separately; what no order carries goes to `unattributed`.
- The same shape for a live or paper account is read by `trader.ReadStrategyEquity` in the Go API: the day grid is the UTC days of the equity snapshots, closed orders are exact; every equity snapshot (one row per 5 minutes) carries its open profit split per strategy and per market, which attributes the open orders of a past day. A snapshot written before the split existed has none: its open profit goes to the strategy (market) only when all open orders of that day belong to one, and stays in `unattributed` otherwise.

## Rejection counts {#rejects}

Entry and exit requests refused by the rule set or the ledger are counted by reason code:

- `rejectCounts` in `detail.json` maps `reason code -> count`; it is the empty object `{}` when nothing was rejected.
- The metric table of the text report has a `Rejections` row formatted as `code=count`, sorted by code.

The keys of `rejectCounts` are part of the version 1 contract of `detail.json` and come from the closed list below (the engine produces no others; the single source in code is `rule.RejectCodes()`; a reader keeps unknown keys as they are):

| Code | Meaning |
| --- | --- |
| `below_lot`, `below_min_qty`, `below_min_notional` | Less than one lot or quantity step, below the minimum quantity, below the minimum notional. `below_lot` also counts a strategy's partial exit smaller than half a quantity step: that exit is not filled and the order stays open |
| `rounds_to_zero` | The quantity sized from the stake is zero |
| `bad_trigger` | The stop-loss/take-profit is on the wrong side of the price; only that order is refused |
| `no_short` | The instrument cannot be sold short |
| `not_sellable`, `exceeds_sellable` | The position is not sellable yet (for example T+1), or the sell quantity exceeds the sellable quantity |
| `suspended`, `close_only` | The instrument is suspended, or only closing is allowed |
| `limit_up`, `limit_down` | The price is at the upper or lower limit |
| `insufficient_funds` | The account cannot pay for the order |
| `insufficient_funds_pending` | With `bt_reserve_pending_margin`, the funds left after the margin and fees held by other entries still waiting for their fill cannot pay for the order; refused when placed |
| `fx_unavailable`, `value_unavailable` | No FX rate for the conversion, or the account cannot be valued (missing mark or rate) |
| `bad_input` | A quantity, price or amount that is not a positive finite number |
| `session_closed`, `unknown_instrument`, `position_closed`, `expired` | Ledger admission: the instrument's market is not in session, the ledger does not know the instrument, there is no position to reduce, the contract expired |
| `price_off_tick` | The limit price is not a multiple of the tick |
| `no_margin_model`, `underlying_unavailable` | Opening a short option: no source declares its margin, or the underlying price the margin needs is unknown |
| `roll_close_failed`, `roll_close_deferred` | Contract roll: the old leg could not be closed live (the position stays on the old contract), or in a back-test within the retry bound, so it was closed at its last known price |
| `protection_not_applied`, `order_edit_not_applied` | A live order change that could not be applied: stop-loss, take-profit or trailing stop, or an entry/exit limit price; the order keeps what the account holds |

A strategy receives the same codes at run time through `EvtOrderRejected` in `OnEvent`, see [custom strategies](./strat_custom.md#multi_market). Where each market's rules come from is described in [trading rules](./trading_rules.md).

## Fee breakdown {#fees}

`totFee` is the base currency total of the entry and exit fees of all orders. The itemized fees are recorded in `Ledger` of the order's `Info`, in the order's settlement currency:

| Field | Content |
| --- | --- |
| `currency` | Settlement currency of the order's profit and fees |
| `enter_fees`, `exit_fees` | Items of the entry and exit legs: `commission`, `tax` (stamp duty and other transaction taxes), `transfer` (transfer fee), `exchange` (exchange fee), `other` (regulatory, clearing and other components) |
| `funding` | Funding and overnight interest attributed to the order, positive when received, already part of the order profit |
| `income` | Dividends and coupons, already part of the order profit |
| `legs` | Quantity, price, time and fee of each fill |

`feeBreakdown` in `detail.json` gives the itemised totals without reading `orders.gob`: `commission`, `tax`, `transfer`, `exchange`, `other` (meaning as above, in the base currency, converted with the same rate as `totFee`) and `unitemised` (the fees of orders whose ledger recorded no items); the six add up to `totFee`. `daily[]` has the same six per trading day plus `date` (`YYYYMMDD`, on the calendar of the order's instrument): entry fees fall on the trading day of the entry fill, exit fees on that of the exit fill; days without fees are absent, ascending by date.

`entFee` and `exitFee` in `orders.csv` are the fee totals of the two legs; the `funding` column reports the order's funding separately and `exitFee` excludes it.

## Output files {#files}

The result directory of a time-series backtest contains:

| File | Content |
| --- | --- |
| `detail.json` | All metrics, groups, the equity curve `plots`, `dailyEquity`, and the `annualDays`, `annualDaysSource`, `dailyReturns`, `fxUnavailable`, `rejectCounts`, `feeBreakdown` and `tfScoreMisses` of this page (pairs whose K-line score was below `min_tf_score` at the job load; each entry has `policy`, `symbol`, `minTfScore`, `scores` per timeframe (an empty object when no bars are stored) and `action`: `dropped` means every candidate timeframe is below the threshold and the pair got no job, `kept_fixed_pool` means it is a named pair of a single-timeframe policy that runs anyway; omitted when none) |
| `card.json` | Equity curve preview for task lists, see [card.json](#card_schema) |
| `orders.csv` | One row per order with the columns `sid, symbol, timeframe, direction, leverage, entAt, entTag, entPrice, entAmount, entCost, entFee, exitAt, exitTag, exitPrice, exitAmount, exitGot, exitFee, maxPftRate, maxDrawDown, profitRate, profit, strategy, funding`; amounts are in the order's settlement currency. Values are written verbatim for programs to read, with no formula escaping: open the file in spreadsheet software with care (a tag or name starting with `=`, `+`, `-` or `@` may be read as a formula), or use the export of the web UI, which escapes |
| `orders.gob` | Binary dump of the orders |
| `run_card.json` | What the run used, what it assumed and how sensitive the result is, see [run card](#run_card) |
| `advice.json` | Only with `ai_advice.mode: replay`: source and coverage of the recording, entries passed, shrunk and refused, see [AI advice](./ai_advice.md#replay_report) |
| `assets.html`, `enters.html` | Asset curve and entry distribution charts, in the language of `show_lang_code` (Chinese for `zh*`, else English); `report_tag_names` names the entry tags in the legend |
| `config.yml` | Configuration of the run, with credential fields and the `base_url` of `llm_models` removed |
| `out.log` | Run log and text report |

Timezones: `assets.html` and `plots.labels` of `detail.json` are UTC; `orders.csv`, date groups and `enters.html` use the run's `display_timezone` (the server timezone when unset). The backtest detail and comparison pages convert chart times to your browser timezone preference without changing the files; date groups stay in the run timezone, which the page names when the two differ.

The metric table of the text report gains these rows when they apply:

| Row | Shown when |
| --- | --- |
| `Trading Days / Year` | `annualDays` is not 365 |
| `FX Unavailable (excluded)` | A currency has no FX rate |
| `Rejections` | Orders were rejected |

### schema_version of card.json {#card_schema}

`BTResult.DumpCharts` writes `card.json` next to `assets.html` (temp file plus rename); the web task list reads it to draw the equity thumbnail. Fields:

| Field | Meaning |
| --- | --- |
| `schema_version` | Currently `1`, written first |
| `reals` | The Real asset curve |
| `used` | The Available curve, omitted when empty |

Each curve has at most 160 points (evenly sampled, first and last kept, non-finite values dropped). The file is not written when there is no Real curve. Consumers ignore unknown fields and treat a missing `schema_version` as `0` (a file from before versioning, whose fields are a subset of version 1). For an older report without `card.json` the web parses `assets.html` and caches the result as `card.json`.

Factor and mixed backtests use their own NAV and ledger artifacts, see the [factor guide](./factor.md).

## Run card {#run_card}

A time-series backtest writes `run_card.json` (`schema_version` 1) after its result files. The backtest detail page shows it, and the report detail API and the MCP tool `get_backtest_summary` return it as `run_card`. It contains no clock time, path or duration, so the cards of two runs can be compared byte for byte; changed bars or a non-deterministic strategy make them differ. It only reads the run: orders and metrics are the same with or without it. Factor and mixed backtests, and reports without the file, have none.

| Field | Content |
| --- | --- |
| `engine` | banbot version and backtest capability level |
| `strategy_source` | SHA-256 over the `.go` files of the strategy source copies (`strat_*`) saved with the report, or `reason` when the snapshot is missing (for example `BanStratDir` unset) or incomplete |
| `config_hash` | SHA-256 of the desensitized `config.yml` |
| `data` | Run window and a hash of the symbols assigned to strategies at the end of the run or having orders. **Bar values are not hashed** |
| `assumptions` | Leverage, booked fees and their rate on traded value, slippage, delist penalty, order latency, funding (how it was booked, APR, net paid), intrabar rule, `bt_compat` |
| `determinism` | `ordered` (fixed processing order) or `strict` (`bt_strict` replay coverage); `data_pinned` is always `false`, since stored bars may change between runs |
| `warnings` | Codes of the suspected-distortion warnings |
| `metrics` | Headline figures of `detail.json` |
| `no_data` | Present only when no candle was processed: the count (0), the period, the configured pairs and timeframes, an explanation and the next step; `metrics` are then not a result |
| `robustness` | Below |

Amounts are in the base currency. A robustness figure that cannot be given is left out and carries a `reason` instead of a 0.

| Figure | Definition | Omitted when |
| --- | --- | --- |
| `sharpe_interval` | 90% percentile interval of the annualized Sharpe ratio of `dailyReturns` (mean / population standard deviation × √`annualDays`, zero risk-free rate) under a circular block bootstrap: 1000 resamples, fixed seed, block length = cube root of the number of days, rounded. `samples` is the number of days. `sharpe` is the same statistic on the observed days and can differ from `sharpeRatio`, which samples the equity curve. The interval says how much this sample varies; it is not evidence that the strategy will work | fewer than 60 daily returns (`too_few_observations`), returns that never vary (`zero_variance`), no `annualDays` |
| `zero_cost` (estimate) | Realized profit of all orders plus booked fees plus net funding paid. No re-run: fills, sizes and trade selection stay as they were, and slippage stays inside the fill prices | `liquidated`, `fx_incomplete`, `no_orders` |
| `without_top` (estimates) | Realized profit minus that of the 1 and the 3 most profitable symbols, and of the 5 most profitable orders. Only profitable ones are removed (`removed` may be less than `k`). No re-run | as above, `too_few_symbols` / `too_few_trades` (not more than `k`), `no_profitable_contributor` |

`profit_pct` is relative to the total investment and is omitted when there is none.

## Live statistics {#live}

Two endpoints of the live dashboard follow the same rules:

- `today_num`: `dayDoneNum` and `dayDonePft` are the number and base currency profit of orders that exited on the current trading day of their instrument; `dayOpenNum` and `dayOpenPft` are the number of open orders and their floating profit converted at the current rate; `fxUnavailable` appears when a currency has no rate.
- `statistics`: profit totals (`doneProfitSum`, `allProfitSum` and so on) are base currency amounts, orders without a rate are left out and listed in `fxUnavailable`; `markets` lists the markets of the runtime (`label`, `profile`, `data_venue`, `trade_venue`, `type`).
- Drawdown amounts on the order page are in the base currency, converted at each order's exit time; when a rate is missing the amount is withheld and the currencies are listed, while holding time stays available.

## Limits

- Rows of `dailyEquity` are always recorded per UTC day; trading days only decide which rows take part in the Ulcer calculation and which dates the group curves observe.
- `dateGrps` uses the instrument's trading day only at day granularity; week, month and other granularities align by time.
- The report converts at the order's exit time, which can differ from the rate the ledger used at fill time; with fixed `fx_rates` both agree.
- An order that records no settlement currency is treated as already being in the base currency.
