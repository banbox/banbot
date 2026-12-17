---
title: "Point-in-Time Fundamentals"
---

banbot stores financial statements and valuation snapshots by **publication time**. Strategies, pair filters and factor expressions all read them through a point-in-time (PIT) view: at any moment only the reports that were already public are visible, back-tests and live trading share the same logic, and no future data is used. This page covers how the data is stored, how it is downloaded and synced, and how to use it in strategies, pair selection and factors.

## Tables and Fields

Four tables hold one statement each. QuestDB and TimescaleDB use the same columns, and the tables are created automatically with the schema:

| Table | Statement (`statement`) | Stored periods (`period`) |
| --- | --- | --- |
| `fin_income` | Income statement `income` | `quarter`, `annual`, `ttm` |
| `fin_balance` | Balance sheet `balance` | `quarter`, `annual` |
| `fin_cashflow` | Cash flow statement `cashflow` | `quarter`, `annual`, `ttm` |
| `fin_valuation` | Valuation snapshot `valuation` | `daily` |

A row is **one published version** of one fiscal period of one instrument:

| Column | Meaning |
| --- | --- |
| `sid` | Instrument ID |
| `ts` | Publication time. The row is not visible before it |
| `end_ms` | `ts + 1` |
| `period_end` | Fiscal period end (milliseconds) |
| `period` | `annual` / `quarter` / `ttm` / `daily` |
| `currency` | Reporting currency |
| Standard field columns | See the table below, numeric columns |
| `extra` | Every other line item the source publishes, stored as one JSON object keyed by the source's field name; readers access them by name like standard fields |

The logical key is `(sid, ts, period_end, period)`. `quarter` / `annual` rows are the reports as the source published them; `ttm` rows are trailing twelve months, published at the latest publication time of their four quarters; `daily` rows are daily valuation snapshots.

Standard fields (units and signs are the same across data sources):

| Statement | Standard fields |
| --- | --- |
| `income` | `revenue`, `cost_of_revenue`, `gross_profit`, `operating_expense`, `rd_expense`, `sga_expense`, `operating_income`, `interest_expense`, `pretax_income`, `income_tax`, `net_income_total`, `net_income`, `ebit`, `ebitda`, `eps_basic`, `eps_diluted` |
| `balance` | `total_assets`, `current_assets`, `cash`, `receivables`, `inventory`, `fixed_assets`, `goodwill`, `intangibles`, `total_liabilities`, `current_liabilities`, `payables`, `short_debt`, `long_debt`, `total_equity_total`, `total_equity`, `minority_interest`, `retained_earnings` |
| `cashflow` | `cash_from_operations`, `cash_from_investing`, `cash_from_financing`, `capex`, `dividends_paid`, `depreciation_amortization`, `free_cash_flow`, `net_change_in_cash` |
| `valuation` | `market_cap`, `float_market_cap`, `shares_total`, `shares_float`, `pe`, `pe_ttm`, `pe_forward`, `pb`, `ps`, `ps_ttm`, `dividend_yield`, `turnover_rate`, `enterprise_value`, `ev_ebitda`, `roe`, `roa` |

`net_income` is the net profit attributable to the parent's shareholders, `net_income_total` includes minority interests; the same holds for `total_equity` and `total_equity_total`. `capex` and `dividends_paid` are outflows (negative). `dividend_yield`, `turnover_rate`, `roe` and `roa` are decimals (0.12 = 12%). A field the source does not disclose is NULL and is never filled with 0.

## Point-in-Time Semantics

- **Visibility**: at time T only rows with `ts <= T` exist. A report published one millisecond later is not visible at T.
- **Current report**: the fiscal period with the latest period end among the published ones, in its latest published version.
- **Revisions and restatements**: the tables are append-only. A restatement is a new row with a later `ts`; stored rows are never rewritten. When the current period is restated, the new figures apply from the restatement's publication time. A restatement of an older period never becomes the current report; from its own publication time on it only changes the "previous period" and "same period last year" values. Reading any past moment again therefore returns the data of that moment.
- **Reports without a publication time are not stored**: without one they cannot be read without look-ahead.
- **Read views**:

| View | Statements | Meaning |
| --- | --- | --- |
| Default (empty) | All | For statements, `report`: the latest published report of `quarter` and `annual` merged by period end (the `quarter` row wins when both exist for one period end); for valuation, `daily` |
| `quarter` / `annual` | `income`, `balance`, `cashflow` | Quarterly reports only / annual reports only |
| `ttm` | `income`, `cashflow` | Trailing twelve months |
| `daily` | `valuation` | Daily snapshot |

- **Year over year**: `YoY` reads the same fiscal quarter one year earlier (period ends one year apart, with a 20-day tolerance).
- **No currency conversion**: monetary fields are the raw values in the reporting currency; `Currency()` / `currency` names it.

## Download and Sync

Fundamentals come from the **data venue** of the instrument's market (`markets.<label>.data` or `venue`), provided that venue serves fundamentals. Venues differ in the statements and periods they offer; a combination a venue does not support is skipped and counted in the `unsupported` column of the download summary. See [Multi-Market Configuration](./multi_market.md) for market settings.

### Automatic Sync

| Situation | Behaviour |
| --- | --- |
| Back-test | Before the first bar, the instruments whose strategies declared fundamentals are synced, then the data is loaded |
| Live and dry-run start-up | The instruments are synced before a strategy loads their fundamentals |
| Live, while running | Once per day for each market: 30 minutes after the last session close of the day (a lunch break is not a close; around-the-clock markets: 30 minutes after 00:00 UTC) the instruments are synced and the loaded data is refreshed, so reports written by another process are picked up too |

Sync is incremental: the first sync of an instrument requests the whole history, later ones only re-request the periods that can still change (400 days before the last sync for statements, 7 days for valuation), and the same statement of the same instrument is not requested again within 20 hours. Sync is best effort: a failure is logged and retried next time, it never fails a run.

Nothing is downloaded, and only the stored data is used, when:

- the command runs with `--net-off`;
- the back-test sets `bt_no_kline_download: true`;
- the instrument's data venue does not serve fundamentals.

### Manual Download

```shell
bot series fin-down --pairs 600519.SH,000001.SZ --statements income,valuation --since 20180101
```

| Flag | Meaning |
| --- | --- |
| `--pairs` | Comma-separated instruments; without it the configured pair list is used (`pairs` / `universe` / `pairlists`) |
| `--statements` | Comma-separated statements: `income`, `balance`, `cashflow`, `valuation`; all when omitted |
| `--since` | Earliest fiscal period end requested for instruments never synced before; the source's whole history when omitted |
| `--force` | Ignore the minimum sync interval and request again |

`series sync-fin` is an alias. At the end the command prints the number of synced instruments and of instruments without a fundamentals source, then per statement `requests`, `fetched`, `written`, `unchanged`, `restated`, `invalid`, `skipped`, `unsupported`, `failed`. With `--net-off` the command fails with `fundamentals download: the network is disabled`; when no instrument's data venue serves fundamentals it fails with `no data venue of the N symbols serves fundamentals`.

### Inspecting the stored rows

```shell
bot tool fin-rows --sid 123 --statement income --as-of-ms 1704067200000 --json
```

Read-only: it connects to the database but starts no runtime. A row is one published version of one fiscal period and `published_ms` is its publication time; `--as-of-ms T` returns only rows with `published_ms <= T`, i.e. what was known then, which is how to confirm that a backtest cannot look ahead. A restatement is a later row of the same `period_end_ms`. `--pub-from-ms/--pub-to-ms` bound the publication time as `[from, to)` and cannot be combined with `--as-of-ms` (error `as_of cannot be combined with a publication window`). The other flags and the fields are in the [CLI JSON contract](./cli_json.md#market-and-reference-data-reads).

## Reading in a Strategy

Declare a view with `strat.FinSub` in `OnDataSubs` and read it with `s.Feeds().Fin(sub)` in the callbacks. Before each bar (or any other data event) is handled, the view is moved to the end time of that event. It needs no registered data source, takes no warm-up, and does not query the database per bar.

```go
var (
	income    = strat.FinSub(fin.FinIncome, "", "net_income", "revenue") // latest published report
	ttm       = strat.FinSub(fin.FinIncome, fin.FinPeriodTTM, "revenue") // trailing twelve months
	valuation = strat.FinSub(fin.FinValuation, "", "pe")                 // daily valuation
)

func GrowthValue(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 30,
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{income, ttm, valuation}
			},
			OnBar: func(s *strat.StratJob) {
				fin, val := s.Feeds().Fin(income), s.Feeds().Fin(valuation)
				growth, pe := fin.YoYGrowth("net_income"), val.Float("pe")
				// net income grew more than 20% year over year, P/E below 15, valuation snapshot at most 10 days old
				if growth > 0.2 && pe > 0 && pe < 15 && val.Fresh(10*86400000) && s.Orders().Count(strat.Long) == 0 {
					s.Enter(strat.Long, strat.Tag("growth_value"))
				}
			},
		},
	}
}
```

### Declaration

- `strat.FinSub(statement, period, fields...)`: `statement` is `fin.FinIncome`, `fin.FinBalance`, `fin.FinCashflow` or `fin.FinValuation`; an empty `period` is the default view, the others are `fin.FinPeriodTTM`, `fin.FinPeriodAnnual` and `fin.FinPeriodQuarter`. `fields` are standard fields or any other field the source publishes; without fields the view carries all standard fields of the statement. An unknown statement, or a view the statement does not have, panics at declaration.
- `s.Feeds().RefFin(symbol, statement, period, fields...)`: read the fundamentals of another instrument of the same venue without subscribing to its bars, for example `s.Feeds().RefFin("600519.SH", fin.FinIncome, "", "revenue")`.
- Two views of one statement are two subscriptions; a view only exposes the fields it declared.

### FinView Methods

`s.Feeds().Fin(sub)` returns a `*strat.FinView`. The pointer stays valid for the life of the job, so it can be resolved once in `OnStartUp` and kept.

| Method | Meaning |
| --- | --- |
| `OK()` | Whether a report is public now |
| `Float(name)` | The field in the current report |
| `Prev(name)` / `YoY(name)` | The value in the previous period / the same period last year |
| `Growth(name)` / `YoYGrowth(name)` | Change against the previous period / year over year, `(current - base) / abs(base)` |
| `Lag(k, name)` | The value k periods back (0 = current, 1 = previous) |
| `Field(name)` | Field index, -1 for a field that was not declared |
| `At(idx)`, `PrevAt(idx)`, `YoYAt(idx)`, `GrowthAt(idx)`, `YoYGrowthAt(idx)`, `LagAt(k, idx)` | Read by index, for hot paths |
| `PeriodEnd()` / `PubMS()` | Period end and publication time of the current report (milliseconds), 0 when none |
| `Period()` / `Currency()` | Period kind and reporting currency of the current report |
| `NowMS()` | The time the view is positioned at: the end time of the event being handled |
| `AgeMS(nowMS)` | How long ago the report was published, -1 when none |
| `Fresh(maxAgeMS)` | A report is public and was published at most this long before the current event |
| `Fields()` / `Data()` / `Instrument()` / `Timeline()` | The view's field list, its `DataFields`, the instrument it reads, the fundamentals timeline it reads (nil when none is loaded) |

`Lag` with k above 1 walks the published rows and is not meant for per-bar use on long histories.

`s.Data(sub)` returns the same report as `DataFields`: the fields plus `period_end`, `period`, `currency` and `pub_ms`; `Series(name)` is the sequence of past current reports.

### When There Is No Data

- An instrument without any report gets an empty view, not an error: `OK()` is `false`, numeric methods return `NaN`, `PeriodEnd()` / `PubMS()` are 0, `AgeMS` is -1 and `Fresh` is `false`.
- `NaN` compared with any number is `false`, so a condition like `growth > 0.2 && pe < 15` simply does not hold without data and needs no separate check.
- The same methods return `NaN` when the current report does not disclose the field, when the previous period or the same period last year is missing, or when the base of a growth rate is 0.
- For a suspended or delisted instrument, or a source that stopped updating, the last report stays the current one forever; use `Fresh(maxAgeMS)` to bound its age.
- In a back-test a failed fundamentals load stops the back-test; live trading logs the error and retries on the next event.

A complete stock example is the built-in strategy `examples:quality_stock`, described in [Custom Strategy](./strat_custom.md#multi_market).

## Using in Pair Selection

`FundamentalFilter` filters and ranks by a fundamentals field, `MembershipFilter` filters by index membership, sector and flags. Both evaluate at the refresh time: in a back-test a report is invisible before its publication time, and an instrument is not an index member before it was added.

```yaml
markets:
  cn_stock:
    data: tushare
    asset: stock
    universe:
      index: 000300.SH
      filters:
        - name: MembershipFilter
          exclude: ["flag:risk_warning", "flag:suspended"]
        - name: FundamentalFilter
          statement: valuation
          field: market_cap
          min: 5000000000
          max_age: 10d
        - name: FundamentalFilter
          statement: income
          period: ttm
          field: net_income@yoy_growth
          min: 0.1
          sort: desc
          limit: 30
pairmgr:
  cron: "0 0 1 * * *"
```

`field` accepts the derived views `@prev`, `@yoy`, `@growth` and `@yoy_growth`. An instrument with no visible report, a report that is too old, an undisclosed field or a growth rate that cannot be computed has "no usable value" and is dropped by default (`missing: keep` keeps it). See [Pair Filters](./pair_filters.md#fundamentalfilter) for all parameters and [Universe](./universe.md) for universe syntax.

The fundamentals used for selection must already be stored: pair filters do not trigger downloads, so run `series fin-down` first. Membership and flag groups are synced with `bot series ref-sync --groups index:000300.SH,flag:risk_warning`.

## Using in Factor Expressions

Expressions of the factor engine (`engine: factor`) reference statement fields directly, without declaring them in `bindings`, and are aligned point-in-time at the decision time in the same way:

| Syntax | Meaning |
| --- | --- |
| `fin_income.net_income` | A field of the latest published report |
| `fin_income.ttm.revenue` | A named view |
| `fin_income.period_end` / `.pub_ms` / `.age_ms` | Period end, publication time and age in milliseconds at the decision time of the current report |
| `fin.prev(x)`, `fin.yoy(x)`, `fin.growth(x)`, `fin.yoy_growth(x)` | Previous period, same period last year, period-over-period and year-over-year growth |
| `fin.asof(x, "120d")` | Staleness limit; the value is invalid beyond it |

A value before the first report is published, without its base period, undisclosed, or beyond the staleness limit is invalid and never filled with zero. See [Multi-Factor and Cross-Sectional Strategies](./factor.md) for the full syntax and examples.

## Limits

- A view only exposes the fields its subscription declared and does not convert the reporting currency.
- When a source changes content it already published under the same publication time (an undated change), the change is appended as a new version at the time it is stored; reads of earlier moments stay unchanged.
- `FundamentalFilter` does not convert currencies: when a market mixes instruments with different reporting currencies, monetary fields are compared as raw values.
- A strategy's valuation view is read from 45 days before the start of the run: older snapshots never appear as the current report. Statement views read the whole history.
- For a large universe, download with `series fin-down` first to avoid syncing instrument by instrument on the first run.
