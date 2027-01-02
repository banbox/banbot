# banbot Cross-Sectional Factor / Multi-Factor Strategy Knowledge Base

Scope: `engine: factor` cross-sectional factors, multi-factor combination, portfolio construction, research, replay, live trading, settlement. Prerequisite: the time-series strategy doc has been read (DataSeries/Kline, banexg types, common config, banta); not repeated here. For pairs statistical arbitrage see the statarb doc. Baseline: banbot v1.1.1.

## 0. Overview

Entry points: cross-symbol ranking/neutralization/multi-factor/unified rebalancing = `engine: factor` + YAML `expressions`, or Go `runner.RegisterFactor` (simplest: one Go factor definition + default top/bottom-K) / `RegisterDefinition`; custom ideal weights = `runner.RegisterPortfolioBuilder` / YAML `portfolio.builder`; custom full portfolio strategy (rebalance/holdings/exit/state) = `runner.RegisterPortfolioPolicy("name-vN", f)` / YAML `portfolio.policy`.

- A factor strategy does not return `*strat.TradeStrat` and does not place orders per symbol; the runner generates a target portfolio each decision cycle and hands it to the account for execution.
- One `run_policy` entry = one factor strategy = one decision timeframe (multiple `run_timeframes` values report `one decision timeframe is required`).
- `engine` defaults to `time_series`; factor entries must write `engine: factor`. Optional root key `config_version: 1|2`; when 2, entries without `engine` are treated as time_series and other engine values are rejected.
- When an account with factor strategies has multiple strategies, each must set `capital_weight` explicitly (0-1, sum <= 1, share of the account budget, not the time-series `stake_rate`); a single strategy without it takes the whole account; pure time-series accounts are unaffected.
- `id` is globally unique (duplicates across accounts also report `duplicate strategy id`); defaults to `name`; `name` is required. `account` default: use `default` account if present, otherwise the first (sorted by name) account without `no_trade`, otherwise `default`.
- Legacy `factor: {...}` is still readable (keys are lifted to the same level as `run_policy`; name conflicts report `X is also set in factor`; requires `engine: factor`).

## 1. YAML Configuration

### 1.1 `run_policy` entry keys (engine: factor)

| Key | Meaning/default |
| --- | --- |
| `name` | Without `definition`/`expressions` it is the Go definition name (`MomentumVol` -> `momentum-vol`; unregistered reports `unregistered definition`), otherwise display name only |
| `engine` `id` `account` `capital_weight` | See section 0; `capital_weight` scales `initial_nav` proportionally |
| `run_timeframes` | Decision timeframe, e.g. `[1h]`; defaults to root-level `run_timeframes`, then `1h`; determines `DecisionInterval` and the default label |
| `params` | `{name: float}`; `window`, `k` must be integers; other keys are read by Go `Params()`; all enter manifest.parameters (changing params = new identity). `swapPerBars`/`holdBars` error (use `portfolio.rebalance`/`holding`/`transition`) |
| `archive` | Archive `.gob` path; relative paths are relative to the config file declaring it, `$`/`@` prefix is relative to DataDir; when written together with `chunks`, `archive` wins |
| `chunks` | `[{path, from, to}]`, `from/to` in ms, 0 = use the EventTime range within the archive; batches whose `max(EventTime, AvailableAt)` (for receive-type sources such as price/funding, also IngestedAt) falls in `[from,to]` are replayed; multiple chunks must be strictly increasing and non-overlapping |
| `definition` | Registered Go definition name; mutually exclusive with `expressions`/`Plan` (explicitly writing both reports `mutually exclusive`) |
| `prices` | `{source, timeframe, field}` fill/valuation price stream, see 1.7 |
| `funding_source` | Funding stream source name (in storage replay, `storage`/`required-stream` defaults to built-in `"funding_rate"` when omitted and subscribes `rate` at its configured timeframe; archive `required-stream` requires an explicit source or auto-derives `funding`) |
| `option_expiry_source` `terminal_settlement_source` | Option expiry / terminal settlement stream sources, see 7.2 |
| `pit_min_universe_ratio` `pit_delist_penalty_bps` | Backtest PIT parameters: `pit_min_universe_ratio` (<= 1, 0 = default 0.5, < 0 disables the PIT reduction) is the share of Investable symbols that must remain in one round, relative to the survivors at the last accepted decision (rolling, nominal pool for the first one); `pit_delist_penalty_bps` (finite, 0 = default 100, < 0 off) is the extra adverse penalty in bp when a held symbol is closed by a drop, refunded and replaced by the worse-of-gap price if its data returns |
| `universe` (alias `rolling_universe`, also accepted at `portfolio.universe`) | Membership universe `{mode: members (alias index_members), group: "index:000300.SH", exclude_groups: ["flag:risk_warning"]}`: every grid takes all members of `group` at that time and excludes instruments in any of `exclude_groups` (`group` without `mode`/`top_n` selects this mode; `rolling_liquid_top` accepts both keys too and ranks only inside the eligible members). Point-in-time rolling liquidity universe reconstitution: `{mode: rolling_liquid_top (alias liquid_top; static = no rolling), top_n, lookback_days|lookback_bars, min_listing_days|min_age_bars, reconstitute_days|reconstitute_bars|schedule, always_include}`; defaults `lookback_days: 30` (`quote` turnover, fallback `close*volume`), `min_listing_days: 14` (`-1` off), `reconstitute_days: 30` (or `schedule: daily|weekly|monthly` UTC). Periodically re-selects top `top_n` from candidate superset `pairs` using strictly causal `<= t` bars, warms up TS indicators on alive non-selected candidates in `Tracked`, and cleanly liquidates dropped holdings to `0` weight |
| `initial_nav` | Strategy initial NAV (positive); defaults to `wallet_amounts[manifest.currency]`, else 10000; then multiplied by `capital_weight` |
| `max_records` | Max records per batch, default 100000; overridden by `data.max_records` |
| `screen` | Stock-selection funnel `{steps: [{name, expr}], rank: {expr, order: asc\|desc (default desc)}, top, detail}`; steps `[a-z][a-z0-9_]*` (at most 32), `rank` and `top` come together; see 7.1 `screen` |
| `expressions` `combo` `decision` `research` `portfolio` `manifest` `snapshot` | See section 2, 1.4-1.6, 4.2, 1.9 |
| `pairs` `time_range` `base_currency` | Same as common config; in storage replay, strategy-level `pairs` determines the static symbol pool |

Validation behavior:
- Root-level appearance (case/underscore-insensitive) of `artifact_path definition expressions computation_context mode chunks max_records max_pending decision_interval decision_delay_ms latency_ms expiry_ms label_wait_ms snapshot factor combo manifest strategy_id account_id initial_nav account_initial_nav prices funding_source` reports `<key> is not a configuration key at the root`; `config` inside an entry reports `unknown advanced field`.
- **Unrecognized keys inside an entry are silently ignored** (including `artifact_path`, misspelled keys, and entry-top-level `holding`/`transition`/`rebalance`, which are only valid under `portfolio`); only unknown keys inside `data/execution/accounts` and advanced blocks such as `decision/portfolio/research/manifest/snapshot/combo/prices/expressions` report `unknown advanced field`, and values must not be null.
- Integer fields written as floats (`k: 2.5`) error; positive integers/non-negatives/enums in advanced blocks are validated at load time.

### 1.2 `data` / `execution` / `accounts`

| Location | Keys |
| --- | --- |
| `data` | `namespace page_rows prefetch_rows prefetch_concurrency page_bytes archive max_records pit_policy` |
| `execution` | `mode store history sender_lease_dir hub_socket live_provider funding_policy protection_mode order_mode near_limit_bps paper_fill_model instruments margin_rate max_account_margin max_virtual_gross strategy_gross_limit` |
| `accounts.<name>` | All the same keys as `execution`, overriding the global per key; `execution.accounts.<name>` is an alias (same-key conflict with `accounts.<name>` errors; the account must be declared in root `accounts`, otherwise `unknown account`; for multiple strategies on one account, paper currency/costs/risk limits/store/lease/history/fill model must be identical) |

`data`:
- `page_rows` default 20000; `prefetch_rows` defaults to the minimum of `max_records/2` across storage strategies; `prefetch_concurrency` (positive integer, default 4) bounds simultaneous background page reads; `page_bytes` default 0 (unlimited); storage replay requires `max_records >= prefetch + number of streams`; `archive` is the global archive used when a strategy-level `archive/chunks` is not written (`@`/`$` relative to DataDir).
- Under the archive driver, `data` only allows `max_records/archive/pit_policy`; others report `archive driver cannot apply a storage subscription override`.
- `pit_policy`: archive takes `available-at` (default) or `strict`, **validation only, does not change snapshot visibility labels** (labels are set by `snapshot.visibility_policy`, default `available-at`); storage replay must explicitly use `static-approximation`, `strict` errors directly.

`execution`:
- `mode`: backtest only accepts `weights`/`events` (default `events`; CLI `--mode` overrides; mixed time-series/factor must use events).
- `funding_policy`: `explicit-zero` (explicitly ignore funding), `required-stream`, or `storage` (storage replay only; reads settled funding records from the built-in `funding_rate` source by default to settle bilateral long/short funding), written to `manifest.costs.funding_policy`; for archive replay when undeclared, if the archive contains a `funding` source it automatically becomes `required-stream` + `funding_source=funding`, otherwise `explicit-zero` must be declared; storage replay must explicitly declare `explicit-zero`, `required-stream`, or `storage`.
- `paper_fill_model`: `midpoint` (default), `bid-ask`, `mid-entry-market-exit`; Events only; strategies on the same account must agree. `midpoint` takes the midpoint of `bid`/`ask` (default = price) rounded down to `price_tick`, which must lie within the bid/ask, so with no spread the price must be an integer multiple of `price_tick` (otherwise `no quote-compatible midpoint tick`); `bid-ask` types require visible finite `bid`/`ask`, rejected if missing.
- `order_mode`: `local` (default) | `exchange_first`; `protection_mode`: `software` | `native_preferred` (by default only `exchange_first` prefers native); `near_limit_bps` in [0,10000], 0 is treated as 10.
- `store` + `sender_lease_dir`: Events persistent paper ledger (SQLite), must be paired; `history` see 7.3; `live_provider`, `hub_socket` see 7.4.
- Risk fields are **absolute settlement-currency amounts** (not leverage multiples): `margin_rate` in (0,1], `max_account_margin`, `max_virtual_gross` (account exposure cap), `strategy_gross_limit` (strategy exposure cap) (non-negative decimal). For Events archive replay these four and `instruments` must be explicit (otherwise `paper execution requires instrument units and risk limits`); Events storage replay defaults: `margin_rate=1/leverage` (root `leverage`, default 1), `max_account_margin=account NAV`, `max_virtual_gross=account NAV x leverage`, `strategy_gross_limit=strategy NAV x leverage`, and `instruments` are derived from exchange market metadata (settlement currency must equal `manifest.currency`).
- `instruments`: key is a numeric SID, value `id, version, valuation(linear_perpetual|linear_future|inverse_perpetual|inverse_future|spot|cash_european_option), settlement_currency, quantity_step, contract_size, price_tick, money_scale(0-18), min_steps(>=0), min_notional(>=0)` (optional `expiry_ms calendar`; `bond` only with `spot`); inverse valuations settle in the base coin (`settlement_currency` = that coin); options add `option: {underlying_id, right(call|put), strike, expiry_ms, underlying_stress_max}` (all must be positive; `underlying_id` must not equal its own `id`). `spot` reserves 100% notional cash/collateral, forbids shorting, and never accrues perpetual funding (replay only; rejected in live Trade). `id` must equal the name of that SID in `snapshot.sid_map` (archive default `sid:<N>`, storage uses exchange symbol) and be unique, `settlement_currency` must equal `manifest.currency`; in Events/live every SID in Investable and Tracked must have units. Declaring a spot market and a linear perpetual market separately under root `markets` allows storage replay to mix `spot` (`BASE/QUOTE`) and `linear` (`BASE/QUOTE:USDT`) symbols on the same exchange while subscribing and settling `funding_policy: storage` funding only on perpetual legs.

Minimal Events archive replay example: `execution: {mode: events, funding_policy: explicit-zero, margin_rate: 0.1, max_account_margin: 10000, max_virtual_gross: 20000, strategy_gross_limit: 20000, instruments: {1: {id: "sid:1", version: v1, valuation: linear_perpetual, settlement_currency: USDT, quantity_step: '0.01', contract_size: '1', price_tick: '0.01', money_scale: 8}}}` (one entry per SID, decimals as strings; prices in the archive must be integer multiples of 0.01).

### 1.3 `decision`

`interval_ms` (decision interval, positive, default derived from `run_timeframes`; mismatch with expression `timeframe` errors), `delay_ms` (default 0, shifts the data-visibility cutoff later, >=0), `latency_ms` (default 1, delay from decision completion to a fillable price, must be >0), `expiry_ms` (default 60000, target validity period, must be >latency_ms), `max_pending` (default 64, pending proposal cap, positive integer), `source_event_decisions` (default false, see 1.6), `source`/`timeframe` (required only when `source_event_decisions: true`, otherwise their presence errors).

### 1.4 `combo` (same fields as `expressions.combine`)

`method` (`equal|fixed|history-ic|history-rank-ic|history-icir|history-rank-icir|history-ewma`), `columns`, `weights` (map, required for `fixed` and must cover all columns), `label`, `min_samples`, `min_pairs`, `min_confidence`, `decay` (EWMA alpha, [0,1], 0 is treated as 0.2), `direction` (`signed|positive`), `fallback` (`equal|fixed|error`).

- `columns` must not repeat and must be output names; **`expressions.combine` may omit columns (defaults to all outputs except the reserved `exposure_scale`/`long_scale`/`short_scale`/`volatility`/`beta` and `allocation.volatility_column`/`beta_column` columns), the outer `combo` must write it (otherwise `expression combine requires columns`)** (when outer `combo.method` is non-empty it overrides the inner one entirely).
- `equal`: equal weight across columns; `fixed`: weights are linearly summed directly, negatives allowed, not normalized. If a non-zero-weight column is invalid for an asset -> that asset's score is invalid, no reallocation; zero-weight columns do not affect validity.
- History methods only use IC samples that are matured, visible at decision time, and with `DecisionTime<asof` (window keeps the latest 256 cross-sections, samples must be >=2 pairs; `min_pairs` can raise this); `rank` variants use RankIC, `icir` uses mean/std, `ewma` uses `decay`; `min_samples` at least 1; `min_confidence` is a |mean|/standard-error threshold (needs >=2 samples, non-zero mean, no multiple-testing correction, ICIR on overlapping samples is descriptive only); `direction: positive` clips negative weights to 0; weights normalized to sum|w|=1; with no qualifying history follow `fallback`: `equal` (default, diagnostic `ic-equal-fallback`), `fixed` (use `weights`), `error`.
- History methods require labels (`research.labels` non-empty); with multiple labels, omitting `label` takes the shortest horizon (ties by name), `label` must be declared.
- Live rejects history methods, only `fixed`/`equal`.

### 1.5 `research`

- `labels`: `[{name, kind, horizon, overlapping, periods_per_year}]`. For the archive pipeline `kind` only accepts `executable-return` (`close-to-close` rejected); `horizon` (ms) and `periods_per_year` positive; `overlapping` boolean (default false).
- When `research` is not written, one label is generated automatically: `name=run_timeframes value`, `executable-return`, `horizon=decision interval`, `periods_per_year=365.25*86400000/decision interval ms`; writing `research.labels` overrides `manifest.labels`.
- `labels: []`: backtest generates no labels; `research`/history IC require labels. `label_wait_ms` >=0, default 0. `research.panel`: `all` (default) or `none`.
- Evaluation settings (change only the evaluation report, not the strategy hash or run identity; ignored live; unknown keys are rejected): `quantiles` number of quantiles 2-50 (default 5); `lags` execution delays to scan, a list of positive integers counted in decisions (sorted and deduplicated, at most 32, each <=1000, each keeps one more frame); `group: {source, field}` both required, the DataSeries field that holds the group, read at each decision time; an instrument with a missing/NULL/empty value falls into the unlabeled group and affects only the report. Example: `research: {quantiles: 10, lags: [1, 2, 4], group: {source: sector, field: industry}}`.
- Example: `labels: [{name: forward_16h, kind: executable-return, horizon: 57600000, periods_per_year: 547.875, overlapping: true}]`. Immature labels are recorded as unresolved (`Result.Unresolved`), must not be filled with zero; future labels must not enter current-period selection.

### 1.6 Source-event decisions (irregular observations such as Information bars)

`decision: {source_event_decisions: true, source: information, timeframe: event, delay_ms: 0}` (source = real source of the archive stream; timeframe = exact identifier of the stream, not a duration)

- `GridTime` takes the `EventTime` of the real closed record of the selected stream; decision time is the publish/receive cutoff of that batch. Only Research/Weights/Events historical replay; `trade`/live rejected; `delay_ms` must be 0.
- Two different source event times within one publish batch -> rejected, the batch must be split.

### 1.7 `prices` (price stream)

- Archive: with a `tick` stream -> `{tick, event, price}`; otherwise with expressions -> `{kline, expression timeframe, close}`; otherwise `{factor.source, factor.timeframe, factor.field}` (error if the archive has no kline/tick price stream and has expressions).
- Storage replay: Events -> `{kline, 1m, close}`; with expressions -> `{kline, expression timeframe, close}`; otherwise same as above.
- Live: **no default**, must explicitly use an `event` or `1m` stream.

Events and live only accept `event` (tick) or `1m` prices, `1h` etc. error. When Weights default price is the decision-timeframe close (e.g. archive has only kline 1h), if the next price is later than `expiry_ms` -> all targets expire (`Executions=0`, `Skipped=Decisions`); configure `{tick,event,price}` or a 1m stream.

### 1.8 Replay visibility (archive)

Visible when `max(AvailableAt, IngestedAt) <= current time` and `EventTime <= GridTime`; within the same stream the latest by EventTime/Revision is taken; when `snapshot.replay_time!=0` it is driven by the ingest clock.

### 1.9 Where `manifest` and `snapshot` sub-keys end up

`manifest` allowed keys `currency code_revision factor_plan_hash universe_version visibility_policy execution_mode latency_assumption static_universe combo portfolio labels parameters costs{fee_rate,slippage_rate,funding_policy,funding_apr} snapshots` (`fee_rate`/`slippage_rate`/`funding_apr` non-negative, default 0; `funding_apr` is the approximate funding of a Weights book, percent per year, charged on the whole book's net long notional, net shorts neither pay nor receive).

- `currency`, `code_revision`, `costs.fee_rate/slippage_rate`: **user value is used** (defaults: `base_currency`, else `USD`; `code_revision` = banbot version).
- `parameters` is merged with `params`, `params` wins on same name; `portfolio` is layered field by field: default -> `params.k` -> `manifest.portfolio` -> `portfolio` block (later wins).
- `labels`: overridden if `research.labels` is written (including `[]`); `costs.funding_policy`: overridden if `execution.funding_policy` is present, otherwise derived from the archive.
- `combo`, `factor_plan_hash`, `universe_version`, `static_universe`, `visibility_policy`: **always overridden** (from the actual combination/plan/`snapshot`); `execution_mode`, `latency_assumption` always overridden by the runner; `snapshots` appends archive SHA-256 references.

`snapshot` keys `grid_time decision_time replay_time universe sid_map schemas source_versions adjustment_version visibility_policy` (`universe` sub-keys `version investable reference tradable evaluation tracked static`):

- `grid_time`, `decision_time`: overridden every decision round (writing them has no effect); `replay_time`: only non-zero is meaningful = enables ingest-clock replay (driven by IngestedAt), value overridden every round.
- `universe`: if `version` is non-empty it is used (may set `static: false`); if empty, archive derives `archive-static` / storage derives `storage-static:<hash>`.
- `sid_map`: archive fills missing SIDs with `sid:<N>`; storage errors on mismatch with exchange symbols, fills missing ones.
- `schemas`, `source_versions`: for archive, if all three (including `sid_map`) are given, inference is skipped, otherwise missing items are derived from the archive, and `source_versions` mismatching a record's `SourceVersion` errors; for storage they are overridden by storage metadata.
- `adjustment_version` is used, default `raw`; `visibility_policy`: archive default `available-at` (label only), storage forced to equal `data.pit_policy`, live must be non-empty.

## 2. Expressions (expressions)

### 2.1 Structure and rules

```yaml
expressions:
  schema_version: 1          # must be 1
  timeframe: 1h              # must equal run_timeframes (required for standalone validate)
  bindings:                  # alias -> data stream
    kline: {source: kline, timeframe: 1h}
    info:  {source: info, timeframe: 1d, sampling: asof, max_age_ms: 172800000}
  params: {window: 24}       # only for param.name (finite numbers), does not inherit outer params
  lets: {price: 'positive(kline.close)'}   # intermediate factors
  outputs: {momentum: 'cs.zscore(ts.return(factor.price, param.window))'}   # at least one
  combine: {method: equal}   # optional, same as 1.4
```

- `banbot validate|explain --spec f.yml` produce the same output, JSON keys `schema_version diagnostics hash timeframe outputs nodes warmup retention inputs combine`; data/accounts are not validated. The file must be a single YAML document, <=1 MiB, unknown top-level keys error.
- Diagnostics `{severity, code, path, line, column, message}`: `path` such as `outputs.alpha`/`lets.z`/`bindings.kline`/`params.k`, `line`/`column` are 1-based positions inside the formula text (0 when the problem belongs to the declaration itself); `code`: `syntax`, `arity`, `unknown_function`, `unknown_binding`, `unknown_factor`, `unknown_param`, `invalid` (errors; compilation stops at the first error, so at most one) and `unknown_field` (warning: the field is not a built-in column of that source, normal for a custom column; compilation still succeeds and the warning appears in the `diagnostics` of the success output). On failure the default is `Error: path:line:column: message` on stderr with exit status 1; with `--json` success is `{"version":1,"data":{...}}` and failure is `error.code = invalid_expression` with `error.details.diagnostics`, exit status 2. In-process Go uses `expr.Diagnose(spec)` (returns `[]expr.Diagnostic`, reads no database).
- `banbot tool expr-catalog --json` prints the function catalog offline (the authoritative list of call shapes): `functions[]{name aliases family signature doc inputs params[]{name kind} returns}`, `bar_families[]` (K-line fields, types and resample aggregation of each bar family), `fundamentals[]` (statement, unit, sign and description of the standard fundamentals fields).
- `banbot factor-values --policy P --spec f.yml --sid N... --from T --to T [--max-rows N --max-days N] --json`: bounded read-only preview of the factor values of chosen instruments, computed through the same session as a run (replay starts one warm-up lead before `--from`, so values equal the run's panel); over the limits (100 sids, 3660 days, 200000 rows) it fails with `bounds_exceeded`.
- `banbot screen --policy P --asof T [--from T] --json`: preview of the stock-selection funnel `screen: {steps: [{name, expr}], rank: {expr, order}, top, detail}` under the factor policy (a step keeps names whose expression is valid and > 0; `rank`+`top` cut to the top N; `in_index`/`has_flag`/`member` are allowed): remaining count, dropped, invalid and names per step, as of the last decision at or before `T` with no look-ahead; a run selects the same names (`screen-funnel` diagnostic). Pass `--from` equal to the run start to reproduce recursive indicators exactly; the default start is aligned down to a decision period boundary, `error.details.earliest_from` of `no_decision` gives the earliest start to retry with, and a configuration without a factor policy returns `no_factor_policy`.
- Identifiers `[A-Za-z_][A-Za-z0-9_]*`; binding names must not use `factor param label ts cs group mtf ref`. Names may be forward-referenced, cycles not allowed; unused declarations are also validated; `label.*` is forbidden.
- Limits: single expression <=16 KiB, total <=256 KiB, AST <=8192 nodes, depth <=64, declarations <=512, window <=10000. Expressions containing `"` use YAML single quotes: `'group.demean(x, "info", "sector")'`.
- binding: with `sampling` default or `source-events`, `timeframe` must equal the decision timeframe and `max_age_ms=0`; `asof`/`asof-latest` require `max_age_ms>0`, slow-frequency/event sources use it to sample leaf fields onto the decision grid (windows after leaf `asof` count **decision observations**); to evaluate indicators on a coarser bar timeframe (such as `1d` or `4h`) stepping strictly on completed source bars before causal alignment onto the decision grid, use `mtf.asof("1d", expr[, max_stale_ms])` (no separate `1d` binding required). Cross-timeframe without `asof` or `mtf.asof` reports `cross-timeframe data requires asof sampling and positive max_age_ms`.
- `alias.field` reads a field; when a `kline` binding is declared, bare shorthands `open high low close volume buy_volume` are supported (following the active timeframe scope); `field("alias","name")` is for special field names (both arguments must be string literals).

### 2.2 Syntax and functions

Operators `+ - * /` and comparisons `> >= < <=` (precedence `* /` > `+ -` > `> >= < <=`, left-associative), unary `+ -`, parentheses; numbers decimal (scientific notation `1e-8` allowed), no underscores/hex; no `%`, `**`, `&&`/`||`; strings only for `field`/`group.demean/zscore`. Window arguments are integer constants (signed allowed) or `param.name` (cannot write `param.window+1`), range [1,10000] (`ts.hma`/`ts.chop`/`ts.yang_zhang_vol` [2,10000], `ts.skew` [3,10000], `ts.kurt` [4,10000], `ts.hurst` [8,10000]), `ts.lag` additionally allows 0.

- Pointwise: `positive(x)` (x>0 yields x otherwise invalid, **no lower-bound clamping**), `sign(x)` (>0->1, <0->-1, ==0->0), `clip(x,lo,hi)` (finite constants or `param.name` with `lo<=hi`, clamps valid values into `[lo,hi]`), `abs log sqrt (x)`, `pow min max (a,b)`, comparisons `a > b`/`a >= b`/`a < b`/`a <= b` or `gt ge lt le (a,b)` (`1.0` when true, `0.0` when false), conditional `where(cond,a,b)` / `if_else(cond,a,b)` (`a` when `cond` is valid and `cond > 0`, otherwise `b`; **when `cond` is valid only the selected branch needs to be valid**, so `where(x > 0, log(x), 0)` safely returns `0` for `x <= 0`; invalid `cond` propagates `cond`'s validity).
- Time-series (x,y are arbitrary scalar nodes including `cs.*`/`group.*` stage outputs; n window; multi-field OHLC/OHLCV/orderflow functions accept explicit field nodes or, when a `kline` binding is declared, 0-node shorthand resolving `kline.{open,high,low,close,volume,buy_volume}`):
  - Core & rolling statistics: `ts.lag(x,n)` (n=0 returns as is), `ts.return(x,n)` (alias `ts.ret(x,n)`)=x_t/x_{t-n}-1, `ts.std(x,n,ddof)` (integer `0<=ddof<n`), `ts.corr(x,y,n)` (Pearson correlation, 0 when either variance is 0), `ts.cov(x,y,n)` (population covariance), `ts.beta(y,x,n)` (`Cov(y,x)/Var(x)`, 0 when `Var(x)==0`), `ts.sum(x,n)`, `ts.product(x,n)`, `ts.rank(x,n)` (`[0,1]` normalized average rank, `0.5` when n=1), `ts.zscore(x,n)` (0 when std=0), `ts.argmax/argmin(x,n)` (offset `0..n-1` from latest observation to window extreme, 0 = latest), `ts.skew(x,n)` (`n>=3`), `ts.kurt(x,n)` (`n>=4`), `ts.slope(x,n)`, `ts.rsquare(x,n)` (`R²` in `[0,1]`), `ts.highest/lowest(x,n)`.
  - Moving averages, adaptive filters & fractal scaling: `ts.ema/sma/rma/wma(x,n)`, `ts.decay_linear(x,n)` (same as `ts.wma`), `ts.dema(x,n)`, `ts.tema(x,n)`, `ts.hma(x,n)` (`n>=2`), `ts.trima(x,n)`, `ts.er(x,n)` (Kaufman Efficiency Ratio), `ts.kama(x,n)` or `ts.kama(x,n,fast,slow)` (`fast<slow`), `ts.alma(x,n)` (default `offset=0.85, sigma=6.0`) or `ts.alma(x,n,offset,sigma)` (`offset in [0,1], sigma>0`), `ts.kalman1d(x,process_noise,meas_noise)` (`>0`), `ts.hurst(x,n)` (R/S Hurst exponent in `[0,1]`, `n>=8`).
  - Momentum, directional, trend & channels: `ts.rsi(x,n)` (Wilder, 0-100), `ts.roc(x,n)` (percent, x100), `ts.mom(x,n)`, `ts.cci(x,n)`, `ts.macd/macd_signal/macd_hist(x,f,s,g)` (`f<s`), `ts.stc(x,fast,slow,cycle)` (`fast<slow`), `ts.bbands_upper/middle/lower(x,n,up,down)` (`up,down>=0`), `ts.tr(h,l,c)`, `ts.atr(h,l,c,n)`, `ts.natr(h,l,c,n)` (`100*ATR/c`), `ts.stoch(h,l,c,n)`, `ts.willr(h,l,c,n)` (-100 to 0), `ts.adx(h,l,c,n)`, `ts.dmi_plus/dmi_minus(h,l,c,n)` (aliases `ts.plus_di/minus_di`), `ts.chop(h,l,c,n)` (Choppiness, `n>=2`), `ts.aroon_up/aroon_down/aroon_osc(h,l,n)`, `ts.vortex_plus/vortex_minus(h,l,c,n)`, `ts.donchian_upper/donchian_mid/donchian_lower(h,l,n)` (alias `donchian_middle`), `ts.keltner_upper/keltner_mid/keltner_lower(h,l,c,n,mult)` (`mult>=0`, alias `keltner_middle`), `ts.supertrend/supertrend_dir(h,l,c,n,mult)` (`mult>0`, direction `+1/-1`), `ts.sar(h,l,start,inc,max)` or `ts.sar(h,l)` (default `0.02,0.02,0.2`, `max>=start>0, inc>0`), `ts.ichimoku_conversion/ichimoku_base(h,l,n)` (Tenkan/Kijun).
  - Volume, K-line orderflow & OHLC range volatility: `ts.vwma(c,v,n)`, `ts.obv(c,v)`, `ts.mfi(h,l,c,v,n)`, `ts.cmf(h,l,c,v,n)`, `ts.adl(h,l,c,v)`, `ts.adosc(h,l,c,v,fast,slow)` (alias `ts.chaikin_osc`, `fast<slow`), `ts.volume_delta(v,buy_v)` (`2*buy_volume - volume`), `ts.cvd(v,buy_v)` (cumulative volume delta), `ts.rolling_cvd(v,buy_v,n)`, `ts.taker_buy_ratio(v,buy_v,n)` (`sum(buy_volume)/sum(volume) in [0,1]`; shorthands `ts.volume_delta()`, `ts.rolling_cvd(n)`, `ts.taker_buy_ratio(n)` when `kline` is bound), `ts.parkinson_vol(h,l,n)`, `ts.garman_klass_vol(o,h,l,c,n)`, `ts.yang_zhang_vol(o,h,l,c,n)` (`n>=2`).
- Cross-sectional: `cs.rank(x)` (ascending rank, 0-based, ties averaged, not percentile), `cs.pct_rank(x)` (normalized cross-sectional rank in `[0,1]`: `rank/(M-1)` when valid reference count `M>1`, `0.5` when `M==1`), `cs.zscore(x)` (population std; all-equal outputs 0), `cs.robust_zscore(x)`=(x-median)/(1.4826*MAD) (MAD=0 outputs 0), `cs.winsorize(x,tail)` (tail in [0,0.5), bounds are interpolated quantiles of the reference pool), `cs.mad_winsorize(x,k)` (median +/- k*1.4826*MAD, k>0; MAD=0 clips all to median), `cs.quantile(x,q)` (q in [0,1]; **outputs a cross-sectional constant**, the reference pool's q-quantile broadcast, only suitable for thresholds/grouping, cannot rank), `cs.mean(x)` / `cs.sum(x)` (arithmetic mean / sum over valid reference pool assets broadcast as a **cross-sectional constant**, e.g. market breadth `cs.mean(kline.close > ts.sma(kline.close, 200))` in `[0,1]` or equal-weight index return `cs.mean(ts.return(kline.close, 1))`).
- Multi-timeframe source evaluation & specific reference asset broadcast:
  - `mtf.asof("1d", expr)` / `mtf.asof("1d", expr, max_stale_ms)` (alias `asof_tf`): evaluates `expr` on source bar timeframe `"1d"` (must be a periodic bar timeframe no finer than the enclosing target timeframe, e.g. `"4h"`/`"1d"`/`"1w"` on a `1h` grid) — bare fields/`kline.*`, `factor.let`, 0-node indicator shorthands, and `ts.*` inside `expr` bind to the source timeframe, **advancing stateful windows strictly once per completed source bar (`Closed=true` and `barEnd <= GridTime`, zero lookahead into unfinished bars)** before projecting causally onto the enclosing timeframe via `AsOf`; optional nonnegative integer or `param.name` `max_stale_ms` marks observations with `GridTime - EventTime > max_stale_ms` as `Missing` (`0` or omitted = unlimited age). Example: `mtf.asof("1d", ts.ema(close, 20))` computes a true 20-day daily EMA aligned onto `1h`.
  - `ref.field("BTC/USDT:USDT", "close")` / `ref.field("BTC/USDT:USDT", "funding_rate", "rate")`: reads a specific named benchmark/reference symbol's field and broadcasts its scalar value to every active asset at `t` (2-arg form defaults source to `kline`; 3-arg form accepts a declared binding alias or raw source name). Composes directly with `ts.corr`/`ts.beta` and `mtf.asof`, e.g. altcoin rolling Beta against BTC `ts.beta(ts.ret(close, 1), ts.ret(ref.field("BTC/USDT:USDT", "close"), 1), 20)` or BTC daily regime gate `mtf.asof("1d", ref.field("BTC/USDT:USDT", "close") > ts.sma(ref.field("BTC/USDT:USDT", "close"), 200))`; even when `"BTC/USDT:USDT"` is absent from `pairs`/`Investable`, storage replay resolves it via `SIDMap` and preloads its required streams without adding it to the tradable universe.
- Regression/grouping: `group.residual(y,x)` (univariate cross-sectional OLS residual with intercept, fitted on the reference pool, needs >=2 valid pairs), `group.ols(y,x1,...)` (multivariate, at least one exposure), `group.wls(y,w,x1,...)` (weights must be positive and valid), `group.demean(x,"alias","field")` / `group.zscore(...)` (within-group demean/z-score (population std) by a categorical field; field original type/NULL preserved, sampled via binding; missing field = Missing, NULL = Null), built-in crypto sector neutralization `cs.sector_demean(x)` / `cs.sector_zscore(x)` (aliases `group.sector_demean(x)` / `group.sector_zscore(x)` or `group.demean(x, sector)` / `group.zscore(x, sector)`; classifies normalized base tickers from `snapshot.sid_map` into `L1`/`L2`/`DeFi`/`AI_DePin`/`Meme`/`Gaming`/`Infra`/`Other`, stripping `/USDT:USDT`, `/USDT`, and `1000` prefixes such as `1000PEPE`->`PEPE` with zero external DB table; `sector_code()` emits numeric sector ID `0..7`), and dynamic quantile bucket neutralization `group.quantile_demean(x,metric,n_buckets)` / `group.quantile_zscore(x,metric,n_buckets)` / `group.quantile_rank(x,metric,n_buckets)` / `group.quantile_pct_rank(x,metric,n_buckets)` (partitions valid reference-pool assets at each timestamp into `n_buckets in [2,1000]` deterministic rank-based quantile tiers of `metric`, e.g. liquidity/size proxy `ts.sma(kline.quote,30)`, and demeans/z-scores/ranks `x` within each bucket).
- Fundamentals (no binding needed; aligned point in time at the decision grid time, only reports published no later than that time are visible; usable on the decision timeframe only, not inside `mtf.asof`; a binding alias must not be `fin` or a fundamentals table name; the formula must still reference at least one data stream field): `fin_income.net_income` (tables `fin_income`/`fin_balance`/`fin_cashflow`/`fin_valuation`), `fin_income.ttm.revenue` (views `report` (default)/`annual`/`quarter`/`ttm`, valuation table `daily`; the balance sheet has no `ttm`), meta fields `.period_end`/`.pub_ms`/`.age_ms`, `fin.prev(x)` (previous report), `fin.yoy(x)` (same period last year), `fin.growth(x)`/`fin.yoy_growth(x)` (`(current-base)/abs(base)`), `fin.asof(x, "120d")` (staleness limit, units `ms s m h d w` or a millisecond number; every `fin.*` function accepts it as the optional last argument), `fin.field("fin_income.ttm", "any key")`. Before the first report / no base period is `missing`, an undisclosed item is `null`, a zero base is `non-finite`, beyond the staleness limit is `stale`.
- Membership and sampling: `member("index:000300.SH")` (canonical group id `<kind>:<id>` only), `in_index("000300.SH")`, `has_flag("risk_warning")` (the bare code or the canonical id of that kind; another prefix, an empty string or a non-literal argument is a compile error) output 1/0; at replay start a group the plan reads that the membership store does not hold fails with `group not found in the membership store`. `group.demean/zscore/rank/pct_rank(x, sector("SW2021"))` works within the point-in-time industry of that classification scheme (`group.rank/pct_rank(x, sector)` uses the built-in sectors). `stale(alias)`: 1 when the asof binding has no new bar in the current decision interval; `fresh(x, alias)`: marks `x` invalid (`stale`) in that case. Storage replay attaches fundamentals and memberships from the same storage automatically; embedded Go sets `runner.Config.Fin`/`FinLoader` and `Membership`.

- Go equivalents: `ts.x`/`cs.x` -> `fcore.X` (MACD/BBands return three nodes; `group.ols/wls` -> `MultiResidual/WeightedResidual`; `group.demean/zscore` -> `...ByField`), see section 6.
- Arbitrary acyclic multi-stage `TS <-> CS/GROUP` pipelines are supported (`fcore.Compile` partitions execution into alternating `StageTS`/`StageCS` topological barriers): scalar time-series windows, technical indicators, and pointwise operators can directly consume cross-sectional or group/regression outputs, e.g. idiosyncratic volatility `cs.zscore(ts.std(group.residual(ts.return(kline.close,1), kline.open), 20, 0))`, residual momentum `ts.sum(group.demean(ts.return(kline.close,1), "info", "sector"), 20)`, turnover-smoothed rank `ts.sma(cs.pct_rank(kline.volume), 5)`, and dual-rank rolling correlation `ts.corr(cs.pct_rank(kline.close), cs.pct_rank(kline.volume), 10)`; warmup length accumulates across stage boundaries (`upstream warmup + downstream window warmup`), and `ts.lag(x,0)` returns the input as is.
- Lower bounds such as `max(x,1e-8)` only apply to valid values, they do not fill NULL/missing fields/insufficient warmup.
- Cross-sectional/regression statistics are fitted on the frozen `Universe.Reference`; outputs are only meaningful for `Investable` valid assets.
- Warmup example: `ts.macd_hist(..,12,26,9)`=33; missing input tuples extend warmup but do not advance state.

## 3. Pipeline, Inputs, and Snapshots

- Archive: `banbot data archive --input records.jsonl --out chunk.gob [--schema fields.yml] [--max-records N]`, outputs `{"archive":path,"digest":content hash}`. Each JSON line is a `fstore.VersionRecord` (unknown fields forbidden, keys case-sensitive):
  `{"Series":{"Source":"kline","Sid":1,"TimeMS":0,"EndMS":3600000,"TimeFrame":"1h","Closed":true,"Values":{"close":100.5}},"EventTime":3600000,"Revision":1,"AvailableAt":3600000,"IngestedAt":3600000,"SourceVersion":"v1"}`
  `Series` is a DataSeries (`Source Sid TimeMS EndMS TimeFrame Closed IsWarmUp Values`). If `--out` already exists: identical hash succeeds idempotently, different reports `immutable archive content conflict`.
- Tick stream convention: `Source:"tick"`, `TimeFrame:"event"`, `Values:{price}` (`TimeMS=EventTime`, usually close +1ms so fills occur after the decision); funding stream `Source:"funding"`, `TimeFrame:"event"`, `Values:{rate}`.
- `--schema` YAML is `{source: {field: type}}`, types `int int8 int16 int32 int64 uint uint8 uint16 uint32 uint64 float float32 float64 string bool json`. Large integers need an explicit type (untyped integers beyond float64 exact range are rejected), type conflicts on the same field error; missing keys/NULL/strings/custom fields are preserved in `Values`.
- Archive identity derivation: SID set, schema digest, source versions, static `Universe` (`archive-static`); `visibility_policy` defaults to `available-at`; `adjustment_version` defaults to `raw`; `SourceVersion` of the same source must be consistent within the archive.
- Storage replay: `pit_policy: static-approximation` must be declared explicitly; the symbol pool takes strategy-level `pairs` (default configured pairs), all five pools are identical and static, version `storage-static:<hash>`; K-line schema change errors; requires exchange/database.
- Snapshot requirement: every symbol in Reference and Investable must have visible closed records for all planned inputs at the current decision grid. In Weights backtests an Investable symbol without data (before listing, after delisting, data gap) is dropped by the point-in-time (PIT) universe and decisions go on with the reduced universe (every pool including Reference loses it; a held position is closed at its last valid price; `lifecycle-v1` is treated the same, the policy state is scrubbed too, and the symbol re-enters as a new one when data returns); drops are counted in `UniverseDrops`/`DelistExits`/`DroppedBySID`, not in `Incomplete`. Missing data of a Reference-only symbol (not Investable), fewer than `pit_min_universe_ratio x survivors at the last accepted decision` symbols remaining in one round (rolling denominator, default 0.5; gradual delistings are always accepted, a mass loss within one round is refused; when the gate passes but fewer than 2 symbols survive the dropped positions are closed and the period is paused, counted in `PausedPeriods`), `pit_min_universe_ratio < 0`, or Events/Trade mode skip the whole round and are counted in `IncompleteStreams` (SID, Source, TimeFrame, Missing, Invalid, FirstGridTime, LastGridTime).
- `Universe` five pools: `Investable` candidates; `Reference` statistics pool; `Tradable` tradable pool (required for both scoring and selection); `Evaluation` research pool; `Tracked` still monitored after exit.
- Snapshots must not mix different revisions (conflicts need explicit reconciliation); late funding is rejected rather than counted into subsequent positions.

## 4. Portfolio Construction, Constraints, and Holding Lifecycle

### 4.1 Default top/bottom-K (`top-bottom-k-v1`) and basic `portfolio` fields

- Input score column defaults to `score` (the combined output). If valid scores in `Investable ∩ Tradable` are `<2K` -> returns nil target + diagnostic `insufficient-scores`; all scores equal -> `constant-scores`; the runner skips replacement and keeps the old portfolio in both cases. Callers invoking the Go function directly must check for non-nil.
- The top K go long at `long_notional/K` each, the bottom K go short at `-short_notional/K` each, the two sides do not overlap, ties broken by SID. `short_notional: 0` makes short weights 0 (still requires >=2K valid scores); for long-only use `selection.long_k` or a custom builder.

| `portfolio` key | Description (default) |
| --- | --- |
| `builder` | PortfolioBuilder name (`top-bottom-k-v1`; unregistered errors) |
| `k` | Positive integer, defaults to `params.k`, then 10 (`portfolio.k` wins); under lifecycle may be replaced by `selection` |
| `long_notional` / `short_notional` | Fraction of strategy NAV, non-negative (0.5 / 0.5); dynamically scaled per round when `exposure_scale` / `long_scale` / `short_scale` is present |
| `long_min_score` / `short_max_score` | Optional absolute score gates (`*float64`, distinguishing omitted from explicit `0`): long requires `score >= long_min_score`, short requires `score <= short_max_score` (e.g. `long_min_score: 0` for Dual Momentum) |
| `unfilled_slot_policy` / `asset_cap` | When `m < K` candidates pass the gate: `cash` (default; each gets `notional/K`, unfilled slots stay in cash, `m==0` emits an empty target to exit to cash) or `rescale` (concentrates budget across `m` candidates, capped by `asset_cap`) |
| `drift_threshold` | No-trade weight drift band `[0,1)` (default `0` disabled; also configurable at `rebalance.drift_threshold` or `allocation.drift_threshold`): when current mark-to-market weight `w_cur` and target weight `w_target` are non-zero with the same sign and `|w_target - w_cur| < drift_threshold`, exact held units are preserved (zero order, zero turnover, zero fee); full exits (`w_target==0`), sign reversals, and fresh entries always execute |
| `mode` | `full` (default; assets omitted from this strategy's old target are zeroed) or `patch` (omitted ones are kept, only explicit 0 closes) |
| `policy` | Empty by default (plain top/bottom-K path); automatically promoted to `lifecycle-v1` when any of `rebalance/selection/holding/transition/allocation` is configured without `policy_params`; custom `name-vN` (`policy_params` requires explicit `policy`) |
| `policy_params` | Valid JSON for the custom policy (bounded) |

`TargetPortfolio` is ideal weights; `PortfolioTarget` can mix NAV weights and absolute quantities (`AbsoluteQuantity`, standard asset quantity not contract count, signed decimal string).

### 4.2 `lifecycle-v1`

Example (compute hourly, rebalance every two hours; after 16 hours since first fill, only dropped-out assets enter an eight-step linear exit):

`portfolio: {long_notional: 1, short_notional: 0, policy: lifecycle-v1, selection: {long_k: 3}, rebalance: {every_bars: 2}, holding: {min_bars: 16}, transition: {mode: linear-exit, exit_steps: 8, basis: quantity}, allocation: {method: equal, reserve_ratio: 0.02}}`

Fixed-lifetime cohorts (replace `transition`, drop `holding.min_bars`): `transition: {mode: cohort, period_bars: 16, startup: gradual, sizing: entry-nav}`. gradual builds a 1/8-budget cohort each round; seed-all uses the current ranking to build eight cohorts with different expiry windows at once. Cohorts of the same coin first aggregate into a net target; expiry and new-build internal transfers count as confirmed contribution, with no fabricated fills or fees; if a planned 8 units only fills 4, after the first cohort expires 3.5 remain, with no top-up to the old cohort.

**selection**: `long_k`/`short_k` are the selection counts for the round (not holding caps; default `long_k=k` (long_notional>0), `short_k=k` (short_notional>0)); or `long_quantile`/`short_quantile` in [0,1] (mutually exclusive with the corresponding K); `long_min_score`/`short_max_score` (`*float64`, long requires `score >= *long_min_score`, short requires `score <= *short_max_score`; holdings failing the gate are not retained by `retain_rank`); `unfilled_slot_policy`: `cash` (default, allocates `notional/K` per passing candidate and keeps unfilled slots in cash, emitting an empty target when `0` pass) | `rescale` (concentrates budget across passing candidates, subject to `allocation.asset_cap`); `retain_rank` (>=0, holding rank buffer); `dropout` (>=0, replacement count in ordinary rounds); `group_quota` (map, values >=0, groups supplied by the caller); `missing_scores`: `skip` (default) | `shrink` | `cash`. Requires `long_notional+short_notional>0`.

**rebalance**: `every_bars` (positive integer, default 1), `phase` (<every_bars, in bars), `anchor` (absolute ms anchor, default 0), `duration` (e.g. `4h`), `calendar` (`daily|weekly|monthly`, requires `calendar_version`, anchor/phase forbidden, `timezone` default UTC; rounds change by timezone date/ISO week/month), `drift_threshold` (`[0,1)` no-trade weight drift band). Pick one of the three schedules. Round number = `floor((grid-anchor-phase*bar)/interval)`, rebalance only when it increases, the first decision always triggers; non-rebalance bars let held quantities drift naturally with zero rebalance churn; holiday/score-change triggers need a Go callback.

**holding**: `min_bars`/`max_bars` or `min_duration`/`max_duration` (Go duration, positive; bars and duration not mixed; `min<=max`), `stop_loss_pct` (`[0,1)`, closes a held position immediately when adverse move from entry price reaches the threshold), `trailing_stop_pct` (`[0,1)`, closes a held position immediately when adverse pullback from post-entry favorable `high`/`low`/`close` peak/trough reaches the threshold, excluding entry-decision bar extremes to prevent same-bar lookahead).
- `min_bars`: ordinary exit (exit only on dropout) is allowed only once the age since first fill reaches this. `max_bars`/`max_duration`, `stop_loss_pct`, and `trailing_stop_pct`: evaluated on every decision step (including off-schedule bars when `every_bars > 1`), immediately producing a zero target (emitted as `Patch` on non-rebalance bars so unaffected holdings incur zero rebalance churn), bypassing the rebalance gate and the ordinary exit curve.
- `by_asset`: overrides by `snapshot.sid_map` symbol (including `stop_loss_pct`/`trailing_stop_pct`), distinguishing "omitted" from "explicit 0"; priority: explicit by_asset -> visible resolver rule -> default.
- `cooldown_bars` (>=0, freezes re-entry into a stopped/forced-exit asset for `N` subsequent decision bars), `adopt` (`adopt`|`reject`, default reject): for existing positions without age evidence the default is to refuse to guess; `adopt` counts age from takeover.

**transition** (`mode`: `direct` (default) | `linear-exit` | `cohort` | `geometric` | `target-step`):

| mode | Fields/behavior |
| --- | --- |
| `direct` | Converge directly to the target at rebalance |
| `linear-exit` | After dropout, go to zero in N steps from the original base; `exit_steps>0`, `basis: quantity|weight` required, `on_reselect` defaults to `restore`. quantity anchors to the confirmed quantity at exit start, rounds toward zero, no top-up on price rise; weight multiplies the latest frozen NAV each round, may top up; the Nth step target is explicit zero |
| `geometric` | Each step exits by a remaining ratio: `ratio∈(0,1)`, `final_threshold∈(0,1)`, `basis` required as above, `on_reselect` optional |
| `cohort` | Fixed-lifetime cohorts: `period_bars` must be a positive integer multiple of `every_bars` (must use `every_bars` scheduling); `startup: gradual|seed-all` (default gradual); `sizing: entry-nav|current-nav` (default entry-nav); `entry_window_bars` (default = every_bars); `holding.min_bars<=period_bars`, `min_duration` cannot be used |
| `target-step` | Each step moves `alpha∈(0,1]` toward the new target, new assets interpolate from zero; progressive exit with alpha<1 may keep a tail position for a long time |

- `on_reselect`: `restore` (restore the ideal share) | `resume` (keep the current smaller share) | `finish` (continue the original exit) | `new-cohort`; only writable for linear-exit/geometric. `by_asset`: per-asset overrides of `exit_steps` (linear-exit) or `ratio` (geometric, [0,1)), not allowed in other modes.
- Fields not matching the mode (e.g. `alpha` with linear-exit, `basis` with direct/cohort/target-step) fail preflight.

**allocation**: `method`: `equal` (default) | `score` | `fixed-notional` (`fixed_notional>0`, writable only here) | `inverse-volatility` | `vol-target` (`vol_target>0`, writable only here) | `erc` (alias `risk-parity`, Equal Risk Contribution) | `hrp` (Hierarchical Risk Parity) | `min-variance` (simplex minimum-variance per side) | `mean-variance` (Markowitz optimization using standardized side scores as expected excess returns and shrunk covariance, `risk_aversion` default `1.0`, writable only here). Risk/covariance fields: `volatility_column` (default `volatility`), `beta_column` (default `beta`), `risk_window` (rolling return window, integer `[2,10000]`, default `20`), `shrinkage` (off-diagonal shrinkage in `[0,1]`, default `0` with automatic `0.05` PD conditioning when rank-deficient). Common: `reserve_ratio∈[0,1)`, `asset_cap`, `group_caps` (groups need injection via `Config.PolicyContext`), `turnover_limit` (limits rebalance amount, not holding count, forced risk exits bypass it), `net_cap`, `beta_cap` (both >=0).
- Automatic risk column binding & zero-code fallback: reserved outputs `volatility` / `beta` (or `volatility_column` / `beta_column`) are excluded from default `Combine.Columns` and automatically bound to `PortfolioContext.Volatility` / `Beta` (`Config.PolicyContext` may override); when omitted, `runner` automatically computes strictly PIT rolling return volatility, market beta, and aligned return matrices over `risk_window` decision grids, gracefully falling back to `inverse-volatility` or `equal` while covariance samples warm up.

### 4.3 Lifecycle semantics highlights

- The number of holdings can exceed K (minimum holding period/progressive exit retains dropped-out old positions); there is no `max_long_positions`.
- Missing scores do not advance ordinary exit steps, but max-age and cohort-expiry are still checked. Reversal by default waits for the original direction to actually reach zero (unknown in-flight does not count as released); re-entry builds a new lifecycle; adding to a position does not reset first-fill age.
- First-fill evidence comes from `FillEvents`; `RebalanceDue/ForceExit/HoldingRules/TransitionRules` can be injected via `Config.PolicyContext`.
- Position evidence: Weights uses Book, Events uses the shared paper account, live uses the real account; pure CLI `research` has no position evidence, enabling a stateful policy fails.
- The policy reads only the frozen context and the accepted JSON state (<=1 MiB, <=4096 active assets), returns target/next state/diagnostics, and does not place orders directly; state advances only after the account atomically accepts; accepted-but-failed-to-send does not roll back and does not regenerate the plan.

### 4.4 Go portfolio extensions

```go
type PortfolioBuilder func(fcore.Frame, fcore.Universe, fportfolio.PortfolioSpec, research.PortfolioDefinition) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error)
func RegisterPortfolioBuilder(name string, builder PortfolioBuilder) error          // name unique, must not be top-bottom-k-v1
func RegisterPortfolioBuilderIdentity(name, hash string) error                    // builder must be registered first
type PortfolioFactory func(Config) (PortfolioBuilder, error)
type PortfolioValidator func(Config) error
func RegisterPortfolioFactory(name string, factory PortfolioFactory, validators ...PortfolioValidator) error // name contains "-v", at most one validator
func RegisterPortfolioPolicy(name string, factory fportfolio.PortfolioPolicyFactory) error   // name contains "-v"; only lifecycle-v1 built in
type PortfolioPolicy interface { Propose(fportfolio.PortfolioContext, json.RawMessage) (fportfolio.PortfolioProposal, error) }
type PortfolioPolicyFactory func(fportfolio.PortfolioPolicyConfig) (PortfolioPolicy, error)
func RegisterModelPortfolioBuilder(name string, config ModelBuilderConfig) error  // ModelBuilderConfig{ManifestID, Artifacts []research.ModelArtifact}
func RegisterRiskPortfolioBuilder(name string, config RiskBuilderConfig) error
```

**Script PortfolioBuilder (slot `portfolio`)**: `runner.RegisterScriptPortfolio(ref ScriptRef, opts ScriptHookOptions) (name, audit, err)` registers a compiled script (build `ref` with `hosts.RunnerScriptRef(prog)` from `script/hosts`; entry `build(ctx)` returning `{weights:{symbol:number}}`) as `js-<name>-v<identity12>`; put the returned name in YAML `portfolio.builder` (no new YAML keys). `identity12` is the first 12 hex chars of sha256 over the script content hash plus `Params/MaxGross/MaxWeight`, so any script or option change yields a new name and older positions/archives keep restoring under the old name (the old version must be registered before the run). Pure: no capabilities (no notify/trade/kv/net/data), clock = decision time, seed derived from identity + decision time. `ctx`: `decisionTime/gridTime/executableAt/expireAt/mode/nav/currency`, `universe{investable,tradable,reference,evaluation,tracked}` (sorted symbols), `columns`, `values[column][symbol]` (a number only when `valid`, else `null`), `validity[column][symbol]` (`valid/missing/null/not-numeric/non-finite/warmup/stale`), `params` (`opts.Params` merged with YAML `params`). Output is rejected on unknown fields/symbols, symbols outside investable and tradable, non-finite numbers, `|w|>MaxWeight` or `sum|w|>MaxGross` (default 1); any script error fails that decision (no fallback weights). `audit.Snapshot()` returns call/failure counters and the last 64 events. Script scalar factors (use `expressions`) and script exits are not supported; there is no script `PortfolioPolicy` yet.

- Types: `Frame{GridTime, SnapshotID, PlanHash, DecisionTime, Values map[column name]map[SID]Numeric}` (includes output columns and the combined column `score`); `Universe{Version, Investable, Reference, Tradable, Evaluation, Tracked []int32, Static}`; `Numeric{Value, Validity}` (`valid missing null not-numeric non-finite warmup stale`); `Diagnostic{Code, Detail}`; `PortfolioSpec` includes StrategyID/AccountID/DecisionTime/ExecutableAt/ExpireAt/Budget{Version,Currency,NAV}/Mode etc.
- `PortfolioContext` includes Frame, Universe, Ideal, Spec, ScoreName, Positions (`map[SID]PositionEvidence{Quantity,PendingQuantity,FirstFillTime,FillEvents..}`), Marks, Groups, Volatility, Beta, AssetNames, ForceExit, Previous, HoldingRules, TransitionRules, RebalanceDue, CapitalLimit, etc.; `PortfolioProposal{Target, NextState, Reasons, AcceptanceID, ReconcileSIDs, PlanSequence, DecisionTime, ExpireAt}`.
- `TargetPortfolio`: `NewTargetPortfolio(spec, targets)`, `Spec/ID/Targets/EffectiveTargets(prev)/Notional(sid)`. `PortfolioTarget`: `NewPortfolioTarget(spec, map[SID]Allocation)`; `Allocation{Basis: nav-fraction|absolute-quantity, Value string}`; `Allocations()`, `AsWeightPortfolio()` (errors on quantity targets), `PortfolioTargetFromWeights`, `EffectiveAllocations(prev)`.
- Lifecycle: `fportfolio.SelectPortfolio(frame, universe, spec, cfg)`, `SelectPortfolioScore(..., scoreName, groups)`, `AllocateSelected(selected, cfg, nav, scores, vol)`, `AllocateSelectedContext(selected, cfg, ctx, scores)`, `risk.EqualRiskContribution(cov)`（`pkg/stats/risk`）, `NewLifecyclePolicy`.
- Registered names must carry a version (e.g. `rotation-v1`); when parameters/implementation change, bump the version or change the identity hash.

## 5. Go Registration Entry Points and Interfaces

Package-level `runner.Register*` (`RegisterFactor/Definition/PortfolioBuilder/PortfolioFactory/PortfolioPolicy/ModelPortfolioBuilder/RiskPortfolioBuilder/ScriptPortfolio`) all write to the process-level registry `runner.Default()` (a `*runner.Registry` with same-named methods); `runner.NewDefaultRegistry()` creates an isolated registry selected through `Config.Registry`, where `nil` means `Default()`. `RegisterPairs`, `RegisterRollingPairs`, `RegisterBaskets` and `RegisterResidualStatArb` for statistical arbitrage live in `factor/strategies/statarb` and take a `*runner.Registry` as the first argument (see the statistical-arbitrage document). Models in `ModelBuilderConfig.Artifacts` are resolved by `Registry.Models` (a `*research.Models`).

### 5.1 `runner.RegisterFactor`

```go
type FactorContext struct { TimeFrame string; Params *Params }
func (f FactorContext) Open() / High() / Low() / Close() / Volume() / Quote() / BuyVolume() *fcore.Node
func (f FactorContext) Field(name string) *fcore.Node               // fcore.Field("kline", name, TimeFrame)
func (f FactorContext) SourceField(source, name string) *fcore.Node // non-kline source (e.g. "funding_rate"/"rate", "open_interest"/"oi_value", "premium_kline"/"close"; auto causal AsOf alignment across cadences)
func (f FactorContext) RefField(symbol, name string) *fcore.Node
func (f FactorContext) RefSourceField(symbol, source, name string) *fcore.Node
func (f FactorContext) SubTF(sourceTF string, build func(FactorContext) *fcore.Node, maxAge ...int64) *fcore.Node
func (f FactorContext) SectorCode() *fcore.Node                     // fcore.SectorCode(TimeFrame)
type FactorSpec struct { Outputs map[string]*fcore.Node; Combine research.ComboSpec }
func RegisterFactor(name string, build func(FactorContext) (FactorSpec, error)) error
```
- `Outputs` must be non-empty; defaults to `equal` + all outputs except reserved columns (`exposure_scale`/`long_scale`/`short_scale`/`volatility`/`beta` and `allocation.volatility_column`/`beta_column`), can be specified via `Combine` (YAML `combo` overrides).
- **Reserved auxiliary output columns**: `Outputs` (or YAML `expressions.outputs`) may return exposure scaling columns `"exposure_scale"` (scales both sides), `"long_scale"` (scales `LongNotional`), `"short_scale"` (scales `ShortNotional`), as well as risk columns `"volatility"` (drives `inverse-volatility`/`vol-target`) and `"beta"` (drives `beta_cap`). They are excluded from default `Combine.Columns`; exposure columns clamp the valid cross-sectional mean to `[0, 1]` (`1.0` if all invalid) to scale the round's side budgets, while plain `"score"`-only strategies can also set `portfolio: {allocation: {method: hrp}}` (or `erc`/`min-variance`/`mean-variance`/`inverse-volatility`) in YAML with automatic PIT rolling covariance and volatility estimation.

### 5.2 `runner.RegisterDefinition`

```go
type DefinitionBuilder func(runner.Config) (*fcore.Plan, research.ComboSpec, error)
func RegisterDefinition(name string, builder DefinitionBuilder) error   
func CompileDefinition(c runner.Config) (*fcore.Plan, research.ComboSpec, error)
func DefinitionCatalog() (builders, portfolios []string)
```
- Built-in `momentum-vol` (5.5); `definition` defaults to `run_policy.name`; `expressions`/`Plan`/`definition` are mutually exclusive (passing `Plan` requires explicit `Combo`).

### 5.3 `runner.Config`

```go
type Config struct {
    Mode Mode
    InputConfig    // Chunks, Snapshot, Prices PriceStream, FundingSource, OptionExpirySource, TerminalSettlementSource, SourceEventDecisions, RollingUniverse, Fin/FinLoader, Membership
    DecisionConfig // Definition, Expressions *expr.Spec, Plan *fcore.Plan, PortfolioBuilder (overrides YAML when non-nil), PolicyContext,
                   // Factor research.MomentumVolConfig (Source, Field, TimeFrame, Window, DDOF, WinsorTail, Standardize), Combo research.ComboSpec (outer override),
                   // DecisionInterval, DecisionDelayMS, LatencyMS, ExpiryMS, LabelWaitMS, PITMinUniverseRatio, PITDelistPenaltyBps
    AccountConfig  // Execution faccount.ExecutionConfig, StrategyID, AccountID, InitialNAV, AccountInitialNAV, SpotSIDs
    OutputConfig   // Manifest research.ManifestSpec (Parameters, Labels, Portfolio, Costs, Currency), MaxRecords, MaxPending, Panel, ResearchQuantiles, ResearchLags, ResearchGroup
    Registry *Registry // nil means runner.Default()
}
func (c Config) Params() *Params   // reads Manifest.Parameters (private copy)
```
- `Params`: `Float/Int/Bool(name, def)` (Int errors on fractions, Bool takes 0/1), `Err()` (first error), `Unused()` (unread params, to check typos; `window`, `k` not counted).

### 5.4 Research and label interfaces (`factor/research`)

```go
type LabelSpec struct{ /* same as 1.5 labels; Kind: executable-return|close-to-close */ }
func ReturnLabel(spec LabelSpec, sid int32, decision, begin, end, available int64, beginPrice, endPrice fcore.Numeric) (Label, error)
type ComboSpec struct{ /* fields same as 1.4, Method is ComboMethod */ }
func Combine(frame fcore.Frame, universe fcore.Universe, spec ComboSpec, history *ICHistory) (map[int32]fcore.Numeric, []fportfolio.Diagnostic, error)
func NewICHistory(window int, label string, columns []string) (*ICHistory, error)
func Evaluate(frame fcore.Frame, universe fcore.Universe, labels []Label, spec EvaluationSpec) (Report, error)
type ManifestSpec struct{ /* fields same as 1.9 manifest keys */ }
func BuildManifest(spec ManifestSpec) (*Manifest, error)
type PortfolioDefinition struct{ /* fields same as 4.1 portfolio keys; Rebalance/Selection/Holding/Transition/Allocation are *fportfolio.XxxConfig */ }
```
- `Report`: per-column Coverage, missing-reason counts, per-label IC/RankIC/quintile returns/monotonicity, turnover, rank autocorrelation, risk exposures; cross-sectional correlation matrix; `Performance` (gross/net return, one-way turnover, cost); `EvaluationSpec`: `AsOf PrimaryLabel CostRate CurrentWeights PreviousWeights PreviousColumns Exposures`.
- Rolling training: `VisibleTrainingRows(rows, window)`, `RollingWindows(start, end, trainMS, testMS, stepMS, embargoMS, minSamples)`; models: `research.DefaultModels()` returns `*Models` (`Register/Fit/Restore/Publish/Load`), `LinearModel`; trials: `OpenTrialLedger(path, max)`, `CompareTrials`, `SelectParameters`, `ResolveParameters`, `ResearchCache`; risk (`pkg/stats/risk`): `risk.EstimateCovariance(returns, CovOptions{Kind, Shrinkage})`, `risk.Optimize(OptimizeSpec)` (over-limit results cannot be used as ordinary targets).
- Others: `HACMean(values, lag)` (Newey-West for overlapping returns), `ColumnMetrics.RankAutocorrelation` (a `Report` field), `SummarizeLifecycles`, `Attribute`, `EstimateCapacityCost`.
- Single-factor analysis: `BuildStrategyAnalysis(strategyID, reports)` groups the `Report`s of one strategy (one per decision and label horizon, written once that horizon matured) by decision time and aggregates them with the same `Accumulator` into a `StrategyAnalysis` (IC/RankIC mean and IR, quintile means, long-short and top-quantile turnover per column and horizon, portfolio gross/net return, column correlation matrix); a decision whose horizon has not matured is excluded from that horizon only and counted in `UnmaturedSections`.

### 5.5 Built-in `momentum-vol`

Price `kline.close`; `Window=24` (`params.window`, integer >=2), `DDOF=1`, `WinsorTail=0.01` (winsorizes only if >0), `Standardize=true` (zscore only if true). Momentum = `zscore(winsorize(ts.return(close,window)))`; volatility = `zscore(winsorize(ts.std(ts.return(close,1),window,ddof)))`; `fixed`: momentum +1, volatility -1. Params `window`, `k`.

### 5.6 Go example

```go
package factors

import (
    fcore "github.com/banbox/banbot/factor/core"
    "github.com/banbox/banbot/factor/runner"
)

func init() {
    if err := runner.RegisterFactor("my-mom-v1", func(c runner.FactorContext) (runner.FactorSpec, error) {
        ret := fcore.Return(c.Close(), c.Params.Int("window", 24))
        return runner.FactorSpec{Outputs: map[string]*fcore.Node{"mom": fcore.ZScore(ret)}}, c.Params.Err()
    }); err != nil {
        panic(err)
    }
}
```
Corresponding YAML (no `expressions`): `run_policy: [{name: my-mom-v1, engine: factor, run_timeframes: [1h], params: {window: 24, k: 10}, archive: data.gob, research: {labels: []}}]`
The entry program must `import _` this package.

## 6. Node API (`factor/core`, package `fcore`)

```go
type Numeric struct { Value float64; Validity Validity }  // Valid, Missing, Null, NotNumeric, NonFinite, Warmup, Stale
func Number(values map[string]any, field string) Numeric
func Field(source, field, timeframe string) *Node // e.g. Field("open_interest", "oi_value", c.TimeFrame) or Field("premium_kline", "close", c.TimeFrame) (built-in premium_kline / index_kline / mark_kline fields: open/high/low/close; open_interest fields: oi/oi_value/top_ls_pos_ratio/top_ls_acc_ratio/global_ls_ratio/taker_ls_vol_ratio)
func AsOfField(source, field, sourceTF, decisionTF string, maxAge int64) *Node // e.g. AsOfField("funding_rate", "rate", "8h", c.TimeFrame, 12*3600*1000), AsOfField("open_interest", "top_ls_pos_ratio", "5m", c.TimeFrame, 2*3600*1000), or AsOfField("mark_kline", "close", "5m", c.TimeFrame, 2*3600*1000)
func RefAssetField(symbol, source, field, timeframe string) *Node
func AsOfRefAssetField(symbol, source, field, sourceTF, decisionTF string, maxAge int64) *Node
func AsOfNode(input *Node, decisionTF string, maxAge int64) *Node
func SubTF(sourceTF, decisionTF string, build func(SubTFContext) *Node, maxAge ...int64) *Node
func Constant(v float64, tf string) *Node
func Add/Sub/Mul/Div/Pow/Min/Max/Gt/Ge/Lt/Le(a, b *Node) *Node
func Neg/Abs/Log/Sqrt/Positive/Sign(x *Node) *Node; Clip(x *Node, lo, hi float64) *Node
func Where(cond, thenNode, elseNode *Node) *Node
func Lag/Return/EMA/SMA/RMA/WMA/DecayLinear/DEMA/TEMA/HMA/KAMA/TRIMA/ER/Hurst/RSI/ROC/MOM/CCI/Highest/Lowest(x *Node, period int) *Node
func KAMABy(x *Node, period, fast, slow int) *Node; ALMA(x *Node, period int, offset, sigma float64) *Node
func Kalman1D(x *Node, processNoise, measNoise float64) *Node; STC(x *Node, fast, slow, cycle int) *Node
func TsSum/TsProduct/TsRank/TsZScore/TsArgMax/TsArgMin/TsSkew/TsKurt/TsSlope/TsRSquare(x *Node, period int) *Node
func TsCorr/TsCov(x, y *Node, period int) *Node; TsBeta(y, x *Node, period int) *Node
func StdDev(x *Node, period, ddof int) *Node
func VWMA(p, v *Node, period int) *Node; OBV(c, v *Node) *Node
func VolumeDelta/CVD(v, buyV *Node) *Node; RollingCVD/TakerBuyRatio(v, buyV *Node, period int) *Node
func TR(h, l, c *Node) *Node; ATR/NATR/Stoch/WillR/ADX/PlusDI/MinusDI/CHOP/VortexPlus/VortexMinus(h, l, c *Node, period int) *Node
func DMI(h, l, c *Node, period int) (plusDI, minusDI, adx *Node); Vortex(h, l, c *Node, period int) (plus, minus *Node)
func AroonUp/AroonDown/AroonOsc/DonchianUpper/DonchianMid/DonchianLower/IchimokuConversion/IchimokuBase/ParkinsonVol(h, l *Node, period int) *Node
func Aroon(h, l *Node, period int) (up, down, osc *Node); Donchian(h, l *Node, period int) (upper, middle, lower *Node)
func KeltnerUpper/KeltnerMid/KeltnerLower/Supertrend/SupertrendDir(h, l, c *Node, period int, mult float64) *Node
func Keltner(h, l, c *Node, period int, mult float64) (upper, middle, lower *Node)
func SAR(h, l *Node, start, inc, max float64) *Node
func ADL(h, l, c, v *Node) *Node; MFI/CMF(h, l, c, v *Node, period int) *Node; ChaikinOsc/ADOSC(h, l, c, v *Node, fast, slow int) *Node
func GarmanKlassVol/YangZhangVol(o, h, l, c *Node, period int) *Node
func MACD(x *Node, fast, slow, signal int) (line, signalLine, hist *Node)
func BBands(x *Node, period int, stdUp, stdDown float64) (upper, middle, lower *Node)
func Rank/PctRank/ZScore/RobustZScore/CsMean/CsSum(x *Node) *Node
func Winsorize(x *Node, tail float64) *Node; MADWinsorize(x *Node, k float64) *Node; Quantile(x *Node, q float64) *Node
func GroupDemeanByField(x, field *Node) *Node; GroupZScoreByField(x, field *Node) *Node
func SectorCode(timeframe string) *Node; SectorDemean(x *Node) *Node; SectorZScore(x *Node) *Node
// data/sector (package sector): func NormalizeBase(symbol string) string; Crypto(symbol string) string; CryptoCode(symbol string) int
func QuantileGroupDemean/QuantileGroupZScore/QuantileGroupRank/QuantileGroupPctRank(x, metric *Node, nBuckets int) *Node
func Residual(y, x *Node) *Node; MultiResidual(y *Node, xs ...*Node) *Node; WeightedResidual(y, w *Node, xs ...*Node) *Node
func Linear(inputs []*Node, weights []float64) *Node
func Custom(version string, inputs []*Node, evaluate func([]Numeric) Numeric) *Node   // purely pointwise, must propagate invalid reasons
func New() *Builder; (*Builder).Add(name string, n *Node) *Builder; (*Builder).Compile() (*Plan, error)
func Compile(outputs map[string]*Node) (*Plan, error)
type StageKind string; type Stage struct { Index int; Kind StageKind; Nodes []string } // StageTS="TS", StageCS="CS"
func (p *Plan) Hash/TimeFrame/Outputs/Inputs/ScopedInputs/ReferenceSymbols/WarmupLength/StateRetention/NodeCount/StageCount/Stages
```
- `GroupDemean`/`GroupZScore` (without ByField) are legacy interfaces with no age limit; new code uses `...ByField`, and the categorical field must be `fcore.Field` or `AsOfField`.
- `Custom` must not keep rolling state in the closure; history-dependent operators require extending the kernel.
- Indicator windows [1,10000]; MACD requires fast<slow; BBands multipliers non-negative. `Session`/`Plan.Batch` are held by the runtime, strategies do not call them directly.

## 7. Commands, Replay, Settlement, Live

### 7.1 Commands

- `banbot validate|explain --spec f.yml`: standalone expression compilation (no data, no accounts).
- `banbot data archive --input records.jsonl --out chunk.gob [--schema s.yml] [--max-records N]`: freeze VersionRecord JSON lines into an archive.
- `banbot research --config cfg.yml`: factor research, outputs panel rows, `decision`, `evaluation` (maturity diagnostics), summary JSON lines; creates no accounts.
- `banbot tool factor-analysis RUN_DIR --json`: `RUN_DIR` is the run directory written by `research --out DIR` or a factor `backtest --out DIR` (`run-manifest.json`, `schema_version` 1, indexes `config.yml resolved.json events.jsonl run.json strategy-N.json`; a directory without a manifest is read as `events.jsonl`); reads the `evaluation` events of the run directory's `events.jsonl` (one per decision and label horizon once matured) and prints `quantiles` and `strategies[]{strategy_id, evaluations, decisions, columns[], portfolio[], correlations, redundancy, factor_returns[]}`; `columns[]` also has `decay` (delay decay: `lag_curves[]{points[], half_life}`, `autocorrelation[]`; the half-life is fitted on the execution delay); `columns[].labels[]` carries `label horizon_ms sections matured_sections unmatured_sections mean_ic mean_rank_ic ic_ir rank_ic_ir mean_long_short long_short_ir quantile_means series[]`, sorted by horizon, which is the IC curve over horizons, plus `ic_stats`/`rank_ic_stats` (HAC significance: `lag`, `std_err`, `t_stat`, `p_value`, `effective_samples`, `adjusted_p`; the test is null with fewer than 10 non-overlapping label windows, and `adjusted_p` covers only this run's columns and labels), `layers` (layered net-value backtest, non-overlapping rebalances, `long_short` with 0.5 notional per side, i.e. half of the sections' long-short) and `groups[]` (per-group IC; the `mean_contribution` values sum to the mean IC); `redundancy` is a report that removes no column; `factor_returns` is the factor return per standard deviation of exposure, its t/p not adjusted for multiple testing; unavailable numbers are null; `issues` lists run problems and `incomplete[]{strategy_id, decisions, incomplete, streams[]{sid source timeframe missing invalid first_grid_ms last_grid_ms found_event_ms want_event_ms}}` the decisions without a complete input snapshot (never evaluated; `found`/`want` = event time of the first unusable row vs the decision time it had to equal; if matured evaluations have no priceable forward return, raise `decision.expiry_ms`). No database, no factor recomputation; with `research: {labels: []}` `strategies` is empty.
- `banbot tool factor-snapshot RUN_DIR [--at TIME] [--column C] [--label L] [--quantiles N] [--strategy ID] --json`: one decision of a finished run (the last at or before `--at`): per-instrument factor value, rank, quantile, target weight, plus that decision's evaluation; needs panel rows (`no_panel` with `research.panel: none`). `column` defaults to `score`, else the only column.
- `banbot tool expr-catalog --json`: catalog of functions, K-line fields and fundamentals fields (see 2.1).
- `banbot backtest [--mode weights|events] --config cfg.yml [--out DIR]`: factor backtest; `--separate` does not support factors; `--mode weights` requires a factor strategy.
- `banbot trade --dry-run --config cfg.yml`: factor/mixed Events historical replay (forces events; pure time-series simulation still uses `env: dry_run`).
- `banbot trade --config cfg.yml [--live-provider NAME]`: live trading.
- `--no-default` skips `config.yml`, `config.local.yml`; `@`/`$` paths need a data directory; archive replay can be fully offline.
- Event JSON lines are written to stdout and `events.jsonl`. If `--out DIR` already exists, `DIR_1`, `DIR_2`... is used; default `<DataDir|BanDataDir|archive dir>/backtest/factor`. Artifacts: `config.yml` (effective config), `resolved.json` (actual values and sources of each field), `events.jsonl`, `strategy-N.json`, `run.json` (`{Version, Status(complete|incomplete), Errors, Results}`; any Unresolved makes it incomplete); Events additionally has `account-<account>/manifest.json`, `chunk-NNNNNN.gob`. `Result` includes Decisions, Executions, Skipped, Incomplete, Unresolved, TargetsAccepted, Fills, Book, Account, Summary, IncompleteStreams, etc.; Weights backtests also carry `Attribution` (long/short leg PnL, turnover, average exposure, fee/slippage/funding/PIT costs, `TopSymbols` with per-instrument net contribution and share; `FinalNAV−InitialNAV = LongPnL+ShortPnL−costs+Residual`, Residual is float rounding only); pairs strategies also carry `Pairs` (per pair Episodes, PnL, Trades, WinRate, InMarketBars, PausedBars, AvgHoldBars, LastBeta, Turnover) and the reconciliation fields `PairsGrossPnL/PairsNAVReturn/PairsResidual` (per-pair PnL is approximated at decision-time prices, before costs; residual ≈ costs + execution approximation). `research.panel: none` skips the per-decision panel rows (event lines, Summary and ledger unchanged; use it for million-row outputs).

### 7.2 Replay semantics

- Fills occur after decision completion, before expiry (exclusive), at an observable price strictly later than the decision and >= `decision+latency_ms`.
- Fees/slippage come from `manifest.costs`. Events paper: all-market fills, directional slippage, fees; no queueing/partial fills/network failures simulated; limit orders fill when a later quote crosses the limit. Weights: retained quantity persists between explicit decisions, fees charged on the actual notional change.
- Terminal settlement `terminal_settlement_source` (Weights/Events) and option expiry `option_expiry_source` (Events only) must be explicit sources different from both the price and funding sources.
  - Terminal settlement record: `Values["terminal_cash_value"]` a non-negative decimal **string**, `TimeFrame:"event"`, `TimeMS==EventTime`, `SourceVersion` non-empty, `AvailableAt>=EventTime`, `IngestedAt>=AvailableAt`, SID is a declared paper instrument; a non-zero target after terminal settlement errors.
  - Option expiry record: SID = the option, `EventTime` = expiry time, `AvailableAt` = publication time, `Values["fixing"]` a decimal string (rejected if above `underlying_stress_max`).
  - Options are available only in Events paper (cash-settled European, no early exercise/physical delivery); Weights reports `cash options require Events paper accounting`, live rejects; risk reserve: long = premium; short put = `strike x units`; short call = `max(stress_max-strike,0) x units`; different contracts do not offset; orders only before expiry.

### 7.3 Cold history (`execution.history`)

Cold-history SQLite archive, Events only: after resolution the path must be absolute and the file must **not exist** (otherwise `file exists`), mutually exclusive with `store`/`sender_lease_dir`, live rejects, each account uses a different path; silently ignored under Weights.

### 7.4 Live (`trade`)

- Live YAML **does no archive/storage derivation**, must be explicit: `prices` (event|1m), `snapshot` (`universe`, `sid_map`, `source_versions`, non-empty `visibility_policy`; `universe.version` non-empty), `instruments` (`id` must equal the `sid_map` name), the four risk limits, `funding_policy` (`explicit-zero` (requires verified absence of funding obligations) | `required-stream` (requires `funding_source`)). `archive/chunks`, `history`, `paper_fill_model`, `source_event_decisions`, options, terminal-settlement stream, and history IC methods are rejected at validation.
- `live_provider` (priority `--live-provider` > `accounts.<name>` > `execution` > default): default/`banexg`/`hub` = **Hub mode**: a separate `banbot hub` process holds credentials, the bot connects via Unix socket (`execution.hub_socket`, default `<datadir>/execution/hub.sock`) and only does public market data and computation; requires `env` `prod`, `test` or `dry_run`; contract markets, linear or inverse, perpetual or dated, settled in `manifest.currency` (spot, options and physically delivered contracts are refused); `dry_run` requires `funding_policy: explicit-zero`; Hub and embedded providers cannot be mixed, embedded does not allow `dry_run`. Other names must be registered by calling `entry.RegisterFactorLiveBinding(name, factory)` (otherwise `unsupported live capability`); the factory provides Banexg transport, symbol metadata, publish/revision mapping and a funding validator, and `store`/`sender_lease_dir` must be absolute paths.
- Built-in banexg embedded binding (non-Hub path): `env: prod` or `test`; contracts only, as above (valuation, settlement currency, step/tick/contract size/money scale must match exchange metadata, `min_steps`/`min_notional` not lower than the exchange); one-way net positions (default `accounts.<name>.position_mode: oneway`; a hedge-mode account is refused at start under it, `hedge`/`auto` trade two-sided positions, Binance live only); with perpetuals `funding_policy` must be `required-stream` and the exchange must have authoritative funding cash capability (dated contracts only: no funding needed). Missing capabilities fail directly, no degradation, no fallback to paper.
- Existing positions must first have ledger attribution and startup reconciliation; `InitialNAV` does not deposit into the real account; account/strategy/currency identity is validated against the committed checkpoint.

## 8. Research Notes and Statistical Tools

- Do not back-infer historical performance from full-sample optimal parameters.
- Annualizing the composed daily returns of several runs: `MeasuresByReturns(returns, annualDays)` of `opt/metrics` (returns `ReturnMeasures`: Sharpe, Sortino and the annualised return `AnnualReturn` on the same convention; `annualDays` is that of the composite's own calendars, 365 for 24x7 markets, about 242 for A-shares; risk-free rate 0).
- Research numerical tools (`factor/stat`, `lab/afml`, `lab/chan`, `pkg/stats/risk`; `lab/*` is research-only and not importable by production packages):
  - Labels (`lab/afml`; `EventUniqueness` and `SequentialBootstrap` are in `factor/stat`): `TripleBarrierLabel`, `CalendarBarrierLabels`, `EventUniqueness`, `SequentialBootstrap`, `FractionalDifference`, `SelectStationaryFFD`.
  - Cross-validation (`lab/afml`; `TrainRandomForest` is in `factor/stat`): `PurgedKFold(spans, folds, embargoBars)`, `CombinatorialPurgedCV`, `RunCPCVResearch`; models: `TrainRandomForest`, `TrainSequentialBaggedClassifier`, `PurgedParameterSearch`, `RefitPurgedSearch`, `PurgedFeatureImportance` (fitting must be done inside the training fold).
  - Dimensionality reduction/combination/tests: `stat.FitPCA`, `stat.FactorNeutralWeights`, `chanlab.FitFactorAnalysis` (`lab/chan`), `risk.HierarchicalRiskParity`, `risk.LongOnlyMinVariance` (`pkg/stats/risk`), `afml.PCARiskWeights`, `afml.ProbabilisticSharpe`, `afml.DeflatedSharpe`, `afml.CombinatorialSymmetricCV`.
- Iterative fitting and portfolio experiments must explicitly set iteration/work/trial limits.

## 9. Complete Example

Momentum + low-volatility expressions, Weights backtest, archive input (`banbot backtest --no-default --mode weights --config s.yml --out res`):

```yaml
base_currency: USDT
wallet_amounts: {USDT: 10000}
execution: {mode: weights, funding_policy: explicit-zero}
run_policy:
  - name: MultiFactor
    id: multi_v1
    engine: factor
    run_timeframes: [1h]
    params: {k: 3}
    archive: chunk.gob
    prices: {source: tick, timeframe: event, field: price}
    portfolio: {long_notional: 0.5, short_notional: 0.5, mode: full}
    research: {labels: []}
    expressions:
      schema_version: 1
      timeframe: 1h
      bindings:
        kline: {source: kline, timeframe: 1h}
      params: {window: 24}
      lets:
        price: 'positive(kline.close)'
        ret1: 'ts.return(factor.price, 1)'
      outputs:
        momentum: 'cs.zscore(ts.return(factor.price, param.window))'
        low_vol: 'cs.zscore(-ts.std(factor.ret1, param.window, 0))'
      combine:
        method: fixed
        weights: {momentum: 0.7, low_vol: 0.3}
```

- Storage replay: remove `archive`, add `markets: {crypto: {venue: binance, type: linear, kind: perp, quote: USDT}}`, `pairs`, `timerange: 20240101-20240601`, `data: {pit_policy: static-approximation}`.
- Research: remove `research: {labels: []}`; lifecycle/cohorts: replace `portfolio` with the 4.2 example.

## 10. Capability Boundaries

Cash-settled European options and `execution.history` cold SQLite archives apply to Events paper replay only; embedded live transport and custom `live_provider` constraints are detailed in §7.4.
