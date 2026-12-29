---
title: "BanBot Backtesting Guide"
---

Backtesting is the process of simulating a trading strategy on historical data. It is an important step for strategy optimization and evaluation. The BanBot backtesting engine has the following features:

- Event-driven historical replay; strategy logic, data visibility, and universe selection still need checks for lookahead.
- Supports time-series strategies of any complexity, without modification for live trading.
- High-performance indicator library `banta` for faster backtesting speed.
- Flexible combination of different trading pairs, strategies, and timeframes.

## Quick Start

### Backtesting from the WebUI
BanBot provides a WebUI for backtesting research. You can write strategies, configure parameters, and run backtests directly in the WebUI.

Just compile your Go project into an executable file and start it to run the WebUI:
```bash
go build -o bot
./bot web --datadir /path/to/data
```

The sidebar leads from [Strategy] through [Backtest] to the data pages and deployment.

You can first write a strategy in [Strategy]. If you want your new or modified strategy to take effect, you need to click the [Compile] button (refresh icon) in the upper right corner. When a build fails, a message shows the first lines of the compiler output (file and line); the full output is in the Task center.

Then, configure the parameters and run the backtest in [Backtest]. Set the period (`time_start`, `time_end`), symbols (`pairs`), strategy and timeframes (`run_policy`), starting capital (`wallet_amounts`) and amount per order (`stake_amount`). Missing candles are downloaded when the run starts, where the data venue publishes public candles (unless `bt_no_kline_download` is on).

After the backtest is finished, you can go to the backtest report page to view the detailed backtest report.

Each backtest submitted in the WebUI runs in its own child process by default: a crashing strategy fails only that task and the WebUI keeps serving, and cancelling a task ends its process. When the exchange cannot be reached, the backtest runs offline on the instrument information already in the database and on the local K-lines; it downloads nothing, and `out.log` in the task directory records a warning. To run backtests inside the WebUI process instead (about 0.25 s faster per task, but a panic in a goroutine started by a strategy takes the whole WebUI down), set the environment variable `BANBOT_BACKTEST_EXECUTOR=inprocess` before starting it.

#### Drill into a report

- The list shows the backtest range in UTC, as written in the configuration; times elsewhere use the display timezone. A completed run that filled no orders is marked **No orders**. A run that processed no candles has no result: the report says so and hides the figures.
- The headline return, risk, win-rate and fee figures have a short explanation behind their info icon. Profit is net of fees over the whole run; annualised return, Sharpe and Sortino are annualised, and an annualised figure from less than a year is labelled as an extrapolation.
- Select a time window on the asset curve or enter start and end times. Run Logs, Orders, and Order Analysis use the same window. Logs match replay timestamps recognized in the message body. Clear the selection to see the full log.
- Export metrics and group metrics from Overview, or export matching orders and cumulative fills from Orders. Each offers CSV and JSON. With `bt_record_signals` enabled, Order Analysis also exports recorded simulated fill events.
- In Order Analysis, open **Additional time-series fields** to query local K-line columns or a registered custom source. Numeric values can be plotted, and the value table preserves NULL and field types.
- Asset Curve and Compare show monthly returns, rolling 30-day Sharpe, and daily return distribution. Compare can use a local buy-and-hold benchmark to calculate excess return, tracking error, and information ratio over common UTC closes. Reports that lack daily equity or recorded fills display an availability message.
- Reports group by each instrument's own trading day (A-share daily figures use the trading day rather than the UTC day; a fill at the close belongs to that day) and express amounts in the account base currency (`base_currency`). When a currency has no FX rate its orders are not counted as 0: they are excluded and flagged as `fxUnavailable` (the metrics table shows `FX Unavailable`). The Sharpe/Sortino annualisation factor comes from the market calendar: 365 for 24x7 markets such as crypto, the trading days per year for a single market (about 252 for US, 243 for A-shares); a mixed portfolio uses the union of the markets' trading days and the factor is the number of dates per year in that union (always 365 when a 24x7 instrument is involved). `annualDays` in `detail.json` shows the factor used and `rejectCounts` counts rejected orders by reason (for example `below_lot`, `no_short`, `insufficient_funds`).

### Backtesting from the Command Line
Open `config.local.yml` (or `config.yml`) in the directory pointed to by the `BanDataDir` environment variable, and configure the important backtesting parameters:

```yaml
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
leverage: 10
time_start: "20251101"
time_end: "20251112"
stake_amount: 30
pairs: [BTC, ETH]
wallet_amounts:
  USDT: 1000
run_policy:
  - engine: time_series
    name: ma:demo
    run_timeframes: [1h]
```

This is a backtest fragment. `ma:demo` must be registered in the binary; prepare database and shared settings separately. Leverage is illustrative and should match your experiment. This is not a Hub live configuration; see the [execution guide](./execution.md) before live use. Then compile and run:
```bash
go build -o bot
./bot backtest --datadir /path/to/data --out /path/to/report
```

Pure time-series reports default to `<datadir>/backtest/<config-hash>/`; `--out` selects a directory. See [configuration](./configuration.md) for layering.

```bash
bot backtest --datadir /path/to/data --config experiment.yml --timerange 20250101-20250401 --pairs BTC/USDT:USDT
bot backtest --datadir /path/to/data --config experiment.yml --separate
```

`--separate` runs pure time-series policy entries separately; by default they run together as a combined report. Other flags include `--timestart` / `--timeend` (the latter requires the former), `--stake-amount`, `--prg` (or `--progress-format json` for JSON-lines progress, see [CLI JSON contracts](./cli_json.md)), and `--bt-strict`. Check `bot backtest --help`; flags declared by other commands are not interchangeable.

## Data preparation and download limits

Ordinary time-series backtests can fill required bars and write them to the database, given available data sources and network access. Prepare strategy, `refine_tf`, and warmup coverage first. `bt_no_kline_download: true` independently disables implicit K-line downloads, including static symbol filtering/timeframe scoring reads. Used alone it may simply use incomplete stored data; it does not prove completeness. `--net-off` is not a coverage check either.

Recheck coverage after changing symbols, timeframes, fields, or intervals. Unknown listing times may only warn outside strict mode. Existing rows do not prove historical decision-time visibility. See the strict historical contract below.

### Offline backtests without a market snapshot {#offline-master}

Markets outside crypto (stocks, futures, ...) have no public market list, and a backtest does not need `venues.<venue>.market_snapshot` for them: with `--net-off`, when the venue cannot provide a market table itself, the market table is built from the instrument master stored in the database, and the rules (price tick, quantity step, minimum quantity and amount, lot size, calendar) come from the version in effect at each bar time. An instrument has these facts after one online market sync (or `banbot instrument import-rules`); an instrument with an identity only (`facts_pending`) makes the backtest fail with `FactsMissing`, and the error lists the facts missing per instrument. Online runs still read the venue's market list.

To pin a backtest to a fixed market table, export a snapshot: `banbot tool market-snapshot --venue <venue> --type spot`, then put the printed path and `sha256` into `venues.<venue>.market_snapshot` and `market_snapshot_sha256`. The synthesised table holds the facts of the master only, not adapter-private extras (futures contract specs, fee and margin specs).

## Backtesting Notes

### Suspected Distortion (`distortionWarnings`)

Distortions a backtest cannot avoid up front are collected when it ends into the top-level `distortionWarnings` of `detail.json` (`[]` when none; files written earlier lack the key). They are also printed in the CLI summary (red = high, yellow = medium, cyan = low) shown as a banner on top of `assets.html`, and listed above the figures on the web report's overview (advice warnings appear in the advice block instead). Each entry has `code`, `severity` (`high` / `medium` / `low`), `message` (English), `messageZh`, `detail` (the numbers behind it) and optionally `suggest` (for example `{"refine_tf":"1m"}`). The thresholds are engine constants (`opt/distortion.go`).

| code | severity | trigger | what to do |
|---|---|---|---|
| `COARSE_BAR_NO_REFINE` | high | no `refine_tf`, main timeframe above 1m and either at least 15m or with stop/take-profit exits, and the affected orders (distinct orders that need an assumed path inside a bar: exit inside the entry bar, stop-loss and take-profit both reachable in one bar; several stop/limit entries of one instrument filling in the same bar, an OCO entry pair with both sides reachable, entries filling in a bar where another entry was refused for insufficient funds: there the order of the fills, and who still gets the margin, is the assumed path) are at least 5% (`DistCoarseMinRatio`) of the filled orders (the history order records; the child orders of a partial exit count separately) and at least 3 (`DistCoarseMinCount`: 1-2 orders show no pattern, which avoids small-sample false alarms) | backtest on the main timeframe first; only when this warning appears recheck with `refine_tf: 1m`. Do not enable it up front, the fine-timeframe matching costs a lot of time; fewer than 5% scattered orders give neither a warning nor a `suggest` |
| `AUX_CALLBACK_ORDER_DROPPED` | high | orders were placed in an auxiliary callback (Info/Trades/Depth/Live) that never called `ProcessJobOrders`: they are dropped and the strategy trades less than written | call `orders.ProcessJobOrders(s)` in the callback (`defer` it at the top) |
| `NO_DATA` | high | the run processed no candle, so there is no result: the 0% return and the ratios say nothing | download the period (`banbot kline down` or MCP `submit_data_download`), or pick a period that has data, and run again |
| `AUX_TF_ORDER_DECISION` | low | orders came from an auxiliary-timeframe callback and were matched on the decision timeframe | information |
| `UPI_METRIC_ARTIFACT` | high | `upiDaily / upiIntrabar > 20`, or in-market share below 5% with `upiDaily > 200` | use `upiIntrabar` |
| `EQUITY_DEPLETED_NOT_LIQUIDATED` | high | bar-level drawdown of at least 90% without a liquidation | check leverage and `bt_liquidation_intrabar`, verify with `refine_tf` |
| `INTRABAR_LIQUIDATION` | high | the account was liquidated at an intrabar worst price | the result is -100%: review leverage and size |
| `ADVERSE_FALLBACK_WHOLE_BAR` | medium | entry bars without usable stored bars of the `bt_intrabar_adverse_tf` period (missing, or not matching the bar): the adverse ruling used the whole bar there | download that period, or set `bt_intrabar_adverse_tf: bar` to accept the whole bar |
| `HIGH_TURNOVER_LOW_EDGE` | high | turnover / initial equity above 100 and gross profit below fees + slippage, or fees + slippage at least 80% of the gross profit | raise the edge per trade or lower the turnover |
| `CAPACITY_VOLUME_PARTICIPATION` | medium | some fills exceed 5% of their bar's turnover (max, p90 and count are given) | cut the size, or cap fills with `bt_volume_cap_pct` |
| `ZERO_SLIPPAGE` | medium | `bt_slippage_bps` is 0 with more than 5000 orders | set a realistic slippage |
| `REJECT_HEAVY` | low | refused orders exceed 50% of the filled orders (entries refused by AI advice, or for their size after it shrank them, are not counted). `insufficient_funds` also counts pending orders cancelled at fill time for lack of funds; the engine cannot yet tell that expected competition between resting orders from a genuinely refused entry by code, so this is only a low-level hint | may be expected resting-order competition (the first to fill wins, the rest are cancelled for lack of funds); rerun with more capital or smaller size only if path dependence matters |
| `LEVERAGE_OVER_LIMIT` | medium | an order used more leverage than configured (usually the strategy sets a higher one with `strat.Leverage`) | the configured leverage is not the effective one: confirm it is intended |
| `CONCENTRATION` | medium | fewer than 200 orders and the top 3 orders or top 3 UTC days make more than 60% of the total profit | the result is not robust |
| `NEG_STOP_PARAM` | medium | a stop-loss / take-profit threshold was negative and its absolute value was used (the Freqtrade convention); 0 still disables it | fix the parameter range |
| `ADVICE_REPLAY_PARTIAL` | high | the replayed recording of AI decisions does not cover the whole run and `ai_advice.replay.on_miss` is `block`: every entry outside it was skipped | shorten the time range or export a longer recording, see [AI advice](./ai_advice.md) |
| `ADVICE_REPLAY_GAPS` | high | the replayed recording has holes: entries in them were refused, and strategies that read the posture found none. `detail.entryShare` and `detail.viewShare` are their part of all entries and reads, `share` is the larger one | check whether questions failed, the recorder was off or records are missing |
| `ADVICE_BEFORE_MODEL_CUTOFF` | high | the replayed time lies before the knowledge cutoff of a model that answered, which may have known the outcome | replay only what was recorded after the cutoff |
| `ADVICE_NOT_APPLIED` | low | `ai_advice.mode` is `shadow` or `paper`, which does nothing in a backtest: no AI took part and the result is the one of `off` | use `replay` to backtest AI decisions |
| `ADVICE_PROPOSALS_IGNORED` | high | the recording holds AI-proposed entries but `ai_advice.propose.enabled` is false: none was applied, so this is not the recorded run | switch `propose.enabled` on, see [AI advice](./ai_advice.md#propose_replay) |
| `ADVICE_PROPOSAL_MISS` | high | proposals that are not in the recording opened nothing (`on_miss: block`): strategy, `Facts` or data differ from the recorded run | replay with the recorded strategy and data, or record again |
| `ADVICE_PROPOSAL_UNUSED` | medium | recorded proposals within the replayed time were never asked for: the backtest held other positions than the recorded run on those bars, so its entries are not those of that run | read the result as a different run, see [replaying proposals](./ai_advice.md#propose_replay) |
| `ADVICE_REVIEW_DIVERGED` | medium | with `ai_advice.review.apply`, the replayed reviews differ from the recorded run: entries without a record, reviews that ended otherwise, or records never used | see `reviews` in `advice.json` |

`bt_volume_cap_pct` (default 0, off): above 0 an entry fill is capped at that percent of the quote turnover of the bar that fills it (every entry, not only those with an explicit notional); the rest is not filled and a remainder below the lot size is refused as `below_lot`. Data without turnover is not capped. Gross profit is profit plus fees, turnover is 2x the entry notionals, and slippage is estimated from `bt_slippage_bps`.

### Pending Orders and the Balance: Allowed to Exceed It by Default, `bt_reserve_pending_margin` Is an Optional Strict Mode

**Design intent (default)**: a pending order far from its fill is not submitted to the exchange, it is only recorded locally and submitted when it is about to fill; so many orders can be open at once, the first to fill wins, and the rest are cancelled later by `StopBars` or, at fill time, for lack of funds. This is the default and most strategies rely on it; it is not a defect.

The optional strict mode `bt_reserve_pending_margin: true` (default false; `bt_compat: v0.9` never applies it) submits limit and stop entries against the balance and forbids placing one the balance cannot cover: such an entry holds its initial margin and entry fee from the moment it is placed until it fills (it turns into position margin), is cancelled or expires; when the free funds minus the other pending entries cannot pay for a new one it is refused when placed, with the code `insufficient_funds_pending` (counted in `rejectCounts`). It applies to limit and stop entries of margined instruments; market orders and fully paid (cash) instruments are unchanged. Use it to estimate a capacity closer to an exchange that freezes margin for open orders; it is a stricter basis, not evidence that default results are unreliable. It is independent of `pending_entry_reserve`, which only changes the balance a strategy sees.

### Order Matching Timeframe (`refine_tf`)

By default, BanBot matches orders on the strategy's K-line timeframe (`run_timeframes`). For example, if the strategy runs on a `1h` timeframe, the order's execution price will be matched based on the `1h` K-line. However, this may not be consistent with live trading in some scenarios, for example:

- **High-frequency volatility**: When the K-line price fluctuates violently, it may meet both take-profit and stop-loss conditions at the same time. A single K-line loses internal details. To avoid deviation, BanBot will trigger the stop-loss first (this applies only within one matching bar; the finer the matching timeframe, the smaller this bias).
- **Drawdown analysis**: It is impossible to observe the more granular capital drawdown within a large-period K-line.

To solve this problem, BanBot introduces the `refine_tf` configuration item, which allows order matching on a smaller timeframe to simulate more realistic market behavior.

Add `refine_tf` for the specified `job` in the `run_policy` of `config.yml`:

```yaml
run_policy:
  - engine: time_series
    name: ma:demo
    run_timeframes: [1h]
    refine_tf: "1m" # or 4, "3-6"
```

`refine_tf` supports multiple formats:

- **Fixed timeframe (string)**: Such as `"1m"`, `"5m"`. Directly specify a precise matching timeframe.
- **Relative multiple (integer)**: Such as `4`. It means that the `run_timeframes` period is divided into N equal parts. For example, if `run_timeframes` is `1h` and `refine_tf` is `4`, the matching timeframe is `15m`.
- **Relative multiple range (string)**: Such as `"3-6"`. The program will automatically select a common timeframe within the range. For example, if `run_timeframes` is `1d` and `refine_tf` is `"3-6"`, it will choose `4h` (24h / 6) as the matching timeframe.

`refine_tf` in `run_policy` takes precedence; when unset, the strategy's own `Spec.RefineTF` (`strat.RefineTo("5m")`, `RefineSplit(4)`, `RefineRange(3, 6)`; same meanings) is used. A `1m` run timeframe is not refined. An unparsable value logs an error and falls back to the main timeframe.

Notes:

- Prepare K-lines for the matching timeframe in advance, including the warmup range; nothing is downloaded when `bt_no_kline_download: true`.
- If the matching-timeframe bar has not arrived yet at a given moment, matching falls back to the main timeframe automatically.
- When a strategy bar closes, the last matching-timeframe bar that ends with it is matched before the strategy callback: fills in that bar and `StopBars` expiry are done by then, so the callback sees the same pending-order state as without `refine_tf` (a `StopBars=1` limit order has expired before the next callback and can be re-placed in it).
- Bars of different timeframes that close at the same moment fire coarse to fine: an Info/Ref timeframe (say `Ref("", "30m")` under a 5m strategy) runs before the strategy callback of the same moment, with or without `refine_tf`. The only exception is the refine sub-timeframe itself, which is matched first (see above).
- Pending orders created inside an order callback (`OnOrderChange`) are matched only on the remaining price path after their creation time (including the `bt_net_cost` delay), so they never fill at prices before the callback.
- When `Enter/Exit` plus `orders.ProcessJobOrders(s)` are called from an auxiliary-timeframe callback (a `Ref`/Info subscription such as 1m), the strategy's orders on that instrument are automatically matched on bars of that auxiliary timeframe, even without `refine_tf`: fill prices come from auxiliary bars after the decision time and the fill time matches the price used, so the high/low/close of the run-timeframe bar that only forms after the decision are never used. If the decision comes from another instrument's auxiliary series and this instrument has no bars of that timeframe, the order waits and matches from the open of the next run-timeframe bar. `bt_compat: v0.9` does not reproduce the old look-ahead; results of such strategies are more conservative than old results.
- Finer granularity only reduces cases where the order of events inside one bar is undecidable; it is not tick-by-tick execution.
- When several instruments open at the same bar close, the funds check of each entry is ordered by fill time: margin freed by a take-profit or exit that triggers later in the bar is not available to entries of other instruments that fill near the bar's open (so concurrent positions cannot exceed the leverage limit through it).
- Likewise, the open profit of other instruments' positions valued at the bar's close, and cash that a spot sale frees later in the same bar, are not available to entries that fill near the bar's open; those entries only use closes known at their fill time. `bt_compat: v0.9` applies the same rules.
- Take-profit/stop-loss of an entry that just filled execute at their real point of the bar's price path, so cancelling the opposite pending order from `OnOrderChange` (e.g. an OCO of Buy Stop and Sell Stop) cannot happen before that order was due to fill; a bar that triggers both sides fills both.
- The synthetic fill path inside a coarse bar never leaves that bar's [low, high] (the small opening counter-move is clamped to the bar's range).
- A limit order whose limit already crosses the reference price when it is placed (marketable) is charged the taker fee with `bt_slippage_bps` slippage (never beyond its limit); only a limit that rests away from the price and later fills at its limit is a maker.

### Matching semantics

Orders are matched along each bar's O→H→L→C price path; ordering inside one bar (main timeframe or `refine_tf` sub-bar) follows that path.

| Order type | Backtest behavior |
| --- | --- |
| Limit / market | Limit orders fill when touched, without slippage; market orders get adverse slippage from `bt_slippage_bps` |
| Stop-Limit entry (`Stop` + `Limit`) | Armed when price touches `Stop`, then fills at `Limit` or becomes a resting order; market stop entries also get slippage |
| Local stop-loss / take-profit (`Spec.LocalStopLoss` / `Spec.LocalTakeProfit` set to `true`) | No exchange conditional order is placed; a local price monitor triggers it, in both backtest and live |
| Stop-loss / take-profit | If both are hit within one bar, the stop-loss wins; stop fills are never better than the opening gap price |
| Multi-level take-profit (`TakeProfits`) | Each target is resolved from the average entry price and closed partially from nearest to farthest; once a level with `MoveSLToBreakeven` fires, the remaining stop-loss tightens to no worse than the entry average, and later levels continue on the rest of the same bar |
| Trailing stop (`CallbackPct` / `ActivationPrice`) | Tracking starts once price reaches the activation price; exit triggers on a `CallbackPct`% pullback from the best price, tagged `trailing_stop` |
| OCO group (`OCOGroup`) | Among pending entries with the same account, symbol, strategy and group name, the one triggered earliest on the bar's price path fills and the others are cancelled immediately, tagged `oco_cancel` |

**Intra-bar ambiguity and `bt_intrabar_policy`**: the synthetic path of a coarse bar (5m to 8h) is ordered by the candle colour (rising: O->L->H->C, falling: O->H->L->C), but a Stop entry, take-profit or stop-loss placed before the bar cannot know the colour at decision time, so breakout strategies with a narrow stop and a wide take-profit come out systematically optimistic, the more so the coarser the matching period. The default `adverse` resolves it pessimistically, at the resolution of `bt_intrabar_adverse_tf` (period A, default `5m`). On a bar of period T coarser than A, an order that enters inside the bar is stopped out whenever the first A-period bar whose stored range contains the entry price reaches its stop-loss (found on the data, not from the synthetic entry time; its whole range counts as after the entry; the exit follows the entry immediately), before any take-profit of that A bar; the A bars after it follow their real order, so the stored A-period data decides whether the stop-loss or the take-profit comes first, and lows and highs formed in A bars before the entry no longer count. Only entry bars whose protections lie inside the bar's range read the A-period bars; A bars that are missing are rebuilt from complete 1m bars aligned to the A boundaries; where that is not possible (or no A bar contains the entry price) the whole bar is used and the result carries `ADVERSE_FALLBACK_WHOLE_BAR`. When T equals A the whole bar is the window; when T is finer than A there is no ruling (the legacy colour order: the ambiguity inside the bar is finer than the resolution), which is also where bars matched on a `refine_tf` land. `bt_intrabar_adverse_tf: bar` (or `0`) always uses the whole bar; any valid period such as `1m` or `15m` can be given. A trailing stop is treated alike: when the window reaches the activation price and the take-profit, the trailing stop is armed at the activation price less `CallbackPct`% and, if the window reaches it, fills before the take-profit (not armed when the window already reaches the existing stop-loss; an order held from an earlier bar uses the whole bar as the window). Bars with a single event and orders already held are not changed. The default is `adverse` (the pessimistic ruling); `bt_intrabar_policy: legacy` or `bt_compat: v0.9` gives the old colour-ordered path. `detail.json` records the ruling in effect as `intrabarPolicy` and `intrabarAdverseTF`. Still check coarse-period results of narrow-stop strategies with `refine_tf: 1m`.

See [custom strategies](./strat_custom.md) for field meaning and validation. Slippage applies only to market-style entries, stop/take-profit exits and forced exits; limit orders get none.

### Data gaps and delisting exits

Enabled when `bt_gap_bars > 0`: if the gap between two consecutive bars of a symbol exceeds both `bt_gap_bars` periods and `bt_gap_min_hours` hours (default 48), its open orders are force-closed with exit tag `data_gap` (for an instrument with a trading calendar only the bars the calendar expects count, so breaks, nights, weekends and holidays are not holes; the fill is the worse for the position of the last close before the hole and the first open after it). Symbols whose data has ended are swept every 6 hours of simulated time and force-closed with tag `delist` at the last valid bar's close, shifted adversely by `bt_delist_penalty_bps` (`bt_slippage_bps` is applied on top of both exits). Backtest only; live trading ignores it. These exits are caused by missing data and should not be read as strategy signals.

### Continuous futures

Continuous instruments are read segment by segment from the per-contract daily bars of the roll table: the strategy sees the stitched continuous prices, and orders live on the actual contracts and fill at raw prices. At a roll the old leg is matched on the old contract's raw bar of the roll bar (price limits, suspension and sessions apply) and the new leg fills at the new contract's open on the same bar; an old leg that cannot fill is retried per `close_retry_bars`. Rules and details are in [Continuous futures · positions at a roll](./continuous_futures.md#roll_policy); the expiry guard is in [Expiry guard](./continuous_futures.md#expiry_guard).


## Advanced Backtesting Features

### Hyper-Optimization

Hyper-Optimization can automatically find the optimal combination of strategy parameters. For details, please refer to the [Hyper-Optimization](./hyperopt.md) documentation.

### Rolling Backtesting

Rolling Backtesting is a more rigorous backtesting method that divides the data into multiple time windows, performing "training" (parameter optimization) and "testing" in each window to simulate the strategy's adaptability in different market environments. For details, please refer to the [Rolling Backtesting](./roll_btopt.md) documentation.

## Factor and cross-sectional engine

`bot backtest` loads one `run_policy` and dispatches time-series, factor or mixed engines. Factor replay mode comes from `--mode weights|events`, then `execution.mode`, then `events`. Root `bot research` emits matured labels/diagnostics. Weights is an approximate quantity book; mixed replay requires events, observable tick/event or 1m prices, instrument units and risk limits. Latest-value storage requires explicit data.pit_policy: static-approximation; strict PIT needs version archives/attested providers.

Ordinary factor backtests write `config.yml`, `resolved.json`, `events.jsonl`, `run.json`, and account-directory manifests plus event/posting Gob files. The default base is `<datadir>/backtest/factor`; collisions add numbered suffixes, and `--out` selects the base. Check the actual path printed in logs. `events.jsonl` contains panel/decision/diagnostics/summary records; `run.json` summarizes completion. Labels that have not matured at the data tail count as `Unresolved`; check status and unresolved counts even without an execution error. Time-series `orders.gob` alone cannot establish factor success.

See [Multi-factor strategies](./factor.md) and Factor API.

## Strict replay and historical coverage

Ordinary backtests, including optimization trials, already use stable ordering. Within a bar, symbols follow a deterministic hash of time, symbol, and `bt_bar_order_seed` (default 0). Change the seed to examine capital-competition sensitivity. `bt_legacy_*` only reproduce older backtest results (see "Reproducing old-engine results" below). Stable ordering does not prove unbiased or lookahead-free results. `bt_strict: true` enables strict historical coverage checks; it is not required for deterministic ordering and does not freeze database contents. Strict historical replay also requires `bt_no_kline_download: true` and valid `historical_coverage`. Prepare missing data before replay.


`historical_coverage` records `baseline_end_ms`, optional `historical_result_end_ms`, and symbol/timeframe maps named `bars`, `physical_bars` and `listing_prefixes`. Ranges are `[start_ms, stop_ms)`. Baseline must follow the run start and be no later than its end; result end must be between baseline and run end. Rows physically present today are not automatically authorized coverage at a historical cutoff.

Strict reads validate the current task’s fields, ranges and coverage contract; this is not a database-wide read-only switch. Preparation, source bootstrap and replay are separate phases. Refreshing symbols/subscriptions prepares requirements and initializes loaders again; it must not bypass coverage authorization through implicit backfill. Factor providers also need archive-version and visibility/PIT evidence; K-line switches do not establish that evidence.

### Reproducing old-engine results (`bt_compat`)

To make a new build reproduce v0.9.x time-series results, set the preset:

```yaml
bt_compat: v0.9
bt_strict: true               # strict historical replay (optional)
bt_no_kline_download: true
```

`bt_compat: v0.9` reproduces v0.9.7 backtests by turning on six keys: `bt_legacy_exit_price` (exits are booked at the unrounded simulated fill price; v0.9.x rounded entry prices to the price tick only, the default rounds exits too), `bt_legacy_open_equity` (the equity curve is "balance + each open order's profit", which deducts an open order's entry fee twice; the default uses the ledger equity), `bt_legacy_stability` (the `stability` field of `detail.json` keeps the v0.9.x normalisation-scale typo) and `bt_legacy_tf_score` (a fixed pool with a single `run_timeframes` entry also has pairs removed by the K-line quality score, see `min_tf_score` in [Configuration](./configuration.md); by default such a pool keeps every pair) and `bt_legacy_date_groups` (the report's date groups `dateGrps` use the order's entry time; the default is the exit time) and `bt_legacy_equity_sampling` (the equity curve is sampled once per bar time, right after the first bar of that time was processed, so the other symbols of the same bar time are still marked at the previous close and a multi-symbol curve and its drawdown lag by one bar; by default the curve is sampled when every bar of the bar time has been processed, marked at that bar time's close). An explicit single key wins over the preset, e.g. `bt_compat: v0.9` plus `bt_legacy_exit_price: false` keeps only the other five.

The v0.9.7 defaults already include the hash bar order, fresh equity, symmetric approximate funding and the current intra-bar price path, so the preset does **not** turn on `bt_legacy_intrabar` (the older pre-v0.4.2 path), `bt_legacy_order_metrics`, `bt_legacy_approx_funding`, `bt_bar_order: symbol` or `bt_fresh_equity: false`; those keys only reproduce earlier releases and are set individually when needed. Known residual difference (no switch): the fund-occupancy statistics `maxFundOccup`/`maxOccupForPair` differ from v0.9.7 by about 1% (0.87% on the probe case). The new engine measures free funds as account equity minus the margin of every position at its mark price; v0.9.7 used the old wallet's `Available`, whose margin is recomputed every bar, is first paid from unrealized profit, and is topped up on losing orders. That is a by-product of the old wallet's internal state and cannot be reproduced without rewriting the old wallet, so there is no switch. Orders, the equity curve and all other summary metrics are unaffected. The old `bt_legacy_wallet_price` key is gone; `bot tool migrate-strategy` removes it when it converts a configuration.

The preset also does **not** reproduce one v0.9.x look-ahead defect: orders placed from an auxiliary-timeframe callback were filled on the synthetic path of the whole run-timeframe bar (see "Order Matching Timeframe" above). That is fixed in every mode, so strategies that place orders from auxiliary callbacks differ from the old results (they are more conservative) even with `bt_compat: v0.9`.

Differences without a switch (stable iteration order, liquidation ending with exit 0, funding bounded by the backtest end, dated trading rules, ...) are not undone by the preset; `bt_rules_before_first: earliest` approximates the old single rule. The full list of switches and the differences per `BtFeatureLevel` is in the project document `doc/project/01_foundation.md`. Old `orders.gob`, `detail.json` and configuration snapshots are read by new builds directly.

## Costs, equity, and checking results

These fields apply to time-series backtests. See [factor strategies](./factor.md) for factor costs; the two models are not interchangeable.

```yaml
bt_net_cost: 15
bt_slippage_bps: 5
bt_funding_apr: 10
bt_delist_penalty_bps: 20
bt_fresh_equity: true
charge_on_bomb: false
```

These values illustrate sensitivity experiments, not recommendations or market estimates. `bt_net_cost` is order latency in seconds (default 15), not a replacement for slippage. `bt_slippage_bps` is one-sided adverse slippage in basis points on market fills, stop/take-profit exits and forced exits; limit orders get none. `bt_delist_penalty_bps` adds adverse basis points beyond base slippage on delisting exits. Exchange configuration can override trading fees.

`bt_funding_apr` approximates annualized funding on linear contracts, in percent per year (`10` means 10%/year), symmetric for both sides: with a positive value longs pay and shorts receive, and a 1:1 hedge nets to zero; inverse contracts are skipped. Stored funding is read only up to settlements no later than the backtest end. When real funding-rate settlement records exist in the backtest data (stored table `funding_rate_8h`, or a replay stream), the real settlement points crossed during the holding period are charged instead (those after the entry fill, up to and including the exit fill, on the notional at the close of the latest bar when they settle) and this approximation is not used. `bt_legacy_approx_funding: true` restores the old long-only charging, for reproducing old results only.

For the data-gap guard see "Data gaps and delisting exits" above, and inspect `gapExits` / `delistExits` and their absolute-profit shares. See the [configuration guide](./configuration.md) for the defaults of each `bt_*` key.

`bt_fresh_equity` defaults on: equity curves, daily equity, drawdown, and risk metrics use balances plus current open-order unrealized P&L. Spot base assets are already marked in wallet value, without adding contract P&L twice. Set false only to compare the older cached-P&L curve; bankruptcy detection still uses fresh equity. Record this setting and the data version when comparing builds.

With `charge_on_bomb: false`, margin liquidation or depleted equity ends normally and may exit 0. Final return is −100%, maximum drawdown 100%, later equity zero, and no further entries occur. `detail.json` may contain `liquidated`, `liquidated_at_ms`, `liquidated_symbol`, `liquidated_reason`, and `liquidated_cause` (`margin_liquidation` / `equity_depleted`). `liquidationResidual` is the account value the order list implies after the forced close (initial capital plus the sum of order profits; the −100% result is clamped, so the order profits sum to `totProfit + liquidationResidual`): positive means the clamp is pessimistic, negative means the account went below zero and the clamp is optimistic. `charge_on_bomb: true` resets balances and continues, equivalent to additional capital; that is not a fixed-capital result.

When the balance runs short during a backtest, `detail.json` contains `fundShortage`: `entryRejects` (entries cancelled for lack of funds; they do not appear in the order list) and `entryReduced` (entries opened at a reduced size under `min_open_rate`); `events` keeps the first 1000 details. When these records appear, the result was shaped by the funding constraint.

### Margin mode `margin_mode`

`margin_mode` is `cross` (default) or `isolated`. It applies to margined (contract) instruments only; spot, stocks and other fully paid instruments ignore it. Precedence: `markets.<label>.margin_mode` > `accounts.<name>.margin_mode` > root `margin_mode` > `cross`. An instrument of an account has one mode; it cannot be switched per order (`Enter`) or per strategy.

- Cross: free funds = equity - initial margin of all positions, unrealised profit counts, liquidation is decided for the whole account.
- A liquidation test that values positions at each bar's close only misses a wick inside a coarse bar that wipes the account out is missed (with `refine_tf: 1m` the whole position can be liquidated where 5m is not). `bt_liquidation_intrabar` (on by default) tests every bar, matching bars of a refine timeframe included, at the worst price: the low for longs, the high for shorts, all positions processed at the same bar time at their worst at once; equity below the maintenance margin (for an isolated position, its own margin) triggers the rules above. It is conservative (a position opened inside the bar is also valued at the bar's worst price). `bt_liquidation_intrabar: false` or `bt_compat: v0.9` restores the close-only test.
- Isolated (backtest and the local ledger): each position reserves its own margin from cash when opened (cost / leverage; the entry fee counts toward the funds an entry needs and is deducted from cash on fill); free funds = cash - reserved margins and **unrealised PnL is not counted**. A position can lose at most its margin; when its margin plus open PnL falls below its maintenance margin (the rule set's maintenance margin / leverage brackets) only that position is liquidated (`exitTag: liquidation`) and the account keeps running; any loss beyond the margin is credited back to the order's profit (`info.margin_cap`). Fees and funding settle against the account cash and neither use nor consume the position margin. Entries with an explicit `Amount` are checked against the free funds in both modes and are reduced (`min_open_rate`) or refused when short.
- Live: `prod` sets the venue's margin mode through banexg `SetMarginMode` when the account comes up (before the leverage); a venue that cannot switch makes startup fail (`cross` excepted, treated as the venue default). Without `margin_mode` the venue setting is left untouched. The simulated `dry_run` account of the execution path models cross margin only, so `isolated` is refused at startup there; use a backtest for isolated results.
- In strategies `Wallet().Available()` is cash less reserved margins under isolated and equity less initial margin under cross; `Wallet().Equity()` is cash plus all open PnL in both. `s.Wallet().MarginMode()` returns `"cross"`, `"isolated"`, or an empty string for fully paid instruments. Strategies that size from `Wallet().Available()`/`Wallet().Equity()` or go all-in behave differently under the two modes. `Wallet().Available()` does not count entries that are created but not yet filled (funds are checked and held at the fill, as in v0.9.7); set `pending_entry_reserve: true` to hold their initial margin and entry fee out of it, so entries signalled on the same bar do not all size from the same funds.

### Accounting model

Rule sets, lots, T+N and fees are described in [Trading rules](./trading_rules.md); report fields in [Reports](./reports.md).

A backtest uses one ledger for every market; the rules come from the rule set (profile) of the instrument's market:

- The order amount (`stake_amount`, in the base currency) is converted to the instrument's settlement currency and rounded down to the lot / quantity step; prices, price limits and positions always use raw (unadjusted) prices; whether the strategy sees adjusted prices is described in [Adjustment](./adjustment.md).
- Cash instruments (stocks, spot) are bought with settled cash of the settlement currency, with no automatic conversion; margined instruments (contracts, forex) share the account's free margin (equity − fully paid holdings − initial margin in use). The account is liquidated when equity falls to the maintenance margin.
- An order the ledger rejects carries a typed reason (for example `below_lot`, `not_sellable` for T+1 shares not yet sellable, `no_short`, `insufficient_funds`, `fx_unavailable`), stored in the order's `Info.Reject` and logged at WARN the first time; the per-reason statistics are in [Reports · reject statistics](./reports.md#rejects).
- Fees are itemised (commission, stamp duty, transfer fee, exchange fee); funding, overnight swap and dividends are separate terms of the order's profit, see the order's `Info.Ledger`; the fee summary is in [Reports · fee breakdown](./reports.md#fees).
- Day rolls, daily futures mark-to-market, funding, dividend ex/pay dates, splits and expiry/delisting cash-out are driven by market and calendar data. With a missing conversion rate or mark the account value is reported as unavailable, never counted as 0 (see [Reports · missing conversion rates](./reports.md#fx_unavailable)); dividends and splits are described in [Corporate actions](./corp_actions.md). Conversion rates come from `fx_rates` or the stored price of an instrument quoting the pair.

The full file list is in [Reports · output files](./reports.md#files). Ordinary time-series reports include `detail.json`, order CSV/Gob, and asset/entry HTML files. `orders.csv` field `funding` is approximate funding and is excluded from `exitFee`. Failure to write final `detail.json` returns a nonzero error. Undefined floating-point metrics may serialize as JSON null, not zero. Factor/mixed outputs have their own status, NAV, and ledger fields; not all time-series fields apply.

### Metric sample units

Check units before comparing reports; the sampling of annualised and risk metrics is in [Reports · sampling units](./reports.md#sampling). `opt.BTResult.WinRatePct` is a percentage; live `winRate` is a 0–1 fraction. `CalcExpectancy` counts nonnegative samples as wins. Expectancy is win rate × average win minus loss rate × average absolute loss, equal to the arithmetic mean of the input samples. Its ratio is `(1 + avgWin/avgLoss) × winRate - 1`, returning 0 when there are no losses.

The live dashboard supplies daily `dayProfits`, so its expectancy is per daily sample, not per trade. `opt.BTResult` currently exports no expectancy field; live dashboard fields are not mandatory outputs of every backtest report. Factor weights, events and research IC/labels also have different units; see the [factor guide](./factor.md).

### Backtest Runtime

Ordinary entry points create a Runtime, clock, strategy jobs and account execution state for each task; Snapshot configuration is read-only. Development WebUI creates tasks through factories rather than switching package-level config/core/btime state between concurrent backtests. Embedded owners must request `Close` before `Join`; see Runtime API.
