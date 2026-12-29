# Data, matrix and artifacts

## Data

The base YAML and market snapshot are copied into the private `workspace/data` by `research init`. The configured database uses a read-only account and local historical market data. Banbot's task SQLite, market rules and reports all live in that run's data directory. Keep strict backtesting, downloads disabled and signal recording.

- Use MCP `list_symbols` for the actual SID and `get_data_coverage` for the registered range. When the range is empty, use `query_series` for the actual start and end, closes and fields; the physical table probe below also works. Candles use UTC milliseconds and left-closed right-open windows.
- For physical table evidence with TimescaleDB, configure environment variables such as libpq `PGSERVICE` or `PGHOST`, `PGPORT`, `PGDATABASE` for the same database as the YAML. Use `coverage.py START END --sid ID …` to check physical buckets. 4h/8h come from the 1h source. Add `--funding` to also check the first and last actual settlement times and the deduplicated count in `(START, END]`, counted by `funding_rate_8h.end_ms`. No records shows 0. Settlement intervals and gaps still need checking against the strategy window.
- Use an existing traceable market snapshot. Before submitting the first short run, compare one by one the frozen snapshot entries and required market data of every ordering leg, reference leg and candidate revalidation symbol. New symbols should have a complete snapshot prepared before creating the run, with contract type, precision, trade limits and fee rates checked. When the original asset is missing, map it per the conversion guide.
- When no libpq connection is given, fill and funding recomputation reads the workspace data source through the read-only MCP's `query_series`. The fill gate records `missing_bar` and lowers the rating. Funding settlement recomputation needs historical settlement records that can actually be read.

## Build and execution

`build` uses the Banbot release version specified by the workspace go.mod or the source given at init. Set the output to `banbot`, `banbot.exe` on Windows. MCP `get_strategy_source` returns the digest, and `save_strategy_source` takes a relative path, the complete content and that digest. After building, reconnect to the workspace's new binary. Matrix and revalidation advancement compare the SHA-256 of the running process and the workspace target, and return a `binary` stage error when the digests differ.

One build tracks only the real process ID. When a compile or backtest fix changes the binary, keep the existing trial JSON and the engine's raw reports and rerun from a new run. For config errors only, fix locally and record the error and the config difference.

When resuming, first read the last action in `research_status`, then look at the corresponding log, frozen inputs and existing trials. When a stage is stuck, find the cause from the exit code and the latest error. When dependencies such as options or order books are found, check them per the [adaptation and blocking rules](conversion.md#data-and-mechanism-gaps). Continue converting when there is an executable body, and when submitting `blocked` start the note with the allowlist number. When asset names do not match, check the configured market and local coverage.

Ordinary trials submit or poll a task's status once with `research_advance`. While running, keep the local MCP process that hosts the scheduler alive. When the connection closes early, check the recorded task ID and log first. Tasks already running are handled by the original scheduler's recovery rules.

## Trial protocol

Before freezing time windows, record separately the physical coverage end points, the usable continuous range and the window actually chosen. On breaks, missing funding or missing reference legs, note the affected symbols and timeframes. When a trial deliberately picks a short window, record why, so later sessions can judge whether extending the window is feasible.

A short probe lies within the training window. First check warmup, candle and funding coverage, and pick chronological, non-overlapping windows by `train_months` and `holdout_months`. After starting optimize submit `train_start`, `train_end`, `holdout_start`, `holdout_end`, `skipped_timeframes` (timeframe to reason) and `visibility_sources`. The first screen freezes these fields. When data is insufficient use verifiable windows and list coverage gaps, actual days and confidence in the report. Record the real defaults, types, ranges, units and constraints declared by the strategy. When adaptation defaults are used, also record their source assumptions and sensitivity ranges. Samples, fees, wallet, annualization and report switches are fixed independently.

A complete `experiment.json` example, showing the content before submitting the primary holdout.

```json
{
  "train_start": "2024-01-01T00:00:00Z",
  "train_end": "2025-01-01T00:00:00Z",
  "holdout_start": "2025-01-01T00:00:00Z",
  "holdout_end": "2025-07-01T00:00:00Z",
  "skipped_timeframes": {"1d": "Daily bars cannot keep the source strategy's intraday entry session"},
  "visibility_sources": [],
  "selected_timeframe": "15m",
  "selection_reason": "The 15m default set has training UPI 1.6, all four sub-periods positive and 180 closed trades.",
  "frozen_trial": "tune-1",
  "parameter_grid": {"0:period": [8, 10, 12, 14, 16]}
}
```

| Field | When written and frozen |
| --- | --- |
| `train_start`, `train_end`, `holdout_start`, `holdout_end` | Written after checking coverage and before the first `screen`; frozen by the first `screen`. |
| `skipped_timeframes` | Excluded timeframes and reasons filled before the first `screen`; frozen by the first `screen`. |
| `visibility_sources` | Before the first `screen` fill in the different source names whose visibility time must be recorded, an empty array when there is no extra source. Frozen by the first `screen`. |
| `selected_timeframe`, `selection_reason` | Written after default screening of all usable timeframes is done; frozen by the first `tune`. |
| `frozen_trial` | Written after training comparison and before submitting the primary holdout; frozen by the first `holdout`. |
| `parameter_grid` | Declare the discrete values of each axis before neighborhood trials, used to audit adjacent levels. |

Submit a JSON object with the `plan` argument of `research_plan` or `banbot research plan RUN_DIR PLAN.json`. Use `experiment` to update the plan and `trials` to submit explicit trials. Each row declares one trial with `id`, `phase` and `config`. Config overrides load in the order base config, trial config. Times use explicit RFC 3339 UTC, and the database and snapshots stay in the private base config. The example is a single-row skeleton.

```json
{"trials":[
  {
    "id": "screen-15m",
    "phase": "screen",
    "config": {
      "time_start": "2024-01-01T00:00:00Z",
      "time_end": "2025-01-01T00:00:00Z",
      "pairs": ["BTC/USDT:USDT"],
      "run_policy": [
        {"name": "ResearchStrategy", "run_timeframes": ["15m"]}
      ]
    }
  }
]}
```

Submit the probe with `trials`. When `bt_slippage_bps` is omitted the protocol's `probe_slippage_bps` is used. Generate tuning rows by trial ID with `tuning`, whose values are per-policy arrays of parameter overrides, for example `{"tune-1":[{"period":12}]}`. Finish default screening and record the selected timeframe first; after tuning write the frozen trial and set `holdout: true` and the optional `prefix_end` to generate subsequent trials.

1. `screen` uses the same training window, symbols and execution settings. Omit `params` so the strategy factory supplies defaults. After finishing all usable timeframes write `selected_timeframe` and `selection_reason`.
2. `tune` uses the selected timeframe and the same training window. Adjust a few real parameters at a time, giving priority to influential axes. Estimate the upper limit of parameter sets by `rating.trades_per_group` and judge sample confidence by `rating.min_trades`. Declare local discrete values of each numeric axis with `parameter_grid`, for example `{"0:range_end_min":[135,140,145,150,155]}`, where `0` is the policy index. Fixing other parameters around the frozen set, check axis by axis the levels specified by `rating.neighbor_steps`. It counts as stable only when both sides have evidence and the target metric is positive. Mark as unproven when a level is missing, a predefined step is missing, or a boundary has only one side. Tested neighbors that are non-positive or undefined count as unstable. Look closely at training daily-equity subwindows, drawdown and single-trade concentration.
3. Write `frozen_trial` pointing to a completed `screen` or `tune` of the selected timeframe. Run `holdout` directly with the same parameters, symbols and execution settings. If holdout performance is poor, record the difference; the frozen record remains valid.
4. `stress` only raises `bt_slippage_bps` on the same holdout. `prefix` only shortens the end of the primary holdout. Write failed attempts and the reasons for reruns into the report.

`research_advance` preflights and submits one row or polls one task each time, saving `trials/<id>.json`. Repeated calls reuse the trial input, idempotency key and existing task ID. After receiving `running` or `timeout` you may call again, and on `failed` look at the original task log. After confirming a task is in a terminal state, you may submit separately a planning request `{"replace_failed":{"id":"old-trial","trial":{"id":"new-trial","phase":"original-phase","config":{}}}}`, where `config` holds the actual rerun configuration. The original record goes into `trial_history/` and still counts against the budget. The CLI calls `research advance RUN_DIR` with the workspace binary and waits for this task in the foreground.

After lowering the budget, closing a phase or changing candidate timeframes, if advancement says a planned row conflicts with the protocol, you may submit separately `{"withdraw":{"id":"screen-15m","reason":"the current protocol removes this timeframe"}}`. MCP puts this object into `plan`, and the CLI takes it as `PLAN.json`. Withdrawal requires that the row was never submitted and has no trial record; when there is only a preflight record it must also be recovered with the original idempotency key. On success the original row and reason go into `matrix-withdrawals.json`, the trial slot is released and the ID can be planned again. Before advancing again check later plans that depend on the row.

The research kit executes discrete candidates within budget using an explicit matrix, and every trial has ordinary backtest artifacts. Banbot's native `submit_optimize` / `get_optimize_trials` supports TS grid, sampling and rolling windows; see `bandoc/zh-CN/guide/hyperopt.md` and `kb/skills/banbot-optimize_en.md`. Its sampler loss/picker ranking must be distinguished from full daily-equity UPI, and trial snapshots may also lack signals. For ordinary matrices use `compare_backtests` to help compare, `get_backtest_signals` to read signals, and `compare_backtest_results` for deterministic full-window comparison of the same config. Truncation consistency across different end points is verified by `research_audit`.

Before the first fill of a short run, check the frozen wallet currency, initial equity and leverage against the effective config and the account's initial equity receipt. If the strategy sizes or controls risk on equity, also recompute the first order quantity. When template defaults are found overriding frozen values, archive the old results, correct the config and rerun from the probe.

### Default timeframe screening

After completing the probe and market coverage checks, start optimize and submit a plan containing `experiment` and `screen: true`. State in advance in `skipped_timeframes` why a timeframe is incompatible with physical matching or sessions. The generator reuses existing screen or probe configs and drops explicit parameters. When the probe reduced symbols or execution settings, specify the complete trial config with `base`. First verify training symbols, reference legs and fee coverage.

After advancing the screening trials, read full training window metrics, concentration and four rebased UPI segments with `research_summary` or `banbot research summary RUN_DIR`. The four segments are for comparing training trials. Use `summary --registered RUN_DIR...` to summarize registered metrics by run ID. Write `selection_reason` from the target value, segments, order support and strategy clock, then submit the tuning matrix.

## Frozen revalidation

When the primary holdout is done and optimize is still running, choose extra walk-forward windows by coverage and the protocol's `revalidation_min`. Prefer later windows or different symbols with local coverage. Each window's sample is measured by `holdout_months` and `rating.min_trades`. Windows of the same symbol do not overlap each other or training, primary holdout and other revalidations. Frozen parameters, timeframe and cost settings follow the primary holdout. Label the time direction of historical lookback windows, and note that same-period cross-symbol windows may be correlated. The report lists symbol, start and end, return, trade count and UPI per window, gives the UPI median and worst value, and marks negative, undefined and low-sample windows. A non-positive worst window fails stability. When there are not enough qualifying windows, list the windows executed and the coverage limits and mark stability low confidence.

Register with the `plan` of `research_revalidate` or `banbot research revalidate RUN_DIR PLAN.json`. Omitting the plan argument advances once. Reruns use the original plan and task IDs. Revalidation executes in the original workspace and artifacts go into `revalidation/trials/`.

The example below assumes the primary holdout ID is `holdout` and the frozen market snapshot contains the two symbols shown. The revalidation record includes the plan and the digest binding it to the primary holdout.

```json
{
  "primary_trial": "holdout",
  "windows": [
    {
      "id": "btc-later",
      "pairs": ["BTC/USDT:USDT"],
      "time_start": "2025-07-01T00:00:00Z",
      "time_end": "2026-01-01T00:00:00Z"
    },
    {
      "id": "eth-concurrent",
      "pairs": ["ETH/USDT:USDT"],
      "time_start": "2025-01-01T00:00:00Z",
      "time_end": "2025-07-01T00:00:00Z"
    }
  ]
}
```

## Costs and UPI

The TS result `detail.json` contains `orderNum`, `totProfitPct`, `showDrawDownPct`, `totFee`, `ulcerIndex`, `ulcerPerformanceIndex`, `ulcerSource`, `dailyEquity`. MCP `get_backtest_summary.data.detail` returns the report from the same source. Portfolio level uses `daily_equity`; the grouped `daily_order_equity` is for attribution only. UI is the RMS (percentage points) of daily net value drawdown from the cumulative high-water mark, and UPI is CAGR minus the annualized risk-free return, divided by UI. The engine uses UTC day ends and the starting net value, annualizes on 365.2425 days, with Rf=0. When UI=0, UPI is null; negative values are kept. Zero equity after liquidation is kept per the engine's convention. For definitions and boundaries see `doc/ulcer_metrics_sources.md` in the Banbot source.

`maxDrawDownPct` / `maxDrawDownIntrabarPct` are the true maximum drawdown, used for risk assessment; `showDrawDownPct` is the drawdown on downsampled chart points, deliberately used to assess long-term overall stability; the two serve different purposes, each is kept and neither replaces the other.

`bt_slippage_bps` is the one-sided adverse slippage of market/stop orders, and `bt_net_cost` is the execution delay in seconds. Set `refine_tf` inside the corresponding strategy's `run_policy` item. A short run verifies from the effective strategy config and the physical bars used by actual fills the refine timeframe, the fallback on missing bars and the same-moment event order. The `exitFee` in TS `orders.csv` has the separately listed `funding` stripped out, and `totFee` = fees + signed funding. `bt_funding_apr: 0` turns off the approximate rate; historical funding may still appear. Cost stress should change one cost factor within the same config and compare actual fees and fill prices.

Perform the general audit, prefix and slippage comparisons per [fill and delivery verification](audit.md), then add strategy signal evidence.

## Result file conventions

The main files are generated step by step through initialization, trials, delivery and cleanup.

```text
run_dir/
├── run.json                   # research init writes the run manifest and frozen input digests.
├── protocol.json              # protocol, deviations and adjustment history.
├── stages.json                # stage status and operation history.
├── source.md                  # research init copies and freezes the external strategy source file.
├── conversion.md              # the agent records conversion mapping, adaptation and coverage evidence.
├── compile.log                # the agent saves build diagnostics to this file.
├── backtest.md                # the agent records short-run results and diagnosis.
├── experiment.json            # training, holdout and selection protocol.
├── matrix.json                # trial rows executed in order.
├── matrix-withdrawals.json    # records time, reason and original trial row when withdrawn.
├── trials/                    # main matrix tasks, inputs and summaries.
├── revalidation/              # the agent creates the frozen revalidation directory.
│   ├── plan.json              # the agent fills in the primary holdout ID and revalidation windows.
│   └── trials/                # frozen revalidation tasks, inputs and summaries.
├── audit.json                 # per-trial audits and prefix, slippage comparisons.
├── execution-evidence.json    # primary holdout fill evidence.
├── report-evidence.md         # verification table linked by the report.
├── metrics.json               # main matrix, frozen revalidation and deviations.
├── metrics-registration.json  # metrics and rating after acceptance.
├── suspicion.json             # flags and rating.
├── report.md                  # the agent writes the delivery report.
├── pruned.json                # receipt saved when pruning is applied.
└── workspace/                 # research init creates the private Go project.
    ├── strategy.go            # research init writes the template, the agent implements the strategy.
    ├── main.go                # research init writes the program entry point.
    ├── build.sh               # research init writes the build script.
    ├── banbot                 # the workspace binary is published after build.sh succeeds.
    └── data/                  # research init creates the private data directory.
        ├── config.yml         # research init writes the private base config.
        ├── markets.json       # research init copies the frozen market snapshot.
        └── backtest/          # the Banbot backtest engine writes trial results.
```

After completion and registration, preview with `research_prune_preview` or `banbot research prune RUN_DIR`. Use `research_prune` or add `--apply` to clean the verified workspace binary and compress audited large signal and visibility logs not referenced by reports. A pending receipt is written first, then digests and compression results are verified, and it can be reapplied after interruption. Acceptance supports reading order, signal and visibility evidence from adjacent `.gz` files.

The unified engine output of factor / statistical arbitrage is `run/run.json` plus event / equity records, whose convention is determined by the execution mode and completeness. The current checker and automatic summary extractor have verified TS `detail.json` and `orders.csv`. When expressing multiple legs with TS primitives, reuse that pipeline directly. When choosing the unified engine, add an adapter for the real ledger/NAV and verify portfolio-level UPI and fill cost evidence; do not treat the number of weight rebalances as the number of real orders.

## Duration-matched random benchmark

The optional Python analysis extension `random_entry_baseline.py` takes a UTC Banbot time-series `orders.csv[.gz]`, plus `symbol,time_ms,open,close` and an optional `symbol,time_ms,rate` CSV exported from read-only market data. Funding time is the actual settlement UTC milliseconds. Market input must cover the hourly grid of the complete trial window. The closing fill uses the close of the last bar before the end time. Actual and random entries use the same price grid, one-sided slippage and the order-implied fee rate. Each trade's amount is fixed at the original entry notional, and funding applies to that amount and the position direction; missing rates are not filled, and coverage is given in the report. Each trade keeps its symbol, direction, original holding duration and intraday clock. Trades in the same entry time bucket are shifted by whole days together. Each bucket independently samples uniformly a date with usable end point market data, including the original date.

```sh
python3 -B path/to/random_entry_baseline.py \
  --orders orders.csv --bars ohlc.csv.gz --funding funding.csv.gz \
  --start 2025-01-01T00:00:00Z --end 2025-07-01T00:00:00Z \
  --step-ms 3600000 --cohort-ms 3600000 --slip-bps 2 \
  --draws 9999 --seed 701 --output monte_carlo.json
```

With the observed net collateral-currency profit and loss on the same grid as the statistic, it outputs the one-sided `(times above or equal to the observed value + 1) / (number of draws + 1)`, random distribution quantiles, trade count, bucket count and number of shiftable dates. Each draw and the observed ledger separately drop their own largest positive one or three trades. Differences between original fill profit and loss and grid estimates should be disclosed too. The null hypothesis of this test is that, given fill direction, size and holding duration, alternative entry dates are exchangeable. Serial correlation across buckets, market state, available balance and compounding may affect the interpretation. Random orders may overlap, so one cannot infer that the whole portfolio could be replayed with the original wallet. Record preprocessing, input hashes and seed, and cite the count including the observed value of Phipson and Smyth (2010, DOI 10.2202/1544-6115.1585).

Start and end must align with the UTC price grid. `input_sha256` in the JSON corresponds to the order, market and optional funding files actually read, computed from the original file bytes for compressed input. Record the first and last settlement time and gaps of funding per symbol; the physical coverage boundary can be checked for millisecond offsets with a slightly wider read-only diagnostic window, while profit and loss is still included by actual settlement time and `(entry, exit]`. When a read-only end point query returns no data, record the missing bar, and when switching to a coarser grid use the same grid for observed and random.

Freeze the candidate and test plan first. Report separately the primary holdout, the time-non-overlapping independent forward window, cost stress, recomputation without the largest winner, and each window's same-grid one-sided p value and actual shiftable dates. Register fixed-symbol transfer groups and time revalidation separately. Results with few trades, missing levels or funding, or almost no shiftability must state confidence, and not tested, not assessable and failed are registered separately. Being positive in both windows is only used to select candidates for deeper verification. The overall judgment considers sample size, independent time windows, costs, winner concentration and a multiple-comparison convention agreed in advance.

To aggregate joint pass counts across windows and matched random entries, register per window by the three pre-registered time segments the UTC start and end, closed trade count, baseline and stressed net return and UPI, net return without the largest winner, and raw and corrected p values. Distinguish exploratory leads screened out by the pipeline from formal tests. Candidates already eliminated on window length, trade count or cost thresholds may end review, with the random benchmark still registered as not tested. Order reshuffling and profit and loss resampling only describe the path sensitivity of a given ledger; random entry must revalue the prices and costs of entry dates while matching direction, size and holding duration.
