---
name: banbot-research
description: "Review Banbot strategy parameters and data coverage, plan backtests, and compare research results and assumptions."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot research

If no Banbot tools are visible, follow `banbot-onboarding` and `banbot-connect` first. Explain results to non-technical users in plain language, conclusion first. Treat submissions, downloads and cancellations as writes: restate and confirm them with `banbot-risk-confirm`. Pick servers with `banbot-router`.

1. Call `get_kb` for the relevant engine (`ts`, `factor`, or `statarb`). Use `list_strategies` and `get_strategy_params` to establish strategy and parameter definitions. Use preflight diagnostics for factor run configuration.
2. Check symbols, source, timeframe, schema, and coverage using `get_data_coverage` and `get_series_schema`. Pass timestamps as Unix milliseconds and report the timezone for display. Use `query_series` to inspect representative pages. Custom fields carry their original types. A missing field or NULL indicates unavailable data and should never be interpreted as a numeric zero.
3. Run `backtest_preflight` on credential-free inline YAML. It is laid over the workspace configuration, so omit `database` (never ask the user for `database.url`) and anything the workspace already sets. Resolve data gaps, declare warmup before evaluation, and record exchange, fee, slippage, funding and capital assumptions when applicable. Compare results with the same costs and metric definitions.
4. Submit once with `submit_backtest` and an `idempotency_key`. Poll `get_task` with the returned task ID. Reuse the key and identical arguments when retrying a submission. After successful completion read `get_backtest_summary` (metrics, warnings, run card; add `include` only for the series or breakdowns you need). A failed task states its cause in `failure`.
5. Compare task IDs using `compare_backtests` when available, or compare the summaries and their input snapshots. Evaluate the selected settings on a later untouched window. Report task IDs, periods, costs, drawdown, sample size and any missing metrics.
6. Before reporting a result, run the result checks below. For an adversarial second look use `banbot-challenge`.
7. For quick questions that need no backtest, such as rankings or indicator scans, write a short `research` script instead. Follow `banbot-script-write`, read the `script` knowledge topic, and trial it with `script_run` on a stated `asof_ms`. Note that scripts read local data only, so fill gaps with a download task first.

## Result checks

These apply to every backtest, optimization or comparison you report.

1. Ask before running when the market or instruments, the time range, or the cost assumptions (fee, slippage, funding) are given neither by the user nor by the config. Do not pick them silently.
2. Reconcile the first trade. Take the first entry and its exit from `get_backtest_orders` and compare with `get_kline` or `query_series` around those times: price inside the bar, fill after the signal, side, amount and fee as configured. A mismatch stops the analysis until explained.
3. Read the run card (`run_card` in `get_backtest_summary`): quote the Sharpe interval (`sharpe_interval`), the zero-cost and without-top figures (both marked as estimates, not re-runs), and act on `warnings` and `distortionWarnings` first. An interval that spans zero, or profit that disappears without the top symbols or trades, means the evidence is weak. A missing figure carries a `reason`; report it as missing.
4. Report a bad result as it is. Do not change parameters, window, instruments or costs and rerun on your own to make it look better; propose the change and let the user decide.
5. Change one thing per controlled comparison. Use the run card's `strategy_source.hash`, `config_hash` and `data.symbols_hash` to verify what really differs.
6. End the conclusion with what would overturn it: the observation, window or cost level that would show it is wrong.
