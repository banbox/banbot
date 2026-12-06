---
name: banbot-research
description: "Review Banbot strategy parameters and data coverage, plan backtests, and compare research results and assumptions."
metadata:
  version: "0.2.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot research

If no Banbot tools are visible, follow `banbot-onboarding` and `banbot-connect` first. Explain results to non-technical users in plain language, conclusion first. Treat submissions, downloads and cancellations as writes: restate and confirm them with `banbot-risk-confirm`. Pick servers with `banbot-router`.

1. Call `get_kb` for the relevant engine (`ts`, `factor`, or `statarb`). Use `list_strategies` and `get_strategy_params` to establish strategy and parameter definitions. Use preflight diagnostics for factor run configuration.
2. Check symbols, source, timeframe, schema, and coverage using `get_data_coverage` and `get_series_schema`. Pass timestamps as Unix milliseconds and report the timezone for display. Use `query_series` to inspect representative pages. Custom fields carry their original types. A missing field or NULL indicates unavailable data and should never be interpreted as a numeric zero.
3. Run `backtest_preflight` on credential-free inline YAML. Resolve data gaps, declare warmup before evaluation, and record exchange, fee, slippage, funding and capital assumptions when applicable. Compare results with the same costs and metric definitions.
4. Submit once with `submit_backtest` and an `idempotency_key`. Poll `get_task` with the returned task ID. Reuse the key and identical arguments when retrying a submission. Read `get_backtest_summary` after successful completion.
5. Compare task IDs using `compare_backtests` when available, or compare the summaries and their input snapshots. Evaluate the selected settings on a later untouched window. Report task IDs, periods, costs, drawdown, sample size and any missing metrics.
6. For quick questions that need no backtest, such as rankings or indicator scans, write a short `research` script instead. Follow `banbot-script-write`, read the `script` knowledge topic, and trial it with `script_run` on a stated `asof_ms`. Note that scripts read local data only, so fill gaps with a download task first.
