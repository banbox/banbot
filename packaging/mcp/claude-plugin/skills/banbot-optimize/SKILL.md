---
name: banbot-optimize
description: "Plan and review Banbot parameter searches, optimization trials, rolling windows, and out-of-sample robustness."
metadata:
  version: "0.1.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

With the packaged read-only research server, use the available read tools. For submission, cancellation, downloads, and other writes, ask the user to run the action in Banbot and provide the resulting task ID or output before continuing.

# Banbot optimization

1. Use `get_strategy_params` to check parameter types, bounds and defaults. Begin with a small domain informed by strategy semantics. Record the baseline, objective, costs, warmup, sample budget and minimum trades before selection.
2. Use a small grid for discrete combinations and a bounded sampler for larger spaces. When the registry exposes `submit_optimize`, submit with an idempotency key and track the returned task ID. Otherwise use the Optimize workbench. Wait for completion, then read the trial table or `get_optimize_trials` when available.
3. Inspect nearby settings on the heatmap. Unrun, failed and no-trade trials require separate interpretation. Favor a range of stable parameters with enough trades and tolerable drawdown across market regimes.
4. Use rolling optimization when parameters are periodically reselected. For each window report the training and test dates, selected parameters, new trades and out-of-sample metrics. Label cumulative metrics accordingly. Train exclusively on earlier data and keep a final holdout out of tuning.
5. Check performance across costs, instruments and time windows. Report trial count, task IDs and concentration of gains. Preserve the baseline if results are sensitive to isolated settings or small samples.
