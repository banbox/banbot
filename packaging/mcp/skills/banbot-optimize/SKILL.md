---
name: banbot-optimize
description: "Plan and review Banbot parameter searches, optimization trials, rolling windows, and out-of-sample robustness."
metadata:
  version: "0.4.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot optimization

If no Banbot tools are visible, follow `banbot-onboarding` and `banbot-connect`. Submitting an optimization is a write: restate the parameter ranges and trial budget and confirm with `banbot-risk-confirm`. Before using results on a live account follow `banbot-deploy-check`.

1. Use `get_strategy_params` to check parameter types, bounds and defaults. Begin with a small domain informed by strategy semantics. Record the baseline, objective, costs, warmup, sample budget and minimum trades before selection.
2. Use a small grid for discrete combinations and a bounded sampler for larger spaces. When the registry exposes `submit_optimize`, submit with an idempotency key and track the returned task ID. Otherwise use the Optimize workbench. Wait for completion, then read the trial table or `get_optimize_trials` when available.
3. Inspect nearby settings on the heatmap. Unrun, failed and no-trade trials require separate interpretation. Favor a range of stable parameters with enough trades and tolerable drawdown across market regimes.
4. Use rolling optimization when parameters are periodically reselected. For each window report the training and test dates, selected parameters, new trades and out-of-sample metrics. Label cumulative metrics accordingly. Train exclusively on earlier data and keep a final holdout out of tuning.
5. Apply the result checks of `banbot-research` to the chosen setting. Check performance across costs, instruments and time windows. Report trial count, task IDs and concentration of gains. Preserve the baseline if results are sensitive to isolated settings or small samples.
