---
name: banbot-factor-research
description: "Research Banbot factor and statistical-arbitrage strategies: data, preflight, backtests, interpretation and robustness."
metadata:
  version: "0.4.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot factor research

For users unfamiliar with factors: first say "I will find indicators with predictive power first, then see whether combining them makes money".

1. Read the knowledge: `get_kb` for `factor` (and `statarb` when needed); use `list_strategies` and `get_strategy_params` to see existing factor strategies and parameters.
2. Data: `get_data_coverage` and `get_series_schema` to confirm symbols, timeframes and fields; custom fields may be NULL and are not 0. Fill data gaps first (`submit_data_download`, per `banbot-risk-confirm`).
3. Preflight: `backtest_preflight` validates the factor configuration, warmup and cost assumptions; explain and fix each issue.
4. Backtest: `submit_backtest` with a new `idempotency_key`, poll with `get_task`, read results with `get_backtest_summary`.
5. Explain the results: say in plain language "which factors/symbols the returns come from, how large the drawdown is, how high the turnover is"; do not look only at total return. Use `compare_backtests` for several versions.
6. Robustness: keep the most recent stretch of data that was not used for tuning as a test; look at different costs, symbols and time windows; for parameter search see `banbot-optimize`.
7. Before reporting, follow the result checks of `banbot-research`: ask first about a missing market, period or cost; reconcile the first entry and exit; report bad results as they are and do not change parameters and rerun on your own; change only one thing per controlled comparison; state in the conclusion what would overturn it.
8. Before going live, go through `banbot-challenge` and `banbot-deploy-check`.
