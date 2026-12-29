---
name: banbot-review
description: "Review Banbot trading results: orders, performance, attribution and comparison with backtests."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot live tools come from a `banbot-live-<name>` server and fleet tools from `banbot-fleet`. If they are not available, follow the banbot-onboarding and banbot-connect skills. Every write follows banbot-risk-confirm; real-account approvals are made by the human in the dashboard.

# Banbot review

Goal: answer "did we make or lose money over this period, why, and how far is it from the backtest". Conclusion first, then evidence.

1. Set the scope: which bot/account and which time period (Unix milliseconds; state the timezone when showing it to the user). Ask first if the scope is unclear.
2. Performance: `get_performance` (grouped by symbol or by day/week/month) for profit and loss, win rate and drawdown; `list_orders` for details, citing order numbers.
3. Attribution: split by symbol, direction, time of day and strategy job (`list_strat_jobs`), and point out the two or three biggest contributors and drags; for losing orders use `get_trade_diagnostics` and `get_order_lifecycle` to see whether it was signal, slippage, fees or a stop-loss trigger.
4. Compare with the backtest: on the research server `list_backtests`, `get_backtest_summary` for the same strategy and timeframe backtest; compare with costs and periods on the same basis, and explain differences item by item as "fees/slippage, fill price, sample size, market phase". Do not call a short-sample difference a strategy failure.
5. Output: conclusion (how much made or lost, one sentence); three main causes; one suggestion (keep watching / tune and backtest separately / pausing needs the user's decision). Any suggested write operation goes through `banbot-risk-confirm`, and parameter optimization goes through `banbot-optimize`.
6. State missing data and insufficient samples clearly; do not extrapolate.
7. On the backtest side, read the run card (`run_card` of `get_backtest_summary`) per the result checks of `banbot-research`; state in the conclusion what would overturn it.
