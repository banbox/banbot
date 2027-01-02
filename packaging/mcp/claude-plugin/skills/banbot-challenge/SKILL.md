---
name: banbot-challenge
description: "Adversarial review of a Banbot backtest or research conclusion: what would overturn it, checked from the run card, orders and data."
metadata:
  version: "0.4.1"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot adversarial review

Goal: before the user trusts a backtest or research conclusion, actively look for evidence that could overturn it. Read-only: do not change code or parameters and do not submit new tasks; if more experiments are needed, list them and let the user decide. Give a one-sentence verdict first, then the checklist.

First write down the conclusion under review and the task IDs it rests on, then check item by item with `get_backtest_summary` (including `run_card` and `distortionWarnings`), `get_backtest_orders`, `get_backtest_signals`, `get_kline`, `get_data_coverage` and `compare_backtests`. Mark each item "pass / doubtful / cannot verify" and state where the numbers come from.

1. Distortion warnings: are there unaddressed `distortionWarnings` or `warnings` on the run card.
2. First-trade reconciliation: do the first entry and exit match the candles; did the fill come after the signal, and was any data used that was not yet known at the time.
3. Data: are there gaps in the period; was the symbol list picked by later performance (only symbols that survived to today remain).
4. Costs: are fees, slippage and funding rates set and realistic; how far is `zero_cost` from the actual profit (estimate). Does the conclusion still hold with costs doubled.
5. Concentration: how much is left in `without_top` after removing the most profitable symbols or trades (estimate).
6. Sample: are there enough trades; is the lower bound of `sharpe_interval` above 0; was only one market stretch examined to save effort.
7. Selection bias: how many parameter sets and versions were tried in total, and is the chosen one just the luckiest; is there a period that was never used for tuning.
8. Comparability: between compared experiments, does only one of `strategy_source.hash`, `config_hash`, `data.symbols_hash` and the time range differ.

Output: verdict (holds up / insufficient evidence / does not hold); the three weakest points; what observation would overturn it; suggested follow-up experiments (each changing only one thing). Write "missing" for missing numbers; do not estimate them.
