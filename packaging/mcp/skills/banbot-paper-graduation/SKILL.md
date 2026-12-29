---
name: banbot-paper-graduation
description: "Read-only checklist of whether a Banbot paper (dry_run) robot has proven enough; it reports and never starts, stops or promotes anything."
metadata:
  version: "0.4.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot live tools come from a `banbot-live-<name>` server and fleet tools from `banbot-fleet`. If they are not available, follow the banbot-onboarding and banbot-connect skills. Every write follows banbot-risk-confirm; real-account approvals are made by the human in the dashboard.

# Banbot paper trading graduation checklist

Goal: check whether a paper (`dry_run`) bot has run solidly enough. This checklist only reads and reports: it does not start, stop or change any bot or deployment, does not switch accounts or environments, and does not submit any task or request. Whether to move to the next step is decided and done by the user (see `banbot-deploy-check`).

Ask before starting: which bot and account, which backtest to compare against (task ID), and the minimum number of days running and minimum number of filled trades the user requires. Ask if not given; do not set the thresholds yourself.

Record each item as "pass / fail / cannot verify", stating for each which tool the data came from and at what time:

1. Identity: `get_bot_info` confirms it is running and is a paper bot; if not, stop and say so.
2. Duration and sample: `get_performance`, `list_orders` to see whether days covered and filled trades reach the user's thresholds.
3. First-trade reconciliation: for the earliest entry and exit orders, check price, time, quantity and fee with `get_order_detail`, `get_order_lifecycle` and `get_kline`.
4. Consistency with the backtest: `list_backtests`, `get_backtest_summary` for the same strategy and timeframe, comparing signal count, fill price deviation, fees and drawdown.
5. Orders and reconciliation: `get_exec_status` has no unknown; no orders that stay unfilled for long, are rejected, or lack a stop-loss.
6. Stability: `tail_log` shows no recurring errors; `query_audit` shows no unusual remote operations.
7. Risk control and alerts: `get_risk_summary`, `get_kill_switch`, `get_notification_status` show that limits are set and alerts can be delivered.

Output: a checklist, the failed and unverifiable items with the next step for each, and what would overturn the judgment "ready for the next step". Write "cannot read" for data that cannot be read, do not treat it as 0, and do not tick items on the user's behalf.
