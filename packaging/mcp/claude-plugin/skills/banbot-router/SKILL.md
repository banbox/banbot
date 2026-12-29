---
name: banbot-router
description: "Choose the right Banbot server and tools (research, live, fleet) for the user's intent when several are connected."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot routing: which server and tool to use

First work out what the user wants to do, then pick the server; do not make the user deal with server names.

1. Route by intent. Backtests, data, strategies, optimization, factors, writing scripts → research server `banbot-research` (tool descriptions carry [research]). Orders, positions, balances, risk, logs, enabling/disabling trading, closing positions → live server `banbot-live-<name>` (tool descriptions carry [live]). Several bots viewed together, cross-bot comparison, overall risk → `banbot-fleet` (`list_nodes` first, then `get_fleet_overview`, `get_fleet_risk`, `list_fleet_orders`; if a tool is missing, fall back to reading each live server).
2. When several servers are attached: tell them apart by the server name a tool belongs to and the [research]/[live] in its description; if unsure, first ask the user "which bot do you mean", do not guess. Several live servers are told apart by name, and before a write you must restate which one and which account (see `banbot-risk-confirm`).
3. Read or write: read-only tools can be used directly; any tool that changes something (submitting a backtest, downloading data, saving a strategy, starting/stopping scripts, enabling/disabling trading, closing or opening positions, changing parameters) goes through `banbot-risk-confirm` first.
4. Common choices: for a backtest `backtest_preflight` then `submit_backtest` (`banbot-research`); for parameter search `submit_optimize` (`banbot-optimize`); whether today is normal `get_exec_status`, `get_risk_summary` (`banbot-daily-check`); order review `list_orders`, `get_trade_diagnostics` (`banbot-review`); writing scripts `script_run` (`banbot-script-write`).
5. When a tool error carries a `next` field, follow it; on `confirmation_required` follow step 4 of `banbot-risk-confirm`.
6. When a tool is missing, do not force it: tell the user "this bot does not currently offer this capability", explain why (level too low, not connected, older version), and point to `banbot-connect`.
7. When one question spans research and live (such as "how far are the backtest results from live"): read each side once, gather read-only, then compare (`banbot-review`).
