---
name: banbot-daily-check
description: "Run the daily Banbot inspection (equity, risk, abnormal orders, reconciliation, logs, data gaps) and write the daily report."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot live tools come from a `banbot-live-<name>` server and fleet tools from `banbot-fleet`. If they are not available, follow the banbot-onboarding and banbot-connect skills. Every write follows banbot-risk-confirm; real-account approvals are made by the human in the dashboard.

# Banbot daily check

Goal: in 3 minutes tell the user "everything is fine today / here is what needs attention". Read-only, no write operations at all. Give a one-line verdict first, then the details.

1. Connectivity: on the live server, `get_bot_info` (running state, account); the research server does not need it. With several bots, call `list_nodes` first and check each one (or use `get_fleet_overview`).
2. Equity and risk: `get_balance`, `get_risk_summary`, `get_exec_status`; read `get_kill_switch` when the kill switch tool exists. Record total equity, leverage/exposure and any risk alerts.
3. Abnormal orders: use `list_orders` to find orders unfilled for a long time, rejected, or missing a stop-loss; for suspicious ones use `get_order_detail` and `get_order_lifecycle` to see what happened.
4. Reconciliation and entry gate: look at the reconciliation status in `get_exec_status`; `entry_gate.allow_open` being false means new entries are refused (`reasons` gives why: turned off by the operator, loss circuit breaker, maintenance margin, order-rate circuit breaker). Report it as it is and do not reopen it for the user; on unknown states or differences follow `banbot-troubleshoot`, and do not correct anything yourself.
5. Logs and notifications: `tail_log` for recent errors; `query_audit` for unusual remote operations; `list_operations` for pending approvals (remind the user to handle them in the dashboard).
6. Data gaps: on the research server, `get_data_coverage` checks whether recent data for the main symbols is continuous; if there are gaps only suggest a download, and downloads follow `banbot-risk-confirm`.
7. Write the daily report, template:
   - Verdict: normal / needs attention / needs action now (one sentence)
   - Equity and risk: total equity, change since yesterday, exposure, risk level
   - Orders: new today, filled, abnormal (with order numbers)
   - Reconciliation and logs: whether consistent, key errors
   - To-dos: what the user needs to do (at most 3, by importance)
   - Sources: tools used and timestamps
8. State plainly "cannot read" for uncertain data and do not fill in numbers; a missing field is not 0.
