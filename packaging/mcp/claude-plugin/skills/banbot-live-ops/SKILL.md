---
name: banbot-live-ops
description: "Review Banbot live status, risks, orders, and logs. Follow the operator approval workflow for live changes."
metadata:
  version: "0.2.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot live tools come from a `banbot-live-<name>` server and fleet tools from `banbot-fleet`. If they are not available, follow the banbot-onboarding and banbot-connect skills. Every write follows banbot-risk-confirm; real-account approvals are made by the human in the dashboard.

# Banbot live operations

If no live tools (`get_bot_info`) are visible, follow `banbot-onboarding` and `banbot-connect`. Real-account writes are off by default (`api_server.mcp.allow_real_account`) and approvals are made by the human in the dashboard; follow `banbot-risk-confirm` for every write, including its kill-switch rule, and `banbot-daily-check` for routine inspection. When several Banbot servers are connected, pick the right one with `banbot-router`.

1. Verify the bot and selected account with `get_bot_info`. Read `get_exec_status`, `get_risk_summary`, `list_orders` and `tail_log` in that order. Record timestamps, health and exposure, and cite order IDs.
2. Use read tools by default. For an authorized write, include a fresh `idempotency_key` and request the preview with confirmation omitted. Review the account, affected orders, notional and requested parameters with the operator. In the browser only the operator uses the confirmation card. For an external MCP client, wait for explicit human approval before repeating the exact preview arguments and same key with `confirm: true`.
3. Treat unknown account or insufficient level as an authorization failure. A NoTrade account and a factor-only Hub robot without an order manager cannot execute trade requests. A Hub consumer without credentials cannot inspect private exchange data. A rate limit means the request must wait. An idempotency conflict means the same key was used with different parameters. Never bypass these checks.
4. After a confirmed operation, verify the recorded audit entry and current order or account state. Keep credentials and raw private configuration out of prompts, results and reports.
5. Scripts on a live node are read with `list_scripts`, `get_script` and `get_script_runs` when the script tools are exposed. Activating, rolling back or disabling one follows `banbot-script-ops`: a `trade` script on a real account is blocked, and approval-required changes need the operator in the dashboard.
