---
name: banbot-live-ops
description: "Review Banbot live status, risks, orders, and logs with an authorized live connection. Follow the operator approval workflow for live changes."
metadata:
  version: "0.1.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Live diagnostics require a separately configured, authorized live MCP connection. The packaged server serves local read-only research. If no authorized live connection is available, ask the operator to provide the diagnostic results.

# Banbot live operations

1. Verify the bot and selected account with `get_bot_info`. Read `get_exec_status`, `get_risk_summary`, `list_orders` and `tail_log` in that order. Record timestamps, health and exposure, and cite order IDs.
2. Use read tools by default. For an authorized write, include a fresh `idempotency_key` and request the preview with confirmation omitted. Review the account, affected orders, notional and requested parameters with the operator. In the browser only the operator uses the confirmation card. For an external MCP client, wait for explicit human approval before repeating the exact preview arguments and same key with `confirm: true`.
3. Treat unknown account or insufficient level as an authorization failure. A NoTrade account and a factor-only Hub robot without an order manager cannot execute trade requests. A Hub consumer without credentials cannot inspect private exchange data. A rate limit means the request must wait. An idempotency conflict means the same key was used with different parameters. Never bypass these checks.
4. After a confirmed operation, verify the recorded audit entry and current order or account state. Keep credentials and raw private configuration out of prompts, results and reports.
5. Scripts on a live node are read with `list_scripts`, `get_script` and `get_script_runs` when the script tools are exposed. Activating, rolling back or disabling one follows `banbot-script-ops`: a `trade` script on a real account is blocked, and approval-required changes need the operator in the dashboard.
