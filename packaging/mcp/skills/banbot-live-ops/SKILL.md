---
name: banbot-live-ops
description: "Review Banbot live status, risks, orders, and logs. Follow the operator approval workflow for live changes."
metadata:
  version: "0.4.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot live tools come from a `banbot-live-<name>` server and fleet tools from `banbot-fleet`. If they are not available, follow the banbot-onboarding and banbot-connect skills. Every write follows banbot-risk-confirm; real-account approvals are made by the human in the dashboard.

# Banbot live operations

If no live tools (`get_bot_info`) are visible, follow `banbot-onboarding` and `banbot-connect`. Real-account writes are off by default (`api_server.mcp.allow_real_account`) and approvals are made by the human in the dashboard; follow `banbot-risk-confirm` for every write, including its kill-switch rule, and `banbot-daily-check` for routine inspection. When several Banbot servers are connected, pick the right one with `banbot-router`.

1. Verify the bot and selected account with `get_bot_info`. Read `get_exec_status`, `get_risk_summary`, `list_orders` and `tail_log` in that order. Record timestamps, health and exposure, and cite order IDs.
2. Use read tools by default. `close_order`, `close_all_orders`, `force_enter`, `set_job_params`, `set_job_enabled` and `set_trading_switch` never execute on your call: each only files an approval request for the dashboard. There is no chat or client-side way to approve it; never send `confirm` (`confirm: true` is rejected for every caller).
   - Restate the request as in `banbot-risk-confirm`, then call the tool with a fresh `idempotency_key`. The reply carries `confirmation_required`, `approval_id`, `approval_url` (a path under `/dash/approvals` on that robot's dashboard), `expires_at_ms` and `preview`.
   - Show the preview (account, affected orders, notional, parameters) and the link. An administrator of the same account, other than the requesting user, must review it in the dashboard and approve or reject it with their own password within two minutes.
   - While waiting, poll `get_operation` with the `approval_id`. Repeating the same arguments and key returns the same request; do not file another with a new key.
   - `succeeded`: verify as in step 4. `dispatching`: keep polling. `rejected`: stop and do not refile. `expired` or `stale` (the targets or exposure changed): nothing was sent; say so, re-read the state and file a new request with a new key only if the operator asks again. `failed`, `partial` or `unknown`: do not retry; check orders and the audit log and hand the result to the operator.
   - `trip_kill_switch`, `refresh_wallet` and `start_trade_download` take effect immediately without an approval, so get the operator's agreement before calling them. For the last two, a logged-in user needs the `operate` or `admin` account role, which a login that may file approval requests does not have; a paired key needs level operate or higher and is rate limited.
3. Treat unknown account or insufficient level as an authorization failure. A NoTrade account and a factor-only Hub robot without an order manager cannot execute trade requests. A Hub consumer without credentials cannot inspect private exchange data. A rate limit means the request must wait. An idempotency conflict means the same key was used with different parameters. Never bypass these checks.
4. After an approved operation, verify the recorded audit entry and current order or account state. Keep credentials and raw private configuration out of prompts, results and reports.
5. Scripts on a live node are read with `list_scripts`, `get_script` and `get_script_runs` when the script tools are exposed. Activating, rolling back or disabling one follows `banbot-script-ops`: a `trade` script on a real account is blocked, and approval-required changes need the operator in the dashboard.
