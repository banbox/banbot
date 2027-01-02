---
name: banbot-troubleshoot
description: "Decision tree for Banbot connection, permission, data, build, reconciliation and kill-switch problems."
metadata:
  version: "0.4.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot troubleshooting decision tree

First say "let me check, it is roughly an xx problem", then rule things out item by item below. Change only one thing per step. When an error carries a `next` field, follow it first.

1. No tools at all: client not restarted → restart; not configured → `banbot-connect`; `./bot mcp doctor` reports an error → follow its hint.
2. 401: wrong or expired token or password. Have the user go back to the "Connect AI" page and generate a new sentence; do not try to read the user's token file. 403: access level too low or account not authorized, and a read-only user cannot write; tell the user which level is needed and where to change it, do not change it for them. When a live write or approval request is refused, have the user run the read-only `./bot mcp status` to see what is missing (a paired key needs an approval rule naming `agent:*` or `agent:<id>`).
3. Origin rejected: browser-style requests carrying an Origin are rejected by the MCP port; this is normal protection, so use the AI client's stdio/HTTP configuration instead of connecting directly from a web page.
4. Cannot connect / port: confirm the process is running, the port is not taken (research HTTP defaults to 8001, live uses the port configured for the dashboard), and the address is `127.0.0.1`; remote access must go through an HTTPS proxy.
5. Token expired: same as item 2; pairing codes are single-use, generate a new one once expired.
6. Empty strategy list: the executable was built without the strategies, or `--project-dir` is wrong. Have the user rebuild in the strategy project and reinstall with the same binary; check with `doctor --strategy <name>`.
7. Data gaps: find the gap range with `get_data_coverage`, suggest `submit_data_download` (first per `banbot-risk-confirm`), confirm completion with `get_task`, then rerun.
8. Build failure: explain the original `build` error to the user in one sentence and locate the file and line; before changing source read `get_strategy_source`; saving must carry the original digest, and both saving and building need write access enabled.
9. Reconciliation unknown: exchange data temporarily unreadable or order status unknown, mostly network or rate limiting; wait a minute or two and reread, do not place the order again; if it persists, have the user look at the reconciliation page in the dashboard and check the exchange manually if necessary; do not close or top up orders yourself.
10. Kill switch tripped: stop first, report "the emergency stop is on, reason xxx" (`get_kill_switch`), do not lift it yourself; after the cause is removed the user lifts it in the dashboard.
11. Rate limit / idempotency conflict: wait and retry; `conflict` means the same key has different parameters, so use a new key and restate again.
12. If nothing works: give the user a short summary (symptom, what has been ruled out, key log lines) and suggest providing a `tail_log` excerpt when asking for help, making sure it contains no token.
