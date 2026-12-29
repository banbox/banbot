---
name: banbot-risk-confirm
description: "Restate, explain impact and get explicit confirmation before any Banbot write; extra rules for real accounts, approvals and the kill switch."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot write confirmation: restate — impact — confirm

Use this routine for every operation that changes anything: submitting/cancelling tasks, downloading or maintaining data, deleting reports or source, starting/stopping deployments, saving or activating scripts, saving strategies, enabling/disabling trading, opening positions, closing positions, changing parameters, pre-authorization.

1. Restate: say in one sentence "what I am about to do", naming the target: which bot, which account (paper or real), symbol, direction, quantity, amount, stop-loss, version number. Amounts, symbols and quantities must be stated exactly; do not say "the corresponding position".
2. Impact: say what will happen once it is done, whether it can be undone, and the worst case; estimates such as the closing amount must be labeled as estimates. Only side-effect-free preview tools may be called beforehand (such as `preview_setup_config`, `research_prune_preview`, `backtest_preflight`, `get_close_preview`); for the two tool classes in step 4 below the first call creates a pending request, so call them only after the user agrees to initiate.
3. Confirm: ask "Should I execute?" and accept only explicit consent ("confirm", "yes", "do it"). Vagueness, silence or just "hmm" count as no consent. Consent applies only to the one thing just restated; if parameters change, start over.
4. Execute according to the class (consent in chat is only the precondition for initiating; the first two classes also need a person to approve on a web page):
   - Research-side web approval: `apply_setup_config`, `delete_bt_reports`, `manage_strategy_file` (delete), `run_data_maintenance` (all actions), `start_deploy`, `stop_deploy`. The first call does not execute; it returns `confirmation_required` with `confirm_id`, `confirm_url`, `expires_at_ms`, `preview`. Give the user the preview and the link (the `/ai` page of the research Web workbench), wait for them to approve it themselves, then call once more with exactly the same arguments and `idempotency_key` plus `confirm_id`; it can execute only once. If it expired, was rejected or the target state changed, start again. These tools do not accept `confirm: true` (they return `forbidden`). A stdio connection has no web page and returns `forbidden` directly: have the user connect to `bot web` instead, or do it themselves with the Web UI or the `bot` command line.
   - Live write operations: only submit a dashboard approval request; no client ever passes `confirm`, see `banbot-live-ops`. The exceptions are `trip_kill_switch`, `refresh_wallet`, `start_trade_download`, which take effect as soon as called, so consent must be obtained first.
   - Other research-side write operations (submitting or cancelling backtests, optimizations, downloads, saving strategy source, `build`, activating scripts): the server may not block them, so rely on step 3 and do not call without consent. Go by the tool's own reply: on `confirmation_required` follow the `next` in the reply (if it gives a `confirm_url`, wait for web approval; if a script gives a `fingerprint`, follow `banbot-script-ops`); if the reply asks you to call again with a confirmation argument after the user agrees, do so.
   Use a new `idempotency_key`; reuse the same key only to retry the same operation. After executing, read back the state (order, audit, task result) and tell the user the outcome; do not just say "submitted". When an error carries a `next` field, follow it.
5. Extra rules for real accounts: do not raise permissions for the user (level, `allow_real_account`, token scope) and do not try to bypass approval; approval is done by a person in the live dashboard, and you only tell the user "please click confirm on the approvals page of the dashboard, I'll wait here"; on `forbidden` or `unavailable` stop and explain, and do not retry through another path or with another key.
6. Kill switch: if the tool list has `get_kill_switch`, read it once before a live write operation; if it has been tripped, stop all write operations at once, tell the user "the emergency stop is on, I will not place any order", and explain that a person has to lift it in the dashboard. When the user says "emergency stop/stop everything", use `trip_kill_switch` after restating (when that tool exists). Do not lift the kill switch yourself.
7. Example wording: "I am about to close order #123 on BTC/USDT in [live - main account] (long, about 0.05 BTC, about 3000 USDT estimated). Closing cannot be undone; it fills at market price and may slip. Should I execute?"
8. Do not paste tokens, keys or full account configuration in reports.
