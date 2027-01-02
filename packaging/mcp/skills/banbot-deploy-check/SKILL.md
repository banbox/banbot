---
name: banbot-deploy-check
description: "Checklist for taking a Banbot strategy from backtest to dry_run to a real account, including enabling real-account actions safely."
metadata:
  version: "0.4.1"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot go-live check: backtest → paper trading → real account

Tell the user the conclusion first: "Going live passes three gates; by default it only goes as far as paper trading, and you have to open the real account yourself."

1. Backtest gate (research server): strategy and parameters are settled; costs (fees, slippage, funding) are included; out-of-sample window performance is acceptable; there are enough trades; the user can accept the maximum drawdown. Data coverage is complete. Run through the adversarial checklist with `banbot-challenge`. If it does not pass, go back to `banbot-research`/`banbot-optimize`.
2. Paper gate: run a `dry_run` account for at least 1–2 weeks, checking daily per `banbot-daily-check`; compare paper with backtest (`banbot-review`): fill prices, slippage and signal counts broadly agree; no persistent errors and no unknown in reconciliation. Check item by item with `banbot-paper-graduation`.
3. Checks before a real account: API key permissions allow trading only, not withdrawal; fund it only with what you can afford to lose; set per-order, total exposure and daily loss limits (start small, e.g. 5%–10% of the planned capital); confirm the notification channel receives alerts; know where the emergency stop is.
4. Enabling real-account operations (done by the user, you do not do it for them): AI writes on real accounts are off by default. The user sets `api_server.mcp.allow_real_account: true` in the live configuration and restarts the bot; choose the token level "operate" or "trade" as needed, starting with "operate"; create the connection again. Explain clearly: approval rules must also carry real-account limits; after enabling, orders and strategy changes requested by the AI still have to be approved one by one in the dashboard (scripts pre-authorized by an administrator order by themselves within the limits). A key paired through "Connect AI" requests under its own identity `agent:<id>`: an approval rule must name `agent:*` or that key, and an administrator of the account (the key's creator may be the one) approves with their password. A login used to submit instead must not have the `admin`, `operate` or `trade` role. The user can run `./bot mcp status` to see what each requester may ask for and why not (read-only), and `./bot mcp setup --pairs <symbols>` to preview the smallest configuration change, adding `--apply` themselves once they agree (it never writes `allow_real_account`).
5. Start small: allow only one symbol and the minimum size; follow `banbot-risk-confirm` at every step; observe one full trading cycle before scaling up.
6. Rollback: the emergency stop (kill switch) can be used at any time; or set `allow_real_account` back to false and restart. Write it into the check result so the user remembers.
7. Output a checklist: each item pass / fail / awaiting user confirmation, with the next step for failed items. Do not tick "pass" on the user's behalf.
