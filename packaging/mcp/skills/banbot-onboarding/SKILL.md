---
name: banbot-onboarding
description: "First-time Banbot setup for non-technical users: detect the connection, guide the one-sentence Connect AI flow, then give a read-only demo."
metadata:
  version: "0.4.1"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot first-time setup (from zero)

Assume by default that the person you are talking to knows nothing technical. Conclusion first, then details; no jargon; answer in the user's language.

1. First check whether you can use Banbot tools: whether your tool list has `get_kb`, `list_strategies` (research server, server name `banbot-research`) or `get_bot_info`, `get_risk_summary` (live server, server name `banbot-live-<name>`); the multi-bot gateway is `list_nodes` (server name `banbot-fleet`). If any of them works, skip to step 4.
2. If none: tell the user "Banbot is not connected yet, it only takes a minute", then guide them: open Banbot's Web interface (research) or the live dashboard, click "Connect AI", copy the sentence the page gives, paste it into this conversation and send it to me, then restart the AI client as prompted. `banbot-connect` does the rest of the installation. If the interface has no "Connect AI" entry yet, use the command-line way in `banbot-connect` and give the user the commands one at a time.
3. After the user pastes that sentence, handle it per `banbot-connect`. Do not guess tokens, ports or paths yourself; treat tokens and pairing codes only as one-time passwords, do not repeat them in replies or write them into reports.
4. Once connected, give one read-only demo of "what I can do", reporting each step in one sentence and performing no write operation: on the research server read `list_strategies` and `get_data_coverage` to say "which strategies exist and how far the data goes"; on the live server read `get_bot_info` and `get_risk_summary` to say "whether the bot is running and how much risk there is"; with several bots read `list_nodes`.
5. A first backtest can be done without exchange API keys, so do not ask the user for keys for this (research server): `get_onboarding_status` shows what is still missing (data directory, database, market data, strategy, first backtest), fill in whatever is missing → pick an existing strategy with `list_strategies` → ask for market, symbols, time range and costs → check local data with `get_data_coverage`, and if insufficient, after consent `submit_data_download` (downloads public market data) → `backtest_preflight` → after consent `submit_backtest`, reporting per the result checks of `banbot-research`. If the current connection is read-only (no submit tools), say where to click in the Web UI for the next step. When a tool reports missing credentials or database, follow the error's `next`; do not guess.
6. After the demo give the user 5 examples they can say directly (research: "backtest strategy xx for me"; live: "check whether there are abnormal orders today"; multi-bot: "what is the total risk across all bots right now"; scripts: "send me a market summary every morning"; troubleshooting: "why did the bot not place an order"), and explain: I only read and place no orders; for any operation that changes something I restate it first and wait for your go-ahead, and deleting, starting/stopping deployments and live operations also need your approval on the web page (see `banbot-risk-confirm`).
7. Read-only by default, real accounts off by default. If the user wants me to trade, do not try directly; first explain the enabling steps and risks per `banbot-deploy-check`.
8. Later routing is left to `banbot-router`; for daily checks see `banbot-daily-check`; for errors see `banbot-troubleshoot`.
