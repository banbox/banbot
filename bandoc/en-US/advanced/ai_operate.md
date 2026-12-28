---
title: "Operating Banbot with AI (beginner guide)"
---

## What is this

Connect Banbot to your AI assistant (Claude, Codex, Cursor and others) and describe what you want in plain words. The AI can backtest strategies, inspect live trading, write scripts and run risk checks. You do not need commands or code, and by convention the AI asks you before it changes anything. [Safety](#safety) says which actions the server enforces and which rely on the AI asking.

## Three steps

1. Open the Banbot Web UI (research) or the live dashboard (live trading) and click **Connect AI**.
2. Copy the single sentence shown on the page.
3. Paste it into your AI assistant. When it says it is done, restart that AI app.

> Screenshot placeholder: the Connect AI page with the Copy button highlighted.

For research with Claude Code you can skip the page and install the read-only plugin with `claude plugin install banbot --marketplace banbox/banbot`; see [one-step install](./mcp.md#one-step-install) for what it needs.

On a live robot, creating the sentence needs the `admin` role on the account and your password. After the restart, ask the AI "What can Banbot do now?"; with the Banbot skills installed it walks you through with read-only tools. The sentence expires quickly; copy a fresh one from the page if it stops working. `bot web` already serves the developer MCP by default (`127.0.0.1:8001`), so no extra flag is needed. For manual setup and diagnostics see the [MCP guide](./mcp.md). For the overall journey see the [Typical workflow](../guide/workflow.md).

## What you can say

Research (Web UI):

1. "Backtest the ma:demo strategy on BTC and ETH for the last six months."
2. "What parameters does this strategy have, and what are the defaults?"
3. "Do I have enough data to backtest? Download whatever is missing."
4. "Compare my last two backtests. Which one is steadier?"
5. "Find a more robust set of parameters, not just the highest return."
6. "I want to try a multi-factor portfolio. Check the configuration first."

Live trading (dashboard):

7. "Is the bot healthy today? Give me a daily report."
8. "What is my account equity and risk right now?"
9. "Any abnormal orders or reconciliation mismatches?"
10. "Why did I lose money last week, and how does it compare to the backtest?"
11. "Close order #123." (the AI restates it and waits for your confirmation and approval)
12. "Stop the bot from opening new positions."

Multiple bots:

13. "How much total risk do all my bots carry right now?"
14. "Which bot placed the most orders recently?"
15. "Compare this week's performance across my bots."
16. "Which bot is not running?"

Scripts:

17. "Write a script that sends me the top 10 gainers every morning at 8."
18. "Which scripts are installed? Are any failing?"
19. "Roll that script back to the previous version."
20. "Write a script that finds symbols with a sudden volume spike. Trial-run it without sending real notifications."

## Safety

**Three permission levels.**

| Level | What it allows |
| --- | --- |
| Read | View data, status, orders and risk. Changes nothing. This is the default |
| Operate | Small changes such as pausing new entries or closing one order |
| Trade | Actions that move money, such as opening positions, closing everything or changing strategy parameters |

These levels apply to connections made with the sentence and to live logins. A client configured by hand against a local `bot web` without a token can also submit research tasks and, by default, edit strategy source ([details](./mcp.md#research-workflow)).

**Real-account trading requests are off by default.** Even with Operate or Trade, the AI's order and strategy changes are refused on a real account unless you enable it (the actions listed below as having no per-action approval are not covered). To enable: run stably on paper first, confirm the exchange API key has no withdrawal permission, set `api_server.mcp.allow_real_account` to `true` with approval rules carrying the real-account limits ([MCP guide](./mcp.md#dry-run-approvals)), restart the bot, and start with the Operate level. Ask the AI "run the go-live checklist" to be walked through each item.

**Live trading actions need a server-enforced approval.** Closing one order or all orders, manual entry, changing strategy parameters, enabling or disabling a strategy task, and pausing or resuming new entries, on paper and real accounts alike: the AI can only file a request. It runs after an administrator of the same account approves it with their password on the dashboard approval page, and expires after two minutes. Without approvals configured these actions are refused (setup: [MCP guide](./mcp.md)). A connection made on the Connect AI page asks under its own identity, not yours, so you can approve what it asks; an approval rule has to name it first (`agent:*`), for script proposals and script changes too. Activating, rolling back or disabling a risky script on a live bot also needs dashboard approval.

These live actions have no per-action approval: emergency stop, wallet refresh and trade history download (they need the `operate` or `admin` account role; a Connect AI key needs the `operate` level and is rate-limited per key), storing and dry-running scripts, revoking a script pre-authorization rule (a key only one it proposed), and switching read-only or notify-only scripts. The kill switch or a lapsed pre-authorization also blocks script exits, and revoking a key leaves approved rules and activated scripts in place; see [What an AI client key can do](./mcp.md#key-limits). An activated trading script does not ask per order either; on a real account it can only trade within the limits of a pre-authorization rule that an administrator approved.

**Deleting and deploying need your approval in the Web UI.** When an external AI client asks to delete a strategy file or backtest reports, to export, import, purge or correct stored data, to start or stop a paper deployment, or to change the workspace configuration, nothing runs yet. The AI gives you a link to the "Connect AI" page of `bot web`; review what is listed there and press Approve or Reject. An approval is good once, for that exact request, for 5 minutes, and is void if the target changes. The AI has no tool that approves; a program that runs on the same computer could still send the decision itself, and a Web password (`bot web --password`) that it does not know stops that. A client connected through `bot mcp` (stdio) has no Web UI and cannot run these actions: connect it to `bot web`, or do them yourself in the Web UI or CLI. The assistant built into the Web UI asks you in the conversation instead.

**Other research actions rely on the AI and your client asking; the server does not enforce it.** Submitting backtests and optimizations, downloading data, saving strategy source, building and saving scripts have no server-side confirmation. Activating a risky script has a confirmation step, but the client confirms by echoing a fingerprint; no human is involved on a research node, so the server cannot tell whether you agreed. By convention the AI states what it will do and what follows, then asks. For a hard gate, keep per-call tool approval on in your AI app.

**Emergency stop (kill switch).** If something looks wrong, tell the AI "emergency stop" or press the emergency stop button on the dashboard. After that the AI performs no trading writes, and only you can release it on the dashboard. Find out why before releasing.

**Other.** The AI never needs to show you secrets. Do not share the connection sentence with anyone, it expires after use.

## FAQ

**The AI says it has no Banbot tools.** Restart the AI app. If that fails, ask "check my Banbot connection" and it will follow the troubleshooting flow.

**Can the AI place real-money orders automatically?** Not by default. You must enable it yourself as described above, and every trading action the AI requests then needs a dashboard approval. The one exception is a script pre-authorization rule you approve: a matching script places orders on its own within those limits.

**Will it change my strategies without asking?** Editing strategy source and building are writes. Local `bot web` lets loopback AI clients edit source and build by default (`--mcp-write=false` turns this off), the server asks for no confirmation, and by convention the AI explains what it will change first; forwarded remote connections stay read-only. Backtesting and viewing do not change a live bot.

**I have research and live bots connected. Will it mix them up?** The skills tell it to pick the bot from what you say, ask when unsure, and restate the bot and account before a write. Check that restatement before you agree.

**How do I switch AI apps?** Go back to the Connect AI page and copy a new sentence into the new app.
