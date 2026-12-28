---
title: "Connect an AI client in five minutes (paper trading)"
---

This page takes a new workspace to an AI client that can ask for paper trades. Nothing here touches real money: a new workspace runs `env: dry_run`, the AI client can only ask, and you approve each request.

You need the `bot` binary, a [database](../guide/database.md) and network access to the exchange's market data. Stop a running `bot web` first: its MCP uses port 8001, which the dashboard of the robot uses too.

## 1. Create the workspace

```sh
bot init --datadir ~/banbot-paper
```

The new workspace trades on paper with the built-in `examples:ma_cross` strategy on ETH. `init` creates the dashboard login `ban` with a random password and prints it **once**: keep it, you need it to sign in and to approve. `config.local.yml` holds only its bcrypt hash. To change it, set `api_server.users[].pwd_hash` there to the text after the colon of `htpasswd -nBC 12 ban`, or replace `pwd_hash` with a `pwd` of 12 or more characters.

## 2. Set up access

```sh
bot mcp setup --datadir ~/banbot-paper --pairs ETH --client claude-code
bot mcp setup --datadir ~/banbot-paper --pairs ETH --client claude-code --apply
```

The first command only prints the change and what an AI client could do with it; `--apply` writes it to `config.local.yml` and keeps a backup. It enables the dashboard API, MCP and approvals, and adds one approval rule for every paired key (`agent:*`):

- only the pairs you name, and only the strategies the account runs;
- only opening (`force_enter`) and closing (`close_order`) orders; `--exit-only` allows closing alone;
- with S the stake of one order: at most S per entry and 2S per close, 3S and 6S per hour, 6 requests per hour, 1 at a time;
- no script permissions.

Running it again changes nothing. An existing rule of the account is kept unless you pass `--replace-rule`. A real account (`env: prod`) is refused unless you pass `--allow-real` and have set `api_server.mcp.allow_real_account` yourself.

`--apply` is also refused, and the printed plan marked `BLOCKED`, while an administrator of the account has a weak password: `123`, empty, equal to the user name, or shorter than 12 characters (for a `pwd_hash` the length cannot be checked). The message names the key to change. Only a paper robot whose `api_server.bind_ip` is a loopback address may override it, with `--allow-weak-password`. `bot mcp status` reports a weak password as a warning, and as an error when the dashboard listens beyond the machine or when you `--expect trade` on a non-paper account.

## 3. Start the robot and pair the client

```sh
bot trade --datadir ~/banbot-paper
```

Open `http://127.0.0.1:8001`, sign in, choose **Connect AI**, pick level `trade`, create a code, and run in another terminal:

```sh
bot mcp connect <code> --client claude-code --from http://127.0.0.1:8001 --apply
```

Restart the AI client. A `trade` key lasts 8 hours; pair again afterwards.

## 4. Check, then ask

```sh
bot mcp status --datadir ~/banbot-paper --expect trade --url http://127.0.0.1:8001
```

It prints what each AI principal may ask for, with its pairs and caps, and every problem found; it exits 2 when the expected level cannot work. `--json` gives the same as data.

Now ask the AI, for example: "Open a paper long on ETH/USDT:USDT." It files a request; approve it at `http://127.0.0.1:8001/dash/approvals` with your dashboard password **within 2 minutes**. Paper requests are announced like real ones, as `approval_notify` messages starting with `[dry run]`, but only through a configured [notification channel](../guide/notifications.md). A new workspace has none, so keep that page open.

The AI client and the notifications get a link to the request. It is a relative path until `api_server.mcp.gateway_link.dashboard_url` is set to the address you open the dashboard at (for this page, `http://127.0.0.1:8001`; the link itself can stay disabled); `bot mcp status` warns while it is missing.

For more, see [Operating Banbot with AI](./ai_operate.md) and the [MCP guide](./mcp.md).
