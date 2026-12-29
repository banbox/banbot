---
title: "Notifications"
---

Live tasks use `rpc_channels` for WeCom, Telegram and email, with message-type/account filtering. Each task's notification session binds to its own orders, wallets and language settings.

## Email example

Merge this into your run configuration and replace the SMTP and recipient values:

```yaml
name: my-bot
mail:
  enable: true
  host: smtp.example.com
  port: 465
  username: sender@example.com
  password: YOUR_SMTP_PASSWORD
rpc_channels:
  email_notice:
    type: email
    touser: receiver@example.com
    msg_types: [status, exception, entry, exit]
    accounts: []
    min_intv_secs: 5
    retry_delay: 30
webhook:
  status:
    content: '{name}: {status}'
  exception:
    content: '{name}: {status}'
  entry:
    content: '{name} {account} {pair} {strategy} {enter_tag} {price:.5f}'
  exit:
    content: '{name} {account} {pair} {strategy} {exit_tag} {profit:.2f}'
```

`webhook` defines message **content templates**, not a generic HTTP URL channel. Currently `rpc_channels.*.type` accepts `wework`, `mail`/`email` and `telegram`. Configuring `mail` alone does not create a notification channel; also configure `rpc_channels` and the corresponding templates.

## Filtering and delivery

| Field | Meaning |
| --- | --- |
| `disable` | Disable the channel |
| `msg_types` | Allowed message types; empty allows all, including `status`, `exception`, `startup`, `entry`, `exit`, `market`, `script_notify`, `approval_notify` `approval_notify` is sent for every new live approval request and its outcome, on dry-run and real accounts alike (see [Dry-run approvals](../advanced/mcp.md#dry-run-approvals)) |
| `accounts` | Allowed account names; empty allows all |
| `keywords` | Message keyword filtering |
| `min_intv_secs` | Minimum send interval, seconds |
| `retry_delay` | Retry interval, seconds |
| `proxy` | Channel proxy configuration |

Messages queue asynchronously and may be combined. Notification arrival time is not exchange fill time. Sending is rate-limited by `min_intv_secs` and retried after `retry_delay` on failure; messages not yet sent when the task stops are discarded. Template fields depend on message type; entry/exit payloads include relevant fields such as `pair`, `strategy`, `price` and `value`.

## Per-account channels

With multiple accounts, `accounts.<account>.rpc_channels` can reference a global channel and override some of its fields to create a channel dedicated to that account:

```yaml
rpc_channels:
  tg_main:
    type: telegram
    token: "BOT_TOKEN"
    chat_id: 123456
accounts:
  acc1:
    rpc_channels:
      - name: tg_main
        msg_types: [entry, exit]
```

- Each item must contain `name`, which must be an existing global `rpc_channels` name, otherwise startup fails; the other fields override the same-named settings of that channel.
- When `accounts` is not set in the item, the channel only sends that account's messages.
- The generated channel is named `<name>_<account>`; the global channel itself stays in place unchanged.
- Accounts with `no_trade: true` are skipped.
- Without a global `rpc_channels`, no channel is created.

## Shared-account (Hub) robots

Dashboard Configuration shows notification channel types visible to the selected account, including account overrides and configured status. Account administrators can select **Send test** to send a fixed message through enabled email, WeCom, and custom Telegram bot channels. The table shows each channel's result. Tests run independently of message filters and the async queue. Success means the provider or SMTP server accepted the message. The Dashboard shows sanitized failure reasons and skips the official Telegram relay because it cannot verify delivery.

On the default prod / dry-run shared-account path every account of a robot has its own notification session. Telegram channels (`type: telegram`, including account references to them) are started only for the first tradable account (smallest account name, `no_trade` accounts excluded; with a single account, that account), because one bot token allows a single command listener per process; the other accounts skip them and a warning is logged (their messages do not go out through Telegram). The listener serves every account of the process: `/account` lists them, `/switch <account>` selects the target, and a command is executed by the runtime of the selected account. With several accounts and none selected yet, commands that change trading (`/close`, `/close_all`, `/disable`, `/enable`, `/script_off`) are refused with a request to select an account first; read-only commands always show the account they describe. WeCom and email channels work for every account. Messages are asynchronous: they go through a bounded queue of 256 and are dropped, with a warning, when it is full. A startup status message is sent, and a `bot stop` message is sent on shutdown with a wait of at most 3 seconds; anything still queued is discarded. Exception alerts are sent through the same queue.

A manual entry (dashboard or `force_enter`) waits at most 5 seconds for the outcome. If the exchange or the account refuses it later, the order page shows that it did not fill and an `exception` notification is sent (`status: manual_entry_rejected`, with symbol, strategy, order ID and reason code). To receive it, the channel's `msg_types` must include `exception` (or be empty). A dashboard with the Orders or Overview page open also shows a pop-up.

## Signal push

`signal_push` pushes every filled live order leg (entry, exit, partial exit) to a bansite signal so followers can copy it. It only runs for real live trading (`env: prod/test`); dry-run and backtests never push.

```yml
signal_push:
  enable: true
  addr: www.banbot.site:6788   # optional
  secret: "<signal secret from bansite>"
  accounts: []                 # empty = all accounts
  strategies: []               # empty = all strategies
  max_delay_secs: 0            # default max follow delay, 0 = bansite signal default
```

- The secret is never written to logs and is hidden in config views.
- `max_delay_secs` priority: `strat.Info("max_delay_secs", …)` (one signal) > `Spec.SignalMaxDelaySecs` (strategy) > `signal_push.max_delay_secs` > 0.
- Margin mode: a strategy may declare `cross` or `isolated` in `strat.Info("margin_mode", ...)`; it is pushed as the signal's `margin_mode` field, and followers set to "follow the leader" on bansite use it. Orders do not record a margin mode themselves (the exchange account setting applies); when undeclared or invalid an empty string is pushed and followers set nothing.
- Messages are queued (1024, oldest dropped when full) and sent by a background connection; failed sends are retried with backoff and re-sent after a reconnect. Each leg has a stable `local_id` (`<order id>#enter`, `<order id>#exit#<exit time>`, where the order id holds symbol, sid, strategy, side, entry tag and entry time), so re-sends are idempotent. After a restart the entry legs of open orders are sent again.
- Only fully filled legs are pushed; partial entry fills are not.

### Message format {#signal_format}

Each message is one JSON object (`signal_version` 4). Fields are only appended, never renamed: the first rows are the version 1 fields, followed by the instrument identity fields appended in version 2 and the leg intent fields appended in version 3.

| Field | Meaning |
| --- | --- |
| `secret`, `local_id`, `order_id`, `entry_local_id` | Secret, stable leg id, exchange order id, id of the entry leg an exit leg belongs to |
| `symbol` | The canonical symbol of the instrument (`Instrument.Symbol` of the catalog, e.g. `BTC/USDT:USDT`, `600000.SH`). It is unique only inside one `scope`: with several markets the same symbol can be different instruments, so a receiver must identify the instrument by `sid` or by `(scope, symbol)`, never by `symbol` alone |
| `timeframe`, `side`, `is_short`, `leverage`, `margin_mode`, `strategy`, `tag`, `max_delay_secs` | Timeframe, side of this leg (buy/sell), short flag, leverage, margin mode, strategy, tag, maximum follow delay |
| `price`, `amount`, `filled`, `average`, `cost`, `fee`, `fee_asset`, `status`, `traded_at` | Price, amount, filled amount, average price, cost (`filled*average`), fee and its currency, status, fill time (ms) |
| `sid` | Stable instrument id, always set |
| `market` | Label of the runtime market serving the instrument; empty when no market does |
| `venue` | Trading venue id of that market; empty when the market has no broker account |
| `asset`, `kind`, `scope` | Asset class (`crypto`/`stock`/`etf`/`index`/`future`/`forex`/`cfd`/`bond`), instrument kind (`spot`/`perp`/`future`/`option`), scope (listing MIC or venue id) |
| `base`, `quote`, `multiplier` | Base currency, quote currency, value of one unit of quantity (1 for linear crypto contracts since version 4; the venue contract size before) |
| `signal_version` | Message version, currently 4; a message without it is version 1 |
| `is_exit`, `position_side` | The role the engine gave the leg when it created it (version 3): `is_exit` is true for an exit leg (closes or reduces the position) and false for the entry leg; the venue reduce-only order flag is not a field (the engine does not record whether a leg carried it, spot has none, and an exit leg only reduces by construction); `position_side` is `long` or `short`, the side of the position the leg belongs to (the venue position side in hedge mode, the order direction in one-way and spot markets). A spot sell of held coins, a buy closing a one-way short and the closing leg of either side in hedge mode are all `is_exit`, so a receiver need not infer closes from `entry_local_id`; messages of version 1 and 2 lack these fields and can fall back to a non-empty `entry_local_id` |

When the catalog does not know the `sid`, `market`, `venue`, `asset`, `kind`, `scope`, `base` and `quote` are empty and `multiplier` is 0; `sid` and `signal_version` are still set.

## Script notifications (`script_notify`)

Signal scripts (`slot: signal`) send messages of type `script_notify` through `ctx.notify`, carrying the script name, version, the first 8 characters of the hash, symbol, timeframe and level. Without a `webhook.script_notify` entry a built-in template is used; if a channel sets a `msg_types` allow-list, add `script_notify`. Per script and symbol only one message is sent per 60 seconds by default; the number of suppressed messages is appended to the next one. When enabling a script with trade capability needs confirmation, a preview message of the same type points to Web or MCP.

Telegram adds `/scripts` (enabled scripts of the current account with their latest run status) and `/script_off <id>` (disable). Telegram cannot enable scripts or approve trade capability.

## WeCom and Telegram

WeCom uses `type: wework` with `corp_id`, `agent_id`, `corp_secret` and `touser`. A custom Telegram bot uses `type: telegram` with `token`, `chat_id` and related settings. See the configuration template for all forms.

Telegram also exposes remote commands such as `/orders`, `/close`, `/status`, `/disable`, `/enable` and `/unfreeze` (re-checks the account and lifts a risk freeze, see [Shared accounts and Hub](./execution.md)), which can affect trading. Authorization depends on the selected Telegram channel; it is separate from Dashboard `api_server.users` roles. Verify channel access before deployment.

Notification changes normally require a restart. Check delivery and logs with a controlled test account first. See [Configuration](./configuration.md) and notify/channel API.
