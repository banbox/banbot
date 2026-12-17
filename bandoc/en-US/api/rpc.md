---
title: "notify/channel Package"
---

Notifications and remote commands bind to a per-Runtime channel.Session, preventing channels, order managers, wallets and language settings from crossing task boundaries.

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

## Session

`NewSession(snapshot *config.Spec, accounts map[string]*config.AccountConfig) *Session` derives a session from the snapshot and the execution accounts. Bind the `Core`, `Clock`, `Orders` and `Wallets` fields to the same task; messages and remote commands use these instance dependencies.

`Session.Start(ctx context.Context) error` constructs configured channels and starts consumers; `Notify(ctx, msg notify.Message) error` sends a message (`notify.SendMap(ctx, session, values)` builds one from a map) and `SetScripts(provider)` binds the task's script command provider. `Stop` and `Join` (`Close` is `Join`) participate in Runtime shutdown, close admission and wait for admitted work. SMTP senders use session mail configuration rather than another task's global settings.

Channels can be defined globally or derived per account via `accounts.<account>.rpc_channels`, which references a global channel and overrides fields; the generated name is `<name>_<account>` (`no_trade` accounts are skipped). Channels support Telegram, WeCom and email; `webhook` configures message content templates, not a generic HTTP delivery channel. Remote trading commands use the session's order/wallet interfaces, not a CurrentRuntime lookup. A live task sends its notifications and scheduled-job messages through its own Session; the channel package has no package-level send function or process default channel.

`NotificationChannels(cfg, account) []NotificationChannel` lists the channels in effect for one account; `TestNotifications(ctx, cfg, account) []NotificationTestResult` sends a fixed test message to them and returns the result of each channel.

`RegisterChannel(chlType, Factory)` registers a custom channel type from an init function (a duplicate type panics). `StartSignalPush(state, cfg *config.SignalPushConfig, botName, proxy, logger) *SignalPusher` starts the signal push queue; `Enqueue` queues a message and `Stop` stops it; it never dials on the order path.

Local Session/lifecycle tests do not certify real email/platform delivery. See [runtime](runtime.md).

See [Notifications](../guide/notifications.md) for user configuration and a complete example.
