# rpc Package

Notifications and remote commands bind to a per-Runtime rpc.Session, preventing channels, order managers, wallets and language settings from crossing task boundaries.

## Session

`NewSession(snapshot *config.Snapshot, accounts map[string]*config.AccountConfig) *Session` derives a session from the snapshot and the execution accounts. Bind the `Core`, `Clock`, `Orders` and `Wallets` fields to the same task; messages and remote commands use these instance dependencies.

`Session.Start() *errs.Error` constructs configured channels and starts consumers; `SendMsg(msg map[string]interface{})` sends a message and `SetScripts(provider)` binds the task's script command provider. `Stop/Join` (or `Close`) participate in Runtime shutdown, close admission and wait for admitted work. SMTP senders use session mail configuration rather than another task's global settings.

Channels can be defined globally or derived per account via `accounts.<account>.rpc_channels`, which references a global channel and overrides fields; the generated name is `<name>_<account>` (`no_trade` accounts are skipped). Channels support Telegram, WeCom and email; `webhook` configures message content templates, not a generic HTTP delivery channel. Remote trading commands use the session's order/wallet interfaces, not a CurrentRuntime lookup. Package-level `SendMsg`/`InitRPC` use the process default channels and belong to no Runtime; a live task sends its notifications and scheduled-job messages through its own Session.

`NotificationChannels(cfg, account) []NotificationChannel` lists the channels in effect for one account; `TestNotifications(ctx, cfg, account) []NotificationTestResult` sends a fixed test message to them and returns the result of each channel.

Local Session/lifecycle tests do not certify real email/platform delivery. See [runtime](runtime.md).

See [Notifications](../guide/notifications.md) for user configuration and a complete example.
