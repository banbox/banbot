---
title: "Live simulation and production deployment"
---

`bot trade` starts time-series, factor or mixed strategies from one `run_policy`. Default production and live simulation use a Hub for shared-account execution: a standalone time-series run without `execution.hub_socket` needs no separate process (`bot trade` hosts the Hub in-process); factor and mixed runs, and any run with `hub_socket`, need `bot hub` started before the robot. One run may hold several markets: each account is bound to one venue session (one market type of one trading venue) through `accounts.<name>.venue` and `market_type` and trades only the markets of that session, while the other markets are read for data (the account forms for several venues and for spot plus futures of one venue are in [Multi-market](./multi_market.md#accounts-and-trading-venues)). An order on an instrument outside the account's markets, or of a market without a trading venue, is refused when it is placed and logged as a warning; the other instruments keep trading. Single-leg options and bonds are supported live (see [Options and bonds](./options_bonds.md)). This path does not establish completed end-to-end real-venue acceptance. See [Shared accounts and Hub](./execution.md) for account declarations and recovery.

:::caution[Before running]
Verify strategy, data, instrument units, funding and risk limits, then validate operation in live simulation. Production requires real-session capability checks and startup reconciliation. Software protection depends on Hub and market-data availability. Changing an environment name or API key cannot replace acceptance testing.
:::

## 1. Compilation
**Compiling from WebUI**  
You can execute `bot` to start the WebUI directly, then navigate to [/en-US/setting/](http://127.0.0.1:8000/en-US/setting/). On the left side, select 【Compile Code】, and on the right side, choose the target system and architecture. Proceed with the compilation and download.

**Compiling from Terminal**  
Possible values for `GOOS`: linux, darwin, windows, ...  
Possible values for `GOARCH`: amd64, arm64, ...

```shell title="Linux"
export GOARCH="amd64"
export GOOS="linux"
go build -o bot
```

```shell title="MacOS"
export GOARCH="amd64"
export GOOS="darwin"
go build -o bot
```

```shell title="Windows Power Shell"
# build for windows
$env:GOARCH="amd64"
$env:GOOS="windows"
go build -o bot.exe

# build for linux
$env:GOARCH="amd64"
$env:GOOS="linux"
go build -o bot
```

```shell title="Windows CMD"
# build for windows
set GOARCH=amd64
set GOOS=windows
go build -o bot.exe

# build for linux
set GOARCH=amd64
set GOOS=linux
go build -o bot
```

## 2. Editing configuration

Upload the executable containing registered strategies to `/ban/bot` and prepare `/ban/data`:

```sh
mkdir -p /ban/data
export BanDataDir=/ban/data
/ban/bot init
```

Edit market, database and strategy settings in `config.local.yml`. Defaults load `config.yml` followed by `config.local.yml`, with the latter taking precedence. Repeat `--config` for additional overlays. Keep account credentials in robot configuration; Hub configuration supplies public-market/database settings and the sender lease.

The venue network proxy comes from `venues.<venue id>.proxy`: `no` disables the proxy; when empty, the environment/system proxy is detected once at startup and the result is shared by all exchanges, so a system proxy change after detection needs a restart. See [Network Proxy](./configuration.md#network-proxy).

For live simulation select `env: dry_run`; for accounts that hold perpetuals `execution.funding_policy` is `venue-rate` (the default: the Hub polls the venue's real funding rates every minute and books them with the same rule as the backtest, without back-filling settlements missed while the Hub was down; a venue without a funding-rate API falls back to zero with a logged warning) or an explicit `explicit-zero` (no funding, logged). For production select `env: prod`, real credentials and `required-stream`. A time-series robot does not have to write an execution declaration: the engine derives the instrument units, capital, risk caps and the ledger and lease paths from the ordinary configuration (`pairs`, `wallet_amounts`, `leverage`), and any `execution` key you write overrides the derived value. The minimal configuration, the formulas and the account-identity rules for several robots on one Hub are in [Shared account setup](./execution.md#minimal-configuration-the-engine-derives-the-execution-declaration); `bot tool validate-config --for live --json` shows the declaration in effect as `execution[]`. A standalone time-series run without `execution.hub_socket` hosts the Hub in-process; factor and mixed runs, and any run with `hub_socket`, need the external `bot hub` running first. `leverage` (including account-level settings) is the fixed leverage of every account instrument and is set at the venue by the Hub account owner, while a per-order leverage in a strategy request is still rejected; `fatal_stop` is enforced by the account owner on equity loss. Do not simply switch an old configuration to prod. See [Configuration](./configuration.md) and [Shared account setup](./execution.md#configure-and-start).

Several strategies/robots can share one physical account through one Hub while retaining strategy budgets and attribution. Do not run independent senders for that account. Use separate subaccounts for independent capital boundaries. Keep strategy IDs stable and distinct across robots, and check attribution and budgets after startup.

## 3. Starting Hub and the robot

A standalone time-series `bot trade` without `execution.hub_socket` hosts the Hub itself and needs none of this (see [Shared accounts and Hub](./execution.md)); the rest of this section is the external Hub.

`hub` hosts public market data and private account execution; `spider` is its alias. Registered custom time-series sources can backfill and subscribe independently of the public Spider. Account execution still follows the selected Hub/provider route. Public data defaults to `127.0.0.1:6789`; the private socket defaults to `/ban/data/execution/hub.sock`. They are not interchangeable.

The spider and the bot talk through a versioned binary frame protocol: upgrade both to the same version together; a mismatched peer is refused with a log message naming both versions. The live ingress concurrency is set by `ingress_workers` (default: number of CPUs).

Two read-only checks can run before the start (see [CLI JSON contract](./cli_json.md)): `bot tool validate-config --for live --config live.yml --json` checks statically everything a `trade` start decides without the network (run plan, strategies, `prod`/`test` credential fields, API access and roles, notification channels), needs no time range (neither do `trade` and `hub` when they start: both load the configuration with the same options, `entry.LiveLoadOptions`) and touches neither the network nor a database; `bot tool check-account --config live.yml --json` checks the accounts against their venues with the credentials of the configured `env` (`prod` or `test`), skips `dry_run` accounts because they have no credentials, places no order, takes no account lease and can run beside a running bot (credential validity, trade permission, position/margin mode, balances; one check per market type the configuration declares for the account, `--type` names types or `all`).

A `trade` start (embedded accounts; a Hub account is checked by the Hub when it registers) runs the same account check for every account, with these rules:

- Every market type the account trades is checked; one failing type fails the whole account and the robot does not start.
- A check that cannot be performed (the venue is unreachable, the credentials are rejected, the market table or the balance cannot be read) is a failure: the start is never continued without it.
- Nothing is checked only where nothing can be traded: `dry_run`, and an account no market with a broker is bound to.
- `wallet_amounts` is the capital allocated to the account (its meaning and the balance check when the ledger is first created: see [Shared accounts and the Hub](./execution.md)); each account is compared with the capital of its own settlement currency only (`accounts.<name>.wallet_amounts` first, else the root `wallet_amounts`): when the account trades one market type, the balance of that type's wallet must be at least a third of the capital; when it trades several, the wallet with the largest balance is compared (the amount is not split between wallets). A Hub account registration applies the same third, and requires the real balance to cover the capital in full when its ledger is first created.
- When the robots of several accounts start together, none continues before every account passed its check; one failing account stops them all.
- One execution account drives one venue session: an account that names no `venue`/`market_type` while the run has several venues, or several market types on one venue, is refused by `bot tool validate-config --for live` and by the start with the same rule (`account_venue_invalid`, `account_market_type_invalid`, `account_session_ambiguous`); spot plus contracts need one account per market type with `market_type` written.

Prepare complete `hub.yml` and `live.yml` files using the shared-account guide. Check Hub listening, account registration, recovery/reconciliation and strategy warmup in the foreground first. After verification, use a process manager or background execution while retaining stdout/stderr:

```sh
nohup /ban/bot hub --datadir /ban/data --config /ban/hub.yml > /ban/data/hub-console.log 2>&1 &
# Run only after Hub is listening
nohup /ban/bot trade --datadir /ban/data --config /ban/live.yml > /ban/data/trade-console.log 2>&1 &
```

Do not start hub and spider on the same socket. Address errors from a missing Hub, incomplete capabilities, conflicting declarations or failed reconciliation; startup does not fall back to local sending or paper. `trade --dry-run` requires a factor policy and runs historical events replay. Use `env: dry_run` without that flag for live simulation.

Stopping one robot does not automatically close positions. Hub continues existing pending orders and protection. After Hub restart, accounts await robot reauthentication and local protection is inactive until authentication. Preserve the execution directory and journals, and follow [Recovery](./execution.md#restart-and-recovery). A running process alone does not prove account recovery.

An embedded production time-series robot (custom `execution.live_provider`) runs its own account without a separate Hub process and always uses the in-process Hub order manager (`execution.ts_facade` is not a configuration key and is rejected); so does the time-series part of a mixed factor + time-series robot (mixed replay uses the same order manager with a synchronous committer). See [Execution](./execution.md).

### Export a deployment package from the development WebUI

The development WebUI can export a ready-to-run live package, so you do not have to compile and write the configuration by hand. Choose the target system (Linux or Windows) and architecture (amd64 or arm64). Optionally enter the server domain or IP, the dashboard port, the user name, the login captcha (built-in proof of work by default, no registration needed; Cloudflare Turnstile keys optional, or none), and whether the exchange credentials go into the package (off by default). The export runs in the background: it cross-compiles the current strategy project and packs the zip. Progress appears in the task center; download the zip when it finishes.

The access key (starts with `bbk_`), an address hint and a connection code are shown **only once** at export time. The package and the development server keep only the bcrypt hash, so the key cannot be recovered; export again if it is lost. If the page is reloaded during the export, open the export dialog again to continue the same build; the key is still shown until you copy it or close the dialog (restarting the development server discards it). Only one build runs at a time, a build times out after 10 minutes and can be cancelled. Packages live in `deploy-packages/` under the data directory and are removed after 24 hours.

The zip has a single top-level `banbot-live/` directory with:

- the binary for the target platform (including all current strategies) and the `data/` directory;
- `config.yml`: a prod live configuration generated from the workspace. `api_server` listens on `0.0.0.0` with a random JWT secret, one user (default `bot`, role `trade` on every tradable account) and `CORS_origins`. Exchange credentials, the database URL and notification tokens are `${BANBOT_...}` environment placeholders, and development-only settings are removed;
- `config.local.yml`: only present when credentials are included or a Turnstile secret is given, mode 0600. The README starts with a prominent warning when credentials are included;
- Linux: `start.sh` (foreground), `banbot.service` and `install-service.sh` (systemd, `--uninstall` to remove); Windows: `start.bat` and `install-service.ps1` (boot-time scheduled task, `-Uninstall` to remove);
- Chinese and English `README` files, `MANIFEST.json` and `SHA256SUMS`.

On the server, unpack, fill in the credential variables as the README describes (`banbot.env`, `env.bat` or `config.local.yml`), make sure the database is reachable and the port is open, then run the start script. You still provide the database, Hub and market feed yourself; the exported configuration keeps the development workspace settings.

Open `http://SERVER:PORT/dash` in a browser and sign in with the user name and access key, or fill the Connect form in the development WebUI with the address, user name and key, or paste the connection code. Add the development WebUI origin (for example `http://127.0.0.1:8000`) to `api_server.CORS_origins` yourself. The dashboard speaks plain HTTP by default; put it behind Cloudflare or a reverse proxy with HTTPS. The package enables the built-in proof-of-work login captcha (`api_server.pow_captcha`), which only raises the cost of password guessing and does not prove the visitor is human; keep the lockout and a strong access key. Turnstile is an optional alternative. To upgrade, export again and replace only the binary, keeping `data/` and `config.local.yml`. To rotate the access key, export again, or set `pwd_hash` to `"${BANBOT_DASH_PWD_HASH}"` and provide a new bcrypt hash in that environment variable.

### Developer deployment wizard

Start the strategy-enabled developer web server on `127.0.0.1` with `--password`. Sign in as `banbot` and open Trade. Select a compiled time-series strategy, a completed backtest, or a successful optimization trial. Choose a dedicated paper account and a free dashboard port. The running strategy binary executes the selected configuration and parameters.

Declare the paper account and its execution settings in the workspace. The local Hub must already have the corresponding `dry_run` account registered and ready. Set the Hub socket and the account's dashboard `api_server.pwd_hash`. The managed robot uses the workspace's market feed address `spider_addr`. Leave the account's exchange credentials unset. Use an environment reference such as `pwd_hash: "${PAPER_DASH_HASH}"` to supply the bcrypt hash with its literal dollar signs.

After preflight passes, launch the robot and keep its run ID for status and diagnostics. Open the dashboard when it is ready and sign in with the paper account name and dashboard password. Stop requests go through graceful robot shutdown. The run view shows shutdown stages and retains run history in the workspace.

After rebuilding the current strategy binary, restart the developer web server and create a new preview. If the dashboard is still unavailable after 30 seconds, the supervisor requests a graceful stop and records the startup failure when the robot exits.

For production planning, select a separate target account and environment, review the configuration diff and checklist, then follow the CLI deployment procedure above.

## Order types in live trading

Stop-Limit entries, OCO groups, multi-level take-profit and trailing stops work in both backtest and live trading (including live simulation). See [custom strategies](./strat_custom.md) for the fields and the [backtesting guide](./backtest.md#matching-semantics) for backtest matching. Live caveats:

- Stop-loss, take-profit and trailing stop follow `execution.protection_mode`: `software` lets the execution engine monitor prices (when unset it follows `execution.order_mode`: `local` → `software`, `exchange_first` → `native_preferred`), `native_preferred` prefers exchange conditional orders when the adapter supports them and otherwise falls back to engine monitoring; trailing stops are still monitored by the engine. While the program is stopped the Hub keeps handling the protections already on the account; local protection is inactive while the Hub is unavailable.
- When one pending entry in an OCO group fills, the unfilled siblings are cancelled with exit tag `oco_cancel`; on the default Hub path, of several members executable in the same tick only the earliest-created one is kept (see [custom strategies](./strat_custom.md)).
- Multi-level take-profit places the next level only after the previous one fills; `MoveSLToBreakeven` moves the remaining stop-loss once that level fills.
- Live order edits (`SetStopLoss`, `SetTakeProfit`, trailing stop, entry/exit limit) are submitted asynchronously. Several edits of one order (also on one bar, or while the previous one is in flight) are merged or resubmitted on the latest state of the account: the last value set for each field wins and no edit erases another. When a change cannot be applied, the strategy receives `EvtOrderRejected` (`Enter=false`; reason `protection_not_applied` for stop-loss, take-profit or trailing stop, `order_edit_not_applied` for a limit price), an error log names the order and the values not in force, and the order object returns to what the account holds; set the protection again if it is still wanted.
- The backtest-only `data_gap` / `delist` exit tags and the `bt_*` cost keys do not apply to live trading.

### Continuous futures and ex-date settlement

Dry-run and live trading share the back-test roll handling (`run_policy[].roll`) and expiry guard (`guard_days`): the data process watches the contract the continuous instrument maps to, relabels its bars onto the continuous series by the roll table, and the roll table is extended after each trading day's close; see [Continuous futures](./continuous_futures.md). Corporate actions such as dividends and splits are booked through the same translation as the back-test ledger, see [Corporate actions](./corp_actions.md). Embedded Hub accounts handle rolls and ex-dates as well; for a remote Hub account the same settlement host in the bot process delivers its events (ex-dates, day rolls, marks) over the Hub protocol, idempotently.



### Order submission failure policy and the order-rate guard

Strategy callbacks never wait for venue I/O: a command is frozen into the journal and handed to the single sender goroutine, which applies it to the owner asynchronously. Until the owner has accepted it the order reads pending; while the venue's answer is unknown it reads unknown (`TSOrderMgr.SubmitState(orderID)`) and is projected once reconciled. Each failure class is handled as follows:

| Class | What the adapter reports | Automatic retry | Shown to the strategy |
| --- | --- | --- | --- |
| Business refusal `refused` | `SubmitReceipt{Rejected, Reason}`: the venue answered about this request and created nothing (funds/margin, price limit, not tradable, lot/min notional, no short, T+N, reduce-only, precision, account restriction, position mode) | Never | One typed rejection (`EvtOrderRejected`, reason `venue_*`); the pending entry/exit ends |
| Rate limit / temporary `throttled` | `*SubmitThrottled` (the venue said rate limit / temporary ban, nothing created) | Exponential backoff with jitter under the same client id; attempts and total time are capped (`order_guard.throttle_*`) | When exhausted the order ends `venue_throttled`: one typed failure |
| Unknown outcome `unknown` | Any other error (`CodeExecutionUnknown`, timeout, network error after the write, 5xx) | Never resent; the order is Unknown, blocks ordinary submission and is reconciled by client order id by the owner | The order reads pending/unknown (`TSOrderMgr.SubmitState`); past `order_guard.unknown_deadline_secs` one typed failure `venue_unknown_outcome` (the order stays Unknown and keeps being reconciled) |
| Halted `halted` | The per-account order-rate guard tripped (`order_guard.max_orders`/`window_secs`) | Nothing is sent until an explicit reset; the halt is stored with the account, so a restart stays halted | The order is refused with `order_halted`; visible in the status `order_halt` (`halted`, `since_ms`, `reason`, `restored`), one ERROR log |

A protective exit (stop-loss / take-profit trigger) refused by the venue fires again every `order_guard.protection_retry_secs`, at most `protection_attempts` times, then is given up with a typed rejection. An entry or ordinary exit that is refused ends there; the next strategy signal enters again. A refused old-leg close of a contract roll is never resent at millisecond cadence: it is pre-checked against price limits, suspension and session before sending and retried bar by bar at most `close_retry_bars` times; after that the position stays on the old contract and the strategy receives `EvtRollClose` (`failed`) plus an alert. The new leg opens once, only after the old leg is confirmed closed, and a restart in any phase repeats nothing, see [Continuous futures](./continuous_futures.md).

The halted state (trip time and reason) is written to the account store before the tripping order is refused, so a process restart, crash loop or deploy leaves the account halted; `restored: true` marks a halt that came from an earlier process. If the stored state cannot be read the account fails to start instead of assuming it may send. Only an explicit reset resumes sending: an administrator calls `POST /api/bot/order_halt` (body `{"action":"reset"}`; `GET /api/bot/order_halt` reads the state), a Hub account uses the Hub protocol route `/v1/reset-order-halt` (`HubClient.ResetOrderHalt`). The reset writes the store first and then resumes sending, and is recorded in the remote audit (`order_halt`/`reset`). The throttle backoff (`throttle_*`) and the send-window count are not stored: a backoff is a wait of at most `throttle_total_ms` inside one submit, the venue created nothing, and after a restart the order is either still Prepared (sent again with a fresh budget) or already Sending/Unknown (never resent, reconciled by client order id); the window only counts the last `window_secs` of sends and the halted state itself is stored. A memory account (simulation without a store path) keeps its halt for the process only.

Config key `order_guard` (all fields optional, defaults apply): `max_orders` (orders per window before the account halts, default 300, negative disables), `window_secs` (60), `throttle_attempts` (4), `throttle_base_ms` (250), `throttle_cap_ms` (4000), `throttle_total_ms` (10000), `protection_retry_secs` (60), `protection_attempts` (3), `unknown_deadline_secs` (900). The legacy sender (`fenced_sender.go`) never retries (`retry=0`) and is outside the rate guard.

### Entry gate (close-only mode)

An account has an "entries allowed" gate that its execution owner enforces, so an external supervisor (such as bansite) can stop new entries without stopping the bot. Several reasons can close it at once:

| Reason | Source | Lasts |
| --- | --- | --- |
| `operator` | An operator calls `POST /api/bot/open_gate`, or the startup config `entry_gate.allow_open: false` | Until an operator reopens it; stored with the account, so it stays closed after a restart |
| `loss_stop` | The loss circuit breaker (`fatal_stop`) paused entries | Until `until_ms` |
| `maintenance_margin` | A paper account's equity fell below the maintenance margin of its positions | 10 minutes, extended while it stays below |
| `order_rate_halt` | The order-rate guard tripped | Until reset |

While the gate is closed, new entries are refused: the strategy receives `EvtOrderRejected` and the order event carries the reject code `entries_closed`. Exits, stop-loss / take-profit, reduce-only orders and protection orders are sent as usual, and an entry that was pending but not yet sent ends with `entries_closed` at the next tick (once). The part of a factor or strategy target that would open or add is held at the current position, an opposite target only goes flat, and the held-back part is reported to its strategy as `entries_closed` as well (visible in the log and the account events). `GET /api/bot/open_gate` returns `{"allow_open":false,"reasons":[{"code":"operator","since_ms":...,"by":"...","note":"..."}]}` (every reason has `code` and `since_ms`, and `until_ms`, `by`, `note` where they apply); `POST /api/bot/open_gate` takes `{"allow_open":false,"note":"..."}` (`allow_open` is required), needs the account role `operate`, `trade` or `admin`, and is written to the remote audit. `GET /api/bot/exec_status` shows the same state in `entry_gate`. The startup config `entry_gate.allow_open`: `false` closes the gate at startup, `true` reopens a closure stored earlier, omitted keeps the stored state.

## Live capability support matrix

Live trading and live simulation always go through the execution module (Hub or embedded account). The table lists how each capability is handled on this path: **supported**; **refused** (an error at startup or request time); **ignored** (the configuration key has no effect and a warning is logged at startup, startup is not blocked). Implementation notes for each item are in the repository file `doc/project/05_biz_orders_live.md` ("support matrix").

| Capability | Status | Current behaviour |
|---|---|---|
| Hedge (dual-side) position mode | Supported on Binance (incl. Aster) through `accounts.<name>.position_mode` | `oneway` (default) accepts a one-way exchange account only, `hedge` a hedge account only, `auto` whatever the account is in. The embedded start, the Hub registration and `tool check-account` apply the same rule and report a typed issue (`position_mode_mismatch`, `position_mode_unsupported`, `position_mode_unknown`). Switch the account explicitly: Dashboard board > Position mode (role `admin`), or `bot tool position-mode --account <name> --set oneway\|hedge` with the bot stopped. The venue needs no open positions and no open orders; the robot restarts afterwards |
| Spot, stocks, linear and inverse contracts (perpetual and cash-settled dated) | Supported (per instrument) | The account registers each instrument from `execution.instruments` and the venue metadata; one settlement currency per account |
| Multi-leg and inverse options, options without a resolvable underlying, instruments settled in another currency than the account | Refused (per instrument) | The account returns an unsupported error when it registers the instrument; for options see [Options and bonds](./options_bonds.md) |
| Testnet (`env: test`) | Supported (when the venue has a test environment) | Same order path as `prod` (persist before send, reconciliation, start checks, position-mode policy, multi-account dashboard) against the venue's testnet, sandbox or demo trading. Credentials come from `accounts.<name>.test`; a production key is never sent to a test host or the reverse. A testnet account is a separate account identity (account directory, sender lease, approvals and journal are separate from production), notifications carry `[TESTNET]` and the dashboard environment badge shows TESTNET. A trading venue without a test environment fails the start with `venue_no_testnet` (`modes.testnet` is `false` in `tool venues`) and never falls back to production hosts. Under `env: test` market data is read from production public endpoints without credentials and only the order session uses the testnet; non-live runs such as backtests treat `env: test` as `dry_run` |
| Per-order leverage, automatic tiered-leverage downsizing | Refused | Leverage is declared per account and applied by the Hub account owner; per-order leverage is rejected and orders beyond the venue tier are rejected by the venue |
| Dynamic `UpdatePairs`, pair rotation (`pairlists`, `pairmgr.cron`) | Refused / ignored | Pairs are fixed at startup; `UpdatePairs` returns an error, rotation keys are ignored with a warning |
| Back-test liquidation top-up `charge_on_bomb`, minimum open rate `min_open_rate` (when not 0.5) | Ignored | Warning; risk is handled by owner admission and the loss breaker |
| Wallet snapshot persistence | Refused (not written) | There is no wallet snapshot table; the equity curve is recorded in `equity_snapshot` |
| Stop-loss/take-profit/trailing stop, multi-level take-profit, OCO, order editing | Supported | See the previous section; `execution.protection_mode` selects engine monitoring or preferring native conditional orders |
| `fatal_stop` | Supported (semantics changed) | Enforced by the account owner on equity drawdown with a persisted pause |
| `take_over_strat` | Supported (partial) | External takeover records are restored as strategy orders; user-opened exchange positions are not auto-tracked |
| `close_on_stuck` | Supported | Closes through the account order manager when no candle arrives in time (only accounts whose manager is registered in this runtime) |

## 4. Notifications, DashBoard, and Monitoring
### Notifications and remote control

Configure WeCom, email or Telegram through `rpc_channels`. See [Notifications](./notifications.md) for templates, filtering and SMTP examples. Both `min_intv_secs` and `retry_delay` use seconds. On shared-account robots with several accounts, the Telegram command listener runs only on the first tradable account, but commands go to the runtime of the selected account (see [Notifications](./notifications.md#shared-account-hub-robots)). Delivery is asynchronous: receiving a message does not establish a new fill; check account state and logs during deployment.

Custom Telegram mode uses `token` and `chat_id`. Dashboard relay mode without a token provides a binding link in startup logs. An empty `secret` is generated; a manually supplied secret must be UUID v4. Relay mode needs outbound HTTPS and TCP 6788 to `www.banbot.site`; custom mode needs Telegram API access and can use a channel `proxy`.

Commands including `/orders`, `/close`, `/status`, `/disable` and `/enable` can affect trading. Confirm the selected account in multi-account operation. Channel authorization differs from Dashboard account roles; test delivery and control scope with a test account first. See [Notifications](./notifications.md) and RPC API for configuration.

### Signal scripts

Scripts with `slot: signal` are triggered by the live signal runner after a bar closes (waiting `DelayBatchMS`) or by a cron schedule, read closed bars only, and can be enabled, hot-updated, rolled back and disabled while running, without a restart. Scripts run concurrently with each other and serially within one script; a failing or slow script does not affect the others, and repeated failures roll back to the previous healthy version automatically. Activation settings and `ctx.state` live under `scripts/signal/` in the data directory and are restored after a restart.

- Scripts that only use `notify` can be enabled directly. Scripts with `trade` can only be enabled on dry_run/paper accounts, must be confirmed in Web or MCP, and need a carrier strategy (`carrier`) and a per-order cap (`max_cost`). **Trade capability is always rejected on real accounts (prod/test)**, and likewise on takeover, read-only and no-trade accounts.
- `ctx.enter/ctx.exit` only produce intents; the remote command service executes them (idempotent, audited, accounts checked again). At most 3 intents are accepted per call.
- Every bar/cron trigger, failed ones included, is added to the script run records shown on the script page; they are kept in memory (at most 500) and cleared by a restart.
- See [Notifications](./notifications.md) for the message type and Telegram commands. The robot startup code must call `runtime.StartScriptSignal`.

### DashBoard UI
The Orders page lists refused entries (why the bot did not trade) since the bot started, and every page warns when the market data looks stale although the bot still answers.

You can configure `api_server` in the yml file. This will start a web service simultaneously when the bot is launched. After the bot is started, you can access the bot's DashBoard using the configured username and password to view the trading overview and manage the bot.

Operations that ask for the password again (approval decisions, kill switch reset, lifting a risk freeze, script pre-authorization) limit failed attempts per client IP and user name (parameters as in `api_server.login_guard`); while locked they answer 429, even with the right password. A source (IP and user name) that signed in or passed such a check on this bot within the last 30 days is limited only by its own failures, so someone holding your login token cannot lock you out by typing wrong passwords; if you are locked and the bot was restarted, sign in again from your own network. Tripping the kill switch needs no password and is never locked.
```yaml
api_server:
  enable: true
  bind_ip: 127.0.0.1
  port: 8001  # Needs to be allowed in firewall or through nginx reverse proxy
  jwt_secret_key: '[very_strong_secret]'
  users:
    - user: ban
      pwd: 'replace-with-a-strong-password'
      allow_ips: []  # Allowed client IPs
      acc_roles:
        user1: admin  # user1 corresponds to the user key in accounts
```
In shared-account live trading, all accounts of time-series, factor and mixed robots share one `api_server` (one port, dispatched by `X-Account`, see [Dashboard API](./dashboard_api.md#multiple-accounts)); requests need `X-Authorization: Bearer <token>` and `X-Account`, see [Shared accounts and Hub](./execution.md#operation-and-troubleshooting). `/api/bot` uses JWT and account operations require roles. `/api/kline` and `/api/ws` require a login by default as well, and `/api/kline/csv/upload` also needs an operate, trade or admin role on some account; only `api_server.allow_unauthenticated_chart_api: true` opens `/api/kline` and `/api/ws` without a login (the upload still needs the login and a write role). The switch is off by default; keep it off for public deployments and restrict these paths at the reverse proxy.

The overview page (`/dash/board`) shows the account's ledger:
- **Cash by currency**: total, available, frozen, unsettled (T+N sale proceeds) and receivable per currency, plus the value in the base currency. A currency without a rate shows "Rate unavailable" and the base-currency total then reads "Total unavailable" with the currencies that lack a rate; it is never counted as 0.
- **Balances**: for a real account the total the venue reports (on derivatives it already includes unrealised profit) is the equity, cash is that total minus unrealised profit, and available is the venue's own available amount; open profit is never counted twice.
- **Positions**: long and short on separate rows with total, sellable, today and yesterday quantity, average cost, mark, unrealised profit (in the instrument's settlement currency and in the base currency), and the instrument's asset class, contract kind and market. A Hub snapshot carries net quantities only, so sellable, today and yesterday show `-`; a real account without a ledger shows the venue balance only.
- **Live alerts**: settlement degraded (settlement events cannot be applied, the ledger may lag), order guard halted (the order rate was exceeded and sending stopped until it is reset after investigation) and roll failed (the old contract could not be closed and the position stays on it).
- Leverage is shown only above 1x. The back-test result page lists the typed order rejections (for example `below_lot`, `no_short`, `insufficient_funds`) with counts, and the account list marks a day's profit that lacks an exchange rate.

Day-to-day checks and control:
- **Is it running**: every dashboard page shows the bot, account and environment (Dry run / Test / Production) in the top bar and the tab title. When the bot stops answering, a banner gives the time of the last answer; the figures below it are old.
- **Pause**: "Pause or close" on the overview jumps to the entry control. A pause stops new entries for that account only; open positions stay and can still exit, and 0 hours lifts it. To close positions, use Close on the Orders page: it lists what would be closed before anything is sent. Stopping the bot itself is done where its process runs.
- **What it did**: the Orders page shows each order's entry and exit reason (built-in exit tags are explained, a strategy's own tags are shown as written); the order detail shows the stop-loss and take-profit triggers, or "Not set".
- **Dry run with several accounts**: each account has its own order and equity history. Only a history recorded by an earlier version, which the accounts shared, can hold another account's rows; see [Dashboard API](./dashboard_api.md#multiple-accounts).

The web service mentioned above is started with HTTP. It is recommended that you set the `bind_ip` to the local or intranet IP of the server to prevent unauthorized access.

If you need to access the server's Dashboard from your local machine, you can connect to the server running the bot via SSH and then use port forwarding to forward requests from a local port to the server port:
```shell
ssh -L [local_port]:[server_bind_ip]:[server_port] [username]@server_public_address
# e.g. 
ssh -L 8001:127.0.0.1:8001 your_username@remote_server_address
```

:::tip[Tip]
If you need to expose the dashboard to the Internet, it is strongly recommended that you configure https through nginx and set a strong account and password.
:::

![image](/img/dash_login_en.png)
> When starting a live trading locally or after SSH port forwarding, the access URL for the robot is always 127.0.0.1:[port], where [port] is the value of `api_server.port`.  
> If you use an nginx reverse proxy, these two addresses should be the ones accessed from nginx, such as "https://bot.myserver.com/8001"

### Letting an AI operate a real account (advanced, off by default)

> **Read this fully before turning it on.** An AI can be wrong, misled, or caught by abnormal markets. Every real-account action moves real money, so this feature is off by default and several safeguards must be in place before it opens.

**How you are protected**

1. The AI can only *request* an action. A different admin must approve it in the dashboard and **re-enter their password**. An unapproved request expires after 2 minutes.
2. Every rule must state: a per-order cap, a rolling one-hour cap, **maximum calls per day**, **maximum notional per day**, an **expiry date** (30 days at most), and the allowed pairs and strategies. A rule missing any of them is not loaded.
3. Notional is estimated as "price plus a 0.5% slippage buffer" and is recomputed with the latest price at approval time and again right before each order. If the price moved too far the request is voided.
4. Anything odd (an uncertain outcome, 3 failures in a row) **pauses that AI** or trips the **kill switch**, and sends you a notification.
5. **Kill switch**: once tripped, every AI write is refused (your own manual closes in the dashboard still work). The AI can trip it to protect itself, but **only an admin who re-enters their password can reset it**.

**Steps to enable**

1. **Rehearse fully on paper (`env: dry_run`) first**: configure rules, let the AI request, approve it yourself, confirm it executes, then try the kill switch and a reset. Do not go live without this rehearsal.
2. On a multi-account robot every account has its own approval service: rules load per account (`rules[].account`), and approving one account's request never releases another account's. Every rule of every account must meet the hard limits below.
3. Under `api_server` set `mcp.enable: true`, `mcp.approvals.enable: true`, then `mcp.allow_real_account: true`.
4. Example rule (shrink the amounts to fit your capital):

```yaml
api_server:
  mcp:
    enable: true
    level: operate            # start with operate (close, pause entries); add trade only if you need it
    allow_real_account: true
    approvals:
      enable: true
      node: my-bot-1
      slippage_buffer: 0.005
      rules:
        - principal: agent1          # the login used by the AI; its account role must be read-only such as guest
          account: my_account
          actions: [close_order, pause_entries]
          pairs: [BTC/USDT]
          strategies: [my_strategy]
          max_order: {USDT: 200}            # per order
          max_cumulative: {USDT: 500}       # rolling hour
          daily_max_notional: {USDT: 1000}  # per day
          daily_max_calls: 5                # per day
          max_calls: 10
          max_in_flight: 1
          valid_until: "2026-12-31T00:00:00Z"   # at most 30 days ahead; renew when it lapses
```

5. Restart the bot and read the startup log. `agent approvals are ENABLED on a real account` means it is on; if the log lists missing items it stays off.
6. Start small: allow only risk-reducing actions such as `close_order` and `pause_entries` first. Consider `force_enter` only after a week without surprises.

**Suggested limits**: per order at most 2% of capital, per day at most 5%, expiry about one week, renewed when used up.

**In an emergency**

- Call `POST /api/bot/kill_switch` with `{"action":"trip","reason":"why"}` and a dashboard token of an admin/trade/operate role. It takes effect at once and survives a restart.
- Creating an empty file `mcp-approvals.block` in the data directory also trips it; remove the file before you can reset.
- Resetting needs an admin to re-enter their password. Find out why it tripped before you reset.

### Run diagnostics

Use the links on strategy jobs and order details to open charts, series, logs, audit, or execution. Links retain the node, account, instrument, and selected time window. To open a shared link, sign in to the same node and account in your dashboard.

Order details show the available lifecycle events. Logs match the loaded process log, and audit matches recent records for the account by order ID or job. Execution shows in-flight and unconfirmed orders, unassigned positions, the latest loss-stop trip, and recorded shutdown stages for the robot and Hub owner.

### Monitoring
`check_bot.sh` checks only for a configuration filename in process arguments. The `live` argument below matches `live.yml`, not the `trade` subcommand. Also monitor Hub recovery warnings, account freezes and market-data availability; process liveness does not prove protection is active.

You can use `crontab` to periodically execute the [doc/check_bot.sh](https://github.com/banbox/banbot/blob/main/doc/check_bot.sh) script of the repository (copy it to the server first; `/ban/check_bot.sh` below) to check whether the bot is alive; it sends an email only when the process state changes (running/stopped).
```shell
# for centos 8
dnf install mailx
vi /etc/mail.rc
```
Sample configuration:
```text
set smtp=smtps://smtp.gmail.com:465
set smtp-auth=login
set smtp-auth-user=your_email@gmail.com
set from=your_email@gmail.com
set smtp-auth-password=your_email_password
set ssl-verify=strict
```
Test the email sending function:
```shell
echo "Test email body" | mail -s "Test email subject" recipient@example.com
```
Open crontab:
```shell
crontab -e
```
Add a line:
```text
*/5 * * * * /ban/check_bot.sh live user1@example.com user2@example.com
```
Grant execution permissions to the script:
```shell
chmod +x /ban/check_bot.sh
```

### Scheduled inspections

`banbot inspect` runs separately and reads market, strategy, reconciliation, circuit breaker, order, audit and log status for configured bot accounts. Create a dedicated dashboard user with access to the monitored account. Restrict the user's account role and MCP access to `read`. Inject the user's JWT through an environment variable and rotate it before expiry. Use the browser-accessible HTTPS origin for a remote node or a literal loopback IP for local HTTP.

```yaml
# inspect.yml
interval: 1m
timeout: 10s
repeat_after: 30m
order_age: 10m
disk_min_free_percent: 10
nodes:
  - id: local-paper
    origin: http://127.0.0.1:8001
    account: paper
    token_env: PAPER_INSPECT_JWT
    results_dir: /var/lib/banbot/inspect
    disk_path: /var/lib/banbot
    # silence_until: 2026-12-05T13:00:00Z
    # series: [{sid: 123, timeframe: 1m, bars: 20, lag: 1m}]
```

Create a dedicated results directory that the inspector can write and the robot can read. Snapshot files are created with mode `0600`. Set `BANBOT_INSPECT_RESULTS_DIR=/var/lib/banbot/inspect` on the robot and open **Inspection** in the dashboard. For remote inspection, mount each node's results directory into its corresponding robot service. Start with `banbot inspect --config inspect.yml --once` to publish one batch, then omit `--once` to run on a schedule.

Set the optional `disk_path` for a same-host filesystem on Linux or macOS. An optional `series` check uses the symbol SID for a continuously traded K-line series. It checks 20 bars by default and allows one bar period of lag for storage visibility. Order age uses the intent's market observation time, so long-lived working orders may also be flagged. Checks with insufficient evidence appear separately.

To send alerts from the scheduled process, pass `--services-config inspect-services.yml`. The file accepts the existing `rpc_channels` and `mail` settings for WeWork and email. Scope recipients with each channel's `accounts` filter and inject secrets with `${ENV_VAR}`. Alerts include the source node, account, snapshot time and a link that resolves against the browser's registered robot accounts. The optional `--summary-model` uses `llm_models` from that file. It requires `agent_share_trading_data: true` on the selected model and sends only rule codes and counts.

Keep `results_dir` across restarts and use one scheduled inspector per target. A persistent finding can alert again when `repeat_after` elapses. If the inspector cannot read or write deduplication state, it still publishes snapshots and skips alerts for that target in the current sweep.

## Behaviour on upgrade: paper history and performance scores {#upgrade-history-scores}

This applies to a bot upgraded from a version in which `dry_run` accounts shared one order history and all runs of a data directory shared `strat_perfs.yml`.

**Order history of dry-run accounts**

- Each account now has its own history. The old one stays with one account: the first by name that has orders in it. Nothing is moved or deleted; every other account still sees the orders it had written there, and its new ones are separate.
- The equity curve recorded before the upgrade stays with that one account and may mix several accounts (marked `history_shared_across_accounts`).
- A renamed account is a new account with an empty history.
- One bot run as separate processes, one account each: the first process takes the old history. If it has no orders of its own there (for example it was renamed), it shows the old orders until the process of the account that wrote them has started once; from then on each account sees its own.

**Strategy performance scores (`strat_perf`)**

- Live runs, dry runs included, write `<data dir>/strat_perfs/<bot>.<env>.<account>.yml`. Long names are shortened and end in a hash. A job without a score in that file is still sized from `strat_perfs.yml`; on `prod` and `test` the log lists those jobs once at start-up. Moving `strat_perfs.yml` away starts them at 1.0.
- Each account of a multi-account bot now learns separately.
- Renaming a bot or an account falls back to the scores of `strat_perfs.yml`. Moving from `test` to `prod` carries no scores over.
- Scores of strategies with `_` in their name are now saved. After the first write and the next restart such jobs start from the saved score instead of 1.0.
- `strat_perfs.yml` no longer changes. Backtests with `strat_perf` and scripts that copy it see the old scores; the current ones are in `strat_perfs/`.

## Factor and cross-sectional engine

Factor/mixed live strategies also default to Hub. They do not require a factory named `verified-session`; that name is a custom production embedding example. Missing real execution, normalized metadata, data visibility/funding or reconciliation evidence fails startup. Provider registration and YAML validation do not establish real-venue acceptance.

Remove historical archive input, warm up and install current subscriptions, then admit targets after reconciliation. Live rejects every history combination method. `InitialNAV` deposits no live funds. See [Multi-factor strategies](./factor.md) and Factor API for behavior, pair registration, results and limits.

## Resource and control boundaries

entry assembles the Runtime, accounts, exchange, sources and services for one live run. Shutdown waits for workers and callbacks before releasing owned resources. Embedded callers must inject dependencies and follow the owner’s Close/Stop/Join contract; changing package configuration cannot safely switch an active account.

Live HTTP/WS and RPC provide control and observation through the session’s snapshot, accounts, clock, orders and wallets. They do not own the factor graph or computation state. Development WebUI factories create separate backtest Runtimes; their task boundary differs from the live ApiServer session. See Web API, RPC API and Runtime API.
