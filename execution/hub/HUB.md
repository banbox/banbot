# Hub

The Hub (`execution/hub`) hosts request-owned execution accounts for other processes. Package layout, data flow and the
wider execution model are in `doc/project/06_execution.md`; the order-manager side is in
`doc/project/05_biz_orders_live.md`. This file keeps the Hub-specific protocol and operating rules.

## Process boundary

Prod and dry-run time-series, factor and mixed entries use the private Hub client when `live_provider` is omitted,
`banexg` or `hub`. A missing Hub fails closed: a robot never falls back to a local sender. Robots own public inputs,
computation and projections, not execution accounts or private streams. Explicitly registered production embedding
providers stay opt-in and cannot be mixed with Hub accounts in one robot; dry-run entries reject embedded live adapters.
Backtests run in-process (mixed factor + time-series replay uses `ReplayHub`, an in-process Hub over the backtest
account). Starting a Hub does not take over positions of another process: stop that owner first.

An embedded production time-series robot (and the time-series part of a mixed robot) uses `hub.EmbeddedHub` /
`LocalHubPort`: the same commands run the Hub handler directly on deep copies of request and response, with the same
failure mapping as the socket and no request-size cap. The embedded Hub wraps the robot's own `SharedAccount`, never
closes it, always admits pending feeds, and runs a 1 s pending tick that only logs failures. It has no socket and no
market stream.

## Commands and configuration

```
banbot hub --datadir /absolute/data
banbot hub --datadir /absolute/data --execution-socket /private/path/hub.sock
```

`spider` is an alias of `hub`. Public market data still uses `spider_addr` (default `127.0.0.1:6789`). The private
endpoint is `<datadir>/execution/hub.sock`; `execution.hub_socket` overrides it, also per account.

The Hub accepts `env: prod` and `env: dry_run` only. Production registration needs an explicit
`execution.sender_lease_dir`, resolving to the same absolute directory as every other process that can send for that
physical account; a lock in another directory is not a sender fence. The Hub reads storage and public-market settings
but never initializes accounts from YAML: public miners receive no account credentials or SDK options, and arbitrary
exchange SDK options (custom endpoints, proxies) are not inherited.

## Files under `<datadir>/execution`

| Path | Content |
|---|---|
| `hub.sock` | Private Unix socket, mode 0600 |
| `accounts.json` | Credential-free account manifest (identities and environments), mode 0600, atomically replaced and fsynced, written before account initialization |
| `<account>/host-declaration-v1.json` | Credential-free original capital, risk and instrument universe of an account, published before the venue or account is created |
| `<account>/lifecycle.json` | Account lifecycle record, served read-only by `/v1/lifecycle` |
| `robots/ts-<hash>.json`, `robots/ts-local-<hash>.json` | Robot-side journals of `TSOrderMgr` (socket robot, embedded robot); not execution ledgers |

Live ledgers live under host-selected hashed paths; clients cannot choose them. Dry-run accounts use a durable
`PaperAdapter` and a SQLite store, never a real execution adapter. Its append-only venue journal restores receipts,
client IDs, resting orders, cancellations, cash, fees, cost bases and quotes; missing or corrupt journals and changed
initial paper cash, fees, slippage or model fail closed. Funding and terminal settlement commit ledger and simulated
venue changes atomically. Backtest paper adapters stay memory-only.

After a restart the manifest accounts load as `waiting_authentication`, a warning states that local protection is NOT
active, and `RecoveryStatuses` exposes the obligation; a robot must `Register` again (no credential provider exists, so
nothing is restored while every robot is offline). A subset robot that registers first authenticates against the stored
host declaration and joins through contributor admission; it cannot become a replacement bootstrap owner. A ledger
without the declaration fails closed. The Hub does not restart a public feed or protection from the manifest alone.

A running robot does this by itself. Its client is kept (`HubClient.Keep`, `hub_keep.go`; `entry.keepRobotHubAccount`):
it asks the Hub every `HubKeepInterval` (2 s) and on every failed call whether the account is still held, and after a
restart sends the same registration again, one attempt at a time with backoff up to 10 s. Everything else the account
needs (orders, lots, protections, writer claims, lease bindings, policies) is in the ledger. Until it succeeds every
command fails with `account.ErrHubUnavailable` (`ErrHubAccountNotRegistered` when the Hub answers without the account;
a request whose answer is late or lost on a Hub that was reached fails without it and uses up its attempt),
so entries are refused or wait, exits stay journaled and are resent under their own command identity (at most 5 s
apart), and edits spend none of their attempts. Lost for longer than `HubKeepGrace` (5 s), the run sets the
`hub_unavailable` condition and logs one error; both end with the registration. A robot built before the client was
kept never registers again: restart it after the Hub.

The manifest is shared by every process of the data directory. A Hub hosted inside one `trade` run calls
`ScopeRecovery` with that run's accounts: it logs (at info level, since the run registers them next) and serves only
their records, so no run sees another run's account names; the other records stay on disk. `bot hub` reports the
whole manifest, to its own log and to every client of its socket. A record is never removed: an account dropped from
every configuration stays listed by `bot hub`.

## Client surface

`hub.NewHubClient(socketPath)`, `*Hub` and `*LocalHubPort` all implement `hub.HubAccountAPI`
(`execution/hub/hub_port.go`: `HubPort` = `HubOrders` + `HubQueries` + `HubPolicies`, plus `HubOperations`). The robot-side
subset used by `biz/orders` is `account.HubPort` (`execution/account/ports.go`). Each command is declared once in
`execution/hub/hub_routes.go`. An account is created by the first accepted request; client disconnect or `Close` does
not stop it, Hub shutdown cancels and joins account work and closes store and exchange.

- `Register` (`HubAccountRegistration{Account, Env, Configuration}`): concurrent and idempotent for an identical
  configuration, inconsistent repeats fail. The entry factory decodes `entry.HubAccountConfig` (exchange, instrument
  units, strategy capital, risk limits, credentials or paper costs/cash).
- `RegisterContributor`: adds a robot to an authenticated account without resending the account configuration. Capital
  comes only from unassigned cash; capital, risk cap, the immutable instrument allowlist and the receipt commit
  together. Instruments must already exist in the account's adapter; this is not dynamic symbol expansion.
- `ClaimStrategyWriter` / `WriterLease`: a stable writer ID plus expected epoch claim a durable strategy epoch. Target,
  pending, exit and policy commands carry the epoch and a positive, increasing strategy sequence (one highwater across
  command types). Retry an accepted command with the same identity and payload; never mint a new sequence just to retry.
- `RebalanceStrategy`, `ResumeStrategyTarget`: one strategy's absolute target patch or full update; the owner carries
  the other strategies, takes its own visible quotes and never trusts the client's quote or send clock. The retry
  identity and first effective request commit with the plan. `ResumeStrategyTarget` restores an accepted target by its
  source proposal fingerprint and never recomputes it from a newer price.
- `AcceptPolicyBatch`, `PolicyEvidence`, `ResumePolicy`, `CancelPolicyEntries`: policy state, targets and receipts
  commit atomically, including lost-ACK replay; Hub-observed quotes are frozen in the same transaction. Policy
  cancellation is writer-fenced and durable; an interrupted accepted cancellation stays fenced across reconciliation and
  restart and needs controlled recovery (no operator completion tool exists).
- `SetLossStopPolicy`, `LossStopStatus`: the account equity loss breaker (`fatal_stop`); realized results, fees, funding
  and floating losses count and the pause is shared by every robot. The owner reports it and does not refuse a command
  that already arrived, so robots query it before freezing an entry command.
- `EntryGateStatus`, `SetEntryGate` (routes `entry-gate`, `set-entry-gate`): the account-wide "may open new positions" gate
  enforced by the owner. The merged status lists why it is closed (`operator`, `loss_stop`, `maintenance_margin`,
  `order_rate_halt`); only the operator reason is set here and it survives restart. While closed, a new entry is refused
  as `entries_closed` and owner plans are clamped to reductions; exits and protection are never refused. Web endpoint
  `POST /api/bot/open_gate`, startup state `entry_gate` in the configuration.
- `SetAdmissionPolicy`, `AdmissionStatus`: account-wide `max_open_orders` / `max_simul_open`, enforced by the owner
  on `create` (typed `admission_limit`). Each robot registers under its writer ID; the owner keeps the most
  restrictive non-zero value per field, an empty policy deregisters. Open lots are held or pending lots carrying
  `TimeSeriesMetadata`; a bar round is the request timeframe window aligned from `Metadata.CreatedMS`. State is
  checkpointed under `account-risk/admission-v1` with the accepted create. The robot-side check stays as an early filter
  and covers per-strategy limits.
- `Snapshot`, `VisibleQuote`, `DefaultLimitPrice`: read-only queries. Default liquidity-based limit prices come from
  the owner, not robot-side SDK calls. Factor-only and time-series robots read account metrics through
  `orders.HubAccountReader` (`biz/orders/ts_account_reader.go`) (1 s cache, 3 s timeout per refresh).
- `TimeSeriesProjection`, `ProjectionEvents`, `AdvanceProjection`: snapshot, pending book, TS metadata and a bounded
  committed-event page captured inside account admission. Reads do not advance the cursor; consumers acknowledge only
  after applying events. These are request/response APIs, not server push.
- `ObservePendingFeed`: durable, deduplicated feed-clock observations.
- `RecoveryStatuses`, `DashboardStatus`, `DashboardTargets`, `OrderHaltStatus`, `ResetOrderHalt`, `AccountRisk`,
  `StrategyTotals`, `InstrumentSettled`: lifecycle, dashboard and risk reads and the order-halt reset.
- `bind-lease`, `unbind-lease` (`HubClient.BindLease`): bind (and, by the holding run, remove) a robot's placement lease to its strategies,
  enforced by the owner across Hub restarts; protocol in `doc/project/06_execution.md`.
- `unfreeze-risk`, `align-exchange` (`Hub.UnfreezeRisk`, `Hub.AlignExchange`): operator recovery of a frozen account;
  `exchange-data`: the Dashboard's private exchange reads through the owner.
- `order-reopen` (`Hub.ReopenRejectedOrder`): audited reopening of a rejected order, see
  `execution/account/RECOVERY.md`.
- `settle-event` and `settle-market` (`execution/hub/settle_remote.go`): remote delivery of ledger time events and
  paper bar market state from the process that owns the calendar and bars; protocol in
  `doc/project/06_execution.md` (remote settle events).

### Pending and exit commands

`ApplyPendingCommand` takes a stable command ID and the expected per-lot revision and supports `create`, `edit_limit`,
`cancel_entry`, `set_protections`, `set_exit`, `edit_exit_limit` and `cancel_exit`. Identity, revision, pending book and
strategy targets commit atomically; venue cancellation and its final fills settle before replacement targets, and a
retry resumes an unsent current plan, never an obsolete plan or an uncertain send. `PendingOrders` returns the
authoritative definitions with `CommandRevision`; runtime trigger/fill/native state is read-only and creation takes a
`PendingCreateSpec`, never a caller-supplied runtime book.

- `cancel_entry` cancels the remaining entry only and keeps filled inventory and its protection; it does not close.
- `edit_limit` changes an active entry's limit only, keeping its stop/trailing latch and total quantity.
- `set_protections` replaces the whole lot protection configuration and resets local anchors (including the trailing
  anchor) after settling old native protection; an exit in progress is not cancelled.
- `set_exit` cancels the remaining entry and replaces any exit after settling native protection and cancellation final
  fills. Size is a reduction of final held inventory, capped at it; zero means full close; it never reverses a lot or
  resumes the entry. An empty lot accepts it as a no-op.
- `edit_exit_limit` keeps the original absolute goal and latches; cancellation final fills can satisfy the goal without
  a second reduction. `cancel_exit` keeps held inventory and protection and does not resume the entry, so protection
  may trigger on a later evaluation.
- Exit commands take timestamp expiry only, use the lot's existing placement policy and never accept client-authored
  runtime or venue state.
- `PendingCommand.Metadata` commits typed TS selector/presentation identity (immutable across edits; a short direction
  must agree with the entry side) and an opaque JSON payload that keeps the original request and custom fields.
- Bar expiry needs an explicit feed identity and countdown; clients cannot introduce a quote-bar clock. New entries bind
  their clock to owner acceptance time, so older queued closed facts do not consume a new order's lifetime. First-time
  remote `StopBars` admission requires the host's public feed validator (timeframe and SID identity are checked and the
  source pinned); unsupported clocks or an unready source are rejected before the book changes, while receipt retries
  keep their acceptance.
- `ApplyTimeSeriesExit` selects one strategy's TS lots inside account admission and consumes one quantity-unit budget
  across them (selectors: symbol, timeframe, order ID, entry tag, direction, filled/unfilled; close delay and force).
  Cancellation final fills settle before sizing; a partial remaining entry can resume. Metadata, revisions, acceptance
  events, receipt, book and target plan commit together. Not an all-strategy atomic batch.
- Take-profit ladders (`TakeProfits`) are robot-side over `set_protections` follow-ups; the owner keeps one take-profit
  per lot. OCO groups (`PendingCreateSpec.OCOGroup`) are resolved by the owner (`execution/account/pending_oco.go`, in the
  autonomous tick and in command admission) and the robot also sends `cancel_entry` follow-ups. Of several members
  executable in one tick only the earliest-created stays (`oco_simultaneous`); once a member has a fill its unfilled
  siblings are cancelled (`oco_filled_sibling`); members with fills, live orders, reservations or exits are never
  cancelled.

Successful acceptance is not proof of venue execution. After a transport failure retry exactly the same ID and payload
and inspect the book; unknown venue outcomes need authoritative recovery, never blind resubmission.

### Owner refusals

Preparing a plan is one local transaction, so a refusal leaves no receipt, revision, plan or pending definition. A
closed code set (`limit_off_tick`, `risk_limit`, `spot_short`, `self_cross`, `admission_limit`, `account_not_ready`,
`entry_before_unfreeze`, `stale_entry`, `entries_closed`, `order_halted`, plus `venue_minimum`) is classified by `RejectedError` (`execution/ledger/hub_rejection.go`); the RPC
returns the fixed code, never error text, and the client restores `ErrVenueMinimum` or `*RejectedError`.
`venue_minimum` is reported for any operation and `order_halted` for any new command while the order-rate guard is tripped; the others only for `create`, because refusing an exit, edit or
protection change can stem from another lot of the same plan and dropping it would leave a position unmanaged. Do not
resend a refused command unchanged. Limit prices (not trigger levels) are tick-checked at admission.

## Autonomous behavior

- One strategy's long and short exits of the same instrument that meet in one plan cross internally at one price with
  no venue order. Other same-strategy oppositions are refused as `self_cross` and sequenced
  (`account/pending_sequence.go`: reductions first, the opposite increase waits one tick). A deterministic refusal is
  then isolated to one admitted, increasing, not-yet-working entry (`account/pending_isolation.go`, at most 8
  exclusions; the entry ends `Canceled` with a `pending-isolated:<lot>` checkpoint). Unclassified errors, errors after
  commit, reductions and entries that never passed owner admission still fail the step and freeze the account.
- A private trade report carrying our client ID and an exchange ID not yet recorded by the submit receipt (an instant
  market fill) is attributed to that order; two different recorded exchange IDs conflict.
- Account market subscriptions outlive the requesting robot. Websocket messages are only identity wake-ups and
  execution reads an independent REST book snapshot (the pinned SDK reuses mutable book pointers), which adds latency
  and does not guarantee capture of transient crossings. A failing source withdraws the quote and retries; dormant,
  unexposed symbols without quotes do not block others, but carried exposure that cannot be valued blocks risk
  admission and stale marks are never substituted. Reconciliation cadence, transient-failure handling and quote reuse are
  described in `doc/project/06_execution.md`.
- The Hub pins required public 1m closed series independently of robot subscriptions. Facts are delivered in per-SID
  order (the save callback only queues them), whole-minute buckets build strategy clocks such as 5m or 1h, and
  incomplete first buckets, gaps and sub-minute frames are not presented as complete. SID and symbol identity is
  validated for every account/instrument/feed binding, and a failed advancement retries the accepted fact without
  double counting. Pins last for the host lifetime; dynamic pin removal and replay of host downtime do not exist.
- Paper funding: the dry_run account settles perpetual funding from the venue's published rates (`funding_policy:
  venue-rate`, the default; `explicit-zero` charges none). `entry/hub_paper_funding.go` polls every minute and books the
  same `BookEvent` as backtest funding; settlements before the feed started are not caught up.

## Security and lifecycle

Private account traffic never enters public spider broadcasts. The socket is mode 0600 and its directory must not be
group/world writable; every client of the same OS user may operate every registered account (no multi-user or
strategy-level authorization), and there is no network transport. That includes `reset-order-halt` and `unfreeze-risk`:
any local client that can open the socket can already register and trade the account, so per-account authorization on
single routes would protect nothing. Operator authentication for them is done by the callers (the Dashboard's admin role
and password recheck, Telegram's chat allowlist). Existing sockets are not unlinked or taken over;
shutdown unlinks only the inode it created. After a host crash, verify the old owner is stopped before removing a stale
socket. Credential-bearing factory errors are not returned over RPC; the host logs them privately.

## TS projection delivery and robot journal

`orders.TSOrderMgr` (`biz/orders/ts_order_mgr.go`) is the robot-side facade. It drives replayable projections: hydration sees the latest snapshot, which
can be newer than the event page, so historical callbacks derive event-time state from committed payload and postings.
Acceptance callbacks use the metadata snapshot retained in the immutable event. Callbacks run outside account
admission and delivery is at least once with stable per-event/strategy/lot IDs; consumers deduplicate side effects
durably. Restore hydrates first and acknowledges the captured snapshot without dispatching history.

The robot journal under `<datadir>/execution/robots` freezes commands, writer identity and sequence, and
projection/callback progress behind a single-process file lease. Keep it across restarts and never invent new command
identities to resolve lost ACKs. A journal that still carries records of the removed shared facade (`Migrated`,
`Imported`) is refused at start: flatten the account and remove the journal first.

No test run and no `hub` start performs live account operations or ledger migrations.
