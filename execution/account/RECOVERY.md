# Rejected orders with late fills

## Safety boundary

An authoritative not-found result can close a transmitted zero-fill order as
`Rejected`. A later fill contradicts that evidence. `Store.ApplyFill` rejects
fills for `Prepared` or `Rejected` orders; the failed transaction must not
consume the event ID, change balances, create lots, or advance the checkpoint.
This is intentional fail-closed behavior, not permission to discard the fill.

`OwnerExecutor.Recover` skips zero-fill rejected orders with no exchange
identity, so restarting or repeatedly calling recovery does not repair this case.
The supported way out is the audited reopen command below. Do not edit the SQLite
order state, delete dedup rows, resubmit the intent, or book the same fill as both
an external position and a strategy fill.

## Reopening a rejected order

`OrderReopen` (`store/order_reopen.go`; `OwnerExecutor.ReopenRejectedOrder`, `Hub.ReopenRejectedOrder`,
Hub route `order-reopen`) moves a `Rejected`, unfilled order to `Unknown` through `orderStep`
(`EventReopen`) and appends an `OrderReopen` event (the command with operator, reason and venue evidence,
plus the state and attempt it overrode) and a recovery attempt result, in one transaction. It requires the
operator, the reason, the venue evidence and the exact stored client identity; replaying the same command is
a no-op and reusing its ID with other content fails. It books nothing and sends nothing: after it, normal
recovery (`OwnerExecutor.Recover`: client-ID query, authoritative fill history) or the late fill itself
(`ApplyFill`, legal from `Unknown`) settles the order. Follow the incident procedure below first. A web
operator endpoint is not wired yet; use the Hub client.

## Group commit and recovery

`Store.ApplyFills` (used by `OwnerExecutor.ApplyTrades` and by the fills of an acknowledgement or recovery
receipt) commits the fills of one owner step in a single transaction. A crash, cancellation or failing member
rolls the whole group back: no event ID is consumed and no highwater moves, so recovery replays the complete
venue history and the per-event idempotency makes any prefix that did commit a no-op. A group never contains a
send: every command row (`Sending`, cancel attempt) is committed by its own transaction before the adapter
call, so a crash between a group and a send leaves the durable state the same as without grouping.

Stores older than schema 6 keep JSON order, `ExchangeFill` and `OrderState` payloads until opened once by this
code (schema 5 introduced the compact order and fill forms, schema 6 the compact `OrderState` event and its
`order_id` column value); the upgrade rewrites them inside one transaction (see `store/storage_schema.go`), so an
interrupted upgrade leaves the old file intact. Only rows whose compact form renders back to the identical JSON
are rewritten; every reader (`EventsAfter`, the order lifecycle, archives) understands both forms. A database
opened by this release can no longer be read by an older one. Back up the database (with its WAL sidecars) before the first open of a new release.

## Entries excluded by the owner are not rejected orders

When the autonomous pending tick is refused with a deterministic pre-commit
code (`limit_off_tick`, `risk_limit`, `spot_short`, `venue_minimum`), the owner
may end one admitted, increasing entry that has no live venue order or
reservation, in the same commit as the plan that excludes it
(`account/pending_isolation.go`). The lot ends `Canceled` with a `pending-isolated:<lot>`
checkpoint and a `StrategyAcceptedEvent` carrying `Rejected`. This is not an
exchange `Rejected` order: nothing was sent, no fill can contradict it, and no
repair or account freeze follows. Unclassified errors, errors after commit,
reductions, and entries that never passed owner admission (the former backtest-only
`SharedOrderMgr`, now removed, wrote its pending book directly) are not isolated; they fail
the private report step and the account stays frozen until reconciled.

Transient venue read failures (network, timeout, rate limit, temporary ban,
overload, indeterminate result, deadline, account depth not yet visible) are not
failures of that step: the worker skips the tick, the account stays unready and
refuses new entries (`account_not_ready`) until a reconciliation succeeds, and no
freeze or repair follows. A freeze logs `account frozen by the private report worker`
with its reason and error.

## OCO siblings cancelled by the owner are not rejected orders

An OCO entry group member cancelled by the owner (`account/pending_oco.go`, reason
`oco_simultaneous` or `oco_filled_sibling`) ends `Canceled` in the same commit
as the plan, with a `pending-oco:<lot>` checkpoint and a `StrategyAcceptedEvent`
carrying `Rejected`. Nothing was sent for it, no fill can contradict it and no
repair follows. Members with fills, live venue orders, reservations or exits
are never cancelled.

## Order state transitions

Every write of an order state goes through `orderStep` (`ledger/orderfsm.go`), including recovery. An event the table
does not accept in the order's state (for example a fill for a `Prepared` or `Rejected` order) returns
`*IllegalTransitionError` and the enclosing transaction rolls back; nothing is consumed or advanced.

## Incident procedure

1. Stop new strategy submissions for the affected physical account and stop
   every process that can submit for it. Preserve the account freeze and sender
   ownership boundary. A direct `Store.ApplyFill` error alone does not freeze
   the account; callers must stop admission explicitly. The managed private
   report service records report/recovery failures through `FreezeFailure`.
2. After all writers stop and join, preserve a consistent backup of the
   execution database, including any SQLite WAL sidecars. Keep the original
   database unchanged. Save redacted logs and the failed fill payload.
3. Collect venue evidence through the adapter: account and settlement domain,
   instrument/version, client ID, exchange order ID, trade IDs, event times,
   executed quantity, cost, fees/currencies, final order state, and the original
   authoritative-absence response and observation time. Obtain complete trade
   history as well as the final order snapshot; a single stream event is not
   proof of a complete cumulative snapshot.
4. Compare the evidence with `Store.Order`, `Store.OrderAttempts`,
   `Store.Snapshot`, and committed events. Check for another local order with
   the same venue identity and for replacement orders already sent after the
   rejection. Reconcile venue cash, positions and all active/conditional orders.
   Identify whether the adapter incorrectly asserted authoritative absence.
5. Escalate the evidence and backup for an audited repair. Remain stopped if
   attribution or history completeness is uncertain. If immediate venue risk
   reduction is necessary, use the account's established manual risk procedure,
   record its orders/trades separately, and include them in the repair evidence;
   do not launch a second bot sender while the owner is active.

## Repair acceptance criteria

The reopen operation validates (the order identity, the exact client ID and the event-log record are implemented; the history completeness, cash and position reconciliation remain operator steps). It must validate the account owner, original
submission attempt, immutable allocations and exact client/exchange identity;
retain the original rejection evidence; append a separately authorized repair
event; and replay complete cumulative quantity/cost/fee highwaters atomically
with fill dedup, lots and cash. It must reject a different order identity,
overfills, conflicting replays, already-attributed fills and insufficient
history. Test restart/replay and rollback on every supported storage backend.

Validate the repair on a backup with no network submissions first. Resume only
after cash, position, attribution and active-order reconciliation pass, the
adapter's absence contract is corrected if necessary, and the account's normal
recovery/reconciliation gates explicitly release admission. A zero unexplained
cash difference alone is not sufficient evidence to clear a risk freeze.
