// Package account is the account service: the single writer of one physical account and everything that runs
// inside its serialization boundary.
//
// AccountOwner / AccountHandle serialize local work (DoLocal) and fence network writes (OwnerExecutor);
// SharedAccount owns the Store, the adapter, the report loop and the pending-order engine, and
// SharedAccountBorrow is the per-runtime view with release semantics. The package also holds the
// ExecutionAdapter contract (implemented by execution/venue), the SimulatedVenue contract of the paper
// venue, the strategy policies (acceptance, admission, loss stop, order halt, submit guard, reopen),
// pending orders and time-series commands, the settle ports, startup recovery and the read-only reports.
//
// Invariants:
//   - Single writer: only the AccountOwner of an AccountKey mutates the account; borrowers go through
//     SharedAccount and every write is serialized by DoLocal.
//   - Persist before send: OwnerExecutor.Send submits only an order already committed as Prepared; an
//     unknown submit outcome is never resent, it is reconciled by client order id.
//   - Venue reports are facts: transient read errors never imply "does not exist"; only an authoritative
//     report moves an order to a terminal state.
//   - Adapters are reached through interfaces defined here (ExecutionAdapter, SimulatedVenue); this package
//     never imports hub or venue.
//   - This package imports execution/store, execution/ledger and execution/dnum among the execution packages.
package account
