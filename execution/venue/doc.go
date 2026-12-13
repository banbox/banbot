// Package venue implements the ExecutionAdapter contract of execution/account against concrete venues.
//
// BanexgAdapter adapts a banexg exchange (capability proofs, submit/cancel/query, snapshots, private report
// streams, funding and cash recovery, limit-price helpers), StartBanexgMarketStream drives account quotes
// from order-book streams, FencedSender gates the SDK writes of the in-process path, PaperAdapter is the deterministic
// simulated venue (optionally journaled in the account's own SQLite transaction domain), CrossVenuePaper is the
// standalone cross-venue spot simulator, and SettleHost applies corporate actions and settlement events to a
// simulated account.
//
// Invariants:
//   - Exchange-specific behavior lives in banexg; this package only translates the common adapter contract.
//   - An adapter returns reports, it does not call back into the account; an uncertain outcome is returned as
//     unknown, never as a terminal state.
//   - PaperAdapter implements account.SimulatedVenue: ledger and venue changes of a simulated account commit
//     together (the *With methods) or not at all.
//   - Cross-layer scenario tests (hub, account, store and ledger driven through the paper venue) live in this
//     package because it is the only one that may import all of the others without a cycle.
//   - This package imports execution/account and below; it never imports execution/hub.
package venue
