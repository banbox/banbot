// Package ledger is the pure in-memory core of the execution layer: it knows nothing about storage, adapters,
// processes or the network.
//
// It holds the account domain model (AccountKey, Plan, OrderIntent, StoredOrder, FillReport, VirtualLot,
// EligibleIntent, pending orders and their feed), the multi-asset Book and its events (cash, positions,
// margin, bonds, cash-settled options, incremental valuation), the per-instrument strategy interfaces
// (Valuation, MarginModel, SettlementModel, Lifecycle) and descriptors derived from rule sets, the Ledger
// interface with its float64 Sleeve and dnum BookLedger implementations, LedgerEnv (the account layer's
// FX, calendar and mark ports), the order state machine table (orderfsm), and the pure planning steps of
// rebalancing, fills and settlement emission.
//
// Invariants:
//   - No I/O and no wall clock: every function is a function of its arguments and the Book it is called on,
//     so replaying the same events gives the same state. Callers pass time in.
//   - Money, prices and quantities are dnum.Dec (Sleeve is the one float64 fast path; BookLedger and Sleeve
//     share the funding and liquidation rules in ledger_rules.go).
//   - The only legal order transitions are the rows of orderStep (orderfsm.go); nothing else writes a state.
//   - Book mutations are atomic per event: a failed Apply leaves the Book unchanged (undo journal).
//   - This package imports only execution/dnum among the execution packages.
package ledger
