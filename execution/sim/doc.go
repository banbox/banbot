// Package sim is the bar-driven backtest matcher: OHLCProfile (historical latency, alignment, stop and limit
// ordering over a bar), the stateless float64 backtest accounting rules (funding, gap and delisting prices)
// and the rule-guarded match (MatchPendingGuarded).
//
// It deliberately stays separate from the paper venue of execution/venue (live order books, durable journal):
// the backtest path is float64 and unpersisted, and routing it through the paper venue would cost speed and
// cannot express its bar-path semantics.
//
// Invariants:
//   - sim may import orm and the execution packages; nothing under execution/ other than sim may import orm
//     or sim (enforced by internal/archtest).
//   - Pure functions of the bar and the order; no wall clock, no storage.
package sim
