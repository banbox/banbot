package backtest

import (
	"bytes"
	"encoding/json"
	"sort"

	fportfolio "github.com/banbox/banbot/factor/portfolio"
)

// ExitAtLastMark (067, PIT universe) force-closes the positions of instruments that have dropped out of the
// point-in-time universe (data ended / is missing): each is sold (long) or bought back (short) at its last valid
// mark with the usual slippage and fee, and removed from the previous target portfolio so later full-mode
// rebalances never ask for a quote of a dead instrument. Returns the SIDs actually closed. The mark time is not
// advanced; NAV is continuous (qty x last mark -> cash minus costs).
func (b *Book) ExitAtLastMark(sids []int32, fee, slip float64) []int32 {
	sorted := append([]int32(nil), sids...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	closed := b.led.ExitAtLastMark(sorted, fee, slip)
	for _, sid := range closed {
		delete(b.firstFill, sid)
		delete(b.entryPrices, sid)
	}
	if len(closed) > 0 {
		b.ledgerCursor++
	}
	if b.previous != nil {
		if p, err := DropTargets(b.previous, sorted); err == nil {
			b.previous = p
		}
	}
	return closed
}

// ForgetPolicyAssets (lifecycle policy under PIT drops) removes instruments that left the point-in-time universe
// from the policy checkpoint (scrub), the previous allocation target and the unacknowledged fill facts, and bumps the
// state version (only when something changed) so the runner reloads the policy's view from PolicyEvidence. Call it after ExitAtLastMark: the
// positions are already flat, so the policy sees the instruments as never held. A nil scrub leaves the checkpoint.
func (b *Book) ForgetPolicyAssets(sids []int32, scrub func(json.RawMessage, []int32) (json.RawMessage, error)) error {
	if len(sids) == 0 {
		return nil
	}
	changed := false
	if scrub != nil && len(b.policyState) > 0 {
		next, err := scrub(append(json.RawMessage(nil), b.policyState...), sids)
		if err != nil {
			return err
		}
		if !bytes.Equal(next, b.policyState) {
			changed = true
		}
		b.policyState = next
	}
	if b.previousAllocation != nil {
		kept := b.previousAllocation.Allocations()
		for _, sid := range sids {
			if _, ok := kept[sid]; ok {
				delete(kept, sid)
				changed = true
			}
		}
		if changed {
			next, err := fportfolio.NewPortfolioTarget(b.previousAllocation.Spec(), kept)
			if err != nil {
				return err
			}
			b.previousAllocation = next
			changed = true
		}
	}
	gone := make(map[int32]bool, len(sids))
	for _, sid := range sids {
		gone[sid] = true
	}
	remaining := b.fillFacts[:0]
	for _, fill := range b.fillFacts {
		if !gone[fill.sid] {
			remaining = append(remaining, fill)
		}
	}
	if len(remaining) != len(b.fillFacts) {
		changed = true
	}
	b.fillFacts = remaining
	if changed {
		b.stateVersion++
	}
	return nil
}

// DropTargets returns p without the given SIDs (same spec/sequence). Nil-safe.
func DropTargets(p *fportfolio.TargetPortfolio, drop []int32) (*fportfolio.TargetPortfolio, error) {
	if p == nil || len(drop) == 0 {
		return p, nil
	}
	targets := p.Targets()
	changed := false
	for _, sid := range drop {
		if _, ok := targets[sid]; ok {
			delete(targets, sid)
			changed = true
		}
	}
	if !changed {
		return p, nil
	}
	return fportfolio.NewTargetPortfolio(p.Spec(), targets)
}

// SetPITDelistPenaltyBps sets the extra adverse penalty (bp of notional) charged when a position is closed
// because its instrument dropped out of the PIT universe, assuming the data never resumes (delist). If the
// instrument's data later resumes the penalty is refunded and the gap rule applies instead.
func (b *Book) SetPITDelistPenaltyBps(bps float64) { b.led.SetPITDelistPenaltyBps(bps) }

// PITExitLosses returns the cumulative adverse cost booked by PIT exits: gap = hindsight-avoiding adjustment of
// recovered gaps, delist = penalty of exits whose data never resumed (so far).
func (b *Book) PITExitLosses() (gap, delist float64) { return b.led.PITExitLosses() }

// NeverSeenAll reports whether none of the SIDs was ever marked, held, or PIT-exited (instruments that are not
// listed yet). Dropping such SIDs from the universe cannot desynchronise any position/policy state (081).
func (b *Book) NeverSeenAll(sids []int32) bool {
	for _, sid := range sids {
		if !b.led.NeverSeen(sid) {
			return false
		}
		if _, ok := b.firstFill[sid]; ok {
			return false
		}
		if b.previousAllocation != nil {
			if _, ok := b.previousAllocation.Allocations()[sid]; ok {
				return false
			}
		}
	}
	return true
}

// SetFundingApr (081, net basis since BtFeatureLevel 13) enables the funding approximation: percent per year charged
// on the NET LONG notional of the whole book, max(0, long notional - short notional), for the time between marks.
// A pure long book pays on its long notional (as before); a fully hedged book pays 0; a net short book pays 0 and
// receives nothing (conservative, no credit for shorts). The charge is booked into State.Funding and reduces cash
// (an account-level item: Attribution carries it only in AttributionReport.Funding, never in a symbol's costs).
// Real per-settlement funding (ApplyFunding) is independent of it. The accrual rules live in
// ledger.Sleeve (ledger_rules.go).
func (b *Book) SetFundingApr(apr float64) { b.led.SetFundingApr(apr) }
