package ledger

import (
	"math"
	"slices"

	"github.com/banbox/banbot/pkg/stats"
)

// fundingAccrual is the funding approximation of a strategy sleeve (081, net basis): percent per year charged on
// the NET LONG notional of the whole sleeve, max(0, long notional - short notional), for the time between marks.
// A pure long sleeve pays on its long notional; a fully hedged one pays 0; a net short one pays 0 and receives
// nothing (conservative, no credit for shorts).
//
// One engine billing step is the `now` of the Mark calls (all quotes delivered for one batch time). Marks of one
// step may carry slightly different quote times (AtMS), the step groups them. Each marked instrument adds its
// signed term (qty x previous mark price x apr x its own interval, capped; negative for a short) and the cash
// follows the change of max(0, sum): the sum is exactly the step's net charge once the step is complete, and the
// order the instruments are marked in does not change it. An instrument that is held but has no mark in the step
// (a missing bar) still hedges: when the sleeve holds a short, Settle adds its term at its last valid price for the
// step's time (and remembers that the time is already billed, so its next mark does not bill it again). A sleeve
// without shorts never adds such terms.
//
// The terms are float64 for every Ledger: it returns the cash deltas to book and the ledger posts them in its own
// number type.
type fundingAccrual struct {
	apr     float64         // percent per year
	step    int64           // billing step of net
	net     float64         // signed terms of the step so far (floored at 0 when booked)
	pending bool            // the step has terms / marks not settled yet
	marked  map[int32]int64 // instrument -> last billing step it was marked in
	billed  map[int32]int64 // instrument -> time its funding is already billed up to (no mark of its own)
}

func newFundingAccrual() fundingAccrual {
	return fundingAccrual{marked: map[int32]int64{}, billed: map[int32]int64{}}
}

// SetApr enables the approximation.
func (f *fundingAccrual) SetApr(apr float64) {
	if apr > 0 && stats.IsFinite(apr) {
		f.apr = apr
	}
}

// NextStep starts the billing step now (the previous one is settled by the caller first).
func (f *fundingAccrual) NextStep(now int64) { f.step, f.net = now, 0 }

// Accrue is the cash delta to book for marking sid at atMS, the previous mark being old and qty the held
// quantity.
func (f *fundingAccrual) Accrue(exempt bool, sid int32, qty float64, old Quote, atMS, now int64) float64 {
	if exempt || qty == 0 {
		return 0
	}
	f.marked[sid] = now
	t, billed := f.billed[sid]
	if billed {
		delete(f.billed, sid)
	}
	dt, ok := FundingAccrualMS(old.AtMS, atMS, t, billed)
	if !ok || old.Price <= 0 {
		return 0
	}
	return f.add(qty * old.Price * f.apr / 100 * float64(dt) / FundingYearMS)
}

// add adds one signed term to the step's sum and returns the change of max(0, sum).
func (f *fundingAccrual) add(c float64) float64 {
	if c == 0 {
		return 0
	}
	prev := f.net
	f.net += c
	if FundingNetUnfloored(prev >= 0, f.net >= 0) {
		return c // exactly the term (bitwise the per-leg charge of a long-only book)
	}
	return math.Max(f.net, 0) - math.Max(prev, 0)
}

// Settle completes the pending step and returns the cash deltas to book, in order.
func (f *fundingAccrual) Settle(quantities map[int32]float64, spot func(int32) bool, mark func(int32) (Quote, bool)) []float64 {
	f.pending = false
	var missing []int32
	short := false
	for sid, qty := range quantities {
		if FundingExempt(spot(sid)) {
			continue
		}
		if qty < 0 {
			short = true
		}
		if qty != 0 {
			if t, ok := f.marked[sid]; !ok || t != f.step {
				missing = append(missing, sid)
			}
		}
	}
	if !short || len(missing) == 0 {
		return nil
	}
	slices.Sort(missing)
	var out []float64
	for _, sid := range missing {
		m, ok := mark(sid)
		if !ok || m.Price <= 0 {
			continue
		}
		t, billed := f.billed[sid]
		dt, due := FundingAccrualMS(m.AtMS, f.step, t, billed)
		if !due {
			continue
		}
		f.billed[sid] = f.step
		if d := f.add(quantities[sid] * m.Price * f.apr / 100 * float64(dt) / FundingYearMS); d != 0 {
			out = append(out, d)
		}
	}
	return out
}
