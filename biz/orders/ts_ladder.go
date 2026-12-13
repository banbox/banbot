package orders

import (
	"errors"
	"math"
	"sort"

	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/strat"
)

// tpLadder is the journaled progress of one lot's take-profit ladder.
type TpLadder struct {
	Raw       []strat.TakeProfitTarget // as requested, kept for re-resolution
	Rungs     []strat.TakeProfitTarget // resolved prices, nearest first
	Resolved  bool                     `json:",omitempty"` // resolved from the real average fill
	Index     int                      `json:",omitempty"` // active rung
	Remaining float64                  // share of the initial position still open
	Short     bool                     `json:",omitempty"`
	BEPending bool                     `json:",omitempty"` // stop-loss still has to be tightened to break-even
	Skipped   int                      `json:",omitempty"` // rungs merged into their successor (below one quantity step)
}

// ladderReference is the price a not yet filled entry is expected to fill at.
func ladderReference(req *strat.EnterReq, mid float64) float64 {
	switch {
	case req.Limit > 0:
		return req.Limit
	case req.Stop > 0:
		return req.Stop
	}
	return mid
}

func NewTPLadder(req *strat.EnterReq, ref float64) (*TpLadder, error) {
	if len(req.TakeProfits) == 0 {
		return nil, nil
	}
	l := &TpLadder{Raw: append([]strat.TakeProfitTarget(nil), req.TakeProfits...), Remaining: 1, Short: req.Short}
	if !l.resolve(ref) {
		return nil, errors.New("biz: take-profit ladder rung resolves to a non-positive price")
	}
	return l, nil
}

// resolve resolves the rungs of a ladder: Val/Rate are relative to ref, rungs
// are ordered nearest first. A non-positive price leaves the ladder unchanged.
func (l *TpLadder) resolve(ref float64) bool {
	if ref <= 0 || math.IsNaN(ref) || math.IsInf(ref, 0) {
		return false
	}
	dir := 1.0
	if l.Short {
		dir = -1
	}
	rungs := append([]strat.TakeProfitTarget(nil), l.Raw...)
	for i := range rungs {
		tp := &rungs[i]
		if tp.ExitRate == 0 && len(rungs) == 1 {
			tp.ExitRate = 1
		}
		if tp.Price <= 0 {
			if tp.Val > 0 {
				tp.Price = ref + tp.Val*dir
			} else if tp.Rate > 0 {
				tp.Price = ref * (1 + tp.Rate*dir)
			}
		}
		if tp.Price <= 0 || math.IsNaN(tp.Price) || math.IsInf(tp.Price, 0) {
			return false
		}
	}
	sort.SliceStable(rungs, func(a, b int) bool {
		if l.Short {
			return rungs[a].Price > rungs[b].Price
		}
		return rungs[a].Price < rungs[b].Price
	})
	l.Rungs = rungs
	return true
}

// tpSpec is the take-profit protection for the active rung. Its Rate is the
// fraction of the REMAINING position, exactly as sharedProtectionSpecsForOrder
// computes cutFrac. A finished ladder yields an empty (unconfigured) spec.
func (l *TpLadder) TpSpec() execution.PositionProtection {
	spec := execution.PositionProtection{Kind: execution.TakeProfitProtection}
	if l.Index < 0 || l.Index >= len(l.Rungs) || l.Remaining <= 1e-9 {
		return spec
	}
	rung := l.Rungs[l.Index]
	cut := rung.ExitRate / l.Remaining
	if cut >= 0.999 || l.Index == len(l.Rungs)-1 && tpTotalRate(l.Raw) >= 0.999 {
		cut = 1
	}
	spec.Level = dnum.NewFromFloat(rung.Price)
	spec.Limit = dnum.NewFromFloat(rung.Limit)
	spec.Rate = dnum.NewFromFloat(cut)
	return spec
}

// advance completes the active rung, as UpdateByDataSeries does in the shared path.
func (l *TpLadder) Advance() {
	rung := l.Rungs[l.Index]
	l.BEPending = rung.MoveSLToBreakeven
	l.Remaining = math.Max(0, l.Remaining-rung.ExitRate)
	l.Index++
}

func protectionSpec(specs []execution.PositionProtection, kind execution.ProtectionKind) execution.PositionProtection {
	for _, s := range specs {
		if s.Kind == kind {
			return s
		}
	}
	return execution.PositionProtection{Kind: kind}
}

func sameTPSpec(a, b execution.PositionProtection) bool {
	return a.Level.Equal(b.Level) && a.Limit.Equal(b.Limit) && a.Rate.Equal(b.Rate)
}

// tightenStop returns spec with its level moved to at least the entry average
// in the protective direction. A tighter existing stop is kept (as a level).
func tightenStop(spec execution.PositionProtection, prepared, avg dnum.Dec, short bool) execution.PositionProtection {
	cur := spec.Level
	if prepared.IsPositive() {
		cur = prepared
	}
	if !cur.IsPositive() && spec.Distance.IsPositive() {
		if short {
			cur = avg.Add(spec.Distance)
		} else {
			cur = avg.Sub(spec.Distance)
		}
	}
	level := cur
	if short && (!cur.IsPositive() || avg.LessThan(cur)) || !short && avg.GreaterThan(cur) {
		level = avg
	}
	spec.Level, spec.Distance = level, dnum.Zero
	return spec
}

// skipTinyRungs handles a non-final rung whose reduction would be zero whole
// quantity steps: the owner floors held_steps*rate and treats a zero reduction as
// "take-profit not configured", which would leave the lot unprotected on that
// rung. Rule: the rung is never installed; its share (and break-even request) is
// merged into the next rung and the ladder moves on WITHOUT reducing Remaining,
// so the next rung closes skipped+own share of the initial position and the
// cumulative total the strategy asked for is unchanged. The last rung closes the
// whole remainder (at least one step) and is never skipped.
func (l *TpLadder) SkipTinyRungs(held int64) {
	if held < 0 {
		held = -held
	}
	for l.Index < len(l.Rungs)-1 && l.Remaining > 1e-9 {
		rate := l.TpSpec().Rate
		steps, err := execution.QuantitySteps(dnum.NewFromInt(held).Mul(rate), dnum.NewFromInt(1))
		if err != nil || steps > 0 {
			return
		}
		next := &l.Rungs[l.Index+1]
		skipped := l.Rungs[l.Index]
		next.ExitRate += skipped.ExitRate
		next.MoveSLToBreakeven = next.MoveSLToBreakeven || skipped.MoveSLToBreakeven
		l.Index++
		l.Skipped++
	}
}

// ladderBEBlocked reports that a break-even tightening is owed but cannot be
// expressed yet (entry average unknown). Freezing a follow-up then would claim
// the tightening and clear BEPending without it.
func LadderBEBlocked(l TpLadder, avg dnum.Dec) bool {
	return l.BEPending && !avg.IsPositive()
}

// stopTightened reports whether the owner's stop is already at or beyond the
// entry average in the protective direction.
func stopTightened(spec execution.PositionProtection, prepared, avg dnum.Dec, short bool) bool {
	cur := spec.Level
	if prepared.IsPositive() {
		cur = prepared
	}
	if !cur.IsPositive() {
		return false
	}
	if short {
		return cur.LessThanOrEqual(avg)
	}
	return cur.GreaterThanOrEqual(avg)
}

func tpTotalRate(tps []strat.TakeProfitTarget) float64 {
	total := 0.0
	for _, tp := range tps {
		if tp.ExitRate == 0 && len(tps) == 1 {
			total += 1
		} else {
			total += tp.ExitRate
		}
	}
	return total
}

func protectionSpecs(req strat.EnterReq) []execution.PositionProtection {
	return []execution.PositionProtection{
		{Kind: execution.StopLossProtection, Level: dnum.NewFromFloat(req.StopLoss), Distance: dnum.NewFromFloat(req.StopLossVal), Limit: dnum.NewFromFloat(req.StopLossLimit), Rate: dnum.NewFromFloat(req.StopLossRate)},
		{Kind: execution.TakeProfitProtection, Level: dnum.NewFromFloat(req.TakeProfit), Distance: dnum.NewFromFloat(req.TakeProfitVal), Limit: dnum.NewFromFloat(req.TakeProfitLimit), Rate: dnum.NewFromFloat(req.TakeProfitRate)},
		{Kind: execution.TrailingProtection, TrailingPercent: dnum.NewFromFloat(req.CallbackPct), ActivationPrice: dnum.NewFromFloat(req.ActivationPrice)},
	}
}
