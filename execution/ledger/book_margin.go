package ledger

import (
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/rule"
)

// Currencies lists the currencies the ledger holds cash, unsettled cash or receivables in, sorted.
func (b *Book) Currencies() []string {
	return SortedKeys(b.CashByCurrency)
}

// positionValue is what one instrument's position contributes to an account value, in the instrument's
// settlement currency, together with everything it was computed from. Value keeps the last result of every
// instrument: an account is valued on each bar, and a bar changes the mark of one instrument only.
type positionValue struct {
	inst                          *BookInst
	mark, under                   dnum.Dec
	long, short                   int64
	longCost, shortCost           dnum.Dec
	held, unrealized, init, maint dnum.Dec
	// marginUnknown: a short option whose margin neither the venue nor the rule set declares. Its margin is
	// counted as the premium only, and the account value reports it.
	marginUnknown bool
}

// positionValue prices the two sides of a position at mark. The result is reused while the registered
// instrument, the mark and both sides (quantity and open basis) are the ones it was computed from.
//
// under is the underlying's price, used for the margin of a short option.
func (b *Book) positionValue(id string, bi *BookInst, p *Position, mark, under dnum.Dec) *positionValue {
	pv := b.vals[id]
	if pv != nil && pv.inst == bi && pv.long == p.Long.Total() && pv.short == p.Short.Total() &&
		pv.mark.Equal(mark) && pv.under.Equal(under) && pv.longCost.Equal(p.Long.Cost) && pv.shortCost.Equal(p.Short.Cost) {
		return pv
	}
	if pv == nil {
		pv = &positionValue{}
		if b.vals == nil {
			b.vals = map[string]*positionValue{}
		}
		b.vals[id] = pv
	}
	*pv = positionValue{inst: bi, mark: mark, under: under, long: p.Long.Total(), short: p.Short.Total(),
		longCost: p.Long.Cost, shortCost: p.Short.Cost}
	markF := mark.InexactFloat64()
	for _, side := range [2]PosSide{Long, Short} {
		sp := p.Side(side)
		if sp.Total() == 0 {
			continue
		}
		value := bi.Notional(sp.Total(), mark)
		unrealized := bi.Pnl(side == Long, sp.Cost, value)
		held := unrealized
		if bi.IsCashSettled() {
			held = Signed(side == Long, value)
		}
		pv.held = pv.held.Add(held)
		pv.unrealized = pv.unrealized.Add(unrealized)
		if bi.Rules != nil {
			rs := rule.Buy
			if side == Short {
				rs = rule.Sell
			}
			qty := bi.Quantity(sp.Total())
			if side == Short && bi.IsOption() {
				m, known := bi.ShortOptionMargin(sp.Total(), mark, under)
				if !known {
					pv.marginUnknown = true
				}
				pv.init, pv.maint = pv.init.Add(m), pv.maint.Add(m)
				continue
			}
			pv.init = pv.init.Add(dnum.NewFromFloat(bi.Rules.InitMargin(rs, markF, qty, 0)).Round(bi.MoneyScale))
			pv.maint = pv.maint.Add(dnum.NewFromFloat(bi.Rules.MaintMargin(rs, markF, qty)).Round(bi.MoneyScale))
		}
	}
	return pv
}

// shortOptionMargin is the margin of steps short option steps at premium mark, the underlying at under: the
// venue's per-contract amount when the rule set carries one, else the rule set's option margin model (premium +
// max(rate x underlying - OTM amount, floor x underlying or strike), per underlying unit). known is false when
// neither exists: the result is then the premium value only, never a silent zero margin.
func (bi *BookInst) ShortOptionMargin(steps int64, mark, under dnum.Dec) (margin dnum.Dec, known bool) {
	qty := bi.Quantity(steps)
	premium := bi.Notional(steps, mark)
	if bi.Rules == nil {
		return premium, false
	}
	m := bi.Rules.Margin()
	if m.Mode != "cash" {
		amt := m.AmountShort
		if amt == 0 {
			amt = m.Amount
		}
		if amt > 0 {
			return dnum.NewFromFloat(qty * amt).Round(bi.MoneyScale), true
		}
	}
	if !m.Option.Known() || !under.IsPositive() || bi.Option == nil {
		return premium, false
	}
	perUnit := m.Option.PerUnit(bi.Option.Right == "call", mark.InexactFloat64(), under.InexactFloat64(), bi.Option.Strike.InexactFloat64())
	units := bi.Notional(steps, dnum.NewFromInt(1)) // underlying units of the position
	return dnum.NewFromFloat(perUnit).Mul(units).Round(bi.MoneyScale), true
}
