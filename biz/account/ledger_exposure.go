package account

import (
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/strat"
)

// stratExposure is the position of an instrument as strat.Exposure (zero when the ledger never traded it).
func (l *AccountLedger) StratExposure(sid int32) strat.Exposure {
	out := strat.Exposure{Base: l.base}
	li := l.Insts[sid]
	if li == nil {
		return out
	}
	out.Currency = li.Settle
	out.Mark = l.markOf(li)
	rate, known := l.Rate(li.Settle, l.base)
	out.BaseKnown = known
	pos := l.book.Position(li.Id)
	q := li.Inst.Quantity
	side := func(sp ledger.SidePosition, dir float64) strat.PositionSide {
		qty := q(sp.Total())
		res := strat.PositionSide{Qty: qty, Sellable: q(sp.Sellable()), Today: q(sp.Today), Yesterday: q(sp.Yesterday)}
		if !(qty > 0) {
			return res
		}
		cost := sp.Cost.InexactFloat64()
		mult := li.Rules.Multiplier()
		if cost > 0 {
			if li.Rules.Inverse() {
				res.AvgCost = qty * mult / cost
			} else {
				res.AvgCost = cost / (qty * mult)
			}
		}
		if out.Mark > 0 {
			value := li.Rules.Notional(out.Mark, qty)
			if li.Rules.Inverse() {
				res.Unrealized = dir * (cost - value)
			} else {
				res.Unrealized = dir * (value - cost)
			}
			if known {
				res.UnrealizedBase = res.Unrealized * rate
			}
		}
		return res
	}
	out.Long, out.Short = side(pos.Long, 1), side(pos.Short, -1)
	return out
}
