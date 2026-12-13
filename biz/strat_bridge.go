package biz

import (
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banbot/strat"
)

// stratBridge implements strat.AccountBridge on the simulated account ledgers of a runtime: the strategy-side
// pre-check of an entry (the same sizing rule as the order manager, sizeFromCost) and the position facts of
// job.Exposure. An account without a ledger (a real account) is not checked and has no Exposure.
type stratBridge struct {
	deps *RuntimeDeps
}

// bindStrategyBridge binds the account view of the runtime to its strategy state.
func bindStrategyBridge(deps *RuntimeDeps) {
	if deps.Strategies == nil || deps.Trading == nil {
		return
	}
	deps.Strategies.BindAccountBridge(&stratBridge{deps: deps})
}

// ledgerOf finds the simulated ledger a job's orders are booked in. Simulated runs use the default account.
func (b *stratBridge) ledgerOf(account string) *AccountLedger {
	if b.deps.Trading == nil {
		return nil
	}
	acc := account
	if (b.deps.Core == nil || !b.deps.Core.IsReal()) && b.deps.DefaultAccount != "" {
		acc = b.deps.DefaultAccount
	} else if acc == "" {
		acc = b.deps.DefaultAccount
	}
	w := b.deps.Trading.LookupWallet(acc)
	if w == nil || w.envReal() {
		return nil
	}
	return w.ledger
}

// ruleSetOf returns the rule set and settlement currency of an instrument.
func ruleSetOf(l *AccountLedger, sid int32) (*rule.RuleSet, string, bool) {
	if l == nil || l.symbols == nil {
		return nil, "", false
	}
	// a backtest with rule history reads the rules in force at the ledger's clock (the bar being processed)
	rs, err := l.symbols.RuleSetAt(sid, l.clockMS)
	if err != nil || rs == nil {
		return nil, "", false
	}
	if li := l.insts[sid]; li != nil {
		return rs, li.settle, true
	}
	spec := rs.Spec()
	settle := spec.Settle
	if settle == "" {
		settle = spec.Quote
	}
	return rs, settle, settle != ""
}

func rawOf(price, factor float64) float64 {
	if factor > 0 && factor != 1 {
		return price / factor
	}
	return price
}

// ProbeEntry applies the rule set of the instrument and the FX conversion to an entry request.
func (b *stratBridge) ProbeEntry(p strat.EntryProbe) strat.EntryVerdict {
	l := b.ledgerOf(p.Account)
	rs, settle, ok := ruleSetOf(l, p.Sid)
	if !ok || !(p.Price > 0) {
		return strat.EntryVerdict{}
	}
	side := rule.Buy
	if p.Short {
		side = rule.Sell
	}
	if why := rs.CanOpen(side); why != rule.OK {
		return strat.EntryVerdict{Reason: why.String()}
	}
	price := rawOf(p.Price, p.Factor)
	if p.Qty > 0 {
		qty, why := rs.RoundQty(true, p.Qty, 0)
		if why == rule.OK {
			why = rs.CheckNotional(price, qty)
		}
		if why != rule.OK {
			return strat.EntryVerdict{Reason: why.String()}
		}
		return strat.EntryVerdict{Qty: qty}
	}
	rate, known := l.Rate(l.base, settle)
	if !known {
		return strat.EntryVerdict{Reason: strat.RejectFXUnavailable}
	}
	qty, why := sizeFromCost(rs, side, p.CostBase, rate, price, p.Leverage)
	if why != rule.OK {
		return strat.EntryVerdict{Reason: why.String()}
	}
	return strat.EntryVerdict{Qty: qty}
}

// UnitValue is the base-currency value of one quantity unit at price.
func (b *stratBridge) UnitValue(account string, sid int32, price, factor float64) (float64, bool) {
	l := b.ledgerOf(account)
	rs, settle, ok := ruleSetOf(l, sid)
	if !ok || !(price > 0) {
		return 0, false
	}
	rate, known := l.Rate(settle, l.base)
	if !known {
		return 0, false
	}
	unit := rs.Notional(rawOf(price, factor), 1) * rate
	return unit, unit > 0
}

// Exposure reads the ledger position of the instrument.
func (b *stratBridge) Exposure(account string, sid int32) (strat.Exposure, bool) {
	l := b.ledgerOf(account)
	if l == nil {
		return strat.Exposure{}, false
	}
	return l.stratExposure(sid), true
}

// stratExposure is the position of an instrument as strat.Exposure (zero when the ledger never traded it).
func (l *AccountLedger) stratExposure(sid int32) strat.Exposure {
	out := strat.Exposure{Base: l.base}
	li := l.insts[sid]
	if li == nil {
		return out
	}
	out.Currency = li.settle
	out.Mark = l.markOf(li)
	rate, known := l.Rate(li.settle, l.base)
	out.BaseKnown = known
	pos := l.book.Position(li.id)
	q := li.inst.Quantity
	side := func(sp ledger.SidePosition, dir float64) strat.PositionSide {
		qty := q(sp.Total())
		res := strat.PositionSide{Qty: qty, Sellable: q(sp.Sellable()), Today: q(sp.Today), Yesterday: q(sp.Yesterday)}
		if !(qty > 0) {
			return res
		}
		cost := sp.Cost.InexactFloat64()
		mult := li.rules.Multiplier()
		if cost > 0 {
			if li.rules.Inverse() {
				res.AvgCost = qty * mult / cost
			} else {
				res.AvgCost = cost / (qty * mult)
			}
		}
		if out.Mark > 0 {
			value := li.rules.Notional(out.Mark, qty)
			if li.rules.Inverse() {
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

// reportRejection hands a refusal of the order manager to the strategy state: counted by reason and queued
// as EvtOrderRejected for the job that placed the order.
func (o *SimBroker) reportRejection(od *ormo.InOutOrder, code string, enter bool) {
	if o.walletDeps.Strategies != nil {
		o.walletDeps.Strategies.NotifyOrderRejected(o.Account, od, code, enter)
	}
}

// reportRequestRejection is reportRejection for an entry request refused before an order existed.
func (o *SimBroker) reportRequestRejection(exs *orm.Instrument, tf string, req *strat.EnterReq, code, msg string) {
	if o.walletDeps.Strategies != nil {
		o.walletDeps.Strategies.NotifyRequestRejected(o.Account, exs, req.StratName, tf, req, code, msg)
	}
}
