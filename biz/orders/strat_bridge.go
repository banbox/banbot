package orders

import (
	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// stratBridge implements strat.AccountBridge on the simulated account ledgers of a runtime: the strategy-side
// pre-check of an entry (the same sizing rule as the order manager, sizeFromCost) and the position facts of
// job.Exposure. An account without a ledger (a real account) is not checked and has no Exposure.
type stratBridge struct {
	deps *biz.RuntimeDeps
}

// bindStrategyBridge binds the account view of the runtime to its strategy state.
func BindStrategyBridge(deps *biz.RuntimeDeps) {
	if deps.Strategies == nil || deps.Trading == nil {
		return
	}
	deps.Strategies.BindAccountBridge(&stratBridge{deps: deps})
}

// ledgerOf finds the simulated ledger a job's orders are booked in. Simulated runs use the default account.
func (b *stratBridge) ledgerOf(account string) *accountpkg.AccountLedger {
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
	if w == nil || w.EnvReal() {
		return nil
	}
	return w.Ledger()
}

// ruleSetOf returns the rule set and settlement currency of an instrument.
func ruleSetOf(l *accountpkg.AccountLedger, sid int32) (*rule.RuleSet, string, bool) {
	if l == nil || l.Symbols == nil {
		return nil, "", false
	}
	// a backtest with rule history reads the rules in force at the ledger's clock (the bar being processed)
	rs, err := l.Symbols.RuleSetAt(sid, l.ClockMS)
	if err != nil || rs == nil {
		return nil, "", false
	}
	if li := l.Insts[sid]; li != nil {
		return rs, li.Settle, true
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
	rate, known := l.Rate(l.Base(), settle)
	if !known {
		return strat.EntryVerdict{Reason: strat.RejectFXUnavailable}
	}
	qty, why := accountpkg.SizeFromCost(rs, side, p.CostBase, rate, price, p.Leverage)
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
	rate, known := l.Rate(settle, l.Base())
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
	return l.StratExposure(sid), true
}

// reportRejection hands a refusal of the order manager to the strategy state: counted by reason and queued
// as EvtOrderRejected for the job that placed the order.
func (o *SimBroker) reportRejection(od *ormo.InOutOrder, code string, enter bool) {
	if o.WalletDeps.Strategies != nil {
		o.WalletDeps.Strategies.NotifyOrderRejected(o.Account, od, code, enter)
	}
}

// reportRequestRejection is reportRejection for an entry request refused before an order existed.
func (o *SimBroker) reportRequestRejection(exs *orm.Instrument, tf string, req *strat.EnterReq, code, msg string) {
	if o.WalletDeps.Strategies != nil {
		o.WalletDeps.Strategies.NotifyRequestRejected(o.Account, exs, req.StratName, tf, req, code, msg)
	}
}
