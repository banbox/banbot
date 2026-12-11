package strat

// Sizing in the account base currency.
//
// Every cost field of EnterReq (LegalCost, CostRate, RiskRate, the stake amount of the configuration) is an
// amount in the ACCOUNT BASE CURRENCY (config base_currency), whatever the instrument trades in. The framework
// converts it: base currency -> settlement currency by the account's FX rates, the notional of one unit by
// multiplier (and inverse valuation), the collateral by margin rate or leverage, and the quantity by
// rule.QtyFromCost (lot, quantity step, minimum quantity and notional). The minimum order is whatever the rule
// set says: a request below one lot or below the minimum notional is rejected (below_lot, below_min_qty,
// below_min_notional); there is no global minimum amount.
//
// Refusals are delivered as EvtOrderRejected (Rejection.Reason) and counted (State.RejectCounts); OpenOrder
// itself returns an error only for malformed requests. The account ledger of the runtime does the same checks
// at fill time; AccountBridge lets OpenOrder run the checks that need no future knowledge up front.

// EntryProbe is a request to size and check an entry in the base currency.
type EntryProbe struct {
	Account  string
	Sid      int32
	Short    bool
	CostBase float64 // stake in the base currency; used when Qty is 0
	Qty      float64 // explicit quantity (EnterReq.Amount), 0 = size from CostBase
	Price    float64 // entry price in the price space of the bars
	// Factor is the adjustment factor of the last bar (bar price = raw price x factor), 0 or 1 = none.
	Factor   float64
	Leverage float64
}

// EntryVerdict is the answer of AccountBridge.ProbeEntry.
type EntryVerdict struct {
	Qty    float64 // sized quantity on the instrument's grid, 0 when refused
	Reason string  // "" when the entry passes, else a typed rejection code
}

// AccountBridge is what the runtime tells strategy jobs about an account: it is bound by the composition root
// (State.BindAccountBridge) and implemented on the account ledger. A job whose account has no ledger (a real
// account) gets no pre-checks and no Exposure.
type AccountBridge interface {
	// ProbeEntry sizes an entry in the base currency and applies the rule set of the instrument (short selling,
	// lot, minimum quantity and notional) and the FX conversion. It never reads funds: the ledger checks them
	// at fill time.
	ProbeEntry(p EntryProbe) EntryVerdict
	// UnitValue is the value of one quantity unit at price in the base currency (multiplier, inverse valuation
	// and FX applied); ok is false when it cannot be converted.
	UnitValue(account string, sid int32, price, factor float64) (float64, bool)
	// Exposure reads the ledger position of an instrument; ok is false when the account has no ledger.
	Exposure(account string, sid int32) (Exposure, bool)
}

type bridgeBox struct{ b AccountBridge }

// BindAccountBridge installs the account view jobs use for pre-checks and Exposure.
func (s *State) BindAccountBridge(b AccountBridge) {
	if s != nil {
		s.bridge.Store(&bridgeBox{b: b})
	}
}

func (s *State) accountBridge() AccountBridge {
	if s == nil {
		return nil
	}
	if box := s.bridge.Load(); box != nil {
		return box.b
	}
	return nil
}

// unitBase is the base-currency value of one quantity unit at price: the notional per unit when the runtime
// can convert it, else the price itself (a framework without account ledger values one unit at its price).
func (s *StratJob) unitBase(price float64) float64 {
	if s != nil && s.strategyState != nil && s.Ins != nil {
		if b := s.strategyState.accountBridge(); b != nil {
			if v, ok := b.UnitValue(s.effectiveAccountKey(), s.Ins.ID, price, s.ev.factor); ok && v > 0 {
				return v
			}
		}
	}
	return price
}

// probeEntry runs the account pre-check of an entry; it returns the typed reason, "" when the entry passes or
// when nothing can be checked.
func (s *StratJob) probeEntry(req *EnterReq, price float64) (reason string, qty float64) {
	if s == nil || s.strategyState == nil || s.Ins == nil || s.IsWarmUpState() {
		return "", 0
	}
	b := s.strategyState.accountBridge()
	if b == nil {
		return "", 0
	}
	p := EntryProbe{Account: s.effectiveAccountKey(), Sid: s.Ins.ID, Short: req.Short, Price: price, Factor: s.ev.factor, Leverage: req.Leverage}
	if req.Amount > 0 {
		p.Qty = req.Amount
	} else {
		p.CostBase = req.LegalCost
	}
	v := b.ProbeEntry(p)
	return v.Reason, v.Qty
}
