package biz

import (
	"errors"

	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// Pure steps of the time-series order projection, shared by SharedOrderMgr (backtest, in-process account) and
// HubOrderMgr (live / dry-run, embedded or remote Hub). Both fold the committed execution event stream into facade
// orders through the same functions; only where the events come from and where commands go differ:
//
//	page events -> fold lots (lotTotals.fold) -> allocate fees (feeKindOf / unreadDelta) -> build views
//	(facadeStatus, protectionInfo) -> dispatch callbacks (manager specific, they own the strategy jobs)
//
// None of the functions here reads a store, a clock or a manager.

// lotTotals is what the committed postings of one lot add up to. It is journaled by the Hub manager (the JSON
// field names are part of the journal format).
type lotTotals struct {
	Entered, Exited int64    // quantity steps entered / exited
	Fees, ExitFees  dnum.Dec // all fees of the lot / the part paid by exit legs
}

// ledgerLeg classifies one posting: Steps is the absolute quantity moved (0 for a fee-only or cash posting), Entry
// tells whether it opens (true) or reduces (false) the lot's position given the lot's direction.
type ledgerLeg struct {
	Steps int64
	Entry bool
}

func legOf(e execution.LedgerEntry, short bool) ledgerLeg {
	steps := e.QuantityDelta
	if steps < 0 {
		steps = -steps
	}
	return ledgerLeg{Steps: steps, Entry: e.QuantityDelta > 0 != short}
}

// fold adds one posting of the lot. feeKind is the intent kind of the order that produced a quantity-less
// FeeCorrection posting (see feeKindOf); it decides whether that late fee belongs to the entry or the exit.
func (t *lotTotals) fold(e execution.LedgerEntry, short bool, feeKind execution.IntentKind) ledgerLeg {
	t.Fees = t.Fees.Add(e.Fee)
	leg := legOf(e, short)
	switch {
	case leg.Steps == 0:
		if e.Kind == "FeeCorrection" && feeKind == execution.ExitIntent {
			t.ExitFees = t.ExitFees.Add(e.Fee)
		}
	case leg.Entry:
		t.Entered += leg.Steps
	default:
		t.Exited += leg.Steps
		t.ExitFees = t.ExitFees.Add(e.Fee)
	}
	return leg
}

// feeKindOf resolves the intent kind a fee correction posting of (strategy, lot) belongs to from the allocations
// of the order it corrects. ok is false when the allocations are ambiguous or do not name the lot.
func feeKindOf(allocations []execution.FillAllocation, order execution.OrderIntent, strategy execution.StrategyID, lot execution.VirtualLotID) (side execution.OrderSide, kind execution.IntentKind, err error) {
	for _, a := range allocations {
		if a.Strategy != strategy || a.Lot != lot {
			continue
		}
		if a.Side != order.Side || a.Kind != execution.EntryIntent && a.Kind != execution.ExitIntent {
			return "", "", errInvalidFeeCorrection
		}
		if kind != "" && kind != a.Kind {
			return "", "", errAmbiguousFeeCorrection
		}
		side, kind = a.Side, a.Kind
	}
	if kind == "" {
		return "", "", errMissingFeeCorrection
	}
	return side, kind, nil
}

// unreadDelta is the sum of the postings of a lot that lie after a projection snapshot but have not been
// replayed yet. Subtracting it from the snapshot's totals gives the totals at the replay start.
type unreadDelta struct {
	held, buy, sell   int64
	fees              dnum.Dec
	buyFees, sellFees dnum.Dec
}

// add accumulates a posting; feeSide is the order side of a quantity-less fee correction ("" otherwise).
func (d *unreadDelta) add(e execution.LedgerEntry, feeSide execution.OrderSide) {
	d.held += e.QuantityDelta
	d.fees = d.fees.Add(e.Fee)
	switch {
	case e.QuantityDelta > 0:
		d.buy += e.QuantityDelta
		d.buyFees = d.buyFees.Add(e.Fee)
	case e.QuantityDelta < 0:
		d.sell -= e.QuantityDelta
		d.sellFees = d.sellFees.Add(e.Fee)
	case feeSide == execution.Buy:
		d.buyFees = d.buyFees.Add(e.Fee)
	case feeSide == execution.Sell:
		d.sellFees = d.sellFees.Add(e.Fee)
	}
}

// rewind returns the totals and the signed held steps a lot had before the unread postings. now holds the totals
// of the snapshot (Exited is ignored and derived from the entered/held difference).
func (d unreadDelta) rewind(now lotTotals, held int64, short bool) (lotTotals, int64) {
	base := lotTotals{Entered: now.Entered, Fees: now.Fees.Sub(d.fees), ExitFees: now.ExitFees}
	exitPaid := d.sellFees
	if short {
		base.Entered -= d.sell
		exitPaid = d.buyFees
	} else {
		base.Entered -= d.buy
	}
	base.ExitFees = now.ExitFees.Sub(exitPaid)
	held -= d.held
	if held < 0 {
		base.Exited = max(0, base.Entered+held)
	} else {
		base.Exited = max(0, base.Entered-held)
	}
	return base, held
}

// enterProgress is the order status and entry sub-order status of an entry that filled `filled` of `amount`
// (facade float quantities); ok is false while nothing filled.
func enterProgress(filled, amount float64) (status, enterStatus int64, ok bool) {
	if filled <= 0 {
		return 0, 0, false
	}
	if filled < amount {
		return ormo.InOutStatusPartEnter, ormo.OdStatusPartOK, true
	}
	return ormo.InOutStatusFullEnter, ormo.OdStatusClosed, true
}

// exitProgress is the order status and exit sub-order status once `exited` of `entered` steps were reduced; ok is
// false while nothing exited.
func exitProgress(entered, exited int64) (status, exitStatus int64, ok bool) {
	if exited <= 0 {
		return 0, 0, false
	}
	if exited >= entered {
		return ormo.InOutStatusFullExit, ormo.OdStatusClosed, true
	}
	return ormo.InOutStatusPartExit, ormo.OdStatusPartOK, true
}

// protectionInfo builds the stop-loss / take-profit trigger views of an order: the entry request, the active
// take-profit ladder rung when the request itself carries no take-profit, and, when owner is given (the latest
// view), the protections the owner currently holds.
func protectionInfo(req *strat.EnterReq, ladder *tpLadder, owner *execution.PendingOrder) map[string]*ormo.TriggerState {
	out := make(map[string]*ormo.TriggerState, 2)
	for _, kind := range []string{"stop_loss", "take_profit"} {
		price, limit, rate, tag, key := req.StopLoss, req.StopLossLimit, req.StopLossRate, req.StopLossTag, ormo.OdInfoStopLoss
		if kind == "take_profit" {
			price, limit, rate, tag, key = req.TakeProfit, req.TakeProfitLimit, req.TakeProfitRate, req.TakeProfitTag, ormo.OdInfoTakeProfit
			if price == 0 && ladder != nil {
				if spec := ladder.tpSpec(); spec.Level.IsPositive() {
					price, limit, rate = spec.Level.InexactFloat64(), spec.Limit.InexactFloat64(), spec.Rate.InexactFloat64()
				}
			}
		}
		hit := false
		if owner != nil {
			if trigger, ok := owner.Protections[kind]; ok {
				limit = trigger.Conditions.Limit.InexactFloat64()
				if level, ok := owner.ProtectionLevels[kind]; ok {
					price = level.InexactFloat64()
				} else if trigger.Conditions.Stop.IsPositive() {
					price = trigger.Conditions.Stop.InexactFloat64()
				}
			}
			hit = owner.ProtectionDone[kind] || owner.Protections[kind].Triggered
		}
		if price > 0 {
			out[key] = &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: price, Limit: limit, Rate: rate, Tag: tag}, Hit: hit}
		}
	}
	return out
}

var (
	errInvalidFeeCorrection   = errors.New("biz: invalid fee correction allocation")
	errAmbiguousFeeCorrection = errors.New("biz: ambiguous fee correction allocation")
	errMissingFeeCorrection   = errors.New("biz: fee correction allocation missing")
)
