package orders

import (
	"math"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// adviceCap is what the advice gate decided about an entry (strat.EnterReq.AdviceCap): its side, and its size when
// the gate shrank it. The strategy holds the order while it waits for its fill and can write its side, amount and
// info, so the decision is kept here.
type adviceCap struct {
	short                  bool
	amount, cost, leverage float64 // no limit when amount and cost are 0
}

// capEntry notes the decision about an entry. An entry that no posture covers leaves no trace.
func (o *SimBroker) capEntry(od *ormo.InOutOrder, req *strat.EnterReq) {
	amount, cost, ok := req.AdviceCap()
	if !ok {
		return
	}
	if amount > 0 || cost > 0 {
		od.SetInfo(ormo.OdInfoLegalCost, req.LegalCost) // req.Infos may have replaced it
	}
	o.adviceMu.Lock()
	if o.adviceCaps == nil {
		o.adviceCaps = make(map[*ormo.InOutOrder]adviceCap)
	}
	o.adviceCaps[od] = adviceCap{req.Short, amount, cost, od.Leverage}
	o.adviceMu.Unlock()
}

// cappedQty limits the quantity of an entry about to be booked to what the advice gate left to it. It refuses an
// order whose side was changed: it was matched as an order of the other side, which nobody asked about.
func (o *SimBroker) cappedQty(od *ormo.InOutOrder, l *account.AccountLedger, li *account.LedgerInst, qty, price float64) (float64, *ledger.OrderRejection) {
	o.adviceMu.Lock()
	limit, ok := o.adviceCaps[od]
	o.adviceMu.Unlock()
	if !ok {
		return qty, nil
	}
	if od.Short != limit.short {
		od.Short = limit.short
		return 0, &ledger.OrderRejection{Instrument: od.Symbol, Code: strat.RejectAdviceDirection}
	}
	if limit.amount == 0 && limit.cost == 0 {
		return qty, nil
	}
	most := limit.amount
	if most == 0 {
		var rej *ledger.OrderRejection
		if most, rej = l.QtyFromCost(li, !od.Short, limit.cost, price, limit.leverage); rej != nil {
			return 0, rej
		}
	}
	return math.Min(qty, most), nil
}

func (o *SimBroker) dropAdviceCap(od *ormo.InOutOrder) {
	o.adviceMu.Lock()
	delete(o.adviceCaps, od)
	o.adviceMu.Unlock()
}
