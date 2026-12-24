package orders

import (
	"math"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// adviceCap is the size the advice gate left to an entry (strat.EnterReq.AdviceCap). The strategy holds the order
// while it waits for its fill and can write its amount and info, so the limit is kept here.
type adviceCap struct{ amount, cost, leverage float64 }

// capEntry notes the limit of an entry the advice gate shrank. Every other entry leaves no trace.
func (o *SimBroker) capEntry(od *ormo.InOutOrder, req *strat.EnterReq) {
	amount, cost, ok := req.AdviceCap()
	if !ok {
		return
	}
	od.SetInfo(ormo.OdInfoLegalCost, req.LegalCost) // req.Infos may have replaced it
	o.adviceMu.Lock()
	if o.adviceCaps == nil {
		o.adviceCaps = make(map[*ormo.InOutOrder]adviceCap)
	}
	o.adviceCaps[od] = adviceCap{amount, cost, od.Leverage}
	o.adviceMu.Unlock()
}

// cappedQty limits the quantity of an entry about to be booked to what the advice gate left to it.
func (o *SimBroker) cappedQty(od *ormo.InOutOrder, l *account.AccountLedger, li *account.LedgerInst, qty, price float64) (float64, *ledger.OrderRejection) {
	o.adviceMu.Lock()
	limit, ok := o.adviceCaps[od]
	o.adviceMu.Unlock()
	if !ok {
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
