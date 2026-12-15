package portfolio

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

func closedOrder(symbol string, profit float64) *ormo.InOutOrder {
	return &ormo.InOutOrder{
		IOrder: &ormo.IOrder{Symbol: symbol, EnterAt: 1_000, ExitAt: 2_000, Profit: profit},
		Enter:  &ormo.ExOrder{Filled: 1, Average: 10},
	}
}

// The win rate is computed once, by the backend, for every group and for the request total.
func TestGroupWinRateAndTotal(t *testing.T) {
	orders := []*ormo.InOutOrder{
		closedOrder("A", 1), closedOrder("A", -1), closedOrder("A", 2), closedOrder("A", 0),
		closedOrder("B", 3),
	}
	groups := groupOrders(orders, func(od *ormo.InOutOrder) string { return od.Symbol })
	if len(groups) != 2 || groups[0].Key != "A" || groups[0].WinRate != 0.5 || groups[1].WinRate != 1 {
		t.Fatalf("group win rates: %+v %+v", groups[0], groups[1])
	}
	total := groupTotal(orders)
	if total.Key != "" || total.CloseNum != 5 || total.WinNum != 3 || total.WinRate != 0.6 || total.ProfitSum != 5 {
		t.Fatalf("total: %+v", total)
	}
	if empty := groupTotal(nil); empty == nil || empty.CloseNum != 0 || empty.WinRate != 0 {
		t.Fatalf("empty total: %+v", empty)
	}
}
