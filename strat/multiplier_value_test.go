package strat

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// A linear order with a contract multiplier (lot-quoted futures, CFDs; rb = 10, ES = 50): the average price is a
// price, and a held position is worth price x quantity x multiplier.
func TestLinearMultiplierAverageAndWeight(t *testing.T) {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{}, Enter: &ormo.ExOrder{Filled: 2, Average: 3500}, Info: map[string]any{}}
	od.SetLedger(&ormo.OrderLedger{Currency: "CNY", Multiplier: 10})
	if got := (JobOrders{}).AvgCost(od); got != 3500 {
		t.Errorf("average cost = %v, want the price 3500", got)
	}
	if got := orderNotional(&StratJob{}, od, 3500, 2); got != 70000 {
		t.Errorf("position notional = %v, want 2 lots x 10 x 3500", got)
	}
}
