package strat

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// Known gap, left for a decision because the fix changes reported numbers: for a linear order with a contract
// multiplier (lot-quoted futures, CFDs; rb = 10, ES = 50) AvgCost/AvgPrice return price x multiplier, and the
// batch rebalance values a held position at price x quantity. Remove the Skip to reproduce.
func TestLinearMultiplierAverageAndWeight(t *testing.T) {
	t.Skip("known gap: linear contract multiplier is ignored by AvgPrice/AvgCost and batch rebalance weights")
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{}, Enter: &ormo.ExOrder{Filled: 2, Average: 3500}, Info: map[string]any{}}
	od.SetLedger(&ormo.OrderLedger{Currency: "CNY", Multiplier: 10})
	if got := (JobOrders{}).AvgCost(od); got != 3500 {
		t.Errorf("average cost = %v, want the price 3500", got)
	}
	if got := orderNotional(&StratJob{}, od, 3500, 2, 2*3500); got != 70000 {
		t.Errorf("position notional = %v, want 2 lots x 10 x 3500", got)
	}
}
