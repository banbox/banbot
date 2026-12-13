package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// The ledger view reads per-currency cash and the position (quantity, entry price, today / sellable) of a
// simulated account from the same ledger the order manager books into, and matches Exposure / Balances.
func TestAccountViewReadsLedgerCashAndPositions(t *testing.T) {
	ins := ledgerInsForTest(900101, "VIEW/USDT", orm.KindSpot)
	rig := newLedgerRigForTest(t, &config.Config{WalletAmounts: map[string]float64{"USDT": 100}}, ins)
	rig.Open(t, ins, 10, &strat.EnterReq{Tag: "hold", Amount: 2})

	view := rig.wallets.AccountView()
	if view == nil || view.Base != "USDT" {
		t.Fatalf("view = %+v", view)
	}
	var usdt, base *float64
	for _, c := range view.Cash {
		switch c.Currency {
		case "USDT":
			usdt = &c.Total
		case "VIEW":
			base = &c.Total
		}
	}
	if usdt == nil || math.Abs(*usdt-80) > 1e-6 || base != nil {
		t.Fatalf("cash rows = %+v (the spot buy moves 20 USDT into the position, not into a VIEW balance)", view.Cash)
	}
	if len(view.Positions) != 1 || view.Positions[0].Symbol != "VIEW/USDT" {
		t.Fatalf("positions = %+v", view.Positions)
	}
	exp, long := rig.wallets.Ledger().Exposure(ins.ID), view.Positions[0].Long
	if long.Qty != exp.Long || long.Sellable != exp.LongSellable || long.Today != exp.LongToday || long.Yesterday != exp.LongYesterday {
		t.Fatalf("view long %+v differs from Exposure %+v", long, exp)
	}
	if long.AvgPrice == nil || math.Abs(*long.AvgPrice-10) > 1e-6 || view.Positions[0].Mark == nil {
		t.Fatalf("avg price / mark = %v / %v", long.AvgPrice, view.Positions[0].Mark)
	}
	if math.Abs(view.Cash[0].Total-rig.cash("USDT")) > 1e-9 || view.Cash[0].Margin == nil {
		t.Fatalf("cash %+v vs ledger %v", view.Cash[0], rig.cash("USDT"))
	}
}
