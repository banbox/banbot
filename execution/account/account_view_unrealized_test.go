package account

import (
	"testing"

	"github.com/banbox/banbot/execution/ledger"
)

func TestSnapshotViewCashCarriesOpenProfit(t *testing.T) {
	profit := func(v float64) *float64 { return &v }
	view := ledger.AccountView{Cash: []ledger.CashView{{Currency: "USDT"}, {Currency: "BTC"}, {Currency: "ETH"}},
		Positions: []ledger.PositionView{{Currency: "USDT", Unrealized: profit(2)}, {Currency: "USDT", Unrealized: profit(-0.5)}, {Currency: "BTC"}}}
	cashUnrealized(&view)
	if u := view.Cash[0].Unrealized; u == nil || *u != 1.5 {
		t.Fatalf("USDT %v", u)
	}
	if view.Cash[1].Unrealized != nil {
		t.Fatal("an unmarked position leaves the open profit unknown")
	}
	if u := view.Cash[2].Unrealized; u == nil || *u != 0 {
		t.Fatalf("ETH %v", u)
	}
}
