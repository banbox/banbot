package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
)

// A position opened in the bar that registers its instrument has no observed close yet (bars are fed after
// the match). A funding settlement it is held through before that bar closes is marked at the entry fill
// price, not skipped for lack of a mark price.
func TestFundingBeforeFirstCloseUsesEntryFill(t *testing.T) {
	const (
		h      = int64(3600 * 1000)
		d0     = int64(1704067200000)
		settle = d0 + 8*h + 7
	)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 2, BTNetCost: 15}, btc)
	ledger := rig.mgr.Ledger()
	li, err := ledger.Instrument(btc.ID)
	if err != nil {
		t.Fatal(err)
	}
	ledger.ObserveFunding(li, d0+7, 0.01)    // before the entry: finds no position
	ledger.ObserveFunding(li, settle, 0.001) // held through
	if err = ledger.SettleFundingTo(li, d0+h); err != nil {
		t.Fatal(err)
	}
	if _, err = ledger.FillEntry(li, "o1", true, 10, 100, 2, false, d0+h); err != nil {
		t.Fatal(err)
	}
	cash1 := rig.cash("USDT")
	if err = ledger.SettleFundingTo(li, d0+10*h); err != nil { // the exit fill, no close observed meanwhile
		t.Fatal(err)
	}
	want := li.Inst.Quantity(10) * 100 * 0.001 // notional at the entry price times the rate
	if got := cash1 - rig.cash("USDT"); want <= 0 || math.Abs(got-want) > 1e-9 {
		t.Fatalf("funding paid %v, want %v", got, want)
	}
}
