package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// bt_compat: v0.9 reproduces the old engine through the same code paths as the flat bt_legacy_* keys: the
// pre-level-6 intra-bar price path (96.5 for a 10% cut of the 100/110/90/105 bar, pinned by
// TestLegacyIntrabarMatchesHistoricalJob13Prices) and the pre-level-15 unilateral funding (a short neither pays
// nor receives). Without the preset both behave as the current engine.
func TestBtCompatPresetRestoresOldEngine(t *testing.T) {
	enableStrictHistoricalIntrabarTest(t)
	bar := &orm.SeriesOHLCV{Open: 100, High: 110, Low: 90, Close: 105}

	testCfg.BTCompat = ""
	current := intrabarMgrForTest(t).SimMarketPrice(bar, 0.1)
	testCfg.BTCompat = config.BtCompatV09
	if got := intrabarMgrForTest(t).SimMarketPrice(bar, 0.1); math.Abs(got-96.5) > 1e-12 || got == current {
		t.Fatalf("preset intrabar price=%v (current %v), want legacy 96.5", got, current)
	}
	testCfg.BTCompat = ""

	for _, tc := range []struct {
		compat  string
		wantFnd float64
	}{{"", 10}, {config.BtCompatV09, 0}} {
		ins := ledgerInsForTest(1, "CMP/USDT:USDT", orm.KindPerp)
		ins.Taker, ins.Maker = 0.001, 0.001
		rig := newLedgerRigForTest(t, &config.Config{BTFundingApr: 36.5, BTCompat: tc.compat, Leverage: 2}, ins)
		const day = int64(86400000)
		enterMS := rig.deps.Clock.TimeMS()
		od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "hold", Short: true, Amount: 10})
		od.EnterAt = enterMS
		rig.at(enterMS+10*day, ins, 100)
		rig.close(t, ins, 100, od)
		if got := od.Ledger().Funding; math.Abs(got-tc.wantFnd) > 1e-9 {
			t.Fatalf("compat %q: short funding=%v, want %v", tc.compat, got, tc.wantFnd)
		}
	}
}
