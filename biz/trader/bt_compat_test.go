package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// bt_compat: v0.9 changes only the exit price rounding (TestBtCompatV09ReproducesV097Orders pins it against a
// v0.9.7 rerun): v0.9.7 already ran the default intra-bar path and the symmetric approximate funding, so the preset
// leaves both alone, while the flat bt_legacy_approx_funding key still restores the unilateral long-only charge of
// releases before v0.7.5.
func TestBtCompatPresetKeepsV097Defaults(t *testing.T) {
	enableStrictHistoricalIntrabarTest(t)
	bar := &orm.SeriesOHLCV{Open: 100, High: 110, Low: 90, Close: 105}

	testCfg.BTCompat = ""
	current := intrabarMgrForTest(t).SimMarketPrice(bar, 0.1)
	testCfg.BTCompat = config.BtCompatV09
	if got := intrabarMgrForTest(t).SimMarketPrice(bar, 0.1); got != current {
		t.Fatalf("preset intrabar price=%v, want the default path's %v", got, current)
	}
	testCfg.BTCompat = ""

	for _, tc := range []struct {
		name    string
		cfg     config.Config
		wantFnd float64
	}{
		{"default", config.Config{}, 10},
		{"bt_compat", config.Config{BTCompat: config.BtCompatV09}, 10},
		{"bt_legacy_approx_funding", config.Config{BTLegacyApproxFunding: true}, 0},
	} {
		ins := ledgerInsForTest(1, "CMP/USDT:USDT", orm.KindPerp)
		ins.Taker, ins.Maker = 0.001, 0.001
		cfg := tc.cfg
		cfg.BTFundingApr, cfg.Leverage = 36.5, 2
		rig := newLedgerRigForTest(t, &cfg, ins)
		const day = int64(86400000)
		enterMS := rig.deps.Clock.TimeMS()
		od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "hold", Short: true, Amount: 10})
		od.EnterAt = enterMS
		rig.at(enterMS+10*day, ins, 100)
		rig.close(t, ins, 100, od)
		if got := od.Ledger().Funding; math.Abs(got-tc.wantFnd) > 1e-9 {
			t.Fatalf("%s: short funding=%v, want %v", tc.name, got, tc.wantFnd)
		}
	}
}
