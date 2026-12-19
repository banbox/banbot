package trader

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// wickBar opens 5 units at 100 (10x leverage, 100 USDT account) and feeds a bar whose wick wipes the account out
// while its close does not.
func wickBar(t *testing.T, cfg *config.Config, short bool) *errs.Error {
	t.Helper()
	ins := ledgerInsForTest(1, "WICK/USDT:USDT", orm.KindPerp)
	cfg.Leverage = 10
	cfg.WalletAmounts = map[string]float64{"USDT": 100}
	rig := newLedgerRigForTest(t, cfg, ins)
	rig.deps.Core.SetCheckWallets(true)
	rig.Open(t, ins, 100, &strat.EnterReq{Tag: "wick", Short: short, Amount: 5})
	high, low, closePx := 100.0, 80.0, 95.0 // the low is a loss of 100: the whole account
	if short {
		high, low, closePx = 120, 100, 105
	}
	return rig.bar(ins, "1h", rig.deps.Clock.TimeMS(), 3_600_000, 100, high, low, closePx)
}

// A wick that takes the equity below the maintenance margin inside a bar that closes safely is missed by default
// (closes only) and liquidates with bt_liquidation_intrabar; bt_compat never tests intrabar.
func TestLiquidationIntrabarCatchesWick(t *testing.T) {
	for _, short := range []bool{false, true} {
		if err := wickBar(t, &config.Config{}, short); err != nil {
			t.Fatalf("short=%v default: wick liquidated on the close-only test: %v", short, err)
		}
		err := wickBar(t, &config.Config{BTLiquidationIntrabar: true}, short)
		if err == nil || err.Code != core.ErrLiquidation {
			t.Fatalf("short=%v intrabar: error = %v, want liquidation", short, err)
		}
		if err := wickBar(t, &config.Config{BTLiquidationIntrabar: true, BTCompat: config.BtCompatV09}, short); err != nil {
			t.Fatalf("short=%v bt_compat: %v, want close-only test", short, err)
		}
	}
}

// A bar whose worst price still leaves the maintenance margin covered does not liquidate with the option on.
func TestLiquidationIntrabarKeepsSafeBars(t *testing.T) {
	ins := ledgerInsForTest(1, "SAFE/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 10, BTLiquidationIntrabar: true,
		WalletAmounts: map[string]float64{"USDT": 100}}, ins)
	rig.deps.Core.SetCheckWallets(true)
	rig.Open(t, ins, 100, &strat.EnterReq{Tag: "safe", Amount: 5})
	if err := rig.bar(ins, "1h", rig.deps.Clock.TimeMS(), 3_600_000, 100, 101, 90, 95); err != nil {
		t.Fatalf("low 90 (loss 50 of 100): %v", err)
	}
}
