package trader

import (
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/strat"
)

// A backtest checks every order against the rules of the bar's time: an order that is below today's minimum order
// value but valid when the bar was traded is not refused, and the same order after the rules changed is.
func TestBacktestAppliesTheRulesInForceAtTheBarTime(t *testing.T) {
	const hourMS = int64(3600 * 1000)
	t2023 := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	t2024 := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	t2025 := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	run := func(t *testing.T, history bool, barMS int64) (opened bool, rejects map[string]int) {
		t.Helper()
		ins := ledgerInsForTest(1, "BTC/USDT:USDT", orm.KindPerp)
		ins.Lot, ins.MinQty, ins.Rules.QtyStep, ins.Rules.MinNotional = 0.001, 0.001, 0.001, 100 // today's rules
		rig := newLedgerRigForTest(t, &config.Config{WalletAmounts: map[string]float64{"USDT": 10_000}}, ins)
		if history {
			old := ins.Clone()
			old.Ver, old.Rules.MinNotional = t2023*1000, 5
			cur := ins.Clone()
			cur.Ver = t2025 * 1000
			if _, err := rig.deps.Symbols.SetRuleVersions([]*orm.Instrument{old, cur}, catalog.RuleHistoryPolicy{}); err != nil {
				t.Fatal(err)
			}
		}
		if err := rig.bar(ins, "1h", barMS, hourMS, 30_000, 30_000, 30_000, 30_000); err != nil {
			t.Fatal(err)
		}
		// 0.001 BTC at 30000 = 30 USDT: below today's minimum of 100, above the 5 of 2023
		od, err := rig.mgr.EnterOrder(ins, "1h", &strat.EnterReq{Tag: "long", StratName: "rig", Amount: 0.001})
		if err == nil && od != nil {
			if err = rig.mgr.FillPendingEnter(od, 30_000, rig.deps.Clock.TimeMS()); err != nil {
				t.Fatal(err)
			}
			opened = od.Enter.Filled == 0.001
		}
		return opened, rig.mgr.RejectCounts()
	}
	code := "BTC/USDT:USDT " + rule.BelowMinNotional.String()

	if opened, rejects := run(t, false, t2024); opened || rejects[code] == 0 {
		t.Fatalf("without history today's minimum applies: opened=%v rejects=%v", opened, rejects)
	}
	if opened, rejects := run(t, true, t2024); !opened || rejects[code] != 0 {
		t.Fatalf("with history the 2024 bar sees the 2023 minimum: opened=%v rejects=%v", opened, rejects)
	}
	if opened, rejects := run(t, true, t2025+hourMS); opened || rejects[code] == 0 {
		t.Fatalf("after the rules changed the order is refused again: opened=%v rejects=%v", opened, rejects)
	}
}
