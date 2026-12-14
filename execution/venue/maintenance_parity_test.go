package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

// A China-futures account below its margin in use is due for liquidation in the backtest ledger (Book.Value, the
// valuation of biz/account.AccountLedger.LiquidationDue) and in the paper account's maintenance test
// (account.MaintenanceValue) alike: the same rule set maintenance margin, the same AccountValue test.
func TestMaintenanceParityBacktestPaper(t *testing.T) {
	inst := bookInstrument(t, "rb2701", "cn_future", rule.Spec{Symbol: "rb2701", Scope: "XSGE", Asset: "future", Kind: rule.KindFuture, Product: "rb", Quote: "CNY", Settle: "CNY", Multiplier: 10, Tick: 1}, 2, nil)
	f := newBookFixture(t, "CNY", inst)
	f.deposit("CNY", "10000")
	f.fill("o1", inst.ID, ledger.Buy, rule.OffsetNone, "2", "3000") // notional 60000, margin 12% = 7200
	for _, c := range []struct {
		mark string
		due  bool
	}{{"2990", false}, {"2500", true}} {
		mark := bd(c.mark)
		v, err := f.b.Value(ledger.MarkTable{inst.ID: mark}, nil)
		if err != nil {
			t.Fatal(err)
		}
		due, err := v.LiquidationDue()
		if err != nil || due != c.due {
			t.Fatalf("mark %s: book due=%v err=%v value=%+v", c.mark, due, err, v)
		}
		snap := ledger.AccountSnapshot{Base: "CNY", ActualPositions: []ledger.VirtualLot{{Instrument: inst, SignedSteps: 2}}}
		pv := account.MaintenanceValue(snap, map[string]dnum.Dec{inst.ID: mark}, v.Equity, func(id string) (ledger.Instrument, bool) { return inst, id == inst.ID })
		pdue, err := pv.LiquidationDue()
		if err != nil || pdue != c.due || !pv.MaintMargin.Equal(v.MaintMargin) {
			t.Fatalf("mark %s: paper due=%v err=%v maint %s, book maint %s", c.mark, pdue, err, pv.MaintMargin, v.MaintMargin)
		}
	}
}
