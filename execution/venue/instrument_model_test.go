package venue

import (
	"testing"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

func modelInst(valuation string) ledger.Instrument {
	i := ledgerInstrument()
	i.Valuation = valuation
	return i
}

func TestInstrumentModelSelection(t *testing.T) {
	opt := modelInst(ledger.ValuationCashOption)
	opt.Option = &ledger.EuropeanOption{UnderlyingID: "U", Right: "call", Strike: intentPrice("100"), ExpiryMS: 1000}
	bond := modelInst(ledger.ValuationSpot)
	bond.Bond = &ledger.BondTerms{}
	cases := []struct {
		name                                            string
		i                                               ledger.Instrument
		cash, inverse, dated, short, funding, liq, term bool
		cashDays                                        int
	}{
		{"linear perpetual", modelInst(ledger.ValuationLinearPerpetual), false, false, false, true, true, true, false, 0},
		{"inverse perpetual", modelInst(ledger.ValuationInversePerpetual), false, true, false, true, true, true, false, 0},
		{"linear future", modelInst(ledger.ValuationLinearFuture), false, false, true, true, false, true, true, 0},
		{"inverse future", modelInst(ledger.ValuationInverseFuture), false, true, true, true, false, true, true, 0},
		{"spot", modelInst(ledger.ValuationSpot), true, false, false, false, false, false, false, 2},
		{"option", opt, true, false, true, true, false, false, true, 0},
		{"bond", bond, true, false, false, false, false, false, true, 2},
	}
	for _, c := range cases {
		m := c.i.Model()
		got := []bool{m.CashSettled(), m.Inverse(), m.Life.Dated(), m.Settlement.DefaultShort(), m.Settlement.DefaultFunding(), m.Margin.Liquidates(), m.Life.Terminable()}
		want := []bool{c.cash, c.inverse, c.dated, c.short, c.funding, c.liq, c.term}
		for k := range got {
			if got[k] != want[k] {
				t.Errorf("%s: property %d = %v, want %v", c.name, k, got[k], want[k])
			}
		}
		if d := m.Settlement.CashDays(rule.Settlement{CashDays: 2}); d != c.cashDays && c.cash && c.i.Option == nil {
			t.Errorf("%s: cash days %d", c.name, d)
		}
		if c.i.IsCashSettled() != c.cash || c.i.IsInverse() != c.inverse || c.i.IsDated() != c.dated {
			t.Errorf("%s: predicates disagree with the model", c.name)
		}
	}
}

func TestValuationStrategiesTable(t *testing.T) {
	basis, value := intentPrice("100"), intentPrice("110")
	lin, inv := modelInst(ledger.ValuationLinearPerpetual), modelInst(ledger.ValuationInversePerpetual)
	if !lin.Pnl(true, basis, value).Equal(intentPrice("10")) || !lin.Pnl(false, basis, value).Equal(intentPrice("-10")) {
		t.Error("linear pnl")
	}
	if !inv.Pnl(true, basis, value).Equal(intentPrice("-10")) || !inv.Pnl(false, basis, value).Equal(intentPrice("10")) {
		t.Error("inverse pnl")
	}
	spot := modelInst(ledger.ValuationSpot)
	if !ledger.TradeCash(spot, ledger.Buy, intentPrice("50"), dnum.Zero, intentPrice("1")).Equal(intentPrice("-51")) || !ledger.TradeCash(spot, ledger.Sell, intentPrice("50"), dnum.Zero, intentPrice("1")).Equal(intentPrice("49")) {
		t.Error("spot cash moves the full value")
	}
	if !ledger.TradeCash(lin, ledger.Buy, intentPrice("50"), intentPrice("3"), intentPrice("1")).Equal(intentPrice("2")) {
		t.Error("contract cash is realized profit less fee")
	}
	opt := modelInst(ledger.ValuationCashOption)
	opt.Option = &ledger.EuropeanOption{UnderlyingID: "U", Right: "put", Strike: intentPrice("100"), ExpiryMS: 1000}
	if !opt.ValidMark(dnum.Zero) || spot.ValidMark(dnum.Zero) {
		t.Error("only an option has a zero mark")
	}
	if err := opt.CheckExecutionTime(999); err != nil {
		t.Error(err)
	}
	if opt.CheckExecutionTime(1000) == nil {
		t.Error("an option trades after expiry")
	}
	// a short option without a stress bound reserves the strike notional; a long one the premium
	short := opt.Collateral(-10, intentPrice("5"), dnum.Zero)
	long := opt.Collateral(10, intentPrice("5"), dnum.Zero)
	if !short.Equal(opt.Notional(10, intentPrice("100"))) || !long.Equal(opt.Notional(10, intentPrice("5"))) {
		t.Error("option collateral", short, long)
	}
	if opt.RiskGross(10, intentPrice("5")).LessThan(opt.Notional(10, intentPrice("5"))) {
		t.Error("option risk gross is at least the premium")
	}
	bond := modelInst(ledger.ValuationSpot)
	bond.Bond = &ledger.BondTerms{MaturityMS: time.Now().UnixMilli()}
	if bond.CheckExecutionTime(bond.Bond.MaturityAtMS()) == nil {
		t.Error("a bond trades at maturity")
	}
}

func TestOptionAdmitShortDecisionWithoutStore(t *testing.T) {
	opt := modelInst(ledger.ValuationCashOption)
	opt.Option = &ledger.EuropeanOption{UnderlyingID: "U", Right: "put", Strike: intentPrice("100"), ExpiryMS: 1000}
	adm := ledger.ShortAdmission{Instrument: opt, Declared: opt, Steps: 1, Price: intentPrice("5"),
		Underlying:  func() (dnum.Dec, bool) { return intentPrice("100"), true },
		Margin:      func(int64, dnum.Dec, dnum.Dec) (dnum.Dec, bool, error) { return intentPrice("20"), true, nil },
		BuyingPower: func() (dnum.Dec, bool) { return intentPrice("1000"), true }}
	// no rule set and no stress bound: no margin model
	if code := rejectionCodeOf(opt.Model().Margin.AdmitShort(adm)); code != ledger.RejectNoMarginModel {
		t.Errorf("code %q", code)
	}
	// a declared stress bound is the collateral
	bounded := opt
	bounded.Option = &ledger.EuropeanOption{UnderlyingID: "U", Right: "put", Strike: intentPrice("100"), ExpiryMS: 1000, UnderlyingStressMax: intentPrice("200")}
	adm.Instrument, adm.Declared = bounded, bounded
	if err := bounded.Model().Margin.AdmitShort(adm); err != nil {
		t.Error(err)
	}
	// contracts and spot are not gated
	if err := modelInst(ledger.ValuationLinearPerpetual).Model().Margin.AdmitShort(adm); err != nil {
		t.Error(err)
	}
}

func rejectionCodeOf(err error) string {
	if r, ok := err.(*ledger.OrderRejection); ok {
		return r.Code
	}
	return ""
}
