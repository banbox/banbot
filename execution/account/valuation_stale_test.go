package account

import (
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

// A live valuation whose marks are older than the freshness bound, or are only the cost of the position, is
// reported stale with the age of its oldest mark; one that has no mark at all is stale and not valid.
func TestValueSnapshotReportsStaleMarks(t *testing.T) {
	r, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	rs, err := r.Resolve("cn_future", &rule.Spec{Symbol: "rb2701", Scope: "XSGE", Asset: "future", Kind: rule.KindFuture, Product: "rb", Quote: "CNY", Settle: "CNY", Multiplier: 10, Tick: 1})
	if err != nil {
		t.Fatal(err)
	}
	inst, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: "rb2701", Rules: rs, MoneyScale: 2})
	if err != nil {
		t.Fatal(err)
	}
	snap := func(cost int64) ledger.AccountSnapshot {
		return ledger.AccountSnapshot{Base: "CNY", AccountSettledCash: dnum.NewFromInt(100000),
			ActualPositions: []ledger.VirtualLot{{Instrument: inst, SignedSteps: 2, CostBasis: dnum.NewFromInt(cost)}}}
	}
	fresh := func(ledger.Instrument) (dnum.Dec, int64, bool) { return dnum.NewFromInt(3000), 500, false }
	old := func(ledger.Instrument) (dnum.Dec, int64, bool) { return dnum.NewFromInt(3000), 100, true }
	none := func(ledger.Instrument) (dnum.Dec, int64, bool) { return dnum.Zero, 0, false }

	v := ValueSnapshot(snap(60000), ValuationInput{Bounded: true, PriceFor: fresh})
	if !v.Valid || v.Stale || v.PriceAtMS != 500 {
		t.Fatalf("fresh marks: %+v", v)
	}
	v = ValueSnapshot(snap(60000), ValuationInput{Bounded: true, PriceFor: old})
	if !v.Valid || !v.Stale || v.PriceAtMS != 100 {
		t.Fatalf("old marks: %+v", v)
	}
	v = ValueSnapshot(snap(60000), ValuationInput{Bounded: true, PriceFor: none})
	if !v.Valid || !v.Stale {
		t.Fatalf("cost basis as the mark must be stale in a live run: %+v", v)
	}
	if v = ValueSnapshot(snap(60000), ValuationInput{PriceFor: none}); !v.Valid || v.Stale {
		t.Fatalf("a back-test keeps the cost basis mark: %+v", v)
	}
	if v = ValueSnapshot(snap(0), ValuationInput{Bounded: true, PriceFor: none}); v.Valid || !v.Stale {
		t.Fatalf("no mark at all: %+v", v)
	}
}
