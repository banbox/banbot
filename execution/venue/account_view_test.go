package venue

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

func near(t *testing.T, name string, got *float64, want float64) {
	t.Helper()
	if got == nil || math.Abs(*got-want) > 1e-6 {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
}

// The view shows per-currency cash (settled, unsettled, frozen, base value) and, per instrument, the T+1
// today / yesterday / sellable split with the entry price and the base-currency value.
func TestBookAccountViewCashAndPositions(t *testing.T) {
	inst := aShare(t)
	f := newBookFixture(t, "USD", inst)
	f.deposit("CNY", "1000000")
	f.deposit("USD", "500")
	f.roll("cn_stock", 20240102)
	f.fill("buy-1", inst.ID, ledger.Buy, rule.OffsetNone, "1000", "10")
	marks, fx := ledger.MarkTable{inst.ID: bd("12")}, ledger.FXTable{"CNY/USD": bd("0.14")}

	v := f.b.AccountView(marks, fx)
	if v.Base != "USD" || len(v.Cash) != 2 || v.Cash[0].Currency != "CNY" || v.Cash[1].Currency != "USD" {
		t.Fatalf("cash rows = %+v", v.Cash)
	}
	cny := v.Cash[0]
	near(t, "cny free", &cny.Free, 989994.90)
	near(t, "cny rate", cny.Rate, 0.14)
	near(t, "cny unrealized", cny.Unrealized, 2000)
	if cny.Margin == nil || *cny.Margin != 0 || v.Cash[1].Unrealized == nil || *v.Cash[1].Unrealized != 0 {
		t.Fatalf("a fully paid position needs no margin: %+v m=%v u1=%v", cny, *cny.Margin, v.Cash[1].Unrealized)
	}
	near(t, "cny total base", cny.TotalBase, 989994.90*0.14)
	near(t, "usd rate", v.Cash[1].Rate, 1)
	if len(v.Positions) != 1 {
		t.Fatalf("positions = %+v", v.Positions)
	}
	long := v.Positions[0].Long
	if long.Qty != 1000 || long.Today != 1000 || long.Yesterday != 0 || long.Sellable != 0 || long.Locked != 1000 {
		t.Fatalf("T+1 long after the buy = %+v", long)
	}
	near(t, "avg price", long.AvgPrice, 10)
	p := v.Positions[0]
	near(t, "mark", p.Mark, 12)
	near(t, "value", p.Value, 12000)
	near(t, "value base", p.ValueBase, 12000*0.14)
	near(t, "unrealized", p.Unrealized, 2000)
	if p.Short.Qty != 0 || p.Short.AvgPrice != nil || p.Currency != "CNY" {
		t.Fatalf("short side / currency = %+v", p)
	}
	near(t, "equity", v.Equity, (989994.90+12000)*0.14+500)

	f.roll("cn_stock", 20240103)
	f.fill("sell-1", inst.ID, ledger.Sell, rule.OffsetNone, "500", "11")
	v = f.b.AccountView(marks, fx)
	long = v.Positions[0].Long
	if long.Qty != 500 || long.Today != 0 || long.Yesterday != 500 || long.Sellable != 500 {
		t.Fatalf("long after the roll and a sale = %+v", long)
	}
	if cny = v.Cash[0]; cny.Unsettled <= 0 || cny.Total <= cny.Free {
		t.Fatalf("sale proceeds are unsettled T+1 cash: %+v", cny)
	}
	if _, err := json.Marshal(v); err != nil {
		t.Fatal(err)
	}
}

// A missing mark or rate leaves the dependent amounts nil (never 0) and the equity unavailable.
func TestBookAccountViewMissingInputs(t *testing.T) {
	inst := aShare(t)
	f := newBookFixture(t, "USD", inst)
	f.deposit("CNY", "100000")
	f.fill("buy-1", inst.ID, ledger.Buy, rule.OffsetNone, "1000", "10")
	v := f.b.AccountView(nil, nil)
	if v.Equity != nil || v.Cash[0].Rate != nil || v.Cash[0].TotalBase != nil || v.Positions[0].Mark != nil ||
		v.Positions[0].Value != nil || v.Positions[0].ValueBase != nil {
		t.Fatalf("unvalued view = %+v", v)
	}
	if len(v.MissingMarks) == 0 || len(v.MissingRates) == 0 {
		t.Fatalf("missing inputs not reported: %+v", v)
	}
	if v.Cash[0].Total <= 0 {
		t.Fatalf("cash total = %v", v.Cash[0].Total)
	}
}

// A snapshot without a Book (remote Hub) still yields per-currency cash and signed positions; the bucket
// split is zero because it is unknown.
func TestSnapshotAccountView(t *testing.T) {
	inst := aShare(t)
	snap := ledger.AccountSnapshot{Base: "CNY", AccountSettledCash: bd("1000"),
		ActualPositions: []ledger.VirtualLot{{Instrument: inst, SignedSteps: -300, CostBasis: bd("3000")}}}
	v := account.SnapshotAccountView(snap, ledger.MarkTable{inst.ID: bd("9")})
	if len(v.Cash) != 1 || v.Cash[0].Currency != "CNY" || len(v.Positions) != 1 {
		t.Fatalf("view = %+v", v)
	}
	p := v.Positions[0]
	if p.Short.Qty != 300 || p.Long.Qty != 0 || p.Short.Sellable != 0 || p.Short.Today != 0 {
		t.Fatalf("short side = %+v", p.Short)
	}
	near(t, "avg", p.Short.AvgPrice, 10)
	near(t, "value", p.Value, -2700)
	near(t, "unrealized", p.Unrealized, 300)
}
