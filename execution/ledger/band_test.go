package ledger_test

import (
	"math"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

func bandInstrument(t testing.TB, prof string, spec rule.Spec) ledger.Instrument {
	r, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	rs, err := r.Resolve(prof, &spec)
	if err != nil {
		t.Fatal(err)
	}
	inst, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: spec.Symbol, Rules: rs, MoneyScale: 2})
	if err != nil {
		t.Fatal(err)
	}
	return inst
}

func TestBarBand(t *testing.T) {
	fut := bandInstrument(t, "cn_future", rule.Spec{Symbol: "rb2701", Scope: "XSGE", Asset: "future", Kind: rule.KindFuture, Product: "rb", Quote: "CNY", Settle: "CNY", Tick: 1, LimitUpPct: 0.07, LimitDownPct: 0.07})
	near := func(a, b float64) bool { return math.Abs(a-b) < 1e-9 }
	// derived from pre_settle on the tick grid: 3000*1.07 = 3210, 3000*0.93 = 2790; 3001*1.07 = 3211.07 -> 3211
	if up, down := ledger.BarBand(fut, map[string]any{"pre_settle": 3001.0}); !near(up, 3211) || !near(down, 2791) {
		t.Fatalf("derived band %v %v", up, down) // 2790.93 -> 2791
	}
	// a column wins, per side
	if up, down := ledger.BarBand(fut, map[string]any{"pre_settle": 3000.0, "limit_up": 3200.0}); !near(up, 3200) || !near(down, 2790) {
		t.Fatalf("column wins per side: %v %v", up, down)
	}
	// no reference: unknown, not invented
	if up, down := ledger.BarBand(fut, map[string]any{"close": 3000.0}); up != 0 || down != 0 {
		t.Fatalf("no reference: %v %v", up, down)
	}
	// no declared percentage (US futures): unknown even with a reference
	us := bandInstrument(t, "us_future", rule.Spec{Symbol: "ESH7", Scope: "XCME", Asset: "future", Kind: rule.KindFuture, Product: "ES", Quote: "USD", Settle: "USD", Multiplier: 50, Tick: 0.25})
	if up, down := ledger.BarBand(us, map[string]any{"pre_settle": 5000.0}); up != 0 || down != 0 {
		t.Fatalf("us futures band is a data gap: %v %v", up, down)
	}
	stock := bandInstrument(t, "cn_stock", rule.Spec{Symbol: "600519.SH", Scope: "XSHG", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", LimitUpPct: 0.1, LimitDownPct: 0.1})
	if up, down := ledger.BarBand(stock, map[string]any{"pre_close": 10.0}); !near(up, 11) || !near(down, 9) {
		t.Fatalf("stock band %v %v", up, down)
	}
	if up, down := ledger.BarBand(ledger.Instrument{}, map[string]any{"pre_close": 10.0}); up != 0 || down != 0 {
		t.Fatal("instrument without rules")
	}
}

func BenchmarkBarBand(b *testing.B) {
	fut := bandInstrument(b, "cn_future", rule.Spec{Symbol: "rb2701", Scope: "XSGE", Asset: "future", Kind: rule.KindFuture, Product: "rb", Quote: "CNY", Settle: "CNY", Tick: 1, LimitUpPct: 0.07, LimitDownPct: 0.07})
	row := map[string]any{"pre_settle": 3001.0}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ledger.BarBand(fut, row)
	}
}
