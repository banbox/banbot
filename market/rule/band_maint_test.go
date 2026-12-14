package rule_test

import (
	"math"
	"testing"

	. "github.com/banbox/banbot/market/rule"
)

// PriceBand: nearest tick, missing percentage or reference leaves the side unknown.
func TestPriceBand(t *testing.T) {
	spec := ifFut
	spec.Tick, spec.LimitUpPct, spec.LimitDownPct = 0.2, 0.1, 0.1
	r := resolve(t, "cn_future", spec)
	// 4400.11 -> 4400.2 and 3600.09 -> 3600.0 on the 0.2 grid
	if up, down := r.PriceBand(4000.1); math.Abs(up-4400.2) > 1e-6 || math.Abs(down-3600) > 1e-6 {
		t.Fatalf("band %v %v", up, down)
	}
}

func TestPriceBandGaps(t *testing.T) {
	r := resolve(t, "cn_future", ifFut) // no percentage declared
	if up, down := r.PriceBand(4000); up != 0 || down != 0 {
		t.Fatalf("no pct must be unknown, got %v %v", up, down)
	}
	spec := ifFut
	spec.LimitUpPct = 0.1
	r = resolve(t, "cn_future", spec)
	if up, down := r.PriceBand(4000); up != 4400 || down != 0 {
		t.Fatalf("one side: %v %v", up, down)
	}
	if up, down := r.PriceBand(0); up != 0 || down != 0 {
		t.Fatalf("no reference: %v %v", up, down)
	}
	if up, down := resolve(t, "crypto", btcPerp).PriceBand(100); up != 0 || down != 0 {
		t.Fatalf("crypto has no band: %v %v", up, down)
	}
}

// China futures take the initial margin as the maintenance margin; US futures declare none; crypto keeps its own.
func TestMaintIsInit(t *testing.T) {
	cn := resolve(t, "cn_future", ifFut)
	init := cn.InitMargin(Buy, 4000, 2, 0)
	if init <= 0 || cn.MaintMargin(Buy, 4000, 2) != init || cn.MaintMargin(Sell, 4000, 2) != init {
		t.Fatalf("cn maint %v init %v", cn.MaintMargin(Buy, 4000, 2), init)
	}
	if us := resolve(t, "us_future", esFut); us.MaintMargin(Buy, 5000, 1) != 0 {
		t.Fatal("us futures declare no maintenance margin")
	}
	spec := ifFut
	if m := resolve(t, "cn_future", spec).MaintMargin(Buy, 4000, 1); m == 0 {
		t.Fatal("fallback")
	}
	if m := resolve(t, "crypto", btcPerp).MaintMargin(Buy, 100, 1); m <= 0 {
		t.Fatal("crypto perp keeps its declared maintenance margin")
	}
}
