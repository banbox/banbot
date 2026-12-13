package engine

import (
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

func utc(y int, m time.Month, d int) int64 {
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC).UnixMilli()
}

// A bond's carry and analytics through the job: the numbers are the pricing package's, bound to the bond's stored
// terms. 4% semi-annual 30/360 note, 15 Jan / 15 Jul coupons.
func TestJobBondViewCarryAndYield(t *testing.T) {
	facts := strat.BondFacts{Face: 1000, Coupon: 0.04, Freq: 2, IssueMS: utc(2023, 7, 15), MaturityMS: utc(2028, 1, 15), DayCount: "30/360", QtyUnit: banexg.BondQtyFace}
	state := &State{}
	state.SetBondLoader(func(*orm.Instrument) (strat.BondFacts, bool, error) { return facts, true, nil })
	job := jobWith(&strat.StratJob{Ins: &orm.Instrument{ID: 1, Symbol: "N", Asset: banexg.AssetBond, Kind: orm.KindSpot}}, strat.Runtime{Host: state})
	view, ok, err := job.Facts().Bond()
	if err != nil || !ok {
		t.Fatalf("bond: %v %v", ok, err)
	}
	at := utc(2024, 3, 4)
	// 30/360: 1 month 19 days = 49 days of the 180-day period: 2.00 x 49/180 per 100 of face = 0.5444
	if got := view.AccruedPct(at); math.Abs(got-2.0*49/180) > 1e-9 {
		t.Fatalf("accrued %v", got)
	}
	// carry over 30 calendar days to 2024-04-03: 29 days of 30/360 (one month less a day), no coupon in between
	if got := view.CarryPct(at, 30); math.Abs(got-2.0*29/180) > 1e-9 {
		t.Fatalf("carry %v", got)
	}
	// carry across the 2024-07-15 coupon, to 2024-08-01: the coupon 2.00 paid, the accrual restarts (16 days of
	// the new period) and the 49 days accrued at the start are given back: 2.00 + 2.00 x (16 - 49) / 180
	got := view.CarryPct(at, 150)
	if want := 2.0 + 2.0*(16-49)/180; math.Abs(got-want) > 1e-9 {
		t.Fatalf("carry across a coupon %v, want %v", got, want)
	}
	y, err := view.Yield(99, at)
	if err != nil || y < 0.04 || y > 0.05 {
		t.Fatalf("yield of a 4%% bond at 99 %v %v", y, err)
	}
	if back := view.CleanPrice(y, at); math.Abs(back-99) > 1e-6 {
		t.Fatalf("price from yield %v", back)
	}
	if d := view.ModifiedDuration(y, at); d < 3 || d > 4 {
		t.Fatalf("modified duration %v", d)
	}
	if _, ok, _ := (&strat.StratJob{Ins: &orm.Instrument{Asset: banexg.AssetStock}}).Facts().Bond(); ok {
		t.Fatal("a stock is no bond")
	}
}

func TestJobOptionFactsAndAnalytics(t *testing.T) {
	expiry := utc(2025, 1, 1)
	job := &strat.StratJob{Ins: &orm.Instrument{ID: 2, Symbol: "C", Asset: banexg.AssetStock, Kind: orm.KindOption, Strike: 100, OptType: banexg.OptionCall,
		Expiry: expiry, Multiplier: 100, Rules: orm.InsRules{Exercise: "european", Delivery: "cash"}}}
	o, ok := job.Facts().Option()
	if !ok || o.Strike != 100 || o.Multiplier != 100 {
		t.Fatalf("%+v %v", o, ok)
	}
	at := expiry - 365*24*3600*1000 // one year to expiry
	// Hull, Options Futures and Other Derivatives: S=42 K=40 r=10% sigma=20% T=0.5 call = 4.76. One year here:
	// self-consistency instead: the implied vol of the model price is the vol.
	p := o.Price(100, 0.25, 0.03, 0.01, at)
	vol, err := o.ImpliedVol(p, 100, 0.03, 0.01, at)
	if err != nil || math.Abs(vol-0.25) > 1e-6 {
		t.Fatalf("implied vol %v %v", vol, err)
	}
	if g := o.Greeks(100, 0.25, 0.03, 0.01, at); g.Delta <= 0.5 || g.Delta >= 0.7 || g.Gamma <= 0 || g.Vega <= 0 {
		t.Fatalf("greeks %+v", g)
	}
	if o.Intrinsic(110) != 10 || o.Intrinsic(90) != 0 || o.Years(expiry+1) != 0 {
		t.Fatal("intrinsic or years")
	}
	if _, ok := (&strat.StratJob{Ins: &orm.Instrument{Kind: orm.KindSpot}}).Facts().Option(); ok {
		t.Fatal("a spot is no option")
	}
}
