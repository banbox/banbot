package opt

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm/ormo"
)

// TestDetailDailyReturnsAlwaysEmitted: dailyReturns is part of the detail.json shape, [] when nothing was recorded
// and one row per observation day after the first close otherwise.
func TestDetailDailyReturnsAlwaysEmitted(t *testing.T) {
	r := NewBTResult()
	r.normalizeDetailShape()
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil || string(top["dailyReturns"]) != "[]" {
		t.Fatalf("empty result: dailyReturns = %s err %v", top["dailyReturns"], err)
	}

	const day = int64(86400000)
	r = NewBTResult()
	r.StartMS, r.EndMS, r.TotalInvest = 100*day, 104*day, 1000
	for i, eq := range []float64{1000, 1100, 1100, 990} {
		r.recordUlcer(100*day+int64(i)*day+day/2, eq)
	}
	r.recordUlcer(104*day, 990)
	r.collectUlcer()
	r.normalizeDetailShape()
	if len(r.DailyReturns) < 3 || r.DailyReturns[1][1] < 0.0999 || r.DailyReturns[1][1] > 0.1001 {
		t.Fatalf("daily returns = %v from %v", r.DailyReturns, r.DailyEquity)
	}
	if len(r.DailyReturns) != len(r.DailyEquity)-1 {
		t.Fatalf("a 24x7 run observes every day: %d returns for %d closes", len(r.DailyReturns), len(r.DailyEquity))
	}
}

// TestDetailAnnualReturnAlwaysEmitted: the four annualReturn* keys are part of the detail.json shape. A run with
// fewer observation days than the minimum, a wiped out account and an uncollected result write null with the
// reason; a long enough run writes the CAGR over its observation days scaled by annualDays.
func TestDetailAnnualReturnAlwaysEmitted(t *testing.T) {
	const day = int64(86400000)
	run := func(days int, annualDays float64, equityAt func(i int) float64) map[string]any {
		t.Helper()
		r := NewBTResult()
		r.StartMS, r.EndMS, r.TotalInvest, r.AnnualDays = 100*day, int64(100+days)*day, 1000, annualDays
		for i := 0; i < days; i++ {
			r.recordUlcer(100*day+int64(i)*day+day/2, equityAt(i))
		}
		if days > 0 {
			r.recordUlcer(r.EndMS, equityAt(days-1))
			r.collectUlcer()
		}
		r.normalizeDetailShape()
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		var top map[string]any
		if err := json.Unmarshal(raw, &top); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"annualReturnPct", "annualReturnDays", "annualReturnMethod", "annualReturnReason"} {
			if _, ok := top[key]; !ok {
				t.Fatalf("%s is missing from detail.json", key)
			}
		}
		if top["annualReturnMethod"] != metrics.AnnualReturnMethod {
			t.Fatalf("method = %v", top["annualReturnMethod"])
		}
		return top
	}
	grow := func(i int) float64 { return 1000 * math.Pow(1.001, float64(i)) }

	if top := run(0, 365, grow); top["annualReturnPct"] != nil || top["annualReturnReason"] != metrics.AnnualReasonNoObservations {
		t.Fatalf("uncollected result: %v %v", top["annualReturnPct"], top["annualReturnReason"])
	}
	if top := run(10, 365, grow); top["annualReturnPct"] != nil || top["annualReturnReason"] != metrics.AnnualReasonTooShort ||
		top["annualReturnDays"].(float64) < 9 {
		t.Fatalf("short run: %v %v %v", top["annualReturnPct"], top["annualReturnReason"], top["annualReturnDays"])
	}
	wiped := run(60, 365, func(i int) float64 {
		if i >= 40 {
			return 0
		}
		return grow(i)
	})
	if wiped["annualReturnPct"] != nil || wiped["annualReturnReason"] != metrics.AnnualReasonTotalLoss {
		t.Fatalf("wiped out account: %v %v", wiped["annualReturnPct"], wiped["annualReturnReason"])
	}
	for _, annualDays := range []float64{365, 242} {
		top := run(120, annualDays, grow)
		days := top["annualReturnDays"].(float64)
		pct, ok := top["annualReturnPct"].(float64)
		// the equity grows 0.1% a day for 119 days, whatever the number of rows the closing day adds
		want := (math.Pow(math.Pow(1.001, 119), annualDays/days) - 1) * 100
		if !ok || top["annualReturnReason"] != "" || math.Abs(pct-want) > 1e-6 || days < 119 || days > 121 {
			t.Fatalf("annualDays %v: pct %v (want %v) over %v days, reason %v", annualDays, top["annualReturnPct"], want, days, top["annualReturnReason"])
		}
	}
}

// TestFeeBreakdownSumsToTheFees: the components of the itemised orders and the unitemised rest add up to the
// fees totFee counts, in total and per trading day.
func TestFeeBreakdownSumsToTheFees(t *testing.T) {
	const day = int64(86400000)
	itemised := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Symbol: "A", EnterAt: 100 * day, ExitAt: 101 * day},
		Enter: &ormo.ExOrder{FeeQuote: 3, UpdateAt: 100*day + 1000}, Exit: &ormo.ExOrder{FeeQuote: 10, UpdateAt: 101*day + 1000}}
	itemised.SetLedger(&ormo.OrderLedger{Currency: "CNY",
		EnterFees: ormo.FeeItems{Commission: 2.5, Transfer: 0.5},
		ExitFees:  ormo.FeeItems{Commission: 2.5, Tax: 7, Transfer: 0.5}})
	plain := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 2, Symbol: "A"},
		Enter: &ormo.ExOrder{FeeQuote: 1, UpdateAt: 100*day + 5}, Exit: &ormo.ExOrder{FeeQuote: 2, UpdateAt: 101*day + 5}}
	var acc feeAccumulator
	dateOf := func(ms int64) int32 { return int32(20000000 + ms/day) }
	acc.add(itemised, 2, dateOf) // converted at rate 2
	acc.add(plain, 1, dateOf)
	got := acc.result()
	sum := func(a FeeAmounts) float64 {
		return a.Commission + a.Tax + a.Transfer + a.Exchange + a.Other + a.Unitemised
	}
	if want := (3+10)*2.0 + 1 + 2; sum(got.FeeAmounts) != want {
		t.Fatalf("total %v, want %v: %+v", sum(got.FeeAmounts), want, got.FeeAmounts)
	}
	if got.Commission != 10 || got.Tax != 14 || got.Transfer != 2 || got.Unitemised != 3 {
		t.Fatalf("components = %+v", got.FeeAmounts)
	}
	if len(got.Daily) != 2 || got.Daily[0].Date != 20000100 || got.Daily[1].Date != 20000101 {
		t.Fatalf("days = %+v", got.Daily)
	}
	if d := got.Daily[0]; d.Commission != 5 || d.Transfer != 1 || d.Tax != 0 || d.Unitemised != 1 {
		t.Fatalf("entry day = %+v", d)
	}
	if d := got.Daily[1]; d.Tax != 14 || d.Unitemised != 2 {
		t.Fatalf("exit day = %+v", d)
	}
	var none feeAccumulator
	if r := none.result(); r.Daily == nil || len(r.Daily) != 0 || sum(r.FeeAmounts) != 0 {
		t.Fatalf("no orders: %+v", r)
	}
}
