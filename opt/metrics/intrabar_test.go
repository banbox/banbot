package metrics

import "testing"

// A strategy in the market 1h a day: it dips 15% inside the hour and is flat (realised) at every UTC day close. The
// daily-close curve never draws down (huge UPI), the bar-level curve sees the dip.
func TestIntrabarEquitySeesDipsTheDailyCloseMisses(t *testing.T) {
	const minMS, days = int64(60000), 60
	var daily DailyUlcer
	var intra IntrabarEquity
	startMS := 20000 * dayMS
	realised := 10000.0
	cur := realised
	for d := 0; d < days; d++ {
		realised *= 1.002
		for m := int64(1); m <= 1440; m++ {
			ts := startMS + int64(d)*dayMS + m*minMS
			switch {
			case m > 600 && m <= 660:
				cur = realised * 0.85 // 1h in the market, 15% under water
			case m > 660:
				cur = realised
			default:
				cur = realised / 1.002
			}
			if ts%dayMS == 0 {
				cur = realised
			}
			intra.Observe(ts, "1m", minMS, 10000, func() float64 { return cur })
			daily.Record(ts, cur, startMS, 10000)
		}
	}
	years := float64(days) / 365.2425
	_, dUPI, ok := daily.Summary(startMS, startMS+days*dayMS, nil, false)
	sum, ok2 := intra.Summary(cur, years)
	if !ok || !ok2 || sum.UPI == nil {
		t.Fatalf("daily=%v intrabar=%v ok=%v/%v", dUPI, sum.UPI, ok, ok2)
	}
	// the daily-close curve has no drawdown at all: its UPI is undefined (nil) or huge
	if dUPI != nil && *dUPI < 100*(*sum.UPI) {
		t.Fatalf("daily UPI %v should dwarf the bar-level UPI %v", *dUPI, *sum.UPI)
	}
	if sum.MaxDDPct < 14 || sum.MaxDDPct > 16 || sum.TF != "1m" || sum.Floored {
		t.Fatalf("intrabar max drawdown %v tf %q floored %v", sum.MaxDDPct, sum.TF, sum.Floored)
	}
}

// A curve without any drawdown gets the floored denominator instead of a null or huge UPI.
func TestIntrabarUPIFloorWithoutDrawdown(t *testing.T) {
	var intra IntrabarEquity
	eq := 1000.0
	for i := int64(1); i <= 100; i++ {
		eq *= 1.0001
		intra.Observe(i*60000, "1m", 60000, 1000, func() float64 { return eq })
	}
	sum, ok := intra.Summary(eq, 0.5)
	if !ok || sum.UPI == nil || !sum.Floored || *sum.Ulcer != 0 {
		t.Fatalf("%+v ok=%v", sum, ok)
	}
	if want := (1.0001e0); *sum.UPI <= 0 || *sum.UPI > 1e6 || want == 0 {
		t.Fatalf("UPI %v", *sum.UPI)
	}
}

// The Steady score of a long run is taken on the thinned curve with the bar-level drawdown: the same steady rise
// scores the same whatever the number of bars, a short deep dip inside it costs (1-dd)^2, and Summary leaves the
// recorder untouched.
func TestIntrabarSteadyScore(t *testing.T) {
	run := func(bars int, dipAt int) (IntrabarEquity, float64) {
		var u IntrabarEquity
		eq := 10000.0
		for i := 0; i <= bars; i++ {
			cur := eq
			if i == dipAt {
				cur = eq * 0.7
			}
			u.Observe(int64(i+1)*60000, "1m", 60000, 10000, func() float64 { return cur })
			eq *= 1 + 0.5/float64(bars)
		}
		return u, eq
	}
	short, endShort := run(3000, -1)
	long, endLong := run(50000, -1)
	a, _ := short.Summary(endShort, 1)
	b, _ := long.Summary(endLong, 1)
	if a.Steady == nil || b.Steady == nil || *a.Steady < 0.9 || *b.Steady < 0.9 || *a.Steady-*b.Steady > 0.01 || *b.Steady-*a.Steady > 0.01 {
		t.Fatalf("steady rise: short %v long %v (%d %d)", *a.Steady, *b.Steady, len(short.curve), len(long.curve))
	}
	if len(long.curve) >= steadyCurveCap || len(long.curve) < steadyCurveCap/2-1 {
		t.Fatalf("kept curve has %d points", len(long.curve))
	}
	kept := len(long.curve)
	if again, _ := long.Summary(endLong, 1); len(long.curve) != kept || *again.Steady != *b.Steady {
		t.Fatalf("Summary changed the recorder: %d -> %d", kept, len(long.curve))
	}
	// bar 30001 is not one of the kept points: the dip only reaches the score through the bar-level drawdown
	dip, endDip := run(50000, 30001)
	c, _ := dip.Summary(endDip, 1)
	if c.Steady == nil || c.MaxDDPct < 29 || *c.Steady > *b.Steady*0.52 || *c.Steady < *b.Steady*0.46 {
		t.Fatalf("dip: steady %v of %v, max drawdown %v", c.Steady, *b.Steady, c.MaxDDPct)
	}
	var few IntrabarEquity
	few.Observe(60000, "1m", 60000, 10000, func() float64 { return 10000 })
	if s, ok := few.Summary(10100, 1); !ok || s.Steady != nil {
		t.Fatalf("a run of two observations has a score: %v", s.Steady)
	}
}
