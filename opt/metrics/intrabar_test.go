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
