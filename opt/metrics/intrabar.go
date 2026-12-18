package metrics

import "github.com/banbox/banbot/pkg/stats"

// UlcerFloorPct is the smallest Ulcer index (percentage points) the intrabar UPI divides by.
const UlcerFloorPct = 0.5

// IntrabarEquity accumulates the mark-to-market equity at the end of every bar of the finest bar timeframe the
// backtest runs on (main, refine, decision and info subscriptions), streaming: O(1) memory. Equity at a bar end is
// what the account was worth at the prices observed by then (open profit included), so nothing looks ahead.
type IntrabarEquity struct {
	acc     stats.UlcerAccumulator
	started bool
	pendMS  int64 // the bar end whose equity has not been taken yet
	tfMS    int64
	tf      string
	peak    float64
	maxDD   float64 // percent
}

// IntrabarSummary is the result of IntrabarEquity.Summary.
type IntrabarSummary struct {
	Ulcer, UPI *float64
	MaxDDPct   float64
	TF         string
	Floored    bool
	Samples    int
}

func (u *IntrabarEquity) add(eq float64) {
	eq = max(eq, 0)
	u.acc.Add(eq)
	if eq > u.peak {
		u.peak = eq
	} else if u.peak > 0 {
		u.maxDD = max(u.maxDD, (u.peak-eq)*100/u.peak)
	}
}

// Observe is called before a bar ending at endMS (timeframe tf of tfMS) is fed: the previous bar end's equity is
// complete by then and is taken through equity(). init is the starting equity.
func (u *IntrabarEquity) Observe(endMS int64, tf string, tfMS int64, init float64, equity func() float64) {
	if tfMS > 0 && (u.tfMS == 0 || tfMS < u.tfMS) {
		u.tfMS, u.tf = tfMS, tf
	}
	if !u.started {
		if init <= 0 {
			return
		}
		u.started = true
		u.acc.AllowZero()
		u.add(init)
		u.pendMS = endMS
		return
	}
	if endMS > u.pendMS {
		u.add(equity())
		u.pendMS = endMS
	}
}

// Summary closes the run with the final equity (without changing the recorder) and returns the metrics.
func (u *IntrabarEquity) Summary(final float64, elapsedYears float64) (IntrabarSummary, bool) {
	if !u.started {
		return IntrabarSummary{}, false
	}
	c := *u
	c.add(final)
	res := IntrabarSummary{MaxDDPct: c.maxDD, TF: c.tf, Samples: c.acc.Count()}
	res.Ulcer, res.UPI, res.Floored, _ = c.acc.PerformanceFloored(elapsedYears, 0, UlcerFloorPct)
	return res, true
}
