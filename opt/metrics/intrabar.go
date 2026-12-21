package metrics

import "github.com/banbox/banbot/pkg/stats"

// UlcerFloorPct is the smallest Ulcer index (percentage points) the intrabar UPI divides by.
const UlcerFloorPct = 0.5

// IntrabarEquity accumulates the mark-to-market equity at the end of every bar of the finest bar timeframe the
// backtest runs on (main, refine, decision and info subscriptions), streaming: the Ulcer and drawdown state is O(1)
// and the curve kept for the Steady score is bounded (steadyCurveCap points, thinned evenly as the run grows).
// Equity at a bar end is what the account was worth at the prices observed by then (open profit included), so
// nothing looks ahead.
type IntrabarEquity struct {
	acc     stats.UlcerAccumulator
	started bool
	pendMS  int64 // the bar end whose equity has not been taken yet
	tfMS    int64
	tf      string
	peak    float64
	maxDD   float64 // percent
	// curve is every stride-th observation, the first included; skip counts the observations since the last kept one
	curve        []float64
	stride, skip int
}

// steadyCurveCap bounds the curve kept for the Steady score; it stays well above stats.SteadySamples.
const steadyCurveCap = 4096

// IntrabarSummary is the result of IntrabarEquity.Summary.
type IntrabarSummary struct {
	Ulcer, UPI *float64
	// Steady is stats.CalcSteadyScoreWith on the kept curve with the bar-level maximum drawdown; nil when the run
	// has too few bars.
	Steady   *float64
	MaxDDPct float64
	TF       string
	Floored  bool
	Samples  int
}

func (u *IntrabarEquity) add(eq float64) {
	eq = max(eq, 0)
	u.acc.Add(eq)
	if eq > u.peak {
		u.peak = eq
	} else if u.peak > 0 {
		u.maxDD = max(u.maxDD, (u.peak-eq)*100/u.peak)
	}
	u.keep(eq)
}

// keep stores every stride-th observation and halves the stored curve when it is full.
func (u *IntrabarEquity) keep(eq float64) {
	if u.stride == 0 {
		u.stride = 1
	}
	if u.skip++; u.skip < u.stride && len(u.curve) > 0 {
		return
	}
	u.skip = 0
	u.curve = append(u.curve, eq)
	if len(u.curve) >= steadyCurveCap {
		half := u.curve[:0]
		for i := 0; i < len(u.curve); i += 2 {
			half = append(half, u.curve[i])
		}
		// the cap is even, so the newest observation was dropped: it is one old stride behind the next kept one
		u.curve, u.skip, u.stride = half, u.stride, u.stride*2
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
	c.curve = append(make([]float64, 0, len(u.curve)+1), u.curve...) // the copy must not thin the recorder's curve
	c.add(final)
	if c.skip > 0 { // the final equity always closes the curve
		c.curve = append(c.curve, max(final, 0))
	}
	res := IntrabarSummary{MaxDDPct: c.maxDD, TF: c.tf, Samples: c.acc.Count()}
	res.Ulcer, res.UPI, res.Floored, _ = c.acc.PerformanceFloored(elapsedYears, 0, UlcerFloorPct)
	if score, ok := stats.CalcSteadyScoreWith(c.curve, c.maxDD/100); ok {
		res.Steady = &score
	}
	return res, true
}
