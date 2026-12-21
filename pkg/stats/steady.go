package stats

import "math"

const (
	// SteadySamples is the number of equal steps the equity curve is sampled to before the trend terms are measured.
	SteadySamples = 100
	// SteadyBlocks is the number of equal consecutive periods whose returns form the consistency term.
	SteadyBlocks = 12
	steadyCap    = 1e6
)

// SteadyParts are the terms of the Steady score.
type SteadyParts struct {
	// R is the Pearson correlation of the log of the sampled curve with time, in [-1, 1].
	R float64
	// Consistency is mean / standard deviation (n-1) of the log returns of the SteadyBlocks periods.
	Consistency float64
	// MaxDrawdown is the largest peak-to-trough loss as a fraction, in [0, 1].
	MaxDrawdown float64
	// LogReturn is ln(last / first).
	LogReturn float64
}

// Score combines the terms: R^2 * C/(1+C) * (1-MaxDrawdown)^2, in [0, 1), for a curve that ends above its start.
// A curve that ends at or below its start scores its (negative) log return, so losing curves stay ordered.
func (p SteadyParts) Score() float64 {
	if p.LogReturn <= 0 || p.Consistency <= 0 {
		return min(p.LogReturn, 0)
	}
	if p.R <= 0 {
		return 0
	}
	keep := 1 - p.MaxDrawdown
	return p.R * p.R * p.Consistency / (1 + p.Consistency) * keep * keep
}

// CalcSteadyScore scores how steadily an equity curve rises: close to a straight line on a log scale, every
// period contributing, no deep drawdown. Higher is better; the size of the return is not part of the score.
// equity holds the account value at equally spaced times, the first being the starting capital. ok is false when
// the curve has fewer than SteadyBlocks+1 points, a non-positive start or a non-finite value.
func CalcSteadyScore(equity []float64) (score float64, ok bool) {
	parts, ok := CalcSteadyParts(equity, -1)
	if !ok {
		return 0, false
	}
	return parts.Score(), true
}

// CalcSteadyScoreWith is CalcSteadyScore with the maximum drawdown (a fraction in [0, 1]) measured elsewhere, on a
// finer curve than equity: a short deep loss must not be lost by sampling.
func CalcSteadyScoreWith(equity []float64, maxDrawdown float64) (score float64, ok bool) {
	if maxDrawdown < 0 || math.IsNaN(maxDrawdown) {
		return 0, false
	}
	parts, ok := CalcSteadyParts(equity, min(maxDrawdown, 1))
	if !ok {
		return 0, false
	}
	return parts.Score(), true
}

// CalcSteadyParts returns the terms of the Steady score. A negative maxDrawdown is measured on equity; otherwise
// the larger of the given value and the one measured on equity is used.
func CalcSteadyParts(equity []float64, maxDrawdown float64) (SteadyParts, bool) {
	var p SteadyParts
	if len(equity) < SteadyBlocks+1 || !(equity[0] > 0) || math.IsInf(equity[0], 0) {
		return p, false
	}
	// a value at or below zero counts as a near-total loss instead of making the logarithm undefined
	floor := max(equity[0]*1e-6, 1e-9)
	peak, mdd := 0.0, 0.0
	for _, v := range equity {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return p, false
		}
		v = max(v, floor)
		peak = max(peak, v)
		mdd = max(mdd, 1-v/peak)
	}
	p.MaxDrawdown = max(mdd, maxDrawdown)
	logs := steadySample(equity, floor)
	m := len(logs)
	p.LogReturn = logs[m-1]
	// correlation of the log curve with time
	meanX, meanY := float64(m-1)/2, 0.0
	for _, v := range logs {
		meanY += v
	}
	meanY /= float64(m)
	var sxx, syy, sxy float64
	for i, v := range logs {
		dx, dy := float64(i)-meanX, v-meanY
		sxx += dx * dx
		syy += dy * dy
		sxy += dx * dy
	}
	if math.Sqrt(syy/float64(m)) > 1e-15 {
		p.R = max(-1, min(1, sxy/math.Sqrt(sxx*syy)))
	}
	// mean / deviation of the block returns
	var rets [SteadyBlocks]float64
	prev, sum := 0, 0.0
	for i := range rets {
		next := int(math.RoundToEven(float64(i+1) * float64(m-1) / SteadyBlocks))
		rets[i] = logs[next] - logs[prev]
		sum += rets[i]
		prev = next
	}
	mean := sum / SteadyBlocks
	dev := 0.0
	for _, v := range rets {
		dev += (v - mean) * (v - mean)
	}
	dev = math.Sqrt(dev / (SteadyBlocks - 1))
	switch {
	case dev > math.Abs(mean)/steadyCap:
		p.Consistency = mean / dev
	case mean != 0:
		p.Consistency = math.Copysign(steadyCap, mean)
	}
	return p, true
}

// steadySample returns ln(v / first) on SteadySamples+1 points equally spaced over the curve (linear
// interpolation); a curve that is not longer than that is used as it is.
func steadySample(equity []float64, floor float64) []float64 {
	first := max(equity[0], floor)
	n := len(equity)
	if n <= SteadySamples+1 {
		logs := make([]float64, n)
		for i, v := range equity {
			logs[i] = math.Log(max(v, floor) / first)
		}
		return logs
	}
	logs := make([]float64, SteadySamples+1)
	for i := range logs {
		pos := float64(i) * float64(n-1) / SteadySamples
		lo := min(int(pos), n-2)
		frac := pos - float64(lo)
		v := max(equity[lo], floor)*(1-frac) + max(equity[lo+1], floor)*frac
		logs[i] = math.Log(v / first)
	}
	return logs
}
