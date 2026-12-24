package stats

import (
	"math"
	"math/rand/v2"
	"slices"
)

// AnnualSharpe is the annualised Sharpe ratio of periodic returns with a zero risk-free rate: mean divided by the
// population standard deviation (the convention of SharpeRatioBy), times sqrt(periodsPerYear). 0 when the returns
// have no variance or there are fewer than two of them.
func AnnualSharpe(returns []float64, periodsPerYear float64) float64 {
	n := float64(len(returns))
	if n < 2 {
		return 0
	}
	mean := 0.0
	for _, r := range returns {
		mean += r
	}
	mean /= n
	ss := 0.0
	for _, r := range returns {
		ss += (r - mean) * (r - mean)
	}
	std := math.Sqrt(ss / n)
	// a constant series leaves only rounding noise in std
	if !(std > 1e-12*math.Abs(mean)) {
		return 0
	}
	return mean / std * math.Sqrt(periodsPerYear)
}

// BootstrapBlockLen is the block length of the block bootstrap of n observations: the cube root of n, rounded,
// at least 1.
func BootstrapBlockLen(n int) int {
	return max(1, int(math.Round(math.Cbrt(float64(n)))))
}

// BlockBootstrapSharpe returns the percentile interval of AnnualSharpe under a circular block bootstrap: each of
// resamples series has len(returns) observations made of blocks of blockLen consecutive returns starting at a
// uniformly drawn position and wrapping around the end. level is the two-sided coverage (0.9 gives the 5th and 95th
// percentiles, linearly interpolated). The same arguments always give the same bounds. ok is false for fewer than
// two returns, a non-positive blockLen or resamples, or a level outside (0, 1).
func BlockBootstrapSharpe(returns []float64, periodsPerYear float64, blockLen, resamples int, seed uint64,
	level float64) (lower, upper float64, ok bool) {
	n := len(returns)
	if n < 2 || blockLen < 1 || resamples < 1 || !(level > 0 && level < 1) {
		return 0, 0, false
	}
	rng := rand.New(rand.NewPCG(seed, uint64(n)))
	sample := make([]float64, n)
	values := make([]float64, resamples)
	for i := range values {
		for pos := 0; pos < n; {
			start := rng.IntN(n)
			for j := 0; j < blockLen && pos < n; j++ {
				sample[pos] = returns[(start+j)%n]
				pos++
			}
		}
		values[i] = AnnualSharpe(sample, periodsPerYear)
	}
	slices.Sort(values)
	quantile := func(q float64) float64 {
		at := q * float64(resamples-1)
		low := int(math.Floor(at))
		high := min(low+1, resamples-1)
		return values[low] + (values[high]-values[low])*(at-float64(low))
	}
	tail := (1 - level) / 2
	return quantile(tail), quantile(1 - tail), true
}
