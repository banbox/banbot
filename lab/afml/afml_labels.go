package afml

import (
	"errors"
	"math"

	"github.com/banbox/banbot/pkg/stats"
)

// CUSUMEvents implements AFML snippet 2.4 on levels (use log prices for log returns).
// A strict crossing resets only the triggered accumulator, as in the source.
func CUSUMEvents(values []float64, threshold float64) ([]int, error) {
	if !stats.IsFinite(threshold) || threshold <= 0 {
		return nil, errors.New("afml: CUSUM threshold must be positive")
	}
	var out []int
	pos, neg := 0., 0.
	for i, x := range values {
		if !stats.IsFinite(x) {
			return nil, errors.New("afml: CUSUM needs finite levels")
		}
		if i == 0 {
			continue
		}
		delta := x - values[i-1]
		if !stats.IsFinite(delta) {
			return nil, errors.New("afml: CUSUM difference overflow")
		}
		pos, neg = math.Max(0, pos+delta), math.Min(0, neg+delta)
		if neg < -threshold {
			neg = 0
			out = append(out, i)
		} else if pos > threshold {
			pos = 0
			out = append(out, i)
		}
	}
	return out, nil
}

type BarrierLabel struct {
	End                int
	Return, SideReturn float64
	Label              int
	Barrier            string
	Resolved           bool
}

// TripleBarrierLabel implements snippets 3.2/3.7 on close observations, not OHLC.
// vertical=-1 disables expiry; disabled horizontal factors are zero. An event
// with no observed touch remains unresolved rather than inventing an expiry.
// Threshold and side must have been available at Start; fitting uses End only
// after maturity. Meta labels are 1 for a positive side-adjusted return, else 0.
func TripleBarrierLabel(close []float64, start, vertical int, target, profitFactor, stopFactor float64, side int, meta bool) (BarrierLabel, error) {
	if start < 0 || start >= len(close) || vertical < -1 || (vertical >= 0 && (vertical < start || vertical >= len(close))) || (side != 1 && side != -1) || !stats.IsFinite(target) || target <= 0 || !stats.IsFinite(profitFactor) || profitFactor < 0 || !stats.IsFinite(stopFactor) || stopFactor < 0 {
		return BarrierLabel{}, errors.New("afml: invalid triple barrier specification")
	}
	if !meta && profitFactor != stopFactor {
		return BarrierLabel{}, errors.New("afml: learning side requires symmetric horizontal barriers")
	}
	last := len(close) - 1
	if vertical >= 0 {
		last = vertical
	}
	if !stats.IsFinite(target*profitFactor) || !stats.IsFinite(target*stopFactor) {
		return BarrierLabel{}, errors.New("afml: barrier threshold overflow")
	}
	result := BarrierLabel{End: -1}
	for i := start; i <= last; i++ {
		if !stats.IsFinite(close[i]) || close[i] <= 0 {
			return BarrierLabel{}, errors.New("afml: barrier path needs positive finite close prices")
		}
		r := close[i]/close[start] - 1
		sr := r * float64(side)
		if !stats.IsFinite(r) {
			return BarrierLabel{}, errors.New("afml: barrier return overflow")
		}
		barrier := ""
		if stopFactor > 0 && sr < -target*stopFactor {
			barrier = "stop"
		} else if profitFactor > 0 && sr > target*profitFactor {
			barrier = "profit"
		} else if i == vertical {
			barrier = "vertical"
		}
		if barrier == "" {
			continue
		}
		label := 0
		if meta {
			if sr > 0 {
				label = 1
			}
		} else if r > 0 {
			label = 1
		} else if r < 0 {
			label = -1
		}
		return BarrierLabel{End: i, Return: r, SideReturn: sr, Label: label, Barrier: barrier, Resolved: true}, nil
	}
	return result, nil
}

// FractionalDiffWeights returns newest-to-oldest coefficients with w[0]=1 and
// w[k]=-w[k-1]*(d-k+1)/k. It stops BEFORE a coefficient below threshold (5.3).
// maxWeights is a resource bound; a truncated nonconverged kernel is an error.
func FractionalDiffWeights(d, threshold float64, maxWeights int) ([]float64, error) {
	if !stats.IsFinite(d) || d < 0 || !stats.IsFinite(threshold) || threshold <= 0 || threshold >= 1 || maxWeights < 1 {
		return nil, errors.New("afml: invalid fractional difference parameters")
	}
	w := []float64{1}
	for k := 1; ; k++ {
		next := -w[k-1] * (d - float64(k) + 1) / float64(k)
		if !stats.IsFinite(next) {
			return nil, errors.New("afml: fractional weight overflow")
		}
		if math.Abs(next) < threshold {
			return w, nil
		}
		if len(w) == maxWeights {
			return nil, errors.New("afml: fractional kernel exceeds maxWeights")
		}
		w = append(w, next)
	}
}

// FractionalDifference applies a fixed-width kernel causally. NaN is missing;
// past NaNs are forward-filled as in 5.3, but a missing current bar stays NaN.
// Initial results without a complete history remain NaN. Inf is rejected.
func FractionalDifference(values, weights []float64) ([]float64, error) {
	if len(weights) == 0 || weights[0] != 1 {
		return nil, errors.New("afml: invalid fractional kernel")
	}
	for _, w := range weights {
		if !stats.IsFinite(w) {
			return nil, errors.New("afml: nonfinite fractional kernel")
		}
	}
	out := make([]float64, len(values))
	filled := make([]float64, len(values))
	last := math.NaN()
	for i, x := range values {
		out[i] = math.NaN()
		if math.IsInf(x, 0) {
			return nil, errors.New("afml: infinite fractional input")
		}
		if !math.IsNaN(x) {
			last = x
		}
		filled[i] = last
		if i < len(weights)-1 || math.IsNaN(x) || math.IsNaN(filled[i-len(weights)+1]) {
			continue
		}
		sum := 0.
		for k, w := range weights {
			sum += w * filled[i-k]
		}
		if !stats.IsFinite(sum) {
			return nil, errors.New("afml: fractional result overflow")
		}
		out[i] = sum
	}
	return out, nil
}
