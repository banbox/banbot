package advice

import (
	"math"
	"slices"
)

// DescribePrices adds returns, volatility and the place in the range, and returns the return over all closes.
func DescribePrices(row map[string]any, closes, highs, lows []float64) float64 {
	last := closes[len(closes)-1]
	since := func(bars int) float64 { return last/closes[len(closes)-1-bars] - 1 }
	returns := map[string]any{}
	for name, bars := range map[string]int{"1": 1, "5": 5, "20": 20} {
		if bars < len(closes) {
			returns[name] = Round6(since(bars))
		}
	}
	all := since(len(closes) - 1)
	returns["all"] = Round6(all)
	row["return_over_bars"] = returns
	steps := make([]float64, 0, len(closes)-1)
	for i := 1; i < len(closes); i++ {
		steps = append(steps, math.Log(closes[i]/closes[i-1]))
	}
	_, vol := MeanStd(steps)
	_, recent := MeanStd(steps[max(0, len(steps)-10):])
	row["volatility_per_bar"] = map[string]any{"all": Round6(vol), "last_10": Round6(recent)}
	if len(highs) == len(closes) && len(lows) == len(closes) {
		if high, low := slices.Max(highs), slices.Min(lows); high > low {
			row["range_position"] = Round6((last - low) / (high - low))
			row["below_high"] = Round6(last/high - 1)
		}
	}
	return all
}

// MeanStd is the mean and the population standard deviation, 0 of no values.
func MeanStd(values []float64) (mean, std float64) {
	if len(values) == 0 {
		return 0, 0
	}
	for _, v := range values {
		mean += v / float64(len(values))
	}
	for _, v := range values {
		std += (v - mean) * (v - mean) / float64(len(values))
	}
	return mean, math.Sqrt(std)
}

// Round6 rounds to six decimals; a value that is not finite is 0.
func Round6(v float64) float64 {
	if r := math.Round(v*1e6) / 1e6; r != 0 && !math.IsNaN(r) && !math.IsInf(r, 0) {
		return r
	}
	return 0
}
