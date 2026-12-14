package chanlab

import (
	"fmt"
	"math"

	"github.com/banbox/banbot/pkg/stats"
)

// MovingVolumeBarPrices rebuilds equal-volume bar terminal prices backwards
// from the latest observed trade volume. Unlike fixed historical buckets, every
// new trade shifts all prior volume boundaries. A boundary uses the actual
// trade price containing that one-based cumulative contract position.
func MovingVolumeBarPrices(prices, volumes []float64, bucketVolume float64, terminals int) ([]float64, error) {
	if len(prices) == 0 || len(prices) != len(volumes) || !stats.IsFinite(bucketVolume) || bucketVolume < 1 || math.Trunc(bucketVolume) != bucketVolume || terminals < 2 || terminals > 100002 {
		return nil, fmt.Errorf("chan: invalid moving volume-bar dimensions")
	}
	cumulative := make([]float64, len(volumes))
	total := 0.0
	for i, volume := range volumes {
		if !stats.IsFinite(prices[i]) || prices[i] <= 0 || !stats.IsFinite(volume) || volume <= 0 || math.Trunc(volume) != volume {
			return nil, fmt.Errorf("chan: positive prices/integer contract volumes required")
		}
		total += volume
		if total > 9007199254740991 || !stats.IsFinite(total) {
			return nil, fmt.Errorf("chan: moving contract-volume precision exceeded")
		}
		cumulative[i] = total
	}
	first := total - float64(terminals-1)*bucketVolume
	if first <= 0 {
		return nil, fmt.Errorf("chan: insufficient moving volume history")
	}
	out := make([]float64, terminals)
	index := 0
	for j := range out {
		boundary := first + float64(j)*bucketVolume
		for cumulative[index] < boundary {
			index++
		}
		out[j] = prices[index]
	}
	return out, nil
}
