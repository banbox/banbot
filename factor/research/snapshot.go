package research

import (
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
)

// QuantileBucket is the zero-based quantile of the i-th of n ascending values: the rule of the evaluation's
// quantile returns and layers.
func QuantileBucket(i, n, quantiles int) int { return layerBucket(i, n, quantiles) }

// OrderedValid returns the instruments with a valid, finite value in ascending value order, ties by ascending
// instrument id: the order the evaluation buckets into quantiles.
func OrderedValid(values map[int32]fcore.Numeric) []int32 {
	out := make([]int32, 0, len(values))
	for sid, n := range values {
		if valid(n) {
			out = append(out, sid)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := values[out[i]].Value, values[out[j]].Value
		if a != b {
			return a < b
		}
		return out[i] < out[j]
	})
	return out
}
