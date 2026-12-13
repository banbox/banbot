package fcore

import (
	"math/rand"
	"testing"
)

// BenchmarkBatchOperators measures Plan.Batch over 50 assets x 600 grid times for a mixed window/indicator plan.
// "vectorized" uses the registered tav Batch kernels; "replay" strips them so every node replays its Step kernel.
func BenchmarkBatchOperators(b *testing.B) {
	closeF, high, low := Field("prices", "close", "1h"), Field("prices", "high", "1h"), Field("prices", "low", "1h")
	macd, _, _ := MACD(closeF, 12, 26, 9)
	plan, err := Compile(map[string]*Node{
		"sma": SMA(closeF, 20), "ema": EMA(closeF, 20), "rsi": RSI(closeF, 14), "atr": ATR(high, low, closeF, 14),
		"std": StdDev(closeF, 20, 1), "ret": Return(closeF, 5), "macd": macd,
	})
	if err != nil {
		b.Fatal(err)
	}
	const assets, length = 50, 600
	rng := rand.New(rand.NewSource(11))
	series := make([][]map[string]any, assets)
	for a := range series {
		series[a] = randomOHLCV(rng, length, 0.02)
	}
	snaps := make([]*Snapshot, length)
	for i := range snaps {
		values := make(map[int32]map[string]any, assets)
		for a := 0; a < assets; a++ {
			values[int32(a+1)] = series[a][i]
		}
		snaps[i] = testSnapshot(b, int64(i+1)*1000, values)
	}
	replayPlan := *plan
	replayPlan.nodes = append([]compiledNode(nil), plan.nodes...)
	for i := range replayPlan.nodes {
		replayPlan.nodes[i].batch = nil
	}
	for _, c := range []struct {
		name string
		plan *Plan
	}{{"vectorized", plan}, {"replay", &replayPlan}} {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := c.plan.Batch(snaps, length); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
