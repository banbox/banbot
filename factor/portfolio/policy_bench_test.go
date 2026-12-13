package fportfolio

import (
	"encoding/json"
	"testing"
)

// BenchmarkLifecyclePropose runs one rebalance round from a fresh checkpoint with an ideal target,
// stop evaluation and the full constraint chain.
func BenchmarkLifecyclePropose(b *testing.B) {
	t := &testing.T{}
	config := baseLifecycle()
	config.Allocation = AllocationConfig{AssetCap: .9, TurnoverLimit: .5}
	p, err := NewLifecyclePolicy(config)
	if err != nil {
		b.Fatal(err)
	}
	c := policyFixture(t, 1000, 1, map[int32]float64{1: 1})
	var state json.RawMessage
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.Propose(c, state); err != nil {
			b.Fatal(err)
		}
	}
}
