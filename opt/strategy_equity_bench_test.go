package opt

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// BenchmarkLogStateHourly is the per-step cost of logState on an hourly run with ten open orders: the strategy
// equity adds one due() check per step and one snapshot per UTC day.
func BenchmarkLogStateHourly(b *testing.B) {
	g := newStrategyEquityRig(b)
	openMap, lock := g.deps.Orders.GetOpenODs(g.deps.account())
	lock.Lock()
	for i := int64(1); i <= 10; i++ {
		od := g.order(i, 1+i%2, []string{"trend", "revert"}[i%2], 0, 1<<20, float64(i))
		openMap[od.ID] = od
	}
	lock.Unlock()
	_ = ormo.InOutStatusFullEnter
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		now := g.start + int64(i+1)*3600000
		g.r.TimeNum++
		g.r.logState(g.start, now, 10)
	}
}
