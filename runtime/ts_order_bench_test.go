package runtime

import (
	"github.com/banbox/banbot/strat/engine"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// BenchmarkTSOrderMgrReplay is the order-manager hot path of a mixed replay: per iteration one entry with
// stop-loss/take-profit, five observed bars and a strategy exit, all through the bound IOrderMgr.
func BenchmarkTSOrderMgrReplay(b *testing.B) {
	t := &testing.T{}
	f := newSharedTriggerFixture(t)
	bar := int64(1)
	prices := []float64{100, 101, 99, 102, 100}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := engine.Of(f.job).SubmitEnter(&strat.EnterReq{Tag: "bench", Amount: 1}); err != nil {
			b.Fatal(err)
		}
		if _, _, err := f.manager.ProcessOrders(f.job); err != nil {
			b.Fatal(err)
		}
		for _, p := range prices {
			bar++
			f.observeBench(b, p, bar)
		}
		if err := engine.Of(f.job).SubmitExit(&strat.ExitReq{Tag: "bench-exit"}); err != nil {
			b.Fatal(err)
		}
		if _, _, err := f.manager.ProcessOrders(f.job); err != nil {
			b.Fatal(err)
		}
	}
}

func (f *sharedTriggerFixture) observeBench(b *testing.B, price float64, bar int64) {
	f.price = dnum.NewFromFloat(price)
	f.bar = bar
	now := 100 + bar
	f.rt.Clock.SetTimeMS(now)
	f.rt.Market.Prices.SetBarPriceAt(now, f.job.Ins, price)
	if err := f.manager.UpdateByDataSeries(nil, &orm.DataSeries{Source: "kline", Sid: 1, TimeFrame: "1m", TimeMS: now - 1, EndMS: now, Closed: true, Values: map[string]any{"close": price}}); err != nil {
		b.Fatal(err)
	}
}
