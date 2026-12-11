package runtime

import (
	"strconv"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func BenchmarkLiveHubPaperRoundTrip(b *testing.B) {
	f := newEmbeddedHubFixture(b, nil)
	symbol := &orm.Instrument{ID: 1, Symbol: "BTC"}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		id := strconv.Itoa(i)
		order, err := f.manager.EnterOrder(symbol, "ws", &strat.EnterReq{CommandID: "open-" + id, Tag: "bench", Amount: 1})
		if err != nil || order == nil || order.Enter.Filled == 0 {
			b.Fatal("paper entry failed", order, err)
		}
		order, err = f.manager.ExitOrder(order, &strat.ExitReq{CommandID: "close-" + id, Tag: "bench"})
		if err != nil || order == nil || order.Status != ormo.InOutStatusFullExit {
			b.Fatal("paper exit failed", order, err)
		}
	}
}
