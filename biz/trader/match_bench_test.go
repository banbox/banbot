package trader

import (
	"strconv"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

// BenchmarkLocalMatchResting is the backtest matcher's per-bar cost for N working orders of one instrument
// that stay unfilled (the steady state of a backtest): fillPendingOrdersPass over a pre-built bar stream.
// "limit" rests below the bar range; "protected" holds filled positions whose SL/TP never trigger.
func BenchmarkLocalMatchResting(b *testing.B) {
	const startMS = int64(1_700_000_040_000)
	const symbol = "OHLC/USDT:USDT"
	exs := &orm.Instrument{ID: 1, Symbol: symbol, Base: "OHLC", Quote: "USDT", Settle: "USDT"}
	events := make([]*orm.DataSeries, 1024)
	for i := range events {
		p := 100 + float64(i%7)
		events[i] = orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{Time: startMS + int64(i)*60_000, Open: p, High: p + 3, Low: p - 3, Close: p + 1}, nil, true, true)
	}
	for _, kind := range []string{"limit", "protected"} {
		for _, n := range []int{1, 16, 256} {
			b.Run(kind+"/"+strconv.Itoa(n), func(b *testing.B) {
				mgr := setupLocalCleanupTest(b, true, false)
				mgr.Clock.SetTimeMS(startMS + 60_000)
				orders := make([]*ormo.InOutOrder, n)
				for k := range orders {
					id := int64(k + 1)
					if kind == "limit" {
						od := ohlcPendingEntry(id, symbol, startMS-60_000)
						od.Enter.OrderType, od.Enter.Price = banexg.OdTypeLimit, 50
						od.Sid = 1
						od.BindState(mgr.OrderState())
						orders[k] = od
						continue
					}
					od := cleanupPendingExit(id, symbol)
					od.Exit, od.ExitTag, od.Leverage, od.Sid = nil, "", 1, 1
					od.Enter.Symbol = symbol
					mgr.OrderState().SetTask(mgr.Account, &ormo.BotTask{ID: 1})
					od.TaskID = 1
					od.BindState(mgr.OrderState())
					od.SetInfo(ormo.OdInfoStopLoss, &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 50, Tag: "fixed_sl"}})
					od.SetInfo(ormo.OdInfoTakeProfit, &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 500, Tag: "fixed_tp"}})
					orders[k] = od
				}
				seedLedgerOrdersForTest(b, mgr, orders...)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					if _, _, err := mgr.FillPendingOrdersPass(orders, events[i&1023]); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/order-bar")
			})
		}
	}
}
