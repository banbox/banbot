package sim

import (
	"strconv"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// BenchmarkMatchKernelBars is the cost of the pure OHLC match kernel (OHLCProfile.MatchPending) that the
// backtest matcher calls once per working order and bar: no state, no I/O, floats only.
func BenchmarkMatchKernelBars(b *testing.B) {
	const startMS = int64(1_700_000_040_000)
	bars := make([]*orm.SeriesOHLCV, 1024)
	for i := range bars {
		p := 100 + float64(i%7)
		bars[i] = &orm.SeriesOHLCV{Time: startMS + int64(i)*60_000, EndMS: startMS + int64(i+1)*60_000, Open: p, High: p + 3, Low: p - 3, Close: p + 1}
	}
	cases := []struct {
		name  string
		order func(i int) OHLCOrder
	}{
		{"limit_rest", func(i int) OHLCOrder {
			return OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 50, CreateAt: startMS - 60_000}
		}},
		{"limit_fill", func(i int) OHLCOrder {
			return OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 100 + float64(i%7), CreateAt: startMS + int64(i)*60_000 - 60_000}
		}},
		{"market", func(i int) OHLCOrder {
			return OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, CreateAt: startMS + int64(i)*60_000 - 60_000}
		}},
		{"stop_limit", func(i int) OHLCOrder {
			return OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 110, Stop: 101 + float64(i%7), CreateAt: startMS + int64(i)*60_000 - 60_000}
		}},
	}
	for _, legacy := range []bool{false, true} {
		profile := OHLCProfile{LegacyIntrabar: legacy}
		for _, c := range cases {
			b.Run(c.name+"/legacy="+strconv.FormatBool(legacy), func(b *testing.B) {
				orders := make([]OHLCOrder, len(bars))
				for i := range orders {
					orders[i] = c.order(i)
				}
				var sink float64
				b.ReportAllocs()
				for i := 0; b.Loop(); i++ {
					fill, _ := profile.MatchPending(bars[i&1023], orders[i&1023], 60, 15)
					sink += fill.Price
				}
				if sink == 0 {
					b.Fatal("kernel not evaluated")
				}
			})
		}
	}
}
