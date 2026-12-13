package orm_test

import (
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

func BenchmarkOHLCVThenBar(b *testing.B) {
	exs, rows := ormtest.BenchmarkSeriesRows(256)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		bars := make([]*banexg.Kline, 0, len(rows))
		for _, row := range rows {
			view, err := row.OHLCV(exs)
			if err != nil {
				b.Fatal(err)
			}
			bars = append(bars, view.Bar())
		}
		ormtest.BenchmarkProjectedKlines = bars
	}
}
