package orm

import "testing"

func benchResampleRows(n int) (*Instrument, []*DataSeries) {
	exs := &Instrument{ID: 42, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	rows := make([]*DataSeries, 0, n)
	base := int64(1700000000000) / 60000 * 60000
	for i := 0; i < n; i++ {
		p := 100 + float64(i%97)
		rows = append(rows, &DataSeries{Sid: 42, Source: SeriesSourceKline, TimeFrame: "1m", TimeMS: base + int64(i)*60000,
			EndMS: base + int64(i+1)*60000, Closed: true,
			Values: map[string]any{"open": p, "high": p + 2, "low": p - 2, "close": p + 1, "volume": 10.0, "quote": 1000.0, "buy_volume": 5.0, "trade_num": int64(7)}})
	}
	return exs, rows
}

func BenchmarkResample1mTo1h(b *testing.B) {
	exs, rows := benchResampleRows(100000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, _, err := ResampleDataSeries(exs, "1h", rows, nil, 3600000, 0, 60000, nil, false)
		if err != nil || len(out) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkResample1mTo5m(b *testing.B) {
	exs, rows := benchResampleRows(100000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, _, err := ResampleDataSeries(exs, "5m", rows, nil, 300000, 0, 60000, nil, false)
		if err != nil || len(out) == 0 {
			b.Fatal(err)
		}
	}
}
