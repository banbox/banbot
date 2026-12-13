package orm

import (
	"testing"
)

func BenchmarkDataSeriesBytes(b *testing.B) {
	row := &DataSeries{Source: SeriesSourceKline, TimeFrame: "1m", Values: map[string]any{
		"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0, "quote": 15.0,
		"trades": int64(8), "extra": nil, "note": "buy",
	}}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := DataSeriesBytes(row); err != nil {
			b.Fatal(err)
		}
	}
}
