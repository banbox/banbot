package series

import (
	"context"
	"math"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

func benchMapToSeries(b *testing.B, limit int64) {
	rows, fields := ormtest.BenchKlineWire(1024)
	ctx := context.Background()
	if limit > 0 {
		ctx = orm.WithSeriesReadByteLimit(ctx, limit)
	}
	exs := &orm.Instrument{ID: 7}
	b.ReportAllocs()
	for b.Loop() {
		rows.Reset()
		out, err := MapToSeriesFieldsWithContext(ctx, exs, "1m", fields, rows, nil)
		if err != nil || len(out) != 1024 {
			b.Fatal(err, len(out))
		}
	}
}

// BenchmarkMapToSeriesDecode measures the wire decode + row map building.
func BenchmarkMapToSeriesDecode(b *testing.B) { benchMapToSeries(b, 0) }

// BenchmarkMapToSeriesBudgeted adds the per-row byte accounting.
func BenchmarkMapToSeriesBudgeted(b *testing.B) { benchMapToSeries(b, math.MaxInt64) }
