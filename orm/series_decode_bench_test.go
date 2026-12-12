package orm

import (
	"context"
	"math"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// benchWireRows replays pre-encoded wire rows; no database is needed.
type benchWireRows struct {
	pgx.Rows
	fds  []pgconn.FieldDescription
	rows [][][]byte
	idx  int
}

func (r *benchWireRows) Close()                                       {}
func (r *benchWireRows) Err() error                                   { return nil }
func (r *benchWireRows) FieldDescriptions() []pgconn.FieldDescription { return r.fds }
func (r *benchWireRows) RawValues() [][]byte                          { return r.rows[r.idx] }
func (r *benchWireRows) Next() bool                                   { r.idx++; return r.idx < len(r.rows) }
func (r *benchWireRows) reset()                                       { r.idx = -1 }

// benchKlineWire builds n rows: time, 6 float8 OHLCV columns, one int8 and one
// nullable float8, mirroring a K-line page plus an extension column.
func benchKlineWire(n int) (*benchWireRows, []string) {
	fields := []string{"open", "high", "low", "close", "volume", "quote", "trades", "extra"}
	fds := []pgconn.FieldDescription{{DataTypeOID: pgtype.Int8OID, Format: pgtype.BinaryFormatCode}}
	for i := range fields {
		oid := uint32(pgtype.Float8OID)
		if fields[i] == "trades" {
			oid = pgtype.Int8OID
		}
		fds = append(fds, pgconn.FieldDescription{DataTypeOID: oid, Format: pgtype.BinaryFormatCode})
	}
	rows := make([][][]byte, n)
	for i := range rows {
		row := make([][]byte, len(fields)+1)
		row[0] = be(uint64(1_700_000_000_000 + i*60_000))
		for j := range fields {
			switch {
			case fields[j] == "trades":
				row[j+1] = be(uint64(i))
			case fields[j] == "extra" && i%3 == 0:
				row[j+1] = nil
			default:
				row[j+1] = be(math.Float64bits(float64(i) + float64(j)/8))
			}
		}
		rows[i] = row
	}
	return &benchWireRows{fds: fds, rows: rows}, fields
}

func benchMapToSeries(b *testing.B, limit int64) {
	rows, fields := benchKlineWire(1024)
	ctx := context.Background()
	if limit > 0 {
		ctx = WithSeriesReadByteLimit(ctx, limit)
	}
	exs := &Instrument{ID: 7}
	b.ReportAllocs()
	for b.Loop() {
		rows.reset()
		out, err := mapToSeriesFieldsWithContext(ctx, exs, "1m", fields, rows, nil)
		if err != nil || len(out) != 1024 {
			b.Fatal(err, len(out))
		}
	}
}

// BenchmarkMapToSeriesDecode measures the wire decode + row map building.
func BenchmarkMapToSeriesDecode(b *testing.B) { benchMapToSeries(b, 0) }

// BenchmarkMapToSeriesBudgeted adds the per-row byte accounting.
func BenchmarkMapToSeriesBudgeted(b *testing.B) { benchMapToSeries(b, math.MaxInt64) }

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
