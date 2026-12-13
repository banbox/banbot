package ormtest

import (
	"encoding/binary"
	"math"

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

func (r *benchWireRows) Close() {}

func (r *benchWireRows) Err() error { return nil }

func (r *benchWireRows) FieldDescriptions() []pgconn.FieldDescription { return r.fds }

func (r *benchWireRows) RawValues() [][]byte { return r.rows[r.idx] }

func (r *benchWireRows) Next() bool { r.idx++; return r.idx < len(r.rows) }

func (r *benchWireRows) Reset() { r.idx = -1 }

// benchKlineWire builds n rows: time, 6 float8 OHLCV columns, one int8 and one
// nullable float8, mirroring a K-line page plus an extension column.
func BenchKlineWire(n int) (*benchWireRows, []string) {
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

func be(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}
