package orm

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type fakeRawRows struct {
	pgx.Rows
	fds []pgconn.FieldDescription
	raw [][]byte
}

func (f *fakeRawRows) FieldDescriptions() []pgconn.FieldDescription { return f.fds }
func (f *fakeRawRows) RawValues() [][]byte                          { return f.raw }

func be(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}

func TestRawDecoderMatchesGenericTypes(t *testing.T) {
	fds := []pgconn.FieldDescription{
		{DataTypeOID: pgtype.Int8OID, Format: pgtype.BinaryFormatCode},
		{DataTypeOID: pgtype.Float8OID, Format: pgtype.BinaryFormatCode},
		{DataTypeOID: pgtype.Float8OID, Format: pgtype.BinaryFormatCode},
		{DataTypeOID: pgtype.Int8OID, Format: pgtype.BinaryFormatCode},
	}
	rows := &fakeRawRows{fds: fds}
	dec := newRawDecoder(rows, 3)
	if dec == nil {
		t.Fatal("expected decoder")
	}
	values := make([]any, 3)
	var seen []any
	for n := 0; n < 3*decodeChunk; n++ {
		rows.raw = [][]byte{be(uint64(1700000000000 + n)), be(math.Float64bits(float64(n) + 0.25)), nil, be(uint64(n))}
		ts, ok := dec.decode(rows, values)
		if !ok || ts != int64(1700000000000+n) {
			t.Fatalf("row %d ts=%d ok=%v", n, ts, ok)
		}
		if f, isF := values[0].(float64); !isF || f != float64(n)+0.25 {
			t.Fatalf("row %d float %v", n, values[0])
		}
		if values[1] != nil {
			t.Fatalf("row %d NULL decoded as %v", n, values[1])
		}
		if i, isI := values[2].(int64); !isI || i != int64(n) {
			t.Fatalf("row %d int %v", n, values[2])
		}
		seen = append(seen, values[0], values[2])
	}
	// Values handed out earlier stay intact after later rows are decoded.
	for n := 0; n < 3*decodeChunk; n++ {
		if seen[2*n].(float64) != float64(n)+0.25 || seen[2*n+1].(int64) != int64(n) {
			t.Fatalf("boxed value %d was overwritten", n)
		}
	}
	if _, ok := dec.decode(&fakeRawRows{raw: [][]byte{be(1), be(1), be(1)}}, values); ok {
		t.Fatal("shape mismatch must not decode")
	}
}

func TestRawDecoderRejectsOtherTypes(t *testing.T) {
	text := []pgconn.FieldDescription{
		{DataTypeOID: pgtype.Int8OID, Format: pgtype.BinaryFormatCode},
		{DataTypeOID: pgtype.Float8OID, Format: pgtype.TextFormatCode},
	}
	if newRawDecoder(&fakeRawRows{fds: text}, 1) != nil {
		t.Fatal("text format must fall back")
	}
	numeric := []pgconn.FieldDescription{
		{DataTypeOID: pgtype.Int8OID, Format: pgtype.BinaryFormatCode},
		{DataTypeOID: pgtype.NumericOID, Format: pgtype.BinaryFormatCode},
	}
	if newRawDecoder(&fakeRawRows{fds: numeric}, 1) != nil {
		t.Fatal("numeric must fall back")
	}
}
