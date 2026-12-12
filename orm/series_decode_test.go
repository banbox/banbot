package orm

import (
	"encoding/binary"
	"math"
	"reflect"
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

// TestRawDecoderMatchesPgxScanForAllKinds checks every supported column kind
// yields the same dynamic type and value as pgx's own Scan into *any, in the
// wire formats the decoder accepts, and that NULL stays an explicit nil.
func TestRawDecoderMatchesPgxScanForAllKinds(t *testing.T) {
	m := pgtype.NewMap()
	be16 := func(v uint16) []byte { return []byte{byte(v >> 8), byte(v)} }
	be32 := func(v uint32) []byte { return []byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)} }
	type col struct {
		oid    uint32
		format int16
		cells  [][]byte
	}
	cols := []col{
		{pgtype.Float8OID, pgtype.BinaryFormatCode, [][]byte{be(math.Float64bits(1.5)), be(math.Float64bits(math.NaN())), nil, be(math.Float64bits(math.Copysign(0, -1)))}},
		{pgtype.Int8OID, pgtype.BinaryFormatCode, [][]byte{be(uint64(1<<63 - 1)), be(^uint64(0)), nil, be(0)}},
		{pgtype.Float4OID, pgtype.BinaryFormatCode, [][]byte{be32(math.Float32bits(2.25)), be32(math.Float32bits(float32(math.Inf(1)))), nil, be32(0)}},
		{pgtype.Int4OID, pgtype.BinaryFormatCode, [][]byte{be32(7), be32(0xFFFFFFFF), nil, be32(0x7FFFFFFF)}},
		{pgtype.Int2OID, pgtype.BinaryFormatCode, [][]byte{be16(7), be16(0xFFFF), nil, be16(300)}},
		{pgtype.BoolOID, pgtype.BinaryFormatCode, [][]byte{{1}, {0}, nil, {1}}},
		{pgtype.TextOID, pgtype.TextFormatCode, [][]byte{[]byte("buy"), {}, nil, []byte("宽字段")}},
		{pgtype.VarcharOID, pgtype.BinaryFormatCode, [][]byte{[]byte("sell"), {}, nil, []byte("x")}},
	}
	fds := []pgconn.FieldDescription{{DataTypeOID: pgtype.Int8OID, Format: pgtype.BinaryFormatCode}}
	for _, c := range cols {
		fds = append(fds, pgconn.FieldDescription{DataTypeOID: c.oid, Format: c.format})
	}
	rows := &fakeRawRows{fds: fds}
	dec := newRawDecoder(rows, len(cols))
	if dec == nil {
		t.Fatal("expected decoder")
	}
	values := make([]any, len(cols))
	for r := 0; r < 4; r++ {
		rows.raw = [][]byte{be(uint64(r))}
		for _, c := range cols {
			rows.raw = append(rows.raw, c.cells[r])
		}
		if _, ok := dec.decode(rows, values); !ok {
			t.Fatalf("row %d not decoded", r)
		}
		for i, c := range cols {
			var want any
			if err := m.Scan(c.oid, c.format, c.cells[r], &want); err != nil {
				t.Fatal(err)
			}
			got := values[i]
			if reflect.TypeOf(got) != reflect.TypeOf(want) {
				t.Fatalf("row %d col %d: type %T, pgx %T", r, i, got, want)
			}
			if f, ok := want.(float64); ok && math.IsNaN(f) {
				if !math.IsNaN(got.(float64)) {
					t.Fatalf("row %d col %d NaN lost", r, i)
				}
				continue
			}
			if gf, ok := got.(float64); ok && math.Float64bits(gf) != math.Float64bits(want.(float64)) {
				t.Fatalf("row %d col %d: %v vs %v", r, i, got, want)
			} else if !ok && got != want {
				t.Fatalf("row %d col %d: %#v, pgx %#v", r, i, got, want)
			}
		}
	}
	// A wrong fixed width must route the row to the generic Scan path.
	rows.raw = [][]byte{be(1), be(0), be(0), be32(0), be32(0), be16(0), {1}, nil, nil}
	rows.raw[4] = []byte{1, 2, 3} // float4 with 3 bytes
	if _, ok := dec.decode(rows, values); ok {
		t.Fatal("malformed fixed-width cell decoded")
	}
}
