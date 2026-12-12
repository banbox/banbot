package orm

import (
	"encoding/binary"
	"math"
	"unsafe"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// Decoding K-line pages straight from the wire.
//
// pgx's generic Scan into *any boxes every float64 / int64 value separately
// (one allocation per cell). For binary-format float8/int8 columns the wire
// bytes are decoded here and the boxed values are carved out of shared
// chunks, so a page costs a few allocations per thousand cells instead of one
// per cell. The produced Values maps hold the same dynamic types (float64,
// int64, nil for NULL) as the generic path.

const decodeChunk = 1024

func efaceType(v any) unsafe.Pointer {
	return (*[2]unsafe.Pointer)(unsafe.Pointer(&v))[0]
}

func eface(typ, data unsafe.Pointer) any {
	var v any
	e := (*[2]unsafe.Pointer)(unsafe.Pointer(&v))
	e[0], e[1] = typ, data
	return v
}

var (
	float64EfaceType = efaceType(float64(0))
	int64EfaceType   = efaceType(int64(0))
	float32EfaceType = efaceType(float32(0))
	int32EfaceType   = efaceType(int32(0))
	int16EfaceType   = efaceType(int16(0))
	stringEfaceType  = efaceType("")
)

// chunkBox hands out boxed values of one type backed by shared chunks.
type chunkBox[T any] struct {
	buf []T
	typ unsafe.Pointer
}

func (b *chunkBox[T]) box(v T) any {
	if len(b.buf) == 0 {
		b.buf = make([]T, decodeChunk)
	}
	p := &b.buf[0]
	b.buf = b.buf[1:]
	*p = v
	return eface(b.typ, unsafe.Pointer(p))
}

// cellBoxer boxes decoded cells; each chunk is shared by up to decodeChunk
// values, and chunks are never reused, so retained Values stay valid.
type cellBoxer struct {
	f   chunkBox[float64]
	i   chunkBox[int64]
	f32 chunkBox[float32]
	i32 chunkBox[int32]
	i16 chunkBox[int16]
	s   chunkBox[string]
}

func newCellBoxer() cellBoxer {
	return cellBoxer{
		f: chunkBox[float64]{typ: float64EfaceType}, i: chunkBox[int64]{typ: int64EfaceType},
		f32: chunkBox[float32]{typ: float32EfaceType}, i32: chunkBox[int32]{typ: int32EfaceType},
		i16: chunkBox[int16]{typ: int16EfaceType}, s: chunkBox[string]{typ: stringEfaceType},
	}
}

func (b *cellBoxer) float(v float64) any { return b.f.box(v) }
func (b *cellBoxer) int(v int64) any     { return b.i.box(v) }

// Column kinds the raw decoder understands, with the dynamic type pgx's
// Scan into *any would produce.
const (
	kindFloat8 byte = 'f' // float64
	kindInt8   byte = 'i' // int64
	kindFloat4 byte = 'F' // float32
	kindInt4   byte = 'I' // int32
	kindInt2   byte = 's' // int16
	kindBool   byte = 'b' // bool
	kindText   byte = 't' // string (text/varchar; identical bytes in either wire format)
)

func kindWidth(kind byte) int {
	switch kind {
	case kindFloat8, kindInt8:
		return 8
	case kindFloat4, kindInt4:
		return 4
	case kindInt2:
		return 2
	case kindBool:
		return 1
	}
	return -1 // variable
}

// rawDecoder decodes rows whose first column is the bigint time and whose
// remaining columns are of the kinds above.
type rawDecoder struct {
	kinds  []byte // per value column
	widths []int
	box    cellBoxer
}

// newRawDecoder returns nil when the result set is not a binary bigint time
// followed by supported value columns (the caller then uses pgx Scan).
func newRawDecoder(rows pgx.Rows, nVals int) *rawDecoder {
	fds := rows.FieldDescriptions()
	if len(fds) != nVals+1 {
		return nil
	}
	if fds[0].DataTypeOID != pgtype.Int8OID || fds[0].Format != pgtype.BinaryFormatCode {
		return nil
	}
	kinds := make([]byte, nVals)
	widths := make([]int, nVals)
	for i := 0; i < nVals; i++ {
		fd := fds[i+1]
		switch fd.DataTypeOID {
		case pgtype.TextOID, pgtype.VarcharOID:
			kinds[i] = kindText
		case pgtype.Float8OID, pgtype.Int8OID, pgtype.Float4OID, pgtype.Int4OID, pgtype.Int2OID, pgtype.BoolOID:
			if fd.Format != pgtype.BinaryFormatCode {
				return nil
			}
			kinds[i] = map[uint32]byte{
				pgtype.Float8OID: kindFloat8, pgtype.Int8OID: kindInt8, pgtype.Float4OID: kindFloat4,
				pgtype.Int4OID: kindInt4, pgtype.Int2OID: kindInt2, pgtype.BoolOID: kindBool,
			}[fd.DataTypeOID]
		default:
			return nil
		}
		widths[i] = kindWidth(kinds[i])
	}
	return &rawDecoder{kinds: kinds, widths: widths, box: newCellBoxer()}
}

// decode reads the current row. ok=false means the row did not have the
// expected shape and the caller must fall back to Scan for this row.
func (d *rawDecoder) decode(rows pgx.Rows, values []any) (timeMS int64, ok bool) {
	raw := rows.RawValues()
	if len(raw) != len(d.kinds)+1 || len(raw[0]) != 8 {
		return 0, false
	}
	for i, cell := range raw[1:] {
		if w := d.widths[i]; cell != nil && w >= 0 && len(cell) != w {
			return 0, false
		}
	}
	timeMS = int64(binary.BigEndian.Uint64(raw[0]))
	for i, kind := range d.kinds {
		cell := raw[i+1]
		if cell == nil {
			values[i] = nil
			continue
		}
		switch kind {
		case kindFloat8:
			values[i] = d.box.f.box(math.Float64frombits(binary.BigEndian.Uint64(cell)))
		case kindInt8:
			values[i] = d.box.i.box(int64(binary.BigEndian.Uint64(cell)))
		case kindFloat4:
			values[i] = d.box.f32.box(math.Float32frombits(binary.BigEndian.Uint32(cell)))
		case kindInt4:
			values[i] = d.box.i32.box(int32(binary.BigEndian.Uint32(cell)))
		case kindInt2:
			values[i] = d.box.i16.box(int16(binary.BigEndian.Uint16(cell)))
		case kindBool:
			values[i] = cell[0] != 0
		default:
			values[i] = d.box.s.box(string(cell))
		}
	}
	return timeMS, true
}
