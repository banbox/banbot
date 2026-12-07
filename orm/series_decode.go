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

var (
	float64EfaceType = efaceType(float64(0))
	int64EfaceType   = efaceType(int64(0))
)

func efaceType(v any) unsafe.Pointer {
	return (*[2]unsafe.Pointer)(unsafe.Pointer(&v))[0]
}

func eface(typ, data unsafe.Pointer) any {
	var v any
	e := (*[2]unsafe.Pointer)(unsafe.Pointer(&v))
	e[0], e[1] = typ, data
	return v
}

// cellBoxer hands out boxed 8-byte values backed by shared chunks.
type cellBoxer struct {
	f []float64
	i []int64
}

func (b *cellBoxer) float(v float64) any {
	if len(b.f) == 0 {
		b.f = make([]float64, decodeChunk)
	}
	p := &b.f[0]
	b.f = b.f[1:]
	*p = v
	return eface(float64EfaceType, unsafe.Pointer(p))
}

func (b *cellBoxer) int(v int64) any {
	if len(b.i) == 0 {
		b.i = make([]int64, decodeChunk)
	}
	p := &b.i[0]
	b.i = b.i[1:]
	*p = v
	return eface(int64EfaceType, unsafe.Pointer(p))
}

// rawDecoder decodes rows whose first column is the bigint time and whose
// remaining columns are binary float8 / int8.
type rawDecoder struct {
	kinds []byte // per value column: 'f' float8, 'i' int8
	box   cellBoxer
}

// newRawDecoder returns nil when the result set is not entirely binary
// bigint time + float8/int8 value columns (the caller then uses pgx Scan).
func newRawDecoder(rows pgx.Rows, nVals int) *rawDecoder {
	fds := rows.FieldDescriptions()
	if len(fds) != nVals+1 {
		return nil
	}
	if fds[0].DataTypeOID != pgtype.Int8OID || fds[0].Format != pgtype.BinaryFormatCode {
		return nil
	}
	kinds := make([]byte, nVals)
	for i := 0; i < nVals; i++ {
		fd := fds[i+1]
		if fd.Format != pgtype.BinaryFormatCode {
			return nil
		}
		switch fd.DataTypeOID {
		case pgtype.Float8OID:
			kinds[i] = 'f'
		case pgtype.Int8OID:
			kinds[i] = 'i'
		default:
			return nil
		}
	}
	return &rawDecoder{kinds: kinds}
}

// decode reads the current row. ok=false means the row did not have the
// expected shape and the caller must fall back to Scan for this row.
func (d *rawDecoder) decode(rows pgx.Rows, values []any) (timeMS int64, ok bool) {
	raw := rows.RawValues()
	if len(raw) != len(d.kinds)+1 || len(raw[0]) != 8 {
		return 0, false
	}
	for _, cell := range raw[1:] {
		if cell != nil && len(cell) != 8 {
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
		u := binary.BigEndian.Uint64(cell)
		if kind == 'f' {
			values[i] = d.box.float(math.Float64frombits(u))
		} else {
			values[i] = d.box.int(int64(u))
		}
	}
	return timeMS, true
}
