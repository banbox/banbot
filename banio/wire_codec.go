package banio

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
)

// Binary building blocks of the wire plane: a growable encoder, a bounds-checked decoder and the codec of one
// dynamically typed value (the cell of orm.DataSeries.Values).
//
// Value type tags. The codec keeps the Go dynamic type of the supported kinds exactly, so an integer stays an
// integer, a float a float and NULL a NULL; JSON (which has one number type) is only the fallback for kinds the
// tags do not cover.
//
//	tagNull   nil
//	tagInt    every signed integer kind, decoded as int64 (zigzag varint)
//	tagFloat  float32/float64, decoded as float64; the IEEE-754 bits travel unchanged, so NaN, +-Inf and -0 survive
//	tagString string
//	tagTrue / tagFalse  bool
//	tagUint   every unsigned integer kind, decoded as uint64
//	tagBytes  []byte
//	tagList   []any, items typed recursively
//	tagMap    map[string]any, values typed recursively
//	tagJSON   any other value (structs, typed slices and maps, ...); decoded as generic JSON (numbers are float64)
const (
	tagNull byte = iota
	tagInt
	tagFloat
	tagString
	tagTrue
	tagFalse
	tagUint
	tagBytes
	tagList
	tagMap
	tagJSON
)

const maxValueDepth = 32

// ErrShortFrame is the error of a frame that ends inside a field.
var ErrShortFrame = errors.New("banio: truncated wire frame")

// Enc appends binary fields to B.
type Enc struct{ B []byte }

func (e *Enc) U8(v byte)    { e.B = append(e.B, v) }
func (e *Enc) U16(v uint16) { e.B = binary.LittleEndian.AppendUint16(e.B, v) }
func (e *Enc) U32(v uint32) { e.B = binary.LittleEndian.AppendUint32(e.B, v) }
func (e *Enc) F64(v float64) {
	e.B = binary.LittleEndian.AppendUint64(e.B, math.Float64bits(v))
}
func (e *Enc) Uvarint(v uint64) { e.B = binary.AppendUvarint(e.B, v) }
func (e *Enc) Varint(v int64)   { e.B = binary.AppendVarint(e.B, v) }
func (e *Enc) Str(s string) {
	e.Uvarint(uint64(len(s)))
	e.B = append(e.B, s...)
}
func (e *Enc) Raw(b []byte) {
	e.Uvarint(uint64(len(b)))
	e.B = append(e.B, b...)
}

// Dec reads binary fields; after the first failure every read returns the zero value and Err reports it.
type Dec struct {
	b   []byte
	err error
}

func NewDec(b []byte) *Dec { return &Dec{b: b} }

func (d *Dec) Err() error { return d.err }

// Len is the number of unread bytes.
func (d *Dec) Len() int { return len(d.b) }

func (d *Dec) fail(err error) {
	if d.err == nil {
		d.err = err
	}
	d.b = nil
}

func (d *Dec) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if n < 0 || n > len(d.b) {
		d.fail(ErrShortFrame)
		return nil
	}
	out := d.b[:n]
	d.b = d.b[n:]
	return out
}

func (d *Dec) U8() byte {
	if b := d.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (d *Dec) U16() uint16 {
	if b := d.take(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

func (d *Dec) U32() uint32 {
	if b := d.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (d *Dec) F64() float64 {
	if b := d.take(8); b != nil {
		return math.Float64frombits(binary.LittleEndian.Uint64(b))
	}
	return 0
}

func (d *Dec) Uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail(ErrShortFrame)
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *Dec) Varint() int64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.fail(ErrShortFrame)
		return 0
	}
	d.b = d.b[n:]
	return v
}

// Count reads an element count, bounded by the bytes left (every element takes at least minBytes), so a corrupt
// count never allocates more than the frame can hold.
func (d *Dec) Count(minBytes int) int {
	n := d.Uvarint()
	if d.err != nil {
		return 0
	}
	if minBytes < 1 {
		minBytes = 1
	}
	if n > uint64(len(d.b)/minBytes) {
		d.fail(ErrShortFrame)
		return 0
	}
	return int(n)
}

func (d *Dec) Str() string {
	n := d.Count(1)
	if b := d.take(n); b != nil {
		return string(b)
	}
	return ""
}

func (d *Dec) Raw() []byte {
	n := d.Count(1)
	if b := d.take(n); b != nil {
		return append(make([]byte, 0, len(b)), b...)
	}
	return nil
}

// Rest returns the unread bytes and consumes them.
func (d *Dec) Rest() []byte {
	b := d.b
	d.b = nil
	return b
}

// AppendValue encodes one dynamically typed value.
func (e *Enc) AppendValue(v any) error { return e.appendValue(v, 0) }

func (e *Enc) appendValue(v any, depth int) error {
	if depth > maxValueDepth {
		return fmt.Errorf("banio: value nested deeper than %d", maxValueDepth)
	}
	switch x := v.(type) {
	case nil:
		e.U8(tagNull)
	case int64:
		e.U8(tagInt)
		e.Varint(x)
	case float64:
		e.U8(tagFloat)
		e.F64(x)
	case string:
		e.U8(tagString)
		e.Str(x)
	case bool:
		if x {
			e.U8(tagTrue)
		} else {
			e.U8(tagFalse)
		}
	case int:
		e.U8(tagInt)
		e.Varint(int64(x))
	case int32:
		e.U8(tagInt)
		e.Varint(int64(x))
	case float32:
		e.U8(tagFloat)
		e.F64(float64(x))
	case uint64:
		e.U8(tagUint)
		e.Uvarint(x)
	case []byte:
		if x == nil {
			e.U8(tagNull)
			return nil
		}
		e.U8(tagBytes)
		e.Raw(x)
	case []any:
		if x == nil {
			e.U8(tagNull)
			return nil
		}
		e.U8(tagList)
		e.Uvarint(uint64(len(x)))
		for _, item := range x {
			if err := e.appendValue(item, depth+1); err != nil {
				return err
			}
		}
	case map[string]any:
		if x == nil {
			e.U8(tagNull)
			return nil
		}
		e.U8(tagMap)
		e.Uvarint(uint64(len(x)))
		for k, item := range x {
			e.Str(k)
			if err := e.appendValue(item, depth+1); err != nil {
				return err
			}
		}
	default:
		return e.appendReflect(v, depth)
	}
	return nil
}

// appendReflect covers the kinds of the tag table that are not the common concrete types above (named types,
// the remaining integer widths) and falls back to JSON for the rest.
func (e *Enc) appendReflect(v any, depth int) error {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		e.U8(tagInt)
		e.Varint(rv.Int())
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		e.U8(tagUint)
		e.Uvarint(rv.Uint())
		return nil
	case reflect.Float32, reflect.Float64:
		e.U8(tagFloat)
		e.F64(rv.Float())
		return nil
	case reflect.String:
		e.U8(tagString)
		e.Str(rv.String())
		return nil
	case reflect.Bool:
		if rv.Bool() {
			e.U8(tagTrue)
		} else {
			e.U8(tagFalse)
		}
		return nil
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice:
		if rv.IsNil() {
			e.U8(tagNull)
			return nil
		}
	}
	text, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("banio: value of type %T has no wire encoding: %w", v, err)
	}
	e.U8(tagJSON)
	e.Raw(text)
	return nil
}

// Value decodes one dynamically typed value.
func (d *Dec) Value() any { return d.value(0) }

func (d *Dec) value(depth int) any {
	if d.err != nil {
		return nil
	}
	if depth > maxValueDepth {
		d.fail(fmt.Errorf("banio: value nested deeper than %d", maxValueDepth))
		return nil
	}
	switch tag := d.U8(); tag {
	case tagNull:
		return nil
	case tagInt:
		return d.Varint()
	case tagFloat:
		return d.F64()
	case tagString:
		return d.Str()
	case tagTrue:
		return true
	case tagFalse:
		return false
	case tagUint:
		return d.Uvarint()
	case tagBytes:
		return d.Raw()
	case tagList:
		n := d.Count(1)
		out := make([]any, n)
		for i := range out {
			out[i] = d.value(depth + 1)
		}
		return out
	case tagMap:
		n := d.Count(2)
		out := make(map[string]any, n)
		for range n {
			k := d.Str()
			out[k] = d.value(depth + 1)
		}
		return out
	case tagJSON:
		text := d.take(d.Count(1))
		if d.err != nil {
			return nil
		}
		var out any
		if err := json.Unmarshal(text, &out); err != nil {
			d.fail(fmt.Errorf("banio: bad json value: %w", err))
			return nil
		}
		return out
	default:
		if d.err == nil {
			d.fail(fmt.Errorf("banio: unknown value tag %d", tag))
		}
		return nil
	}
}
