package dnum

import (
	"encoding/binary"
	"errors"
	"math"
)

// The canonical binary form is the compact storage encoding of a Dec. It carries exactly the value a JSON
// round trip (MarshalJSON then UnmarshalJSON) yields, including its representation: trailing zeros of a
// fraction are dropped and a positive exponent is expanded, so two equal values always encode to the same
// bytes and byte comparison of two encodings is value comparison.
//
// Layout, by the first byte h:
//
//	0x00         zero
//	0x01..0x10   int64 coefficient with exponent -(h-1), followed by the zigzag varint of the coefficient
//	0x20         int64 coefficient: zigzag varint exponent, zigzag varint coefficient
//	0x30         wide coefficient: sign byte (0 positive, 1 negative), zigzag varint exponent, uvarint high word,
//	             uvarint low word

var errCanonical = errors.New("dnum: malformed canonical encoding")

// canonicalForm returns d in the representation of its JSON round trip.
func (d Dec) canonicalForm() Dec {
	if d.k != 0 {
		if v, err := NewFromString(d.String()); err == nil {
			return v
		}
		return d
	}
	for d.e < 0 && d.m != 0 && d.m%10 == 0 {
		d.m /= 10
		d.e++
	}
	if d.m == 0 {
		return Dec{}
	}
	if d.e > 0 {
		m, e := d.m, d.e
		for ; e > 0; e-- {
			if m > math.MaxInt64/10 || m < math.MinInt64/10 {
				break
			}
			m *= 10
		}
		if e == 0 {
			return Dec{m: m}
		}
		if v, err := NewFromString(d.String()); err == nil {
			return v
		}
	}
	return d
}

// AppendCanonical appends the canonical binary form of d to b.
func (d Dec) AppendCanonical(b []byte) []byte {
	d = d.canonicalForm()
	switch {
	case d.k == 0 && d.m == 0:
		return append(b, 0x00)
	case d.k == 0 && d.e <= 0 && d.e >= -15:
		b = append(b, byte(1-d.e))
		return binary.AppendVarint(b, d.m)
	case d.k == 0:
		b = append(b, 0x20)
		b = binary.AppendVarint(b, int64(d.e))
		return binary.AppendVarint(b, d.m)
	}
	sign := byte(0)
	if d.k < 0 {
		sign = 1
	}
	b = append(b, 0x30, sign)
	b = binary.AppendVarint(b, int64(d.e))
	b = binary.AppendUvarint(b, d.hi)
	return binary.AppendUvarint(b, uint64(d.m))
}

// ReadCanonical decodes one canonical Dec from the front of b and returns it with the remaining bytes.
func ReadCanonical(b []byte) (Dec, []byte, error) {
	if len(b) == 0 {
		return Dec{}, nil, errCanonical
	}
	h := b[0]
	b = b[1:]
	switch {
	case h == 0x00:
		return Dec{}, b, nil
	case h >= 0x01 && h <= 0x10:
		m, n := binary.Varint(b)
		if n <= 0 || m == 0 {
			return Dec{}, nil, errCanonical
		}
		return Dec{m: m, e: -int32(h - 1)}, b[n:], nil
	case h == 0x20:
		e, n := binary.Varint(b)
		if n <= 0 || e < math.MinInt32 || e > math.MaxInt32 {
			return Dec{}, nil, errCanonical
		}
		b = b[n:]
		m, n := binary.Varint(b)
		if n <= 0 {
			return Dec{}, nil, errCanonical
		}
		return Dec{m: m, e: int32(e)}, b[n:], nil
	case h == 0x30:
		if len(b) < 1 || b[0] > 1 {
			return Dec{}, nil, errCanonical
		}
		sign := b[0]
		e, n := binary.Varint(b[1:])
		if n <= 0 || e < math.MinInt32 || e > math.MaxInt32 {
			return Dec{}, nil, errCanonical
		}
		b = b[1+n:]
		hi, n := binary.Uvarint(b)
		if n <= 0 || hi >= 1<<63 {
			return Dec{}, nil, errCanonical
		}
		b = b[n:]
		lo, n := binary.Uvarint(b)
		if n <= 0 || hi == 0 && lo < 1<<63 { // would have fitted the int64 form
			return Dec{}, nil, errCanonical
		}
		d := Dec{m: int64(lo), hi: hi, e: int32(e), k: 1}
		if sign == 1 {
			d.k = -1
		}
		return d, b[n:], nil
	}
	return Dec{}, nil, errCanonical
}
