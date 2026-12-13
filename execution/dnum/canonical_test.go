package dnum

import (
	"math/rand"
	"testing"
)

// The canonical form is the JSON round trip: decoding it must give the representation parsing String gives.
func TestCanonicalMatchesJSONRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	cases := []Dec{{}, RequireFromString("0.00"), RequireFromString("1.50"), RequireFromString("100"), RequireFromString("-0.000001"),
		{m: 1, e: 5}, {m: 12000, e: -2}, {m: -7, e: 30}, RequireFromString("123456789012345678901234567890.123456789"),
		RequireFromString("-99999999999999999999999999999999999999"), {m: 1 << 62, e: 3}}
	for range 20000 {
		d := Dec{m: rng.Int63() - rng.Int63(), e: int32(rng.Intn(60) - 40)}
		if rng.Intn(5) == 0 {
			d.m = int64(rng.Intn(1000)) * 1000
		}
		cases = append(cases, d)
	}
	for _, d := range cases {
		want, err := NewFromString(d.String())
		if err != nil {
			continue
		}
		b := d.AppendCanonical([]byte{9})
		got, rest, err := ReadCanonical(b[1:])
		if err != nil || len(rest) != 0 {
			t.Fatalf("%v: %v rest=%d", d, err, len(rest))
		}
		if got != want {
			t.Fatalf("%v: got %#v want %#v", d, got, want)
		}
		again := got.AppendCanonical(nil)
		if string(again) != string(b[1:]) {
			t.Fatalf("%v: encoding not canonical", d)
		}
	}
}

func TestCanonicalRejectsMalformed(t *testing.T) {
	for _, b := range [][]byte{nil, {0x05}, {0x01, 0x00}, {0x30, 2}, {0x30, 0, 0, 0, 0x01}, {0x7f}} {
		if _, _, err := ReadCanonical(b); err == nil {
			t.Fatalf("%x accepted", b)
		}
	}
}
