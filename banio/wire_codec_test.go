package banio

import (
	"math"
	"math/rand"
	"reflect"
	"strings"
	"testing"
)

// valuesEqual compares decoded values: NaN equals NaN, and -0 differs from +0 (the bits must survive).
func valuesEqual(a, b any) bool {
	switch x := a.(type) {
	case float64:
		y, ok := b.(float64)
		return ok && math.Float64bits(x) == math.Float64bits(y)
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !valuesEqual(x[i], y[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			w, ok := y[k]
			if !ok || !valuesEqual(v, w) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(a, b)
}

func randString(rng *rand.Rand) string {
	pool := []string{"", "a", "BTC/USDT:USDT", "价格", "😀 emoji", "tab\tnl\n", "\x00zero", strings.Repeat("长", 50)}
	if rng.Intn(3) == 0 {
		return pool[rng.Intn(len(pool))]
	}
	b := make([]rune, rng.Intn(20))
	for i := range b {
		b[i] = rune(rng.Intn(0x2000) + 1)
	}
	return string(b)
}

func randFloat(rng *rand.Rand) float64 {
	switch rng.Intn(8) {
	case 0:
		return math.NaN()
	case 1:
		return math.Inf(1)
	case 2:
		return math.Inf(-1)
	case 3:
		return math.Copysign(0, -1)
	case 4:
		return math.MaxFloat64
	case 5:
		return math.SmallestNonzeroFloat64
	}
	return rng.NormFloat64() * 1e6
}

func randInt(rng *rand.Rand) int64 {
	switch rng.Intn(6) {
	case 0:
		return math.MaxInt64
	case 1:
		return math.MinInt64
	case 2:
		return 1<<53 + 1 // not representable as a float64
	case 3:
		return -(1<<53 + 1)
	}
	return rng.Int63() - rng.Int63()
}

// randValue builds a value of the types the wire keeps exactly.
func randValue(rng *rand.Rand, depth int) any {
	n := 8
	if depth < 3 {
		n = 10
	}
	switch rng.Intn(n) {
	case 0:
		return nil
	case 1:
		return randInt(rng)
	case 2:
		return randFloat(rng)
	case 3:
		return randString(rng)
	case 4:
		return rng.Intn(2) == 0
	case 5:
		return rng.Uint64()
	case 6:
		b := make([]byte, rng.Intn(16))
		rng.Read(b)
		return b
	case 7:
		return int64(0)
	case 8:
		out := make([]any, rng.Intn(5))
		for i := range out {
			out[i] = randValue(rng, depth+1)
		}
		return out
	default:
		out := make(map[string]any)
		for range rng.Intn(5) {
			out[randString(rng)] = randValue(rng, depth+1)
		}
		return out
	}
}

func TestValueRoundTripRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 20000; i++ {
		want := randValue(rng, 0)
		var e Enc
		if err := e.AppendValue(want); err != nil {
			t.Fatalf("encode %#v: %v", want, err)
		}
		d := NewDec(e.B)
		got := d.Value()
		if d.Err() != nil || d.Len() != 0 {
			t.Fatalf("decode %#v: err=%v left=%d", want, d.Err(), d.Len())
		}
		if !valuesEqual(want, got) {
			t.Fatalf("round trip changed %#v (%T) into %#v (%T)", want, want, got, got)
		}
	}
}

// int versus float versus NULL is what JSON lost: a whole-number float stays a float, an integer stays an integer.
func TestValueKeepsNumberKindsAndNull(t *testing.T) {
	cases := []any{
		int64(3), float64(3), float64(3.5), int64(1<<53 + 1), int64(math.MinInt64), uint64(math.MaxUint64),
		nil, "", false, true, math.NaN(), math.Inf(-1), math.Copysign(0, -1),
	}
	for _, want := range cases {
		var e Enc
		if err := e.AppendValue(want); err != nil {
			t.Fatal(err)
		}
		got := NewDec(e.B).Value()
		if reflect.TypeOf(got) != reflect.TypeOf(want) || !valuesEqual(want, got) {
			t.Errorf("%#v (%T) came back as %#v (%T)", want, want, got, got)
		}
	}
	// narrower kinds widen, but never change class
	widen := map[any]any{int(5): int64(5), int8(-3): int64(-3), int32(7): int64(7), uint8(9): uint64(9), float32(1.5): float64(1.5)}
	for in, want := range widen {
		var e Enc
		if err := e.AppendValue(in); err != nil {
			t.Fatal(err)
		}
		if got := NewDec(e.B).Value(); got != want {
			t.Errorf("%#v (%T) = %#v (%T), want %#v", in, in, got, got, want)
		}
	}
	// typed nil containers are NULL
	for _, in := range []any{[]byte(nil), []any(nil), map[string]any(nil), (*int)(nil), map[string]int(nil)} {
		var e Enc
		if err := e.AppendValue(in); err != nil {
			t.Fatal(err)
		}
		if got := NewDec(e.B).Value(); got != nil {
			t.Errorf("typed nil %T came back as %#v", in, got)
		}
	}
}

type jsonOnly struct {
	A int      `json:"a"`
	B []string `json:"b"`
}

func TestValueJSONFallbackAndErrors(t *testing.T) {
	var e Enc
	if err := e.AppendValue(jsonOnly{A: 2, B: []string{"x"}}); err != nil {
		t.Fatal(err)
	}
	got := NewDec(e.B).Value()
	want := map[string]any{"a": float64(2), "b": []any{"x"}}
	if !valuesEqual(want, got) {
		t.Fatalf("json fallback = %#v, want %#v", got, want)
	}
	if err := (&Enc{}).AppendValue(make(chan int)); err == nil {
		t.Fatal("an unencodable value was accepted")
	}
	deep := any(nil)
	for range maxValueDepth + 2 {
		deep = []any{deep}
	}
	if err := (&Enc{}).AppendValue(deep); err == nil {
		t.Fatal("a value nested beyond the limit was accepted")
	}
}

// Truncated or corrupt input fails with an error and never panics or over-allocates.
func TestValueDecodeRejectsCorruptInput(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	for i := 0; i < 3000; i++ {
		var e Enc
		if err := e.AppendValue(randValue(rng, 0)); err != nil {
			t.Fatal(err)
		}
		cut := e.B[:rng.Intn(len(e.B)+1)]
		d := NewDec(cut)
		_ = d.Value()
		bad := append([]byte(nil), e.B...)
		if len(bad) > 0 {
			bad[rng.Intn(len(bad))] ^= byte(rng.Intn(255) + 1)
		}
		d = NewDec(bad)
		_ = d.Value()
	}
	huge := []byte{tagList}
	huge = append(huge, 0xff, 0xff, 0xff, 0xff, 0x0f) // a 4 GiB count in a 6 byte frame
	d := NewDec(huge)
	_ = d.Value()
	if d.Err() == nil {
		t.Fatal("an oversized count was accepted")
	}
}

func TestFrameHeaderRoundTrip(t *testing.T) {
	want := FrameHeader{Kind: 3, Flags: 0xabcd, Market: 513, Topic: 1 << 30, Sid: -7, TFSecs: 86400, Interval: 5}
	b := want.Append(nil)
	if len(b) != FrameHeaderSize {
		t.Fatalf("header is %d bytes, want %d", len(b), FrameHeaderSize)
	}
	got, err := ParseFrameHeader(append(b, 1, 2, 3))
	if err != nil || got != want {
		t.Fatalf("header = %+v, %v; want %+v", got, err, want)
	}
	if _, err := ParseFrameHeader(b[:FrameHeaderSize-1]); err == nil {
		t.Fatal("a short header was accepted")
	}
}
