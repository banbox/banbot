package stat

import (
	"context"
	"math"
	"reflect"
	"testing"

	"github.com/banbox/banbot/pkg/stats"
)

func afmlNear(t *testing.T, got, want float64) {
	t.Helper()
	if !stats.IsFinite(got) || !stats.IsFinite(want) || math.Abs(got-want) > 1e-10 {
		t.Fatalf("got %.14g want %.14g", got, want)
	}
}

func TestAFMLUniquenessPrintedMatrixAndBootstrap(t *testing.T) {
	// The 4.5.3 printed matrix has six rows and columns [0:2], [2:3], [4:5].
	spans := []EventSpan{{0, 2}, {2, 3}, {4, 5}}
	u, err := EventUniqueness(6, spans)
	if err != nil {
		t.Fatal(err)
	}
	afmlNear(t, u[0], 5./6)
	afmlNear(t, u[1], .75)
	afmlNear(t, u[2], 1)
	draws, err := SequentialBootstrap(context.Background(), 6, spans, 100, 42)
	if err != nil {
		t.Fatal(err)
	}
	again, _ := SequentialBootstrap(context.Background(), 6, spans, 100, 42)
	if !reflect.DeepEqual(draws, again) {
		t.Fatal("seed not deterministic")
	}
	for _, i := range draws {
		if i < 0 || i >= 3 {
			t.Fatal(i)
		}
	}
	// One event's repeated draws remain valid rather than being suppressed.
	one, _ := SequentialBootstrap(context.Background(), 3, []EventSpan{{0, 2}}, 4, 1)
	if !reflect.DeepEqual(one, []int{0, 0, 0, 0}) {
		t.Fatal(one)
	}
	if _, err = EventUniqueness(6, []EventSpan{{2, 6}}); err == nil {
		t.Fatal("out of bounds accepted")
	}
}
