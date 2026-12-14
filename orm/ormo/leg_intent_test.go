package ormo

import (
	"encoding/json"
	"testing"
)

func TestLegIntent(t *testing.T) {
	long := &InOutOrder{IOrder: &IOrder{}}
	short := &InOutOrder{IOrder: &IOrder{Short: true}}
	if got := EnterIntentOf(long); got != (LegIntent{false, "long"}) {
		t.Fatalf("long enter %+v", got)
	}
	// spot sell / one-way sell closing a long, and a buy closing a short: both are exit legs
	if got := ExitIntentOf(long); got != (LegIntent{true, "long"}) {
		t.Fatalf("long exit %+v", got)
	}
	if got := EnterIntentOf(short); got != (LegIntent{false, "short"}) {
		t.Fatalf("short enter %+v", got)
	}
	if got := ExitIntentOf(short); got != (LegIntent{true, "short"}) {
		t.Fatalf("short exit %+v", got)
	}
	var nilOd *InOutOrder
	if EnterIntentOf(nilOd).PositionSide != "long" {
		t.Fatal("nil order")
	}
	raw, _ := json.Marshal(ExitIntentOf(short))
	if string(raw) != `{"is_exit":true,"position_side":"short"}` {
		t.Fatalf("json %s", raw)
	}
}
