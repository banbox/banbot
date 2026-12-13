package ledger

import (
	"github.com/banbox/banbot/rule"
	"reflect"
	"testing"
)

func TestPlanExecutionLegs(t *testing.T) {
	cases := []struct {
		name             string
		projected, delta int64
		want             []ExecutionLeg
	}{
		{"flat", 5, 0, nil},
		{"open long", 0, 3, []ExecutionLeg{{Side: Buy, Steps: 3}}},
		{"add to long", 2, 3, []ExecutionLeg{{Side: Buy, Steps: 3}}},
		{"reduce long", 5, -2, []ExecutionLeg{{Side: Sell, Steps: 2, ReduceOnly: true}}},
		{"reverse long to short", 5, -8, []ExecutionLeg{{Side: Sell, Steps: 5, ReduceOnly: true}, {Side: Sell, Steps: 3}}},
		{"reverse short to long", -4, 6, []ExecutionLeg{{Side: Buy, Steps: 4, ReduceOnly: true}, {Side: Buy, Steps: 2}}},
	}
	for _, c := range cases {
		if got := planExecutionLegs(c.projected, c.delta); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %+v want %+v", c.name, got, c.want)
		}
	}
}

func TestLotDelta(t *testing.T) {
	target := ExecutableTarget{Strategy: "s", Lot: "l"}
	if _, ok := lotDelta(target, 3, 0); ok {
		t.Fatal("zero delta must produce no virtual delta")
	}
	d, ok := lotDelta(target, 3, -5)
	if !ok || d.Side != Sell || d.Steps != 5 || d.ReducingSteps != 3 {
		t.Fatalf("reversal delta: %+v ok=%v", d, ok)
	}
	d, _ = lotDelta(target, -2, 1)
	if d.Side != Buy || d.Steps != 1 || d.ReducingSteps != 1 {
		t.Fatalf("short cover delta: %+v", d)
	}
}

func TestSplitTradeSteps(t *testing.T) {
	cases := []struct {
		name            string
		offset          rule.Offset
		hedged          bool
		steps, closeble int64
		wantClose       int64
		wantOpen        int64
	}{
		{"net reduces then opens", rule.OffsetNone, false, 10, 4, 4, 6},
		{"net fully closes", rule.OffsetNone, false, 3, 4, 3, 0},
		{"hedged open never closes", rule.OffsetOpen, true, 5, 9, 0, 5},
		{"net with open offset still nets", rule.OffsetOpen, false, 5, 2, 2, 3},
		{"explicit close offset closes all", rule.OffsetClose, false, 5, 2, 5, 0},
	}
	for _, c := range cases {
		cl, op := splitTradeSteps(c.offset, c.hedged, c.steps, c.closeble)
		if cl != c.wantClose || op != c.wantOpen {
			t.Errorf("%s: got %d/%d want %d/%d", c.name, cl, op, c.wantClose, c.wantOpen)
		}
	}
}
