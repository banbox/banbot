package engine

import (
	"fmt"
	"slices"
	"testing"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/orm/ormo"
)

func TestFireOdChangeWithStateIsolatesCallbacks(t *testing.T) {
	var legacyCalls, firstCalls, firstWildcardCalls, secondCalls int
	first := NewState()
	first.AddOdSub("runtime", func(string, *ormo.InOutOrder, int) { firstCalls++ })
	first.AddOdSub("*", func(string, *ormo.InOutOrder, int) { firstWildcardCalls++ })
	second := NewState()
	second.AddOdSub("runtime", func(string, *ormo.InOutOrder, int) { secondCalls++ })
	order := &ormo.InOutOrder{Enter: &ormo.ExOrder{}}

	first.FireOdChange("runtime", order, strat.OdChgEnter)
	if firstCalls != 1 || firstWildcardCalls != 1 || secondCalls != 0 || legacyCalls != 0 {
		t.Fatalf("first runtime dispatch leaked: first=%d wildcard=%d second=%d legacy=%d",
			firstCalls, firstWildcardCalls, secondCalls, legacyCalls)
	}

	second.FireOdChange("runtime", order, strat.OdChgEnter)
	if firstCalls != 1 || firstWildcardCalls != 1 || secondCalls != 1 || legacyCalls != 0 {
		t.Fatalf("second runtime dispatch leaked: first=%d wildcard=%d second=%d legacy=%d",
			firstCalls, firstWildcardCalls, secondCalls, legacyCalls)
	}

	// A nil state has no subscribers and dispatches nothing.
	(*State)(nil).FireOdChange("runtime", order, strat.OdChgEnter)
	if firstCalls != 1 || firstWildcardCalls != 1 || secondCalls != 1 || legacyCalls != 0 {
		t.Fatalf("nil state dispatched callbacks: first=%d wildcard=%d second=%d", firstCalls, firstWildcardCalls, secondCalls)
	}
}

func TestFireOdChangeKeepsRegisteredCallbackRanges(t *testing.T) {
	state := NewState()
	var seen []string
	next := func(string, *ormo.InOutOrder, int) { seen = append(seen, "next") }
	state.AddOdSub("account", func(string, *ormo.InOutOrder, int) {
		seen = append(seen, "account")
		state.AddOdSub("account", next)
	})
	state.AddOdSub("*", func(string, *ormo.InOutOrder, int) { seen = append(seen, "wildcard") })
	order := &ormo.InOutOrder{}
	state.FireOdChange("account", order, strat.OdChgEnter)
	state.FireOdChange("account", order, strat.OdChgEnter)
	want := []string{"account", "wildcard", "account", "next", "wildcard"}
	if !slices.Equal(seen, want) {
		t.Fatalf("callbacks = %v, want %v", seen, want)
	}
}

func newOrderCallbackState(timeMS int64) *State {
	state := NewState()
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(timeMS)
	state.BindEnv(&rtenv.Env{Clock: clock})
	return state
}

func TestFireOdChangeWithStateKeepsClockDuringConcurrentCallbacks(t *testing.T) {
	state := newOrderCallbackState(1_000)
	firstEntered := make(chan struct{})
	allowFirstReturn := make(chan struct{})
	secondEntered := make(chan struct{})
	allowSecondReturn := make(chan struct{})
	firstDone := make(chan struct{})
	secondDone := make(chan struct{})
	first := &ormo.InOutOrder{Enter: &ormo.ExOrder{CreateAt: 100}}
	second := &ormo.InOutOrder{Enter: &ormo.ExOrder{CreateAt: 200}}

	state.AddOdSub("first", func(string, *ormo.InOutOrder, int) {
		close(firstEntered)
		<-allowFirstReturn
	})
	state.AddOdSub("second", func(string, *ormo.InOutOrder, int) {
		close(secondEntered)
		<-allowSecondReturn
	})
	go func() {
		state.FireOdChange("first", first, strat.OdChgEnter)
		close(firstDone)
	}()
	<-firstEntered
	if got := state.Clock.TimeMS(); got != 1_000 {
		t.Fatalf("first callback changed main clock: got %d want %d", got, 1_000)
	}
	go func() {
		state.FireOdChange("second", second, strat.OdChgEnter)
		close(secondDone)
	}()
	<-secondEntered
	if got := state.Clock.TimeMS(); got != 1_000 {
		t.Fatalf("concurrent callback changed main clock: got %d want %d", got, 1_000)
	}
	close(allowFirstReturn)
	<-firstDone
	close(allowSecondReturn)
	<-secondDone
	if got := state.Clock.TimeMS(); got != 1_000 {
		t.Fatalf("callbacks left main clock changed: got %d want %d", got, 1_000)
	}
}

func TestFireOdChangeWithStateKeepsClockDuringNestedCallback(t *testing.T) {
	state := newOrderCallbackState(1_000)
	outer := &ormo.InOutOrder{Enter: &ormo.ExOrder{CreateAt: 100}}
	inner := &ormo.InOutOrder{Enter: &ormo.ExOrder{CreateAt: 200}}
	state.AddOdSub("outer", func(string, *ormo.InOutOrder, int) {
		if got := state.Clock.TimeMS(); got != 1_000 {
			t.Fatalf("outer callback changed main clock: got %d want %d", got, 1_000)
		}
		state.FireOdChange("inner", inner, strat.OdChgEnter)
		if got := state.Clock.TimeMS(); got != 1_000 {
			t.Fatalf("nested callback changed main clock: got %d want %d", got, 1_000)
		}
	})
	state.AddOdSub("inner", func(string, *ormo.InOutOrder, int) {
		if got := state.Clock.TimeMS(); got != 1_000 {
			t.Fatalf("inner callback changed main clock: got %d want %d", got, 1_000)
		}
	})

	state.FireOdChange("outer", outer, strat.OdChgEnter)
}

func TestFireOdChangeWithStateKeepsClockAfterCallbackPanic(t *testing.T) {
	state := newOrderCallbackState(1_000)
	state.AddOdSub("runtime", func(string, *ormo.InOutOrder, int) { panic("callback failure") })
	order := &ormo.InOutOrder{Enter: &ormo.ExOrder{CreateAt: 100}}

	func() {
		defer func() {
			if got := recover(); fmt.Sprint(got) != "callback failure" {
				t.Fatalf("panic = %v, want callback failure", got)
			}
		}()
		state.FireOdChange("runtime", order, strat.OdChgEnter)
	}()
	if got := state.Clock.TimeMS(); got != 1_000 {
		t.Fatalf("panic callback changed main clock: got %d want %d", got, 1_000)
	}
}

func TestOrderEventTime(t *testing.T) {
	order := &ormo.InOutOrder{
		Enter: &ormo.ExOrder{CreateAt: 100, UpdateAt: 101},
		Exit:  &ormo.ExOrder{CreateAt: 200, UpdateAt: 201},
	}
	for _, test := range []struct {
		event int
		want  int64
	}{
		{strat.OdChgNew, 0},
		{strat.OdChgEnter, 100},
		{strat.OdChgEnterFill, 101},
		{strat.OdChgExit, 200},
		{strat.OdChgExitFill, 201},
	} {
		if got := strat.OrderEventTime(order, test.event); got != test.want {
			t.Errorf("OrderEventTime(event=%d) = %d, want %d", test.event, got, test.want)
		}
	}
}
