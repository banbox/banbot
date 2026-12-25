package script

import (
	"errors"
	"testing"
	"time"
)

// withTopLevel runs the top level under the given wall limits and CPU clock.
func withTopLevel(t *testing.T, clock func() (time.Duration, bool), walls ...time.Duration) {
	t.Helper()
	prevWalls, prevClock := topLevelWalls, topLevelClock
	topLevelWalls, topLevelClock = walls, clock
	t.Cleanup(func() { topLevelWalls, topLevelClock = prevWalls, prevClock })
}

// ticking is a CPU clock that advances by step on every reading: an attempt reads it twice and so uses one step.
func ticking(step time.Duration) func() (time.Duration, bool) {
	var now time.Duration
	return func() (time.Duration, bool) { now += step; return now, true }
}

func compileTimeout(t *testing.T, source string) (*ScriptError, int) {
	t.Helper()
	attempts := 0
	clock := topLevelClock
	topLevelClock = func() (time.Duration, bool) { attempts++; return clock() }
	_, err := Compile("t", source, SlotSignal)
	topLevelClock = clock
	var se *ScriptError
	if !errors.As(err, &se) || se.Kind != "timeout" {
		t.Fatalf("want a timeout, got %v", err)
	}
	return se, attempts / 2
}

const spinTop = `const meta = {name:'spin', slot:'signal'}; for(;;){}
function onBar(ctx){}`

func TestTopLevelTimeoutIsJudgedByCPUTime(t *testing.T) {
	walls := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond}
	t.Run("the host gave no CPU", func(t *testing.T) {
		withTopLevel(t, ticking(0), walls...)
		se, attempts := compileTimeout(t, spinTop)
		if !se.Starved || !se.Retry || attempts != 3 || se.Budget != TopLevelBudget {
			t.Fatalf("starved=%v retry=%v attempts=%d %q", se.Starved, se.Retry, attempts, se.Message)
		}
	})
	t.Run("the script used its budget", func(t *testing.T) {
		withTopLevel(t, ticking(topLevelBudget), walls...)
		se, attempts := compileTimeout(t, spinTop)
		if se.Starved || se.Retry || attempts != 1 {
			t.Fatalf("starved=%v retry=%v attempts=%d", se.Starved, se.Retry, attempts)
		}
	})
	t.Run("no CPU clock", func(t *testing.T) {
		withTopLevel(t, func() (time.Duration, bool) { return 0, false }, walls...)
		if se, attempts := compileTimeout(t, spinTop); se.Starved || attempts != 1 {
			t.Fatalf("starved=%v attempts=%d", se.Starved, attempts)
		}
	})
}

func TestStarvedTopLevelIsTriedAgain(t *testing.T) {
	withTopLevel(t, ticking(0), time.Microsecond, 10*time.Second)
	// long enough that the first attempt is interrupted, short enough for the second
	p, err := Compile("t", `const meta = {name:'busy', slot:'signal'}; for(let i=0;i<300000;i++){}
function onBar(ctx){}`, SlotSignal)
	if err != nil || p == nil {
		t.Fatal(err)
	}
}
