package strat

import (
	"sync"
	"testing"
)

// A TradeStrat built as a literal and copied by value publishes its output state without a shared lock: racing
// first writers agree on one state, and no line is lost.
func TestOutputStateIsPublishedOncePerStrategy(t *testing.T) {
	s := &TradeStrat{}
	var wg sync.WaitGroup
	states := make([]*tradeStratOutputState, 32)
	for i := range states {
		wg.Add(1)
		go func() { defer wg.Done(); states[i] = s.outputStateOwner() }()
	}
	wg.Wait()
	for _, st := range states {
		if st == nil || st != states[0] {
			t.Fatal("concurrent first calls published different output states")
		}
	}
	other := &TradeStrat{}
	if other.outputStateOwner() == states[0] {
		t.Fatal("strategies must not share an output state")
	}
}

func TestOutputsAreCountedAcrossConcurrentWriters(t *testing.T) {
	s := &TradeStrat{}
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() { defer wg.Done(); s.WriteOutput("line", false) }()
	}
	wg.Wait()
	if got := len(s.DrainOutputs()); got != 50 {
		t.Fatalf("outputs = %d, want 50", got)
	}
}
