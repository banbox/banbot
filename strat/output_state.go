package strat

import (
	"sync"
	"sync/atomic"
	"unsafe"
)

// tradeStratOutputState owns synchronization for the public Outputs slice.
// Strategy plugins keep the field for compatibility, while runtime/report
// code uses the typed methods below to drain it without racing WriteOutput.
type tradeStratOutputState struct {
	mu sync.Mutex
}

// outputStateOwner returns the strategy's output state, publishing it on first use. External strategies may be
// built with a struct literal and TradeStrat is copied by value (CloneTradeStrat and compatibility helpers), so
// the field can neither embed a lock nor an atomic value (both forbid copying). It is a plain pointer published
// with compare-and-swap: concurrent first callers agree on one state without any shared lock.
func (s *TradeStrat) outputStateOwner() *tradeStratOutputState {
	if s == nil {
		return nil
	}
	slot := (*unsafe.Pointer)(unsafe.Pointer(&s.outputState))
	if p := atomic.LoadPointer(slot); p != nil {
		return (*tradeStratOutputState)(p)
	}
	fresh := &tradeStratOutputState{}
	if atomic.CompareAndSwapPointer(slot, nil, unsafe.Pointer(fresh)) {
		return fresh
	}
	return (*tradeStratOutputState)(atomic.LoadPointer(slot))
}

// SnapshotOutputs returns a copy of pending output lines. If reset is true,
// the lines are cleared as part of the same critical section.
func (s *TradeStrat) SnapshotOutputs(reset bool) []string {
	state := s.outputStateOwner()
	if state == nil {
		return nil
	}
	state.mu.Lock()
	lines := append([]string(nil), s.Outputs...)
	if reset {
		s.Outputs = nil
	}
	state.mu.Unlock()
	return lines
}

// DrainOutputs atomically takes and clears all pending output lines.
func (s *TradeStrat) DrainOutputs() []string {
	return s.SnapshotOutputs(true)
}
