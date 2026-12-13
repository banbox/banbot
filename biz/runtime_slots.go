package biz

import (
	"reflect"
	"sync/atomic"
)

// Slot is a runtime-scoped service cell of a TradingState. The packages that own a service (order bridges, the
// control plane) keep it in the slot of their own type, so the state does not name them; TradingState.Reset
// clears every slot.
type Slot[T any] struct{ p atomic.Pointer[T] }

// Load returns the stored service, nil when none is bound.
func (s *Slot[T]) Load() *T { return s.p.Load() }

// Store binds (nil unbinds) the service.
func (s *Slot[T]) Store(v *T) { s.p.Store(v) }

// CompareAndSwap swaps the service when it is still old.
func (s *Slot[T]) CompareAndSwap(old, v *T) bool { return s.p.CompareAndSwap(old, v) }

// Ensure returns the stored service, binding a zero T first when none is bound.
func (s *Slot[T]) Ensure() *T {
	if v := s.p.Load(); v != nil {
		return v
	}
	s.p.CompareAndSwap(nil, new(T))
	return s.p.Load()
}

func (s *Slot[T]) clear() { s.p.Store(nil) }

type clearable interface{ clear() }

// SlotOf returns the slot of service type T on a state. A nil state yields a detached slot: reads see nothing
// and writes are lost.
func SlotOf[T any](s *TradingState) *Slot[T] {
	if s == nil {
		return new(Slot[T])
	}
	key := reflect.TypeFor[T]()
	if v, ok := s.slots.Load(key); ok {
		return v.(*Slot[T])
	}
	v, _ := s.slots.LoadOrStore(key, new(Slot[T]))
	return v.(*Slot[T])
}

// runsCell boxes the per-bar account snapshot the trader layer caches on a state.
type runsCell struct{ v any }

// Snapshot returns the account-run snapshot cached by the trader layer (nil when none).
func (s *TradingState) Snapshot() any {
	if c := s.runs.Load(); c != nil {
		return c.v
	}
	return nil
}

// SetSnapshot caches the account-run snapshot.
func (s *TradingState) SetSnapshot(v any) { s.runs.Store(&runsCell{v}) }

// Touch advances the version after a runtime service changed what the account snapshot reads (an equity source).
func (s *TradingState) Touch() { s.ver.Add(1) }

// Version advances whenever the set of account managers or wallets changes; the snapshot is rebuilt when it no
// longer matches.
func (s *TradingState) Version() uint64 { return s.ver.Load() }
