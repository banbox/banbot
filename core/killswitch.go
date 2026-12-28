package core

import (
	"sync"
	"sync/atomic"
	"time"
)

// KillSwitch is the flag every write path reads before it acts on a real account (approvals, remote commands,
// script intents, MCP writes). Tripping it must stop new Agent-driven writes immediately; it never closes
// positions by itself. One KillSwitch belongs to one process owner (entry.Root): every runtime of that owner
// shares the pointer, so a trip from any account stops all Agent writes of the owner, while independent owners
// (tests, embedded hosts) never see each other's state. Persistence across restarts is the caller's job (the
// approval ledger restores it at startup with Trip).
//
// A nil *KillSwitch is a switch nobody can trip: Tripped reports false and the mutators do nothing. Production
// composition roots always bind a real one.
type KillSwitch struct {
	on    atomic.Bool
	mu    sync.RWMutex
	state KillSwitchState
	subs  []func(KillSwitchState)
}

// KillSwitchState is a snapshot of the switch.
type KillSwitchState struct {
	On     bool   `json:"on"`
	Reason string `json:"reason,omitempty"`
	By     string `json:"by,omitempty"`
	AtMS   int64  `json:"at_ms,omitempty"`
}

// NewKillSwitch returns an untripped switch.
func NewKillSwitch() *KillSwitch { return &KillSwitch{} }

// Tripped reports whether Agent-driven real-account writes are stopped.
func (k *KillSwitch) Tripped() bool { return k != nil && k.on.Load() }

// State returns the current state.
func (k *KillSwitch) State() KillSwitchState {
	if k == nil {
		return KillSwitchState{}
	}
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.state
}

// Trip stops Agent-driven writes. A call while the switch is already on changes nothing and notifies nobody:
// the first reason and time stand.
func (k *KillSwitch) Trip(reason, by string) KillSwitchState {
	if k == nil {
		return KillSwitchState{}
	}
	k.mu.Lock()
	if k.state.On {
		st := k.state
		k.mu.Unlock()
		return st
	}
	k.state = KillSwitchState{On: true, Reason: reason, By: by, AtMS: time.Now().UnixMilli()}
	st := k.state
	subs := append([]func(KillSwitchState){}, k.subs...)
	k.on.Store(true)
	k.mu.Unlock()
	for _, fn := range subs {
		fn(st)
	}
	return st
}

// Reset re-enables writes. Only a human-authenticated path may call it.
func (k *KillSwitch) Reset(by string) KillSwitchState {
	if k == nil {
		return KillSwitchState{}
	}
	k.mu.Lock()
	k.state = KillSwitchState{On: false, By: by, AtMS: time.Now().UnixMilli()}
	st := k.state
	subs := append([]func(KillSwitchState){}, k.subs...)
	k.on.Store(false)
	k.mu.Unlock()
	for _, fn := range subs {
		fn(st)
	}
	return st
}

// Subscribe registers fn for state changes (trip and reset). Callbacks run synchronously on the caller's
// goroutine and must not block. There is no unsubscribe: a subscriber that stops goes inert itself.
func (k *KillSwitch) Subscribe(fn func(KillSwitchState)) {
	if k == nil || fn == nil {
		return
	}
	k.mu.Lock()
	k.subs = append(k.subs, fn)
	k.mu.Unlock()
}
