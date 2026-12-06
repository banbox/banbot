package core

import (
	"sync"
	"sync/atomic"
	"time"
)

// Kill switch: one process-wide flag that every write path reads before it
// acts on a real account (approvals, remote commands, script intents, MCP
// writes). Tripping it must stop new Agent-driven writes immediately; it never
// closes positions by itself. Persistence across restarts is the caller's job
// (the approval ledger restores it at startup with TripKillSwitch).

// KillSwitchState is a snapshot of the switch.
type KillSwitchState struct {
	On     bool   `json:"on"`
	Reason string `json:"reason,omitempty"`
	By     string `json:"by,omitempty"`
	AtMS   int64  `json:"at_ms,omitempty"`
}

var (
	killOn    atomic.Bool
	killMu    sync.RWMutex
	killState KillSwitchState
	killSubs  []func(KillSwitchState)
)

// KillSwitchTripped reports whether Agent-driven real-account writes are stopped.
func KillSwitchTripped() bool { return killOn.Load() }

// KillSwitch returns the current state.
func KillSwitch() KillSwitchState {
	killMu.RLock()
	defer killMu.RUnlock()
	return killState
}

// TripKillSwitch stops Agent-driven writes. Repeated calls keep the first
// reason and time but still notify subscribers of the new cause.
func TripKillSwitch(reason, by string) KillSwitchState {
	killMu.Lock()
	if !killState.On {
		killState = KillSwitchState{On: true, Reason: reason, By: by, AtMS: time.Now().UnixMilli()}
	}
	st := killState
	subs := append([]func(KillSwitchState){}, killSubs...)
	killOn.Store(true)
	killMu.Unlock()
	for _, fn := range subs {
		fn(st)
	}
	return st
}

// ResetKillSwitch re-enables writes. Only a human-authenticated path may call it.
func ResetKillSwitch(by string) KillSwitchState {
	killMu.Lock()
	killState = KillSwitchState{On: false, By: by, AtMS: time.Now().UnixMilli()}
	st := killState
	subs := append([]func(KillSwitchState){}, killSubs...)
	killOn.Store(false)
	killMu.Unlock()
	for _, fn := range subs {
		fn(st)
	}
	return st
}

// OnKillSwitch subscribes to state changes (trip and reset). Callbacks run
// synchronously on the caller's goroutine and must not block.
func OnKillSwitch(fn func(KillSwitchState)) {
	if fn == nil {
		return
	}
	killMu.Lock()
	killSubs = append(killSubs, fn)
	killMu.Unlock()
}
