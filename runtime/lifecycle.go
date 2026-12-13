package runtime

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/rpc"
)

type closePhase uint8

const (
	closeOpen closePhase = iota
	closeStopping
	closeWaiting
	closeResetting
	closeClosed
)

// closeAction tells Runtime.Close what the caller does after the state machine has decided under its lock.
type closeAction uint8

const (
	closeReturn   closeAction = iota // nothing to do: a request was recorded, or a callback lease is held
	closeRunSync                     // this caller owns the close and runs it inline
	closeRunAsync                    // this caller owns the close; cancel now, finish on a goroutine
	closeAwait                       // another owner is closing: wait for its done channel
)

// lifecycle is the stop/close state machine of a Runtime: close phase, stop ownership, OnCloseWait
// registrations, scheduler-stop bookkeeping and the callback admission lease counter. It holds no reference to
// the Runtime; the Runtime performs the effects (cancel, scheduler stop, state reset) the transitions ask for.
// The zero value is open and ready.
type lifecycle struct {
	mu         sync.Mutex
	done       chan struct{}
	waiters    []func()
	waitNotify chan struct{}
	phase      closePhase
	// stopActive: a Stop owner is running the synchronous stop hooks; stopDone closes when it returns.
	stopActive bool
	stopDone   chan struct{}
	// closeRequested: Close was called while Stop was active; the stop owner promotes it in endStop.
	closeRequested bool
	// scheduler stop: schedStop is the context the scheduler publishes when its jobs have drained.
	schedStop     context.Context
	schedStopping bool
	schedStopped  bool

	activeCallbacks atomic.Int64
	callbackWait    sync.WaitGroup
}

func (l *lifecycle) ensureDoneLocked() {
	if l.done == nil {
		l.done = make(chan struct{})
	}
}

// admit takes a callback lease unless the runtime is closing; cancelled is evaluated under the lock.
func (l *lifecycle) admit(cancelled func() bool) bool {
	l.mu.Lock()
	if l.phase != closeOpen || cancelled != nil && cancelled() {
		l.mu.Unlock()
		return false
	}
	l.activeCallbacks.Add(1)
	l.callbackWait.Add(1)
	l.mu.Unlock()
	return true
}

func (l *lifecycle) release() {
	l.activeCallbacks.Add(-1)
	l.callbackWait.Done()
}

func (l *lifecycle) hasCallbacks() bool { return l.activeCallbacks.Load() > 0 }

// addWaiter queues an owner-side join hook. When the close has progressed too far to queue it, the returned
// function runs the hook (after waiting for the reset to finish when one is in progress).
func (l *lifecycle) addWaiter(call func()) (runNow func()) {
	l.mu.Lock()
	switch l.phase {
	case closeOpen, closeStopping, closeWaiting:
		l.waiters = append(l.waiters, call)
		if l.phase == closeWaiting {
			// wake the close owner so it runs the new hook
			if l.waitNotify == nil {
				l.waitNotify = make(chan struct{})
			}
			close(l.waitNotify)
			l.waitNotify = make(chan struct{})
		}
		l.mu.Unlock()
		return nil
	case closeResetting:
		done := l.done
		l.mu.Unlock()
		return func() {
			if done != nil {
				<-done
			}
			call()
		}
	default:
		l.mu.Unlock()
		return call
	}
}

// beginStop makes the caller the stop owner; false when a Stop is already running.
func (l *lifecycle) beginStop() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopActive {
		return false
	}
	l.stopActive = true
	l.stopDone = make(chan struct{})
	return true
}

// endStop releases the stop owner. A Close request that arrived while the stop hooks were running is promoted
// here: takeClose reports that the caller must continue as the close owner.
func (l *lifecycle) endStop() (takeClose bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stopActive = false
	if done := l.stopDone; done != nil {
		close(done)
		l.stopDone = nil
	}
	if l.closeRequested && l.phase == closeOpen {
		l.ensureDoneLocked()
		l.phase = closeStopping
		return true
	}
	return false
}

// waitStop blocks while a Stop owner is still running its hooks.
func (l *lifecycle) waitStop() {
	l.mu.Lock()
	done, active := l.stopDone, l.stopActive
	l.mu.Unlock()
	if active && done != nil {
		<-done
	}
}

// beginClose decides what a Close call does. done is the channel to wait on for closeAwait.
func (l *lifecycle) beginClose() (action closeAction, done <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopActive {
		l.ensureDoneLocked()
		l.closeRequested = true
		return closeReturn, nil
	}
	switch l.phase {
	case closeOpen:
		l.ensureDoneLocked()
		l.phase = closeStopping
		if l.hasCallbacks() {
			return closeRunAsync, nil
		}
		return closeRunSync, nil
	case closeStopping, closeWaiting, closeResetting:
		// a callback lease means this call may come from the callback the owner is waiting for
		if l.hasCallbacks() {
			return closeReturn, nil
		}
	}
	return closeAwait, l.done
}

// joinDone is the channel Join waits on: nil before a close was requested.
func (l *lifecycle) joinDone() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.phase == closeOpen && !l.closeRequested {
		return nil
	}
	return l.done
}

// joinWaiters runs the OnCloseWait hooks until none are left and the scheduler has drained, then enters the
// resetting phase. Hooks registered while it runs are picked up through waitNotify.
func (l *lifecycle) joinWaiters() {
	l.mu.Lock()
	l.phase = closeWaiting
	if l.waitNotify == nil {
		l.waitNotify = make(chan struct{})
	}
	schedulerJoined := l.schedStop == nil
	l.mu.Unlock()
	for {
		l.mu.Lock()
		waiters := l.waiters
		l.waiters = nil
		l.mu.Unlock()
		for _, wait := range waiters {
			if wait != nil {
				wait()
			}
		}
		if len(waiters) > 0 {
			continue
		}
		l.mu.Lock()
		if len(l.waiters) > 0 {
			l.mu.Unlock()
			continue
		}
		if schedulerJoined {
			l.phase = closeResetting
			l.mu.Unlock()
			return
		}
		stop, notify := l.schedStop, l.waitNotify
		l.mu.Unlock()
		select {
		case <-stop.Done():
			schedulerJoined = true
		case <-notify:
		}
	}
}

// beginSchedulerStop claims the one scheduler stop; false when it was claimed or done already.
func (l *lifecycle) beginSchedulerStop() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.schedStopped || l.schedStopping {
		return false
	}
	l.schedStopping = true
	return true
}

func (l *lifecycle) endSchedulerStop(stop context.Context) {
	l.mu.Lock()
	l.schedStop = stop
	l.schedStopping = false
	l.schedStopped = true
	l.mu.Unlock()
}

// finish marks the close complete; false when it already was.
func (l *lifecycle) finish() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.phase == closeClosed {
		return false
	}
	l.ensureDoneLocked()
	l.closeRequested = false
	l.phase = closeClosed
	close(l.done)
	return true
}

// runtimeServices are the lazily created background services one Runtime owns. Each
// field is set on first use and cleared by the Runtime.OnClose hook that stops it, so
// the lifetime of every entry is the lifetime of the owning Runtime. The *Sink fields
// are test seams replacing the session/bansite connection.
type runtimeServices struct {
	mu           sync.Mutex
	hooks        *liveHooks
	perf         *perfTracker
	notifier     *Notifier
	notifierSink func(map[string]interface{})
	signalPusher *rpc.SignalPusher
	signalSink   func(*rpc.SignalOrderMsg) error
}
