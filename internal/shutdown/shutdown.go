// Package shutdown is the one ordered shutdown mechanism of a Runtime: a LIFO hook stack that runs once, passes a
// context to every hook, joins their errors and never lets one failing hook skip the rest. A second phase on the
// same stack holds join hooks (waits for goroutines) that run after every close hook, once the owner calls Join.
package shutdown

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Hook releases one resource. It must return promptly once ctx is done.
type Hook func(ctx context.Context) error

// Stack collects hooks and runs them in reverse registration order, so a resource is released before the ones it
// was built on. The zero value is ready to use.
type Stack struct {
	mu      sync.Mutex
	hooks   []Hook
	started bool
	done    bool
	ctx     context.Context

	// join phase: hooks that wait for goroutines. They run in Join, after Run, LIFO.
	joins      []Hook
	joinCtx    context.Context
	joinState  joinState
	joinNotify chan struct{} // closed and replaced whenever a hook is added while Join drains
}

type joinState uint8

const (
	joinPending joinState = iota
	joinRunning
	joinFinished
)

// Add registers a hook. A hook added while Run is draining joins the drain; one added after Run finished runs
// immediately so cleanup cannot be silently lost, and its error is returned.
func (s *Stack) Add(h Hook) error {
	if s == nil || h == nil {
		return nil
	}
	s.mu.Lock()
	if s.done {
		ctx := s.ctx
		s.mu.Unlock()
		return call(ctx, h)
	}
	s.hooks = append(s.hooks, h)
	s.mu.Unlock()
	return nil
}

// AddFunc registers a hook that needs neither the context nor an error result.
func (s *Stack) AddFunc(f func()) error {
	if f == nil {
		return nil
	}
	return s.Add(func(context.Context) error { f(); return nil })
}

// Run executes every hook once (ctx must be non-nil), last registered first, and returns their errors joined. Only the first call runs
// hooks; later and concurrent calls return nil at once, so a hook may re-enter Run without deadlocking. A hook
// that panics or fails is recorded and the remaining hooks still run.
func (s *Stack) Run(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return nil
	}
	s.started = true
	s.ctx = ctx
	s.mu.Unlock()
	var errList []error
	for {
		s.mu.Lock()
		n := len(s.hooks)
		if n == 0 {
			s.done = true
			s.mu.Unlock()
			return errors.Join(errList...)
		}
		h := s.hooks[n-1]
		s.hooks[n-1] = nil
		s.hooks = s.hooks[:n-1]
		s.mu.Unlock()
		if err := call(ctx, h); err != nil {
			errList = append(errList, err)
		}
	}
}

// Started reports whether Run has been called.
func (s *Stack) Started() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started
}

func call(ctx context.Context, h Hook) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("shutdown hook panic: %v", r)
		}
	}()
	return h(ctx)
}

// TryAddJoin registers a join hook. It reports false, without running h, once Join has finished, so the caller
// can decide when the late hook runs. A hook added while Join drains is picked up by that drain.
func (s *Stack) TryAddJoin(h Hook) bool {
	if s == nil || h == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.joinState == joinFinished {
		return false
	}
	s.joins = append(s.joins, h)
	if s.joinState == joinRunning && s.joinNotify != nil {
		close(s.joinNotify)
		s.joinNotify = make(chan struct{})
	}
	return true
}

// AddJoin is TryAddJoin that runs a hook arriving after Join finished immediately and returns its error.
func (s *Stack) AddJoin(h Hook) error {
	if s.TryAddJoin(h) || h == nil {
		return nil
	}
	s.mu.Lock()
	ctx := s.joinCtx
	s.mu.Unlock()
	return call(ctx, h)
}

// Join is the second shutdown phase: it runs the join hooks (last registered first, each once) until none are
// left and drained is closed, then marks the phase finished. Hooks added meanwhile join the drain; a nil drained
// means there is nothing else to wait for. ctx bounds the wait on drained: once it is done Join stops waiting for
// it, still runs the queued hooks (which receive ctx) and includes ctx.Err() in the result. Only the first call
// runs anything; later calls return nil at once. Run should have returned before Join so close hooks precede joins.
func (s *Stack) Join(ctx context.Context, drained <-chan struct{}) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.joinState != joinPending {
		s.mu.Unlock()
		return nil
	}
	s.joinState = joinRunning
	s.joinCtx = ctx
	s.joinNotify = make(chan struct{})
	s.mu.Unlock()
	var errList []error
	for {
		s.mu.Lock()
		if n := len(s.joins); n > 0 {
			h := s.joins[n-1]
			s.joins[n-1] = nil
			s.joins = s.joins[:n-1]
			s.mu.Unlock()
			if err := call(ctx, h); err != nil {
				errList = append(errList, err)
			}
			continue
		}
		if drained == nil {
			s.joinState = joinFinished
			s.joinNotify = nil
			s.mu.Unlock()
			return errors.Join(errList...)
		}
		notify := s.joinNotify
		s.mu.Unlock()
		select {
		case <-drained:
			drained = nil
		case <-notify:
		case <-ctx.Done():
			errList = append(errList, ctx.Err())
			drained = nil
		}
	}
}
