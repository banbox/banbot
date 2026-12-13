// Package shutdown is the one ordered shutdown mechanism of a Runtime: a LIFO hook stack that runs once, passes a
// context to every hook, joins their errors and never lets one failing hook skip the rest.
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
}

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
