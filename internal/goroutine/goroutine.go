// Package goroutine is the one launcher of background goroutines: a panic in a goroutine started here is recovered,
// logged with its name and stack, and reported to the owner of the run instead of killing the process silently or
// vanishing.
package goroutine

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Sink receives the panic of a goroutine started by Go. The owner of the run (core.State of a Runtime) binds one
// to its context with WithSink; in live and dry-run mode it stops that runtime with the error, in backtest the run
// returns it.
type Sink func(name string, err error)

type sinkKey struct{}

// WithSink returns a context whose goroutines started through Go report their panics to sink.
func WithSink(ctx context.Context, sink Sink) context.Context {
	return context.WithValue(ctx, sinkKey{}, sink)
}

// SinkOf returns the sink bound to ctx, or nil.
func SinkOf(ctx context.Context) Sink {
	if ctx == nil {
		return nil
	}
	sink, _ := ctx.Value(sinkKey{}).(Sink)
	return sink
}

// PanicError is the error a recovered goroutine panic is reported as.
type PanicError struct {
	Name  string
	Value any
	Stack []byte
}

func (e *PanicError) Error() string { return fmt.Sprintf("goroutine %q panicked: %v", e.Name, e.Value) }

// Unwrap exposes a panic value that is itself an error.
func (e *PanicError) Unwrap() error {
	err, _ := e.Value.(error)
	return err
}

// IsPanic reports whether err is or wraps a goroutine PanicError.
func IsPanic(err error) bool {
	var pe *PanicError
	return errors.As(err, &pe)
}

// Go runs fn in a new goroutine that never lets a panic pass silently: the panic is recovered, logged with the
// goroutine's name and stack, and reported to the sink bound to ctx. Without a sink (an owner-less tool or
// web helper) the log line is the whole report. Use it for long-lived workers; per-bar code does not spawn.
func Go(ctx context.Context, name string, fn func()) {
	sink := SinkOf(ctx)
	go func() {
		defer report(sink, name)
		fn()
	}()
}

// Detached is Go for goroutines that have no context to carry an owner: the panic is logged, never swallowed
// silently, and nothing is stopped.
func Detached(name string, fn func()) {
	go func() {
		defer report(nil, name)
		fn()
	}()
}

// Guard recovers a panic of the calling goroutine and reports it like Go does. It is for the few goroutines that
// cannot be started through Go (they are started by the standard library or a third party).
func Guard(ctx context.Context, name string) {
	if value := recover(); value != nil {
		deliver(SinkOf(ctx), name, value)
	}
}

func report(sink Sink, name string) {
	if value := recover(); value != nil {
		deliver(sink, name, value)
	}
}

func deliver(sink Sink, name string, value any) {
	err := Panicked(name, value)
	if sink != nil {
		sink(name, err)
	}
}

// Panicked logs a recovered panic value with the goroutine name and the current stack and returns it as an error.
// It is for join-scoped goroutines that hand the failure to their joiner instead of a sink; call it from the
// deferred function that recovered.
func Panicked(name string, value any) *PanicError {
	err := &PanicError{Name: name, Value: value, Stack: debug.Stack()}
	log.Error("goroutine panic", zap.String("goroutine", name), zap.Any("panic", value), zap.ByteString("stack", err.Stack))
	return err
}

// Capture is deferred by a join-scoped goroutine: a panic becomes *errp (and a log line) so the joiner returns it.
func Capture(name string, errp *error) {
	if value := recover(); value != nil {
		*errp = Panicked(name, value)
	}
}
