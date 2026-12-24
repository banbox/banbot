package mcp

import (
	"context"
	"encoding/json"
	"time"
)

// CallInfo describes one finished tool call to an observer.
type CallInfo struct {
	// Name is the requested name, as the client sent it; Known says it names a registered tool,
	// whose level is then Level.
	Name  string
	Known bool
	Level Level
	// Args are the raw arguments, for redacting echoes of them from Failure; an observer must not keep them.
	Args json.RawMessage
	// Failure is nil for a successful call.
	Failure  *ToolError
	Start    time.Time
	Duration time.Duration
}

// CallObserver is told about every call after it finished, on the caller's goroutine: it must not block.
type CallObserver func(ctx context.Context, call CallInfo)

// SetCallObserver observes the calls of this registry; set it before the registry is shared.
func (r *Registry) SetCallObserver(observe CallObserver) { r.observe = observe }

// notify reports one call; a failing observer never reaches the call it observes.
func (r *Registry) notify(ctx context.Context, name string, args json.RawMessage, failure *ToolError, returned bool, start time.Time) {
	defer func() { _ = recover() }()
	if !returned {
		failure = &ToolError{Code: CodeInternal, Stage: "execution", Reason: "operation failed"}
	}
	tool, known := r.tools[name]
	r.observe(ctx, CallInfo{Name: name, Known: known, Level: tool.Level, Args: args, Failure: failure,
		Start: start, Duration: time.Since(start)})
}
