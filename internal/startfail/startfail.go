// Package startfail gives the refusals that stop a run at start a stable reason code and structured fields, so
// that whoever runs the process words them without reading the message. It is additive: the error text, its
// class and its exit status stay as they are.
package startfail

import (
	"errors"
	"maps"
)

// Error is an error with the reason it refuses a start for.
type Error struct {
	Reason string
	Params map[string]any
	Err    error
}

func (e *Error) Error() string { return e.Err.Error() }
func (e *Error) Unwrap() error { return e.Err }

// Refuse attaches reason and params to err.
func Refuse(err error, reason string, params map[string]any) error {
	if err == nil {
		return nil
	}
	return &Error{Reason: reason, Params: params, Err: err}
}

// Refusal is an error that states its own reason.
type Refusal interface {
	error
	StartRefusal() (reason string, params map[string]any)
}

// sentinel is a sentinel error that states its reason.
type sentinel struct{ reason, text string }

// Sentinel is errors.New for a sentinel that refuses a start for reason.
func Sentinel(reason, text string) error { return &sentinel{reason, text} }

func (s *sentinel) Error() string                          { return s.text }
func (s *sentinel) StartRefusal() (string, map[string]any) { return s.reason, nil }

// Of is the reason and fields of err, "" when it names none: an explicit Refuse first, then an error that states
// its own.
func Of(err error) (string, map[string]any) {
	var explicit *Error
	if errors.As(err, &explicit) {
		return explicit.Reason, maps.Clone(explicit.Params)
	}
	var typed Refusal
	if errors.As(err, &typed) {
		return typed.StartRefusal()
	}
	return "", nil
}
