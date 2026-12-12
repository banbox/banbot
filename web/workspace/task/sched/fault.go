package sched

import "errors"

// Fault kinds a caller maps to its transport status.
var (
	ErrNotFound    = errors.New("not found")
	ErrConflict    = errors.New("conflict")
	ErrInvalid     = errors.New("invalid")
	ErrBusy        = errors.New("busy")
	ErrUnavailable = errors.New("unavailable")
)

// Fault is a classified failure with a client-safe message.
type Fault struct {
	Kind error
	Msg  string
}

func (f *Fault) Error() string { return f.Msg }
func (f *Fault) Unwrap() error { return f.Kind }
