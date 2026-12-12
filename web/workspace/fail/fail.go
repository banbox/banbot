// Package fail is the transport-free error of the workspace packages: an HTTP-like status, a message and
// optionally the form fields at fault. web/dev maps it onto the shared API error of every entry point.
package fail

import "fmt"

// Error is a failed workspace operation.
type Error struct {
	Status int
	Msg    string
	// Field names the failing input field.
	Field string
	// Fields maps form field keys to a short machine reason (invalid, required, conflict...).
	Fields map[string]string
}

func (e *Error) Error() string { return e.Msg }

// New returns an error with status and message.
func New(status int, msg string) *Error { return &Error{Status: status, Msg: msg} }

// Newf formats the message.
func Newf(status int, format string, args ...any) *Error {
	return &Error{Status: status, Msg: fmt.Sprintf(format, args...)}
}

// WithFields returns an error that also carries per-field reasons.
func WithFields(status int, msg string, fields map[string]string) *Error {
	return &Error{Status: status, Msg: msg, Fields: fields}
}
