// Package fail is the error vocabulary of the workspace services. A service names what went wrong with
// a Kind; the Web adapters in web/dev map the Kind to their transport's error shape.
package fail

import "strings"

// Kind classifies a failure.
type Kind int

const (
	// KindInvalid is a bad argument.
	KindInvalid Kind = iota + 1
	// KindNotFound names something that does not exist.
	KindNotFound
	// KindUnavailable means the runtime cannot serve the request now.
	KindUnavailable
	// KindConflict is a request that collides with running work or an earlier submission.
	KindConflict
	// KindBusy is a request that should be retried later.
	KindBusy
	// KindFailed is an internal failure of the named Stage.
	KindFailed
)

// Error is a failure of a workspace service call; Field names the offending argument when there is one.
type Error struct {
	Kind Kind
	// Stage names the step that failed; adapters default it from the Kind.
	Stage         string
	Field, Reason string
}

func (e *Error) Error() string { return e.Reason }

// Invalid is a bad argument.
func Invalid(field, reason string) *Error {
	return &Error{Kind: KindInvalid, Field: field, Reason: reason}
}

// NotFound names a missing thing.
func NotFound(field, reason string) *Error {
	return &Error{Kind: KindNotFound, Field: field, Reason: reason}
}

// Unavailable is a runtime that cannot serve the request.
func Unavailable(reason string) *Error { return &Error{Kind: KindUnavailable, Reason: reason} }

// Conflict is a request that collides with running work.
func Conflict(field, reason string) *Error {
	return &Error{Kind: KindConflict, Field: field, Reason: reason}
}

// Failed is an internal failure of a stage.
func Failed(stage, field, reason string) *Error {
	return &Error{Kind: KindFailed, Stage: stage, Field: field, Reason: reason}
}

// Bounded cuts a diagnostic message to its first line of at most 240 characters.
func Bounded(message string) string {
	line, _, _ := strings.Cut(message, "\n")
	runes := []rune(line)
	return string(runes[:min(240, len(runes))])
}
