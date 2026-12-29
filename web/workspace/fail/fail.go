// Package fail is the error vocabulary of the workspace services. A service names what went wrong with
// a Kind; the Web adapters in web/dev map the Kind to their transport's error shape.
package fail

import (
	"regexp"
	"strings"
)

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
	// KindForbidden is a request the server's switches refuse.
	KindForbidden
	// KindFailed is an internal failure of the named Stage.
	KindFailed
)

// Error is a failure of a workspace service call; Field names the offending argument when there is one.
type Error struct {
	Kind Kind
	// Stage names the step that failed; adapters default it from the Kind.
	Stage         string
	Field, Reason string
	// Status is an explicit HTTP-like status; zero lets the adapter derive it from Kind.
	Status int
	// Fields maps form field keys to a short machine reason (invalid, required, conflict...).
	Fields map[string]string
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

// Failed is an internal failure of a stage.
func Failed(stage, field, reason string) *Error {
	return &Error{Kind: KindFailed, Stage: stage, Field: field, Reason: reason}
}

// WithStatus builds a failure that keeps an explicit HTTP status; the Kind follows from the status.
func WithStatus(status int, reason string) *Error {
	kind := KindFailed
	switch {
	case status == 403:
		kind = KindForbidden
	case status == 404:
		kind = KindNotFound
	case status == 409:
		kind = KindConflict
	case status == 503:
		kind = KindUnavailable
	case status >= 400 && status < 500:
		kind = KindInvalid
	}
	return &Error{Kind: kind, Stage: "request", Reason: reason, Status: status}
}

// New returns a failure with an explicit status and message.
func New(status int, msg string) *Error { return WithStatus(status, msg) }

// WithFields returns a failure that also carries per-field reasons.
func WithFields(status int, msg string, fields map[string]string) *Error {
	e := WithStatus(status, msg)
	e.Fields = fields
	return e
}

// Bounded cuts a diagnostic message to its first line of at most 240 characters.
func Bounded(message string) string {
	line, _, _ := strings.Cut(message, "\n")
	runes := []rune(line)
	return string(runes[:min(240, len(runes))])
}

// stackFrame is one line of the call stack that errs.Error.Error() appends to its message.
var stackFrame = regexp.MustCompile(`(?m)\n?^ {2}at .+:\d+ \S+$`)

// StripStack removes call stack lines from a message shown to a user; the full error stays in the logs.
func StripStack(message string) string {
	if !strings.Contains(message, "  at ") {
		return message
	}
	return strings.TrimSpace(stackFrame.ReplaceAllString(message, ""))
}
