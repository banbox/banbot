package orm

import (
	"errors"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// ErrKind classifies a database failure independently of the engine. The kinds are also the sentinels of
// errors.Is: errors.Is(err, orm.ErrNotFound) holds for every error chain that carries a *DBError of that kind.
// Driver errors are mapped to kinds by the Backend implementations (orm/storage), never by the callers.
type ErrKind uint8

const (
	// ErrBackend is any engine failure without a more specific kind (connection, execution, read).
	ErrBackend ErrKind = iota + 1
	// ErrNotFound is a read that matched no row where one was required.
	ErrNotFound
	// ErrConflict is a duplicate key / existing object (unique violation, duplicate column).
	ErrConflict
	// ErrNotVisible is a write-then-read whose effect did not become readable before the deadline: the write
	// may still land, so callers keep their recovery markers and never act destructively on it.
	ErrNotVisible
	// ErrSchema is a missing or mismatching table/column.
	ErrSchema
	// ErrCanceled is a canceled or expired caller context.
	ErrCanceled
	// ErrReadOnly is a write, schema change or migration attempted through a read-only Storage.
	ErrReadOnly
	// ErrMigrationRequired is a schema setup that would run destructive migration steps without the explicit
	// database.migrate opt-in (see storage.Storage.EnsureSchema).
	ErrMigrationRequired
)

var kindNames = [...]string{"", "backend", "not found", "conflict", "not visible yet", "schema", "canceled", "read only", "migration required"}

// Error makes the kind usable as an errors.Is sentinel.
func (k ErrKind) Error() string {
	if int(k) < len(kindNames) {
		return "db " + kindNames[k]
	}
	return "db error"
}

// DBError is the typed database error: Kind says what happened, Code is the user-facing core.ErrDb* code,
// Op names the failed operation (optional) and Retry marks a transient failure worth retrying. Its message is
// the wrapped error's message, so wrapping never changes what users read.
type DBError struct {
	Kind  ErrKind
	Code  int
	Op    string
	Retry bool
	Err   error
}

func (e *DBError) Error() string {
	if e == nil || e.Err == nil {
		return ""
	}
	return e.Err.Error()
}

func (e *DBError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches the kind sentinels (errors.Is(err, orm.ErrNotVisible)).
func (e *DBError) Is(target error) bool {
	k, ok := target.(ErrKind)
	return ok && e != nil && k == e.Kind
}

// DBErrorf is NewDBError for a message-only failure.
func DBErrorf(kind ErrKind, code int, format string, a ...any) *errs.Error {
	return errs.New(code, &DBError{Kind: kind, Code: code, Err: fmt.Errorf(format, a...)})
}

// ReadOnlyErr is the rejection of an operation that would write through a read-only Storage.
func ReadOnlyErr(op string) *errs.Error {
	return errs.New(core.ErrDbExecFail, &DBError{Kind: ErrReadOnly, Code: core.ErrDbExecFail, Op: op,
		Err: fmt.Errorf("storage is read-only: %s refused", op)})
}

// ReadOnlyError is ReadOnlyErr for functions returning error (a nil-safe interface value).
func ReadOnlyError(op string) error {
	return errs.New(core.ErrDbExecFail, &DBError{Kind: ErrReadOnly, Code: core.ErrDbExecFail, Op: op,
		Err: fmt.Errorf("storage is read-only: %s refused", op)})
}

// NotVisibleErr is the visibility-timeout error of a WAL write-then-read (core.ErrDbReadFail).
func NotVisibleErr(format string, a ...any) *errs.Error {
	return DBErrorf(ErrNotVisible, core.ErrDbReadFail, format, a...)
}

// NotVisibleError is NotVisibleErr for functions returning error (a nil-safe interface value).
func NotVisibleError(format string, a ...any) error {
	return errs.New(core.ErrDbReadFail, &DBError{Kind: ErrNotVisible, Code: core.ErrDbReadFail, Err: fmt.Errorf(format, a...)})
}

// NotVisibleTimeoutError is NotVisibleTimeoutErr for functions returning error.
func NotVisibleTimeoutError(format string, a ...any) error {
	return errs.New(core.ErrTimeout, &DBError{Kind: ErrNotVisible, Code: core.ErrTimeout, Err: fmt.Errorf(format, a...)})
}

// NotVisibleTimeoutErr is NotVisibleErr with the generic timeout code (core.ErrTimeout).
func NotVisibleTimeoutErr(format string, a ...any) *errs.Error {
	return DBErrorf(ErrNotVisible, core.ErrTimeout, format, a...)
}

// KindOf returns the kind carried by err's chain (0 when it carries none).
func KindOf(err error) ErrKind {
	var de *DBError
	if errors.As(err, &de) && de != nil {
		return de.Kind
	}
	return 0
}

// IsRetryable reports a transient failure (the chain carries a *DBError marked Retry).
func IsRetryable(err error) bool {
	var de *DBError
	return errors.As(err, &de) && de != nil && de.Retry
}
