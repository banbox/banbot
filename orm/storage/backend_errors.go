package storage

import (
	"context"
	"errors"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Driver errors become orm.ErrKind values here, in the Backend layer: each engine recognises its own failure
// shapes (SQLSTATEs on TimescaleDB, message markers on QuestDB's PG wire), everything above matches
// errors.Is(err, orm.ErrNotFound) and friends.

// classifyCommon holds the kinds both engines share: caller cancellation and "no rows".
func classifyCommon(err error) orm.ErrKind {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return orm.ErrCanceled
	case errors.Is(err, pgx.ErrNoRows):
		return orm.ErrNotFound
	}
	return 0
}

// ClassifyError maps a TimescaleDB driver error by SQLSTATE; 0 means unclassified.
func (*PgBackend) ClassifyError(err error) orm.ErrKind {
	if k := classifyCommon(err); k != 0 {
		return k
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return 0
	}
	switch pgErr.Code {
	case "23505": // unique_violation
		return orm.ErrConflict
	case "42P07", "42701", "42710": // duplicate table / column / object
		return orm.ErrConflict
	case "42P01", "42703", "3D000", "3F000": // undefined table / column, invalid catalog / schema
		return orm.ErrSchema
	case "57014": // query_canceled
		return orm.ErrCanceled
	}
	return 0
}

// ClassifyError maps a QuestDB error by its message: the server reports through the PG wire without stable
// SQLSTATEs.
func (*QuestBackend) ClassifyError(err error) orm.ErrKind {
	if k := classifyCommon(err); k != 0 {
		return k
	}
	if err == nil {
		return 0
	}
	msg := strings.ToLower(err.Error())
	switch {
	case IsQuestDuplicateColumnErr(err), strings.Contains(msg, "already exists"):
		return orm.ErrConflict
	case strings.Contains(msg, "table does not exist"), strings.Contains(msg, "invalid column"),
		strings.Contains(msg, "table not found"):
		return orm.ErrSchema
	}
	return 0
}

// classifyDriverError is the engine-independent entry for call sites that hold no Backend (package helpers,
// raw pool errors): the recognisers of both engines are disjoint, so the first hit wins.
func classifyDriverError(err error) orm.ErrKind {
	if k := (*PgBackend)(nil).ClassifyError(err); k != 0 {
		return k
	}
	return (*QuestBackend)(nil).ClassifyError(err)
}

// KindOf is the kind of err: the *orm.DBError in its chain, else the driver classification.
func KindOf(err error) orm.ErrKind {
	if k := orm.KindOf(err); k != 0 {
		return k
	}
	return classifyDriverError(err)
}

// IsNotFound reports a missing row (orm.ErrNotFound or a driver no-rows error).
func IsNotFound(err error) bool { return KindOf(err) == orm.ErrNotFound }

// IsNotVisible reports a write whose effect was not readable before the deadline.
func IsNotVisible(err error) bool { return KindOf(err) == orm.ErrNotVisible }

// IsConflict reports a duplicate key or already-existing object.
func IsConflict(err error) bool { return KindOf(err) == orm.ErrConflict }

// IsSchemaErr reports a missing or mismatching table/column.
func IsSchemaErr(err error) bool { return KindOf(err) == orm.ErrSchema }

// IsCanceled reports a canceled or expired caller context.
func IsCanceled(err error) bool { return KindOf(err) == orm.ErrCanceled }

// NewDbErr wraps a driver error as the public *errs.Error: a transient connection failure keeps its connection
// code, everything else the given code; the chain carries the typed *orm.DBError.
func NewDbErr(code int, err_ error) *errs.Error {
	var ee *errs.Error
	if errors.As(err_, &ee) {
		return ee
	}
	kind := KindOf(err_)
	if kind == 0 {
		kind = orm.ErrBackend
	}
	retry := false
	if isTransientDBConnError(err_) {
		code, retry = core.ErrDbConnFail, true
	} else if isDBNotExist(err_) {
		return errs.New(core.ErrDbConnFail, &orm.DBError{Kind: orm.ErrSchema, Code: core.ErrDbConnFail, Err: errors.New("db not exist")})
	}
	return errs.New(code, &orm.DBError{Kind: kind, Code: code, Retry: retry, Err: err_})
}

// isDBNotExist reports a connection to a database that does not exist (SQLSTATE 3D000).
func isDBNotExist(err error) bool {
	var connErr *pgconn.ConnectError
	return errors.As(err, &connErr) && strings.Contains(connErr.Error(), "SQLSTATE 3D000")
}
