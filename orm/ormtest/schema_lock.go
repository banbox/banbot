package ormtest

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
)

// schemaLockSession is a scripted advisory-lock session.
type SchemaLockSession struct {
	Calls     []string
	TryLocked bool
	LockErr   error
	Unlocked  bool
	UnlockErr error
	Destroyed *bool
}

func (s *SchemaLockSession) Exec(_ context.Context, sql string, _ ...any) error {
	s.Calls = append(s.Calls, sql)
	return s.LockErr
}

func (s *SchemaLockSession) QueryBool(_ context.Context, sql string, _ ...any) (bool, error) {
	s.Calls = append(s.Calls, sql)
	if strings.Contains(sql, "pg_advisory_unlock") {
		return s.Unlocked, s.UnlockErr
	}
	return s.TryLocked, nil
}

func (s *SchemaLockSession) Release(_ context.Context, destroy bool) {
	s.Calls = append(s.Calls, "release")
	s.Destroyed = &destroy
}

// schemaVersionRow / schemaVersionDB replay what `select max(version)` returns read after read.
type schemaVersionRow struct {
	version *int64
	err     error
}

func (r schemaVersionRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*dest[0].(**int64) = r.version
	return nil
}

type SchemaVersionDB struct {
	Reads []*int64 // the last entry repeats
	Err   error
	Calls int
}

func (db *SchemaVersionDB) QueryRow(context.Context, string, ...any) pgx.Row {
	idx := min(db.Calls, len(db.Reads)-1)
	db.Calls++
	if db.Err != nil {
		return schemaVersionRow{err: db.Err}
	}
	return schemaVersionRow{version: db.Reads[idx]}
}
