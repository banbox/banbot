package sqlitex

import (
	"context"
	"database/sql"
	"errors"
	"time"

	sqlite3 "modernc.org/sqlite/lib"
)

// WithImmediateTx runs fn in a transaction that takes the write lock at its start, so that a read followed by a
// write cannot interleave with another writer of the file, in this process or another. A lock held by someone else
// is waited for up to timeout; fn may run again, after a rollback, when it meets one.
func WithImmediateTx(ctx context.Context, db *sql.DB, timeout time.Duration, fn func(*sql.Conn) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return retryBusy(ctx, 20*time.Millisecond, func() error {
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		if _, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			return err
		}
		if err = fn(conn); err == nil {
			_, err = conn.ExecContext(ctx, "COMMIT")
		}
		if err != nil {
			// the rollback must run even when ctx has ended, the connection goes back to the pool
			_, rbErr := conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
			return errors.Join(err, rbErr)
		}
		return nil
	})
}

// isBusy reports a lock held by another connection: SQLITE_BUSY, or SQLITE_LOCKED between the connections of a
// shared cache.
func isBusy(err error) bool {
	var coder errorCoder
	if !errors.As(err, &coder) {
		return false
	}
	code := coder.Code() & 0xff
	return code == sqlite3.SQLITE_BUSY || code == sqlite3.SQLITE_LOCKED
}
