package task

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"

	"github.com/banbox/banbot/orm/ormu"
)

// Idempotent submissions: a client-chosen key and the digest of the request arguments map to the
// task the first request created.
var (
	// ErrKeyReused means the key was already used with different arguments.
	ErrKeyReused = errors.New("key already used with different arguments")
	// ErrOriginalRemoved means the task the key was bound to no longer exists.
	ErrOriginalRemoved = errors.New("original task was removed")
)

// RemovedError reports the ID of the removed task a key was bound to; it matches ErrOriginalRemoved.
type RemovedError struct{ ID int64 }

func (e *RemovedError) Error() string        { return fmt.Sprintf("original task %d was removed", e.ID) }
func (e *RemovedError) Is(target error) bool { return target == ErrOriginalRemoved }

// Submission is one idempotent submit request of a mode.
type Submission struct {
	mode, key, digest string
}

// NewSubmission binds a key to the JSON digest of the request arguments.
func NewSubmission(mode, key string, rawArgs []byte) *Submission {
	return &Submission{mode: mode, key: key, digest: fmt.Sprintf("%x", sha256.Sum256(rawArgs))}
}

// Begin opens the transaction of the submission and reserves its key. The first statements acquire
// the SQLite writer lock before the key is read, including when several processes submit to one
// data directory.
func (s *Submission) Begin(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	if err := EnsureStatusLog(ctx, db); err != nil {
		return nil, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS dev_mcp_submission (
		mode TEXT NOT NULL, key TEXT NOT NULL, digest TEXT NOT NULL, task_id INTEGER,
		PRIMARY KEY (mode, key))`)
	if err == nil {
		_, err = tx.ExecContext(ctx, `INSERT INTO dev_mcp_submission (mode, key, digest)
			VALUES (?, ?, ?) ON CONFLICT(mode, key) DO NOTHING`, s.mode, s.key, s.digest)
	}
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	return tx, nil
}

// Lookup returns the task an earlier request with the same key created, or nil when the key is new.
// Failures are ErrKeyReused and ErrOriginalRemoved (a *RemovedError).
func (s *Submission) Lookup(ctx context.Context, tx *sql.Tx) (*ormu.Task, error) {
	var id sql.NullInt64
	var digest string
	if err := tx.QueryRowContext(ctx, `SELECT digest, task_id FROM dev_mcp_submission
		WHERE mode = ? AND key = ?`, s.mode, s.key).Scan(&digest, &id); err != nil {
		return nil, err
	}
	if digest != s.digest {
		return nil, ErrKeyReused
	}
	if !id.Valid {
		return nil, nil
	}
	task, err := ormu.New(tx).GetTask(ctx, id.Int64)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &RemovedError{ID: id.Int64}
	}
	return task, err
}

// Finish binds the key to the created task and commits the transaction.
func (s *Submission) Finish(ctx context.Context, tx *sql.Tx, id int64) error {
	if _, err := tx.ExecContext(ctx, `UPDATE dev_mcp_submission SET task_id = ?
		WHERE mode = ? AND key = ?`, id, s.mode, s.key); err != nil {
		return err
	}
	return tx.Commit()
}
