package dev

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

type mcpSubmission struct {
	mode, key, digest string
}

func newMCPSubmission(mode, key string, input any) (*mcpSubmission, error) {
	if strings.TrimSpace(key) == "" || len(key) > 128 {
		return nil, &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "idempotency_key", Reason: "expected a nonempty key of at most 128 bytes"}
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	return &mcpSubmission{mode: mode, key: key, digest: fmt.Sprintf("%x", sha256.Sum256(raw))}, nil
}

func (s *mcpSubmission) begin(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	if err := tasks.EnsureStatusLog(ctx, db); err != nil {
		return nil, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	// The first statements acquire the SQLite writer lock before reading
	// the key, including when multiple processes submit to one data dir.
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

func (s *mcpSubmission) lookup(ctx context.Context, tx *sql.Tx) (*ormu.Task, error) {
	var id sql.NullInt64
	var digest string
	if err := tx.QueryRowContext(ctx, `SELECT digest, task_id FROM dev_mcp_submission
		WHERE mode = ? AND key = ?`, s.mode, s.key).Scan(&digest, &id); err != nil {
		return nil, err
	}
	if digest != s.digest {
		return nil, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "idempotency_key", Reason: "key already used with different arguments"}
	}
	if !id.Valid {
		return nil, nil
	}
	task, err := ormu.New(tx).GetTask(ctx, id.Int64)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "idempotency_key", Reason: fmt.Sprintf("original task %d was removed", id.Int64)}
	}
	return task, err
}

func (s *mcpSubmission) finish(ctx context.Context, tx *sql.Tx, id int64) error {
	if _, err := tx.ExecContext(ctx, `UPDATE dev_mcp_submission SET task_id = ?
		WHERE mode = ? AND key = ?`, id, s.mode, s.key); err != nil {
		return err
	}
	return tx.Commit()
}
