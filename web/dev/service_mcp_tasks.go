package dev

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

// mcpSubmission is the MCP view of an idempotent submission; the key store lives in the workspace.
type mcpSubmission struct{ sub *tasks.Submission }

func newMCPSubmission(mode, key string, input any) (*mcpSubmission, error) {
	if strings.TrimSpace(key) == "" || len(key) > 128 {
		return nil, &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "idempotency_key", Reason: "expected a nonempty key of at most 128 bytes"}
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	return &mcpSubmission{sub: tasks.NewSubmission(mode, key, raw)}, nil
}

func (s *mcpSubmission) begin(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	return s.sub.Begin(ctx, db)
}

func (s *mcpSubmission) lookup(ctx context.Context, tx *sql.Tx) (*ormu.Task, error) {
	task, err := s.sub.Lookup(ctx, tx)
	return task, mcpSubmissionError(err)
}

// mcpSubmissionError maps idempotency-key failures to tool errors; other errors pass through.
func mcpSubmissionError(err error) error {
	switch {
	case errors.Is(err, tasks.ErrKeyReused):
		return &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "idempotency_key", Reason: "key already used with different arguments"}
	case errors.Is(err, tasks.ErrOriginalRemoved):
		return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "idempotency_key", Reason: err.Error()}
	}
	return err
}

func (s *mcpSubmission) finish(ctx context.Context, tx *sql.Tx, id int64) error {
	return s.sub.Finish(ctx, tx, id)
}
