package task

import (
	"context"
	"database/sql"
	"strings"
)

// legacyFlag reports whether name is a long flag older web/dev versions persisted with a single dash.
func legacyFlag(name string) bool {
	switch name {
	case "out", "prg", "no-default", "config", "separate", "datadir":
		return true
	}
	return false
}

// NormalizeArgs rewrites the single-dash long flags of a stored backtest command line to the
// double-dash form. Text that already uses `--` and values are left untouched, so the rewrite is
// idempotent.
func NormalizeArgs(args string) string {
	parts := strings.Split(args, " ")
	for i, part := range parts {
		if len(part) < 3 || part[0] != '-' || part[1] == '-' {
			continue
		}
		name, _, _ := strings.Cut(part[1:], "=")
		if legacyFlag(name) {
			parts[i] = "-" + part
		}
	}
	return strings.Join(parts, " ")
}

// MigrateLegacyArgs rewrites the single-dash args of stored backtest task rows to the `--` form.
// It returns the number of rewritten rows and is safe to run on every start.
func MigrateLegacyArgs(ctx context.Context, db *sql.DB) (int, error) {
	rows, err := db.QueryContext(ctx, `SELECT id, COALESCE(args,'') FROM task WHERE mode='backtest' AND args LIKE '%-%'`)
	if err != nil {
		return 0, err
	}
	type change struct {
		id   int64
		args string
	}
	var changes []change
	for rows.Next() {
		var id int64
		var args string
		if err := rows.Scan(&id, &args); err != nil {
			rows.Close()
			return 0, err
		}
		if next := NormalizeArgs(args); next != args {
			changes = append(changes, change{id, next})
		}
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	if err := rows.Err(); err != nil || len(changes) == 0 {
		return 0, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	for _, item := range changes {
		if _, err := tx.ExecContext(ctx, `UPDATE task SET args=? WHERE id=? AND mode='backtest'`, item.args, item.id); err != nil {
			return 0, err
		}
	}
	return len(changes), tx.Commit()
}
