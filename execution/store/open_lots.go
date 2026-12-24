package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// ReadOpenLots counts the lots with a position in the ledger file at path without opening the account: 0 when
// there is no ledger.
func ReadOpenLots(ctx context.Context, path string) (int, error) {
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	} else if err != nil {
		return 0, err
	}
	dbPath := filepath.ToSlash(filepath.Clean(path))
	if !strings.HasPrefix(dbPath, "/") {
		dbPath = "/" + dbPath
	}
	dsn := (&url.URL{Scheme: "file", Path: dbPath, RawQuery: url.Values{"mode": {"ro"}, "_pragma": {"busy_timeout(10000)"}}.Encode()}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var count int
	err = db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='exec_lot'").Scan(&count)
	if err == nil && count > 0 {
		err = db.QueryRowContext(ctx, "SELECT count(*) FROM exec_lot WHERE quantity<>0").Scan(&count)
	}
	if err != nil {
		return 0, fmt.Errorf("execution: read open lots of %s: %w", path, err)
	}
	return count, nil
}
