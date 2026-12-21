package storage

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

// The operations below back the interactive upgrade of a database that still has the v0.9 schema (entry's
// legacy upgrade guard): a backup before the destructive steps, or an empty database instead of them.

// CanBackup reports whether BackupDatabase supports the backend: TimescaleDB/PostgreSQL through pg_dump. QuestDB
// has no logical dump a client can run; its data directory has to be copied while the server is stopped.
func (s *Storage) CanBackup() bool { return s != nil && !s.QuestDB }

// BackupDatabase writes a pg_dump custom-format archive of the configured PostgreSQL/TimescaleDB database into
// dir and returns its path. pg_dump has to be on PATH. The password travels in PGPASSWORD, never on the command
// line. Restore with `pg_restore` (a TimescaleDB database needs `SELECT timescaledb_pre_restore()` first).
func BackupDatabase(ctx context.Context, dbCfg *config.DatabaseConfig, dir string) (string, error) {
	if dbCfg == nil {
		return "", fmt.Errorf("database config is missing")
	}
	conn, err := pgx.ParseConfig(NormalizeDatabaseURL(dbCfg.Url))
	if err != nil {
		return "", fmt.Errorf("parse database url: %w", err)
	}
	bin, err := exec.LookPath("pg_dump")
	if err != nil {
		return "", fmt.Errorf("pg_dump was not found on PATH: install the PostgreSQL client tools, or back the database up by other means")
	}
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	out := filepath.Join(dir, fmt.Sprintf("%s-%s.dump", safeFileName(conn.Database), time.Now().Format("20060102-150405")))
	args := []string{"-h", conn.Host, "-p", strconv.Itoa(int(conn.Port)), "-U", conn.User, "-d", conn.Database, "-Fc", "-f", out}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+conn.Password)
	if mode := conn.RuntimeParams["sslmode"]; mode != "" {
		cmd.Env = append(cmd.Env, "PGSSLMODE="+mode)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err = cmd.Run(); err != nil {
		_ = os.Remove(out)
		return "", fmt.Errorf("pg_dump failed: %w: %s", err, firstLines(stderr.String(), 3))
	}
	info, err := os.Stat(out)
	if err != nil || info.Size() == 0 {
		return "", fmt.Errorf("pg_dump wrote no data to %s", out)
	}
	return out, nil
}

func safeFileName(name string) string {
	name = strings.Map(func(r rune) rune {
		if r == '-' || r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' {
			return r
		}
		return '_'
	}, name)
	if name == "" {
		return "database"
	}
	return name
}

func firstLines(text string, n int) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if len(lines) > n {
		lines = lines[:n]
	}
	return strings.Join(lines, " | ")
}

// ResetDatabase empties the configured database so the next EnsureSchema creates the current schema from
// scratch. QuestDB: every table is dropped. PostgreSQL/TimescaleDB: the database is dropped and created again
// through the `postgres` maintenance database; without the right to do that, every object the configured user
// owns is dropped instead. Nothing is recoverable afterwards: the caller confirms with the user first.
func ResetDatabase(ctx context.Context, dbCfg *config.DatabaseConfig, dataDir string) *errs.Error {
	st, err := OpenStorage(ctx, dbCfg, dataDir)
	if err != nil {
		return err
	}
	if st.QuestDB {
		defer st.Close()
		return st.dropAllQuestTables(ctx)
	}
	st.Close() // DROP DATABASE needs no other session of ours on it
	conn, parseErr := pgx.ParseConfig(NormalizeDatabaseURL(dbCfg.Url))
	if parseErr != nil {
		return errs.New(core.ErrBadConfig, parseErr)
	}
	name := conn.Database
	if dropErr := recreateDatabase(ctx, conn.Copy(), name); dropErr == nil {
		return nil
	} else if ownedErr := dropOwnedObjects(ctx, conn.Copy()); ownedErr != nil {
		return errs.NewMsg(core.ErrDbExecFail, "could not recreate database %s (%v) nor drop the objects of the user (%v): empty it by hand", name, dropErr, ownedErr)
	}
	return nil
}

func recreateDatabase(ctx context.Context, conn *pgx.ConnConfig, name string) error {
	conn.Database = "postgres"
	db, err := pgx.ConnectConfig(ctx, conn)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	// decided before anything is dropped: a database that was dropped and cannot be created again is lost
	var allowed bool
	if err = db.QueryRow(ctx, "SELECT rolcreatedb OR rolsuper FROM pg_roles WHERE rolname = current_user").Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return fmt.Errorf("the user may not create databases")
	}
	ident := pgx.Identifier{name}.Sanitize()
	if _, err = db.Exec(ctx, "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)"); err != nil {
		return err
	}
	_, err = db.Exec(ctx, "CREATE DATABASE "+ident)
	return err
}

func dropOwnedObjects(ctx context.Context, conn *pgx.ConnConfig) error {
	db, err := pgx.ConnectConfig(ctx, conn)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	_, err = db.Exec(ctx, "DROP OWNED BY CURRENT_USER CASCADE")
	return err
}

func (s *Storage) dropAllQuestTables(ctx context.Context) *errs.Error {
	rows, err := s.pool.Query(ctx, "SELECT table_name FROM tables() WHERE table_name NOT LIKE 'sys.%' AND table_name NOT LIKE 'telemetry%'")
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			rows.Close()
			return NewDbErr(core.ErrDbReadFail, err)
		}
		names = append(names, name)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	for _, name := range names {
		if _, err = s.pool.Exec(ctx, "DROP TABLE IF EXISTS '"+strings.ReplaceAll(name, "'", "''")+"'"); err != nil {
			return NewDbErr(core.ErrDbExecFail, err)
		}
	}
	return nil
}
