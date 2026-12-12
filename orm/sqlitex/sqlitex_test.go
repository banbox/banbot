package sqlitex

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	sqlite3 "modernc.org/sqlite/lib"
)

const (
	sqliteStartupHelperEnv = "BANBOT_SQLITE_STARTUP_HELPER"
	sqliteStartupDirEnv    = "BANBOT_SQLITE_STARTUP_DIR"
	sqliteStartupAtEnv     = "BANBOT_SQLITE_STARTUP_AT"
)

func TestSQLiteConcurrentFreshStartup(t *testing.T) {
	if os.Getenv(sqliteStartupHelperEnv) == "1" {
		runSQLiteStartupHelper(t)
		return
	}

	const workerCount = 12
	startAt := time.Now().Add(2 * time.Second).UnixNano()
	baseDir := t.TempDir()
	type child struct {
		cmd *exec.Cmd
		out bytes.Buffer
	}
	children := make([]child, workerCount)
	for i := range children {
		cmd := exec.Command(os.Args[0], "-test.run=^TestSQLiteConcurrentFreshStartup$", "-test.count=1")
		cmd.Env = append(os.Environ(),
			sqliteStartupHelperEnv+"=1",
			sqliteStartupDirEnv+"="+baseDir,
			sqliteStartupAtEnv+"="+strconv.FormatInt(startAt, 10),
		)
		children[i].cmd = cmd
		cmd.Stdout = &children[i].out
		cmd.Stderr = &children[i].out
		if err := cmd.Start(); err != nil {
			for j := 0; j < i; j++ {
				_ = children[j].cmd.Process.Kill()
				_ = children[j].cmd.Wait()
			}
			t.Fatalf("start helper %d: %v", i, err)
		}
	}

	for i := range children {
		if err := children[i].cmd.Wait(); err != nil {
			t.Errorf("helper %d: %v\n%s", i, err, children[i].out.String())
		}
	}
}

func TestSQLiteSchemaInitializationIsScopedBySource(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shared.db")
	reg := NewRegistry()
	defer reg.Close()
	trades, err := reg.Open(context.Background(), &testTrades, path, true, 2_000)
	if err != nil {
		t.Fatal(err)
	}
	defer trades.Close()
	pub, err := reg.Open(context.Background(), &testPub, path, true, 2_000)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	var count int
	if err := pub.QueryRow("SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name='task'").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("publication schema table count = %d, want 1", count)
	}
}

func runSQLiteStartupHelper(t *testing.T) {
	t.Helper()
	startAt, err := strconv.ParseInt(os.Getenv(sqliteStartupAtEnv), 10, 64)
	if err != nil {
		t.Fatalf("parse start time: %v", err)
	}
	baseDir := os.Getenv(sqliteStartupDirEnv)
	if baseDir == "" {
		t.Fatal("missing helper database directory")
	}

	reg := NewRegistry()
	defer reg.Close()
	const freshDatabaseCount = 24
	for i := range freshDatabaseCount {
		wait := time.Until(time.Unix(0, startAt).Add(time.Duration(i) * 20 * time.Millisecond))
		if wait > 0 {
			time.Sleep(wait)
		}

		path := filepath.Join(baseDir, fmt.Sprintf("fresh-%02d.db", i))
		db, openErr := reg.Open(context.Background(), &testPub, path, true, 2_000)
		if openErr != nil {
			t.Fatalf("open %s: %v", filepath.Base(path), openErr)
		}
		var journalMode string
		queryErr := db.QueryRow("PRAGMA journal_mode").Scan(&journalMode)
		closeErr := db.Close()
		if queryErr != nil {
			t.Fatalf("query journal mode for %s: %v", filepath.Base(path), queryErr)
		}
		if closeErr != nil {
			t.Fatalf("close %s: %v", filepath.Base(path), closeErr)
		}
		if journalMode != "wal" {
			t.Fatalf("journal mode for %s = %q, want wal", filepath.Base(path), journalMode)
		}
	}
}

var (
	testTrades = Source{Name: "trades", Schema: "CREATE TABLE IF NOT EXISTS bottask (id INTEGER PRIMARY KEY);", Probe: "bottask"}
	testPub    = Source{Name: "banpub", Schema: "CREATE TABLE IF NOT EXISTS task (id INTEGER PRIMARY KEY);", Probe: "task", Reapply: true}
)

type sqliteCodeError int

func (e sqliteCodeError) Error() string { return fmt.Sprintf("sqlite code %d", e) }
func (e sqliteCodeError) Code() int     { return int(e) }

func TestRetrySQLiteBusy(t *testing.T) {
	attempts := 0
	err := retryBusy(context.Background(), 0, func() error {
		attempts++
		if attempts == 1 {
			return sqliteCodeError(sqlite3.SQLITE_BUSY)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("retry busy error: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("busy attempts = %d, want 2", attempts)
	}

	nonBusy := errors.New("disk I/O error")
	attempts = 0
	err = retryBusy(context.Background(), 0, func() error {
		attempts++
		return nonBusy
	})
	if !errors.Is(err, nonBusy) {
		t.Fatalf("non-busy error = %v, want %v", err, nonBusy)
	}
	if attempts != 1 {
		t.Fatalf("non-busy attempts = %d, want 1", attempts)
	}
}

func TestRetrySQLiteBusyStopsAtDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	attempts := 0
	busyErr := sqliteCodeError(sqlite3.SQLITE_BUSY | 2<<8)
	err := retryBusy(ctx, 0, func() error {
		attempts++
		return busyErr
	})
	if !errors.Is(err, busyErr) {
		t.Fatalf("deadline error = %v, want %v", err, busyErr)
	}
	if attempts != 1 {
		t.Fatalf("deadline attempts = %d, want 1", attempts)
	}
}

func TestBuildQuery(t *testing.T) {
	var b strings.Builder
	b.WriteString("SELECT 1 WHERE 1=1 ")
	params, next := BuildQuery(&b, nil, 1, []IfParam{
		{Cond: true, Val: "a", Tpl: "AND x = $%d "},
		{Cond: false, Val: "skip", Tpl: "AND y = $%d "},
		{Cond: true, Val: 7, Tpl: "AND z = $%d "},
	})
	if got := b.String(); got != "SELECT 1 WHERE 1=1 AND x = $1 AND z = $2 " {
		t.Fatalf("query = %q", got)
	}
	if len(params) != 2 || params[0] != "a" || params[1] != 7 || next != 3 {
		t.Fatalf("params = %v next = %d", params, next)
	}
}

func TestRegistryCloseReleasesPools(t *testing.T) {
	reg := NewRegistry()
	path := filepath.Join(t.TempDir(), "a.db")
	db, err := reg.Open(context.Background(), &testPub, path, true, 2_000)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	if err := reg.Close(); err != nil {
		t.Fatal(err)
	}
	if len(reg.pools) != 0 {
		t.Fatalf("pools left: %d", len(reg.pools))
	}
	// A closed registry reopens cleanly.
	db2, err := reg.Open(context.Background(), &testPub, path, true, 2_000)
	if err != nil {
		t.Fatal(err)
	}
	db2.Close()
	reg.Close()
}

func TestReadOnlyOpenOfEmptyFileFails(t *testing.T) {
	reg := NewRegistry()
	defer reg.Close()
	path := filepath.Join(t.TempDir(), "empty.db")
	if _, err := reg.Open(context.Background(), &testPub, path, false, 1_000); err == nil {
		t.Fatal("read-only open of a missing database must fail")
	}
}
