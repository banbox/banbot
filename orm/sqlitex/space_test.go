package sqlitex

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

var spaceSource = &Source{Name: "space", Schema: "CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY, body BLOB);", Probe: "t", Reapply: true}

func autoVacuum(t *testing.T, db *sql.DB) (m int64) {
	t.Helper()
	if err := db.QueryRow("PRAGMA auto_vacuum").Scan(&m); err != nil {
		t.Fatal(err)
	}
	return m
}

// A database file the registry creates is born in incremental auto-vacuum mode.
func TestRegistryFreshFileIsIncremental(t *testing.T) {
	r := NewRegistry()
	defer r.Close()
	db, err := r.Open(context.Background(), spaceSource, filepath.Join(t.TempDir(), "fresh.db"), true, 5000)
	if err != nil {
		t.Fatal(err)
	}
	if m := autoVacuum(t, db.DB); m != 2 {
		t.Fatalf("auto_vacuum=%d, want 2", m)
	}
}

// A file of an older build is converted when the registry opens it for writing, keeps its rows and gives back the
// pages a prune left free; the read pool of the same file keeps working.
func TestRegistryConvertsLegacyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	old, e := sql.Open("sqlite", "file:"+path+"?_pragma=journal_mode(WAL)")
	if e != nil {
		t.Fatal(e)
	}
	for _, q := range []string{
		spaceSource.Schema,
		"WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i<6000) INSERT INTO t SELECT i, zeroblob(8192) FROM s",
		"DELETE FROM t WHERE id%20<>0",
		"PRAGMA wal_checkpoint(TRUNCATE)",
	} {
		if _, e = old.Exec(q); e != nil {
			t.Fatalf("%s: %v", q, e)
		}
	}
	old.Close()
	before := size(path)
	r := NewRegistry()
	defer r.Close()
	w, err := r.Open(context.Background(), spaceSource, path, true, 5000)
	if err != nil {
		t.Fatal(err)
	}
	if m := autoVacuum(t, w.DB); m != 2 {
		t.Fatalf("not converted: auto_vacuum=%d", m)
	}
	if after := size(path); after >= before/4 {
		t.Fatalf("file %d -> %d: not shrunk at open", before, after)
	}
	rd, err := r.Open(context.Background(), spaceSource, path, false, 5000)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if e := rd.QueryRow("SELECT count(*) FROM t").Scan(&n); e != nil || n != 300 {
		t.Fatalf("rows after the conversion: %d %v", n, e)
	}
}

func size(path string) int64 {
	if info, err := os.Stat(path); err == nil {
		return info.Size()
	}
	return 0
}

// Close stops the maintenance of the write pools before the pools close.
func TestRegistryCloseStopsMaintenance(t *testing.T) {
	r := NewRegistry()
	if _, err := r.Open(context.Background(), spaceSource, filepath.Join(t.TempDir(), "m.db"), true, 5000); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
}
