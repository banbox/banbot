package sqlreclaim

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func dsn(path string, pragmas ...string) string {
	q := url.Values{"mode": {"rwc"}, "_pragma": append(pragmas, "busy_timeout(5000)", "journal_mode(WAL)", "synchronous(NORMAL)")}
	return (&url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: q.Encode()}).String()
}

func openDB(t testing.TB, path string, pragmas ...string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dsn(path, pragmas...))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(4)
	t.Cleanup(func() { db.Close() })
	return db
}

const bodyBytes = 8192

// fill creates table t with n rows of bodyBytes each and flushes the WAL into the main file.
func fill(t testing.TB, db *sql.DB, n int) {
	t.Helper()
	for _, q := range []string{
		"CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY, body BLOB NOT NULL)",
		fmt.Sprintf("WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i<%d) INSERT INTO t SELECT i, zeroblob(%d) FROM s", n, bodyBytes),
		"PRAGMA wal_checkpoint(TRUNCATE)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
}

func prune(t testing.TB, db *sql.DB, keepEvery int) {
	t.Helper()
	if _, err := db.Exec(fmt.Sprintf("DELETE FROM t WHERE id %% %d <> 0", keepEvery)); err != nil {
		t.Fatal(err)
	}
}

func size(path string) int64 {
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.Size()
}

func rows(t testing.TB, db *sql.DB) (n int64) {
	t.Helper()
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func mode(t testing.TB, db *sql.DB) (m int64) {
	t.Helper()
	if err := db.QueryRow("PRAGMA auto_vacuum").Scan(&m); err != nil {
		t.Fatal(err)
	}
	return m
}

func plenty(string) (uint64, error) { return 1 << 40, nil }

// A file created with OpenPragmas is born incremental, whatever the later pragmas (journal_mode(WAL) included).
func TestFreshFileIsIncremental(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fresh.db")
	db := openDB(t, path, OpenPragmas()...)
	fill(t, db, 10)
	if m := mode(t, db); m != 2 {
		t.Fatalf("auto_vacuum=%d, want 2", m)
	}
	var limit int64
	if err := db.QueryRow("PRAGMA journal_size_limit").Scan(&limit); err != nil || limit != WALLimitBytes {
		t.Fatalf("journal_size_limit=%d %v", limit, err)
	}
	// without the pragmas the same sequence leaves the file in the old mode
	plain := openDB(t, filepath.Join(t.TempDir(), "plain.db"))
	fill(t, plain, 10)
	if m := mode(t, plain); m != 0 {
		t.Fatalf("control file has auto_vacuum=%d", m)
	}
}

// After a prune of a large file the main file AND the WAL shrink, in bounded slices, and the data is intact.
func TestRunShrinksFileAndWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "big.db")
	db := openDB(t, path, OpenPragmas()...)
	fill(t, db, 6000)
	before := size(path)
	prune(t, db, 10) // keeps 10%
	walBefore := size(path + "-wal")
	if walBefore == 0 {
		t.Fatal("setup: the prune left no WAL")
	}
	kept := rows(t, db)
	var biggest int64
	o := Options{Path: path, FreeDisk: plenty, OnSlice: func(pages int64) { biggest = max(biggest, pages) }}
	var slices int
	for run := 0; ; run++ {
		r := Run(context.Background(), db, o)
		if r.Skipped != "" {
			t.Fatalf("skipped: %s", r.Skipped)
		}
		if r.Slices > SlicesPerRun {
			t.Fatalf("a run took %d slices, bound is %d", r.Slices, SlicesPerRun)
		}
		slices += r.Slices
		if !r.More {
			break
		}
		if run > 50 {
			t.Fatal("the backlog never ends")
		}
	}
	after, wal := size(path), size(path+"-wal")
	if after > before/4 {
		t.Fatalf("main file %d -> %d: it did not shrink to a quarter", before, after)
	}
	if wal > 1<<20 || wal >= walBefore {
		t.Fatalf("wal %d -> %d: it did not shrink", walBefore, wal)
	}
	if rows(t, db) != kept {
		t.Fatal("rows changed")
	}
	if pages := int64(SliceBytes / 4096); biggest > pages {
		t.Fatalf("a slice asked for %d pages, bound %d", biggest, pages)
	}
	if slices == 0 {
		t.Fatal("no slice ran")
	}
}

// One run is bounded in slices and the rest of the backlog is reported, not done.
func TestRunIsBounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "b.db")
	db := openDB(t, path, OpenPragmas()...)
	fill(t, db, 3000)
	prune(t, db, 100)
	r := Run(context.Background(), db, Options{Path: path, FreeDisk: plenty, SliceBytes: 64 << 10})
	if r.Slices != SlicesPerRun || !r.More {
		t.Fatalf("slices=%d more=%v, want %d and more", r.Slices, r.More, SlicesPerRun)
	}
	if want := int64(SlicesPerRun) * (64 << 10); r.Freed > want {
		t.Fatalf("freed %d bytes in one run, bound %d", r.Freed, want)
	}
}

// With the disk nearly full nothing is written and nothing fails.
func TestLowDiskSkips(t *testing.T) {
	path := filepath.Join(t.TempDir(), "d.db")
	db := openDB(t, path, OpenPragmas()...)
	fill(t, db, 3000)
	prune(t, db, 10)
	db.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	size0, wal0 := size(path), size(path+"-wal")
	r := Run(context.Background(), db, Options{Path: path, FreeDisk: func(string) (uint64, error) { return MinFreeDisk / 2, nil }})
	if r.Skipped != SkipLowDisk || r.Slices != 0 || size(path) != size0 || size(path+"-wal") != wal0 {
		t.Fatalf("low disk: %+v", r)
	}
	r = Run(context.Background(), db, Options{Path: path, FreeDisk: func(string) (uint64, error) { return 0, io.ErrUnexpectedEOF }})
	if r.Skipped != SkipNoFreeInfo {
		t.Fatalf("unknown disk: %+v", r)
	}
	if rows(t, db) != 300 {
		t.Fatal("rows changed")
	}
}

// A writer holding the lock makes the run skip with a reason, quickly; the file is untouched and usable.
func TestLockedSkips(t *testing.T) {
	path := filepath.Join(t.TempDir(), "l.db")
	db := openDB(t, path, OpenPragmas()...)
	fill(t, db, 3000)
	prune(t, db, 10)
	other := openDB(t, path, OpenPragmas()...)
	tx, err := other.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec("INSERT INTO t VALUES(-1, zeroblob(10))"); err != nil { // takes the write lock
		t.Fatal(err)
	}
	start := time.Now()
	r := Run(context.Background(), db, Options{Path: path, FreeDisk: plenty})
	took := time.Since(start)
	_ = tx.Rollback()
	if r.Skipped != SkipLocked || r.Slices != 0 {
		t.Fatalf("locked: %+v", r)
	}
	if took > 3*time.Second {
		t.Fatalf("the skipped run waited %s", took)
	}
	if rows(t, db) != 300 {
		t.Fatal("rows changed")
	}
	if r = Run(context.Background(), db, Options{Path: path, FreeDisk: plenty}); r.Skipped != "" || r.Freed == 0 {
		t.Fatalf("after the lock is gone: %+v", r)
	}
}

// A file of an older build (auto_vacuum none) is converted once at open, keeps its data, and shrinks.
func TestPrepareConvertsExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	old := openDB(t, path)
	fill(t, old, 4000)
	prune(t, old, 10)
	old.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	if mode(t, old) != 0 {
		t.Fatal("setup: not a legacy file")
	}
	var sum0 int64
	old.QueryRow("SELECT sum(id) FROM t").Scan(&sum0)
	before := size(path)
	r := Prepare(context.Background(), old, Options{Path: path, FreeDisk: plenty})
	if !r.Converted || r.Skipped != "" || mode(t, old) != 2 {
		t.Fatalf("not converted: %+v mode=%d", r, mode(t, old))
	}
	var sum1 int64
	old.QueryRow("SELECT sum(id) FROM t").Scan(&sum1)
	if rows(t, old) != 400 || sum0 != sum1 {
		t.Fatal("data changed by the conversion")
	}
	if size(path) >= before/2 {
		t.Fatalf("file %d -> %d: the conversion did not reclaim", before, size(path))
	}
	// a second open finds nothing to do and writes nothing
	again := Prepare(context.Background(), old, Options{Path: path, FreeDisk: plenty})
	if again.Converted || again.Skipped != "" {
		t.Fatalf("second prepare: %+v", again)
	}
}

// Conversion is refused, with a reason and without touching the file, when the file is too large or the disk
// cannot hold the copy; the file stays fully usable.
func TestPrepareRefusals(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	old := openDB(t, path)
	fill(t, old, 2000)
	size0 := size(path)
	cases := map[string]Options{
		SkipTooLarge: {Path: path, FreeDisk: plenty, ConvertMaxBytes: 1 << 20},
		SkipLowDisk:  {Path: path, FreeDisk: func(string) (uint64, error) { return uint64(size0), nil }},
	}
	for want, o := range cases {
		r := Prepare(context.Background(), old, o)
		if r.Skipped != want || r.Converted || mode(t, old) != 0 || rows(t, old) != 2000 {
			t.Fatalf("%s: %+v", want, r)
		}
	}
}

// A converted-or-not file is never half converted: a process killed at any moment of the conversion leaves a file
// that passes integrity_check with all its rows, and a later open finishes the job.
func TestConversionCrashLeavesUsableFile(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a 100 MB file")
	}
	dir := t.TempDir()
	master := filepath.Join(dir, "master.db")
	old := openDB(t, master)
	fill(t, old, 12000)
	prune(t, old, 3)
	old.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	old.Close()
	killed := 0
	for i, delay := range []time.Duration{5 * time.Millisecond, 40 * time.Millisecond, 120 * time.Millisecond, 300 * time.Millisecond, 600 * time.Millisecond} {
		path := filepath.Join(dir, fmt.Sprintf("copy%d.db", i))
		copyFile(t, master, path)
		cmd := exec.Command(os.Args[0], "-test.run=^TestConvertChild$")
		cmd.Env = append(os.Environ(), "RECLAIM_CHILD="+path)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case <-done:
		case <-time.After(delay):
			_ = cmd.Process.Kill()
			<-done
			killed++
		}
		db := openDB(t, path)
		var check string
		if err := db.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil || check != "ok" {
			t.Fatalf("delay %s: integrity_check=%q %v", delay, check, err)
		}
		if n := rows(t, db); n != 4000 {
			t.Fatalf("delay %s: %d rows, want 4000", delay, n)
		}
		if m := mode(t, db); m != 0 && m != 2 {
			t.Fatalf("delay %s: half converted, auto_vacuum=%d", delay, m)
		}
		if r := Prepare(context.Background(), db, Options{Path: path, FreeDisk: plenty}); r.Skipped != "" || mode(t, db) != 2 {
			t.Fatalf("delay %s: the next open did not finish the job: %+v", delay, r)
		}
		db.Close()
	}
	if killed == 0 {
		t.Fatal("the conversion always finished before the kill: the test proved nothing")
	}
}

// TestConvertChild is the child process of the crash test.
func TestConvertChild(t *testing.T) {
	path := os.Getenv("RECLAIM_CHILD")
	if path == "" {
		t.Skip("child of TestConversionCrashLeavesUsableFile")
	}
	db, err := sql.Open("sqlite", dsn(path))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	Prepare(context.Background(), db, Options{Path: path, FreeDisk: plenty})
}

func copyFile(t testing.TB, from, to string) {
	t.Helper()
	b, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(to, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// A file with nothing to give back is read, never written: neither the file nor its WAL changes.
func TestIdleRunWritesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "i.db")
	db := openDB(t, path, OpenPragmas()...)
	fill(t, db, 500)
	db.Exec("INSERT INTO t VALUES(-1, zeroblob(10))")
	stat := func() (int64, int64, time.Time, time.Time) {
		a, _ := os.Stat(path)
		b, _ := os.Stat(path + "-wal")
		return a.Size(), b.Size(), a.ModTime(), b.ModTime()
	}
	s1, w1, m1, wm1 := stat()
	time.Sleep(20 * time.Millisecond)
	for i := 0; i < 5; i++ {
		if r := Run(context.Background(), db, Options{Path: path, FreeDisk: plenty}); r.Skipped != "" || r.Slices != 0 {
			t.Fatalf("idle run: %+v", r)
		}
	}
	s2, w2, m2, wm2 := stat()
	if s1 != s2 || w1 != w2 || !m1.Equal(m2) || !wm1.Equal(wm2) {
		t.Fatalf("an idle run wrote: db %d->%d wal %d->%d", s1, s2, w1, w2)
	}
}

// The maintenance loop stops with its context and does not touch a closed handle.
func TestMaintainStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { Maintain(ctx, func() *sql.DB { return nil }, Options{}); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Maintain did not stop")
	}
}

func TestSkipReasonText(t *testing.T) {
	if got := skipReason(context.Canceled); got != "canceled" {
		t.Fatal(got)
	}
	if got := skipReason(fmt.Errorf("x")); !strings.Contains(got, "x") {
		t.Fatal(got)
	}
}
