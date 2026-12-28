package venue

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)

func fileSize(path string) int64 {
	if info, err := os.Stat(path); err == nil {
		return info.Size()
	}
	return 0
}

func storeMode(t testing.TB, s *storepkg.Store) (m int64) {
	t.Helper()
	if err := s.Db.QueryRow("PRAGMA auto_vacuum").Scan(&m); err != nil {
		t.Fatal(err)
	}
	return m
}

// bloat inserts n order-less tick plans (and their identity records) of about 1 KiB each, as old builds wrote one per
// pending tick, then a latest plan so they are all prunable.
func bloat(t testing.TB, s *storepkg.Store, n int) {
	t.Helper()
	ctx := context.Background()
	body := `{"ID":"x","pad":"` + strings.Repeat("p", 1000) + `"}`
	if err := s.Transaction(ctx, func(tx *sql.Tx) error {
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("pending-tick-idle%06d", i)
			if _, err := tx.Exec("INSERT INTO exec_plan(account,id,sequence,payload) VALUES(?,?,?,?)", s.AccountID, id, 10+i, body); err != nil {
				return err
			}
			if _, err := tx.Exec("INSERT INTO exec_checkpoint(account,kind,strategy,name,payload) VALUES(?,'strategy','a',?,'{}')", s.AccountID, "target-revision:"+id); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.SavePlan(ctx, ledger.Plan{ID: "pending-tick-latest", Sequence: int64(10 + n), DecisionMS: 10, ExpiresMS: 1000}); err != nil {
		t.Fatal(err)
	}
}

// A store created by this build is incremental from its first table.
func TestStoreIsBornIncremental(t *testing.T) {
	s, _, _, _ := testStore(t)
	if m := storeMode(t, s); m != 2 {
		t.Fatalf("auto_vacuum=%d, want 2 (incremental)", m)
	}
}

// Pruning a large store gives the pages back: the main file and the -wal file are both smaller afterwards.
func TestPruneShrinksStoreFiles(t *testing.T) {
	s, _, _, path := testStore(t)
	bloat(t, s, 25000) // ~30 MB
	if _, err := s.Db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatal(err)
	}
	full := fileSize(path)
	if full < 20<<20 {
		t.Fatalf("setup: file is only %d bytes", full)
	}
	pruned, err := s.PruneSupersededPlans(context.Background(), 0)
	if err != nil || pruned != 25000 {
		t.Fatalf("pruned %d: %v", pruned, err)
	}
	if after := fileSize(path); after > full/10 {
		t.Fatalf("main file %d -> %d after the prune: it did not shrink", full, after)
	}
	if wal := fileSize(path + "-wal"); wal > 1<<20 {
		t.Fatalf("the -wal file is still %d bytes", wal)
	}
	if latest, err := s.LatestPlan(context.Background()); err != nil || latest.ID != "pending-tick-latest" {
		t.Fatalf("latest plan: %v %v", latest.ID, err)
	}
}

// A store file of an older build (no auto-vacuum, free pages left by old prunes) is converted when it is opened, keeps
// its records, and its space is given back.
func TestOpenConvertsLegacyStoreFile(t *testing.T) {
	key := testIntent(ledger.Buy).Account
	path := t.TempDir() + "/trades.db"
	s, err := storepkg.OpenStoreWithLeaseDir(path, key, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	bloat(t, s, 100) // some records that must survive
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("sqlite", "file:"+path+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"PRAGMA auto_vacuum=0", "VACUUM", // an old build's file
		"CREATE TABLE junk(a BLOB)",
		"WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i<8000) INSERT INTO junk SELECT zeroblob(4096) FROM s",
		"DROP TABLE junk", // 32 MB of free pages on the freelist
		"PRAGMA wal_checkpoint(TRUNCATE)",
	} {
		if _, err = raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var legacyMode int64
	_ = raw.QueryRow("PRAGMA auto_vacuum").Scan(&legacyMode)
	raw.Close()
	before := fileSize(path)
	if legacyMode != 0 || before < 20<<20 {
		t.Fatalf("setup: auto_vacuum=%d size=%d", legacyMode, before)
	}

	s, err = storepkg.OpenStoreWithLeaseDir(path, key, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if m := storeMode(t, s); m != 2 {
		t.Fatalf("the legacy file was not converted: auto_vacuum=%d", m)
	}
	if after := fileSize(path); after >= before/4 {
		t.Fatalf("file %d -> %d: the free pages were not given back at open", before, after)
	}
	if latest, err := s.LatestPlan(context.Background()); err != nil || latest.ID != "pending-tick-latest" {
		t.Fatalf("latest plan after the conversion: %v %v", latest.ID, err)
	}
	var plans int
	if err = s.Db.QueryRow("SELECT count(*) FROM exec_plan").Scan(&plans); err != nil || plans != 101 {
		t.Fatalf("plans after the conversion: %d %v", plans, err)
	}
}

// With nothing to give back the maintenance check only reads: the store files do not change.
func TestIdleSpaceCheckWritesNothing(t *testing.T) {
	s, _, _, path := testStore(t)
	planOrder(t, s, "p", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 1})
	stat := func() (int64, int64, time.Time, time.Time) {
		a, _ := os.Stat(path)
		b, _ := os.Stat(path + "-wal")
		return a.Size(), b.Size(), a.ModTime(), b.ModTime()
	}
	commits := s.DurableCommits()
	d1, w1, dm1, wm1 := stat()
	time.Sleep(20 * time.Millisecond)
	for i := 0; i < 5; i++ {
		if r := s.ReclaimSpace(context.Background()); r.Slices != 0 || r.Skipped != "" {
			t.Fatalf("idle check: %+v", r)
		}
	}
	d2, w2, dm2, wm2 := stat()
	if d1 != d2 || w1 != w2 || !dm1.Equal(dm2) || !wm1.Equal(wm2) || s.DurableCommits() != commits {
		t.Fatalf("the idle check wrote: db %d->%d wal %d->%d", d1, d2, w1, w2)
	}
}
