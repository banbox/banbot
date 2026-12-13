package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/jackc/pgx/v5"
)

func TestQuestCompactSelectionFiltersTombstonesAfterLatest(t *testing.T) {
	spec := CompactTables["ins_kline_q"].spec()
	columns := []qdbx.Column{
		{Name: "sid", Type: "INT", UpsertKey: true},
		{Name: "timeframe", Type: "SYMBOL", UpsertKey: true},
		{Name: "ts", Type: "TIMESTAMP", Designated: true, UpsertKey: true},
		{Name: "is_deleted", Type: "BOOLEAN"},
	}
	sql, err := qdbx.BuildCompactRewriteSQL("ins_kline_q_compact", "ins_kline_q", &spec, columns)
	if err != nil {
		t.Fatal(err)
	}
	latest := strings.Index(sql, "LATEST BY")
	filter := strings.Index(sql, `coalesce("is_deleted", false)`)
	if latest < 0 || filter < latest || !strings.Contains(sql[latest:filter], ")") {
		t.Fatalf("compact would copy resurrected rows: %s", sql)
	}
}

func TestQuestMetadataVersionReservationsPersistAndSeparateNamespaces(t *testing.T) {
	root := t.TempDir()
	clock := time.Date(2030, 1, 1, 0, 0, 0, 999, time.UTC)
	first, err := ReserveQuestMetadataVersions(context.Background(), RecoverySync{}, root, "adj_factors_q", 4, clock, func() (time.Time, error) { return clock.Add(time.Hour), nil })
	if err != nil {
		t.Fatal(err)
	}
	// A new allocator call reopens the durable highwater, even with an older
	// clock and stale database view. Reserved versions need not be WAL-visible.
	second, err := ReserveQuestMetadataVersions(context.Background(), RecoverySync{}, root, "adj_factors_q", 2, clock.Add(-time.Hour), func() (time.Time, error) { return clock, nil })
	if err != nil {
		t.Fatal(err)
	}
	if !second.After(first.Add(3 * time.Microsecond)) {
		t.Fatalf("reopened reservation overlaps prior batch: %s vs %s", second, first)
	}
	other, err := ReserveQuestMetadataVersions(context.Background(), RecoverySync{}, t.TempDir(), "adj_factors_q", 1, clock, func() (time.Time, error) { return time.Time{}, nil })
	if err != nil {
		t.Fatal(err)
	}
	if !other.Before(first) || other.Nanosecond()%1000 != 0 {
		t.Fatalf("namespace was not isolated or timestamp not normalized: %s", other)
	}
}

func TestQuestMetadataConcurrentReservationsDoNotOverlap(t *testing.T) {
	root := t.TempDir()
	clock := time.Now().UTC()
	starts := make(chan time.Time, 12)
	errorsCh := make(chan error, 12)
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start, err := ReserveQuestMetadataVersions(context.Background(), RecoverySync{}, root, "adj_factors_q", 5, clock, func() (time.Time, error) { return time.Time{}, nil })
			starts <- start
			errorsCh <- err
		}()
	}
	wg.Wait()
	close(starts)
	close(errorsCh)
	for err := range errorsCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	seen := make(map[time.Time]bool)
	for start := range starts {
		for i := range 5 {
			version := start.Add(time.Duration(i) * time.Microsecond)
			if seen[version] {
				t.Fatalf("overlapping reserved version %s", version)
			}
			seen[version] = true
		}
	}
}

func TestQuestMetadataReservationPropagatesSeedFailure(t *testing.T) {
	want := errors.New("metadata snapshot unavailable")
	_, err := ReserveQuestMetadataVersions(context.Background(), RecoverySync{}, t.TempDir(), "adj_factors_q", 1, time.Now(), func() (time.Time, error) { return time.Time{}, want })
	if !errors.Is(err, want) {
		t.Fatalf("seed error = %v", err)
	}
}

func TestQuestMetadataInitialSeedWaitsForOldWALAndReadsMaxOnce(t *testing.T) {
	future := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
	walReads, maxReads := 0, 0
	db := &ormtest.MetadataSeedDB{Read: func(sql string, _ ...any) pgx.Row {
		if strings.Contains(sql, "wal_tables()") {
			walReads++
			writer := int64(4)
			if walReads > 1 {
				writer = 5
			}
			return ormtest.ScriptedRow{Values: []any{int64(5), writer, false}}
		}
		maxReads++
		if walReads != 2 {
			t.Errorf("max read before old WAL became visible: %d checks", walReads)
		}
		return ormtest.ScriptedRow{Values: []any{future.UnixMicro()}}
	}}
	q := newTestQueries(t, db, true, CompactWaitScript(3))
	first, err := q.ReserveMetadataVersions(context.Background(), "adj_factors_q", 2, time.Time{})
	if err != nil || !first.After(future) {
		t.Fatalf("initial reservation=%s err=%v, old visible version=%s", first, err, future)
	}
	second, err := q.ReserveMetadataVersions(context.Background(), "adj_factors_q", 1, time.Time{})
	if err != nil || !second.After(first.Add(time.Microsecond)) || walReads != 2 || maxReads != 1 {
		t.Fatalf("existing highwater re-read stale snapshot: first=%s second=%s reads=%d/%d err=%v", first, second, walReads, maxReads, err)
	}
}

// A real QuestDB returns no row for max() over the designated timestamp of an empty table: the first
// reservation on a fresh table must seed from "no version yet" instead of failing.
func TestQuestMetadataInitialSeedAcceptsEmptyTableWithoutRow(t *testing.T) {
	maxReads := 0
	db := &ormtest.MetadataSeedDB{Read: func(sql string, _ ...any) pgx.Row {
		if strings.Contains(sql, "wal_tables()") {
			return ormtest.ScriptedRow{Values: []any{int64(0), int64(0), false}}
		}
		maxReads++
		return ormtest.ScriptedRow{Err: pgx.ErrNoRows}
	}}
	before := time.Now().UTC().Add(-time.Second)
	q := newTestQueries(t, db, true)
	first, err := q.ReserveMetadataVersions(context.Background(), "adj_factors_q", 1, time.Time{})
	if err != nil || first.Before(before) || maxReads != 1 {
		t.Fatalf("empty table seed: first=%s reads=%d err=%v", first, maxReads, err)
	}
	if _, err := os.Stat(filepath.Join(q.ProcessLockRoot(), "metadata_adj_factors_q.version")); err != nil {
		t.Fatalf("empty table seed did not publish a highwater: %v", err)
	}
}

func TestQuestMetadataCorruptHighwaterAndMissingIdentityFailClosed(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "metadata_adj_factors_q.version"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, metadataRoot := range []string{root, ""} {
		_, err := ReserveQuestMetadataVersions(context.Background(), RecoverySync{}, metadataRoot, "adj_factors_q", 1, time.Now(), nil)
		if err == nil {
			t.Fatalf("unsafe metadata reservation for root %q succeeded", metadataRoot)
		}
	}
}

func TestQuestMetadataDirectoryFlushFailureKeepsReservedHighwater(t *testing.T) {
	hooks := &StorageHooks{}
	rs := RecoverySync{Hooks: hooks}
	root := t.TempDir()
	want := errors.New("directory flush failed")
	hooks.SyncRecoveryDir = func(string) error { return want }
	_, err := ReserveQuestMetadataVersions(context.Background(), rs, root, "adj_factors_q", 3, time.Now(), nil)
	if !errors.Is(err, want) {
		t.Fatalf("flush failure not propagated: %v", err)
	}
	payload, err := os.ReadFile(filepath.Join(root, "metadata_adj_factors_q.version"))
	if err != nil {
		t.Fatal("published highwater removed on failure:", err)
	}
	highwater, err := strconv.ParseInt(strings.TrimSpace(string(payload)), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	start, err := ReserveQuestMetadataVersions(context.Background(), RecoverySync{}, root, "adj_factors_q", 1, time.UnixMicro(highwater-10), nil)
	if err != nil || start.UnixMicro() <= highwater {
		t.Fatalf("retry reused failed reservation: %s <= %d, %v", start, highwater, err)
	}
}
