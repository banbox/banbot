package orm

import (
	"context"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type srangeSnapshot struct {
	StartMs int64
	StopMs  int64
	HasData bool
}

func ensureQDBPool(t *testing.T) {
	t.Helper()
	openIntegrationQdb(t)
}

// srangesCacheUpdateOn replaces the cached segment list of a key in the cache of q's storage.
func srangesCacheUpdateOn(q *Queries, sid int32, tbl, tf string, segs []srangeSpan) {
	q.sranges().set(srangesCacheKey{sid: sid, tbl: tbl, timeframe: tf}, segs)
}

// integrationQueries is a handle on the storage of the gated integration tests, for cache bookkeeping.
func integrationQueries() *Queries { return integrationStorage.NewQueries(nil) }

func cleanSRanges(t *testing.T, sid int32, tbl, tf string) {
	t.Helper()
	integrationQueries().deleteCachedSRanges(sid, tbl, tf)
	ctx := context.Background()
	rows, err := integrationStorage.Pool().Query(ctx, `SELECT start_ms, stop_ms, has_data
	FROM (
	  SELECT start_ms, stop_ms, has_data, is_deleted
	  FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms
  WHERE sid = $1 AND tbl = $2 AND timeframe = $3
)
WHERE coalesce(is_deleted, false) = false`, sid, tbl, tf)
	if err != nil {
		return
	}
	defer rows.Close()
	type item struct {
		startMs int64
		stopMs  int64
		hasData bool
	}
	var items []item
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.startMs, &it.stopMs, &it.hasData); err != nil {
			return
		}
		items = append(items, it)
	}
	now := time.Now().UTC()
	for i, it := range items {
		ts := now.Add(time.Duration(i) * time.Microsecond)
		_, _ = integrationStorage.Pool().Exec(ctx, `INSERT INTO sranges_q (sid, ts, tbl, timeframe, start_ms, stop_ms, has_data, is_deleted)
VALUES ($1, $2, $3, $4, $5, $6, $7, true)`, sid, ts, tbl, tf, it.startMs, it.stopMs, it.hasData)
	}
	if len(items) > 0 {
		waitSRangesEmpty(t, sid, tbl, tf)
	}
	// Keep the cleanup stable across test runs. A row from an earlier process
	// can become visible after the first query while QuestDB drains its WAL.
	waitSRangesEmptyStable(t, sid, tbl, tf, 3)
	integrationQueries().deleteCachedSRanges(sid, tbl, tf)
}

func waitSRangesEmpty(t *testing.T, sid int32, tbl, tf string) {
	t.Helper()
	ok, err := integrationStorage.visibility().Wait(context.Background(), qdbx.Window{Timeout: 5 * time.Second, Interval: integrationStorage.visibility().Read().Interval}, func() (bool, error) {
		rows, err := integrationStorage.Pool().Query(context.Background(), `SELECT start_ms
FROM (
  SELECT start_ms, is_deleted
  FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms
  WHERE sid = $1 AND tbl = $2 AND timeframe = $3
)
WHERE coalesce(is_deleted, false) = false`, sid, tbl, tf)
		if err != nil {
			return false, err
		}
		defer rows.Close()
		for rows.Next() {
			var startMs int64
			if err := rows.Scan(&startMs); err != nil {
				return false, err
			}
			return false, nil
		}
		return rows.Err() == nil, rows.Err()
	})
	if err != nil {
		t.Fatalf("wait for sranges cleanup: %v", err)
	}
	if !ok {
		t.Fatalf("sranges cleanup did not become visible: sid=%d table=%s timeframe=%s", sid, tbl, tf)
	}
}

func waitSRangesEmptyStable(t *testing.T, sid int32, tbl, tf string, checks int) {
	t.Helper()
	if checks <= 1 {
		waitSRangesEmpty(t, sid, tbl, tf)
		return
	}
	consecutive := 0
	ok, err := integrationStorage.visibility().Wait(context.Background(), qdbx.Window{Timeout: 5 * time.Second, Interval: integrationStorage.visibility().Read().Interval}, func() (bool, error) {
		rows, err := integrationStorage.Pool().Query(context.Background(), `SELECT start_ms
FROM (
  SELECT start_ms, is_deleted
  FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms
  WHERE sid = $1 AND tbl = $2 AND timeframe = $3
)
WHERE coalesce(is_deleted, false) = false`, sid, tbl, tf)
		if err != nil {
			return false, err
		}
		hasRows := rows.Next()
		if hasRows {
			var startMs int64
			if err := rows.Scan(&startMs); err != nil {
				rows.Close()
				return false, err
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return false, err
		}
		if hasRows {
			consecutive = 0
			return false, nil
		}
		consecutive++
		return consecutive >= checks, nil
	})
	if err != nil {
		t.Fatalf("wait for stable sranges cleanup: %v", err)
	}
	if !ok {
		t.Fatalf("sranges cleanup did not stay empty: sid=%d table=%s timeframe=%s", sid, tbl, tf)
	}
}

func mustUpdateRange(t *testing.T, sid int32, tbl, tf string, startMs, stopMs int64, hasData bool) {
	t.Helper()
	sess, conn, err2 := integrationConn(context.Background())
	if err2 != nil {
		t.Fatalf("Conn fail: %v", err2)
	}
	defer conn.Release()
	if err := sess.UpdateSRanges(context.Background(), sid, tbl, tf, startMs, stopMs, hasData); err != nil {
		t.Fatalf("UpdateSRanges(%d,%d,%v) fail: %v", startMs, stopMs, hasData, err)
	}
	time.Sleep(150 * time.Millisecond)
}

func listSnapshots(t *testing.T, sid int32, tbl, tf string) []srangeSnapshot {
	t.Helper()
	sess, conn, err2 := integrationConn(context.Background())
	if err2 != nil {
		t.Fatalf("Conn fail: %v", err2)
	}
	defer conn.Release()
	rows, err := sess.ListSRanges(context.Background(), sid, tbl, tf, 0, 1<<62)
	if err != nil {
		t.Fatalf("ListSRanges fail: %v", err)
	}
	out := make([]srangeSnapshot, 0, len(rows))
	for _, r := range rows {
		out = append(out, srangeSnapshot{StartMs: r.StartMs, StopMs: r.StopMs, HasData: r.HasData})
	}
	return out
}

func assertNoOverlapAndNoSameStateTouch(t *testing.T, rows []srangeSnapshot) {
	assertNoOverlapAndNoSameStateTouchAt(t, -1, rows)
}

func assertNoOverlapAndNoSameStateTouchAt(t *testing.T, step int, rows []srangeSnapshot) {
	t.Helper()
	for i := 1; i < len(rows); i++ {
		prev, cur := rows[i-1], rows[i]
		if cur.StartMs < prev.StopMs {
			t.Fatalf("overlap found at step=%d: prev=%+v cur=%+v rows=%+v", step, prev, cur, rows)
		}
		if cur.StartMs == prev.StopMs && cur.HasData == prev.HasData {
			t.Fatalf("touching ranges with same has_data should be merged at step=%d: prev=%+v cur=%+v rows=%+v", step, prev, cur, rows)
		}
	}
}

func TestUpdateSRangesMergeOutOfOrderTouching(t *testing.T) {
	ensureQDBPool(t)
	const (
		sid = int32(90001)
		tbl = "bar_crypto_1m"
		tf  = "1m"
	)
	cleanSRanges(t, sid, tbl, tf)

	mustUpdateRange(t, sid, tbl, tf, 600, 1000, true)
	mustUpdateRange(t, sid, tbl, tf, 100, 600, true)

	got := listSnapshots(t, sid, tbl, tf)
	want := []srangeSnapshot{{StartMs: 100, StopMs: 1000, HasData: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sranges mismatch\nwant=%+v\ngot =%+v", want, got)
	}
	assertNoOverlapAndNoSameStateTouch(t, got)
}

func TestUpdateSRangesSplitByDifferentHasData(t *testing.T) {
	ensureQDBPool(t)
	const (
		sid = int32(90002)
		tbl = "bar_crypto_1m"
		tf  = "1m"
	)
	cleanSRanges(t, sid, tbl, tf)

	mustUpdateRange(t, sid, tbl, tf, 100, 300, true)
	mustUpdateRange(t, sid, tbl, tf, 180, 220, false)

	got := listSnapshots(t, sid, tbl, tf)
	want := []srangeSnapshot{
		{StartMs: 100, StopMs: 180, HasData: true},
		{StartMs: 180, StopMs: 220, HasData: false},
		{StartMs: 220, StopMs: 300, HasData: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sranges mismatch\nwant=%+v\ngot =%+v", want, got)
	}
	assertNoOverlapAndNoSameStateTouch(t, got)
}

func TestUpdateSRangesMixedUpdatesInvariant(t *testing.T) {
	ensureQDBPool(t)
	const (
		sid = int32(90003)
		tbl = "bar_crypto_1m"
		tf  = "1m"
	)
	cleanSRanges(t, sid, tbl, tf)

	mustUpdateRange(t, sid, tbl, tf, 100, 200, true)
	mustUpdateRange(t, sid, tbl, tf, 140, 160, false)
	mustUpdateRange(t, sid, tbl, tf, 160, 260, true)
	mustUpdateRange(t, sid, tbl, tf, 80, 120, false)
	mustUpdateRange(t, sid, tbl, tf, 50, 90, true)

	got := listSnapshots(t, sid, tbl, tf)
	want := []srangeSnapshot{
		{StartMs: 50, StopMs: 90, HasData: true},
		{StartMs: 90, StopMs: 120, HasData: false},
		{StartMs: 120, StopMs: 140, HasData: true},
		{StartMs: 140, StopMs: 160, HasData: false},
		{StartMs: 160, StopMs: 260, HasData: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sranges mismatch\nwant=%+v\ngot =%+v", want, got)
	}
	assertNoOverlapAndNoSameStateTouch(t, got)
}

func TestGetCoveredRangesOnlyHasData(t *testing.T) {
	ensureQDBPool(t)
	const (
		sid = int32(90004)
		tbl = "bar_crypto_1m"
		tf  = "1m"
	)
	cleanSRanges(t, sid, tbl, tf)

	mustUpdateRange(t, sid, tbl, tf, 100, 150, false)
	mustUpdateRange(t, sid, tbl, tf, 150, 200, true)
	mustUpdateRange(t, sid, tbl, tf, 200, 240, true)
	mustUpdateRange(t, sid, tbl, tf, 240, 300, false)

	covSess, covConn, err2 := integrationConn(context.Background())
	if err2 != nil {
		t.Fatalf("Conn fail: %v", err2)
	}
	defer covConn.Release()
	covered, err := covSess.getCoveredRanges(context.Background(), sid, tbl, tf, 100, 300)
	if err != nil {
		t.Fatalf("getCoveredRanges fail: %v", err)
	}
	want := []MSRange{{Start: 150, Stop: 240}}
	if !reflect.DeepEqual(covered, want) {
		t.Fatalf("covered mismatch\nwant=%+v\ngot =%+v", want, covered)
	}
}

func TestGetCoveredRangesCacheFalseSpanMasksStaleDB(t *testing.T) {
	const (
		sid = int32(90040)
		tbl = "bar_crypto_1m"
		tf  = "1m"
	)
	covSess := testQueries(t, staleCoveredRangeDB{}, true)
	srangesCacheUpdateOn(covSess, sid, tbl, tf, []srangeSpan{{StartMs: 100, StopMs: 200, HasData: false}})
	t.Cleanup(func() { covSess.deleteCachedSRanges(sid, tbl, tf) })

	covered, err := covSess.getCoveredRanges(context.Background(), sid, tbl, tf, 100, 200)
	if err != nil {
		t.Fatalf("getCoveredRanges fail: %v", err)
	}
	if len(covered) != 0 {
		t.Fatalf("expected false cache span to hide stale DB coverage, got %+v", covered)
	}
}

func TestGetCoveredRangesCacheTouchingBoundaryDoesNotMaskDB(t *testing.T) {
	const (
		sid = int32(90041)
		tbl = "bar_crypto_1m"
		tf  = "1m"
	)
	covSess := testQueries(t, staleCoveredRangeDB{}, true)
	srangesCacheUpdateOn(covSess, sid, tbl, tf, []srangeSpan{{StartMs: 100, StopMs: 200, HasData: false}})
	t.Cleanup(func() { covSess.deleteCachedSRanges(sid, tbl, tf) })

	covered, err := covSess.getCoveredRanges(context.Background(), sid, tbl, tf, 200, 300)
	if err != nil {
		t.Fatalf("getCoveredRanges fail: %v", err)
	}
	want := []MSRange{{Start: 200, Stop: 300}}
	if !reflect.DeepEqual(covered, want) {
		t.Fatalf("expected touching false cache span not to mask DB coverage\nwant=%+v\ngot =%+v", want, covered)
	}
}

func TestGetCoveredRangesPartialCachePreservesDBCoverageOutsideWindow(t *testing.T) {
	const (
		sid = int32(90043)
		tbl = "bar_crypto_1m"
		tf  = "1m"
	)
	covSess := testQueries(t, staleCoveredRangeDB{}, true)
	srangesCacheUpdateOn(covSess, sid, tbl, tf, []srangeSpan{{StartMs: 100, StopMs: 200, HasData: false}})
	t.Cleanup(func() { covSess.deleteCachedSRanges(sid, tbl, tf) })

	covered, err := covSess.getCoveredRanges(context.Background(), sid, tbl, tf, 100, 300)
	if err != nil {
		t.Fatalf("getCoveredRanges fail: %v", err)
	}
	want := []MSRange{{Start: 200, Stop: 300}}
	if !reflect.DeepEqual(covered, want) {
		t.Fatalf("partial false cache span must preserve DB coverage outside its window\nwant=%+v\ngot =%+v", want, covered)
	}
}

func TestLoadSRangesSpansFromDBDoesNotRollbackCache(t *testing.T) {
	const (
		sid = int32(90042)
		tbl = "bar_crypto_1m"
		tf  = "1m"
	)
	wantCache := []srangeSpan{{StartMs: 100, StopMs: 200, HasData: false}}
	covSess := testQueries(t, staleCoveredRangeDB{}, true)
	srangesCacheUpdateOn(covSess, sid, tbl, tf, wantCache)
	t.Cleanup(func() { covSess.deleteCachedSRanges(sid, tbl, tf) })

	if _, err := covSess.loadSRangesSpansFromDB(context.Background(), sid, tbl, tf, 200, 300); err != nil {
		t.Fatalf("loadSRangesSpansFromDB fail: %v", err)
	}
	got, ok := covSess.cachedSRangeSpans(sid, tbl, tf)
	if !ok || !reflect.DeepEqual(got, wantCache) {
		t.Fatalf("expected DB-only load to leave cache intact\nwant=%+v\ngot =%+v ok=%v", wantCache, got, ok)
	}
}

type staleCoveredRangeDB struct{}

func (staleCoveredRangeDB) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (staleCoveredRangeDB) Query(_ context.Context, _ string, args ...interface{}) (pgx.Rows, error) {
	return &staleCoveredRows{
		idx:     -1,
		startMS: args[3].(int64),
		stopMS:  args[4].(int64),
	}, nil
}

func (staleCoveredRangeDB) QueryRow(context.Context, string, ...interface{}) pgx.Row {
	return staleCoveredRow{}
}

func (staleCoveredRangeDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

type staleCoveredRow struct{}

func (staleCoveredRow) Scan(...interface{}) error { return nil }

type staleCoveredRows struct {
	idx        int
	startMS    int64
	stopMS     int64
	knownEmpty bool
}

func (r *staleCoveredRows) Close()                                       {}
func (r *staleCoveredRows) Err() error                                   { return nil }
func (r *staleCoveredRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *staleCoveredRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *staleCoveredRows) RawValues() [][]byte                          { return nil }
func (r *staleCoveredRows) Conn() *pgx.Conn                              { return nil }
func (r *staleCoveredRows) TypeMap() *pgtype.Map                         { return nil }
func (r *staleCoveredRows) Values() ([]any, error)                       { return []any{r.startMS, r.stopMS, true}, nil }

func (r *staleCoveredRows) Next() bool {
	r.idx++
	return r.idx == 0
}

func (r *staleCoveredRows) Scan(dest ...any) error {
	*(dest[0].(*int64)) = r.startMS
	*(dest[1].(*int64)) = r.stopMS
	*(dest[2].(*bool)) = !r.knownEmpty
	return nil
}

func TestUpdateSRangesRandomInvariant(t *testing.T) {
	ensureQDBPool(t)
	const (
		sid = int32(90005)
		tbl = "bar_crypto_1m"
		tf  = "1m"
	)
	cleanSRanges(t, sid, tbl, tf)

	rng := rand.New(rand.NewSource(20260207))
	for i := 0; i < 200; i++ {
		start := int64(rng.Intn(2000)) * 1_000
		stop := start + int64(rng.Intn(90)+10)*1_000
		hasData := rng.Intn(2) == 1
		mustUpdateRange(t, sid, tbl, tf, start, stop, hasData)

		rows := listSnapshots(t, sid, tbl, tf)
		assertNoOverlapAndNoSameStateTouchAt(t, i, rows)
		for _, r := range rows {
			if r.StartMs >= r.StopMs {
				t.Fatalf("invalid range found: %+v", r)
			}
		}

		wantCovered := make([]MSRange, 0, len(rows))
		for _, r := range rows {
			if r.HasData {
				wantCovered = append(wantCovered, MSRange{Start: r.StartMs, Stop: r.StopMs})
			}
		}
		covSess, covConn, err2 := integrationConn(context.Background())
		if err2 != nil {
			t.Fatalf("Conn fail: %v", err2)
		}
		gotCovered, err := covSess.getCoveredRanges(context.Background(), sid, tbl, tf, 0, 1<<62)
		covConn.Release()
		if err != nil {
			t.Fatalf("getCoveredRanges fail: %v", err)
		}
		if !reflect.DeepEqual(gotCovered, wantCovered) {
			t.Fatalf("covered mismatch at step=%d\nwant=%+v\ngot =%+v", i, wantCovered, gotCovered)
		}
	}
}

// mustUpdateWithHoles calls UpdateSRangesWithHoles and waits for WAL to commit.
func mustUpdateWithHoles(t *testing.T, sid int32, tbl, tf string, startMs, stopMs int64, holes []MSRange) {
	t.Helper()
	sess, conn, err2 := integrationConn(context.Background())
	if err2 != nil {
		t.Fatalf("Conn fail: %v", err2)
	}
	defer conn.Release()
	if err := sess.UpdateSRangesWithHoles(context.Background(), sid, tbl, tf, startMs, stopMs, holes); err != nil {
		t.Fatalf("UpdateSRangesWithHoles fail: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
}

// TestUpdateSRangesWithHolesNoHoles verifies that the entire window is marked has_data=true
// when no holes are provided.
func TestUpdateSRangesWithHolesNoHoles(t *testing.T) {
	ensureQDBPool(t)
	const (
		sid = int32(90010)
		tbl = "bar_crypto_1h"
		tf  = "1h"
	)
	cleanSRanges(t, sid, tbl, tf)

	mustUpdateWithHoles(t, sid, tbl, tf, 1000, 5000, nil)

	got := listSnapshots(t, sid, tbl, tf)
	want := []srangeSnapshot{{StartMs: 1000, StopMs: 5000, HasData: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("want=%+v got=%+v", want, got)
	}
}

// TestUpdateSRangesWithHolesSingleHole is the exact scenario that was broken:
// a window with one hole produces [true, false, true] in a single atomic write,
// so that LATEST BY always returns the correct has_data=true for non-hole regions.
func TestUpdateSRangesWithHolesSingleHole(t *testing.T) {
	ensureQDBPool(t)
	const (
		sid = int32(90011)
		tbl = "bar_crypto_1h"
		tf  = "1h"
	)
	cleanSRanges(t, sid, tbl, tf)

	// Window [1000, 9000), hole in the middle [4000, 5000).
	mustUpdateWithHoles(t, sid, tbl, tf, 1000, 9000, []MSRange{{Start: 4000, Stop: 5000}})

	got := listSnapshots(t, sid, tbl, tf)
	want := []srangeSnapshot{
		{StartMs: 1000, StopMs: 4000, HasData: true},
		{StartMs: 4000, StopMs: 5000, HasData: false},
		{StartMs: 5000, StopMs: 9000, HasData: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("want=%+v\ngot =%+v", want, got)
	}
	assertNoOverlapAndNoSameStateTouch(t, got)
}

// TestUpdateSRangesWithHolesHoleCoversAll ensures that when the single hole equals the
// entire window the result is one has_data=false segment (no spurious true segments).
func TestUpdateSRangesWithHolesHoleCoversAll(t *testing.T) {
	ensureQDBPool(t)
	const (
		sid = int32(90012)
		tbl = "bar_crypto_1h"
		tf  = "1h"
	)
	cleanSRanges(t, sid, tbl, tf)

	mustUpdateWithHoles(t, sid, tbl, tf, 1000, 9000, []MSRange{{Start: 1000, Stop: 9000}})

	got := listSnapshots(t, sid, tbl, tf)
	want := []srangeSnapshot{{StartMs: 1000, StopMs: 9000, HasData: false}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("want=%+v got=%+v", want, got)
	}
}

// TestUpdateSRangesWithHolesOverwritesPrevious verifies that a second call correctly
// overwrites the previous state (the bug scenario: previous false spans being read and
// the new true spans surviving in LATEST BY).
func TestUpdateSRangesWithHolesOverwritesPrevious(t *testing.T) {
	ensureQDBPool(t)
	const (
		sid = int32(90013)
		tbl = "bar_crypto_1h"
		tf  = "1h"
	)
	cleanSRanges(t, sid, tbl, tf)

	// First call: entire window is a hole (no data downloaded yet).
	mustUpdateWithHoles(t, sid, tbl, tf, 1000, 9000, []MSRange{{Start: 1000, Stop: 9000}})
	got := listSnapshots(t, sid, tbl, tf)
	if len(got) != 1 || got[0].HasData {
		t.Fatalf("after first call want single false span, got=%+v", got)
	}

	// Second call: data is now downloaded, no holes remain.
	mustUpdateWithHoles(t, sid, tbl, tf, 1000, 9000, nil)
	got = listSnapshots(t, sid, tbl, tf)
	want := []srangeSnapshot{{StartMs: 1000, StopMs: 9000, HasData: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("after second call want=%+v got=%+v", want, got)
	}
}
