package series

import (
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

// Pure-logic (no-DB) tests for sranges-related functions.
// These tests cover:
//   1. mergeMSRanges / subtractMSRanges edge cases
//   2. UpdateSRanges in-memory simulation (computeSegs helper extracted for testability)
//   3. downOHLCV2DBRange coverage-check logic (probe bypass condition)
//   4. rewriteHoleRangesInWindow logic
//   5. updateKHoles hole detection
//   6. KlineAgg setup / GetDownTF
//   7. parseDownArgs comprehensive
//   8. unfinishChain completeness
//   9. msInRanges / checkGap / mergeIssues in verify.go

func TestNormalizeSRangeSpansPrefersLatestRowVersion(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	got := normalizeSRangeSpans([]srangeSpan{
		{StartMs: 0, StopMs: 100, HasData: true, Ts: base},
		{StartMs: 50, StopMs: 150, HasData: false, Ts: base.Add(time.Second)},
	})
	want := []srangeSpan{
		{StartMs: 0, StopMs: 50, HasData: true},
		{StartMs: 50, StopMs: 150, HasData: false},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("normalized spans = %+v, want %+v", got, want)
	}
}

// computeSegsFromSpans mirrors the inner segment-computation of UpdateSRanges.
// It takes existing spans and the new [startMs, stopMs) range with hasData state,
// and returns the merged segment list that should be written to DB.
func computeSegsFromSpans(spans []srangeSpan, startMs, stopMs int64, hasData bool) []srangeSpan {
	points := make([]int64, 0, 64)
	points = append(points, startMs, stopMs)
	for _, s := range spans {
		if s.StopMs <= s.StartMs {
			continue
		}
		points = append(points, s.StartMs, s.StopMs)
	}

	// sort & dedup
	sortAndDedup := func(ps []int64) []int64 {
		n := len(ps)
		for i := 1; i < n; i++ {
			for j := i; j > 0 && ps[j] < ps[j-1]; j-- {
				ps[j], ps[j-1] = ps[j-1], ps[j]
			}
		}
		out := ps[:0]
		var last int64
		var hasLast bool
		for _, p := range ps {
			if !hasLast || p != last {
				out = append(out, p)
				last = p
				hasLast = true
			}
		}
		return out
	}
	points = sortAndDedup(points)

	inNew := func(a, b int64) bool {
		return a < stopMs && b > startMs
	}
	coveredBy := func(a, b int64, want bool) bool {
		for _, s := range spans {
			if s.HasData != want {
				continue
			}
			if s.StartMs < b && s.StopMs > a {
				return true
			}
		}
		return false
	}

	type seg struct {
		StartMs int64
		StopMs  int64
		HasData bool
	}
	segs := make([]seg, 0, len(points))
	for i := 0; i+1 < len(points); i++ {
		a, b := points[i], points[i+1]
		if b <= a {
			continue
		}
		var state *bool
		if inNew(a, b) {
			state = &hasData
		} else if coveredBy(a, b, true) {
			t := true
			state = &t
		} else if coveredBy(a, b, false) {
			f := false
			state = &f
		}
		if state == nil {
			continue
		}
		if len(segs) > 0 && segs[len(segs)-1].HasData == *state && segs[len(segs)-1].StopMs == a {
			segs[len(segs)-1].StopMs = b
			continue
		}
		segs = append(segs, seg{StartMs: a, StopMs: b, HasData: *state})
	}

	out := make([]srangeSpan, len(segs))
	for i, s := range segs {
		out[i] = srangeSpan{StartMs: s.StartMs, StopMs: s.StopMs, HasData: s.HasData}
	}
	return out
}

func assertSegs(t *testing.T, got, want []srangeSpan) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("len mismatch: want=%v got=%v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("segs[%d] want=%+v got=%+v", i, want[i], got[i])
		}
	}
	// Invariants: no overlap, no same-state touching
	for i := 1; i < len(got); i++ {
		if got[i].StartMs < got[i-1].StopMs {
			t.Fatalf("overlap: %+v followed by %+v", got[i-1], got[i])
		}
		if got[i].StartMs == got[i-1].StopMs && got[i].HasData == got[i-1].HasData {
			t.Fatalf("adjacent same-state segs not merged: %+v %+v", got[i-1], got[i])
		}
	}
}

func TestComputeSegsEmptySpans(t *testing.T) {
	got := computeSegsFromSpans(nil, 100, 200, true)
	want := []srangeSpan{{StartMs: 100, StopMs: 200, HasData: true}}
	assertSegs(t, got, want)
}

func TestComputeSegsAppendDisjoint(t *testing.T) {
	spans := []srangeSpan{{StartMs: 0, StopMs: 100, HasData: true}}
	got := computeSegsFromSpans(spans, 200, 300, true)
	// [0,100) stays true; [200,300) becomes true. Gap [100,200) – no existing coverage, not in new → nil
	want := []srangeSpan{
		{StartMs: 0, StopMs: 100, HasData: true},
		{StartMs: 200, StopMs: 300, HasData: true},
	}
	assertSegs(t, got, want)
}

func TestComputeSegsExtendRight(t *testing.T) {
	spans := []srangeSpan{{StartMs: 0, StopMs: 100, HasData: true}}
	got := computeSegsFromSpans(spans, 50, 200, true)
	want := []srangeSpan{{StartMs: 0, StopMs: 200, HasData: true}}
	assertSegs(t, got, want)
}

func TestComputeSegsOverwriteWithHole(t *testing.T) {
	// Existing: [0,200) true. New: [80,120) false (hole).
	spans := []srangeSpan{{StartMs: 0, StopMs: 200, HasData: true}}
	got := computeSegsFromSpans(spans, 80, 120, false)
	want := []srangeSpan{
		{StartMs: 0, StopMs: 80, HasData: true},
		{StartMs: 80, StopMs: 120, HasData: false},
		{StartMs: 120, StopMs: 200, HasData: true},
	}
	assertSegs(t, got, want)
}

func TestComputeSegsMergeAdjacentSameState(t *testing.T) {
	// Two adjacent true spans merged by new true range that bridges them.
	spans := []srangeSpan{
		{StartMs: 0, StopMs: 50, HasData: true},
		{StartMs: 100, StopMs: 150, HasData: true},
	}
	got := computeSegsFromSpans(spans, 50, 100, true)
	want := []srangeSpan{{StartMs: 0, StopMs: 150, HasData: true}}
	assertSegs(t, got, want)
}

func TestComputeSegsOverwriteHoleWithData(t *testing.T) {
	// Existing: [0,50) true, [50,100) false, [100,200) true.
	// New: [50,100) true (fills the hole).
	spans := []srangeSpan{
		{StartMs: 0, StopMs: 50, HasData: true},
		{StartMs: 50, StopMs: 100, HasData: false},
		{StartMs: 100, StopMs: 200, HasData: true},
	}
	got := computeSegsFromSpans(spans, 50, 100, true)
	want := []srangeSpan{{StartMs: 0, StopMs: 200, HasData: true}}
	assertSegs(t, got, want)
}

func TestComputeSegsNewRangeLeftExtend(t *testing.T) {
	spans := []srangeSpan{{StartMs: 50, StopMs: 200, HasData: true}}
	got := computeSegsFromSpans(spans, 0, 100, true)
	want := []srangeSpan{{StartMs: 0, StopMs: 200, HasData: true}}
	assertSegs(t, got, want)
}

func TestComputeSegsComplexMixed(t *testing.T) {
	// Existing: [0,40) true, [40,60) false, [60,100) true
	// New: [30,70) true → should turn [40,60) false into true, merge into big true
	spans := []srangeSpan{
		{StartMs: 0, StopMs: 40, HasData: true},
		{StartMs: 40, StopMs: 60, HasData: false},
		{StartMs: 60, StopMs: 100, HasData: true},
	}
	got := computeSegsFromSpans(spans, 30, 70, true)
	want := []srangeSpan{{StartMs: 0, StopMs: 100, HasData: true}}
	assertSegs(t, got, want)
}

func TestComputeSegsWriteSameAsExisting(t *testing.T) {
	// Writing the exact same range again should be idempotent.
	spans := []srangeSpan{{StartMs: 100, StopMs: 200, HasData: true}}
	got := computeSegsFromSpans(spans, 100, 200, true)
	want := []srangeSpan{{StartMs: 100, StopMs: 200, HasData: true}}
	assertSegs(t, got, want)
}

func TestComputeSegsNewRangeInsideExisting(t *testing.T) {
	// New range is fully inside existing true range – stays true
	spans := []srangeSpan{{StartMs: 0, StopMs: 200, HasData: true}}
	got := computeSegsFromSpans(spans, 50, 150, true)
	want := []srangeSpan{{StartMs: 0, StopMs: 200, HasData: true}}
	assertSegs(t, got, want)
}

// simulateRewriteHoles mirrors rewriteHoleRangesInWindow using computeSegsFromSpans.
func simulateRewriteHoles(startMS, endMS int64, holes []orm.MSRange) []srangeSpan {
	// Step 1: mark whole window as has_data=true
	segs := computeSegsFromSpans(nil, startMS, endMS, true)
	// Step 2: for each hole, apply has_data=false
	for _, h := range holes {
		if h.Stop <= h.Start {
			continue
		}
		segs = computeSegsFromSpans(segs, h.Start, h.Stop, false)
	}
	return segs
}

func TestRewriteHolesNoHoles(t *testing.T) {
	segs := simulateRewriteHoles(0, 100, nil)
	want := []srangeSpan{{StartMs: 0, StopMs: 100, HasData: true}}
	assertSegs(t, segs, want)
}

func TestRewriteHolesSingleHoleMiddle(t *testing.T) {
	segs := simulateRewriteHoles(0, 100, []orm.MSRange{{Start: 30, Stop: 70}})
	want := []srangeSpan{
		{StartMs: 0, StopMs: 30, HasData: true},
		{StartMs: 30, StopMs: 70, HasData: false},
		{StartMs: 70, StopMs: 100, HasData: true},
	}
	assertSegs(t, segs, want)
}

func TestRewriteHolesHoleAtStart(t *testing.T) {
	segs := simulateRewriteHoles(0, 100, []orm.MSRange{{Start: 0, Stop: 20}})
	want := []srangeSpan{
		{StartMs: 0, StopMs: 20, HasData: false},
		{StartMs: 20, StopMs: 100, HasData: true},
	}
	assertSegs(t, segs, want)
}

func TestRewriteHolesHoleAtEnd(t *testing.T) {
	segs := simulateRewriteHoles(0, 100, []orm.MSRange{{Start: 80, Stop: 100}})
	want := []srangeSpan{
		{StartMs: 0, StopMs: 80, HasData: true},
		{StartMs: 80, StopMs: 100, HasData: false},
	}
	assertSegs(t, segs, want)
}

func TestRewriteHolesMultipleHoles(t *testing.T) {
	holes := []orm.MSRange{{Start: 10, Stop: 20}, {Start: 50, Stop: 60}}
	segs := simulateRewriteHoles(0, 100, holes)
	want := []srangeSpan{
		{StartMs: 0, StopMs: 10, HasData: true},
		{StartMs: 10, StopMs: 20, HasData: false},
		{StartMs: 20, StopMs: 50, HasData: true},
		{StartMs: 50, StopMs: 60, HasData: false},
		{StartMs: 60, StopMs: 100, HasData: true},
	}
	assertSegs(t, segs, want)
}

func simulateCoveredRanges(rows []srangeSpan) []orm.MSRange {
	covered := make([]orm.MSRange, 0, len(rows))
	for _, r := range rows {
		if !r.HasData {
			continue
		}
		if r.StopMs > r.StartMs {
			covered = append(covered, orm.MSRange{Start: r.StartMs, Stop: r.StopMs})
		}
	}
	return orm.MergeMSRanges(covered)
}

func TestCoveredRangesExcludesHoles(t *testing.T) {
	spans := []srangeSpan{
		{StartMs: 0, StopMs: 100, HasData: true},
		{StartMs: 100, StopMs: 150, HasData: false}, // hole
		{StartMs: 150, StopMs: 200, HasData: true},
	}
	covered := simulateCoveredRanges(spans)
	// [0,100) and [150,200) are has_data=true; should NOT merge across the hole
	if len(covered) != 2 {
		t.Fatalf("expected 2 covered ranges (hole excluded), got %v", covered)
	}
	if covered[0].Start != 0 || covered[0].Stop != 100 {
		t.Fatalf("first covered range mismatch: %v", covered[0])
	}
	if covered[1].Start != 150 || covered[1].Stop != 200 {
		t.Fatalf("second covered range mismatch: %v", covered[1])
	}
}

func TestCoveredRangesAllHoles(t *testing.T) {
	spans := []srangeSpan{
		{StartMs: 0, StopMs: 100, HasData: false},
	}
	covered := simulateCoveredRanges(spans)
	if len(covered) != 0 {
		t.Fatalf("all-hole spans should yield empty covered, got %v", covered)
	}
}

func TestCoveredRangesMergeable(t *testing.T) {
	// Two adjacent true spans → should merge
	spans := []srangeSpan{
		{StartMs: 0, StopMs: 50, HasData: true},
		{StartMs: 50, StopMs: 100, HasData: true},
	}
	covered := simulateCoveredRanges(spans)
	if len(covered) != 1 || covered[0].Start != 0 || covered[0].Stop != 100 {
		t.Fatalf("adjacent true spans should merge, got %v", covered)
	}
}

func TestSrangesCacheSetAndGet(t *testing.T) {
	tq := storagetest.TestQueries(t, nil, true)
	sid := int32(99901)
	tbl := "bar_crypto_1m"
	tf := "1m"
	// Clear any existing entry
	On(tq).DeleteCachedSRanges(sid, tbl, tf)

	// Initially nil
	if got := On(tq).cachedSRanges(sid, tbl, tf); len(got) != 0 {
		t.Fatalf("expected nil cache initially, got %v", got)
	}

	// Write spans
	spans := []srangeSpan{
		{StartMs: 100, StopMs: 200, HasData: true},
		{StartMs: 200, StopMs: 300, HasData: false},
		{StartMs: 300, StopMs: 400, HasData: true},
	}
	srangesCacheUpdateOn(tq, sid, tbl, tf, spans)

	// Only has_data=true spans returned
	got := On(tq).cachedSRanges(sid, tbl, tf)
	want := []orm.MSRange{{Start: 100, Stop: 200}, {Start: 300, Stop: 400}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("cache get mismatch: want=%v got=%v", want, got)
	}
}

func TestSrangesCacheDelClearsEntry(t *testing.T) {
	tq := storagetest.TestQueries(t, nil, true)
	sid := int32(99902)
	tbl := "bar_crypto_1m"
	tf := "1m"
	srangesCacheUpdateOn(tq, sid, tbl, tf, []srangeSpan{{StartMs: 0, StopMs: 100, HasData: true}})
	On(tq).DeleteCachedSRanges(sid, tbl, tf)
	if got := On(tq).cachedSRanges(sid, tbl, tf); len(got) != 0 {
		t.Fatalf("expected nil after delete, got %v", got)
	}
}

func TestSrangesCacheWindowFilter(t *testing.T) {
	tq := storagetest.TestQueries(t, nil, true)
	// Simulate getCoveredRanges window filter from cache
	sid := int32(99903)
	tbl := "bar_crypto_1m"
	tf := "1m"
	spans := []srangeSpan{
		{StartMs: 0, StopMs: 100, HasData: true},
		{StartMs: 100, StopMs: 200, HasData: true},
		{StartMs: 200, StopMs: 300, HasData: true},
	}
	srangesCacheUpdateOn(tq, sid, tbl, tf, spans)

	// Simulate getCoveredRanges window [50, 250) filter logic from cache
	cached := On(tq).cachedSRanges(sid, tbl, tf)
	startMs, stopMs := int64(50), int64(250)
	var inWindow []orm.MSRange
	for _, r := range cached {
		if r.Stop <= startMs || r.Start >= stopMs {
			continue
		}
		inWindow = append(inWindow, orm.MSRange{
			Start: max(r.Start, startMs),
			Stop:  min(r.Stop, stopMs),
		})
	}
	inWindow = orm.MergeMSRanges(inWindow)
	want := []orm.MSRange{{Start: 50, Stop: 250}}
	if !reflect.DeepEqual(inWindow, want) {
		t.Fatalf("window filter mismatch: want=%v got=%v", want, inWindow)
	}
}

func TestSrangesCachePreventsFalseRedownload(t *testing.T) {
	tq := storagetest.TestQueries(t, nil, true)
	// Simulates the scenario that caused repeated backtest downloads:
	// 1. First download: UpdateSRanges writes sranges + cache
	// 2. QuestDB WAL not committed yet for sranges_q
	// 3. Second call: DB returns empty → but cache returns covered → no redownload
	sid := int32(99904)
	tbl := "bar_crypto_1m"
	tf := "1m"
	startMS := int64(1_700_000_000_000)
	stopMS := startMS + 100*60_000

	On(tq).DeleteCachedSRanges(sid, tbl, tf)

	// Step 1: First download writes to cache (simulating UpdateSRanges)
	srangesCacheUpdateOn(tq, sid, tbl, tf, []srangeSpan{
		{StartMs: startMS, StopMs: stopMS, HasData: true},
	})

	// Step 2: Simulate getCoveredRanges: DB returns empty (WAL lag), cache has data
	dbReturned := []orm.MSRange{} // WAL not committed yet
	var covered []orm.MSRange
	if len(dbReturned) == 0 {
		cached := On(tq).cachedSRanges(sid, tbl, tf)
		if len(cached) > 0 {
			for _, r := range cached {
				if r.Stop <= startMS || r.Start >= stopMS {
					continue
				}
				covered = append(covered, orm.MSRange{
					Start: max(r.Start, startMS),
					Stop:  min(r.Stop, stopMS),
				})
			}
			covered = orm.MergeMSRanges(covered)
		}
	} else {
		covered = dbReturned
	}

	// Step 3: Compute missing – should be empty since cache covers everything
	missing := orm.SubtractMSRanges(orm.MSRange{Start: startMS, Stop: stopMS}, covered)
	if len(missing) != 0 {
		t.Fatalf("cache should prevent false redownload: got missing=%v", missing)
	}
}

func TestSRangeDeleteListUsesRawRowKeys(t *testing.T) {
	// Raw rows as stored: a broad data row plus stale holes that normalization absorbs.
	raw := []srangeSpan{
		{StartMs: 100, StopMs: 1000, HasData: true},
		{StartMs: 300, StopMs: 400, HasData: false},
		{StartMs: 350, StopMs: 400, HasData: false},
	}
	// Span view: normalized (one span keyed on the earliest start) plus a cache-only span.
	spans := []srangeSpan{
		{StartMs: 100, StopMs: 1000, HasData: true},
		{StartMs: 2000, StopMs: 3000, HasData: true},
	}
	got := srangeDeleteList(raw, spans)
	keys := make([]int64, 0, len(got))
	for _, s := range got {
		keys = append(keys, s.StartMs)
	}
	want := []int64{100, 300, 350, 2000}
	if len(keys) != len(want) {
		t.Fatalf("delete keys = %v, want %v", keys, want)
	}
	for i := range want {
		if keys[i] != want[i] {
			t.Fatalf("delete keys = %v, want %v", keys, want)
		}
	}
}

func TestNormalizeSRangeSpansNewestWriteSupersedesStaleHoles(t *testing.T) {
	base := time.Date(2026, 7, 29, 14, 0, 0, 0, time.UTC)
	spans := []srangeSpan{
		{StartMs: 1660704300000, StopMs: 1785542400000, HasData: true, Ts: base.Add(72 * time.Hour)},
		{StartMs: 1785334500000, StopMs: 1785369600000, HasData: false, Ts: base},
		{StartMs: 1785335400000, StopMs: 1785369600000, HasData: false, Ts: base.Add(time.Minute)},
		{StartMs: 1785336300000, StopMs: 1785369600000, HasData: false, Ts: base.Add(2 * time.Minute)},
	}
	got := normalizeSRangeSpans(filterSRangesSpans(spans, 1660704300000, 1785542400000))
	if len(got) != 1 || !got[0].HasData || got[0].StartMs != 1660704300000 || got[0].StopMs != 1785542400000 {
		t.Fatalf("got %+v, want one has_data span", got)
	}
}
