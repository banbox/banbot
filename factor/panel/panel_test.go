package fpanel

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/banbox/banbot/factor/core/coretest"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
)

func utc(y, m, d, hh, mm int) int64 {
	return time.Date(y, time.Month(m), d, hh, mm, 0, 0, time.UTC).UnixMilli()
}

func testCalendar(t testing.TB, tz string, sessions []calendar.Template, from, to int32, holidays ...int32) *calendar.Calendar {
	t.Helper()
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{Sessions: sessions, TZ: tz, From: from, To: to, Holidays: holidays}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

// cnCalendar trades 09:30-11:30 and 13:00-15:00 Shanghai time; usCalendar 09:30-16:00 New York time.
func cnCalendar(t testing.TB, from, to int32, holidays ...int32) *calendar.Calendar {
	return testCalendar(t, "Asia/Shanghai", []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}}, from, to, holidays...)
}

func usCalendar(t testing.TB, from, to int32, holidays ...int32) *calendar.Calendar {
	return testCalendar(t, "America/New_York", []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 960}}, from, to, holidays...)
}

func TestPanelGridFollowsReferenceCalendar(t *testing.T) {
	cn := cnCalendar(t, 20231225, 20240131, 20240101)
	grid, err := NewPanelGrid("cn", cn, utc(2023, 12, 29, 12, 0), utc(2024, 1, 5, 23, 0))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(grid.Dates) != "[20240102 20240103 20240104 20240105]" {
		t.Fatalf("dates: %v", grid.Dates)
	}
	for i, date := range grid.Dates {
		if want := utc(2024, 1, int(date%100), 7, 0); grid.Times[i] != want { // 15:00 Shanghai
			t.Fatalf("grid time of %d: %d, want the session close %d", date, grid.Times[i], want)
		}
	}
	if grid.PrevTime != utc(2023, 12, 29, 7, 0) {
		t.Fatalf("previous close: %d", grid.PrevTime)
	}
	// A close exactly at the range end is included, one exactly at its start is not.
	edge, _ := NewPanelGrid("cn", cn, utc(2024, 1, 2, 7, 0), utc(2024, 1, 4, 7, 0))
	if fmt.Sprint(edge.Dates) != "[20240103 20240104]" {
		t.Fatalf("half-open range: %v", edge.Dates)
	}
	full, err := NewPanelGrid("", nil, utc(2023, 12, 30, 5, 0), utc(2024, 1, 2, 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(full.Dates) != "[20231230 20231231 20240101]" || full.Times[2] != utc(2024, 1, 2, 0, 0) || full.CalendarID != calendar.FullDayID {
		t.Fatalf("always-open grid: %+v", full)
	}
	spans := full.spans()
	if len(spans) != 2 || spans[0].year != 2023 || spans[0].hi != 2 || spans[1].lo != 2 {
		t.Fatalf("year chunks: %+v", spans)
	}
	ids := map[int32]string{1: "cn", 2: "cn", 3: "us", 4: "24x7", 5: ""}
	if got := MajorityCalendar([]int32{1, 2, 3, 4, 5, 6}, func(sid int32) (string, bool) { id, ok := ids[sid]; return id, ok }); got != "cn" {
		t.Fatalf("majority calendar: %q", got)
	}
	if got := MajorityCalendar([]int32{3, 4}, func(sid int32) (string, bool) { return ids[sid], true }); got != "24x7" {
		t.Fatalf("tie goes to the smaller id: %q", got)
	}
}

// mixedCalendarPanel aligns an A-share instrument (suspended on Jul 3), a US instrument (holiday Jul 4) and an
// always-open instrument on the A-share grid of the first week of July 2024. Bar values are the day of month of
// the bar's own trading date.
func mixedCalendarPanel(t *testing.T, opt AlignOptions) (*Panel, *calendar.Calendar) {
	t.Helper()
	cn := cnCalendar(t, 20240601, 20240731)
	us := usCalendar(t, 20240601, 20240731, 20240704)
	grid, err := NewPanelGrid("cn", cn, utc(2024, 6, 30, 0, 0), utc(2024, 7, 8, 23, 0))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(grid.Dates) != "[20240701 20240702 20240703 20240704 20240705 20240708]" {
		t.Fatalf("reference dates: %v", grid.Dates)
	}
	series := map[int32]*BarSeries{1: {}, 2: {}, 3: {}}
	for _, day := range []int{1, 2, 4, 5, 8} { // suspended on Jul 3
		series[1].End = append(series[1].End, utc(2024, 7, day, 7, 0))
		series[1].Values = append(series[1].Values, float64(day))
	}
	series[2].End, series[2].Values = []int64{utc(2024, 6, 28, 20, 0)}, []float64{28}
	for _, day := range []int{1, 2, 3, 5, 8} { // closed on Jul 4; closes at 20:00 UTC, after the A-share close
		series[2].End = append(series[2].End, utc(2024, 7, day, 20, 0))
		series[2].Values = append(series[2].Values, float64(day))
	}
	for day := 1; day <= 9; day++ { // the UTC day ending at midnight of `day` is day-1
		series[3].End = append(series[3].End, utc(2024, 7, day, 0, 0))
		series[3].Values = append(series[3].Values, float64(day-1))
	}
	if opt.CalendarOf == nil {
		opt.CalendarOf = func(sid int32) *calendar.Calendar { return map[int32]*calendar.Calendar{1: cn, 2: us}[sid] }
	}
	panel, err := AlignBars("close", grid, []int32{1, 2, 3}, func(sid int32) *BarSeries { return series[sid] }, opt)
	if err != nil {
		t.Fatal(err)
	}
	return panel, us
}

func TestAlignBarsAcrossCalendarsStaleAndNoLeak(t *testing.T) {
	panel, _ := mixedCalendarPanel(t, AlignOptions{})
	type cell struct {
		value float64
		stale bool
	}
	want := [][]cell{ // rows: Jul 1, 2, 3, 4, 5, 8; columns: A-share, US, always-open
		{{1, false}, {28, false}, {0, false}}, // US: Friday's close is new since the previous A-share close
		{{2, false}, {1, false}, {1, false}},  // US Jul 2 closes 13h after this grid and is not visible
		{{2, true}, {2, false}, {2, false}},   // A-share instrument suspended: carried and flagged
		{{4, false}, {3, false}, {3, false}},
		{{5, false}, {3, true}, {4, false}}, // US holiday on Jul 4: carried and flagged
		{{8, false}, {5, false}, {7, false}},
	}
	for r, row := range want {
		for c, expected := range row {
			if got := panel.At(r, c); got != expected.value || panel.IsStale(r, c) != expected.stale {
				t.Fatalf("date %d sid %d: value %v stale %v, want %+v", panel.Grid.Dates[r], panel.Sids[c], got, panel.IsStale(r, c), expected)
			}
		}
	}
	// A hard staleness cap invalidates instead of carrying.
	capped, _ := mixedCalendarPanel(t, AlignOptions{MaxStaleMS: 34 * coretest.FinHour})
	if v := capped.At(4, 1); !math.IsNaN(v) {
		t.Fatalf("a value older than the cap must be invalid: %v", v)
	}
	if v := capped.At(2, 0); v != 2 || !capped.IsStale(2, 0) {
		t.Fatalf("a value inside the cap is carried: %v", v)
	}
	// Same-date rule: only a bar of the grid's own trading date is fresh.
	strict, _ := mixedCalendarPanel(t, AlignOptions{Rule: StaleBySameDate})
	for r := 0; r < strict.Rows(); r++ {
		if strict.IsStale(r, 0) != (r == 2) || !strict.IsStale(r, 1) || !strict.IsStale(r, 2) {
			t.Fatalf("same-date staleness at %d: %v %v %v", strict.Grid.Dates[r], strict.IsStale(r, 0), strict.IsStale(r, 1), strict.IsStale(r, 2))
		}
		for c := 0; c < 3; c++ {
			if strict.At(r, c) != panel.At(r, c) {
				t.Fatal("the staleness rule must not change the aligned values")
			}
		}
	}

	// Cross-sections: stale values take part by default and stay flagged; DropStale and Fresh leave them out.
	rank := PanelRank(panel, CSOptions{})
	if got := fmt.Sprint(rank.Row(4)); got != "[2 0 1]" || !rank.IsStale(4, 1) {
		t.Fatalf("default rank on the US holiday: %s", got)
	}
	dropped := PanelRank(panel, CSOptions{DropStale: true})
	if row := dropped.Row(4); row[0] != 1 || !math.IsNaN(row[1]) || row[2] != 0 {
		t.Fatalf("rank without stale values: %v", row)
	}
	fresh := panel.Fresh()
	if !math.IsNaN(fresh.At(4, 1)) || !math.IsNaN(fresh.At(2, 0)) || fresh.At(4, 0) != 5 || fresh.IsStale(4, 1) {
		t.Fatal("Fresh must invalidate exactly the stale cells")
	}
	z := PanelZScore(panel, CSOptions{})
	mean := (5.0 + 3 + 4) / 3
	deviation := math.Sqrt(((5-mean)*(5-mean) + (3-mean)*(3-mean) + (4-mean)*(4-mean)) / 3)
	for c, v := range []float64{5, 3, 4} {
		if got := z.At(4, c); math.Abs(got-(v-mean)/deviation) > 1e-12 {
			t.Fatalf("z-score: %v", got)
		}
	}
	if got := fmt.Sprint(PanelPctRank(panel, CSOptions{}).Row(0)); got != "[0.5 1 0]" {
		t.Fatalf("pct rank: %s", got)
	}

	bad := map[int32]*BarSeries{1: {End: []int64{5, 4}, Values: []float64{1, 2}}}
	if _, err := AlignBars("x", panel.Grid, []int32{1}, func(sid int32) *BarSeries { return bad[sid] }, AlignOptions{}); err == nil {
		t.Fatal("unsorted bars must be rejected")
	}
}

func TestPanelGroupNeutralizeWithMembershipLabels(t *testing.T) {
	grid, _ := NewPanelGrid("", nil, utc(2024, 1, 1, 0, 0), utc(2024, 1, 5, 0, 0)) // closes at midnight of Jan 2..5
	change := grid.Times[2]
	members := refdata.NewMembershipIndex([]*refdata.Membership{
		{Group: refdata.SectorGroup("SW", "A"), Sid: 1},
		{Group: refdata.SectorGroup("SW", "A"), Sid: 2, EndMS: change},
		{Group: refdata.SectorGroup("SW", "B"), Sid: 2, StartMS: change},
		{Group: refdata.SectorGroup("SW", "B"), Sid: 3},
		{Group: refdata.IndexGroup("IDX"), Sid: 1},
		{Group: refdata.IndexGroup("IDX"), Sid: 3, StartMS: change},
	})
	sids := []int32{1, 2, 3, 4}
	panel := NewPanel("x", grid, sids)
	for r := 0; r < panel.Rows(); r++ {
		copy(panel.Row(r), []float64{10, 20, 60, 5})
	}
	groups, err := MembershipGroups(members, "SW", grid, sids)
	if err != nil {
		t.Fatal(err)
	}
	demean, err := PanelGroupDemean(panel, groups, CSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := demean.Row(1); got[0] != -5 || got[1] != 5 || got[2] != 0 || !math.IsNaN(got[3]) {
		t.Fatalf("before the reclassification: %v", got)
	}
	if got := demean.Row(2); got[0] != 0 || got[1] != -20 || got[2] != 20 || !math.IsNaN(got[3]) {
		t.Fatalf("from the reclassification on: %v", got)
	}
	z, _ := PanelGroupZScore(panel, groups, CSOptions{})
	if got := z.Row(3); got[0] != 0 || got[1] != -1 || got[2] != 1 {
		t.Fatalf("group z-score: %v", got)
	}
	rank, _ := PanelGroupRank(panel, groups, true, CSOptions{})
	if got := rank.Row(0); got[0] != 0 || got[1] != 1 || got[2] != 0.5 {
		t.Fatalf("group pct rank: %v", got)
	}
	mask, err := MembershipPanel(members, refdata.IndexGroup("IDX"), grid, sids)
	if err != nil {
		t.Fatal(err)
	}
	universe, err := panel.Where(mask)
	if err != nil {
		t.Fatal(err)
	}
	if got := universe.Row(1); got[0] != 10 || !math.IsNaN(got[2]) {
		t.Fatalf("an instrument added later is outside the universe before its start: %v", got)
	}
	if got := universe.Row(2); got[0] != 10 || got[2] != 60 || !math.IsNaN(got[1]) {
		t.Fatalf("universe from the addition on: %v", got)
	}
	ratio, err := PanelMap2("ratio", panel, universe, func(x, y float64) float64 { return x / y })
	if err != nil || ratio.At(2, 0) != 1 || !math.IsNaN(ratio.At(2, 1)) {
		t.Fatalf("cell-wise combination: %v %v", ratio.Row(2), err)
	}
}

// fakeFinDB stands in for the stored statements: a loader and a change feed over in-memory rows.
type fakeFinDB struct {
	t        testing.TB
	rows     map[string][]*fin.FinRow
	loads    [][]int32
	fpCalls  int
	pubCalls int
}

func (db *fakeFinDB) add(statement string, sid int32, pub, end int64, period string, items map[string]float64) {
	db.rows[statement] = append(db.rows[statement], &fin.FinRow{Sid: sid, PubMS: pub, PeriodEnd: end, Period: period, Currency: "CNY", Items: items})
}

func (db *fakeFinDB) LoadFin(_ context.Context, opts fin.FinLoadOptions) (map[int32]*fin.FinTimeline, error) {
	db.loads = append(db.loads, slices.Clone(opts.Sids))
	out := map[int32]*fin.FinTimeline{}
	for _, sid := range opts.Sids {
		var own []*fin.FinRow
		for _, row := range db.rows[opts.Statement] {
			if row.Sid == sid && (opts.ToMS == 0 || row.PubMS <= opts.ToMS) {
				own = append(own, row)
			}
		}
		if len(own) > 0 {
			out[sid] = coretest.MustTimeline(db.t, sid, opts.Statement, opts.Period, opts.Fields, own)
		}
	}
	return out, nil
}

func (db *fakeFinDB) FinFingerprint(_ context.Context, statement string, fromMS, toMS int64) (fin.FinFingerprint, error) {
	db.fpCalls++
	var fp fin.FinFingerprint
	for _, row := range db.rows[statement] {
		if row.PubMS >= fromMS && (toMS == 0 || row.PubMS < toMS) {
			fp.Rows++
			fp.LastPubMS = max(fp.LastPubMS, row.PubMS)
		}
	}
	return fp, nil
}

func (db *fakeFinDB) FinPublishedBetween(_ context.Context, statement string, fromMS, toMS int64) ([]int32, error) {
	db.pubCalls++
	seen := map[int32]bool{}
	for _, row := range db.rows[statement] {
		if row.PubMS >= fromMS && (toMS == 0 || row.PubMS < toMS) {
			seen[row.Sid] = true
		}
	}
	out := make([]int32, 0, len(seen))
	for sid := range seen {
		out = append(out, sid)
	}
	slices.Sort(out)
	return out, nil
}

func (db *fakeFinDB) rowsOf(statement string, sid int32) []*fin.FinRow {
	var own []*fin.FinRow
	for _, row := range db.rows[statement] {
		if row.Sid == sid {
			own = append(own, row)
		}
	}
	return own
}

// requirePanelMatchesBruteForce checks every cell against an as-of over the raw rows visible at its grid time.
func requirePanelMatchesBruteForce(t *testing.T, db *fakeFinDB, panel *Panel, field string, view fin.FinView, where string) {
	t.Helper()
	for s, sid := range panel.Sids {
		rows := db.rowsOf(fin.FinIncome, sid)
		for r, gridMS := range panel.Grid.Times {
			want := coretest.BruteFinAsOf(rows, field, view, gridMS)
			got := panel.At(r, s)
			if (want.Validity == fcore.Valid) != !math.IsNaN(got) || (want.Validity == fcore.Valid && math.Abs(want.Value-got) > 1e-12) {
				t.Fatalf("%s: sid %d date %d: panel %v, brute force %v", where, sid, panel.Grid.Dates[r], got, want)
			}
		}
	}
}

func samePanelData(a, b *Panel) bool {
	if a.Rows() != b.Rows() || a.Cols() != b.Cols() {
		return false
	}
	for r := 0; r < a.Rows(); r++ {
		x, y := a.Row(r), b.Row(r)
		for i := range x {
			if x[i] != y[i] && !(math.IsNaN(x[i]) && math.IsNaN(y[i])) {
				return false
			}
		}
	}
	return true
}

func TestFinPanelCacheHitInvalidationAndDisk(t *testing.T) {
	db := &fakeFinDB{t: t, rows: map[string][]*fin.FinRow{}}
	sids := []int32{1, 2, 3, 4, 5, 6}
	rng := rand.New(rand.NewSource(11))
	quarterEnd := func(q int) int64 { return time.Date(2020, time.Month(3*(q+1)+1), 0, 0, 0, 0, 0, time.UTC).UnixMilli() }
	// Quarterly reports published 25-55 days after the period end, through the third quarter of 2022 only, so
	// the 2023 window starts empty. sid 6 never reports.
	for _, sid := range sids[:5] {
		for q := 0; q < 11; q++ {
			pub := quarterEnd(q) + int64(25+rng.Intn(30))*panelDayMS + int64(rng.Intn(1000))
			db.add(fin.FinIncome, sid, pub, quarterEnd(q), fin.FinPeriodQuarter, map[string]float64{"net_income": float64(100*int(sid) + q)})
		}
	}
	grid, err := NewPanelGrid("", nil, utc(2021, 1, 1, 0, 0), utc(2024, 1, 1, 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if grid.Len() != 365*3 || len(grid.spans()) != 3 {
		t.Fatalf("three full years expected: %d rows, %d chunks", grid.Len(), len(grid.spans()))
	}
	dir := t.TempDir()
	store, err := NewPanelStore(db, db, 64<<20, dir)
	if err != nil {
		t.Fatal(err)
	}
	spec := FinPanelSpec{Statement: fin.FinIncome, Period: fin.FinPeriodQuarter, Field: "net_income@yoy_growth"}
	ctx := context.Background()
	scratch := func() *Panel {
		t.Helper()
		timelines, _ := (&fakeFinDB{t: t, rows: db.rows}).LoadFin(ctx, fin.FinLoadOptions{Statement: fin.FinIncome, Period: fin.FinPeriodQuarter, Sids: sids, Fields: []string{"net_income"}})
		panel, err := BuildFinPanel(context.Background(), spec, grid, sids, timelines)
		if err != nil {
			t.Fatal(err)
		}
		return panel
	}

	first, stats, err := store.FinPanel(ctx, spec, grid, sids)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Chunks != 3 || stats.Rebuilt != 3 || stats.Hits != 0 || stats.LoaderCalls != 1 || len(db.loads[0]) != len(sids) {
		t.Fatalf("first build: %+v loads %v", stats, db.loads)
	}
	requirePanelMatchesBruteForce(t, db, first, "net_income", fin.FinViewYoYGrowth, "first build")
	if !samePanelData(first, scratch()) {
		t.Fatal("cached build differs from a from-scratch build")
	}

	db.loads = nil
	second, stats, err := store.FinPanel(ctx, spec, grid, sids)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Hits != 3 || stats.Rebuilt != 0 || stats.Refreshed != 0 || stats.LoaderCalls != 0 || len(db.loads) != 0 || db.pubCalls != 0 {
		t.Fatalf("second call must be served from the cache: %+v", stats)
	}
	if &second.Chunks[2].Data[0] != &first.Chunks[2].Data[0] {
		t.Fatal("a cache hit shares the chunk data")
	}

	// A new report published inside 2023: only the 2023 chunk is affected, and only that instrument's column.
	db.add(fin.FinIncome, 3, utc(2023, 5, 10, 9, 0), quarterEnd(12), fin.FinPeriodQuarter, map[string]float64{"net_income": 999})
	third, stats, err := store.FinPanel(ctx, spec, grid, sids)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Hits != 2 || stats.Refreshed != 1 || stats.Rebuilt != 0 || stats.ColumnsRebuilt != 1 || stats.LoaderCalls != 1 || fmt.Sprint(db.loads) != "[[3]]" {
		t.Fatalf("new report in 2023: %+v loads %v", stats, db.loads)
	}
	if &third.Chunks[0].Data[0] != &first.Chunks[0].Data[0] || &third.Chunks[1].Data[0] != &first.Chunks[1].Data[0] {
		t.Fatal("chunks that end before the publication must be reused")
	}
	if !samePanelData(third, scratch()) {
		t.Fatal("refreshed panel differs from a from-scratch build")
	}
	requirePanelMatchesBruteForce(t, db, third, "net_income", fin.FinViewYoYGrowth, "after a new report")
	if samePanelData(second, third) || !samePanelData(second, first) {
		t.Fatal("a panel handed out earlier must keep its data; the refreshed one must differ")
	}
	col := third.SidIndex(3)
	changed := -1
	for r := 0; r < grid.Len(); r++ {
		if a, b := second.At(r, col), third.At(r, col); a != b && !(math.IsNaN(a) && math.IsNaN(b)) {
			changed = r
			break
		}
	}
	if changed < 0 || grid.Times[changed] < utc(2023, 5, 10, 9, 0) || grid.Times[changed-1] >= utc(2023, 5, 10, 9, 0) {
		t.Fatalf("the first changed date must be the first grid time at or after the publication: row %d", changed)
	}

	// A restatement of an old period published in mid 2022: 2021 is untouched, 2022 (its own year) and 2023 (the
	// year after) recompute that instrument's column.
	db.loads = nil
	db.add(fin.FinIncome, 2, utc(2022, 6, 15, 0, 0), quarterEnd(4), fin.FinPeriodQuarter, map[string]float64{"net_income": -5})
	fourth, stats, err := store.FinPanel(ctx, spec, grid, sids)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Hits != 1 || stats.Refreshed != 2 || stats.Rebuilt != 0 || &fourth.Chunks[0].Data[0] != &first.Chunks[0].Data[0] {
		t.Fatalf("restatement published in 2022: %+v", stats)
	}
	// Every instrument published in 2022, so the superset of affected columns is all five reporters.
	if stats.ColumnsRebuilt != 5+5 {
		t.Fatalf("columns recomputed: %+v", stats)
	}
	if !samePanelData(fourth, scratch()) {
		t.Fatal("panel after a restatement differs from a from-scratch build")
	}
	requirePanelMatchesBruteForce(t, db, fourth, "net_income", fin.FinViewYoYGrowth, "after a restatement")

	// A backfill older than the previous year rebuilds the chunk whose oldest window it falls in.
	db.add(fin.FinIncome, 1, utc(2021, 2, 1, 0, 0), quarterEnd(2), fin.FinPeriodQuarter, map[string]float64{"net_income": 7})
	fifth, stats, err := store.FinPanel(ctx, spec, grid, sids)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Refreshed != 2 || stats.Rebuilt != 1 || stats.Hits != 0 {
		t.Fatalf("backfill into 2021: %+v", stats)
	}
	if !samePanelData(fifth, scratch()) {
		t.Fatal("panel after a backfill differs from a from-scratch build")
	}

	// A new process finds the chunks on disk and validates them against the change feed.
	db.loads = nil
	warm, err := NewPanelStore(db, db, 64<<20, dir)
	if err != nil {
		t.Fatal(err)
	}
	sixth, stats, err := warm.FinPanel(ctx, spec, grid, sids)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Hits != 3 || stats.DiskHits != 3 || stats.LoaderCalls != 0 || !samePanelData(sixth, fifth) {
		t.Fatalf("warm start from disk: %+v", stats)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "panel-*.gob"))
	if len(files) != 3 {
		t.Fatalf("one file per chunk: %v", files)
	}
	if err = os.WriteFile(files[0], []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	cold, _ := NewPanelStore(db, db, 64<<20, dir)
	seventh, stats, err := cold.FinPanel(ctx, spec, grid, sids)
	if err != nil || stats.DiskHits != 2 || stats.Rebuilt != 1 || !samePanelData(seventh, fifth) {
		t.Fatalf("a corrupt file is rebuilt: %+v %v", stats, err)
	}

	// Identity: another field, staleness limit, instrument list or grid never reuses a chunk.
	for name, call := range map[string]func() (*Panel, PanelBuildStats, error){
		"field": func() (*Panel, PanelBuildStats, error) {
			return store.FinPanel(ctx, FinPanelSpec{Statement: fin.FinIncome, Period: fin.FinPeriodQuarter, Field: "net_income"}, grid, sids)
		},
		"staleness": func() (*Panel, PanelBuildStats, error) {
			s := spec
			s.MaxAgeMS = 100 * panelDayMS
			return store.FinPanel(ctx, s, grid, sids)
		},
		"universe": func() (*Panel, PanelBuildStats, error) { return store.FinPanel(ctx, spec, grid, sids[:5]) },
		"other grid": func() (*Panel, PanelBuildStats, error) {
			g, _ := NewPanelGrid("", nil, utc(2021, 1, 2, 0, 0), utc(2024, 1, 1, 0, 0))
			return store.FinPanel(ctx, spec, g, sids)
		},
	} {
		_, stats, err := call()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if name == "other grid" {
			if stats.Hits != 2 || stats.Rebuilt != 1 { // only the first chunk lost a date
				t.Fatalf("%s: %+v", name, stats)
			}
			continue
		}
		if stats.Hits != 0 || stats.Rebuilt != 3 {
			t.Fatalf("%s must not share chunks: %+v", name, stats)
		}
	}
	limited, _, err := store.FinPanel(ctx, FinPanelSpec{Statement: fin.FinIncome, Period: fin.FinPeriodQuarter, Field: "net_income", MaxAgeMS: 100 * panelDayMS}, grid, sids)
	if err != nil {
		t.Fatal(err)
	}
	if last := limited.At(grid.Len()-1, limited.SidIndex(4)); !math.IsNaN(last) {
		t.Fatalf("a report past the staleness limit must be invalid: %v", last)
	}
	// Without a change feed nothing can be validated, so nothing is cached.
	blind, _ := NewPanelStore(db, nil, 64<<20, "")
	for i := 0; i < 2; i++ {
		if _, stats, _ = blind.FinPanel(ctx, spec, grid, sids); stats.Rebuilt != 3 || blind.Bytes() != 0 {
			t.Fatalf("no feed, no cache: %+v", stats)
		}
	}
	// The byte budget evicts least recently used chunks.
	small, _ := NewPanelStore(db, db, 365*len(sids)*8+16, "")
	if _, _, err = small.FinPanel(ctx, spec, grid, sids); err != nil || small.Bytes() > 365*len(sids)*8+16 {
		t.Fatalf("budget: %d %v", small.Bytes(), err)
	}
	lastYear, _ := NewPanelGrid("", nil, utc(2023, 1, 1, 0, 0), utc(2024, 1, 1, 0, 0))
	// A request over another range reuses the year chunks it shares: the key does not depend on the request.
	if _, stats, _ = small.FinPanel(ctx, spec, lastYear, sids); stats.Chunks != 1 || stats.Hits != 1 || small.Bytes() != 365*len(sids)*8 {
		t.Fatalf("the newest chunk is served from memory to a shorter request: %+v", stats)
	}
}

func TestFinPanelDailyValuation(t *testing.T) {
	db := &fakeFinDB{t: t, rows: map[string][]*fin.FinRow{}}
	grid, _ := NewPanelGrid("", nil, utc(2024, 3, 1, 0, 0), utc(2024, 3, 11, 0, 0)) // closes Mar 2 .. Mar 11
	// A dense daily series published at 08:00 UTC, missing on Mar 5-7.
	for day := 1; day <= 10; day++ {
		if day >= 5 && day <= 7 {
			continue
		}
		db.add(fin.FinValuation, 1, utc(2024, 3, day, 8, 0), utc(2024, 3, day, 0, 0), fin.FinPeriodDaily, map[string]float64{"pe_ttm": float64(day)})
	}
	store, _ := NewPanelStore(db, db, 1<<20, "")
	panel, _, err := store.FinPanel(context.Background(), FinPanelSpec{Statement: fin.FinValuation, Field: "pe_ttm", MaxAgeMS: 2 * panelDayMS}, grid, []int32{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	// The close of day d (midnight of d+1) sees the snapshot published at 08:00 of day d.
	want := []float64{1, 2, 3, 4, 4, math.NaN(), math.NaN(), 8, 9, 10}
	for r, expected := range want {
		if got := panel.At(r, 0); got != expected && !(math.IsNaN(got) && math.IsNaN(expected)) {
			t.Fatalf("date %d: pe %v, want %v", grid.Dates[r], got, expected)
		}
		if !math.IsNaN(panel.At(r, 1)) {
			t.Fatal("an instrument without snapshots is invalid")
		}
	}
	if _, _, err = store.FinPanel(context.Background(), FinPanelSpec{Statement: fin.FinValuation, Period: fin.FinPeriodReport, Field: "pe_ttm"}, grid, []int32{1}); err == nil {
		t.Fatal("valuation has no report view")
	}
	if _, _, err = store.FinPanel(context.Background(), FinPanelSpec{Statement: fin.FinValuation, Field: "pe_ttm"}, grid, []int32{2, 1}); err == nil {
		t.Fatal("instruments must be ascending")
	}
}

func TestPanelFromFramesMatchesFinPanel(t *testing.T) {
	// The same field read through the DAG leaf and materialised as a panel agree cell by cell.
	sids := []int32{1, 2, 3}
	snapshots := coretest.FinSnapshots(t, sids, 30)
	rng := rand.New(rand.NewSource(3))
	timelines := map[int32]*fin.FinTimeline{}
	for _, sid := range sids[:2] {
		timelines[sid] = coretest.MustTimeline(t, sid, fin.FinIncome, fin.FinPeriodQuarter, []string{"net_income"}, coretest.RandomFinRows(rng, snapshots[0].Spec().GridTime-5*coretest.FinHour, snapshots[29].Spec().GridTime, 6))
	}
	plan, _ := fcore.New().Add("price", fcore.Field("prices", "close", "1h")).Add("g", fcore.Fin(fin.FinIncome, fin.FinPeriodQuarter, "net_income@growth", "1h", 0)).Compile()
	source := fin.FinSource(fin.FinIncome, fin.FinPeriodQuarter)
	frames, err := plan.BatchWith(snapshots, 30, fcore.SideInputs{Fin: fcore.NewFinSet(map[string]map[int32]*fin.FinTimeline{source: timelines})})
	if err != nil {
		t.Fatal(err)
	}
	times := make([]int64, len(snapshots))
	dates := make([]int32, len(snapshots))
	for i, snapshot := range snapshots {
		times[i], dates[i] = snapshot.Spec().GridTime, int32(20240101+i)
	}
	grid, err := NewPanelGridFromTimes("hourly", dates, times)
	if err != nil {
		t.Fatal(err)
	}
	fromFrames, err := PanelFromFrames("g", grid, sids, frames, "g")
	if err != nil {
		t.Fatal(err)
	}
	direct, err := BuildFinPanel(context.Background(), FinPanelSpec{Statement: fin.FinIncome, Period: fin.FinPeriodQuarter, Field: "net_income@growth"}, grid, sids, timelines)
	if err != nil {
		t.Fatal(err)
	}
	if !samePanelData(fromFrames, direct) {
		t.Fatal("DAG leaf and panel sweep disagree")
	}
}

// syntheticTimelines gives every instrument ten years of quarterly reports with occasional restatements.
func syntheticTimelines(tb testing.TB, sids []int32, firstYear, years int) map[int32]*fin.FinTimeline {
	rng := rand.New(rand.NewSource(5))
	out := make(map[int32]*fin.FinTimeline, len(sids))
	builder := func(sid int32) *fin.FinTimelineBuilder {
		b, err := fin.NewFinTimelineBuilder(sid, fin.FinIncome, "", []string{"net_income"})
		if err != nil {
			tb.Fatal(err)
		}
		return b
	}
	for _, sid := range sids {
		b := builder(sid)
		for q := 0; q < (years+1)*4; q++ {
			end := time.Date(firstYear-1, time.Month(3*(q+1)+1), 0, 0, 0, 0, 0, time.UTC).UnixMilli()
			pub := end + int64(20+rng.Intn(60))*panelDayMS
			b.AddValues(pub, end, fin.FinPeriodQuarter, "CNY", []float64{rng.NormFloat64() * 100})
			if rng.Intn(10) == 0 {
				b.AddValues(pub+int64(30+rng.Intn(200))*panelDayMS, end, fin.FinPeriodQuarter, "CNY", []float64{rng.NormFloat64() * 100})
			}
		}
		out[sid] = b.Build()
	}
	return out
}

func weekdayGrid(tb testing.TB, firstYear, years int) *PanelGrid {
	var dates []int32
	var times []int64
	for day := time.Date(firstYear, 1, 1, 0, 0, 0, 0, time.UTC); day.Year() < firstYear+years; day = day.AddDate(0, 0, 1) {
		if wd := day.Weekday(); wd == time.Saturday || wd == time.Sunday {
			continue
		}
		dates = append(dates, int32(day.Year()*10000+int(day.Month())*100+day.Day()))
		times = append(times, day.UnixMilli()+7*coretest.FinHour)
	}
	grid, err := NewPanelGridFromTimes("weekdays", dates, times)
	if err != nil {
		tb.Fatal(err)
	}
	return grid
}

func benchSIDs(n int) []int32 {
	sids := make([]int32, n)
	for i := range sids {
		sids[i] = int32(i + 1)
	}
	return sids
}

// BenchmarkFinPanelBuild5000x2500 materialises one fundamentals field (year-on-year growth) for 5000
// instruments over ten years of weekdays from in-memory timelines.
func BenchmarkFinPanelBuild5000x2500(b *testing.B) {
	sids := benchSIDs(5000)
	timelines := syntheticTimelines(b, sids, 2014, 10)
	grid := weekdayGrid(b, 2014, 10)
	spec := FinPanelSpec{Statement: fin.FinIncome, Field: "net_income@yoy_growth"}
	b.ReportAllocs()
	b.ResetTimer()
	var panel *Panel
	for i := 0; i < b.N; i++ {
		var err error
		if panel, err = BuildFinPanel(context.Background(), spec, grid, sids, timelines); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(panel.Bytes())/(1<<20), "panel-MB")
	b.ReportMetric(float64(grid.Len()), "dates")
}

// mixedBenchPanel aligns 5000 instruments on three calendars (reference weekdays closing 07:00 UTC, a market
// closing 20:00 UTC with its own holidays, and an always-open one) onto ten years of the reference grid.
func mixedBenchPanel(tb testing.TB) *Panel {
	sids := benchSIDs(5000)
	grid := weekdayGrid(tb, 2014, 10)
	rng := rand.New(rand.NewSource(9))
	first, last := grid.Times[0]-3*panelDayMS, grid.Times[grid.Len()-1]
	panel, err := AlignBars("close", grid, sids, func(sid int32) *BarSeries {
		offset, skip := 7*coretest.FinHour, 60 // reference market, occasional suspension
		switch sid % 3 {
		case 1:
			offset, skip = 20*coretest.FinHour, 25 // later-closing market with more closed days
		case 2:
			offset, skip = 0, 0 // always open
		}
		bars := &BarSeries{}
		for day := first - first%panelDayMS; day <= last; day += panelDayMS {
			if skip > 0 && rng.Intn(skip) == 0 {
				continue
			}
			bars.End = append(bars.End, day+offset)
			bars.Values = append(bars.Values, rng.NormFloat64())
		}
		return bars
	}, AlignOptions{})
	if err != nil {
		tb.Fatal(err)
	}
	return panel
}

// BenchmarkPanelCrossSectionMixedCalendar ranks and standardizes every date of a mixed-calendar panel.
func BenchmarkPanelCrossSectionMixedCalendar(b *testing.B) {
	panel := mixedBenchPanel(b)
	stale := 0
	for r := 0; r < panel.Rows(); r++ {
		for s := 0; s < panel.Cols(); s++ {
			if panel.IsStale(r, s) {
				stale++
			}
		}
	}
	for name, run := range map[string]func(){
		"zscore":            func() { PanelZScore(panel, CSOptions{}) },
		"rank":              func() { PanelRank(panel, CSOptions{}) },
		"rank-drop-stale":   func() { PanelRank(panel, CSOptions{DropStale: true}) },
		"zscore-drop-stale": func() { PanelZScore(panel, CSOptions{DropStale: true}) },
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				run()
			}
			b.ReportMetric(float64(stale)/float64(panel.Rows()*panel.Cols())*100, "stale-%")
		})
	}
}

// BenchmarkAlignBarsMixedCalendar is the alignment itself (5000 instruments x ten years).
func BenchmarkAlignBarsMixedCalendar(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		mixedBenchPanel(b)
	}
}

func TestPanelRankMatchesSortedBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	grid, _ := NewPanelGrid("", nil, 0, 40*panelDayMS)
	sids := benchSIDs(37)
	panel := NewPanel("x", grid, sids)
	for r := 0; r < panel.Rows(); r++ {
		row := panel.Row(r)
		for s := range row {
			if rng.Intn(6) != 0 {
				row[s] = float64(rng.Intn(9)) // many ties
			}
		}
	}
	rank := PanelRank(panel, CSOptions{})
	for r := 0; r < panel.Rows(); r++ {
		row := panel.Row(r)
		var valid []float64
		for _, v := range row {
			if !math.IsNaN(v) {
				valid = append(valid, v)
			}
		}
		sort.Float64s(valid)
		for s, v := range row {
			got := rank.At(r, s)
			if math.IsNaN(v) {
				if !math.IsNaN(got) {
					t.Fatal("an invalid cell must stay invalid")
				}
				continue
			}
			lower := sort.SearchFloat64s(valid, v)
			upper := sort.Search(len(valid), func(i int) bool { return valid[i] > v })
			if want := float64(lower+upper-1) / 2; got != want {
				t.Fatalf("row %d sid %d: rank %v, want %v", r, s, got, want)
			}
		}
	}
}

// The research (panel) grid and the engines' decision grid are one rule: the dates of a panel close exactly at the
// grid times of fcore.GridClock for the same calendar and daily timeframe, around the clock and on a session
// calendar with a DST change (New York, 2024-03-10).
func TestPanelGridIsTheDecisionGridClock(t *testing.T) {
	cases := map[string]*calendar.Calendar{
		"cn":   cnCalendar(t, 20240101, 20241231, 20240101),
		"us":   usCalendar(t, 20240101, 20241231, 20240101),
		"24x7": nil,
	}
	from, to := utc(2024, 2, 26, 0, 0), utc(2024, 3, 20, 0, 0)
	for name, cal := range cases {
		grid, err := NewPanelGrid(name, cal, from, to)
		if err != nil {
			t.Fatal(err)
		}
		clock := fcore.CalendarClock(86_400_000, cal)
		want := []int64{}
		for at := clock.Next(from); at <= to; at = clock.Next(at) {
			want = append(want, at)
		}
		if !slices.Equal(grid.Times, want) || len(want) < 10 {
			t.Fatalf("%s: panel times %v, decision grid %v", name, grid.Times, want)
		}
	}
}
