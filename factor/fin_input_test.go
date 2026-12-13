package factor

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/fin"
)

const finTestHour = int64(3_600_000)

var finTestBase = time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC).UnixMilli()

func finDate(y, m, d int) int64 {
	return time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC).UnixMilli()
}

func finRow(pub, end int64, items map[string]float64) *fin.FinRow {
	return &fin.FinRow{PubMS: pub, PeriodEnd: end, Period: fin.FinPeriodQuarter, Currency: "CNY", Items: items}
}

func mustTimeline(t testing.TB, sid int32, statement, period string, fields []string, rows []*fin.FinRow) *fin.FinTimeline {
	t.Helper()
	tl, err := fin.BuildFinTimeline(sid, statement, period, fields, rows)
	if err != nil {
		t.Fatal(err)
	}
	return tl
}

// finSnapshots builds hourly snapshots base+1h .. base+n*h carrying one price stream per instrument.
func finSnapshots(t testing.TB, sids []int32, n int) []*Snapshot {
	t.Helper()
	out := make([]*Snapshot, n)
	for i := range out {
		values := make(map[int32]map[string]any, len(sids))
		for _, sid := range sids {
			values[sid] = map[string]any{"close": 100 + float64(sid) + float64(i)}
		}
		out[i] = testSnapshot(t, finTestBase+int64(i+1)*finTestHour, values)
	}
	return out
}

func sessionFrames(t testing.TB, plan *Plan, inputs SideInputs, snapshots []*Snapshot) []Frame {
	t.Helper()
	session, err := NewSession(plan)
	if err != nil {
		t.Fatal(err)
	}
	session.SetSideInputs(inputs)
	frames := make([]Frame, len(snapshots))
	for i, snapshot := range snapshots {
		if frames[i], err = session.Evaluate(snapshot); err != nil {
			t.Fatalf("grid %d: %v", i, err)
		}
	}
	return frames
}

func sameNumeric(a, b Numeric) bool {
	if a.Validity != b.Validity {
		return false
	}
	return a.Validity != Valid || a.Value == b.Value
}

func requireSameFrames(t *testing.T, want, got []Frame, where string) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("%s: %d frames, want %d", where, len(got), len(want))
	}
	for i := range want {
		for name, column := range want[i].Values {
			for sid, value := range column {
				if other := got[i].Values[name][sid]; !sameNumeric(value, other) {
					t.Fatalf("%s: grid %d %s sid %d: %v != %v", where, i, name, sid, other, value)
				}
			}
		}
	}
}

func TestFinLeafPointInTimeAlignment(t *testing.T) {
	at := func(hours float64) int64 { return finTestBase + int64(hours*float64(finTestHour)) }
	q1y22, q1y23, q2y23 := finDate(2022, 3, 31), finDate(2023, 3, 31), finDate(2023, 6, 30)
	rows := []*fin.FinRow{
		finRow(at(1.5), q1y22, map[string]float64{"net_income": 8, "revenue": 80}),
		finRow(at(2.5), q1y23, map[string]float64{"net_income": 10}),             // published between grid 2 and 3; revenue not stated
		finRow(at(4), q2y23, map[string]float64{"net_income": 12, "revenue": 0}), // published exactly at grid 4
		finRow(at(5.5), q1y23, map[string]float64{"net_income": 11}),             // restatement of an old period
	}
	fields := []string{"net_income", "revenue"}
	set := NewFinSet(map[string]map[int32]*fin.FinTimeline{
		fin.FinSource(fin.FinIncome, ""): {1: mustTimeline(t, 1, fin.FinIncome, "", fields, rows)},
	})
	leaf := func(field string, maxAge int64) *Node { return Fin(fin.FinIncome, "", field, "1h", maxAge) }
	plan, err := New().
		Add("price", Field("prices", "close", "1h")).
		Add("net", leaf("net_income", 0)).
		Add("prev", leaf("net_income@prev", 0)).
		Add("yoy", leaf("net_income@yoy", 0)).
		Add("growth", leaf("net_income@growth", 0)).
		Add("yoy_growth", leaf("net_income@yoy_growth", 0)).
		Add("revenue", leaf("revenue", 0)).
		Add("revenue_growth", leaf("revenue@growth", 0)).
		Add("unknown", leaf("no_such_field", 0)).
		Add("limited", leaf("net_income", 3*finTestHour/2)).
		Add("pub", leaf(FinFieldPubMS, 0)).
		Add("age", leaf(FinFieldAgeMS, 0)).
		Add("period_end", leaf(FinFieldPeriodEnd, 0)).
		Compile()
	if err != nil {
		t.Fatal(err)
	}
	inputs := plan.FinInputs()
	if len(inputs) != 1 || inputs[0].Source != "fin_income" || fmt.Sprint(inputs[0].Fields) != "[net_income no_such_field revenue]" || inputs[0].MaxAge != 0 {
		t.Fatalf("fundamentals inputs: %+v", inputs)
	}
	for _, in := range plan.Inputs() {
		if fin.IsFinSource(in.Source) {
			t.Fatalf("fundamentals must not be a snapshot stream: %+v", in)
		}
	}
	snapshots := finSnapshots(t, []int32{1, 2}, 8)
	side := SideInputs{Fin: set}
	frames := sessionFrames(t, plan, side, snapshots)

	v := func(x float64) Numeric { return Numeric{x, Valid} }
	bad := func(validity Validity) Numeric { return Numeric{math.NaN(), validity} }
	want := map[string][]Numeric{ // grids 1..8
		"net":            {bad(Missing), v(8), v(10), v(12), v(12), v(12), v(12), v(12)},
		"prev":           {bad(Missing), bad(Missing), v(8), v(10), v(10), v(11), v(11), v(11)},
		"yoy":            {bad(Missing), bad(Missing), v(8), bad(Missing), bad(Missing), bad(Missing), bad(Missing), bad(Missing)},
		"growth":         {bad(Missing), bad(Missing), v(0.25), v(0.2), v(0.2), v(1.0 / 11), v(1.0 / 11), v(1.0 / 11)},
		"yoy_growth":     {bad(Missing), bad(Missing), v(0.25), bad(Missing), bad(Missing), bad(Missing), bad(Missing), bad(Missing)},
		"revenue":        {bad(Missing), v(80), bad(Null), v(0), v(0), v(0), v(0), v(0)},
		"revenue_growth": {bad(Missing), bad(Missing), bad(Null), bad(Null), bad(Null), bad(Null), bad(Null), bad(Null)},
		"unknown":        {bad(Missing), bad(Missing), bad(Missing), bad(Missing), bad(Missing), bad(Missing), bad(Missing), bad(Missing)},
		// The limit counts from the publication of the current report (grid 4); the restatement of an old period
		// at 5.5 does not renew it.
		"limited":    {bad(Missing), v(8), v(10), v(12), v(12), bad(Stale), bad(Stale), bad(Stale)},
		"pub":        {bad(Missing), v(float64(at(1.5))), v(float64(at(2.5))), v(float64(at(4))), v(float64(at(4))), v(float64(at(4))), v(float64(at(4))), v(float64(at(4)))},
		"age":        {bad(Missing), v(float64(finTestHour / 2)), v(float64(finTestHour / 2)), v(0), v(float64(finTestHour)), v(float64(2 * finTestHour)), v(float64(3 * finTestHour)), v(float64(4 * finTestHour))},
		"period_end": {bad(Missing), v(float64(q1y22)), v(float64(q1y23)), v(float64(q2y23)), v(float64(q2y23)), v(float64(q2y23)), v(float64(q2y23)), v(float64(q2y23))},
	}
	for name, column := range want {
		for i, expected := range column {
			got := frames[i].Values[name][1]
			if got.Validity != expected.Validity || (expected.Validity == Valid && math.Abs(got.Value-expected.Value) > 1e-12) {
				t.Fatalf("%s at grid %d: got %v want %v", name, i+1, got, expected)
			}
			// An instrument without any timeline is invalid, never an incomplete barrier.
			if other := frames[i].Values[name][2]; other.Validity != Missing {
				t.Fatalf("%s at grid %d for an instrument without reports: %v", name, i+1, other)
			}
		}
	}
	// Zero base: growth over revenue 0 is a domain error, not a missing period.
	zero := []*fin.FinRow{finRow(at(0.5), q1y23, map[string]float64{"revenue": 0}), finRow(at(1.5), q2y23, map[string]float64{"revenue": 5})}
	zeroSet := NewFinSet(map[string]map[int32]*fin.FinTimeline{"fin_income": {1: mustTimeline(t, 1, fin.FinIncome, "", fields, zero)}})
	zeroPlan, _ := New().Add("price", Field("prices", "close", "1h")).Add("g", leaf("revenue@growth", 0)).Compile()
	zeroFrames := sessionFrames(t, zeroPlan, SideInputs{Fin: zeroSet}, snapshots[:3])
	if got := zeroFrames[2].Values["g"][1]; got.Validity != NonFinite {
		t.Fatalf("growth over a zero base: %v", got)
	}

	batch, err := plan.BatchWith(snapshots, len(snapshots), side)
	if err != nil {
		t.Fatal(err)
	}
	requireSameFrames(t, frames, batch, "batch")
	// A chunked session (the replay runner's shape) and a forked candidate (the live round's shape) agree too.
	session, _ := NewSession(plan)
	session.SetSideInputs(side)
	for i, snapshot := range snapshots[:4] {
		frame, err := session.Evaluate(snapshot)
		if err != nil {
			t.Fatal(err)
		}
		requireSameFrames(t, frames[i:i+1], []Frame{frame}, "session prefix")
	}
	candidate, revision, err := session.fork()
	if err != nil {
		t.Fatal(err)
	}
	forked, err := candidate.Evaluate(snapshots[4])
	if err != nil {
		t.Fatal(err)
	}
	requireSameFrames(t, frames[4:5], []Frame{forked}, "forked candidate")
	if owner := session.side.assets[1].cur[0]; owner.PubMS() != at(4) {
		t.Fatal("an uncommitted candidate advanced the owner's cursor")
	}
	if err = session.commit(candidate, revision); err != nil {
		t.Fatal(err)
	}
	for i := 5; i < len(snapshots); i++ {
		frame, err := session.Evaluate(snapshots[i])
		if err != nil {
			t.Fatal(err)
		}
		requireSameFrames(t, frames[i:i+1], []Frame{frame}, "after commit")
	}
}

func TestFinLeafIdentityAndValidation(t *testing.T) {
	hash := func(n *Node) string {
		t.Helper()
		plan, err := New().Add("x", n).Compile()
		if err != nil {
			t.Fatal(err)
		}
		return plan.Hash()
	}
	base := hash(Fin(fin.FinIncome, "", "net_income", "1d", 0))
	if base != hash(Fin(fin.FinIncome, fin.FinPeriodReport, "net_income@cur", "1d", 0)) {
		t.Fatal("default view and explicit current view must be one node")
	}
	if base != hash(FinSourceField("fin_income", "net_income", "1d", 0)) {
		t.Fatal("source form must equal statement form")
	}
	distinct := map[string]*Node{
		"statement": Fin(fin.FinCashflow, "", "net_income", "1d", 0),
		"view":      Fin(fin.FinIncome, fin.FinPeriodTTM, "net_income", "1d", 0),
		"field":     Fin(fin.FinIncome, "", "revenue", "1d", 0),
		"derived":   Fin(fin.FinIncome, "", "net_income@yoy", "1d", 0),
		"staleness": Fin(fin.FinIncome, "", "net_income", "1d", 86_400_000),
	}
	seen := map[string]string{base: "base"}
	for name, n := range distinct {
		h := hash(n)
		if other, dup := seen[h]; dup {
			t.Fatalf("%s hashes like %s", name, other)
		}
		seen[h] = name
	}
	invalid := map[string]*Node{
		"unknown statement": Fin("fin_nothing", "", "x", "1d", 0),
		"view of statement": Fin(fin.FinBalance, fin.FinPeriodTTM, "total_assets", "1d", 0),
		"valuation report":  Fin(fin.FinValuation, fin.FinPeriodReport, "pe_ttm", "1d", 0),
		"bad view":          Fin(fin.FinIncome, "", "net_income@median", "1d", 0),
		"derived metadata":  Fin(fin.FinIncome, "", FinFieldPubMS+"@yoy", "1d", 0),
		"negative age":      Fin(fin.FinIncome, "", "net_income", "1d", -1),
		"sub timeframe":     AsOfNode(Fin(fin.FinIncome, "", "net_income", "1d", 0), "1h", 0),
	}
	for name, n := range invalid {
		if _, err := New().Add("x", n).Compile(); err == nil {
			t.Fatalf("%s: expected a compile error", name)
		}
	}
	plan, err := New().Add("price", Field("prices", "close", "1h")).Add("x", Fin(fin.FinIncome, "", "net_income", "1h", 0)).Compile()
	if err != nil {
		t.Fatal(err)
	}
	snapshots := finSnapshots(t, []int32{1}, 1)
	session, _ := NewSession(plan)
	if _, err = session.Evaluate(snapshots[0]); err == nil {
		t.Fatal("a plan reading fundamentals must not evaluate without a fundamentals input")
	}
	if _, err = plan.Batch(snapshots, 1); err == nil {
		t.Fatal("batch without a fundamentals input must fail")
	}
}

// bruteFinAsOf answers a leaf from raw rows using only those published at or before tMS.
func bruteFinAsOf(rows []*fin.FinRow, field string, view fin.FinView, tMS int64) Numeric {
	latest := make(map[int64]*fin.FinRow) // period end -> latest visible version
	for _, row := range rows {
		if row.PubMS > tMS {
			continue
		}
		if old := latest[row.PeriodEnd]; old == nil || row.PubMS > old.PubMS {
			latest[row.PeriodEnd] = row
		}
	}
	if len(latest) == 0 {
		return Numeric{math.NaN(), Missing}
	}
	ends := make([]int64, 0, len(latest))
	for end := range latest {
		ends = append(ends, end)
	}
	sort.Slice(ends, func(i, j int) bool { return ends[i] < ends[j] })
	cell := func(row *fin.FinRow) Numeric {
		if row == nil {
			return Numeric{math.NaN(), Missing}
		}
		value, stated := row.Items[field]
		if !stated {
			return Numeric{math.NaN(), Null}
		}
		return Numeric{value, Valid}
	}
	current := latest[ends[len(ends)-1]]
	var base *fin.FinRow
	switch view {
	case fin.FinViewCur:
		return cell(current)
	case fin.FinViewPrev, fin.FinViewGrowth:
		if len(ends) > 1 {
			base = latest[ends[len(ends)-2]]
		}
	default:
		yearAgo := time.UnixMilli(current.PeriodEnd).UTC().AddDate(-1, 0, 0).UnixMilli()
		for _, end := range ends {
			if d := end - yearAgo; d > -20*86_400_000 && d < 20*86_400_000 {
				base = latest[end]
			}
		}
	}
	if view == fin.FinViewPrev || view == fin.FinViewYoY {
		return cell(base)
	}
	now := cell(current)
	if now.Validity != Valid {
		return now
	}
	then := cell(base)
	if then.Validity != Valid {
		return then
	}
	if then.Value == 0 {
		return Numeric{math.NaN(), NonFinite}
	}
	return Numeric{(now.Value - then.Value) / math.Abs(then.Value), Valid}
}

func randomFinRows(rng *rand.Rand, from, to int64, quarters int) []*fin.FinRow {
	var rows []*fin.FinRow
	used := map[int64]bool{}
	pubIn := func(lo, hi int64) int64 {
		for {
			pub := lo + rng.Int63n(hi-lo)
			if !used[pub] {
				used[pub] = true
				return pub
			}
		}
	}
	for q := 0; q < quarters; q++ {
		end := time.Date(2019, time.Month(3*(q+1)+1), 0, 0, 0, 0, 0, time.UTC).UnixMilli() // quarter ends from 2019-03-31
		versions := 1 + rng.Intn(3)
		for v := 0; v < versions; v++ {
			items := map[string]float64{}
			if rng.Intn(8) != 0 {
				items["net_income"] = float64(rng.Intn(41) - 20)
			}
			rows = append(rows, finRow(pubIn(from, to), end, items))
		}
	}
	return rows
}

func TestFinLeafNoLookAheadProperty(t *testing.T) {
	const grids = 60
	sids := []int32{1, 2, 3, 4, 5}
	snapshots := finSnapshots(t, sids, grids)
	first, last := snapshots[0].spec.GridTime, snapshots[grids-1].spec.GridTime
	views := []fin.FinView{fin.FinViewCur, fin.FinViewPrev, fin.FinViewYoY, fin.FinViewGrowth, fin.FinViewYoYGrowth}
	b := New().Add("price", Field("prices", "close", "1h"))
	for _, view := range views {
		b.Add(fmt.Sprintf("v%d", view), Fin(fin.FinIncome, fin.FinPeriodQuarter, finRefText("net_income", view), "1h", 0))
	}
	plan, err := b.Compile()
	if err != nil {
		t.Fatal(err)
	}
	build := func(rows map[int32][]*fin.FinRow) *FinSet {
		timelines := map[int32]*fin.FinTimeline{}
		for sid, list := range rows {
			timelines[sid] = mustTimeline(t, sid, fin.FinIncome, fin.FinPeriodQuarter, []string{"net_income"}, list)
		}
		return NewFinSet(map[string]map[int32]*fin.FinTimeline{fin.FinSource(fin.FinIncome, fin.FinPeriodQuarter): timelines})
	}
	for seed := int64(1); seed <= 40; seed++ {
		rng := rand.New(rand.NewSource(seed))
		rows := map[int32][]*fin.FinRow{}
		for _, sid := range sids[:4] { // the fifth instrument never reports
			rows[sid] = randomFinRows(rng, first-10*finTestHour, last+finTestHour, 3+rng.Intn(8))
		}
		side := SideInputs{Fin: build(rows)}
		frames := sessionFrames(t, plan, side, snapshots)
		batch, err := plan.BatchWith(snapshots, grids, side)
		if err != nil {
			t.Fatal(err)
		}
		requireSameFrames(t, frames, batch, fmt.Sprintf("seed %d batch", seed))
		for i, frame := range frames {
			grid := snapshots[i].spec.GridTime
			for _, sid := range sids {
				for _, view := range views {
					want := bruteFinAsOf(rows[sid], "net_income", view, grid)
					got := frame.Values[fmt.Sprintf("v%d", view)][sid]
					if want.Validity != got.Validity || (want.Validity == Valid && math.Abs(want.Value-got.Value) > 1e-12) {
						t.Fatalf("seed %d grid %d sid %d view %d: engine %v, brute force %v", seed, i, sid, view, got, want)
					}
				}
			}
		}
		// Rows published after a cut (new periods and restatements of old ones) never change an output at or
		// before the cut.
		cutIndex := 10 + rng.Intn(grids-20)
		cut := snapshots[cutIndex].spec.GridTime
		perturbed := map[int32][]*fin.FinRow{}
		for _, sid := range sids {
			extra := randomFinRows(rng, cut+1, last+finTestHour, 2+rng.Intn(10))
			perturbed[sid] = append(append([]*fin.FinRow{}, rows[sid]...), extra...)
		}
		again := sessionFrames(t, plan, SideInputs{Fin: build(perturbed)}, snapshots)
		requireSameFrames(t, frames[:cutIndex+1], again[:cutIndex+1], fmt.Sprintf("seed %d perturbation after grid %d", seed, cutIndex))
	}
}

func TestFinStoreAtomicSwapAndLoader(t *testing.T) {
	at := func(hours float64) int64 { return finTestBase + int64(hours*float64(finTestHour)) }
	rows := []*fin.FinRow{finRow(at(0.5), finDate(2023, 3, 31), map[string]float64{"net_income": 1})}
	calls := 0
	var seen []fin.FinLoadOptions
	loader := FinLoaderFunc(func(_ context.Context, opts fin.FinLoadOptions) (map[int32]*fin.FinTimeline, error) {
		calls++
		seen = append(seen, opts)
		out := map[int32]*fin.FinTimeline{}
		for _, sid := range opts.Sids {
			if sid == 1 {
				out[sid] = mustTimeline(t, sid, opts.Statement, opts.Period, opts.Fields, rows)
			}
		}
		return out, nil
	})
	plan, err := New().
		Add("price", Field("prices", "close", "1h")).
		Add("net", Fin(fin.FinIncome, "", "net_income", "1h", 0)).
		Add("pe", Fin(fin.FinValuation, "", "pe_ttm", "1h", 90*86_400_000)).
		Compile()
	if err != nil {
		t.Fatal(err)
	}
	specs := plan.FinInputs()
	if len(specs) != 2 || specs[0].Source != "fin_income" || specs[1].Source != "fin_valuation" || specs[1].MaxAge != 90*86_400_000 {
		t.Fatalf("specs: %+v", specs)
	}
	store := NewFinStore(loader, specs[:1], []int32{2, 1, 1}, FinWindow{FromMS: at(0)})
	snapshots := finSnapshots(t, []int32{1, 2}, 6)
	incomePlan, _ := New().Add("price", Field("prices", "close", "1h")).Add("net", Fin(fin.FinIncome, "", "net_income", "1h", 0)).Compile()
	session, _ := NewSession(incomePlan)
	session.SetSideInputs(SideInputs{Fin: store})
	frame, err := session.Evaluate(snapshots[0])
	if err != nil {
		t.Fatal(err)
	}
	if got := frame.Values["net"][1]; got.Validity != Missing {
		t.Fatalf("an empty store has no reports: %v", got)
	}
	if err = store.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || fmt.Sprint(seen[0].Sids) != "[1 2]" || seen[0].Statement != fin.FinIncome || fmt.Sprint(seen[0].Fields) != "[net_income]" {
		t.Fatalf("one loader call per view with distinct sorted sids: %d %+v", calls, seen)
	}
	frame, _ = session.Evaluate(snapshots[1])
	if got := frame.Values["net"][1]; got.Validity != Valid || got.Value != 1 {
		t.Fatalf("after reload: %v", got)
	}
	frame, _ = session.Evaluate(snapshots[2])
	if calls != 1 {
		t.Fatal("evaluations must not reach the loader")
	}
	// A report arrives: the next reload swaps the set and later grids see it from its publication time on.
	rows = append(rows, finRow(at(4.5), finDate(2023, 6, 30), map[string]float64{"net_income": 2}))
	before := store.FinSet()
	if err = store.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.FinSet() == before || store.FinSet().Identity() == before.Identity() {
		t.Fatal("reload must publish a new set")
	}
	for i, want := range []float64{1, 2, 2} {
		frame, err = session.Evaluate(snapshots[3+i])
		if err != nil {
			t.Fatal(err)
		}
		if got := frame.Values["net"][1]; got.Validity != Valid || got.Value != want {
			t.Fatalf("grid %d after swap: %v want %v", 4+i, got, want)
		}
	}
	if session.SideInputs().Identity() != "fin="+store.FinSourceIdentity() {
		t.Fatal("side input identity names the store")
	}
}

func TestFinLeafReadDoesNotAllocate(t *testing.T) {
	meta, st, grids := finBenchState(t, 400)
	i := 0
	allocs := testing.AllocsPerRun(1000, func() {
		grid := grids[i%len(grids)]
		if i%len(grids) == 0 {
			st.cur[0].SeekTo(grid)
		}
		st.advance(grid)
		_ = finValue(meta, st, grid)
		i++
	})
	if allocs != 0 {
		t.Fatalf("leaf read allocates %.1f objects per bar", allocs)
	}
}

// finBenchState is one instrument with a quarterly report history and a daily grid over it.
func finBenchState(tb testing.TB, days int) (*finNodeMeta, *finAssetState, []int64) {
	rng := rand.New(rand.NewSource(7))
	start := finDate(2015, 1, 1)
	var rows []*fin.FinRow
	for q := 0; q < days/90+8; q++ {
		end := time.Date(2013, time.Month(3*(q+1)+1), 0, 0, 0, 0, 0, time.UTC).UnixMilli()
		rows = append(rows, finRow(end+int64(20+rng.Intn(40))*86_400_000, end, map[string]float64{"net_income": rng.Float64() * 100}))
	}
	plan, err := New().Add("x", Fin(fin.FinIncome, "", "net_income@yoy_growth", "1d", 0)).Compile()
	if err != nil {
		tb.Fatal(err)
	}
	set := NewFinSet(map[string]map[int32]*fin.FinTimeline{"fin_income": {1: mustTimeline(tb, 1, fin.FinIncome, "", []string{"net_income"}, rows)}})
	grids := make([]int64, days)
	for i := range grids {
		grids[i] = start + int64(i+1)*86_400_000
	}
	var meta *finNodeMeta
	for _, m := range plan.side.finNodes {
		if m != nil {
			meta = m
		}
	}
	return meta, newFinAssetState(plan.side, set, 1, grids[0]), grids
}

// BenchmarkFinLeafRead is the per-bar, per-instrument cost of a fundamentals leaf: advance the cursor to the
// grid and read a derived view.
func BenchmarkFinLeafRead(b *testing.B) {
	meta, st, grids := finBenchState(b, 2500)
	b.ReportAllocs()
	b.ResetTimer()
	sink := 0.0
	for i := 0; i < b.N; i++ {
		k := i % len(grids)
		if k == 0 {
			st.cur[0].SeekTo(grids[0])
		}
		st.advance(grids[k])
		sink += finValue(meta, st, grids[k]).Value
	}
	_ = sink
}
