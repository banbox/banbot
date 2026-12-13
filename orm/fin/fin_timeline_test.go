package fin

import (
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
)

// finBruteState is the reference answer of an as-of question, computed from scratch from the rows visible at T.
type finBruteState struct {
	cur, prev, yoy *FinRow
}

// finBruteAsOf applies the documented rules directly: only rows published at or before tMS exist; every period
// end has one visible version (in the report view the quarter row, else the row published last); the current
// report is the latest period end, the previous one the period before it, the year-ago one the period whose end
// is closest to one calendar year earlier within the tolerance.
func finBruteAsOf(rows []*FinRow, view string, tMS int64) finBruteState {
	kinds := map[string]bool{view: true}
	if view == FinPeriodReport {
		kinds = map[string]bool{FinPeriodQuarter: true, FinPeriodAnnual: true}
	}
	byEnd := map[int64]*FinRow{}
	for _, row := range rows {
		if row.PubMS > tMS || !kinds[row.Period] {
			continue
		}
		old := byEnd[row.PeriodEnd]
		switch {
		case old == nil:
			byEnd[row.PeriodEnd] = row
		case view == FinPeriodReport && old.Period != row.Period:
			if row.Period == FinPeriodQuarter {
				byEnd[row.PeriodEnd] = row
			}
		case row.PubMS > old.PubMS:
			byEnd[row.PeriodEnd] = row
		}
	}
	ends := make([]int64, 0, len(byEnd))
	for end := range byEnd {
		ends = append(ends, end)
	}
	sort.Slice(ends, func(i, j int) bool { return ends[i] < ends[j] })
	var st finBruteState
	n := len(ends)
	if n == 0 {
		return st
	}
	st.cur = byEnd[ends[n-1]]
	if n > 1 {
		st.prev = byEnd[ends[n-2]]
	}
	want := time.UnixMilli(ends[n-1]).UTC().AddDate(-1, 0, 0).UnixMilli()
	best := int64(finYoYToleranceMS) + 1
	for _, end := range ends[:n-1] {
		diff := end - want
		if diff < 0 {
			diff = -diff
		}
		if diff < best {
			best, st.yoy = diff, byEnd[end]
		}
	}
	return st
}

// finRandomRows builds a randomized history of one instrument: quarterly periods, each published 20-120 days
// after its end, restated up to twice at any later time (possibly years later, possibly after newer periods),
// fiscal-year reports also as annual rows, and equal publication times on purpose.
func finRandomRows(rng *rand.Rand, sid int32, years int) []*FinRow {
	var rows []*FinRow
	value := func() map[string]float64 {
		items := map[string]float64{banexg.FinRevenue: math.Round(rng.Float64()*1e6) / 10}
		if rng.Intn(5) > 0 {
			items[banexg.FinNetIncome] = math.Round((rng.Float64()-0.3)*1e5) / 10
		}
		if rng.Intn(3) == 0 {
			items["vendor_extra"] = float64(rng.Intn(1000))
		}
		return items
	}
	for y := 0; y < years; y++ {
		for qi, month := range []time.Month{3, 6, 9, 12} {
			if rng.Intn(25) == 0 {
				continue // a missing quarter
			}
			end := time.Date(2012+y, month+1, 0, 0, 0, 0, 0, time.UTC).UnixMilli()
			pub := end + int64(20+rng.Intn(100))*ormtest.FinTestDay
			if rng.Intn(6) == 0 {
				pub = end + 45*ormtest.FinTestDay // collide with other rows
			}
			rows = append(rows, &FinRow{Sid: sid, PubMS: pub, PeriodEnd: end, Period: FinPeriodQuarter, Currency: "CNY", Items: value()})
			for r := rng.Intn(3); r > 0; r-- {
				pub += int64(1+rng.Intn(700)) * ormtest.FinTestDay
				rows = append(rows, &FinRow{Sid: sid, PubMS: pub, PeriodEnd: end, Period: FinPeriodQuarter, Currency: "CNY", Items: value()})
			}
			if qi == 3 || rng.Intn(10) == 0 {
				annualPub := end + int64(30+rng.Intn(200))*ormtest.FinTestDay
				rows = append(rows, &FinRow{Sid: sid, PubMS: annualPub, PeriodEnd: end, Period: FinPeriodAnnual, Currency: "CNY", Items: value()})
			}
			if qi == 3 && rng.Intn(4) == 0 {
				rows = append(rows, &FinRow{Sid: sid, PubMS: end + int64(400+rng.Intn(400))*ormtest.FinTestDay, PeriodEnd: end, Period: FinPeriodAnnual, Currency: "CNY", Items: value()})
			}
			ttmPub := pub
			rows = append(rows, &FinRow{Sid: sid, PubMS: ttmPub, PeriodEnd: end, Period: FinPeriodTTM, Currency: "CNY", Items: value()})
		}
	}
	rng.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
	return rows
}

func finItem(row *FinRow, name string) float64 {
	if row == nil {
		return math.NaN()
	}
	if v, ok := row.Items[name]; ok {
		return v
	}
	return math.NaN()
}

// The cursor (advanced monotonically) and a fresh binary-search position both equal the from-scratch as-of
// answer at every probed time, for every read view, including the previous and year-ago periods.
func TestFinCursorEqualsBruteForceAsOf(t *testing.T) {
	fields := []string{banexg.FinRevenue, banexg.FinNetIncome, "vendor_extra"}
	for seed := int64(1); seed <= 40; seed++ {
		rng := rand.New(rand.NewSource(seed))
		rows := finRandomRows(rng, 7, 3+rng.Intn(6))
		for _, view := range []string{FinPeriodReport, FinPeriodQuarter, FinPeriodAnnual, FinPeriodTTM} {
			tl, err := BuildFinTimeline(7, FinIncome, view, fields, rows)
			if err != nil {
				t.Fatal(err)
			}
			times := make([]int64, 0, 400)
			for i := 0; i < 300; i++ {
				times = append(times, ormtest.FinTestMS(2012, 1, 1)+rng.Int63n(int64(11*365)*ormtest.FinTestDay))
			}
			for _, row := range rows { // exact publication instants and the millisecond before them
				times = append(times, row.PubMS, row.PubMS-1)
			}
			sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
			cur := tl.Cursor()
			for _, tMS := range times {
				cur.Advance(tMS)
				seek := tl.At(tMS)
				want := finBruteAsOf(rows, view, tMS)
				for _, c := range []*FinCursor{&cur, &seek} {
					if c.OK() != (want.cur != nil) {
						t.Fatalf("seed %d view %s t=%d: visible=%v want %v", seed, view, tMS, c.OK(), want.cur != nil)
					}
					if want.cur == nil {
						if c.PeriodEnd() != 0 || c.PubMS() != 0 || c.Values() != nil || !math.IsNaN(c.Float(0)) {
							t.Fatalf("seed %d view %s t=%d: an empty cursor returned data", seed, view, tMS)
						}
						continue
					}
					if c.PeriodEnd() != want.cur.PeriodEnd || c.PubMS() != want.cur.PubMS || c.PeriodKind() != want.cur.Period {
						t.Fatalf("seed %d view %s t=%d: current = end %d pub %d %s, want end %d pub %d %s", seed, view, tMS,
							c.PeriodEnd(), c.PubMS(), c.PeriodKind(), want.cur.PeriodEnd, want.cur.PubMS, want.cur.Period)
					}
					if c.PubMS() > tMS {
						t.Fatalf("seed %d view %s: look-ahead, a row published at %d is visible at %d", seed, view, c.PubMS(), tMS)
					}
					for f, name := range fields {
						if got, exp := c.Float(f), finItem(want.cur, name); !ormtest.FinSameValue(got, exp) {
							t.Fatalf("seed %d view %s t=%d %s: cur %v want %v", seed, view, tMS, name, got, exp)
						}
						if got, exp := c.Prev(f), finItem(want.prev, name); !ormtest.FinSameValue(got, exp) {
							t.Fatalf("seed %d view %s t=%d %s: prev %v want %v", seed, view, tMS, name, got, exp)
						}
						if got, exp := c.YoY(f), finItem(want.yoy, name); !ormtest.FinSameValue(got, exp) {
							t.Fatalf("seed %d view %s t=%d %s: yoy %v want %v", seed, view, tMS, name, got, exp)
						}
						if got, exp := c.YoYGrowth(f), finGrowth(finItem(want.cur, name), finItem(want.yoy, name)); !ormtest.FinSameValue(got, exp) {
							t.Fatalf("seed %d view %s t=%d %s: yoy growth %v want %v", seed, view, tMS, name, got, exp)
						}
					}
					if (c.PrevRow() >= 0) != (want.prev != nil) || (c.YoYRow() >= 0) != (want.yoy != nil) {
						t.Fatalf("seed %d view %s t=%d: prev/yoy rows %d/%d, want present %v/%v", seed, view, tMS,
							c.PrevRow(), c.YoYRow(), want.prev != nil, want.yoy != nil)
					}
					if want.prev != nil && (tl.RowPubMS(c.PrevRow()) != want.prev.PubMS || tl.RowPeriodEnd(c.LagRow(1)) != want.prev.PeriodEnd) {
						t.Fatalf("seed %d view %s t=%d: previous period is the wrong version", seed, view, tMS)
					}
				}
			}
		}
	}
}

// Rows published after T never influence any answer at or before T: removing them leaves every answer equal.
func TestFinTimelineIgnoresFuturePublications(t *testing.T) {
	fields := []string{banexg.FinRevenue, banexg.FinNetIncome}
	for seed := int64(100); seed < 120; seed++ {
		rng := rand.New(rand.NewSource(seed))
		rows := finRandomRows(rng, 3, 5)
		cut := ormtest.FinTestMS(2014, 1, 1) + rng.Int63n(int64(3*365)*ormtest.FinTestDay)
		var past []*FinRow
		for _, row := range rows {
			if row.PubMS <= cut {
				past = append(past, row)
			}
		}
		full, _ := BuildFinTimeline(3, FinIncome, FinPeriodReport, fields, rows)
		known, _ := BuildFinTimeline(3, FinIncome, FinPeriodReport, fields, past)
		for i := 0; i < 200; i++ {
			tMS := ormtest.FinTestMS(2012, 1, 1) + rng.Int63n(cut-ormtest.FinTestMS(2012, 1, 1)+1)
			a, b := full.At(tMS), known.At(tMS)
			if a.PeriodEnd() != b.PeriodEnd() || a.PubMS() != b.PubMS() {
				t.Fatalf("seed %d t=%d: the future changed the current report", seed, tMS)
			}
			for f := range fields {
				for _, ref := range []FinFieldRef{{Index: f}, {Index: f, View: FinViewPrev}, {Index: f, View: FinViewYoY}, {Index: f, View: FinViewGrowth}, {Index: f, View: FinViewYoYGrowth}} {
					if !ormtest.FinSameValue(a.Get(ref), b.Get(ref)) {
						t.Fatalf("seed %d t=%d field %d view %d: the future changed a value", seed, tMS, f, ref.View)
					}
				}
			}
		}
	}
}

func TestFinTimelineRestatementVisibility(t *testing.T) {
	q := func(y int, m time.Month) int64 { return time.Date(y, m+1, 0, 0, 0, 0, 0, time.UTC).UnixMilli() }
	row := func(end, pub int64, period string, revenue float64) *FinRow {
		return &FinRow{Sid: 1, PubMS: pub, PeriodEnd: end, Period: period, Currency: "USD", Items: map[string]float64{"revenue": revenue}}
	}
	q1y1, q1y2, q2y2 := q(2022, 3), q(2023, 3), q(2023, 6)
	pubQ1y1, pubQ1y2, pubQ2y2 := ormtest.FinTestMS(2022, 4, 25), ormtest.FinTestMS(2023, 4, 26), ormtest.FinTestMS(2023, 7, 27)
	restateQ1y2 := ormtest.FinTestMS(2023, 6, 10) // the current period is restated
	restateQ1y1 := ormtest.FinTestMS(2023, 8, 15) // an old period is restated after two newer reports
	rows := []*FinRow{
		row(q1y1, pubQ1y1, FinPeriodQuarter, 100),
		row(q1y2, pubQ1y2, FinPeriodQuarter, 120),
		row(q1y2, restateQ1y2, FinPeriodQuarter, 126),
		row(q2y2, pubQ2y2, FinPeriodQuarter, 150),
		row(q1y1, restateQ1y1, FinPeriodQuarter, 90),
	}
	tl, err := BuildFinTimeline(1, FinIncome, "", []string{"revenue"}, rows)
	if err != nil {
		t.Fatal(err)
	}
	if tl.Period != FinPeriodReport {
		t.Fatalf("default view = %q", tl.Period)
	}
	type want struct {
		end, pub       int64
		cur, prev, yoy float64
	}
	nan := math.NaN()
	steps := []struct {
		at int64
		want
	}{
		{pubQ1y1 - 1, want{0, 0, nan, nan, nan}},
		{pubQ1y1, want{q1y1, pubQ1y1, 100, nan, nan}},
		{pubQ1y2 - 1, want{q1y1, pubQ1y1, 100, nan, nan}},
		{pubQ1y2, want{q1y2, pubQ1y2, 120, 100, 100}},
		{restateQ1y2 - 1, want{q1y2, pubQ1y2, 120, 100, 100}},
		{restateQ1y2, want{q1y2, restateQ1y2, 126, 100, 100}}, // a restated current period is visible at its own pub time
		{pubQ2y2, want{q2y2, pubQ2y2, 150, 126, nan}},         // no Q2 of the year before: no year-ago value
		{restateQ1y1 - 1, want{q2y2, pubQ2y2, 150, 126, nan}},
		{restateQ1y1, want{q2y2, pubQ2y2, 150, 126, nan}}, // an old restatement never becomes the current report
	}
	cur := tl.Cursor()
	for _, step := range steps {
		changed := cur.Advance(step.at)
		if cur.PeriodEnd() != step.end || cur.PubMS() != step.pub || !ormtest.FinSameValue(cur.Float(0), step.cur) ||
			!ormtest.FinSameValue(cur.Prev(0), step.prev) || !ormtest.FinSameValue(cur.YoY(0), step.yoy) {
			t.Fatalf("at %d: end=%d pub=%d cur=%v prev=%v yoy=%v, want %+v", step.at, cur.PeriodEnd(), cur.PubMS(),
				cur.Float(0), cur.Prev(0), cur.YoY(0), step.want)
		}
		if changed != (step.at == pubQ1y1 || step.at == pubQ1y2 || step.at == restateQ1y2 || step.at == pubQ2y2) {
			t.Fatalf("at %d: changed=%v", step.at, changed)
		}
	}
	// the old restatement is what the year-ago view of Q1 returns from its own publication time on
	before, after := tl.At(restateQ1y1-1), tl.At(restateQ1y1)
	if got := tl.RowFloat(before.LagRow(2), 0); got != 100 {
		t.Fatalf("Q1 of the first year before its restatement = %v", got)
	}
	if got := tl.RowFloat(after.LagRow(2), 0); got != 90 {
		t.Fatalf("Q1 of the first year after its restatement = %v", got)
	}
	if after.LagRow(3) != -1 {
		t.Fatal("a lag beyond the visible history must be -1")
	}
	// growth views
	g := tl.At(pubQ1y2)
	if got := g.YoYGrowth(0); math.Abs(got-0.2) > 1e-12 {
		t.Fatalf("yoy growth = %v", got)
	}
	if got := g.Growth(0); math.Abs(got-0.2) > 1e-12 {
		t.Fatalf("growth = %v", got)
	}
	// values in the runtime model
	vals := tl.At(restateQ1y2).Values()
	if vals["revenue"] != 126.0 || vals[FinColPeriodEnd] != q1y2 || vals[FinColPubMS] != restateQ1y2 ||
		vals[FinColPeriod] != FinPeriodQuarter || vals[FinColCurrency] != "USD" {
		t.Fatalf("values = %v", vals)
	}
}

// In the report view a fiscal-year report published as an annual row follows the quarters, and when a source
// publishes both a quarter row and an annual row for one period end the quarter row is the period's version.
func TestFinReportViewMixesAnnualAndQuarterRows(t *testing.T) {
	end := func(y int, m time.Month) int64 { return time.Date(y, m+1, 0, 0, 0, 0, 0, time.UTC).UnixMilli() }
	row := func(e, pub int64, period string, v float64) *FinRow {
		return &FinRow{Sid: 1, PubMS: pub, PeriodEnd: e, Period: period, Items: map[string]float64{"revenue": v}}
	}
	rows := []*FinRow{
		row(end(2022, 9), ormtest.FinTestMS(2022, 10, 28), FinPeriodQuarter, 9),
		row(end(2022, 12), ormtest.FinTestMS(2023, 3, 30), FinPeriodAnnual, 12), // year-to-date source: FY is the annual row
		row(end(2023, 3), ormtest.FinTestMS(2023, 4, 28), FinPeriodQuarter, 3),
		row(end(2023, 12), ormtest.FinTestMS(2024, 2, 1), FinPeriodAnnual, 40),  // single-quarter source publishes both
		row(end(2023, 12), ormtest.FinTestMS(2024, 2, 2), FinPeriodQuarter, 11), // ... the quarter row a day later
		row(end(2023, 12), ormtest.FinTestMS(2024, 5, 1), FinPeriodAnnual, 41),  // annual restated later: still the quarter row
	}
	tl, _ := BuildFinTimeline(1, FinIncome, FinPeriodReport, []string{"revenue"}, rows)
	checks := []struct {
		at        int64
		cur, prev float64
		kind      string
	}{
		{ormtest.FinTestMS(2023, 3, 30), 12, 9, FinPeriodAnnual},
		{ormtest.FinTestMS(2023, 4, 28), 3, 12, FinPeriodQuarter},
		{ormtest.FinTestMS(2024, 2, 1), 40, 3, FinPeriodAnnual},
		{ormtest.FinTestMS(2024, 2, 2), 11, 3, FinPeriodQuarter},
		{ormtest.FinTestMS(2024, 6, 1), 11, 3, FinPeriodQuarter},
	}
	for _, c := range checks {
		cur := tl.At(c.at)
		if cur.Float(0) != c.cur || cur.Prev(0) != c.prev || cur.PeriodKind() != c.kind {
			t.Fatalf("at %d: cur=%v prev=%v kind=%s, want %+v", c.at, cur.Float(0), cur.Prev(0), cur.PeriodKind(), c)
		}
	}
	annual, _ := BuildFinTimeline(1, FinIncome, FinPeriodAnnual, []string{"revenue"}, rows)
	if got := annual.At(ormtest.FinTestMS(2024, 6, 1)); got.Float(0) != 41 || got.Prev(0) != 12 || got.YoY(0) != 12 {
		t.Fatalf("annual view: cur=%v prev=%v yoy=%v", got.Float(0), got.Prev(0), got.YoY(0))
	}
}

func TestFinCursorTimeCanStepBackWithSeek(t *testing.T) {
	rows := []*FinRow{
		{Sid: 1, PubMS: 1000, PeriodEnd: 100, Period: FinPeriodDaily, Items: map[string]float64{"pe": 10}},
		{Sid: 1, PubMS: 2000, PeriodEnd: 200, Period: FinPeriodDaily, Items: map[string]float64{"pe": 20}},
	}
	tl, err := BuildFinTimeline(1, FinValuation, "", []string{"pe"}, rows)
	if err != nil {
		t.Fatal(err)
	}
	cur := tl.Cursor()
	if !cur.Advance(2500) || cur.Float(0) != 20 {
		t.Fatal("advance")
	}
	if cur.Advance(1500) || cur.Float(0) != 20 {
		t.Fatal("Advance is forward only")
	}
	cur.SeekTo(1500)
	if cur.Float(0) != 10 || cur.PubMS() != 1000 {
		t.Fatalf("seek back: %v", cur.Float(0))
	}
	cur.SeekTo(999)
	if cur.OK() {
		t.Fatal("nothing is visible before the first publication")
	}
	if !cur.Advance(1000) || cur.Float(0) != 10 {
		t.Fatal("a row is visible at its publication instant")
	}
}

func TestFinSourceAndFieldRefNames(t *testing.T) {
	cases := []struct {
		statement, period, source, parsed string
	}{
		{FinIncome, "", "fin_income", FinPeriodReport},
		{FinIncome, FinPeriodReport, "fin_income", FinPeriodReport},
		{FinIncome, FinPeriodTTM, "fin_income.ttm", FinPeriodTTM},
		{FinBalance, FinPeriodAnnual, "fin_balance.annual", FinPeriodAnnual},
		{FinValuation, "", "fin_valuation", FinPeriodDaily},
		{FinValuation, FinPeriodDaily, "fin_valuation", FinPeriodDaily},
	}
	for _, c := range cases {
		if got := FinSource(c.statement, c.period); got != c.source {
			t.Fatalf("FinSource(%s,%s) = %q", c.statement, c.period, got)
		}
		statement, period, ok := ParseFinSource(c.source)
		if !ok || statement != c.statement || period != c.parsed || !IsFinSource(c.source) {
			t.Fatalf("ParseFinSource(%q) = %s %s %v", c.source, statement, period, ok)
		}
	}
	for _, bad := range []string{"kline", "fin_", "fin_other", "fin_balance.ttm", "fin_valuation.report", "fin_income.weekly"} {
		if IsFinSource(bad) {
			t.Fatalf("%q must not be a fundamentals source", bad)
		}
	}
	if _, err := NewFinTimelineBuilder(1, FinBalance, FinPeriodTTM, nil); err == nil {
		t.Fatal("a balance sheet has no ttm view")
	}
	ref, err := ParseFinFieldRef(" net_income@yoy_growth ")
	if err != nil || ref.Name != "net_income" || ref.View != FinViewYoYGrowth {
		t.Fatalf("ref = %+v err=%v", ref, err)
	}
	if ref, err = ParseFinFieldRef("revenue"); err != nil || ref.View != FinViewCur {
		t.Fatalf("plain ref = %+v err=%v", ref, err)
	}
	for _, bad := range []string{"", "@yoy", "revenue@next"} {
		if _, err := ParseFinFieldRef(bad); err == nil {
			t.Fatalf("%q must be rejected", bad)
		}
	}
	info := FinSeriesInfo(FinIncome)
	if err := series.ValidateSeriesInfo(info); err != nil || info.Binding.Table != "fin_income" || info.TimeFrame != FinTimeFrame {
		t.Fatalf("series info %+v err=%v", info.Binding, err)
	}
	for _, statement := range FinStatements() {
		for _, name := range FinStdFields(statement) {
			if finReserved[name] || !finSafeField.MatchString(name) {
				t.Fatalf("%s field %q cannot be a column", statement, name)
			}
		}
	}
}

func TestFinRowFromReportKeepsLongTailAndDropsUnstorable(t *testing.T) {
	rep := &banexg.FinReport{Statement: FinValuation, EndTime: 10, PubTime: 20, Currency: "CNY",
		Items: map[string]float64{banexg.FinPE: 12.5, "dv_ratio": 1.2, "bad": math.NaN(), "inf": math.Inf(1), "period": 3}}
	row := FinRowFromReport(9, rep)
	if row.Period != FinPeriodDaily || row.Sid != 9 || row.PubMS != 20 || row.PeriodEnd != 10 {
		t.Fatalf("row = %+v", row)
	}
	if len(row.Items) != 3 || row.Items[banexg.FinPE] != 12.5 || row.Items["dv_ratio"] != 1.2 || row.Items["_period"] != 3 {
		t.Fatalf("items = %v", row.Items)
	}
	vals := row.Values()
	if vals["dv_ratio"] != 1.2 || vals[FinColPubMS] != int64(20) || vals[FinColPeriod] != FinPeriodDaily {
		t.Fatalf("values = %v", vals)
	}
	evt := row.Series(FinValuation, nil)
	if evt.Source != "fin_valuation" || evt.TimeMS != 20 || evt.EndMS != 21 || evt.Values["pe"] != 12.5 {
		t.Fatalf("series = %+v", evt)
	}
}

func finBenchTimeline(tb testing.TB, years int) (*FinTimeline, []int64) {
	rng := rand.New(rand.NewSource(1))
	rows := finRandomRows(rng, 1, years)
	tl, err := BuildFinTimeline(1, FinIncome, FinPeriodReport, []string{banexg.FinRevenue, banexg.FinNetIncome}, rows)
	if err != nil {
		tb.Fatal(err)
	}
	// one bar per trading minute would only repeat the no-change path: use daily bars
	start := ormtest.FinTestMS(2012, 1, 1)
	times := make([]int64, years*365)
	for i := range times {
		times[i] = start + int64(i+1)*ormtest.FinTestDay
	}
	return tl, times
}

// The per-bar read of a strategy: advance the cursor to the bar's end and read a figure.
func TestFinCursorPerBarReadDoesNotAllocate(t *testing.T) {
	tl, times := finBenchTimeline(t, 10)
	field := tl.FieldIndex(banexg.FinNetIncome)
	var sink float64
	allocs := testing.AllocsPerRun(20, func() {
		cur := tl.Cursor()
		for _, tMS := range times {
			cur.Advance(tMS)
			sink += cur.Float(field) + cur.YoYGrowth(field)
			_ = cur.PeriodEnd() + cur.PubMS()
		}
	})
	if allocs != 0 {
		t.Fatalf("per-bar fundamentals read allocates: %v allocs per run", allocs)
	}
	_ = sink
}

func BenchmarkFinCursorPerBarRead(b *testing.B) {
	tl, times := finBenchTimeline(b, 10)
	field := tl.FieldIndex(banexg.FinNetIncome)
	var sink float64
	b.ReportAllocs()
	b.ResetTimer()
	cur := tl.Cursor()
	for i, j := 0, 0; i < b.N; i, j = i+1, j+1 {
		if j == len(times) {
			j, cur = 0, tl.Cursor()
		}
		cur.Advance(times[j])
		sink += cur.Float(field)
	}
	_ = sink
}

func BenchmarkFinCursorPerBarYoYGrowth(b *testing.B) {
	tl, times := finBenchTimeline(b, 10)
	field := tl.FieldIndex(banexg.FinNetIncome)
	var sink float64
	b.ReportAllocs()
	b.ResetTimer()
	cur := tl.Cursor()
	for i, j := 0, 0; i < b.N; i, j = i+1, j+1 {
		if j == len(times) {
			j, cur = 0, tl.Cursor()
		}
		cur.Advance(times[j])
		if v := cur.YoYGrowth(field); v == v {
			sink += v
		}
	}
	_ = sink
}

func BenchmarkFinTimelineSeek(b *testing.B) {
	tl, times := finBenchTimeline(b, 10)
	b.ReportAllocs()
	b.ResetTimer()
	var sink int64
	for i := 0; i < b.N; i++ {
		cur := tl.At(times[i%len(times)])
		sink += cur.PubMS()
	}
	_ = sink
}

func BenchmarkBuildFinTimeline(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	rows := finRandomRows(rng, 1, 10)
	fields := []string{banexg.FinRevenue, banexg.FinNetIncome}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := BuildFinTimeline(1, FinIncome, FinPeriodReport, fields, rows); err != nil {
			b.Fatal(err)
		}
	}
}
