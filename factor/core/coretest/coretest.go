// Package coretest holds fixtures shared by the factor package tests: snapshot
// and fundamentals builders and numeric comparators. It is test support only.
package coretest

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"

	fcore "github.com/banbox/banbot/factor/core"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/fin"
)

// FinHour is one hour in milliseconds; FinBase is the first grid origin of the fundamentals fixtures.
const FinHour = int64(3_600_000)

var FinBase = time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC).UnixMilli()

func NewRecord(sid int32, event int64, values map[string]any) fstore.VersionRecord {
	return fcore.Record(orm.DataSeries{Source: "prices", Sid: sid, TimeMS: event - 1, EndMS: event, Closed: true, TimeFrame: "1h", Values: values}, 1, event, event, "prices-v1")
}

func NewSnapshot(t testing.TB, event int64, values map[int32]map[string]any) *fcore.Snapshot {
	t.Helper()
	sids := make([]int32, 0, len(values))
	sidMap := make(map[int32]string)
	rows := make([]fstore.VersionRecord, 0, len(values))
	requirements := make([]fcore.Requirement, 0, len(values))
	for sid, fields := range values {
		sids = append(sids, sid)
		sidMap[sid] = string(rune('A' + sid))
		rows = append(rows, NewRecord(sid, event, fields))
		requirements = append(requirements, fcore.Requirement{SID: sid, Source: "prices", TimeFrame: "1h", EventTime: event})
	}
	snapshot, err := fcore.Freeze(fcore.SnapshotSpec{DecisionTime: event, ReplayTime: event, Universe: fcore.Universe{Version: "universe-v1", Investable: sids, Reference: sids, Tradable: sids, Evaluation: sids, Static: true}, SIDMap: sidMap, Schemas: map[string]string{"prices": "schema-v1"}, SourceVersions: map[string]string{"prices": "prices-v1"}, VisibilityPolicy: "published-and-received"}, rows, requirements)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func CompareNumeric(t *testing.T, want, got fcore.Numeric, where string) {
	t.Helper()
	if want.Validity != got.Validity {
		t.Fatalf("%s validity: want %s got %s (%g/%g)", where, want.Validity, got.Validity, want.Value, got.Value)
	}
	if want.Validity == fcore.Valid && math.Abs(want.Value-got.Value) > 1e-10+1e-8*math.Abs(want.Value) {
		t.Fatalf("%s value: want %.14g got %.14g", where, want.Value, got.Value)
	}
}

func CompareFrames(t *testing.T, want, got fcore.Frame, where string) {
	t.Helper()
	for name, column := range want.Values {
		if len(column) != len(got.Values[name]) {
			t.Fatalf("%s/%s membership differs", where, name)
		}
		for sid, value := range column {
			CompareNumeric(t, value, got.Values[name][sid], fmt.Sprintf("%s/%s/%d", where, name, sid))
		}
	}
}

func FinDate(y, m, d int) int64 {
	return time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC).UnixMilli()
}

func FinRow(pub, end int64, items map[string]float64) *fin.FinRow {
	return &fin.FinRow{PubMS: pub, PeriodEnd: end, Period: fin.FinPeriodQuarter, Currency: "CNY", Items: items}
}

func MustTimeline(t testing.TB, sid int32, statement, period string, fields []string, rows []*fin.FinRow) *fin.FinTimeline {
	t.Helper()
	tl, err := fin.BuildFinTimeline(sid, statement, period, fields, rows)
	if err != nil {
		t.Fatal(err)
	}
	return tl
}

// FinSnapshots builds hourly snapshots base+1h .. base+n*h carrying one price stream per instrument.
func FinSnapshots(t testing.TB, sids []int32, n int) []*fcore.Snapshot {
	t.Helper()
	out := make([]*fcore.Snapshot, n)
	for i := range out {
		values := make(map[int32]map[string]any, len(sids))
		for _, sid := range sids {
			values[sid] = map[string]any{"close": 100 + float64(sid) + float64(i)}
		}
		out[i] = NewSnapshot(t, FinBase+int64(i+1)*FinHour, values)
	}
	return out
}

func SessionFrames(t testing.TB, plan *fcore.Plan, inputs fcore.SideInputs, snapshots []*fcore.Snapshot) []fcore.Frame {
	t.Helper()
	session, err := fcore.NewSession(plan)
	if err != nil {
		t.Fatal(err)
	}
	session.SetSideInputs(inputs)
	frames := make([]fcore.Frame, len(snapshots))
	for i, snapshot := range snapshots {
		if frames[i], err = session.Evaluate(snapshot); err != nil {
			t.Fatalf("grid %d: %v", i, err)
		}
	}
	return frames
}

// BruteFinAsOf answers a leaf from raw rows using only those published at or before tMS.
func BruteFinAsOf(rows []*fin.FinRow, field string, view fin.FinView, tMS int64) fcore.Numeric {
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
		return fcore.Numeric{Value: math.NaN(), Validity: fcore.Missing}
	}
	ends := make([]int64, 0, len(latest))
	for end := range latest {
		ends = append(ends, end)
	}
	sort.Slice(ends, func(i, j int) bool { return ends[i] < ends[j] })
	cell := func(row *fin.FinRow) fcore.Numeric {
		if row == nil {
			return fcore.Numeric{Value: math.NaN(), Validity: fcore.Missing}
		}
		value, stated := row.Items[field]
		if !stated {
			return fcore.Numeric{Value: math.NaN(), Validity: fcore.Null}
		}
		return fcore.Numeric{Value: value, Validity: fcore.Valid}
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
	if now.Validity != fcore.Valid {
		return now
	}
	then := cell(base)
	if then.Validity != fcore.Valid {
		return then
	}
	if then.Value == 0 {
		return fcore.Numeric{Value: math.NaN(), Validity: fcore.NonFinite}
	}
	return fcore.Numeric{Value: (now.Value - then.Value) / math.Abs(then.Value), Validity: fcore.Valid}
}

func RandomFinRows(rng *rand.Rand, from, to int64, quarters int) []*fin.FinRow {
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
			rows = append(rows, FinRow(pubIn(from, to), end, items))
		}
	}
	return rows
}

func GridAt(i int) int64 { return FinBase + int64(i)*FinHour }

// PriceSnapshots builds hourly snapshots 1..n whose close is given per grid and instrument.
func PriceSnapshots(t testing.TB, n int, closeOf func(grid int, sid int32) float64, sids ...int32) []*fcore.Snapshot {
	t.Helper()
	out := make([]*fcore.Snapshot, n)
	for i := range out {
		values := make(map[int32]map[string]any, len(sids))
		for _, sid := range sids {
			values[sid] = map[string]any{"close": closeOf(i+1, sid)}
		}
		out[i] = NewSnapshot(t, GridAt(i+1), values)
	}
	return out
}

// ReferencePoolSnapshot builds a snapshot whose investable instruments are 1,2 while the fit reference pool
// is the given instruments; sid 5 is evaluation-only.
func ReferencePoolSnapshot(t *testing.T, at int64, values map[int32]map[string]any, reference []int32) *fcore.Snapshot {
	t.Helper()
	base := NewSnapshot(t, at, values)
	spec := base.Spec()
	spec.Universe.Reference = reference
	spec.Universe.Investable, spec.Universe.Tradable, spec.Universe.Tracked = []int32{1, 2}, []int32{1, 2}, []int32{1, 2}
	spec.Universe.Evaluation = []int32{5}
	spec.SIDMap[5] = "evaluation-only"
	rows := []fstore.VersionRecord{}
	needs := []fcore.Requirement{}
	for sid, fields := range values {
		rows = append(rows, NewRecord(sid, at, fields))
		needs = append(needs, fcore.Requirement{SID: sid, Source: "prices", TimeFrame: "1h", EventTime: at})
	}
	snapshot, err := fcore.Freeze(spec, rows, needs)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}
