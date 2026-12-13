package orm

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
)

// The roll table of a continuous instrument on real servers: per-contract raw daily bars, the derived and stored
// table, incremental extension, and the stitched series read back through the normal read path. Sids and scopes are
// unique to the run.

func TestRealDBQuestRollTable(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	realDBRollTable(t, storage)
}

func TestRealDBTimescaleRollTable(t *testing.T) {
	storage, _ := realDBOpen(t, realDBPgEnv, "timescale")
	realDBRollTable(t, storage)
}

func realDBRollTable(t *testing.T, storage *Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	base, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()

	run := realDBRunID()
	sidBase := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	scope, product := "XR"+run, "rb"+run
	nowMS := testCalMS(t, rollTZ, "2024-06-01 00:00")
	days := rollDays(t, 20)
	cal := rollCal(t)
	options := NewKlineRuntimeOptions(nil, nil, nowMS, storage)
	options.Live = true
	catalog := NewCatalog()
	q := base.WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
		WithExchange(&questVisibilityExchangeStub{info: &banexg.ExgInfo{ID: "roll", Min1mHole: 0}})

	newIns := func(off int32, symbol, expiry string, combined bool) *Instrument {
		ins := rollIns(sidBase+off, symbol+run, expiry)
		ins.Scope, ins.Product, ins.Asset, ins.Combined = scope, product, banexg.AssetFuture, combined
		return testBindCalendar(catalog, ins, scope, cal)
	}
	a, b := newIns(1, "rb2403", "2024-03-29", false), newIns(2, "rb2405", "2024-05-15", false)
	cont := newIns(9, "rb", "", true)
	if a.BarFamily().Name != BarFamilyFuture || !a.BarFamily().Has(FieldOpenInterest) {
		t.Fatalf("contract family = %s", a.BarFamily().Name)
	}

	insert := func(ins *Instrument, first int, closeBase float64, vols []float64) {
		t.Helper()
		var rows []*DataSeries
		for i, vol := range vols {
			day, price := days[first+i], closeBase+float64(first+i)
			rows = append(rows, &DataSeries{Source: SeriesSourceKline, Sid: ins.ID, TimeMS: day, EndMS: cal.Bind(86400000).BarEnd(day),
				TimeFrame: "1d", Closed: true, Ins: ins, Values: map[string]any{"open": price - 0.5, "high": price + 1, "low": price - 1,
					"close": price, "volume": vol, FieldOpenInterest: vol}})
		}
		if n, err := q.Insert(context.Background(), InsertRequest{TimeFrame: "1d", Ins: ins, Rows: rows, AggBig: true}); err != nil || n != int64(len(rows)) {
			t.Fatalf("insert %s: n=%d err=%v", ins.Symbol, n, err)
		}
	}
	waitBars := func(ins *Instrument, n int) {
		t.Helper()
		realDBEventually(t, ins.Symbol+" daily bars", func() bool {
			rows, err := q.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1d", Fields: nil, StartMS: 1, EndMS: nowMS, Limit: 0, WithUnfinished: false})
			return err == nil && len(rows) == n
		})
	}
	repeat := func(n int, v float64) []float64 {
		out := make([]float64, n)
		for i := range out {
			out[i] = v
		}
		return out
	}
	stored := func() []AdjPoint { return storedPoints(t, q, cont.ID) }

	// 1. contract A leads all along, B overtakes on day 5 (both volume and OI): the roll is decided on day 5 and
	// takes effect at the first session of day 6
	insert(a, 0, 100, repeat(10, 100))
	insert(b, 0, 110, append(repeat(5, 10), repeat(5, 300)...))
	waitBars(a, 10)
	waitBars(b, 10)
	if got := catalog.ContractsOf(cont); len(got) != 2 || got[0] != a || got[1] != b {
		t.Fatalf("contracts = %v", got)
	}
	factor1 := (100.0 + 5) / (110.0 + 5)
	want := []AdjPoint{
		{StartMS: rollOpen(t, days[0]), Factor: 1, SubID: a.ID},
		{StartMS: rollOpen(t, days[6]), Factor: factor1, SubID: b.ID},
	}
	res, err := q.SyncRollTable(ctx, cont, RollRule{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Contracts != 2 || res.ThroughMS != days[9] || !samePoints(res.Added, want) || len(res.Conflicts) != 0 {
		t.Fatalf("first sync = %+v", res)
	}
	if got := stored(); !samePoints(got, want) {
		t.Fatalf("stored = %+v", got)
	}
	if res, err = q.SyncRollTable(ctx, cont, RollRule{}); err != nil || len(res.Added) != 0 || len(res.Conflicts) != 0 {
		t.Fatalf("second sync = %+v err=%v", res, err)
	}
	if ins, ok := q.MappedContract(ctx, cont, rollOpen(t, days[3])); !ok || ins != a {
		t.Fatalf("mapped contract on day 3 = %v", ins)
	}
	if ins, ok := q.MappedContract(ctx, cont, rollOpen(t, days[6])); !ok || ins != b {
		t.Fatalf("mapped contract on day 6 = %v", ins)
	}
	if ins, ok := q.MappedContract(ctx, cont, rollOpen(t, days[0])-1); ok || ins != nil {
		t.Fatalf("mapped contract before the first point = %v", ins)
	}

	// 2. a fresh runtime reads the same table and the stitched series: every day once, from the contract of its
	// segment, raw in the rows and adjusted by the segment's factor under post
	checkSeries := func(q *Queries, wantDays int, points []AdjPoint) {
		t.Helper()
		adjs, rows, err := q.GetSeriesFields(cont, "1d", nil, 1, nowMS, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != wantDays || len(adjs) != len(points) {
			t.Fatalf("stitched read: %d rows, %d segments; want %d, %d", len(rows), len(adjs), wantDays, len(points))
		}
		line := NewFactorLine(cont.ID, points)
		post := line.Adjust(rows, core.AdjBehind, 0)
		for i, row := range rows {
			point := line.At(row.TimeMS)
			if row.TimeMS != days[i] || row.Sid != cont.ID || row.Adj == nil || row.Adj.Instrument == nil || row.Adj.Instrument.ID != point.SubID {
				t.Fatalf("row %d = ts %d sid %d adj %+v, want day %d from contract %d", i, row.TimeMS, row.Sid, row.Adj, days[i], point.SubID)
			}
			closeBase := map[int32]float64{a.ID: 100, b.ID: 110}[point.SubID]
			if c, _ := row.FloatValue("close"); c != closeBase+float64(i) {
				t.Fatalf("row %d close = %v, want the raw %v of contract %d", i, c, closeBase+float64(i), point.SubID)
			}
			if v, _ := row.FloatValue(FieldOpenInterest); v <= 0 {
				t.Fatalf("row %d lost its open interest", i)
			}
			if c, _ := post[i].FloatValue("close"); !adjNear(c, (closeBase+float64(i))*point.Factor) {
				t.Fatalf("row %d post-adjusted close = %v", i, c)
			}
		}
	}
	otherCatalog := NewCatalog()
	otherQ := base.WithSeriesCatalog(otherCatalog).WithKlineRuntimeOptions(options).
		WithExchange(&questVisibilityExchangeStub{info: &banexg.ExgInfo{ID: "roll", Min1mHole: 0}})
	for _, ins := range []*Instrument{a, b, cont} {
		cp := *ins
		testBindCalendar(otherCatalog, &cp, scope, cal)
	}
	if line := factorLine(t, otherQ, cont.ID); line == nil || !line.Continuous() || !samePoints(line.Points, want) {
		t.Fatalf("a fresh runtime's line = %+v", line)
	}
	checkSeries(q, 10, want)

	// 3. new data: days 10-14 of A and B and a new contract C (days 8-14) that leads from day 12 on; only the
	// point of C is written, the stored points stay as they are
	c := newIns(3, "rb2407", "2024-07-15", false)
	insert(a, 10, 100, repeat(5, 100))
	insert(b, 10, 110, repeat(5, 300))
	insert(c, 8, 120, append(repeat(4, 5), repeat(3, 900)...))
	waitBars(a, 15)
	waitBars(b, 15)
	waitBars(c, 7)
	factor2 := factor1 * (110.0 + 12) / (120.0 + 12)
	third := AdjPoint{StartMS: rollOpen(t, days[13]), Factor: factor2, SubID: c.ID}
	if res, err = q.SyncRollTable(ctx, cont, RollRule{}); err != nil {
		t.Fatal(err)
	}
	if !samePoints(res.Added, []AdjPoint{third}) || len(res.Conflicts) != 0 || res.ThroughMS != days[14] {
		t.Fatalf("incremental sync = %+v", res)
	}
	want = append(want, third)
	if got := stored(); !samePoints(got, want) {
		t.Fatalf("stored after the third point = %+v", got)
	}
	if res, err = q.SyncRollTable(ctx, cont, RollRule{}); err != nil || len(res.Added) != 0 || len(res.Conflicts) != 0 {
		t.Fatalf("repeat after the third point = %+v err=%v", res, err)
	}
	if ins, ok := q.MappedContract(ctx, cont, rollOpen(t, days[14])); !ok || ins != c {
		t.Fatalf("mapped contract on day 14 = %v", ins)
	}
	adjs, rows, rerr := q.GetSeriesFields(cont, "1d", nil, 1, nowMS, 0, false)
	if rerr != nil || len(adjs) != 3 || len(rows) != 15 {
		t.Fatalf("stitched read with three contracts: %d rows, %d segments, err=%v", len(rows), len(adjs), rerr)
	}
	for i, row := range rows {
		if got := row.Adj.Instrument.ID; got != NewFactorLine(cont.ID, want).At(row.TimeMS).SubID {
			t.Fatalf("row %d is from contract %d", i, got)
		}
	}
	if cl, _ := rows[14].FloatValue("close"); cl != 120+14 {
		t.Fatalf("the last row is not contract C's raw bar: %v", cl)
	}

	// 4. a table written with another factor is kept and reported
	if _, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{{Sid: cont.ID, SubID: c.ID, StartMs: third.StartMS, Factor: 0.7, Share: 1}}); err != nil {
		t.Fatal(err)
	}
	realDBEventually(t, "the corrected factor", func() bool {
		pts := stored()
		return len(pts) == 3 && pts[2].Factor == 0.7
	})
	if res, err = q.SyncRollTable(ctx, cont, RollRule{}); err != nil || len(res.Added) != 0 || len(res.Conflicts) != 1 ||
		res.Conflicts[0].Stored.Factor != 0.7 || !adjNear(res.Conflicts[0].Got.Factor, factor2) {
		t.Fatalf("conflicting sync = %+v err=%v", res, err)
	}
	if got := stored(); got[2].Factor != 0.7 {
		t.Fatalf("a conflict rewrote the stored table: %+v", got)
	}
}
