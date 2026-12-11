package orm

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Fundamentals on real servers: schema, append-only storage with restatements, the sync from a venue with the
// fundamentals capability (incremental, derived TTM rows), point-in-time reads in SQL and by scan, and the
// generic series read. Rows are written under sids unique to the run.

func TestRealDBQuestFundamentals(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	realDBFundamentals(t, storage)
}

func TestRealDBTimescaleFundamentals(t *testing.T) {
	storage, _ := realDBOpen(t, realDBPgEnv, "timescale")
	realDBFundamentals(t, storage)
}

func TestRealDBQuestFinAsOfRandomized(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	realDBFinAsOfRandomized(t, storage)
}

func TestRealDBTimescaleFinAsOfRandomized(t *testing.T) {
	storage, _ := realDBOpen(t, realDBPgEnv, "timescale")
	realDBFinAsOfRandomized(t, storage)
}

// finFakeVenue serves fundamentals the way a year-to-date source does: the "quarter" request returns the whole
// report sequence (Q1, H1, 9M labelled quarter, the fiscal year labelled annual), "annual" the fiscal years,
// "ttm" the banexg derivation from the latest version of each period; since filters the period end.
type finFakeVenue struct {
	banexg.BanExchange
	info    *banexg.ExgInfo
	reports map[string][]*banexg.FinReport // statement -> every version, any order
	calls   []finFakeCall
	fail    *errs.Error
}

type finFakeCall struct {
	statement, period string
	since             int64
}

func (v *finFakeVenue) Info() *banexg.ExgInfo { return v.info }

func (v *finFakeVenue) FetchFinReports(symbol, statement, period string, since int64, limit int, params map[string]interface{}) ([]*banexg.FinReport, *errs.Error) {
	v.calls = append(v.calls, finFakeCall{statement: statement, period: period, since: since})
	if v.fail != nil {
		return nil, v.fail
	}
	all, ok := v.reports[statement]
	if !ok {
		return nil, errs.NewMsg(errs.CodeNotSupport, "no %s statements", statement)
	}
	if period == FinPeriodTTM && statement == FinBalance {
		return nil, errs.NewMsg(errs.CodeNotSupport, "balance sheets have no ttm")
	}
	latest := map[int64]*banexg.FinReport{} // like the sources: the version announced last wins
	for _, rep := range all {
		if old := latest[rep.EndTime]; old == nil || rep.PubTime >= old.PubTime {
			latest[rep.EndTime] = rep
		}
	}
	var out []*banexg.FinReport
	for _, rep := range latest {
		cp := *rep
		cp.Items = make(map[string]float64, len(rep.Items))
		for k, val := range rep.Items {
			cp.Items[k] = val
		}
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].EndTime < out[j].EndTime })
	switch period {
	case FinPeriodAnnual:
		kept := out[:0]
		for _, rep := range out {
			if rep.Period == FinPeriodAnnual {
				kept = append(kept, rep)
			}
		}
		out = kept
	case FinPeriodTTM:
		out = banexg.TTMReports(out, true)
	}
	kept := out[:0]
	for _, rep := range out {
		if rep.EndTime >= since {
			kept = append(kept, rep)
		}
	}
	return kept, nil
}

func finQuarterEnd(year int, q int) int64 {
	return time.Date(year, time.Month(q*3+1), 0, 0, 0, 0, 0, time.UTC).UnixMilli()
}

func finRowsByKey(rows []*FinRow) map[FinKey][]*FinRow {
	out := make(map[FinKey][]*FinRow)
	for _, row := range rows {
		out[row.Key()] = append(out[row.Key()], row)
	}
	return out
}

func realDBFinQueries(t *testing.T, storage *Storage, nowMS int64) (*Catalog, *Queries, func()) {
	t.Helper()
	ctx := context.Background()
	base, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	catalog := NewCatalog()
	options := NewKlineRuntimeOptions(nil, nil, nowMS, storage)
	options.Live = true
	q := base.WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options)
	return catalog, q, conn.Release
}

func realDBFundamentals(t *testing.T, storage *Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	quest := storage.IsQuestDB()
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	sid := int32(1_200_000_000 + rng.Intn(800_000_000))
	run := realDBRunID()
	catalog, q, release := realDBFinQueries(t, storage, finTestMS(2024, 6, 1))
	defer release()
	ins := &Instrument{ID: sid, Scope: "XP8" + run, Asset: banexg.AssetStock, Kind: KindSpot, Symbol: "P8" + run + ".SH", Base: "P8", Quote: "CNY"}
	catalog.Cache(ins)
	ins = catalog.BySID(sid)

	// ---- schema ----
	for _, statement := range FinStatements() {
		cols := realDBTableColumns(t, ctx, q, FinTable(statement))
		for _, name := range append([]string{"sid", "ts", "end_ms", "period_end", "period", "currency", "extra"}, FinStdFields(statement)...) {
			if !cols[name] {
				t.Fatalf("%s lacks column %s: %v", FinTable(statement), name, cols)
			}
		}
	}
	if quest {
		tables := realDBQuestTables(t, storage)
		for _, statement := range FinStatements() {
			if state, ok := tables[FinTable(statement)]; !ok || !state[0] || !state[1] {
				t.Fatalf("%s: exists=%v wal/dedup=%v, want a WAL table with DEDUP UPSERT KEYS", FinTable(statement), ok, state)
			}
		}
	} else {
		var n int
		if err := storage.Pool().QueryRow(ctx, `SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_name LIKE 'fin\_%'`).Scan(&n); err != nil || n != len(FinStatements()) {
			t.Fatalf("fundamentals hypertables = %d, err=%v", n, err)
		}
	}

	// ---- storage round trip: standard columns and long-tail fields, append-only versions ----
	q1, q2 := finQuarterEnd(2020, 1), finQuarterEnd(2020, 2)
	pub1, pub2 := finTestMS(2020, 4, 28), finTestMS(2020, 8, 27)
	orig := []*FinRow{
		{PubMS: pub1, PeriodEnd: q1, Period: FinPeriodQuarter, Currency: "CNY",
			Items: map[string]float64{banexg.FinTotalAssets: 1.5e9, banexg.FinCash: 2.25e8, "oth_assets": 12345.5, "Weird Name": -3}},
		{PubMS: pub2, PeriodEnd: q2, Period: FinPeriodQuarter, Currency: "CNY",
			Items: map[string]float64{banexg.FinTotalAssets: 1.6e9, "oth_assets": 777}},
		// published at the same instant as the second quarter: another period of the same key prefix
		{PubMS: pub2, PeriodEnd: q1, Period: FinPeriodAnnual, Currency: "CNY", Items: map[string]float64{banexg.FinTotalAssets: 1.4e9}},
	}
	now := finTestMS(2020, 9, 1)
	res, err := q.SaveFinReports(ctx, FinBalance, sid, orig, now)
	if err != nil || res.Written != 3 || res.Unchanged != 0 || res.LastPubMS != pub2 {
		t.Fatalf("first save: %+v err=%v", res, err)
	}
	stored, err := q.ListFinRows(ctx, FinBalance, FinListOptions{Sids: []int32{sid}})
	if err != nil || len(stored) != 3 {
		t.Fatalf("read back %d rows, err=%v", len(stored), err)
	}
	for i, want := range []*FinRow{orig[0], orig[2], orig[1]} { // ordered by (ts, period_end)
		got := stored[i]
		if got.Sid != sid || got.PubMS != want.PubMS || got.PeriodEnd != want.PeriodEnd || got.Period != want.Period ||
			got.Currency != want.Currency || !reflect.DeepEqual(got.Items, want.Items) {
			t.Fatalf("row %d = %+v, want %+v", i, got, want)
		}
	}
	// a field list reads long-tail fields without the standard ones it did not name
	some, err := q.ListFinRows(ctx, FinBalance, FinListOptions{Sids: []int32{sid}, Periods: []string{FinPeriodQuarter},
		Fields: []string{banexg.FinCash, "oth_assets", "Weird Name"}})
	if err != nil || len(some) != 2 || !reflect.DeepEqual(some[0].Items, map[string]float64{banexg.FinCash: 2.25e8, "oth_assets": 12345.5, "Weird Name": -3}) ||
		!reflect.DeepEqual(some[1].Items, map[string]float64{"oth_assets": 777}) {
		t.Fatalf("projected read = %+v %+v err=%v", some[0], some[len(some)-1], err)
	}
	// identical rows are not written again
	if res, err = q.SaveFinReports(ctx, FinBalance, sid, orig, now); err != nil || res.Written != 0 || res.Unchanged != 3 {
		t.Fatalf("repeated save: %+v err=%v", res, err)
	}
	// a dated restatement is a new row; the original stays
	restatePub := finTestMS(2021, 3, 15)
	restated := &FinRow{PubMS: restatePub, PeriodEnd: q1, Period: FinPeriodQuarter, Currency: "CNY",
		Items: map[string]float64{banexg.FinTotalAssets: 1.45e9, banexg.FinCash: 2.25e8, "oth_assets": 12345.5, "Weird Name": -3}}
	if res, err = q.SaveFinReports(ctx, FinBalance, sid, []*FinRow{restated}, finTestMS(2021, 3, 16)); err != nil || res.Written != 1 || res.Restated != 0 {
		t.Fatalf("dated restatement: %+v err=%v", res, err)
	}
	// the same figures announced again later are not a new version
	again := *restated
	again.PubMS = finTestMS(2021, 6, 1)
	if res, err = q.SaveFinReports(ctx, FinBalance, sid, []*FinRow{&again}, finTestMS(2021, 6, 2)); err != nil || res.Written != 0 || res.Unchanged != 1 {
		t.Fatalf("re-announcement: %+v err=%v", res, err)
	}
	// a source that changes figures under an already stored publication time: stored as published "now"
	silentNow := finTestMS(2021, 9, 9)
	silent := &FinRow{PubMS: pub2, PeriodEnd: q2, Period: FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinTotalAssets: 1.66e9, "oth_assets": 777}}
	if res, err = q.SaveFinReports(ctx, FinBalance, sid, []*FinRow{silent}, silentNow); err != nil || res.Written != 1 || res.Restated != 1 || res.LastPubMS != silentNow {
		t.Fatalf("undated restatement: %+v err=%v", res, err)
	}
	if res, err = q.SaveFinReports(ctx, FinBalance, sid, []*FinRow{silent}, silentNow+finTestDay); err != nil || res.Written != 0 || res.Unchanged != 1 {
		t.Fatalf("undated restatement saved twice: %+v err=%v", res, err)
	}
	// invalid rows are counted, not stored
	if res, err = q.SaveFinReports(ctx, FinBalance, sid, []*FinRow{{PeriodEnd: q1, Period: FinPeriodQuarter}, {PubMS: 5, PeriodEnd: q1, Period: FinPeriodTTM},
		{PubMS: 5, Period: FinPeriodQuarter}}, silentNow); err != nil || res.Invalid != 3 || res.Written != 0 {
		t.Fatalf("invalid rows: %+v err=%v", res, err)
	}
	versions := finRowsByKey(mustFinRows(t, q, FinBalance, sid))
	if got := versions[FinKey{q1, FinPeriodQuarter}]; len(got) != 2 || got[0].Items[banexg.FinTotalAssets] != 1.5e9 || got[1].Items[banexg.FinTotalAssets] != 1.45e9 {
		t.Fatalf("versions of the restated quarter = %+v", got)
	}
	if got := versions[FinKey{q2, FinPeriodQuarter}]; len(got) != 2 || got[0].PubMS != pub2 || got[0].Items[banexg.FinTotalAssets] != 1.6e9 || got[1].PubMS != silentNow {
		t.Fatalf("versions of the silently changed quarter = %+v", got)
	}

	// ---- restatement visibility at T, both read modes ----
	asOf := func(mode FinAsOfMode, period string, tMS int64, fields ...string) *FinMatrix {
		t.Helper()
		m, err := q.FinAsOf(ctx, FinAsOfQuery{Statement: FinBalance, Period: period, Sids: []int32{sid + 1, sid}, Fields: fields, Times: []int64{tMS}, Mode: mode})
		if err != nil {
			t.Fatalf("as-of mode=%d period=%s t=%d: %v", mode, period, tMS, err)
		}
		return m
	}
	for _, mode := range []FinAsOfMode{FinAsOfSQL, FinAsOfScan} {
		cases := []struct {
			at, end, pub int64
			assets       float64
		}{
			{pub1 - 1, 0, 0, math.NaN()},
			{pub1, q1, pub1, 1.5e9},
			{pub2, q2, pub2, 1.6e9},
			{restatePub, q2, pub2, 1.6e9}, // the restated first quarter is not the current report
			{silentNow - 1, q2, pub2, 1.6e9},
			{silentNow, q2, silentNow, 1.66e9},
		}
		for _, c := range cases {
			m := asOf(mode, FinPeriodQuarter, c.at, banexg.FinTotalAssets, "oth_assets")
			if !finSameValue(m.At(0, 0, 1), c.assets) || m.PeriodEnd[1] != c.end || m.PubMS[1] != c.pub {
				t.Fatalf("mode %d at %d: assets=%v end=%d pub=%d, want %+v", mode, c.at, m.At(0, 0, 1), m.PeriodEnd[1], m.PubMS[1], c)
			}
			if !math.IsNaN(m.At(0, 0, 0)) || m.PubMS[0] != 0 {
				t.Fatalf("mode %d: an instrument without rows has data", mode)
			}
			if c.end == q2 && m.At(1, 0, 1) != 777 {
				t.Fatalf("mode %d at %d: long-tail field = %v", mode, c.at, m.At(1, 0, 1))
			}
		}
		// report view: quarter and annual rows of one period end, the quarter row is the period's version
		if m := asOf(mode, "", pub2, banexg.FinTotalAssets); m.At(0, 0, 1) != 1.6e9 || m.PeriodEnd[1] != q2 {
			t.Fatalf("mode %d report view = %v end %d", mode, m.At(0, 0, 1), m.PeriodEnd[1])
		}
		if m := asOf(mode, FinPeriodAnnual, pub2, banexg.FinTotalAssets); m.At(0, 0, 1) != 1.4e9 || m.PeriodEnd[1] != q1 {
			t.Fatalf("mode %d annual view = %v", mode, m.At(0, 0, 1))
		}
	}
	// derived views read the restated previous quarter from its own publication time on
	prev := func(tMS int64) float64 {
		m, err := q.FinAsOf(ctx, FinAsOfQuery{Statement: FinBalance, Period: FinPeriodQuarter, Sids: []int32{sid}, Fields: []string{"total_assets@prev", "total_assets@growth"}, Times: []int64{tMS}})
		if err != nil {
			t.Fatal(err)
		}
		if g := m.At(1, 0, 0); math.Abs(g-(1.6e9-m.At(0, 0, 0))/m.At(0, 0, 0)) > 1e-12 {
			t.Fatalf("growth = %v", g)
		}
		return m.At(0, 0, 0)
	}
	if prev(restatePub-1) != 1.5e9 || prev(restatePub) != 1.45e9 {
		t.Fatalf("previous quarter around its restatement: %v then %v", prev(restatePub-1), prev(restatePub))
	}

	// ---- the rows as runtime events of the statement's series ----
	series, err := q.ReadFinSeries(ctx, FinBalance, ins, pub1, pub2+1, 100)
	if err != nil || len(series) != 3 {
		t.Fatalf("series read: %d rows, err=%v", len(series), err)
	}
	first := series[0]
	if first.Source != "fin_balance" || first.TimeFrame != FinTimeFrame || first.TimeMS != pub1 || first.EndMS != pub1+1 || first.Ins != ins ||
		first.Values[banexg.FinTotalAssets] != 1.5e9 || first.Values["oth_assets"] != 12345.5 || first.Values[FinColPeriodEnd] != q1 ||
		first.Values[FinColPeriod] != FinPeriodQuarter || first.Values[FinColPubMS] != pub1 {
		t.Fatalf("series row = %+v", first)
	}
	if series[1].TimeMS != pub2 || series[2].TimeMS != pub2 {
		t.Fatalf("two periods published at one instant are two events: %d %d", series[1].TimeMS, series[2].TimeMS)
	}

	// ---- fingerprint and publication windows ----
	fpAll, err := q.GetFinFingerprint(ctx, FinBalance, pub1, silentNow+1)
	if err != nil || fpAll.Rows < 5 || fpAll.LastPubMS < silentNow {
		t.Fatalf("fingerprint %+v err=%v", fpAll, err)
	}
	if sids, err := q.FinPublishedBetween(ctx, FinBalance, silentNow, silentNow+1); err != nil || !containsSid(sids, sid) {
		t.Fatalf("published between: %v err=%v", sids, err)
	}
	if sids, err := q.FinPublishedBetween(ctx, FinBalance, silentNow+1, silentNow+2); err != nil || containsSid(sids, sid) {
		t.Fatalf("nothing was published after the last version: %v err=%v", sids, err)
	}

	// ---- sync from a venue: incremental, derived TTM rows ----
	realDBFinSync(t, ctx, q, catalog, sid+2, run)
}

func containsSid(sids []int32, sid int32) bool {
	for _, s := range sids {
		if s == sid {
			return true
		}
	}
	return false
}

func mustFinRows(t *testing.T, q *Queries, statement string, sid int32) []*FinRow {
	t.Helper()
	rows, err := q.ListFinRows(context.Background(), statement, FinListOptions{Sids: []int32{sid}})
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func realDBFinSync(t *testing.T, ctx context.Context, q *Queries, catalog *Catalog, sid int32, run string) {
	ins := &Instrument{ID: sid, Scope: "XP8" + run, Asset: banexg.AssetStock, Kind: KindSpot, Symbol: "P8S" + run + ".SH", Base: "P8S", Quote: "CNY"}
	catalog.Cache(ins)
	ins = catalog.BySID(sid)
	venue := &finFakeVenue{info: &banexg.ExgInfo{ID: "p8src" + run}, reports: map[string][]*banexg.FinReport{}}
	// Year-to-date income statements of 2021-2022 and the first quarter of 2023. Quarterly reports are
	// published 30 days after the period end, the fiscal-year report 125 days after it: later than the
	// following first quarter.
	cumRevenue := map[int64]float64{}
	addReport := func(year, quarter int) *banexg.FinReport {
		end := finQuarterEnd(year, quarter)
		period, lag := FinPeriodQuarter, int64(30)
		if quarter == 4 {
			period, lag = FinPeriodAnnual, 125
		}
		revenue := float64(quarter) * float64(100+10*(year-2021)) // YTD: Q1 = x, H1 = 2x, ...
		cumRevenue[end] = revenue
		rep := &banexg.FinReport{Symbol: ins.Symbol, Statement: FinIncome, Period: period, EndTime: end, PubTime: end + lag*finTestDay, Currency: "CNY",
			Items: map[string]float64{banexg.FinRevenue: revenue, banexg.FinNetIncome: revenue / 10, "oth_income": float64(year*10 + quarter)}}
		venue.reports[FinIncome] = append(venue.reports[FinIncome], rep)
		return rep
	}
	for year := 2021; year <= 2022; year++ {
		for quarter := 1; quarter <= 4; quarter++ {
			addReport(year, quarter)
		}
	}
	q1y3 := addReport(2023, 1)
	fy2022Pub := finQuarterEnd(2022, 4) + 125*finTestDay
	if fy2022Pub <= q1y3.PubTime {
		t.Fatal("the test needs the fiscal year published after the next first quarter")
	}
	// valuation snapshots, public in the evening of their day
	for d := 0; d < 5; d++ {
		day := finTestMS(2023, 5, 8) + int64(d)*finTestDay
		venue.reports[FinValuation] = append(venue.reports[FinValuation], &banexg.FinReport{Symbol: ins.Symbol, Statement: FinValuation,
			EndTime: day, PubTime: day + 17*3600000, Currency: "CNY", Items: map[string]float64{banexg.FinPETTM: 20 + float64(d), "dv_ratio": 1.5}})
	}

	now1 := finTestMS(2023, 5, 20)
	opts := FinSyncOptions{NowMS: now1, Statements: []string{FinIncome, FinBalance, FinValuation}}
	res, err := SyncFinReports(ctx, q, venue, ins, opts)
	if err != nil {
		t.Fatalf("first sync: %v", err)
	}
	// income: quarter, annual, ttm; balance: quarter, annual (not served); valuation: daily
	if res.Requests != 6 || !reflect.DeepEqual(res.Unsupported, []string{"balance/quarter", "balance/annual"}) || res.Skipped != 0 || res.Invalid != 0 {
		t.Fatalf("first sync: %+v", res)
	}
	for _, call := range venue.calls {
		if call.since != 0 {
			t.Fatalf("the first sync must request the whole history: %+v", call)
		}
	}
	income := finRowsByKey(mustFinRows(t, q, FinIncome, sid))
	quarters, annuals, ttms := 0, 0, 0
	for key, rows := range income {
		if len(rows) != 1 {
			t.Fatalf("%+v stored %d times", key, len(rows))
		}
		switch key.Period {
		case FinPeriodQuarter:
			quarters++
		case FinPeriodAnnual:
			annuals++
		case FinPeriodTTM:
			ttms++
		}
	}
	// TTM needs four single quarters; the first year's first quarter has nothing to difference with
	if quarters != 7 || annuals != 2 || ttms != 5 || res.Written != quarters+annuals+ttms+5 {
		t.Fatalf("stored quarter=%d annual=%d ttm=%d, written=%d", quarters, annuals, ttms, res.Written)
	}
	// TTM pub-time rule: the TTM ending with Q1 2023 needs the 2022 fiscal-year report, which is published
	// later than Q1 2023 itself. It is visible only from the later of the two.
	ttmQ1 := income[FinKey{finQuarterEnd(2023, 1), FinPeriodTTM}][0]
	wantTTM := cumRevenue[finQuarterEnd(2023, 1)] + cumRevenue[finQuarterEnd(2022, 4)] - cumRevenue[finQuarterEnd(2022, 1)]
	if ttmQ1.PubMS != fy2022Pub || ttmQ1.Items[banexg.FinRevenue] != wantTTM {
		t.Fatalf("ttm of Q1 2023: pub=%d (want %d) revenue=%v (want %v)", ttmQ1.PubMS, fy2022Pub, ttmQ1.Items[banexg.FinRevenue], wantTTM)
	}
	ttmView := func(tMS int64) (int64, float64) {
		m, err := q.FinAsOf(ctx, FinAsOfQuery{Statement: FinIncome, Period: FinPeriodTTM, Sids: []int32{sid}, Fields: []string{banexg.FinRevenue}, Times: []int64{tMS}})
		if err != nil {
			t.Fatal(err)
		}
		return m.PeriodEnd[0], m.At(0, 0, 0)
	}
	if end, _ := ttmView(q1y3.PubTime); end != finQuarterEnd(2022, 3) {
		t.Fatalf("when Q1 2023 is published its TTM is not complete yet: current ttm period end = %d", end)
	}
	if end, v := ttmView(fy2022Pub); end != finQuarterEnd(2023, 1) || v != wantTTM {
		t.Fatalf("ttm at the fiscal-year publication: end=%d value=%v", end, v)
	}
	// the report view right after Q1 2023: the fiscal year 2022 is not public yet
	rep, err := q.FinAsOf(ctx, FinAsOfQuery{Statement: FinIncome, Sids: []int32{sid}, Fields: []string{banexg.FinRevenue, "oth_income", "revenue@yoy"},
		Times: []int64{q1y3.PubTime, fy2022Pub}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.PeriodEnd[0] != finQuarterEnd(2023, 1) || rep.At(1, 0, 0) != 20231 || rep.At(2, 0, 0) != cumRevenue[finQuarterEnd(2022, 1)] || rep.PeriodEnd[1] != finQuarterEnd(2023, 1) {
		t.Fatalf("report view: ends=%v oth=%v yoy=%v", rep.PeriodEnd, rep.At(1, 0, 0), rep.At(2, 0, 0))
	}
	val, err := q.FinAsOf(ctx, FinAsOfQuery{Statement: FinValuation, Sids: []int32{sid}, Fields: []string{banexg.FinPETTM, "dv_ratio"},
		Times: []int64{finTestMS(2023, 5, 9) + 16*3600000, finTestMS(2023, 5, 9) + 17*3600000}, Mode: FinAsOfSQL})
	if err != nil || val.At(0, 0, 0) != 20 || val.At(0, 1, 0) != 21 || val.At(1, 1, 0) != 1.5 {
		t.Fatalf("valuation as-of: %v err=%v", val, err)
	}

	// coverage: a fetched-through watermark per (statement, period kind, source)
	source := venue.info.ID
	cov, err := q.GetFinCoverage(ctx, FinIncome, FinPeriodTTM, source, sid)
	if err != nil || cov.ThroughMS != now1 || !cov.HasData {
		t.Fatalf("coverage after the first sync: %+v err=%v", cov, err)
	}
	if cov, err = q.GetFinCoverage(ctx, FinIncome, FinPeriodTTM, "another-source", sid); err != nil || cov.ThroughMS != 0 {
		t.Fatalf("another source must have no coverage: %+v err=%v", cov, err)
	}
	if cov, err = q.GetFinCoverage(ctx, FinBalance, FinPeriodQuarter, source, sid); err != nil || cov.ThroughMS != 0 {
		t.Fatalf("an unsupported statement must have no coverage: %+v err=%v", cov, err)
	}

	// within the interval nothing is requested
	venue.calls = nil
	opts.Statements = []string{FinIncome, FinValuation}
	opts.NowMS = now1 + 3600000
	if res, err = SyncFinReports(ctx, q, venue, ins, opts); err != nil || res.Requests != 0 || res.Skipped != 4 || len(venue.calls) != 0 {
		t.Fatalf("sync inside the interval: %+v err=%v calls=%v", res, err, venue.calls)
	}

	// later: a new quarter, a dated restatement of Q1 2023 and a new valuation day arrive
	h1 := addReport(2023, 2)
	restate := &banexg.FinReport{Symbol: ins.Symbol, Statement: FinIncome, Period: FinPeriodQuarter, EndTime: q1y3.EndTime, PubTime: h1.PubTime,
		Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 125, banexg.FinNetIncome: 12.5, "oth_income": 20231}}
	venue.reports[FinIncome] = append(venue.reports[FinIncome], restate)
	newDay := finTestMS(2023, 8, 1)
	venue.reports[FinValuation] = append(venue.reports[FinValuation], &banexg.FinReport{Symbol: ins.Symbol, Statement: FinValuation,
		EndTime: newDay, PubTime: newDay + 17*3600000, Currency: "CNY", Items: map[string]float64{banexg.FinPETTM: 30}})
	now2 := finTestMS(2023, 8, 5)
	opts.NowMS = now2
	if res, err = SyncFinReports(ctx, q, venue, ins, opts); err != nil {
		t.Fatalf("incremental sync: %v", err)
	}
	for _, call := range venue.calls {
		want := now1 - FinRestateWindowMS
		if call.statement == FinValuation {
			want = now1 - FinDailyRestateWindowMS
		}
		if call.since != want {
			t.Fatalf("incremental request %+v must start at %d", call, want)
		}
	}
	// new: H1 2023 and the restated Q1 (quarter), the TTM rows of both period ends, one valuation day.
	// The TTM ending Q1 2023 changes with the restated quarter and is published with it.
	if res.Requests != 4 || res.Written != 5 || res.Restated != 0 {
		t.Fatalf("incremental sync: %+v", res)
	}
	income = finRowsByKey(mustFinRows(t, q, FinIncome, sid))
	if got := income[FinKey{q1y3.EndTime, FinPeriodQuarter}]; len(got) != 2 || got[0].Items[banexg.FinRevenue] != cumRevenue[q1y3.EndTime] || got[1].PubMS != h1.PubTime || got[1].Items[banexg.FinRevenue] != 125 {
		t.Fatalf("restated quarter versions = %+v", got)
	}
	if got := income[FinKey{q1y3.EndTime, FinPeriodTTM}]; len(got) != 2 || got[0].PubMS != fy2022Pub || got[1].PubMS != h1.PubTime {
		t.Fatalf("ttm versions of the restated quarter = %+v", got)
	}
	if end, v := ttmView(h1.PubTime - 1); end != finQuarterEnd(2023, 1) || v != wantTTM {
		t.Fatalf("before the restatement the old ttm is the known one: end=%d v=%v", end, v)
	}
	if cov, err = q.GetFinCoverage(ctx, FinIncome, FinPeriodQuarter, source, sid); err != nil || cov.ThroughMS != now2 {
		t.Fatalf("coverage after the incremental sync: %+v err=%v", cov, err)
	}

	// a source that silently changes a published figure: stored as published at the sync time
	h1.Items[banexg.FinNetIncome] = 99
	now3 := finTestMS(2023, 8, 20)
	opts.NowMS, opts.Statements = now3, []string{FinIncome}
	if res, err = SyncFinReports(ctx, q, venue, ins, opts); err != nil || res.Restated == 0 || res.Written != res.Restated {
		t.Fatalf("silent restatement sync: %+v err=%v", res, err)
	}
	got := finRowsByKey(mustFinRows(t, q, FinIncome, sid))[FinKey{h1.EndTime, FinPeriodQuarter}]
	if len(got) != 2 || got[0].Items[banexg.FinNetIncome] == 99 || got[1].PubMS != now3 || got[1].Items[banexg.FinNetIncome] != 99 {
		t.Fatalf("silently restated versions = %+v", got)
	}

	// a failing source leaves the watermark where it was
	venue.fail = errs.NewMsg(errs.CodeNetFail, "down")
	opts.NowMS = now3 + 2*finTestDay
	if _, err = SyncFinReports(ctx, q, venue, ins, opts); err == nil {
		t.Fatal("a source error must be returned")
	}
	if cov, err = q.GetFinCoverage(ctx, FinIncome, FinPeriodQuarter, source, sid); err != nil || cov.ThroughMS != now3 {
		t.Fatalf("coverage after a failed sync: %+v err=%v", cov, err)
	}
	venue.fail = nil

	// the automatic hook: throttled, best effort
	finSyncSeen.Delete(finSyncKey{storage: q.Storage(), sid: sid})
	venue.calls = nil
	if SyncFundamentalsDue(ctx, q, venue, ins, FinSyncOptions{NowMS: now3 + 3600000, Statements: []string{FinIncome}}) || len(venue.calls) != 0 {
		t.Fatalf("hook inside the stored interval fetched: %v", venue.calls)
	}
	if SyncFundamentalsDue(ctx, q, &questVisibilityExchangeStub{info: &banexg.ExgInfo{ID: "nofin"}}, ins, FinSyncOptions{NowMS: now3 + 30*finTestDay}) {
		t.Fatal("a venue without the capability must be skipped")
	}

	// timelines for the point-in-time paths: loaded once, long-tail fields included
	tls, err := q.LoadFinTimelines(ctx, FinLoadOptions{Statement: FinIncome, Period: FinPeriodTTM, Sids: []int32{sid, sid + 100}, Fields: []string{banexg.FinRevenue}})
	if err != nil || len(tls) != 1 || tls[sid].Len() == 0 {
		t.Fatalf("timelines: %d err=%v", len(tls), err)
	}
	cur := tls[sid].At(fy2022Pub)
	if cur.PeriodEnd() != finQuarterEnd(2023, 1) || cur.Float(0) != wantTTM {
		t.Fatalf("timeline cursor: end=%d v=%v", cur.PeriodEnd(), cur.Float(0))
	}
}

// Batch as-of reads of randomized histories equal the from-scratch answer, in both read modes and every view.
func realDBFinAsOfRandomized(t *testing.T, storage *Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seed := time.Now().UnixNano()
	rng := rand.New(rand.NewSource(seed))
	base := int32(1_200_000_000 + rng.Intn(700_000_000))
	_, q, release := realDBFinQueries(t, storage, finTestMS(2024, 6, 1))
	defer release()
	const nSid = 40
	sids := make([]int32, nSid)
	bySid := map[int32][]*FinRow{}
	var all []*FinRow
	for i := range sids {
		sids[i] = base + int32(i)
		if i%13 == 5 {
			continue // an instrument without fundamentals
		}
		rows := finRandomRows(rng, sids[i], 2+rng.Intn(5))
		keys := map[[3]int64]bool{}
		for _, row := range rows { // the storage key is unique
			kind, _ := finKindOf(row.Period)
			key := [3]int64{row.PubMS, row.PeriodEnd, int64(kind)}
			if keys[key] {
				continue
			}
			keys[key] = true
			bySid[sids[i]] = append(bySid[sids[i]], row)
			all = append(all, row)
		}
	}
	if err := q.insertFinRows(ctx, FinIncome, all); err != nil {
		t.Fatalf("seed %d: insert: %v", seed, err)
	}
	// valuation: one snapshot per day, some days missing
	var daily []*FinRow
	dayBy := map[int32][]*FinRow{}
	valStart := finTestMS(2023, 1, 2)
	for _, sid := range sids[:10] {
		for d := 0; d < 120; d++ {
			if rng.Intn(6) == 0 {
				continue
			}
			day := valStart + int64(d)*finTestDay
			row := &FinRow{Sid: sid, PubMS: day + 17*3600000, PeriodEnd: day, Period: FinPeriodDaily, Currency: "CNY",
				Items: map[string]float64{banexg.FinPETTM: float64(rng.Intn(5000)) / 100, banexg.FinMarketCap: float64(rng.Intn(1e6)) * 1e4}}
			daily = append(daily, row)
			dayBy[sid] = append(dayBy[sid], row)
		}
	}
	if err := q.insertFinRows(ctx, FinValuation, daily); err != nil {
		t.Fatalf("insert valuation: %v", err)
	}
	// wait until everything written is readable (QuestDB applies the WAL asynchronously)
	deadline := time.Now().Add(30 * time.Second)
	for {
		a, err := q.ListFinRows(ctx, FinIncome, FinListOptions{Sids: sids})
		if err != nil {
			t.Fatal(err)
		}
		b, err := q.ListFinRows(ctx, FinValuation, FinListOptions{Sids: sids})
		if err != nil {
			t.Fatal(err)
		}
		if len(a) == len(all) && len(b) == len(daily) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("seed %d: %d/%d income and %d/%d valuation rows visible", seed, len(a), len(all), len(b), len(daily))
		}
		time.Sleep(100 * time.Millisecond)
	}

	fields := []string{banexg.FinRevenue, banexg.FinNetIncome, "vendor_extra"}
	check := func(statement, view string, mode FinAsOfMode, times []int64, maxAge int64, source map[int32][]*FinRow, names []string) {
		t.Helper()
		m, err := q.FinAsOf(ctx, FinAsOfQuery{Statement: statement, Period: view, Sids: sids, Fields: names, Times: times, MaxAgeMS: maxAge, Mode: mode})
		if err != nil {
			t.Fatalf("seed %d %s/%s mode %d: %v", seed, statement, view, mode, err)
		}
		for ti, tMS := range times {
			for si, sid := range sids {
				bruteView := view
				if bruteView == "" {
					bruteView = FinDefaultPeriod(statement)
				}
				want := finBruteAsOf(source[sid], bruteView, tMS)
				if want.cur != nil && maxAge > 0 && tMS-want.cur.PubMS > maxAge {
					want = finBruteState{}
				}
				cell := ti*len(sids) + si
				wantEnd, wantPub := int64(0), int64(0)
				if want.cur != nil {
					wantEnd, wantPub = want.cur.PeriodEnd, want.cur.PubMS
				}
				if m.PeriodEnd[cell] != wantEnd || m.PubMS[cell] != wantPub {
					t.Fatalf("seed %d %s/%s mode %d sid %d t=%d: end=%d pub=%d, want end=%d pub=%d", seed, statement, view, mode, sid, tMS,
						m.PeriodEnd[cell], m.PubMS[cell], wantEnd, wantPub)
				}
				for f, name := range names {
					if got, exp := m.At(f, ti, si), finItem(want.cur, name); !finSameValue(got, exp) {
						t.Fatalf("seed %d %s/%s mode %d sid %d t=%d %s: %v want %v", seed, statement, view, mode, sid, tMS, name, got, exp)
					}
				}
			}
		}
	}
	randTimes := func(n int, from, span int64, rows []*FinRow) []int64 {
		times := make([]int64, 0, n+6)
		for i := 0; i < n; i++ {
			times = append(times, from+rng.Int63n(span))
		}
		for i := 0; i < 3 && len(rows) > 0; i++ { // exact publication instants and the millisecond before
			pub := rows[rng.Intn(len(rows))].PubMS
			times = append(times, pub, pub-1)
		}
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		return times
	}
	for _, view := range []string{FinPeriodReport, FinPeriodQuarter, FinPeriodAnnual, FinPeriodTTM} {
		times := randTimes(6, finTestMS(2012, 1, 1), int64(9*365)*finTestDay, all)
		check(FinIncome, view, FinAsOfSQL, times, 0, bySid, fields)
		check(FinIncome, view, FinAsOfScan, times, 0, bySid, fields)
		check(FinIncome, view, FinAsOfSQL, times[:3], 200*finTestDay, bySid, fields)
		check(FinIncome, view, FinAsOfScan, randTimes(60, finTestMS(2012, 1, 1), int64(9*365)*finTestDay, all), 200*finTestDay, bySid, fields)
	}
	valFields := []string{banexg.FinPETTM, banexg.FinMarketCap}
	valTimes := randTimes(8, valStart, 125*finTestDay, daily)
	for _, maxAge := range []int64{0, 3 * finTestDay} {
		check(FinValuation, "", FinAsOfSQL, valTimes, maxAge, dayBy, valFields)
		check(FinValuation, "", FinAsOfScan, valTimes, maxAge, dayBy, valFields)
	}
	// derived views by scan equal the cursor over the same rows
	m, err := q.FinAsOf(ctx, FinAsOfQuery{Statement: FinIncome, Sids: sids, Fields: []string{"revenue@prev", "revenue@yoy", "net_income@yoy_growth"},
		Times: randTimes(40, finTestMS(2013, 1, 1), int64(8*365)*finTestDay, all)})
	if err != nil {
		t.Fatal(err)
	}
	for ti, tMS := range m.Times {
		for si, sid := range sids {
			want := finBruteAsOf(bySid[sid], FinPeriodReport, tMS)
			exp := []float64{finItem(want.prev, banexg.FinRevenue), finItem(want.yoy, banexg.FinRevenue),
				finGrowth(finItem(want.cur, banexg.FinNetIncome), finItem(want.yoy, banexg.FinNetIncome))}
			for f := range exp {
				if got := m.At(f, ti, si); !finSameValue(got, exp[f]) {
					t.Fatalf("seed %d sid %d t=%d %s: %v want %v", seed, sid, tMS, m.Fields[f], got, exp[f])
				}
			}
		}
	}
}

// ---- benchmarks on real servers ----
//
//	BANBOT_TEST_INTEGRATION=1 BANBOT_TEST_QDB_URL=... BANBOT_TEST_PG_URL=... \
//	go test -run xxx -bench RealDBFin -benchtime 5x ./orm/
//
// The data set (finBenchSids instruments x 10 years of quarterly income reports with restatements and TTM rows)
// is written once under a fixed sid range and reused by later runs.

const (
	finBenchSids    = 3000
	finBenchSidBase = int32(1_100_000_000)
	finBenchYears   = 10
)

func finBenchOpen(b *testing.B, env, dbType string) (*Queries, []int32) {
	b.Helper()
	if os.Getenv("BANBOT_TEST_INTEGRATION") != "1" || os.Getenv(env) == "" {
		b.Skipf("set BANBOT_TEST_INTEGRATION=1 and %s to run this benchmark against a real %s", env, dbType)
	}
	ctx := context.Background()
	storage := finBenchStorage(b, env, dbType)
	base, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		b.Fatal(connErr)
	}
	b.Cleanup(conn.Release)
	q := base.WithSeriesCatalog(NewCatalog()).WithKlineRuntimeOptions(NewKlineRuntimeOptions(nil, nil, finTestMS(2024, 1, 1), storage))
	sids := make([]int32, finBenchSids)
	for i := range sids {
		sids[i] = finBenchSidBase + int32(i)
	}
	var have int64
	countSQL := fmt.Sprintf("SELECT count(*) FROM fin_income WHERE sid >= %d AND sid < %d", finBenchSidBase, finBenchSidBase+finBenchSids)
	if err := q.db.QueryRow(ctx, countSQL).Scan(&have); err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewSource(42))
	var rows []*FinRow
	for _, sid := range sids {
		rows = append(rows, finRandomRows(rng, sid, finBenchYears)...)
	}
	keys := make(map[string]bool, len(rows))
	uniq := rows[:0]
	for _, row := range rows {
		key := fmt.Sprintf("%d/%d/%d/%s", row.Sid, row.PubMS, row.PeriodEnd, row.Period)
		if !keys[key] {
			keys[key] = true
			uniq = append(uniq, row)
		}
	}
	if have < int64(len(uniq)) {
		start := time.Now()
		for off := 0; off < len(uniq); off += 20000 {
			if err := q.insertFinRows(ctx, FinIncome, uniq[off:min(off+20000, len(uniq))]); err != nil {
				b.Fatal(err)
			}
		}
		deadline := time.Now().Add(2 * time.Minute)
		for have < int64(len(uniq)) {
			if time.Now().After(deadline) {
				b.Fatalf("only %d of %d benchmark rows visible", have, len(uniq))
			}
			time.Sleep(200 * time.Millisecond)
			if err := q.db.QueryRow(ctx, countSQL).Scan(&have); err != nil {
				b.Fatal(err)
			}
		}
		b.Logf("seeded %d rows in %s", len(uniq), time.Since(start).Round(time.Millisecond))
	}
	b.Logf("%s: %d fin_income rows for %d sids", dbType, have, finBenchSids)
	return q, sids
}

func finBenchStorage(b *testing.B, env, dbType string) *Storage {
	b.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dir := os.TempDir() + "/banbot-realdb"
	_ = os.MkdirAll(dir, 0o755)
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	cfg := &config.DatabaseConfig{Url: os.Getenv(env), DbType: dbType, AutoCreate: true, MaxPoolSize: 30}
	storage, err := OpenStorage(ctx, cfg, dir)
	if err != nil {
		b.Fatalf("open %s: %v", dbType, err)
	}
	b.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, cfg); err != nil {
		b.Fatal(err)
	}
	return storage
}

func benchFinAsOf(b *testing.B, env, dbType string, mode FinAsOfMode, view string, nTimes int, fields ...string) {
	q, sids := finBenchOpen(b, env, dbType)
	ctx := context.Background()
	times := make([]int64, nTimes)
	start, span := finTestMS(2013, 1, 1), int64(9*365)*finTestDay
	for i := range times {
		times[i] = start + span*int64(i+1)/int64(nTimes+1)
	}
	if nTimes == 1 {
		times[0] = finTestMS(2020, 6, 30)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var cells int
	for i := 0; i < b.N; i++ {
		m, err := q.FinAsOf(ctx, FinAsOfQuery{Statement: FinIncome, Period: view, Sids: sids, Fields: fields, Times: times, Mode: mode})
		if err != nil {
			b.Fatal(err)
		}
		cells = 0
		for _, pub := range m.PubMS {
			if pub != 0 {
				cells++
			}
		}
	}
	b.StopTimer()
	if cells < len(times)*len(sids)*8/10 {
		b.Fatalf("only %d of %d cells have a report", cells, len(times)*len(sids))
	}
	b.ReportMetric(float64(len(times)*len(sids)), "cells/op")
}

func BenchmarkRealDBFinAsOfQuestSQL1(b *testing.B) {
	benchFinAsOf(b, realDBQuestEnv, "questdb", FinAsOfSQL, FinPeriodReport, 1, banexg.FinRevenue, banexg.FinNetIncome)
}

func BenchmarkRealDBFinAsOfQuestScan1(b *testing.B) {
	benchFinAsOf(b, realDBQuestEnv, "questdb", FinAsOfScan, FinPeriodReport, 1, banexg.FinRevenue, banexg.FinNetIncome)
}

func BenchmarkRealDBFinAsOfQuestScanMonthly(b *testing.B) {
	benchFinAsOf(b, realDBQuestEnv, "questdb", FinAsOfScan, FinPeriodReport, 108, banexg.FinRevenue, "net_income@yoy_growth")
}

func BenchmarkRealDBFinAsOfQuestScanDaily(b *testing.B) {
	benchFinAsOf(b, realDBQuestEnv, "questdb", FinAsOfScan, FinPeriodTTM, 2268, banexg.FinRevenue, banexg.FinNetIncome)
}

func BenchmarkRealDBFinAsOfTimescaleSQL1(b *testing.B) {
	benchFinAsOf(b, realDBPgEnv, "timescale", FinAsOfSQL, FinPeriodReport, 1, banexg.FinRevenue, banexg.FinNetIncome)
}

func BenchmarkRealDBFinAsOfTimescaleScan1(b *testing.B) {
	benchFinAsOf(b, realDBPgEnv, "timescale", FinAsOfScan, FinPeriodReport, 1, banexg.FinRevenue, banexg.FinNetIncome)
}

func BenchmarkRealDBFinAsOfTimescaleScanMonthly(b *testing.B) {
	benchFinAsOf(b, realDBPgEnv, "timescale", FinAsOfScan, FinPeriodReport, 108, banexg.FinRevenue, "net_income@yoy_growth")
}

func BenchmarkRealDBFinAsOfTimescaleScanDaily(b *testing.B) {
	benchFinAsOf(b, realDBPgEnv, "timescale", FinAsOfScan, FinPeriodTTM, 2268, banexg.FinRevenue, banexg.FinNetIncome)
}
