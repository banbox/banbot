package refdata

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// The terms of a bond are an ordinary series: they are written through the series store, read back as
// DataSeries.Values, and keep the unknown conventions unknown.
func TestBondInfoSeriesRoundTrip(t *testing.T) {
	ins := &orm.Instrument{ID: 31, Scope: "otc", Symbol: "UST4", Asset: banexg.AssetBond, Kind: orm.KindSpot}
	repo := &ormtest.StubStoreRepo{}
	store := series.NewSeriesStore(repo)
	facts, err := SyncBondInfo(context.Background(), store, &ormtest.BondVenue{InfoX: ormtest.TestBondInfo()}, "UST4", ins)
	if err != nil || repo.InsertCalls != 1 {
		t.Fatalf("sync: %v inserts=%d", err, repo.InsertCalls)
	}
	if clean, known := facts.Clean(); !clean || !known || facts.QtyUnit != "face" || facts.Freq != 2 {
		t.Fatalf("facts %+v", facts)
	}
	rec := repo.Inserted[0]
	if rec.TimeMS != 1689379200000 || rec.EndMS != rec.TimeMS+refSeriesDayMS || rec.Sid != 31 {
		t.Fatalf("the row starts at the issue day: %+v", rec)
	}
	repo.QueryRows = []*orm.DataRecord{rec}
	got, ok, err := LoadBondFacts(context.Background(), store, ins)
	if err != nil || !ok || got != facts {
		t.Fatalf("load: %+v %v %v, want %+v", got, ok, err, facts)
	}

	// undocumented conventions stay empty and are reported unknown
	bare := ormtest.TestBondInfo()
	bare.QtyUnit, bare.QuoteMode, bare.IssueTime = "", "", 0
	f, cerr := BondFactsOfInfo(bare)
	if cerr != nil {
		t.Fatal(cerr)
	}
	if _, known := f.Clean(); known || f.QtyUnit != "" {
		t.Fatalf("unknown conventions were assumed: %+v", f)
	}
	if r := BondInfoRecord(1, f); r.TimeMS != refSeriesDayMS {
		t.Fatalf("a bond without an issue time starts on the first day: %d", r.TimeMS)
	}
	bad := ormtest.TestBondInfo()
	bad.Coupon = -1
	if _, err := BondFactsOfInfo(bad); err == nil {
		t.Fatal("invalid coupon accepted")
	}
	if _, err := FetchBondInfoRecord(&ormtest.RefBareVenue{}, "UST4", ins); err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("a venue without bond info: %v", err)
	}
}

// The curve published by atMS is the newest one that ended by then, interpolated between its tenors.
func TestLoadYieldCurveAsOf(t *testing.T) {
	d := refSeriesDayMS
	ins := &orm.Instrument{ID: 40, Scope: orm.ScopeCustom, Symbol: "YC:v:par"}
	rec := func(day int64, y1, y10 float64) *orm.DataSeries {
		r := YieldCurveRecords(ins.ID, []*banexg.YieldCurve{{Time: day * d, Yields: map[string]float64{"1Y": y1, "10Y": y10}}}, 0, 1<<60)[0]
		return &orm.DataSeries{Sid: r.Sid, TimeMS: r.TimeMS, EndMS: r.EndMS, Values: r.Values}
	}
	repo := &ormtest.StubStoreRepo{QueryRows: []*orm.DataRecord{
		{Sid: 40, TimeMS: 100 * d, EndMS: 101 * d, Closed: true, Values: rec(100, 0.03, 0.04).Values},
		{Sid: 40, TimeMS: 101 * d, EndMS: 102 * d, Closed: true, Values: rec(101, 0.031, 0.041).Values}}}
	store := series.NewSeriesStore(repo)
	// during day 101 the curve of day 101 is not published yet: day 100's is the newest
	curve, asOf, err := LoadYieldCurve(context.Background(), store, ins, 101*d+d/2)
	if err != nil || asOf != 100*d {
		t.Fatalf("as of %d err=%v", asOf, err)
	}
	if v, ok := curve.AtTenor("1Y"); !ok || v != 0.03 {
		t.Fatalf("1Y %v %v", v, ok)
	}
	if v, ok := curve.At(5.5); !ok || v < 0.0349 || v > 0.0351 { // halfway between 1Y and 10Y
		t.Fatalf("interpolated 5.5Y %v %v", v, ok)
	}
	if _, _, err := LoadYieldCurve(context.Background(), store, ins, 100*d); err == nil {
		t.Fatal("no curve is published by the start of the first day")
	}
}
