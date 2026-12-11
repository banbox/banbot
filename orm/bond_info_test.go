package orm

import (
	"context"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type bondVenue struct {
	banexg.BanExchange
	info *banexg.BondInfo
}

func (v *bondVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "bondvenue"} }
func (v *bondVenue) FetchBondInfo(symbol string, _ map[string]interface{}) (*banexg.BondInfo, *errs.Error) {
	if v.info == nil || v.info.Symbol != symbol {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "unknown bond %s", symbol)
	}
	return v.info, nil
}

func testBondInfo() *banexg.BondInfo {
	return &banexg.BondInfo{Symbol: "UST4", Type: "Note", ISIN: "US0000000000", Currency: "USD", Coupon: 0.04, CouponFreq: 2, FaceValue: 1000,
		IssueTime: 1689379200000, Maturity: 1768435200000, DayCount: "ACT/ACT", QtyUnit: banexg.BondQtyFace, QuoteMode: banexg.BondQuoteClean}
}

// The terms of a bond are an ordinary series: they are written through the series store, read back as
// DataSeries.Values, and keep the unknown conventions unknown.
func TestBondInfoSeriesRoundTrip(t *testing.T) {
	ins := &Instrument{ID: 31, Scope: "otc", Symbol: "UST4", Asset: banexg.AssetBond, Kind: KindSpot}
	repo := &stubStoreRepo{}
	store := NewSeriesStore(repo)
	facts, err := SyncBondInfo(context.Background(), store, &bondVenue{info: testBondInfo()}, "UST4", ins)
	if err != nil || repo.insertCalls != 1 {
		t.Fatalf("sync: %v inserts=%d", err, repo.insertCalls)
	}
	if clean, known := facts.Clean(); !clean || !known || facts.QtyUnit != "face" || facts.Freq != 2 {
		t.Fatalf("facts %+v", facts)
	}
	rec := repo.inserted[0]
	if rec.TimeMS != 1689379200000 || rec.EndMS != rec.TimeMS+refSeriesDayMS || rec.Sid != 31 {
		t.Fatalf("the row starts at the issue day: %+v", rec)
	}
	repo.queryRows = []*DataRecord{rec}
	got, ok, err := LoadBondFacts(context.Background(), store, ins)
	if err != nil || !ok || got != facts {
		t.Fatalf("load: %+v %v %v, want %+v", got, ok, err, facts)
	}

	// undocumented conventions stay empty and are reported unknown
	bare := testBondInfo()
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
	bad := testBondInfo()
	bad.Coupon = -1
	if _, err := BondFactsOfInfo(bad); err == nil {
		t.Fatal("invalid coupon accepted")
	}
	if _, err := FetchBondInfoRecord(&refBareVenue{}, "UST4", ins); err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("a venue without bond info: %v", err)
	}
}

// The curve published by atMS is the newest one that ended by then, interpolated between its tenors.
func TestLoadYieldCurveAsOf(t *testing.T) {
	d := refSeriesDayMS
	ins := &Instrument{ID: 40, Scope: ScopeCustom, Symbol: "YC:v:par"}
	rec := func(day int64, y1, y10 float64) *DataSeries {
		r := YieldCurveRecords(ins.ID, []*banexg.YieldCurve{{Time: day * d, Yields: map[string]float64{"1Y": y1, "10Y": y10}}}, 0, 1<<60)[0]
		return &DataSeries{Sid: r.Sid, TimeMS: r.TimeMS, EndMS: r.EndMS, Values: r.Values}
	}
	repo := &stubStoreRepo{queryRows: []*DataRecord{
		{Sid: 40, TimeMS: 100 * d, EndMS: 101 * d, Closed: true, Values: rec(100, 0.03, 0.04).Values},
		{Sid: 40, TimeMS: 101 * d, EndMS: 102 * d, Closed: true, Values: rec(101, 0.031, 0.041).Values}}}
	store := NewSeriesStore(repo)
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
