package refdata

import (
	"context"
	"fmt"
	"math"
	"strings"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Bond reference data is an ordinary series, `bond_info`, with one row per bond instrument: the static terms
// (face value, coupon, payment frequency, issue and maturity time, day count, quantity unit and quote mode) as
// columns, so it persists on QuestDB and TimescaleDB through the generic series store and reads back as
// DataSeries.Values like any other series. The row starts at the issue day (the terms are known from then on)
// and ends one day later; a re-sync upserts it.
const (
	SeriesSourceBondInfo = "bond_info"

	FieldBondFace      = "face"
	FieldBondCoupon    = "coupon"
	FieldBondFreq      = "freq"
	FieldBondIssueMS   = "issue_ms"
	FieldBondMatureMS  = "maturity_ms"
	FieldBondDayCount  = "day_count"
	FieldBondQtyUnit   = "qty_unit"
	FieldBondQuoteMode = "quote_mode"
	FieldBondType      = "bond_type"
	FieldBondCurrency  = "currency"
	FieldBondISIN      = "isin"
)

// NewBondInfoSeriesInfo is the series of bond terms.
func NewBondInfoSeriesInfo() *orm.SeriesInfo {
	return orm.NewSeriesInfo(SeriesSourceBondInfo, refSeriesTimeFrame, []orm.SeriesField{
		{Name: FieldBondFace, Type: "float"}, {Name: FieldBondCoupon, Type: "float"}, {Name: FieldBondFreq, Type: "int"},
		{Name: FieldBondIssueMS, Type: "int"}, {Name: FieldBondMatureMS, Type: "int"},
		{Name: FieldBondDayCount, Type: "string"}, {Name: FieldBondQtyUnit, Type: "string"}, {Name: FieldBondQuoteMode, Type: "string"},
		{Name: FieldBondType, Type: "string"}, {Name: FieldBondCurrency, Type: "string"}, {Name: FieldBondISIN, Type: "string"},
	})
}

// BondFacts is the stored terms of a bond. Zero values mean unknown: QtyUnit and QuoteMode "" are conventions
// the source does not document and must not be assumed.
type BondFacts struct {
	Face       float64
	Coupon     float64 // annual rate, 0.045 = 4.5%
	Freq       int     // payments per year, 0 = zero-coupon
	IssueMS    int64
	MaturityMS int64
	DayCount   string
	QtyUnit    string // banexg.BondQtyFace / BondQtyBonds
	QuoteMode  string // banexg.BondQuoteClean / BondQuoteDirty
	Type       string
	Currency   string
	ISIN       string
}

// Clean reports whether the quote excludes accrued interest (known only when QuoteMode is documented).
func (b BondFacts) Clean() (clean, known bool) {
	switch b.QuoteMode {
	case banexg.BondQuoteClean:
		return true, true
	case banexg.BondQuoteDirty:
		return false, true
	}
	return false, false
}

// BondFactsOfInfo converts the terms a venue publishes.
func BondFactsOfInfo(info *banexg.BondInfo) (BondFacts, error) {
	if info == nil {
		return BondFacts{}, fmt.Errorf("bond info is nil")
	}
	for _, v := range []float64{info.Coupon, info.FaceValue} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return BondFacts{}, fmt.Errorf("bond %s has an invalid coupon or face value", info.Symbol)
		}
	}
	return BondFacts{Face: info.FaceValue, Coupon: info.Coupon, Freq: info.CouponFreq, IssueMS: info.IssueTime, MaturityMS: info.Maturity,
		DayCount: info.DayCount, QtyUnit: info.QtyUnit, QuoteMode: info.QuoteMode, Type: info.Type, Currency: info.Currency, ISIN: info.ISIN}, nil
}

// BondInfoRecord is the series row of the terms of bond sid.
func BondInfoRecord(sid int32, facts BondFacts) *orm.DataRecord {
	start := facts.IssueMS - facts.IssueMS%refSeriesDayMS
	if start <= 0 {
		start = refSeriesDayMS
	}
	return &orm.DataRecord{Sid: sid, TimeMS: start, EndMS: start + refSeriesDayMS, Closed: true, Values: map[string]any{
		FieldBondFace: facts.Face, FieldBondCoupon: facts.Coupon, FieldBondFreq: int64(facts.Freq),
		FieldBondIssueMS: facts.IssueMS, FieldBondMatureMS: facts.MaturityMS, FieldBondDayCount: facts.DayCount,
		FieldBondQtyUnit: facts.QtyUnit, FieldBondQuoteMode: facts.QuoteMode, FieldBondType: facts.Type,
		FieldBondCurrency: facts.Currency, FieldBondISIN: facts.ISIN}}
}

// BondFactsOf reads the terms back from a stored row.
func BondFactsOf(row *orm.DataSeries) (BondFacts, error) {
	if row == nil {
		return BondFacts{}, fmt.Errorf("bond info row is nil")
	}
	var out BondFacts
	out.Face, _ = row.FloatValueDefault(FieldBondFace)
	out.Coupon, _ = row.FloatValueDefault(FieldBondCoupon)
	freq, _ := row.FloatValueDefault(FieldBondFreq)
	out.Freq = int(freq)
	// millisecond times are stored as integers; read them without a float round trip when possible
	out.IssueMS, out.MaturityMS = intValue(row.Values[FieldBondIssueMS]), intValue(row.Values[FieldBondMatureMS])
	for field, dst := range map[string]*string{FieldBondDayCount: &out.DayCount, FieldBondQtyUnit: &out.QtyUnit,
		FieldBondQuoteMode: &out.QuoteMode, FieldBondType: &out.Type, FieldBondCurrency: &out.Currency, FieldBondISIN: &out.ISIN} {
		if v, ok := row.Values[field].(string); ok {
			*dst = strings.TrimSpace(v)
		}
	}
	return out, nil
}

func intValue(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case float64:
		return int64(x)
	}
	return 0
}

// FetchBondInfoRecord downloads the terms of the venue's bond symbol (banexg.BondInfoFetcher) as the row of ins.
func FetchBondInfoRecord(exchange banexg.BanExchange, symbol string, ins *orm.Instrument) (*orm.DataRecord, *errs.Error) {
	if ins == nil || ins.ID <= 0 || symbol == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "bond info: a registered bond instrument and a venue symbol are required")
	}
	fetcher, err := exgvenue.Require[banexg.BondInfoFetcher](exchange)
	if err != nil {
		return nil, err
	}
	info, err := fetcher.FetchBondInfo(symbol, nil)
	if err != nil {
		return nil, err
	}
	facts, cerr := BondFactsOfInfo(info)
	if cerr != nil {
		return nil, errs.New(core.ErrBadConfig, cerr)
	}
	return BondInfoRecord(ins.ID, facts), nil
}

// SyncBondInfo stores the terms of bond ins from the venue and returns the facts written.
func SyncBondInfo(ctx context.Context, store *series.SeriesStore, exchange banexg.BanExchange, symbol string, ins *orm.Instrument) (BondFacts, *errs.Error) {
	if store == nil {
		return BondFacts{}, errs.NewMsg(core.ErrBadConfig, "sync bond info: a series store is required")
	}
	rec, err := FetchBondInfoRecord(exchange, symbol, ins)
	if err != nil {
		return BondFacts{}, err
	}
	info := NewBondInfoSeriesInfo()
	if err := store.Ensure(ctx, info); err != nil {
		return BondFacts{}, err
	}
	if err := store.WriteBatch(ctx, info, ins, []*orm.DataRecord{rec}); err != nil {
		return BondFacts{}, err
	}
	facts, _ := BondFactsOf(&orm.DataSeries{Values: rec.Values})
	return facts, nil
}

// LoadBondFacts reads the stored terms of bond ins, ok false when none were synced.
func LoadBondFacts(ctx context.Context, store *series.SeriesStore, ins *orm.Instrument) (facts BondFacts, ok bool, err *errs.Error) {
	if store == nil || ins == nil || ins.ID <= 0 {
		return BondFacts{}, false, errs.NewMsg(core.ErrBadConfig, "load bond info: a series store and a registered bond are required")
	}
	rows, err := store.Read(ctx, NewBondInfoSeriesInfo(), ins, 0, refSeriesReadEndMS, 0)
	if err != nil || len(rows) == 0 {
		return BondFacts{}, false, err
	}
	f, cerr := BondFactsOf(rows[len(rows)-1])
	if cerr != nil {
		return BondFacts{}, false, errs.New(core.ErrBadConfig, cerr)
	}
	return f, true, nil
}
