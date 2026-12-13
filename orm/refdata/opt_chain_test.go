package refdata

import (
	"context"
	"math"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Venue greeks are stored as an ordinary 1m series keyed by the option; values travel as DataSeries.Values.
func TestOptGreeksSeriesRows(t *testing.T) {
	c := catalogtest.ChainCatalog(t)
	opt := c.BySID(10)
	venue := &ormtest.GreekVenue{List: []*banexg.OptionGreeks{
		{Symbol: opt.Symbol, TimeStamp: 600123, Delta: 0.52, Gamma: 0.01, Vega: 12.1, Theta: -4.3, Rho: 8.9, MarkIV: 0.31, MarkPrice: 4.76, Underlying: 100, BidIV: math.NaN()},
		{Symbol: "unknown", TimeStamp: 600000},
	}}
	repo := &ormtest.StubStoreRepo{}
	n, err := SyncOptGreeks(context.Background(), series.NewSeriesStore(repo), venue, []*orm.Instrument{opt, nil})
	if err != nil || n != 1 || repo.InsertCalls != 1 {
		t.Fatalf("sync: %d %v", n, err)
	}
	rec := repo.Inserted[0]
	if rec.Sid != 10 || rec.TimeMS != 600000 || rec.EndMS != 660000 || rec.Values[FieldGreekDelta] != 0.52 || rec.Values[FieldGreekMarkIV] != 0.31 {
		t.Fatalf("row %+v", rec)
	}
	if v, ok := rec.Values[FieldGreekBidIV]; !ok || v != nil {
		t.Fatalf("a NaN greek is a NULL: %v %v", v, ok)
	}
	if _, err := FetchOptGreeksRecords(&ormtest.RefBareVenue{}, []*orm.Instrument{opt}); err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("a venue without greeks: %v", err)
	}
}
