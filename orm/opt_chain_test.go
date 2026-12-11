package orm

import (
	"context"
	"math"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func chainCatalog(t *testing.T) *Catalog {
	t.Helper()
	day := int64(86400000)
	opt := func(id int32, sym string, strike float64, right string, expiry, list int64) *Instrument {
		return &Instrument{ID: id, Scope: "XNAS", Symbol: sym, Asset: banexg.AssetStock, Kind: KindOption, Strike: strike, OptType: right,
			Expiry: expiry, ListMs: list, Rules: InsRules{Underlying: "AAPL"}}
	}
	c := NewCatalog()
	if err := c.SetInstruments([]*Instrument{
		{ID: 1, Scope: "XNAS", Symbol: "AAPL", Asset: banexg.AssetStock, Kind: KindSpot},
		{ID: 2, Scope: "XNAS", Symbol: "MSFT", Asset: banexg.AssetStock, Kind: KindSpot},
		opt(10, "AAPL-C90-M1", 90, "call", 30*day, 0),
		opt(11, "AAPL-P90-M1", 90, "put", 30*day, 0),
		opt(12, "AAPL-C100-M1", 100, "call", 30*day, 0),
		opt(13, "AAPL-C110-M2", 110, "call", 60*day, 0),
		opt(14, "AAPL-C100-M2", 100, "call", 60*day, 20*day), // listed on day 20
		opt(15, "AAPL-C100-OLD", 100, "call", 5*day, 0),      // expired before day 10
		{ID: 16, Scope: "XNAS", Symbol: "MSFT-C", Asset: banexg.AssetStock, Kind: KindOption, Strike: 100, OptType: "call", Expiry: 30 * day, Rules: InsRules{Underlying: "MSFT"}},
	}); err != nil {
		t.Fatal(err)
	}
	return c
}

func chainSyms(t *testing.T, rows []OptionContract) []string {
	var out []string
	for _, r := range rows {
		out = append(out, r.Instrument.Symbol)
	}
	return out
}

func eq(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// The chain is point-in-time: contracts listed later or already expired are not part of it, and it is filtered
// by expiry range, strike window and moneyness against the underlying price the caller supplies.
func TestOptionChainIsPointInTime(t *testing.T) {
	c := chainCatalog(t)
	day := int64(86400000)
	if u := c.UnderlyingOf(c.BySID(10)); u == nil || u.ID != 1 {
		t.Fatalf("underlying resolved from the raw id: %+v", u)
	}
	rows, err := c.OptionChain(OptionChainQuery{UnderlyingSid: 1, AtMS: 10 * day})
	want := []string{"AAPL-C90-M1", "AAPL-P90-M1", "AAPL-C100-M1", "AAPL-C110-M2"}
	if err != nil || !eq(chainSyms(t, rows), want) {
		t.Fatalf("day 10 chain %v %v, want %v", chainSyms(t, rows), err, want)
	}
	rows, _ = c.OptionChain(OptionChainQuery{UnderlyingSid: 1, AtMS: 25 * day})
	want = []string{"AAPL-C90-M1", "AAPL-P90-M1", "AAPL-C100-M1", "AAPL-C100-M2", "AAPL-C110-M2"}
	if !eq(chainSyms(t, rows), want) {
		t.Fatalf("day 25 chain (a contract listed on day 20 appears, the expired one stays out): %v", chainSyms(t, rows))
	}
	rows, _ = c.OptionChain(OptionChainQuery{UnderlyingSid: 1, AtMS: 31 * day})
	if want = []string{"AAPL-C100-M2", "AAPL-C110-M2"}; !eq(chainSyms(t, rows), want) {
		t.Fatalf("after the first expiry: %v", chainSyms(t, rows))
	}
	rows, _ = c.OptionChain(OptionChainQuery{UnderlyingSid: 1, AtMS: 25 * day, ExpiryFromMS: 31 * day, ExpiryToMS: 70 * day})
	if want = []string{"AAPL-C100-M2", "AAPL-C110-M2"}; !eq(chainSyms(t, rows), want) {
		t.Fatalf("expiry window: %v", chainSyms(t, rows))
	}
	rows, err = c.OptionChain(OptionChainQuery{UnderlyingSid: 1, AtMS: 25 * day, UnderlyingPrice: 100, MoneynessLow: 0.95, MoneynessHigh: 1.05, Right: "call"})
	if want = []string{"AAPL-C100-M1", "AAPL-C100-M2"}; err != nil || !eq(chainSyms(t, rows), want) || rows[0].Moneyness != 1 {
		t.Fatalf("moneyness window: %v %v", chainSyms(t, rows), err)
	}
	rows, _ = c.OptionChain(OptionChainQuery{UnderlyingSid: 1, AtMS: 25 * day, StrikeLow: 95, StrikeHigh: 105})
	if want = []string{"AAPL-C100-M1", "AAPL-C100-M2"}; !eq(chainSyms(t, rows), want) {
		t.Fatalf("strike window: %v", chainSyms(t, rows))
	}
	if _, err := c.OptionChain(OptionChainQuery{UnderlyingSid: 1, MoneynessLow: 0.9}); err == nil {
		t.Fatal("a moneyness window without the underlying price must be refused")
	}
	if rows, _ = c.OptionChain(OptionChainQuery{UnderlyingSid: 2, AtMS: day}); len(rows) != 1 || rows[0].Instrument.ID != 16 {
		t.Fatalf("another underlying: %v", chainSyms(t, rows))
	}
	links := c.UnderlyingLinks()
	if len(links) != 7 || links[0].UnderlyingSid != 1 || links[6].UnderlyingSid != 2 {
		t.Fatalf("links %d", len(links))
	}
}

type greekVenue struct {
	banexg.BanExchange
	list []*banexg.OptionGreeks
}

func (v *greekVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "greekvenue"} }
func (v *greekVenue) FetchGreeks(symbols []string, _ map[string]interface{}) ([]*banexg.OptionGreeks, *errs.Error) {
	return v.list, nil
}

// Venue greeks are stored as an ordinary 1m series keyed by the option; values travel as DataSeries.Values.
func TestOptGreeksSeriesRows(t *testing.T) {
	c := chainCatalog(t)
	opt := c.BySID(10)
	venue := &greekVenue{list: []*banexg.OptionGreeks{
		{Symbol: opt.Symbol, TimeStamp: 600123, Delta: 0.52, Gamma: 0.01, Vega: 12.1, Theta: -4.3, Rho: 8.9, MarkIV: 0.31, MarkPrice: 4.76, Underlying: 100, BidIV: math.NaN()},
		{Symbol: "unknown", TimeStamp: 600000},
	}}
	repo := &stubStoreRepo{}
	n, err := SyncOptGreeks(context.Background(), NewSeriesStore(repo), venue, []*Instrument{opt, nil})
	if err != nil || n != 1 || repo.insertCalls != 1 {
		t.Fatalf("sync: %d %v", n, err)
	}
	rec := repo.inserted[0]
	if rec.Sid != 10 || rec.TimeMS != 600000 || rec.EndMS != 660000 || rec.Values[FieldGreekDelta] != 0.52 || rec.Values[FieldGreekMarkIV] != 0.31 {
		t.Fatalf("row %+v", rec)
	}
	if v, ok := rec.Values[FieldGreekBidIV]; !ok || v != nil {
		t.Fatalf("a NaN greek is a NULL: %v %v", v, ok)
	}
	if _, err := FetchOptGreeksRecords(&refBareVenue{}, []*Instrument{opt}); err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("a venue without greeks: %v", err)
	}
}
