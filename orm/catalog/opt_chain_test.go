package catalog_test

import (
	"testing"

	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
)

func chainSyms(t *testing.T, rows []catalog.OptionContract) []string {
	var out []string
	for _, r := range rows {
		out = append(out, r.Instrument.Symbol)
	}
	return out
}

// The chain is point-in-time: contracts listed later or already expired are not part of it, and it is filtered
// by expiry range, strike window and moneyness against the underlying price the caller supplies.
func TestOptionChainIsPointInTime(t *testing.T) {
	c := catalogtest.ChainCatalog(t)
	day := int64(86400000)
	if u := c.UnderlyingOf(c.BySID(10)); u == nil || u.ID != 1 {
		t.Fatalf("underlying resolved from the raw id: %+v", u)
	}
	rows, err := c.OptionChain(catalog.OptionChainQuery{UnderlyingSid: 1, AtMS: 10 * day})
	want := []string{"AAPL-C90-M1", "AAPL-P90-M1", "AAPL-C100-M1", "AAPL-C110-M2"}
	if err != nil || !ormtest.Eq(chainSyms(t, rows), want) {
		t.Fatalf("day 10 chain %v %v, want %v", chainSyms(t, rows), err, want)
	}
	rows, _ = c.OptionChain(catalog.OptionChainQuery{UnderlyingSid: 1, AtMS: 25 * day})
	want = []string{"AAPL-C90-M1", "AAPL-P90-M1", "AAPL-C100-M1", "AAPL-C100-M2", "AAPL-C110-M2"}
	if !ormtest.Eq(chainSyms(t, rows), want) {
		t.Fatalf("day 25 chain (a contract listed on day 20 appears, the expired one stays out): %v", chainSyms(t, rows))
	}
	rows, _ = c.OptionChain(catalog.OptionChainQuery{UnderlyingSid: 1, AtMS: 31 * day})
	if want = []string{"AAPL-C100-M2", "AAPL-C110-M2"}; !ormtest.Eq(chainSyms(t, rows), want) {
		t.Fatalf("after the first expiry: %v", chainSyms(t, rows))
	}
	rows, _ = c.OptionChain(catalog.OptionChainQuery{UnderlyingSid: 1, AtMS: 25 * day, ExpiryFromMS: 31 * day, ExpiryToMS: 70 * day})
	if want = []string{"AAPL-C100-M2", "AAPL-C110-M2"}; !ormtest.Eq(chainSyms(t, rows), want) {
		t.Fatalf("expiry window: %v", chainSyms(t, rows))
	}
	rows, err = c.OptionChain(catalog.OptionChainQuery{UnderlyingSid: 1, AtMS: 25 * day, UnderlyingPrice: 100, MoneynessLow: 0.95, MoneynessHigh: 1.05, Right: "call"})
	if want = []string{"AAPL-C100-M1", "AAPL-C100-M2"}; err != nil || !ormtest.Eq(chainSyms(t, rows), want) || rows[0].Moneyness != 1 {
		t.Fatalf("moneyness window: %v %v", chainSyms(t, rows), err)
	}
	rows, _ = c.OptionChain(catalog.OptionChainQuery{UnderlyingSid: 1, AtMS: 25 * day, StrikeLow: 95, StrikeHigh: 105})
	if want = []string{"AAPL-C100-M1", "AAPL-C100-M2"}; !ormtest.Eq(chainSyms(t, rows), want) {
		t.Fatalf("strike window: %v", chainSyms(t, rows))
	}
	if _, err := c.OptionChain(catalog.OptionChainQuery{UnderlyingSid: 1, MoneynessLow: 0.9}); err == nil {
		t.Fatal("a moneyness window without the underlying price must be refused")
	}
	if rows, _ = c.OptionChain(catalog.OptionChainQuery{UnderlyingSid: 2, AtMS: day}); len(rows) != 1 || rows[0].Instrument.ID != 16 {
		t.Fatalf("another underlying: %v", chainSyms(t, rows))
	}
	links := c.UnderlyingLinks()
	if len(links) != 7 || links[0].UnderlyingSid != 1 || links[6].UnderlyingSid != 2 {
		t.Fatalf("links %d", len(links))
	}
}
