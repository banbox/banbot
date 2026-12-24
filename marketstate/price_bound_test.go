package marketstate

import (
	"testing"

	"github.com/banbox/banbot/orm"
)

// A live runtime decides on prices at most DecisionPriceMaxAgeMS old; anything older is unknown to a decision,
// while a display can still read it together with its time.
func TestDecisionBoundHidesOldPrices(t *testing.T) {
	btc := &orm.Instrument{ID: 7, Scope: "fake", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	p := NewPriceState()
	p.SetParityCurrencies("USDT")
	now := int64(1_000_000_000)
	p.SetDecisionBound(DecisionPriceMaxAgeMS, func() int64 { return now })
	p.SetBarPriceAt(now, btc, 100)
	now += DecisionPriceMaxAgeMS
	if p.GetLastBarPriceAt(btc.ID) != 100 || p.GetCcyLastBarPrice("BTC") != 100 {
		t.Fatal("a price at the bound is still current")
	}
	now++
	for name, got := range map[string]float64{
		"bar":     p.GetLastBarPriceAt(btc.ID),
		"ccy bar": p.GetCcyLastBarPrice("BTC"),
		"safe":    p.GetPriceSafeExpAt(now, btc.ID, "", Day10MSecs),
		"ccy":     p.GetCcyPriceAt(now, "BTC", "", Day10MSecs),
	} {
		if got > 0 {
			t.Fatalf("%s: a decision read a %d ms old price %v", name, DecisionPriceMaxAgeMS+1, got)
		}
	}
	if price, at := p.LastKnownAt(btc.ID); price != 100 || at != now-DecisionPriceMaxAgeMS-1 {
		t.Fatalf("display read = %v at %d", price, at)
	}
	// a newer quote wins over the older bar
	p.SetPriceAt(now-10, btc, 111, 109)
	if price, at := p.LastKnownAt(btc.ID); price != 110 || at != now-10 {
		t.Fatalf("display read after a quote = %v at %d", price, at)
	}
	// without a bound (back-test) nothing changes
	q := NewPriceState()
	q.SetBarPriceAt(1, btc, 100)
	if q.GetLastBarPriceAt(btc.ID) != 100 || q.GetPriceSafeExpAt(Day10MSecs, btc.ID, "", Day10MSecs) != 100 {
		t.Fatal("unbounded reads changed")
	}
}

func TestStampMSPrefersVenueTime(t *testing.T) {
	for _, c := range []struct{ now, venue, want int64 }{{1000, 0, 1000}, {1000, 400, 400}, {1000, 1500, 1000}} {
		if got := StampMS(c.now, c.venue); got != c.want {
			t.Fatalf("StampMS(%d, %d) = %d, want %d", c.now, c.venue, got, c.want)
		}
	}
}
