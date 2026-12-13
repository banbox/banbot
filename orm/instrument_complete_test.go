package orm

import (
	"testing"
)

func TestInstrumentFactless(t *testing.T) {
	row := LegacyRow(7, "BTC/USDT:USDT", KindPerp, 100, 0)
	row.AggRules, row.RuleOverrides = `{"a":1}`, `{"lot":2}`
	if !row.Factless() {
		t.Fatal("a carried-over row is factless")
	}
	withCcy := row.Clone()
	withCcy.Base, withCcy.Quote, withCcy.Settle = "BTC", "USDT", "USDT"
	if !withCcy.Factless() {
		t.Fatal("currencies derived from the symbol are not venue facts")
	}
	venue := NewFakeVenue("binance", CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
	if WantInstrument(t, venue, "BTC/USDT:USDT").Factless() {
		t.Fatal("an instrument built from a venue market has facts")
	}
	for _, mutate := range []func(*Instrument){
		func(i *Instrument) { i.Tick = 0.1 }, func(i *Instrument) { i.CalendarID = "24x7" },
		func(i *Instrument) { i.Fees.RatesKnown = true }, func(i *Instrument) { i.Rules.QtyStep = 1 },
	} {
		cp := row.Clone()
		mutate(cp)
		if cp.Factless() {
			t.Fatalf("%+v has a fact", cp)
		}
	}
}
