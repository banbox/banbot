package orm_test

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

func TestInstrumentFactless(t *testing.T) {
	row := ormtest.LegacyRow(7, "BTC/USDT:USDT", orm.KindPerp, 100, 0)
	row.AggRules, row.RuleOverrides = `{"a":1}`, `{"lot":2}`
	if !row.Factless() {
		t.Fatal("a carried-over row is factless")
	}
	withCcy := row.Clone()
	withCcy.Base, withCcy.Quote, withCcy.Settle = "BTC", "USDT", "USDT"
	if !withCcy.Factless() {
		t.Fatal("currencies derived from the symbol are not venue facts")
	}
	venue := ormtest.NewFakeVenue("binance", ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
	if ormtest.WantInstrument(t, venue, "BTC/USDT:USDT").Factless() {
		t.Fatal("an instrument built from a venue market has facts")
	}
	for _, mutate := range []func(*orm.Instrument){
		func(i *orm.Instrument) { i.Tick = 0.1 }, func(i *orm.Instrument) { i.CalendarID = "24x7" },
		func(i *orm.Instrument) { i.Fees.RatesKnown = true }, func(i *orm.Instrument) { i.Rules.QtyStep = 1 },
	} {
		cp := row.Clone()
		mutate(cp)
		if cp.Factless() {
			t.Fatalf("%+v has a fact", cp)
		}
	}
}
