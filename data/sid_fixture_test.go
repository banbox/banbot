package data

import "github.com/banbox/banbot/orm"

// testBTC is the spot instrument "BTC/USDT" of the venue "test" under sid 1.
func testBTC() *orm.Instrument {
	return &orm.Instrument{ID: 1, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
}

// testSymbols is a catalog of the venue "test" holding ins (BTC/USDT when none is given).
func testSymbols(ins ...*orm.Instrument) *orm.Catalog {
	catalog := orm.NewCatalogForVenue("test")
	if len(ins) == 0 {
		ins = []*orm.Instrument{testBTC()}
	}
	for _, it := range ins {
		catalog.Cache(it)
	}
	return catalog
}

// testPairs caches the spot instruments of symbols in the venue "test", with ids 1..n in the order given.
func testPairs(symbols ...string) (*orm.Catalog, []*orm.Instrument) {
	catalog := orm.NewCatalogForVenue("test")
	items := make([]*orm.Instrument, 0, len(symbols))
	for i, symbol := range symbols {
		ins := &orm.Instrument{ID: int32(i + 1), Scope: "test", Kind: orm.KindSpot, Symbol: symbol, Base: symbol[:3], Quote: "USDT"}
		catalog.Cache(ins)
		items = append(items, ins)
	}
	return catalog, items
}
