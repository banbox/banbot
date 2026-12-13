package data

import (
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
)

// testPairs caches the spot instruments of symbols in the venue "test", with ids 1..n in the order given.
func testPairs(symbols ...string) (*ormCatalog.Catalog, []*orm.Instrument) {
	catalog := ormCatalog.NewCatalogForVenue("test")
	items := make([]*orm.Instrument, 0, len(symbols))
	for i, symbol := range symbols {
		ins := &orm.Instrument{ID: int32(i + 1), Scope: "test", Kind: orm.KindSpot, Symbol: symbol, Base: symbol[:3], Quote: "USDT"}
		catalog.Cache(ins)
		items = append(items, ins)
	}
	return catalog, items
}
