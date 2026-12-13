package replay

import (
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
)

// testBTC is the spot instrument "BTC/USDT" of the venue "test" under sid 1.
func testBTC() *orm.Instrument {
	return &orm.Instrument{ID: 1, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
}

// testSymbols is a catalog of the venue "test" holding ins (BTC/USDT when none is given).
func testSymbols(ins ...*orm.Instrument) *ormCatalog.Catalog {
	catalog := ormCatalog.NewCatalogForVenue("test")
	if len(ins) == 0 {
		ins = []*orm.Instrument{testBTC()}
	}
	for _, it := range ins {
		catalog.Cache(it)
	}
	return catalog
}
