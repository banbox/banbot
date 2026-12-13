package catalogtest

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

func ChainCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	day := int64(86400000)
	opt := func(id int32, sym string, strike float64, right string, expiry, list int64) *orm.Instrument {
		return &orm.Instrument{ID: id, Scope: "XNAS", Symbol: sym, Asset: banexg.AssetStock, Kind: orm.KindOption, Strike: strike, OptType: right,
			Expiry: expiry, ListMs: list, Rules: orm.InsRules{Underlying: "AAPL"}}
	}
	c := catalog.NewCatalog()
	if err := c.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "XNAS", Symbol: "AAPL", Asset: banexg.AssetStock, Kind: orm.KindSpot},
		{ID: 2, Scope: "XNAS", Symbol: "MSFT", Asset: banexg.AssetStock, Kind: orm.KindSpot},
		opt(10, "AAPL-C90-M1", 90, "call", 30*day, 0),
		opt(11, "AAPL-P90-M1", 90, "put", 30*day, 0),
		opt(12, "AAPL-C100-M1", 100, "call", 30*day, 0),
		opt(13, "AAPL-C110-M2", 110, "call", 60*day, 0),
		opt(14, "AAPL-C100-M2", 100, "call", 60*day, 20*day), // listed on day 20
		opt(15, "AAPL-C100-OLD", 100, "call", 5*day, 0),      // expired before day 10
		{ID: 16, Scope: "XNAS", Symbol: "MSFT-C", Asset: banexg.AssetStock, Kind: orm.KindOption, Strike: 100, OptType: "call", Expiry: 30 * day, Rules: orm.InsRules{Underlying: "MSFT"}},
	}); err != nil {
		t.Fatal(err)
	}
	return c
}
