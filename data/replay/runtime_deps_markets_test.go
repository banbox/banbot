package replay

import (
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// marketTestVenue is a fake venue session: it only has an identity and records who asks it for K-lines.
type marketTestVenue struct {
	banexg.BanExchange
	info    *banexg.ExgInfo
	fetches bool
	asked   int
}

func (v *marketTestVenue) Info() *banexg.ExgInfo { return v.info }

func (v *marketTestVenue) GetNetDisable() bool { return false }

func (v *marketTestVenue) HasApi(string, string) bool {
	v.asked++
	return v.fetches
}

func testVenue(id, marketType string) *marketTestVenue {
	return &marketTestVenue{info: &banexg.ExgInfo{ID: id, MarketType: marketType}}
}

// testMarketCatalog returns a catalog that holds the instruments and is bound to the markets.
func testMarketCatalog(markets *exg.Markets, instruments ...*orm.Instrument) *orm.Catalog {
	symbols := orm.NewCatalog()
	if len(instruments) > 0 {
		if err := symbols.SetInstruments(instruments); err != nil {
			panic(err)
		}
	}
	symbols.BindMarkets(markets)
	return symbols
}
