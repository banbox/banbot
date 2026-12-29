package data

import (
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	bdata "github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/source"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
)

type singleVenue struct{ banexg.Venue }

func (singleVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "alpha", MarketType: banexg.MarketSpot}
}
func (singleVenue) GetNetDisable() bool        { return false }
func (singleVenue) HasApi(string, string) bool { return true }

// A single-market developer runtime has no Exchange of its own: the venue belongs to its market, and the data
// routes must find it there.
func TestDownloadAvailableOnSingleMarketRuntime(t *testing.T) {
	markets := exgmarket.MarketsOf(singleVenue{})
	symbols := ormCatalog.NewCatalog()
	symbols.BindMarkets(markets)
	deps := &bdata.RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(true, nil), Symbols: symbols,
			Markets: markets, Storage: &ormStorage.Storage{}},
		Catalog: source.NewDataSourceCatalog(),
	}
	if deps.Exchange != nil || deps.Venue() == nil {
		t.Fatal("fixture must hold the venue in its market only")
	}
	if !DownloadAvailable(deps, orm.SeriesSourceKline) {
		t.Fatal("kline history download must be offered")
	}
}
