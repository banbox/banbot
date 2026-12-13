package catalogtest

import (
	"context"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
)

type PerpRun struct {
	Catalog *catalog.Catalog
	Market  *exgmarket.MarketCtx
	Venue   *ormtest.MarketVenue
	reports []*catalog.MarketSyncReport
}

// syncPerpRun is one run (its own catalog) of a USDT perp market on the shared master.
func SyncPerpRun(t *testing.T, db *ormtest.MemInstrumentDB, state *core.State, table ...*banexg.Market) (*PerpRun, error) {
	t.Helper()
	r := &PerpRun{Venue: ormtest.NewMarketVenue("binance", banexg.MarketLinear, table...)}
	r.Venue.Offline = state.NetDisabled()
	markets := &exgmarket.Markets{}
	r.Market = markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, r.Venue, r.Venue)
	r.Catalog = NewMemCatalogOn(t, db, "")
	r.Catalog.BindMarkets(markets)
	reports, err := r.Catalog.SyncMarkets(context.Background(), markets, catalog.MarketSyncOptions{Core: state, NowMS: 9000})
	r.reports = reports
	if err != nil {
		return r, err
	}
	return r, nil
}
