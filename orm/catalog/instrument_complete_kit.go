package catalog

import (
	"context"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// seedLegacyMaster stores the carried-over rows and their venue aliases, the way the migration does.
func SeedLegacyMaster(db *memInstrumentDB, rows ...*orm.Instrument) {
	db.seed(rows...)
	for _, row := range rows {
		db.seedAliases(orm.SymbolAlias{Sid: row.ID, Source: "binance", RawID: row.Symbol})
	}
}

type perpRun struct {
	Catalog *Catalog
	Market  *exgmarket.MarketCtx
	Venue   *orm.MarketVenue
	reports []*MarketSyncReport
}

// syncPerpRun is one run (its own catalog) of a USDT perp market on the shared master.
func SyncPerpRun(t *testing.T, db *memInstrumentDB, state *core.State, table ...*banexg.Market) (*perpRun, error) {
	t.Helper()
	r := &perpRun{Venue: orm.NewMarketVenue("binance", banexg.MarketLinear, table...)}
	r.Venue.Offline = state.NetDisabled()
	markets := &exgmarket.Markets{}
	r.Market = markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, r.Venue, r.Venue)
	r.Catalog = newMemCatalogOn(t, db, "")
	r.Catalog.BindMarkets(markets)
	reports, err := r.Catalog.SyncMarkets(context.Background(), markets, MarketSyncOptions{Core: state, NowMS: 9000})
	r.reports = reports
	if err != nil {
		return r, err
	}
	return r, nil
}
