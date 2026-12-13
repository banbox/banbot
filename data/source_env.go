package data

import (
	"context"

	ormCatalog "github.com/banbox/banbot/orm/catalog"

	"github.com/banbox/banbot/data/source"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// RuntimeDeps is the runtime window of the built-in data sources.
var _ source.Env = (*RuntimeDeps)(nil)

// NowMS is the runtime clock in milliseconds, 0 without a clock.
func (d *RuntimeDeps) NowMS() int64 {
	if d != nil && d.Clock != nil {
		return max(d.Clock.TimeMS(), 0)
	}
	return 0
}

// HasClock reports whether the runtime carries its own clock.
func (d *RuntimeDeps) HasClock() bool {
	return d != nil && d.Clock != nil
}

// HistoryDownloadAllowed reports whether a source may download history: not for an unbound (nil) runtime, not
// with the network disabled and not when the configuration forbids K-line downloads. venueCheck also honours the
// net-disable switch of the venue of a single-market runtime (with several markets the venue is per instrument).
func (d *RuntimeDeps) HistoryDownloadAllowed(venueCheck bool) bool {
	if d == nil {
		return false
	}
	if d.Core != nil && d.Core.NetDisabled() {
		return false
	}
	if venueCheck {
		if exchange := d.Venue(); exchange != nil && exchange.GetNetDisable() {
			return false
		}
	}
	if d.Config != nil {
		if cfg := d.Config.View(); cfg != nil && cfg.BTNoKlineDownload {
			return false
		}
	}
	return true
}

// DataVenue is the data venue of the market that serves an instrument.
func (d *RuntimeDeps) DataVenue(ins *orm.Instrument) banexg.BanExchange {
	return d.For(ins).Venue()
}

// DataVenues lists the data venues of every market of the runtime.
func (d *RuntimeDeps) DataVenues() []*exgmarket.Venue {
	return d.MarketSet().DataVenues()
}

// SourceCatalog is the catalog of data sources of the runtime.
func (d *RuntimeDeps) SourceCatalog() *source.DataSourceCatalog {
	if d == nil {
		return nil
	}
	return d.Catalog
}

// Store is the storage of the runtime (nil without one).
// ReadSession opens a read session of the storage bound to the runtime's catalog, kline policy and the data
// venue of the market of ins. The caller releases the connection.
func (d *RuntimeDeps) ReadSession(ctx context.Context, ins *orm.Instrument) (*ormStorage.Queries, *pgxpool.Conn, *errs.Error) {
	storage := d.Store()
	sess, conn, err := storage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	if exchange := d.For(ins).Venue(); exchange != nil {
		sess = sess.WithExchange(exchange)
	}
	if d.Symbols != nil {
		sess = ormCatalog.On(sess).WithSeriesCatalog(d.Symbols)
	}
	return sess.WithKlineRuntimeOptions(d.KlineOptions()).WithReadContext(ctx), conn, nil
}
