package source

import (
	"context"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Env is the narrow window of a Runtime the built-in sources read. data.RuntimeDeps implements it; the source
// package itself never depends on the feeder or provider packages. Every method is safe on a nil receiver, so an
// unbound source simply sees an environment that allows nothing.
type Env interface {
	// NowMS is the runtime clock in milliseconds, 0 when the runtime has none (callers then use the wall clock).
	NowMS() int64
	// HistoryDownloadAllowed reports whether a source may download history: the network is not disabled and the
	// configuration does not forbid K-line downloads in back-tests. venueCheck also honours the net-disable switch
	// of the venue of a single-market runtime.
	HistoryDownloadAllowed(venueCheck bool) bool
	// DataVenue is the venue the history of an instrument is read from: the data venue of its market.
	DataVenue(ins *orm.Instrument) banexg.BanExchange
	// DataVenues lists the data venues of every market of the runtime.
	DataVenues() []*exgmarket.Venue
	// SourceCatalog is the catalog of data sources of the runtime.
	SourceCatalog() *DataSourceCatalog
	// Store is the storage of the runtime (nil when it has none).
	Store() *ormStorage.Storage
	// HasClock reports whether the runtime carries its own clock.
	HasClock() bool
	// ReadSession opens a read session of the storage bound to the runtime's catalog, kline policy and the data
	// venue of ins. The caller releases the connection.
	ReadSession(ctx context.Context, ins *orm.Instrument) (*ormStorage.Queries, *pgxpool.Conn, *errs.Error)
}

// allowHistoryDownload is Env.HistoryDownloadAllowed of a possibly unbound source (false when unbound).
func allowHistoryDownload(env Env, venueCheck bool) bool {
	return env != nil && env.HistoryDownloadAllowed(venueCheck)
}

// envNowMS is Env.NowMS of a possibly unbound source (0 when unbound).
func envNowMS(env Env) int64 {
	if env == nil {
		return 0
	}
	return env.NowMS()
}
