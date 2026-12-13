package source

import (
	"context"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// testEnv is a minimal Env for the source tests: the data package (which owns the real implementation) imports
// this package, so a test here cannot use it.
type testEnv struct {
	core     *core.State
	clock    *btime.ClockState
	cfg      *config.Spec
	markets  *exgmarket.Markets
	exchange banexg.BanExchange
	catalog  *DataSourceCatalog
}

var _ Env = (*testEnv)(nil)

func (e *testEnv) NowMS() int64 {
	if e == nil || e.clock == nil {
		return 0
	}
	return max(e.clock.TimeMS(), 0)
}

func (e *testEnv) HasClock() bool { return e != nil && e.clock != nil }

func (e *testEnv) venue() banexg.BanExchange {
	if e.exchange != nil {
		return e.exchange
	}
	if e.markets.Len() == 1 {
		return e.markets.First().DataExchange()
	}
	return nil
}

func (e *testEnv) HistoryDownloadAllowed(venueCheck bool) bool {
	if e == nil {
		return false
	}
	if e.core != nil && e.core.NetDisabled() {
		return false
	}
	if venueCheck {
		if ex := e.venue(); ex != nil && ex.GetNetDisable() {
			return false
		}
	}
	if e.cfg != nil {
		if cfg := e.cfg.View(); cfg != nil && cfg.BTNoKlineDownload {
			return false
		}
	}
	return true
}

func (e *testEnv) DataVenue(*orm.Instrument) banexg.BanExchange {
	if e == nil {
		return nil
	}
	return e.venue()
}

func (e *testEnv) DataVenues() []*exgmarket.Venue { return e.markets.DataVenues() }

func (e *testEnv) SourceCatalog() *DataSourceCatalog { return e.catalog }

func (e *testEnv) Store() *ormStorage.Storage { return nil }

func (e *testEnv) ReadSession(context.Context, *orm.Instrument) (*ormStorage.Queries, *pgxpool.Conn, *errs.Error) {
	return nil, nil, errs.NewMsg(core.ErrDbConnFail, "test env has no storage")
}
