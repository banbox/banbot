package download

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// EnsureListDates keeps listing-date discovery on the state bound to this
// adapter, with the K-line runtime options bound to the query handle.
func EnsureListDates(ctx context.Context, q *catalog.CatalogQueries, exchange banexg.BanExchange, exsMap map[int32]*orm.Instrument, exsList []*orm.Instrument) *errs.Error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.SymbolState()
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "explicit storage requires an explicit symbol state")
	}
	options, err := q.RequireKlineRuntimeOptions()
	if err != nil {
		return err
	}
	return EnsureListDatesWithStateAndOptions(ctx, q.Queries, state, exchange, exsMap, exsList, options)
}
