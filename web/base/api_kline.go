package base

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

// RegApiSeries binds the series reads (data sources and series pages) to one runtime.
func RegApiSeries(api fiber.Router, deps data.RuntimeDeps, opts op.FiberOptions) {
	op.Fiber(api, opts, KlineSeriesOps(&deps)...)
}

// RegApiKline binds the read-only K-line routes to one runtime.
// Indicator routes are pure and share the existing implementation.
func RegApiKline(api fiber.Router, deps data.RuntimeDeps, opts op.FiberOptions) {
	h := klineHandlers{deps: &deps}
	op.Fiber(api, opts, KlineOps(&deps)...)
	api.Get("/order_excursion", h.getOrderExcursion)
}

type klineHandlers struct{ deps *data.RuntimeDeps }

func (h klineHandlers) queries(ins *orm.Instrument) (*storage.Queries, func(), *errs.Error) {
	return h.queriesWithContext(h.context(), ins)
}

func (h klineHandlers) context() context.Context {
	if ctx := h.deps.Core.Context(); ctx != nil {
		return ctx
	}
	return context.Background()
}

func (h klineHandlers) seriesStore() *series.SeriesStore {
	return series.NewSeriesStore(series.NewSeriesRepo(h.deps.Storage))
}

// queriesWithContext returns a session whose venue is the data venue of the instrument's market (none for an
// instrument outside every market: such a session only reads what is stored).
func (h klineHandlers) queriesWithContext(ctx context.Context, ins *orm.Instrument) (*storage.Queries, func(), *errs.Error) {
	q, conn, err := h.deps.Storage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	q = catalog.On(q).WithSeriesCatalog(h.deps.Symbols).WithExchange(h.deps.For(ins).Exchange).WithKlineRuntimeOptions(h.deps.KlineOptions())
	return q, conn.Release, nil
}

// exchange returns the data venue of the market an instrument belongs to; an instrument outside the runtime's
// markets has none.
func (h klineHandlers) exchange(ins *orm.Instrument) (banexg.BanExchange, *errs.Error) {
	if exchange := h.deps.For(ins).Exchange; exchange != nil {
		return exchange, nil
	}
	return nil, errs.NewMsg(errs.CodeParamInvalid, "instrument %s belongs to no market of this runtime", ins.Key())
}

// validate rejects a handler without a complete runtime: K-line routes never
// fall back to process-wide state.
func (h klineHandlers) validate() error {
	if h.deps == nil || h.deps.Core == nil || h.deps.Clock == nil || h.deps.Symbols == nil || h.deps.Storage == nil || h.deps.Catalog == nil || h.deps.Config == nil ||
		(h.deps.Exchange == nil && h.deps.Markets.Len() == 0 && h.deps.Symbols.Markets().Len() == 0) {
		return fmt.Errorf("runtime K-line routes require core, clock, symbols, storage, catalog, markets and config")
	}
	return nil
}
