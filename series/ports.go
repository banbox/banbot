package series

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// StrategyState is what the data layer needs from the strategy runtime. The strat package implements it
// (*engine.State); data receives it through RuntimeDeps and never imports strat.
type StrategyState interface {
	// ApplyAdjEvent hands a price-adjustment event of a stream to the jobs.
	ApplyAdjEvent(evt *orm.AdjEvent)
	// NoteRollLine records the continuous-contract roll line of an instrument for consumers that missed events.
	NoteRollLine(sid int32, line *orm.FactorLine)
	// ResetEnv resets the primary strategy environment of (sid, tf), if one exists.
	ResetEnv(sid int32, tf string)
	// InfoJobsVersion changes whenever the registry of side-input jobs is written.
	InfoJobsVersion() uint64
	// KlineSubFieldsShared are the extra kline fields the jobs subscribe for (sid, tf), shared view.
	KlineSubFieldsShared(symbols *catalog.Catalog, sid int32, tf string) []string
	// CollectKlineSubFields is the freshly collected form of KlineSubFieldsShared.
	CollectKlineSubFields(symbols *catalog.Catalog, sid int32, tf string) []string
	// HasDerivedSubscriptions reports whether any job subscribes a derived series.
	HasDerivedSubscriptions() bool
	// SymbolCatalog is the instrument catalog the state was bound to (nil when unbound).
	SymbolCatalog() *catalog.Catalog
	// NewIsolated returns an empty state for an isolated subscription generation.
	NewIsolated() StrategyState
	// WsJobs creates the websocket subscription view of the jobs of this state bound to symbols.
	WsJobs(symbols *catalog.Catalog) WsJobs

	// Fundamentals (point-in-time reference data).
	FinDemands() []FinDemand
	RefreshFundamentals(ctx context.Context) (int, *errs.Error)
	HasFinSync() bool
	SetFinLoader(load FinLoadFunc)
	SetFinSync(sync FinSyncFunc)
}

// WsJobs is an immutable websocket subscription view of the strategy jobs.
type WsJobs interface {
	// Refresh republishes the current websocket subscriptions of the owning state.
	Refresh()
	// ForEach calls fn for every job subscribed to msgType (core.WsSub*) of instrument sid.
	ForEach(msgType string, sid int32, fn func(WsJob))
	// Pairs returns the sids subscribed for one message type.
	Pairs(msgType string) []int32
	// Types returns the message types with subscribed pairs.
	Types() []string
}

// WsJob receives websocket pushes for one strategy job.
type WsJob interface {
	OnWsTrades(symbol string, trades []*banexg.Trade)
	OnWsDepth(dep *banexg.OrderBook)
	// OnWsSeries delivers a pushed kline row; view is its OHLCV projection.
	OnWsSeries(exs *orm.Instrument, row *orm.DataSeries, view *orm.SeriesOHLCV)
}

// DataJob is one strategy job as the data layer plans subscriptions for it.
type DataJob interface {
	// DataSubs are the subscriptions the job declares.
	DataSubs() []*DataSub
	// Fundamentals is the loader bound to the job's strategy state; nil when the job has no fundamentals.
	Fundamentals() FundamentalsLoader
}

// FundamentalsLoader loads the point-in-time fundamentals of the jobs bound to one strategy state.
type FundamentalsLoader interface {
	LoadFundamentals(ctx context.Context, jobs []DataJob, startMS, endMS int64) *errs.Error
}

// LoadFundamentals loads the fundamentals of a run before its first event, one call per strategy state.
func LoadFundamentals(ctx context.Context, jobs []DataJob, startMS, endMS int64) *errs.Error {
	groups := make(map[FundamentalsLoader][]DataJob)
	var order []FundamentalsLoader
	for _, job := range jobs {
		if job == nil {
			continue
		}
		loader := job.Fundamentals()
		if loader == nil {
			continue
		}
		if groups[loader] == nil {
			order = append(order, loader)
		}
		groups[loader] = append(groups[loader], job)
	}
	for _, loader := range order {
		if err := loader.LoadFundamentals(ctx, groups[loader], startMS, endMS); err != nil {
			return err
		}
	}
	return nil
}
