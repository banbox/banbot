package strat

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// The data layer reaches the strategy runtime through the series ports; these are their implementations.
var (
	_ series.StrategyState = (*State)(nil)
	_ series.DataJob       = (*StratJob)(nil)
	_ series.WsJob         = (*StratJob)(nil)
	_ series.WsJobs        = wsJobsView{}
)

// ResetEnv resets the primary strategy environment of (sid, tf), if one exists.
func (s *State) ResetEnv(sid int32, tf string) {
	if env, ok := s.Env(EnvKey{Sid: sid, TF: tf}); ok {
		env.Reset()
	}
}

// HasDerivedSubscriptions reports whether any job subscribes a derived series.
func (s *State) HasDerivedSubscriptions() bool {
	return s.DerivedSubscriptions() != nil
}

// SymbolCatalog is the instrument catalog the state was bound to.
func (s *State) SymbolCatalog() *orm.Catalog {
	if s == nil {
		return nil
	}
	return s.Symbols
}

// NewIsolated returns an empty state for an isolated subscription generation.
func (s *State) NewIsolated() series.StrategyState {
	return NewState()
}

// WsJobs creates the websocket subscription view of the jobs of s bound to symbols.
func (s *State) WsJobs(symbols *orm.Catalog) series.WsJobs {
	return wsJobsView{NewWsSubJobRegistryWithState(s, symbols)}
}

// wsJobsView adapts a WsSubJobRegistry to series.WsJobs. ForEach walks the published snapshot directly, so
// dispatch stays a snapshot load plus one interface call per job.
type wsJobsView struct{ *WsSubJobRegistry }

// ForEach implements series.WsJobs.
func (v wsJobsView) ForEach(msgType string, sid int32, fn func(series.WsJob)) {
	if fn == nil || v.WsSubJobRegistry == nil {
		return
	}
	snapshot := v.snapshot.Load()
	if snapshot == nil {
		return
	}
	for _, job := range (*snapshot)[msgType][sid] {
		fn(job)
	}
}

// DataSubs are the subscriptions the job declares.
func (j *StratJob) DataSubs() []*DataSub {
	return CollectDataSubs(j)
}

// Fundamentals is the loader bound to the job's state; nil for a job without fundamentals subscriptions.
func (j *StratJob) Fundamentals() series.FundamentalsLoader {
	if j == nil || j.strategyState == nil || j.Strat == nil || j.Strat.OnDataSubs == nil {
		return nil
	}
	return stateFundamentals{j.strategyState}
}

// stateFundamentals is the series.FundamentalsLoader of one State (a comparable key per state).
type stateFundamentals struct{ state *State }

// LoadFundamentals loads the fundamentals of jobs that all belong to the state (see LoadJobFundamentals).
func (f stateFundamentals) LoadFundamentals(ctx context.Context, jobs []series.DataJob, startMS, endMS int64) *errs.Error {
	list := make([]*StratJob, 0, len(jobs))
	for _, job := range jobs {
		if sj, ok := job.(*StratJob); ok {
			list = append(list, sj)
		}
	}
	return loadStateFundamentals(ctx, f.state, list, startMS, endMS)
}

// OnWsTrades delivers pushed trades to the strategy.
func (j *StratJob) OnWsTrades(symbol string, trades []*banexg.Trade) {
	num1, num2 := GetJobInOutNum(j)
	j.Strat.OnWsTrades(j, symbol, trades)
	CheckJobInOutNum(j, "OnWsTrades", num1, num2)
}

// OnWsDepth delivers a pushed order book to the strategy.
func (j *StratJob) OnWsDepth(dep *banexg.OrderBook) {
	num1, num2 := GetJobInOutNum(j)
	j.Strat.OnWsDepth(j, dep)
	CheckJobInOutNum(j, "OnWsDepth", num1, num2)
}

// OnWsSeries delivers a pushed kline row to the strategy.
func (j *StratJob) OnWsSeries(exs *orm.Instrument, row *orm.DataSeries, view *orm.SeriesOHLCV) {
	num1, num2 := GetJobInOutNum(j)
	if j.Strat.OnWsData != nil {
		j.Strat.OnWsData(j, row)
		CheckJobInOutNum(j, "OnWsData", num1, num2)
	} else {
		j.Strat.OnWsKline(j, exs.Symbol, view.Bar())
		CheckJobInOutNum(j, "OnWsKline", num1, num2)
	}
}

// DataJobs views jobs as the data layer's series.DataJob list.
func DataJobs(jobs []*StratJob) []series.DataJob {
	out := make([]series.DataJob, len(jobs))
	for i, job := range jobs {
		out[i] = job
	}
	return out
}
