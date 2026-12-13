package data

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/live"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
)

type generationSeriesSink struct {
	mu       sync.Mutex
	rows     []*orm.DataSeries
	consume  func(*orm.DataSeries)
	revision func(*orm.Subscription, *orm.DataSeries) (live.LiveSeriesRevision, error)
}

func (s *generationSeriesSink) SeriesRevision(sub *orm.Subscription, row *orm.DataSeries) (live.LiveSeriesRevision, error) {
	if s.revision != nil {
		return s.revision(sub, row)
	}
	revision := uint64(1)
	if value, ok := row.Values["revision"]; ok {
		revision = value.(uint64)
	}
	return live.LiveSeriesRevision{Revision: revision, EventTime: row.EndMS, SourceVersion: "v1"}, nil
}

func (*generationSeriesSink) Emit(*orm.Subscription, []*orm.DataRecord) error {
	return errors.New("typed ingress narrowed to storage rows")
}

func (s *generationSeriesSink) WarmupSeries(sub *orm.Subscription, rows []*orm.DataSeries) error {
	return s.EmitSeries(sub, rows)
}

func (s *generationSeriesSink) EmitSeries(_ *orm.Subscription, rows []*orm.DataSeries) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, row := range rows {
		s.rows = append(s.rows, row)
		if s.consume != nil {
			s.consume(row)
		}
	}
	return nil
}

func generationDataFixture(t *testing.T, timeframes ...string) (*FactorLiveGenerationHarness, *live.LiveProvider, *source.SubscriptionPlan, *RuntimeDeps, *orm.Instrument) {
	t.Helper()
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	symbol := &orm.Instrument{ID: 1, Symbol: "BTC", Scope: "fixture", Kind: orm.KindPerp}
	symbols := orm.NewCatalogForVenue("fixture")
	if err := symbols.CacheChecked(symbol); err != nil {
		t.Fatal(err)
	}
	deps := &RuntimeDeps{
		Env:          &rtenv.Env{Core: state, Clock: btime.NewClockState(true, time.UTC), Symbols: symbols},
		ExchangeName: "fixture", MarketType: "linear", Strategies: strat.NewState(), Market: marketstate.NewMarketState(), Catalog: source.NewDataSourceCatalog()}
	deps.Clock.SetTimeMS(1_000_000)
	var requests []source.SubscriptionRequest
	for _, timeframe := range timeframes {
		requests = append(requests, source.SubscriptionRequest{Subscription: source.Subscription{Source: "kline", TimeFrame: timeframe, Ins: symbol, Fields: []string{"close"}}, Consumer: "factor", Required: true})
	}
	plan, planErr := deps.Catalog.CompileSubscriptionPlan(context.Background(), requests, source.SubscriptionPlanOptions{AnchorMS: 1_000_000, EndMS: 1_000_000, PrefetchRows: 20})
	if planErr != nil {
		t.Fatal(planErr)
	}
	harness, provider := NewFactorLiveGenerationHarness(deps)
	t.Cleanup(func() { _ = provider.Stop(); provider.Join() })
	return harness, provider, plan, deps, symbol
}
