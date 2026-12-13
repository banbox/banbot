package live

import (
	"context"
	"fmt"
	"reflect"
	"sync"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// LiveProviderGenerationFactory creates an independently owned physical
// ingress. It must not reuse the previous provider's feeders or socket.
type LiveProviderGenerationFactory func(context.Context, *source.SubscriptionPlan) (*LiveProvider, error)

// LiveEnvironmentEndSink opts a managed strategy consumer into contract-roll
// events. Factor-only consumers retain their existing grid-flush behavior.
type LiveEnvironmentEndSink interface {
	EnvironmentEnded(*orm.DataSeries) error
}

// SetGenerationFactory supports custom typed transports before installation.
func (p *LiveProvider) SetGenerationFactory(factory LiveProviderGenerationFactory) error {
	if p == nil || factory == nil || p.klineSubscriptionsSet {
		return fmt.Errorf("provider generation factory must be supplied before installation")
	}
	p.generationFactory = factory
	return nil
}

func (p *LiveProvider) NewGeneration(ctx context.Context, plan *source.SubscriptionPlan) (*LiveProvider, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hasKlines := false
	for _, sub := range plan.Subscriptions() {
		hasKlines = hasKlines || sub.Source == orm.SeriesSourceKline
	}
	if !hasKlines {
		return NewLiveSourceProvider(plan.Catalog()), nil
	}
	if p == nil || p.generationFactory == nil {
		return nil, fmt.Errorf("independent kline provider generation factory is required")
	}
	next, err := p.generationFactory(ctx, plan)
	if err != nil {
		return nil, err
	}
	if next == nil || next == p || next.catalog != plan.Catalog() || next.klineSubscriptionsSet {
		return nil, fmt.Errorf("provider generation factory returned a reused or incompatible provider")
	}
	if next.generationFactory == nil {
		next.generationFactory = p.generationFactory
	}
	return next, nil
}

func isolateSubscriptionDeps(original *data.RuntimeDeps, ctx context.Context, plan *source.SubscriptionPlan) (*data.RuntimeDeps, error) {
	copyDeps := *original
	// the isolated copy replaces catalog, markets and prices: it owns a derived Env, never the original's
	copyDeps.Env = original.Env.With(nil)
	copyDeps.SubscriptionContext = ctx
	copyDeps.IsolatedSubscriptions = true
	if original.Strategies != nil {
		copyDeps.Strategies = original.Strategies.NewIsolated()
	}
	if original.Scopes != nil {
		// the per-market views of the original must not serve the isolated copy
		copyDeps.Scopes = &sync.Map{}
	}
	if original.Symbols == nil {
		return nil, fmt.Errorf("isolated provider requires explicit symbols")
	}
	if markets := original.MarketSet(); original.Exchange == nil && markets.Len() > 1 {
		// several markets: the isolated catalog holds the instruments (and venue aliases) of every market and
		// keeps resolving each instrument to its market
		copyDeps.Symbols = orm.NewCatalogWithAllocator(original.Symbols.SIDAllocator())
		if err := copyDeps.Symbols.BindStorage(original.Store()); err != nil {
			return nil, err
		}
		for _, market := range markets.List() {
			for _, symbol := range original.Symbols.ListMarket(market) {
				copySymbol := *symbol
				if err := copyDeps.Symbols.CacheChecked(&copySymbol); err != nil {
					return nil, err
				}
				for _, alias := range original.Symbols.Aliases(symbol.ID) {
					copyAlias := *alias
					copyDeps.Symbols.CacheAlias(&copyAlias)
				}
			}
		}
		copyDeps.Symbols.BindMarkets(markets)
		copyDeps.Markets = markets
		copyDeps.Market = marketstate.NewMarketState()
		copyDeps.Market.Prices.CopyParityFrom(original.Market)
	} else {
		exchange, market := original.Identity()
		copyDeps.Market = marketstate.NewMarketState()
		copyDeps.Market.Prices.CopyParityFrom(original.Market)
		copyDeps.Symbols = orm.NewCatalogWithAllocatorForVenue(original.Symbols.SIDAllocator(), exchange)
		if err := copyDeps.Symbols.BindStorage(original.Store()); err != nil {
			return nil, err
		}
		for _, symbol := range original.Symbols.ListSession(exchange, market) {
			copySymbol := *symbol
			if err := copyDeps.Symbols.CacheChecked(&copySymbol); err != nil {
				return nil, err
			}
		}
	}
	for _, sub := range plan.Subscriptions() {
		copySymbol := *sub.Ins
		if err := copyDeps.Symbols.CacheChecked(&copySymbol); err != nil {
			return nil, err
		}
	}
	return &copyDeps, nil
}

// configureSubscriptionIngress replaces captured strategy callbacks before
// creating/warming feeders. Values pass through the ordinary typed series map.
func (p *LiveProvider) configureSubscriptionIngress(ctx context.Context, plan *source.SubscriptionPlan, installation *SubscriptionInstallation) error {
	p.subscriptionSink = installation
	// A source-only provider (NewLiveSourceProvider) carries no runtime
	// dependencies and no kline feeders to isolate.
	if p.Deps != nil {
		p.AlignWarmup = p.Deps.HasDerivedSubscriptions()
		isolated, err := isolateSubscriptionDeps(p.Deps, ctx, plan)
		if err != nil {
			return err
		}
		p.Deps, p.FeederSet.Deps, p.Symbols = isolated, isolated, isolated.Symbols
		p.WsSubs = isolated.WsJobs(isolated.Symbols)
		if p.SeriesWatcher != nil {
			p.SeriesWatcher.Deps, p.SeriesWatcher.Symbols = isolated, isolated.Symbols
		}
	}
	baseFactory := p.NewFeeder
	if baseFactory == nil {
		return nil
	}
	subscriptions := make(map[orm.StreamKey]*orm.Subscription)
	for _, sub := range plan.Subscriptions() {
		copySub := sub
		subscriptions[sub.Key()] = &copySub
	}
	p.revisionStreams = len(subscriptions)
	p.NewFeeder = func(ins *orm.Instrument, tfs []string) (data.IDataFeeder, *errs.Error) {
		feeder, err := baseFactory(ins, tfs)
		if err != nil {
			return nil, err
		}
		series, ok := feeder.(interface {
			BindSubscriptionIngress(*data.RuntimeDeps, *orm.Catalog, data.FnDataSeries)
		})
		if !ok {
			return nil, errs.NewMsg(core.ErrBadConfig, "typed subscription ingress requires a SeriesFeeder")
		}
		series.BindSubscriptionIngress(p.Deps, p.Symbols, func(row *orm.DataSeries) {
			if row == nil {
				installation.report(fmt.Errorf("kline provider emitted nil series"))
				return
			}
			copyRow := *row
			copyRow.Source = orm.NormalizeSeriesSource(copyRow.Source)
			row = &copyRow
			keySub := orm.Subscription{Source: row.Source, TimeFrame: row.TimeFrame, Ins: row.Ins}
			sub := subscriptions[keySub.Key()]
			if sub == nil || row.Ins == nil || !source.SameSubscriptionInstrument(row.Ins, sub.Ins) {
				installation.report(fmt.Errorf("kline provider emitted an undeclared or foreign series"))
				return
			}
			records := []*orm.DataRecord{{Sid: row.Sid, TimeMS: row.TimeMS, EndMS: row.EndMS, Closed: row.Closed, Values: row.Values}}
			var emitErr error
			if row.IsWarmUp {
				if typed, ok := installation.sink.(LiveSeriesSink); ok {
					emitErr = typed.WarmupSeries(sub, cloneStartupSeries([]*orm.DataSeries{row}))
				} else {
					emitErr = installation.Warmup(sub, records)
				}
			} else {
				emitErr = installation.emitRows(sub, records, []*orm.DataSeries{row}, nil)
			}
			if emitErr != nil {
				installation.report(emitErr)
			}
		})
		if _, handlesEnd := installation.sink.(LiveEnvironmentEndSink); handlesEnd {
			endFeeder, ok := feeder.(interface{ BindSubscriptionEnvEnd(data.FuncEnvEnd) })
			if !ok {
				return nil, errs.NewMsg(core.ErrBadConfig, "managed environment end requires a SeriesFeeder")
			}
			endFeeder.BindSubscriptionEnvEnd(func(row *orm.DataSeries) {
				if row == nil {
					installation.report(fmt.Errorf("kline provider emitted nil environment end"))
					return
				}
				copyRow := *row
				copyRow.Source = orm.NormalizeSeriesSource(copyRow.Source)
				key := orm.Subscription{Source: copyRow.Source, TimeFrame: copyRow.TimeFrame, Ins: &orm.Instrument{ID: copyRow.Sid}}
				sub := subscriptions[key.Key()]
				if sub == nil || sub.Ins.ID != ins.ID || copyRow.Ins != nil && !source.SameSubscriptionInstrument(copyRow.Ins, sub.Ins) {
					installation.report(fmt.Errorf("kline provider emitted an undeclared or foreign environment end"))
					return
				}
				copyRow.Ins = sub.Ins
				if err := installation.environmentEnded(&copyRow); err != nil {
					installation.report(err)
				}
			})
		}
		return feeder, nil
	}
	return nil
}

func (s *SubscriptionInstallation) environmentEnded(row *orm.DataSeries) error {
	s.mu.Lock()
	if s.state == installClosed || s.ctx.Err() != nil {
		s.mu.Unlock()
		return context.Canceled
	}
	if s.state != installActive {
		s.mu.Unlock()
		return fmt.Errorf("environment end before subscription activation")
	}
	s.callbacks.Add(1)
	s.mu.Unlock()
	defer s.callbacks.Done()
	return s.sink.(LiveEnvironmentEndSink).EnvironmentEnded(cloneStartupSeries([]*orm.DataSeries{row})[0])
}

func cloneStartupSeries(rows []*orm.DataSeries) []*orm.DataSeries {
	if rows == nil {
		return nil
	}
	result := make([]*orm.DataSeries, len(rows))
	for i, row := range rows {
		if row != nil {
			copyRow := *row
			copyRow.Values = cloneStartupValue(reflect.ValueOf(row.Values)).Interface().(map[string]any)
			if row.Adj != nil {
				copyAdj := *row.Adj
				copyRow.Adj = &copyAdj
			}
			result[i] = &copyRow
		}
	}
	return result
}

func (s *SubscriptionInstallation) Warmup(sub *orm.Subscription, rows []*orm.DataRecord) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if warm, ok := s.sink.(LiveWarmupSink); ok {
		return warm.Warmup(sub, cloneStartupRows(rows))
	}
	return nil
}

// StartSubscriptionLoop owns one reader even when existing entry callers also
// wait on LoopMain. Stop seals intake and Join waits the actual socket reader.
func (p *LiveProvider) StartSubscriptionLoop(installation *SubscriptionInstallation) {
	if p.SeriesWatcher == nil || p.SeriesWatcher.ClientIO == nil {
		return
	}
	installation.producers.Add(1)
	go func() {
		defer installation.producers.Done()
		err := p.LoopMain()
		if installation.ctx.Err() == nil {
			if err != nil {
				installation.report(err)
			} else {
				installation.report(fmt.Errorf("kline source reader exited before subscription shutdown"))
			}
		}
	}()
}

// PrepareSubscriptionPlan includes kline warmup and retains all live emissions
// until the generation owner commits and calls Activate.
func (p *LiveProvider) PrepareSubscriptionPlan(ctx context.Context, plan *source.SubscriptionPlan, sink source.DataSink) (*SubscriptionInstallation, error) {
	if p == nil || plan == nil || plan.Catalog() != p.catalog || p.klineSubscriptionsSet {
		return nil, fmt.Errorf("fresh provider and compatible subscription plan required")
	}
	installation, err := prepareLivePlan(ctx, p.catalog, plan, sink, func() { _ = p.Stop() }, p.Join)
	if err != nil {
		_ = p.Stop()
		p.Join()
		return nil, err
	}
	if err = p.configureSubscriptionIngress(ctx, plan, installation); err == nil {
		err = warmupLive(plan, installation)
	}
	if err == nil {
		var klines []source.Subscription
		for _, sub := range plan.Subscriptions() {
			if sub.Source == orm.SeriesSourceKline {
				klines = append(klines, sub)
			}
		}
		if warmErr := p.SetKlineSubscriptions(klines); warmErr != nil {
			err = warmErr
		}
	}
	if err == nil {
		err = installation.verify(plan)
	}
	if err != nil {
		installation.Stop()
		_ = installation.Join()
		return nil, err
	}
	p.StartSubscriptionLoop(installation)
	return installation, nil
}
