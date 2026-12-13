package data

import (
	"context"
	"fmt"
	"reflect"
	"sync"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg/errs"
)

// LiveProviderGenerationFactory creates an independently owned physical
// ingress. It must not reuse the previous provider's feeders or socket.
type LiveProviderGenerationFactory func(context.Context, *SubscriptionPlan) (*LiveProvider, error)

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

func (p *LiveProvider) NewGeneration(ctx context.Context, plan *SubscriptionPlan) (*LiveProvider, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hasKlines := false
	for _, sub := range plan.Subscriptions() {
		hasKlines = hasKlines || sub.Source == orm.SeriesSourceKline
	}
	if !hasKlines {
		return NewLiveSourceProvider(plan.catalog), nil
	}
	if p == nil || p.generationFactory == nil {
		return nil, fmt.Errorf("independent kline provider generation factory is required")
	}
	next, err := p.generationFactory(ctx, plan)
	if err != nil {
		return nil, err
	}
	if next == nil || next == p || next.catalog != plan.catalog || next.klineSubscriptionsSet {
		return nil, fmt.Errorf("provider generation factory returned a reused or incompatible provider")
	}
	if next.generationFactory == nil {
		next.generationFactory = p.generationFactory
	}
	return next, nil
}

func isolateSubscriptionDeps(original *RuntimeDeps, ctx context.Context, plan *SubscriptionPlan) (*RuntimeDeps, error) {
	copyDeps := *original
	// the isolated copy replaces catalog, markets and prices: it owns a derived Env, never the original's
	copyDeps.Env = original.Env.With(nil)
	copyDeps.SubscriptionContext = ctx
	copyDeps.IsolatedSubscriptions = true
	if original.Strategies != nil {
		copyDeps.Strategies = original.Strategies.NewIsolated()
	}
	if original.scopes != nil {
		// the per-market views of the original must not serve the isolated copy
		copyDeps.scopes = &sync.Map{}
	}
	if original.Symbols == nil {
		return nil, fmt.Errorf("isolated provider requires explicit symbols")
	}
	if markets := original.markets(); original.Exchange == nil && markets.Len() > 1 {
		// several markets: the isolated catalog holds the instruments (and venue aliases) of every market and
		// keeps resolving each instrument to its market
		copyDeps.Symbols = catalog.NewCatalogWithAllocator(original.Symbols.SIDAllocator())
		if err := copyDeps.Symbols.BindStorage(original.storage()); err != nil {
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
		exchange, market := original.identity()
		copyDeps.Market = marketstate.NewMarketState()
		copyDeps.Market.Prices.CopyParityFrom(original.Market)
		copyDeps.Symbols = catalog.NewCatalogWithAllocatorForVenue(original.Symbols.SIDAllocator(), exchange)
		if err := copyDeps.Symbols.BindStorage(original.storage()); err != nil {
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
func (p *LiveProvider) configureSubscriptionIngress(ctx context.Context, plan *SubscriptionPlan, installation *SubscriptionInstallation) error {
	p.subscriptionSink = installation
	// A source-only provider (NewLiveSourceProvider) carries no runtime
	// dependencies and no kline feeders to isolate.
	if p.deps != nil {
		p.alignWarmup = p.deps.hasDerivedSubscriptions()
		isolated, err := isolateSubscriptionDeps(p.deps, ctx, plan)
		if err != nil {
			return err
		}
		p.deps, p.FeederSet.deps, p.symbols = isolated, isolated, isolated.Symbols
		p.wsSubs = isolated.wsJobs(isolated.Symbols)
		if p.SeriesWatcher != nil {
			p.SeriesWatcher.deps, p.SeriesWatcher.symbols = isolated, isolated.Symbols
		}
	}
	baseFactory := p.newFeeder
	if baseFactory == nil {
		return nil
	}
	subscriptions := make(map[orm.StreamKey]*orm.Subscription)
	for _, sub := range plan.Subscriptions() {
		copySub := sub
		subscriptions[sub.Key()] = &copySub
	}
	p.revisionStreams = len(subscriptions)
	p.newFeeder = func(ins *orm.Instrument, tfs []string) (IDataFeeder, *errs.Error) {
		feeder, err := baseFactory(ins, tfs)
		if err != nil {
			return nil, err
		}
		series, ok := feeder.(interface {
			bindSubscriptionIngress(*RuntimeDeps, *catalog.Catalog, FnDataSeries)
		})
		if !ok {
			return nil, errs.NewMsg(core.ErrBadConfig, "typed subscription ingress requires a SeriesFeeder")
		}
		series.bindSubscriptionIngress(p.deps, p.symbols, func(row *orm.DataSeries) {
			if row == nil {
				installation.report(fmt.Errorf("kline provider emitted nil series"))
				return
			}
			copyRow := *row
			copyRow.Source = orm.NormalizeSeriesSource(copyRow.Source)
			row = &copyRow
			keySub := orm.Subscription{Source: row.Source, TimeFrame: row.TimeFrame, Ins: row.Ins}
			sub := subscriptions[keySub.Key()]
			if sub == nil || row.Ins == nil || !sameSubscriptionInstrument(row.Ins, sub.Ins) {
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
			endFeeder, ok := feeder.(interface{ bindSubscriptionEnvEnd(FuncEnvEnd) })
			if !ok {
				return nil, errs.NewMsg(core.ErrBadConfig, "managed environment end requires a SeriesFeeder")
			}
			endFeeder.bindSubscriptionEnvEnd(func(row *orm.DataSeries) {
				if row == nil {
					installation.report(fmt.Errorf("kline provider emitted nil environment end"))
					return
				}
				copyRow := *row
				copyRow.Source = orm.NormalizeSeriesSource(copyRow.Source)
				key := orm.Subscription{Source: copyRow.Source, TimeFrame: copyRow.TimeFrame, Ins: &orm.Instrument{ID: copyRow.Sid}}
				sub := subscriptions[key.Key()]
				if sub == nil || sub.Ins.ID != ins.ID || copyRow.Ins != nil && !sameSubscriptionInstrument(copyRow.Ins, sub.Ins) {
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

func (f *SeriesFeeder) bindSubscriptionIngress(deps *RuntimeDeps, symbols *catalog.Catalog, callback FnDataSeries) {
	// keep the feeder on the data venue of its instrument's market
	deps = deps.For(f.Instrument)
	f.deps, f.symbols, f.CallBack = deps, symbols, callback
	if f.hour != nil {
		f.hour.deps, f.hour.symbols = deps, symbols
	}
	// Live series dispatch already flushes each completed decision grid.
	f.OnEnvEnd = func(*orm.DataSeries) {}
}

func (f *SeriesFeeder) bindSubscriptionEnvEnd(callback FuncEnvEnd) { f.OnEnvEnd = callback }

// The revision mapper consumes the same typed projection as the final callback.
// Enrich before revision admission, then reuse these rows through aggregation
// and dispatch so a late OHLCV-only packet needs only one storage read.
func (f *SeriesFeeder) enrichSubscriptionInput(timeframe string, rows []*orm.DataSeries) ([]*orm.DataSeries, *errs.Error) {
	return enrichStoredKlineFieldsWithRuntimeDepsAndReader(f.deps, f.Instrument, timeframe, rows, f.readKlineFields, f.subscriptionFields[timeframe])
}

func (f *SeriesFeeder) subscriptionRevisionView(row *orm.DataSeries) *orm.DataSeries {
	view := *f.adjust.applyOne(row)
	view.IsWarmUp = false
	return &view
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
func (p *LiveProvider) PrepareSubscriptionPlan(ctx context.Context, plan *SubscriptionPlan, sink DataSink) (*SubscriptionInstallation, error) {
	if p == nil || plan == nil || plan.catalog != p.catalog || p.klineSubscriptionsSet {
		return nil, fmt.Errorf("fresh provider and compatible subscription plan required")
	}
	installation, err := p.catalog.prepareLivePlan(ctx, plan, sink, func() { _ = p.Stop() }, p.Join)
	if err != nil {
		_ = p.Stop()
		p.Join()
		return nil, err
	}
	if err = p.configureSubscriptionIngress(ctx, plan, installation); err == nil {
		err = plan.warmupLive(installation)
	}
	if err == nil {
		var klines []Subscription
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

// sameSubscriptionInstrument reports whether two snapshots are the same instrument version: the same pointer, or
// the same sid and facts (defaults of identity fields filled in, so a catalog snapshot equals the literal it was
// cached from).
func sameSubscriptionInstrument(a, b *orm.Instrument) bool {
	return a == b || a != nil && b != nil && a.ID == b.ID && a.SameFacts(b)
}
