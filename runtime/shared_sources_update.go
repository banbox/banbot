package runtime

import (
	"context"
	"errors"
	"fmt"

	"reflect"
	"slices"
	"sync"
	"sync/atomic"

	datalive "github.com/banbox/banbot/data/live"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/factor/runner"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
	utils2 "github.com/banbox/banexg/utils"
)

// FactorLiveSubscription owns dedicated runners and their source generations.
// Fixed TS sessions retain their state while the single canonical physical
// ingress and independently warmed factor sessions swap at one boundary.
type FactorLiveSubscription struct {
	runtime    *Runtime
	provider   *datalive.LiveProvider
	ctx        context.Context
	cancel     context.CancelFunc
	errors     chan error
	boundary   sync.RWMutex
	updates    sync.Mutex
	lifetime   sync.Mutex // serializes Stop with generation publication
	current    atomic.Pointer[factorLiveGeneration]
	stopOnce   sync.Once
	retiredErr error // guarded by updates
	ts         *tsLiveIngress
}

type factorLiveGeneration struct {
	owner        *FactorLiveSubscription
	plan         *datasource.SubscriptionPlan
	sink         *factorsLiveSourceSink
	installation *datalive.SubscriptionInstallation
	provider     *datalive.LiveProvider
	ctx          context.Context
	cancel       context.CancelFunc
}

func (g *factorLiveGeneration) Emit(sub *orm.Subscription, rows []*orm.DataRecord) error {
	return g.EmitSeries(sub, sourceRecordSeries(sub, rows, false))
}
func (g *factorLiveGeneration) EmitSeries(sub *orm.Subscription, rows []*orm.DataSeries) error {
	g.owner.boundary.RLock()
	defer g.owner.boundary.RUnlock()
	if err := g.owner.ctx.Err(); err != nil {
		return err
	}
	if g.owner.current.Load() != g {
		return nil
	}
	if sub != nil && sub.Source == orm.SeriesSourceKline && sub.Ins != nil && len(rows) > 0 {
		endMS := int64(0)
		for _, row := range rows {
			if row != nil {
				endMS = max(endMS, row.EndMS)
			}
		}
		if endMS > 0 {
			if market := g.owner.runtime.Market; market != nil && market.PairCopied != nil {
				previous := market.PairCopied.GetPairCopied(sub.Ins.ID)
				last := rows[len(rows)-1]
				step := last.EndMS - last.TimeMS
				if cal := sub.Ins.Calendar(); !cal.Full() {
					// On a session calendar progress is the label of the next expected bar (the next open
					// across a break or a close), and the wait is one timeframe, not the span of the sessions.
					if tfMS := int64(utils2.TFToSecs(sub.TimeFrame)) * 1000; tfMS > 0 {
						step, endMS = tfMS, cal.Bind(tfMS).Next(last.TimeMS)
					}
				}
				market.PairCopied.SetPairMsAt(g.owner.runtime.Clock.TimeMS(), sub.Ins.ID, max(previous[0], endMS), step)
			}
			g.owner.runtime.Core.AddTfPairHits(sub.TimeFrame, sub.Ins.ID, len(rows))
		}
	}
	return g.sink.EmitSeries(sub, rows)
}
func (g *factorLiveGeneration) Warmup(sub *orm.Subscription, rows []*orm.DataRecord) error {
	return g.WarmupSeries(sub, sourceRecordSeries(sub, rows, true))
}
func (g *factorLiveGeneration) WarmupSeries(sub *orm.Subscription, rows []*orm.DataSeries) error {
	if !g.owner.runtime.EnterCallback() {
		return errors.New("runtime: shared source intake stopped")
	}
	defer g.owner.runtime.LeaveCallback()
	if err := g.sink.WarmupSeries(sub, rows); err != nil {
		return err
	}
	if g.owner.current.Load() == g && g.owner.ts != nil {
		return g.owner.ts.warmup(g, sub, rows)
	}
	return nil
}
func (g *factorLiveGeneration) WarmupReady(anchorMS int64) error {
	if g.owner.current.Load() == g && g.owner.ts != nil {
		if trader := g.owner.runtime.factorTSTrader; trader != nil {
			if err := trader.FlushDerived(anchorMS, false); err != nil {
				return err
			}
		}
	}
	return g.sink.WarmupReady(anchorMS)
}

func (g *factorLiveGeneration) SeriesRevision(sub *orm.Subscription, series *orm.DataSeries) (datalive.LiveSeriesRevision, error) {
	consumer := g.mappingConsumer(sub, series)
	copySeries := *series
	received := g.owner.runtime.Clock.TimeMS()
	record, err := consumer.mapper(&copySeries, received)
	if err == nil && (record.IngestedAt != received || record.EventTime > received || record.AvailableAt > received) {
		err = errors.New("runtime: correction invalid publication/reception time")
	}
	if err == nil {
		originalSeries := record.Series
		record, err = fstore.CloneVersionRecord(record)
		// Archive clones omit mutable runtime metadata. Live reuse retains an
		// owned copy of the mapper's symbol/adjustment snapshot for dispatch.
		if err == nil {
			if originalSeries.Ins != nil {
				copySymbol := *originalSeries.Ins
				record.Series.Ins = &copySymbol
			}
			if originalSeries.Adj != nil {
				copyAdj := *originalSeries.Adj
				if copyAdj.Instrument != nil {
					copySymbol := *copyAdj.Instrument
					copyAdj.Instrument = &copySymbol
				}
				record.Series.Adj = &copyAdj
			}
		}
	}
	if err == nil {
		reads := 1
		if g.owner.ts != nil && g.owner.ts.streams[sub.Key()] && consumer.engine.HasSID(series.Sid) && consumer.streams[sub.Source+"/"+sub.TimeFrame] {
			reads++
		}
		err = consumer.mappings.stage(series, record, received, reads)
	}
	return datalive.LiveSeriesRevision{Revision: record.Revision, EventTime: record.EventTime, SourceVersion: record.SourceVersion}, err
}

func (s *FactorLiveSubscription) Errors() <-chan error { return s.errors }

// Done belongs to the logical subscription lifetime, including replacements.
func (s *FactorLiveSubscription) Done() <-chan struct{} { return s.ctx.Done() }

// ExposeDashboard makes this live installation available to its runtime's
// dashboard. The dashboard follows the active generation after replacement.
func (s *FactorLiveSubscription) ExposeDashboard() {
	s.runtime.factorDashboard.Store(s)
}

// DashboardFactorPairs reads model state from the account's active runners.
func (r *Runtime) DashboardFactorPairs() []runner.DashboardStrategyPairs {
	s := r.factorDashboard.Load()
	if s == nil || s.ctx.Err() != nil {
		return nil
	}
	g := s.current.Load()
	if g == nil {
		return nil
	}
	rows := make([]runner.DashboardStrategyPairs, 0, len(g.sink.consumers))
	for _, consumer := range g.sink.consumers {
		pairs, available := consumer.engine.DashboardPairs()
		rows = append(rows, runner.DashboardStrategyPairs{
			Strategy: consumer.cfg.StrategyID, Available: available, Pairs: pairs,
		})
	}
	if s.current.Load() != g || s.ctx.Err() != nil {
		return nil
	}
	return rows
}

func (s *FactorLiveSubscription) Plan() *datasource.SubscriptionPlan {
	if current := s.current.Load(); current != nil {
		return current.plan
	}
	return nil
}
func (s *FactorLiveSubscription) Degradations() []datasource.SubscriptionDegradation {
	if current := s.current.Load(); current != nil {
		return current.installation.Degradations()
	}
	return nil
}
func (s *FactorLiveSubscription) Stop() {
	s.stopOnce.Do(func() {
		s.lifetime.Lock()
		defer s.lifetime.Unlock()
		s.cancel()
		if current := s.current.Load(); current != nil {
			current.stop()
		}
	})
}
func (s *FactorLiveSubscription) Join() error {
	if s.ctx.Err() == nil {
		return errors.New("runtime: subscription Join requires Stop")
	}
	s.updates.Lock()
	defer s.updates.Unlock()
	if current := s.current.Load(); current != nil {
		return errors.Join(s.retiredErr, current.join())
	}
	return nil
}
func (g *factorLiveGeneration) stop() {
	g.cancel()
	g.DiscardPreparedSeries()
	if g.installation != nil {
		g.installation.Stop()
	} else if g.provider != nil {
		_ = g.provider.Stop()
	}
	for _, consumer := range g.sink.consumers {
		consumer.engine.Stop()
	}
}
func (g *factorLiveGeneration) join() error {
	var errs []error
	if g.installation != nil {
		errs = append(errs, g.installation.Join())
	} else if g.provider != nil {
		g.provider.Join()
	}
	for _, consumer := range g.sink.consumers {
		errs = append(errs, consumer.engine.Join(context.Background()))
	}
	return errors.Join(errs...)
}
func (s *FactorLiveSubscription) fail(g *factorLiveGeneration, err error) {
	if err != nil && s.current.Load() == g {
		s.runtime.failFactorLive(s.provider, s.cancel, s.errors, err)
	}
}
func (s *FactorLiveSubscription) monitor(g *factorLiveGeneration) {
	goroutine.Go(g.ctx, "runtime.FactorLiveSubscription.monitor", func() {
		select {
		case <-g.ctx.Done():
		case err := <-g.installation.Errors():
			s.fail(g, err)
		}
	})
}

func (s *FactorLiveSubscription) generation(plan *datasource.SubscriptionPlan, engines []*runner.Live, cfgs []runner.Config, mappers []func(*orm.DataSeries, int64) (fstore.VersionRecord, error)) *factorLiveGeneration {
	ctx, cancel := context.WithCancel(s.ctx)
	g := &factorLiveGeneration{owner: s, plan: plan, ctx: ctx, cancel: cancel, sink: &factorsLiveSourceSink{runtime: s.runtime, skipTS: true}}
	g.sink.tsEmit = func(sub *orm.Subscription, rows []*orm.DataSeries, received int64) error {
		if s.ts != nil {
			return s.ts.emit(g, sub, rows, received)
		}
		return nil
	}
	for i, engine := range engines {
		streams := map[string]bool{}
		for _, input := range engine.Inputs() {
			streams[input.Source+"/"+input.TimeFrame] = true
		}
		streams[cfgs[i].Prices.Source+"/"+cfgs[i].Prices.TimeFrame] = true
		if cfgs[i].Manifest.Costs.FundingPolicy == "required-stream" && !engine.ExecutionOwnsFunding() {
			streams[cfgs[i].FundingSource+"/event"] = true
		}
		g.sink.consumers = append(g.sink.consumers, &factorLiveSourceSink{runtime: s.runtime, engine: engine, cfg: cfgs[i], mapper: mappers[i], fail: func(err error) { s.fail(g, err) }, streams: streams})
		options := plan.Options()
		g.sink.consumers[len(g.sink.consumers)-1].mappings.limit = max(1, options.PrefetchRows, options.PageRows*len(plan.Streams()))
		g.sink.consumers[len(g.sink.consumers)-1].rememberRevision = func(row *orm.DataSeries, record fstore.VersionRecord) {
			if g.provider != nil && row.Source == orm.SeriesSourceKline {
				g.provider.RememberSeriesRevision(row, datalive.LiveSeriesRevision{Revision: record.Revision, EventTime: record.EventTime, SourceVersion: record.SourceVersion, Warmup: row.IsWarmUp})
			}
		}
	}
	return g
}

func validateLiveMappers(engines []*runner.Live, cfgs []runner.Config, mappers []func(*orm.DataSeries, int64) (fstore.VersionRecord, error)) error {
	if len(engines) == 0 || len(cfgs) != len(engines) || len(mappers) != len(engines) {
		return errors.New("runtime: aligned realtime source consumers required")
	}
	seen := map[string]bool{}
	for i, engine := range engines {
		if engine == nil || mappers[i] == nil || cfgs[i].StrategyID == "" || seen[cfgs[i].StrategyID] {
			return errors.New("runtime: unique live strategies, engines and mappers required")
		}
		seen[cfgs[i].StrategyID] = true
	}
	return nil
}

// InstallFactorsLive returns the lifetime owner so callers can update a plan.
// Runners supplied here must receive source observations through this owner.
func (r *Runtime) InstallFactorsLive(provider *datalive.LiveProvider, engines []*runner.Live, cfgs []runner.Config, mappers []func(*orm.DataSeries, int64) (fstore.VersionRecord, error)) (*FactorLiveSubscription, error) {
	if provider == nil {
		return nil, errors.New("runtime: realtime provider required")
	}
	if err := validateLiveMappers(engines, cfgs, mappers); err != nil {
		return nil, err
	}
	var snapshot ledger.AccountSnapshot
	if account := r.SharedExecution(); account != nil {
		var err error
		snapshot, err = account.Snapshot(r.Context())
		if err != nil {
			return nil, err
		}
	}
	var err error
	cfgs, err = retainPolicyConsumers(engines, cfgs, nil, snapshot)
	if err != nil {
		return nil, err
	}
	plan, err := r.CompileFactorsLivePlan(engines, cfgs)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(r.Context())
	s := &FactorLiveSubscription{runtime: r, provider: provider, ctx: ctx, cancel: cancel, errors: make(chan error, 2)}
	s.ts = newTSLiveIngress(r, plan.Options().PrefetchRows, plan.Options().PageRows)
	g := s.generation(plan, engines, cfgs, mappers)
	g.provider = provider
	s.current.Store(g)
	g.installation, err = provider.PrepareSubscriptionPlan(g.ctx, plan, g)
	if err == nil {
		err = g.installation.Activate()
	}
	if err != nil {
		cancel()
		g.stop()
		return nil, errors.Join(err, g.join())
	}
	r.OnClose(s.Stop)
	r.OnCloseWait(func() {
		if err := s.Join(); err != nil {
			s.fail(s.current.Load(), err)
		}
	})
	s.monitor(g)
	return s, nil
}

func replacementConsumers(previous, next *factorLiveGeneration) (map[string]*factorLiveSourceSink, error) {
	old := map[string]*factorLiveSourceSink{}
	for _, consumer := range previous.sink.consumers {
		old[consumer.cfg.StrategyID] = consumer
	}
	if len(old) != len(next.sink.consumers) {
		return nil, errors.New("runtime: subscription update must retain strategy ownership")
	}
	for _, consumer := range next.sink.consumers {
		for _, previousConsumer := range previous.sink.consumers {
			if consumer.engine.SharesComputation(previousConsumer.engine) {
				return nil, errors.New("runtime: replacement generation must own independent computation sessions")
			}
		}
		prior := old[consumer.cfg.StrategyID]
		if prior == nil || prior.engine == consumer.engine || prior.cfg.AccountID != consumer.cfg.AccountID || prior.cfg.Prices != consumer.cfg.Prices || prior.cfg.Manifest.Currency != consumer.cfg.Manifest.Currency || prior.cfg.FundingSource != consumer.cfg.FundingSource || prior.cfg.Manifest.Costs.FundingPolicy != consumer.cfg.Manifest.Costs.FundingPolicy {
			return nil, errors.New("runtime: update requires fresh runners and stable account, price and funding contracts")
		}
		for sid, symbol := range prior.cfg.Snapshot.SIDMap {
			if nextSymbol := consumer.cfg.Snapshot.SIDMap[sid]; nextSymbol != "" && symbol != nextSymbol {
				return nil, fmt.Errorf("runtime: update changes retained SID %d identity", sid)
			}
		}
		for _, sid := range prior.engine.FundingSIDs() {
			if !slices.Contains(consumer.engine.FundingSIDs(), sid) {
				continue
			}
			oldInstrument, oldExists := prior.engine.InstrumentForSID(sid)
			nextInstrument, nextExists := consumer.engine.InstrumentForSID(sid)
			if oldExists != nextExists || oldExists && !reflect.DeepEqual(oldInstrument, nextInstrument) {
				return nil, fmt.Errorf("runtime: update changes retained execution/funding SID %d units", sid)
			}
		}
	}
	return old, nil
}

func protectAccountSubscriptions(snapshot ledger.AccountSnapshot, g *factorLiveGeneration) error {
	prices, funding := map[string]bool{}, map[string]bool{}
	strategyPrices, strategyFunding := map[ledger.StrategyID]map[string]bool{}, map[ledger.StrategyID]map[string]bool{}
	strategyNeedsFunding := map[ledger.StrategyID]bool{}
	requiresFunding := false
	for _, consumer := range g.sink.consumers {
		strategy := ledger.StrategyID(consumer.cfg.StrategyID)
		strategyPrices[strategy], strategyFunding[strategy] = map[string]bool{}, map[string]bool{}
		for _, sid := range consumer.engine.ExecutionSIDs() {
			if instrument, ok := consumer.engine.InstrumentForSID(sid); ok {
				prices[instrument.ID] = true
				strategyPrices[strategy][instrument.ID] = true
			} else {
				prices[consumer.cfg.Snapshot.SIDMap[sid]] = true
				strategyPrices[strategy][consumer.cfg.Snapshot.SIDMap[sid]] = true
			}
		}
		if consumer.cfg.Manifest.Costs.FundingPolicy == "required-stream" && !consumer.engine.ExecutionOwnsFunding() {
			strategyNeedsFunding[strategy] = true
			requiresFunding = true
			for _, sid := range consumer.engine.FundingSIDs() {
				if instrument, ok := consumer.engine.InstrumentForSID(sid); ok {
					funding[instrument.ID] = true
					strategyFunding[strategy][instrument.ID] = true
				} else if symbol := g.owner.runtime.Symbols.BySID(sid); symbol != nil {
					funding[symbol.Symbol] = true
					strategyFunding[strategy][symbol.Symbol] = true
				}
			}
		}
	}
	checkStrategy := func(strategy ledger.StrategyID, instrument string) error {
		if ownPrices, owned := strategyPrices[strategy]; owned && (!ownPrices[instrument] || strategyNeedsFunding[strategy] && !strategyFunding[strategy][instrument]) {
			return fmt.Errorf("runtime: update cannot remove strategy %s active instrument %s execution/funding membership", strategy, instrument)
		}
		return nil
	}
	protected := map[string]bool{}
	for _, lots := range [][]ledger.VirtualLot{snapshot.Lots, snapshot.ActualPositions, snapshot.ExternalPositions} {
		for _, lot := range lots {
			if lot.SignedSteps != 0 {
				if err := checkStrategy(lot.Strategy, lot.Instrument.ID); err != nil {
					return err
				}
				protected[lot.Instrument.ID] = true
			}
		}
	}
	for _, order := range snapshot.Orders {
		if order.State != ledger.OrderFilled && order.State != ledger.OrderCanceled {
			for _, allocation := range order.Intent.Allocations {
				if allocation.Steps != 0 {
					if err := checkStrategy(allocation.Strategy, order.Intent.Instrument.ID); err != nil {
						return err
					}
				}
			}
			protected[order.Intent.Instrument.ID] = true
		}
	}
	for instrument := range protected {
		if !prices[instrument] || requiresFunding && !funding[instrument] {
			return fmt.Errorf("runtime: update cannot preserve active account instrument %s price/funding subscriptions", instrument)
		}
	}
	return nil
}

// Update prepares fresh runners while the old plan continues. It commits only
// at a complete source-callback boundary and a serialized account snapshot.
// Active execution/funding membership is retained by the account snapshot. The bool
// reports whether the generation committed, even if later activation/join fails.
// Kline corrections require retained typed mapper revision evidence. Corrections
// to derived/coarse buckets fail before cache mutation until the transport can
// supply reliable derived revision identities; equal warmed overlap is ignored.
func (s *FactorLiveSubscription) Update(ctx context.Context, engines []*runner.Live, cfgs []runner.Config, mappers []func(*orm.DataSeries, int64) (fstore.VersionRecord, error)) (committed bool, err error) {
	s.updates.Lock()
	defer s.updates.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := s.ctx.Err(); err != nil {
		return false, err
	}
	if err := validateLiveMappers(engines, cfgs, mappers); err != nil {
		return false, err
	}
	previous := s.current.Load()
	if err := s.validateTS(); err != nil {
		return false, err
	}
	if s.runtime.SharedExecution() == nil {
		return false, errors.New("runtime: dynamic subscriptions require serialized shared account ownership")
	}
	snapshot, err := s.runtime.SharedExecution().Snapshot(ctx)
	if err != nil {
		return false, err
	}
	cfgs, err = retainPolicyConsumers(engines, cfgs, previous, snapshot)
	if err != nil {
		return false, err
	}
	plan, err := s.runtime.CompileFactorsLivePlan(engines, cfgs)
	if err != nil {
		return false, err
	}
	next := s.generation(plan, engines, cfgs, mappers)
	priorConsumers, err := replacementConsumers(previous, next)
	if err != nil {
		next.cancel()
		return false, err
	}
	// Update owns compatible candidate runners from here, including rollback.
	defer func() {
		if !committed {
			next.stop()
			err = errors.Join(err, next.join())
		}
	}()
	if s.ts != nil {
		s.ts.pin()
		defer s.ts.unpin()
	}
	stopCaller := context.AfterFunc(ctx, next.cancel)
	defer stopCaller()
	if s.runtime.SharedExecution() == nil {
		return false, errors.New("runtime: dynamic subscriptions require serialized shared account ownership")
	}
	// Every replacement producer must provide synchronous readiness and an
	// owned Stop/Join; a TS asynchronous startup cannot prove a safe swap.
	options := plan.Options()
	options.RequireManagedLive = true
	plan, err = s.runtime.Catalog.CompileSubscriptionPlan(next.ctx, subscriptionPlanRequests(plan), options)
	if err != nil {
		return false, err
	}
	next.plan = plan
	next.provider, err = s.provider.NewGeneration(next.ctx, plan)
	if err != nil {
		return false, err
	}
	next.installation, err = next.provider.PrepareSubscriptionPlan(next.ctx, plan, next)
	if err != nil {
		return false, err
	}
	s.boundary.Lock()
	err = s.runtime.SharedExecution().AtSnapshot(next.ctx, func(snapshot ledger.AccountSnapshot) error {
		if err := next.ctx.Err(); err != nil {
			return err
		}
		if err := protectAccountSubscriptions(snapshot, next); err != nil {
			return err
		}
		// A slow preparation crossing another decision grid must retry with
		// newer history rather than install stale indicator state.
		if err := next.sink.WarmupReady(s.runtime.Clock.TimeMS()); err != nil {
			return err
		}
		if err := next.plan.Validate(); err != nil {
			return err
		}
		if err := s.validateTS(); err != nil {
			return err
		}
		if s.ts != nil {
			if err := s.ts.overlapReady(); err != nil {
				return err
			}
		}
		// Detach before publication. A callback already running may still
		// cancel the candidate, so it cannot become the current generation.
		if !stopCaller() {
			return context.Canceled
		}
		s.lifetime.Lock()
		defer s.lifetime.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := next.ctx.Err(); err != nil {
			return err
		}
		for _, consumer := range next.sink.consumers {
			if err := consumer.engine.InheritAdmission(priorConsumers[consumer.cfg.StrategyID].engine); err != nil {
				return err
			}
		}
		return next.installation.CommitPrepared(func() error {
			s.current.Store(next)
			committed = true
			return nil
		})
	})
	s.boundary.Unlock()
	if err != nil {
		return false, err
	}
	// Candidate context now belongs to the subscription owner, not the caller.
	s.monitor(next)
	err = next.installation.Activate()
	if err != nil {
		next.stop()
		s.fail(next, err)
	}
	previous.stop()
	joinErr := previous.join()
	s.retiredErr = errors.Join(s.retiredErr, joinErr)
	return true, errors.Join(err, joinErr)
}

// Prepare only fresh candidate metadata; admission and policy state stay with
// the current generation until the existing callback-boundary commit below.
func retainPolicyConsumers(engines []*runner.Live, cfgs []runner.Config, previous *factorLiveGeneration, snapshot ledger.AccountSnapshot) ([]runner.Config, error) {
	owned := append([]runner.Config(nil), cfgs...)
	old := map[string]*runner.Live{}
	if previous != nil {
		for _, consumer := range previous.sink.consumers {
			old[consumer.cfg.StrategyID] = consumer.engine
		}
	}
	for i, engine := range engines {
		config, err := engine.RetainPolicyScope(old[cfgs[i].StrategyID], snapshot)
		if err != nil {
			return nil, err
		}
		if config.StrategyID != cfgs[i].StrategyID || config.AccountID != cfgs[i].AccountID || config.Prices != cfgs[i].Prices {
			return nil, errors.New("runtime: candidate engine/config scope mismatch")
		}
		owned[i] = config
	}
	return owned, nil
}

func subscriptionPlanRequests(plan *datasource.SubscriptionPlan) []datasource.SubscriptionRequest {
	var requests []datasource.SubscriptionRequest
	for _, stream := range plan.Streams() {
		for _, consumer := range stream.Consumers {
			sub := stream.Subscription
			sub.WarmupNum = consumer.WarmupNum
			requests = append(requests, datasource.SubscriptionRequest{Subscription: sub, Consumer: consumer.Name, Required: consumer.Required, MaxAgeMS: consumer.MaxAgeMS})
		}
	}
	return requests
}
