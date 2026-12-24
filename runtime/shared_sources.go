package runtime

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	datalive "github.com/banbox/banbot/data/live"
	datasource "github.com/banbox/banbot/data/source"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/runner"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
)

type factorLiveSourceSink struct {
	runtime          *Runtime
	engine           *runner.Live
	cfg              runner.Config
	mapper           func(*orm.DataSeries, int64) (fstore.VersionRecord, error)
	fail             func(error)
	streams          map[string]bool
	warmupThrough    map[orm.StreamKey]int64
	rememberRevision func(*orm.DataSeries, fstore.VersionRecord)
	mappings         preparedSeriesMappings
	gridOnce         sync.Once
	grid             fcore.GridClock
}

// closesDecisionGrid reports whether a bar of the decision timeframe ends at t on the strategy's decision grid
// (the calendar's bar ends on a session market, UTC multiples around the clock).
func (s *factorLiveSourceSink) closesDecisionGrid(t int64) bool {
	s.gridOnce.Do(func() { s.grid = s.cfg.GridClock() })
	return s.grid.IsGrid(t)
}

func (s *factorLiveSourceSink) observeAt(sub *series.DataSub, rows []*orm.DataSeries, received int64) ([]int64, error) {
	if !s.streams[sub.Source+"/"+sub.TimeFrame] {
		return nil, nil
	}
	grids := map[int64]bool{}
	for _, raw := range rows {
		funding := sub.Source == s.cfg.FundingSource && s.engine.HasFundingSID(raw.Sid)
		if !s.engine.HasSID(raw.Sid) && !funding {
			continue
		}
		series := *raw
		record, err := s.mapRecord(&series, received)
		if err == nil {
			err = s.engine.Observe(s.runtime.Context(), record)
		}
		if s.runtime.tolerates(err, "observe") {
			continue
		}
		if err != nil {
			s.fail(err)
			return nil, err
		}
		if s.rememberRevision != nil {
			s.rememberRevision(raw, record)
		}
		if s.engine.HasSID(raw.Sid) && raw.Closed && raw.EndMS > s.warmupThrough[sub.Key()] && s.closesDecisionGrid(raw.EndMS) && received < raw.EndMS+s.cfg.ExpiryMS {
			grids[raw.EndMS] = true
		}
	}
	ordered := make([]int64, 0, len(grids))
	for grid := range grids {
		ordered = append(ordered, grid)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	return ordered, nil
}
func (s *factorLiveSourceSink) flushAt(grids []int64, received int64) error {
	for _, grid := range grids {
		err := s.engine.FlushAt(s.runtime.Context(), grid, received)
		if err == nil {
			err = s.roundDone()
		} else if s.runtime.tolerates(err, "decision") {
			continue
		}
		if err != nil {
			s.fail(err)
			return err
		}
	}
	return nil
}

// CompileFactorLivePlan collects factor, execution, funding and TS needs
// into one normalized plan before installing any source or warming a feeder.
func (r *Runtime) factorLiveRequests(engine *runner.Live, cfg runner.Config) ([]datasource.SubscriptionRequest, error) {
	if r == nil || engine == nil || r.Catalog == nil || r.Symbols == nil || r.Clock == nil || cfg.DecisionInterval <= 0 {
		return nil, errors.New("runtime: complete factor realtime source composition required")
	}
	type scopedInput struct {
		input    fcore.InputSpec
		sids     []int32
		consumer string
	}
	baseDataSIDs := append(append([]int32(nil), cfg.Snapshot.Universe.Investable...), cfg.Snapshot.Universe.Reference...)
	sort.Slice(baseDataSIDs, func(i, j int) bool { return baseDataSIDs[i] < baseDataSIDs[j] })
	var inputs []scopedInput
	for _, input := range engine.ScopedInputs() {
		sids := make([]int32, 0, len(baseDataSIDs)+len(input.RefSymbols))
		if input.AllAssets {
			sids = append(sids, baseDataSIDs...)
		}
		for _, sym := range input.RefSymbols {
			refSID, ok := cfg.Snapshot.ResolveSymbolSID(sym)
			if !ok {
				return nil, fmt.Errorf("runtime: factor live reference symbol %q missing from SIDMap", sym)
			}
			sids = append(sids, refSID)
		}
		sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
		dedup := sids[:0]
		for _, sid := range sids {
			if len(dedup) == 0 || dedup[len(dedup)-1] != sid {
				dedup = append(dedup, sid)
			}
		}
		inputs = append(inputs, scopedInput{input.InputSpec, dedup, "factor:" + cfg.StrategyID})
	}
	inputs = append(inputs, scopedInput{fcore.InputSpec{Source: cfg.Prices.Source, TimeFrame: cfg.Prices.TimeFrame, Fields: []string{cfg.Prices.Field}}, engine.ExecutionSIDs(), "execution-price:" + cfg.StrategyID})
	if cfg.Manifest.Costs.FundingPolicy == "required-stream" && !engine.ExecutionOwnsFunding() {
		inputs = append(inputs, scopedInput{fcore.InputSpec{Source: cfg.FundingSource, TimeFrame: "event", Fields: []string{"rate", "mark", "account_amount", "settlement_id"}}, engine.FundingSIDs(), "execution-funding:" + cfg.StrategyID})
	}
	var requests []datasource.SubscriptionRequest
	for _, scope := range inputs {
		input := scope.input
		if input.Source != orm.SeriesSourceKline {
			source := r.Catalog.GetDataSource(input.Source)
			if source == nil || source.Info() == nil {
				return nil, fmt.Errorf("runtime: factor live source %s is not registered", input.Source)
			}
			if source.Info().TimeFrame != input.TimeFrame {
				return nil, fmt.Errorf("runtime: factor live source timeframe mismatch: %s", input.Source)
			}
		}
		for _, sid := range scope.sids {
			symbol := r.Symbols.BySID(sid)
			accountFunding := input.Source == cfg.FundingSource && engine.HasFundingSID(sid)
			if symbol == nil || !accountFunding && cfg.Snapshot.SIDMap[sid] != symbol.Symbol {
				return nil, fmt.Errorf("runtime: factor live SID %d identity mismatch", sid)
			}
			requests = append(requests, datasource.SubscriptionRequest{Subscription: datasource.Subscription{Source: input.Source, TimeFrame: input.TimeFrame, Ins: symbol, WarmupNum: input.WarmupLength, Fields: input.Fields}, Consumer: scope.consumer, Required: true, MaxAgeMS: input.MaxAge})
		}
	}
	for _, ts := range r.FactorTSSubscriptions() {
		if ts == nil || ts.Ins == nil {
			return nil, errors.New("runtime: TS live subscription requires symbol")
		}
		symbol := r.Symbols.BySID(ts.Ins.ID)
		if symbol == nil || symbol != ts.Ins && !symbol.SameFacts(ts.Ins) {
			return nil, fmt.Errorf("runtime: TS live SID %d identity mismatch", ts.Ins.ID)
		}
		requests = append(requests, datasource.SubscriptionRequest{Subscription: *ts, Consumer: "time-series", Required: true})
	}
	return requests, nil
}

// SubscribeFactorLive installs the complete compiled kline/side-source plan.
// The runtime owns its stop and join phases and receives source failures.
func (r *Runtime) CompileFactorLivePlan(engine *runner.Live, cfg runner.Config) (*datasource.SubscriptionPlan, error) {
	return r.CompileFactorsLivePlan([]*runner.Live{engine}, []runner.Config{cfg})
}

func (r *Runtime) CompileFactorsLivePlan(engines []*runner.Live, cfgs []runner.Config) (*datasource.SubscriptionPlan, error) {
	if r == nil || len(engines) == 0 || len(engines) != len(cfgs) {
		return nil, errors.New("runtime: aligned factor realtime consumers required")
	}
	var requests []datasource.SubscriptionRequest
	strict := false
	for i, engine := range engines {
		items, err := r.factorLiveRequests(engine, cfgs[i])
		if err != nil {
			return nil, err
		}
		requests = append(requests, items...)
		strict = strict || cfgs[i].Mode == runner.Trade
	}
	namespace := r.ID
	if r.Storage != nil && r.Storage.Identity() != "" {
		namespace = r.Storage.Identity()
	}
	now := r.Clock.TimeMS()
	options := r.sourcePlanOptions
	if options.Namespace != "" {
		namespace += "/namespace/" + options.Namespace
	}
	options.Namespace = namespace
	options.AnchorMS, options.EndMS, options.RequireManagedLive = now, now, strict
	return r.Catalog.CompileSubscriptionPlan(r.Context(), requests, options)
}

func (r *Runtime) SubscribeFactorLive(provider *datalive.LiveProvider, engine *runner.Live, cfg runner.Config, mapper func(*orm.DataSeries, int64) (fstore.VersionRecord, error)) (<-chan error, error) {
	return r.SubscribeFactorsLive(provider, []*runner.Live{engine}, []runner.Config{cfg}, []func(*orm.DataSeries, int64) (fstore.VersionRecord, error){mapper})
}

type factorsLiveSourceSink struct {
	runtime   *Runtime
	consumers []*factorLiveSourceSink
	skipTS    bool
	tsEmit    func(*orm.Subscription, []*orm.DataSeries, int64) error
}

func (s *factorsLiveSourceSink) WarmupReady(anchorMS int64) error {
	if trader := s.runtime.factorTSTrader; trader != nil && !s.skipTS {
		if err := trader.FlushDerived(anchorMS, false); err != nil {
			return err
		}
	}
	for _, consumer := range s.consumers {
		if err := consumer.engine.ValidateWarmup(anchorMS); err != nil {
			return fmt.Errorf("runtime: factor %s warmup readiness: %w", consumer.cfg.StrategyID, err)
		}
	}
	return nil
}

func (s *factorsLiveSourceSink) Warmup(sub *series.DataSub, rows []*orm.DataRecord) error {
	return s.WarmupSeries(sub, sourceRecordSeries(sub, rows, true))
}

func sourceRecordSeries(sub *orm.Subscription, rows []*orm.DataRecord, warm bool) []*orm.DataSeries {
	result := make([]*orm.DataSeries, len(rows))
	if sub == nil {
		return result
	}
	for i, raw := range rows {
		if raw != nil {
			result[i] = &orm.DataSeries{Source: sub.Source, Sid: raw.Sid, TimeMS: raw.TimeMS, EndMS: raw.EndMS, TimeFrame: sub.TimeFrame, Closed: raw.Closed, Values: raw.Values, Ins: sub.Ins, IsWarmUp: warm}
		}
	}
	return result
}

func (s *factorsLiveSourceSink) WarmupSeries(sub *series.DataSub, rows []*orm.DataSeries) error {
	if sub == nil || sub.Ins == nil {
		return errors.New("runtime: invalid shared warmup subscription")
	}
	if !s.runtime.EnterCallback() {
		return errors.New("runtime: shared source intake stopped")
	}
	defer s.runtime.LeaveCallback()
	received := s.runtime.Clock.TimeMS()
	for _, consumer := range s.consumers {
		if !consumer.engine.HasSID(sub.Ins.ID) {
			continue
		}
		for _, input := range consumer.engine.Inputs() {
			if input.Source != sub.Source || input.TimeFrame != sub.TimeFrame || input.WarmupLength == 0 {
				continue
			}
			start := max(0, len(rows)-input.WarmupLength)
			for _, raw := range rows[start:] {
				if raw == nil || raw.Sid != sub.Ins.ID {
					return errors.New("runtime: source emitted foreign or nil warmup row")
				}
				series := *raw
				series.IsWarmUp = true
				record, err := consumer.mapper(&series, received)
				if err == nil && (record.IngestedAt != received || record.AvailableAt > received || record.EventTime > received) {
					err = errors.New("runtime: factor warmup invalid publication/reception time")
				}
				if err == nil {
					err = consumer.engine.Warmup(s.runtime.Context(), record)
				}
				if err != nil {
					return err
				}
				if consumer.rememberRevision != nil {
					consumer.rememberRevision(raw, record)
				}
				if consumer.warmupThrough == nil {
					consumer.warmupThrough = make(map[orm.StreamKey]int64)
				}
				consumer.warmupThrough[sub.Key()] = max(consumer.warmupThrough[sub.Key()], raw.EndMS)
			}
		}
	}
	if !s.skipTS {
		for _, raw := range rows {
			if err := s.runtime.feedFactorTS(raw); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *factorsLiveSourceSink) Emit(sub *series.DataSub, rows []*orm.DataRecord) error {
	return s.EmitSeries(sub, sourceRecordSeries(sub, rows, false))
}

func (s *factorsLiveSourceSink) EmitSeries(sub *series.DataSub, rows []*orm.DataSeries) error {
	if sub == nil || sub.Ins == nil {
		return errors.New("runtime: invalid shared live source subscription")
	}
	if !s.runtime.EnterCallback() {
		return errors.New("runtime: shared source intake stopped")
	}
	defer s.runtime.LeaveCallback()
	for _, raw := range rows {
		if raw == nil || raw.Sid != sub.Ins.ID {
			return errors.New("runtime: source emitted foreign or nil row")
		}
	}
	grids := make([][]int64, len(s.consumers))
	received := s.runtime.Clock.TimeMS()
	for i, consumer := range s.consumers {
		var err error
		grids[i], err = consumer.observeAt(sub, rows, received)
		if err != nil {
			return err
		}
	}
	if s.tsEmit != nil {
		if err := s.tsEmit(sub, rows, received); err != nil {
			return err
		}
	} else if !s.skipTS {
		for _, raw := range rows {
			if err := s.runtime.feedFactorTS(raw); err != nil {
				return err
			}
		}
	}
	for i, consumer := range s.consumers {
		if err := consumer.flushAt(grids[i], received); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) SubscribeFactorsLive(provider *datalive.LiveProvider, engines []*runner.Live, cfgs []runner.Config, mappers []func(*orm.DataSeries, int64) (fstore.VersionRecord, error)) (<-chan error, error) {
	installation, err := r.InstallFactorsLive(provider, engines, cfgs, mappers)
	if err != nil {
		return nil, err
	}
	return installation.Errors(), nil
}
