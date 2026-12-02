package strat

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/derive"
	"github.com/banbox/banbot/orm"
)

type Legs map[string]string

type derivedDeclaration struct {
	spec    derive.Spec
	program *derive.Program
	id      string
	sid     int32
}

// DerivedSubscription is a compiled expression bound to catalog symbols.
type DerivedSubscription struct {
	Program       *derive.Program
	ID            string
	Stream        orm.StreamKey
	Symbol        *orm.ExSymbol
	Legs          []*orm.ExSymbol
	Fill          derive.FillPolicy
	WaitMS        int64
	declarationID string
}

type derivedJobSubs struct {
	byDeclaration map[string]*DerivedSubscription
	hidden        map[string]bool
}

type DerivedConsumer struct {
	Account string
	Job     *StratJob
}

type DerivedRegistration struct {
	Sub       *DerivedSubscription
	Consumers []DerivedConsumer
}

// DerivedRegistry is an immutable snapshot of registered job subscriptions.
type DerivedRegistry struct {
	Streams   []DerivedRegistration
	Collision string
}

func NewDeriveSub(spec *derive.Spec) *DataSub {
	return newDerivedDeclaration(spec).subscription()
}

func newDerivedDeclaration(spec *derive.Spec) *derivedDeclaration {
	program, err := derive.Compile(spec)
	if err != nil {
		panic(err)
	}
	id, sid := program.Identity(spec, nil)
	decl := &derivedDeclaration{spec: *spec, program: program, id: id, sid: sid}
	decl.spec.TimeFrame = strings.TrimSpace(spec.TimeFrame)
	return decl
}

func (decl *derivedDeclaration) subscription() *DataSub {
	return &DataSub{Source: orm.SeriesSourceDerived, TimeFrame: decl.spec.TimeFrame,
		ExSymbol: &orm.ExSymbol{ID: decl.sid, Symbol: decl.spec.Name}, Derived: decl}
}

func (s *StratJob) DeriveSub(tf, expression string, aliases ...Legs) *DataSub {
	spec := &derive.Spec{TimeFrame: tf, Outputs: []derive.Output{{Name: "value", Expr: expression}}}
	if len(aliases) > 0 {
		spec.Legs = make(map[string]derive.Leg)
		for _, group := range aliases {
			for name, symbol := range group {
				spec.Legs[name] = derive.Leg{Symbol: symbol}
			}
		}
	}
	if s == nil || s.strategyState == nil {
		return NewDeriveSub(spec)
	}
	key, err := json.Marshal(spec)
	if err != nil {
		panic(err)
	}
	return s.strategyState.inlineDerivedDeclaration(string(key), spec).subscription()
}

func (s *State) inlineDerivedDeclaration(key string, spec *derive.Spec) *derivedDeclaration {
	s.derivedCompilerMu.Lock()
	defer s.derivedCompilerMu.Unlock()
	if decl := s.derivedPrograms[key]; decl != nil {
		return decl
	}
	decl := newDerivedDeclaration(spec)
	if s.derivedPrograms == nil {
		s.derivedPrograms = make(map[string]*derivedDeclaration)
	}
	s.derivedPrograms[key] = decl
	return decl
}

// ExpandDerivedSub returns the runtime stream and the K-line dependencies.
// Inspection uses the same expansion with its frozen symbol catalog.
func (s *StratJob) ExpandDerivedSub(sub *DataSub) (*DataSub, []*DataSub, error) {
	decl, ok := sub.Derived.(*derivedDeclaration)
	if !ok {
		return nil, nil, fmt.Errorf("derived subscription requires NewDeriveSub or DeriveSub")
	}
	warmup := decl.program.Lookback() + 2
	if sub.WarmupNum < 0 || sub.WarmupNum > int(^uint(0)>>1)-warmup {
		return nil, nil, fmt.Errorf("invalid derived warmup %d", sub.WarmupNum)
	}
	bound := &DerivedSubscription{Program: decl.program, Fill: decl.spec.Fill, WaitMS: decl.spec.MaxWaitMS, declarationID: decl.id}
	resolved := make([]derive.Leg, decl.program.NumLegs())
	legs := make([]*DataSub, len(resolved))
	for i := range resolved {
		leg := decl.program.Leg(i)
		exs, err := s.resolveDerivedLeg(leg)
		if err != nil {
			return nil, nil, err
		}
		bound.Legs = append(bound.Legs, exs)
		resolved[i] = derive.Leg{Symbol: exs.Symbol, Exchange: exs.Exchange, Market: exs.Market}
		legs[i] = &DataSub{Source: orm.SeriesSourceKline, ExSymbol: exs, TimeFrame: decl.spec.TimeFrame,
			WarmupNum: sub.WarmupNum + warmup, Hidden: true,
			Fields: orm.MergeSeriesFields(orm.DefaultKlineFields(), decl.program.Fields(i))}
		if _, err := orm.NormalizeSubscription(*legs[i]); err != nil {
			return nil, nil, err
		}
	}
	id, sid := decl.program.Identity(&decl.spec, resolved)
	bound.ID = id
	bound.Stream = orm.StreamKey{Source: orm.SeriesSourceDerived, SID: sid, TimeFrame: decl.spec.TimeFrame}
	name := decl.spec.Name
	if name == "" {
		name = "derived-" + id[:12]
	}
	bound.Symbol = &orm.ExSymbol{ID: sid, Symbol: name, Exchange: resolved[0].Exchange, Market: resolved[0].Market}
	result := *sub
	result.TimeFrame, result.ExSymbol, result.Derived = decl.spec.TimeFrame, bound.Symbol, bound
	return &result, legs, nil
}

func (s *StratJob) resolveDerivedLeg(leg derive.Leg) (*orm.ExSymbol, error) {
	exchange, market, _, _ := s.refMarketContext()
	if leg.Exchange != "" && leg.Exchange != exchange {
		return nil, fmt.Errorf("derived leg %q requires exchange %q, current exchange is %q", leg.Symbol, leg.Exchange, exchange)
	}
	var exs *orm.ExSymbol
	symbols := s.effectiveSymbols()
	if leg.Market != "" && leg.Market != market {
		if symbols == nil {
			return nil, fmt.Errorf("derived leg %q requires a runtime catalog for market %q", leg.Symbol, leg.Market)
		}
		for _, extra := range symbols.ExtraMarkets() {
			if extra == leg.Market {
				exs = symbols.GetExSymbol2(exchange, leg.Market, leg.Symbol)
				if exs == nil && strings.Contains(leg.Symbol, "/") {
					exs = s.resolveRefExSymbol(leg.Symbol, true)
				}
				break
			}
		}
	} else {
		exs = s.resolveRefExSymbol(leg.Symbol, true)
	}
	if exs == nil || exs.ID <= 0 || leg.Market != "" && exs.Market != leg.Market ||
		leg.Exchange != "" && exs.Exchange != leg.Exchange {
		return nil, fmt.Errorf("cannot resolve derived leg %q (exchange %q, market %q)", leg.Symbol, leg.Exchange, leg.Market)
	}
	return exs, nil
}

// HiddenDataSub reports whether a K-line was requested only for evaluation.
func (s *StratJob) HiddenDataSub(key string) bool {
	view := s.derivedSubs.Load()
	return view != nil && view.hidden[key]
}

func (s *StratJob) HasDerivedSubscriptions() bool { return s.derivedSubs.Load() != nil }

func (s *State) removeDerivedJob(account string, job *StratJob) {
	if job.derivedSubs.Load() == nil {
		return
	}
	lockInfoJobsWrite(s)
	defer unlockInfoJobsWrite(s)
	for key, jobs := range s.accInfoJobs[account] {
		if !strings.HasPrefix(key, orm.SeriesSourceDerived+":") && !job.HiddenDataSub(key) {
			continue
		}
		for name, registered := range jobs {
			if registered == job {
				delete(jobs, name)
			}
		}
		if len(jobs) == 0 {
			delete(s.accInfoJobs[account], key)
		}
	}
}

// ConfigureDerivedJob registers resolved derived streams for an externally bound job.
func (s *State) ConfigureDerivedJob(account, jobKey string, job *StratJob, subs []*DataSub) error {
	view := &derivedJobSubs{make(map[string]*DerivedSubscription), make(map[string]bool)}
	for _, sub := range subs {
		if sub == nil {
			continue
		}
		if sub.Hidden {
			view.hidden[sub.Key().String()] = true
		}
		if bound, ok := sub.Derived.(*DerivedSubscription); ok {
			view.byDeclaration[bound.declarationID] = bound
		}
	}
	if len(view.byDeclaration) == 0 {
		return nil
	}
	if job.Strat.OnData == nil {
		return fmt.Errorf("%s: derived subscriptions require OnData", job.Strat.Name)
	}
	lockInfoJobsWrite(s)
	defer unlockInfoJobsWrite(s)
	job.derivedSubs.Store(view)
	s.derivedDirty.Store(true)
	infos := s.infoJobsLocked(account)
	for _, sub := range view.byDeclaration {
		key := sub.Stream.String()
		if infos[key] == nil {
			infos[key] = make(map[string]*StratJob)
		}
		infos[key][jobKey] = job
	}
	return nil
}

func (s *State) DerivedSubscriptions() *DerivedRegistry {
	if s == nil {
		return nil
	}
	if s.derivedDirty.Load() {
		if s == legacyState {
			lockInfoJobs.Lock()
			s.rebuildDerivedRegistryLocked()
			lockInfoJobs.Unlock()
		} else {
			s.infoJobsMu.Lock()
			s.rebuildDerivedRegistryLocked()
			s.infoJobsMu.Unlock()
		}
	}
	return s.derivedRegistry.Load()
}

func LegacyDerivedSubscriptions() *DerivedRegistry {
	return legacyState.DerivedSubscriptions()
}

func (s *State) rebuildDerivedRegistryLocked() {
	if !s.derivedDirty.Load() {
		return
	}
	registry := &DerivedRegistry{}
	bySID := make(map[int32]int)
	for _, account := range sortedMapKeys(s.accInfoJobs) {
		for key, jobs := range s.accInfoJobs[account] {
			if !strings.HasPrefix(key, orm.SeriesSourceDerived+":") {
				continue
			}
			for _, name := range sortedMapKeys(jobs) {
				job := jobs[name]
				view := job.derivedSubs.Load()
				if view == nil {
					continue
				}
				for _, sub := range view.byDeclaration {
					if sub.Stream.String() != key {
						continue
					}
					i, ok := bySID[sub.Stream.SID]
					if !ok {
						i = len(registry.Streams)
						bySID[sub.Stream.SID] = i
						registry.Streams = append(registry.Streams, DerivedRegistration{Sub: sub})
					} else if registry.Streams[i].Sub.ID != sub.ID {
						registry.Collision = fmt.Sprintf("derived SID %d collides for %s and %s", sub.Stream.SID, registry.Streams[i].Sub.ID, sub.ID)
						continue
					}
					items := &registry.Streams[i].Consumers
					consumer := DerivedConsumer{account, job}
					if len(*items) == 0 || (*items)[len(*items)-1] != consumer {
						*items = append(*items, consumer)
					}
				}
			}
		}
	}
	if len(registry.Streams) == 0 {
		registry = nil
	} else {
		sort.Slice(registry.Streams, func(i, j int) bool { return registry.Streams[i].Sub.ID < registry.Streams[j].Sub.ID })
	}
	s.derivedRegistry.Store(registry)
	s.derivedDirty.Store(false)
}
