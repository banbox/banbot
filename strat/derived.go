package strat

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/derive"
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
	Symbol        *orm.Instrument
	Legs          []*orm.Instrument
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
		Ins: &orm.Instrument{ID: decl.sid, Symbol: decl.spec.Name}, Derived: decl}
}

func (v JobFeeds) Derive(tf, expression string, aliases ...Legs) *DataSub {
	s := v.j
	spec := &derive.Spec{TimeFrame: tf, Outputs: []derive.Output{{Name: "value", Expr: expression}}}
	if len(aliases) > 0 {
		spec.Legs = make(map[string]derive.Leg)
		for _, group := range aliases {
			for name, symbol := range group {
				spec.Legs[name] = derive.Leg{Symbol: symbol}
			}
		}
	}
	host := s.host()
	if host == nil {
		return NewDeriveSub(spec)
	}
	key, err := json.Marshal(spec)
	if err != nil {
		panic(err)
	}
	return host.InlineDerived(string(key), spec)
}

// ExpandDerivedSub returns the runtime stream and the K-line dependencies.
// Inspection uses the same expansion with its frozen symbol catalog.
func (e JobEngine) ExpandDerivedSub(sub *DataSub) (*DataSub, []*DataSub, error) {
	s := e.job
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
		resolved[i] = derive.Leg{Symbol: exs.Symbol, Exchange: exs.Scope, Market: s.effectiveSymbols().MarketLabel(exs)}
		legs[i] = &DataSub{Source: orm.SeriesSourceKline, Ins: exs, TimeFrame: decl.spec.TimeFrame,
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
	first := bound.Legs[0]
	bound.Symbol = &orm.Instrument{ID: sid, Symbol: name, Scope: first.Scope, Asset: first.Asset, Kind: first.Kind, Inverse: first.Inverse}
	result := *sub
	result.TimeFrame, result.Ins, result.Derived = decl.spec.TimeFrame, bound.Symbol, bound
	return &result, legs, nil
}

func (s *StratJob) resolveDerivedLeg(leg derive.Leg) (*orm.Instrument, error) {
	exchange, market := s.refMarketContext()
	if leg.Exchange != "" && leg.Exchange != exchange {
		return nil, fmt.Errorf("derived leg %q requires exchange %q, current exchange is %q", leg.Symbol, leg.Exchange, exchange)
	}
	var exs *orm.Instrument
	symbols := s.effectiveSymbols()
	if leg.Market != "" && leg.Market != market {
		if symbols == nil {
			return nil, fmt.Errorf("derived leg %q requires a runtime catalog for market %q", leg.Symbol, leg.Market)
		}
		// another market type: an instrument of one of the runtime's markets, else of the job's venue
		if ref, _ := symbols.Lookup(leg.Symbol, leg.Market); ref != nil {
			exs = ref
		} else {
			exs = symbols.ResolveVenue(exchange, leg.Symbol)
		}
	} else {
		exs = s.resolveRefExSymbol(leg.Symbol, true)
	}
	if exs == nil || exs.ID <= 0 || leg.Market != "" && symbols.MarketLabel(exs) != leg.Market ||
		leg.Exchange != "" && !symbols.OnVenue(exs, leg.Exchange) && exs.Scope != leg.Exchange {
		return nil, fmt.Errorf("cannot resolve derived leg %q (exchange %q, market %q)", leg.Symbol, leg.Exchange, leg.Market)
	}
	return exs, nil
}

// HiddenDataSub reports whether a K-line was requested only for evaluation.
func (e JobEngine) HiddenDataSub(key string) bool {
	s := e.job
	view := s.derivedSubs.Load()
	return view != nil && view.hidden[key]
}

func (e JobEngine) HasDerivedSubscriptions() bool { s := e.job; return s.derivedSubs.Load() != nil }

// InlineDerivedCache keeps the compiled declarations of inline DeriveSub expressions, one per expression key; an
// engine holds one per runtime so that every job of the runtime shares the compiled program.
type InlineDerivedCache struct {
	mu       sync.Mutex
	programs map[string]*derivedDeclaration
}

// Reset forgets every compiled declaration.
func (c *InlineDerivedCache) Reset() {
	c.mu.Lock()
	c.programs = nil
	c.mu.Unlock()
}

// Subscription returns the subscription of the expression with key, compiling it on first use.
func (c *InlineDerivedCache) Subscription(key string, spec *derive.Spec) *DataSub {
	c.mu.Lock()
	defer c.mu.Unlock()
	decl := c.programs[key]
	if decl == nil {
		decl = newDerivedDeclaration(spec)
		if c.programs == nil {
			c.programs = make(map[string]*derivedDeclaration)
		}
		c.programs[key] = decl
	}
	return decl.subscription()
}

// SetDerived resolves the derived streams of a job's subscriptions and publishes them on the job. It reports
// whether the job has any derived stream.
func (e JobEngine) SetDerived(subs []*DataSub) (bool, error) {
	job := e.job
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
		return false, nil
	}
	if job.Strat.OnData == nil {
		return false, fmt.Errorf("%s: derived subscriptions require OnData", job.Strat.Name)
	}
	job.derivedSubs.Store(view)
	return true, nil
}

// DerivedSubs lists the derived streams the job consumes.
func (e JobEngine) DerivedSubs() []*DerivedSubscription {
	view := e.job.derivedSubs.Load()
	if view == nil {
		return nil
	}
	out := make([]*DerivedSubscription, 0, len(view.byDeclaration))
	for _, sub := range view.byDeclaration {
		out = append(out, sub)
	}
	return out
}
