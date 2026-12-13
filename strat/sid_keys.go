package strat

import (
	"cmp"
	"iter"
	"maps"
	"slices"

	"github.com/banbox/banbot/colls"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg/errs"

	ta "github.com/banbox/banta"
)

// EnvKey identifies one data view of one instrument: the key of the BarEnv and job registries. Sid is the
// instrument (orm.Instrument.ID); one symbol listed by two markets is two sids with separate views and jobs.
type EnvKey struct {
	Sid int32
	TF  string
}

// Key returns the EnvKey of an instrument and timeframe.
func Key(ins *orm.Instrument, tf string) EnvKey {
	if ins == nil {
		return EnvKey{TF: tf}
	}
	return EnvKey{Sid: ins.ID, TF: tf}
}

// symbolLabel names a sid for ordering and logs: the symbol of its instrument, "" when unknown.
func (s *State) symbolLabel(sid int32) string {
	if s == nil || s.Symbols == nil {
		return ""
	}
	if ins := s.Symbols.BySID(sid); ins != nil {
		return ins.Symbol
	}
	return ""
}

// orderedEnvKeys iterates the keys of an EnvKey registry. With ordered=false the order is the map's; otherwise it
// is the legacy "symbol_tf" string order (then sid), so a back-test over one market visits jobs exactly as it did
// when the registries were keyed by that string.
func orderedEnvKeys[V any](s *State, items map[EnvKey]V, ordered bool) iter.Seq[EnvKey] {
	if !ordered {
		return maps.Keys(items)
	}
	type labeled struct {
		label string
		key   EnvKey
	}
	list := make([]labeled, 0, len(items))
	for key := range items {
		list = append(list, labeled{label: s.symbolLabel(key.Sid) + "_" + key.TF, key: key})
	}
	slices.SortFunc(list, func(a, b labeled) int {
		if c := cmp.Compare(a.label, b.label); c != 0 {
			return c
		}
		return cmp.Compare(a.key.Sid, b.key.Sid)
	})
	return func(yield func(EnvKey) bool) {
		for _, item := range list {
			if !yield(item.key) {
				return
			}
		}
	}
}

// sortedEnvKeys is orderedEnvKeys(…, true) as a slice.
func sortedEnvKeys[V any](s *State, items map[EnvKey]V) []EnvKey {
	return slices.Collect(orderedEnvKeys(s, items, true))
}

// OrderedSids returns the sids of a registry in the legacy symbol order (then sid).
func orderedSids[V any](s *State, items map[int32]V, ordered bool) iter.Seq[int32] {
	if !ordered {
		return maps.Keys(items)
	}
	keys := colls.KeysOfMap(items)
	slices.SortFunc(keys, func(a, b int32) int {
		if c := cmp.Compare(s.symbolLabel(a), s.symbolLabel(b)); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	return slices.Values(keys)
}

// JobKey is the key of a side-input job inside one subscription: the strategy, the instrument it runs and its
// primary timeframe (one reference stream can feed jobs of a strategy at several timeframes).
type JobKey struct {
	Strat string
	Sid   int32
	TF    string
}

func orderedJobKeys[V any](s *State, items map[JobKey]V, ordered bool) iter.Seq[JobKey] {
	if !ordered {
		return maps.Keys(items)
	}
	type labeled struct {
		label string
		key   JobKey
	}
	list := make([]labeled, 0, len(items))
	for key := range items {
		list = append(list, labeled{label: key.Strat + "_" + s.symbolLabel(key.Sid), key: key})
	}
	slices.SortFunc(list, func(a, b labeled) int {
		if c := cmp.Compare(a.label, b.label); c != 0 {
			return c
		}
		if c := cmp.Compare(a.key.Sid, b.key.Sid); c != 0 {
			return c
		}
		return cmp.Compare(a.key.TF, b.key.TF)
	})
	return func(yield func(JobKey) bool) {
		for _, item := range list {
			if !yield(item.key) {
				return
			}
		}
	}
}

// JobKey returns the key of the job inside a side-input subscription.
func (j *StratJob) JobKey() JobKey {
	key := JobKey{}
	if j == nil {
		return key
	}
	if j.Strat != nil {
		key.Strat = j.Strat.Name
	}
	if j.Ins != nil {
		key.Sid = j.Ins.ID
	}
	key.TF = j.TimeFrame
	return key
}

// String names the key for logs: `symbol_tf`.
func (k EnvKey) String(s *State) string {
	return s.symbolLabel(k.Sid) + "_" + k.TF
}

// marketLabel returns the label of an instrument's market, "" when no market serves it.
func (s *State) marketLabel(ins *orm.Instrument) string {
	if market := s.marketOf(ins); market != nil {
		return market.Label
	}
	return ""
}

// pairName writes an instrument as a pair name for strategy callbacks and logs: the plain symbol, or
// `label@symbol` when more than one market of the runtime lists that symbol.
func (s *State) pairName(ins *orm.Instrument) string {
	if ins == nil {
		return ""
	}
	if s != nil && s.Symbols != nil {
		return s.Symbols.PairName(ins)
	}
	return ins.Symbol
}

// pairNameOf is pairName for a sid ("" for an unknown sid).
func (s *State) pairNameOf(sid int32) string {
	if s == nil || s.Symbols == nil {
		return ""
	}
	return s.pairName(s.Symbols.BySID(sid))
}

// quotePrefs lists the quote currencies configured names prefer (see catalog.Catalog.MarketSymbol).
func (s *State) quotePrefs() []string {
	if s == nil || s.ConfigView() == nil {
		return nil
	}
	return s.ConfigView().QuoteCurrencies()
}

// resolveNames turns configured pair names into instruments (catalog.Catalog.ResolveNames); a catalog without
// markets looks each name up on its default venue.
func (s *State) resolveNames(symbols *catalog.Catalog, names, labels []string) ([]*orm.Instrument, *errs.Error) {
	if symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "symbol catalog is required to resolve pairs")
	}
	if symbols.Markets().Len() > 0 {
		return symbols.ResolveNames(names, labels, s.quotePrefs()...)
	}
	res := make([]*orm.Instrument, 0, len(names))
	for _, name := range names {
		ins, err := symbols.Lookup(name)
		if err != nil {
			return nil, err
		}
		res = append(res, ins)
	}
	return res, nil
}

// refInstrument resolves a pair name a strategy writes (WsSubs, PairSub) to an instrument. market optionally
// names the market label; without it the name is read in the market of the job's own instrument first, then in
// the runtime's other markets (an ambiguity there is an error that asks for the label).
func (s *State) refInstrument(self *orm.Instrument, name, market string) (*orm.Instrument, *errs.Error) {
	if s == nil || s.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "symbol catalog is required to resolve %s", name)
	}
	symbols := s.Symbols
	if label, plain := symbols.SplitPairName(name); label != "" {
		market, name = label, plain
	}
	if market != "" {
		return symbols.Lookup(name, market)
	}
	if self != nil {
		if mkt := symbols.MarketOf(self); mkt != nil {
			if ins, err := symbols.ResolveIn(mkt, name); err == nil {
				return ins, nil
			}
		}
		if ins := symbols.ResolveVenue(symbols.VenueOf(self), name); ins != nil {
			return ins, nil
		}
	}
	return symbols.Lookup(name)
}

// EnvSid returns the instrument id a BarEnv was created for (0 when it carries none).
func EnvSid(env *ta.BarEnv) int32 {
	if env == nil {
		return 0
	}
	if v, ok := env.Data.Load("sid"); ok {
		if sid, ok := v.(int64); ok {
			return int32(sid)
		}
	}
	return 0
}
