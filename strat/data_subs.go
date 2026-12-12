package strat

import (
	"strconv"

	"github.com/banbox/banbot/orm"
)

// The info-job lock helpers are no-ops for a nil state.
func lockInfoJobsWrite(state *State) {
	if state == nil {
		return
	}
	state.infoJobsMu.Lock()
	state.infoSnapshotDirty.Store(true)
	state.infoJobsVer.Add(1)
}

// InfoJobsVersion is a counter that changes whenever the registry of side-input jobs is written (jobs
// added, pruned or rebuilt); KlineSubFieldsShared results can only change when it does.
func (s *State) InfoJobsVersion() uint64 {
	if s == nil {
		return 0
	}
	return s.infoJobsVer.Load()
}

func unlockInfoJobsWrite(state *State) {
	if state != nil && state.derivedRegistry.Load() != nil {
		state.derivedDirty.Store(true)
	}
	if state == nil {
		return
	}
	state.infoJobsMu.Unlock()
}

func lockInfoJobsReadForState(state *State) {
	if state == nil {
		return
	}
	state.infoJobsMu.RLock()
}

func unlockInfoJobsReadForState(state *State) {
	if state == nil {
		return
	}
	state.infoJobsMu.RUnlock()
}

func DataSubKey(source string, sid int32, tf string) string {
	return (orm.StreamKey{Source: source, SID: sid, TimeFrame: tf}).String()
}

func ParseDataSubKey(key string) (string, int32, string, bool) {
	parsed, ok := orm.ParseStreamKey(key)
	return parsed.Source, parsed.SID, parsed.TimeFrame, ok
}
func CollectDataSubs(job *StratJob) []*DataSub {
	if job != nil && job.symbols != nil {
		return CollectDataSubsWithSymbolState(job.symbols, job)
	}
	return CollectDataSubsWithSymbolState(nil, job)
}

func canonicalDataSubSymbol(symbols *orm.Catalog, exs *orm.Instrument) *orm.Instrument {
	if exs == nil {
		return nil
	}
	if symbols == nil {
		// Without a symbol state there is no catalog to canonicalize against.
		return exs
	}
	canonical := symbols.Get(exs.Scope, exs.Symbol)
	if canonical == nil || (exs.ID > 0 && canonical.ID != exs.ID) {
		return nil
	}
	return canonical
}

// CollectDataSubsWithSymbolState resolves pair-info symbols from the supplied state.
func CollectDataSubsWithSymbolState(symbols *orm.Catalog, job *StratJob) []*DataSub {
	return collectDataSubs(symbols, job, nil)
}

// collectDataSubs is CollectDataSubsWithSymbolState; with fin it also returns the point-in-time fundamentals
// views of the same OnDataSubs call (see CollectFinSubs), which are not part of the feed subscriptions.
func collectDataSubs(symbols *orm.Catalog, job *StratJob, fin *[]*DataSub) []*DataSub {
	if job == nil || job.Strat == nil {
		return nil
	}
	var out []*DataSub
	if job.Strat.OnPairInfos != nil {
		for _, sub := range job.Strat.OnPairInfos(job) {
			if sub == nil {
				continue
			}
			exs := canonicalDataSubSymbol(symbols, job.Ins)
			if sub.Pair != "" && sub.Pair != "_cur_" {
				if symbols == nil {
					continue
				}
				var self *orm.Instrument
				if job.Ins != nil {
					self = job.Ins
				}
				exs = resolveRefInstrument(symbols, self, sub.Pair, sub.Market)
				if exs == nil {
					continue
				}
			}
			if symbols != nil && exs == nil {
				continue
			}
			out = append(out, &DataSub{
				Source:       orm.SeriesSourceKline,
				Ins:          exs,
				TimeFrame:    sub.TimeFrame,
				WarmupNum:    sub.WarmupNum,
				Fields:       orm.NormalizeSeriesFields(orm.SeriesSourceKline, nil),
				SeriesFields: nil,
			})
		}
	}
	if job.Strat.OnDataSubs != nil {
		var hidden []*DataSub
		for _, sub := range job.Strat.OnDataSubs(job) {
			if sub == nil {
				continue
			}
			if sub.Source == orm.SeriesSourceDerived {
				if job.Ins == nil {
					out = append(out, sub) // policy timeframe discovery has no trading symbol
					continue
				}
				bound, legs, err := job.ExpandDerivedSub(sub)
				if err != nil {
					panic(err)
				}
				out = append(out, bound)
				hidden = append(hidden, legs...)
				continue
			}
			if orm.IsFinSource(sub.Source) {
				// a point-in-time view has no feed
				if fin != nil {
					if bound := bindFinSub(symbols, job, sub); bound != nil {
						*fin = append(*fin, bound)
					}
				}
				continue
			}
			exs := sub.Ins
			if exs == nil {
				exs = job.Ins
			}
			exs = canonicalDataSubSymbol(symbols, exs)
			if exs == nil {
				continue
			}
			source := orm.NormalizeSeriesSource(sub.Source)
			seriesFields := orm.MergeSeriesFields(sub.SeriesFields)
			fields := orm.NormalizeSeriesFields(source, sub.Fields)
			// Explicit default/all projections must remain declarations until the
			// catalog expands the source schema before unioning subscriptions.
			if sub.Projection == orm.ProjectionDefault || sub.Projection == orm.ProjectionAll {
				fields = nil
			}
			if len(sub.SeriesFields) > 0 {
				if sub.Projection == "" || sub.Projection == orm.ProjectionSelected {
					fields = orm.MergeSeriesFields(fields, seriesFields)
				}
			}
			out = append(out, &DataSub{
				Source:       source,
				Ins:          exs,
				TimeFrame:    sub.TimeFrame,
				WarmupNum:    sub.WarmupNum,
				Fields:       fields,
				SeriesFields: seriesFields,
				Frequency:    sub.Frequency,
				Projection:   sub.Projection,
			})
		}
		if len(hidden) > 0 {
			kline := make(map[orm.StreamKey]*DataSub)
			for _, sub := range out {
				if sub.Source == orm.SeriesSourceKline && sub.Ins != nil {
					kline[sub.Key()] = sub
				}
			}
			for _, leg := range hidden {
				key := leg.Key()
				if sub := kline[key]; sub != nil {
					sub.WarmupNum = max(sub.WarmupNum, leg.WarmupNum)
					// Default and all projections retain their declaration;
					// the hidden selected projection adds explicit leg fields.
					if sub.Projection != orm.ProjectionDefault && sub.Projection != orm.ProjectionAll {
						sub.Fields = orm.MergeSeriesFields(sub.Fields, leg.Fields)
						continue
					}
					leg.Hidden = sub.Hidden
				}
				kline[key] = leg
				out = append(out, leg)
			}
		}
	}
	return out
}

// CollectKlineSubFields collects the projection required by jobs owned by
// this state, so two runtimes can subscribe to different extension columns
// for the same symbol and timeframe.
func (s *State) CollectKlineSubFields(symbols *orm.Catalog, sid int32, tf string) []string {
	return append([]string(nil), s.KlineSubFieldsShared(symbols, sid, tf)...)
}

// klineFieldKey identifies one memoized K-line projection.
type klineFieldKey struct {
	symbols *orm.Catalog
	sid     int32
	tf      string
}

// klineFieldEntry remembers the projection computed for an exact set of
// consuming jobs. The projection is recomputed whenever that set changes.
type klineFieldEntry struct {
	jobs   []*StratJob
	fields []string
}

var defaultKlineFieldsShared = orm.DefaultKlineFields()

// KlineSubFieldsShared is CollectKlineSubFields without the defensive copy:
// the returned slice is shared and must not be modified. The projection of a
// job set is memoized because deriving it calls the strategies' declarative
// OnPairInfos/OnDataSubs callbacks, which is far too costly to repeat for
// every bar; it is recomputed when the set of jobs reading the stream changes.
func (s *State) KlineSubFieldsShared(symbols *orm.Catalog, sid int32, tf string) []string {
	if s == nil {
		return defaultKlineFieldsShared
	}
	if symbols == nil {
		symbols = s.Symbols
	}
	s.infoJobsMu.RLock()
	jobsByAccount := s.accInfoJobs
	hasInfoJobs := false
	for _, accJobs := range jobsByAccount {
		if len(accJobs) > 0 {
			hasInfoJobs = true
			break
		}
	}
	if !hasInfoJobs {
		s.infoJobsMu.RUnlock()
		return defaultKlineFieldsShared
	}
	// The map lookups below use string(keyBuf), which does not allocate.
	var keyStack [48]byte
	keyBuf := append(keyStack[:0], orm.SeriesSourceKline...)
	keyBuf = append(keyBuf, ':')
	keyBuf = strconv.AppendInt(keyBuf, int64(sid), 10)
	keyBuf = append(keyBuf, ':')
	keyBuf = append(keyBuf, tf...)
	var jobStack [4]*StratJob
	jobs := jobStack[:0]
	for _, accJobs := range jobsByAccount {
		for _, job := range accJobs[string(keyBuf)] {
			dup := false
			for _, old := range jobs {
				if old == job {
					dup = true
					break
				}
			}
			if !dup {
				jobs = append(jobs, job)
			}
		}
	}
	s.infoJobsMu.RUnlock()
	if len(jobs) == 0 {
		return defaultKlineFieldsShared
	}
	ck := klineFieldKey{symbols: symbols, sid: sid, tf: tf}
	s.klineFieldMu.Lock()
	if ent := s.klineFieldCache[ck]; ent != nil && sameJobSet(ent.jobs, jobs) {
		fields := ent.fields
		s.klineFieldMu.Unlock()
		return fields
	}
	s.klineFieldMu.Unlock()
	fields := orm.NormalizeSeriesFields(orm.SeriesSourceKline, nil)
	for _, job := range jobs {
		for _, sub := range CollectDataSubsWithSymbolState(symbols, job) {
			if sub == nil || sub.Ins == nil || sub.Ins.ID != sid || sub.TimeFrame != tf ||
				orm.NormalizeSeriesSource(sub.Source) != orm.SeriesSourceKline {
				continue
			}
			fields = orm.MergeSeriesFields(fields, sub.Fields)
		}
	}
	s.klineFieldMu.Lock()
	if s.klineFieldCache == nil {
		s.klineFieldCache = make(map[klineFieldKey]*klineFieldEntry)
	}
	s.klineFieldCache[ck] = &klineFieldEntry{jobs: append([]*StratJob(nil), jobs...), fields: fields}
	s.klineFieldMu.Unlock()
	return fields
}

func sameJobSet(a, b []*StratJob) bool {
	if len(a) != len(b) {
		return false
	}
	for _, x := range b {
		found := false
		for _, y := range a {
			if x == y {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// resolveRefInstrument reads a pair name a strategy writes (PairSub) as an instrument: with a market label in that
// market, else in the market of self (the job's own instrument) first, then through the catalog (an ambiguity
// across the runtime's markets resolves to nothing: the strategy must pass the label). nil = unknown.
func resolveRefInstrument(symbols *orm.Catalog, self *orm.Instrument, name, market string) *orm.Instrument {
	if label, plain := symbols.SplitPairName(name); label != "" {
		market, name = label, plain
	}
	if market != "" {
		ins, _ := symbols.Lookup(name, market)
		return ins
	}
	if self != nil {
		if mkt := symbols.MarketOf(self); mkt != nil {
			if ins, err := symbols.ResolveIn(mkt, name); err == nil {
				return ins
			}
		}
		if ins := symbols.ResolveVenue(symbols.VenueOf(self), name); ins != nil {
			return ins
		}
	}
	ins, _ := symbols.Lookup(name)
	return ins
}
