package strat

import (
	"strconv"

	"github.com/banbox/banbot/orm"
)

func lockInfoJobsWrite(state *State) {
	if state == nil || state == legacyState {
		lockInfoJobs.Lock()
		return
	}
	state.infoJobsMu.Lock()
	state.infoSnapshotDirty.Store(true)
}

func unlockInfoJobsWrite(state *State) {
	if state != nil && state.derivedRegistry.Load() != nil {
		state.derivedDirty.Store(true)
	}
	if state == nil || state == legacyState {
		lockInfoJobs.Unlock()
		return
	}
	state.infoJobsMu.Unlock()
}

func lockInfoJobsReadForState(state *State) {
	if state == nil || state == legacyState {
		lockInfoJobs.Lock()
		return
	}
	state.infoJobsMu.RLock()
}

func unlockInfoJobsReadForState(state *State) {
	if state == nil || state == legacyState {
		lockInfoJobs.Unlock()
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

func canonicalDataSubSymbol(symbols *orm.SymbolState, exs *orm.ExSymbol) *orm.ExSymbol {
	if exs == nil {
		return nil
	}
	if symbols == nil {
		if exs.ID <= 0 && exs.Exchange != "" && exs.Market != "" && exs.Symbol != "" {
			if resolved := orm.GetExSymbol2(exs.Exchange, exs.Market, exs.Symbol); resolved != nil {
				return resolved
			}
		}
		return exs
	}
	canonical := symbols.GetExSymbol2(exs.Exchange, exs.Market, exs.Symbol)
	if canonical == nil || (exs.ID > 0 && canonical.ID != exs.ID) {
		return nil
	}
	return canonical
}

// CollectDataSubsWithSymbolState resolves pair-info symbols from the supplied state.
func CollectDataSubsWithSymbolState(symbols *orm.SymbolState, job *StratJob) []*DataSub {
	if job == nil || job.Strat == nil {
		return nil
	}
	var out []*DataSub
	if job.Strat.OnPairInfos != nil {
		for _, sub := range job.Strat.OnPairInfos(job) {
			if sub == nil {
				continue
			}
			exs := canonicalDataSubSymbol(symbols, job.Symbol)
			if sub.Pair != "" && sub.Pair != "_cur_" {
				if job.Symbol != nil {
					if symbols == nil {
						exs = orm.GetExSymbol2(job.Symbol.Exchange, job.Symbol.Market, sub.Pair)
					} else {
						exs = symbols.GetExSymbol2(job.Symbol.Exchange, job.Symbol.Market, sub.Pair)
					}
				} else {
					if symbols == nil {
						exs, _ = orm.GetExSymbolCur(sub.Pair)
					} else {
						exs, _ = symbols.GetExSymbolCur(sub.Pair)
					}
				}
				if exs == nil {
					continue
				}
			}
			if symbols != nil && exs == nil {
				continue
			}
			out = append(out, &DataSub{
				Source:       orm.SeriesSourceKline,
				ExSymbol:     exs,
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
				if job.Symbol == nil {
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
			exs := sub.ExSymbol
			if exs == nil {
				exs = job.Symbol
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
				ExSymbol:     exs,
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
				if sub.Source == orm.SeriesSourceKline && sub.ExSymbol != nil {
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

// CollectKlineSubFields returns the projection needed by every strategy that
// consumes the same K-line stream. The default fields keep the primary OnBar
// path valid, while side-input subscriptions may extend the projection.
func CollectKlineSubFields(sid int32, tf string) []string {
	return CollectKlineSubFieldsWithSymbolState(nil, sid, tf)
}

// CollectKlineSubFieldsWithSymbolState collects fields using the supplied symbol state.
func CollectKlineSubFieldsWithSymbolState(symbols *orm.SymbolState, sid int32, tf string) []string {
	return legacyStateView().CollectKlineSubFields(symbols, sid, tf)
}

// CollectKlineSubFields collects the projection required by jobs owned by
// this state. Explicit runtimes never inspect the package-level AccInfoJobs
// registry, so two runtimes can subscribe to different extension columns for
// the same symbol and timeframe.
func (s *State) CollectKlineSubFields(symbols *orm.SymbolState, sid int32, tf string) []string {
	return append([]string(nil), s.KlineSubFieldsShared(symbols, sid, tf)...)
}

// klineFieldKey identifies one memoized K-line projection.
type klineFieldKey struct {
	symbols *orm.SymbolState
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
func (s *State) KlineSubFieldsShared(symbols *orm.SymbolState, sid int32, tf string) []string {
	if s == nil {
		return defaultKlineFieldsShared
	}
	if s != legacyState && symbols == nil {
		symbols = s.Symbols
	}
	var jobsByAccount map[string]map[string]map[string]*StratJob
	if s == legacyState {
		lockInfoJobs.Lock()
		jobsByAccount = s.accInfoJobs
	} else {
		s.infoJobsMu.RLock()
		jobsByAccount = s.accInfoJobs
	}
	hasInfoJobs := false
	for _, accJobs := range jobsByAccount {
		if len(accJobs) > 0 {
			hasInfoJobs = true
			break
		}
	}
	if !hasInfoJobs {
		if s == legacyState {
			lockInfoJobs.Unlock()
		} else {
			s.infoJobsMu.RUnlock()
		}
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
	if s == legacyState {
		lockInfoJobs.Unlock()
	} else {
		s.infoJobsMu.RUnlock()
	}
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
			if sub == nil || sub.ExSymbol == nil || sub.ExSymbol.ID != sid || sub.TimeFrame != tf ||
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
