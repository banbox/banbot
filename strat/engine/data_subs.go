package engine

import (
	"strconv"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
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

// CollectKlineSubFields collects the projection required by jobs owned by
// this state, so two runtimes can subscribe to different extension columns
// for the same symbol and timeframe.
func (s *State) CollectKlineSubFields(symbols *catalog.Catalog, sid int32, tf string) []string {
	return append([]string(nil), s.KlineSubFieldsShared(symbols, sid, tf)...)
}

// klineFieldKey identifies one memoized K-line projection.
type klineFieldKey struct {
	symbols *catalog.Catalog
	sid     int32
	tf      string
}

// klineFieldEntry remembers the projection computed for an exact set of
// consuming jobs. The projection is recomputed whenever that set changes.
type klineFieldEntry struct {
	jobs   []*strat.StratJob
	fields []string
}

var defaultKlineFieldsShared = orm.DefaultKlineFields()

// KlineSubFieldsShared is CollectKlineSubFields without the defensive copy:
// the returned slice is shared and must not be modified. The projection of a
// job set is memoized because deriving it calls the strategies' declarative
// OnPairInfos/OnDataSubs callbacks, which is far too costly to repeat for
// every bar; it is recomputed when the set of jobs reading the stream changes.
func (s *State) KlineSubFieldsShared(symbols *catalog.Catalog, sid int32, tf string) []string {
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
	var jobStack [4]*strat.StratJob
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
		for _, sub := range strat.CollectDataSubsWithSymbolState(symbols, job) {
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
	s.klineFieldCache[ck] = &klineFieldEntry{jobs: append([]*strat.StratJob(nil), jobs...), fields: fields}
	s.klineFieldMu.Unlock()
	return fields
}

func sameJobSet(a, b []*strat.StratJob) bool {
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
