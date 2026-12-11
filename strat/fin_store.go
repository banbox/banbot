package strat

import (
	"context"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// FinKey identifies one point-in-time timeline of a runtime: a statement view (orm.FinSource) of one instrument.
type FinKey struct {
	Source string
	Sid    int32
}

// FinLoadFunc reads the timelines of one statement view (orm.Queries.LoadFinTimelines).
type FinLoadFunc func(ctx context.Context, opts orm.FinLoadOptions) (map[int32]*orm.FinTimeline, *errs.Error)

// FinDemand is the fundamentals a runtime reads for one instrument.
type FinDemand struct {
	Ins        *orm.Instrument
	Statements []string
}

// FinSyncFunc brings the stored fundamentals of the given instruments up to date before they are loaded. It is
// best effort: what cannot be downloaded is read as stored.
type FinSyncFunc func(ctx context.Context, demands []FinDemand)

// FinStorageLoader returns the loader that reads timelines from a storage.
func FinStorageLoader(storage *orm.Storage) FinLoadFunc {
	return func(ctx context.Context, opts orm.FinLoadOptions) (map[int32]*orm.FinTimeline, *errs.Error) {
		if storage == nil {
			return nil, errs.NewMsg(core.ErrDbConnFail, "fundamentals need a storage")
		}
		if ctx == nil {
			ctx = context.Background()
		}
		sess, conn, err := storage.Conn(ctx)
		if err != nil {
			return nil, err
		}
		defer conn.Release()
		return sess.LoadFinTimelines(ctx, opts)
	}
}

// finStore is the fundamentals cache of one runtime: the immutable timelines every job of the State reads
// through its own cursors. A timeline is shared by all jobs and accounts that read the same statement view of
// the same instrument, and survives pair refreshes.
//
// Readers never lock: they compare gen and read the snapshot map. A load and a refresh build a new map and
// swap it in; jobs notice the new generation at their next event and re-seek their views.
type finStore struct {
	gen  atomic.Uint64
	snap atomic.Pointer[map[FinKey]*orm.FinTimeline]

	mu     sync.Mutex // serializes loads and swaps
	groups map[string]*finGroup
	load   FinLoadFunc
	sync   FinSyncFunc
}

// finGroup is what was loaded for one statement view: every instrument with the same fields and window.
type finGroup struct {
	statement, period string
	fields            []string
	fromMS, toMS      int64
	ins               map[int32]*orm.Instrument
}

func (g *finGroup) options(sids []int32) orm.FinLoadOptions {
	return orm.FinLoadOptions{Statement: g.statement, Period: g.period, Sids: sids, Fields: g.fields,
		FromMS: g.fromMS, ToMS: g.toMS}
}

// finSubFields are the figures a view declaration reads: its fields, or the statement's standard fields.
func finSubFields(statement string, sub *DataSub) []string {
	if len(sub.Fields) > 0 {
		return sub.Fields
	}
	return orm.FinStdFields(statement)
}

func (st *finStore) timeline(key FinKey) *orm.FinTimeline {
	if snap := st.snap.Load(); snap != nil {
		return (*snap)[key]
	}
	return nil
}

func (st *finStore) reset() {
	st.mu.Lock()
	st.groups = nil
	st.snap.Store(nil)
	st.gen.Add(1)
	st.mu.Unlock()
}

// swapLocked publishes a new snapshot: the current one with updates applied.
func (st *finStore) swapLocked(updates map[FinKey]*orm.FinTimeline) {
	if len(updates) == 0 {
		return
	}
	var cur map[FinKey]*orm.FinTimeline
	if snap := st.snap.Load(); snap != nil {
		cur = *snap
	}
	next := make(map[FinKey]*orm.FinTimeline, len(cur)+len(updates))
	for key, tl := range cur {
		next[key] = tl
	}
	for key, tl := range updates {
		next[key] = tl
	}
	st.snap.Store(&next)
	st.gen.Add(1)
}

func emptyFinTimeline(sid int32, statement, period string, fields []string) *orm.FinTimeline {
	tl, err := orm.BuildFinTimeline(sid, statement, period, slices.Clone(fields), []*orm.FinRow{})
	if err != nil {
		// duplicate names: an empty timeline of the distinct ones
		tl, _ = orm.BuildFinTimeline(sid, statement, period, orm.MergeSeriesFields(fields), []*orm.FinRow{})
	}
	return tl
}

// ensure makes the timelines of subs available: the views that are not loaded yet (a new instrument, a field
// the loaded timelines do not carry) are synced through the sync hook and read with one query per statement
// view. An instrument without stored rows gets an empty timeline. [fromMS, toMS] is the window of a statement
// view that is loaded for the first time; with grow it also widens the window of a loaded one.
func (st *finStore) ensure(ctx context.Context, state *State, subs []*DataSub, fromMS, toMS int64, grow bool) *errs.Error {
	if len(subs) == 0 {
		return nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	type plan struct {
		group  *finGroup // the group after the load
		sids   []int32   // timelines to read
		added  []*orm.Instrument
		source string
	}
	plans := make(map[string]*plan)
	for _, sub := range subs {
		if sub == nil || sub.Ins == nil || sub.Ins.ID <= 0 {
			continue
		}
		statement, period, ok := orm.ParseFinSource(sub.Source)
		if !ok {
			continue
		}
		source := orm.FinSource(statement, period)
		p := plans[source]
		if p == nil {
			next := &finGroup{statement: statement, period: period, fromMS: fromMS, toMS: toMS,
				ins: make(map[int32]*orm.Instrument)}
			if old := st.groups[source]; old != nil {
				next.fields = slices.Clone(old.fields)
				next.fromMS, next.toMS = old.fromMS, old.toMS
				for sid, ins := range old.ins {
					next.ins[sid] = ins
				}
			}
			p = &plan{group: next, source: source}
			plans[source] = p
		}
		g := p.group
		for _, name := range finSubFields(statement, sub) {
			if !slices.Contains(g.fields, name) {
				g.fields = append(g.fields, name)
			}
		}
		if grow && st.groups[source] != nil {
			// the window of a loaded view only grows; fiscal statements are read whole whatever its start
			if period == orm.FinPeriodDaily && g.fromMS > 0 && fromMS < g.fromMS {
				g.fromMS = fromMS
			}
			if g.toMS > 0 && (toMS == 0 || toMS > g.toMS) {
				g.toMS = toMS
			}
		}
		if _, known := g.ins[sub.Ins.ID]; !known {
			g.ins[sub.Ins.ID] = sub.Ins
			p.added = append(p.added, sub.Ins)
		}
	}
	demands := make(map[int32]*FinDemand)
	var sources []string
	for source, p := range plans {
		old := st.groups[source]
		g := p.group
		if old != nil && len(old.fields) == len(g.fields) && old.fromMS == g.fromMS && old.toMS == g.toMS {
			for _, ins := range p.added {
				p.sids = append(p.sids, ins.ID)
			}
		} else {
			// the fields or the window grew: every timeline of the view is read again
			for sid := range g.ins {
				p.sids = append(p.sids, sid)
			}
		}
		if len(p.sids) == 0 {
			continue
		}
		slices.Sort(p.sids)
		sources = append(sources, source)
		for _, ins := range p.added {
			d := demands[ins.ID]
			if d == nil {
				d = &FinDemand{Ins: ins}
				demands[ins.ID] = d
			}
			if !slices.Contains(d.Statements, g.statement) {
				d.Statements = append(d.Statements, g.statement)
			}
		}
	}
	if len(sources) == 0 {
		return nil
	}
	sort.Strings(sources)
	if st.sync != nil && len(demands) > 0 {
		st.sync(ctx, sortedFinDemands(demands))
	}
	load := st.loader(state)
	updates := make(map[FinKey]*orm.FinTimeline)
	for _, source := range sources {
		p := plans[source]
		g := p.group
		loaded, err := load(ctx, g.options(p.sids))
		if err != nil {
			return err
		}
		for _, sid := range p.sids {
			tl := loaded[sid]
			if tl == nil {
				tl = emptyFinTimeline(sid, g.statement, g.period, g.fields)
			}
			updates[FinKey{Source: source, Sid: sid}] = tl
		}
	}
	if st.groups == nil {
		st.groups = make(map[string]*finGroup)
	}
	for _, source := range sources {
		st.groups[source] = plans[source].group
	}
	st.swapLocked(updates)
	return nil
}

func (st *finStore) loader(state *State) FinLoadFunc {
	if st.load != nil {
		return st.load
	}
	var storage *orm.Storage
	if state != nil && state.Symbols != nil {
		storage = state.Symbols.Storage()
	}
	return FinStorageLoader(storage)
}

func sortedFinDemands(demands map[int32]*FinDemand) []FinDemand {
	out := make([]FinDemand, 0, len(demands))
	for _, d := range demands {
		sort.Strings(d.Statements)
		out = append(out, *d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ins.ID < out[j].Ins.ID })
	return out
}

// SetFinLoader replaces how the State reads fundamentals timelines. The default reads the storage of the
// State's catalog.
func (s *State) SetFinLoader(load FinLoadFunc) {
	if s == nil {
		return
	}
	s.fin.mu.Lock()
	s.fin.load = load
	s.fin.mu.Unlock()
}

// SetFinSync installs the hook that downloads missing fundamentals before the State loads the timelines of
// instruments it did not read before (data.InstallFundamentals).
func (s *State) SetFinSync(sync FinSyncFunc) {
	if s == nil {
		return
	}
	s.fin.mu.Lock()
	s.fin.sync = sync
	s.fin.mu.Unlock()
}

// HasFinSync reports whether a sync hook is installed.
func (s *State) HasFinSync() bool {
	if s == nil {
		return false
	}
	s.fin.mu.Lock()
	defer s.fin.mu.Unlock()
	return s.fin.sync != nil
}

// LoadJobFundamentals loads the fundamentals of a run before its first event: the views the jobs declared are
// read into the State of each job (LoadFundamentals) for the window that starts at the warm-up of the jobs
// before startMS and ends at endMS. A live State has no upper bound, whatever endMS says. Jobs without
// fundamentals subscriptions cost one OnDataSubs call each.
func LoadJobFundamentals(ctx context.Context, jobs []*StratJob, startMS, endMS int64) *errs.Error {
	byState := make(map[*State][]*StratJob)
	var states []*State
	for _, job := range jobs {
		if job == nil || job.strategyState == nil || job.Strat == nil || job.Strat.OnDataSubs == nil {
			continue
		}
		if byState[job.strategyState] == nil {
			states = append(states, job.strategyState)
		}
		byState[job.strategyState] = append(byState[job.strategyState], job)
	}
	for _, state := range states {
		fromMS, toMS := startMS, endMS
		if state.Core == nil || !state.Core.BackTestMode {
			toMS = 0
		}
		for _, job := range byState[state] {
			secs, err := utils2.TFToSecSafe(job.TimeFrame)
			if err != nil || secs <= 0 || job.Strat.WarmupNum <= 0 || startMS <= 0 {
				continue
			}
			var cal *calendar.Calendar
			if job.Ins != nil {
				cal = job.Ins.Calendar()
			}
			fromMS = min(fromMS, cal.BarsBack(int64(secs)*1000, startMS, job.Strat.WarmupNum))
		}
		if err := state.LoadFundamentals(ctx, byState[state], fromMS, toMS); err != nil {
			return err
		}
	}
	return nil
}

// LoadFundamentals loads the timelines of every fundamentals view the jobs declared, for a run that asks about
// times in [fromMS, toMS] (toMS 0 = no upper bound: live). It is the batch form of what a job does on its first
// event: one query per statement view for all instruments. Timelines that are already loaded are kept.
func (s *State) LoadFundamentals(ctx context.Context, jobs []*StratJob, fromMS, toMS int64) *errs.Error {
	if s == nil {
		return nil
	}
	var subs []*DataSub
	for _, job := range jobs {
		subs = append(subs, CollectFinSubs(job)...)
	}
	return s.fin.ensure(ctx, s, subs, fromMS, toMS, true)
}

// RefreshFundamentals reads the loaded statement views again and swaps in the timelines that gained rows; it
// returns how many changed. Live calls it after a sync wrote rows and on a timer. Jobs pick a new timeline up
// at their next event and re-seek to that event's time, so a view never shows a report published after the
// event it is read at. Nothing is swapped when a read fails.
func (s *State) RefreshFundamentals(ctx context.Context) (int, *errs.Error) {
	if s == nil {
		return 0, nil
	}
	st := &s.fin
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.groups) == 0 {
		return 0, nil
	}
	sources := make([]string, 0, len(st.groups))
	for source := range st.groups {
		sources = append(sources, source)
	}
	sort.Strings(sources)
	load := st.loader(s)
	updates := make(map[FinKey]*orm.FinTimeline)
	for _, source := range sources {
		g := st.groups[source]
		sids := make([]int32, 0, len(g.ins))
		for sid := range g.ins {
			sids = append(sids, sid)
		}
		slices.Sort(sids)
		loaded, err := load(ctx, g.options(sids))
		if err != nil {
			return 0, err
		}
		for _, sid := range sids {
			key := FinKey{Source: source, Sid: sid}
			next, old := loaded[sid], st.timeline(key)
			// Rows are append-only: the same number of rows up to the same publication time is the same timeline.
			if old != nil && old.Len() == next.Len() && old.LastPubMS() == next.LastPubMS() {
				continue
			}
			if next == nil {
				next = emptyFinTimeline(sid, g.statement, g.period, g.fields)
			}
			updates[key] = next
		}
	}
	st.swapLocked(updates)
	return len(updates), nil
}

// FinTimeline returns the loaded timeline of a statement view of an instrument, nil when it is not loaded.
func (s *State) FinTimeline(source string, sid int32) *orm.FinTimeline {
	if s == nil {
		return nil
	}
	return s.fin.timeline(FinKey{Source: source, Sid: sid})
}

// FinDemands lists the instruments whose fundamentals the State loaded, with the statements read for each: what
// a scheduled sync has to keep up to date.
func (s *State) FinDemands() []FinDemand {
	if s == nil {
		return nil
	}
	s.fin.mu.Lock()
	defer s.fin.mu.Unlock()
	demands := make(map[int32]*FinDemand)
	for _, g := range s.fin.groups {
		for sid, ins := range g.ins {
			d := demands[sid]
			if d == nil {
				d = &FinDemand{Ins: ins}
				demands[sid] = d
			}
			if !slices.Contains(d.Statements, g.statement) {
				d.Statements = append(d.Statements, g.statement)
			}
		}
	}
	return sortedFinDemands(demands)
}
