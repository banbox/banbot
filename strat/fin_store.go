package strat

import (
	"context"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/fin"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// FinKey identifies one point-in-time timeline of a runtime: a statement view (fin.FinSource) of one instrument.
type FinKey struct {
	Source string
	Sid    int32
}

// FinStore is the fundamentals cache of one runtime: the immutable timelines every job of the State reads
// through its own cursors. A timeline is shared by all jobs and accounts that read the same statement view of
// the same instrument, and survives pair refreshes.
//
// Readers never lock: they compare gen and read the snapshot map. A load and a refresh build a new map and
// swap it in; jobs notice the new generation at their next event and re-seek their views.
type FinStore struct {
	gen  atomic.Uint64
	snap atomic.Pointer[map[FinKey]*fin.FinTimeline]

	mu     sync.Mutex // serializes loads and swaps
	groups map[string]*finGroup
	load   series.FinLoadFunc
	sync   series.FinSyncFunc
}

// finGroup is what was loaded for one statement view: every instrument with the same fields and window.
type finGroup struct {
	statement, period string
	fields            []string
	fromMS, toMS      int64
	ins               map[int32]*orm.Instrument
}

func (g *finGroup) options(sids []int32) fin.FinLoadOptions {
	return fin.FinLoadOptions{Statement: g.statement, Period: g.period, Sids: sids, Fields: g.fields,
		FromMS: g.fromMS, ToMS: g.toMS}
}

// finSubFields are the figures a view declaration reads: its fields, or the statement's standard fields.
func finSubFields(statement string, sub *DataSub) []string {
	if len(sub.Fields) > 0 {
		return sub.Fields
	}
	return fin.FinStdFields(statement)
}

func (st *FinStore) timeline(key FinKey) *fin.FinTimeline {
	if snap := st.snap.Load(); snap != nil {
		return (*snap)[key]
	}
	return nil
}

func (st *FinStore) Reset() {
	st.mu.Lock()
	st.groups = nil
	st.snap.Store(nil)
	st.gen.Add(1)
	st.mu.Unlock()
}

// swapLocked publishes a new snapshot: the current one with updates applied.
func (st *FinStore) swapLocked(updates map[FinKey]*fin.FinTimeline) {
	if len(updates) == 0 {
		return
	}
	var cur map[FinKey]*fin.FinTimeline
	if snap := st.snap.Load(); snap != nil {
		cur = *snap
	}
	next := make(map[FinKey]*fin.FinTimeline, len(cur)+len(updates))
	for key, tl := range cur {
		next[key] = tl
	}
	for key, tl := range updates {
		next[key] = tl
	}
	st.snap.Store(&next)
	st.gen.Add(1)
}

func emptyFinTimeline(sid int32, statement, period string, fields []string) *fin.FinTimeline {
	tl, err := fin.BuildFinTimeline(sid, statement, period, slices.Clone(fields), []*fin.FinRow{})
	if err != nil {
		// duplicate names: an empty timeline of the distinct ones
		tl, _ = fin.BuildFinTimeline(sid, statement, period, orm.MergeSeriesFields(fields), []*fin.FinRow{})
	}
	return tl
}

// ensure makes the timelines of subs available: the views that are not loaded yet (a new instrument, a field
// the loaded timelines do not carry) are synced through the sync hook and read with one query per statement
// view. An instrument without stored rows gets an empty timeline. [fromMS, toMS] is the window of a statement
// view that is loaded for the first time; with grow it also widens the window of a loaded one.
func (st *FinStore) Ensure(ctx context.Context, symbols *ormCatalog.Catalog, subs []*DataSub, fromMS, toMS int64, grow bool) *errs.Error {
	if len(subs) == 0 {
		return nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	plans := st.planFinGroups(subs, fromMS, toMS, grow)
	demands, sources := st.planFinReads(plans)
	if len(sources) == 0 {
		return nil
	}
	if st.sync != nil && len(demands) > 0 {
		st.sync(ctx, sortedFinDemands(demands))
	}
	load := st.loader(symbols)
	updates := make(map[FinKey]*fin.FinTimeline)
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

func (st *FinStore) loader(symbols *ormCatalog.Catalog) series.FinLoadFunc {
	if st.load != nil {
		return st.load
	}
	var storage *ormStorage.Storage
	if symbols != nil {
		storage = symbols.Storage()
	}
	return series.FinStorageLoader(storage)
}

func sortedFinDemands(demands map[int32]*series.FinDemand) []series.FinDemand {
	out := make([]series.FinDemand, 0, len(demands))
	for _, d := range demands {
		sort.Strings(d.Statements)
		out = append(out, *d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ins.ID < out[j].Ins.ID })
	return out
}

// SetLoader replaces how the store reads timelines; nil restores the storage of the catalog.
func (st *FinStore) SetLoader(load series.FinLoadFunc) {
	st.mu.Lock()
	st.load = load
	st.mu.Unlock()
}

// SetSync installs the hook that downloads missing fundamentals before unread instruments are loaded.
func (st *FinStore) SetSync(sync series.FinSyncFunc) {
	st.mu.Lock()
	st.sync = sync
	st.mu.Unlock()
}

// HasSync reports whether a sync hook is installed.
func (st *FinStore) HasSync() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.sync != nil
}

// Timeline returns the loaded timeline of a statement view of an instrument, nil when it is not loaded.
func (st *FinStore) Timeline(key FinKey) *fin.FinTimeline { return st.timeline(key) }

// Gen is the generation of the published snapshot; it changes whenever a timeline was swapped in.
func (st *FinStore) Gen() uint64 { return st.gen.Load() }

// Refresh reads the loaded statement views again and swaps in the timelines that gained rows; it returns how
// many changed. Nothing is swapped when a read fails.
func (st *FinStore) Refresh(ctx context.Context, symbols *ormCatalog.Catalog) (int, *errs.Error) {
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
	load := st.loader(symbols)
	updates := make(map[FinKey]*fin.FinTimeline)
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

// FinDemands lists the instruments whose fundamentals the State loaded, with the statements read for each: what
// a scheduled sync has to keep up to date.
func (st *FinStore) Demands() []series.FinDemand {
	st.mu.Lock()
	defer st.mu.Unlock()
	demands := make(map[int32]*series.FinDemand)
	for _, g := range st.groups {
		for sid, ins := range g.ins {
			d := demands[sid]
			if d == nil {
				d = &series.FinDemand{Ins: ins}
				demands[sid] = d
			}
			if !slices.Contains(d.Statements, g.statement) {
				d.Statements = append(d.Statements, g.statement)
			}
		}
	}
	return sortedFinDemands(demands)
}

// finLoadPlan is the group of one financial source after a load and the timelines to read for it.
type finLoadPlan struct {
	group  *finGroup // the group after the load
	sids   []int32   // timelines to read
	added  []*orm.Instrument
	source string
}

// planFinGroups builds, per financial source, the group that results from adding subs to the loaded one:
// its fields and instruments, and a window that only grows with grow.
func (st *FinStore) planFinGroups(subs []*DataSub, fromMS, toMS int64, grow bool) map[string]*finLoadPlan {
	plans := make(map[string]*finLoadPlan)
	for _, sub := range subs {
		if sub == nil || sub.Ins == nil || sub.Ins.ID <= 0 {
			continue
		}
		statement, period, ok := fin.ParseFinSource(sub.Source)
		if !ok {
			continue
		}
		source := fin.FinSource(statement, period)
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
			p = &finLoadPlan{group: next, source: source}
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
			if period == fin.FinPeriodDaily && g.fromMS > 0 && fromMS < g.fromMS {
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
	return plans
}

// planFinReads picks the timelines each plan must read (only the new instruments when the fields and window
// are unchanged, else all of them) and the sync demands of the new instruments. sources is sorted.
func (st *FinStore) planFinReads(plans map[string]*finLoadPlan) (map[int32]*series.FinDemand, []string) {
	demands := make(map[int32]*series.FinDemand)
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
				d = &series.FinDemand{Ins: ins}
				demands[ins.ID] = d
			}
			if !slices.Contains(d.Statements, g.statement) {
				d.Statements = append(d.Statements, g.statement)
			}
		}
	}
	sort.Strings(sources)
	return demands, sources
}
