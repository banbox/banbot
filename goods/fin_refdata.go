package goods

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync"
	"weak"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

const (
	// refRecheckMS is how long reference data loaded outside a back-test is served before the store is asked
	// again: memberships are reloaded, fundamentals are reloaded when their fingerprint changed.
	refRecheckMS = int64(60_000)
	// finLoadAheadMS is how far past the evaluation time a back-test loads fundamentals, so that the following
	// refreshes are answered from memory. Rows published after the evaluation time stay invisible to it.
	finLoadAheadMS = int64(370 * 86_400_000)
	// finDailyLookbackMS is how far before the evaluation time a daily view looks for the snapshot in force
	// when the filter sets no staleness limit (the default of orm.LoadFinTimelines).
	finDailyLookbackMS = int64(45 * 86_400_000)
)

// RefData holds the reference data pair filters read point-in-time: group memberships and fundamentals
// timelines. One instance belongs to one runtime (FilterContext.Refs) and serves every refresh of it, so the store
// is read once per back-test window and, outside a back-test, again only when it changed. It is safe for
// concurrent use; the indexes and timelines it hands out are immutable.
type RefData struct {
	mu      sync.Mutex
	members map[string]*memberEntry
	fins    map[string]*finEntry
	pinned  *refdata.MembershipIndex
	fx      *refdata.FXRates // stored fx_rate series, built on first use (universe.go)
}

type memberEntry struct {
	idx      *refdata.MembershipIndex
	loadedMS int64
}

type finEntry struct {
	pinned     bool
	fields     []string // ascending
	sids       []int32  // ascending
	fromMS     int64    // earliest evaluation time the rows answer
	toMS       int64    // latest one, 0 = open end
	lookbackMS int64    // daily views: how far before fromMS rows were read
	checkedMS  int64
	print      ormFin.FinFingerprint
	lines      map[int32]*ormFin.FinTimeline
}

// finRequest is what a filter needs from the fundamentals store at one evaluation time.
type finRequest struct {
	statement, period string
	fields            []string
	sids              []int32
	tMS, lookbackMS   int64
}

// NewRefData returns an empty cache.
func NewRefData() *RefData {
	return &RefData{members: make(map[string]*memberEntry), fins: make(map[string]*finEntry)}
}

// SetMembership makes idx the answer to every membership request: nothing is read from the store. For callers
// that already hold the memberships (research, tests). nil removes it.
func (r *RefData) SetMembership(idx *refdata.MembershipIndex) {
	r.mu.Lock()
	r.pinned = idx
	r.mu.Unlock()
}

// SetFinTimelines makes lines (by sid) the fundamentals of one statement view: nothing is read from the store
// for it. period "" is the statement's default view. nil removes them.
func (r *RefData) SetFinTimelines(statement, period string, lines map[int32]*ormFin.FinTimeline) {
	key := finKey(statement, period)
	r.mu.Lock()
	defer r.mu.Unlock()
	if lines == nil {
		delete(r.fins, key)
		return
	}
	r.fins[key] = &finEntry{pinned: true, lines: lines}
}

func finKey(statement, period string) string {
	if period == "" {
		period = ormFin.FinDefaultPeriod(statement)
	}
	return statement + "|" + period
}

// catalogRefs holds the cache of every runtime whose dependency set names no Refs, keyed by the runtime's
// instrument catalog (one per runtime). The key is weak and the entry is dropped when the catalog is collected.
var catalogRefs sync.Map // weak.Pointer[ormCatalog.Catalog] -> *RefData

// refData returns the runtime's cache: FilterContext.Refs when set, else the one bound to the runtime's catalog,
// else one that lives for this call.
func (d *FilterContext) refData() *RefData {
	if d.Refs != nil {
		return d.Refs
	}
	if d.Symbols == nil {
		return NewRefData()
	}
	key := weak.Make(d.Symbols)
	if refs, ok := catalogRefs.Load(key); ok {
		return refs.(*RefData)
	}
	refs, loaded := catalogRefs.LoadOrStore(key, NewRefData())
	if !loaded {
		runtime.AddCleanup(d.Symbols, func(k weak.Pointer[ormCatalog.Catalog]) { catalogRefs.Delete(k) }, key)
	}
	return refs.(*RefData)
}

func (d *FilterContext) backTest() bool {
	return d.Core != nil && d.Core.IsBacktest()
}

// evalTime is the time a point-in-time filter answers for: the time of the refresh (the back-test clock in a
// back-test), else the runtime clock. A filter never falls back to the wall clock on its own.
func (d *FilterContext) evalTime(name string, timeMS int64) (int64, *errs.Error) {
	if timeMS <= 0 && d.Clock != nil {
		timeMS = d.Clock.TimeMS()
	}
	if timeMS <= 0 {
		return 0, errs.NewMsg(core.ErrRunTime, "pair filter %s needs the evaluation time of the refresh", name)
	}
	return timeMS, nil
}

// withQueries runs fn on a connection of the runtime's storage.
func (d *FilterContext) withQueries(name string, fn func(q *ormStorage.Queries) *errs.Error) *errs.Error {
	storage := d.Storage
	if storage == nil && d.Symbols != nil {
		storage = d.Symbols.Storage()
	}
	if storage == nil {
		return errs.NewMsg(core.ErrRunTime, "pair filter %s needs the runtime storage", name)
	}
	q, conn, err := storage.Conn(context.Background())
	if err != nil {
		return err
	}
	defer conn.Release()
	return fn(q)
}

// instrument resolves a pair of the list being filtered: in the scoped market, else on the scoped venue, else
// in the runtime's markets.
func (d *FilterContext) instrument(pair string) (*orm.Instrument, *errs.Error) {
	if d.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required to resolve %s", pair)
	}
	if d.Market != nil {
		return d.Symbols.ResolveIn(d.Market, pair)
	}
	if d.Exchange != nil {
		return d.Symbols.ResolveExchange(d.Exchange, pair)
	}
	return d.Symbols.Resolve(pair)
}

// pairSids resolves every pair to its sid, in input order.
func (d *FilterContext) pairSids(pairs []string) ([]int32, *errs.Error) {
	sids := make([]int32, len(pairs))
	for i, pair := range pairs {
		ins, err := d.instrument(pair)
		if err != nil {
			return nil, err
		}
		sids[i] = ins.ID
	}
	return sids, nil
}

func absDiff(a, b int64) int64 {
	if a < b {
		return b - a
	}
	return a - b
}

// membership returns an index of groups (group ids, or prefixes ending with ":") that is valid at tMS. A
// back-test reads the store once per group list; otherwise the index is reloaded when older than refRecheckMS.
func (r *RefData) membership(deps *FilterContext, name string, groups []string, tMS int64) (*refdata.MembershipIndex, *errs.Error) {
	groups = slices.Clone(groups)
	slices.Sort(groups)
	groups = slices.Compact(groups)
	key := strings.Join(groups, "\n")
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pinned != nil {
		return r.pinned, nil
	}
	if e := r.members[key]; e != nil && (deps.backTest() || absDiff(tMS, e.loadedMS) < refRecheckMS) {
		return e.idx, nil
	}
	var idx *refdata.MembershipIndex
	err := deps.withQueries(name, func(q *ormStorage.Queries) *errs.Error {
		var loadErr *errs.Error
		idx, loadErr = refdata.LoadMembershipIndex(context.Background(), q, groups...)
		return loadErr
	})
	if err != nil {
		return nil, err
	}
	r.members[key] = &memberEntry{idx: idx, loadedMS: tMS}
	return idx, nil
}

// covers reports whether the loaded rows answer req.
func (e *finEntry) covers(req *finRequest) bool {
	if e.pinned {
		return true
	}
	if req.tMS < e.fromMS || (e.toMS > 0 && req.tMS > e.toMS) {
		return false
	}
	if req.lookbackMS > e.lookbackMS {
		return false
	}
	for _, name := range req.fields {
		if _, ok := slices.BinarySearch(e.fields, name); !ok {
			return false
		}
	}
	for _, sid := range req.sids {
		if _, ok := slices.BinarySearch(e.sids, sid); !ok {
			return false
		}
	}
	return true
}

// printFrom is the start of the publication window whose fingerprint tells whether the loaded rows are current.
func (e *finEntry) printFrom(statement, period string) int64 {
	if finKey(statement, period) != finKey(statement, ormFin.FinPeriodDaily) {
		return 0 // fiscal views read their whole history
	}
	return max(e.fromMS-e.lookbackMS, 0)
}

// fin returns the timelines (by sid) of one statement view that answer req. It reads the store with one
// LoadFinTimelines for all instruments when the cached rows do not cover the request: another field or
// instrument, an evaluation time outside the loaded window, or, outside a back-test, a changed fingerprint
// (checked at most every refRecheckMS). A reload carries the fields and instruments of the previous load along.
func (r *RefData) fin(deps *FilterContext, name string, req finRequest) (map[int32]*ormFin.FinTimeline, *errs.Error) {
	key := finKey(req.statement, req.period)
	r.mu.Lock()
	defer r.mu.Unlock()
	old := r.fins[key]
	if old != nil && old.pinned {
		return old.lines, nil
	}
	if req.lookbackMS <= 0 || key != finKey(req.statement, ormFin.FinPeriodDaily) {
		req.lookbackMS = finDailyLookbackMS // fiscal views read their whole history: the lookback does not apply
	}
	backTest := deps.backTest()
	var lines map[int32]*ormFin.FinTimeline
	err := deps.withQueries(name, func(q *ormStorage.Queries) *errs.Error {
		ctx := context.Background()
		if old != nil && old.covers(&req) {
			if backTest || absDiff(req.tMS, old.checkedMS) < refRecheckMS {
				lines = old.lines
				return nil
			}
			print, err := ormFin.On(q).GetFinFingerprint(ctx, req.statement, old.printFrom(req.statement, req.period), 0)
			if err != nil {
				return err
			}
			if print == old.print {
				old.checkedMS, lines = req.tMS, old.lines
				return nil
			}
		}
		next := &finEntry{fields: slices.Clone(req.fields), sids: slices.Clone(req.sids), fromMS: req.tMS,
			lookbackMS: req.lookbackMS, checkedMS: req.tMS}
		if old != nil {
			next.fields = append(next.fields, old.fields...)
			next.sids = append(next.sids, old.sids...)
			next.lookbackMS = max(next.lookbackMS, old.lookbackMS)
		}
		slices.Sort(next.fields)
		next.fields = slices.Compact(next.fields)
		slices.Sort(next.sids)
		next.sids = slices.Compact(next.sids)
		if backTest {
			next.toMS = req.tMS + finLoadAheadMS
		} else {
			// read the fingerprint first: rows appended while loading then show up as a change at the next check
			print, err := ormFin.On(q).GetFinFingerprint(ctx, req.statement, next.printFrom(req.statement, req.period), 0)
			if err != nil {
				return err
			}
			next.print = print
		}
		loaded, err := ormFin.On(q).LoadFinTimelines(ctx, ormFin.FinLoadOptions{Statement: req.statement, Period: req.period,
			Sids: next.sids, Fields: next.fields, FromMS: next.fromMS, ToMS: next.toMS, LookbackMS: next.lookbackMS})
		if err != nil {
			return err
		}
		next.lines, lines = loaded, loaded
		r.fins[key] = next
		return nil
	})
	if err != nil {
		return nil, err
	}
	return lines, nil
}
