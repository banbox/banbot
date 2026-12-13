package strat

import (
	"context"
	"math"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// FinView is a job's point-in-time view of one fundamentals statement of one instrument (FinSub): a cursor over
// the runtime's shared, immutable timeline. The job moves it to the end time of every event before the
// strategy callback runs, so each accessor answers "what was public at the end of the bar I am handling":
// a report published one millisecond later is not there yet.
//
// The current report is the latest fiscal period published so far, in its latest published version. Prev and
// YoY read the period before it and the same period a year earlier, also in the versions published so far: a
// restatement of an old period changes them from its own publication time on and never the current report.
//
// Accessors do not allocate. Field resolves a name once (OnStartUp, or lazily); At and the *At accessors then
// read by index. All methods are safe on a nil view and return NaN / false / 0 when nothing is published.
type FinView struct {
	job       *jobFin
	source    string
	statement string
	period    string
	ins       *orm.Instrument
	names     []string       // the view's fields, in declaration order
	nameIdx   map[string]int // name -> index into names
	cols      []int          // names index -> column of tl, -1 when the timeline lacks the field
	tl        *fin.FinTimeline
	cur       fin.FinCursor
	pubRow    int // timeline row published to the DataHub, -1 = none
	fields    *DataFields
}

// jobFin is the fundamentals state of one job. views is fixed once bound; a job without fundamentals
// subscriptions shares finNone and pays one nil-slice check per event.
type jobFin struct {
	views  []FinView
	store  *finStore
	gen    uint64
	lastMS int64 // the time the views are positioned at; MaxInt64 until the first event
}

var finNone = &jobFin{}

// Fin returns the point-in-time view declared by sub (a FinSub returned from OnDataSubs), nil when the job has
// no such view. The pointer stays valid for the life of the job: resolve it once and keep it.
func (s *StratJob) Fin(sub *DataSub) *FinView {
	if s == nil || sub == nil {
		return nil
	}
	st := s.fin
	if st == nil {
		st = s.bindFin(0)
	}
	if len(st.views) == 0 {
		return nil
	}
	sid := int32(0)
	if sub.Ins != nil {
		sid = sub.Ins.ID
	} else if s.Ins != nil {
		sid = s.Ins.ID
	}
	for pass := 0; pass < 2; pass++ {
		source := sub.Source
		if pass == 1 {
			statement, period, ok := fin.ParseFinSource(sub.Source)
			if !ok {
				return nil
			}
			source = fin.FinSource(statement, period)
		}
		for i := range st.views {
			if v := &st.views[i]; v.ins.ID == sid && v.source == source {
				return v
			}
		}
	}
	return nil
}

// bindFin creates the job's views. tMS is the first time they will be asked about (0 = the runtime clock).
func (s *StratJob) bindFin(tMS int64) *jobFin {
	if s.inspect != nil {
		return finNone // a startup inspection has no data
	}
	return s.bindFinSubs(CollectFinSubs(s), tMS)
}

// bindFinSubs is bindFin for views that are already collected.
func (s *StratJob) bindFinSubs(subs []*DataSub, tMS int64) *jobFin {
	if len(subs) == 0 {
		s.fin = finNone
		return finNone
	}
	st := &jobFin{lastMS: math.MaxInt64}
	if state := s.jobState(); state != nil {
		st.store = &state.fin
		fromMS := tMS
		if fromMS <= 0 {
			fromMS = s.NowMS()
		}
		var ctx context.Context
		if state.Core != nil {
			ctx = state.Core.Context()
		}
		if err := st.store.ensure(ctx, state, subs, fromMS, state.finRunEndMS(), false); err != nil {
			if state.Core != nil && state.Core.IsBacktest() {
				// a back-test that declared fundamentals must not run without them
				panic(err)
			}
			log.Error("load fundamentals fail, retry on the next event", zap.String("strat", s.Strat.Name),
				zap.String("err", err.Short()))
			return finNone
		}
		st.gen = st.store.gen.Load()
	}
	if s.DataHub == nil {
		s.DataHub = NewDataHub()
	}
	st.views = make([]FinView, 0, len(subs))
	for _, sub := range subs {
		dup := false
		for i := range st.views {
			if st.views[i].source == sub.Source && st.views[i].ins.ID == sub.Ins.ID {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		statement, period, _ := fin.ParseFinSource(sub.Source)
		names := orm.MergeSeriesFields(finSubFields(statement, sub))
		v := FinView{job: st, source: sub.Source, statement: statement, period: period, ins: sub.Ins,
			names: names, nameIdx: make(map[string]int, len(names)), cols: make([]int, len(names)), pubRow: -1}
		for i, name := range names {
			v.nameIdx[name] = i
		}
		v.fields = s.DataHub.pitFields(sub)
		v.setTimeline(st.lookup(&v))
		st.views = append(st.views, v)
	}
	s.fin = st
	return st
}

// finRunEndMS is the last time a back-test asks about (0 = unknown or live: no upper bound).
func (s *State) finRunEndMS() int64 {
	if s == nil || s.Core == nil || !s.Core.IsBacktest() || s.ConfigView() == nil || s.ConfigView().TimeRange == nil {
		return 0
	}
	return s.ConfigView().TimeRange.EndMS
}

func (st *jobFin) lookup(v *FinView) *fin.FinTimeline {
	if st.store != nil {
		if tl := st.store.timeline(FinKey{Source: v.source, Sid: v.ins.ID}); tl != nil {
			return tl
		}
	}
	return emptyFinTimeline(v.ins.ID, v.statement, v.period, v.names)
}

func (v *FinView) setTimeline(tl *fin.FinTimeline) {
	v.tl = tl
	v.cur = tl.Cursor()
	for i, name := range v.names {
		v.cols[i] = tl.FieldIndex(name)
	}
}

// advanceFin moves the job's views to tMS, the end time of the event being handled. It is the single place
// where fundamentals become visible to a job, in back-test and live alike: StratJob.SetData calls it for every
// event and StratJob.InitBar for every main bar.
//
// While nothing new was published the cost is one comparison per view. A changed current report is published
// into the job's DataHub. When time steps back (a warm-up replayed after an adjustment re-anchor, an event of
// a slower stream) the views are re-sought, so a replayed bar never sees a report published after its end; when
// the runtime swapped in refreshed timelines the views move onto them at the same time.
func (s *StratJob) advanceFin(tMS int64, warmUp bool) {
	st := s.fin
	if st == nil {
		st = s.bindFin(tMS)
	}
	if len(st.views) == 0 || tMS <= 0 {
		return
	}
	if st.store != nil {
		if gen := st.store.gen.Load(); gen != st.gen {
			st.gen = gen
			for i := range st.views {
				v := &st.views[i]
				if tl := st.lookup(v); tl != v.tl && !(tl.Len() == 0 && v.tl.Len() == 0) {
					v.setTimeline(tl)
					v.rebuild(tMS, warmUp)
				}
			}
		}
	}
	if tMS == st.lastMS {
		return
	}
	if tMS < st.lastMS {
		// also the first event of the job: the views start from the reports published before it
		st.lastMS = tMS
		for i := range st.views {
			v := &st.views[i]
			v.cur.SeekTo(tMS)
			if v.cur.Row() != v.pubRow {
				v.rebuild(tMS, warmUp)
			}
		}
		return
	}
	st.lastMS = tMS
	for i := range st.views {
		v := &st.views[i]
		if v.cur.Advance(tMS) {
			v.publish(warmUp)
		}
	}
}

// publish writes the current report into the job's DataHub view. Values is the timeline's shared read-only map
// of the row: DataFields copies what it keeps.
func (v *FinView) publish(warmUp bool) {
	pubMS := v.cur.PubMS()
	v.pubRow = v.cur.Row()
	v.fields.update(&orm.DataSeries{Source: v.source, Sid: v.ins.ID, TimeFrame: fin.FinTimeFrame, TimeMS: pubMS,
		EndMS: pubMS + 1, Closed: true, IsWarmUp: warmUp, Values: v.cur.Values(), Ins: v.ins}, pubMS+1)
}

// rebuild positions the view at tMS from scratch and rebuilds its DataHub view: the history of the DataFields
// series is the sequence of current reports published up to tMS, nothing later.
func (v *FinView) rebuild(tMS int64, warmUp bool) {
	v.fields.reset()
	v.pubRow = -1
	v.cur = v.tl.Cursor()
	for i, n := 0, v.tl.Len(); i < n; i++ {
		pubMS := v.tl.RowPubMS(i)
		if pubMS > tMS {
			break
		}
		if v.cur.Advance(pubMS) {
			v.publish(warmUp)
		}
	}
}

// pitFields returns the hub's view of a point-in-time subscription, creating it empty. Such a view is updated
// when a report is published, not per bar: it neither moves the hub's event time nor counts for AllReady.
func (d *DataHub) pitFields(sub *DataSub) *DataFields {
	d.mu.Lock()
	fields := d.ensureLocked(sub.TimeFrame, sub.Source, sub.Ins.ID)
	fields.pit = true
	d.mu.Unlock()
	fields.mu.Lock()
	fields.Source, fields.Sid, fields.TimeFrame = sub.Source, sub.Ins.ID, sub.TimeFrame
	if fields.Symbol == "" {
		fields.Symbol = sub.Ins.Symbol
	}
	if !fields.configured {
		fields.configured, fields.autoSeries = true, true
	}
	fields.mu.Unlock()
	return fields
}

// OK reports whether a report is public at the view's time.
func (v *FinView) OK() bool { return v != nil && v.cur.OK() }

// Fields are the figures of the view, in the order Field numbers them.
func (v *FinView) Fields() []string {
	if v == nil {
		return nil
	}
	return v.names
}

// Field returns the index of a figure for At and the *At accessors, -1 when the view does not carry it (it was
// not named in FinSub and is not a standard field of a view declared without fields). The index is valid for
// the life of the job.
func (v *FinView) Field(name string) int {
	if v == nil {
		return -1
	}
	if idx, ok := v.nameIdx[name]; ok {
		return idx
	}
	return -1
}

func (v *FinView) col(idx int) int {
	if v == nil || idx < 0 || idx >= len(v.cols) {
		return -1
	}
	return v.cols[idx]
}

// At is the figure (by Field index) in the current report; NaN when no report is public, the index is invalid
// or the report does not state the figure.
func (v *FinView) At(idx int) float64 {
	if c := v.col(idx); c >= 0 {
		return v.cur.Float(c)
	}
	return math.NaN()
}

// PrevAt is the figure in the period before the current one.
func (v *FinView) PrevAt(idx int) float64 {
	if c := v.col(idx); c >= 0 {
		return v.cur.Prev(c)
	}
	return math.NaN()
}

// YoYAt is the figure in the same period one year earlier.
func (v *FinView) YoYAt(idx int) float64 {
	if c := v.col(idx); c >= 0 {
		return v.cur.YoY(c)
	}
	return math.NaN()
}

// GrowthAt is the change against the previous period: (cur - prev) / |prev|.
func (v *FinView) GrowthAt(idx int) float64 {
	if c := v.col(idx); c >= 0 {
		return v.cur.Growth(c)
	}
	return math.NaN()
}

// YoYGrowthAt is the change against the same period one year earlier: (cur - yoy) / |yoy|.
func (v *FinView) YoYGrowthAt(idx int) float64 {
	if c := v.col(idx); c >= 0 {
		return v.cur.YoYGrowth(c)
	}
	return math.NaN()
}

// LagAt is the figure k periods before the current one (0 = current, 1 = previous), each in its latest
// published version. Lags beyond 1 walk the published rows: not for per-bar use on long histories.
func (v *FinView) LagAt(k, idx int) float64 {
	if c := v.col(idx); c >= 0 {
		return v.tl.RowFloat(v.cur.LagRow(k), c)
	}
	return math.NaN()
}

// Float is At by name.
func (v *FinView) Float(name string) float64 { return v.At(v.Field(name)) }

// Prev is PrevAt by name.
func (v *FinView) Prev(name string) float64 { return v.PrevAt(v.Field(name)) }

// YoY is YoYAt by name.
func (v *FinView) YoY(name string) float64 { return v.YoYAt(v.Field(name)) }

// Growth is GrowthAt by name.
func (v *FinView) Growth(name string) float64 { return v.GrowthAt(v.Field(name)) }

// YoYGrowth is YoYGrowthAt by name.
func (v *FinView) YoYGrowth(name string) float64 { return v.YoYGrowthAt(v.Field(name)) }

// Lag is LagAt by name.
func (v *FinView) Lag(k int, name string) float64 { return v.LagAt(k, v.Field(name)) }

// PeriodEnd is the fiscal period end of the current report (unix ms), 0 when none is public.
func (v *FinView) PeriodEnd() int64 {
	if v == nil {
		return 0
	}
	return v.cur.PeriodEnd()
}

// PubMS is the publication time of the current report's version, 0 when none is public.
func (v *FinView) PubMS() int64 {
	if v == nil {
		return 0
	}
	return v.cur.PubMS()
}

// Period is the stored period kind of the current report: annual, quarter, ttm or daily; "" when none.
func (v *FinView) Period() string {
	if v == nil {
		return ""
	}
	return v.cur.PeriodKind()
}

// Currency is the reporting currency of the current report.
func (v *FinView) Currency() string {
	if v == nil {
		return ""
	}
	return v.cur.Currency()
}

// NowMS is the time the view is positioned at: the end time of the event the job is handling.
func (v *FinView) NowMS() int64 {
	if v == nil || v.job == nil || v.job.lastMS == math.MaxInt64 {
		return 0
	}
	return v.job.lastMS
}

// AgeMS is how long before nowMS the current report was published, -1 when none is public.
func (v *FinView) AgeMS(nowMS int64) int64 {
	if !v.OK() {
		return -1
	}
	return nowMS - v.cur.PubMS()
}

// Fresh reports whether a report is public and was published at most maxAgeMS before the event the job is
// handling: the staleness guard for figures that stop being updated (a delisted or suspended company, a source
// that stopped serving the instrument).
func (v *FinView) Fresh(maxAgeMS int64) bool {
	return v.OK() && v.job.lastMS-v.cur.PubMS() <= maxAgeMS
}

// Data is the view's DataFields in the job's DataHub (the same StratJob.Data returns): the current report's
// values, and per-figure series whose history is the sequence of current reports.
func (v *FinView) Data() *DataFields {
	if v == nil {
		return nil
	}
	return v.fields
}

// Instrument is the instrument the view reads.
func (v *FinView) Instrument() *orm.Instrument {
	if v == nil {
		return nil
	}
	return v.ins
}
