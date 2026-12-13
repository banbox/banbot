package fcore

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"

	ormFin "github.com/banbox/banbot/orm/fin"
)

// Fundamentals reach the engine as a side input, not as a versioned snapshot stream.
//
// A snapshot stream keeps one latest row per (sid, source, timeframe) and makes the whole decision wait for
// it. Neither fits a financial statement: the current report is the visible period with the greatest period
// end (a restated old period published later must not replace it), the previous and year-ago views read other
// rows of the history, and an instrument that has not published anything yet must yield an invalid cell, not
// an incomplete barrier. An ormFin.FinTimeline already encodes "what was known at T" for every prefix of the
// publication order, so the engine reads it directly: at grid time T (the END of the decision bar) a leaf sees
// exactly the rows with publication time <= T. Because GridTime <= DecisionTime, that is at least as strict as
// the snapshot rule EventTime <= GridTime && AvailableAt <= DecisionTime with both times equal to the
// publication time. Stored fundamentals carry no ingestion time, so SnapshotSpec.ReplayTime does not restrict
// them: a replay sees a report from its publication time on, whenever it was downloaded.

const (
	opFinField = "fin-field"

	// Leaf fields describing the report a value is read from instead of one of its figures.
	FinFieldPeriodEnd = ormFin.FinColPeriodEnd // fiscal period end, ms
	FinFieldPubMS     = ormFin.FinColPubMS     // publication time, ms
	FinFieldAgeMS     = "age_ms"               // grid time - publication time, ms
)

// Fin declares a fundamentals leaf on the decision grid: at each grid time T it yields the figure of the latest
// report of the statement view published at or before T.
//
// statement is one of ormFin.FinStatements(), period a read view (report, annual, quarter, ttm, daily; "" = the
// statement's default). field is "<name>" or "<name>@prev|yoy|growth|yoy_growth" (ormFin.FinFieldRef) for any
// standard or long-tail figure, or one of FinFieldPeriodEnd, FinFieldPubMS, FinFieldAgeMS. maxAgeMS > 0 is the
// staleness limit: a report published more than maxAgeMS before T yields Stale. 0 = no limit.
//
// Validity: Missing before the first publication, for a figure the timeline does not carry, and for a
// previous/year-ago period that is not visible; Null when the report does not state the figure; NonFinite for
// a growth view over a zero base; Stale past the staleness limit.
func Fin(statement, period, field, timeframe string, maxAgeMS int64) *Node {
	n := node(opFinField, TS)
	n.Spec.TimeFrame = timeframe
	n.Spec.Source = ormFin.FinSource(statement, period)
	if n.Spec.Source == "" {
		n.Spec.Source = statement // rejected by Compile with the statement named
	}
	n.Spec.SourceTimeFrame = ormFin.FinTimeFrame
	n.Spec.Field = canonicalFinField(field)
	n.Spec.AvailabilityPolicy = "asof-latest"
	n.Spec.SamplingPolicy = "decision-grid"
	n.Spec.MaxAge = maxAgeMS
	return n
}

// FinSourceField is Fin for a subscription source string built by ormFin.FinSource ("fin_income.ttm").
func FinSourceField(source, field, timeframe string, maxAgeMS int64) *Node {
	statement, period, ok := ormFin.ParseFinSource(source)
	if !ok {
		n := Fin("", "", field, timeframe, maxAgeMS)
		n.Spec.Source = source
		return n
	}
	return Fin(statement, period, field, timeframe, maxAgeMS)
}

func canonicalFinField(field string) string {
	ref, err := ormFin.ParseFinFieldRef(field)
	if err != nil {
		return field
	}
	return FinRefText(ref.Name, ref.View)
}

func FinRefText(name string, view ormFin.FinView) string {
	switch view {
	case ormFin.FinViewPrev:
		return name + "@prev"
	case ormFin.FinViewYoY:
		return name + "@yoy"
	case ormFin.FinViewGrowth:
		return name + "@growth"
	case ormFin.FinViewYoYGrowth:
		return name + "@yoy_growth"
	}
	return name
}

const (
	finMetaNone uint8 = iota
	finMetaPeriodEnd
	finMetaPubMS
	finMetaAgeMS
)

func finMetaOf(name string) uint8 {
	switch name {
	case FinFieldPeriodEnd:
		return finMetaPeriodEnd
	case FinFieldPubMS:
		return finMetaPubMS
	case FinFieldAgeMS:
		return finMetaAgeMS
	}
	return finMetaNone
}

func validateFinNode(spec NodeSpec, count int) error {
	if count != 0 {
		return errors.New("factor: fin-field takes no dependencies")
	}
	if len(spec.Parameters) != 0 {
		return errors.New("factor: fin-field does not accept scalar parameters")
	}
	if _, _, ok := ormFin.ParseFinSource(spec.Source); !ok {
		return fmt.Errorf("factor: unknown fundamentals view %q", spec.Source)
	}
	if spec.SourceTimeFrame != ormFin.FinTimeFrame || spec.AvailabilityPolicy != "asof-latest" || spec.SamplingPolicy != "decision-grid" {
		return errors.New("factor: fin-field is an as-of event leaf on the decision grid")
	}
	if spec.MaxAge < 0 {
		return errors.New("factor: fin-field max age must be nonnegative")
	}
	ref, err := ormFin.ParseFinFieldRef(spec.Field)
	if err != nil {
		return fmt.Errorf("factor: %w", err)
	}
	if FinRefText(ref.Name, ref.View) != spec.Field {
		return fmt.Errorf("factor: fundamentals field %q is not in canonical form", spec.Field)
	}
	if finMetaOf(ref.Name) != finMetaNone && ref.View != ormFin.FinViewCur {
		return fmt.Errorf("factor: %s has no derived view", ref.Name)
	}
	return nil
}

// FinInputSpec is one fundamentals view a plan reads: what a loader must provide.
type FinInputSpec struct {
	Source    string // ormFin.FinSource(Statement, Period)
	Statement string
	Period    string
	Fields    []string // figures (without derived views), sorted
	// MaxAge is the largest staleness limit among the leaves of this view, 0 when any leaf has none.
	MaxAge int64
}

// FinInputs lists the fundamentals views the plan reads, sorted by source. It is empty for a plan without
// fundamentals leaves.
func (p *Plan) FinInputs() []FinInputSpec {
	if p == nil || p.side == nil {
		return nil
	}
	out := make([]FinInputSpec, len(p.side.finSlots))
	for i, slot := range p.side.finSlots {
		out[i] = FinInputSpec{Source: slot.source, Statement: slot.statement, Period: slot.period, Fields: slices.Clone(slot.fields), MaxAge: slot.maxAge}
	}
	return out
}

// FinSet is an immutable set of fundamentals timelines: one per (view, instrument). Readers hold the pointer
// they were given; new data is published as a new set (see FinStore).
type FinSet struct {
	identity string
	views    map[string]map[int32]*ormFin.FinTimeline
}

// NewFinSet builds a set from timelines keyed by view source (ormFin.FinSource) and instrument. The maps are
// copied; the timelines are shared (they are immutable).
func NewFinSet(views map[string]map[int32]*ormFin.FinTimeline) *FinSet {
	set := &FinSet{views: make(map[string]map[int32]*ormFin.FinTimeline, len(views))}
	sources := make([]string, 0, len(views))
	for source, timelines := range views {
		copied := make(map[int32]*ormFin.FinTimeline, len(timelines))
		for sid, tl := range timelines {
			if tl != nil {
				copied[sid] = tl
			}
		}
		set.views[source] = copied
		sources = append(sources, source)
	}
	sort.Strings(sources)
	digest := sha256.New()
	var buf [20]byte
	for _, source := range sources {
		digest.Write([]byte(source))
		digest.Write([]byte{0})
		timelines := set.views[source]
		sids := make([]int32, 0, len(timelines))
		for sid := range timelines {
			sids = append(sids, sid)
		}
		slices.Sort(sids)
		for _, sid := range sids {
			tl := timelines[sid]
			binary.LittleEndian.PutUint32(buf[0:], uint32(sid))
			binary.LittleEndian.PutUint64(buf[4:], uint64(tl.Len()))
			binary.LittleEndian.PutUint64(buf[12:], uint64(tl.LastPubMS()))
			digest.Write(buf[:])
		}
	}
	set.identity = hex.EncodeToString(digest.Sum(nil)[:12])
	return set
}

// Timeline returns the timeline of an instrument in a view, nil when it has none.
func (s *FinSet) Timeline(source string, sid int32) *ormFin.FinTimeline {
	if s == nil {
		return nil
	}
	return s.views[source][sid]
}

// Sources lists the views of the set, sorted.
func (s *FinSet) Sources() []string {
	if s == nil {
		return nil
	}
	out := make([]string, 0, len(s.views))
	for source := range s.views {
		out = append(out, source)
	}
	sort.Strings(out)
	return out
}

// Identity summarises the contents (views, instruments, row counts and latest publication times).
func (s *FinSet) Identity() string {
	if s == nil {
		return ""
	}
	return s.identity
}

// FinSet makes a fixed set usable wherever a FinSource is expected.
func (s *FinSet) FinSet() *FinSet { return s }

// FinSourceIdentity is the identity of a fixed set: its contents.
func (s *FinSet) FinSourceIdentity() string { return s.Identity() }

// FinSource supplies the fundamentals a Session or Batch reads. FinSet is called once per evaluation, so one
// evaluation always reads one consistent set. FinSourceIdentity names the source for computation sharing: two
// consumers may share a Session only when it is equal.
type FinSource interface {
	FinSet() *FinSet
	FinSourceIdentity() string
}

// ---- evaluation ----

type finSlotMeta struct {
	source, statement, period string
	fields                    []string
	maxAge                    int64
	unlimited                 bool
}

type finNodeMeta struct {
	slot   int
	col    int // index into the slot's fields, -1 for report metadata
	view   ormFin.FinView
	meta   uint8
	maxAge int64
}

// finAssetState is one instrument's position in every view the plan reads.
type finAssetState struct {
	cur  []ormFin.FinCursor
	cols [][]int // [slot][slot field] -> timeline column, -1 = not carried
}

func newFinAssetState(meta *planSideMeta, set *FinSet, sid int32, gridMS int64) *finAssetState {
	st := &finAssetState{cur: make([]ormFin.FinCursor, len(meta.finSlots)), cols: make([][]int, len(meta.finSlots))}
	for i, slot := range meta.finSlots {
		tl := set.Timeline(slot.source, sid)
		st.cur[i] = tl.At(gridMS)
		cols := make([]int, len(slot.fields))
		for f, name := range slot.fields {
			cols[f] = tl.FieldIndex(name)
		}
		st.cols[i] = cols
	}
	return st
}

func (st *finAssetState) clone() *finAssetState {
	return &finAssetState{cur: slices.Clone(st.cur), cols: st.cols}
}

func (st *finAssetState) advance(gridMS int64) {
	for i := range st.cur {
		st.cur[i].Advance(gridMS)
	}
}

// finValue reads one leaf at the cursor. It never allocates.
func finValue(m *finNodeMeta, st *finAssetState, gridMS int64) Numeric {
	cur := &st.cur[m.slot]
	if !cur.OK() {
		return Numeric{nan, Missing}
	}
	pub := cur.PubMS()
	if m.maxAge > 0 && gridMS-pub > m.maxAge {
		return Numeric{nan, Stale}
	}
	switch m.meta {
	case finMetaPeriodEnd:
		return Numeric{float64(cur.PeriodEnd()), Valid}
	case finMetaPubMS:
		return Numeric{float64(pub), Valid}
	case finMetaAgeMS:
		return Numeric{float64(gridMS - pub), Valid}
	}
	col := st.cols[m.slot][m.col]
	if col < 0 {
		return Numeric{nan, Missing}
	}
	if m.view == ormFin.FinViewCur {
		return finCell(cur.Float(col))
	}
	base := cur.PrevRow()
	if m.view == ormFin.FinViewYoY || m.view == ormFin.FinViewYoYGrowth {
		base = cur.YoYRow()
	}
	if m.view == ormFin.FinViewPrev || m.view == ormFin.FinViewYoY {
		if base < 0 {
			return Numeric{nan, Missing}
		}
		return finCell(cur.Timeline().RowFloat(base, col))
	}
	value := finCell(cur.Float(col))
	if value.Validity != Valid {
		return value
	}
	if base < 0 {
		return Numeric{nan, Missing}
	}
	baseValue := finCell(cur.Timeline().RowFloat(base, col))
	if baseValue.Validity != Valid {
		return baseValue
	}
	// Same arithmetic as ormFin.FinCursor.Growth, with the zero base reported as NonFinite.
	return numeric(cur.Get(ormFin.FinFieldRef{View: m.view, Index: col}))
}

func finCell(v float64) Numeric {
	if v != v {
		return Numeric{nan, Null}
	}
	return numeric(v)
}

// FinIsMeta reports whether name is a derived metadata field (period end, publication time, age) that has no
// previous/year-ago view.
func FinIsMeta(name string) bool { return finMetaOf(name) != finMetaNone }

// FinSweep reads one fundamentals reference of one instrument along advancing grid times: the same cursor and
// arithmetic as a fin-field node, for callers that sweep a timeline outside a Session (panels).
type FinSweep struct {
	meta finNodeMeta
	st   finAssetState
}

// NewFinSweep positions a sweep at startMS.
func NewFinSweep(tl *ormFin.FinTimeline, view ormFin.FinView, name string, maxAgeMS, startMS int64) *FinSweep {
	return &FinSweep{
		meta: finNodeMeta{view: view, meta: finMetaOf(name), maxAge: maxAgeMS, col: 0},
		st:   finAssetState{cur: []ormFin.FinCursor{tl.At(startMS)}, cols: [][]int{{tl.FieldIndex(name)}}},
	}
}

// At advances the cursor to gridMS (non-decreasing) and returns the value visible then.
func (s *FinSweep) At(gridMS int64) Numeric {
	s.st.cur[0].Advance(gridMS)
	return finValue(&s.meta, &s.st, gridMS)
}
