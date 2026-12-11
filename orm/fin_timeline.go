package orm

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

// FinTimeline holds every stored version of one instrument's statement, restricted to one read view (period
// kind) and a fixed set of fields, in publication order. It answers "what was known at T" without a database:
// the rows visible at T are a prefix of the timeline, and for every prefix the timeline has precomputed which
// row is the current period, the previous period and the same period a year earlier — each in its latest
// version visible in that prefix. A restatement of an old period therefore changes the previous/year-ago
// answers from its own publication time on and never before, and never becomes the "current" report.
//
// A timeline is immutable once built and safe for concurrent readers; FinCursor is the per-reader position.
type FinTimeline struct {
	Sid       int32
	Statement string
	Period    string // read view: report, annual, quarter, ttm or daily
	Fields    []string

	fieldIdx map[string]int
	pub      []int64
	end      []int64
	kind     []uint8
	currency []string
	cols     [][]float64 // [field][row], NaN = not reported
	// as-of index: entry i describes the state once rows[0..i] are visible. -1 = no such period.
	cur, prev, yoy []int32
	values         []atomic.Pointer[map[string]any]
}

const (
	finKindQuarter uint8 = iota
	finKindAnnual
	finKindTTM
	finKindDaily
)

var finKindNames = [...]string{FinPeriodQuarter, FinPeriodAnnual, FinPeriodTTM, FinPeriodDaily}

func finKindOf(period string) (uint8, bool) {
	switch period {
	case FinPeriodQuarter:
		return finKindQuarter, true
	case FinPeriodAnnual:
		return finKindAnnual, true
	case FinPeriodTTM:
		return finKindTTM, true
	case FinPeriodDaily:
		return finKindDaily, true
	}
	return 0, false
}

// finYoYToleranceMS is how far the year-ago period end may be from "one calendar year earlier": fiscal calendars
// of 52/53 weeks move the period end by up to a week, and a changed fiscal year end must not match.
const finYoYToleranceMS = 20 * 86400000

// Len is the number of stored versions in the timeline.
func (t *FinTimeline) Len() int {
	if t == nil {
		return 0
	}
	return len(t.pub)
}

// FieldIndex returns the column of a field for the typed accessors, -1 when the timeline does not carry it.
func (t *FinTimeline) FieldIndex(name string) int {
	if t == nil {
		return -1
	}
	if idx, ok := t.fieldIdx[name]; ok {
		return idx
	}
	return -1
}

// LastPubMS is the publication time of the newest row, 0 for an empty timeline.
func (t *FinTimeline) LastPubMS() int64 {
	if t == nil || len(t.pub) == 0 {
		return 0
	}
	return t.pub[len(t.pub)-1]
}

// Cursor returns a reader positioned before the first row (nothing visible).
func (t *FinTimeline) Cursor() FinCursor { return FinCursor{tl: t, row: -1} }

// At returns a reader positioned at tMS: every row published at or before tMS is visible.
func (t *FinTimeline) At(tMS int64) FinCursor {
	c := t.Cursor()
	c.SeekTo(tMS)
	return c
}

// FinCursor is a position in a FinTimeline: the rows published at or before the cursor's time are visible. It
// is a small value; advancing it along increasing times costs one comparison per call while nothing new was
// published, and no call allocates.
type FinCursor struct {
	tl  *FinTimeline
	pos int32 // number of visible rows
	row int32 // current period's row, -1 = no report visible yet
}

// Advance moves the cursor forward to tMS (a time not before the previous one) and reports whether the current
// report changed: a new period, or a new version of the current period, became visible.
func (c *FinCursor) Advance(tMS int64) bool {
	t := c.tl
	if t == nil {
		return false
	}
	pos, n := int(c.pos), len(t.pub)
	if pos >= n || t.pub[pos] > tMS {
		return false
	}
	pos++
	for pos < n && t.pub[pos] <= tMS {
		pos++
	}
	c.pos = int32(pos)
	row := t.cur[pos-1]
	changed := row != c.row
	c.row = row
	return changed
}

// SeekTo positions the cursor at any time, forward or backward.
func (c *FinCursor) SeekTo(tMS int64) {
	t := c.tl
	if t == nil {
		return
	}
	pos := sort.Search(len(t.pub), func(i int) bool { return t.pub[i] > tMS })
	c.pos, c.row = int32(pos), -1
	if pos > 0 {
		c.row = t.cur[pos-1]
	}
}

// Timeline returns the timeline the cursor reads.
func (c FinCursor) Timeline() *FinTimeline { return c.tl }

// OK reports whether a report is visible at the cursor.
func (c FinCursor) OK() bool { return c.row >= 0 }

// Row is the timeline row of the current report, -1 when none is visible.
func (c FinCursor) Row() int { return int(c.row) }

// Float is the value of a field (by FieldIndex) in the current report, NaN when there is no report, the field
// is unknown or the report does not state it.
func (c FinCursor) Float(field int) float64 { return c.tl.cell(field, c.row) }

// PeriodEnd is the fiscal period end of the current report, 0 when none is visible.
func (c FinCursor) PeriodEnd() int64 {
	if c.row < 0 {
		return 0
	}
	return c.tl.end[c.row]
}

// PubMS is the publication time of the current report's visible version, 0 when none is visible.
func (c FinCursor) PubMS() int64 {
	if c.row < 0 {
		return 0
	}
	return c.tl.pub[c.row]
}

// PeriodKind is the stored period kind of the current report (annual, quarter, ttm, daily), "" when none.
func (c FinCursor) PeriodKind() string {
	if c.row < 0 {
		return ""
	}
	return finKindNames[c.tl.kind[c.row]]
}

// Currency is the reporting currency of the current report.
func (c FinCursor) Currency() string {
	if c.row < 0 {
		return ""
	}
	return c.tl.currency[c.row]
}

// PrevRow is the row of the period before the current one, in its latest visible version; -1 when unknown.
func (c FinCursor) PrevRow() int {
	if c.pos <= 0 {
		return -1
	}
	return int(c.tl.prev[c.pos-1])
}

// YoYRow is the row of the period ending one year before the current one (the same fiscal quarter of the
// previous year), in its latest visible version; -1 when no such period is visible.
func (c FinCursor) YoYRow() int {
	if c.pos <= 0 {
		return -1
	}
	return int(c.tl.yoy[c.pos-1])
}

// Prev is the field's value in the previous period (see PrevRow), NaN when unknown.
func (c FinCursor) Prev(field int) float64 {
	if c.pos <= 0 {
		return math.NaN()
	}
	return c.tl.cell(field, c.tl.prev[c.pos-1])
}

// YoY is the field's value in the same period one year earlier (see YoYRow), NaN when unknown.
func (c FinCursor) YoY(field int) float64 {
	if c.pos <= 0 {
		return math.NaN()
	}
	return c.tl.cell(field, c.tl.yoy[c.pos-1])
}

// Growth is the change of the field against the previous period: (cur - prev) / |prev|. NaN when either value
// is unknown or the base is zero.
func (c FinCursor) Growth(field int) float64 { return finGrowth(c.Float(field), c.Prev(field)) }

// YoYGrowth is the change of the field against the same period one year earlier: (cur - yoy) / |yoy|.
func (c FinCursor) YoYGrowth(field int) float64 { return finGrowth(c.Float(field), c.YoY(field)) }

func finGrowth(cur, base float64) float64 {
	if base == 0 || math.IsNaN(cur) || math.IsNaN(base) {
		return math.NaN()
	}
	return (cur - base) / math.Abs(base)
}

// Get evaluates a field reference (a field and a derived view) at the cursor.
func (c FinCursor) Get(ref FinFieldRef) float64 {
	switch ref.View {
	case FinViewCur:
		return c.Float(ref.Index)
	case FinViewPrev:
		return c.Prev(ref.Index)
	case FinViewYoY:
		return c.YoY(ref.Index)
	case FinViewGrowth:
		return c.Growth(ref.Index)
	case FinViewYoYGrowth:
		return c.YoYGrowth(ref.Index)
	}
	return math.NaN()
}

// LagRow is the row of the k-th period before the current one (k = 0 is the current report), in its latest
// version visible at the cursor; -1 when there is none. Lags beyond 1 walk the visible rows (not for hot paths;
// PrevRow and YoYRow are precomputed).
func (c FinCursor) LagRow(k int) int {
	if c.row < 0 || k < 0 {
		return -1
	}
	switch k {
	case 0:
		return int(c.row)
	case 1:
		return c.PrevRow()
	}
	vis := newFinVisible(c.tl.Period)
	for i := 0; i < int(c.pos); i++ {
		vis.add(c.tl, int32(i))
	}
	if len(vis.ends) <= k {
		return -1
	}
	return int(vis.rows[vis.ends[len(vis.ends)-1-k]])
}

// Values exposes the current report in the runtime data model: the timeline's fields (nil for a figure the
// report does not state), period_end, period, currency and pub_ms. The map is shared by every reader of the
// timeline and must not be modified. nil when no report is visible.
func (c FinCursor) Values() map[string]any { return c.tl.RowValues(int(c.row)) }

// RowValues is Values for any row (see FinCursor.PrevRow, YoYRow, LagRow); nil for row -1.
func (t *FinTimeline) RowValues(row int) map[string]any {
	if t == nil || row < 0 || row >= len(t.pub) {
		return nil
	}
	if cached := t.values[row].Load(); cached != nil {
		return *cached
	}
	out := make(map[string]any, len(t.Fields)+4)
	for i, name := range t.Fields {
		if v := t.cols[i][row]; math.IsNaN(v) {
			out[name] = nil
		} else {
			out[name] = v
		}
	}
	out[FinColPeriodEnd] = t.end[row]
	out[FinColPeriod] = finKindNames[t.kind[row]]
	out[FinColCurrency] = t.currency[row]
	out[FinColPubMS] = t.pub[row]
	t.values[row].CompareAndSwap(nil, &out)
	return *t.values[row].Load()
}

// RowFloat is the field's value in a row, NaN for row -1 or an unknown field.
func (t *FinTimeline) RowFloat(row, field int) float64 { return t.cell(field, int32(row)) }

// RowPeriodEnd is the period end of a row, 0 for row -1.
func (t *FinTimeline) RowPeriodEnd(row int) int64 {
	if t == nil || row < 0 || row >= len(t.end) {
		return 0
	}
	return t.end[row]
}

// RowPubMS is the publication time of a row, 0 for row -1.
func (t *FinTimeline) RowPubMS(row int) int64 {
	if t == nil || row < 0 || row >= len(t.pub) {
		return 0
	}
	return t.pub[row]
}

func (t *FinTimeline) cell(field int, row int32) float64 {
	if t == nil || row < 0 || field < 0 || field >= len(t.cols) {
		return math.NaN()
	}
	return t.cols[field][row]
}

// ---- derived views ----

// FinView selects which period of the visible history a field is read from.
type FinView uint8

const (
	FinViewCur       FinView = iota // the current report
	FinViewPrev                     // the previous period
	FinViewYoY                      // the same period one year earlier
	FinViewGrowth                   // (cur - prev) / |prev|
	FinViewYoYGrowth                // (cur - yoy) / |yoy|
)

var finViewNames = map[string]FinView{
	"": FinViewCur, "cur": FinViewCur, "prev": FinViewPrev, "yoy": FinViewYoY, "growth": FinViewGrowth, "yoy_growth": FinViewYoYGrowth,
}

// FinFieldRef is a field of a timeline read through a view. Its text form is "<field>" or "<field>@<view>" with
// view prev, yoy, growth or yoy_growth, e.g. "revenue@yoy_growth".
type FinFieldRef struct {
	Name  string
	View  FinView
	Index int // column in the timeline it was resolved against, -1 = unresolved
}

// ParseFinFieldRef parses "<field>[@<view>]". Index is left unresolved.
func ParseFinFieldRef(text string) (FinFieldRef, error) {
	name, view, _ := strings.Cut(strings.TrimSpace(text), "@")
	v, ok := finViewNames[view]
	if name == "" || !ok {
		return FinFieldRef{}, fmt.Errorf("bad fundamentals field %q: want <field> or <field>@prev|yoy|growth|yoy_growth", text)
	}
	return FinFieldRef{Name: name, View: v, Index: -1}, nil
}

// Resolve binds refs to the timeline's columns (Index -1 for a field the timeline does not carry).
func (t *FinTimeline) Resolve(refs []FinFieldRef) []FinFieldRef {
	out := make([]FinFieldRef, len(refs))
	for i, ref := range refs {
		ref.Index = t.FieldIndex(ref.Name)
		out[i] = ref
	}
	return out
}

// ---- building ----

// finVisible tracks, while rows become visible in publication order, the latest visible version of every period
// and the periods in order.
type finVisible struct {
	report bool
	rows   map[int64]int32 // period end -> row of its visible version
	ends   []int64         // visible period ends, ascending
}

func newFinVisible(period string) *finVisible {
	return &finVisible{report: period == FinPeriodReport, rows: make(map[int64]int32)}
}

// add makes row visible. In the report view a quarter row and an annual row can describe the same period end:
// the quarter row is the period's version, whichever was published first.
func (v *finVisible) add(t *FinTimeline, row int32) {
	end := t.end[row]
	old, seen := v.rows[end]
	if !seen {
		v.rows[end] = row
		idx, _ := slices.BinarySearch(v.ends, end)
		v.ends = slices.Insert(v.ends, idx, end)
		return
	}
	if v.report && t.kind[old] == finKindQuarter && t.kind[row] != finKindQuarter {
		return
	}
	v.rows[end] = row
}

// index returns the current, previous and year-ago rows of the visible state.
func (v *finVisible) index() (cur, prev, yoy int32) {
	n := len(v.ends)
	if n == 0 {
		return -1, -1, -1
	}
	curEnd := v.ends[n-1]
	cur, prev, yoy = v.rows[curEnd], -1, -1
	if n > 1 {
		prev = v.rows[v.ends[n-2]]
	}
	want := time.UnixMilli(curEnd).UTC().AddDate(-1, 0, 0).UnixMilli()
	idx, _ := slices.BinarySearch(v.ends, want)
	best, bestDiff := -1, int64(finYoYToleranceMS)+1
	for _, i := range [2]int{idx - 1, idx} {
		if i < 0 || i >= n-1 {
			continue
		}
		diff := v.ends[i] - want
		if diff < 0 {
			diff = -diff
		}
		if diff < bestDiff {
			best, bestDiff = i, diff
		}
	}
	if best >= 0 {
		yoy = v.rows[v.ends[best]]
	}
	return cur, prev, yoy
}

// FinTimelineBuilder collects the rows of one instrument and builds its timeline. Rows may be added in any
// order; rows of period kinds outside the view are ignored.
type FinTimelineBuilder struct {
	tl      *FinTimeline
	kinds   [4]bool
	sorted  bool
	lastPub int64
	lastEnd int64
}

// NewFinTimelineBuilder starts a timeline of a statement view carrying the given fields.
func NewFinTimelineBuilder(sid int32, statement, period string, fields []string) (*FinTimelineBuilder, error) {
	if period == "" {
		period = FinDefaultPeriod(statement)
	}
	kinds, err := finViewPeriods(statement, period)
	if err != nil {
		return nil, err
	}
	b := &FinTimelineBuilder{sorted: true, tl: &FinTimeline{Sid: sid, Statement: statement, Period: period,
		Fields: slices.Clone(fields), fieldIdx: make(map[string]int, len(fields)), cols: make([][]float64, len(fields))}}
	for i, name := range fields {
		if _, dup := b.tl.fieldIdx[name]; dup {
			return nil, fmt.Errorf("duplicate fundamentals field %q", name)
		}
		b.tl.fieldIdx[name] = i
	}
	for _, kind := range kinds {
		k, _ := finKindOf(kind)
		b.kinds[k] = true
	}
	return b, nil
}

// reset reuses the builder for another instrument with the same view and fields.
func (b *FinTimelineBuilder) reset(sid int32) {
	old := b.tl
	b.tl = &FinTimeline{Sid: sid, Statement: old.Statement, Period: old.Period, Fields: old.Fields,
		fieldIdx: old.fieldIdx, cols: make([][]float64, len(old.Fields))}
	b.sorted, b.lastPub, b.lastEnd = true, 0, 0
}

// AddValues adds one row whose figures are given in field order (NaN = not reported). It returns false when the
// row's period kind is not part of the view.
func (b *FinTimelineBuilder) AddValues(pubMS, periodEnd int64, period, currency string, vals []float64) bool {
	kind, ok := finKindOf(period)
	if !ok || !b.kinds[kind] {
		return false
	}
	t := b.tl
	if pubMS < b.lastPub || (pubMS == b.lastPub && periodEnd < b.lastEnd) {
		b.sorted = false
	}
	b.lastPub, b.lastEnd = pubMS, periodEnd
	t.pub = append(t.pub, pubMS)
	t.end = append(t.end, periodEnd)
	t.kind = append(t.kind, kind)
	t.currency = append(t.currency, currency)
	for i := range t.cols {
		v := math.NaN()
		if i < len(vals) {
			v = vals[i]
		}
		t.cols[i] = append(t.cols[i], v)
	}
	return true
}

// Add adds a stored row.
func (b *FinTimelineBuilder) Add(row *FinRow) bool {
	if row == nil {
		return false
	}
	kind, ok := finKindOf(row.Period)
	if !ok || !b.kinds[kind] {
		return false
	}
	var buf [24]float64
	vals := buf[:0]
	for _, name := range b.tl.Fields {
		v, has := row.Items[name]
		if !has {
			v = math.NaN()
		}
		vals = append(vals, v)
	}
	return b.AddValues(row.PubMS, row.PeriodEnd, row.Period, row.Currency, vals)
}

// Build finishes the timeline. The builder must not be used afterwards (except through reset).
func (b *FinTimelineBuilder) Build() *FinTimeline {
	t := b.tl
	n := len(t.pub)
	if !b.sorted {
		order := make([]int, n)
		for i := range order {
			order[i] = i
		}
		sort.SliceStable(order, func(i, j int) bool {
			a, c := order[i], order[j]
			if t.pub[a] != t.pub[c] {
				return t.pub[a] < t.pub[c]
			}
			return t.end[a] < t.end[c]
		})
		t.pub = permute(t.pub, order)
		t.end = permute(t.end, order)
		t.kind = permute(t.kind, order)
		t.currency = permute(t.currency, order)
		for i := range t.cols {
			t.cols[i] = permute(t.cols[i], order)
		}
	}
	t.cur, t.prev, t.yoy = make([]int32, n), make([]int32, n), make([]int32, n)
	t.values = make([]atomic.Pointer[map[string]any], n)
	vis := newFinVisible(t.Period)
	for i := 0; i < n; i++ {
		vis.add(t, int32(i))
		t.cur[i], t.prev[i], t.yoy[i] = vis.index()
	}
	return t
}

func permute[T any](src []T, order []int) []T {
	out := make([]T, len(src))
	for i, from := range order {
		out[i] = src[from]
	}
	return out
}

// BuildFinTimeline builds the timeline of one instrument from stored rows. fields nil carries every figure that
// occurs in the rows (sorted by name).
func BuildFinTimeline(sid int32, statement, period string, fields []string, rows []*FinRow) (*FinTimeline, error) {
	if fields == nil {
		seen := make(map[string]bool)
		for _, row := range rows {
			for name := range row.Items {
				if !seen[name] {
					seen[name] = true
					fields = append(fields, name)
				}
			}
		}
		sort.Strings(fields)
	}
	b, err := NewFinTimelineBuilder(sid, statement, period, fields)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row != nil && (row.Sid == 0 || row.Sid == sid) {
			b.Add(row)
		}
	}
	return b.Build(), nil
}
