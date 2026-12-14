package readmodel

import (
	"context"
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/calendarstore"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
)

// Paging bounds of the bar reads.
const (
	DefaultBarLimit = 1000
	MaxBarLimit     = 5000
)

// Adjustment modes of a bar read, the same names the engine uses (`markets.<label>.adjust`).
const (
	AdjustNone = orm.AdjModeNone // stored prices as they are
	AdjustPre  = orm.AdjModePre  // front-adjusted: anchored at the newest factor point, recent bars stay raw
	AdjustPost = orm.AdjModePost // back-adjusted: the history never moves
)

// Bar read orders.
const (
	OrderAsc  = "asc"  // oldest first (default)
	OrderDesc = "desc" // newest first
)

// BarQuery selects the closed bars of one instrument and timeframe. A closed bar is one that was complete at
// EndMs (or at the clock when EndMs is 0): the bar still forming is UnfinishedBar.
type BarQuery struct {
	Sid       int32
	Timeframe string
	// StartMs and EndMs bound the bar labels, [StartMs, EndMs) in UTC milliseconds; 0 = unbounded.
	StartMs int64
	EndMs   int64
	// Fields are the columns to return. Empty selects every column of the instrument's bar family (open, high,
	// low, close, volume and the family's own extra columns); "*" selects every column of the stored table,
	// extension columns that rows carried in Values included. "*" needs a stored timeframe (1m 5m 15m 1h 1d).
	Fields []string
	// Limit is the page size, 1..MaxBarLimit, 0 = DefaultBarLimit.
	Limit int
	// Cursor is Next of the previous page of the same query; "" starts at the first page.
	Cursor string
	// Order is OrderAsc (default) or OrderDesc: the order of the rows within and across pages.
	Order string
	// Adjust is AdjustNone (default), AdjustPre or AdjustPost. Adjusting uses the stored factor points of the
	// instrument through the engine's own FactorLine.Adjust: price columns and volume are scaled, other columns
	// pass through, and every adjusted row gets Values["factor"] (the price ratio applied).
	Adjust string
	// AnchorMs is the price anchor of AdjustPre: bars are scaled to the price space in effect at that time.
	// 0 = the newest stored factor point (the engine's live anchor), so the newest bars stay raw.
	AnchorMs int64
}

// BarPage is one page of closed bars.
type BarPage struct {
	Sid       int32
	Symbol    string
	Timeframe string
	// Adjust is the mode applied (AdjustNone when the instrument has no factor points) and AnchorMs the anchor
	// used by AdjustPre (0 otherwise).
	Adjust   string
	AnchorMs int64
	// Columns are the value columns of the rows, in table order. Rows hold exactly these keys; a NULL is nil.
	Columns []string
	// Items are orm.DataSeries rows (Values map[string]any: custom columns, types and NULLs as stored), in the
	// query order. Ins is set; Adj describes the factor segment of an adjusted row.
	Items []*orm.DataSeries
	// Next is the cursor of the following page, "" on the last one. Treat it as opaque.
	Next string
}

// Bar is the JSON form of one bar row.
type Bar struct {
	TimeMs int64          `json:"time_ms"` // label of the bar: its first instant, UTC ms
	EndMs  int64          `json:"end_ms"`  // end of the bar (exclusive); follows the instrument's session calendar
	Values map[string]any `json:"values"`  // column -> value; NULL is null, a non-finite number is null
}

// Bars converts the rows to their JSON form.
func (p *BarPage) Bars() []Bar {
	out := make([]Bar, 0, len(p.Items))
	for _, row := range p.Items {
		out = append(out, Bar{TimeMs: row.TimeMS, EndMs: row.EndMS, Values: jsonValues(row.Values)})
	}
	return out
}

// MarshalJSON writes the page as {sid, symbol, timeframe, adjust, anchor_ms, columns, items, next}.
func (p *BarPage) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Sid       int32    `json:"sid"`
		Symbol    string   `json:"symbol"`
		Timeframe string   `json:"timeframe"`
		Adjust    string   `json:"adjust"`
		AnchorMs  int64    `json:"anchor_ms"`
		Columns   []string `json:"columns"`
		Items     []Bar    `json:"items"`
		Next      string   `json:"next"`
	}{p.Sid, p.Symbol, p.Timeframe, p.Adjust, p.AnchorMs, nonNil(p.Columns), p.Bars(), p.Next})
}

// jsonValues makes values encodable: a NaN or infinity (not JSON) becomes null.
func jsonValues(values map[string]any) map[string]any {
	out := make(map[string]any, len(values))
	for key, v := range values {
		if f, ok := v.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
			v = nil
		}
		out[key] = v
	}
	return out
}

// timeCursor is the cursor of a bar read: a bar label, "v1.<ms>".
func parseTimeCursor(cursor string) (int64, bool, error) {
	if cursor == "" {
		return 0, false, nil
	}
	n, err := strconv.ParseInt(strings.TrimPrefix(cursor, cursorPrefix), 10, 64)
	if err != nil || n <= 0 || !strings.HasPrefix(cursor, cursorPrefix) {
		return 0, false, argError("invalid cursor")
	}
	return n, true, nil
}

// now is the reader's clock: the wall clock unless WithClock replaced it. A read model describes the stored data
// as of the real present, so it has no simulated time.
func (r *Reader) now() time.Time {
	if r.clock != nil {
		return r.clock()
	}
	return time.Now()
}

// WithClock returns a reader on the same handle whose "now" (the end of an open bar window, the freshness of an
// unfinished bar) is read from clock, for tests and replays.
func (r *Reader) WithClock(clock func() time.Time) *Reader { return &Reader{q: r.q, clock: clock} }

// calendarTTL is how long a Reader keeps the trading calendars it loaded for bar reads.
const calendarTTL = 10 * time.Minute

// calendars is the lazily loaded calendar service of a Reader: stored calendars are read once per TTL, so a
// long-lived reader (a web site) follows calendar updates.
type calendars struct {
	mu      sync.Mutex
	svc     *orm.Calendars
	created time.Time
}

func (r *Reader) bindCalendar(ins *orm.Instrument) {
	storageOf := r.q.Storage()
	if storageOf == nil {
		return
	}
	r.cals.mu.Lock()
	if r.cals.svc == nil || r.now().Sub(r.cals.created) > calendarTTL {
		r.cals.svc = orm.NewCalendars(calendarstore.NewCalendarStore(storageOf))
		r.cals.created = r.now()
	}
	svc := r.cals.svc
	r.cals.mu.Unlock()
	svc.Bind(ins)
}

// instrument reads the live instrument sid and binds its trading calendar; nil when it is unknown.
func (r *Reader) instrument(ctx context.Context, sid int32) (*orm.Instrument, error) {
	if sid <= 0 {
		return nil, argError("sid is required")
	}
	rows, err := catalog.On(r.q).ListInstrumentsByIDs(ctx, []int32{sid})
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	r.bindCalendar(rows[0])
	return rows[0], nil
}

// readQueries is the handle a bar read runs on: the reader's, with the clock set.
func (r *Reader) readQueries() *storage.Queries {
	return r.q.WithKlineRuntimeOptions(storage.KlineRuntimeOptions{NowMS: r.now().UnixMilli(), ClockValid: true, ConcurNum: 1})
}

// ReadBars reads one page of closed bars. Rows are orm.DataSeries with Values map[string]any exactly as the
// engine reads them: no typed OHLCV path, custom columns and NULLs preserved. An unknown sid is an
// ErrArgument error. Both backends return the same rows; adjusted reads use the engine's factor code.
func (r *Reader) ReadBars(ctx context.Context, q BarQuery) (*BarPage, error) {
	limit := q.Limit
	if limit == 0 {
		limit = DefaultBarLimit
	}
	if limit < 0 || limit > MaxBarLimit {
		return nil, argError("limit must be between 1 and %d", MaxBarLimit)
	}
	desc := false
	switch q.Order {
	case "", OrderAsc:
	case OrderDesc:
		desc = true
	default:
		return nil, argError("order must be %s or %s", OrderAsc, OrderDesc)
	}
	mode := core.AdjNone // unlike the engine's default (pre), a read returns the stored prices unless asked
	var err error
	if q.Adjust != "" {
		mode, err = orm.ParseAdjMode(q.Adjust)
	}
	if err != nil {
		return nil, argError("%v", err)
	}
	if q.StartMs < 0 || q.EndMs < 0 || q.AnchorMs < 0 || q.EndMs > 0 && q.EndMs <= q.StartMs {
		return nil, argError("the window must satisfy 0 <= start < end")
	}
	if err := series.ValidateKlineTimeframe(q.Timeframe); err != nil {
		return nil, argError("%v", err)
	}
	cursor, hasCursor, err := parseTimeCursor(q.Cursor)
	if err != nil {
		return nil, err
	}
	ins, err := r.instrument(ctx, q.Sid)
	if err != nil {
		return nil, err
	}
	if ins == nil {
		return nil, argError("unknown sid %d", q.Sid)
	}
	fam := ins.BarFamily()
	fields, err := r.barFields(ctx, ins, q.Timeframe, q.Fields)
	if err != nil {
		return nil, err
	}
	start, end := q.StartMs, q.EndMs
	if hasCursor {
		if desc {
			end = cursor // the cursor is the oldest label of the previous page: continue below it
		} else {
			start = max(start, cursor)
		}
	}
	order := series.ReadForward
	if desc {
		order = series.ReadReverse
	}
	rows, rerr := series.On(r.readQueries()).Read(ctx, series.ReadRequest{
		Ins: ins, TimeFrame: q.Timeframe, Fields: fields, StartMS: start, EndMS: end, Limit: limit + 1,
		Raw: true, Order: order, ExactWindow: true,
	})
	if rerr != nil {
		return nil, rerr
	}
	page := &BarPage{Sid: ins.ID, Symbol: ins.Symbol, Timeframe: q.Timeframe, Adjust: AdjustNone,
		Columns: fam.ResolveFields(fields), Items: []*orm.DataSeries{}}
	if len(fields) > 0 {
		page.Columns = slices.Clone(fields)
	}
	if len(rows) > limit {
		if desc { // ascending result of the newest limit+1 rows: the extra row is the oldest
			rows = rows[len(rows)-limit:]
			page.Next = cursorPrefix + strconv.FormatInt(rows[0].TimeMS, 10)
		} else {
			page.Next = cursorPrefix + strconv.FormatInt(rows[limit].TimeMS, 10)
			rows = rows[:limit]
		}
	}
	if mode != core.AdjNone {
		if rows, err = r.adjustRows(ctx, ins, rows, mode, q.AnchorMs, page); err != nil {
			return nil, err
		}
	}
	for _, row := range rows {
		row.Ins = ins
	}
	if desc {
		slices.Reverse(rows)
	}
	page.Items = append(page.Items, rows...)
	return page, nil
}

// barFields resolves the requested columns: nil = the family's (the reader's default), "*" = the stored table's.
func (r *Reader) barFields(ctx context.Context, ins *orm.Instrument, timeframe string, fields []string) ([]string, error) {
	if !slices.Contains(fields, "*") {
		for _, f := range fields {
			if strings.TrimSpace(f) == "" {
				return nil, argError("an empty column name")
			}
		}
		return fields, nil
	}
	table, subTF, _ := orm.ResolveBarTable(ins.BarFamily(), timeframe)
	if table == "" || subTF != "" {
		return nil, argError(`fields "*" needs a stored timeframe (1m, 5m, 15m, 1h, 1d), not %q`, timeframe)
	}
	cols, err := r.tableColumns(ctx, table)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, c := range cols {
		if c != "sid" && c != "ts" && c != "time" {
			out = append(out, c)
		}
	}
	if len(out) == 0 {
		return nil, argError("the table of %s has no value columns", timeframe)
	}
	return out, nil
}

// tableColumns lists the columns of a physical table in table order.
func (r *Reader) tableColumns(ctx context.Context, table string) ([]string, error) {
	query := `SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = $1 ORDER BY ordinal_position`
	args := []any{table}
	if r.Backend() == BackendQuestDB {
		query = `SELECT "column" FROM table_columns('` + strings.ReplaceAll(table, "'", "") + `')`
		args = nil
	}
	rows, err := r.q.DB.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

// adjustRows applies the factor line of the instrument with the engine's FactorLine.Adjust. A continuous series
// (one whose line names contracts) is stitched from several tables by the engine and is not offered.
func (r *Reader) adjustRows(ctx context.Context, ins *orm.Instrument, rows []*orm.DataSeries, mode int, anchorMs int64, page *BarPage) ([]*orm.DataSeries, error) {
	if ins.Combined {
		return nil, argError("%s is a continuous series: adjust none reads its own bars only", ins.Symbol)
	}
	factors, err := adjust.On(r.q).GetAdjFactors(ctx, ins.ID)
	if err != nil {
		return nil, err
	}
	line := adjust.FactorLineOfRows(ins.ID, factors, nil)
	if line.Empty() {
		return rows, nil
	}
	if line.Continuous() {
		return nil, argError("%s is a continuous series: adjust none reads its own bars only", ins.Symbol)
	}
	anchor := anchorMs
	if anchor == 0 {
		anchor = math.MaxInt64 // the newest point
	}
	page.Adjust = orm.AdjModeName(mode)
	if mode == core.AdjFront {
		page.AnchorMs = line.At(anchor).StartMS
	}
	return line.Adjust(rows, mode, anchor), nil
}

// AdjustPoint is one factor point of an instrument: from StartMs on, until the next point, stored prices are
// multiplied by Factor to give back-adjusted prices (Share is the cumulative share factor).
type AdjustPoint struct {
	StartMs int64   `json:"start_ms"`
	Factor  float64 `json:"factor"`
	Share   float64 `json:"share"`
}

// AdjustFactors reads the stored factor points of sid, ascending (non-crypto instruments carry them; [] when
// there are none). They are the input of the adjusted ReadBars modes.
func (r *Reader) AdjustFactors(ctx context.Context, sid int32) ([]AdjustPoint, error) {
	if sid <= 0 {
		return nil, argError("sid is required")
	}
	rows, err := adjust.On(r.q).GetAdjFactors(ctx, sid)
	if err != nil {
		return nil, err
	}
	out := make([]AdjustPoint, 0, len(rows))
	for _, row := range rows {
		out = append(out, AdjustPoint{StartMs: row.StartMs, Factor: row.Factor, Share: adjust.NormShare(row.Share)})
	}
	return out, nil
}

// UnfinishedBar is the bar still forming, as the live worker last cached it (the tables kline_un on TimescaleDB
// and kline_un_q on QuestDB hold one row per instrument and timeframe).
type UnfinishedBar struct {
	// Bar is a DataSeries row with Closed false; its Values hold the columns the cache keeps (open, high, low,
	// close, volume and the quote/buy-volume/trade-count columns the bar family maps them to). Custom columns
	// are not cached while a bar forms.
	Bar *orm.DataSeries
	// StopMs is the end of the data the bar has seen so far.
	StopMs int64
	// ExpireMs is when the cache entry stops being current; Fresh is whether it still was when it was read.
	ExpireMs int64
	Fresh    bool
}

// UnfinishedBar reads the cached unfinished bar of one instrument and timeframe, nil when none is cached. It
// reads the cache only: nothing is recomputed or written, so a stopped worker leaves a stale entry (Fresh
// false) rather than an error. The last closed bar is read with ReadBars.
func (r *Reader) UnfinishedBar(ctx context.Context, sid int32, timeframe string) (*UnfinishedBar, error) {
	if err := series.ValidateKlineTimeframe(timeframe); err != nil {
		return nil, argError("%v", err)
	}
	ins, err := r.instrument(ctx, sid)
	if err != nil {
		return nil, err
	}
	if ins == nil {
		return nil, argError("unknown sid %d", sid)
	}
	got, rerr := series.On(r.readQueries()).ReadUnfinished(ctx, sid, timeframe)
	if rerr != nil {
		return nil, rerr
	}
	if got == nil {
		return nil, nil
	}
	cal := ins.Calendar()
	row := orm.NewDataSeriesFromKline(ins, timeframe, got.Bar, nil, false, false, cal)
	row.Values = jsonableCopy(row.Values)
	now := r.now().UnixMilli()
	return &UnfinishedBar{Bar: row, StopMs: got.StopMS, ExpireMs: got.ExpireMS, Fresh: got.ExpireMS > now}, nil
}

func jsonableCopy(values map[string]any) map[string]any {
	out := make(map[string]any, len(values))
	for k, v := range values {
		out[k] = v
	}
	return out
}

// unfinishedJSON is the JSON form of UnfinishedBar.
type unfinishedJSON struct {
	Bar      Bar   `json:"bar"`
	StopMs   int64 `json:"stop_ms"`
	ExpireMs int64 `json:"expire_ms"`
	Fresh    bool  `json:"fresh"`
}

// MarshalJSON writes {bar: {time_ms, end_ms, values}, stop_ms, expire_ms, fresh}.
func (u *UnfinishedBar) MarshalJSON() ([]byte, error) {
	return json.Marshal(unfinishedJSON{Bar: Bar{TimeMs: u.Bar.TimeMS, EndMs: u.Bar.EndMS, Values: jsonValues(u.Bar.Values)},
		StopMs: u.StopMs, ExpireMs: u.ExpireMs, Fresh: u.Fresh})
}

// BarCoverageQuery asks which part of a window of one series is stored.
type BarCoverageQuery struct {
	Sid       int32
	Timeframe string
	// StartMs and EndMs bound the window, [StartMs, EndMs) in UTC ms; EndMs 0 = now. StartMs 0 = the start of the
	// first stored span (or the window end when nothing is stored).
	StartMs int64
	EndMs   int64
}

// Span is a time range [StartMs, StopMs) in UTC milliseconds.
type Span struct {
	StartMs int64 `json:"start_ms"`
	StopMs  int64 `json:"stop_ms"`
}

// BarCoverage splits a window of one series by what the coverage map (sranges) knows about it.
type BarCoverage struct {
	Sid       int32  `json:"sid"`
	Timeframe string `json:"timeframe"`
	StartMs   int64  `json:"start_ms"`
	EndMs     int64  `json:"end_ms"`
	// Covered are the spans fetched with data, merged and clipped to the window.
	Covered []Span `json:"covered"`
	// Empty are the spans that were fetched and found empty (checked holes: the venue had no bars there).
	Empty []Span `json:"empty"`
	// Gaps are the parts of the window nobody has fetched yet: these are what a download has to fill.
	Gaps []Span `json:"gaps"`
}

// BarCoverage reports the covered, checked-empty and never-fetched parts of a window of (sid, timeframe). The
// timeframe is the one read; an aggregated timeframe is answered with the coverage of the stored timeframe it is
// built from. Filling a gap is a write and stays with the worker (`banbot tool` and the download jobs, see the
// database guide); the read model only tells where the holes are.
func (r *Reader) BarCoverage(ctx context.Context, q BarCoverageQuery) (*BarCoverage, error) {
	if err := series.ValidateKlineTimeframe(q.Timeframe); err != nil {
		return nil, argError("%v", err)
	}
	if q.StartMs < 0 || q.EndMs < 0 || q.EndMs > 0 && q.EndMs <= q.StartMs {
		return nil, argError("the window must satisfy 0 <= start < end")
	}
	ins, err := r.instrument(ctx, q.Sid)
	if err != nil {
		return nil, err
	}
	if ins == nil {
		return nil, argError("unknown sid %d", q.Sid)
	}
	table, subTF, _ := orm.ResolveBarTable(ins.BarFamily(), q.Timeframe)
	if table == "" {
		return nil, argError("timeframe %q has no stored timeframe to read coverage from", q.Timeframe)
	}
	stored := q.Timeframe
	if subTF != "" {
		stored = subTF
	}
	end := q.EndMs
	if end == 0 {
		end = r.now().UnixMilli()
	}
	spans, err2 := series.On(r.q).ListSRanges(ctx, ins.ID, table, stored, q.StartMs, end)
	if err2 != nil {
		return nil, err2
	}
	return buildBarCoverage(ins.ID, q.Timeframe, q.StartMs, end, spans), nil
}

// buildBarCoverage clips the stored spans to the window and splits the window into covered, empty and gaps.
func buildBarCoverage(sid int32, timeframe string, startMs, endMs int64, spans []*orm.SRange) *BarCoverage {
	if startMs == 0 {
		startMs = endMs
		for _, s := range spans {
			startMs = min(startMs, s.StartMs)
		}
	}
	out := &BarCoverage{Sid: sid, Timeframe: timeframe, StartMs: startMs, EndMs: endMs,
		Covered: []Span{}, Empty: []Span{}, Gaps: []Span{}}
	var withData, empty, all []orm.MSRange
	for _, s := range spans {
		lo, hi := max(s.StartMs, startMs), min(s.StopMs, endMs)
		if hi <= lo {
			continue
		}
		span := orm.MSRange{Start: lo, Stop: hi}
		all = append(all, span)
		if s.HasData {
			withData = append(withData, span)
		} else {
			empty = append(empty, span)
		}
	}
	// a span with data wins where a checked-empty span overlaps it (the later write found rows)
	empty = subtractAll(empty, orm.MergeMSRanges(slices.Clone(withData)))
	out.Covered = toSpans(orm.MergeMSRanges(withData))
	out.Empty = toSpans(orm.MergeMSRanges(empty))
	out.Gaps = toSpans(orm.SubtractMSRanges(orm.MSRange{Start: startMs, Stop: endMs}, orm.MergeMSRanges(all)))
	return out
}

func subtractAll(ranges, minus []orm.MSRange) []orm.MSRange {
	var out []orm.MSRange
	for _, r := range ranges {
		out = append(out, orm.SubtractMSRanges(r, minus)...)
	}
	return out
}

func toSpans(ranges []orm.MSRange) []Span {
	out := make([]Span, 0, len(ranges))
	for _, r := range ranges {
		out = append(out, Span{StartMs: r.Start, StopMs: r.Stop})
	}
	return out
}
