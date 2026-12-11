package orm

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// finDailyLookbackMS bounds how far before the first requested time a daily (valuation) read looks for the
// snapshot that is current at that time, when the caller gives no staleness limit.
const finDailyLookbackMS = 45 * 86400000

// FinLoadOptions selects the timelines LoadFinTimelines builds.
type FinLoadOptions struct {
	Statement string
	Period    string   // read view; "" = the statement's default (report, or daily for valuation)
	Sids      []int32  // instruments; empty = every instrument that has rows
	Fields    []string // figures to carry; nil = the statement's standard fields
	// FromMS is the earliest time the timelines will be asked about and ToMS the latest (0 = no upper bound).
	// Fiscal statements always load their whole history up to ToMS (previous and year-ago periods need it, and
	// it is small); daily snapshots load from FromMS - LookbackMS.
	FromMS, ToMS int64
	LookbackMS   int64 // daily views only; 0 = 45 days
}

// LoadFinTimelines reads the rows needed to answer as-of questions in [FromMS, ToMS] and builds one timeline
// per instrument that has any. It is the one database access of the point-in-time paths: strategies, factor
// panels and research then read through cursors.
func (q *Queries) LoadFinTimelines(ctx context.Context, opts FinLoadOptions) (map[int32]*FinTimeline, *errs.Error) {
	out := make(map[int32]*FinTimeline)
	err := q.streamFinTimelines(ctx, opts, func(t *FinTimeline) error {
		out[t.Sid] = t
		return nil
	})
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	return out, nil
}

// streamFinTimelines builds the timelines selected by opts one instrument at a time, in sid order.
func (q *Queries) streamFinTimelines(ctx context.Context, opts FinLoadOptions, fn func(*FinTimeline) error) error {
	period := opts.Period
	if period == "" {
		period = FinDefaultPeriod(opts.Statement)
	}
	kinds, err := finViewPeriods(opts.Statement, period)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	fields := opts.Fields
	if fields == nil {
		fields = FinStdFields(opts.Statement)
	}
	list := FinListOptions{Sids: opts.Sids, Periods: kinds}
	if opts.ToMS > 0 {
		list.PubTo = opts.ToMS + 1
	}
	if period == FinPeriodDaily && opts.FromMS > 0 {
		lookback := opts.LookbackMS
		if lookback <= 0 {
			lookback = finDailyLookbackMS
		}
		list.PubFrom = max(opts.FromMS-lookback, 1)
	}
	// A huge IN list is slower than filtering a full scan here.
	var keep map[int32]bool
	if len(list.Sids) > finMaxInlineSids {
		keep = make(map[int32]bool, len(list.Sids))
		for _, sid := range list.Sids {
			keep[sid] = true
		}
		list.Sids = nil
	}
	sel := newFinSelection(opts.Statement, fields, q.isQuestDB(), false)
	// Map the timeline's field order onto the scan order (standard columns first, extracted fields after).
	scanIdx := make(map[string]int, len(sel.names))
	for i, name := range sel.names {
		scanIdx[name] = i
	}
	builder, err := NewFinTimelineBuilder(0, opts.Statement, period, fields)
	if err != nil {
		return err
	}
	where, args := q.finWhere(list)
	sql := "SELECT " + sel.columns() + " FROM " + FinTable(opts.Statement) + where + " ORDER BY sid, ts, period_end"
	cur, started := int32(0), false
	row := make([]float64, len(fields))
	var extraVals map[string]float64
	flush := func() error {
		if !started {
			return nil
		}
		t := builder.Build()
		if t.Len() == 0 {
			return nil
		}
		return fn(t)
	}
	err = q.queryFin(ctx, sql, args, sel, func(sid int32, pubMS, periodEnd int64, kind, currency string, vals []float64, extra []byte) error {
		if keep != nil && !keep[sid] {
			return nil
		}
		if !started || sid != cur {
			if err := flush(); err != nil {
				return err
			}
			builder.reset(sid)
			cur, started = sid, true
		}
		if sel.wantExtra {
			clear(extraVals)
			if len(extra) > 0 {
				if extraVals == nil {
					extraVals = make(map[string]float64)
				}
				if err := json.Unmarshal(extra, &extraVals); err != nil {
					return fmt.Errorf("sid=%d ts=%d: bad extra json: %w", sid, pubMS, err)
				}
			}
		}
		for i, name := range fields {
			if idx, ok := scanIdx[name]; ok {
				row[i] = vals[idx]
			} else if v, ok := extraVals[name]; ok {
				row[i] = v
			} else {
				row[i] = math.NaN()
			}
		}
		builder.AddValues(pubMS, periodEnd, kind, currency, row)
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

// finMaxInlineSids is the largest sid list sent to the server as an IN list.
const finMaxInlineSids = 2000

// FinAsOfMode selects how FinAsOf reads.
type FinAsOfMode uint8

const (
	// FinAsOfAuto picks FinAsOfSQL for a few times and plain fields, FinAsOfScan otherwise.
	FinAsOfAuto FinAsOfMode = iota
	// FinAsOfSQL asks the database for the as-of state of each time (QuestDB LATEST ON, PostgreSQL lateral
	// top-1): one query per time that touches only the versions it needs. Plain fields only.
	FinAsOfSQL
	// FinAsOfScan reads the rows once and sweeps a cursor per instrument over the times: one scan answers any
	// number of times and supports the derived views.
	FinAsOfScan
)

// finAsOfSQLMaxTimes is the largest number of times FinAsOfAuto answers with one query per time.
const finAsOfSQLMaxTimes = 3

// FinAsOfQuery asks for a matrix of fundamentals: for each time and instrument, the figures of the latest report
// published at or before that time.
type FinAsOfQuery struct {
	Statement string
	Period    string   // read view; "" = default
	Sids      []int32  // matrix columns, required
	Fields    []string // "<field>" or "<field>@prev|yoy|growth|yoy_growth"
	Times     []int64  // matrix rows, ascending
	// MaxAgeMS is the staleness limit: a report published more than MaxAgeMS before the time is not used
	// (the cell is NaN). 0 = no limit.
	MaxAgeMS int64
	Mode     FinAsOfMode
}

// FinMatrix is the result of a batch as-of read: times x instruments for every field. Cells are NaN when no
// report was visible, the report does not state the field, or it is older than the staleness limit.
type FinMatrix struct {
	Times  []int64
	Sids   []int32
	Fields []string
	// Data[f] is the matrix of Fields[f] in row-major order: Data[f][t*len(Sids)+s].
	Data [][]float64
	// PeriodEnd and PubMS describe the report each cell was read from (0 = none), same layout.
	PeriodEnd []int64
	PubMS     []int64
}

// At returns the value of field f at time index t for instrument index s.
func (m *FinMatrix) At(f, t, s int) float64 { return m.Data[f][t*len(m.Sids)+s] }

// Row returns the cross-section of field f at time index t (one value per instrument).
func (m *FinMatrix) Row(f, t int) []float64 {
	n := len(m.Sids)
	return m.Data[f][t*n : (t+1)*n]
}

func newFinMatrix(query *FinAsOfQuery) *FinMatrix {
	cells := len(query.Times) * len(query.Sids)
	m := &FinMatrix{Times: query.Times, Sids: query.Sids, Fields: query.Fields, Data: make([][]float64, len(query.Fields)),
		PeriodEnd: make([]int64, cells), PubMS: make([]int64, cells)}
	for f := range m.Data {
		col := make([]float64, cells)
		for i := range col {
			col[i] = math.NaN()
		}
		m.Data[f] = col
	}
	return m
}

// FinAsOf answers a batch as-of read. No look-ahead: a cell only uses rows published at or before its time, and
// a later restatement of an old period is used from its own publication time on.
func (q *Queries) FinAsOf(ctx context.Context, query FinAsOfQuery) (*FinMatrix, *errs.Error) {
	if query.Period == "" {
		query.Period = FinDefaultPeriod(query.Statement)
	}
	if _, err := finViewPeriods(query.Statement, query.Period); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	if len(query.Sids) == 0 || len(query.Fields) == 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "a fundamentals as-of read needs sids and fields")
	}
	if !sort.SliceIsSorted(query.Times, func(i, j int) bool { return query.Times[i] < query.Times[j] }) {
		return nil, errs.NewMsg(core.ErrBadConfig, "as-of times must be ascending")
	}
	refs := make([]FinFieldRef, len(query.Fields))
	plain := true
	for i, text := range query.Fields {
		ref, err := ParseFinFieldRef(text)
		if err != nil {
			return nil, errs.New(core.ErrBadConfig, err)
		}
		refs[i] = ref
		plain = plain && ref.View == FinViewCur && (IsFinStdField(query.Statement, ref.Name) || finSafeField.MatchString(ref.Name))
	}
	mode := query.Mode
	if mode == FinAsOfAuto {
		mode = FinAsOfScan
		if plain && len(query.Times) <= finAsOfSQLMaxTimes {
			mode = FinAsOfSQL
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	matrix := newFinMatrix(&query)
	if len(query.Times) == 0 {
		return matrix, nil
	}
	var err error
	if mode == FinAsOfSQL {
		if !plain {
			return nil, errs.NewMsg(core.ErrBadConfig, "the SQL as-of mode reads plain fields only")
		}
		err = q.finAsOfSQL(ctx, &query, refs, matrix)
	} else {
		err = q.finAsOfScan(ctx, &query, refs, matrix)
	}
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	return matrix, nil
}

// finAsOfScan loads the timelines of the requested instruments and sweeps each over the times.
func (q *Queries) finAsOfScan(ctx context.Context, query *FinAsOfQuery, refs []FinFieldRef, m *FinMatrix) error {
	col := make(map[int32]int, len(query.Sids))
	for i, sid := range query.Sids {
		col[sid] = i
	}
	var fields []string
	seen := make(map[string]bool, len(refs))
	for _, ref := range refs {
		if !seen[ref.Name] {
			seen[ref.Name] = true
			fields = append(fields, ref.Name)
		}
	}
	opts := FinLoadOptions{Statement: query.Statement, Period: query.Period, Sids: query.Sids, Fields: fields,
		FromMS: query.Times[0], ToMS: query.Times[len(query.Times)-1], LookbackMS: query.MaxAgeMS}
	nSid := len(query.Sids)
	var bound []FinFieldRef
	return q.streamFinTimelines(ctx, opts, func(t *FinTimeline) error {
		si, ok := col[t.Sid]
		if !ok {
			return nil
		}
		if bound == nil {
			bound = t.Resolve(refs) // every timeline of one load has the same columns
		}
		FillFinMatrixColumn(m, si, nSid, t, bound, query.MaxAgeMS)
		return nil
	})
}

// FillFinMatrixColumn writes one instrument's column of a matrix by sweeping a cursor of its timeline over the
// matrix times. refs must be resolved against the timeline. It is exported for callers that already hold
// timelines (factor panels).
func FillFinMatrixColumn(m *FinMatrix, si, nSid int, t *FinTimeline, refs []FinFieldRef, maxAgeMS int64) {
	cur := t.Cursor()
	for ti, tMS := range m.Times {
		cur.Advance(tMS)
		if !cur.OK() || (maxAgeMS > 0 && tMS-cur.PubMS() > maxAgeMS) {
			continue
		}
		cell := ti*nSid + si
		m.PeriodEnd[cell], m.PubMS[cell] = cur.PeriodEnd(), cur.PubMS()
		for f, ref := range refs {
			m.Data[f][cell] = cur.Get(ref)
		}
	}
}

// finAsOfSQL answers each time with one database query.
//
// QuestDB: LATEST ON ts PARTITION BY sid, period_end, period over the rows with ts <= T yields the visible
// version of every period; the current period of each instrument is then picked while reading. (An ASOF JOIN of
// a time grid against the table would return the row published last, which is a restated old period whenever
// one was published after the current report, so it is not used.)
//
// PostgreSQL/TimescaleDB: a LATERAL top-1 per instrument over the (sid, ts) primary key, ordered by period end,
// then quarter-before-annual, then publication time.
func (q *Queries) finAsOfSQL(ctx context.Context, query *FinAsOfQuery, refs []FinFieldRef, m *FinMatrix) error {
	kinds, _ := finViewPeriods(query.Statement, query.Period)
	names := make([]string, len(refs))
	for i, ref := range refs {
		names[i] = ref.Name
	}
	questDB := q.isQuestDB()
	sel := newFinSelection(query.Statement, names, questDB, false)
	valIdx := make([]int, len(refs)) // matrix field -> scan value
	for i, name := range names {
		valIdx[i] = -1
		for j, scanned := range sel.names {
			if scanned == name {
				valIdx[i] = j
			}
		}
	}
	col := make(map[int32]int, len(query.Sids))
	for i, sid := range query.Sids {
		col[sid] = i
	}
	quoted := make([]string, len(kinds))
	for i, kind := range kinds {
		quoted[i] = "'" + kind + "'"
	}
	periodIn := "period IN (" + strings.Join(quoted, ",") + ")"
	table := FinTable(query.Statement)
	nSid := len(query.Sids)
	inline := len(query.Sids) <= finMaxInlineSids
	for ti, tMS := range query.Times {
		var sql string
		args := []any{q.finTS(tMS)}
		lower := ""
		if query.Period == FinPeriodDaily {
			lookback := query.MaxAgeMS
			if lookback <= 0 {
				lookback = finDailyLookbackMS
			}
			args = append(args, q.finTS(max(tMS-lookback, 1)))
			lower = " AND ts >= $2"
		}
		if questDB {
			sidIn := ""
			if inline {
				sidIn = " AND sid IN (" + buildIntList(query.Sids) + ")"
			}
			sql = "SELECT " + sel.columns() + " FROM " + table + " WHERE ts <= $1" + lower + " AND " + periodIn + sidIn +
				" LATEST ON ts PARTITION BY sid, period_end, period"
		} else {
			lowerF := strings.ReplaceAll(lower, "ts", "f.ts")
			sql = "SELECT x.* FROM unnest($" + strconv.Itoa(len(args)+1) + "::int4[]) AS s(id) CROSS JOIN LATERAL (SELECT " +
				sel.columns() + " FROM " + table + " f WHERE f.sid = s.id AND f.ts <= $1" + lowerF + " AND " + periodIn +
				" ORDER BY f.period_end DESC, (f.period = 'quarter') DESC, f.ts DESC LIMIT 1) x"
			args = append(args, query.Sids)
		}
		// best[s] is the period chosen so far for instrument s at this time (QuestDB returns one row per period).
		base := ti * nSid
		kindOf := make([]uint8, nSid)
		err := q.queryFin(ctx, sql, args, sel, func(sid int32, pubMS, periodEnd int64, period, _ string, vals []float64, _ []byte) error {
			si, ok := col[sid]
			if !ok {
				return nil
			}
			cell := base + si
			kind, _ := finKindOf(period)
			if old := m.PeriodEnd[cell]; old != 0 {
				// keep the later period; for one period end the quarter row, then the later publication
				if periodEnd < old || (periodEnd == old && (kindOf[si] == finKindQuarter && kind != finKindQuarter ||
					kindOf[si] == kind && pubMS < m.PubMS[cell])) {
					return nil
				}
			}
			m.PeriodEnd[cell], m.PubMS[cell], kindOf[si] = periodEnd, pubMS, kind
			for f, idx := range valIdx {
				if idx >= 0 {
					m.Data[f][cell] = vals[idx]
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if query.MaxAgeMS > 0 {
			for si := 0; si < nSid; si++ {
				cell := base + si
				if m.PubMS[cell] != 0 && tMS-m.PubMS[cell] > query.MaxAgeMS {
					m.PeriodEnd[cell], m.PubMS[cell] = 0, 0
					for f := range m.Data {
						m.Data[f][cell] = math.NaN()
					}
				}
			}
		}
	}
	return nil
}

// FinPublishedBetween lists the instruments that had any row of the statement published in [fromMS, toMS):
// what a materialised panel must recompute after new reports or restatements arrived. The result is sorted.
func (q *Queries) FinPublishedBetween(ctx context.Context, statement string, fromMS, toMS int64) ([]int32, *errs.Error) {
	table := FinTable(statement)
	if table == "" {
		return nil, errs.NewMsg(core.ErrBadConfig, "unknown fundamentals statement %q", statement)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rows, err := q.db.Query(ctx, "SELECT DISTINCT sid FROM "+table+" WHERE ts >= $1 AND ts < $2", q.finTS(fromMS), q.finTS(toMS))
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	var out []int32
	for rows.Next() {
		var sid int32
		if err := rows.Scan(&sid); err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err)
		}
		out = append(out, sid)
	}
	if err := rows.Err(); err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// FinFingerprint summarises the stored rows of a statement published in [fromMS, toMS): row count and latest
// publication time. Rows are only ever appended, so an unchanged fingerprint means the window is unchanged; a
// cache of anything derived from the window is valid exactly while its fingerprint is.
type FinFingerprint struct {
	Rows      int64
	LastPubMS int64
}

// GetFinFingerprint reads the fingerprint of a publication window (toMS 0 = open end).
func (q *Queries) GetFinFingerprint(ctx context.Context, statement string, fromMS, toMS int64) (FinFingerprint, *errs.Error) {
	table := FinTable(statement)
	if table == "" {
		return FinFingerprint{}, errs.NewMsg(core.ErrBadConfig, "unknown fundamentals statement %q", statement)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	where, args := q.finWhere(FinListOptions{PubFrom: fromMS, PubTo: toMS})
	var fp FinFingerprint
	if q.isQuestDB() {
		// max(ts) over no rows yields no row on QuestDB, so count and max are read separately.
		if err := q.db.QueryRow(ctx, "SELECT count() FROM "+table+where, args...).Scan(&fp.Rows); err != nil {
			return fp, NewDbErr(core.ErrDbReadFail, err)
		}
		if fp.Rows > 0 {
			rows, err := q.db.Query(ctx, "SELECT ts FROM "+table+where+" ORDER BY ts DESC LIMIT 1", args...)
			if err != nil {
				return fp, NewDbErr(core.ErrDbReadFail, err)
			}
			defer rows.Close()
			for rows.Next() {
				var ts time.Time
				if err := rows.Scan(&ts); err != nil {
					return fp, NewDbErr(core.ErrDbReadFail, err)
				}
				fp.LastPubMS = ts.UnixMilli()
			}
			if err := rows.Err(); err != nil {
				return fp, NewDbErr(core.ErrDbReadFail, err)
			}
		}
		return fp, nil
	}
	if err := q.db.QueryRow(ctx, "SELECT count(*), coalesce(max(ts), 0) FROM "+table+where, args...).Scan(&fp.Rows, &fp.LastPubMS); err != nil {
		return fp, NewDbErr(core.ErrDbReadFail, err)
	}
	return fp, nil
}
