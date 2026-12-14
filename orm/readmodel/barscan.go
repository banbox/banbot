package readmodel

import (
	"context"
	"fmt"
	"regexp"
	"slices"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	utils2 "github.com/banbox/banexg/utils"
)

// Bounds of the scan reads (ReadCloses, BarStats).
const (
	// DefaultCloseLimit is the row cap of a ReadCloses window with Limit 0; a window with more rows is an error, not
	// a silently truncated series.
	DefaultCloseLimit = 100_000
	// MaxStatGaps bounds the gaps a BarStats lists; BarStat.GapsTruncated says more exist.
	MaxStatGaps = 1000
)

var columnName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// storedTable is the bar table of ins for a stored timeframe; an aggregated timeframe has no table of its own.
func storedTable(ins *orm.Instrument, timeframe string) (string, int64, error) {
	if err := series.ValidateKlineTimeframe(timeframe); err != nil {
		return "", 0, argError("%v", err)
	}
	table, subTF, _ := orm.ResolveBarTable(ins.BarFamily(), timeframe)
	if table == "" || subTF != "" {
		return "", 0, argError("timeframe %q is not a stored timeframe (1m, 5m, 15m, 1h, 1d)", timeframe)
	}
	return table, int64(utils2.TFToSecs(timeframe) * 1000), nil
}

// timeExpr is the bar time as epoch milliseconds, and the comparison of that column with the $n bounds.
func (r *Reader) timeExpr() (ms string, col string, argMul int64) {
	if r.Backend() == BackendQuestDB {
		return "cast(ts as long)/1000", "ts", 1000
	}
	return "time", "time", 1
}

func (r *Reader) timeBound(pos int) string {
	if r.Backend() == BackendQuestDB {
		return fmt.Sprintf("cast($%d as timestamp)", pos)
	}
	return fmt.Sprintf("$%d", pos)
}

// CloseQuery selects a series of stored bars the way a chart or a screen reads it: every row of the bar table in
// the window, the aligned and the unaligned ones, without the completeness and alignment rules of ReadBars.
type CloseQuery struct {
	Sid int32
	// Timeframe is a stored timeframe: 1m, 5m, 15m, 1h or 1d.
	Timeframe string
	// FromMs..ToMs bound the bar labels in UTC milliseconds. The window is closed, [FromMs, ToMs], unless
	// EndExclusive makes it [FromMs, ToMs). ToMs 0 = unbounded.
	FromMs, ToMs int64
	EndExclusive bool
	// Fields are the columns read, default close. Each must be a column of the stored table.
	Fields []string
	// Limit caps the rows (0 = DefaultCloseLimit); a window with more rows is an ErrArgument error.
	Limit int
}

// ReadCloses reads the stored rows of one instrument and stored timeframe in a window, ascending by time, as
// orm.DataSeries (Values map[string]any: the selected columns, NULL is nil; EndMs = label + timeframe). Unlike
// ReadBars it does not require the bar to be complete or its label to sit on the timeframe grid, applies no
// adjustment and no coverage policy: it is the plain read of the table, in the database's own window.
func (r *Reader) ReadCloses(ctx context.Context, q CloseQuery) ([]*orm.DataSeries, error) {
	limit := q.Limit
	if limit == 0 {
		limit = DefaultCloseLimit
	}
	if limit < 0 || q.FromMs < 0 || q.ToMs < 0 || q.ToMs > 0 && (q.ToMs < q.FromMs || q.EndExclusive && q.ToMs == q.FromMs) {
		return nil, argError("limit and window must satisfy 0 <= from <= to")
	}
	ins, err := r.instrument(ctx, q.Sid)
	if err != nil {
		return nil, err
	}
	if ins == nil {
		return nil, argError("unknown sid %d", q.Sid)
	}
	table, step, err := storedTable(ins, q.Timeframe)
	if err != nil {
		return nil, err
	}
	fields := q.Fields
	if len(fields) == 0 {
		fields = []string{"close"}
	}
	cols, err := r.tableColumns(ctx, table)
	if err != nil {
		return nil, err
	}
	sel := ""
	for _, f := range fields {
		if !columnName.MatchString(f) || !slices.Contains(cols, f) {
			return nil, argError("column %q is not in table %s", f, table)
		}
		sel += ", " + f
	}
	msExpr, col, mul := r.timeExpr()
	where, args := "sid = $1", []any{q.Sid}
	if q.FromMs > 0 {
		args = append(args, q.FromMs*mul)
		where += fmt.Sprintf(" AND %s >= %s", col, r.timeBound(len(args)))
	}
	if q.ToMs > 0 {
		op := "<="
		if q.EndExclusive {
			op = "<"
		}
		args = append(args, q.ToMs*mul)
		where += fmt.Sprintf(" AND %s %s %s", col, op, r.timeBound(len(args)))
	}
	rows, err := r.q.DB.Query(ctx, fmt.Sprintf("SELECT %s AS t%s FROM %s WHERE %s ORDER BY %s LIMIT %d", msExpr, sel, table, where, col, limit+1), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*orm.DataSeries{}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, err
		}
		ms, ok := vals[0].(int64)
		if !ok {
			return nil, fmt.Errorf("bar time of %s has type %T", table, vals[0])
		}
		values := make(map[string]any, len(fields))
		for i, f := range fields {
			values[f] = vals[i+1]
		}
		out = append(out, &orm.DataSeries{Ins: ins, TimeMS: ms, EndMS: ms + step, Values: values})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) > limit {
		return nil, argError("the window holds more than %d rows: narrow it or raise limit", limit)
	}
	return out, nil
}

// BarStatQuery asks for the integrity of the stored rows of one series in a window.
type BarStatQuery struct {
	Sid int32
	// Timeframe is a stored timeframe: 1m, 5m, 15m, 1h or 1d.
	Timeframe string
	// FromMs..ToMs is the window of bar labels, [FromMs, ToMs) in UTC milliseconds; ToMs 0 = unbounded.
	FromMs, ToMs int64
	// GapBars is the gap threshold: consecutive rows more than GapBars timeframes apart form a gap (0 = any
	// missing bar, i.e. more than one timeframe apart).
	GapBars int
}

// BarGap is a hole between two consecutive stored rows: the label of the last row before it and of the first after.
type BarGap struct {
	PrevMs int64 `json:"prev_ms"`
	NextMs int64 `json:"next_ms"`
}

// BarStat is the integrity summary of the stored rows of a window. Counts, first/last label and gaps come from
// the bar table itself (not from the coverage map, which can mark never-fetched spans as done).
type BarStat struct {
	Sid       int32  `json:"sid"`
	Timeframe string `json:"timeframe"`
	// Found is false when the window holds no rows at all.
	Found bool `json:"found"`
	// Aligned counts the rows whose label is a multiple of the timeframe step (UTC), Misaligned the others.
	Aligned    int64 `json:"aligned"`
	Misaligned int64 `json:"misaligned"`
	// FirstMs/LastMs are the first and last aligned label (0 when there is none).
	FirstMs int64 `json:"first_ms"`
	LastMs  int64 `json:"last_ms"`
	// Gaps lists the holes between consecutive rows (aligned or not) wider than the threshold, ascending, at most
	// MaxStatGaps; GapsTruncated says there are more.
	Gaps          []BarGap `json:"gaps"`
	GapsTruncated bool     `json:"gaps_truncated"`
}

// BarStats summarizes the stored rows of one series and window with DB-side aggregation (counts and the gap scan
// run in the database on both backends); only the summary and the gap list come back.
func (r *Reader) BarStats(ctx context.Context, q BarStatQuery) (*BarStat, error) {
	if q.FromMs < 0 || q.ToMs < 0 || q.ToMs > 0 && q.ToMs <= q.FromMs || q.GapBars < 0 {
		return nil, argError("the window must satisfy 0 <= from < to and gap_bars >= 0")
	}
	ins, err := r.instrument(ctx, q.Sid)
	if err != nil {
		return nil, err
	}
	if ins == nil {
		return nil, argError("unknown sid %d", q.Sid)
	}
	table, step, err := storedTable(ins, q.Timeframe)
	if err != nil {
		return nil, err
	}
	msExpr, col, mul := r.timeExpr()
	where, args := "sid = $1", []any{q.Sid}
	if q.FromMs > 0 {
		args = append(args, q.FromMs*mul)
		where += fmt.Sprintf(" AND %s >= %s", col, r.timeBound(len(args)))
	}
	if q.ToMs > 0 {
		args = append(args, q.ToMs*mul)
		where += fmt.Sprintf(" AND %s < %s", col, r.timeBound(len(args)))
	}
	st := &BarStat{Sid: q.Sid, Timeframe: q.Timeframe, Gaps: []BarGap{}}
	var aligned, mis, first, last *int64
	counts := fmt.Sprintf(`SELECT sum(case when m = 0 then 1 else 0 end), sum(case when m <> 0 then 1 else 0 end),
min(case when m = 0 then t else null end), max(case when m = 0 then t else null end)
FROM (SELECT %s AS t, %s %% %d AS m FROM %s WHERE %s) AS s`, msExpr, msExpr, step, table, where)
	if err := r.q.DB.QueryRow(ctx, counts, args...).Scan(&aligned, &mis, &first, &last); err != nil {
		return nil, err
	}
	if aligned == nil && mis == nil {
		return st, nil // no row in the window
	}
	st.Found = true
	st.Aligned, st.Misaligned = deref(aligned), deref(mis)
	st.FirstMs, st.LastMs = deref(first), deref(last)
	gapMS := step * int64(q.GapBars+1)
	gaps := fmt.Sprintf(`SELECT prev, t FROM (SELECT t, lag(t) OVER (ORDER BY t) AS prev
FROM (SELECT %s AS t FROM %s WHERE %s) AS s) AS g WHERE prev IS NOT NULL AND t - prev > %d ORDER BY t LIMIT %d`,
		msExpr, table, where, gapMS, MaxStatGaps+1)
	rows, err := r.q.DB.Query(ctx, gaps, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var g BarGap
		if err := rows.Scan(&g.PrevMs, &g.NextMs); err != nil {
			return nil, err
		}
		st.Gaps = append(st.Gaps, g)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(st.Gaps) > MaxStatGaps {
		st.Gaps, st.GapsTruncated = st.Gaps[:MaxStatGaps], true
	}
	return st, nil
}
