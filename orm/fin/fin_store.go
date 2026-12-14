package fin

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgtype"
)

// FinRow is one published version of one fiscal period of an instrument (a row of a fundamentals table).
// Items holds the standard fields and the source's other fields together, like banexg.FinReport.Items.
type FinRow struct {
	Sid       int32
	PubMS     int64 // publication time: the row is invisible before it
	PeriodEnd int64 // fiscal period end
	Period    string
	Currency  string
	Items     map[string]float64
}

// FinKey identifies a fiscal period inside one instrument and statement.
type FinKey struct {
	PeriodEnd int64
	Period    string
}

// Key returns the fiscal period the row describes.
func (r *FinRow) Key() FinKey { return FinKey{PeriodEnd: r.PeriodEnd, Period: r.Period} }

// Values exposes the row in the runtime data model: every figure under its name, plus period_end, period,
// currency and pub_ms. The map is freshly built and owned by the caller.
func (r *FinRow) Values() map[string]any {
	out := make(map[string]any, len(r.Items)+4)
	for name, value := range r.Items {
		out[name] = value
	}
	out[FinColPeriodEnd] = r.PeriodEnd
	out[FinColPeriod] = r.Period
	out[FinColCurrency] = r.Currency
	out[FinColPubMS] = r.PubMS
	return out
}

// Series exposes the row as a runtime event of the statement's series: TimeMS is the publication time.
func (r *FinRow) Series(statement string, ins *orm.Instrument) *orm.DataSeries {
	return &orm.DataSeries{Source: FinTable(statement), Sid: r.Sid, TimeMS: r.PubMS, EndMS: r.PubMS + 1,
		TimeFrame: FinTimeFrame, Closed: true, Values: r.Values(), Ins: ins}
}

func (r *FinRow) SameFacts(o *FinRow) bool {
	if r.Currency != o.Currency || len(r.Items) != len(o.Items) {
		return false
	}
	for name, value := range r.Items {
		other, ok := o.Items[name]
		if !ok || value != other {
			return false
		}
	}
	return true
}

// FinRowFromReport converts a banexg report. Figures that cannot be stored (NaN, infinite) are dropped; a figure
// whose name collides with a fixed column is kept under "_<name>". An empty Period of a valuation report means a
// daily snapshot.
func FinRowFromReport(sid int32, rep *banexg.FinReport) *FinRow {
	if rep == nil {
		return nil
	}
	row := &FinRow{Sid: sid, PubMS: rep.PubTime, PeriodEnd: rep.EndTime, Period: rep.Period, Currency: rep.Currency,
		Items: make(map[string]float64, len(rep.Items))}
	if row.Period == "" && rep.Statement == FinValuation {
		row.Period = FinPeriodDaily
	}
	for name, value := range rep.Items {
		if math.IsNaN(value) || math.IsInf(value, 0) || name == "" {
			continue
		}
		if finReserved[name] {
			name = "_" + name
		}
		row.Items[name] = value
	}
	return row
}

// FinSaveResult counts what SaveFinReports did with the rows it was given.
type FinSaveResult struct {
	Written   int // new rows stored
	Unchanged int // already stored with the same figures
	// Restated counts rows whose source silently changed figures it had already published under the same
	// publication time: they are stored as a new version published at the time of the save.
	Restated int
	Invalid  int // rows without a publication time, period end or known period kind
	// LastPubMS is the latest publication time written, 0 when nothing was.
	LastPubMS int64
}

// SaveFinReports appends the rows of one instrument and statement that are not stored yet. Nothing stored is
// ever changed:
//   - a row equal to the stored version of its (period, publication time), or to the latest stored version of
//     its period, is skipped;
//   - a row that differs from what is stored under the same publication time is a restatement the source did not
//     date: it is stored as a new version published at nowMS (never before the latest stored version), so earlier
//     as-of reads keep returning what was known then;
//   - any other row is stored under its own publication time.
//
// On QuestDB the call plans from the applied WAL and returns only when its last row is readable; a visibility
// timeout is an error that leaves the written rows in place (a retry finds them and writes nothing twice).
func (q Store) SaveFinReports(ctx context.Context, statement string, sid int32, rows []*FinRow, nowMS int64) (*FinSaveResult, *errs.Error) {
	res := &FinSaveResult{}
	table := FinTable(statement)
	if table == "" {
		return res, errs.NewMsg(core.ErrBadConfig, "unknown fundamentals statement %q", statement)
	}
	if sid <= 0 {
		return res, errs.NewMsg(core.ErrBadConfig, "fundamentals need a sid")
	}
	periods := FinPeriods(statement)
	valid := make([]*FinRow, 0, len(rows))
	minEnd, maxEnd := int64(math.MaxInt64), int64(0)
	for _, row := range rows {
		if row == nil {
			continue
		}
		if row.PubMS <= 0 || row.PeriodEnd <= 0 || !slices.Contains(periods, row.Period) || (row.Sid != 0 && row.Sid != sid) {
			res.Invalid++
			continue
		}
		valid = append(valid, row)
		minEnd, maxEnd = min(minEnd, row.PeriodEnd), max(maxEnd, row.PeriodEnd)
	}
	if len(valid) == 0 {
		return res, nil
	}
	sort.SliceStable(valid, func(i, j int) bool { return valid[i].PubMS < valid[j].PubMS })

	defer adjust.LockAdjustWriter(q.Store, table, sid)()
	if err := q.Backend().AwaitApplied(ctx, q.Queries, table, fmt.Sprintf("sid=%d", sid)); err != nil {
		return res, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	stored, err := q.ListFinRows(ctx, statement, FinListOptions{Sids: []int32{sid}, EndFrom: minEnd, EndTo: maxEnd + 1})
	if err != nil {
		return res, err
	}
	type versions struct {
		byPub  map[int64]*FinRow
		latest *FinRow
	}
	known := make(map[FinKey]*versions)
	add := func(row *FinRow) {
		v := known[row.Key()]
		if v == nil {
			v = &versions{byPub: make(map[int64]*FinRow, 2)}
			known[row.Key()] = v
		}
		v.byPub[row.PubMS] = row
		if v.latest == nil || row.PubMS > v.latest.PubMS {
			v.latest = row
		}
	}
	for _, row := range stored {
		add(row)
	}
	var writes []*FinRow
	for _, row := range valid {
		v := known[row.Key()]
		if v != nil {
			if same := v.byPub[row.PubMS]; same != nil {
				if same.SameFacts(row) || v.latest.SameFacts(row) {
					res.Unchanged++
					continue
				}
				cp := *row
				cp.PubMS = max(nowMS, v.latest.PubMS+1)
				row = &cp
				res.Restated++
			} else if row.PubMS > v.latest.PubMS && v.latest.SameFacts(row) {
				res.Unchanged++ // announced again without a change: the first publication stays the visible one
				continue
			}
		}
		cp := *row
		cp.Sid = sid
		writes = append(writes, &cp)
		add(&cp)
	}
	if len(writes) == 0 {
		return res, nil
	}
	if err := q.insertFinRows(ctx, statement, writes); err != nil {
		return res, storage.NewDbErr(core.ErrDbExecFail, err)
	}
	res.Written = len(writes)
	for _, row := range writes {
		res.LastPubMS = max(res.LastPubMS, row.PubMS)
	}
	// The rows are written and stay written. Returning before they are readable would let the caller plan the
	// next save, or serve an as-of read, from the old state. Rows of one save are committed in order, so the last
	// one being readable means all of them are.
	if err := q.awaitFinRow(ctx, table, writes[len(writes)-1]); err != nil {
		return res, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return res, nil
}

// awaitFinRow waits (QuestDB) until a written row can be read back.
func (q Store) awaitFinRow(ctx context.Context, table string, row *FinRow) error {
	return q.Backend().AwaitRow(ctx, q.Queries, table, "sid = $1 AND ts = $2 AND period_end = $3 AND period = $4",
		[]any{row.Sid, time.UnixMilli(row.PubMS).UTC(), row.PeriodEnd, row.Period}, func() error {
			return orm.NotVisibleError("questdb fundamentals row not visible before timeout: table=%s sid=%d ts=%d period_end=%d",
				table, row.Sid, row.PubMS, row.PeriodEnd)
		})
}

// finInsertBatch bounds one INSERT (at most 6+17 bound parameters per row).
const finInsertBatch = 1000

// insertFinRows writes rows as they are. An identical key is left alone on PostgreSQL and replaced by QuestDB's
// dedup; SaveFinReports only passes keys that are not stored.
func (q Store) insertFinRows(ctx context.Context, statement string, rows []*FinRow) error {
	table := FinTable(statement)
	std := FinStdFields(statement)
	stdSet := finStdFieldSets[statement]
	be := q.Backend()
	cols := make([]string, 0, len(std)+7)
	cols = append(cols, "sid", "ts", "end_ms", "period_end", "period", "currency")
	for _, name := range std {
		cols = append(cols, storage.QuoteIdent(name))
	}
	cols = append(cols, "extra")
	head := "INSERT INTO " + table + " (" + strings.Join(cols, ",") + ") VALUES "
	tail := be.InsertIgnoreTail("sid, ts, period_end, period")
	n := len(cols)
	insert := func(db storage.DBTX, batch []*FinRow) error {
		var sql strings.Builder
		sql.WriteString(head)
		args := make([]any, 0, len(batch)*n)
		for i, row := range batch {
			if i > 0 {
				sql.WriteByte(',')
			}
			sql.WriteByte('(')
			for c := 0; c < n; c++ {
				if c > 0 {
					sql.WriteByte(',')
				}
				if c == n-1 {
					sql.WriteString(be.JSONParam(i*n + c + 1))
				} else {
					sql.WriteByte('$')
					sql.WriteString(strconv.Itoa(i*n + c + 1))
				}
			}
			sql.WriteByte(')')
			args = append(args, row.Sid, be.TimeArg(row.PubMS), row.PubMS+1, row.PeriodEnd, row.Period, row.Currency)
			var extra map[string]float64
			base := len(args)
			for range std {
				args = append(args, nil)
			}
			for name, value := range row.Items {
				if math.IsNaN(value) || math.IsInf(value, 0) {
					continue
				}
				if idx, ok := stdSet[name]; ok {
					args[base+idx] = value
					continue
				}
				if extra == nil {
					extra = make(map[string]float64)
				}
				extra[name] = value
			}
			if extra == nil {
				args = append(args, nil)
			} else {
				raw, err := json.Marshal(extra)
				if err != nil {
					return err
				}
				args = append(args, string(raw))
			}
		}
		sql.WriteString(tail)
		_, err := db.Exec(ctx, sql.String(), args...)
		return err
	}
	run := func(target *storage.Queries) error {
		for off := 0; off < len(rows); off += finInsertBatch {
			if err := insert(target.DB, rows[off:min(off+finInsertBatch, len(rows))]); err != nil {
				return err
			}
		}
		return nil
	}
	return be.InWriteTx(ctx, q.Queries, run)
}

// FinListOptions filters ListFinRows. Zero values do not filter.
type FinListOptions struct {
	Sids    []int32  // instruments; empty = all
	Periods []string // stored period kinds; empty = all
	PubFrom int64    // publication time >= PubFrom
	PubTo   int64    // publication time < PubTo
	EndFrom int64    // period end >= EndFrom
	EndTo   int64    // period end < EndTo
	// Fields selects the figures to load; nil loads everything (all standard fields and the whole extra
	// object). Naming fields avoids decoding the extra JSON unless a non-standard field is among them.
	Fields []string
	// After resumes behind a row key: only rows after it in (publication time, period end, period) order, which
	// is the order of a single-sid read. Needs exactly one sid.
	After *FinRowAfter
	// Limit bounds the rows read (0 = no limit); it runs in the database.
	Limit int
}

// FinRowAfter is the key of the last row of a previous page.
type FinRowAfter struct {
	PubMS, PeriodEnd int64
	Period           string
}

// ListFinRows reads stored rows ordered by (sid, publication time, period end, period).
func (q Store) ListFinRows(ctx context.Context, statement string, opts FinListOptions) ([]*FinRow, *errs.Error) {
	var out []*FinRow
	err := q.scanFinRows(ctx, statement, opts, func(row *FinRow) error {
		out = append(out, row)
		return nil
	})
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return out, nil
}

// ReadFinSeries reads the rows of one instrument published in [startMS, endMS) as runtime events of the
// statement's series, in publication order (limit 0 = no limit). Every figure, standard or long-tail, is a key
// of Values next to period_end, period, currency and pub_ms. Several events can share a publication time (a
// company publishing two periods at once), which is why the generic SeriesStore.Read, whose pages are keyed by
// (sid, time), does not serve these tables.
func (q Store) ReadFinSeries(ctx context.Context, statement string, ins *orm.Instrument, startMS, endMS int64, limit int) ([]*orm.DataSeries, *errs.Error) {
	if ins == nil || ins.ID <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "a stored instrument is required")
	}
	rows, err := q.ListFinRows(ctx, statement, FinListOptions{Sids: []int32{ins.ID}, PubFrom: startMS, PubTo: endMS})
	if err != nil {
		return nil, err
	}
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	out := make([]*orm.DataSeries, len(rows))
	for i, row := range rows {
		out[i] = row.Series(statement, ins)
	}
	return out, nil
}

// scanFinRows streams the rows selected by opts to fn, ordered by (sid, ts, period_end, period).
func (q Store) scanFinRows(ctx context.Context, statement string, opts FinListOptions, fn func(*FinRow) error) error {
	table := FinTable(statement)
	if table == "" {
		return fmt.Errorf("unknown fundamentals statement %q", statement)
	}
	sel := newFinSelection(statement, opts.Fields, q.Backend(), true)
	where, args := q.finWhere(opts)
	sql := "SELECT " + sel.columns() + " FROM " + table + where + " ORDER BY sid, ts, period_end, period"
	if opts.Limit > 0 {
		sql += " LIMIT " + strconv.Itoa(opts.Limit)
	}
	return q.queryFin(ctx, sql, args, sel, func(sid int32, pubMS, periodEnd int64, period, currency string, vals []float64, extra []byte) error {
		row := &FinRow{Sid: sid, PubMS: pubMS, PeriodEnd: periodEnd, Period: period, Currency: currency,
			Items: make(map[string]float64, len(vals))}
		if len(extra) > 0 {
			if err := json.Unmarshal(extra, &row.Items); err != nil {
				return fmt.Errorf("%s sid=%d ts=%d: bad extra json: %w", table, sid, pubMS, err)
			}
			if sel.want != nil {
				for name := range row.Items {
					if !sel.want[name] {
						delete(row.Items, name)
					}
				}
			}
		}
		for i, value := range vals {
			if !math.IsNaN(value) {
				row.Items[sel.names[i]] = value
			}
		}
		return fn(row)
	})
}

// finWhere builds the WHERE clause of opts. Sid lists are inlined: both backends plan an integer IN list well and
// QuestDB has no array parameters.
func (q Store) finWhere(opts FinListOptions) (string, []any) {
	var conds []string
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	if len(opts.Sids) > 0 {
		conds = append(conds, "sid IN ("+storage.BuildIntList(opts.Sids)+")")
	}
	if len(opts.Periods) > 0 {
		quoted := make([]string, len(opts.Periods))
		for i, p := range opts.Periods {
			quoted[i] = "'" + strings.ReplaceAll(p, "'", "''") + "'"
		}
		conds = append(conds, "period IN ("+strings.Join(quoted, ",")+")")
	}
	if opts.PubFrom > 0 {
		conds = append(conds, "ts >= "+arg(q.finTS(opts.PubFrom)))
	}
	if opts.PubTo > 0 {
		conds = append(conds, "ts < "+arg(q.finTS(opts.PubTo)))
	}
	if opts.EndFrom > 0 {
		conds = append(conds, "period_end >= "+arg(opts.EndFrom))
	}
	if opts.EndTo > 0 {
		conds = append(conds, "period_end < "+arg(opts.EndTo))
	}
	if a := opts.After; a != nil {
		ts, end, period := arg(q.finTS(a.PubMS)), arg(a.PeriodEnd), arg(a.Period)
		conds = append(conds, "(ts > "+ts+" OR (ts = "+ts+" AND (period_end > "+end+" OR (period_end = "+end+" AND period > "+period+"))))")
	}
	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

// finTS converts a unix-ms time to the backend's ts parameter (QuestDB timestamp, PostgreSQL bigint).
func (q Store) finTS(ms int64) any { return q.Backend().TimeArg(ms) }

var finSafeField = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// finSelection is the column projection of a fundamentals read: the standard fields read as columns, the
// non-standard ones extracted from the extra object in SQL, or the whole extra object.
type finSelection struct {
	statement string
	ops       storage.MetaOps
	names     []string        // value names in scan order: standard columns, then SQL-extracted extra fields
	exprs     []string        // SQL expression of each name
	wantExtra bool            // the raw extra object is selected and decoded by the caller
	want      map[string]bool // when wantExtra with a field list: the extra fields to keep
}

// newFinSelection plans the projection for fields (nil = everything). decodeExtra makes non-standard fields come
// from the decoded extra object (any field name works); otherwise they are extracted in SQL, which needs
// identifier-like names.
func newFinSelection(statement string, fields []string, ops storage.MetaOps, decodeExtra bool) *finSelection {
	sel := &finSelection{statement: statement, ops: ops}
	if fields == nil {
		for _, name := range finStdFields[statement] {
			sel.names = append(sel.names, name)
			sel.exprs = append(sel.exprs, storage.QuoteIdent(name))
		}
		sel.wantExtra = true
		return sel
	}
	seen := make(map[string]bool, len(fields))
	var ext []string
	for _, name := range fields {
		if name == "" || seen[name] || finReserved[name] {
			continue
		}
		seen[name] = true
		if IsFinStdField(statement, name) {
			sel.names = append(sel.names, name)
			sel.exprs = append(sel.exprs, storage.QuoteIdent(name))
		} else {
			ext = append(ext, name)
		}
	}
	for _, name := range ext {
		if decodeExtra || !finSafeField.MatchString(name) {
			sel.wantExtra = true
			if sel.want == nil {
				sel.want = make(map[string]bool)
			}
			sel.want[name] = true
			continue
		}
		sel.names = append(sel.names, name)
		sel.exprs = append(sel.exprs, ops.JSONFloat("extra", name))
	}
	return sel
}

func (s *finSelection) columns() string {
	cols := make([]string, 0, len(s.exprs)+6)
	cols = append(cols, "sid", "ts", "period_end", "period", "currency")
	for i, expr := range s.exprs {
		cols = append(cols, expr+" AS "+storage.QuoteIdent("v"+strconv.Itoa(i)))
	}
	if s.wantExtra {
		cols = append(cols, s.ops.JSONSelect("extra"))
	}
	return strings.Join(cols, ", ")
}

// queryFin runs a query whose select list is sel.columns() and hands every row to fn. vals has one value per
// sel.names entry (NaN = NULL) and is reused between rows, as is extra.
func (q Store) queryFin(ctx context.Context, sql string, args []any, sel *finSelection,
	fn func(sid int32, pubMS, periodEnd int64, period, currency string, vals []float64, extra []byte) error) error {
	rows, err := q.DB.Query(ctx, sql, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var (
		sid       int32
		periodEnd int64
		period    pgtype.DriverBytes // valid until the next row: interned below
		currency  pgtype.DriverBytes
		extra     pgtype.Text
	)
	cells := make([]pgtype.Float8, len(sel.names))
	vals := make([]float64, len(sel.names))
	dest := make([]any, 0, len(cells)+6)
	dest = append(dest, &sid)
	tsDest, tsMS := sel.ops.TimeScan()
	dest = append(dest, tsDest)
	dest = append(dest, &periodEnd, &period, &currency)
	for i := range cells {
		dest = append(dest, &cells[i])
	}
	if sel.wantExtra {
		dest = append(dest, &extra)
	}
	// Symbol and text values repeat endlessly: hand out one string per distinct value.
	intern := make(map[string]string, 8)
	share := func(b []byte) string {
		if v, ok := intern[string(b)]; ok {
			return v
		}
		s := string(b)
		intern[s] = s
		return s
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		pubMS := tsMS()
		for i := range cells {
			if cells[i].Valid {
				vals[i] = cells[i].Float64
			} else {
				vals[i] = math.NaN()
			}
		}
		var raw []byte
		if sel.wantExtra && extra.Valid && extra.String != "" {
			raw = []byte(extra.String)
		}
		if err := fn(sid, pubMS, periodEnd, share(period), share(currency), vals, raw); err != nil {
			return err
		}
	}
	return rows.Err()
}

var finCoverageTFs = map[string]string{FinPeriodQuarter: "qtr", FinPeriodAnnual: "ann", FinPeriodTTM: "ttm", FinPeriodDaily: "day"}

// finCoverageKey is the sranges (table, timeframe) key of a statement's period kind fetched from a source.
func finCoverageKey(statement, period, source string) (table, timeframe string, err *errs.Error) {
	table, timeframe = FinTable(statement), finCoverageTFs[period]
	if table == "" || timeframe == "" {
		return "", "", errs.NewMsg(core.ErrBadConfig, "unknown fundamentals statement %q or period kind %q", statement, period)
	}
	if source != "" {
		table += "@" + source
	}
	return table, timeframe, nil
}

// FinCoverage is the coverage of one (sid, statement, period kind, source).
type FinCoverage struct {
	FromMS    int64 // period ends >= FromMS were requested
	ThroughMS int64 // fetched-through watermark, 0 = never synced
	HasData   bool
}

// GetFinCoverage reads the coverage of (sid, statement, period kind, source).
func (q Store) GetFinCoverage(ctx context.Context, statement, period, source string, sid int32) (FinCoverage, *errs.Error) {
	table, timeframe, keyErr := finCoverageKey(statement, period, source)
	if keyErr != nil {
		return FinCoverage{}, keyErr
	}
	spans, err := series.On(q.Queries).ListSRanges(ctx, sid, table, timeframe, 0, math.MaxInt64)
	if err != nil {
		return FinCoverage{}, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	var cov FinCoverage
	for _, span := range spans {
		if cov.ThroughMS == 0 || span.StartMs < cov.FromMS {
			cov.FromMS = span.StartMs
		}
		cov.ThroughMS = max(cov.ThroughMS, span.StopMs)
		cov.HasData = cov.HasData || span.HasData
	}
	return cov, nil
}

// SetFinCoverage records that period ends >= fromMS were fetched through throughMS.
func (q Store) SetFinCoverage(ctx context.Context, statement, period, source string, sid int32, fromMS, throughMS int64, hasData bool) *errs.Error {
	table, timeframe, keyErr := finCoverageKey(statement, period, source)
	if keyErr != nil {
		return keyErr
	}
	if throughMS <= fromMS {
		return nil
	}
	if err := series.On(q.Queries).UpdateSRanges(ctx, sid, table, timeframe, fromMS, throughMS, hasData); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}
