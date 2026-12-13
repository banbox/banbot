package adjust

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// Adjustment factors are stored as points (sid, sub_id, start_ms) -> (factor, share), see AdjPoint:
//
//   - factor is the cumulative backward price factor (post-adjusted price = raw price * factor), 1 before the
//     first point. It grows by (price before / theoretical price after) at every ex-date or roll.
//   - share is the cumulative share factor, 1 before the first point and when unknown.
//   - Ordinary instruments use sub_id 0 and are append-only (AppendAdjFactors): a point is only ever added after
//     the newest stored one, so a published adjusted history is never rewritten.
//   - A continuous series stores the contract trading from start_ms in sub_id, so its line is also its roll
//     table. Roll calculators upsert it with AddAdjFactors.
//
// QuestDB: adj_factors_q holds versions read with LATEST BY (sid, sub_id, start_ms); every write returns after
// its newest version can be read back. TimescaleDB/PostgreSQL: adj_factors has one row per key.
const (
	AdjFactorTableQ  = "adj_factors_q"
	AdjFactorTablePg = "adj_factors"

	// adjSameTolerance is the relative difference below which two factors are the same value.
	AdjSameTolerance = 1e-9
)

type AddAdjFactorsParams struct {
	Sid     int32   `json:"sid"`
	SubID   int32   `json:"sub_id"`
	StartMs int64   `json:"start_ms"`
	Factor  float64 `json:"factor"`
	Share   float64 `json:"share"` // <= 0 means 1
}

func NormShare(v float64) float64 {
	if !(v > 0) || math.IsInf(v, 0) {
		return 1
	}
	return v
}

func SameFactorValue(a, b, tolerance float64) bool {
	if a == b {
		return true
	}
	return math.Abs(a-b) <= tolerance*math.Max(math.Abs(a), math.Abs(b))
}

// AddAdjFactors upserts factor points by (sid, sub_id, start_ms). It is the write of roll calculators and
// imports; ordinary instruments are extended with AppendAdjFactors. Factor must be a cumulative backward factor.
//
// QuestDB: the call returns after the newest written version of every instrument can be read back; a timeout is
// an error and the written versions stay.
func (q Store) AddAdjFactors(ctx context.Context, arg []AddAdjFactorsParams) (int64, error) {
	if len(arg) == 0 {
		return 0, nil
	}
	rows := make([]orm.AdjFactor, 0, len(arg))
	for _, f := range arg {
		if f.Sid <= 0 || !(f.Factor > 0) || math.IsInf(f.Factor, 0) {
			return 0, fmt.Errorf("invalid adjustment factor: sid=%d sub_id=%d start_ms=%d factor=%v", f.Sid, f.SubID, f.StartMs, f.Factor)
		}
		rows = append(rows, orm.AdjFactor{Sid: f.Sid, SubID: f.SubID, StartMs: f.StartMs, Factor: f.Factor, Share: NormShare(f.Share)})
	}
	n, err := q.writeAdjFactors(ctx, rows, storage.AppendOpts{})
	if err != nil {
		return 0, err
	}
	adjFactorTable.MarkCompact(q.Queries, n)
	return int64(n), nil
}

// adjFactorRow is a stored version of a factor point.
type adjFactorRow struct {
	orm.AdjFactor
	deleted bool
}

// adjFactorSpec declares adj_factors / adj_factors_q. The migration scripts create them (the table predates the
// specs and gained its share column in a later step); the spec names the columns the store reads and writes.
var adjFactorSpec = &storage.TableSpec{
	Quest: AdjFactorTableQ, Pg: AdjFactorTablePg, Partition: "MONTH",
	Cols: []storage.ColSpec{
		{Name: "sid", Type: storage.ColInt32, Key: true},
		{Name: "sub_id", Type: storage.ColInt32, Key: true},
		{Name: "start_ms", Type: storage.ColInt64, Key: true},
		{Name: "factor", Type: storage.ColFloat64},
		{Name: "share", Type: storage.ColFloat64},
	},
}

type adjFactorKey struct {
	sid, subID int32
	startMS    int64
}

// adjFactorTable is the versioned table of the factor points, scoped by instrument.
var adjFactorTable = storage.NewVersionedTable(storage.VersionedSpec[adjFactorKey, adjFactorRow]{
	Table:      adjFactorSpec,
	Scope:      "sid",
	ScopeOf:    func(r *adjFactorRow) any { return r.Sid },
	Select:     []string{"sid", "sub_id", "start_ms", "factor", "share"},
	Key:        func(r *adjFactorRow) adjFactorKey { return adjFactorKey{r.Sid, r.SubID, r.StartMs} },
	Args:       func(r *adjFactorRow) []any { return []any{r.Sid, r.SubID, r.StartMs, r.Factor, NormShare(r.Share)} },
	Deleted:    func(r *adjFactorRow) bool { return r.deleted },
	SetDeleted: func(r *adjFactorRow, v bool) { r.deleted = v },
	Compacted:  true,
	Scan: func(scan func(dest ...any) error, r *adjFactorRow) error {
		var share *float64
		if err := scan(&r.Sid, &r.SubID, &r.StartMs, &r.Factor, &share); err != nil {
			return err
		}
		r.Share = 1
		if share != nil {
			r.Share = NormShare(*share)
		}
		return nil
	},
})

// writeAdjFactors writes rows as versions (an upsert on PG) and drops the catalog's cached lines of their
// instruments in every case where rows were written: after a visibility timeout the rows are written, and the
// next read must not keep serving the line from before.
func (q Store) writeAdjFactors(ctx context.Context, rows []orm.AdjFactor, opts storage.AppendOpts) (int, *errs.Error) {
	vers := make([]adjFactorRow, len(rows))
	for i := range rows {
		vers[i] = adjFactorRow{AdjFactor: rows[i]}
	}
	n, err := adjFactorTable.SaveMany(ctx, q.Queries, vers, opts)
	q.noteAdjWrite(adjFactorSids(rows), n, err)
	return n, err
}

// noteAdjWrite drops the cached lines of sids after a write of n rows that ended with err.
func (q Store) noteAdjWrite(sids []int32, n int, err *errs.Error) {
	if n <= 0 {
		return
	}
	if err != nil {
		q.resetFactorCache()
	}
	q.noteFactorWrite(sids...)
}

func adjFactorSids(rows []orm.AdjFactor) []int32 {
	seen := make(map[int32]bool, 1)
	var sids []int32
	for _, row := range rows {
		if !seen[row.Sid] {
			seen[row.Sid] = true
			sids = append(sids, row.Sid)
		}
	}
	return sids
}

// GetAdjFactors returns the stored factor points of sid ascending by start_ms.
func (q Store) GetAdjFactors(ctx context.Context, sid int32) ([]*orm.AdjFactor, error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, AdjFactorTableQ)
	if lockErr != nil {
		return nil, lockErr
	}
	defer unlock()
	return q.queryAdjFactors(ctx, sid, false, 0, 0)
}

// queryAdjFactors reads the live points of sid, or with related the points of every line that sid takes part
// in (as owner or as contract), with startMS <= start_ms < endMS when the bounds are positive.
func (q Store) queryAdjFactors(ctx context.Context, sid int32, related bool, startMS, endMS int64) ([]*orm.AdjFactor, error) {
	f := storage.CurrentFilter{Keys: adjFactorConds(sid, related, startMS, endMS)}
	rows, err := adjFactorTable.CurrentPlain(ctx, q.Queries, f, " ORDER BY start_ms")
	if err != nil {
		return nil, err
	}
	return adjFactorPointers(rows), nil
}

// adjFactorConds select the points of sid, or with related the points of every line sid takes part in (as owner
// or as contract), with startMS <= start_ms < endMS when the bounds are positive.
func adjFactorConds(sid int32, related bool, startMS, endMS int64) []storage.CondFn {
	cond := storage.Eq("sid", sid)
	if related {
		cond = func(arg func(any) string) string {
			p := arg(sid)
			return "(sid = " + p + " OR sub_id = " + p + ")"
		}
	}
	conds := []storage.CondFn{cond}
	if startMS > 0 {
		conds = append(conds, storage.Cmp("start_ms", ">=", startMS))
	}
	if endMS > 0 {
		conds = append(conds, storage.Cmp("start_ms", "<", endMS))
	}
	return conds
}

// DelAdjFactors removes every factor point of the lines sid takes part in, as owner or as contract.
func (q Store) DelAdjFactors(ctx context.Context, sid int32) error {
	if err := q.delFactors(ctx, sid, 0, 0); err != nil {
		return err
	}
	return nil
}

// DelFactors removes the factor points with startMS <= start_ms < endMS (0 = unbounded) of the lines sid takes
// part in, as owner or as contract.
func (q Store) DelFactors(ctx context.Context, sid int32, startMS, endMS int64) *errs.Error {
	return q.delFactors(ctx, sid, startMS, endMS)
}

func (q Store) delFactors(ctx context.Context, sid int32, startMS, endMS int64) *errs.Error {
	// A removal can change lines of other instruments (sid as contract), so the whole cache is dropped.
	defer q.resetFactorCache()
	n, err := adjFactorTable.Purge(ctx, q.Queries, storage.CurrentFilter{Keys: adjFactorConds(sid, true, startMS, endMS)}, time.Now().UTC())
	if err != nil {
		return err
	}
	adjFactorTable.MarkCompact(q.Queries, n)
	return nil
}

// AdjConflict is a point of the stored line that disagrees with a value offered for the same time later. The
// stored point is kept: adjusted history that was already published is not rewritten.
type AdjConflict struct {
	StartMS int64
	Stored  orm.AdjPoint // what the stored line says at StartMS
	Got     orm.AdjPoint // what was offered for StartMS
}

func (c AdjConflict) String() string {
	return fmt.Sprintf("start_ms=%d stored(factor=%v share=%v) got(factor=%v share=%v)", c.StartMS,
		c.Stored.EffFactor(), c.Stored.EffShare(), c.Got.EffFactor(), c.Got.EffShare())
}

// AdjAppendResult is the outcome of AppendAdjFactors.
type AdjAppendResult struct {
	Added     []orm.AdjPoint // points written, ascending
	Conflicts []AdjConflict  // offered points at or before the newest stored point that disagree with the line
}

// AppendAdjFactors extends the line of an ordinary instrument (sub_id 0). Only points later than the newest
// stored point are written, and of those only the ones that change the factor or the share. A point at or before
// the newest stored point is never written: when it disagrees with the stored line it is returned as a conflict.
//
// QuestDB: the stored line is read after earlier WAL transactions of the table are applied, and the call returns
// after the written versions are readable. A visibility timeout is a retryable core.ErrDbReadFail: the points
// stay written, and a retry finds them and writes nothing.
func (q Store) AppendAdjFactors(ctx context.Context, sid int32, points []orm.AdjPoint) (*AdjAppendResult, *errs.Error) {
	if sid <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "append adjustment factors: sid is required")
	}
	offered := append([]orm.AdjPoint(nil), points...)
	sort.SliceStable(offered, func(i, j int) bool { return offered[i].StartMS < offered[j].StartMS })
	for i, p := range offered {
		if p.SubID != 0 {
			return nil, errs.NewMsg(core.ErrBadConfig, "append adjustment factors: sid %d: point %d names contract %d, roll tables are written with AddAdjFactors", sid, p.StartMS, p.SubID)
		}
		if !(p.Factor > 0) || math.IsInf(p.Factor, 0) || p.StartMS <= 0 || (i > 0 && offered[i-1].StartMS == p.StartMS) {
			return nil, errs.NewMsg(core.ErrBadConfig, "append adjustment factors: sid %d: invalid or repeated point start_ms=%d factor=%v", sid, p.StartMS, p.Factor)
		}
	}
	defer LockAdjustWriter(q.Store, q.Backend().Table(adjFactorSpec), sid)()
	// The line is re-read by the next reader also when nothing is written: a retry after a visibility timeout
	// writes nothing, and only now knows that the rows of the first attempt are readable.
	defer q.noteFactorWrite(sid)
	res := &AdjAppendResult{}
	plan := func(stored []adjFactorRow) ([]adjFactorRow, error) {
		line := FactorLineOfRows(sid, adjFactorPointers(stored), nil)
		prev := orm.AdjPoint{Factor: 1, Share: 1}
		lastMS := int64(math.MinInt64)
		if n := len(line.Points); n > 0 {
			prev, lastMS = line.Points[n-1], line.Points[n-1].StartMS
			if line.Continuous() {
				return nil, fmt.Errorf("sid %d has a roll table, its factors are not append-only", sid)
			}
		}
		res.Added, res.Conflicts = nil, nil
		var writes []adjFactorRow
		for _, p := range offered {
			p.Share, p.Ins = p.EffShare(), nil
			if p.StartMS <= lastMS {
				cur := line.At(p.StartMS)
				if !SameFactorValue(cur.EffFactor(), p.Factor, q.Store.AdjConflictTolerance()) || !SameFactorValue(cur.EffShare(), p.Share, q.Store.AdjConflictTolerance()) {
					res.Conflicts = append(res.Conflicts, AdjConflict{StartMS: p.StartMS, Stored: cur, Got: p})
				}
				continue
			}
			if SameFactorValue(prev.EffFactor(), p.Factor, AdjSameTolerance) && SameFactorValue(prev.EffShare(), p.Share, AdjSameTolerance) {
				continue
			}
			res.Added = append(res.Added, p)
			writes = append(writes, adjFactorRow{AdjFactor: orm.AdjFactor{Sid: sid, StartMs: p.StartMS, Factor: p.Factor, Share: p.Share}})
			prev = p
		}
		return writes, nil
	}
	n, err := adjFactorTable.WriteCycle(ctx, q.Queries, sid, fmt.Sprintf("sid=%d", sid), storage.AppendOpts{InsertOnly: true}, false, " ORDER BY start_ms", plan)
	if err != nil {
		// The points are written and stay written: res tells which, the error tells they are not readable yet.
		if n > 0 {
			q.resetFactorCache()
			return res, err
		}
		return nil, err
	}
	return res, nil
}

func adjFactorPointers(rows []adjFactorRow) []*orm.AdjFactor {
	out := make([]*orm.AdjFactor, len(rows))
	for i := range rows {
		out[i] = &rows[i].AdjFactor
	}
	return out
}

// factorLineOfRows builds the line of stored rows, resolving the contracts of a continuous series through the
// catalog when there is one.
func FactorLineOfRows(sid int32, rows []*orm.AdjFactor, catalog *ormCatalog.Catalog) *orm.FactorLine {
	points := make([]orm.AdjPoint, 0, len(rows))
	for _, row := range rows {
		p := orm.AdjPoint{StartMS: row.StartMs, Factor: row.Factor, Share: NormShare(row.Share), SubID: row.SubID}
		if p.SubID != 0 && catalog != nil {
			p.Ins = catalog.BySID(p.SubID)
		}
		points = append(points, p)
	}
	return orm.NewFactorLine(sid, points)
}

// CumulativeRollFactors converts the factors of the former roll tables to cumulative backward factors. The old
// factor of segment i was the ratio between adjacent segments, f_i = close of the new contract / close of the
// old contract at the roll, so that prices of segment i-1 times f_i continue into segment i. The cumulative
// factor therefore is F_i = F_(i-1) / f_i, starting from prev, the cumulative factor in effect before
// adjacent[0] (1 for the first segment of a series).
func CumulativeRollFactors(prev float64, adjacent []float64) []float64 {
	if !(prev > 0) {
		prev = 1
	}
	out := make([]float64, len(adjacent))
	for i, f := range adjacent {
		if f > 0 {
			prev /= f
		}
		out[i] = prev
	}
	return out
}

func (q Store) noteFactorWrite(sids ...int32) {
	if c := ormCatalog.On(q.Queries).CatalogState(); c != nil {
		c.Factors.NoteWrite(sids...)
	}
}

func (q Store) resetFactorCache() {
	if c := ormCatalog.On(q.Queries).CatalogState(); c != nil {
		c.Factors.Reset()
	}
}

// factorStamp is a cheap fingerprint of the factor table: it changes whenever any process writes or removes a
// point.
func (q Store) factorStamp(ctx context.Context) (string, error) {
	var count, mark *int64
	sqlText := q.Backend().FingerprintSQL(adjFactorSpec)
	if err := q.DB.QueryRow(ctx, sqlText).Scan(&count, &mark); err != nil {
		return "", err
	}
	stamp := "0:0"
	if count != nil {
		stamp = strconv.FormatInt(*count, 10) + ":"
		if mark != nil {
			stamp += strconv.FormatInt(*mark, 10)
		}
	}
	return stamp, nil
}

func (q Store) factorSids(ctx context.Context) (map[int32]struct{}, error) {
	rows, err := q.DB.Query(ctx, `SELECT DISTINCT sid FROM `+q.Backend().Table(adjFactorSpec))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int32]struct{})
	for rows.Next() {
		var sid int32
		if err := rows.Scan(&sid); err != nil {
			return nil, err
		}
		out[sid] = struct{}{}
	}
	return out, rows.Err()
}

// connected returns a query handle with a database connection: q itself, or a pooled connection of q's storage
// or catalog carrying q's catalog, runtime options and exchange. release must be called.
func (q Store) connected(ctx context.Context) (*storage.Queries, func(), *errs.Error) {
	if q.DB != nil {
		return q.Queries, func() {}, nil
	}
	sess, conn, err := q.Store.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	if c := ormCatalog.On(q.Queries).CatalogState(); c != nil {
		sess = ormCatalog.On(sess).WithSeriesCatalog(c)
	}
	if q.Options != nil {
		sess = sess.WithKlineRuntimeOptions(*q.Options)
	}
	if q.Exchange != nil {
		sess = sess.WithExchange(q.Exchange)
	}
	return sess, conn.Release, nil
}

// GetFactorLine returns the adjustment line of sid: points ascending, the contracts of a continuous series
// resolved through the query's catalog (AdjPoint.Ins, nil when the catalog does not hold the contract). It is
// nil when the instrument has no points. The returned line is shared and must not be modified.
//
// Lines are cached per catalog, i.e. per runtime. A write through a query of the same catalog drops the lines it
// touches. Writes of other processes are found by probing a fingerprint of the factor table once per
// StorageOptions.Adjust.FactorLineTTL of the runtime clock (KlineRuntimeOptions.NowMS): when it changed, every cached line is dropped.
// Backtests never probe again after the first read. A query without a catalog is rejected.
func (q Store) GetFactorLine(ctx context.Context, sid int32) (*orm.FactorLine, *errs.Error) {
	options, err := q.RequireKlineRuntimeOptions()
	if err != nil {
		return nil, err
	}
	if ormCatalog.On(q.Queries).CatalogState() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "explicit storage requires an explicit symbol state")
	}
	catalog := ormCatalog.On(q.Queries).CatalogState()
	due := false
	if catalog != nil {
		line, hit, probe := catalog.Factors.Lookup(sid, options.Backtest, options.Now(), q.Store.FactorLineTTL())
		if hit {
			return line, nil
		}
		due = probe
	}
	sess, release, err := q.connected(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	if catalog == nil {
		rows, err_ := On(sess).GetAdjFactors(ctx, sid)
		if err_ != nil {
			return nil, storage.NewDbErr(core.ErrDbReadFail, err_)
		}
		if len(rows) == 0 {
			return nil, nil
		}
		return FactorLineOfRows(sid, rows, nil), nil
	}
	cache := &catalog.Factors
	if due {
		if err_ := On(sess).refreshFactorCache(ctx, cache, options.Now()); err_ != nil {
			return nil, storage.NewDbErr(core.ErrDbReadFail, err_)
		}
	}
	cache.Mu.Lock()
	if _, ok := cache.Sids[sid]; !ok && cache.Loaded {
		cache.Mu.Unlock()
		return nil, nil
	}
	if line, ok := cache.Lines[sid]; ok {
		cache.Mu.Unlock()
		return line, nil
	}
	gen := cache.Gen
	cache.Mu.Unlock()
	rows, err_ := On(sess).GetAdjFactors(ctx, sid)
	if err_ != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	var line *orm.FactorLine
	if len(rows) > 0 {
		line = FactorLineOfRows(sid, rows, catalog)
	}
	cache.Mu.Lock()
	if cache.Gen == gen && cache.Loaded {
		if cache.Lines == nil {
			cache.Lines = make(map[int32]*orm.FactorLine)
		}
		cache.Lines[sid] = line
	}
	cache.Mu.Unlock()
	return line, nil
}

// refreshFactorCache probes the table fingerprint and, when it changed, replaces the set of instruments with
// points and drops the cached lines. The fingerprint is read before the set, so a write between the two reads
// shows up as a changed fingerprint at the next probe.
func (q Store) refreshFactorCache(ctx context.Context, cache *orm.FactorCache, nowMS int64) error {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, AdjFactorTableQ)
	if lockErr != nil {
		return lockErr
	}
	defer unlock()
	cache.Mu.Lock()
	gen := cache.Gen
	cache.Mu.Unlock()
	stamp, err := q.factorStamp(ctx)
	if err != nil {
		return err
	}
	cache.Mu.Lock()
	if cache.Loaded && cache.Stamp == stamp {
		cache.CheckedMS = nowMS
		cache.Mu.Unlock()
		return nil
	}
	cache.Mu.Unlock()
	sids, err := q.factorSids(ctx)
	if err != nil {
		return err
	}
	cache.Mu.Lock()
	defer cache.Mu.Unlock()
	if cache.Gen != gen {
		// A write went through this catalog meanwhile: the set read above may miss it. The next read probes again.
		return nil
	}
	cache.Loaded, cache.Sids, cache.Lines, cache.Stamp, cache.CheckedMS = true, sids, nil, stamp, nowMS
	cache.Gen++
	return nil
}
