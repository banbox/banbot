package orm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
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
	adjFactorTableQ  = "adj_factors_q"
	adjFactorTablePg = "adj_factors"

	// adjSameTolerance is the relative difference below which two factors are the same value.
	adjSameTolerance = 1e-9
)

// AdjConflictTolerance is the relative difference above which a stored point disagrees with a value offered
// later for the same time.
var AdjConflictTolerance = 1e-6

// FactorLineTTL is how long a catalog serves cached factor lines before it asks the database whether another
// process (the downloader) wrote factors. It is measured on the clock of the query's runtime options and does
// not apply to backtests, whose clock is simulated.
var FactorLineTTL = time.Minute

type AddAdjFactorsParams struct {
	Sid     int32   `json:"sid"`
	SubID   int32   `json:"sub_id"`
	StartMs int64   `json:"start_ms"`
	Factor  float64 `json:"factor"`
	Share   float64 `json:"share"` // <= 0 means 1
}

func normShare(v float64) float64 {
	if !(v > 0) || math.IsInf(v, 0) {
		return 1
	}
	return v
}

func sameFactorValue(a, b, tolerance float64) bool {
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
func (q *Queries) AddAdjFactors(ctx context.Context, arg []AddAdjFactorsParams) (int64, error) {
	if len(arg) == 0 {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rows := make([]AdjFactor, 0, len(arg))
	for _, f := range arg {
		if f.Sid <= 0 || !(f.Factor > 0) || math.IsInf(f.Factor, 0) {
			return 0, fmt.Errorf("invalid adjustment factor: sid=%d sub_id=%d start_ms=%d factor=%v", f.Sid, f.SubID, f.StartMs, f.Factor)
		}
		rows = append(rows, AdjFactor{Sid: f.Sid, SubID: f.SubID, StartMs: f.StartMs, Factor: f.Factor, Share: normShare(f.Share)})
	}
	sids := adjFactorSids(rows)
	if !q.isQuestDB() {
		err := q.inPgTx(ctx, func(tx *Queries) error {
			for _, f := range rows {
				if _, err := tx.db.Exec(ctx, `INSERT INTO `+adjFactorTablePg+` (sid, sub_id, start_ms, factor, share)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (sid, sub_id, start_ms) DO UPDATE SET factor = EXCLUDED.factor, share = EXCLUDED.share`,
					f.Sid, f.SubID, f.StartMs, f.Factor, f.Share); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
		q.noteFactorWrite(sids...)
		return int64(len(rows)), nil
	}
	unlock := q.LockCompactTableRead(adjFactorTableQ)
	defer unlock()
	if err := q.insertAdjFactorsQuest(ctx, rows, false, time.Time{}); err != nil {
		return 0, err
	}
	q.MarkTableForCompact(adjFactorTableQ, len(rows))
	return int64(len(rows)), nil
}

func adjFactorSids(rows []AdjFactor) []int32 {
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

// insertAdjFactorsQuest writes one version per row with reserved timestamps and waits until the newest version
// of every instrument is readable. The catalog's cached lines of these instruments are dropped in every case:
// after a timeout the rows are written, and the next read must not keep serving the line from before.
func (q *Queries) insertAdjFactorsQuest(ctx context.Context, rows []AdjFactor, deleted bool, floor time.Time) error {
	if len(rows) == 0 {
		return nil
	}
	first, err := q.reserveMetadataVersions(ctx, adjFactorTableQ, len(rows), floor)
	if err != nil {
		return err
	}
	const cols = 6
	args := make([]any, 0, len(rows)*cols)
	lastOf := make(map[int32]time.Time, 1)
	for i, f := range rows {
		ts := first.Add(time.Duration(i) * time.Microsecond)
		lastOf[f.Sid] = ts
		args = append(args, ts, f.Sid, f.SubID, f.StartMs, f.Factor, normShare(f.Share))
	}
	sqlText := "INSERT INTO " + adjFactorTableQ + " (ts,sid,sub_id,start_ms,factor,share,is_deleted) VALUES " +
		buildBatchValues(len(rows), cols, ","+boolLit(deleted))
	if _, err := q.db.Exec(ctx, sqlText, args...); err != nil {
		return err
	}
	sids := adjFactorSids(rows)
	defer q.noteFactorWrite(sids...)
	for _, sid := range sids {
		if err := waitForQuestSidVersionVisible(ctx, q, adjFactorTableQ, sid, lastOf[sid]); err != nil {
			q.resetFactorCache()
			return err
		}
	}
	return nil
}

// GetAdjFactors returns the stored factor points of sid ascending by start_ms.
func (q *Queries) GetAdjFactors(ctx context.Context, sid int32) ([]*AdjFactor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if q.isQuestDB() {
		unlock := q.LockCompactTableRead(adjFactorTableQ)
		defer unlock()
	}
	return q.queryAdjFactors(ctx, sid, false, 0, 0)
}

// queryAdjFactors reads the live points of sid, or with related the points of every line that sid takes part
// in (as owner or as contract), with startMS <= start_ms < endMS when the bounds are positive.
func (q *Queries) queryAdjFactors(ctx context.Context, sid int32, related bool, startMS, endMS int64) ([]*AdjFactor, error) {
	cond := "sid = $1"
	if related {
		cond = "(sid = $1 OR sub_id = $1)"
	}
	bounds := ""
	if startMS > 0 {
		bounds += " AND start_ms >= " + strconv.FormatInt(startMS, 10)
	}
	if endMS > 0 {
		bounds += " AND start_ms < " + strconv.FormatInt(endMS, 10)
	}
	var sqlText string
	if q.isQuestDB() {
		sqlText = `SELECT sid, sub_id, start_ms, factor, share
FROM (SELECT * FROM ` + adjFactorTableQ + `
  LATEST BY sid, sub_id, start_ms WHERE ` + cond + `)
WHERE ` + cond + ` AND coalesce(is_deleted, false) = false` + bounds + `
ORDER BY start_ms`
	} else {
		sqlText = `SELECT sid, sub_id, start_ms, factor, share
FROM ` + adjFactorTablePg + ` WHERE ` + cond + bounds + ` ORDER BY start_ms`
	}
	rows, err := q.db.Query(ctx, sqlText, sid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*AdjFactor
	for rows.Next() {
		var item AdjFactor
		var share *float64
		if err := rows.Scan(&item.Sid, &item.SubID, &item.StartMs, &item.Factor, &share); err != nil {
			return nil, err
		}
		item.Share = 1
		if share != nil {
			item.Share = normShare(*share)
		}
		out = append(out, &item)
	}
	return out, rows.Err()
}

// DelAdjFactors removes every factor point of the lines sid takes part in, as owner or as contract.
func (q *Queries) DelAdjFactors(ctx context.Context, sid int32) error {
	if err := q.delFactors(ctx, sid, 0, 0); err != nil {
		return err
	}
	return nil
}

// DelFactors removes the factor points with startMS <= start_ms < endMS (0 = unbounded) of the lines sid takes
// part in, as owner or as contract.
func (q *Queries) DelFactors(sid int32, startMS, endMS int64) *errs.Error {
	return q.delFactors(context.Background(), sid, startMS, endMS)
}

func (q *Queries) delFactors(ctx context.Context, sid int32, startMS, endMS int64) *errs.Error {
	if ctx == nil {
		ctx = context.Background()
	}
	// A removal can change lines of other instruments (sid as contract), so the whole cache is dropped.
	defer q.resetFactorCache()
	if !q.isQuestDB() {
		sqlText := `DELETE FROM ` + adjFactorTablePg + ` WHERE (sid = $1 OR sub_id = $1)`
		args := []any{sid}
		if startMS > 0 {
			args = append(args, startMS)
			sqlText += fmt.Sprintf(" AND start_ms >= $%d", len(args))
		}
		if endMS > 0 {
			args = append(args, endMS)
			sqlText += fmt.Sprintf(" AND start_ms < $%d", len(args))
		}
		if _, err := q.db.Exec(ctx, sqlText, args...); err != nil {
			return NewDbErr(core.ErrDbExecFail, err)
		}
		return nil
	}
	unlock := q.LockCompactTableRead(adjFactorTableQ)
	defer unlock()
	items, err := q.queryAdjFactors(ctx, sid, true, startMS, endMS)
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if len(items) == 0 {
		return nil
	}
	rows := make([]AdjFactor, 0, len(items))
	for _, item := range items {
		rows = append(rows, *item)
	}
	if err := q.insertAdjFactorsQuest(ctx, rows, true, time.Now().UTC()); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	q.MarkTableForCompact(adjFactorTableQ, len(rows))
	return nil
}

// AdjConflict is a point of the stored line that disagrees with a value offered for the same time later. The
// stored point is kept: adjusted history that was already published is not rewritten.
type AdjConflict struct {
	StartMS int64
	Stored  AdjPoint // what the stored line says at StartMS
	Got     AdjPoint // what was offered for StartMS
}

func (c AdjConflict) String() string {
	return fmt.Sprintf("start_ms=%d stored(factor=%v share=%v) got(factor=%v share=%v)", c.StartMS,
		c.Stored.factor(), c.Stored.share(), c.Got.factor(), c.Got.share())
}

// AdjAppendResult is the outcome of AppendAdjFactors.
type AdjAppendResult struct {
	Added     []AdjPoint    // points written, ascending
	Conflicts []AdjConflict // offered points at or before the newest stored point that disagree with the line
}

// AppendAdjFactors extends the line of an ordinary instrument (sub_id 0). Only points later than the newest
// stored point are written, and of those only the ones that change the factor or the share. A point at or before
// the newest stored point is never written: when it disagrees with the stored line it is returned as a conflict.
//
// QuestDB: the stored line is read after earlier WAL transactions of the table are applied, and the call returns
// after the written versions are readable. A visibility timeout is a retryable core.ErrDbReadFail: the points
// stay written, and a retry finds them and writes nothing.
func (q *Queries) AppendAdjFactors(ctx context.Context, sid int32, points []AdjPoint) (*AdjAppendResult, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if sid <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "append adjustment factors: sid is required")
	}
	offered := append([]AdjPoint(nil), points...)
	sort.SliceStable(offered, func(i, j int) bool { return offered[i].StartMS < offered[j].StartMS })
	for i, p := range offered {
		if p.SubID != 0 {
			return nil, errs.NewMsg(core.ErrBadConfig, "append adjustment factors: sid %d: point %d names contract %d, roll tables are written with AddAdjFactors", sid, p.StartMS, p.SubID)
		}
		if !(p.Factor > 0) || math.IsInf(p.Factor, 0) || p.StartMS <= 0 || (i > 0 && offered[i-1].StartMS == p.StartMS) {
			return nil, errs.NewMsg(core.ErrBadConfig, "append adjustment factors: sid %d: invalid or repeated point start_ms=%d factor=%v", sid, p.StartMS, p.Factor)
		}
	}
	questDB := q.isQuestDB()
	table := adjFactorTablePg
	if questDB {
		table = adjFactorTableQ
	}
	defer lockAdjustWriter(q.processLockRoot(), table, sid)()
	// The line is re-read by the next reader also when nothing is written: a retry after a visibility timeout
	// writes nothing, and only now knows that the rows of the first attempt are readable.
	defer q.noteFactorWrite(sid)
	res := &AdjAppendResult{}
	plan := func(reader *Queries) ([]AdjFactor, error) {
		stored, err := reader.queryAdjFactors(ctx, sid, false, 0, 0)
		if err != nil {
			return nil, err
		}
		line := factorLineOfRows(sid, stored, nil)
		prev := AdjPoint{Factor: 1, Share: 1}
		lastMS := int64(math.MinInt64)
		if n := len(line.Points); n > 0 {
			prev, lastMS = line.Points[n-1], line.Points[n-1].StartMS
			if line.Continuous() {
				return nil, fmt.Errorf("sid %d has a roll table, its factors are not append-only", sid)
			}
		}
		res.Added, res.Conflicts = nil, nil
		var writes []AdjFactor
		for _, p := range offered {
			p.Share, p.Ins = p.share(), nil
			if p.StartMS <= lastMS {
				cur := line.At(p.StartMS)
				if !sameFactorValue(cur.factor(), p.Factor, AdjConflictTolerance) || !sameFactorValue(cur.share(), p.Share, AdjConflictTolerance) {
					res.Conflicts = append(res.Conflicts, AdjConflict{StartMS: p.StartMS, Stored: cur, Got: p})
				}
				continue
			}
			if sameFactorValue(prev.factor(), p.Factor, adjSameTolerance) && sameFactorValue(prev.share(), p.Share, adjSameTolerance) {
				continue
			}
			res.Added = append(res.Added, p)
			writes = append(writes, AdjFactor{Sid: sid, StartMs: p.StartMS, Factor: p.Factor, Share: p.Share})
			prev = p
		}
		return writes, nil
	}
	if !questDB {
		err := q.inPgTx(ctx, func(tx *Queries) error {
			// Serializes the appenders of this instrument across processes for the length of the transaction.
			if _, err := tx.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('`+adjFactorTablePg+`'), $1)`, sid); err != nil {
				return err
			}
			writes, err := plan(tx)
			if err != nil {
				return err
			}
			for _, f := range writes {
				if _, err := tx.db.Exec(ctx, `INSERT INTO `+adjFactorTablePg+` (sid, sub_id, start_ms, factor, share)
VALUES ($1, 0, $2, $3, $4)`, f.Sid, f.StartMs, f.Factor, f.Share); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, NewDbErr(core.ErrDbExecFail, err)
		}
		return res, nil
	}
	unlock := q.LockCompactTableRead(table)
	defer unlock()
	if err := waitForQuestWalApplied(ctx, q, table, fmt.Sprintf("sid=%d", sid)); err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	writes, err := plan(q)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	if err := q.insertAdjFactorsQuest(ctx, writes, false, time.Time{}); err != nil {
		var timeout *errs.Error
		if errors.As(err, &timeout) {
			// The points are written and stay written: res tells which, the error tells they are not readable yet.
			return res, timeout
		}
		return nil, NewDbErr(core.ErrDbExecFail, err)
	}
	return res, nil
}

// factorLineOfRows builds the line of stored rows, resolving the contracts of a continuous series through the
// catalog when there is one.
func factorLineOfRows(sid int32, rows []*AdjFactor, catalog *Catalog) *FactorLine {
	points := make([]AdjPoint, 0, len(rows))
	for _, row := range rows {
		p := AdjPoint{StartMS: row.StartMs, Factor: row.Factor, Share: normShare(row.Share), SubID: row.SubID}
		if p.SubID != 0 && catalog != nil {
			p.Ins = catalog.BySID(p.SubID)
		}
		points = append(points, p)
	}
	return NewFactorLine(sid, points)
}

// Continuous reports whether the line is the roll table of a continuous series: a point names a contract.
func (l *FactorLine) Continuous() bool {
	return l != nil && l.roll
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

/* ***************************  FactorLine cache  *************************** */

// factorCache is a catalog's view of the stored factor lines: which instruments have points at all, and the
// lines read so far. An instrument without points costs one map lookup.
type factorCache struct {
	mu        sync.Mutex
	loaded    bool
	sids      map[int32]struct{}    // instruments with stored points, as of stamp
	lines     map[int32]*FactorLine // nil value: no live points
	stamp     string
	checkedMS int64
	gen       uint64
}

// lookup returns the cached answer for sid. due tells that the table must be probed before the cache is used.
func (c *factorCache) lookup(sid int32, options KlineRuntimeOptions) (line *FactorLine, hit, due bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.loaded {
		return nil, false, true
	}
	if !options.Backtest {
		if age := options.nowMS() - c.checkedMS; age >= FactorLineTTL.Milliseconds() || age < 0 {
			return nil, false, true
		}
	}
	if _, ok := c.sids[sid]; !ok {
		return nil, true, false
	}
	line, hit = c.lines[sid]
	return line, hit, false
}

func (c *factorCache) reset() {
	c.mu.Lock()
	c.loaded, c.sids, c.lines, c.stamp = false, nil, nil, ""
	c.gen++
	c.mu.Unlock()
}

// noteWrite records that points of sids were written through this catalog.
func (c *factorCache) noteWrite(sids ...int32) {
	c.mu.Lock()
	c.gen++
	for _, sid := range sids {
		delete(c.lines, sid)
		if c.loaded {
			c.sids[sid] = struct{}{}
		}
	}
	c.mu.Unlock()
}

func (q *Queries) noteFactorWrite(sids ...int32) {
	if q != nil && q.symbols != nil {
		q.symbols.factors.noteWrite(sids...)
	}
}

func (q *Queries) resetFactorCache() {
	if q != nil && q.symbols != nil {
		q.symbols.factors.reset()
	}
}

// factorStamp is a cheap fingerprint of the factor table: it changes whenever any process writes or removes a
// point.
func (q *Queries) factorStamp(ctx context.Context) (string, error) {
	var count, mark *int64
	sqlText := `SELECT count(*)::bigint, sum(hashtext(sid::text || ':' || sub_id::text || ':' || start_ms::text || ':' || factor::text || ':' || share::text)::bigint)::bigint FROM ` + adjFactorTablePg
	if q.isQuestDB() {
		sqlText = `SELECT count(), cast(max(ts) as long) FROM ` + adjFactorTableQ
	}
	if err := q.db.QueryRow(ctx, sqlText).Scan(&count, &mark); err != nil {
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

func (q *Queries) factorSids(ctx context.Context) (map[int32]struct{}, error) {
	table := adjFactorTablePg
	if q.isQuestDB() {
		table = adjFactorTableQ
	}
	rows, err := q.db.Query(ctx, `SELECT DISTINCT sid FROM `+table)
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
func (q *Queries) connected(ctx context.Context) (*Queries, func(), *errs.Error) {
	if q != nil && q.db != nil {
		return q, func() {}, nil
	}
	var sess *Queries
	var conn *pgxpool.Conn
	var err *errs.Error
	if q != nil && q.storage != nil && !q.storage.legacy {
		sess, conn, err = q.storage.Conn(ctx)
	} else if q != nil && q.symbols != nil {
		sess, conn, err = q.symbols.Conn(ctx)
	} else {
		sess, conn, err = Conn(ctx)
	}
	if err != nil {
		return nil, nil, err
	}
	if q != nil {
		if q.symbols != nil {
			sess = sess.WithSeriesCatalog(q.symbols)
		}
		if q.options != nil {
			sess = sess.WithKlineRuntimeOptions(*q.options)
		}
		if q.exchange != nil {
			sess = sess.WithExchange(q.exchange)
		}
	}
	return sess, conn.Release, nil
}

// GetFactorLine returns the adjustment line of sid: points ascending, the contracts of a continuous series
// resolved through the query's catalog (AdjPoint.Ins, nil when the catalog does not hold the contract). It is
// nil when the instrument has no points. The returned line is shared and must not be modified.
//
// Lines are cached per catalog, i.e. per runtime. A write through a query of the same catalog drops the lines it
// touches. Writes of other processes are found by probing a fingerprint of the factor table once per
// FactorLineTTL of the runtime clock (KlineRuntimeOptions.NowMS): when it changed, every cached line is dropped.
// Backtests never probe again after the first read. A query without a catalog reads the database every time.
func (q *Queries) GetFactorLine(ctx context.Context, sid int32) (*FactorLine, *errs.Error) {
	options, err := q.requireKlineRuntimeOptions()
	if err != nil {
		return nil, err
	}
	if q != nil && q.symbols == nil && q.storage != nil && !q.storage.legacy {
		return nil, errs.NewMsg(core.ErrBadConfig, "explicit storage requires an explicit symbol state")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var catalog *Catalog
	if q != nil {
		catalog = q.symbols
	}
	due := false
	if catalog != nil {
		line, hit, probe := catalog.factors.lookup(sid, options)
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
		rows, err_ := sess.GetAdjFactors(ctx, sid)
		if err_ != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err_)
		}
		if len(rows) == 0 {
			return nil, nil
		}
		return factorLineOfRows(sid, rows, nil), nil
	}
	cache := &catalog.factors
	if due {
		if err_ := sess.refreshFactorCache(ctx, cache, options.nowMS()); err_ != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err_)
		}
	}
	cache.mu.Lock()
	if _, ok := cache.sids[sid]; !ok && cache.loaded {
		cache.mu.Unlock()
		return nil, nil
	}
	if line, ok := cache.lines[sid]; ok {
		cache.mu.Unlock()
		return line, nil
	}
	gen := cache.gen
	cache.mu.Unlock()
	rows, err_ := sess.GetAdjFactors(ctx, sid)
	if err_ != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err_)
	}
	var line *FactorLine
	if len(rows) > 0 {
		line = factorLineOfRows(sid, rows, catalog)
	}
	cache.mu.Lock()
	if cache.gen == gen && cache.loaded {
		if cache.lines == nil {
			cache.lines = make(map[int32]*FactorLine)
		}
		cache.lines[sid] = line
	}
	cache.mu.Unlock()
	return line, nil
}

// refreshFactorCache probes the table fingerprint and, when it changed, replaces the set of instruments with
// points and drops the cached lines. The fingerprint is read before the set, so a write between the two reads
// shows up as a changed fingerprint at the next probe.
func (q *Queries) refreshFactorCache(ctx context.Context, cache *factorCache, nowMS int64) error {
	if q.isQuestDB() {
		unlock := q.LockCompactTableRead(adjFactorTableQ)
		defer unlock()
	}
	cache.mu.Lock()
	gen := cache.gen
	cache.mu.Unlock()
	stamp, err := q.factorStamp(ctx)
	if err != nil {
		return err
	}
	cache.mu.Lock()
	if cache.loaded && cache.stamp == stamp {
		cache.checkedMS = nowMS
		cache.mu.Unlock()
		return nil
	}
	cache.mu.Unlock()
	sids, err := q.factorSids(ctx)
	if err != nil {
		return err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.gen != gen {
		// A write went through this catalog meanwhile: the set read above may miss it. The next read probes again.
		return nil
	}
	cache.loaded, cache.sids, cache.lines, cache.stamp, cache.checkedMS = true, sids, nil, stamp, nowMS
	cache.gen++
	return nil
}
