package orm

// pg_queries.go implements TimescaleDB-specific query operations.
// All functions here are only called when IsQuestDB == false.

import (
	"context"
	"errors"
	"fmt"
	"github.com/banbox/banbot/calendar"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// delKLinesPg deletes kline rows for a given sid in [startMs, endMs) in TimescaleDB.
func delKLinesPg(q *Queries, timeFrame string, sid int32, startMs, endMs int64) *errs.Error {
	tblName := q.barTable(sid, timeFrame)
	sql := fmt.Sprintf("DELETE FROM %s WHERE sid = $1 AND time >= $2 AND time < $3", tblName)
	_, err := q.db.Exec(context.Background(), sql, sid, startMs, endMs)
	if err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// ─────────────────────────────────────────────
// K-line query helpers (time column = `time int8`)
// ─────────────────────────────────────────────

// buildPgTimeFilter builds a WHERE clause fragment for time range filtering in TimescaleDB.
func buildPgTimeFilter(startMs, endMs int64) string {
	return fmt.Sprintf("time >= %d AND time < %d", startMs, endMs)
}

// queryOHLCVPg queries the bars of a sid from its family table on TimescaleDB (time column = int8 ms) in the
// legacy Kline shape (see BarFamily.Kline).
func (q *Queries) queryOHLCVPg(sid int32, timeframe string, startMs, endMs int64, limit int, revRead bool) ([]*banexg.Kline, error) {
	fam := q.barFamilyOf(sid)
	tblName, subTF, rate := resolveBarTable(fam, timeframe)
	projection := klineSelectProjection(fam.names, false)
	rawLimit := limit
	if limit > 0 && subTF != "" && rate > 1 {
		limit = rate * (limit + 1)
	}

	var sqlText string
	if revRead {
		sqlText = fmt.Sprintf(`SELECT time,%s FROM %s
WHERE sid=%d AND time < %d
ORDER BY time DESC`, projection, tblName, sid, endMs)
	} else {
		sqlText = fmt.Sprintf(`SELECT time,%s FROM %s
WHERE sid=%d AND %s
ORDER BY time`, projection, tblName, sid, buildPgTimeFilter(startMs, endMs))
	}
	if limit > 0 {
		sqlText += fmt.Sprintf(" LIMIT %d", limit)
	}
	rows, err := q.db.Query(context.Background(), sqlText)
	items, err := mapToKlines(fam, rows, err)
	if q.klineRuntimeOptions().Backtest && log.Level().Level() == zap.DebugLevel {
		var firstMS, lastMS int64
		if len(items) > 0 {
			firstMS = items[0].Time
			lastMS = items[len(items)-1].Time
		}
		log.Debug("timescale query ohlcv",
			zap.Int32("sid", sid),
			zap.String("timeframe", timeframe),
			zap.String("table", tblName),
			zap.String("sub_tf", subTF),
			zap.Int("agg_rate", rate),
			zap.Int64("start_ms", startMs),
			zap.Int64("end_ms", endMs),
			zap.Int("raw_limit", rawLimit),
			zap.Int("sql_limit", limit),
			zap.Bool("rev_read", revRead),
			zap.Int("rows", len(items)),
			zap.Int64("first_bar_ms", firstMS),
			zap.Int64("last_bar_ms", lastMS))
	}
	return items, err
}

// getKLineTimesPg queries K-line timestamps in TimescaleDB (time = int8 ms).
func (q *Queries) getKLineTimesPg(sid int32, timeframe string, startMs, endMs int64) ([]int64, *errs.Error) {
	tblName := q.barTable(sid, timeframe)
	sqlText := fmt.Sprintf(`SELECT time FROM %s WHERE sid=%d AND %s ORDER BY time`,
		tblName, sid, buildPgTimeFilter(startMs, endMs))
	rows, err_ := q.db.Query(context.Background(), sqlText)
	res, err_ := mapToItems(rows, err_, func() (*int64, []any) {
		var t int64
		return &t, []any{&t}
	})
	if err_ != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err_)
	}
	out := make([]int64, len(res))
	for i, v := range res {
		out[i] = *v
	}
	return out, nil
}

// getKLineTimeRangePg returns (minTime, maxTime) from a kline table in TimescaleDB.
func (q *Queries) getKLineTimeRangePg(sid int32, timeframe string) (int64, int64, *errs.Error) {
	tblName := q.barTable(sid, timeframe)
	sqlText := fmt.Sprintf("SELECT min(time), max(time) FROM %s WHERE sid=%d", tblName, sid)
	row := q.db.QueryRow(context.Background(), sqlText)
	var minT, maxT *int64
	if err := row.Scan(&minT, &maxT); err != nil {
		return 0, 0, NewDbErr(core.ErrDbReadFail, err)
	}
	if minT == nil || maxT == nil {
		return 0, 0, nil
	}
	return *minT, *maxT, nil
}

// getKLineNumPg counts rows in a kline table for TimescaleDB.
func (q *Queries) getKLineNumPg(sid int32, timeFrame string, start, end int64) int {
	sqlText := fmt.Sprintf("SELECT COUNT(0) FROM %s WHERE sid=%d AND %s",
		q.barTable(sid, timeFrame), sid, buildPgTimeFilter(start, end))
	row := q.db.QueryRow(context.Background(), sqlText)
	var n int
	_ = row.Scan(&n)
	return n
}

// ─────────────────────────────────────────────
// refreshAgg for TimescaleDB (inline SQL aggregation)
// ─────────────────────────────────────────────

// pgBarAggExpr is the SQL aggregate of one family column by its rule (BarField.Agg) over the source bars of a
// bucket ordered by time. NULL source values are skipped, so first/last are the first/last known value and a
// bucket without any value stays NULL.
func pgBarAggExpr(field *BarField, core bool) (string, error) {
	col := quoteIdent(field.Name)
	filter := ""
	if !core {
		filter = fmt.Sprintf(" FILTER (WHERE %s IS NOT NULL)", col)
	}
	switch field.agg {
	case barAggFirst:
		return fmt.Sprintf("(array_agg(%s ORDER BY time)%s)[1]", col, filter), nil
	case barAggLast:
		return fmt.Sprintf("(array_agg(%s ORDER BY time DESC)%s)[1]", col, filter), nil
	case barAggMax:
		return fmt.Sprintf("MAX(%s)", col), nil
	case barAggMin:
		return fmt.Sprintf("MIN(%s)", col), nil
	case barAggSum:
		return fmt.Sprintf("SUM(%s)", col), nil
	}
	return "", fmt.Errorf("bar column %s has no SQL aggregate for rule %q", field.Name, field.Agg)
}

// buildRefreshAggPgSQL is the in-database aggregation of one family table into a larger timeframe of the same
// family on the fixed epoch grid: every family column is aggregated by its rule. Parameters: $1 sid, $2 start,
// $3 end, $4 delist time.
func buildRefreshAggPgSQL(fam *BarFamily, fromTF, toTF string, tfMSecs, fromTfMSecs int64) (string, error) {
	groupExpr := buildAggGroupExpr(tfMSecs, 0)
	aggs := make([]string, 0, len(fam.Fields))
	cols := make([]string, 0, len(fam.Fields))
	sets := make([]string, 0, len(fam.Fields))
	for i := range fam.Fields {
		field := &fam.Fields[i]
		expr, err := pgBarAggExpr(field, i < len(ohlcvBarFields))
		if err != nil {
			return "", err
		}
		col := quoteIdent(field.Name)
		aggs = append(aggs, fmt.Sprintf("       %s AS %s", expr, col))
		cols = append(cols, col)
		sets = append(sets, fmt.Sprintf("%s = EXCLUDED.%s", col, col))
	}
	fromTbl, toTbl := quoteIdent(fam.Table(fromTF)), quoteIdent(fam.Table(toTF))
	colList := strings.Join(cols, ", ")
	return fmt.Sprintf(`WITH complete AS MATERIALIZED (
SELECT $1::integer AS sid,
       %s AS bar_time,
%s
FROM %s
WHERE sid = $1 AND time >= $2 AND time < $3
GROUP BY bar_time
HAVING COUNT(*) = %d OR ($4::bigint > %s AND $4::bigint < %s + %d)
), deleted AS (
  DELETE FROM %s target
  WHERE target.sid = $1 AND target.time >= $2 AND target.time < $3
    AND NOT EXISTS (SELECT 1 FROM complete WHERE complete.bar_time = target.time)
  RETURNING target.time
)
INSERT INTO %s (sid, time, %s)
SELECT sid, bar_time, %s
FROM complete
ON CONFLICT (sid, time) DO UPDATE SET
  %s`,
		groupExpr, strings.Join(aggs, ",\n"), fromTbl, tfMSecs/fromTfMSecs, groupExpr, groupExpr, tfMSecs,
		toTbl, toTbl, colList, colList, strings.Join(sets, ", ")), nil
}

// refreshAggPg uses an in-DB INSERT … SELECT … GROUP BY for efficient aggregation in TimescaleDB.
func (q *Queries) refreshAggPg(fam *BarFamily, item *KlineAgg, sid int32, aggStart, endMS int64, aggFrom string, delistMS int64) (int64, int64, *errs.Error) {
	if aggFrom == "" {
		aggFrom = item.AggFrom
	}
	if aggFrom == "" {
		return 0, 0, nil
	}
	tfMSecs := item.MSecs
	fromTfMSecs := int64(utils2.TFToSecs(aggFrom) * 1000)
	if fromTfMSecs <= 0 || tfMSecs%fromTfMSecs != 0 {
		return 0, 0, errs.NewMsg(core.ErrBadConfig, "invalid aggregate source %s for %s", aggFrom, item.TimeFrame)
	}
	// SQL bucketing is the fixed-length epoch grid: only round-the-clock instruments come here (refreshAgg sends
	// session calendars to refreshAggSessionPg).
	alignedStart := calendar.FullDay.Align(tfMSecs, aggStart)
	alignedEnd := calendar.FullDay.Align(tfMSecs, endMS)
	if alignedStart >= alignedEnd {
		return 0, 0, nil
	}
	insertSQL, buildErr := buildRefreshAggPgSQL(fam, aggFrom, item.TimeFrame, tfMSecs, fromTfMSecs)
	if buildErr != nil {
		return 0, 0, errs.New(core.ErrBadConfig, buildErr)
	}
	_, err := q.db.Exec(context.Background(), insertSQL, sid, alignedStart, alignedEnd, delistMS)
	if err != nil {
		return 0, 0, NewDbErr(core.ErrDbExecFail, err)
	}
	return alignedStart, alignedEnd, nil
}

func (q *Queries) getDelistMSPg(sid int32) (int64, *errs.Error) {
	var delistMS int64
	err := q.db.QueryRow(context.Background(),
		"SELECT COALESCE((SELECT delist_ms FROM instrument WHERE sid = $1), 0)", sid,
	).Scan(&delistMS)
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	return delistMS, nil
}

// allowPartialTerminalAggregate returns true only for a market that ended in
// the middle of this aggregate candle. Its lower-timeframe bars are real
// market data, while an active market's unfinished candle must remain absent.
func allowPartialTerminalAggregate(delistMS, barStartMS, timeframeMS int64) bool {
	return delistMS > barStartMS && delistMS < barStartMS+timeframeMS
}

// ─────────────────────────────────────────────
// instrument operations for TimescaleDB
// ─────────────────────────────────────────────

// pgAddInstrumentSQL inserts a new instrument, or returns the stored row when (scope, symbol) already exists,
// and records the first version of a newly inserted one, in one statement. The sid comes from instrument_sid_seq.
var pgAddInstrumentSQL = func() string {
	cols := instrumentColumns[len("sid, "):]
	params := strings.TrimSuffix(instrumentParams, ", $36")
	return `WITH ins AS (
  INSERT INTO instrument AS e (` + cols + `)
  VALUES (` + params + `)
  ON CONFLICT (scope, symbol) DO UPDATE SET scope = e.scope
  RETURNING ` + instrumentColumns + `, (xmax = 0) AS inserted
), ver AS (
  INSERT INTO instrument_ver (` + instrumentColumns + `)
  SELECT ` + instrumentColumns + ` FROM ins WHERE inserted
  ON CONFLICT DO NOTHING
)
SELECT ` + instrumentColumns + ` FROM ins`
}()

func (q *Queries) addSymbolsPg(ctx context.Context, state *Catalog, arg []*Instrument) (result int64, retErr error) {
	if len(arg) == 0 {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if state == nil {
		return 0, fmt.Errorf("instrument catalog is required")
	}
	if !isProductionDBHandle(q.db) {
		return q.addSymbolsPgCompatibility(ctx, state, arg)
	}
	for i, s := range arg {
		item := s.Clone()
		item.normalize()
		args, err := instrumentArgs(item, time.Now().UnixMicro())
		if err != nil {
			return int64(i), err
		}
		stored, err := scanInstrument(q.db.QueryRow(ctx, pgAddInstrumentSQL, args[1:]...))
		if err != nil {
			return int64(i), err
		}
		key := stored.Key()
		if err := state.sidAllocator().reserveSIDBatch([]sidReservation{{key: key, id: stored.ID}}); err != nil {
			return int64(i), fmt.Errorf("reserve persisted instrument %s sid %d: %w", key, stored.ID, err)
		}
		if err := state.cacheExSymbolChecked(stored); err != nil {
			return int64(i), fmt.Errorf("cache persisted instrument %s sid %d: %w", key, stored.ID, err)
		}
	}
	return int64(len(arg)), nil
}

// addSymbolsPgCompatibility keeps in-memory DB doubles useful. Real database handles always use the
// sequence-backed path above; this fallback is never a source of production persistence guarantees.
func (q *Queries) addSymbolsPgCompatibility(ctx context.Context, state *Catalog, arg []*Instrument) (result int64, retErr error) {
	allocator := state.sidAllocator()
	release, err := acquireLocalSIDReservationLease(ctx, allocator)
	if err != nil {
		return 0, err
	}
	defer func() {
		if releaseErr := release(); releaseErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("release instrument SID lease: %w", releaseErr))
		}
	}()
	dbMax, err := queryMaxSidFromPg(ctx, q.db)
	if err != nil {
		return 0, err
	}
	prepareSymbolSIDAllocation(allocator, state, dbMax)
	for i, s := range arg {
		item := s.Clone()
		item.normalize()
		item.ID = nextSymbolSID(allocator, state)
		args, err := instrumentArgs(item, time.Now().UnixMicro())
		if err != nil {
			return int64(i), err
		}
		stored, err := scanInstrument(q.db.QueryRow(ctx, `INSERT INTO instrument (`+instrumentColumns+`)
	VALUES (`+instrumentParams+`)
	ON CONFLICT (scope, symbol) DO UPDATE SET scope = instrument.scope
	RETURNING `+instrumentColumns, args...))
		if err != nil {
			return int64(i), err
		}
		key := stored.Key()
		if err := allocator.reserveSIDBatch([]sidReservation{{key: key, id: stored.ID}}); err != nil {
			return int64(i), fmt.Errorf("reserve persisted instrument %s sid %d: %w", key, stored.ID, err)
		}
		if err := state.cacheExSymbolChecked(stored); err != nil {
			return int64(i), fmt.Errorf("cache persisted instrument %s sid %d: %w", key, stored.ID, err)
		}
	}
	return int64(len(arg)), nil
}

func isProductionDBHandle(db DBTX) bool {
	switch db.(type) {
	case *SubQueries, *pgxpool.Pool, *pgxpool.Conn, *pgx.Conn, pgx.Tx:
		return true
	default:
		return false
	}
}

func queryMaxSidFromPg(ctx context.Context, db DBTX) (int32, error) {
	var maxVal *int32
	row := db.QueryRow(ctx, `SELECT max(sid) FROM instrument`)
	if err := row.Scan(&maxVal); err != nil {
		return 0, err
	}
	if maxVal == nil {
		return 0, nil
	}
	return *maxVal, nil
}

// ─────────────────────────────────────────────
// ins_kline operations for TimescaleDB
// ─────────────────────────────────────────────

func (q *Queries) tryAddInsKlinePg(ctx context.Context, arg AddInsKlineParams) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tag, err := q.db.Exec(ctx, `INSERT INTO ins_kline (sid, timeframe, start_ms, stop_ms)
VALUES ($1, $2, $3, $4)
ON CONFLICT (sid, timeframe) DO NOTHING`,
		arg.Sid, arg.Timeframe, arg.StartMs, arg.StopMs)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (q *Queries) getAllInsKlinesPg(ctx context.Context) ([]*InsKline, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rows, err := q.db.Query(ctx, `SELECT sid, timeframe, start_ms, stop_ms FROM ins_kline`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*InsKline
	for rows.Next() {
		var i InsKline
		if err := rows.Scan(&i.Sid, &i.Timeframe, &i.StartMs, &i.StopMs); err != nil {
			return nil, err
		}
		out = append(out, &i)
	}
	return out, rows.Err()
}

func (q *Queries) getInsKlinePg(ctx context.Context, sid int32, timeframe string) (*InsKline, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	row := q.db.QueryRow(ctx, `SELECT sid, timeframe, start_ms, stop_ms FROM ins_kline WHERE sid = $1 AND timeframe = $2`, sid, timeframe)
	var i InsKline
	if err := row.Scan(&i.Sid, &i.Timeframe, &i.StartMs, &i.StopMs); err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &i, nil
}

func (q *Queries) delInsKlinePg(ctx context.Context, sid int32, timeframe string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	_, err := q.db.Exec(ctx, `DELETE FROM ins_kline WHERE sid = $1 AND timeframe = $2`, sid, timeframe)
	return err
}

// ─────────────────────────────────────────────
// kline_un (unfinished bar) operations for TimescaleDB
// ─────────────────────────────────────────────

func (q *Queries) queryUnfinishPg(sid int32, timeFrame string, barStartMS int64) (*banexg.Kline, int64, *int64, error) {
	ctx := context.Background()
	row := q.db.QueryRow(ctx, `SELECT start_ms, open, high, low, close, volume, quote, buy_volume, trade_num, stop_ms, expire_ms
FROM kline_un
WHERE sid = $1 AND timeframe = $2 AND start_ms >= $3`,
		sid, timeFrame, barStartMS,
	)
	var (
		startMs                    int64
		open, high, low            float64
		closeP, vol, quote, buyVol float64
		tradeNum                   int64
		stopMs                     int64
		expireMsVal                int64
	)
	if err := row.Scan(&startMs, &open, &high, &low, &closeP, &vol, &quote, &buyVol, &tradeNum, &stopMs, &expireMsVal); err != nil {
		return nil, 0, nil, err
	}
	bar := &banexg.Kline{
		Time: startMs, Open: open, High: high, Low: low, Close: closeP,
		Volume: vol, Quote: quote, BuyVolume: buyVol, TradeNum: tradeNum,
	}
	return bar, stopMs, &expireMsVal, nil
}

func (q *Queries) setUnfinishPg(sid int32, tf string, endMS int64, bar *banexg.Kline, options KlineRuntimeOptions) *errs.Error {
	// The cache entry expires at the next wall-clock minute: unrelated to any market's sessions.
	expireMS := calendar.FullDay.Align(60000, options.nowMS()) + 60000
	ctx := context.Background()
	_, err := q.db.Exec(ctx, `INSERT INTO kline_un (sid, timeframe, start_ms, stop_ms, expire_ms,
open, high, low, close, volume, quote, buy_volume, trade_num)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT (sid, timeframe) DO UPDATE SET
  start_ms = EXCLUDED.start_ms, stop_ms = EXCLUDED.stop_ms, expire_ms = EXCLUDED.expire_ms,
  open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
  volume = EXCLUDED.volume, quote = EXCLUDED.quote, buy_volume = EXCLUDED.buy_volume, trade_num = EXCLUDED.trade_num`,
		sid, tf, bar.Time, endMS, expireMS,
		bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, bar.Quote, bar.BuyVolume, bar.TradeNum,
	)
	if err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (q *Queries) delKLineUnPg(ctx context.Context, sid int32, timeFrame string) *errs.Error {
	if ctx == nil {
		ctx = context.Background()
	}
	_, err := q.db.Exec(ctx, `DELETE FROM kline_un WHERE sid = $1 AND timeframe = $2`, sid, timeFrame)
	if err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (q *Queries) purgeKlineUnPg() *errs.Error {
	ctx := context.Background()
	_, err := q.db.Exec(ctx, `TRUNCATE TABLE kline_un`)
	if err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// ─────────────────────────────────────────────
// DelKLines for TimescaleDB (standard DELETE, no table rewrite needed)
// ─────────────────────────────────────────────

// delKLinesPgBySid deletes rows for the given sid set from one bar table.
// delSids contains the sids whose data must be removed; other sids are kept.
func (q *Queries) delKLinesPgBySid(tblName string, delSids map[int32]bool) *errs.Error {
	ctx := context.Background()

	if len(delSids) == 0 {
		return nil
	}

	delList := make([]string, 0, len(delSids))
	for sid := range delSids {
		delList = append(delList, itoa(int64(sid)))
	}
	sidIn := strings.Join(delList, ",")
	_, err_ := q.db.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE sid IN (%s)", tblName, sidIn))
	if err_ != nil {
		return NewDbErr(core.ErrDbExecFail, err_)
	}
	return nil
}

// ─────────────────────────────────────────────
// CalcKLineRanges for TimescaleDB (time column = int8 ms)
// ─────────────────────────────────────────────

// buildAggGroupExpr returns a SQL expression that computes the bar open time
// from the `time` column (int8 ms), accounting for exchange-specific UTC offset.
// For UTC-aligned exchanges (offMS=0): (time / tfMSecs) * tfMSecs
// For offset exchanges: ((time - offMS) / tfMSecs) * tfMSecs + offMS
func buildAggGroupExpr(tfMSecs, offMS int64) string {
	if offMS == 0 {
		return fmt.Sprintf("(time / %d) * %d", tfMSecs, tfMSecs)
	}
	return fmt.Sprintf("((time - %d) / %d) * %d + %d", offMS, tfMSecs, tfMSecs, offMS)
}
