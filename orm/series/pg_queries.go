package series

import (
	"context"
	"fmt"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"

	// pg_queries.go implements TimescaleDB-specific query operations.
	// All functions here are only called when IsQuestDB == false.

	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// delKLinesPg deletes kline rows for a given sid in [startMs, endMs) in TimescaleDB.
func delKLinesPg(ctx context.Context, q *storage.Queries, timeFrame string, sid int32, startMs, endMs int64) *errs.Error {
	tblName := On(q).BarTable(sid, timeFrame)
	sql := fmt.Sprintf("DELETE FROM %s WHERE sid = $1 AND time >= $2 AND time < $3", tblName)
	_, err := q.DB.Exec(ctx, sql, sid, startMs, endMs)
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// buildPgTimeFilter builds a WHERE clause fragment for time range filtering in TimescaleDB.
func buildPgTimeFilter(startMs, endMs int64) string {
	return fmt.Sprintf("time >= %d AND time < %d", startMs, endMs)
}

// queryOHLCVPg queries the bars of a sid from its family table on TimescaleDB (time column = int8 ms) in the
// legacy Kline shape (see BarFamily.Kline).
func (q Store) queryOHLCVPg(ctx context.Context, sid int32, timeframe string, startMs, endMs int64, limit int, revRead bool) ([]*banexg.Kline, error) {
	fam := q.BarFamilyOf(sid)
	tblName, subTF, rate := orm.ResolveBarTable(fam, timeframe)
	projection := klineSelectProjection(fam.Names, false)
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
	rows, err := q.DB.Query(ctx, sqlText)
	items, err := mapToKlines(fam, rows, err)
	if q.KlineRuntimeOptions().Backtest && log.Level().Level() == zap.DebugLevel {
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
func (q Store) getKLineTimesPg(ctx context.Context, sid int32, timeframe string, startMs, endMs int64) ([]int64, *errs.Error) {
	tblName := q.BarTable(sid, timeframe)
	sqlText := fmt.Sprintf(`SELECT time FROM %s WHERE sid=%d AND %s ORDER BY time`,
		tblName, sid, buildPgTimeFilter(startMs, endMs))
	rows, err_ := q.DB.Query(ctx, sqlText)
	res, err_ := mapToItems(rows, err_, func() (*int64, []any) {
		var t int64
		return &t, []any{&t}
	})
	if err_ != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	out := make([]int64, len(res))
	for i, v := range res {
		out[i] = *v
	}
	return out, nil
}

// getKLineTimeRangePg returns (minTime, maxTime) from a kline table in TimescaleDB.
func (q Store) getKLineTimeRangePg(ctx context.Context, sid int32, timeframe string) (int64, int64, *errs.Error) {
	tblName := q.BarTable(sid, timeframe)
	sqlText := fmt.Sprintf("SELECT min(time), max(time) FROM %s WHERE sid=%d", tblName, sid)
	row := q.DB.QueryRow(ctx, sqlText)
	var minT, maxT *int64
	if err := row.Scan(&minT, &maxT); err != nil {
		return 0, 0, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	if minT == nil || maxT == nil {
		return 0, 0, nil
	}
	return *minT, *maxT, nil
}

// getKLineNumPg counts rows in a kline table for TimescaleDB.
func (q Store) getKLineNumPg(ctx context.Context, sid int32, timeFrame string, start, end int64) int {
	sqlText := fmt.Sprintf("SELECT COUNT(0) FROM %s WHERE sid=%d AND %s",
		q.BarTable(sid, timeFrame), sid, buildPgTimeFilter(start, end))
	row := q.DB.QueryRow(ctx, sqlText)
	var n int
	_ = row.Scan(&n)
	return n
}

// pgBarAggExpr is the SQL aggregate of one family column by its rule (BarField.Agg) over the source bars of a
// bucket ordered by time. NULL source values are skipped, so first/last are the first/last known value and a
// bucket without any value stays NULL.
func pgBarAggExpr(field *orm.BarField, core bool) (string, error) {
	col := storage.QuoteIdent(field.Name)
	filter := ""
	if !core {
		filter = fmt.Sprintf(" FILTER (WHERE %s IS NOT NULL)", col)
	}
	switch field.AggRuleOf {
	case orm.BarAggFirst:
		return fmt.Sprintf("(array_agg(%s ORDER BY time)%s)[1]", col, filter), nil
	case orm.BarAggLast:
		return fmt.Sprintf("(array_agg(%s ORDER BY time DESC)%s)[1]", col, filter), nil
	case orm.BarAggMax:
		return fmt.Sprintf("MAX(%s)", col), nil
	case orm.BarAggMin:
		return fmt.Sprintf("MIN(%s)", col), nil
	case orm.BarAggSum:
		return fmt.Sprintf("SUM(%s)", col), nil
	}
	return "", fmt.Errorf("bar column %s has no SQL aggregate for rule %q", field.Name, field.Agg)
}

// pgTradedAggExpr restricts a price aggregate to the source bars that traded, as venues build their bars: a bar
// without a trade only repeats the previous close. A bucket without any trade aggregates all its source bars
// (same rule as the Go aggregation, orm.mergeOHLCVCore).
func pgTradedAggExpr(expr string, field *orm.BarField) string {
	traded := fmt.Sprintf(" FILTER (WHERE %s > 0)", storage.QuoteIdent(orm.KlineVolume))
	col := storage.QuoteIdent(field.Name)
	switch field.AggRuleOf {
	case orm.BarAggFirst:
		return fmt.Sprintf("COALESCE((array_agg(%s ORDER BY time)%s)[1], %s)", col, traded, expr)
	case orm.BarAggLast:
		return fmt.Sprintf("COALESCE((array_agg(%s ORDER BY time DESC)%s)[1], %s)", col, traded, expr)
	}
	return fmt.Sprintf("COALESCE(%s%s, %s)", expr, traded, expr)
}

// buildRefreshAggPgSQL is the in-database aggregation of one family table into a larger timeframe of the same
// family on the fixed epoch grid: every family column is aggregated by its rule. Parameters: $1 sid, $2 start,
// $3 end, $4 delist time.
func buildRefreshAggPgSQL(fam *orm.BarFamily, fromTF, toTF string, tfMSecs int64) (string, error) {
	groupExpr := buildAggGroupExpr(tfMSecs, 0)
	aggs := make([]string, 0, len(fam.Fields))
	cols := make([]string, 0, len(fam.Fields))
	sets := make([]string, 0, len(fam.Fields))
	for i := range fam.Fields {
		field := &fam.Fields[i]
		expr, err := pgBarAggExpr(field, i < len(orm.OhlcvBarFields))
		if err != nil {
			return "", err
		}
		if i < len(orm.OhlcvBarFields) && field.AggRuleOf != orm.BarAggSum {
			expr = pgTradedAggExpr(expr, field)
		}
		col := storage.QuoteIdent(field.Name)
		aggs = append(aggs, fmt.Sprintf("       %s AS %s", expr, col))
		cols = append(cols, col)
		sets = append(sets, fmt.Sprintf("%s = EXCLUDED.%s", col, col))
	}
	fromTbl, toTbl := storage.QuoteIdent(fam.Table(fromTF)), storage.QuoteIdent(fam.Table(toTF))
	colList := strings.Join(cols, ", ")
	return fmt.Sprintf(`WITH complete AS MATERIALIZED (
SELECT $1::integer AS sid,
       %s AS bar_time,
%s
FROM %s
WHERE sid = $1 AND time >= $2 AND time < $3
GROUP BY bar_time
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
		groupExpr, strings.Join(aggs, ",\n"), fromTbl,
		toTbl, toTbl, colList, colList, strings.Join(sets, ", ")), nil
}

// aggSourceRunsPg returns the [start, end) runs of consecutive job.item buckets inside [job.aggStart,
// job.endMS) that hold at least one job.aggFrom row, and the labels (ascending) of those holding fewer rows
// than their length takes.
func (q Store) aggSourceRunsPg(ctx context.Context, job *aggJob) (runs [][2]int64, incomplete []int64, outErr *errs.Error) {
	tfMSecs := job.item.MSecs
	start, end := calendar.FullDay.Bind(tfMSecs).Align(job.aggStart), calendar.FullDay.Bind(tfMSecs).Align(job.endMS)
	if start >= end || job.aggFrom == "" {
		return nil, nil, nil
	}
	fromTfMSecs := int64(utils2.TFToSecs(job.aggFrom) * 1000)
	// one row per run of complete buckets, and one per incomplete bucket
	sqlText := fmt.Sprintf(`SELECT min(bar_time), max(bar_time), full_bucket FROM (
SELECT bar_time, full_bucket, CASE WHEN full_bucket THEN bar_time - row_number() OVER (PARTITION BY full_bucket ORDER BY bar_time) * %d ELSE bar_time END AS run FROM (
SELECT %s AS bar_time, COUNT(*) >= %d AS full_bucket FROM %s WHERE sid = $1 AND time >= $2 AND time < $3 GROUP BY 1) buckets) numbered
GROUP BY full_bucket, run ORDER BY 1`, tfMSecs, buildAggGroupExpr(tfMSecs, 0), tfMSecs/max(fromTfMSecs, 1),
		storage.QuoteIdent(job.exs.BarFamily().Table(job.aggFrom)))
	rows, err := q.DB.Query(ctx, sqlText, job.sid, start, end)
	if err != nil {
		return nil, nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	for rows.Next() {
		var first, last int64
		var full bool
		if err = rows.Scan(&first, &last, &full); err != nil {
			return nil, nil, storage.NewDbErr(core.ErrDbReadFail, err)
		}
		if !full {
			incomplete = append(incomplete, first)
		}
		if n := len(runs); n > 0 && runs[n-1][1] == first {
			runs[n-1][1] = last + tfMSecs
		} else {
			runs = append(runs, [2]int64{first, last + tfMSecs})
		}
	}
	if err = rows.Err(); err != nil {
		return nil, nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return runs, incomplete, nil
}

// splitAggRuns cuts the unknown buckets (a subset of the ascending labels) out of the ascending runs.
func splitAggRuns(runs [][2]int64, labels []int64, unknown map[int64]bool, tfMSecs int64) [][2]int64 {
	if len(unknown) == 0 {
		return runs
	}
	out := make([][2]int64, 0, len(runs)+len(unknown))
	i := 0
	for _, run := range runs {
		start := run[0]
		for ; i < len(labels) && labels[i] < run[1]; i++ {
			if !unknown[labels[i]] {
				continue
			}
			if labels[i] > start {
				out = append(out, [2]int64{start, labels[i]})
			}
			start = labels[i] + tfMSecs
		}
		if start < run[1] {
			out = append(out, [2]int64{start, run[1]})
		}
	}
	return out
}

// refreshAggPg uses an in-DB INSERT … SELECT … GROUP BY for efficient aggregation in TimescaleDB. It builds a bar
// for every bucket of [aggStart, endMS) holding source rows, also one with minutes missing: the caller leaves out
// the buckets whose missing part was never fetched (unknownAggBuckets).
func (q Store) refreshAggPg(ctx context.Context, fam *orm.BarFamily, item *orm.KlineAgg, sid int32, aggStart, endMS int64, aggFrom string) (int64, int64, *errs.Error) {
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
	alignedStart := calendar.FullDay.Bind(tfMSecs).Align(aggStart)
	alignedEnd := calendar.FullDay.Bind(tfMSecs).Align(endMS)
	if alignedStart >= alignedEnd {
		return 0, 0, nil
	}
	insertSQL, buildErr := buildRefreshAggPgSQL(fam, aggFrom, item.TimeFrame, tfMSecs)
	if buildErr != nil {
		return 0, 0, errs.New(core.ErrBadConfig, buildErr)
	}
	_, err := q.DB.Exec(ctx, insertSQL, sid, alignedStart, alignedEnd)
	if err != nil {
		return 0, 0, storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return alignedStart, alignedEnd, nil
}

func (q Store) getDelistMSPg(ctx context.Context, sid int32) (int64, *errs.Error) {
	var delistMS int64
	err := q.DB.QueryRow(ctx,
		"SELECT COALESCE((SELECT delist_ms FROM instrument WHERE sid = $1), 0)", sid,
	).Scan(&delistMS)
	if err != nil {
		return 0, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return delistMS, nil
}

// allowPartialTerminalAggregate returns true only for a market that ended in
// the middle of this aggregate candle. Its lower-timeframe bars are real
// market data, while an active market's unfinished candle must remain absent.
func allowPartialTerminalAggregate(delistMS, barStartMS, timeframeMS int64) bool {
	return delistMS > barStartMS && delistMS < barStartMS+timeframeMS
}

func (q Store) tryAddInsKlinePg(ctx context.Context, arg AddInsKlineParams) (bool, error) {
	tag, err := q.DB.Exec(ctx, `INSERT INTO ins_kline (sid, timeframe, start_ms, stop_ms)
VALUES ($1, $2, $3, $4)
ON CONFLICT (sid, timeframe) DO NOTHING`,
		arg.Sid, arg.Timeframe, arg.StartMs, arg.StopMs)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (q Store) getAllInsKlinesPg(ctx context.Context) ([]*orm.InsKline, error) {
	rows, err := q.DB.Query(ctx, `SELECT sid, timeframe, start_ms, stop_ms FROM ins_kline`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*orm.InsKline
	for rows.Next() {
		var i orm.InsKline
		if err := rows.Scan(&i.Sid, &i.Timeframe, &i.StartMs, &i.StopMs); err != nil {
			return nil, err
		}
		out = append(out, &i)
	}
	return out, rows.Err()
}

func (q Store) getInsKlinePg(ctx context.Context, sid int32, timeframe string) (*orm.InsKline, error) {
	row := q.DB.QueryRow(ctx, `SELECT sid, timeframe, start_ms, stop_ms FROM ins_kline WHERE sid = $1 AND timeframe = $2`, sid, timeframe)
	var i orm.InsKline
	if err := row.Scan(&i.Sid, &i.Timeframe, &i.StartMs, &i.StopMs); err != nil {
		if storage.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &i, nil
}

func (q Store) delInsKlinePg(ctx context.Context, sid int32, timeframe string) error {
	_, err := q.DB.Exec(ctx, `DELETE FROM ins_kline WHERE sid = $1 AND timeframe = $2`, sid, timeframe)
	return err
}

func (q Store) queryUnfinishPg(ctx context.Context, sid int32, timeFrame string, barStartMS int64) (*banexg.Kline, int64, *int64, error) {
	row := q.DB.QueryRow(ctx, `SELECT start_ms, open, high, low, close, volume, quote, buy_volume, trade_num, stop_ms, expire_ms
FROM kline_un
WHERE sid = $1 AND timeframe = $2 AND start_ms >= $3`,
		sid, timeFrame, barStartMS,
	)
	return scanUnfinishBar(row)
}

// scanUnfinishBar reads an unfinished-bar row (start, OHLCV, quote, buy volume, trade count, stop, expiry) of
// kline_un / kline_un_q into the bar, its stop time and its expiry.
func scanUnfinishBar(row orm.RowScanner) (*banexg.Kline, int64, *int64, error) {
	var (
		startMs, tradeNum, stopMs, expireMs         int64
		open, high, low, closeP, vol, quote, buyVol float64
	)
	if err := row.Scan(&startMs, &open, &high, &low, &closeP, &vol, &quote, &buyVol, &tradeNum, &stopMs, &expireMs); err != nil {
		return nil, 0, nil, err
	}
	bar := &banexg.Kline{
		Time: startMs, Open: open, High: high, Low: low, Close: closeP,
		Volume: vol, Quote: quote, BuyVolume: buyVol, TradeNum: tradeNum,
	}
	return bar, stopMs, &expireMs, nil
}

func (q Store) setUnfinishPg(ctx context.Context, sid int32, tf string, endMS int64, bar *banexg.Kline, options storage.KlineRuntimeOptions) *errs.Error {
	// The cache entry expires at the next wall-clock minute: unrelated to any market's sessions.
	expireMS := calendar.FullDay.Bind(60000).Align(options.Now()) + 60000
	_, err := q.DB.Exec(ctx, `INSERT INTO kline_un (sid, timeframe, start_ms, stop_ms, expire_ms,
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
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (q Store) delKLineUnPg(ctx context.Context, sid int32, timeFrame string) *errs.Error {
	_, err := q.DB.Exec(ctx, `DELETE FROM kline_un WHERE sid = $1 AND timeframe = $2`, sid, timeFrame)
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (q Store) purgeKlineUnPg(ctx context.Context) *errs.Error {
	_, err := q.DB.Exec(ctx, `TRUNCATE TABLE kline_un`)
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// delKLinesPgBySid deletes rows for the given sid set from one bar table.
// delSids contains the sids whose data must be removed; other sids are kept.
func (q Store) delKLinesPgBySid(ctx context.Context, tblName string, delSids map[int32]bool) *errs.Error {

	if len(delSids) == 0 {
		return nil
	}

	delList := make([]string, 0, len(delSids))
	for sid := range delSids {
		delList = append(delList, storage.Itoa(int64(sid)))
	}
	sidIn := strings.Join(delList, ",")
	_, err_ := q.DB.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE sid IN (%s)", tblName, sidIn))
	if err_ != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err_)
	}
	return nil
}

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
