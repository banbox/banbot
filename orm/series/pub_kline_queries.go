package series

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func (q Store) PurgeKlineUn(ctx context.Context) *errs.Error {
	return q.SeriesBackend().PurgeKlineUn(ctx, q.Queries)
}

func (q Store) purgeKlineUnQuest(ctx context.Context) *errs.Error {
	releaseTable, acquired, err := q.Store.TableLocks().TryExclusive("kline_un_q")
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	if !acquired {
		return errs.NewMsg(core.ErrRunTime, "kline_un_q is in use by another process")
	}
	defer func() {
		if err := releaseTable(); err != nil {
			log.Warn("release kline_un_q process lock failed", zap.Error(err))
		}
	}()
	_, err = q.DB.Exec(ctx, `DROP TABLE IF EXISTS kline_un_q`)
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	_, err = q.DB.Exec(ctx, `CREATE TABLE IF NOT EXISTS kline_un_q (
  sid        INT,
  timeframe  SYMBOL,
  ts         TIMESTAMP,
  bar_ts     TIMESTAMP,
  stop_ms    LONG,
  expire_ms  LONG,
  open       DOUBLE,
  high       DOUBLE,
  low        DOUBLE,
  close      DOUBLE,
  volume     DOUBLE,
  quote      DOUBLE,
  buy_volume DOUBLE,
  trade_num  LONG,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY MONTH WAL
DEDUP UPSERT KEYS(sid, timeframe, ts)`)
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (q Store) DelKInfo(ctx context.Context, sid int32, timeFrame string) *errs.Error {
	return q.SeriesBackend().DelKInfo(ctx, q.Queries, sid, q.BarTable(sid, timeFrame), timeFrame)
}

func (q Store) delKInfoQuest(ctx context.Context, sid int32, tbl, timeFrame string) *errs.Error {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		return storage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	rows, err := q.DB.Query(ctx, `SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data
FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms WHERE sid = $1 AND tbl = $2 AND timeframe = $3)
WHERE sid = $1 AND tbl = $2 AND timeframe = $3 AND coalesce(is_deleted, false) = false`, sid, tbl, timeFrame)
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()

	type sKey struct {
		startMs int64
		stopMs  int64
		hasData bool
	}
	var items []sKey
	for rows.Next() {
		var dummy1 int32
		var dummy2, dummy3 string
		var k sKey
		if err := rows.Scan(&dummy1, &dummy2, &dummy3, &k.startMs, &k.stopMs, &k.hasData); err != nil {
			return storage.NewDbErr(core.ErrDbReadFail, err)
		}
		items = append(items, k)
	}
	if err := rows.Err(); err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}

	if len(items) > 0 {
		now := time.Now().UTC()
		microOff := 0
		spans := make([]srangeSpan, len(items))
		for i, k := range items {
			spans[i] = srangeSpan{StartMs: k.startMs, StopMs: k.stopMs, HasData: k.hasData}
		}
		if err := batchInsertSrangesDeleted(ctx, q.Queries, sid, tbl, timeFrame, spans, now, &microOff); err != nil {
			return storage.NewDbErr(core.ErrDbExecFail, err)
		}
	}
	// Invalidate in-process cache so subsequent reads reflect the deletion.
	q.DeleteCachedSRanges(sid, tbl, timeFrame)
	q.MarkTableForCompact("sranges_q", len(items))
	return nil
}

func (q Store) GetKlineRange(ctx context.Context, sid int32, timeFrame string) (int64, int64) {
	return q.SeriesBackend().GetKlineRange(ctx, q.Queries, sid, q.BarTable(sid, timeFrame), timeFrame)
}

func (q Store) getKlineRangeQuest(ctx context.Context, sid int32, tbl, timeFrame string) (int64, int64) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		log.Warn("acquire compact table read lease failed", zap.String("table", "sranges_q"), zap.Error(lockErr))
		return 0, 0
	}
	defer unlock()
	row := q.DB.QueryRow(ctx, `SELECT min(start_ms), max(stop_ms)
FROM (
  SELECT start_ms, stop_ms
  FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms WHERE sid = $1 AND tbl = $2 AND timeframe = $3)
  WHERE sid = $1 AND tbl = $2 AND timeframe = $3 AND has_data = true AND coalesce(is_deleted, false) = false
)`, sid, tbl, timeFrame)
	var start, stop *int64
	_ = row.Scan(&start, &stop)
	if start == nil || stop == nil {
		return 0, 0
	}
	return *start, *stop
}

// GetKlineRanges returns the recorded data range of every sid of sidList for timeFrame, read from the sranges of
// each sid's bar family table.
func (q Store) GetKlineRanges(ctx context.Context, sidList []int32, timeFrame string) map[int32][2]int64 {
	res := make(map[int32][2]int64)
	groups := make(map[*orm.BarFamily][]int32)
	for _, sid := range sidList {
		fam := q.BarFamilyOf(sid)
		groups[fam] = append(groups[fam], sid)
	}
	for _, fam := range orm.BarFamilyList {
		if len(groups[fam]) == 0 {
			continue
		}
		for sid, rg := range q.getBarTableRanges(ctx, groups[fam], fam.Table(timeFrame), timeFrame) {
			res[sid] = rg
		}
	}
	return res
}

func (q Store) getBarTableRanges(ctx context.Context, sidList []int32, tbl, timeFrame string) map[int32][2]int64 {
	return q.SeriesBackend().BarTableRanges(ctx, q.Queries, sidList, tbl, timeFrame)
}

func (q Store) barTableRangesQuest(ctx context.Context, sidList []int32, tbl, timeFrame string) map[int32][2]int64 {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		log.Warn("acquire compact table read lease failed", zap.String("table", "sranges_q"), zap.Error(lockErr))
		return nil
	}
	defer unlock()

	var texts = make([]string, len(sidList))
	for i, sid := range sidList {
		texts[i] = fmt.Sprintf("%v", sid)
	}
	sidText := strings.Join(texts, ", ")
	sqlText := fmt.Sprintf(`SELECT sid, min(start_ms), max(stop_ms)
FROM (
  SELECT sid, start_ms, stop_ms
  FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms WHERE tbl = $1 AND timeframe = $2)
  WHERE tbl = $1 AND timeframe = $2 AND has_data = true AND coalesce(is_deleted, false) = false
    AND sid IN (%s)
)
GROUP BY sid`, sidText)
	rows, err := q.DB.Query(ctx, sqlText, tbl, timeFrame)
	if err != nil {
		return map[int32][2]int64{}
	}
	res := make(map[int32][2]int64)
	defer rows.Close()
	for rows.Next() {
		var start, stop int64
		var sid int32
		if err := rows.Scan(&sid, &start, &stop); err != nil {
			continue
		}
		res[sid] = [2]int64{start, stop}
	}
	return res
}

func (q Store) DelKLineUn(ctx context.Context, sid int32, timeFrame string) *errs.Error {
	return q.SeriesBackend().DelKLineUn(ctx, q.Queries, sid, timeFrame)
}

func (q Store) delKLineUnQuest(ctx context.Context, sid int32, timeFrame string) *errs.Error {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "kline_un_q")
	if lockErr != nil {
		return storage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	ts, err := q.ReserveMetadataVersions(ctx, "kline_un_q", 1, time.Time{})
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	_, err = q.DB.Exec(ctx, `INSERT INTO kline_un_q (sid, timeframe, ts, stop_ms, expire_ms,
open, high, low, close, volume, quote, buy_volume, trade_num, is_deleted)
VALUES ($1, $2, $3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, true)`, sid, timeFrame, ts)
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	q.MarkTableForCompact("kline_un_q", 1)
	return nil
}
