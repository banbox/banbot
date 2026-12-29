package data

import (
	"context"
	"math"
	"strconv"
	"time"

	"github.com/banbox/banbot/btime"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type TfSeriesLoader struct {
	BatchRows          int
	BatchBytes         int64
	SubscriptionFields map[string][]string
	*orm.Instrument
	Symbols                   *catalog.Catalog
	Deps                      *RuntimeDeps
	Timeframe                 string
	TFMSecs                   int64
	AllowPhysicalRead         bool
	PhysicalConsumerTimeframe string

	EndMS     int64
	FirstRead bool
	RowIdx    int // The index of the next Bar in the cache, -1 means it has ended 缓存中下一个Bar的索引，-1表示已结束
	Caches    []*orm.DataSeries
	NextMS    int64 // The 13-digit millisecond end timestamp of the next bar, math.MaxInt32 indicates the end 下一个bar的结束13位毫秒时间戳，math.MaxInt32表示结束
	OffsetMS  int64
	LoadErr   *errs.Error
}

func (f *TfSeriesLoader) context() context.Context {
	return orm.WithSeriesReadByteLimit(f.Deps.Context(), f.BatchBytes)
}

func (f *TfSeriesLoader) questDB() bool {
	return f != nil && f.Deps.IsQuestDB()
}

func NewTfSeriesLoader(deps *RuntimeDeps, symbols *catalog.Catalog, exs *orm.Instrument, tf string) *TfSeriesLoader {
	tfMSecs := int64(0)
	if tf != "" {
		tfMSecs = int64(utils2.TFToSecs(tf) * 1000)
	}
	endMS := int64(0)
	if timeRange := deps.TimeRange(); timeRange != nil {
		endMS = timeRange.EndMS
	}
	if deps.IsLive() {
		// 实时模式下，EndMS截取为当前对齐时间
		endMS = deps.UTCStamp()
		if tfMSecs > 0 {
			endMS = exs.Calendar().Bind(tfMSecs).Align(endMS)
		}
	}
	return &TfSeriesLoader{
		Instrument: exs,
		Symbols:    symbols,
		Deps:       deps,
		Timeframe:  tf,
		TFMSecs:    tfMSecs,
		EndMS:      endMS,
		FirstRead:  true,
	}
}

func (f *TfSeriesLoader) GetRow() *orm.DataSeries {
	if f.RowIdx < 0 || f.RowIdx >= len(f.Caches) {
		return nil
	}
	return f.Caches[f.RowIdx]
}

func (f *TfSeriesLoader) SetSeek(since int64) {
	f.Reset(since)
	f.SetNext()
}

func (f *TfSeriesLoader) SetTimeFrame(tf string) {
	if f.Timeframe == tf {
		return
	}
	f.Timeframe = tf
	f.TFMSecs = int64(utils2.TFToSecs(tf) * 1000)
	f.EndMS = f.Calendar().Bind(f.TFMSecs).Align(f.EndMS)
	f.Reset(0)
}

func (f *TfSeriesLoader) Reset(since int64) {
	if since == 0 {
		// 这里不能为0，不然会从后往前读取K线，导致缺失
		since = core.MSMinStamp
	}
	f.RowIdx = 0
	f.NextMS = 0
	f.OffsetMS = since
	f.Caches = nil
	f.LoadErr = nil
}

func (f *TfSeriesLoader) ReadTo(end int64, force bool) []*orm.DataSeries {
	// limit is the label of the first bar that is not complete at end: the exclusive bound of what can be read.
	// Around the clock it is end aligned down to the timeframe, and bars are compared against it. On a session
	// calendar bars end where their sessions end, so they are compared against end itself.
	cal := f.Calendar()
	limit := cal.Bind(f.TFMSecs).Align(end)
	if cal.Full() {
		end = limit
	}
	if force && f.EndMS < limit {
		f.EndMS = limit
		if f.NextMS == math.MaxInt64 {
			f.Reset(f.OffsetMS)
		}
	}
	if f.RowIdx >= len(f.Caches) {
		// 缓存为空，未读取完（f.rowIdx >= 0时必定nextMS < math.MaxInt64）
		f.SetNext()
	}
	var result []*orm.DataSeries
	for f.RowIdx >= 0 && f.RowIdx < len(f.Caches) {
		row := f.Caches[f.RowIdx]
		barEnd := row.EndMS
		if barEnd > end {
			break
		}
		result = append(result, row)
		f.SetNext()
		if barEnd == end {
			break
		}
	}
	if f.FirstRead {
		f.FirstRead = false
	}
	return result
}

/*
DownIfNeed
Download data for a specified interval
pBar is used for progress update, the total is 1000, and the amount is updated each time
下载指定区间的数据
pBar 用于进度更新，总和为1000，每次更新此次的量
*/
func (f *TfSeriesLoader) DownIfNeed(sess *ormStorage.Queries, exchange banexg.Venue, pBar *cliui.PrgBar) *errs.Error {
	if f.Timeframe == "" || f.DelistMs > 0 {
		return nil
	}
	downTf, err := ormSeries.GetDownTFFor(f.Instrument, f.Timeframe)
	if err != nil {
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return err
	}
	if sess == nil {
		var conn *pgxpool.Conn
		sess, conn, err = f.Deps.Conn()
		if err != nil {
			if pBar != nil {
				pBar.Add(core.StepTotal)
			}
			return err
		}
		defer conn.Release()
	}
	_, err = download.On(sess).DownOHLCV2DBForRequestedTFWithOptions(exchange, f.Instrument, downTf, f.Timeframe,
		f.Deps.TimeMS(), f.EndMS, pBar, f.downloadOptions())
	return err
}

// downloadOptions are the K-line options of a replay download. Its window runs past the replay clock to the end of
// the replay, so the bars the venue has closed are bounded by the wall clock, not by the replay clock: with the
// latter the download window would be empty.
func (f *TfSeriesLoader) downloadOptions() ormStorage.KlineRuntimeOptions {
	options := f.Deps.KlineOptions()
	options.NowMS = max(options.NowMS, btime.UTCStamp())
	options.ClockValid = true
	return options
}

// dropUnfinishedTail removes trailing rows whose EndMS is later than nowMS.
// readFields is the projection the loader reads: the fields the strategies and the subscription ask for, plus
// the price band of the trading day for a bar family that stores it.
func (f *TfSeriesLoader) readFields() []string {
	var fields []string
	if f.Deps != nil && f.Deps.Strategies != nil {
		fields = f.Deps.Strategies.CollectKlineSubFields(f.Symbols, f.Instrument.ID, f.Timeframe)
	} else {
		// A dependency set without a strategy registry is still isolated; use
		// the base projection.
		fields = orm.NormalizeSeriesFields(orm.SeriesSourceKline, nil)
	}
	if extra := f.SubscriptionFields[f.Timeframe]; len(extra) > 0 {
		fields = orm.MergeSeriesFields(fields, extra)
	}
	if band := f.Instrument.BarFamily().LimitBandFields(); len(band) > 0 {
		// The band travels with every bar: order matching reads it from the row, and a missing value must be
		// seen as unknown (limit_gap.go).
		fields = orm.MergeSeriesFields(fields, band)
	}
	return fields
}

func dropUnfinishedTail(rows []*orm.DataSeries, nowMS int64) []*orm.DataSeries {
	for len(rows) > 0 && rows[len(rows)-1].EndMS > nowMS {
		rows = rows[:len(rows)-1]
	}
	return rows
}

// readPage reads one page of the loader's window from storage, retrying transient connection failures.
func (f *TfSeriesLoader) readPage(fields []string, endMS int64, batchSize int, withUnFinish bool) ([]*orm.DataSeries, *errs.Error) {
	const maxSeriesLoadRetries = 3
	var rows []*orm.DataSeries
	var err *errs.Error
	for retry := 0; retry < maxSeriesLoadRetries; retry++ {
		rows = nil
		err = nil
		var sess *ormStorage.Queries
		var conn *pgxpool.Conn
		var connErr *errs.Error
		sess, conn, connErr = f.Deps.Conn()
		if connErr != nil {
			err = connErr
		} else {
			sess = sess.WithReadContext(f.context())
			if f.Symbols != nil {
				sess = ormCatalog.On(sess).WithSeriesCatalog(f.Symbols)
			}
			sess = sess.WithKlineRuntimeOptions(f.Deps.KlineOptions())
			if f.AllowPhysicalRead {
				_, rows, err = ormSeries.On(sess).GetPhysicalSeriesFieldsForConsumer(f.context(), f.Instrument, f.Timeframe, fields,
					f.PhysicalConsumerTimeframe,
					f.OffsetMS, endMS, batchSize, withUnFinish)
			} else {
				_, rows, err = ormSeries.On(sess).GetSeriesFields(f.context(), f.Instrument, f.Timeframe, fields,
					f.OffsetMS, endMS, batchSize, withUnFinish)
			}
			conn.Release()
		}
		if err == nil || err.Code != core.ErrDbConnFail || retry == maxSeriesLoadRetries-1 {
			break
		}
		f.Deps.Logger().Warn("retry loading kline after transient db connection failure",
			zap.String("pair", f.Symbol), zap.String("tf", f.Timeframe),
			zap.Int("attempt", retry+1), zap.Error(err))
		f.Deps.Sleep(time.Second * time.Duration(retry+1))
	}
	return rows, err
}

func (f *TfSeriesLoader) SetNext() {
	if f.LoadErr != nil {
		return
	}
	if f.RowIdx+1 < len(f.Caches) {
		f.RowIdx += 1
		f.NextMS = f.Caches[f.RowIdx].EndMS
		return
	}
	// 检查是否还有可读取内容
	endMS := f.EndMS
	if endMS > 0 && f.NextMS >= endMS {
		f.RowIdx = -1
		f.Caches = nil
		// 将nextMS置为math.MaxInt64前，应备份到offsetMS，以便实盘读取更新的k线
		f.OffsetMS = max(f.OffsetMS, f.NextMS)
		f.NextMS = math.MaxInt64
		return
	}
	// After the cache reading is completed, re-read the database
	// 缓存读取完毕，重新读取数据库
	if f.BatchRows > 0 || f.BatchBytes > 0 {
		f.Caches = nil
	}
	batchSize := 3000
	backtest := f.Deps.IsBacktest()
	if backtest {
		// QuestDB performs better with fewer, larger range queries than many small ones.
		// PostgreSQL range scans are cheap per query, and every feeder keeps one decoded
		// page alive, so a smaller page bounds the resident set across many symbols.
		batchSize = 20000
		if !f.questDB() {
			batchSize = BacktestPgBatchRows
		}
	}
	if f.BatchRows > 0 {
		batchSize = f.BatchRows
	}
	withUnFinish := !backtest
	fields := f.readFields()
	read := func() ([]*orm.DataSeries, *errs.Error) {
		return f.readPage(fields, endMS, batchSize, withUnFinish)
	}
	var rows []*orm.DataSeries
	var err *errs.Error
	if cache := f.Deps.windowCache(); cache != nil && backtest && !withUnFinish {
		variant := "series"
		if f.AllowPhysicalRead {
			variant = "physical:" + f.PhysicalConsumerTimeframe
		}
		rows, err = cache.Load(BarWindowKey{Sid: f.Instrument.ID, TF: f.Timeframe, Fields: fields, From: f.OffsetMS,
			To: endMS, Limit: batchSize, Variant: variant + "|" + strconv.FormatInt(f.BatchBytes, 10)}, read)
	} else {
		rows, err = read()
	}
	if err == nil && withUnFinish && len(rows) > 0 {
		// Live: the query appends the unfinished current bar stamped with its full end;
		// caching it would later serve it as the closed bar (and skip the real one).
		rows = dropUnfinishedTail(rows, f.Deps.TimeMS())
	}
	if err == nil {
		if budgetErr := orm.CheckDataSeriesBytes(f.context(), rows); budgetErr != nil {
			err = errs.New(core.ErrDbReadFail, budgetErr)
		}
	}
	if err != nil && f.BatchBytes > 0 {
		f.LoadErr = err
		f.Caches = nil
		f.RowIdx = -1
		f.NextMS = f.OffsetMS
		return
	}
	if err != nil || len(rows) == 0 {
		f.RowIdx = -1
		f.OffsetMS = max(f.OffsetMS, f.NextMS)
		f.NextMS = math.MaxInt64
		if err != nil {
			f.Deps.Logger().Error("load series fail", zap.Error(err))
		}
		return
	}
	f.Caches = rows
	f.RowIdx = 0
	f.NextMS = rows[0].EndMS
	f.OffsetMS = rows[len(rows)-1].EndMS
}

/*
TfSeriesLoader 用于分批加载某个品种的指定周期K线，然后逐个读取的场景
*/
// BacktestPgBatchRows is the page size of historical K-line reads on PostgreSQL.
const BacktestPgBatchRows = 4000
