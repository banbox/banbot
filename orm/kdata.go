package orm

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/calendar"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

var (
	DebugDownKLine = false
)

/*
FetchApiOHLCV
Download the K-line data of the trading pair according to the given time period.
If you need to download from the end to the beginning, you should make startMS>endMS
按给定时间段下载交易对的K线数据。
如果需要从后往前下载，应该使startMS>endMS
*/
func FetchApiOHLCV(ctx context.Context, exchange banexg.BanExchange, pair, timeFrame string, startMS, endMS int64, out chan []*banexg.Kline) *errs.Error {
	return fetchApiOHLCV(ctx, exchange, pair, timeFrame, startMS, endMS, out, true)
}

// FetchApiOHLCVWithOptions is the explicit-runtime counterpart to
// FetchApiOHLCV. It does not inspect process-wide mode or network flags.
func FetchApiOHLCVWithOptions(ctx context.Context, exchange banexg.BanExchange, pair, timeFrame string,
	startMS, endMS int64, out chan []*banexg.Kline, options KlineRuntimeOptions,
) *errs.Error {
	return fetchApiOHLCVWithOptions(ctx, exchange, pair, timeFrame, startMS, endMS, out, true, options)
}

func fetchApiOHLCV(ctx context.Context, exchange banexg.BanExchange, pair, timeFrame string, startMS, endMS int64,
	out chan []*banexg.Kline, useArchive bool) *errs.Error {
	return fetchApiOHLCVWithOptions(ctx, exchange, pair, timeFrame, startMS, endMS, out, useArchive,
		LegacyKlineRuntimeOptions())
}

func fetchApiOHLCVWithOptions(ctx context.Context, exchange banexg.BanExchange, pair, timeFrame string, startMS, endMS int64,
	out chan []*banexg.Kline, useArchive bool, options KlineRuntimeOptions,
) *errs.Error {
	return fetchApiOHLCVWithMarketOptions(ctx, exchange, pair, "", timeFrame, startMS, endMS, out, useArchive, options, nil)
}

func fetchApiOHLCVWithMarketOptions(ctx context.Context, exchange banexg.BanExchange, pair, marketType, timeFrame string, startMS, endMS int64,
	out chan []*banexg.Kline, useArchive bool, options KlineRuntimeOptions, cal *calendar.Calendar,
) *errs.Error {
	// cal is the instrument's calendar (nil: around the clock). On a session calendar the bars sent to out are
	// labelled as calendar.Bucket labels them: vendor daily bars keyed by date are mapped onto the trading day's
	// local midnight, and only bars labelled inside [startMS, endMS) that are closed are kept.
	if err := validateKlineRuntimeOptions(options); err != nil {
		return err
	}
	if !options.allowDownload() {
		return klineDownloadDisabledError("FetchApiOHLCV")
	}
	if options.NetDisable {
		return nil
	}
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	if startMS < 1000000000000 {
		panic(fmt.Sprintf("startMS should be milli seconds, cur: %v", startMS))
	}
	if startMS > endMS {
		startMS, endMS = endMS, startMS
	}
	// 交易所返回的最后一个可能是未完成bar，需要过滤掉
	endMS = cal.Align(tfMSecs, min(endMS, options.nowMS()))
	// The request size is counted on the fixed-length grid: an upper bound for a session calendar.
	fetchNum := int((endMS - startMS) / tfMSecs)
	if fetchNum <= 0 {
		return nil
	}
	sessionDaily := !cal.Full() && tfMSecs >= 86_400_000
	batchSize := int64(min(core.KBatchSize, fetchNum+5))
	if batchSize <= 0 {
		batchSize = 1
	}
	crossMarketFetch := false
	if marketType != "" && exchange != nil {
		if info := exchange.Info(); info != nil && info.MarketType != "" && info.MarketType != marketType {
			crossMarketFetch = true
		}
	}
	curSince := startMS
	if sessionDaily {
		// A vendor's date key can be up to a day later than the label (UTC midnight of the date east of
		// Greenwich): ask one day earlier, the label filter below drops what is outside the range.
		curSince = startMS - 86_400_000
	}
	archiveEnd := calendar.FullDay.Align(tfMSecs, options.nowMS()-int64(48*time.Hour/time.Millisecond))
	archiveEnd = min(archiveEnd, endMS)
	if useArchive && !crossMarketFetch && archiveEnd > curSince {
		if archive, ok := exchange.(banexg.OHLCVArchiveFetcher); ok {
			data, available, err := archive.FetchOHLCVArchive(ctx, pair, timeFrame, curSince, archiveEnd)
			if err != nil {
				return contextualKlineOperationError("fetch archive", pair, timeFrame, curSince, archiveEnd, 0, err)
			}
			if available {
				log.Info("fetch kline from Binance Vision", zap.String("pair", pair), zap.String("tf", timeFrame),
					zap.Int64("start", curSince), zap.Int64("end", archiveEnd), zap.Int("num", len(data)))
				if !sendKlineBatches(ctx, out, data, int(batchSize)) {
					return nil
				}
				curSince = archiveEnd
			}
		}
	}
	for curSince < endMS {
		if err := ctx.Err(); err != nil {
			return errs.New(errs.CodeRunTime, err)
		}
		leftNum := (endMS - curSince) / tfMSecs
		if leftNum <= 0 {
			break
		}
		curSize := int(min(batchSize, leftNum))
		params := map[string]interface{}{
			banexg.ParamDebug: DebugDownKLine,
		}
		if crossMarketFetch {
			params[banexg.ParamMarket] = marketType
		}
		data, err := exchange.FetchOHLCV(pair, timeFrame, curSince, curSize, params)
		if err != nil {
			return contextualKlineOperationError("fetch", pair, timeFrame, curSince, 0, curSize, err)
		}
		if err := ctx.Err(); err != nil {
			return errs.New(errs.CodeRunTime, err)
		}
		retSize := len(data)
		lastRawMS := int64(0)
		if retSize > 0 {
			lastRawMS = data[retSize-1].Time
		}
		if !cal.Full() {
			data = sessionBars(cal, tfMSecs, data, startMS, endMS)
		}
		log.Debug("fetch kline", zap.String("pair", pair), zap.String("tf", timeFrame), zap.Int("curSize", curSize), zap.Int64("since", curSince),
			zap.Int("rawSize", retSize), zap.Int("saveSize", len(data)))
		if !sendKlineBatches(ctx, out, data, int(batchSize)) {
			return nil
		}
		if cal.Full() {
			curSince = nextFetchSince(curSince, curSize, tfMSecs, data)
		} else if lastRawMS > 0 {
			// Advance by what the venue returned, not by what survived the label filter.
			curSince = max(lastRawMS, curSince) + tfMSecs
			if lastRawMS >= endMS {
				break
			}
		} else {
			curSince = nextFetchSince(curSince, curSize, tfMSecs, nil)
		}
	}
	return nil
}

// downloadMarketType is the venue market type a download request of an instrument names: the type of the market
// the catalog binds it to, "" (the venue's default) when no market is bound or the market does not set one.
func (q *Queries) downloadMarketType(exs *Instrument) string {
	if q == nil || q.symbols == nil {
		return ""
	}
	if market := q.symbols.MarketOf(exs); market != nil {
		return market.Type
	}
	return ""
}

// sessionBars relabels and filters bars fetched for an instrument with a session calendar: daily bars are
// mapped from the vendor's date key onto the trading day's label (calendar.DayLabel), bars the calendar cannot
// place on a trading day are dropped with a warning, and only labels inside [startMS, endMS) are kept. The
// result is a new slice with copied bars where a label changed.
func sessionBars(cal *calendar.Calendar, tfMSecs int64, data []*banexg.Kline, startMS, endMS int64) []*banexg.Kline {
	out := make([]*banexg.Kline, 0, len(data))
	dropped := 0
	for _, bar := range data {
		label := bar.Time
		if tfMSecs >= 86_400_000 {
			var ok bool
			if label, ok = cal.DayLabel(bar.Time); !ok {
				if cal.Covers(bar.Time) && cal.HolidaysKnown() {
					dropped++
					continue
				}
				// Outside the loaded calendar, or on a day a template calendar does not list: keep the key.
				label = bar.Time
			}
		}
		if label < startMS || label >= endMS {
			continue
		}
		if n := len(out); n > 0 && out[n-1].Time >= label {
			continue
		}
		if label != bar.Time {
			cp := bar.Clone()
			cp.Time = label
			bar = cp
		}
		out = append(out, bar)
	}
	if dropped > 0 {
		log.Warn("daily bars on non-trading days dropped", zap.Int("num", dropped))
	}
	return out
}

func sendKlineBatches(ctx context.Context, out chan []*banexg.Kline, data []*banexg.Kline, batchSize int) bool {
	if len(data) == 0 {
		return true
	}
	if batchSize <= 0 {
		batchSize = core.KBatchSize
	}
	for start := 0; start < len(data); start += batchSize {
		stop := min(len(data), start+batchSize)
		select {
		case <-ctx.Done():
			return false
		case out <- data[start:stop]:
		}
	}
	return true
}

func contextualKlineOperationError(operation, pair, timeFrame string, startMS, endMS int64, limit int, opErr *errs.Error) *errs.Error {
	if opErr == nil {
		return nil
	}
	context := fmt.Sprintf("%s OHLCV pair=%s timeframe=%s start_ms=%d end_ms=%d limit=%d",
		operation, pair, timeFrame, startMS, endMS, limit)
	if strings.TrimSpace(opErr.Message()) == "" {
		return errs.NewMsg(core.ErrRunTime, "%s failed with empty error code=%d", context, opErr.Code)
	}
	return errs.NewFull(opErr.Code, opErr, "%s", context)
}

func nextFetchSince(curSince int64, curSize int, tfMSecs int64, clean []*banexg.Kline) int64 {
	if len(clean) > 0 {
		nextSince := clean[len(clean)-1].Time + tfMSecs
		if nextSince <= curSince {
			nextSince = curSince + tfMSecs
		}
		return nextSince
	}
	if curSize <= 0 {
		return curSince + tfMSecs
	}
	return curSince + int64(curSize)*tfMSecs
}

/*
DownOHLCV2DB
Download K-line to database. This method should be called in a transaction, otherwise there will be errors in querying and updating related data.
下载K线到数据库，应在事务中调用此方法，否则查询更新相关数据会有错误
*/
func (q *Queries) DownOHLCV2DB(exchange banexg.BanExchange, exs *Instrument, timeFrame string, startMS, endMS int64,
	pBar *utils.PrgBar) (int, *errs.Error) {
	return q.DownOHLCV2DBForRequestedTF(exchange, exs, timeFrame, timeFrame, startMS, endMS, pBar)
}

// DownOHLCV2DBForRequestedTFWithOptions is the runtime-owned download entry.
// All mode, clock, storage, and retry policy comes from options; the legacy
// method above remains the compatibility facade.
func (q *Queries) DownOHLCV2DBForRequestedTFWithOptions(exchange banexg.BanExchange, exs *Instrument,
	storageTimeFrame, requestedTimeFrame string, startMS, endMS int64, pBar *utils.PrgBar,
	options KlineRuntimeOptions,
) (int, *errs.Error) {
	if err := validateKlineRuntimeOptions(options); err != nil {
		return 0, err
	}
	if !options.allowDownload() {
		return 0, klineDownloadDisabledError("DownOHLCV2DB")
	}
	if requestedTimeFrame == "" {
		requestedTimeFrame = storageTimeFrame
	}
	return q.downOHLCV2DBWithOptions(exchange, exs, storageTimeFrame, requestedTimeFrame,
		startMS, endMS, 2, pBar, options)
}

// DownOHLCV2DBForRequestedTF downloads storageTimeFrame for requestedTimeFrame.
// A derived 4h+ series is stored as 1h/1d, but must still use the Binance API.
func (q *Queries) DownOHLCV2DBForRequestedTF(exchange banexg.BanExchange, exs *Instrument,
	storageTimeFrame, requestedTimeFrame string, startMS, endMS int64, pBar *utils.PrgBar,
) (int, *errs.Error) {
	return q.DownOHLCV2DBForRequestedTFWithOptions(exchange, exs, storageTimeFrame, requestedTimeFrame,
		startMS, endMS, pBar, LegacyKlineRuntimeOptions())
}

func (q *Queries) downOHLCV2DB(exchange banexg.BanExchange, exs *Instrument, storageTimeFrame, requestedTimeFrame string,
	startMS, endMS int64,
	retry int, pBar *utils.PrgBar) (int, *errs.Error) {
	return q.downOHLCV2DBWithOptions(exchange, exs, storageTimeFrame, requestedTimeFrame,
		startMS, endMS, retry, pBar, LegacyKlineRuntimeOptions())
}

func (q *Queries) downOHLCV2DBWithOptions(exchange banexg.BanExchange, exs *Instrument, storageTimeFrame, requestedTimeFrame string,
	startMS, endMS int64, retry int, pBar *utils.PrgBar, options KlineRuntimeOptions,
) (int, *errs.Error) {
	if err := validateKlineRuntimeOptions(options); err != nil {
		return 0, err
	}
	startMS, endMS = validKlineDownloadRange(exs, startMS, endMS)
	return downOHLCV2DBRangeWithOptions(q, exchange, exs, storageTimeFrame, startMS, endMS, retry, pBar,
		shouldUseOHLCVArchive(requestedTimeFrame), options)
}

func shouldUseOHLCVArchive(requestedTimeFrame string) bool {
	secs, err := utils2.TFToSecSafe(requestedTimeFrame)
	return err == nil && secs > 0 && secs < 4*utils2.SecsHour
}

func validKlineDownloadRange(exs *Instrument, startMS, endMS int64) (int64, int64) {
	startMS = exs.GetValidStart(startMS)
	if exs.DelistMs > 0 && (endMS == 0 || exs.DelistMs < endMS) {
		endMS = exs.DelistMs
	}
	return startMS, endMS
}

/*
downOHLCV2DBRange
This function will be used for multi-threaded downloads. A database session can only be used for one thread, so Queries cannot be passed in.
stepCB is used to update the progress. The total value is fixed at 1000 to prevent the internal download interval from being larger than the passed interval.
此函数会用于多线程下载，一个数据库会话只能用于一个线程，所以不能传入Queries
stepCB 用于更新进度，总值固定1000，避免内部下载区间大于传入区间
*/
func downOHLCV2DBRange(sess *Queries, exchange banexg.BanExchange, exs *Instrument, timeFrame string, startMS, endMS int64,
	retry int, pBar *utils.PrgBar, useArchive bool) (int, *errs.Error) {
	return downOHLCV2DBRangeWithOptions(sess, exchange, exs, timeFrame, startMS, endMS, retry, pBar,
		useArchive, LegacyKlineRuntimeOptions())
}

func downOHLCV2DBRangeWithOptions(sess *Queries, exchange banexg.BanExchange, exs *Instrument, timeFrame string, startMS, endMS int64,
	retry int, pBar *utils.PrgBar, useArchive bool, options KlineRuntimeOptions) (int, *errs.Error) {
	if err := validateKlineRuntimeOptions(options); err != nil {
		return 0, err
	}
	taskCtx := options.DownloadContext
	if taskCtx == nil {
		taskCtx = context.Background()
	}
	if err := taskCtx.Err(); err != nil {
		return 0, errs.New(errs.CodeRunTime, err)
	}
	startMS, endMS = validKlineDownloadRange(exs, startMS, endMS)
	if startMS >= endMS || exs.Combined || options.NetDisable {
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return 0, nil
	}
	var err *errs.Error
	var releaseConn func()
	var symbols *Catalog
	if sess != nil {
		symbols = sess.symbols
		if exchange == nil {
			exchange = sess.exchange
		}
	}
	if sess == nil {
		// A historical download can wait minutes for an exchange Retry-After.
		// Do not hold one QuestDB connection across that external wait; the
		// pool-backed session lets each DB operation acquire a live connection.
		if options.Storage != nil {
			if options.Storage.IsQuestDB() {
				sess = options.Storage.NewQueries(options.Storage.Pool())
			} else {
				var conn *pgxpool.Conn
				sess, conn, err = options.Storage.Conn(taskCtx)
				if err != nil {
					if pBar != nil {
						pBar.Add(core.StepTotal)
					}
					return 0, err
				}
				releaseConn = conn.Release
			}
		} else if IsQuestDB {
			sess = New(pool)
		} else {
			var conn *pgxpool.Conn
			sess, conn, err = Conn(nil)
			if err != nil {
				if pBar != nil {
					pBar.Add(core.StepTotal)
				}
				return 0, err
			}
			releaseConn = conn.Release
		}
	} else if sess.isQuestDB() {
		// A historical download can wait minutes for an exchange Retry-After.
		// Acquire a pool connection only when an explicit Storage is available;
		// otherwise preserve the legacy pool-backed session behavior.
		if sess.storage != nil && sess.storage.Pool() != nil {
			storage := sess.storage
			// Use the pool as DBTX so each operation acquires its own
			// connection and recursive retries do not accumulate leases.
			sess = NewWithStorage(storage.Pool(), storage)
		} else if pool != nil {
			sess = New(pool)
		}
	}
	// The session may have been acquired from a pool after the caller supplied
	// its runtime dependencies. Keep both bindings on every query used below.
	if symbols != nil {
		sess = sess.WithSeriesCatalog(symbols)
	}
	if exchange != nil {
		sess = sess.WithExchange(exchange)
	}
	sess = sess.WithKlineRuntimeOptions(options)
	if releaseConn != nil {
		defer releaseConn()
	}
	if sess == nil || sess.db == nil {
		return 0, errs.NewMsg(core.ErrDbConnFail, "database query is not configured")
	}
	isQuestDB := sess.isQuestDB()
	tfSecs := utils2.TFToSecs(timeFrame)
	tfMSecs := int64(tfSecs * 1000)

	// Bars stored earlier without their reference columns are retried on every download of the instrument
	// (every stored timeframe), also when the requested bar range is already covered. A failure keeps the gap
	// and is reported once.
	enrichWarned := retryBarEnrichGapsOnDownload(taskCtx, sess, exchange, exs)

	covered, err_ := sess.getCoveredRanges(taskCtx, exs.ID, exs.BarTable(timeFrame), timeFrame, startMS, endMS)
	if err_ != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err_)
	}
	missing := subtractMSRanges(MSRange{Start: startMS, Stop: endMS}, covered)
	if len(missing) == 0 {
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return 0, nil
	}
	if err := taskCtx.Err(); err != nil {
		return 0, errs.New(errs.CodeRunTime, err)
	}

	var (
		totalNum int
		curStart int64
		curEnd   int64
	)
	chanDown := make(chan *core.DownRange, len(missing))
	for _, r := range missing {
		chanDown <- &core.DownRange{Start: r.Start, End: r.Stop}
		totalNum += int((r.Stop-r.Start)/1000) / tfSecs
		if curStart == 0 || r.Start < curStart {
			curStart = r.Start
		}
		if r.Stop > curEnd {
			curEnd = r.Stop
		}
	}
	close(chanDown)
	insTsValue, addErr := sess.AddInsKline(context.Background(), AddInsKlineParams{
		Sid:       exs.ID,
		Timeframe: timeFrame,
		StartMs:   curStart,
		StopMs:    curEnd,
	})
	if addErr != nil {
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return 0, NewDbErr(core.ErrDbExecFail, addErr)
	}
	insTs := insTsValue
	if insTs.IsZero() {
		waitCtx, cancel := context.WithTimeout(taskCtx, klineInsertWaitTimeout)
		defer cancel()
		grace := time.Duration(0)
		if isQuestDB {
			grace = klineInsertQuestVisibilityGrace
		}
		complete, waitErr := waitForKlineInsertCompletion(waitCtx, klineInsertWaitPoll, grace,
			func() (bool, error) {
				covered, err := sess.getCoveredRanges(waitCtx, exs.ID, exs.BarTable(timeFrame), timeFrame, startMS, endMS)
				if err != nil {
					return false, err
				}
				return len(subtractMSRanges(MSRange{Start: startMS, Stop: endMS}, covered)) == 0, nil
			},
			func() (bool, error) {
				return klineInsertFileLockActive(sess.insertLockRoot(), exs.ID, timeFrame)
			})
		if waitErr != nil {
			if waitErr == context.DeadlineExceeded {
				return 0, errs.NewMsg(core.ErrTimeout, "wait for kline insert sid=%d tf=%s", exs.ID, timeFrame)
			}
			return 0, NewDbErr(core.ErrDbReadFail, waitErr)
		}
		if complete {
			if pBar != nil {
				pBar.Add(core.StepTotal)
			}
			return 0, nil
		}
		if !isQuestDB {
			item, itemErr := sess.GetInsKline(waitCtx, exs.ID, timeFrame)
			if itemErr != nil {
				return 0, NewDbErr(core.ErrDbReadFail, itemErr)
			}
			if item != nil {
				return 0, errs.NewMsg(core.ErrRunTime,
					"kline insert owner exited; pending recovery sid=%d tf=%s", exs.ID, timeFrame)
			}
		}
		if retry >= klineInsertMaxRetry {
			return 0, errs.NewMsg(core.ErrRunTime, "kline insert owner exited without covering sid=%d tf=%s", exs.ID, timeFrame)
		}
		return downOHLCV2DBRangeWithOptions(sess, exchange, exs, timeFrame, startMS, endMS, retry+1, pBar, useArchive, options)
	}
	clearInsJob := true
	defer func() {
		if !clearInsJob {
			_ = sess.releaseInsertOwnership(exs.ID, timeFrame, insTs)
			return
		}
		if err_ := sess.DelInsKline(context.Background(), exs.ID, timeFrame, insTs); err_ != nil {
			log.Warn("DelInsKline fail", zap.Int32("sid", exs.ID), zap.Error(err_))
		}
	}()

	if pBar == nil && totalNum > 10000 {
		pBar = utils.NewPrgBar(core.StepTotal, exs.Symbol)
		defer pBar.Close()
	}
	var bar *utils.PrgBarJob
	if pBar != nil {
		bar = pBar.NewJob(totalNum)
		defer bar.Done()
	}

	chanKline := make(chan []*banexg.Kline, 1000)
	var wg sync.WaitGroup
	wg.Add(2)
	var (
		outErr   *errs.Error
		outErrMu sync.Mutex
	)
	setOutErr := func(err *errs.Error) {
		if err == nil {
			return
		}
		outErrMu.Lock()
		if outErr == nil {
			outErr = err
		}
		outErrMu.Unlock()
	}
	saveNum := 0
	writeAttempted := false
	succDown := make([]MSRange, 0, len(missing))
	marketType := sess.downloadMarketType(exs)
	// Columns no Kline member feeds (daily price limits, settlements) come from the venue's capabilities; nil
	// when the instrument's family has none or the venue cannot serve them.
	enricher := sess.newBarBatchEnricher(exchange, exs, timeFrame, startMS, endMS, enrichWarned)
	ctx, cancel := context.WithCancel(taskCtx)
	defer cancel()

	// downloader goroutine
	go func() {
		defer func() {
			wg.Done()
			close(chanKline)
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case job, ok := <-chanDown:
				if !ok {
					return
				}
				start, stop := job.Start, job.End
				if job.Reverse {
					start, stop = job.End, job.Start
				}
				err := fetchApiOHLCVWithMarketOptions(ctx, exchange, exs.Symbol, marketType, timeFrame, start, stop, chanKline, useArchive, options, sess.calendarOf(exs))
				if err != nil {
					setOutErr(err)
					cancel()
					return
				}
				if ctx.Err() != nil {
					return
				}
				succDown = append(succDown, MSRange{Start: min(start, stop), Stop: max(start, stop)})
			}
		}
	}()
	// saver goroutine (db session is single-threaded)
	realStart, realEnd := int64(0), int64(0)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case batch, ok := <-chanKline:
				if !ok {
					return
				}
				if ctx.Err() != nil {
					return
				}
				writeAttempted = true
				var num int64
				var err *errs.Error
				if enricher != nil {
					// Best effort: a failed reference request stores the bars without the columns of the
					// failed kind, after their enrichment gap was recorded.
					var rows []*DataSeries
					if rows, err = enricher.rows(batch); err == nil {
						num, err = sess.InsertOHLCVSeries(timeFrame, exs.ID, rows)
					}
				} else {
					num, err = sess.InsertKLines(timeFrame, exs.ID, batch)
				}
				if num > 0 && options.OnWriteRecords != nil && (err == nil || isQuestDB) {
					options.OnWriteRecords(num)
				}
				if err != nil {
					setOutErr(err)
					cancel()
					return
				}
				curNum := int(num)
				if bar != nil {
					bar.Add(curNum)
				}
				saveNum += curNum
				if realStart == 0 || batch[0].Time < realStart {
					realStart = batch[0].Time
				}
				last := batch[len(batch)-1].Time
				if last > realEnd {
					realEnd = last
				}
			}
		}
	}()

	wg.Wait()
	sess.confirmBarEnrichGaps(context.Background(), enricher)
	if outErr != nil {
		clearInsJob = false
		return saveNum, outErr
	}
	if err := taskCtx.Err(); err != nil {
		// Keep the recovery marker when a write may need reconciliation.
		clearInsJob = !writeAttempted
		return saveNum, errs.New(errs.CodeRunTime, err)
	}

	// Unfinished bar (best-effort).
	curMS := options.nowMS()
	cal := sess.calendarOf(exs)
	curAlignMS := cal.Align(tfMSecs, curMS)
	// Only a market that is trading has a forming bar.
	if endMS > curAlignMS && cal.IsOpenAt(curMS) {
		data, fetchErr := exchange.FetchOHLCV(exs.Symbol, timeFrame, curAlignMS, 1, nil)
		if fetchErr != nil {
			log.Warn("fetch unfinish bar fail", zap.Error(fetchErr))
		}
		if len(data) > 0 {
			if err := sess.SetUnfinish(exs.ID, timeFrame, curMS, data[0]); err != nil {
				log.Warn("set unfinish fail", zap.Int32("sid", exs.ID), zap.String("tf", timeFrame), zap.Error(err))
			}
		}
	}

	if saveNum > 0 {
		if isQuestDB {
			if waitErr := waitForQuestKlineTimestampVisible(context.Background(), sess, exs.ID, timeFrame, realEnd); waitErr != nil {
				clearInsJob = false
				return saveNum, waitErr
			}
		}
		realStop := cal.NextBar(tfMSecs, realEnd)
		updErr := sess.UpdateKRange(exs, timeFrame, realStart, realStop, false, true)
		if updErr != nil {
			clearInsJob = false
			if outErr == nil {
				outErr = updErr
			} else {
				log.Warn("UpdateKRange fail", zap.Int32("sid", exs.ID), zap.String("tf", timeFrame),
					zap.String("err", updErr.Short()))
			}
		}
		if outErr == nil && isQuestDB {
			if waitErr := waitForQuestKlineCoverageVisible(context.Background(), sess, exs.ID, timeFrame, realStart, realStop); waitErr != nil {
				clearInsJob = false
				outErr = waitErr
			}
		}
	}
	if outErr == nil {
		outErr = updateDownloadedRanges(succDown, func(item MSRange) *errs.Error {
			return sess.updateBigHyper(exs, timeFrame, item.Start, item.Stop)
		})
		if outErr != nil {
			clearInsJob = false
		}
	}
	if outErr == nil && saveNum > 0 {
		// New bars may carry an ex-date: extend the instrument's corporate actions and adjustment line.
		syncAdjustmentsAfterDownload(taskCtx, sess, exchange, exs, curMS)
	}
	return saveNum, outErr
}

// retryBarEnrichGapsOnDownload fills the pending enrichment gaps of every stored timeframe of the instrument
// (RetryBarEnrichGaps). Best effort: a failure is logged once and reported as warned=true, so that the download
// does not warn again. An instrument without gaps costs one read per enrichment kind the venue can serve.
func retryBarEnrichGapsOnDownload(ctx context.Context, sess *Queries, exchange banexg.BanExchange, exs *Instrument) (warned bool) {
	fam := exs.BarFamily()
	if !fam.NeedsEnrich() || exchange == nil || exs.ID <= 0 {
		return false
	}
	cal := sess.calendarOf(exs)
	pending := map[string]bool{}
	for _, kind := range fam.EnrichKinds() {
		if NewBarEnricher(exchange, exs, "1d", cal).only(kind) == nil {
			continue
		}
		tfs, err := sess.barEnrichGapTimeframes(ctx, exs.ID, kind)
		if err != nil {
			warnBarEnrich("read bar enrichment gaps fail", zap.String("symbol", exs.Symbol), zap.Int32("sid", exs.ID),
				zap.String("err", err.Short()))
			return true
		}
		for _, tf := range tfs {
			pending[tf] = true
		}
	}
	for _, tf := range StoredKlineTimeframes() {
		if !pending[tf] {
			continue
		}
		filled, err := RetryBarEnrichGaps(ctx, sess, exchange, exs, tf)
		if filled > 0 {
			log.Info("bar enrichment gap filled", zap.String("symbol", exs.Symbol), zap.Int32("sid", exs.ID),
				zap.String("tf", tf), zap.Int("bars", filled))
		}
		if err != nil {
			warnBarEnrich("bar enrichment retry fail, the gap is kept for the next download", zap.String("symbol", exs.Symbol),
				zap.Int32("sid", exs.ID), zap.String("tf", tf), zap.String("err", err.Short()))
			return true
		}
	}
	return false
}

func updateDownloadedRanges(ranges []MSRange, update func(MSRange) *errs.Error) *errs.Error {
	for _, item := range ranges {
		if err := update(item); err != nil {
			return err
		}
	}
	return nil
}

/*
AutoFetchOHLCV

	Get K-line data for a given trading pair, a given time dimension, and a given range.
	Try to read from local first, download from the exchange if it doesn't exist, and then return.
	获取给定交易对，给定时间维度，给定范围的K线数据。
	先尝试从本地读取，不存在时从交易所下载，然后返回。

Deprecated: use AutoFetchSeries, which returns DataSeries values, instead.
*/
func AutoFetchOHLCV(exchange banexg.BanExchange, exs *Instrument, timeFrame string, startMS, endMS int64,
	limit int, withUnFinish bool, pBar *utils.PrgBar) ([]*AdjInfo, []*banexg.Kline, *errs.Error) {
	adjs, rows, err := AutoFetchSeries(exchange, exs, timeFrame, startMS, endMS, limit, withUnFinish, pBar)
	if err != nil {
		return nil, nil, err
	}
	klines, projectErr := SeriesToKLines(rows, exs)
	if projectErr != nil {
		return nil, nil, errs.New(core.ErrInvalidBars, projectErr)
	}
	return adjs, klines, nil
}

/*
GetOHLCV
Get the variety K-line, if you need to rebalance, it will be automatically reweighted
获取品种K线，如需复权自动前复权

Deprecated: use GetSeries, which returns DataSeries values, instead.
*/
func GetOHLCV(exs *Instrument, timeFrame string, startMS, endMS int64, limit int, withUnFinish bool) ([]*AdjInfo, []*banexg.Kline, *errs.Error) {
	adjs, rows, err := GetSeries(exs, timeFrame, startMS, endMS, limit, withUnFinish)
	if err != nil {
		return nil, nil, err
	}
	klines, projectErr := SeriesToKLines(rows, exs)
	if projectErr != nil {
		return nil, nil, errs.New(core.ErrInvalidBars, projectErr)
	}
	return adjs, klines, nil
}

/*
GetOHLCV
Obtain the variety K-line, return the unweighted K-line and the weighting factor, and the caller can call ApplyAdj to re-weight
获取品种K线，返回未复权K线和复权因子，调用方可调用ApplyAdj进行复权

Deprecated: use (*Queries).GetSeries, which returns DataSeries values, instead.
*/
func (q *Queries) GetOHLCV(exs *Instrument, timeFrame string, startMS, endMS int64, limit int, withUnFinish bool) ([]*AdjInfo, []*banexg.Kline, *errs.Error) {
	adjs, rows, err := q.GetSeries(exs, timeFrame, startMS, endMS, limit, withUnFinish)
	if err != nil {
		return nil, nil, err
	}
	klines, projectErr := SeriesToKLines(rows, exs)
	if projectErr != nil {
		return nil, nil, errs.New(core.ErrInvalidBars, projectErr)
	}
	return adjs, klines, nil
}

// GetAdjs returns the adjustment segments of sid through the package-level storage, see (*Queries).GetAdjs.
func GetAdjs(sid int32) ([]*AdjInfo, *errs.Error) {
	return (&Queries{}).getAdjs(sid)
}

// GetAdjs returns the adjustment line of sid (GetFactorLine) as segments ascending by time, nil when the
// instrument has no factors. Factor and Share of a segment are the cumulative factors; CumFactor and VolFactor
// are the ratios of dynamic forward adjustment anchored at the runtime clock (pre: price * F(t) / F(now)). The
// last segment stops at the runtime clock. The slice is the caller's: ApplyAdj and the segment readers may
// reorder it.
func (q *Queries) GetAdjs(sid int32) ([]*AdjInfo, *errs.Error) {
	return q.getAdjs(sid)
}

func (q *Queries) getAdjs(sid int32) ([]*AdjInfo, *errs.Error) {
	options, err := q.requireKlineRuntimeOptions()
	if err != nil {
		return nil, err
	}
	line, err := q.GetFactorLine(context.Background(), sid)
	if err != nil {
		return nil, err
	}
	return line.Segments(core.AdjFront, options.nowMS(), options.nowMS()), nil
}

/*
GetAdjOHLCV
Obtain K-line and weighted information (returns K-line that has not been weighted yet, needs to call ApplyAdj for weighted)
获取K线和复权信息（返回的是尚未复权的K线，需调用ApplyAdj复权）

Deprecated: use GetAdjSeries, which returns DataSeries values, instead.
*/
func (q *Queries) GetAdjOHLCV(adjs []*AdjInfo, timeFrame string, startMS, endMS int64, limit int, withUnFinish bool) ([]*banexg.Kline, *errs.Error) {
	if len(adjs) == 0 {
		return nil, nil
	}
	options, err := q.requireKlineRuntimeOptions()
	if err != nil {
		return nil, err
	}
	if endMS == 0 {
		endMS = options.nowMS()
	}
	revRead := startMS == 0 && limit > 0
	var result []*banexg.Kline
	if revRead {
		utils.ReverseArr(adjs)
		defer utils.ReverseArr(adjs)
	}
	for _, f := range adjs {
		if f.StartMS >= endMS || f.StopMS <= startMS {
			continue
		}
		start := max(f.StartMS, startMS)
		stop := min(f.StopMS, endMS)
		if revRead {
			// Read in reverse order, from back to front, starting from 0
			// 逆序读取，从后往前，开始置为0
			start = 0
		}
		rows, err := q.QuerySeries(f.Instrument, timeFrame, start, stop, limit, withUnFinish)
		if err != nil {
			return nil, err
		}
		klines, projectErr := SeriesToKLines(rows, f.Instrument)
		if projectErr != nil {
			return nil, errs.New(core.ErrInvalidBars, projectErr)
		}
		if revRead {
			result = append(klines, result...)
		} else {
			result = append(result, klines...)
		}
		withUnFinish = false
		if limit > 0 && len(result) >= limit {
			if len(result) > limit {
				if revRead {
					result = result[len(result)-limit:]
				} else {
					result = result[:limit]
				}
			}
			break
		}
	}
	return result, nil
}

/*
ApplyAdj returns klines adjusted with the segments of an adjustment line (GetAdjs, GetSeries). Bars are never
modified: a bar whose ratios are 1 is returned as is, every other bar is a scaled copy.
计算复权后K线

adjs: segments ascending by StartMS; their Factor and Share (cumulative factors) are used, bars before the first
segment have factor 1.
adj: core.AdjNone returns the bars raw. core.AdjBehind multiplies prices by F(t) and volumes by 1/S(t).
core.AdjFront multiplies prices by F(t)/F(anchor) and volumes by S(anchor)/S(t), where the anchor is the last
returned bar, so that bar equals the raw one.
cutEnd: when > 0 bars after it and segments starting at or after it are ignored 截取的最大结束时间
limit: when > 0 only the last limit bars are returned 返回数量

Prices are open, high, low and close; volumes are volume and buy volume. Quote (turnover) is money and unchanged.
*/
func ApplyAdj(adjs []*AdjInfo, klines []*banexg.Kline, adj int, cutEnd int64, limit int) []*banexg.Kline {
	// When adjs is empty, it should not be returned directly, as klines may need to be trimmed
	// adjs为空时不应直接返回，因klines可能需要裁剪
	if len(klines) == 0 {
		return klines
	}
	if cutEnd > 0 {
		// Ignore K-lines with tails outside the range
		// 忽略尾部超出范围的K线
		match := false
		for i := len(klines) - 1; i >= 0; i-- {
			if klines[i].Time <= cutEnd {
				klines = klines[:i+1]
				match = true
				break
			}
		}
		if !match {
			return klines
		}
	}
	if limit > 0 && len(klines) > limit {
		klines = klines[len(klines)-limit:]
	}
	if adj != core.AdjFront && adj != core.AdjBehind {
		return klines
	}
	endMS := cutEnd
	if endMS == 0 {
		endMS = klines[len(klines)-1].Time + 1000
	}
	points := make([]AdjPoint, 0, len(adjs))
	for _, seg := range adjs {
		if seg != nil && seg.StartMS < endMS {
			points = append(points, AdjPoint{StartMS: seg.StartMS, Factor: seg.Factor, Share: seg.Share})
		}
	}
	if len(points) == 0 {
		return klines
	}
	line := NewFactorLine(0, points)
	anchorMS := klines[len(klines)-1].Time
	result := make([]*banexg.Kline, 0, len(klines))
	segIdx := -2
	var price, volume float64
	for _, k := range klines {
		if idx := line.index(k.Time); idx != segIdx {
			segIdx = idx
			price, volume = line.Ratios(adj, k.Time, anchorMS)
		}
		result = append(result, scaleKline(k, price, volume))
	}
	return result
}

// scaleKline returns bar with prices times price and volumes times volume: bar itself when both are 1.
func scaleKline(bar *banexg.Kline, price, volume float64) *banexg.Kline {
	if price == 1 && volume == 1 {
		return bar
	}
	k := bar.Clone()
	k.Open *= price
	k.High *= price
	k.Low *= price
	k.Close *= price
	k.Volume *= volume
	k.BuyVolume *= volume
	return k
}

/*
BulkDownOHLCV
Batch simultaneous download of K-line
批量同时下载K线
*/
func BulkDownOHLCV(exchange banexg.BanExchange, exsList map[int32]*Instrument, timeFrame string, startMS, endMS int64, limit int, prg utils.PrgCB) *errs.Error {
	return BulkDownOHLCVWithOptions(exchange, exsList, timeFrame, startMS, endMS, limit, prg,
		LegacyKlineRuntimeOptions())
}

// BulkDownOHLCVWithOptions downloads each symbol using the supplied runtime
// policy and storage owner. It is safe for concurrent runtimes because every
// worker derives its query handle from options.Storage.
func BulkDownOHLCVWithOptions(exchange banexg.BanExchange, exsList map[int32]*Instrument, timeFrame string,
	startMS, endMS int64, limit int, prg utils.PrgCB, options KlineRuntimeOptions) *errs.Error {
	if err := validateKlineRuntimeOptions(options); err != nil {
		return err
	}
	if !options.allowDownload() {
		return klineDownloadDisabledError("BulkDownOHLCV")
	}
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	startMS, endMS = bulkBarWindow(exsList, tfMSecs, startMS, endMS, limit, options.nowMS())
	if _, err := GetDownTF(timeFrame); err != nil {
		return err
	}
	barNum := int((endMS - startMS) / tfMSecs)
	var pBar *utils.PrgBar
	if barNum*len(exsList) > 99000 || len(exsList) > 10 || prg != nil {
		log.Info("bulk down", zap.String("timeframe", timeFrame), zap.Int("pairs", len(exsList)),
			zap.Time("start", time.UnixMilli(startMS)), zap.Time("end", time.UnixMilli(endMS)), zap.Int("len", barNum))
		pBar = utils.NewPrgBar(len(exsList)*core.StepTotal, "BulkDown")
		defer pBar.Close()
		if prg != nil {
			pBar.PrgCbs = append(pBar.PrgCbs, prg)
		}
	}
	sidList := utils.KeysOfMap(exsList)
	err := utils.ParallelRun(sidList, options.concurrency(), func(_ int, i int32) *errs.Error {
		exs, _ := exsList[i]
		downTF, tfErr := GetDownTFFor(exs, timeFrame)
		if tfErr != nil {
			return tfErr
		}
		_, dlErr := downOHLCV2DBRangeWithOptions(nil, exchange, exs, downTF, startMS, endMS, 2, pBar,
			shouldUseOHLCVArchive(timeFrame), options)
		return contextualKlineOperationError("download", exs.Symbol, timeFrame, startMS, endMS, 0, dlErr)
	})
	return contextualKlineOperationError("bulk download", fmt.Sprintf("%d pairs", len(exsList)), timeFrame, startMS, endMS, 0, err)
}

// RepairKlineRangesWithQueries rebuilds range metadata using the caller's
// storage-bound query handle. It never falls back to the legacy database.
func RepairKlineRangesWithQueries(sess *Queries, exsList map[int32]*Instrument, timeFrames []string, startMS, endMS int64) *errs.Error {
	if sess == nil {
		return errs.NewMsg(core.ErrDbConnFail, "repair queries are required")
	}
	for _, timeFrame := range timeFrames {
		storageTF, storageErr := repairKlineStorageTimeframe(timeFrame)
		if storageErr != nil {
			return storageErr
		}
		tfMSecs := int64(utils2.TFToSecs(storageTF) * 1000)
		if tfMSecs <= 0 {
			return errs.NewMsg(errs.CodeParamInvalid, "invalid timeframe: %s", timeFrame)
		}
		for _, exs := range exsList {
			start, stop := repairKlineWindow(exs, startMS, endMS, tfMSecs)
			if start >= stop {
				continue
			}
			if err := sess.repairKlineRangeFromPhysical(exs.ID, storageTF, start, stop); err != nil {
				return contextualKlineOperationError("repair", exs.Symbol, storageTF, start, stop, 0, err)
			}
		}
	}
	return nil
}

// repairKlineStorageTimeframe maps a requested consumer timeframe to the
// table that physically stores its bars.  Unconfigured periods such as 4h
// are read by aggregating their download timeframe (1h), so their metadata
// must be rebuilt against that table rather than a table of the unstored timeframe.
// Explicit configured aggregates retain their own physical table.
func repairKlineStorageTimeframe(timeFrame string) (string, *errs.Error) {
	if _, configuredAggregate := aggMap[timeFrame]; configuredAggregate {
		return timeFrame, nil
	}
	return GetDownTF(timeFrame)
}

func repairKlineWindow(exs *Instrument, startMS, endMS, tfMSecs int64) (int64, int64) {
	startMS = exs.GetValidStart(startMS)
	startMS = ((startMS + tfMSecs - 1) / tfMSecs) * tfMSecs
	endMS = (endMS / tfMSecs) * tfMSecs
	return startMS, endMS
}

/*
FastBulkOHLCV
Quickly obtain K-lines in bulk. Download all the required currencies first, then perform batch queries and group returns.
Suitable for situations where there are multiple currencies, the required start and end times are consistent, and most of them have already been downloaded.
For combination varieties, return the unweighted candlestick and the weighting factor, and call ApplyAdj for weighting as needed
快速批量获取K线。先下载所有需要的币种，然后批量查询再分组返回。

	适用于币种较多，且需要的开始结束时间一致，且大部分已下载的情况。
	对于组合品种，返回未复权的K线，和复权因子，自行根据需要调用ApplyAdj复权
*/
func FastBulkOHLCV(exchange banexg.BanExchange, symbols []string, timeFrame string,
	startMS, endMS int64, limit int, handler func(string, string, []*banexg.Kline, []*AdjInfo)) *errs.Error {
	return FastBulkOHLCVWithSymbolStateAndOptions(nil, exchange, symbols, timeFrame, startMS, endMS, limit, handler,
		LegacyKlineRuntimeOptions())
}

// FastBulkOHLCVWithSymbolState keeps low-frequency symbol resolution and
// listing-date updates on the supplied state. Row delivery is unchanged.
func FastBulkOHLCVWithSymbolState(state *Catalog, exchange banexg.BanExchange, symbols []string, timeFrame string,
	startMS, endMS int64, limit int, handler func(string, string, []*banexg.Kline, []*AdjInfo)) *errs.Error {
	return FastBulkOHLCVWithSymbolStateAndOptions(state, exchange, symbols, timeFrame, startMS, endMS, limit, handler,
		LegacyKlineRuntimeOptions())
}

// FastBulkOHLCVWithSymbolStateAndOptions is the explicit-runtime counterpart
// to FastBulkOHLCVWithSymbolState. It keeps symbol resolution, listing-date
// updates, download policy, and query retries on the supplied state.
func FastBulkOHLCVWithSymbolStateAndOptions(state *Catalog, exchange banexg.BanExchange, symbols []string, timeFrame string,
	startMS, endMS int64, limit int, handler func(string, string, []*banexg.Kline, []*AdjInfo), options KlineRuntimeOptions) *errs.Error {
	if err := validateKlineRuntimeOptions(options); err != nil {
		return err
	}
	canDownload := options.allowDownload()
	// Without download a plain (non-strict) backtest reads whatever the library holds; a strict replay
	// (bt_strict + bt_no_kline_download) additionally needs the historical coverage it is audited against.
	if !canDownload && options.StrictReplay && !options.strictHistoricalReplay() {
		return klineDownloadDisabledError("FastBulkOHLCV")
	}
	var exsMap, err = MapExSymbolsWithSymbolState(state, exchange, symbols)
	if len(exsMap) == 0 {
		return err
	}
	if err != nil {
		log.Error("resolve pairs fail", zap.String("err", err.Short()))
	}
	if canDownload {
		var sess *Queries
		var conn *pgxpool.Conn
		var connErr *errs.Error
		if options.Storage != nil {
			sess, conn, connErr = options.Storage.Conn(nil)
		} else if state != nil {
			sess, conn, connErr = state.Conn(nil)
		} else {
			sess, conn, connErr = Conn(nil)
		}
		if connErr != nil {
			return connErr
		}
		sess = sess.WithSeriesCatalog(state).WithExchange(exchange).WithKlineRuntimeOptions(options)
		err = EnsureListDatesWithStateAndOptions(sess, state, exchange, exsMap, nil, options)
		conn.Release()
		if err != nil {
			return err
		}
	}
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	queryStartMS, queryEndMS := bulkBarWindow(exsMap, tfMSecs, startMS, endMS, limit, options.nowMS())
	if canDownload && exchange.HasApi(banexg.ApiFetchOHLCV, exchange.Info().MarketType) {
		retErr := BulkDownOHLCVWithOptions(exchange, exsMap, timeFrame, startMS, endMS, limit, nil, options)
		if retErr != nil {
			return retErr
		}
	}
	if handler == nil {
		return nil
	}
	itemNum := (queryEndMS - queryStartMS) / tfMSecs
	leftArr := make([]int32, 0, len(exsMap))
	rawMap := make(map[int32]*Instrument)
	if itemNum < int64(core.KBatchSize) {
		for sid, exs := range exsMap {
			if exs.Combined {
				leftArr = append(leftArr, sid)
			} else {
				rawMap[sid] = exs
			}
		}
	} else {
		leftArr = utils.KeysOfMap(exsMap)
	}

	type fastBulkResult struct {
		symbol string
		klines []*banexg.Kline
		adjs   []*AdjInfo
	}
	results := make([]fastBulkResult, 0, len(exsMap))
	const maxFastBulkQueryRetries = 3
	for retry := 0; retry < maxFastBulkQueryRetries; retry++ {
		results = results[:0]
		var sess *Queries
		var conn *pgxpool.Conn
		var connErr *errs.Error
		if options.Storage != nil {
			sess, conn, connErr = options.Storage.Conn(nil)
		} else if state != nil {
			sess, conn, connErr = state.Conn(nil)
		} else {
			sess, conn, connErr = Conn(nil)
		}
		if connErr != nil {
			err = connErr
		} else {
			sess = sess.WithSeriesCatalog(state).WithExchange(exchange).WithKlineRuntimeOptions(options)
			err = nil
			if len(rawMap) > 0 {
				bulkHandler := func(sid int32, klines []*banexg.Kline) {
					exs, ok := exsMap[sid]
					if !ok {
						return
					}
					results = append(results, fastBulkResult{symbol: exs.Symbol, klines: klines})
				}
				err = sess.QueryOHLCVBatch(rawMap, timeFrame, queryStartMS, queryEndMS, 0, bulkHandler)
			}
			// 单个数量过多，逐个查询
			if err == nil {
				for _, sid := range leftArr {
					exs := exsMap[sid]
					adjs, klines, queryErr := sess.GetOHLCV(exs, timeFrame, queryStartMS, queryEndMS, 0, false)
					if queryErr != nil {
						err = queryErr
						break
					}
					results = append(results, fastBulkResult{symbol: exs.Symbol, klines: klines, adjs: adjs})
				}
			}
			conn.Release()
		}
		if err == nil {
			for _, result := range results {
				deliverFastBulkOHLCV(handler, result.symbol, timeFrame, result.klines, result.adjs)
			}
			return nil
		}
		if err.Code != core.ErrDbConnFail || retry == maxFastBulkQueryRetries-1 {
			return err
		}
		log.Warn("retry fast bulk kline query after transient db connection failure",
			zap.String("tf", timeFrame), zap.Int("attempt", retry+1), zap.Error(err))
		if !options.sleep(time.Second * time.Duration(retry+1)) {
			return errs.NewMsg(core.ErrRunTime, "fast bulk kline query interrupted")
		}
	}
	return err
}

func deliverFastBulkOHLCV(handler func(string, string, []*banexg.Kline, []*AdjInfo), symbol, timeframe string,
	rows []*banexg.Kline, adjs []*AdjInfo,
) {
	handler(symbol, timeframe, rows, adjs)
}

func allowImplicitKlineDownload() bool {
	return currentDefaultRun().Mode != core.RunModeBackTest || !DefaultConfig().BTNoKlineDownload
}

func klineDownloadDisabledError(operation string) *errs.Error {
	return errs.NewMsg(errs.CodeNotSupport, "%s: K-line download is disabled for strict backtests", operation)
}

// MapExSymbolsWithSymbolState resolves symbols through the given catalog; a
// nil state resolves nothing.
func MapExSymbolsWithSymbolState(state *Catalog, exchange banexg.BanExchange, symbols []string) (map[int32]*Instrument, *errs.Error) {
	var exsMap = make(map[int32]*Instrument)
	var fails = make(map[string]*errs.Error)
	for _, pair := range symbols {
		var exs *Instrument
		var err *errs.Error
		exs, err = state.ResolveExchange(exchange, pair)
		if err != nil {
			fails[pair] = err
		} else {
			exsMap[exs.ID] = exs
		}
	}
	var lastCode int
	var codeMap = make(map[string][]string)
	for pair, err := range fails {
		lastCode = err.Code
		code := err.CodeName()
		codeMap[code] = append(codeMap[code], pair)
	}
	var b strings.Builder
	for code, names := range codeMap {
		b.WriteString(fmt.Sprintf("%s: %s\n", code, strings.Join(names, ", ")))
	}
	var err *errs.Error
	if lastCode != 0 {
		err = errs.NewMsg(lastCode, "fail pairs: \n%s", b.String())
	}
	return exsMap, err
}

func parseDownArgs(tfMSecs int64, startMS, endMS int64, limit int, withUnFinish bool) (int64, int64) {
	return parseDownArgsAt(tfMSecs, startMS, endMS, limit, withUnFinish, btime.UTCStamp())
}

// bulkBarWindow is the one time window a bulk request reads for all its instruments: the union of each
// instrument's own window, so that a limit reaches back far enough for the instrument whose calendar has the
// fewest trading bars. With round-the-clock instruments only it is parseDownArgsAt.
func bulkBarWindow(exsMap map[int32]*Instrument, tfMSecs, startMS, endMS int64, limit int, nowMS int64) (int64, int64) {
	resStart, resEnd := parseDownArgsAt(tfMSecs, startMS, endMS, limit, false, nowMS)
	for _, exs := range exsMap {
		cal := exs.Calendar()
		if cal.Full() {
			continue
		}
		s, e := parseDownArgsCal(cal, tfMSecs, startMS, endMS, limit, false, nowMS)
		resStart, resEnd = min(resStart, s), max(resEnd, e)
	}
	return resStart, resEnd
}

func parseDownArgsAt(tfMSecs int64, startMS, endMS int64, limit int, withUnFinish bool, nowMS int64) (int64, int64) {
	return parseDownArgsCal(calendar.FullDay, tfMSecs, startMS, endMS, limit, withUnFinish, nowMS)
}

// parseDownArgsCal turns a (start, end, limit) request into the range of bar labels [start, end) it reads on
// the instrument's calendar: start moves up to the first bar that begins at or after it, end is the label of
// the bar that is open at end (one bar later with withUnFinish when that bar has begun), and a limit counts
// trading bars forward from start or back from end.
func parseDownArgsCal(cal *calendar.Calendar, tfMSecs int64, startMS, endMS int64, limit int, withUnFinish bool, nowMS int64) (int64, int64) {
	if startMS > 0 && startMS != core.MSMinStamp {
		startMS = cal.FirstBar(tfMSecs, startMS)
		if limit > 0 && endMS == 0 {
			endMS = cal.BarsAhead(tfMSecs, startMS, limit)
		}
	}
	if endMS == 0 {
		endMS = nowMS
	}
	alignEndMS := cal.Align(tfMSecs, endMS)
	if withUnFinish {
		if cal.Full() {
			if endMS%tfMSecs > 0 {
				alignEndMS += tfMSecs
			}
		} else if alignEndMS < endMS {
			alignEndMS = cal.NextBar(tfMSecs, alignEndMS)
		}
	}
	endMS = alignEndMS
	if startMS == 0 && limit > 0 {
		startMS = cal.BarsBack(tfMSecs, endMS, limit)
	}
	return startMS, endMS
}

func (q *Queries) DelKData(exsList []*Instrument, tfList []string, startMS, endMS int64) *errs.Error {
	delSids := make(map[int32]bool, len(exsList))
	for _, exs := range exsList {
		delSids[exs.ID] = true
	}
	for _, tf := range tfList {
		for _, exs := range exsList {
			if err := q.DelKInfo(exs.ID, tf); err != nil {
				return err
			}
			if err := q.delBarEnrichGaps(context.Background(), exs, tf); err != nil {
				return err
			}
			if endMS == 0 {
				if err := q.DelKLineUn(exs.ID, tf); err != nil {
					return err
				}
			}
		}
	}
	for _, tf := range tfList {
		err := q.DelKLines(tf, delSids)
		if err != nil {
			return err
		}
	}
	for _, exs := range exsList {
		if err := q.DelFactors(exs.ID, startMS, endMS); err != nil {
			return err
		}
		if _, err := q.PurgeCorpActions(context.Background(), exs.ID, startMS, endMS); err != nil {
			return err
		}
	}
	return nil
}

// adjSyncEveryMS bounds how often a download refreshes the adjustment data of one instrument: venues publish
// corporate actions a few times a day at most, bars are downloaded every bar.
const adjSyncEveryMS = int64(6 * 3600 * 1000)

type adjSyncKey struct {
	storage *Storage
	sid     int32
}

var adjSyncSeen sync.Map // adjSyncKey -> int64 (ms of the last attempt)

// syncAdjustmentsAfterDownload runs SyncAdjustments for an instrument whose venue serves corporate actions or
// adjustment factors (capability, never a venue name). Best effort: bars are stored raw and are complete
// without it, a failure is logged and retried by a later download. Instruments of other venues cost one
// capability check.
func syncAdjustmentsAfterDownload(ctx context.Context, sess *Queries, exchange banexg.BanExchange, exs *Instrument, nowMS int64) {
	// New contract bars extend the roll tables of the product's continuous instruments (roll_sync.go).
	syncRollsAfterDownload(ctx, sess, exs, nowMS)
	if exs == nil || exs.ID <= 0 || exs.Combined {
		return
	}
	if !exg.Supports[banexg.CorpActionFetcher](exchange) && !exg.Supports[banexg.AdjFactorFetcher](exchange) {
		return
	}
	key := adjSyncKey{storage: sess.Storage(), sid: exs.ID}
	if last, ok := adjSyncSeen.Load(key); ok && nowMS-last.(int64) < adjSyncEveryMS && nowMS >= last.(int64) {
		return
	}
	adjSyncSeen.Store(key, nowMS)
	res, err := SyncAdjustments(ctx, sess, exchange, exs, nowMS)
	if err != nil {
		adjSyncSeen.Delete(key)
		log.Warn("sync adjustments fail", zap.String("symbol", exs.Symbol), zap.Int32("sid", exs.ID), zap.String("err", err.Short()))
		return
	}
	if res != nil && res.Factors != nil && len(res.Factors.Added) > 0 {
		log.Info("adjustment factors extended", zap.String("symbol", exs.Symbol), zap.Int32("sid", exs.ID),
			zap.Int("added", len(res.Factors.Added)), zap.String("source", res.Factors.Source))
	}
}
