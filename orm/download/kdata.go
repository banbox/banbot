package download

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/lock"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/colls"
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
// FetchApiOHLCVWithOptions is the explicit-runtime counterpart to
// FetchApiOHLCV. It does not inspect process-wide mode or network flags.
func FetchApiOHLCVWithOptions(ctx context.Context, exchange banexg.Venue, pair, timeFrame string,
	startMS, endMS int64, out chan []*banexg.Kline, options storage.KlineRuntimeOptions,
) *errs.Error {
	return fetchApiOHLCVWithOptions(ctx, exchange, pair, timeFrame, startMS, endMS, out, true, options)
}

func fetchApiOHLCVWithOptions(ctx context.Context, exchange banexg.Venue, pair, timeFrame string, startMS, endMS int64,
	out chan []*banexg.Kline, useArchive bool, options storage.KlineRuntimeOptions,
) *errs.Error {
	return fetchApiOHLCVWithMarketOptions(ctx, exchange, pair, "", timeFrame, startMS, endMS, out, useArchive, options, nil, nil, nil)
}

func fetchApiOHLCVWithMarketOptions(ctx context.Context, exchange banexg.Venue, pair, marketType, timeFrame string, startMS, endMS int64,
	out chan []*banexg.Kline, useArchive bool, options storage.KlineRuntimeOptions, cal *calendar.Calendar, onUnfetched func(orm.MSRange),
	onAPIFail func(reached int64),
) *errs.Error {
	// onUnfetched (optional) is told the ranges of an archive gap whose API request failed. onAPIFail (optional) is
	// told where the returned error left off when it is the failure of an API request outside an archive gap: the
	// bars before reached were sent to out.
	// cal is the instrument's calendar (nil: around the clock). On a session calendar the bars sent to out are
	// labelled as calendar.Bucket labels them: vendor daily bars keyed by date are mapped onto the trading day's
	// local midnight, and only bars labelled inside [startMS, endMS) that are closed are kept.
	if err := storage.ValidateKlineRuntimeOptions(options); err != nil {
		return err
	}
	if !options.AllowDownload() {
		return orm.KlineDownloadDisabledError("FetchApiOHLCV")
	}
	if options.NetDisable {
		return nil
	}
	plan, ok := planKlineFetch(exchange, marketType, timeFrame, startMS, endMS, useArchive, options.DownloadNow(), cal)
	if !ok {
		return nil
	}
	if plan.archiveEnd > plan.curSince {
		var err *errs.Error
		if plan.curSince, ok, err = fetchArchiveBars(ctx, exchange, pair, timeFrame, plan, out, cal, onUnfetched); err != nil || !ok {
			return err
		}
	}
	reached, err := fetchBarBatches(ctx, exchange, pair, marketType, timeFrame, plan, out, cal)
	if err != nil && onAPIFail != nil {
		onAPIFail(reached)
	}
	return err
}

// klineFetchPlan is the request grid of a venue download: the aligned window [startMS, endMS), the request size,
// where the next request starts (curSince) and how far the archive may serve (archiveEnd, 0: not at all).
type klineFetchPlan struct {
	startMS, endMS int64
	tfMSecs        int64
	batchSize      int64
	curSince       int64
	archiveEnd     int64
	sessionDaily   bool
	crossMarket    bool
	clip           bool // send only bars inside [curSince, endMS): a gap inside bars already delivered
}

// planKlineFetch derives the request grid of a download of [startMS, endMS) at runtime clock nowMS; ok=false when
// the window holds no closed bar. A reversed window is swapped. Pure (the exchange is only asked for its market type).
func planKlineFetch(exchange banexg.Venue, marketType, timeFrame string, startMS, endMS int64, useArchive bool, nowMS int64,
	cal *calendar.Calendar) (plan klineFetchPlan, ok bool) {
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	if startMS < 1000000000000 {
		panic(fmt.Sprintf("startMS should be milli seconds, cur: %v", startMS))
	}
	if startMS > endMS {
		startMS, endMS = endMS, startMS
	}
	// 交易所返回的最后一个可能是未完成bar，需要过滤掉
	endMS = cal.Bind(tfMSecs).Align(min(endMS, nowMS))
	// The request size is counted on the fixed-length grid: an upper bound for a session calendar.
	fetchNum := int((endMS - startMS) / tfMSecs)
	if fetchNum <= 0 {
		return plan, false
	}
	plan = klineFetchPlan{startMS: startMS, endMS: endMS, tfMSecs: tfMSecs, sessionDaily: !cal.Full() && tfMSecs >= 86_400_000}
	plan.batchSize = int64(min(core.KBatchSize, fetchNum+5))
	if plan.batchSize <= 0 {
		plan.batchSize = 1
	}
	if marketType != "" && exchange != nil {
		if info := exchange.Info(); info != nil && info.MarketType != "" && info.MarketType != marketType {
			plan.crossMarket = true
		}
	}
	plan.curSince = startMS
	if plan.sessionDaily {
		// A vendor's date key can be up to a day later than the label (UTC midnight of the date east of
		// Greenwich): ask one day earlier, the label filter below drops what is outside the range.
		plan.curSince = startMS - 86_400_000
	}
	if useArchive && !plan.crossMarket {
		archiveEnd := calendar.FullDay.Bind(tfMSecs).Align(nowMS - int64(48*time.Hour/time.Millisecond))
		plan.archiveEnd = min(archiveEnd, endMS)
	}
	return plan, true
}

// fetchArchiveBars serves the start of the window from the venue's bulk archive when it has one. It returns the
// request start after the archive part; ok=false when the consumer stopped (ctx done) or the fetch failed.
func fetchArchiveBars(ctx context.Context, exchange banexg.Venue, pair, timeFrame string, plan klineFetchPlan, out chan []*banexg.Kline,
	cal *calendar.Calendar, onUnfetched func(orm.MSRange)) (curSince int64, ok bool, err *errs.Error) {
	curSince = plan.curSince
	archive, isArchive := exchange.(banexg.OHLCVArchiveFetcher)
	if !isArchive {
		return curSince, true, nil
	}
	data, available, fetchErr := archive.FetchOHLCVArchive(ctx, pair, timeFrame, curSince, plan.archiveEnd)
	if fetchErr != nil {
		return curSince, false, contextualKlineOperationError("fetch archive", pair, timeFrame, curSince, plan.archiveEnd, 0, fetchErr)
	}
	if !available {
		return curSince, true, nil
	}
	log.Info("fetch kline from Binance Vision", zap.String("pair", pair), zap.String("tf", timeFrame),
		zap.Int64("start", curSince), zap.Int64("end", plan.archiveEnd), zap.Int("num", len(data)))
	if !sendKlineBatches(ctx, out, data, int(plan.batchSize)) {
		return curSince, false, nil
	}
	// An archive file may lack bars the venue API still serves: an archive without any bar of the window leaves it
	// all to the API, and every missing bar before, between and after the archived ones is asked there too. A quiet
	// gap is only one the API answered: the archive alone proves nothing about a missing bar.
	if len(data) == 0 {
		return curSince, true, nil
	}
	if cal == nil || cal.Full() {
		next := curSince
		for i := 0; i <= len(data); i++ {
			stop := plan.archiveEnd
			if i < len(data) {
				stop = data[i].Time
			}
			if stop-next >= plan.tfMSecs {
				gap := plan
				gap.curSince, gap.endMS, gap.clip = next, stop, true
				reached, gapErr := fetchBarBatches(ctx, exchange, pair, "", timeFrame, gap, out, cal)
				if gapErr != nil {
					if ctx.Err() != nil {
						return curSince, false, gapErr
					}
					// e.g. a delisted contract: publish the archive, the rest of the gap stays uncovered
					log.Warn("fetch of an archive gap failed", zap.String("pair", pair), zap.String("tf", timeFrame),
						zap.Int64("start", reached), zap.Int64("end", stop), zap.String("err", gapErr.Short()))
					if onUnfetched != nil {
						onUnfetched(orm.MSRange{Start: reached, Stop: stop})
					}
				}
			}
			if i < len(data) {
				next = max(next, data[i].Time+plan.tfMSecs)
			}
		}
	}
	return plan.archiveEnd, true, nil
}

// fetchBarBatches pages through the window with the venue's OHLCV API and sends the bars to out. reached is where
// the next request would have started: on an error, the range from there on was not fetched.
func fetchBarBatches(ctx context.Context, exchange banexg.Venue, pair, marketType, timeFrame string, plan klineFetchPlan,
	out chan []*banexg.Kline, cal *calendar.Calendar) (reached int64, err *errs.Error) {
	curSince, endMS, tfMSecs, batchSize := plan.curSince, plan.endMS, plan.tfMSecs, plan.batchSize
	fetcher, fetchErr := exgvenue.Require[banexg.OHLCVFetcher](exchange)
	if fetchErr != nil {
		return curSince, contextualKlineOperationError("fetch", pair, timeFrame, curSince, 0, 0, fetchErr)
	}
	for curSince < endMS {
		if err := ctx.Err(); err != nil {
			return curSince, errs.New(errs.CodeRunTime, err)
		}
		leftNum := (endMS - curSince) / tfMSecs
		if leftNum <= 0 {
			break
		}
		curSize := int(min(batchSize, leftNum))
		params := map[string]interface{}{
			banexg.ParamDebug: DebugDownKLine,
		}
		if plan.crossMarket {
			params[banexg.ParamMarket] = marketType
		}
		data, err := fetcher.FetchOHLCV(pair, timeFrame, curSince, curSize, params)
		if err != nil {
			return curSince, contextualKlineOperationError("fetch", pair, timeFrame, curSince, 0, curSize, err)
		}
		if err := ctx.Err(); err != nil {
			return curSince, errs.New(errs.CodeRunTime, err)
		}
		retSize := len(data)
		lastRawMS := int64(0)
		if retSize > 0 {
			lastRawMS = data[retSize-1].Time
		}
		if !cal.Full() {
			data = sessionBars(cal, tfMSecs, data, plan.startMS, endMS)
		}
		log.Debug("fetch kline", zap.String("pair", pair), zap.String("tf", timeFrame), zap.Int("curSize", curSize), zap.Int64("since", curSince),
			zap.Int("rawSize", retSize), zap.Int("saveSize", len(data)))
		send := data
		if plan.clip {
			send = slices.DeleteFunc(slices.Clone(data), func(k *banexg.Kline) bool { return k.Time < plan.curSince || k.Time >= endMS })
		}
		if !sendKlineBatches(ctx, out, send, int(batchSize)) {
			return curSince, nil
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
	return curSince, nil
}

// downloadMarketType is the venue market type a download request of an instrument names: the type of the market
// the catalog binds it to, "" (the venue's default) when no market is bound or the market does not set one.
func (q Store) downloadMarketType(exs *orm.Instrument) string {
	if catalog.On(q.Queries).CatalogState() == nil {
		return ""
	}
	if market := catalog.On(q.Queries).CatalogState().MarketOf(exs); market != nil {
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
	wrapped := errs.NewFull(opErr.Code, opErr, "%s", context)
	wrapped.Data = opErr.Data // a rate limit's Retry-After
	return wrapped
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
/*
DownOHLCV2DB
Download K-line to database with the runtime options bound to q. This method should be called in a transaction, otherwise there will be errors in querying and updating related data.
下载K线到数据库，使用q绑定的运行时选项；应在事务中调用此方法，否则查询更新相关数据会有错误
*/
func (q Store) DownOHLCV2DB(exchange banexg.Venue, exs *orm.Instrument, timeFrame string, startMS, endMS int64,
	pBar *cliui.PrgBar) (int, *errs.Error) {
	return q.DownOHLCV2DBForRequestedTF(exchange, exs, timeFrame, timeFrame, startMS, endMS, pBar)
}

// DownOHLCV2DBForRequestedTF downloads storageTimeFrame for requestedTimeFrame with the runtime options bound to
// q. A derived 4h+ series is stored as 1h/1d, but must still use the Binance API.
func (q Store) DownOHLCV2DBForRequestedTF(exchange banexg.Venue, exs *orm.Instrument,
	storageTimeFrame, requestedTimeFrame string, startMS, endMS int64, pBar *cliui.PrgBar,
) (int, *errs.Error) {
	options, err := q.RequireKlineRuntimeOptions()
	if err != nil {
		return 0, err
	}
	return q.DownOHLCV2DBForRequestedTFWithOptions(exchange, exs, storageTimeFrame, requestedTimeFrame,
		startMS, endMS, pBar, options)
}

// DownOHLCV2DBForRequestedTFWithOptions is the runtime-owned download entry.
// All mode, clock, storage, and retry policy comes from options.
func (q Store) DownOHLCV2DBForRequestedTFWithOptions(exchange banexg.Venue, exs *orm.Instrument,
	storageTimeFrame, requestedTimeFrame string, startMS, endMS int64, pBar *cliui.PrgBar,
	options storage.KlineRuntimeOptions,
) (int, *errs.Error) {
	if err := storage.ValidateKlineRuntimeOptions(options); err != nil {
		return 0, err
	}
	if !options.AllowDownload() {
		return 0, orm.KlineDownloadDisabledError("DownOHLCV2DB")
	}
	if requestedTimeFrame == "" {
		requestedTimeFrame = storageTimeFrame
	}
	return q.downOHLCV2DBWithOptions(exchange, exs, storageTimeFrame, requestedTimeFrame,
		startMS, endMS, 2, pBar, options)
}

func (q Store) downOHLCV2DBWithOptions(exchange banexg.Venue, exs *orm.Instrument, storageTimeFrame, requestedTimeFrame string,
	startMS, endMS int64, retry int, pBar *cliui.PrgBar, options storage.KlineRuntimeOptions,
) (int, *errs.Error) {
	if err := storage.ValidateKlineRuntimeOptions(options); err != nil {
		return 0, err
	}
	startMS, endMS = validKlineDownloadRange(exs, startMS, endMS)
	return downOHLCV2DBRangeWithOptions(q.Queries, exchange, exs, storageTimeFrame, startMS, endMS, retry, pBar,
		shouldUseOHLCVArchive(requestedTimeFrame), options)
}

func shouldUseOHLCVArchive(requestedTimeFrame string) bool {
	secs, err := utils2.TFToSecSafe(requestedTimeFrame)
	return err == nil && secs > 0 && secs < 4*utils2.SecsHour
}

func validKlineDownloadRange(exs *orm.Instrument, startMS, endMS int64) (int64, int64) {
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
func downOHLCV2DBRangeWithOptions(sess *storage.Queries, exchange banexg.Venue, exs *orm.Instrument, timeFrame string, startMS, endMS int64,
	retry int, pBar *cliui.PrgBar, useArchive bool, options storage.KlineRuntimeOptions) (int, *errs.Error) {
	if err := storage.ValidateKlineRuntimeOptions(options); err != nil {
		return 0, err
	}
	taskCtx := downloadContext(options)
	if err := taskCtx.Err(); err != nil {
		return 0, errs.New(errs.CodeRunTime, err)
	}
	startMS, endMS = validKlineDownloadRange(exs, startMS, endMS)
	if startMS >= endMS || exs.Combined || options.NetDisable {
		skipProgress(pBar)
		return 0, nil
	}
	run, releaseConn, err := openDownloadRun(taskCtx, sess, exchange, exs, timeFrame, startMS, endMS, useArchive, options, pBar)
	if releaseConn != nil {
		defer releaseConn()
	}
	if err != nil {
		return 0, err
	}

	// Bars stored earlier without their reference columns are retried on every download of the instrument
	// (every stored timeframe), also when the requested bar range is already covered. A failure keeps the gap
	// and is reported once.
	enrichWarned := retryBarEnrichGapsOnDownload(taskCtx, run.sess, run.exchange, exs)

	missing, err := run.missingRanges()
	if err != nil {
		return 0, err
	}
	if len(missing) == 0 {
		skipProgress(pBar)
		return 0, nil
	}
	if run.holes, err = run.recordedHoleRanges(); err != nil {
		return 0, err
	}
	if err := taskCtx.Err(); err != nil {
		return 0, errs.New(errs.CodeRunTime, err)
	}

	plan := planDownloadJobs(missing, utils2.TFToSecs(timeFrame))
	insTs, addErr := run.claimInsertJob(plan)
	if addErr != nil {
		skipProgress(pBar)
		return 0, addErr
	}
	if insTs.IsZero() {
		// Another process owns the insert job of this range: wait for it, then retry or report.
		outcome, waitErr := run.awaitPeerInsert(retry)
		if waitErr != nil {
			return 0, waitErr
		}
		if outcome == peerCovered {
			skipProgress(pBar)
			return 0, nil
		}
		return downOHLCV2DBRangeWithOptions(run.sess, run.exchange, exs, timeFrame, startMS, endMS, retry+1, pBar, useArchive, options)
	}
	marker := &insMarker{}
	defer run.closeInsertJob(marker, insTs)

	bar, closeBar := openProgress(pBar, plan.totalNum, exs.Symbol)
	defer closeBar()
	return run.fetchAndPublish(plan, bar, enrichWarned, marker)
}

// openProgress returns the progress job of a download of total bars and the func that closes it. Without a
// caller bar, only a big download (over 10000 bars) shows one of its own.
func openProgress(pBar *cliui.PrgBar, total int, symbol string) (*cliui.PrgBarJob, func()) {
	var closers []func()
	if pBar == nil && total > 10000 {
		pBar = cliui.NewPrgBar(core.StepTotal, symbol)
		closers = append(closers, pBar.Close)
	}
	var bar *cliui.PrgBarJob
	if pBar != nil {
		bar = pBar.NewJob(total)
		closers = append([]func(){bar.Done}, closers...)
	}
	return bar, func() {
		for _, c := range closers {
			c()
		}
	}
}

// skipProgress completes the progress of a download that has nothing (more) to do.
func skipProgress(pBar *cliui.PrgBar) {
	if pBar != nil {
		pBar.Add(core.StepTotal)
	}
}

// claimInsertJob registers the insert job of plan (AddInsKline). A zero timestamp means another process owns
// the job of this range.
func (r *downloadRun) claimInsertJob(plan downloadPlan) (time.Time, *errs.Error) {
	insTs, err := series.On(r.sess).AddInsKline(r.writeCtx, series.AddInsKlineParams{
		Sid:       r.exs.ID,
		Timeframe: r.timeFrame,
		StartMs:   plan.startMS,
		StopMs:    plan.stopMS,
	})
	if err != nil {
		return time.Time{}, storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return insTs, nil
}

// missingRanges are the parts of the requested range the stored coverage does not hold.
func (r *downloadRun) missingRanges() ([]orm.MSRange, *errs.Error) {
	covered, err := series.On(r.sess).GetCoveredRanges(r.taskCtx, r.exs.ID, r.exs.BarTable(r.timeFrame), r.timeFrame, r.startMS, r.endMS)
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return orm.SubtractMSRanges(orm.MSRange{Start: r.startMS, Stop: r.endMS}, covered), nil
}

// recordedHoleRanges are the parts of the requested range already recorded as having no data.
func (r *downloadRun) recordedHoleRanges() ([]orm.MSRange, *errs.Error) {
	ranges, err := series.On(r.sess).ListSRanges(r.taskCtx, r.exs.ID, r.exs.BarTable(r.timeFrame), r.timeFrame, r.startMS, r.endMS)
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	var holes []orm.MSRange
	for _, item := range ranges {
		if !item.HasData {
			holes = append(holes, orm.MSRange{Start: item.StartMs, Stop: item.StopMs})
		}
	}
	return orm.MergeMSRanges(holes), nil
}

// isRecordedHole reports whether every closed bar expected in [start, stop) is recorded as having no data.
func (r *downloadRun) isRecordedHole(start, stop int64) bool {
	cal := catalog.On(r.sess).CalendarOf(r.exs)
	tfMSecs := int64(utils2.TFToSecs(r.timeFrame) * 1000)
	stop = cal.Bind(tfMSecs).Align(min(stop, r.options.Now()))
	if start >= stop {
		return true
	}
	rest := orm.SubtractMSRanges(orm.MSRange{Start: start, Stop: stop}, r.holes)
	return len(orm.ExpectedHoles(cal, tfMSecs, rest)) == 0
}

// fetchAndPublish runs the fetch/store pipeline of an owned insert job, then makes what it stored visible and
// recorded. marker decides the fate of the job's recovery marker.
func (r *downloadRun) fetchAndPublish(plan downloadPlan, bar *cliui.PrgBarJob, enrichWarned bool, marker *insMarker) (int, *errs.Error) {
	res := r.runPipeline(plan, bar, enrichWarned)
	if res.outErr != nil {
		marker.retain()
		return res.saveNum, res.outErr
	}
	if err := r.taskCtx.Err(); err != nil {
		// Keep the recovery marker when a write may need reconciliation.
		if res.writeAttempted {
			marker.retain()
		}
		return res.saveNum, errs.New(errs.CodeRunTime, err)
	}

	curMS := r.options.DownloadNow()
	cal := catalog.On(r.sess).CalendarOf(r.exs)
	r.fetchUnfinishedBar(cal, curMS)
	outErr := r.publishDownloaded(seriesWriteOps{be: r.be, sess: r.sess, ctx: r.writeCtx}, marker, res, cal)
	if outErr == nil && res.saveNum > 0 {
		// New bars may carry an ex-date: extend the instrument's corporate actions and adjustment line.
		syncAdjustmentsAfterDownload(r.taskCtx, r.sess, r.exchange, r.exs, curMS)
	}
	return res.saveNum, outErr
}

// downloadContext is the context a download runs under: the task context the runtime binds to its options.
// Maintenance callers that bind none get an uncancellable one, as their downloads always were.
func downloadContext(options storage.KlineRuntimeOptions) context.Context {
	if options.DownloadContext != nil {
		return options.DownloadContext
	}
	return context.Background()
}

// downloadPlan is what a download of the missing ranges will do: the ranges to fetch in order, their bar count
// (progress total) and the span [startMS, stopMS) the insert job announces.
type downloadPlan struct {
	ranges   []orm.MSRange
	totalNum int
	startMS  int64
	stopMS   int64
}

// planDownloadJobs derives the download plan of the missing ranges of a timeframe of tfSecs seconds. Pure.
func planDownloadJobs(missing []orm.MSRange, tfSecs int) downloadPlan {
	plan := downloadPlan{ranges: missing}
	for _, r := range missing {
		plan.totalNum += int((r.Stop-r.Start)/1000) / tfSecs
		if plan.startMS == 0 || r.Start < plan.startMS {
			plan.startMS = r.Start
		}
		if r.Stop > plan.stopMS {
			plan.stopMS = r.Stop
		}
	}
	return plan
}

// downloadRun is the session-bound state of one download of an instrument timeframe range.
type downloadRun struct {
	taskCtx context.Context
	// writeCtx outlives the cancellation of taskCtx: writes, visibility waits and marker cleanup of a started
	// download run to completion so that the stored state stays reconcilable.
	writeCtx   context.Context
	sess       *storage.Queries
	be         series.SeriesBackend
	exchange   banexg.Venue
	exs        *orm.Instrument
	timeFrame  string
	startMS    int64
	endMS      int64
	useArchive bool
	options    storage.KlineRuntimeOptions
	holes      []orm.MSRange // recorded as empty before this download: a failed API request there is no error
}

// openDownloadRun acquires the session a download runs on and binds the caller's catalog, exchange and runtime
// options to it. releaseConn (nil: nothing to release) is returned as soon as a session was acquired, also with err.
func openDownloadRun(taskCtx context.Context, sess *storage.Queries, exchange banexg.Venue, exs *orm.Instrument, timeFrame string,
	startMS, endMS int64, useArchive bool, options storage.KlineRuntimeOptions, pBar *cliui.PrgBar,
) (*downloadRun, func(), *errs.Error) {
	var symbols *catalog.Catalog
	if sess != nil {
		symbols = catalog.On(sess).CatalogState()
		if exchange == nil {
			exchange = sess.Exchange
		}
	}
	var downBackend series.SeriesBackend
	if sess == nil {
		if options.Storage == nil {
			return nil, nil, errs.NewMsg(core.ErrDbConnFail, "K-line download requires a storage")
		}
		downBackend = series.SeriesBackendOf(options.Storage)
	} else {
		downBackend = series.On(sess).SeriesBackend()
	}
	sess, releaseConn, err := downBackend.DownloadSession(taskCtx, sess)
	if err != nil {
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return nil, nil, err
	}
	// The session may have been acquired from a pool after the caller supplied
	// its runtime dependencies. Keep both bindings on every query used below.
	if symbols != nil {
		sess = catalog.On(sess).WithSeriesCatalog(symbols)
	}
	if exchange != nil {
		sess = sess.WithExchange(exchange)
	}
	sess = sess.WithKlineRuntimeOptions(options)
	// A session without a catalog (bulk downloads) must still resolve the downloaded instrument: its bar tables,
	// calendar and listing time are looked up by sid when the coverage is recorded and coarser bars are built.
	if sess != nil && sess.SymbolByID(exs.ID) == nil {
		bound := *sess
		bound.SymbolSrc = downloadSymbols{ins: exs, rest: sess.SymbolSrc}
		sess = &bound
	}
	if sess == nil || sess.DB == nil {
		return nil, releaseConn, errs.NewMsg(core.ErrDbConnFail, "database query is not configured")
	}
	return &downloadRun{
		taskCtx: taskCtx, writeCtx: context.WithoutCancel(taskCtx), sess: sess, be: series.On(sess).SeriesBackend(),
		exchange: exchange, exs: exs, timeFrame: timeFrame, startMS: startMS, endMS: endMS, useArchive: useArchive, options: options,
	}, releaseConn, nil
}

// downloadSymbols resolves the downloaded instrument ahead of the session's own symbol source (nil: none).
type downloadSymbols struct {
	ins  *orm.Instrument
	rest orm.SymbolSource
}

func (s downloadSymbols) BySID(sid int32) *orm.Instrument {
	if sid == s.ins.ID {
		return s.ins
	}
	if s.rest == nil {
		return nil
	}
	return s.rest.BySID(sid)
}

type peerOutcome int

const (
	// peerCovered: the owner of the insert job stored the whole range.
	peerCovered peerOutcome = iota
	// peerRetry: the owner exited without covering the range, the download starts over.
	peerRetry
)

// awaitPeerInsert waits for the process owning the insert job of this range (WaitForKlineInsertCompletion): until
// the range is covered, the owner's lock is gone for the grace period, or storage.KlineInsertWaitTimeout.
func (r *downloadRun) awaitPeerInsert(retry int) (peerOutcome, *errs.Error) {
	sess, exs, timeFrame := r.sess, r.exs, r.timeFrame
	waitCtx, cancel := context.WithTimeout(r.taskCtx, storage.KlineInsertWaitTimeout)
	defer cancel()
	return awaitPeer(waitCtx, peerWait{
		poll:  storage.KlineInsertWaitPoll,
		grace: r.be.InsertGrace(sess),
		covered: func() (bool, error) {
			covered, err := series.On(sess).GetCoveredRanges(waitCtx, exs.ID, exs.BarTable(timeFrame), timeFrame, r.startMS, r.endMS)
			if err != nil {
				return false, err
			}
			return len(orm.SubtractMSRanges(orm.MSRange{Start: r.startMS, Stop: r.endMS}, covered)) == 0, nil
		},
		active: func() (bool, error) {
			return storage.KlineInsertFileLockActive(sess.InsertLockRoot(), exs.ID, timeFrame)
		},
		takeOver: func(ctx context.Context) (series.OrphanOutcome, *errs.Error) {
			return series.On(sess).RecoverOrphanIns(ctx, exs.ID, timeFrame, exs)
		},
	}, exs.ID, timeFrame, retry)
}

// peerWait is what waiting for a peer's insert job consults: whether the range is covered, whether the owner's
// lock is still held, and how an exited owner's leftover marker is taken over (Store.RecoverOrphanIns).
type peerWait struct {
	poll, grace time.Duration
	covered     func() (bool, error)
	active      func() (bool, error)
	takeOver    func(ctx context.Context) (series.OrphanOutcome, *errs.Error)
}

// awaitPeer polls w until the range is covered (peerCovered), the owner has been gone for the grace period or
// ctx ends. An owner that exited leaves its pending-insert marker behind: it is recovered here under the insert
// ownership (never while the owner is alive: the lock is the liveness proof), then the download starts over
// (peerRetry, at most KlineInsertMaxRetry times). A marker whose rows are not yet visible stays and reports a
// not-yet-visible insert (code core.ErrTimeout, retryable); a marker recovered by someone else meanwhile makes
// this wait go on.
func awaitPeer(ctx context.Context, w peerWait, sid int32, timeFrame string, retry int) (peerOutcome, *errs.Error) {
	for {
		complete, waitErr := storage.WaitForKlineInsertCompletion(ctx, w.poll, w.grace, w.covered, w.active)
		if waitErr != nil {
			if waitErr == context.DeadlineExceeded {
				return peerCovered, orm.NotVisibleTimeoutErr("wait for kline insert sid=%d tf=%s", sid, timeFrame)
			}
			return peerCovered, storage.NewDbErr(core.ErrDbReadFail, waitErr)
		}
		if complete {
			return peerCovered, nil
		}
		outcome, takeErr := w.takeOver(ctx)
		if takeErr != nil {
			return peerCovered, takeErr
		}
		switch outcome {
		case series.OrphanKept:
			return peerCovered, orm.NotVisibleTimeoutErr("kline insert sid=%d tf=%s: pending recovery, rows not yet visible", sid, timeFrame)
		case series.OrphanBusy:
			// another process or goroutine holds the ownership (it is recovering or claimed the job): wait on
			select {
			case <-ctx.Done():
				return peerCovered, orm.NotVisibleTimeoutErr("wait for kline insert sid=%d tf=%s", sid, timeFrame)
			case <-time.After(w.poll):
			}
			continue
		}
		if retry >= storage.KlineInsertMaxRetry {
			return peerCovered, errs.NewMsg(core.ErrRunTime, "kline insert owner exited without covering sid=%d tf=%s", sid, timeFrame)
		}
		return peerRetry, nil
	}
}

// insMarker decides what happens to the insert-job marker (AddInsKline) of a download when it ends: it is deleted
// unless retain was called, then ownership is released and the marker stays for recovery.
type insMarker struct{ keep bool }

func (m *insMarker) retain() { m.keep = true }

// closeInsertJob ends the insert job of this download according to marker.
func (r *downloadRun) closeInsertJob(marker *insMarker, insTs time.Time) {
	if marker.keep {
		_ = series.On(r.sess).ReleaseInsertOwnership(r.exs.ID, r.timeFrame, insTs)
		return
	}
	if err_ := series.On(r.sess).DelInsKline(r.writeCtx, r.exs.ID, r.timeFrame, insTs); err_ != nil {
		log.Warn("DelInsKline fail", zap.Int32("sid", r.exs.ID), zap.Error(err_))
	}
}

// pipelineResult is what the fetch/store pipeline of a download produced.
type pipelineResult struct {
	saveNum        int
	writeAttempted bool
	succDown       []orm.MSRange // ranges fetched completely
	runs           []orm.MSRange // runs of stored bars without a missing bar between them
	unfetched      []orm.MSRange // archive gaps the API request failed for: holes however short
	realStart      int64         // first and last stored bar time
	realEnd        int64
	outErr         *errs.Error
}

// pipeline is the state shared by the downloader and saver goroutines of one runPipeline: the first error wins
// and cancels both. The result fields have one writer each (downloader: succDown; saver: the rest) and are read
// after both goroutines finished.
type pipeline struct {
	run    *downloadRun
	ctx    context.Context
	cancel context.CancelFunc
	res    pipelineResult

	outErrMu sync.Mutex
	outErr   *errs.Error
}

func (p *pipeline) setOutErr(err *errs.Error) {
	if err == nil {
		return
	}
	p.outErrMu.Lock()
	if p.outErr == nil {
		p.outErr = err
	}
	p.outErrMu.Unlock()
}

// runPipeline fetches the planned ranges from the venue (downloader goroutine) and stores the batches through the
// session (saver goroutine: a db session is single-threaded), until both finish or one of them fails.
func (r *downloadRun) runPipeline(plan downloadPlan, bar *cliui.PrgBarJob, enrichWarned bool) pipelineResult {
	sess, exs := r.sess, r.exs
	chanDown := make(chan *core.DownRange, len(plan.ranges))
	for _, rg := range plan.ranges {
		chanDown <- &core.DownRange{Start: rg.Start, End: rg.Stop}
	}
	close(chanDown)
	chanKline := make(chan []*banexg.Kline, 1000)
	var wg sync.WaitGroup
	wg.Add(2)
	p := &pipeline{run: r}
	p.res.succDown = make([]orm.MSRange, 0, len(plan.ranges))
	// Columns no Kline member feeds (daily price limits, settlements) come from the venue's capabilities; nil
	// when the instrument's family has none or the venue cannot serve them.
	enricher := series.On(sess).NewBarBatchEnricher(r.writeCtx, r.exchange, exs, r.timeFrame, r.startMS, r.endMS, enrichWarned)
	var enrich func([]*banexg.Kline) ([]*orm.DataSeries, *errs.Error)
	if enricher != nil {
		enrich = enricher.Rows
	}
	p.ctx, p.cancel = context.WithCancel(r.taskCtx)
	defer p.cancel()

	go func() {
		defer func() {
			wg.Done()
			close(chanKline)
		}()
		p.download(chanDown, chanKline, On(sess).downloadMarketType(exs))
	}()
	go func() {
		defer wg.Done()
		p.save(chanKline, bar, enrich, catalog.On(r.sess).CalendarOf(exs))
	}()

	wg.Wait()
	series.On(sess).ConfirmBarEnrichGaps(r.writeCtx, enricher)
	p.res.outErr = p.outErr
	return p.res
}

// download is the downloader goroutine: it fetches the ranges of chanDown into chanKline.
func (p *pipeline) download(chanDown <-chan *core.DownRange, chanKline chan []*banexg.Kline, marketType string) {
	r := p.run
	for {
		select {
		case <-p.ctx.Done():
			return
		case job, ok := <-chanDown:
			if !ok {
				return
			}
			start, stop := job.Start, job.End
			if job.Reverse {
				start, stop = job.End, job.Start
			}
			var reached int64
			err := fetchApiOHLCVWithMarketOptions(p.ctx, r.exchange, r.exs.Symbol, marketType, r.timeFrame, start, stop, chanKline, r.useArchive, r.options, catalog.On(r.sess).CalendarOf(r.exs),
				func(item orm.MSRange) { p.res.unfetched = append(p.res.unfetched, item) },
				func(at int64) { reached = at })
			done := orm.MSRange{Start: min(start, stop), Stop: max(start, stop)}
			if err != nil {
				if p.ctx.Err() != nil || reached == 0 || !r.isRecordedHole(max(reached, done.Start), done.Stop) {
					p.setOutErr(err)
					p.cancel()
					return
				}
				// e.g. a delisted symbol: the range already has no data, so it just stays uncovered
				log.Warn("fetch of a recorded hole failed", zap.String("pair", r.exs.Symbol), zap.String("tf", r.timeFrame),
					zap.Int64("start", reached), zap.Int64("end", done.Stop), zap.String("err", err.Short()))
				done.Stop = max(done.Start, min(reached, done.Stop))
			}
			if p.ctx.Err() != nil {
				return
			}
			// only what the venue was asked for and could have served is recorded: anything else would read as "no
			// data" for ever
			if r.options.NetDisable {
				continue
			}
			done.Stop = min(done.Stop, catalog.On(r.sess).CalendarOf(r.exs).Bind(int64(utils2.TFToSecs(r.timeFrame)*1000)).Align(r.options.DownloadNow()))
			if done.Stop > done.Start {
				p.res.succDown = append(p.res.succDown, done)
			}
		}
	}
}

// save is the saver goroutine: it stores the batches of chanKline (through enrich when the family has reference
// columns) and tracks the stored span.
func (p *pipeline) save(chanKline <-chan []*banexg.Kline, bar *cliui.PrgBarJob, enrich func([]*banexg.Kline) ([]*orm.DataSeries, *errs.Error),
	cal *calendar.Calendar) {
	r := p.run
	grid := cal.Bind(int64(utils2.TFToSecs(r.timeFrame) * 1000))
	for {
		select {
		case <-p.ctx.Done():
			return
		case batch, ok := <-chanKline:
			if !ok {
				return
			}
			if p.ctx.Err() != nil {
				return
			}
			p.res.writeAttempted = true
			num, err := r.storeBatch(batch, enrich)
			if num > 0 && r.options.OnWriteRecords != nil && r.be.WriteCounted(err != nil) {
				r.options.OnWriteRecords(num)
			}
			if err != nil {
				p.setOutErr(err)
				p.cancel()
				return
			}
			curNum := int(num)
			if bar != nil {
				bar.Add(curNum)
			}
			p.res.saveNum += curNum
			p.res.runs = appendBarRuns(p.res.runs, grid, batch)
			if p.res.realStart == 0 || batch[0].Time < p.res.realStart {
				p.res.realStart = batch[0].Time
			}
			if last := batch[len(batch)-1].Time; last > p.res.realEnd {
				p.res.realEnd = last
			}
		}
	}
}

// appendBarRuns extends runs ([start, end) spans of bars with nothing missing between them) by the ascending bars.
func appendBarRuns(runs []orm.MSRange, grid calendar.Grid, bars []*banexg.Kline) []orm.MSRange {
	for _, k := range bars {
		end := grid.Next(k.Time)
		if n := len(runs); n > 0 && k.Time <= runs[n-1].Stop && k.Time >= runs[n-1].Start {
			runs[n-1].Stop = max(runs[n-1].Stop, end)
		} else {
			runs = append(runs, orm.MSRange{Start: k.Time, Stop: end})
		}
	}
	return runs
}

// planDownloadCoverage derives from the stored bar runs what a download records as covered: per fetched range the
// span from its first to its last bar, so that a span never claims what another range or nothing fetched. holes
// are the parts of a span where bars are expected but none came and that are too long for a quiet market
// (series.MaxQuietGapMSecs): they are recorded as empty, so the next download asks for them again.
func planDownloadCoverage(cal *calendar.Calendar, tfMSecs int64, fetched, runs []orm.MSRange) (spans, holes []orm.MSRange) {
	runs = orm.MergeMSRanges(slices.Clone(runs))
	for _, f := range fetched {
		var span orm.MSRange
		var prevStop int64
		for _, run := range runs {
			start, stop := max(run.Start, f.Start), min(run.Stop, f.Stop)
			if start >= stop {
				continue
			}
			if prevStop == 0 {
				span.Start = start
			} else if !series.IsQuietGap(cal, tfMSecs, prevStop, start) {
				holes = append(holes, orm.ExpectedHoles(cal, tfMSecs, []orm.MSRange{{Start: prevStop, Stop: start}})...)
			}
			prevStop, span.Stop = stop, stop
		}
		if prevStop > 0 {
			spans = append(spans, span)
		}
	}
	return spans, holes
}

// storeBatch inserts one batch of fetched bars and returns the accepted row count.
func (r *downloadRun) storeBatch(batch []*banexg.Kline, enrich func([]*banexg.Kline) ([]*orm.DataSeries, *errs.Error)) (int64, *errs.Error) {
	if enrich == nil {
		return series.On(r.sess).InsertKLines(r.writeCtx, r.timeFrame, r.exs.ID, batch)
	}
	// Best effort: a failed reference request stores the bars without the columns of the failed kind, after
	// their enrichment gap was recorded.
	rows, err := enrich(batch)
	if err != nil {
		return 0, err
	}
	return series.On(r.sess).Insert(r.writeCtx, series.InsertRequest{TimeFrame: r.timeFrame, Sid: r.exs.ID, Rows: rows})
}

// fetchUnfinishedBar stores the forming bar of a trading market (best effort: failures are logged).
func (r *downloadRun) fetchUnfinishedBar(cal *calendar.Calendar, curMS int64) {
	exs, timeFrame := r.exs, r.timeFrame
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	curAlignMS := cal.Bind(tfMSecs).Align(curMS)
	// Only a market that is trading has a forming bar.
	if r.endMS > curAlignMS && cal.IsOpenAt(curMS) {
		fetcher, fetchErr := exgvenue.Require[banexg.OHLCVFetcher](r.exchange)
		var data []*banexg.Kline
		if fetchErr == nil {
			data, fetchErr = fetcher.FetchOHLCV(exs.Symbol, timeFrame, curAlignMS, 1, nil)
		}
		if fetchErr != nil {
			log.Warn("fetch unfinish bar fail", zap.Error(fetchErr))
		}
		if len(data) > 0 {
			if err := series.On(r.sess).SetUnfinish(r.writeCtx, exs.ID, timeFrame, curMS, data[0]); err != nil {
				log.Warn("set unfinish fail", zap.Int32("sid", exs.ID), zap.String("tf", timeFrame), zap.Error(err))
			}
		}
	}
}

// downloadWriteOps are the writes that publish stored bars: the visibility waits of the rows (QuestDB WAL
// is write-then-read-async) and the range metadata. seriesWriteOps is the production implementation.
type downloadWriteOps interface {
	AwaitKlineTimestamp(sid int32, timeFrame string, timeMS int64) *errs.Error
	AwaitKlineCoverage(sid int32, timeFrame string, startMS, endMS int64) *errs.Error
	UpdateKRange(exs *orm.Instrument, timeFrame string, startMS, endMS int64) *errs.Error
	MarkEmpty(exs *orm.Instrument, timeFrame string, startMS, endMS int64) *errs.Error
	CoverQuietGap(exs *orm.Instrument, timeFrame string, from, to int64) *errs.Error
	UpdateBigHyper(exs *orm.Instrument, timeFrame string, fetched, written orm.MSRange) *errs.Error
}

type seriesWriteOps struct {
	be   series.SeriesBackend
	sess *storage.Queries
	ctx  context.Context
}

func (o seriesWriteOps) AwaitKlineTimestamp(sid int32, timeFrame string, timeMS int64) *errs.Error {
	return o.be.AwaitKlineTimestamp(o.ctx, o.sess, sid, timeFrame, timeMS)
}

func (o seriesWriteOps) AwaitKlineCoverage(sid int32, timeFrame string, startMS, endMS int64) *errs.Error {
	return o.be.AwaitKlineCoverage(o.ctx, o.sess, sid, timeFrame, startMS, endMS)
}

func (o seriesWriteOps) UpdateKRange(exs *orm.Instrument, timeFrame string, startMS, endMS int64) *errs.Error {
	return series.On(o.sess).UpdateKRange(o.ctx, exs, timeFrame, startMS, endMS, false, true)
}

func (o seriesWriteOps) MarkEmpty(exs *orm.Instrument, timeFrame string, startMS, endMS int64) *errs.Error {
	if err := series.On(o.sess).UpdateSRanges(o.ctx, exs.ID, exs.BarTable(timeFrame), timeFrame, startMS, endMS, false); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (o seriesWriteOps) CoverQuietGap(exs *orm.Instrument, timeFrame string, from, to int64) *errs.Error {
	return series.On(o.sess).CoverQuietGap(o.ctx, exs, timeFrame, from, to)
}

func (o seriesWriteOps) UpdateBigHyper(exs *orm.Instrument, timeFrame string, fetched, written orm.MSRange) *errs.Error {
	return series.On(o.sess).UpdateBigHyperWritten(o.ctx, exs, timeFrame, fetched, written)
}

// publishDownloaded makes what the pipeline stored visible and records it: it waits until the last stored bar is
// readable, records the stored range, waits until that range is covered, then records every fetched range. Any
// failure retains the insert-job marker (the stored rows may need reconciliation by recovery) and stops the
// chain, so a visibility timeout never clears the recovery state.
func (r *downloadRun) publishDownloaded(ops downloadWriteOps, marker *insMarker, res pipelineResult, cal *calendar.Calendar) *errs.Error {
	exs, timeFrame := r.exs, r.timeFrame
	var outErr *errs.Error
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	// per fetched range, from its first to its last stored bar
	spans, holes := planDownloadCoverage(cal, tfMSecs, res.succDown, res.runs)
	if res.saveNum > 0 {
		if waitErr := ops.AwaitKlineTimestamp(exs.ID, timeFrame, res.realEnd); waitErr != nil {
			marker.retain()
			return waitErr
		}
		// after the quiet gaps: marking them empty overrides any tolerance
		holes = append(holes, res.unfetched...)
		for _, span := range spans {
			if updErr := ops.UpdateKRange(exs, timeFrame, span.Start, span.Stop); updErr != nil {
				marker.retain()
				outErr = updErr
				break
			}
			if waitErr := ops.AwaitKlineCoverage(exs.ID, timeFrame, span.Start, span.Stop); waitErr != nil {
				marker.retain()
				outErr = waitErr
				break
			}
		}
	}
	if outErr == nil && res.saveNum > 0 {
		// minutes without a trade at the head of a fetched range: a later bar proves the venue has passed them
		for _, item := range res.succDown {
			if item.Start < res.realStart && res.realStart < item.Stop {
				if outErr = ops.CoverQuietGap(exs, timeFrame, item.Start, res.realStart); outErr != nil {
					marker.retain()
				}
				break
			}
		}
	}
	if res.saveNum == 0 {
		holes = nil
	}
	if outErr == nil {
		outErr = updateDownloadedRanges(res.succDown, func(item orm.MSRange) *errs.Error {
			// coarser bars are rebuilt only where this download stored source bars
			var written orm.MSRange
			for _, span := range spans {
				if span.Start >= item.Start && span.Stop <= item.Stop {
					written = span
					break
				}
			}
			return ops.UpdateBigHyper(exs, timeFrame, item, written)
		})
		if outErr != nil {
			marker.retain()
		}
	}
	// only now: the coarser bars at the edges of a hole are built from the span as fetched. A failed step above
	// does not skip this, or the spans already recorded would keep claiming the holes.
	for _, hole := range holes {
		if err := ops.MarkEmpty(exs, timeFrame, hole.Start, hole.Stop); err != nil {
			marker.retain()
			if outErr == nil {
				outErr = err
			}
		}
	}
	return outErr
}

// retryBarEnrichGapsOnDownload fills the pending enrichment gaps of every stored timeframe of the instrument
// (RetryBarEnrichGaps). Best effort: a failure is logged once and reported as warned=true, so that the download
// does not warn again. An instrument without gaps costs one read per enrichment kind the venue can serve.
func retryBarEnrichGapsOnDownload(ctx context.Context, sess *storage.Queries, exchange banexg.Venue, exs *orm.Instrument) (warned bool) {
	fam := exs.BarFamily()
	if !fam.NeedsEnrich() || exchange == nil || exs.ID <= 0 {
		return false
	}
	cal := catalog.On(sess).CalendarOf(exs)
	pending := map[string]bool{}
	for _, kind := range fam.EnrichKinds() {
		if series.NewBarEnricher(exchange, exs, "1d", cal).Only(kind) == nil {
			continue
		}
		tfs, err := series.On(sess).BarEnrichGapTimeframes(ctx, exs.ID, kind)
		if err != nil {
			series.WarnBarEnrich(sess.Store, "read bar enrichment gaps fail", zap.String("symbol", exs.Symbol), zap.Int32("sid", exs.ID),
				zap.String("err", err.Short()))
			return true
		}
		for _, tf := range tfs {
			pending[tf] = true
		}
	}
	for _, tf := range orm.StoredKlineTimeframes() {
		if !pending[tf] {
			continue
		}
		filled, err := series.RetryBarEnrichGaps(ctx, sess, exchange, exs, tf)
		if filled > 0 {
			log.Info("bar enrichment gap filled", zap.String("symbol", exs.Symbol), zap.Int32("sid", exs.ID),
				zap.String("tf", tf), zap.Int("bars", filled))
		}
		if err != nil {
			series.WarnBarEnrich(sess.Store, "bar enrichment retry fail, the gap is kept for the next download", zap.String("symbol", exs.Symbol),
				zap.Int32("sid", exs.ID), zap.String("tf", tf), zap.String("err", err.Short()))
			return true
		}
	}
	return false
}

func updateDownloadedRanges(ranges []orm.MSRange, update func(orm.MSRange) *errs.Error) *errs.Error {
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
/*
GetOHLCV
Get the variety K-line, if you need to rebalance, it will be automatically reweighted
获取品种K线，如需复权自动前复权

Deprecated: use GetSeries, which returns DataSeries values, instead.
*/
/*
GetOHLCV
Obtain the variety K-line, return the unweighted K-line and the weighting factor, and the caller can call ApplyAdj to re-weight
获取品种K线，返回未复权K线和复权因子，调用方可调用ApplyAdj进行复权

Deprecated: use (*Queries).GetSeries, which returns DataSeries values, instead.
*/
func (q Store) GetOHLCV(exs *orm.Instrument, timeFrame string, startMS, endMS int64, limit int, withUnFinish bool) ([]*orm.AdjInfo, []*banexg.Kline, *errs.Error) {
	adjs, rows, err := series.On(q.Queries).GetSeries(downloadContext(q.KlineRuntimeOptions()), exs, timeFrame, startMS, endMS, limit, withUnFinish)
	if err != nil {
		return nil, nil, err
	}
	klines, projectErr := series.SeriesToKLines(rows, exs)
	if projectErr != nil {
		return nil, nil, errs.New(core.ErrInvalidBars, projectErr)
	}
	return adjs, klines, nil
}

// GetAdjs returns the adjustment line of sid (GetFactorLine) as segments ascending by time, nil when the
// instrument has no factors. Factor and Share of a segment are the cumulative factors; CumFactor and VolFactor
// are the ratios of dynamic forward adjustment anchored at the runtime clock (pre: price * F(t) / F(now)). The
// last segment stops at the runtime clock. The slice is the caller's: ApplyAdj and the segment readers may
// reorder it.
func (q Store) GetAdjs(ctx context.Context, sid int32) ([]*orm.AdjInfo, *errs.Error) {
	return q.getAdjs(ctx, sid)
}

func (q Store) getAdjs(ctx context.Context, sid int32) ([]*orm.AdjInfo, *errs.Error) {
	options, err := q.RequireKlineRuntimeOptions()
	if err != nil {
		return nil, err
	}
	line, err := adjust.On(q.Queries).GetFactorLine(ctx, sid)
	if err != nil {
		return nil, err
	}
	return line.Segments(core.AdjFront, options.Now(), options.Now()), nil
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
func ApplyAdj(adjs []*orm.AdjInfo, klines []*banexg.Kline, adj int, cutEnd int64, limit int) []*banexg.Kline {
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
	points := make([]orm.AdjPoint, 0, len(adjs))
	for _, seg := range adjs {
		if seg != nil && seg.StartMS < endMS {
			points = append(points, orm.AdjPoint{StartMS: seg.StartMS, Factor: seg.Factor, Share: seg.Share})
		}
	}
	if len(points) == 0 {
		return klines
	}
	line := orm.NewFactorLine(0, points)
	anchorMS := klines[len(klines)-1].Time
	result := make([]*banexg.Kline, 0, len(klines))
	segIdx := -2
	var price, volume float64
	for _, k := range klines {
		if idx := line.Index(k.Time); idx != segIdx {
			segIdx = idx
			price, volume = line.Ratios(adj, k.Time, anchorMS)
		}
		result = append(result, orm.ScaleKline(k, price, volume))
	}
	return result
}

/*
BulkDownOHLCV
Batch simultaneous download of K-line
批量同时下载K线
*/
// BulkDownOHLCVWithOptions downloads each symbol using the supplied runtime
// policy and storage owner. It is safe for concurrent runtimes because every
// worker derives its query handle from options.Storage.
func BulkDownOHLCVWithOptions(exchange banexg.Venue, exsList map[int32]*orm.Instrument, timeFrame string,
	startMS, endMS int64, limit int, prg cliui.PrgCB, options storage.KlineRuntimeOptions) *errs.Error {
	if err := storage.ValidateKlineRuntimeOptions(options); err != nil {
		return err
	}
	if !options.AllowDownload() {
		return orm.KlineDownloadDisabledError("BulkDownOHLCV")
	}
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	startMS, endMS = bulkBarWindow(exsList, tfMSecs, startMS, endMS, limit, options.Now())
	if _, err := series.GetDownTF(timeFrame); err != nil {
		return err
	}
	barNum := int((endMS - startMS) / tfMSecs)
	var pBar *cliui.PrgBar
	if barNum*len(exsList) > 99000 || len(exsList) > 10 || prg != nil {
		log.Info("bulk down", zap.String("timeframe", timeFrame), zap.Int("pairs", len(exsList)),
			zap.Time("start", time.UnixMilli(startMS)), zap.Time("end", time.UnixMilli(endMS)), zap.Int("len", barNum))
		pBar = cliui.NewPrgBar(len(exsList)*core.StepTotal, "BulkDown")
		defer pBar.Close()
		if prg != nil {
			pBar.PrgCbs = append(pBar.PrgCbs, prg)
		}
	}
	sidList := colls.KeysOfMap(exsList)
	err := colls.ParallelRun(sidList, options.Concurrency(), func(_ int, i int32) *errs.Error {
		exs, _ := exsList[i]
		downTF, tfErr := series.GetDownTFFor(exs, timeFrame)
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
// storage-bound query handle. It never falls back to another database.
func RepairKlineRangesWithQueries(ctx context.Context, sess *storage.Queries, exsList map[int32]*orm.Instrument, timeFrames []string, startMS, endMS int64) *errs.Error {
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
			if err := series.On(sess).RepairKlineRangeFromPhysical(ctx, exs.ID, storageTF, start, stop); err != nil {
				return contextualKlineOperationError("repair", exs.Symbol, storageTF, start, stop, 0, err)
			}
		}
	}
	return nil
}

// repairKlineStorageTimeframe maps a requested consumer timeframe to the
// table that physically stores its bars.  Unconfigured periods such as 4h
// are read by aggregating a stored timeframe (1h), so their metadata
// must be rebuilt against that table rather than a table of the unstored timeframe.
// Explicit configured aggregates retain their own physical table.
func repairKlineStorageTimeframe(timeFrame string) (string, *errs.Error) {
	if orm.IsAggTimeframe(timeFrame) {
		return timeFrame, nil
	}
	if _, err := series.GetDownTF(timeFrame); err != nil {
		return "", err
	}
	subTF, _ := orm.GetSubTf(timeFrame)
	return subTF, nil
}

func repairKlineWindow(exs *orm.Instrument, startMS, endMS, tfMSecs int64) (int64, int64) {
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
// FastBulkOHLCVWithSymbolStateAndOptions is the explicit-runtime counterpart
// to FastBulkOHLCVWithSymbolState. It keeps symbol resolution, listing-date
// updates, download policy, and query retries on the supplied state.
func FastBulkOHLCVWithSymbolStateAndOptions(state *catalog.Catalog, exchange banexg.Venue, symbols []string, timeFrame string,
	startMS, endMS int64, limit int, handler func(string, string, []*banexg.Kline, []*orm.AdjInfo), options storage.KlineRuntimeOptions) *errs.Error {
	if err := storage.ValidateKlineRuntimeOptions(options); err != nil {
		return err
	}
	canDownload := options.AllowDownload()
	// Without download a plain (non-strict) backtest reads whatever the library holds; a strict replay
	// (bt_strict + bt_no_kline_download) additionally needs the historical coverage it is audited against.
	if !canDownload && options.StrictReplay && !options.StrictHistoricalReplay() {
		return orm.KlineDownloadDisabledError("FastBulkOHLCV")
	}
	var exsMap, err = MapExSymbolsWithSymbolState(state, exchange, symbols)
	if len(exsMap) == 0 {
		return err
	}
	if err != nil {
		log.Error("resolve pairs fail", zap.String("err", err.Short()))
	}
	if canDownload {
		if err = ensureListDatesForBulk(state, exchange, exsMap, options); err != nil {
			return err
		}
	}
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	queryStartMS, queryEndMS := bulkBarWindow(exsMap, tfMSecs, startMS, endMS, limit, options.Now())
	if canDownload && exchange.HasApi(banexg.ApiFetchOHLCV, exchange.Info().MarketType) {
		retErr := BulkDownOHLCVWithOptions(exchange, exsMap, timeFrame, startMS, endMS, limit, nil, options)
		if retErr != nil {
			return retErr
		}
	}
	if handler == nil {
		return nil
	}
	read := planFastBulkReads(exsMap, (queryEndMS-queryStartMS)/tfMSecs)
	return fastBulkQueryWithRetry(state, exchange, exsMap, read, timeFrame, queryStartMS, queryEndMS, handler, options)
}

// ensureListDatesForBulk makes sure the listing dates of the instruments of a bulk request are known, on one
// connection of the runtime's storage.
func ensureListDatesForBulk(state *catalog.Catalog, exchange banexg.Venue, exsMap map[int32]*orm.Instrument, options storage.KlineRuntimeOptions) *errs.Error {
	ctx := downloadContext(options)
	sess, conn, connErr := connFor(ctx, options, state)
	if connErr != nil {
		return connErr
	}
	sess = catalog.On(sess).WithSeriesCatalog(state).WithExchange(exchange).WithKlineRuntimeOptions(options)
	err := EnsureListDatesWithStateAndOptions(ctx, sess, state, exchange, exsMap, nil, options)
	conn.Release()
	return err
}

// fastBulkReads splits the instruments of a bulk request by how they are read: raw ones in one batched query,
// the rest (combined instruments, or all of them for a long window) one by one with their adjustment line.
type fastBulkReads struct {
	raw       map[int32]*orm.Instrument
	perSeries []int32
}

// planFastBulkReads decides the read path per instrument: a window shorter than one batch of bars reads the
// plain instruments together, a longer one reads every instrument by itself. Pure.
func planFastBulkReads(exsMap map[int32]*orm.Instrument, itemNum int64) fastBulkReads {
	read := fastBulkReads{perSeries: make([]int32, 0, len(exsMap)), raw: make(map[int32]*orm.Instrument)}
	if itemNum >= int64(core.KBatchSize) {
		read.perSeries = colls.KeysOfMap(exsMap)
		return read
	}
	for sid, exs := range exsMap {
		if exs.Combined {
			read.perSeries = append(read.perSeries, sid)
		} else {
			read.raw[sid] = exs
		}
	}
	return read
}

type fastBulkResult struct {
	symbol string
	klines []*banexg.Kline
	adjs   []*orm.AdjInfo
}

// fastBulkQueryWithRetry reads the planned instruments and hands the results to handler, retrying a transient
// database connection failure (the handler only runs after a read succeeded as a whole).
func fastBulkQueryWithRetry(state *catalog.Catalog, exchange banexg.Venue, exsMap map[int32]*orm.Instrument, read fastBulkReads,
	timeFrame string, queryStartMS, queryEndMS int64, handler func(string, string, []*banexg.Kline, []*orm.AdjInfo),
	options storage.KlineRuntimeOptions) *errs.Error {
	const maxFastBulkQueryRetries = 3
	results := make([]fastBulkResult, 0, len(exsMap))
	var err *errs.Error
	for retry := 0; retry < maxFastBulkQueryRetries; retry++ {
		results = results[:0]
		results, err = fastBulkQueryOnce(state, exchange, exsMap, read, timeFrame, queryStartMS, queryEndMS, options, results)
		if err == nil {
			for _, result := range results {
				deliverFastBulkOHLCV(handler, result.symbol, timeFrame, result.klines, result.adjs)
			}
			return nil
		}
		if !orm.IsRetryable(err) || retry == maxFastBulkQueryRetries-1 {
			return err
		}
		log.Warn("retry fast bulk kline query after transient db connection failure",
			zap.String("tf", timeFrame), zap.Int("attempt", retry+1), zap.Error(err))
		if !options.Pause(time.Second * time.Duration(retry+1)) {
			return errs.NewMsg(core.ErrRunTime, "fast bulk kline query interrupted")
		}
	}
	return err
}

// fastBulkQueryOnce reads all planned instruments on one connection and appends them to results.
func fastBulkQueryOnce(state *catalog.Catalog, exchange banexg.Venue, exsMap map[int32]*orm.Instrument, read fastBulkReads,
	timeFrame string, queryStartMS, queryEndMS int64, options storage.KlineRuntimeOptions, results []fastBulkResult,
) ([]fastBulkResult, *errs.Error) {
	sess, conn, connErr := connFor(downloadContext(options), options, state)
	if connErr != nil {
		return results, connErr
	}
	defer conn.Release()
	sess = catalog.On(sess).WithSeriesCatalog(state).WithExchange(exchange).WithKlineRuntimeOptions(options)
	if len(read.raw) > 0 {
		bulkHandler := func(sid int32, klines []*banexg.Kline) {
			exs, ok := exsMap[sid]
			if !ok {
				return
			}
			results = append(results, fastBulkResult{symbol: exs.Symbol, klines: klines})
		}
		if err := series.On(sess).QueryOHLCVBatch(downloadContext(options), read.raw, timeFrame, queryStartMS, queryEndMS, 0, bulkHandler); err != nil {
			return results, err
		}
	}
	// 单个数量过多，逐个查询
	for _, sid := range read.perSeries {
		exs := exsMap[sid]
		adjs, klines, queryErr := On(sess).GetOHLCV(exs, timeFrame, queryStartMS, queryEndMS, 0, false)
		if queryErr != nil {
			return results, queryErr
		}
		results = append(results, fastBulkResult{symbol: exs.Symbol, klines: klines, adjs: adjs})
	}
	return results, nil
}

func deliverFastBulkOHLCV(handler func(string, string, []*banexg.Kline, []*orm.AdjInfo), symbol, timeframe string,
	rows []*banexg.Kline, adjs []*orm.AdjInfo,
) {
	handler(symbol, timeframe, rows, adjs)
}

// MapExSymbolsWithSymbolState resolves symbols through the given catalog; a
// nil state resolves nothing.
func MapExSymbolsWithSymbolState(state *catalog.Catalog, exchange banexg.Venue, symbols []string) (map[int32]*orm.Instrument, *errs.Error) {
	var exsMap = make(map[int32]*orm.Instrument)
	var fails = make(map[string]*errs.Error)
	for _, pair := range symbols {
		var exs *orm.Instrument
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
	return series.ParseDownArgsAt(tfMSecs, startMS, endMS, limit, withUnFinish, btime.UTCStamp())
}

// bulkBarWindow is the one time window a bulk request reads for all its instruments: the union of each
// instrument's own window, so that a limit reaches back far enough for the instrument whose calendar has the
// fewest trading bars. With round-the-clock instruments only it is parseDownArgsAt.
func bulkBarWindow(exsMap map[int32]*orm.Instrument, tfMSecs, startMS, endMS int64, limit int, nowMS int64) (int64, int64) {
	resStart, resEnd := series.ParseDownArgsAt(tfMSecs, startMS, endMS, limit, false, nowMS)
	for _, exs := range exsMap {
		cal := exs.Calendar()
		if cal.Full() {
			continue
		}
		s, e := series.ParseDownArgsCal(cal, tfMSecs, startMS, endMS, limit, false, nowMS)
		resStart, resEnd = min(resStart, s), max(resEnd, e)
	}
	return resStart, resEnd
}

func (q Store) DelKData(ctx context.Context, exsList []*orm.Instrument, tfList []string, startMS, endMS int64) *errs.Error {
	delSids := make(map[int32]bool, len(exsList))
	for _, exs := range exsList {
		delSids[exs.ID] = true
	}
	for _, tf := range tfList {
		for _, exs := range exsList {
			if err := series.On(q.Queries).DelKInfo(ctx, exs.ID, tf); err != nil {
				return err
			}
			if err := series.On(q.Queries).DelBarEnrichGaps(ctx, exs, tf); err != nil {
				return err
			}
			if endMS == 0 {
				if err := series.On(q.Queries).DelKLineUn(ctx, exs.ID, tf); err != nil {
					return err
				}
			}
		}
	}
	for _, tf := range tfList {
		err := series.On(q.Queries).DelKLines(ctx, tf, delSids)
		if err != nil {
			return err
		}
	}
	for _, exs := range exsList {
		if err := adjust.On(q.Queries).DelFactors(ctx, exs.ID, startMS, endMS); err != nil {
			return err
		}
		if _, err := adjust.On(q.Queries).PurgeCorpActions(ctx, exs.ID, startMS, endMS); err != nil {
			return err
		}
	}
	return nil
}

// adjSyncEveryMS bounds how often a download refreshes the adjustment data of one instrument: venues publish
// corporate actions a few times a day at most, bars are downloaded every bar.
const adjSyncEveryMS = int64(6 * 3600 * 1000)

// syncAdjustmentsAfterDownload runs SyncAdjustments for an instrument whose venue serves corporate actions or
// adjustment factors (capability, never a venue name). Best effort: bars are stored raw and are complete
// without it, a failure is logged and retried by a later download. Instruments of other venues cost one
// capability check.
func syncAdjustmentsAfterDownload(ctx context.Context, sess *storage.Queries, exchange banexg.Venue, exs *orm.Instrument, nowMS int64) {
	// New contract bars extend the roll tables of the product's continuous instruments (roll_sync.go).
	syncRollsAfterDownload(ctx, sess, exs, nowMS)
	if exs == nil || exs.ID <= 0 || exs.Combined {
		return
	}
	if !exgvenue.Supports[banexg.CorpActionFetcher](exchange) && !exgvenue.Supports[banexg.AdjFactorFetcher](exchange) {
		return
	}
	seen := &storage.Attached[adjSeen](sess.Store).LastSeen // ms of the last attempt per instrument
	if last, ok := seen.Last(exs.ID); ok && nowMS-last < adjSyncEveryMS && nowMS >= last {
		return
	}
	seen.Mark(exs.ID, nowMS)
	res, err := SyncAdjustments(ctx, sess, exchange, exs, nowMS)
	if err != nil {
		seen.Forget(exs.ID)
		log.Warn("sync adjustments fail", zap.String("symbol", exs.Symbol), zap.Int32("sid", exs.ID), zap.String("err", err.Short()))
		return
	}
	if res != nil && res.Factors != nil && len(res.Factors.Added) > 0 {
		log.Info("adjustment factors extended", zap.String("symbol", exs.Symbol), zap.Int32("sid", exs.ID),
			zap.Int("added", len(res.Factors.Added)), zap.String("source", res.Factors.Source))
	}
}

// connFor acquires a connection from the storage of options, else from the storage the catalog is bound to.
func connFor(ctx context.Context, options storage.KlineRuntimeOptions, state *catalog.Catalog) (*storage.Queries, *pgxpool.Conn, *errs.Error) {
	if options.Storage != nil {
		return options.Storage.Conn(ctx)
	}
	return state.Conn(ctx)
}

// adjSeen is the ms of the last adjustment sync attempt per instrument.
type adjSeen struct{ lock.LastSeen[int32] }
