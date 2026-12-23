package spider

import (
	"context"
	"sync"
	"time"

	"github.com/banbox/banbot/orm/download"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type periodSta struct {
	stamps map[int32]int64
	lock   sync.Mutex
	msecs  int64
}

func newPeriodSta(tf string) *periodSta {
	msecs := int64(utils2.TFToSecs(tf) * 1000)
	return &periodSta{
		stamps: make(map[int32]int64),
		msecs:  msecs,
	}
}

// CoarseStoredTimeframe is the stored timeframe that is downloaded on top of 1m for an instrument: 1h around
// the clock, 1d on a session calendar, where the intraday timeframes are aggregated from 1m (ormSeries.GetDownTFFor).
func CoarseStoredTimeframe(cal *calendar.Calendar) (string, int64) {
	if cal.Full() {
		return "1h", 3600000
	}
	return "1d", 86400000
}

// 返回指定周期对齐时间戳，此周期已入库的最新bar时间戳
// Both are bar labels on the instrument's calendar (cal): the label of the first bar of tf that is not complete
// at curMS, and the label the stored bars reach.
func (p *periodSta) alignAndLast(ctx context.Context, sess *storage.Queries, sid int32, tf string, curMS int64, cal *calendar.Calendar) (int64, int64) {
	msecs := p.msecs
	if tfMS := int64(utils2.TFToSecs(tf) * 1000); tfMS > 0 {
		msecs = tfMS
	}
	p.lock.Lock()
	// 上一个小时对齐时间戳
	lastMS, _ := p.stamps[sid]
	if lastMS == 0 {
		_, kinfoEnd := ormSeries.On(sess).GetKlineRange(ctx, sid, tf)
		if kinfoEnd > 0 {
			lastMS = cal.Bind(msecs).Prev(kinfoEnd)
		}
	}
	hourAlign := cal.Bind(msecs).Align(curMS)
	if lastMS == 0 {
		lastMS = cal.Bind(msecs).Prev(hourAlign)
	}
	if hourAlign > lastMS {
		p.stamps[sid] = hourAlign
	}
	p.lock.Unlock()
	return hourAlign, lastMS
}

func (p *periodSta) reset(sid int32, timeMS int64) {
	p.lock.Lock()
	p.stamps[sid] = timeMS
	p.lock.Unlock()
}

func trySaveSeries(deps *data.RuntimeDeps, job *SaveSeries, tfSecs int,
	mntSta *periodSta, hourSta *periodSta) *errs.Error {
	if deps == nil {
		return errs.NewMsg(core.ErrBadConfig, "series save requires explicit runtime dependencies")
	}
	if job == nil || len(job.Rows) == 0 {
		return errs.NewMsg(core.ErrInvalidBars, "series save job has no rows")
	}
	for i, row := range job.Rows {
		if row == nil {
			return errs.NewMsg(core.ErrInvalidBars, "series save job row %d is nil", i)
		}
	}
	if mntSta == nil {
		return errs.NewMsg(core.ErrRunTime, "series save minute state is required")
	}
	sid := job.Sid
	if sid == 0 {
		for _, row := range job.Rows {
			if row.Sid != 0 {
				sid = row.Sid
				break
			}
			if row.Ins != nil && row.Ins.ID != 0 {
				sid = row.Ins.ID
				break
			}
		}
	}
	if sid == 0 {
		return errs.NewMsg(core.ErrInvalidSymbol, "series save symbol id is required")
	}
	if err := deps.Context().Err(); err != nil {
		return errs.New(errs.CodeCancel, err)
	}
	exs := resolveSaveSeriesSymbolWithDeps(deps, sid)
	if exs == nil {
		return errs.NewMsg(core.ErrInvalidSymbol, "symbol id %d not found", sid)
	}
	sess, conn, err := deps.Conn()
	if err != nil {
		return err
	}
	defer conn.Release()
	addRows := job.Rows
	endMS := addRows[len(addRows)-1].EndMS
	cal := exs.Calendar()
	savedNewBars := false
	if tfSecs < 60 {
		// 最小保存1m级别k线
		mntAlign, prevMS := mntSta.alignAndLast(deps.Context(), sess, sid, "1m", endMS, cal)
		if mntAlign <= prevMS {
			// 未出现新的1m完成k线
			return nil
		}
		var newEndMS int64
		newEndMS, _, err = EnsureSeriesTo(deps, sess, sid, "1m", prevMS, mntAlign)
		if err != nil {
			mntSta.reset(sid, newEndMS)
			log.Error("down kline 1m fail", zap.Int32("sid", sid), zap.Error(err))
			return err
		} else if newEndMS < mntAlign {
			log.Warn("down kline 1m insufficient", zap.Int32("sid", sid),
				zap.Int64("exp", mntAlign), zap.Int64("end", newEndMS))
		}
		savedNewBars = newEndMS > prevMS
	} else {
		// 1m级别，可直接入库
		expEndMS := addRows[0].TimeMS
		var nextMS, quietFrom int64
		mntAlign, prevMS := mntSta.alignAndLast(deps.Context(), sess, sid, "1m", expEndMS, cal)
		if mntAlign > prevMS {
			// 有缺口，需要先下载缺失部分
			nextMS, _, err = EnsureSeriesTo(deps, sess, sid, job.TimeFrame, prevMS, expEndMS)
			if nextMS < expEndMS {
				log.Warn("fetch lack 1m bad", zap.Int32("sid", sid), zap.Int64("end", endMS),
					zap.Int64("expEnd", expEndMS))
			}
		}
		if nextMS > expEndMS {
			// 待插入的k线头部有冗余
			var cutIdx = 0
			for i, row := range addRows {
				if row.TimeMS < nextMS {
					cutIdx = i + 1
				} else {
					break
				}
			}
			addRows = addRows[cutIdx:]
		}
		if err == nil && len(addRows) > 0 {
			// Minutes the venue published nothing for, proven by the successful fetch above and this later bar.
			if first := addRows[0].TimeMS; nextMS > 0 && nextMS < first {
				if gapErr := ormSeries.On(sess).CoverQuietGap(deps.Context(), exs, job.TimeFrame, nextMS, first); gapErr != nil {
					log.Warn("record quiet minutes fail", zap.Int32("sid", sid), zap.Error(gapErr))
				} else {
					quietFrom = nextMS
				}
			}
			_, err = ormSeries.On(sess).Insert(deps.Context(), ormSeries.InsertRequest{TimeFrame: job.TimeFrame, Ins: exs, Rows: addRows, AggBig: true})
			if err == nil {
				savedNewBars = true
				storedEnd := endMS
				if !cal.Full() {
					// The stored range ends at the label of the next expected bar: across a break or a close
					// it is the next open, so the next session does not look like a gap.
					last := addRows[len(addRows)-1]
					storedEnd = cal.Bind(max(last.EndMS-last.TimeMS, 60000)).Next(last.TimeMS)
				}
				mntSta.reset(sid, storedEnd)
				if quietFrom > 0 {
					// the buckets before the new bars were waiting for these minutes
					err = ormSeries.On(sess).UpdateBigHyper(deps.Context(), exs, job.TimeFrame, quietFrom, addRows[len(addRows)-1].EndMS)
				}
			}
		}
	}
	if err == nil && savedNewBars {
		if hourSta == nil {
			return errs.NewMsg(core.ErrRunTime, "series save hour state is required")
		}
		// 下载1h及以上周期K线数据
		coarseTF, _ := CoarseStoredTimeframe(cal)
		hourAlign, lastMS := hourSta.alignAndLast(deps.Context(), sess, sid, coarseTF, endMS, cal)
		if hourAlign > lastMS {
			_, _, err = EnsureSeriesTo(deps, sess, sid, coarseTF, lastMS, hourAlign)
		}
	}
	if err != nil {
		log.Error("consumeSeriesWriteQ: fail", zap.Int32("sid", sid), zap.Error(err))
		return err
	}
	log.Debug("save series ok", zap.Int32("sid", sid), zap.Int("num", len(job.Rows)))
	return nil
}

// resolveSaveSeriesSymbolWithDeps resolves a symbol id only through the
// runtime's own symbol state.
func resolveSaveSeriesSymbolWithDeps(deps *data.RuntimeDeps, sid int32) *orm.Instrument {
	if deps == nil || deps.Symbols == nil {
		return nil
	}
	return deps.Symbols.BySID(sid)
}

func EnsureSeriesTo(deps *data.RuntimeDeps, sess *storage.Queries, sid int32, tf string,
	oldEndMS, toEndMS int64) (int64, *orm.DataSeries, *errs.Error) {
	if deps == nil {
		return oldEndMS, nil, errs.NewMsg(core.ErrBadConfig, "series repair requires explicit runtime dependencies")
	}
	if err := deps.Context().Err(); err != nil {
		return oldEndMS, nil, errs.New(errs.CodeCancel, err)
	}
	symbols := deps.Symbols
	if symbols == nil {
		return oldEndMS, nil, errs.NewMsg(core.ErrInvalidSymbol, "symbol id %d not found in runtime symbol state", sid)
	}
	exs := symbols.BySID(sid)
	if exs == nil {
		return oldEndMS, nil, errs.NewMsg(core.ErrInvalidSymbol, "symbol id %d not found", sid)
	}
	if oldEndMS == 0 {
		_, oldEndMS = ormSeries.On(sess).GetKlineRange(deps.Context(), sid, tf)
	}

	var err *errs.Error
	if oldEndMS == 0 || toEndMS <= oldEndMS {
		// The new coin has no historical data, or the current bar and the inserted data are continuous, and the subsequent new bar can be directly inserted
		// 新的币无历史数据、或当前bar和已插入数据连续，直接插入后续新bar即可
		return oldEndMS, nil, nil
	}
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	tryCount := 0
	// the data venue of the instrument's market
	exchange := deps.For(exs).Venue()
	if exchange == nil {
		return oldEndMS, nil, errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
	}
	var newEndMS = oldEndMS
	var saveNum int
	var last *orm.DataSeries
	for tryCount <= 5 {
		if err := deps.Context().Err(); err != nil {
			return newEndMS, last, errs.New(errs.CodeCancel, err)
		}
		tryCount += 1
		saveNum, err = download.On(sess).DownOHLCV2DB(exchange, exs, tf, oldEndMS, toEndMS, nil)
		if err != nil {
			_, oldEndMS = ormSeries.On(sess).GetKlineRange(deps.Context(), sid, tf)
			return oldEndMS, nil, err
		}
		saveRows, err := ormSeries.On(sess).Read(deps.Context(), ormSeries.ReadRequest{Ins: exs, TimeFrame: tf, StartMS: 0, EndMS: 0, Limit: 1, WithUnfinished: false})
		if err != nil {
			_, oldEndMS = ormSeries.On(sess).GetKlineRange(deps.Context(), sid, tf)
			return oldEndMS, nil, err
		}
		var lastMS = int64(0)
		if len(saveRows) > 0 {
			last = saveRows[len(saveRows)-1]
			lastMS = last.TimeMS
			newEndMS = exs.Calendar().Bind(tfMSecs).Next(lastMS)
		}
		if newEndMS >= toEndMS {
			break
		} else {
			//If the latest bar is not obtained, wait for 2s to try again
			//如果未成功获取最新的bar，等待2s重试
			log.Warn("ensureSeriesTo not complete, wait 2s, Your system time may be inaccurate, "+
				"you may need delete ban_ntp.json in Temp directory and retry",
				zap.String("pair", exs.Symbol), zap.Int("ins", saveNum),
				zap.Int64("last", lastMS), zap.Int64("newEnd", newEndMS))
			if !deps.Sleep(time.Second * 2) {
				if cancelErr := deps.Context().Err(); cancelErr != nil {
					return newEndMS, last, errs.New(errs.CodeCancel, cancelErr)
				}
			}
		}
	}
	return newEndMS, last, nil
}
