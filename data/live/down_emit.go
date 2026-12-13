package live

import (
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// DownEmitHourKlines keeps the periodic live repair on one
// runtime's clock, symbols, exchange, and identity.
func DownEmitHourKlines(deps *data.RuntimeDeps, dp *LiveProvider, endsMap map[int32]int64) {
	if deps == nil {
		log.Error("down emit hour klines requires explicit runtime dependencies")
		return
	}
	if dp == nil {
		log.Error("down emit hour klines requires live provider")
		return
	}
	if err := deps.Context().Err(); err != nil {
		log.Warn("skip down emit hour klines after runtime cancellation", zap.Error(err))
		return
	}
	symbols := deps.Symbols
	if symbols == nil {
		log.Error("down emit hour klines requires runtime symbol state")
		return
	}
	sess, conn, err := deps.Conn()
	if err != nil {
		log.Error("get kline Conn fail", zap.Error(err))
		return
	}
	defer conn.Release()
	nowMS := deps.UTCStamp()
	for exsID, lastEnd := range endsMap {
		exs := symbols.BySID(exsID)
		if exs == nil {
			continue
		}
		// The coarse stored timeframe of the instrument, up to the first bar that is not complete now.
		coarseTF, coarseMS := spider.CoarseStoredTimeframe(exs.Calendar())
		curEndMS := exs.Calendar().Bind(coarseMS).Align(nowMS)
		newEnd, last, err := spider.EnsureSeriesTo(deps, sess, exs.ID, coarseTF, lastEnd, curEndMS)
		if err != nil {
			log.Error("ensureSeriesTo "+coarseTF+" fail", zap.Int32("sid", exs.ID), zap.Error(err))
			continue
		}
		endsMap[exsID] = newEnd
		if last == nil {
			continue
		}
		dp.OnDataMsg(&spider.SeriesMsg{
			NotifySeries: spider.NotifySeries{
				TFSecs:   int(coarseMS / 1000),
				Interval: int(coarseMS / 1000),
				Rows:     []*orm.DataSeries{last},
			},
			Sid:    exs.ID,
			Market: data.MarketLabelOf(deps.Symbols, exs),
		})
	}
}
