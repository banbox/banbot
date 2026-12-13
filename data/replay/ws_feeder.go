package replay

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// TradeFeeder feeds trade data from files for backtesting
type TradeFeeder struct {
	*orm.Instrument
	Deps   *data.RuntimeDeps
	WsSubs series.WsJobs

	cache     []*banexg.Trade
	index     int
	indexNext int
	loader    *WsDataLoader
	nextCache []*banexg.Trade
	waitNext  chan int

	// Time management
	startMS  int64
	NextMS   int64
	endMS    int64
	OffsetMS int64

	timeStart int64
	num       int
}

// NewTradeFeeder binds trade replay timing and loading to one
// runtime.
func NewTradeFeeder(deps *data.RuntimeDeps, exs *orm.Instrument, l *WsDataLoader) (*TradeFeeder, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "trade feeder requires explicit runtime dependencies")
	}
	return newTradeFeeder(deps, deps.WsJobs(deps.Symbols), exs, l), nil
}

func newTradeFeeder(deps *data.RuntimeDeps, wsSubs series.WsJobs, exs *orm.Instrument, l *WsDataLoader) *TradeFeeder {
	endMS := int64(0)
	if timeRange := deps.TimeRange(); timeRange != nil {
		endMS = timeRange.EndMS
	}
	return &TradeFeeder{
		Instrument: exs,
		Deps:       deps,
		WsSubs:     wsSubs,
		cache:      make([]*banexg.Trade, 0),
		loader:     l,
		endMS:      endMS,
	}
}

func (f *TradeFeeder) WsRegistry() series.WsJobs {
	if f == nil {
		return nil
	}
	return f.WsSubs
}

func (f *TradeFeeder) nowMS() int64 {
	return f.Deps.TimeMS()
}

func (f *TradeFeeder) GetSymbol() string {
	return f.Symbol
}

func (f *TradeFeeder) GetSid() int32 {
	return f.ID
}

func (f *TradeFeeder) GetNextMS() int64 {
	return f.NextMS
}

func (f *TradeFeeder) SetSeek(since int64) {
	f.startMS = since
	f.NextMS = since
	hourMS := int64(utils2.TFToSecs("1h") * 1000)
	f.OffsetMS = utils2.AlignTfMSecs(since, hourMS)
	f.cache = nil
	f.nextCache = nil
	f.waitNext = nil
	f.index = 0
	f.indexNext = 0
	f.CallNext()
}

func (f *TradeFeeder) SetEndMS(ms int64) {
	f.endMS = ms
}

func (f *TradeFeeder) Type() string {
	return core.WsSubTrade
}

func (f *TradeFeeder) setBatchEnd() {
	if f.index >= f.indexNext {
		var end = f.index
		for end < len(f.cache) && f.cache[end].Timestamp == f.NextMS {
			end += 1
		}
		f.indexNext = end
	}
}

func (f *TradeFeeder) GetBatch() data.Batch {
	// Check if we've reached the end
	if f.NextMS >= f.endMS {
		return nil
	}

	f.setBatchEnd()
	batch := f.cache[f.index:f.indexNext]
	if len(batch) == 0 {
		return nil
	}

	return TradeBatch(batch)
}

func (f *TradeFeeder) RunBatch(batch data.Batch) *errs.Error {
	if trades, ok := batch.(TradeBatch); ok {
		if len(trades) == 0 {
			return nil
		}
		if len(trades) == 0 {
			return nil
		}
		pair := f.Symbol
		data.ForEachWsJob(f.WsRegistry(), core.WsSubTrade, f.ID, func(job series.WsJob) {
			job.OnWsTrades(pair, trades)
		})
	} else {
		return errs.NewMsg(errs.CodeRunTime, "type error: %T", batch)
	}
	return nil
}

func (f *TradeFeeder) CallNext() {
	if f.NextMS >= f.endMS {
		return
	}
	if f.indexNext <= f.index {
		f.setBatchEnd()
	}
	f.index = f.indexNext
	f.num += 1
	if f.index < len(f.cache) {
		f.NextMS = f.cache[f.index].Timestamp
		return
	}
	// 缓存读取完毕，加载下一批
	if f.timeStart > 0 {
		cost := f.nowMS() - f.timeStart
		runNum := len(f.cache)
		log.Debug("run trade done", zap.Int64("costMS", cost), zap.Int("num", runNum), zap.Int("batch", f.num))
	}
	f.timeStart = f.nowMS()
	if f.waitNext != nil {
		// 等待nextCache加载完成
		<-f.waitNext
		cost := f.nowMS() - f.timeStart
		log.Debug("wait next ws batch", zap.Int64("cost", cost))
		f.waitNext = nil
	}
	if len(f.nextCache) == 0 {
		f.loadNextBatch()
	}
	f.num = 0
	f.cache = f.nextCache
	f.nextCache = nil
	f.index = 0
	f.indexNext = 0
	if len(f.cache) == 0 {
		f.NextMS = f.endMS
	} else {
		f.NextMS = f.cache[0].Timestamp
	}
	f.waitNext = make(chan int, 1)
	go f.loadNextBatch()
}

func (f *TradeFeeder) loadNextBatch() {
	var err *errs.Error
	done := f.waitNext
	defer func() {
		if done != nil {
			done <- 1
		}
	}()
	hourMS := int64(3600000)
	f.OffsetMS += hourMS
	if f.OffsetMS >= f.endMS {
		return
	}
	// Trades are archived per venue and venue market type: both come from the instrument's market.
	venue, venueMarket, idErr := f.Deps.For(f.Instrument).ResolveIdentity()
	if idErr != nil {
		log.Error("load ws trades fail", zap.String("pair", f.Symbol), zap.Error(idErr))
		return
	}
	info := &WsSymbol{
		ExgId:  venue,
		Market: venueMarket,
		WsType: core.WsSubTrade,
		Symbol: f.Symbol,
		Date:   btime.ToDateStr(f.OffsetMS, core.DateFmt),
		Hour:   int(f.OffsetMS / hourMS % 24),
	}
	f.nextCache, err = f.loader.LoadTrades(info)
	if err != nil {
		if err.Code == errs.CodeDataNotFound {
			log.Warn("no ws data", zap.String("item", info.String()), zap.String("error", err.Short()))
		} else {
			log.Error("load ws trades fail", zap.String("item", info.String()), zap.Error(err))
		}
	}
}
