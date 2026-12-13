package data

import (
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type Batch interface {
	TimeMS() int64
}

type SeriesBatch struct {
	*orm.DataSeries
}

func (b SeriesBatch) TimeMS() int64 {
	if b.DataSeries == nil {
		return 0
	}
	return b.DataSeries.TimeMS
}

type IHistFeeder interface {
	GetNextMS() int64
	SetSeek(since int64)
	SetEndMS(ms int64)
	GetBatch() Batch
	RunBatch(bar Batch) *errs.Error
	CallNext()
	Type() string
	GetSymbol() string
}

type IHistDataFeeder interface {
	IDataFeeder
	IHistFeeder
	// DownIfNeed Download the entire range of K lines, which needs to be called before SetSeek  下载整个范围的K线，需在SetSeek前调用
	DownIfNeed(sess *storage.Queries, exchange banexg.BanExchange, pBar *cliui.PrgBar) *errs.Error
}

/*
DBSeriesFeeder
Historical data feedback device. Is the base class for file feedback and database feedback.

Backtest mode: Read 3K bars each time, and backtest triggers in sequence according to nextMS size.
历史数据反馈器。是文件反馈器和数据库反馈器的基类。

	回测模式：每次读取3K个bar，按nextMS大小依次回测触发。
*/
type DBSeriesFeeder struct {
	SeriesFeeder
	*TfSeriesLoader
	Symbols *catalog.Catalog
	// coarseTurn is set between GetBatch and RunBatch of a batch that carries a bar of the coarse loader
	coarseTurn bool
	// rowBuf carries the single source bar through onNewData without a per-bar slice allocation.
	rowBuf [1]*orm.DataSeries
}

// CoarseBatch is a bar of the coarse loader that is due before the next bar of the finest timeframe.
type CoarseBatch struct {
	*orm.DataSeries
}

func (b CoarseBatch) TimeMS() int64 {
	if b.DataSeries == nil {
		return 0
	}
	return b.DataSeries.TimeMS
}

func (f *DBSeriesFeeder) syncSymbolState() {
	state := f.Symbols
	if state == nil {
		state = f.Feeder.Symbols
	}
	if state == nil && f.TfSeriesLoader != nil {
		state = f.TfSeriesLoader.Symbols
	}
	deps := f.Deps
	if deps == nil {
		deps = f.Feeder.Deps
	}
	if deps == nil && f.TfSeriesLoader != nil {
		deps = f.TfSeriesLoader.Deps
	}
	if state == nil && deps != nil {
		state = deps.Symbols
	}
	f.Symbols = state
	f.Feeder.Symbols = state
	f.Deps = deps
	f.Feeder.Deps = deps
	if f.TfSeriesLoader != nil {
		f.TfSeriesLoader.Symbols = state
		f.TfSeriesLoader.Deps = deps
	}
}

/*
get the end timestamp of next bar
*/
func (f *DBSeriesFeeder) GetNextMS() int64 {
	if f.CoarseLeads() {
		return f.Hour.NextMS
	}
	return f.NextMS
}

// CoarseLeads reports whether the next bar of the coarse loader ends before the next bar of the finest
// timeframe does, which only happens where the stored fine bars are missing (a hole, a later start or an
// earlier end than the coarse bars). The replay is then driven by the coarse bar, so the timeframes built
// from the coarse loader keep closing on time instead of arriving in one burst when the fine bars resume.
func (f *DBSeriesFeeder) CoarseLeads() bool {
	h := f.Hour
	if h == nil || h.LoadErr != nil || f.LoadErr != nil || h.NextMS <= 0 || h.NextMS >= f.NextMS {
		return false
	}
	return f.FeedMode().Backtest && h.GetRow() != nil
}

func (f *DBSeriesFeeder) SetEndMS(ms int64) {
	f.EndMS = ms
	if f.Hour != nil {
		f.Hour.EndMS = ms
	}
}

func (f *DBSeriesFeeder) SetSeek(since int64) {
	f.syncSymbolState()
	f.TfSeriesLoader.SetSeek(since)
	if f.Hour != nil {
		f.Hour.SetSeek(since)
	}
}

func (f *DBSeriesFeeder) Type() string {
	return core.WsSubKLine
}

/*
SubTfs
Add monitoring to States and return the newly added TimeFrames
添加监听到States中，返回新增的TimeFrames
*/
func (f *DBSeriesFeeder) SubTfs(timeFrames []string, delOther bool) []string {
	f.syncSymbolState()
	arr := f.Feeder.SubTfs(timeFrames, delOther)
	minTF := ""
	if len(f.States) > 0 {
		minTF = f.States[0].TimeFrame
	}
	coarseTF, _ := f.Feeder.CoarseTF()
	if minTF == coarseTF {
		// 已有loader加载1h，将hour置为nil
		f.Hour = nil
	}
	f.SetTimeFrame(minTF)
	consumerTf := PhysicalConsumerTimeframe(f.States, coarseTF)
	f.AllowPhysicalRead = consumerTf != ""
	f.PhysicalConsumerTimeframe = consumerTf
	if f.Hour != nil {
		f.Hour.SubscriptionFields = f.Feeder.SubscriptionFields
		f.Hour.BatchRows = f.TfSeriesLoader.BatchRows
		f.Hour.BatchBytes = f.TfSeriesLoader.BatchBytes
	}
	return arr
}

func (f *DBSeriesFeeder) CallNext() {
	if f.coarseTurn {
		// the batch handed out is a coarse bar: the finest loader keeps its position
		return
	}
	f.TfSeriesLoader.SetNext()
}

func (f *DBSeriesFeeder) GetBatch() Batch {
	if f.LoadErr != nil {
		return &SeriesLoadErrorBatch{Err: f.LoadErr}
	}
	if f.CoarseLeads() {
		f.coarseTurn = true
		return CoarseBatch{DataSeries: f.Hour.GetRow()}
	}
	row := f.GetRow()
	if row != nil {
		return SeriesBatch{DataSeries: row}
	}
	return nil
}

func (f *DBSeriesFeeder) RunBatch(batch Batch) *errs.Error {
	if failed, ok := batch.(*SeriesLoadErrorBatch); ok {
		return failed.Err
	}
	if coarse, ok := batch.(CoarseBatch); ok {
		f.coarseTurn = false
		return f.OnCoarseData(coarse.EndMS)
	}
	if row, ok := batch.(SeriesBatch); ok {
		// The loader hands each decoded row out exactly once and fireCallBacks clones every bar it
		// delivers, so the row is stamped in place and goes down the pipeline without a copy of its own.
		evt := row.DataSeries
		if evt == nil {
			return errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot be processed: pair=%s", f.Symbol)
		}
		evt.Ins = f.Instrument
		if evt.Sid == 0 && f.Instrument != nil {
			evt.Sid = f.Instrument.ID
		}
		evt.IsWarmUp = f.IsWarmUp
		f.rowBuf[0] = evt
		_, err := f.OnNewData(f.TFMSecs, f.rowBuf[:])
		f.rowBuf[0] = nil
		return err
	}
	return nil
}

// NewDBSeriesFeeder binds the historical feeder to one
// runtime's exchange, clock, configuration, and symbol state.
func NewDBSeriesFeeder(deps *RuntimeDeps, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical feeder requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical feeder requires explicit strategy state")
	}
	if err := ValidateFeederRuntimeIdentity(deps, exs); err != nil {
		return nil, err
	}
	return newDBSeriesFeeder(deps, deps.Symbols, exs, callBack, showLog)
}

func newDBSeriesFeeder(deps *RuntimeDeps, symbols *catalog.Catalog, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical feeder requires explicit runtime dependencies")
	}
	deps = deps.For(exs)
	if deps.Venue() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
	}
	feeder, err := NewSeriesFeederFor(deps, symbols, exs, callBack, showLog)
	if err != nil {
		return nil, err
	}
	res := &DBSeriesFeeder{
		SeriesFeeder:   *feeder,
		TfSeriesLoader: NewTfSeriesLoader(deps, symbols, exs, ""),
		Symbols:        symbols,
	}
	return res, nil
}

type SeriesLoadErrorBatch struct {
	Err *errs.Error
}

func (b *SeriesLoadErrorBatch) TimeMS() int64 { return 0 }
