package data

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	ormDownload "github.com/banbox/banbot/orm/download"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type FnDataSeries = func(evt *orm.DataSeries)

type FuncEnvEnd = func(evt *orm.DataSeries)

type FuncAdjEvent = func(evt *orm.AdjEvent)

type FnGetInt64 = func() int64

/*
Feeder
Each Feeder corresponds to a trading pair. Can contain multiple time dimensions.

Supports dynamic addition of time dimension.
Backtest mode: Call execution callbacks in sequence according to the next update time of the Feeder.
Real mode: Subscribe to new data for this trading pair's time period and execute a callback when it is awakened.
Support warm-up data. Each strategy + trading pair is preheated independently throughout the entire process, and cross-preheating is not allowed to avoid btime contamination.
LiveFeeder requires preheating for both new trading pairs and new cycles; HistFeeder only requires preheating for new cycles.
每个Feeder对应一个交易对。可包含多个时间维度。

	支持动态添加时间维度。
	回测模式：根据Feeder的下次更新时间，按顺序调用执行回调。
	实盘模式：订阅此交易对时间周期的新数据，被唤起时执行回调。
	支持预热数据。每个策略+交易对全程单独预热，不可交叉预热，避免btime被污染。
	LiveFeeder新交易对和新周期都需要预热；HistFeeder仅新周期需要预热
*/
type Feeder struct {
	*orm.Instrument
	Symbols    *ormCatalog.Catalog
	Deps       *RuntimeDeps
	States     []*pipeline.BarAssembler
	Hour       *TfSeriesLoader
	CallBack   FnDataSeries
	OnEnvEnd   FuncEnvEnd                   // A continuous series rolled to another contract: positions on the old one are closed first 连续合约换月，需先平仓
	OnAdjEvent FuncAdjEvent                 // extra observer of adjustment events, after the strategy state handled them
	TfBars     map[string][]*orm.DataSeries // warm-up cache per timeframe, adjusted with the current anchor
	Adjust     FeederAdjust                 // read-time price adjustment, see feeder_adjust.go
	// readWarm replaces the stored-bar read of the warm-up window (raw bars of tf ending before endMS, at most
	// limit); nil reads the database.
	ReadWarm func(tf string, endMS int64, limit int) ([]*orm.DataSeries, *errs.Error)
	// actionsAt replaces the corp_action read of an ex-date event; nil reads the database.
	actionsAt func(sid int32, exMS int64) ([]*orm.CorpAction, error)
	// readGap replaces the read of stored source bars [startMS, endMS) of tf that recovers a hole in the source
	// stream; nil reads the database.
	ReadGapFn          func(tf string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error)
	IsWarmUp           bool // Is it currently in preheating state? 当前是否预热状态
	coverage           *config.HistoricalCoverageConfig
	ReadKlineFields    klineFieldReader
	SubscriptionFields map[string][]string
	// limitBand/limitCols track whether the bars carry the price band of their family, see limit_gap.go.
	limitBand int
	limitCols []string
	// mode holds the facts of the run that never change while bars flow, resolved once per feeder.
	Mode feedMode
	// fieldPlans caches, per timeframe, whether bars need the stored-field enrichment pass.
	fieldPlans map[string]*klineFieldPlan
	envVal     BarEnv // see env
}

// feedMode is the run-constant part of the feeder's environment. It is resolved on first use (the first
// callback or schedule of the feeder, after the runtime is fully configured) so the per-bar path reads
// struct fields instead of walking RuntimeDeps (core flags, config view, market lookup).
type feedMode struct {
	ready     bool
	Backtest  bool
	Live      bool
	reference bool // a back-test reference instrument outside the configured markets
	timeRange *config.TimeTuple
	// policy says how the assemblers of the feeder admit bars; ownsClock whether the feeder moves the simulated
	// clock to the end of every bar it delivers (see feederPolicy).
	Policy    pipeline.Policy
	ownsClock bool
}

func (f *Feeder) FeedMode() *feedMode {
	m := &f.Mode
	if !m.ready {
		d := f.Deps
		m.Backtest, m.Live = d.IsBacktest(), d.IsLive()
		m.reference = m.Backtest && d.IsReference(f.Instrument)
		m.Policy, m.ownsClock = feederPolicy(d, m.Backtest, m.Live, m.reference)
		m.timeRange = d.TimeRange()
		m.ready = true
	}
	return m
}

// klineFieldPlan says whether the bars of one timeframe need enrichment with stored columns beyond the
// default OHLCV fields. It stays valid while the strategies' side-input job registry is unchanged
// (series.StrategyState.InfoJobsVersion) and the feeder's own subscription fields are the same.
type klineFieldPlan struct {
	ver   uint64
	extra []string
	need  bool
}

// needEnrich reports whether bars of tf must go through the stored-field enrichment pass.
func (f *Feeder) needEnrich(tf string) bool {
	var ver uint64
	if f.Deps != nil && f.Deps.Strategies != nil {
		ver = f.Deps.Strategies.InfoJobsVersion()
	}
	extra := f.SubscriptionFields[tf]
	plan := f.fieldPlans[tf]
	if plan != nil && plan.ver == ver && slices.Equal(plan.extra, extra) {
		return plan.need
	}
	if plan == nil {
		plan = &klineFieldPlan{}
		if f.fieldPlans == nil {
			f.fieldPlans = make(map[string]*klineFieldPlan)
		}
		f.fieldPlans[tf] = plan
	}
	plan.ver, plan.extra = ver, slices.Clone(extra)
	plan.need = klineFieldsNeedEnrich(f.Deps, f.Instrument, tf, extra)
	return plan.need
}

func (f *Feeder) GetStates() []*pipeline.BarAssembler {
	return f.States
}

func (f *Feeder) GetSymbol() string {
	return f.Symbol
}

func (f *Feeder) GetSid() int32 {
	return f.ID
}

/*
SubTfs
Add monitoring to States and return the newly added TimeFrames
添加监听到States中，返回新增的TimeFrames
*/
func (f *Feeder) SubTfs(timeFrames []string, delOther bool) []string {
	var oldTfs = make(map[string]bool)
	var stateMap = make(map[string]*pipeline.BarAssembler)
	var minTfSecs = 0 // 记录最小时间周期
	if len(f.States) > 0 {
		for _, sta := range f.States {
			oldTfs[sta.TimeFrame] = true
			stateMap[sta.TimeFrame] = sta
			if minTfSecs == 0 || sta.TFSecs < minTfSecs {
				minTfSecs = sta.TFSecs
			}
		}
	}
	// New records are added to adds, existing ones are deleted from oldTfs, and stateMap retains all
	// 新增的记录到adds中，已有的从oldTfs中删除，stateMap保留全部的
	if f.Deps.Venue() == nil {
		f.Deps.Logger().Warn("runtime exchange is required", zap.String("ex", f.Scope))
		return nil
	}
	adds := make([]string, 0, len(timeFrames))
	for _, tf := range timeFrames {
		if sta, ok := stateMap[tf]; ok {
			sta.PhysicalOnly = false
			delete(oldTfs, tf)
			continue
		}
		tfSecs := utils2.TFToSecs(tf)
		sta := &pipeline.BarAssembler{
			TimeFrame: tf,
			TFSecs:    tfSecs,
		}
		stateMap[tf] = sta
		if minTfSecs == 0 || sta.TFSecs < minTfSecs {
			minTfSecs = sta.TFSecs
		}
		adds = append(adds, tf)
	}
	// If you need to delete the unintroduced state, record the state of the minimum period to prevent rebuilding from blank again.
	// 如果需要删除未传入的，记录下最小周期的state，防止再次从空白重建
	var minDel *pipeline.BarAssembler
	if delOther && len(oldTfs) > 0 {
		// Delete the time period passed in this time
		// 删除此次为传入的时间周期
		for tf := range oldTfs {
			if sta, ok := stateMap[tf]; ok {
				if sta.TFSecs == minTfSecs && (minDel == nil || pipeline.Compare(sta, minDel) < 0) {
					minDel = sta
				}
				delete(stateMap, tf)
			}
		}
	}
	var newStates = colls.ValsOfMap(stateMap)
	if len(newStates) == 0 {
		f.States = nil
		f.Hour = nil
		return adds
	}
	// Sort all periods from small to large. The first one must be the least common multiple of all subsequent states, so that all subsequent states can be updated from the first one.
	// 对所有周期从小到大排序，第一个必须是后续所有states的最小公倍数，以便能从第一个更新后续所有
	slices.SortFunc(newStates, pipeline.Compare)
	coarseTF, hourSecs := CoarseTimeframe(f.Calendar(), newStates[0].TFSecs)
	needCoarse, needCoarseLoad := false, false
	for _, sta := range newStates {
		if builtFromCoarse(sta.TFSecs, hourSecs) {
			needCoarse = true
			needCoarseLoad = needCoarseLoad || sta.TFSecs > hourSecs
		}
	}
	if needCoarseLoad {
		// 1h及以上k线，不应从小周期k线归集，否则会有差异，应直接使用数据库从交易所获取的。
		if _, ok := stateMap[coarseTF]; !ok {
			// 当需要1h以上级别数据，但未订阅1h时，需插入1h，以便后续从1h归集
			sta := &pipeline.BarAssembler{
				TimeFrame:    coarseTF,
				TFSecs:       hourSecs,
				PhysicalOnly: true,
			}
			stateMap[coarseTF] = sta
			newStates = colls.ValsOfMap(stateMap)
			slices.SortFunc(newStates, pipeline.Compare)
		}
	}
	secs := make([]int, len(newStates))
	for i, v := range newStates {
		secs[i] = v.TFSecs
	}
	minSecs := stats.GcdInts(secs)
	if minSecs != newStates[0].TFSecs {
		if minDel != nil && minDel.TFSecs == minSecs {
			newStates = append([]*pipeline.BarAssembler{minDel}, newStates...)
		} else {
			minTf := utils2.SecsToTF(minSecs)
			newStates = append([]*pipeline.BarAssembler{{TFSecs: minSecs, TimeFrame: minTf}}, newStates...)
		}
	}
	if needCoarse {
		consumerTf := PhysicalConsumerTimeframe(newStates, coarseTF)
		// 使用1h及以上周期数据，额外添加1h的loader
		// 当使用DBSeriesFeeder时，如果最小周期是1h，应将f.hour置为nil
		if f.Hour == nil || f.Hour.Timeframe != coarseTF {
			f.Hour = NewTfSeriesLoader(f.Deps, f.Symbols, f.Instrument, coarseTF)
		}
		f.Hour.AllowPhysicalRead = consumerTf != ""
		f.Hour.PhysicalConsumerTimeframe = consumerTf
	} else {
		f.Hour = nil
	}
	f.States = newStates
	return adds
}

// CoarseTimeframe is the stored timeframe the coarse loader of a feeder (Feeder.hour) reads, from which the
// states of that length and longer are built instead of from the finest subscribed bars. Around the clock it is
// 1h. On a session calendar the daily bars are stored as downloaded, so a feeder whose finest timeframe is a
// day or longer reads 1d and never needs intraday history. A feeder that also has intraday timeframes keeps 1h
// and resamples it by the calendar.
func CoarseTimeframe(cal *calendar.Calendar, minTFSecs int) (string, int) {
	if !cal.Full() && minTFSecs >= 86400 {
		return "1d", 86400
	}
	return "1h", 3600
}

// builtFromCoarse reports whether a timeframe is assembled from the bars of the coarse loader: only whole
// multiples of its length can be. Others (90m over 1h) are assembled from the finest bars.
func builtFromCoarse(tfSecs, coarseSecs int) bool {
	return tfSecs >= coarseSecs && tfSecs%coarseSecs == 0
}

func (f *Feeder) CoarseTF() (string, int) {
	if f.Hour != nil && f.Hour.Timeframe != "" {
		return f.Hour.Timeframe, int(f.Hour.TFMSecs / 1000)
	}
	minSecs := 0
	if len(f.States) > 0 {
		minSecs = f.States[0].TFSecs
	}
	return CoarseTimeframe(f.Calendar(), minSecs)
}

func PhysicalConsumerTimeframe(states []*pipeline.BarAssembler, coarse ...string) string {
	coarseTF := "1h"
	if len(coarse) > 0 && coarse[0] != "" {
		coarseTF = coarse[0]
	}
	hourSecs := utils2.TFToSecs(coarseTF)
	physical := false
	var consumer *pipeline.BarAssembler
	for _, state := range states {
		if state.TimeFrame == coarseTF && state.PhysicalOnly {
			physical = true
		}
		if state.TFSecs > hourSecs && builtFromCoarse(state.TFSecs, hourSecs) && (consumer == nil || state.TFSecs > consumer.TFSecs) {
			consumer = state
		}
	}
	if !physical || consumer == nil {
		return ""
	}
	return consumer.TimeFrame
}

func (f *Feeder) onStateOhlcvsWithErr(state *pipeline.BarAssembler, rows []*orm.DataSeries, lastOk bool) ([]*orm.DataSeries, *errs.Error) {
	for _, row := range rows {
		if row == nil {
			return nil, errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot update state: pair=%s timeframe=%s", f.Symbol, state.TimeFrame)
		}
	}
	if !state.PhysicalOnly && !lastOk && len(rows) > 0 && f.coverage != nil &&
		!ormSeries.HistoricalCoverageAllowsWithOptions(f.coverage, f.Instrument, state.TimeFrame,
			rows[len(rows)-1].TimeMS, f.klineOptions()) {
		lastOk = true
	}
	rows = f.filterHistoricalCoverageRows(state.TimeFrame, rows)
	if len(rows) == 0 {
		return nil, nil
	}
	finishRows := state.Close(rows, lastOk, f.Calendar(), f.FeedMode().Policy)
	if len(finishRows) > 0 {
		f.addTfKlines(state.TimeFrame, finishRows)
		if err := f.FireCallBacks(state.TimeFrame, state.TFMS(), finishRows); err != nil {
			return finishRows, err
		}
	}
	return finishRows, nil
}

func (f *Feeder) getTfKlines(tf string, endMS int64, limit int, pBar *cliui.PrgBar) ([]*orm.DataSeries, *errs.Error) {
	rows, _ := f.TfBars[tf]
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	if len(rows) > 0 && f.Calendar().Bind(tfMSecs).Next(rows[len(rows)-1].TimeMS) == endMS {
		// 缓存有，直接返回 (cached rows are already adjusted with the current anchor)
		rows = trimSeriesEnd(rows, endMS)
		if limit > 0 && len(rows) > limit {
			rows = rows[len(rows)-limit:]
		}
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return rows, nil
	}
	if f.ReadWarm != nil {
		fetchedRows, err := f.ReadWarm(tf, endMS, limit)
		if err != nil {
			return nil, err
		}
		fetchedRows = f.Adjust.Apply(fetchedRows)
		f.TfBars[tf] = fetchedRows
		return fetchedRows, nil
	}
	exchange := f.Deps.Venue()
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
	}
	sess, conn, err := f.Deps.Conn()
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	if f.Symbols != nil {
		sess = ormCatalog.On(sess).WithSeriesCatalog(f.Symbols)
	}
	fetch := func() (rows []*orm.DataSeries, fetchErr *errs.Error) {
		// a warm-up download cut off by a venue rate limit resumes after the wait: stored bars are not fetched again
		fetchErr = exacct.StartupRetry.DoVenue(f.Deps.Context(), "warm-up "+f.Symbol+" "+tf, func() (err *errs.Error) {
			_, rows, err = ormDownload.On(sess).AutoFetchSeriesWithOptions(exchange, f.Instrument, tf, 0, endMS, limit, false, pBar,
				f.Deps.KlineOptions())
			return err
		})
		return rows, fetchErr
	}
	var fetchedRows []*orm.DataSeries
	if cache := f.Deps.windowCache(); cache != nil && f.Deps.IsBacktest() {
		fetchedRows, err = cache.Load(BarWindowKey{Sid: f.Instrument.ID, TF: tf, To: endMS, Limit: limit, Variant: "warm"}, fetch)
	} else {
		fetchedRows, err = fetch()
	}
	if err != nil {
		return nil, err
	}
	// Stored bars are raw: adjust them with the feeder's anchor before they are cached or replayed.
	fetchedRows = f.Adjust.Apply(fetchedRows)
	f.TfBars[tf] = fetchedRows
	return fetchedRows, nil
}

func (f *Feeder) addTfKlines(tf string, rows []*orm.DataSeries) {
	olds, _ := f.TfBars[tf]
	if f.FeedMode().Policy.Revisable {
		for _, row := range rows {
			index, exists := slices.BinarySearchFunc(olds, row.TimeMS, func(old *orm.DataSeries, timeMS int64) int {
				return cmp.Compare(old.TimeMS, timeMS)
			})
			if exists {
				olds[index] = row
			} else {
				olds = slices.Insert(olds, index, row)
			}
		}
		rows = nil
	}
	numTACache := f.Deps.NumTACache()
	if len(olds) > numTACache*2 {
		olds = olds[len(olds)-numTACache*3/2:]
	}
	f.TfBars[tf] = append(olds, rows...)
}

func (f *Feeder) FireCallBacks(timeFrame string, tfMSecs int64, rows []*orm.DataSeries) *errs.Error {
	isLive := f.FeedMode().Live
	pair := f.Symbol
	for _, row := range rows {
		if row == nil {
			return errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot be sent: pair=%s timeframe=%s", pair, timeFrame)
		}
	}
	rows = f.filterHistoricalCoverageRows(timeFrame, rows)
	if f.needEnrich(timeFrame) {
		var err *errs.Error
		rows, err = EnrichStoredKlineFieldsWithRuntimeDepsAndReader(f.Deps, f.Instrument, timeFrame, rows, f.ReadKlineFields, f.SubscriptionFields[timeFrame])
		if err != nil {
			f.Deps.Logger().Error("enrich stored kline fields fail", zap.String("pair", pair), zap.String("tf", timeFrame), zap.Error(err))
			return err
		}
	}
	mode := f.FeedMode()
	backtest, timeRange := mode.Backtest, mode.timeRange
	// A bar is known at its end: TimeMS + timeframe around the clock, the end of its last session otherwise.
	grid := f.Calendar().Bind(tfMSecs)
	for _, row := range rows {
		barEnd := grid.BarEnd(row.TimeMS)
		if mode.ownsClock && (!isLive || f.IsWarmUp) {
			f.Deps.SetTimeMS(barEnd)
		}
		evt := row.CloneWithExSymbol(f.Instrument)
		evt.TimeFrame = timeFrame
		isWarmUp := f.IsWarmUp
		if !isWarmUp {
			isWarmUp = backtest && timeRange != nil && barEnd <= timeRange.StartMS
		}
		evt.IsWarmUp = isWarmUp
		evt.Closed = true
		if !isWarmUp {
			f.noteLimitBand(evt)
		}
		f.CallBack(evt)
	}
	if isLive && !f.IsWarmUp && len(rows) > 0 {
		// 检查是否延迟
		// Only bars the calendar expects after this one count as delay: a close, a break or a holiday is not one.
		lastTime := rows[len(rows)-1].TimeMS
		lastEnd := grid.BarEnd(lastTime)
		nowMS := f.Deps.TimeMS()
		barNum := int64(0)
		if nowMS-lastEnd > tfMSecs {
			barNum = int64(grid.Count(grid.Next(lastTime), grid.Align(nowMS)))
		}
		if barNum >= 1 && tfMSecs >= 60000 {
			f.Deps.Logger().Warn(fmt.Sprintf("%s/%s bar too late, delay %v bars, %v", pair, timeFrame, barNum, lastTime))
		}
	}
	return nil
}

func (f *Feeder) filterHistoricalCoverageRows(timeframe string, rows []*orm.DataSeries) []*orm.DataSeries {
	if f.coverage == nil {
		return rows
	}
	for _, state := range f.States {
		if state.TimeFrame == timeframe && state.PhysicalOnly {
			return rows
		}
	}
	for index, row := range rows {
		if ormSeries.HistoricalCoverageAllowsWithOptions(f.coverage, f.Instrument, timeframe, row.TimeMS, f.klineOptions()) {
			continue
		}
		filtered := append([]*orm.DataSeries(nil), rows[:index]...)
		for _, remaining := range rows[index+1:] {
			if ormSeries.HistoricalCoverageAllowsWithOptions(f.coverage, f.Instrument, timeframe, remaining.TimeMS, f.klineOptions()) {
				filtered = append(filtered, remaining)
			}
		}
		return filtered
	}
	return rows
}

func (f *Feeder) klineOptions() ormStorage.KlineRuntimeOptions {
	if f == nil {
		return (*RuntimeDeps)(nil).KlineOptions()
	}
	return f.Deps.KlineOptions()
}

func trimSeriesEnd(rows []*orm.DataSeries, cutEnd int64) []*orm.DataSeries {
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i] != nil && rows[i].TimeMS <= cutEnd {
			return rows[:i+1]
		}
	}
	return nil
}

func buildAggSeriesWithSymbolState(symbols *ormCatalog.Catalog, exs *orm.Instrument, tf string,
	rows []*orm.DataSeries, toTFMSecs int64, preFire float64, prev []*orm.DataSeries, fromTFMS int64,
	opts ...bool,
) ([]*orm.DataSeries, bool, *errs.Error) {
	isWarmUp := false
	if len(opts) > 0 {
		isWarmUp = opts[len(opts)-1]
	}
	// Buckets follow the instrument's calendar (the epoch grid around the clock).
	aggRows, lastOk, err := orm.ResampleDataSeriesWithSymbolState(symbols, exs, tf, rows, prev,
		toTFMSecs, preFire, fromTFMS, symbols.Calendar(exs), isWarmUp)
	if err != nil {
		return nil, false, errs.New(core.ErrInvalidBars, err)
	}
	return aggRows, lastOk, nil
}

func buildAggSeries(deps *RuntimeDeps, exs *orm.Instrument, tf string,
	rows []*orm.DataSeries, toTFMSecs int64, preFire float64, prev []*orm.DataSeries, fromTFMS int64,
	opts ...bool,
) ([]*orm.DataSeries, bool, *errs.Error) {
	if deps == nil {
		return nil, false, errs.NewMsg(core.ErrBadConfig, "series aggregation requires explicit runtime dependencies")
	}
	return buildAggSeriesWithSymbolState(deps.Symbols, exs, tf, rows, toTFMSecs, preFire, prev, fromTFMS, opts...)
}

type IDataFeeder interface {
	GetSymbol() string
	GetSid() int32
	/*
		SubTfs Subscribe to data for a specified time period for the current target. Multiple 为当前标的订阅指定时间周期的数据，可多个
	*/
	SubTfs(timeFrames []string, delOther bool) []string
	/*
		WarmTfs The preheating time period gives the number of K lines to the specified time. 预热时间周期给定K线数量到指定时间
	*/
	WarmTfs(curMS int64, tfNums map[string]int, pBar *cliui.PrgBar) (int64, map[string][2]int, *errs.Error)
	// onNewData feeds closed source bars of timeframe barTfMSecs; it reports whether the finest timeframe of the
	// feeder closed a bar.
	OnNewData(barTfMSecs int64, rows []*orm.DataSeries) (bool, *errs.Error)
	GetStates() []*pipeline.BarAssembler
}

/*
SeriesFeeder
Each Feeder corresponds to a trading pair. Can contain multiple time dimensions. Real use.

Supports dynamic addition of time dimension.
Supports returning preheating data. Each strategy + trading pair is preheated independently throughout the entire process, and cross-preheating is not allowed to avoid btime contamination.

Backtest mode: Use derived structure: DbSeriesFeeder

Real mode: Subscribe to new data for this trading pair's time period and execute a callback when it is awakened.
Check whether this trading pair has been refreshed in the spider monitor. If not, send a message to the crawler monitor.
每个Feeder对应一个交易对。可包含多个时间维度。实盘使用。

	支持动态添加时间维度。
	支持返回预热数据。每个策略+交易对全程单独预热，不可交叉预热，避免btime被污染。

	回测模式：使用派生结构体：DbSeriesFeeder

	实盘模式：订阅此交易对时间周期的新数据，被唤起时执行回调。
	检查此交易对是否已在spider监听刷新，如没有则发消息给爬虫监听。
*/
type SeriesFeeder struct {
	Feeder
	PreFire  float64        // Ratio of triggering bar early 提前触发bar的比率
	warmNums map[string]int // Preheating quantity in each cycle 各周期预热数量
	ShowLog  bool
}

// NewSeriesFeeder binds all runtime-owned data dependencies to
// the feeder.
func NewSeriesFeeder(deps *RuntimeDeps, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "series feeder requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "series feeder requires explicit strategy state")
	}
	if err := ValidateFeederRuntimeIdentity(deps, exs); err != nil {
		return nil, err
	}
	return NewSeriesFeederFor(deps, deps.Symbols, exs, callBack, showLog)
}

func ValidateFeederRuntimeIdentity(deps *RuntimeDeps, exs *orm.Instrument) *errs.Error {
	if exs == nil {
		return errs.NewMsg(errs.CodeParamRequired, "feeder symbol is required")
	}
	// the identity is that of the instrument's market: its data venue and the venue's market type
	exchange, market, err := deps.For(exs).ResolveIdentity()
	if err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	if exs.Scope != exchange && !deps.Symbols.OnVenue(exs, exchange) {
		return errs.NewMsg(core.ErrBadConfig, "feeder symbol identity %q (%s/%s) does not match runtime %q/%q", exs.Key(), exs.Asset, exs.Kind, exchange, market)
	}
	// Membership of a configured market, as the catalog decides it (exg.MarketCtx.Accepts on asset/kind/quote/
	// settle). Not a storage or download key.
	if deps.Symbols.MarketOf(exs) == nil && !deps.IsBacktest() {
		// an instrument outside the configured markets is only a back-test reference; live data needs a market
		return errs.NewMsg(core.ErrBadConfig, "feeder symbol identity %q (%s/%s) does not match runtime %q/%q: add a market for it to `markets`", exs.Key(), exs.Asset, exs.Kind, exchange, market)
	}
	return nil
}

func NewSeriesFeederFor(deps *RuntimeDeps, symbols *ormCatalog.Catalog, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "series feeder requires explicit runtime dependencies")
	}
	// the feeder reads the data venue of its instrument's market for its whole life
	deps = deps.For(exs)
	sess, conn, err := deps.Conn()
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	if symbols != nil {
		sess = ormCatalog.On(sess).WithSeriesCatalog(symbols)
	}
	adjust, err := newFeederAdjust(deps, sess, exs)
	if err != nil {
		return nil, err
	}
	// The bar grid of the instrument: load its calendar for the run before any bar is read.
	if calErr := EnsureCalendars(deps, []*orm.Instrument{exs}); calErr != nil {
		if deps.IsLive() {
			deps.Logger().Warn("load trading calendar fail", zap.String("pair", exs.Symbol), zap.Error(calErr))
		} else {
			return nil, calErr
		}
	}
	preFire := deps.PreFire()
	coverage := historicalCoverageForFeederWithRuntime(deps, exs.Symbol)
	return &SeriesFeeder{
		Feeder: Feeder{
			Instrument: exs,
			Symbols:    symbols,
			Deps:       deps,
			CallBack:   callBack,
			TfBars:     make(map[string][]*orm.DataSeries),
			Adjust:     adjust,
			coverage:   coverage,
		},
		PreFire: preFire,
		ShowLog: showLog,
	}, nil
}

func historicalCoverageForFeederWithRuntime(deps *RuntimeDeps, symbol string) *config.HistoricalCoverageConfig {
	if deps == nil {
		return nil
	}
	options := deps.KlineOptions()
	if !options.StrictReplay || options.HistoricalCoverage == nil {
		return nil
	}
	return deps.Coverage(symbol)
}

func (f *SeriesFeeder) WarmTfs(curMS int64, tfNums map[string]int, pBar *cliui.PrgBar) (int64, map[string][2]int, *errs.Error) {
	if len(tfNums) == 0 {
		// Replay after an adjustment change: every timeframe warmed so far, with its largest window.
		tfNums = f.warmNums
		if len(tfNums) == 0 {
			return 0, nil, nil
		}
	} else {
		if f.warmNums == nil {
			f.warmNums = make(map[string]int, len(tfNums))
		}
		for tf, num := range tfNums {
			f.warmNums[tf] = max(f.warmNums[tf], num)
		}
	}
	// The warm-up window ends at curMS: bars before it are history seen from there.
	if err := f.anchorWarmUp(curMS); err != nil {
		return 0, nil, err
	}
	maxEndMs := int64(0)
	skips := make(map[string][2]int)
	// a replay after an adjustment change keeps the position of the coarse loader: it is already past the window
	hourDone := f.Hour == nil || f.Adjust.replaying
	for _, tf := range SortedTimeframes(tfNums) {
		warmNum := tfNums[tf]
		tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
		endMS := f.Calendar().Bind(tfMSecs).Align(curMS)
		if tfMSecs < int64(60000) || warmNum <= 0 {
			maxEndMs = max(maxEndMs, endMS)
			continue
		}
		bars, err := f.getTfKlines(tf, endMS, warmNum, pBar)
		if err != nil {
			return 0, nil, err
		}
		bars = f.filterHistoricalCoverageRows(tf, bars)
		if len(bars) == 0 && f.ShowLog {
			skips[fmt.Sprintf("%s_%s", f.Symbol, tf)] = [2]int{warmNum, 0}
			continue
		}
		if warmNum != len(bars) && f.ShowLog {
			skips[fmt.Sprintf("%s_%s", f.Symbol, tf)] = [2]int{warmNum, len(bars)}
		}
		curEnd, err := f.WarmTfWithErr(tf, bars)
		if err != nil {
			return 0, nil, err
		}
		if !hourDone && tfMSecs == f.Hour.TFMSecs {
			f.Hour.SetSeek(curEnd)
			hourDone = true
		}
		maxEndMs = max(maxEndMs, curEnd)
	}
	if !hourDone && maxEndMs > 0 {
		f.Hour.SetSeek(f.Calendar().Bind(f.Hour.TFMSecs).Align(maxEndMs))
	}
	return maxEndMs, skips, nil
}

func (f *SeriesFeeder) WarmTfWithErr(tf string, rows []*orm.DataSeries) (int64, *errs.Error) {
	for _, row := range rows {
		if row == nil {
			return 0, errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot warm: pair=%s timeframe=%s", f.Symbol, tf)
		}
	}
	rows = f.filterHistoricalCoverageRows(tf, rows)
	if len(rows) == 0 {
		return 0, nil
	}
	f.IsWarmUp = true
	defer func() { f.IsWarmUp = false }()
	if f.FeedMode().Policy.Revisable {
		f.addTfKlines(tf, rows)
	}
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	// The start of the bar after the last warmed one (the caller's cursor is in bar-label space).
	lastMS := f.Calendar().Bind(tfMSecs).Next(rows[len(rows)-1].TimeMS)
	if f.Deps != nil && f.Deps.Strategies != nil {
		f.Deps.Strategies.ResetEnv(f.ID, tf)
	}
	if err := f.FireCallBacks(tf, tfMSecs, rows); err != nil {
		return 0, err
	}
	for _, sta := range f.States {
		if sta.TimeFrame == tf {
			sta.SubNextMS = lastMS
			break
		}
	}
	return lastMS, nil
}

/*
onNewBars
There is newly completed sub-period candle data, try to update
bars are K lines that have not been re-righted and will be re-righted internally.
有新完成的子周期蜡烛数据，尝试更新
bars 是未复权的K线，内部会进行复权
*/
func (f *SeriesFeeder) OnNewData(barTfMSecs int64, rows []*orm.DataSeries) (bool, *errs.Error) {
	done, err := f.ingest(barTfMSecs, rows)
	return len(done) > 0, err
}

func (f *SeriesFeeder) ingest(barTfMSecs int64, rows []*orm.DataSeries) ([]*orm.DataSeries, *errs.Error) {
	if len(rows) == 0 {
		return nil, nil
	}
	for _, row := range rows {
		if row == nil {
			return nil, errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot be processed: pair=%s", f.Symbol)
		}
	}
	var err *errs.Error
	// Incoming bars are raw: adjust them with the current anchor, after re-anchoring (event, replay of the
	// warm-up) when the instrument's factor changed by the time of these bars.
	if f.Adjust.Active() {
		var done bool
		var closed []*orm.DataSeries
		if rows, closed, done, err = f.adjustIncoming(barTfMSecs, rows); err != nil || done {
			return closed, err
		}
	}
	env := f.env()
	state := f.States[0]
	staMSecs := state.TFMS()
	var ohlcvs []*orm.DataSeries
	var lastOk bool
	if barTfMSecs < staMSecs {
		ohlcvs, lastOk, err = state.Merge(env, rows, barTfMSecs, f.PreFire, f.IsWarmUp)
		if err != nil {
			return nil, err
		}
	} else if barTfMSecs == staMSecs {
		ohlcvs, lastOk = rows, true
	} else {
		barTf := utils2.SecsToTF(int(barTfMSecs / 1000))
		return nil, errs.NewMsg(core.ErrInvalidBars, "bar intv invalid, %v expect %v, cur: %v", f.Symbol, state.TimeFrame, barTf)
	}
	if len(ohlcvs) == 0 {
		return nil, nil
	}
	// The time the newest source bar is complete at: coarse bars that ended by then can be read.
	endMS := f.Calendar().Bind(barTfMSecs).BarEnd(rows[len(rows)-1].TimeMS)
	var hourBars []*orm.DataSeries
	useHour := false
	hourMSecs := int64(3600000)
	firstReadHours := false
	if f.Hour != nil {
		useHour = true
		hourMSecs = f.Hour.TFMSecs
		firstReadHours = f.Hour.FirstRead
		hourBars = f.Hour.ReadTo(endMS, true)
		if f.Hour.LoadErr != nil {
			return nil, f.Hour.LoadErr
		}
		hourBars = f.Adjust.Apply(hourBars)
	}
	minState, minOhlcvs := state, ohlcvs
	var feedDerived func() *errs.Error
	derivedLast := false
	// 应该按周期从大到小触发
	if len(f.States) > 1 {
		// For the 2nd and subsequent coarse grains. OHLC updates from the first
		// Even if the first one is not completed, the coarser period dimension must be updated, otherwise data loss will occur
		// 对于第2个及后续的粗粒度。从第一个得到的OHLC更新
		// 即使第一个没有完成，也要更新更粗周期维度，否则会造成数据丢失
		if barTfMSecs < staMSecs {
			// The last unfinished data should be kept here
			// 这里应该保留最后未完成的数据
			ohlcvs, _, err = env.Resample(state.TimeFrame, rows, staMSecs, f.PreFire, nil, barTfMSecs, f.IsWarmUp)
			if err != nil {
				return nil, err
			}
		} else {
			// 前面过滤了>，这里一定相等
			ohlcvs = rows
		}
		feedDerived = func() *errs.Error {
			for i := len(f.States) - 1; i >= 1; i-- {
				state := f.States[i]
				curRows := ohlcvs
				srcMSecs := staMSecs
				if useHour && builtFromCoarse(state.TFSecs, int(hourMSecs/1000)) {
					if len(hourBars) == 0 {
						continue
					}
					curRows = hourBars
					srcMSecs = hourMSecs
				}
				if err := f.feedDerivedState(state, curRows, srcMSecs); err != nil {
					return err
				}
			}
			return nil
		}
		// A coarse bar completes together with the last bar of the finest timeframe. When the finest timeframe is
		// a refine_tf sub-timeframe (orders matched there, not on the coarse ones), it goes first: the orders see
		// the whole coarse bar (fills, StopBars expiry) before the strategy's callback of the coarse bar. Otherwise
		// (no refine_tf: the finest state is the strategy's own timeframe) the coarsest goes first, so an Info/Ref
		// timeframe closing together with the strategy bar runs before the strategy's callback.
		if !useHour && f.matchesOnFinestOnly() {
			derivedLast = true
		} else if err := feedDerived(); err != nil {
			return nil, err
		}
	}
	isWarmUp := false
	if useHour && builtFromCoarse(minState.TFSecs, int(hourMSecs/1000)) {
		if len(hourBars) == 0 {
			return nil, nil
		}
		minOhlcvs = hourBars
		lastOk = true
		isWarmUp = firstReadHours
	}
	//Subsequence period dimension <= current dimension. When receiving the data sent by the spider, there may be 3 or more ohlcvs
	//子序列周期维度<=当前维度。当收到spider发送的数据时，这里可能是3个或更多ohlcvs
	if isWarmUp {
		// 对于4h及以上的实盘时，第一次会读取1h的一些k线，应当视为预热
		f.IsWarmUp = true
	}
	doneBars, err := f.onStateOhlcvsWithErr(minState, minOhlcvs, lastOk)
	if err != nil {
		return nil, err
	}
	if isWarmUp {
		f.IsWarmUp = false
	}
	if derivedLast {
		if err := feedDerived(); err != nil {
			return nil, err
		}
	}
	return doneBars, nil
}

// matchesOnFinestOnly reports whether the orders of this run are matched on the finest timeframe of the feeder and
// on no coarser one (refine_tf): a backtest-only ordering rule of the bar callbacks, see ingest.
func (f *SeriesFeeder) matchesOnFinestOnly() bool {
	if f.Deps == nil || f.Deps.Env == nil || f.Deps.Core == nil || len(f.States) < 2 || !f.FeedMode().Backtest {
		return false
	}
	// Only a refine sub-timeframe goes first. Without refine_tf States[0] is the strategy's own (finest) timeframe,
	// and the coarser Info/Ref timeframes closing with it still fire before its callback (coarse to fine).
	if !f.Deps.Core.OrderMatchEnabled(f.States[0].TimeFrame) || !f.Deps.Core.IsRefineTimeFrame(f.States[0].TimeFrame) {
		return false
	}
	for _, st := range f.States[1:] {
		if f.Deps.Core.OrderMatchEnabled(st.TimeFrame) {
			return false
		}
	}
	return true
}

// feedDerivedState aggregates source bars of srcMSecs (the finest state's bars, or the coarse loader's) into a
// coarser state and fires its finished bars. A hole before the first row is recovered from the stored bars.
func (f *SeriesFeeder) feedDerivedState(state *pipeline.BarAssembler, curRows []*orm.DataSeries, srcMSecs int64) *errs.Error {
	mode := f.FeedMode()
	pol := mode.Policy
	if f.coverage != nil {
		pol.BatchSynthesis = false
	}
	agg, lastDone, deferred, err := state.Feed(f.env(), curRows, srcMSecs, f.PreFire, f.IsWarmUp, pol)
	if err != nil || deferred {
		return err
	}
	_, err = f.onStateOhlcvsWithErr(state, agg, lastDone)
	return err
}

// OnCoarseData feeds the states built from the coarse loader with its bars finished by endMS, without a bar of
// the finest timeframe: the stored fine bars have a hole there (or start later, or end earlier) while the
// coarse ones exist. The finest state and the states derived from it get nothing for that span.
func (f *SeriesFeeder) OnCoarseData(endMS int64) *errs.Error {
	if f.Hour == nil {
		return nil
	}
	if next := f.Hour.GetRow(); next != nil {
		if err := f.adjustCoarse(next.TimeMS); err != nil {
			return err
		}
	}
	hourBars := f.Hour.ReadTo(endMS, true)
	if f.Hour.LoadErr != nil {
		return f.Hour.LoadErr
	}
	if len(hourBars) == 0 {
		return nil
	}
	hourBars = f.Adjust.Apply(hourBars)
	hourMSecs := f.Hour.TFMSecs
	// coarsest first, as ingest does
	for i := len(f.States) - 1; i >= 1; i-- {
		state := f.States[i]
		if !builtFromCoarse(state.TFSecs, int(hourMSecs/1000)) {
			continue
		}
		if err := f.feedDerivedState(state, hourBars, hourMSecs); err != nil {
			return err
		}
	}
	return nil
}

func StrWarmLacks(skips map[string][2]int) string {
	if len(skips) == 0 {
		return ""
	}
	var b strings.Builder
	for k, arr := range skips {
		b.WriteString(k)
		b.WriteString(": ")
		lackPct := float64(arr[0]-arr[1]) * 100 / float64(arr[0])
		b.WriteString(strconv.FormatFloat(lackPct, 'f', 0, 64))
		b.WriteString("%, ")
	}
	var res = b.String()
	return res[:len(res)-2]
}
