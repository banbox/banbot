package data

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type FnDataSeries = func(evt *orm.DataSeries)
type FuncEnvEnd = func(evt *orm.DataSeries)
type FuncAdjEvent = func(evt *orm.AdjEvent)
type FnGetInt64 = func() int64

type PairTFCache struct {
	TimeFrame    string
	TFSecs       int
	exSymbol     *orm.Instrument
	physicalOnly bool
	SubNextMS    int64 // Record the start timestamp of the next bar expected to be received. If it is inconsistent, the bar is missing and needs to be queried and updated. 记录子周期K线下一个期待收到的bar起始时间戳，如果不一致，则出现了bar缺失，需查询更新。
	NextMS       int64 // 当前周期下一个K线期望的时间戳
	WaitBar      *orm.DataSeries
	Latest       *orm.DataSeries
	pend         []*orm.DataSeries // source bars of the open bucket not yet merged into WaitBar (see deferOpenBucket)
}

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
	symbols    *orm.Catalog
	deps       *RuntimeDeps
	States     []*PairTFCache
	hour       *TfSeriesLoader
	WaitData   *orm.DataSeries
	CallBack   FnDataSeries
	OnEnvEnd   FuncEnvEnd                   // A continuous series rolled to another contract: positions on the old one are closed first 连续合约换月，需先平仓
	OnAdjEvent FuncAdjEvent                 // extra observer of adjustment events, after the strategy state handled them
	tfBars     map[string][]*orm.DataSeries // warm-up cache per timeframe, adjusted with the current anchor
	adjust     feederAdjust                 // read-time price adjustment, see feeder_adjust.go
	// readWarm replaces the stored-bar read of the warm-up window (raw bars of tf ending before endMS, at most
	// limit); nil reads the database.
	readWarm func(tf string, endMS int64, limit int) ([]*orm.DataSeries, *errs.Error)
	// actionsAt replaces the corp_action read of an ex-date event; nil reads the database.
	actionsAt          func(sid int32, exMS int64) ([]*orm.CorpAction, error)
	isWarmUp           bool // Is it currently in preheating state? 当前是否预热状态
	coverage           *config.HistoricalCoverageConfig
	readKlineFields    klineFieldReader
	subscriptionFields map[string][]string
	// limitBand/limitCols track whether the bars carry the price band of their family, see limit_gap.go.
	limitBand int
	limitCols []string
	// mode holds the facts of the run that never change while bars flow, resolved once per feeder.
	mode feedMode
	// fieldPlans caches, per timeframe, whether bars need the stored-field enrichment pass.
	fieldPlans map[string]*klineFieldPlan
}

// feedMode is the run-constant part of the feeder's environment. It is resolved on first use (the first
// callback or schedule of the feeder, after the runtime is fully configured) so the per-bar path reads
// struct fields instead of walking RuntimeDeps (core flags, config view, market lookup).
type feedMode struct {
	ready     bool
	backtest  bool
	live      bool
	isolated  bool
	reference bool // a back-test reference instrument outside the configured markets
	timeRange *config.TimeTuple
}

func (f *Feeder) feedMode() *feedMode {
	m := &f.mode
	if !m.ready {
		d := f.deps
		m.backtest, m.live = d.isBacktest(), d.isLive()
		m.isolated = d != nil && d.IsolatedSubscriptions
		m.reference = m.backtest && d.IsReference(f.Instrument)
		m.timeRange = d.timeRange()
		m.ready = true
	}
	return m
}

// klineFieldPlan says whether the bars of one timeframe need enrichment with stored columns beyond the
// default OHLCV fields. It stays valid while the strategies' side-input job registry is unchanged
// (strat.State.InfoJobsVersion) and the feeder's own subscription fields are the same.
type klineFieldPlan struct {
	ver   uint64
	extra []string
	need  bool
}

// needEnrich reports whether bars of tf must go through the stored-field enrichment pass.
func (f *Feeder) needEnrich(tf string) bool {
	var strategies *strat.State
	if f.deps != nil {
		strategies = f.deps.Strategies
	}
	ver := strategies.InfoJobsVersion()
	extra := f.subscriptionFields[tf]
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
	plan.need = klineFieldsNeedEnrich(f.deps, f.Instrument, tf, extra)
	return plan.need
}

func (f *Feeder) getStates() []*PairTFCache {
	return f.States
}

func (f *Feeder) getSymbol() string {
	return f.Symbol
}

func (f *Feeder) getSid() int32 {
	return f.ID
}

func (f *Feeder) getWaitData() *orm.DataSeries {
	return f.WaitData
}

func (f *Feeder) setWaitData(evt *orm.DataSeries) {
	f.WaitData = evt
}

/*
SubTfs
Add monitoring to States and return the newly added TimeFrames
添加监听到States中，返回新增的TimeFrames
*/
func (f *Feeder) SubTfs(timeFrames []string, delOther bool) []string {
	var oldTfs = make(map[string]bool)
	var stateMap = make(map[string]*PairTFCache)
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
	if f.deps.exchange() == nil {
		f.deps.logger().Warn("runtime exchange is required", zap.String("ex", f.Scope))
		return nil
	}
	adds := make([]string, 0, len(timeFrames))
	for _, tf := range timeFrames {
		if sta, ok := stateMap[tf]; ok {
			sta.physicalOnly = false
			delete(oldTfs, tf)
			continue
		}
		tfSecs := utils2.TFToSecs(tf)
		sta := &PairTFCache{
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
	var minDel *PairTFCache
	if delOther && len(oldTfs) > 0 {
		// Delete the time period passed in this time
		// 删除此次为传入的时间周期
		for tf := range oldTfs {
			if sta, ok := stateMap[tf]; ok {
				if sta.TFSecs == minTfSecs && (minDel == nil || comparePairTFCache(sta, minDel) < 0) {
					minDel = sta
				}
				delete(stateMap, tf)
			}
		}
	}
	var newStates = utils.ValsOfMap(stateMap)
	if len(newStates) == 0 {
		f.States = nil
		f.hour = nil
		return adds
	}
	// Sort all periods from small to large. The first one must be the least common multiple of all subsequent states, so that all subsequent states can be updated from the first one.
	// 对所有周期从小到大排序，第一个必须是后续所有states的最小公倍数，以便能从第一个更新后续所有
	slices.SortFunc(newStates, comparePairTFCache)
	coarseTF, hourSecs := coarseTimeframe(f.Calendar(), newStates[0].TFSecs)
	maxTfSecs := newStates[len(newStates)-1].TFSecs
	if maxTfSecs > hourSecs {
		// 1h及以上k线，不应从小周期k线归集，否则会有差异，应直接使用数据库从交易所获取的。
		if _, ok := stateMap[coarseTF]; !ok {
			// 当需要1h以上级别数据，但未订阅1h时，需插入1h，以便后续从1h归集
			sta := &PairTFCache{
				TimeFrame:    coarseTF,
				TFSecs:       hourSecs,
				physicalOnly: true,
			}
			stateMap[coarseTF] = sta
			newStates = utils.ValsOfMap(stateMap)
			slices.SortFunc(newStates, comparePairTFCache)
		}
	}
	secs := make([]int, len(newStates))
	for i, v := range newStates {
		secs[i] = v.TFSecs
	}
	minSecs := utils.GcdInts(secs)
	if minSecs != newStates[0].TFSecs {
		if minDel != nil && minDel.TFSecs == minSecs {
			newStates = append([]*PairTFCache{minDel}, newStates...)
		} else {
			minTf := utils2.SecsToTF(minSecs)
			newStates = append([]*PairTFCache{{TFSecs: minSecs, TimeFrame: minTf}}, newStates...)
		}
	}
	if maxTfSecs >= hourSecs {
		consumerTf := physicalConsumerTimeframe(newStates, coarseTF)
		// 使用1h及以上周期数据，额外添加1h的loader
		// 当使用DBSeriesFeeder时，如果最小周期是1h，应将f.hour置为nil
		if f.hour == nil || f.hour.Timeframe != coarseTF {
			f.hour = newTfSeriesLoader(f.deps, f.symbols, f.Instrument, coarseTF)
		}
		f.hour.allowPhysicalRead = consumerTf != ""
		f.hour.physicalConsumerTimeframe = consumerTf
	} else {
		f.hour = nil
	}
	f.States = newStates
	return adds
}

// coarseTimeframe is the stored timeframe the coarse loader of a feeder (Feeder.hour) reads, from which the
// states of that length and longer are built instead of from the finest subscribed bars. Around the clock it is
// 1h. On a session calendar the daily bars are stored as downloaded, so a feeder whose finest timeframe is a
// day or longer reads 1d and never needs intraday history. A feeder that also has intraday timeframes keeps 1h
// and resamples it by the calendar.
func coarseTimeframe(cal *calendar.Calendar, minTFSecs int) (string, int) {
	if !cal.Full() && minTFSecs >= 86400 {
		return "1d", 86400
	}
	return "1h", 3600
}

func (f *Feeder) coarseTF() (string, int) {
	if f.hour != nil && f.hour.Timeframe != "" {
		return f.hour.Timeframe, int(f.hour.TFMSecs / 1000)
	}
	minSecs := 0
	if len(f.States) > 0 {
		minSecs = f.States[0].TFSecs
	}
	return coarseTimeframe(f.Calendar(), minSecs)
}

func physicalConsumerTimeframe(states []*PairTFCache, coarse ...string) string {
	coarseTF := "1h"
	if len(coarse) > 0 && coarse[0] != "" {
		coarseTF = coarse[0]
	}
	hourSecs := utils2.TFToSecs(coarseTF)
	physical := false
	var consumer *PairTFCache
	for _, state := range states {
		if state.TimeFrame == coarseTF && state.physicalOnly {
			physical = true
		}
		if state.TFSecs > hourSecs && (consumer == nil || state.TFSecs > consumer.TFSecs) {
			consumer = state
		}
	}
	if !physical || consumer == nil {
		return ""
	}
	return consumer.TimeFrame
}

func comparePairTFCache(a, b *PairTFCache) int {
	if order := cmp.Compare(a.TFSecs, b.TFSecs); order != 0 {
		return order
	}
	return cmp.Compare(a.TimeFrame, b.TimeFrame)
}

/*
Update State and trigger callback (internal automatic restoration)
bars original unweighted K-line
更新State并触发回调（内部自动复权）
bars 原始未复权的K线
*/
func (f *Feeder) onStateOhlcvs(state *PairTFCache, rows []*orm.DataSeries, lastOk bool) []*orm.DataSeries {
	finishRows, err := f.onStateOhlcvsWithErr(state, rows, lastOk)
	if err != nil {
		f.deps.logger().Error("fire kline callback fail", zap.String("pair", f.Symbol), zap.Error(err))
	}
	return finishRows
}

func (f *Feeder) onStateOhlcvsWithErr(state *PairTFCache, rows []*orm.DataSeries, lastOk bool) ([]*orm.DataSeries, *errs.Error) {
	for _, row := range rows {
		if row == nil {
			return nil, errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot update state: pair=%s timeframe=%s", f.Symbol, state.TimeFrame)
		}
	}
	if !state.physicalOnly && !lastOk && len(rows) > 0 && f.coverage != nil &&
		!orm.HistoricalCoverageAllowsWithOptions(f.coverage, f.Instrument, state.TimeFrame,
			rows[len(rows)-1].TimeMS, f.klineOptions()) {
		lastOk = true
	}
	rows = f.filterHistoricalCoverageRows(state.TimeFrame, rows)
	if len(rows) == 0 {
		return nil, nil
	}
	latest := rows[len(rows)-1]
	previousLatest, previousWait := state.Latest, state.WaitBar
	state.Latest = latest
	isolated := f.feedMode().isolated
	if isolated && previousLatest != nil && previousLatest.TimeMS > latest.TimeMS {
		state.Latest = previousLatest
	}
	if state.WaitBar != nil && state.WaitBar.TimeMS < rows[0].TimeMS {
		rows = append([]*orm.DataSeries{state.WaitBar}, rows...)
	}
	state.WaitBar = nil
	finishRows := rows
	if !lastOk {
		finishRows = rows[:len(rows)-1]
		state.WaitBar = latest
	}
	if isolated && previousWait != nil && previousWait.TimeMS > latest.TimeMS {
		state.WaitBar = previousWait
	}
	tfMSecs := int64(state.TFSecs * 1000)
	for len(finishRows) > 0 && finishRows[0].TimeMS < state.NextMS && !isolated {
		finishRows = finishRows[1:]
	}
	if len(finishRows) > 0 {
		state.NextMS = max(state.NextMS, f.Calendar().NextBar(tfMSecs, finishRows[len(finishRows)-1].TimeMS))
		f.addTfKlines(state.TimeFrame, finishRows)
		if err := f.fireCallBacks(state.TimeFrame, tfMSecs, finishRows); err != nil {
			return finishRows, err
		}
	}
	return finishRows, nil
}

func (f *Feeder) getTfKlines(tf string, endMS int64, limit int, pBar *utils.PrgBar) ([]*orm.DataSeries, *errs.Error) {
	rows, _ := f.tfBars[tf]
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	if len(rows) > 0 && f.Calendar().NextBar(tfMSecs, rows[len(rows)-1].TimeMS) == endMS {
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
	if f.readWarm != nil {
		fetchedRows, err := f.readWarm(tf, endMS, limit)
		if err != nil {
			return nil, err
		}
		fetchedRows = f.adjust.apply(fetchedRows)
		f.tfBars[tf] = fetchedRows
		return fetchedRows, nil
	}
	exchange := f.deps.exchange()
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
	}
	sess, conn, err := f.deps.conn()
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	if f.symbols != nil {
		sess = sess.WithSeriesCatalog(f.symbols)
	}
	_, fetchedRows, err := sess.AutoFetchSeriesWithOptions(exchange, f.Instrument, tf, 0, endMS, limit, false, pBar,
		f.deps.KlineOptions())
	if err != nil {
		return nil, err
	}
	// Stored bars are raw: adjust them with the feeder's anchor before they are cached or replayed.
	fetchedRows = f.adjust.apply(fetchedRows)
	f.tfBars[tf] = fetchedRows
	return fetchedRows, nil
}

func (f *Feeder) addTfKlines(tf string, rows []*orm.DataSeries) {
	olds, _ := f.tfBars[tf]
	if f.deps != nil && f.deps.IsolatedSubscriptions {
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
	numTACache := f.deps.numTACache()
	if len(olds) > numTACache*2 {
		olds = olds[len(olds)-numTACache*3/2:]
	}
	f.tfBars[tf] = append(olds, rows...)
}

func (f *Feeder) fireCallBacks(timeFrame string, tfMSecs int64, rows []*orm.DataSeries) *errs.Error {
	isLive := f.feedMode().live
	pair := f.Symbol
	for _, row := range rows {
		if row == nil {
			return errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot be sent: pair=%s timeframe=%s", pair, timeFrame)
		}
	}
	rows = f.filterHistoricalCoverageRows(timeFrame, rows)
	if f.needEnrich(timeFrame) {
		var err *errs.Error
		rows, err = enrichStoredKlineFieldsWithRuntimeDepsAndReader(f.deps, f.Instrument, timeFrame, rows, f.readKlineFields, f.subscriptionFields[timeFrame])
		if err != nil {
			f.deps.logger().Error("enrich stored kline fields fail", zap.String("pair", pair), zap.String("tf", timeFrame), zap.Error(err))
			return err
		}
	}
	mode := f.feedMode()
	referenceMarket, isolated, backtest, timeRange := mode.reference, mode.isolated, mode.backtest, mode.timeRange
	// A bar is known at its end: TimeMS + timeframe around the clock, the end of its last session otherwise.
	cal := f.Calendar()
	for _, row := range rows {
		barEnd := cal.BarEnd(tfMSecs, row.TimeMS)
		if !referenceMarket && (!isLive || f.isWarmUp) && !isolated {
			f.deps.setTimeMS(barEnd)
		}
		evt := row.CloneWithExSymbol(f.Instrument)
		evt.TimeFrame = timeFrame
		isWarmUp := f.isWarmUp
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
	if isLive && !f.isWarmUp && len(rows) > 0 {
		// 检查是否延迟
		// Only bars the calendar expects after this one count as delay: a close, a break or a holiday is not one.
		lastTime := rows[len(rows)-1].TimeMS
		lastEnd := cal.BarEnd(tfMSecs, lastTime)
		nowMS := f.deps.timeMS()
		barNum := int64(0)
		if nowMS-lastEnd > tfMSecs {
			barNum = int64(cal.BarCount(tfMSecs, cal.NextBar(tfMSecs, lastTime), cal.Align(tfMSecs, nowMS)))
		}
		if barNum >= 1 && tfMSecs >= 60000 {
			f.deps.logger().Warn(fmt.Sprintf("%s/%s bar too late, delay %v bars, %v", pair, timeFrame, barNum, lastTime))
		}
	}
	return nil
}

func (f *Feeder) filterHistoricalCoverageRows(timeframe string, rows []*orm.DataSeries) []*orm.DataSeries {
	if f.coverage == nil {
		return rows
	}
	for _, state := range f.States {
		if state.TimeFrame == timeframe && state.physicalOnly {
			return rows
		}
	}
	for index, row := range rows {
		if orm.HistoricalCoverageAllowsWithOptions(f.coverage, f.Instrument, timeframe, row.TimeMS, f.klineOptions()) {
			continue
		}
		filtered := append([]*orm.DataSeries(nil), rows[:index]...)
		for _, remaining := range rows[index+1:] {
			if orm.HistoricalCoverageAllowsWithOptions(f.coverage, f.Instrument, timeframe, remaining.TimeMS, f.klineOptions()) {
				filtered = append(filtered, remaining)
			}
		}
		return filtered
	}
	return rows
}

func (f *Feeder) klineOptions() orm.KlineRuntimeOptions {
	if f == nil {
		return (*RuntimeDeps)(nil).KlineOptions()
	}
	return f.deps.KlineOptions()
}

func latestSeriesOHLCV(rows []*orm.DataSeries) bool {
	return len(rows) > 0 && rows[len(rows)-1] != nil && rows[len(rows)-1].HasOHLCV()
}

func trimSeriesEnd(rows []*orm.DataSeries, cutEnd int64) []*orm.DataSeries {
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i] != nil && rows[i].TimeMS <= cutEnd {
			return rows[:i+1]
		}
	}
	return nil
}

func buildAggSeriesWithSymbolState(symbols *orm.Catalog, exs *orm.Instrument, tf string,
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

func buildAggSeriesWithRuntimeDeps(deps *RuntimeDeps, exs *orm.Instrument, tf string,
	rows []*orm.DataSeries, toTFMSecs int64, preFire float64, prev []*orm.DataSeries, fromTFMS int64,
	opts ...bool,
) ([]*orm.DataSeries, bool, *errs.Error) {
	if deps == nil {
		return nil, false, errs.NewMsg(core.ErrBadConfig, "series aggregation requires explicit runtime dependencies")
	}
	return buildAggSeriesWithSymbolState(deps.Symbols, exs, tf, rows, toTFMSecs, preFire, prev, fromTFMS, opts...)
}

type IDataFeeder interface {
	getSymbol() string
	getSid() int32
	getWaitData() *orm.DataSeries
	setWaitData(evt *orm.DataSeries)
	/*
		SubTfs Subscribe to data for a specified time period for the current target. Multiple 为当前标的订阅指定时间周期的数据，可多个
	*/
	SubTfs(timeFrames []string, delOther bool) []string
	/*
		WarmTfs The preheating time period gives the number of K lines to the specified time. 预热时间周期给定K线数量到指定时间
	*/
	WarmTfs(curMS int64, tfNums map[string]int, pBar *utils.PrgBar) (int64, map[string][2]int, *errs.Error)
	onNewData(barTfMSecs int64, rows []*orm.DataSeries) (bool, *errs.Error)
	getStates() []*PairTFCache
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
	showLog  bool
}

// NewSeriesFeederWithRuntimeDeps binds all runtime-owned data dependencies to
// the feeder.
func NewSeriesFeederWithRuntimeDeps(deps *RuntimeDeps, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "series feeder requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "series feeder requires explicit strategy state")
	}
	if err := validateFeederRuntimeIdentity(deps, exs); err != nil {
		return nil, err
	}
	return newSeriesFeeder(deps, deps.Symbols, exs, callBack, showLog)
}

func validateFeederRuntimeIdentity(deps *RuntimeDeps, exs *orm.Instrument) *errs.Error {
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
	if deps.Symbols.MarketOf(exs) == nil && !deps.isBacktest() {
		// an instrument outside the configured markets is only a back-test reference; live data needs a market
		return errs.NewMsg(core.ErrBadConfig, "feeder symbol identity %q (%s/%s) does not match runtime %q/%q: add a market for it to `markets`", exs.Key(), exs.Asset, exs.Kind, exchange, market)
	}
	return nil
}

func newSeriesFeeder(deps *RuntimeDeps, symbols *orm.Catalog, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "series feeder requires explicit runtime dependencies")
	}
	// the feeder reads the data venue of its instrument's market for its whole life
	deps = deps.For(exs)
	sess, conn, err := deps.conn()
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	if symbols != nil {
		sess = sess.WithSeriesCatalog(symbols)
	}
	adjust, err := newFeederAdjust(deps, sess, exs)
	if err != nil {
		return nil, err
	}
	// The bar grid of the instrument: load its calendar for the run before any bar is read.
	if calErr := EnsureCalendars(deps, []*orm.Instrument{exs}); calErr != nil {
		if deps.isLive() {
			deps.logger().Warn("load trading calendar fail", zap.String("pair", exs.Symbol), zap.Error(calErr))
		} else {
			return nil, calErr
		}
	}
	preFire := deps.preFire()
	coverage := historicalCoverageForFeederWithRuntime(deps, exs.Symbol)
	return &SeriesFeeder{
		Feeder: Feeder{
			Instrument: exs,
			symbols:    symbols,
			deps:       deps,
			CallBack:   callBack,
			tfBars:     make(map[string][]*orm.DataSeries),
			adjust:     adjust,
			coverage:   coverage,
		},
		PreFire: preFire,
		showLog: showLog,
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
	return deps.coverage(symbol)
}

func (f *SeriesFeeder) WarmTfs(curMS int64, tfNums map[string]int, pBar *utils.PrgBar) (int64, map[string][2]int, *errs.Error) {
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
	hourDone := f.hour == nil || f.adjust.replaying
	for _, tf := range sortedTimeframes(tfNums) {
		warmNum := tfNums[tf]
		tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
		endMS := f.Calendar().Align(tfMSecs, curMS)
		if tfMSecs < int64(60000) || warmNum <= 0 {
			maxEndMs = max(maxEndMs, endMS)
			continue
		}
		bars, err := f.getTfKlines(tf, endMS, warmNum, pBar)
		if err != nil {
			return 0, nil, err
		}
		bars = f.filterHistoricalCoverageRows(tf, bars)
		if len(bars) == 0 && f.showLog {
			skips[fmt.Sprintf("%s_%s", f.Symbol, tf)] = [2]int{warmNum, 0}
			continue
		}
		if warmNum != len(bars) && f.showLog {
			skips[fmt.Sprintf("%s_%s", f.Symbol, tf)] = [2]int{warmNum, len(bars)}
		}
		curEnd, err := f.warmTfWithErr(tf, bars)
		if err != nil {
			return 0, nil, err
		}
		if !hourDone && tfMSecs == f.hour.TFMSecs {
			f.hour.SetSeek(curEnd)
			hourDone = true
		}
		maxEndMs = max(maxEndMs, curEnd)
	}
	if !hourDone && maxEndMs > 0 {
		f.hour.SetSeek(f.Calendar().Align(f.hour.TFMSecs, maxEndMs))
	}
	return maxEndMs, skips, nil
}

/*
WarmTfs
Warm-up cycle data. When dynamically adding cycles to an existing HistDataFeeder, this method should be called to warm up the data.
If TaEnv already exists it will be reset.

LiveFeeder should also call this function when initializing
The incoming bars are the K-lines after the restoration of rights.

Returns the ending timestamp (i.e. the starting timestamp of the next bar)
预热周期数据。当动态添加周期到已有的HistDataFeeder时，应调用此方法预热数据。
如果TaEnv已存在会被重置。

	LiveFeeder在初始化时也应当调用此函数
	传入的bars是复权后的K线

返回结束的时间戳（即下一个bar开始时间戳）
*/
func (f *SeriesFeeder) warmTf(tf string, rows []*orm.DataSeries) int64 {
	lastMS, err := f.warmTfWithErr(tf, rows)
	if err != nil {
		f.deps.logger().Error("warm kline callback fail", zap.String("pair", f.Symbol), zap.String("tf", tf), zap.Error(err))
		return 0
	}
	return lastMS
}

func (f *SeriesFeeder) warmTfWithErr(tf string, rows []*orm.DataSeries) (int64, *errs.Error) {
	for _, row := range rows {
		if row == nil {
			return 0, errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot warm: pair=%s timeframe=%s", f.Symbol, tf)
		}
	}
	rows = f.filterHistoricalCoverageRows(tf, rows)
	if len(rows) == 0 {
		return 0, nil
	}
	f.isWarmUp = true
	defer func() { f.isWarmUp = false }()
	if f.deps != nil && f.deps.IsolatedSubscriptions {
		f.addTfKlines(tf, rows)
	}
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	// The start of the bar after the last warmed one (the caller's cursor is in bar-label space).
	lastMS := f.Calendar().NextBar(tfMSecs, rows[len(rows)-1].TimeMS)
	if f.deps != nil && f.deps.Strategies != nil {
		if env, ok := f.deps.Strategies.Env(strat.EnvKey{Sid: f.ID, TF: tf}); ok {
			env.Reset()
		}
	}
	if err := f.fireCallBacks(tf, tfMSecs, rows); err != nil {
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
func (f *SeriesFeeder) onNewData(barTfMSecs int64, rows []*orm.DataSeries) (bool, *errs.Error) {
	if len(rows) == 0 {
		return false, nil
	}
	for _, row := range rows {
		if row == nil {
			return false, errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot be processed: pair=%s", f.Symbol)
		}
	}
	var err *errs.Error
	// Incoming bars are raw: adjust them with the current anchor, after re-anchoring (event, replay of the
	// warm-up) when the instrument's factor changed by the time of these bars.
	if f.adjust.active() {
		var done, fed bool
		if rows, fed, done, err = f.adjustIncoming(barTfMSecs, rows); err != nil || done {
			return fed, err
		}
	}
	state := f.States[0]
	staMSecs := int64(state.TFSecs * 1000)
	var ohlcvs []*orm.DataSeries
	var lastOk bool
	if barTfMSecs < staMSecs {
		var olds []*orm.DataSeries
		if state.WaitBar != nil {
			olds = append(olds, state.WaitBar)
		}
		ohlcvs, lastOk, err = buildAggSeriesWithRuntimeDeps(f.deps, f.Instrument, state.TimeFrame, rows,
			staMSecs, f.PreFire, olds, barTfMSecs, false, f.isWarmUp)
		if err != nil {
			return false, err
		}
	} else if barTfMSecs == staMSecs {
		ohlcvs, lastOk = rows, true
	} else {
		barTf := utils2.SecsToTF(int(barTfMSecs / 1000))
		return false, errs.NewMsg(core.ErrInvalidBars, "bar intv invalid, %v expect %v, cur: %v", f.Symbol, state.TimeFrame, barTf)
	}
	if len(ohlcvs) == 0 {
		return false, nil
	}
	// The time the newest source bar is complete at: coarse bars that ended by then can be read.
	endMS := f.Calendar().BarEnd(barTfMSecs, rows[len(rows)-1].TimeMS)
	var hourBars []*orm.DataSeries
	useHour := false
	hourMSecs := int64(3600000)
	firstReadHours := false
	if f.hour != nil {
		useHour = true
		hourMSecs = f.hour.TFMSecs
		firstReadHours = f.hour.FirstRead
		hourBars = f.hour.ReadTo(endMS, true)
		if f.hour.loadErr != nil {
			return false, f.hour.loadErr
		}
		hourBars = f.adjust.apply(hourBars)
	}
	minState, minOhlcvs := state, ohlcvs
	// 应该按周期从大到小触发
	if len(f.States) > 1 {
		// For the 2nd and subsequent coarse grains. OHLC updates from the first
		// Even if the first one is not completed, the coarser period dimension must be updated, otherwise data loss will occur
		// 对于第2个及后续的粗粒度。从第一个得到的OHLC更新
		// 即使第一个没有完成，也要更新更粗周期维度，否则会造成数据丢失
		if barTfMSecs < staMSecs {
			// The last unfinished data should be kept here
			// 这里应该保留最后未完成的数据
			ohlcvs, _, err = buildAggSeriesWithRuntimeDeps(f.deps, f.Instrument, state.TimeFrame, rows,
				staMSecs, f.PreFire, nil, barTfMSecs, false, f.isWarmUp)
			if err != nil {
				return false, err
			}
		} else {
			// 前面过滤了>，这里一定相等
			ohlcvs = rows
		}
		for i := len(f.States) - 1; i >= 1; i-- {
			state = f.States[i]
			curRows := ohlcvs
			srcMSecs := staMSecs
			if useHour && int64(state.TFSecs)*1000 >= hourMSecs {
				if len(hourBars) == 0 {
					continue
				}
				curRows = hourBars
				srcMSecs = hourMSecs
			}
			if err := f.feedDerivedState(state, curRows, srcMSecs); err != nil {
				return false, err
			}
		}
	}
	isWarmUp := false
	if useHour && int64(minState.TFSecs)*1000 >= hourMSecs {
		if len(hourBars) == 0 {
			return false, nil
		}
		minOhlcvs = hourBars
		lastOk = true
		isWarmUp = firstReadHours
	}
	//Subsequence period dimension <= current dimension. When receiving the data sent by the spider, there may be 3 or more ohlcvs
	//子序列周期维度<=当前维度。当收到spider发送的数据时，这里可能是3个或更多ohlcvs
	if isWarmUp {
		// 对于4h及以上的实盘时，第一次会读取1h的一些k线，应当视为预热
		f.isWarmUp = true
	}
	doneBars, err := f.onStateOhlcvsWithErr(minState, minOhlcvs, lastOk)
	if err != nil {
		return false, err
	}
	if isWarmUp {
		f.isWarmUp = false
	}
	return len(doneBars) > 0, nil
}

// feedDerivedState aggregates source bars of srcMSecs (the finest state's bars, or the coarse loader's) into a
// coarser state and fires its finished bars. A hole before the first row is recovered from the stored bars.
func (f *SeriesFeeder) feedDerivedState(state *PairTFCache, curRows []*orm.DataSeries, srcMSecs int64) *errs.Error {
	subEndMS := f.Calendar().NextBar(srcMSecs, curRows[len(curRows)-1].TimeMS)
	waitBefore := state.WaitBar
	olds, err := state.fillLacksWithRuntimeDeps(f.deps, f.Instrument, int(srcMSecs/1000), curRows[0].TimeMS, subEndMS)
	if err != nil {
		return err
	}
	if state.WaitBar != waitBefore {
		// rebuilt from stored (raw) bars
		state.WaitBar = f.adjust.applyOne(state.WaitBar)
	}
	olds = f.adjust.apply(olds)
	if state.WaitBar != waitBefore {
		// Gap recovery rebuilt the open bucket from stored bars, which already include the deferred rows.
		state.pend = nil
	}
	bigTfMSecs := int64(state.TFSecs * 1000)
	if len(olds) == 0 && f.deferOpenBucket(state, curRows, bigTfMSecs, srcMSecs) {
		state.pend = append(state.pend, curRows[0])
		return nil
	}
	if len(state.pend) > 0 {
		merged := make([]*orm.DataSeries, 0, len(state.pend)+len(curRows))
		merged = append(append(merged, state.pend...), curRows...)
		curRows, state.pend = merged, state.pend[:0]
	}
	if state.WaitBar != nil {
		olds = append(olds, state.WaitBar)
	}
	curOhlcvs, lastDone, err := buildAggSeriesWithRuntimeDeps(f.deps, f.Instrument, state.TimeFrame,
		curRows, bigTfMSecs, f.PreFire, olds, srcMSecs, false, f.isWarmUp)
	if err != nil {
		return err
	}
	_, err = f.onStateOhlcvsWithErr(state, curOhlcvs, lastDone)
	return err
}

// onCoarseData feeds the states built from the coarse loader with its bars finished by endMS, without a bar of
// the finest timeframe: the stored fine bars have a hole there (or start later, or end earlier) while the
// coarse ones exist. The finest state and the states derived from it get nothing for that span.
func (f *SeriesFeeder) onCoarseData(endMS int64) *errs.Error {
	if f.hour == nil {
		return nil
	}
	if next := f.hour.GetRow(); next != nil {
		if err := f.adjustCoarse(next.TimeMS); err != nil {
			return err
		}
	}
	hourBars := f.hour.ReadTo(endMS, true)
	if f.hour.loadErr != nil {
		return f.hour.loadErr
	}
	if len(hourBars) == 0 {
		return nil
	}
	hourBars = f.adjust.apply(hourBars)
	hourMSecs := f.hour.TFMSecs
	// coarsest first, as onNewData does
	for i := len(f.States) - 1; i >= 1; i-- {
		state := f.States[i]
		if int64(state.TFSecs)*1000 < hourMSecs {
			continue
		}
		if err := f.feedDerivedState(state, hourBars, hourMSecs); err != nil {
			return err
		}
	}
	return nil
}

// deferOpenBucket reports whether the source bar only extends the open bucket of a
// coarse state without finishing it, so that aggregating it can wait until the
// bucket closes. Re-aggregating the whole open bucket on every source bar costs
// O(bar count) per bucket for a result nobody reads: an unfinished bucket is
// only kept in state.WaitBar and the next call resumes from it. Deferring and
// resampling all the bars of the bucket in one call performs the same merges in
// the same order, so the finished bar is identical. Only plain backtest replay
// qualifies (no coverage rules, no isolated subscriptions), and the state must
// already hold the open bucket the bar belongs to.
var deferOpenBuckets = true // switched off by tests to compare against per-bar aggregation

func (f *SeriesFeeder) deferOpenBucket(state *PairTFCache, rows []*orm.DataSeries, toTFMS, fromTFMS int64) bool {
	if !deferOpenBuckets || state.WaitBar == nil || len(rows) != 1 || f.coverage != nil {
		return false
	}
	if m := f.feedMode(); m.isolated || !m.backtest {
		return false
	}
	start, finishes, ok := orm.OHLCVBucketStep(rows[0], toTFMS, f.PreFire, fromTFMS, f.Calendar())
	return ok && !finishes && start == state.WaitBar.TimeMS
}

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
	getNextMS() int64
	SetSeek(since int64)
	SetEndMS(ms int64)
	GetBatch() Batch
	RunBatch(bar Batch) *errs.Error
	CallNext()
	Type() string
	getSymbol() string
}

type IHistDataFeeder interface {
	IDataFeeder
	IHistFeeder
	// DownIfNeed Download the entire range of K lines, which needs to be called before SetSeek  下载整个范围的K线，需在SetSeek前调用
	DownIfNeed(sess *orm.Queries, exchange banexg.BanExchange, pBar *utils.PrgBar) *errs.Error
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
	symbols *orm.Catalog
	// coarseTurn is set between GetBatch and RunBatch of a batch that carries a bar of the coarse loader
	coarseTurn bool
	// rowBuf carries the single source bar through onNewData without a per-bar slice allocation.
	rowBuf [1]*orm.DataSeries
}

// coarseBatch is a bar of the coarse loader that is due before the next bar of the finest timeframe.
type coarseBatch struct {
	*orm.DataSeries
}

func (b coarseBatch) TimeMS() int64 {
	if b.DataSeries == nil {
		return 0
	}
	return b.DataSeries.TimeMS
}

func (f *DBSeriesFeeder) syncSymbolState() {
	state := f.symbols
	if state == nil {
		state = f.Feeder.symbols
	}
	if state == nil && f.TfSeriesLoader != nil {
		state = f.TfSeriesLoader.symbols
	}
	deps := f.deps
	if deps == nil {
		deps = f.Feeder.deps
	}
	if deps == nil && f.TfSeriesLoader != nil {
		deps = f.TfSeriesLoader.deps
	}
	if state == nil && deps != nil {
		state = deps.Symbols
	}
	f.symbols = state
	f.Feeder.symbols = state
	f.deps = deps
	f.Feeder.deps = deps
	if f.TfSeriesLoader != nil {
		f.TfSeriesLoader.symbols = state
		f.TfSeriesLoader.deps = deps
	}
}

/*
get the end timestamp of next bar
*/
func (f *DBSeriesFeeder) getNextMS() int64 {
	if f.coarseLeads() {
		return f.hour.nextMS
	}
	return f.nextMS
}

// coarseLeads reports whether the next bar of the coarse loader ends before the next bar of the finest
// timeframe does, which only happens where the stored fine bars are missing (a hole, a later start or an
// earlier end than the coarse bars). The replay is then driven by the coarse bar, so the timeframes built
// from the coarse loader keep closing on time instead of arriving in one burst when the fine bars resume.
func (f *DBSeriesFeeder) coarseLeads() bool {
	h := f.hour
	if h == nil || h.loadErr != nil || f.loadErr != nil || h.nextMS <= 0 || h.nextMS >= f.nextMS {
		return false
	}
	return f.feedMode().backtest && h.GetRow() != nil
}

func (f *DBSeriesFeeder) SetEndMS(ms int64) {
	f.EndMS = ms
	if f.hour != nil {
		f.hour.EndMS = ms
	}
}

func (f *DBSeriesFeeder) SetSeek(since int64) {
	f.syncSymbolState()
	f.TfSeriesLoader.SetSeek(since)
	if f.hour != nil {
		f.hour.SetSeek(since)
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
	coarseTF, _ := f.Feeder.coarseTF()
	if minTF == coarseTF {
		// 已有loader加载1h，将hour置为nil
		f.hour = nil
	}
	f.SetTimeFrame(minTF)
	consumerTf := physicalConsumerTimeframe(f.States, coarseTF)
	f.allowPhysicalRead = consumerTf != ""
	f.physicalConsumerTimeframe = consumerTf
	if f.hour != nil {
		f.hour.subscriptionFields = f.Feeder.subscriptionFields
		f.hour.BatchRows = f.TfSeriesLoader.BatchRows
		f.hour.BatchBytes = f.TfSeriesLoader.BatchBytes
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
	if f.loadErr != nil {
		return &seriesLoadErrorBatch{err: f.loadErr}
	}
	if f.coarseLeads() {
		f.coarseTurn = true
		return coarseBatch{DataSeries: f.hour.GetRow()}
	}
	row := f.GetRow()
	if row != nil {
		return SeriesBatch{DataSeries: row}
	}
	return nil
}

func (f *DBSeriesFeeder) RunBatch(batch Batch) *errs.Error {
	if failed, ok := batch.(*seriesLoadErrorBatch); ok {
		return failed.err
	}
	if coarse, ok := batch.(coarseBatch); ok {
		f.coarseTurn = false
		return f.onCoarseData(coarse.EndMS)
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
		evt.IsWarmUp = f.isWarmUp
		f.rowBuf[0] = evt
		_, err := f.onNewData(f.TFMSecs, f.rowBuf[:])
		f.rowBuf[0] = nil
		return err
	}
	return nil
}

// NewDBSeriesFeederWithRuntimeDeps binds the historical feeder to one
// runtime's exchange, clock, configuration, and symbol state.
func NewDBSeriesFeederWithRuntimeDeps(deps *RuntimeDeps, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical feeder requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical feeder requires explicit strategy state")
	}
	if err := validateFeederRuntimeIdentity(deps, exs); err != nil {
		return nil, err
	}
	return newDBSeriesFeeder(deps, deps.Symbols, exs, callBack, showLog)
}

func newDBSeriesFeeder(deps *RuntimeDeps, symbols *orm.Catalog, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical feeder requires explicit runtime dependencies")
	}
	deps = deps.For(exs)
	if deps.exchange() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
	}
	feeder, err := newSeriesFeeder(deps, symbols, exs, callBack, showLog)
	if err != nil {
		return nil, err
	}
	res := &DBSeriesFeeder{
		SeriesFeeder:   *feeder,
		TfSeriesLoader: newTfSeriesLoader(deps, symbols, exs, ""),
		symbols:        symbols,
	}
	return res, nil
}

/*
TfSeriesLoader 用于分批加载某个品种的指定周期K线，然后逐个读取的场景
*/
// backtestPgBatchRows is the page size of historical K-line reads on PostgreSQL.
const backtestPgBatchRows = 4000

type TfSeriesLoader struct {
	BatchRows          int
	BatchBytes         int64
	subscriptionFields map[string][]string
	*orm.Instrument
	symbols                   *orm.Catalog
	deps                      *RuntimeDeps
	Timeframe                 string
	TFMSecs                   int64
	allowPhysicalRead         bool
	physicalConsumerTimeframe string

	EndMS     int64
	FirstRead bool
	rowIdx    int // The index of the next Bar in the cache, -1 means it has ended 缓存中下一个Bar的索引，-1表示已结束
	caches    []*orm.DataSeries
	nextMS    int64 // The 13-digit millisecond end timestamp of the next bar, math.MaxInt32 indicates the end 下一个bar的结束13位毫秒时间戳，math.MaxInt32表示结束
	offsetMS  int64
	loadErr   *errs.Error
}

func (f *TfSeriesLoader) context() context.Context {
	return orm.WithSeriesReadByteLimit(f.deps.context(), f.BatchBytes)
}

func (f *TfSeriesLoader) questDB() bool {
	return f != nil && f.deps.isQuestDB()
}

func newTfSeriesLoader(deps *RuntimeDeps, symbols *orm.Catalog, exs *orm.Instrument, tf string) *TfSeriesLoader {
	tfMSecs := int64(0)
	if tf != "" {
		tfMSecs = int64(utils2.TFToSecs(tf) * 1000)
	}
	endMS := int64(0)
	if timeRange := deps.timeRange(); timeRange != nil {
		endMS = timeRange.EndMS
	}
	if deps.isLive() {
		// 实时模式下，EndMS截取为当前对齐时间
		endMS = deps.utcStamp()
		if tfMSecs > 0 {
			endMS = exs.Calendar().Align(tfMSecs, endMS)
		}
	}
	return &TfSeriesLoader{
		Instrument: exs,
		symbols:    symbols,
		deps:       deps,
		Timeframe:  tf,
		TFMSecs:    tfMSecs,
		EndMS:      endMS,
		FirstRead:  true,
	}
}

func (f *TfSeriesLoader) GetRow() *orm.DataSeries {
	if f.rowIdx < 0 || f.rowIdx >= len(f.caches) {
		return nil
	}
	return f.caches[f.rowIdx]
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
	f.EndMS = f.Calendar().Align(f.TFMSecs, f.EndMS)
	f.Reset(0)
}

func (f *TfSeriesLoader) Reset(since int64) {
	if since == 0 {
		// 这里不能为0，不然会从后往前读取K线，导致缺失
		since = core.MSMinStamp
	}
	f.rowIdx = 0
	f.nextMS = 0
	f.offsetMS = since
	f.caches = nil
	f.loadErr = nil
}

func (f *TfSeriesLoader) ReadTo(end int64, force bool) []*orm.DataSeries {
	// limit is the label of the first bar that is not complete at end: the exclusive bound of what can be read.
	// Around the clock it is end aligned down to the timeframe, and bars are compared against it. On a session
	// calendar bars end where their sessions end, so they are compared against end itself.
	cal := f.Calendar()
	limit := cal.Align(f.TFMSecs, end)
	if cal.Full() {
		end = limit
	}
	if force && f.EndMS < limit {
		f.EndMS = limit
		if f.nextMS == math.MaxInt64 {
			f.Reset(f.offsetMS)
		}
	}
	if f.rowIdx >= len(f.caches) {
		// 缓存为空，未读取完（f.rowIdx >= 0时必定nextMS < math.MaxInt64）
		f.SetNext()
	}
	var result []*orm.DataSeries
	for f.rowIdx >= 0 && f.rowIdx < len(f.caches) {
		row := f.caches[f.rowIdx]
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
func (f *TfSeriesLoader) DownIfNeed(sess *orm.Queries, exchange banexg.BanExchange, pBar *utils.PrgBar) *errs.Error {
	if f.Timeframe == "" || f.DelistMs > 0 {
		return nil
	}
	downTf, err := orm.GetDownTFFor(f.Instrument, f.Timeframe)
	if err != nil {
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return err
	}
	if sess == nil {
		var conn *pgxpool.Conn
		sess, conn, err = f.deps.conn()
		if err != nil {
			if pBar != nil {
				pBar.Add(core.StepTotal)
			}
			return err
		}
		defer conn.Release()
	}
	_, err = sess.DownOHLCV2DBForRequestedTFWithOptions(exchange, f.Instrument, downTf, f.Timeframe,
		f.deps.timeMS(), f.EndMS, pBar, f.deps.KlineOptions())
	return err
}

// dropUnfinishedTail removes trailing rows whose EndMS is later than nowMS.
// readFields is the projection the loader reads: the fields the strategies and the subscription ask for, plus
// the price band of the trading day for a bar family that stores it.
func (f *TfSeriesLoader) readFields() []string {
	var fields []string
	if f.deps != nil && f.deps.Strategies != nil {
		fields = f.deps.Strategies.CollectKlineSubFields(f.symbols, f.Instrument.ID, f.Timeframe)
	} else {
		// A dependency set without a strategy registry is still isolated; use
		// the base projection.
		fields = orm.NormalizeSeriesFields(orm.SeriesSourceKline, nil)
	}
	if extra := f.subscriptionFields[f.Timeframe]; len(extra) > 0 {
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

func (f *TfSeriesLoader) SetNext() {
	if f.loadErr != nil {
		return
	}
	if f.rowIdx+1 < len(f.caches) {
		f.rowIdx += 1
		f.nextMS = f.caches[f.rowIdx].EndMS
		return
	}
	// 检查是否还有可读取内容
	endMS := f.EndMS
	if endMS > 0 && f.nextMS >= endMS {
		f.rowIdx = -1
		f.caches = nil
		// 将nextMS置为math.MaxInt64前，应备份到offsetMS，以便实盘读取更新的k线
		f.offsetMS = max(f.offsetMS, f.nextMS)
		f.nextMS = math.MaxInt64
		return
	}
	// After the cache reading is completed, re-read the database
	// 缓存读取完毕，重新读取数据库
	if f.BatchRows > 0 || f.BatchBytes > 0 {
		f.caches = nil
	}
	batchSize := 3000
	backtest := f.deps.isBacktest()
	if backtest {
		// QuestDB performs better with fewer, larger range queries than many small ones.
		// PostgreSQL range scans are cheap per query, and every feeder keeps one decoded
		// page alive, so a smaller page bounds the resident set across many symbols.
		batchSize = 20000
		if !f.questDB() {
			batchSize = backtestPgBatchRows
		}
	}
	if f.BatchRows > 0 {
		batchSize = f.BatchRows
	}
	withUnFinish := !backtest
	fields := f.readFields()
	var rows []*orm.DataSeries
	var err *errs.Error
	const maxSeriesLoadRetries = 3
	for retry := 0; retry < maxSeriesLoadRetries; retry++ {
		rows = nil
		err = nil
		var sess *orm.Queries
		var conn *pgxpool.Conn
		var connErr *errs.Error
		sess, conn, connErr = f.deps.conn()
		if connErr != nil {
			err = connErr
		} else {
			sess = sess.WithReadContext(f.context())
			if f.symbols != nil {
				sess = sess.WithSeriesCatalog(f.symbols)
			}
			sess = sess.WithKlineRuntimeOptions(f.deps.KlineOptions())
			if f.allowPhysicalRead {
				_, rows, err = sess.GetPhysicalSeriesFieldsForConsumer(f.Instrument, f.Timeframe, fields,
					f.physicalConsumerTimeframe,
					f.offsetMS, endMS, batchSize, withUnFinish)
			} else {
				_, rows, err = sess.GetSeriesFields(f.Instrument, f.Timeframe, fields,
					f.offsetMS, endMS, batchSize, withUnFinish)
			}
			conn.Release()
		}
		if err == nil || err.Code != core.ErrDbConnFail || retry == maxSeriesLoadRetries-1 {
			break
		}
		f.deps.logger().Warn("retry loading kline after transient db connection failure",
			zap.String("pair", f.Symbol), zap.String("tf", f.Timeframe),
			zap.Int("attempt", retry+1), zap.Error(err))
		f.deps.sleep(time.Second * time.Duration(retry+1))
	}
	if err == nil && withUnFinish && len(rows) > 0 {
		// Live: the query appends the unfinished current bar stamped with its full end;
		// caching it would later serve it as the closed bar (and skip the real one).
		rows = dropUnfinishedTail(rows, f.deps.timeMS())
	}
	if err == nil {
		if budgetErr := orm.CheckDataSeriesBytes(f.context(), rows); budgetErr != nil {
			err = errs.New(core.ErrDbReadFail, budgetErr)
		}
	}
	if err != nil && f.BatchBytes > 0 {
		f.loadErr = err
		f.caches = nil
		f.rowIdx = -1
		f.nextMS = f.offsetMS
		return
	}
	if err != nil || len(rows) == 0 {
		f.rowIdx = -1
		f.offsetMS = max(f.offsetMS, f.nextMS)
		f.nextMS = math.MaxInt64
		if err != nil {
			f.deps.logger().Error("load series fail", zap.Error(err))
		}
		return
	}
	f.caches = rows
	f.rowIdx = 0
	f.nextMS = rows[0].EndMS
	f.offsetMS = rows[len(rows)-1].EndMS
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
