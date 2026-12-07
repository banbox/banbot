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

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

func shouldLogBacktestSeriesDebug() bool {
	return core.BackTestMode && config.Args != nil && strings.EqualFold(config.Args.LogLevel, "debug")
}

func shouldLogBacktestSeriesDebugWithRuntime(deps *RuntimeDeps) bool {
	if deps == nil {
		return shouldLogBacktestSeriesDebug()
	}
	return false
}

type FnDataSeries = func(evt *orm.DataSeries)
type FuncEnvEnd = func(evt *orm.DataSeries)
type FnGetInt64 = func() int64

type PairTFCache struct {
	TimeFrame    string
	TFSecs       int
	exSymbol     *orm.ExSymbol
	physicalOnly bool
	SubNextMS    int64 // Record the start timestamp of the next bar expected to be received. If it is inconsistent, the bar is missing and needs to be queried and updated. 记录子周期K线下一个期待收到的bar起始时间戳，如果不一致，则出现了bar缺失，需查询更新。
	NextMS       int64 // 当前周期下一个K线期望的时间戳
	WaitBar      *orm.DataSeries
	Latest       *orm.DataSeries
	pend         []*orm.DataSeries // source bars of the open bucket not yet merged into WaitBar (see deferOpenBucket)
	AlignOffMS   int64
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
	*orm.ExSymbol
	symbols            *orm.SymbolState
	deps               *RuntimeDeps
	States             []*PairTFCache
	hour               *TfSeriesLoader
	WaitData           *orm.DataSeries
	CallBack           FnDataSeries
	OnEnvEnd           FuncEnvEnd // If the futures main force switches or the stock is ex-rights, the position needs to be closed first 期货主力切换或股票除权，需先平仓
	tfBars             map[string][]*orm.DataSeries
	adjs               []*orm.AdjInfo // List of weighting factors 复权因子列表
	adj                *orm.AdjInfo
	isWarmUp           bool // Is it currently in preheating state? 当前是否预热状态
	coverage           *config.HistoricalCoverageConfig
	readKlineFields    klineFieldReader
	subscriptionFields map[string][]string
}

func (f *Feeder) getStates() []*PairTFCache {
	return f.States
}

func (f *Feeder) getSymbol() string {
	return f.Symbol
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
	var exchange banexg.BanExchange
	var err *errs.Error
	if f.deps == nil {
		exchange, err = exg.GetWith(f.Exchange, f.Market, "")
	} else {
		exchange = f.deps.exchange()
		if exchange == nil {
			f.deps.logger().Warn("runtime exchange is required", zap.String("ex", f.Exchange))
			return nil
		}
	}
	if err != nil {
		logger := zap.NewNop()
		if f.deps != nil {
			logger = f.deps.logger()
		}
		logger.Warn("get exchange fail", zap.String("ex", f.Exchange), zap.Error(err))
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
			TimeFrame:  tf,
			TFSecs:     tfSecs,
			AlignOffMS: int64(exg.GetAlignOffForExchange(exchange, f.Symbol, tfSecs) * 1000),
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
	hourSecs := 3600
	maxTfSecs := newStates[len(newStates)-1].TFSecs
	if maxTfSecs > hourSecs {
		// 1h及以上k线，不应从小周期k线归集，否则会有差异，应直接使用数据库从交易所获取的。
		if _, ok := stateMap["1h"]; !ok {
			// 当需要1h以上级别数据，但未订阅1h时，需插入1h，以便后续从1h归集
			sta := &PairTFCache{
				TimeFrame:    "1h",
				TFSecs:       hourSecs,
				physicalOnly: true,
				AlignOffMS:   int64(exg.GetAlignOffForExchange(exchange, f.Symbol, hourSecs) * 1000),
			}
			stateMap["1h"] = sta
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
	if maxTfSecs >= 3600 {
		consumerTf := physicalConsumerTimeframe(newStates)
		// 使用1h及以上周期数据，额外添加1h的loader
		// 当使用DBSeriesFeeder时，如果最小周期是1h，应将f.hour置为nil
		if f.hour == nil {
			f.hour = newTfSeriesLoader(f.deps, f.symbols, f.ExSymbol, "1h")
		}
		f.hour.allowPhysicalRead = consumerTf != ""
		f.hour.physicalConsumerTimeframe = consumerTf
	} else {
		f.hour = nil
	}
	f.States = newStates
	return adds
}

func physicalConsumerTimeframe(states []*PairTFCache) string {
	const hourSecs = 3600
	physical := false
	var consumer *PairTFCache
	for _, state := range states {
		if state.TimeFrame == "1h" && state.physicalOnly {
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
		!orm.HistoricalCoverageAllowsWithOptions(f.coverage, f.ExSymbol, state.TimeFrame,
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
	if f.deps != nil && f.deps.IsolatedSubscriptions && previousLatest != nil && previousLatest.TimeMS > latest.TimeMS {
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
	if f.deps != nil && f.deps.IsolatedSubscriptions && previousWait != nil && previousWait.TimeMS > latest.TimeMS {
		state.WaitBar = previousWait
	}
	tfMSecs := int64(state.TFSecs * 1000)
	for len(finishRows) > 0 && finishRows[0].TimeMS < state.NextMS && (f.deps == nil || !f.deps.IsolatedSubscriptions) {
		finishRows = finishRows[1:]
	}
	if len(finishRows) > 0 {
		state.NextMS = max(state.NextMS, finishRows[len(finishRows)-1].TimeMS+tfMSecs)
		f.addTfKlines(state.TimeFrame, finishRows)
		if err := f.fireCallBacks(state.TimeFrame, tfMSecs, applyAdjSeries(f.adj, finishRows), f.adj); err != nil {
			return finishRows, err
		}
	}
	return finishRows, nil
}

func (f *Feeder) getTfKlines(tf string, endMS int64, limit int, pBar *utils.PrgBar) ([]*orm.DataSeries, *errs.Error) {
	rows, _ := f.tfBars[tf]
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	if len(rows) > 0 && rows[len(rows)-1].TimeMS+tfMSecs == endMS {
		// 缓存有，直接返回
		rows = applyAdjSeriesList(f.ExSymbol, f.adjs, rows, core.AdjFront, endMS, limit)
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return rows, nil
	}
	var exchange banexg.BanExchange
	var err *errs.Error
	if f.deps == nil {
		exchange, err = exg.GetWith(f.Exchange, f.Market, "")
	} else {
		exchange = f.deps.exchange()
		if exchange == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
		}
	}
	if err != nil {
		return nil, err
	}
	var adjs []*orm.AdjInfo
	var fetchedRows []*orm.DataSeries
	if f.deps != nil {
		sess, conn, connErr := f.deps.conn()
		if connErr != nil {
			return nil, connErr
		}
		defer conn.Release()
		if f.symbols != nil {
			sess = sess.WithSeriesSymbolState(f.symbols)
		}
		adjs, fetchedRows, err = sess.AutoFetchSeriesWithOptions(exchange, f.ExSymbol, tf, 0, endMS, limit, false, pBar,
			f.deps.KlineOptions())
	} else {
		adjs, fetchedRows, err = orm.AutoFetchSeries(exchange, f.ExSymbol, tf, 0, endMS, limit, false, pBar)
	}
	if err != nil {
		return nil, err
	}
	f.tfBars[tf] = fetchedRows
	fetchedRows = applyAdjSeriesList(f.ExSymbol, adjs, fetchedRows, core.AdjFront, 0, 0)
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
	var numTACache int
	if f.deps == nil {
		numTACache = core.NumTaCache
	} else {
		numTACache = f.deps.numTACache()
	}
	if len(olds) > numTACache*2 {
		olds = olds[len(olds)-numTACache*3/2:]
	}
	f.tfBars[tf] = append(olds, rows...)
}

func (f *Feeder) fireCallBacks(timeFrame string, tfMSecs int64, rows []*orm.DataSeries, adj *orm.AdjInfo) *errs.Error {
	var isLive bool
	if f.deps == nil {
		isLive = core.LiveMode
	} else {
		isLive = f.deps.isLive()
	}
	pair := f.Symbol
	for _, row := range rows {
		if row == nil {
			return errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot be sent: pair=%s timeframe=%s", pair, timeFrame)
		}
	}
	rows = f.filterHistoricalCoverageRows(timeFrame, rows)
	var err *errs.Error
	rows, err = enrichStoredKlineFieldsWithRuntimeDepsAndReader(f.deps, f.ExSymbol, timeFrame, rows, f.readKlineFields, f.subscriptionFields[timeFrame])
	if err != nil {
		f.deps.logger().Error("enrich stored kline fields fail", zap.String("pair", pair), zap.String("tf", timeFrame), zap.Error(err))
		return err
	}
	referenceMarket := f.deps != nil && f.deps.isBacktest() && f.deps.Core != nil &&
		f.deps.Core.Market != "" && f.Market != "" && f.Market != f.deps.Core.Market
	for _, row := range rows {
		if !referenceMarket && (!isLive || f.isWarmUp) && (f.deps == nil || !f.deps.IsolatedSubscriptions) {
			if f.deps == nil {
				btime.CurTimeMS = row.TimeMS + tfMSecs
			} else {
				f.deps.setTimeMS(row.TimeMS + tfMSecs)
			}
		}
		evt := row.CloneWithExSymbol(f.ExSymbol)
		evt.TimeFrame = timeFrame
		if adj != nil {
			evt.Adj = adj
		}
		isWarmUp := f.isWarmUp
		if !isWarmUp {
			var backtest bool
			var timeRange *config.TimeTuple
			if f.deps == nil {
				backtest = core.BackTestMode
				timeRange = config.TimeRange
			} else {
				backtest = f.deps.isBacktest()
				timeRange = f.deps.timeRange()
			}
			isWarmUp = backtest && timeRange != nil && row.TimeMS+tfMSecs <= timeRange.StartMS
		}
		evt.IsWarmUp = isWarmUp
		evt.Closed = true
		f.CallBack(evt)
	}
	if isLive && !f.isWarmUp && len(rows) > 0 {
		// 检查是否延迟
		lastTime := rows[len(rows)-1].TimeMS
		var nowMS int64
		if f.deps == nil {
			nowMS = btime.TimeMS()
		} else {
			nowMS = f.deps.timeMS()
		}
		delay := nowMS - (lastTime + tfMSecs)
		if delay > tfMSecs && tfMSecs >= 60000 {
			barNum := delay / tfMSecs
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
		if orm.HistoricalCoverageAllowsWithOptions(f.coverage, f.ExSymbol, timeframe, row.TimeMS, f.klineOptions()) {
			continue
		}
		filtered := append([]*orm.DataSeries(nil), rows[:index]...)
		for _, remaining := range rows[index+1:] {
			if orm.HistoricalCoverageAllowsWithOptions(f.coverage, f.ExSymbol, timeframe, remaining.TimeMS, f.klineOptions()) {
				filtered = append(filtered, remaining)
			}
		}
		return filtered
	}
	return rows
}

func (f *Feeder) klineOptions() orm.KlineRuntimeOptions {
	if f != nil && f.deps != nil {
		return f.deps.KlineOptions()
	}
	return orm.LegacyKlineRuntimeOptions()
}

func applyAdjSeries(adj *orm.AdjInfo, rows []*orm.DataSeries) []*orm.DataSeries {
	if adj == nil || len(rows) == 0 {
		return rows
	}
	if !latestSeriesOHLCV(rows) {
		return rows
	}
	return applyAdjToDataSeries(adj, rows, core.AdjFront)
}

func applyAdjSeriesList(exs *orm.ExSymbol, adjs []*orm.AdjInfo, rows []*orm.DataSeries, adjMode int, cutEnd int64, limit int) []*orm.DataSeries {
	if len(rows) == 0 {
		return rows
	}
	if !latestSeriesOHLCV(rows) {
		if cutEnd > 0 {
			rows = trimSeriesEnd(rows, cutEnd)
		}
		if limit > 0 && len(rows) > limit {
			rows = rows[len(rows)-limit:]
		}
		return rows
	}
	doCutSeriesEnd := true
	if cutEnd == 0 {
		cutEnd = rows[len(rows)-1].TimeMS + 1000
		doCutSeriesEnd = false
	}
	match := false
	for i := len(adjs) - 1; i >= 0; i-- {
		if adjs[i].StartMS < cutEnd {
			adjs = adjs[:i+1]
			match = true
			break
		}
	}
	if !match {
		adjs = nil
	}
	if doCutSeriesEnd {
		rows = trimSeriesEnd(rows, cutEnd)
		if len(rows) == 0 {
			return rows
		}
	}
	if limit > 0 && len(rows) > limit {
		rows = rows[len(rows)-limit:]
	}
	if len(adjs) > 0 {
		startMS := rows[0].TimeMS
		match = false
		for i := len(adjs) - 1; i >= 0; i-- {
			if adjs[i].StartMS <= startMS {
				adjs = adjs[i:]
				match = true
				break
			}
		}
		if !match {
			return rows
		}
	} else {
		return rows
	}
	if adjMode == core.AdjBehind {
		lastFac := float64(1)
		for _, f := range adjs {
			f.CumFactor = lastFac * f.Factor
			lastFac = f.CumFactor
		}
	} else if adjMode == core.AdjFront {
		lastFac := float64(1)
		for i := len(adjs) - 1; i >= 0; i-- {
			f := adjs[i]
			f.CumFactor = lastFac
			lastFac *= f.Factor
		}
	}
	result := make([]*orm.DataSeries, 0, len(rows))
	cache := make([]*orm.DataSeries, 0, len(rows)/3)
	item := adjs[0]
	ai := 1
	saveBatch := func() {
		if len(cache) == 0 {
			return
		}
		result = append(result, applyAdjToDataSeries(item, cache, adjMode)...)
		cache = make([]*orm.DataSeries, 0, len(rows)/3)
	}
	for i, row := range rows {
		if row.TimeMS >= item.StopMS {
			saveBatch()
			if ai+1 < len(adjs) {
				ai += 1
				item = adjs[ai]
			} else {
				item = nil
				cache = rows[i:]
				break
			}
		}
		cache = append(cache, row)
	}
	saveBatch()
	return result
}

func applyAdjToDataSeries(adj *orm.AdjInfo, rows []*orm.DataSeries, adjMode int) []*orm.DataSeries {
	if adj == nil || adj.CumFactor == 1 || adj.CumFactor == 0 {
		return rows
	}
	factor := adj.CumFactor
	if adjMode == core.AdjBehind {
		factor = 1 / factor
	} else if adjMode != core.AdjFront {
		return rows
	}
	out := make([]*orm.DataSeries, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		cp := *row
		cp.Values = make(map[string]any, len(row.Values))
		for k, v := range row.Values {
			cp.Values[k] = v
		}
		for _, key := range []string{"open", "high", "low", "close", "volume", "buy_volume"} {
			if val, ok := row.FloatValueDefault(key); ok {
				cp.Values[key] = val * factor
			}
		}
		cp.Adj = adj
		out = append(out, &cp)
	}
	return out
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

func buildAggSeries(exs *orm.ExSymbol, tf string, rows []*orm.DataSeries, toTFMSecs int64, preFire float64, prev []*orm.DataSeries, fromTFMS, offMS int64, opts ...bool) ([]*orm.DataSeries, bool, *errs.Error) {
	return buildAggSeriesWithSymbolState(nil, exs, tf, rows, toTFMSecs, preFire, prev, fromTFMS, offMS, opts...)
}

func buildAggSeriesWithSymbolState(symbols *orm.SymbolState, exs *orm.ExSymbol, tf string,
	rows []*orm.DataSeries, toTFMSecs int64, preFire float64, prev []*orm.DataSeries, fromTFMS, offMS int64,
	opts ...bool,
) ([]*orm.DataSeries, bool, *errs.Error) {
	isWarmUp := false
	if len(opts) > 0 {
		isWarmUp = opts[len(opts)-1]
	}
	aggRows, lastOk, err := orm.ResampleDataSeriesWithSymbolState(symbols, exs, tf, rows, prev,
		toTFMSecs, preFire, fromTFMS, offMS, isWarmUp)
	if err != nil {
		return nil, false, errs.New(core.ErrInvalidBars, err)
	}
	return aggRows, lastOk, nil
}

func buildAggSeriesWithRuntimeDeps(deps *RuntimeDeps, exs *orm.ExSymbol, tf string,
	rows []*orm.DataSeries, toTFMSecs int64, preFire float64, prev []*orm.DataSeries, fromTFMS, offMS int64,
	opts ...bool,
) ([]*orm.DataSeries, bool, *errs.Error) {
	if deps == nil {
		return buildAggSeries(exs, tf, rows, toTFMSecs, preFire, prev, fromTFMS, offMS, opts...)
	}
	return buildAggSeriesWithSymbolState(deps.Symbols, exs, tf, rows, toTFMSecs, preFire, prev, fromTFMS, offMS, opts...)
}

type IDataFeeder interface {
	getSymbol() string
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
	adjIdx   int            // adjs的索引
	warmNums map[string]int // Preheating quantity in each cycle 各周期预热数量
	showLog  bool
}

func NewSeriesFeeder(exs *orm.ExSymbol, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error) {
	return NewSeriesFeederWithSymbolState(nil, exs, callBack, showLog)
}

func NewSeriesFeederWithSymbolState(symbols *orm.SymbolState, exs *orm.ExSymbol, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error) {
	return newSeriesFeeder(nil, symbols, exs, callBack, showLog)
}

// NewSeriesFeederWithRuntimeDeps binds all runtime-owned data dependencies to
// the feeder. Legacy callers must use NewSeriesFeeder explicitly.
func NewSeriesFeederWithRuntimeDeps(deps *RuntimeDeps, exs *orm.ExSymbol, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error) {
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

func validateFeederRuntimeIdentity(deps *RuntimeDeps, exs *orm.ExSymbol) *errs.Error {
	if exs == nil {
		return errs.NewMsg(errs.CodeParamRequired, "feeder symbol is required")
	}
	exchange, market, err := deps.ResolveIdentity()
	if err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	if exs.Exchange != exchange {
		return errs.NewMsg(core.ErrBadConfig, "feeder symbol identity %q/%q does not match runtime %q/%q", exs.Exchange, exs.Market, exchange, market)
	}
	if exs.Market != market {
		allowed := deps != nil && deps.Symbols != nil && len(deps.Symbols.ExtraMarkets()) > 0 && deps.Symbols.AcceptsIdentity(exs.Exchange, exs.Market)
		if !allowed && deps != nil && deps.Config != nil && deps.Config.View() != nil {
			for _, extra := range deps.Config.View().ExtraMarkets {
				if extra == exs.Market {
					allowed = true
					break
				}
			}
		}
		if !allowed {
			return errs.NewMsg(core.ErrBadConfig, "feeder symbol identity %q/%q does not match runtime %q/%q", exs.Exchange, exs.Market, exchange, market)
		}
	}
	return nil
}

func newSeriesFeeder(deps *RuntimeDeps, symbols *orm.SymbolState, exs *orm.ExSymbol, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error) {
	var adjs []*orm.AdjInfo
	var err *errs.Error
	if deps != nil {
		sess, conn, connErr := deps.conn()
		if connErr != nil {
			return nil, connErr
		}
		defer conn.Release()
		if symbols != nil {
			sess = sess.WithSeriesSymbolState(symbols)
		}
		adjs, err = sess.GetAdjs(exs.ID)
	} else {
		adjs, err = orm.GetAdjs(exs.ID)
	}
	if err != nil {
		return nil, err
	}
	var preFire float64
	if deps == nil {
		preFire = config.PreFire
	} else {
		preFire = deps.preFire()
	}
	coverage := historicalCoverageForFeederWithRuntime(deps, exs.Symbol)
	return &SeriesFeeder{
		Feeder: Feeder{
			ExSymbol: exs,
			symbols:  symbols,
			deps:     deps,
			CallBack: callBack,
			tfBars:   make(map[string][]*orm.DataSeries),
			adjs:     adjs,
			coverage: coverage,
		},
		PreFire: preFire,
		showLog: showLog,
	}, nil
}

func historicalCoverageForFeeder(symbol string) *config.HistoricalCoverageConfig {
	if !config.StrictHistoricalReplay(config.HistoricalCoverage) {
		return nil
	}
	return config.HistoricalCoverageFor(symbol)
}

func historicalCoverageForFeederWithRuntime(deps *RuntimeDeps, symbol string) *config.HistoricalCoverageConfig {
	if deps == nil {
		return historicalCoverageForFeeder(symbol)
	}
	options := deps.KlineOptions()
	if !options.StrictReplay || options.HistoricalCoverage == nil {
		return nil
	}
	return deps.coverage(symbol)
}

func (f *SeriesFeeder) WarmTfs(curMS int64, tfNums map[string]int, pBar *utils.PrgBar) (int64, map[string][2]int, *errs.Error) {
	if len(tfNums) == 0 {
		tfNums = f.warmNums
		if len(tfNums) == 0 {
			return 0, nil, nil
		}
	} else {
		f.warmNums = tfNums
	}
	maxEndMs := int64(0)
	skips := make(map[string][2]int)
	hourDone := f.hour == nil
	debugWarm := shouldLogBacktestSeriesDebugWithRuntime(f.deps)
	for _, tf := range sortedTimeframes(tfNums) {
		warmNum := tfNums[tf]
		tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
		endMS := utils2.AlignTfMSecs(curMS, tfMSecs)
		if tfMSecs < int64(60000) || warmNum <= 0 {
			maxEndMs = max(maxEndMs, endMS)
			continue
		}
		bars, err := f.getTfKlines(tf, endMS, warmNum, pBar)
		if err != nil {
			return 0, nil, err
		}
		bars = f.filterHistoricalCoverageRows(tf, bars)
		if debugWarm {
			var firstMS, lastMS int64
			if len(bars) > 0 {
				firstMS = bars[0].TimeMS
				lastMS = bars[len(bars)-1].TimeMS
			}
			questDB := orm.IsQuestDB
			if f.deps != nil {
				questDB = f.deps.isQuestDB()
			}
			f.deps.logger().Debug("warm tf fetch",
				zap.Bool("questdb", questDB),
				zap.String("pair", f.Symbol),
				zap.String("tf", tf),
				zap.Int("warm_num", warmNum),
				zap.Int64("cur_ms", curMS),
				zap.Int64("end_ms", endMS),
				zap.Int("got", len(bars)),
				zap.Int64("first_bar_ms", firstMS),
				zap.Int64("last_bar_ms", lastMS))
		}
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
		if !hourDone && tfMSecs == 3600000 {
			f.hour.SetSeek(curEnd)
			hourDone = true
		}
		maxEndMs = max(maxEndMs, curEnd)
	}
	if !hourDone && maxEndMs > 0 {
		f.hour.SetSeek(utils2.AlignTfMSecs(maxEndMs, 3600000))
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
	if f.deps == nil {
		bakBt := core.BackTestMode
		core.BackTestMode = true
		defer func() {
			core.BackTestMode = bakBt
		}()
	}
	f.isWarmUp = true
	defer func() { f.isWarmUp = false }()
	if f.deps != nil && f.deps.IsolatedSubscriptions {
		f.addTfKlines(tf, rows)
	}
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	lastMS := rows[len(rows)-1].TimeMS + tfMSecs
	envKey := strings.Join([]string{f.Symbol, tf}, "_")
	if f.deps == nil {
		if env, ok := strat.GetEnv(envKey); ok {
			env.Reset()
		}
	} else if f.deps.Strategies != nil {
		if env, ok := f.deps.Strategies.Env(envKey); ok {
			env.Reset()
		}
	}
	if len(f.adjs) > 0 {
		// 按复权信息分批调用
		cache := make([]*orm.DataSeries, 0, len(rows))
		var pAdj = f.adjs[0]
		var pi = 1
		forEnd := false
		for i, row := range rows {
			for row.TimeMS >= pAdj.StopMS {
				if len(cache) > 0 {
					if err := f.fireCallBacks(tf, tfMSecs, cache, pAdj); err != nil {
						return 0, err
					}
					cache = make([]*orm.DataSeries, 0, len(rows))
				}
				if pi >= len(f.adjs) {
					if err := f.fireCallBacks(tf, tfMSecs, rows[i:], nil); err != nil {
						return 0, err
					}
					forEnd = true
					pAdj = nil
					break
				}
				pAdj = f.adjs[pi]
				pi += 1
			}
			if forEnd {
				break
			}
			cache = append(cache, row)
		}
		if len(cache) > 0 {
			if err := f.fireCallBacks(tf, tfMSecs, cache, pAdj); err != nil {
				return 0, err
			}
		}
	} else {
		if err := f.fireCallBacks(tf, tfMSecs, rows, nil); err != nil {
			return 0, err
		}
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
	state := f.States[0]
	staMSecs := int64(state.TFSecs * 1000)
	var ohlcvs []*orm.DataSeries
	var lastOk bool
	if barTfMSecs < staMSecs {
		var olds []*orm.DataSeries
		if state.WaitBar != nil {
			olds = append(olds, state.WaitBar)
		}
		ohlcvs, lastOk, err = buildAggSeriesWithRuntimeDeps(f.deps, f.ExSymbol, state.TimeFrame, rows,
			staMSecs, f.PreFire, olds, barTfMSecs, state.AlignOffMS, false, f.isWarmUp)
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
	endMS := rows[len(rows)-1].TimeMS + barTfMSecs
	var hourBars []*orm.DataSeries
	useHour := false
	hourMSecs, hourAlignOff := int64(3600000), int64(0)
	firstReadHours := false
	if f.hour != nil {
		useHour = true
		firstReadHours = f.hour.FirstRead
		hourBars = f.hour.ReadTo(endMS, true)
		if f.hour.loadErr != nil {
			return false, f.hour.loadErr
		}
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
			ohlcvs, _, err = buildAggSeriesWithRuntimeDeps(f.deps, f.ExSymbol, state.TimeFrame, rows,
				staMSecs, f.PreFire, nil, barTfMSecs, state.AlignOffMS, false, f.isWarmUp)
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
			srcMSecs, srcAlignOff := staMSecs, state.AlignOffMS
			if useHour && state.TFSecs >= 3600 {
				if len(hourBars) == 0 {
					continue
				}
				curRows = hourBars
				srcMSecs, srcAlignOff = hourMSecs, hourAlignOff
			}
			subEndMS := curRows[len(curRows)-1].TimeMS + srcMSecs
			waitBefore := state.WaitBar
			olds, err := state.fillLacksWithRuntimeDeps(f.deps, f.ExSymbol, int(srcMSecs/1000), curRows[0].TimeMS, subEndMS)
			if err != nil {
				return false, err
			}
			if state.WaitBar != waitBefore {
				// Gap recovery rebuilt the open bucket from stored bars, which already include the deferred rows.
				state.pend = nil
			}
			bigTfMSecs := int64(state.TFSecs * 1000)
			if len(olds) == 0 && f.deferOpenBucket(state, curRows, bigTfMSecs, srcMSecs, srcAlignOff) {
				state.pend = append(state.pend, curRows[0])
				continue
			}
			if len(state.pend) > 0 {
				merged := make([]*orm.DataSeries, 0, len(state.pend)+len(curRows))
				merged = append(append(merged, state.pend...), curRows...)
				curRows, state.pend = merged, state.pend[:0]
			}
			if state.WaitBar != nil {
				olds = append(olds, state.WaitBar)
			}
			curOhlcvs, lastDone, err := buildAggSeriesWithRuntimeDeps(f.deps, f.ExSymbol, state.TimeFrame,
				curRows, bigTfMSecs, f.PreFire, olds, srcMSecs, srcAlignOff, false, f.isWarmUp)
			if err != nil {
				return false, err
			}
			if _, err := f.onStateOhlcvsWithErr(state, curOhlcvs, lastDone); err != nil {
				return false, err
			}
		}
	}
	isWarmUp := false
	if useHour && minState.TFSecs >= 3600 {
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

func (f *SeriesFeeder) deferOpenBucket(state *PairTFCache, rows []*orm.DataSeries, toTFMS, fromTFMS, offMS int64) bool {
	if !deferOpenBuckets || state.WaitBar == nil || len(rows) != 1 || f.coverage != nil {
		return false
	}
	if f.deps == nil || f.deps.IsolatedSubscriptions || !f.deps.isBacktest() {
		return false
	}
	start, finishes, ok := orm.OHLCVBucketStep(rows[0], toTFMS, f.PreFire, fromTFMS, offMS)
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
	symbols    *orm.SymbolState
	TradeTimes [][2]int64 // Trading time 可交易时间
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
	return f.nextMS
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
	if minTF == "1h" {
		// 已有loader加载1h，将hour置为nil
		f.hour = nil
	}
	f.SetTimeFrame(minTF)
	consumerTf := physicalConsumerTimeframe(f.States)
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
	f.syncSymbolState()
	f.TfSeriesLoader.SetNext()
	if f.rowIdx > 0 {
		// 缓存索引移动
		curMS := f.nextMS - f.TFMSecs
		if f.adj != nil && curMS >= f.adj.StopMS {
			old := f.caches[f.rowIdx-1]
			tf := f.Timeframe
			closeVal, _ := old.CloseValue()
			envEnd := f.OnEnvEnd
			if envEnd == nil {
				envEnd = func(*orm.DataSeries) {}
			}
			envEnd(&orm.DataSeries{
				Source:    orm.SeriesSourceKline,
				Sid:       f.ExSymbol.ID,
				TimeMS:    old.EndMS,
				EndMS:     old.EndMS + f.TFMSecs,
				TimeFrame: tf,
				Closed:    true,
				Values: map[string]any{
					"open":       closeVal,
					"high":       closeVal,
					"low":        closeVal,
					"close":      closeVal,
					"volume":     closeVal,
					"quote":      0.0,
					"buy_volume": 0.0,
					"trade_num":  int64(0),
				},
				ExSymbol: f.ExSymbol,
				Adj:      f.adj,
			})
			// Warm up again
			// 重新复权预热
			_, skips, err := f.WarmTfs(curMS, nil, nil)
			if err != nil {
				f.Feeder.deps.logger().Error("next warm tf fail", zap.Error(err))
			} else if len(skips) > 0 {
				f.Feeder.deps.logger().Warn("warm lacks", zap.String("items", StrWarmLacks(skips)))
			}
			f.setAdjIdx()
		}
	} else if f.rowIdx == 0 {
		// 重新加载了数据
		f.setAdjIdx()
	}
}

func (f *DBSeriesFeeder) setAdjIdx() {
	for f.adjIdx < len(f.adjs) {
		adj := f.adjs[f.adjIdx]
		if f.nextMS < adj.StopMS {
			f.adj = adj
			return
		}
		f.adjIdx += 1
	}
	f.adj = nil
}

func (f *DBSeriesFeeder) GetBatch() Batch {
	if f.loadErr != nil {
		return &seriesLoadErrorBatch{err: f.loadErr}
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
	f.syncSymbolState()
	if row, ok := batch.(SeriesBatch); ok {
		evt := row.CloneWithExSymbol(f.ExSymbol)
		if evt != nil {
			evt.Adj = f.adj
			evt.IsWarmUp = f.isWarmUp
		}
		_, err := f.onNewData(f.TFMSecs, []*orm.DataSeries{evt})
		return err
	}
	return nil
}

func NewDBSeriesFeeder(exs *orm.ExSymbol, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error) {
	return NewDBSeriesFeederWithSymbolState(nil, exs, callBack, showLog)
}

func NewDBSeriesFeederWithSymbolState(symbols *orm.SymbolState, exs *orm.ExSymbol, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error) {
	return newDBSeriesFeeder(nil, symbols, exs, callBack, showLog)
}

// NewDBSeriesFeederWithRuntimeDeps binds the historical feeder to one
// runtime's exchange, clock, configuration, and symbol state.
func NewDBSeriesFeederWithRuntimeDeps(deps *RuntimeDeps, exs *orm.ExSymbol, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error) {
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

func newDBSeriesFeeder(deps *RuntimeDeps, symbols *orm.SymbolState, exs *orm.ExSymbol, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error) {
	var exchange banexg.BanExchange
	var err *errs.Error
	if deps == nil {
		exchange, err = exg.GetWith(exs.Exchange, exs.Market, "")
	} else {
		exchange = deps.exchange()
		if exchange == nil {
			err = errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
		}
	}
	if err != nil {
		return nil, err
	}
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	var tradeTimes [][2]int64
	market, err := orm.LookupExchangeMarket(exchange, exs.Symbol, symbols)
	if err == nil && market != nil {
		tradeTimes = market.GetTradeTimes()
	}
	var feeder *SeriesFeeder
	if deps == nil {
		feeder, err = NewSeriesFeederWithSymbolState(symbols, exs, callBack, showLog)
	} else {
		feeder, err = newSeriesFeeder(deps, symbols, exs, callBack, showLog)
	}
	if err != nil {
		return nil, err
	}
	res := &DBSeriesFeeder{
		SeriesFeeder:   *feeder,
		TfSeriesLoader: newTfSeriesLoader(deps, symbols, exs, ""),
		symbols:        symbols,
		TradeTimes:     tradeTimes,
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
	*orm.ExSymbol
	symbols                   *orm.SymbolState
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
	ctx := context.Background()
	if f.deps != nil {
		ctx = f.deps.context()
	}
	return orm.WithSeriesReadByteLimit(ctx, f.BatchBytes)
}

func (f *TfSeriesLoader) questDB() bool {
	if f != nil && f.deps != nil {
		return f.deps.isQuestDB()
	}
	return orm.IsQuestDB
}

func NewTfSeriesLoader(exs *orm.ExSymbol, tf string) *TfSeriesLoader {
	return NewTfSeriesLoaderWithSymbolState(nil, exs, tf)
}

func NewTfSeriesLoaderWithSymbolState(symbols *orm.SymbolState, exs *orm.ExSymbol, tf string) *TfSeriesLoader {
	return newTfSeriesLoader(nil, symbols, exs, tf)
}

func newTfSeriesLoader(deps *RuntimeDeps, symbols *orm.SymbolState, exs *orm.ExSymbol, tf string) *TfSeriesLoader {
	tfMSecs := int64(0)
	if tf != "" {
		tfMSecs = int64(utils2.TFToSecs(tf) * 1000)
	}
	endMS := int64(0)
	var isLive bool
	if deps == nil {
		endMS = config.TimeRange.EndMS
		isLive = core.LiveMode
	} else {
		if timeRange := deps.timeRange(); timeRange != nil {
			endMS = timeRange.EndMS
		}
		isLive = deps.isLive()
	}
	if isLive {
		// 实时模式下，EndMS截取为当前对齐时间
		if deps == nil {
			endMS = btime.UTCStamp()
		} else {
			endMS = deps.utcStamp()
		}
		if tfMSecs > 0 {
			endMS = utils2.AlignTfMSecs(endMS, tfMSecs)
		}
	}
	return &TfSeriesLoader{
		ExSymbol:  exs,
		symbols:   symbols,
		deps:      deps,
		Timeframe: tf,
		TFMSecs:   tfMSecs,
		EndMS:     endMS,
		FirstRead: true,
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
	f.EndMS = utils2.AlignTfMSecs(f.EndMS, f.TFMSecs)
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
	end = utils2.AlignTfMSecs(end, 3600000)
	if force && f.EndMS < end {
		f.EndMS = end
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
	downTf, err := orm.GetDownTF(f.Timeframe)
	if err != nil {
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return err
	}
	if sess == nil {
		var conn *pgxpool.Conn
		if f.deps == nil {
			sess, conn, err = orm.Conn(f.context())
		} else {
			sess, conn, err = f.deps.conn()
		}
		if err != nil {
			if pBar != nil {
				pBar.Add(core.StepTotal)
			}
			return err
		}
		defer conn.Release()
	}
	var curMS int64
	if f.deps == nil {
		curMS = btime.TimeMS()
	} else {
		curMS = f.deps.timeMS()
	}
	if f.deps == nil {
		_, err = sess.DownOHLCV2DBForRequestedTF(exchange, f.ExSymbol, downTf, f.Timeframe,
			curMS, f.EndMS, pBar)
	} else {
		_, err = sess.DownOHLCV2DBForRequestedTFWithOptions(exchange, f.ExSymbol, downTf, f.Timeframe,
			curMS, f.EndMS, pBar, f.deps.KlineOptions())
	}
	return err
}

// dropUnfinishedTail removes trailing rows whose EndMS is later than nowMS.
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
	var backtest bool
	if f.deps == nil {
		backtest = core.BackTestMode
	} else {
		backtest = f.deps.isBacktest()
	}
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
	debugLoad := shouldLogBacktestSeriesDebugWithRuntime(f.deps)
	if debugLoad {
		f.deps.logger().Debug("load tf bars request",
			zap.Bool("questdb", f.questDB()),
			zap.String("pair", f.Symbol),
			zap.String("tf", f.Timeframe),
			zap.Int64("offset_ms", f.offsetMS),
			zap.Int64("end_ms", endMS),
			zap.Int("batch_size", batchSize))
	}
	var fields []string
	if f.deps != nil && f.deps.Strategies != nil {
		fields = f.deps.Strategies.CollectKlineSubFields(f.symbols, f.ExSymbol.ID, f.Timeframe)
	} else if f.deps == nil {
		fields = strat.CollectKlineSubFieldsWithSymbolState(f.symbols, f.ExSymbol.ID, f.Timeframe)
	} else {
		// An explicit data dependency set without a strategy registry is still
		// isolated; use the base projection instead of consulting legacy jobs.
		fields = orm.NormalizeSeriesFields(orm.SeriesSourceKline, nil)
	}
	if extra := f.subscriptionFields[f.Timeframe]; len(extra) > 0 {
		fields = orm.MergeSeriesFields(fields, extra)
	}
	var rows []*orm.DataSeries
	var err *errs.Error
	const maxSeriesLoadRetries = 3
	for retry := 0; retry < maxSeriesLoadRetries; retry++ {
		rows = nil
		err = nil
		var sess *orm.Queries
		var conn *pgxpool.Conn
		var connErr *errs.Error
		if f.deps == nil {
			sess, conn, connErr = orm.Conn(f.context())
		} else {
			sess, conn, connErr = f.deps.conn()
		}
		if connErr != nil {
			err = connErr
		} else {
			sess = sess.WithReadContext(f.context())
			if f.symbols != nil {
				sess = sess.WithSeriesSymbolState(f.symbols)
			}
			if f.deps != nil {
				sess = sess.WithKlineRuntimeOptions(f.deps.KlineOptions())
			}
			if f.allowPhysicalRead {
				_, rows, err = sess.GetPhysicalSeriesFieldsForConsumer(f.ExSymbol, f.Timeframe, fields,
					f.physicalConsumerTimeframe,
					f.offsetMS, endMS, batchSize, withUnFinish)
			} else {
				_, rows, err = sess.GetSeriesFields(f.ExSymbol, f.Timeframe, fields,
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
		if f.deps == nil {
			core.Sleep(time.Second * time.Duration(retry+1))
		} else {
			f.deps.sleep(time.Second * time.Duration(retry+1))
		}
	}
	if err == nil && withUnFinish && len(rows) > 0 {
		// Live: the query appends the unfinished current bar stamped with its full end;
		// caching it would later serve it as the closed bar (and skip the real one).
		var nowMS int64
		if f.deps == nil {
			nowMS = btime.TimeMS()
		} else {
			nowMS = f.deps.timeMS()
		}
		rows = dropUnfinishedTail(rows, nowMS)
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
		if debugLoad {
			f.deps.logger().Debug("load tf bars result",
				zap.Bool("questdb", f.questDB()),
				zap.String("pair", f.Symbol),
				zap.String("tf", f.Timeframe),
				zap.Int("got", len(rows)),
				zap.Error(err))
		}
		if err != nil {
			f.deps.logger().Error("load series fail", zap.Error(err))
		}
		return
	}
	if debugLoad {
		f.deps.logger().Debug("load tf bars result",
			zap.Bool("questdb", f.questDB()),
			zap.String("pair", f.Symbol),
			zap.String("tf", f.Timeframe),
			zap.Int("got", len(rows)),
			zap.Int64("first_bar_ms", rows[0].TimeMS),
			zap.Int64("last_bar_ms", rows[len(rows)-1].TimeMS))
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
