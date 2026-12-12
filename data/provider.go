package data

import (
	"cmp"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"slices"
	"sync"

	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type IProvider interface {
	LoopMain() *errs.Error
	SubWarmPairs(items map[int32]map[string]int, delOther bool) *errs.Error
	UnSubPairs(sids ...int32) *errs.Error
	SetDirty()
}

// msgInstrument is the instrument a spider message is for (nil when the runtime has none for it).
func (p *LiveProvider) msgInstrument(msg *SeriesMsg) *orm.Instrument {
	if msg == nil || p.symbols == nil {
		return nil
	}
	return p.symbols.BySID(msg.Sid)
}

// marketLabelOf is the label of the market an instrument belongs to ("" outside every market).
func marketLabelOf(symbols *orm.Catalog, ins *orm.Instrument) string {
	if market := symbols.MarketOf(ins); market != nil {
		return market.Label
	}
	return ""
}

// marketLabel is marketLabelOf on the symbols of the provider.
func (p *LiveProvider) marketLabel(ins *orm.Instrument) string {
	return marketLabelOf(p.symbols, ins)
}

// sidSymbol is the display symbol of an instrument id ("" when the catalog does not know it).
func sidSymbol(state *orm.Catalog, sid int32) string {
	if state != nil {
		if ins := state.BySID(sid); ins != nil {
			return ins.Symbol
		}
	}
	return ""
}

// sortedSids orders instrument ids by symbol then id: the legacy iteration order of the symbol-keyed
// registries (a symbol is unique inside one market), with the id as the tie-break between markets.
func sortedSids[V any](state *orm.Catalog, items map[int32]V) []int32 {
	sids := slices.Collect(maps.Keys(items))
	names := make(map[int32]string, len(sids))
	for _, sid := range sids {
		names[sid] = sidSymbol(state, sid)
	}
	slices.SortFunc(sids, func(a, b int32) int {
		if c := cmp.Compare(names[a], names[b]); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	return sids
}

type Provider[T IDataFeeder] struct {
	holders     map[int32]T
	holdersMu   sync.RWMutex
	opMu        sync.Mutex
	newFeeder   func(ins *orm.Instrument, tfs []string) (T, *errs.Error)
	dirtyVers   chan int
	dirtyLast   int
	showLog     bool
	deps        *RuntimeDeps
	wsSubs      series.WsJobs
	alignWarmup bool
}

func (p *Provider[T]) wsRegistry() series.WsJobs {
	if p == nil {
		return nil
	}
	return p.wsSubs
}

func (p *Provider[T]) getHolder(pair int32) (T, bool) {
	p.holdersMu.RLock()
	hold, ok := p.holders[pair]
	p.holdersMu.RUnlock()
	return hold, ok
}

func (p *Provider[T]) holderSnapshot() map[int32]T {
	p.holdersMu.RLock()
	holders := maps.Clone(p.holders)
	p.holdersMu.RUnlock()
	return holders
}

func (p *Provider[T]) setHolder(pair int32, hold T) {
	p.holdersMu.Lock()
	p.holders[pair] = hold
	p.holdersMu.Unlock()
}

func (p *Provider[T]) deleteHolder(pair int32) {
	p.holdersMu.Lock()
	delete(p.holders, pair)
	p.holdersMu.Unlock()
}

func (p *Provider[T]) replaceHolders(holders map[int32]T) {
	p.holdersMu.Lock()
	p.holders = holders
	p.holdersMu.Unlock()
}

func (p *Provider[IDataFeeder]) UnSubPairs(pairs ...int32) []int32 {
	p.opMu.Lock()
	defer p.opMu.Unlock()
	return p.unSubPairs(pairs...)
}

func (p *Provider[IDataFeeder]) unSubPairs(pairs ...int32) []int32 {
	var removed []int32
	for _, pair := range pairs {
		if _, ok := p.getHolder(pair); ok {
			p.deleteHolder(pair)
			removed = append(removed, pair)
		}
	}
	return removed
}

func (p *Provider[IDataFeeder]) SetDirty() {
	p.dirtyLast += 1
	p.dirtyVers <- p.dirtyLast
}

type WarmJob struct {
	hold    IDataFeeder
	timeMS  int64
	tfWarms map[string]int
}

/*
SubWarmPairs
Add new trading pair subscription from data provider.

items: sid[timeFrame]warmNum
Return the trading pairs with the smallest period change (new/old pairs new period), warm-up tasks
从数据提供者添加新的交易对订阅。

	items: sid[timeFrame]warmNum
	返回最小周期变化的交易对(新增/旧对新周期)、预热任务
*/
func (p *Provider[IDataFeeder]) SubWarmPairs(items map[int32]map[string]int, delOther bool, pBar *utils.StagedPrg) ([]IDataFeeder, map[int32]int64, []int32, *errs.Error) {
	p.opMu.Lock()
	defer p.opMu.Unlock()
	return p.subWarmPairs(items, delOther, pBar)
}

func (p *Provider[IDataFeeder]) subWarmPairs(items map[int32]map[string]int, delOther bool, pBar *utils.StagedPrg) ([]IDataFeeder, map[int32]int64, []int32, *errs.Error) {
	registry := p.wsRegistry()
	if registry == nil {
		return nil, nil, nil, errs.NewMsg(core.ErrBadConfig, "explicit data provider websocket registry is required")
	}
	registry.Refresh()
	var newHolds []IDataFeeder
	var warmJobs []*WarmJob
	var oldSince = make(map[int32]int64)
	var err *errs.Error
	var symbols *orm.Catalog
	if p.deps != nil {
		symbols = p.deps.Symbols
	}
	for _, pair := range sortedSids(symbols, items) {
		tfWarms := items[pair]
		hold, ok := p.getHolder(pair)
		if !ok {
			var ins *orm.Instrument
			if symbols != nil {
				ins = symbols.BySID(pair)
			}
			if ins == nil {
				return nil, nil, nil, errs.NewMsg(core.ErrInvalidSymbol, "instrument %d not found in runtime symbol state", pair)
			}
			hold, err = p.newFeeder(ins, sortedTimeframes(tfWarms))
			if err != nil {
				return nil, nil, nil, err
			}
			p.setHolder(pair, hold)
			newHolds = append(newHolds, hold)
			warmJobs = append(warmJobs, &WarmJob{hold: hold, tfWarms: tfWarms})
		} else {
			oldMinTf := hold.getStates()[0].TimeFrame
			newTfs := hold.SubTfs(sortedTimeframes(tfWarms), delOther)
			curMinTf := hold.getStates()[0].TimeFrame
			if oldMinTf != curMinTf {
				newHolds = append(newHolds, hold)
			} else {
				since, _ := oldSince[pair]
				oldSince[pair] = max(since, hold.getStates()[0].SubNextMS)
			}
			if len(newTfs) > 0 {
				warmJobs = append(warmJobs, &WarmJob{
					hold:    hold,
					tfWarms: utils.CutMap(tfWarms, newTfs...),
				})
			}
		}
	}
	var delPairs []int32
	if delOther {
		for _, pair := range sortedSids(symbols, p.holderSnapshot()) {
			if _, ok := items[pair]; !ok {
				p.deleteHolder(pair)
				delPairs = append(delPairs, pair)
			}
		}
	}
	// 加载数据预热
	sinceMap, err := p.warmJobs(warmJobs, pBar)
	for key, since := range oldSince {
		sinceMap[key] = since
	}
	return newHolds, sinceMap, delPairs, err
}

func sortedTimeframes(items map[string]int) []string {
	timeframes := slices.Sorted(maps.Keys(items))
	slices.SortFunc(timeframes, func(a, b string) int {
		if order := cmp.Compare(utils2.TFToSecs(a), utils2.TFToSecs(b)); order != 0 {
			return order
		}
		return cmp.Compare(a, b)
	})
	return timeframes
}

func (p *Provider[IDataFeeder]) warmJobs(warmJobs []*WarmJob, pb *utils.StagedPrg) (map[int32]int64, *errs.Error) {
	sinceMap := make(map[int32]int64)
	lockMap := sync.Mutex{}
	jobNum := 0
	// 预热所需的必要数据
	for _, job := range warmJobs {
		jobNum += len(job.tfWarms)
	}
	var pBar *utils.PrgBar
	if p.showLog {
		p.deps.logger().Info(fmt.Sprintf("warmup for %d pairs, %v jobs", len(warmJobs), jobNum))
		pBar = utils.NewPrgBar(jobNum*core.StepTotal, "warmup")
		defer pBar.Close()
		if pb != nil {
			pBar.PrgCbs = append(pBar.PrgCbs, func(done int, total int) {
				pb.SetProgress("warmJobs", float64(done)/float64(total))
			})
		}
	}
	skipWarms := make(map[string][2]int)
	startTime := p.deps.timeMS()
	replay := p.collectMarketWarmupCallbacks(warmJobs, startTime)
	// 这里不可使用并行预热，因预热过程会读写btime等全局变量，可能导致指标计算时repeat append on Series panic
	for _, job := range warmJobs {
		hold := job.hold
		if job.timeMS == 0 {
			job.timeMS = startTime
		}
		since, skips, err := hold.WarmTfs(job.timeMS, job.tfWarms, pBar)
		lockMap.Lock()
		sinceMap[hold.getSid()] = since
		for k, v := range skips {
			skipWarms[k] = v
		}
		lockMap.Unlock()
		if err != nil {
			replay(false)
			return sinceMap, err
		}
	}
	replay(true)
	if len(skipWarms) > 0 {
		p.deps.logger().Warn("warm lacks", zap.String("items", StrWarmLacks(skipWarms)))
	}
	return sinceMap, nil
}

// Replay separately fetched histories in close order for derived series
// and historical mixed-market references.
func (p *Provider[IDataFeeder]) collectMarketWarmupCallbacks(warmJobs []*WarmJob, startTime int64) func(bool) {
	deps := p.deps
	align := p.alignWarmup || (deps != nil && deps.hasDerivedSubscriptions())
	if !align && (deps == nil || !deps.isBacktest() || deps.Symbols == nil || deps.Symbols.Markets().Len() == 0) {
		return func(bool) {}
	}
	hasReference := align || slices.ContainsFunc(warmJobs, func(job *WarmJob) bool {
		hold, ok := job.hold.(*DBSeriesFeeder)
		return ok && hold.Feeder.Instrument != nil && hold.Feeder.Kind != "" && deps.IsReference(hold.Feeder.Instrument)
	})
	if !hasReference {
		return func(bool) {}
	}
	type callbackEvent struct {
		evt  *orm.DataSeries
		call FnDataSeries
	}
	var events []callbackEvent
	callbacks := make(map[*SeriesFeeder]FnDataSeries)
	for _, job := range warmJobs {
		var hold *SeriesFeeder
		switch feeder := job.hold.(type) {
		case *DBSeriesFeeder:
			hold = &feeder.SeriesFeeder
		case *SeriesFeeder:
			hold = feeder
		}
		if hold == nil || hold.CallBack == nil {
			continue
		}
		if _, exists := callbacks[hold]; exists {
			continue
		}
		call := hold.CallBack
		callbacks[hold] = call
		hold.CallBack = func(evt *orm.DataSeries) {
			events = append(events, callbackEvent{evt: evt, call: call})
		}
	}
	return func(deliver bool) {
		for hold, call := range callbacks {
			hold.CallBack = call
		}
		deps.setTimeMS(startTime)
		if !deliver {
			return
		}
		slices.SortStableFunc(events, func(a, b callbackEvent) int {
			return cmp.Compare(a.evt.EndMS, b.evt.EndMS)
		})
		for _, event := range events {
			event.call(event.evt)
		}
	}
}

type HistProvider struct {
	Provider[IHistDataFeeder]
	deps                      *RuntimeDeps
	catalog                   *DataSourceCatalog
	symbols                   *orm.Catalog
	getEnd                    FnGetInt64
	maxTfSecs                 int
	pBar                      *utils.StagedPrg
	allowDownload             bool
	series                    map[string]*HistSeriesFeeder
	seriesCB                  FnDataSeries
	seriesRepo                orm.SeriesRepo
	seriesBatchRows           int
	seriesPageBytes           int64
	seriesPrefetchBudget      int
	onTimeDrained             HistDrainObserver
	genericKlineSubs          map[int32][]Subscription
	genericPageRows           int
	genericSubscriptionsSet   bool
	genericSubscriptionsReady bool
	replayStarted             bool
	compiledSubscriptions     *SubscriptionPlan

	wsLoader *WsDataLoader
	trades   map[int32]*TradeFeeder
}

func (p *HistProvider) DataSourceCatalog() *DataSourceCatalog {
	if p == nil {
		return nil
	}
	return p.catalog
}

// NewHistProviderWithRuntimeDeps binds all runtime-owned data dependencies to
// the provider and every feeder it creates.
func NewHistProviderWithRuntimeDeps(deps *RuntimeDeps, callBack FnDataSeries, envEnd FuncEnvEnd, getEnd FnGetInt64, showLog bool, pBar *utils.StagedPrg) (*HistProvider, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical provider requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical provider requires explicit strategy state")
	}
	symbols, catalog := deps.Symbols, deps.Catalog
	InstallFundamentals(deps)
	wsSubs := deps.wsJobs(symbols)
	seriesRepo := orm.NewSeriesRepo(deps.storage())
	var p *HistProvider
	p = &HistProvider{
		Provider: Provider[IHistDataFeeder]{
			holders: make(map[int32]IHistDataFeeder),
			newFeeder: func(exs *orm.Instrument, tfs []string) (IHistDataFeeder, *errs.Error) {
				if subs := p.genericKlineSubs[exs.ID]; len(subs) > 0 {
					exs = subs[0].Ins
				}
				feeder, err := NewDBSeriesFeederWithRuntimeDeps(deps, exs, callBack, showLog)
				if err != nil {
					return nil, err
				}
				feeder.OnEnvEnd = envEnd
				configureKlineSubscriptions(feeder, p.genericKlineSubs[exs.ID], p.genericPageRows, p.seriesPageBytes)
				feeder.SubTfs(tfs, false)
				return feeder, nil
			},
			dirtyVers: make(chan int, 5),
			showLog:   showLog,
			deps:      deps,
			wsSubs:    wsSubs,
		},
		deps:          deps,
		catalog:       catalog,
		getEnd:        getEnd,
		symbols:       symbols,
		pBar:          pBar,
		allowDownload: true,
		trades:        make(map[int32]*TradeFeeder),
		series:        make(map[string]*HistSeriesFeeder),
		seriesCB:      callBack,
		seriesRepo:    seriesRepo,
	}

	return p, nil
}

func (p *HistProvider) SetAllowDownload(allow bool) {
	p.allowDownload = allow
}

func (p *HistProvider) SetSeriesSubs(subs []*series.DataSub) *errs.Error {
	for _, sub := range subs {
		if sub != nil && sub.Ins != nil && orm.NormalizeSeriesSource(sub.Source) != orm.SeriesSourceKline && p.catalog.GetDataSource(sub.Source) == nil {
			return errs.NewMsg(core.ErrBadConfig, "data source %q is not registered", sub.Source)
		}
	}
	if len(subs) == 0 {
		p.series = make(map[string]*HistSeriesFeeder)
		return nil
	}
	seen := make(map[string]*series.DataSub)
	for _, sub := range subs {
		if sub != nil && sub.Ins != nil && orm.NormalizeSeriesSource(sub.Source) != orm.SeriesSourceKline {
			cp := *sub
			// An empty legacy projection means all source fields, so resolve it
			// before unioning it with an explicit projection of the same stream.
			if len(cp.Fields) == 0 {
				if src := p.catalog.GetDataSource(cp.Source); src != nil {
					if info := sourceFieldsInfo(src, cp.TimeFrame); info != nil {
						for _, field := range info.Binding.Fields {
							cp.Fields = append(cp.Fields, field.Name)
						}
					}
				}
			}
			mergeDataSub(seen, &cp)
		}
	}
	subs = sortedDataSubs(seen)
	timeRange := p.deps.timeRange()
	if timeRange == nil {
		return errs.NewMsg(core.ErrBadConfig, "time range is required for historical series subscriptions")
	}
	items := make(map[string]*HistSeriesFeeder)
	pageRows, pageErr := p.seriesPageRows(subs)
	if pageErr != nil {
		return pageErr
	}
	var err error
	for _, sub := range subs {
		if sub == nil || sub.Ins == nil || orm.NormalizeSeriesSource(sub.Source) == orm.SeriesSourceKline {
			continue
		}
		src := p.catalog.GetDataSource(sub.Source)
		if src == nil {
			return errs.NewMsg(core.ErrBadConfig, "data source %q is not registered", sub.Source)
		}
		if src.Info() == nil {
			return errs.NewMsg(core.ErrBadConfig, "data source %q has no series info", sub.Source)
		}
		info, tfErr := resolveSourceSeriesInfo(src, sub.TimeFrame)
		if tfErr != nil {
			return tfErr
		}
		key := series.DataSubKey(info.Name, sub.Ins.ID, info.TimeFrame)
		var feeder *HistSeriesFeeder
		feeder, err = NewHistSeriesFeederWithRuntimeDeps(p.deps, p.seriesRepo, info, sub, p.seriesCB, timeRange.StartMS)
		if err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
		feeder.source = src
		feeder.BatchRows = pageRows
		feeder.BatchBytes = p.seriesPageBytes
		if old := p.series[key]; old != nil && old.sameProjection(feeder) {
			// Keep an existing cursor only if it already fits the new budget.
			if len(old.rows) <= pageRows && orm.CheckDataSeriesBytes(orm.WithSeriesReadByteLimit(context.Background(), p.seriesPageBytes), old.rows) == nil {
				old.BatchRows = pageRows
				old.BatchBytes = p.seriesPageBytes
				old.SetEndMS(timeRange.EndMS)
				items[key] = old
				continue
			}
		}
		ctx := p.deps.context()
		startMS, err_ := p.subscriptionWarmupStart(ctx, sub, timeRange.StartMS)
		if err_ != nil {
			return errs.New(core.ErrBadConfig, err_)
		}
		curMS := p.deps.timeMS()
		if curMS > timeRange.StartMS {
			startMS, err_ = p.subscriptionWarmupStart(ctx, sub, curMS)
			if err_ != nil {
				return errs.New(core.ErrBadConfig, err_)
			}
			feeder.warmEndMS = curMS
			feeder.SetEndMS(curMS)
			feeder.SetSeek(startMS)
			err := drainHistSeriesFeeder(feeder)
			p.deps.setTimeMS(curMS)
			if err != nil {
				return err
			}
			feeder.warmEndMS = timeRange.StartMS
			startMS = curMS
		}
		feeder.SetEndMS(timeRange.EndMS)
		feeder.SetSeek(startMS)
		if feeder.loadErr != nil {
			return feeder.loadErr
		}
		items[key] = feeder
	}
	p.series = items
	return nil
}

func drainHistSeriesFeeder(feeder *HistSeriesFeeder) *errs.Error {
	for {
		batch := feeder.GetBatch()
		if batch == nil {
			return nil
		}
		feeder.CallNext()
		if err := feeder.RunBatch(batch); err != nil {
			return err
		}
	}
}

func (p *HistProvider) downIfNeed() *errs.Error {
	if !p.allowDownload {
		return nil
	}
	// every feeder downloads from the data venue of its instrument's market
	holders := p.holderSnapshot()
	venues, canDown, venueErr := feederDownloadVenues(p.deps, holders)
	if venueErr != nil {
		return venueErr
	}
	if !canDown {
		return nil
	}
	sess, conn, err := p.deps.conn()
	if err != nil {
		return err
	}
	defer conn.Release()
	var pBar *utils.PrgBar
	if p.showLog {
		pBar = utils.NewPrgBar(len(holders)*core.StepTotal, "DownHist")
		defer pBar.Close()
		if p.pBar != nil {
			pBar.PrgCbs = append(pBar.PrgCbs, func(done int, total int) {
				p.pBar.SetProgress("downKline", float64(done)/float64(total))
			})
		}
	}
	for key, h := range holders {
		if venues[key] == nil {
			// the venue of this feeder's market serves no K-lines
			if pBar != nil {
				pBar.Add(core.StepTotal)
			}
			continue
		}
		err = h.DownIfNeed(sess, venues[key], pBar)
		if err != nil {
			p.deps.logger().Error("download ohlcv fail", zap.String("pair", h.getSymbol()), zap.Error(err))
			return err
		}
	}
	return nil
}

func (p *HistProvider) SubWarmPairs(items map[int32]map[string]int, delOther bool) *errs.Error {
	p.opMu.Lock()
	defer p.opMu.Unlock()
	newHolds, sinceMap, delPairs, err := p.subWarmPairs(items, delOther, p.pBar)
	if err != nil {
		return err
	}
	registry := p.wsRegistry()
	maxSince := int64(0)
	holders := make(map[int32]IHistDataFeeder)
	defSince := p.deps.timeMS()
	needSeek := make(map[int32]int64)
	for pair, since := range sinceMap {
		hold, ok := p.getHolder(pair)
		if !ok {
			continue
		}
		if since == 0 {
			since = defSince
		}
		holders[pair] = hold
		if hold.getNextMS() == 0 || hold.getStates()[0].SubNextMS != since {
			// Ignore here the targets that still exist after refreshing the trading pairs.
			// 这里忽略刷新交易对后，仍然存在的标的
			needSeek[pair] = since
		}
		maxSince = max(maxSince, since)
	}
	// handle symbols whose minimal timeframe changed but do not require warming up
	// 处理最小周期变化，但无需预热的品种
	for _, hold := range newHolds {
		staArr := hold.getStates()
		last := staArr[len(staArr)-1]
		if last.TFSecs > p.maxTfSecs {
			p.maxTfSecs = last.TFSecs
		}
		pair := hold.getSid()
		if _, ok := holders[pair]; ok {
			continue
		}
		holders[pair] = hold
		sta := staArr[0]
		needSeek[pair] = sta.SubNextMS
	}
	// 初始化高频数据订阅
	pairJobs := registry.Pairs(core.WsSubTrade)
	if len(pairJobs) > 0 {
		if p.wsLoader == nil {
			p.wsLoader, err = NewWsDataLoaderWithRuntimeDeps(p.deps)
			if err != nil {
				return err
			}
		}
		curMS := p.deps.timeMS()
		tradeMap := maps.Clone(p.trades)
		for _, pair := range pairJobs {
			delete(tradeMap, pair)
			if _, ok := p.trades[pair]; ok {
				continue
			}
			exs := p.symbols.BySID(pair)
			if exs == nil {
				return errs.NewMsg(core.ErrInvalidSymbol, "instrument %d not found in runtime symbol state", pair)
			}
			feed := newTradeFeeder(p.deps, registry, exs, p.wsLoader)
			feed.SetSeek(curMS)
			p.trades[pair] = feed
		}
		// 删除不再使用的
		for pair := range tradeMap {
			delete(p.trades, pair)
		}
	}
	// Delete items that are not warmed up
	// 删除未预热的项
	p.replaceHolders(holders)
	p.deps.setTimeMS(maxSince)
	if p.getEnd != nil {
		// 结束时间推迟3个bar，以便触发下次品种刷新
		endMs := p.getEnd() + int64(p.maxTfSecs*1000*3)
		timeRange := p.deps.timeRange()
		if timeRange == nil {
			return errs.NewMsg(core.ErrBadConfig, "time range is required for historical provider")
		}
		endMs = min(endMs, timeRange.EndMS)
		for _, h := range holders {
			h.SetEndMS(endMs)
		}
		for _, h := range p.trades {
			h.SetEndMS(endMs)
		}
	}
	// Check whether the data needs to be downloaded during the backtest. If so, it will be downloaded automatically.
	// 检查回测期间数据是否需要下载，如需要自动下载
	err = p.downIfNeed()
	if err != nil {
		return err
	}
	// After data is ensured in DB, initialize/refresh loaders.
	for pair, since := range needSeek {
		hold, ok := p.getHolder(pair)
		if !ok {
			continue
		}
		hold.SetSeek(since)
	}
	if len(newHolds) > 0 || len(delPairs) > 0 {
		p.SetDirty()
	}
	return err
}

func (p *HistProvider) UnSubPairs(pairs ...int32) *errs.Error {
	p.opMu.Lock()
	defer p.opMu.Unlock()
	_ = p.unSubPairs(pairs...)
	return nil
}

func (p *HistProvider) LoopMain() *errs.Error {
	if p.genericSubscriptionsSet && !p.genericSubscriptionsReady {
		return errs.NewMsg(core.ErrBadConfig, "generic subscription initialization failed; discard provider")
	}
	p.replayStarted = true
	if len(p.holderSnapshot()) == 0 && len(p.series) == 0 && len(p.trades) == 0 {
		return errs.NewMsg(core.ErrBadConfig, "no pairs to run")
	}
	timeRange := p.deps.timeRange()
	if timeRange == nil {
		return errs.NewMsg(core.ErrBadConfig, "time range is required for historical provider")
	}
	totalMS := (timeRange.EndMS - timeRange.StartMS) / 1000
	var pBar = utils.NewPrgBar(int(totalMS), "RunHist")
	if p.pBar != nil {
		pBar.PrgCbs = append(pBar.PrgCbs, func(done int, total int) {
			p.pBar.SetProgress("runBT", float64(done)/float64(total))
		})
	}
	defer pBar.Close()
	pBar.Last = timeRange.StartMS
	if p.showLog {
		p.deps.logger().Info("run data loop for backtest..")
	}
	err := runHistFeedersWithDrainObserver(p.deps, p.makeFeeders, p.dirtyVers, pBar, p.onTimeDrained)
	if p.pBar != nil {
		p.pBar.SetProgress("runBT", 1)
	}
	return err
}

func (p *HistProvider) makeFeeders() []IHistFeeder {
	holders := p.holderSnapshot()
	feeders := make([]IHistFeeder, 0, len(holders)+len(p.trades)+len(p.series))
	for _, key := range sortedSids(p.symbols, holders) {
		feeders = append(feeders, holders[key])
	}
	for _, key := range sortedSids(p.symbols, p.trades) {
		feeders = append(feeders, p.trades[key])
	}
	for _, key := range slices.Sorted(maps.Keys(p.series)) {
		feeders = append(feeders, p.series[key])
	}
	return feeders
}

func (p *HistProvider) Terminate() {
	p.dirtyVers <- -1
}

/*
RunHistFeedersWithRuntimeDeps replays historical feeders using one explicit
runtime's clock and cancellation state.

versions: When an integer greater than the previous value is received, makeFeeders will be called to re-acquire and continue running; when a negative number is received, exit immediately

pBar: optional, used to display a progress bar
*/
func RunHistFeedersWithRuntimeDeps(deps *RuntimeDeps, makeFeeders func() []IHistFeeder, versions chan int, pBar *utils.PrgBar) *errs.Error {
	return RunHistFeedersWithDrainObserver(deps, makeFeeders, versions, pBar, nil)
}

// HistDrainObserver runs after all scheduled events at visibleMS have succeeded,
// including the final timestamp. It is a replay boundary, not a universe barrier.
type HistDrainObserver func(visibleMS int64) *errs.Error

func (p *HistProvider) SetDrainObserver(observer HistDrainObserver) { p.onTimeDrained = observer }

func RunHistFeedersWithDrainObserver(deps *RuntimeDeps, makeFeeders func() []IHistFeeder, versions chan int, pBar *utils.PrgBar, observer HistDrainObserver) *errs.Error {
	if deps == nil {
		return errs.NewMsg(core.ErrBadConfig, "historical feeder replay requires explicit runtime dependencies")
	}
	return runHistFeedersWithDrainObserver(deps, makeFeeders, versions, pBar, observer)
}

func runHistFeedersWithDrainObserver(deps *RuntimeDeps, makeFeeders func() []IHistFeeder, versions chan int, pBar *utils.PrgBar, observer HistDrainObserver) *errs.Error {
	var lastBarMs int64
	var oldVer int
	var holds histFeederHeap
	var nextOrder uint64
	var firstInit = true
	barOrder := histBarOrderFor(deps)
	for {
		if deps.Core != nil {
			select {
			case <-deps.Core.Done():
				return nil
			default:
			}
		}
		var ver = 0
		select {
		case ver = <-versions:
			if ver < 0 {
				return nil
			}
		default:
			ver = 0
		}
		if ver > oldVer || firstInit {
			holds, nextOrder = initHistFeederHeap(makeFeeders, nextOrder, barOrder)
			oldVer = max(oldVer, ver)
			firstInit = false
		}
		if holds.Len() == 0 {
			break
		}
		item := heap.Pop(&holds).(*histFeederHeapItem)
		hold := item.feeder
		visibleMS := item.ms
		batch := hold.GetBatch()
		if batch == nil {
			break
		}
		hold.CallNext()
		batchTime := batch.TimeMS()
		lastBarMs = updateHistReplayProgress(pBar, lastBarMs, batchTime, deps)
		// 这里不要使用多个goroutine加速，反而更慢，且导致多次回测结果略微差异
		err := hold.RunBatch(batch)
		if err != nil {
			return err
		}
		item.order = nextOrder
		nextOrder++
		item.refresh()
		heap.Push(&holds, item)
		if observer != nil && holds[0].ms > visibleMS {
			if deps.context().Err() != nil {
				return nil
			}
			if err := observer(visibleMS); err != nil {
				return err
			}
		}
	}
	return nil
}

func initHistFeederHeap(makeFeeders func() []IHistFeeder, nextOrder uint64, barOrder histBarOrder) (histFeederHeap, uint64) {
	feeders := makeFeeders()
	holds := make(histFeederHeap, len(feeders))
	for i, feeder := range feeders {
		holds[i] = &histFeederHeapItem{feeder: feeder, order: nextOrder, barOrder: barOrder}
		holds[i].refresh()
		nextOrder++
	}
	heap.Init(&holds)
	return holds, nextOrder
}

func updateHistReplayProgress(pBar *utils.PrgBar, lastBarMs, batchTime int64, deps *RuntimeDeps) int64 {
	if batchTime <= lastBarMs {
		return lastBarMs
	}
	if pBar != nil {
		curMS := deps.timeMS()
		if pBar.Last == 0 {
			pBar.Last = curMS
		} else if curMS > pBar.Last {
			pBarAdd := (curMS - pBar.Last) / 1000
			if pBarAdd > 0 {
				pBar.Add(int(pBarAdd))
				pBar.Last = curMS
			}
		}
	}
	return batchTime
}

type histFeederHeapItem struct {
	feeder   IHistFeeder
	order    uint64
	barOrder histBarOrder
	// ms and symbol cache feeder.getNextMS()/getSymbol(). Only the feeder that was just popped and
	// advanced changes, so refresh re-reads them before the item is pushed back; Less never calls the feeder.
	ms     int64
	symbol string
	prio   uint64 // memoized BarPriority for prioMS
	prioMS int64
	prioOK bool
}

// histBarOrder selects how feeders due at the same bar time are ordered. Backtests (issue 112) use a neutral
// pseudo-random priority hash(bar time, symbol, seed) so that no symbol systematically wins limited capital;
// everything else keeps the symbol-ascending order.
type histBarOrder struct {
	hashed bool
	seed   uint64
}

func histBarOrderFor(deps *RuntimeDeps) histBarOrder {
	if !deps.isBacktest() {
		return histBarOrder{}
	}
	order := histBarOrder{hashed: true}
	if cfg := deps.configView(); cfg != nil {
		order.seed = cfg.BTBarOrderSeed
	}
	return order
}

// BarPriority is the neutral, reproducible priority of a symbol within one bar time: 64-bit FNV-1a over
// (seed, barMS, symbol). Lower value is processed first.
func BarPriority(barMS int64, symbol string, seed uint64) uint64 {
	const offset, prime = 14695981039346656037, 1099511628211
	h := uint64(offset)
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], seed)
	binary.LittleEndian.PutUint64(buf[8:], uint64(barMS))
	for _, c := range buf {
		h ^= uint64(c)
		h *= prime
	}
	for i := 0; i < len(symbol); i++ {
		h ^= uint64(symbol[i])
		h *= prime
	}
	// final avalanche (FNV low bits of similar inputs are correlated)
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

type histFeederHeap []*histFeederHeapItem

func (h histFeederHeap) Len() int {
	return len(h)
}

func (h histFeederHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	aMS, bMS := a.ms, b.ms
	if aMS != bMS {
		return aMS < bMS
	}
	if aMS != math.MaxInt64 {
		aSymbol, bSymbol := a.symbol, b.symbol
		if aSymbol != bSymbol {
			if a.barOrder.hashed {
				ha, hb := a.priority(aMS, aSymbol), b.priority(bMS, bSymbol)
				if ha != hb {
					return ha < hb
				}
			}
			return aSymbol < bSymbol
		}
	}
	return a.order < b.order
}

// refresh re-reads the feeder's next bar time and symbol into the cached comparison keys.
func (it *histFeederHeapItem) refresh() {
	it.ms = it.feeder.getNextMS()
	it.symbol = it.feeder.getSymbol()
}

// priority returns BarPriority(ms, symbol, seed), memoized per bar time: feeders
// due at the same time are compared many times while the heap is rebalanced.
func (it *histFeederHeapItem) priority(ms int64, symbol string) uint64 {
	if !it.prioOK || it.prioMS != ms {
		it.prio = BarPriority(ms, symbol, it.barOrder.seed)
		it.prioMS, it.prioOK = ms, true
	}
	return it.prio
}

func (h histFeederHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *histFeederHeap) Push(value any) {
	*h = append(*h, value.(*histFeederHeapItem))
}

func (h *histFeederHeap) Pop() any {
	old := *h
	last := len(old) - 1
	item := old[last]
	old[last] = nil
	*h = old[:last]
	return item
}

type LiveProvider struct {
	Provider[IDataFeeder]
	deps    *RuntimeDeps
	catalog *DataSourceCatalog
	symbols *orm.Catalog
	*SeriesWatcher
	OnDataSeries          func(msg *SeriesMsg, rows []*orm.DataSeries) *errs.Error
	handlerLock           sync.Mutex
	handlerWait           sync.WaitGroup
	handlerStop           bool
	lifecycleOnce         sync.Once
	klineSubscriptionsSet bool
	generationFactory     LiveProviderGenerationFactory
	subscriptionSink      *SubscriptionInstallation
	loopOnce              sync.Once
	loopDone              chan struct{}
	loopErr               *errs.Error
	ingressLocks          sync.Map // sid -> *sync.Mutex, ordered feeder ingress
	revisions             liveSeriesRevisionLedger
	revisionStreams       int
	// cont holds the routes of locally stitched continuous instruments (live_continuous.go)
	cont contRoutes
}

func (p *LiveProvider) DataSourceCatalog() *DataSourceCatalog {
	if p == nil {
		return nil
	}
	return p.catalog
}

// NewLiveProviderWithRuntimeDeps binds the provider, watcher, and all live
// feeders to one runtime.
func NewLiveProviderWithRuntimeDeps(deps *RuntimeDeps, callBack FnDataSeries, envEnd FuncEnvEnd) (*LiveProvider, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "live provider requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "live provider requires explicit strategy state")
	}
	symbols, catalog := deps.Symbols, deps.Catalog
	InstallFundamentals(deps)
	wsSubs := deps.wsJobs(symbols)
	watcher, err := NewSeriesWatcherWithRuntimeDeps(deps, deps.spiderAddr())
	if err != nil {
		return nil, err
	}
	provider := &LiveProvider{
		Provider: Provider[IDataFeeder]{
			holders: make(map[int32]IDataFeeder),
			newFeeder: func(exs *orm.Instrument, tfs []string) (IDataFeeder, *errs.Error) {
				// the instrument belongs to one of the runtime's markets: its feeder reads that market's venue
				if err := checkLiveInstrument(deps, exs); err != nil {
					return nil, err
				}
				if exs.Combined {
					// a continuous instrument starts from a roll table that is current for the closed days
					catchUpRollTable(deps, exs)
				}
				feeder, err := NewSeriesFeederWithRuntimeDeps(deps, exs, callBack, true)
				if err != nil {
					return nil, err
				}
				feeder.SubTfs(tfs, false)
				feeder.OnEnvEnd = envEnd
				return feeder, nil
			},
			dirtyVers: make(chan int, 5),
			deps:      deps,
			wsSubs:    wsSubs,
		},
		deps:          deps,
		catalog:       catalog,
		symbols:       symbols,
		SeriesWatcher: watcher,
	}
	watcher.OnDataMsg = makeOnSeriesMsg(provider)
	watcher.OnTrades = makeOnTrade(provider)
	watcher.OnDepth = makeOnDepth(provider)
	provider.generationFactory = func(ctx context.Context, plan *SubscriptionPlan) (*LiveProvider, error) {
		isolated, err := isolateSubscriptionDeps(deps, ctx, plan)
		if err != nil {
			return nil, err
		}
		next, createErr := NewLiveProviderWithRuntimeDeps(isolated, func(*orm.DataSeries) {}, func(*orm.DataSeries) {})
		if createErr != nil {
			return nil, createErr
		}
		return next, nil
	}
	provider.registerLifecycle()
	// 立刻订阅实时价格
	//err = watcher.SendMsg("subscribe", []string{
	//	fmt.Sprintf("price_%s_%s", exchangeName, market),
	//})
	//if err != nil {
	//	return nil, err
	//}
	return provider, nil
}

// registerLifecycle gives a directly-created provider the same stop -> join
// ownership as the composition-root trader. Existing trader lifecycle wiring
// may also register these callbacks; Stop and Join are intentionally
// idempotent, and the once guard prevents duplicate registration on retries.
func (p *LiveProvider) registerLifecycle() {
	if p == nil || p.deps == nil || p.deps.Callbacks == nil || p.deps.IsolatedSubscriptions {
		return
	}
	lifecycle, ok := p.deps.Callbacks.(LifecycleRegistrar)
	if !ok {
		return
	}
	p.lifecycleOnce.Do(func() {
		lifecycle.OnClose(func() {
			_ = p.Stop()
		})
		lifecycle.OnCloseWait(p.Join)
	})
}

func (p *LiveProvider) SubWarmPairs(items map[int32]map[string]int, delOther bool) *errs.Error {
	p.opMu.Lock()
	defer p.opMu.Unlock()
	newHolds, sinceMap, delPairs, err := p.subWarmPairs(items, delOther, nil)
	if err != nil {
		return err
	}
	if len(newHolds) > 0 {
		var jobs []WatchJob
		minSince := p.deps.timeMS()
		for _, h := range newHolds {
			sta := h.getStates()[0]
			sid := h.getSid()
			symbol := h.getSymbol()
			since, ok := sinceMap[sid]
			if ok {
				minSince = min(minSince, since)
			}
			if p.symbols == nil {
				return errs.NewMsg(core.ErrInvalidSymbol, "%s not found in runtime symbol state", symbol)
			}
			exs := p.symbols.BySID(sid)
			if exs == nil {
				return errs.NewMsg(core.ErrInvalidSymbol, "%s not found in runtime symbol state", symbol)
			}
			if line, stitched := p.locallyStitched(exs); stitched {
				// a continuous instrument has no live series of its own: its contracts are watched instead
				// and their bars are routed to its feeder (live_continuous.go)
				jobs = append(jobs, p.continuousJobs(exs, line, sta.TimeFrame, since)...)
				continue
			}
			if sta.TFSecs >= 3600 {
				p.symbols.AddHourSymbol(exs)
			} else {
				if ok {
					jobs = append(jobs, WatchJob{
						Ins:       exs,
						Symbol:    symbol,
						TimeFrame: sta.TimeFrame,
						Since:     since,
					})
				}
				p.symbols.Sub1mSymbol(exs)
			}
		}
		if len(jobs) > 0 && p.SeriesWatcher != nil {
			// each job is watched with the identity of its instrument's market
			err = p.WatchJobs("", "", "ohlcv", jobs...)
			if err != nil {
				return err
			}
		}
		registry := p.wsRegistry()
		for _, msgType := range wsTypes(registry) {
			pairs := wsPairs(registry, msgType)
			jobs = make([]WatchJob, 0, len(pairs))
			for _, pair := range pairs {
				ins := p.symbols.BySID(pair)
				if ins == nil {
					return errs.NewMsg(core.ErrInvalidSymbol, "instrument %d not found in runtime symbol state", pair)
				}
				for _, target := range p.watchTargets(ins) {
					jobs = append(jobs, WatchJob{Ins: target, Symbol: target.Symbol, TimeFrame: "1m"})
				}
			}
			if p.SeriesWatcher == nil {
				continue
			}
			err = p.WatchJobs("", "", msgType, jobs...)
			if err != nil {
				return err
			}
		}
	}
	if len(delPairs) > 0 {
		err = p.UnWatchJobs("", "", "ohlcv", p.unwatchPairs(delPairs))
		if err != nil {
			return err
		}
	}
	return nil
}

// unwatchPairs maps removed holders to what stops being watched: a continuous instrument stands for its
// contracts (the ones nothing else needs).
func (p *LiveProvider) unwatchPairs(pairs []int32) []int32 {
	out := make([]int32, 0, len(pairs))
	for _, pair := range pairs {
		if p.cont.get(pair) != nil {
			out = append(out, p.dropContinuous(pair)...)
			continue
		}
		out = append(out, pair)
	}
	return out
}

func (p *LiveProvider) UnSubPairs(pairs ...int32) *errs.Error {
	p.opMu.Lock()
	defer p.opMu.Unlock()
	removed := p.unSubPairs(pairs...)
	if len(removed) == 0 {
		return nil
	}
	return p.UnWatchJobs("", "", "ohlcv", p.unwatchPairs(pairs))
}

func (p *LiveProvider) LoopMain() *errs.Error {
	p.loopOnce.Do(func() {
		p.loopDone = make(chan struct{})
		go func() {
			defer close(p.loopDone)
			p.loopErr = p.liveLoopError(p.RunForever())
			_ = p.Close()
			p.Join()
		}()
	})
	<-p.loopDone
	return p.loopErr
}

func (p *LiveProvider) liveLoopError(err *errs.Error) *errs.Error {
	p.handlerLock.Lock()
	stopped := p.handlerStop
	p.handlerLock.Unlock()
	if stopped && errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

func (p *LiveProvider) beginHandler() bool {
	p.handlerLock.Lock()
	defer p.handlerLock.Unlock()
	if p.handlerStop {
		return false
	}
	if p.deps != nil && p.deps.Callbacks != nil && !p.deps.Callbacks.EnterCallback() {
		return false
	}
	p.handlerWait.Add(1)
	return true
}

func (p *LiveProvider) leaveHandler() {
	p.handlerWait.Done()
	if p.deps != nil && p.deps.Callbacks != nil {
		p.deps.Callbacks.LeaveCallback()
	}
}

func (p *LiveProvider) joinHandlers() {
	p.handlerWait.Wait()
}

func (p *LiveProvider) runHandler(hold IDataFeeder, tfMSecs int64, msg *SeriesMsg, rows []*orm.DataSeries) {
	if p.subscriptionSink != nil {
		if projector, ok := hold.(interface {
			enrichSubscriptionInput(string, []*orm.DataSeries) ([]*orm.DataSeries, *errs.Error)
		}); ok {
			projected, err := projector.enrichSubscriptionInput(utils2.SecsToTF(msg.TFSecs), rows)
			if err != nil {
				p.subscriptionSink.report(err)
				return
			}
			rows = projected
		}
		accepted, gateErr := p.acceptRevisionRows(hold, tfMSecs, msg, rows)
		if gateErr != nil {
			p.subscriptionSink.report(gateErr)
			return
		}
		rows = accepted
		if len(rows) == 0 {
			return
		}
	}
	if exs := rows[0].Ins; exs != nil && exs.Combined {
		// the roll table the route has loaded is in effect for the very bar that needs it
		p.adoptLine(hold, exs)
	}
	_, err := hold.onNewData(tfMSecs, rows)
	if err != nil {
		p.deps.logger().Error("onNewData fail", zap.Int32("sid", msg.Sid), zap.Error(err))
		if p.subscriptionSink != nil {
			p.subscriptionSink.report(err)
		}
		return
	}
	if p.OnDataSeries != nil {
		err = p.OnDataSeries(msg, rows)
		if err != nil {
			p.deps.logger().Error("OnDataSeries fail", zap.Int32("sid", msg.Sid), zap.Error(err))
			if p.subscriptionSink != nil {
				p.subscriptionSink.report(err)
			}
		}
	}
}

// Close stops intake and the socket. Join is a separate phase so a handler
// can safely close its own provider.
func (p *LiveProvider) Close() *errs.Error {
	if p == nil {
		return nil
	}
	p.handlerLock.Lock()
	p.handlerStop = true
	p.handlerLock.Unlock()
	p.stopContinuousLoop()
	if p.SeriesWatcher == nil || p.SeriesWatcher.ClientIO == nil {
		return nil
	}
	return p.SeriesWatcher.ClientIO.Stop()
}

// Stop is the non-blocking stop phase of the provider lifecycle. Call Join
// from the owner after Stop when all accepted callbacks must have completed.
func (p *LiveProvider) Stop() *errs.Error {
	return p.Close()
}

// Join waits for the socket listeners and provider callbacks admitted before
// Close or Stop. The stop phase must run first to prevent new admissions.
func (p *LiveProvider) Join() {
	if p == nil {
		return
	}
	p.handlerLock.Lock()
	stopped := p.handlerStop
	p.handlerLock.Unlock()
	if !stopped {
		return
	}
	if p.SeriesWatcher != nil && p.SeriesWatcher.ClientIO != nil {
		p.SeriesWatcher.ClientIO.Join()
	}
	p.joinContinuousLoop()
	p.joinHandlers()
}

func makeOnSeriesMsg(p *LiveProvider) func(msg *SeriesMsg) {
	return func(msg *SeriesMsg) {
		if !p.beginHandler() {
			return
		}
		// a message is admitted for an instrument the runtime knows, and with the label of that instrument's market
		exs := p.msgInstrument(msg)
		if exs == nil || msg.Market != "" && msg.Market != p.marketLabel(exs) {
			p.leaveHandler()
			return
		}
		if len(msg.Rows) == 0 {
			p.leaveHandler()
			return
		}
		if msg.Interval < msg.TFSecs {
			fireWsSeries(p, msg)
		}
		// the feeder of the instrument itself, and the feeder of every continuous instrument that trades from
		// it at the time of the rows (relabelled, see live_continuous.go)
		targets := p.seriesTargets(exs, msg)
		if len(targets) == 0 {
			p.leaveHandler()
			return
		}
		for i, target := range targets {
			if target.ins != exs && target.msg.Interval < target.msg.TFSecs {
				fireWsSeries(p, target.msg)
			}
			// the first target takes over the admission of the message, each further one is admitted itself
			p.deliverSeries(target, i == 0)
		}
	}
}

// deliverSeries hands a message to the feeder of one instrument: complete bars go on at once, an update of a bar
// that is still open waits for the next update or for the bar's end.
func (p *LiveProvider) deliverSeries(target seriesTarget, admittedAlready bool) {
	if !admittedAlready && !p.beginHandler() {
		return
	}
	admitted := true
	defer func() {
		if admitted {
			p.leaveHandler()
		}
	}()
	exs, msg, hold := target.ins, target.msg, target.hold
	lockValue, _ := p.ingressLocks.LoadOrStore(exs.ID, &sync.Mutex{})
	ingressLock := lockValue.(*sync.Mutex)
	// Acquire before dispatch so socket arrival order is also feeder order.
	ingressLock.Lock()
	lockOwned := true
	defer func() {
		if lockOwned {
			ingressLock.Unlock()
		}
	}()
	tfMSecs := int64(msg.TFSecs * 1000)
	handleNewRows := func(rows []*orm.DataSeries) {
		// Transfer the admission token explicitly to the asynchronous callback.
		// The callback is admitted before Stop seals the provider.
		admitted = false
		lockOwned = false
		go func() {
			defer p.leaveHandler()
			defer ingressLock.Unlock()
			p.runHandler(hold, tfMSecs, msg, rows)
		}()
	}
	// The weighting factor has been calculated during the start-up or market break, and the weighting is automatically carried out internally
	// 已在启动或休市期间计算复权因子，内部会自动进行复权
	if msg.Interval >= msg.TFSecs {
		handleNewRows(msg.Rows)
		return
	}
	// The frequency of updates is lower than the bar cycle, and what is received may not be completed
	// 更新频率低于bar周期，收到的可能未完成
	lastIdx := len(msg.Rows) - 1
	doneRows, lastRow := msg.Rows[:lastIdx], msg.Rows[lastIdx]
	waitData := hold.getWaitData()
	if waitData != nil && waitData.TimeMS < lastRow.TimeMS {
		doneRows = append([]*orm.DataSeries{waitData}, doneRows...)
		hold.setWaitData(nil)
	}
	if len(doneRows) > 0 {
		handleNewRows(doneRows)
		return
	}
	if msg.Interval <= 5 && hold.getStates()[0].TFSecs >= 60 {
		// The update is fast, and the cycle required is relatively long, so it is required to be considered complete when the next bar occurs (follow the above logic)
		// 更新很快，需要的周期相对较长，则要求出现下一个bar时认为完成（走上面逻辑）
		hold.setWaitData(lastRow.CloneWithExSymbol(exs))
		return
	}
	// The frequency of updates is relatively low, or the proportion of the required cycle is large, and the approximate completion is considered complete
	// 更新频率相对不高，或占需要的周期比率较大，近似完成认为完成
	nowMS := p.deps.timeMS()
	endLackSecs := int((exs.Calendar().BarEnd(tfMSecs, lastRow.TimeMS) - nowMS) / 1000)
	if endLackSecs*2 < msg.Interval {
		// The missing time is less than half of the update interval and is considered complete.
		// 缺少的时间不足更新间隔的一半，认为完成。
		handleNewRows([]*orm.DataSeries{lastRow})
	} else {
		hold.setWaitData(lastRow.CloneWithExSymbol(exs))
	}
}

type klineFieldReader func(exs *orm.Instrument, tf string, fields []string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error)

func enrichStoredKlineFieldsWithRuntimeDepsAndReader(deps *RuntimeDeps, exs *orm.Instrument, tf string,
	rows []*orm.DataSeries, reader klineFieldReader, extraFields ...[]string,
) ([]*orm.DataSeries, *errs.Error) {
	var symbols *orm.Catalog
	var strategies series.StrategyState
	if deps != nil {
		symbols = deps.Symbols
		strategies = deps.Strategies
	}
	if strategies != nil && symbols == nil {
		symbols = strategies.SymbolCatalog()
	}
	if reader == nil && deps != nil {
		reader = func(exs *orm.Instrument, tf string, fields []string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
			sess, conn, connErr := deps.conn()
			if connErr != nil {
				return nil, connErr
			}
			defer conn.Release()
			if symbols != nil {
				sess = sess.WithSeriesCatalog(symbols)
			}
			return sess.Read(context.Background(), orm.ReadRequest{Ins: exs, TimeFrame: tf, Fields: fields, StartMS: startMS, EndMS: endMS, Limit: 0, WithUnfinished: false})
		}
	}
	return enrichStoredKlineFieldsWithState(strategies, symbols, exs, tf, rows, reader, extraFields...)
}

// klineFieldsNeedEnrich reports whether the fields requested for the stream (strategy subscriptions plus the
// feeder's own extras) include a column beyond the default kline fields.
func klineFieldsNeedEnrich(deps *RuntimeDeps, exs *orm.Instrument, tf string, extraFields ...[]string) bool {
	if exs == nil {
		return false
	}
	var symbols *orm.Catalog
	var strategies series.StrategyState
	if deps != nil {
		symbols = deps.Symbols
		strategies = deps.Strategies
	}
	if strategies != nil && symbols == nil {
		symbols = strategies.SymbolCatalog()
	}
	fields := klineRequestFields(strategies, symbols, exs, tf, extraFields...)
	for _, field := range fields {
		if !isDefaultKlineField(field) {
			return true
		}
	}
	return false
}

func klineRequestFields(strategies series.StrategyState, symbols *orm.Catalog, exs *orm.Instrument, tf string, extraFields ...[]string) []string {
	var fields []string
	if strategies != nil {
		fields = strategies.KlineSubFieldsShared(symbols, exs.ID, tf)
	} else {
		// Without a strategy state only the base projection is requested.
		fields = orm.NormalizeSeriesFields(orm.SeriesSourceKline, nil)
	}
	for _, extra := range extraFields {
		if len(extra) > 0 {
			fields = orm.MergeSeriesFields(fields, extra)
		}
	}
	return fields
}

func enrichStoredKlineFieldsWithState(strategies series.StrategyState, symbols *orm.Catalog, exs *orm.Instrument, tf string,
	rows []*orm.DataSeries, reader klineFieldReader, extraFields ...[]string,
) ([]*orm.DataSeries, *errs.Error) {
	if exs == nil || len(rows) == 0 {
		return rows, nil
	}
	fields := klineRequestFields(strategies, symbols, exs, tf, extraFields...)
	return enrichKlineFieldRows(exs, tf, fields, rows, reader)
}

func enrichKlineFieldRows(exs *orm.Instrument, tf string, fields []string, rows []*orm.DataSeries,
	reader klineFieldReader,
) ([]*orm.DataSeries, *errs.Error) {
	var extraFields []string
	for _, field := range fields {
		if !isDefaultKlineField(field) {
			extraFields = append(extraFields, field)
		}
	}
	if len(extraFields) == 0 || len(rows) == 0 {
		return rows, nil
	}
	if reader == nil {
		return nil, errs.NewMsg(core.ErrBadConfig,
			"stored kline field enrichment requires an explicit reader: pair=%s timeframe=%s", exs.Symbol, tf)
	}

	needsRead := make(map[int64]bool)
	for _, row := range rows {
		if row == nil {
			return nil, errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot be enriched: pair=%s timeframe=%s", exs.Symbol, tf)
		}
		for _, field := range extraFields {
			if _, ok := row.Values[field]; !ok {
				needsRead[row.TimeMS] = true
				break
			}
		}
	}
	if len(needsRead) == 0 {
		return rows, nil
	}

	var startMS, endMS int64
	var hasRange bool
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	for _, row := range rows {
		if !needsRead[row.TimeMS] {
			continue
		}
		if !hasRange || row.TimeMS < startMS {
			startMS = row.TimeMS
		}
		rowEndMS := row.EndMS
		if rowEndMS <= row.TimeMS {
			rowEndMS = row.TimeMS + tfMSecs
		}
		if !hasRange || rowEndMS > endMS {
			endMS = rowEndMS
		}
		hasRange = true
	}
	if !hasRange || endMS <= startMS {
		return nil, errs.NewMsg(core.ErrInvalidBars,
			"kline row has no valid time range for enrichment: pair=%s timeframe=%s", exs.Symbol, tf)
	}

	stored, err := reader(exs, tf, fields, startMS, endMS)
	if err != nil {
		return nil, err
	}
	byTime := make(map[int64]*orm.DataSeries, len(stored))
	for _, row := range stored {
		if row != nil {
			byTime[row.TimeMS] = row
		}
	}
	for _, row := range rows {
		if !needsRead[row.TimeMS] {
			continue
		}
		storedRow, ok := byTime[row.TimeMS]
		if !ok {
			return nil, errs.NewMsg(core.ErrDbReadFail,
				"stored kline row missing for enrichment: pair=%s timeframe=%s time_ms=%d",
				exs.Symbol, tf, row.TimeMS)
		}
		for _, field := range extraFields {
			if _, present := row.Values[field]; present {
				continue
			}
			if _, present := storedRow.Values[field]; !present {
				return nil, errs.NewMsg(core.ErrDbReadFail,
					"stored kline field missing for enrichment: pair=%s timeframe=%s time_ms=%d field=%s",
					exs.Symbol, tf, row.TimeMS, field)
			}
		}
	}
	return mergeKlineFieldRows(rows, byTime), nil
}

func mergeKlineFieldRows(rows []*orm.DataSeries, byTime map[int64]*orm.DataSeries) []*orm.DataSeries {
	out := make([]*orm.DataSeries, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			out = append(out, row)
			continue
		}
		full := byTime[row.TimeMS]
		if full == nil {
			out = append(out, row)
			continue
		}
		cp := *row
		cp.Values = make(map[string]any, len(row.Values)+len(full.Values))
		for key, val := range row.Values {
			cp.Values[key] = val
		}
		for key, val := range full.Values {
			if !isDefaultKlineField(key) {
				if _, exists := cp.Values[key]; exists {
					continue
				}
				// stored columns are raw: a field joined to an adjusted bar moves to the bar's price space
				cp.Values[key] = row.Adj.ScaleValue(key, val)
			}
		}
		out = append(out, &cp)
	}
	return out
}

func hasExtraKlineFields(fields []string) bool {
	for _, field := range fields {
		if !isDefaultKlineField(field) {
			return true
		}
	}
	return false
}

func isDefaultKlineField(field string) bool {
	switch field {
	case "open", "high", "low", "close", "volume", "quote", "buy_volume", "trade_num":
		return true
	default:
		return false
	}
}

// wsTypes are the message types with subscribed pairs; a nil view has none.
func wsTypes(reg series.WsJobs) []string {
	if reg == nil {
		return nil
	}
	return reg.Types()
}

// wsPairs are the sids subscribed for msgType; a nil view has none.
func wsPairs(reg series.WsJobs, msgType string) []int32 {
	if reg == nil {
		return nil
	}
	return reg.Pairs(msgType)
}

// forEachWsJob runs fn for the jobs subscribed to msgType of sid; a nil view has none.
func forEachWsJob(reg series.WsJobs, msgType string, sid int32, fn func(series.WsJob)) {
	if reg != nil {
		reg.ForEach(msgType, sid, fn)
	}
}

func makeOnTrade(p *LiveProvider) func(ins *orm.Instrument, trades []*banexg.Trade) {
	return func(ins *orm.Instrument, trades []*banexg.Trade) {
		if !p.beginHandler() {
			return
		}
		defer p.leaveHandler()
		if len(trades) == 0 {
			return
		}
		forEachWsJob(p.wsRegistry(), core.WsSubTrade, ins.ID, func(job series.WsJob) {
			job.OnWsTrades(ins.Symbol, trades)
		})
	}
}

func makeOnDepth(p *LiveProvider) func(ins *orm.Instrument, dep *banexg.OrderBook) {
	return func(ins *orm.Instrument, dep *banexg.OrderBook) {
		if !p.beginHandler() {
			return
		}
		defer p.leaveHandler()
		forEachWsJob(p.wsRegistry(), core.WsSubDepth, ins.ID, func(job series.WsJob) {
			job.OnWsDepth(dep)
		})
	}
}

func fireWsSeries(p *LiveProvider, msg *SeriesMsg) {
	if len(msg.Rows) == 0 {
		return
	}
	last := msg.Rows[len(msg.Rows)-1]
	exs := p.msgInstrument(msg)
	if exs == nil {
		return
	}
	view, err := last.OHLCV(exs)
	if err != nil {
		log.Error("ws series missing OHLCV", zap.String("p", exs.Symbol), zap.Error(err))
		return
	}
	if p.deps != nil {
		hasBook := false
		if p.deps.Core != nil {
			_, hasBook = p.deps.Core.GetOdBook(exs.ID)
		}
		if !hasBook {
			if prices := p.deps.priceState(); prices != nil {
				prices.SetPriceAt(p.deps.timeMS(), exs, view.Close, view.Close)
			}
		}
	}
	forEachWsJob(p.wsRegistry(), core.WsSubKLine, exs.ID, func(job series.WsJob) {
		job.OnWsSeries(exs, last, view)
	})
}
