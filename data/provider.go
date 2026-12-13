package data

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"net"
	"slices"
	"sync"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/series"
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
func marketLabelOf(symbols *ormCatalog.Catalog, ins *orm.Instrument) string {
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
func sidSymbol(state *ormCatalog.Catalog, sid int32) string {
	if state != nil {
		if ins := state.BySID(sid); ins != nil {
			return ins.Symbol
		}
	}
	return ""
}

// sortedSids orders instrument ids by symbol then id: the legacy iteration order of the symbol-keyed
// registries (a symbol is unique inside one market), with the id as the tie-break between markets.
func sortedSids[V any](state *ormCatalog.Catalog, items map[int32]V) []int32 {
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

type HistProvider struct {
	FeederSet
	deps                      *RuntimeDeps
	catalog                   *DataSourceCatalog
	symbols                   *ormCatalog.Catalog
	getEnd                    FnGetInt64
	maxTfSecs                 int
	pBar                      *cliui.StagedPrg
	allowDownload             bool
	series                    map[string]*HistSeriesFeeder
	seriesCB                  FnDataSeries
	seriesRepo                ormSeries.SeriesRepo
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

// histHolders is the set of holders as replay feeders. Every feeder a historical provider creates is one.
func (p *HistProvider) histHolders() map[int32]IHistDataFeeder {
	holders := p.holderSnapshot()
	out := make(map[int32]IHistDataFeeder, len(holders))
	for sid, hold := range holders {
		if h, ok := hold.(IHistDataFeeder); ok {
			out[sid] = h
		}
	}
	return out
}

func (p *HistProvider) histHolder(sid int32) (IHistDataFeeder, bool) {
	hold, ok := p.getHolder(sid)
	if !ok {
		return nil, false
	}
	h, ok := hold.(IHistDataFeeder)
	return h, ok
}

func (p *HistProvider) DataSourceCatalog() *DataSourceCatalog {
	if p == nil {
		return nil
	}
	return p.catalog
}

// NewHistProvider binds all runtime-owned data dependencies to
// the provider and every feeder it creates.
func NewHistProvider(deps *RuntimeDeps, callBack FnDataSeries, envEnd FuncEnvEnd, getEnd FnGetInt64, showLog bool, pBar *cliui.StagedPrg) (*HistProvider, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical provider requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical provider requires explicit strategy state")
	}
	symbols, catalog := deps.Symbols, deps.Catalog
	InstallFundamentals(deps)
	wsSubs := deps.wsJobs(symbols)
	seriesRepo := ormSeries.NewSeriesRepo(deps.storage())
	var p *HistProvider
	p = &HistProvider{
		FeederSet: FeederSet{
			holders: make(map[int32]IDataFeeder),
			newFeeder: func(exs *orm.Instrument, tfs []string) (IDataFeeder, *errs.Error) {
				if subs := p.genericKlineSubs[exs.ID]; len(subs) > 0 {
					exs = subs[0].Ins
				}
				feeder, err := NewDBSeriesFeeder(deps, exs, callBack, showLog)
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
		feeder, err = NewHistSeriesFeeder(p.deps, p.seriesRepo, info, sub, p.seriesCB, timeRange.StartMS)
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
	holders := p.histHolders()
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
	var pBar *cliui.PrgBar
	if p.showLog {
		pBar = cliui.NewPrgBar(len(holders)*core.StepTotal, "DownHist")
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
	holders := make(map[int32]IDataFeeder)
	defSince := p.deps.timeMS()
	needSeek := make(map[int32]int64)
	for pair, since := range sinceMap {
		hold, ok := p.histHolder(pair)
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
			p.wsLoader, err = NewWsDataLoader(p.deps)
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
		for _, h := range p.histHolders() {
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
		hold, ok := p.histHolder(pair)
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
	var pBar = cliui.NewPrgBar(int(totalMS), "RunHist")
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
	driver := &heapDriver{deps: p.deps, makeFeeders: p.makeFeeders, versions: p.dirtyVers, pBar: pBar, observer: p.onTimeDrained}
	err := driver.Drive()
	if p.pBar != nil {
		p.pBar.SetProgress("runBT", 1)
	}
	return err
}

func (p *HistProvider) makeFeeders() []IHistFeeder {
	holders := p.histHolders()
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

type LiveProvider struct {
	FeederSet
	deps    *RuntimeDeps
	catalog *DataSourceCatalog
	symbols *ormCatalog.Catalog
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
	ingress               sync.Map // sid -> *ingressSlot, see live_ingress.go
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

// NewLiveProvider binds the provider, watcher, and all live
// feeders to one runtime.
func NewLiveProvider(deps *RuntimeDeps, callBack FnDataSeries, envEnd FuncEnvEnd) (*LiveProvider, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "live provider requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "live provider requires explicit strategy state")
	}
	symbols, catalog := deps.Symbols, deps.Catalog
	InstallFundamentals(deps)
	wsSubs := deps.wsJobs(symbols)
	watcher, err := NewSeriesWatcher(deps, deps.spiderAddr())
	if err != nil {
		return nil, err
	}
	provider := &LiveProvider{
		FeederSet: FeederSet{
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
				feeder, err := NewSeriesFeeder(deps, exs, callBack, true)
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
		next, createErr := NewLiveProvider(isolated, func(*orm.DataSeries) {}, func(*orm.DataSeries) {})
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

// LoopMain runs the live driver until the socket ends.
func (p *LiveProvider) LoopMain() *errs.Error {
	return (&socketDriver{p: p}).Drive()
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
		if msg = p.assembleSource(exs, msg); msg == nil {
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
	slot := p.ingressSlot(exs.ID)
	ingressLock := &slot.lock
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
	// The frequency of updates is lower than the bar cycle, and what is received may not be completed: the gate
	// decides which rows are finished (live_ingress.go).
	// 更新频率低于bar周期，收到的可能未完成
	states := hold.getStates()
	finestSecs := 0
	if msg.Interval <= 5 {
		finestSecs = states[0].TFSecs
	}
	done := slot.gate.Admit(pipeline.GateInput{
		Rows:         msg.Rows,
		IntervalSecs: msg.Interval,
		TFSecs:       msg.TFSecs,
		FinestSecs:   finestSecs,
		NowMS:        p.deps.timeMS(),
		BarEnd:       func(timeMS int64) int64 { return exs.Calendar().BarEnd(tfMSecs, timeMS) },
		Ins:          exs,
	})
	if len(done) > 0 {
		handleNewRows(done)
	}
}

type klineFieldReader func(exs *orm.Instrument, tf string, fields []string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error)

func enrichStoredKlineFieldsWithRuntimeDepsAndReader(deps *RuntimeDeps, exs *orm.Instrument, tf string,
	rows []*orm.DataSeries, reader klineFieldReader, extraFields ...[]string,
) ([]*orm.DataSeries, *errs.Error) {
	var symbols *ormCatalog.Catalog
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
				sess = ormCatalog.On(sess).WithSeriesCatalog(symbols)
			}
			return ormSeries.On(sess).Read(context.Background(), ormSeries.ReadRequest{Ins: exs, TimeFrame: tf, Fields: fields, StartMS: startMS, EndMS: endMS, Limit: 0, WithUnfinished: false})
		}
	}
	return enrichStoredKlineFields(strategies, symbols, exs, tf, rows, reader, extraFields...)
}

// klineFieldsNeedEnrich reports whether the fields requested for the stream (strategy subscriptions plus the
// feeder's own extras) include a column beyond the default kline fields.
func klineFieldsNeedEnrich(deps *RuntimeDeps, exs *orm.Instrument, tf string, extraFields ...[]string) bool {
	if exs == nil {
		return false
	}
	var symbols *ormCatalog.Catalog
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

func klineRequestFields(strategies series.StrategyState, symbols *ormCatalog.Catalog, exs *orm.Instrument, tf string, extraFields ...[]string) []string {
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

func enrichStoredKlineFields(strategies series.StrategyState, symbols *ormCatalog.Catalog, exs *orm.Instrument, tf string,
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
