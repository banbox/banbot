package replay

import (
	"context"
	"maps"
	"slices"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/fundamentals"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

type HistProvider struct {
	data.FeederSet
	Deps                      *data.RuntimeDeps
	catalog                   *source.DataSourceCatalog
	Symbols                   *ormCatalog.Catalog
	getEnd                    data.FnGetInt64
	maxTfSecs                 int
	pBar                      *cliui.StagedPrg
	allowDownload             bool
	series                    map[string]*HistSeriesFeeder
	seriesCB                  data.FnDataSeries
	seriesRepo                ormSeries.SeriesRepo
	seriesBatchRows           int
	seriesPageBytes           int64
	seriesPrefetchBudget      int
	onTimeDrained             HistDrainObserver
	genericKlineSubs          map[int32][]source.Subscription
	genericPageRows           int
	genericSubscriptionsSet   bool
	genericSubscriptionsReady bool
	replayStarted             bool
	compiledSubscriptions     *source.SubscriptionPlan

	wsLoader *WsDataLoader
	trades   map[int32]*TradeFeeder
}

// histHolders is the set of holders as replay feeders. Every feeder a historical provider creates is one.
func (p *HistProvider) histHolders() map[int32]data.IHistDataFeeder {
	holders := p.HolderSnapshot()
	out := make(map[int32]data.IHistDataFeeder, len(holders))
	for sid, hold := range holders {
		if h, ok := hold.(data.IHistDataFeeder); ok {
			out[sid] = h
		}
	}
	return out
}

func (p *HistProvider) histHolder(sid int32) (data.IHistDataFeeder, bool) {
	hold, ok := p.GetHolder(sid)
	if !ok {
		return nil, false
	}
	h, ok := hold.(data.IHistDataFeeder)
	return h, ok
}

func (p *HistProvider) DataSourceCatalog() *source.DataSourceCatalog {
	if p == nil {
		return nil
	}
	return p.catalog
}

// NewHistProvider binds all runtime-owned data dependencies to
// the provider and every feeder it creates.
func NewHistProvider(deps *data.RuntimeDeps, callBack data.FnDataSeries, envEnd data.FuncEnvEnd, getEnd data.FnGetInt64, showLog bool, pBar *cliui.StagedPrg) (*HistProvider, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical provider requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical provider requires explicit strategy state")
	}
	symbols, catalog := deps.Symbols, deps.Catalog
	fundamentals.InstallFundamentals(deps)
	wsSubs := deps.WsJobs(symbols)
	seriesRepo := ormSeries.NewSeriesRepo(deps.Store())
	var p *HistProvider
	p = &HistProvider{
		FeederSet: data.FeederSet{
			Holders: make(map[int32]data.IDataFeeder),
			NewFeeder: func(exs *orm.Instrument, tfs []string) (data.IDataFeeder, *errs.Error) {
				if subs := p.genericKlineSubs[exs.ID]; len(subs) > 0 {
					exs = subs[0].Ins
				}
				feeder, err := data.NewDBSeriesFeeder(deps, exs, callBack, showLog)
				if err != nil {
					return nil, err
				}
				feeder.OnEnvEnd = envEnd
				configureKlineSubscriptions(feeder, p.genericKlineSubs[exs.ID], p.genericPageRows, p.seriesPageBytes)
				feeder.SubTfs(tfs, false)
				return feeder, nil
			},
			DirtyVers: make(chan int, 5),
			ShowLog:   showLog,
			Deps:      deps,
			WsSubs:    wsSubs,
		},
		Deps:          deps,
		catalog:       catalog,
		getEnd:        getEnd,
		Symbols:       symbols,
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
					if info := source.SourceFieldsInfo(src, cp.TimeFrame); info != nil {
						for _, field := range info.Binding.Fields {
							cp.Fields = append(cp.Fields, field.Name)
						}
					}
				}
			}
			source.MergeDataSub(seen, &cp)
		}
	}
	subs = source.SortedDataSubs(seen)
	timeRange := p.Deps.TimeRange()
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
		info, tfErr := source.ResolveSourceSeriesInfo(src, sub.TimeFrame)
		if tfErr != nil {
			return tfErr
		}
		key := series.DataSubKey(info.Name, sub.Ins.ID, info.TimeFrame)
		var feeder *HistSeriesFeeder
		feeder, err = NewHistSeriesFeeder(p.Deps, p.seriesRepo, info, sub, p.seriesCB, timeRange.StartMS)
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
		ctx := p.Deps.Context()
		startMS, err_ := p.subscriptionWarmupStart(ctx, sub, timeRange.StartMS)
		if err_ != nil {
			return errs.New(core.ErrBadConfig, err_)
		}
		curMS := p.Deps.TimeMS()
		if curMS > timeRange.StartMS {
			startMS, err_ = p.subscriptionWarmupStart(ctx, sub, curMS)
			if err_ != nil {
				return errs.New(core.ErrBadConfig, err_)
			}
			feeder.warmEndMS = curMS
			feeder.SetEndMS(curMS)
			feeder.SetSeek(startMS)
			err := drainHistSeriesFeeder(feeder)
			p.Deps.SetTimeMS(curMS)
			if err != nil {
				return err
			}
			feeder.warmEndMS = timeRange.StartMS
			startMS = curMS
		}
		feeder.SetEndMS(timeRange.EndMS)
		feeder.SetSeek(startMS)
		if feeder.LoadErr != nil {
			return feeder.LoadErr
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
	venues, canDown, venueErr := data.FeederDownloadVenues(p.Deps, holders)
	if venueErr != nil {
		return venueErr
	}
	if !canDown {
		return nil
	}
	sess, conn, err := p.Deps.Conn()
	if err != nil {
		return err
	}
	defer conn.Release()
	var pBar *cliui.PrgBar
	if p.ShowLog {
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
			p.Deps.Logger().Error("download ohlcv fail", zap.String("pair", h.GetSymbol()), zap.Error(err))
			return err
		}
	}
	return nil
}

func (p *HistProvider) SubWarmPairs(items map[int32]map[string]int, delOther bool) *errs.Error {
	p.OpMu.Lock()
	defer p.OpMu.Unlock()
	newHolds, sinceMap, delPairs, err := p.SubWarmPairsLocked(items, delOther, p.pBar)
	if err != nil {
		return err
	}
	registry := p.WsRegistry()
	maxSince := int64(0)
	holders := make(map[int32]data.IDataFeeder)
	defSince := p.Deps.TimeMS()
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
		if hold.GetNextMS() == 0 || hold.GetStates()[0].SubNextMS != since {
			// Ignore here the targets that still exist after refreshing the trading pairs.
			// 这里忽略刷新交易对后，仍然存在的标的
			needSeek[pair] = since
		}
		maxSince = max(maxSince, since)
	}
	// handle symbols whose minimal timeframe changed but do not require warming up
	// 处理最小周期变化，但无需预热的品种
	for _, hold := range newHolds {
		staArr := hold.GetStates()
		last := staArr[len(staArr)-1]
		if last.TFSecs > p.maxTfSecs {
			p.maxTfSecs = last.TFSecs
		}
		pair := hold.GetSid()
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
			p.wsLoader, err = NewWsDataLoader(p.Deps)
			if err != nil {
				return err
			}
		}
		curMS := p.Deps.TimeMS()
		tradeMap := maps.Clone(p.trades)
		for _, pair := range pairJobs {
			delete(tradeMap, pair)
			if _, ok := p.trades[pair]; ok {
				continue
			}
			exs := p.Symbols.BySID(pair)
			if exs == nil {
				return errs.NewMsg(core.ErrInvalidSymbol, "instrument %d not found in runtime symbol state", pair)
			}
			feed := newTradeFeeder(p.Deps, registry, exs, p.wsLoader)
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
	p.ReplaceHolders(holders)
	p.Deps.SetTimeMS(maxSince)
	if p.getEnd != nil {
		// 结束时间推迟3个bar，以便触发下次品种刷新
		endMs := p.getEnd() + int64(p.maxTfSecs*1000*3)
		timeRange := p.Deps.TimeRange()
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
	p.OpMu.Lock()
	defer p.OpMu.Unlock()
	_ = p.UnSubPairsLocked(pairs...)
	return nil
}

func (p *HistProvider) LoopMain() *errs.Error {
	if p.genericSubscriptionsSet && !p.genericSubscriptionsReady {
		return errs.NewMsg(core.ErrBadConfig, "generic subscription initialization failed; discard provider")
	}
	p.replayStarted = true
	if len(p.HolderSnapshot()) == 0 && len(p.series) == 0 && len(p.trades) == 0 {
		return errs.NewMsg(core.ErrBadConfig, "no pairs to run")
	}
	timeRange := p.Deps.TimeRange()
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
	if p.ShowLog {
		p.Deps.Logger().Info("run data loop for backtest..")
	}
	driver := &heapDriver{Deps: p.Deps, makeFeeders: p.makeFeeders, versions: p.DirtyVers, pBar: pBar, observer: p.onTimeDrained}
	err := driver.Drive()
	if p.pBar != nil {
		p.pBar.SetProgress("runBT", 1)
	}
	return err
}

func (p *HistProvider) makeFeeders() []data.IHistFeeder {
	holders := p.histHolders()
	feeders := make([]data.IHistFeeder, 0, len(holders)+len(p.trades)+len(p.series))
	for _, key := range data.SortedSids(p.Symbols, holders) {
		feeders = append(feeders, holders[key])
	}
	for _, key := range data.SortedSids(p.Symbols, p.trades) {
		feeders = append(feeders, p.trades[key])
	}
	for _, key := range slices.Sorted(maps.Keys(p.series)) {
		feeders = append(feeders, p.series[key])
	}
	return feeders
}

func (p *HistProvider) Terminate() {
	p.DirtyVers <- -1
}
