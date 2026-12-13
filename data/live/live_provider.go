package live

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/fundamentals"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// msgInstrument is the instrument a spider message is for (nil when the runtime has none for it).
func (p *LiveProvider) msgInstrument(msg *spider.SeriesMsg) *orm.Instrument {
	if msg == nil || p.Symbols == nil {
		return nil
	}
	return p.Symbols.BySID(msg.Sid)
}

// marketLabel is marketLabelOf on the symbols of the provider.
func (p *LiveProvider) marketLabel(ins *orm.Instrument) string {
	return data.MarketLabelOf(p.Symbols, ins)
}

type LiveProvider struct {
	data.FeederSet
	Deps    *data.RuntimeDeps
	catalog *source.DataSourceCatalog
	Symbols *ormCatalog.Catalog
	*SeriesWatcher
	OnDataSeries          func(msg *spider.SeriesMsg, rows []*orm.DataSeries) *errs.Error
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

func (p *LiveProvider) DataSourceCatalog() *source.DataSourceCatalog {
	if p == nil {
		return nil
	}
	return p.catalog
}

// NewLiveProvider binds the provider, watcher, and all live
// feeders to one runtime.
func NewLiveProvider(deps *data.RuntimeDeps, callBack data.FnDataSeries, envEnd data.FuncEnvEnd) (*LiveProvider, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "live provider requires explicit runtime dependencies")
	}
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "live provider requires explicit strategy state")
	}
	symbols, catalog := deps.Symbols, deps.Catalog
	fundamentals.InstallFundamentals(deps)
	wsSubs := deps.WsJobs(symbols)
	watcher, err := NewSeriesWatcher(deps, deps.SpiderAddr())
	if err != nil {
		return nil, err
	}
	provider := &LiveProvider{
		FeederSet: data.FeederSet{
			Holders: make(map[int32]data.IDataFeeder),
			NewFeeder: func(exs *orm.Instrument, tfs []string) (data.IDataFeeder, *errs.Error) {
				// the instrument belongs to one of the runtime's markets: its feeder reads that market's venue
				if err := checkLiveInstrument(deps, exs); err != nil {
					return nil, err
				}
				if exs.Combined {
					// a continuous instrument starts from a roll table that is current for the closed days
					catchUpRollTable(deps, exs)
				}
				feeder, err := data.NewSeriesFeeder(deps, exs, callBack, true)
				if err != nil {
					return nil, err
				}
				feeder.SubTfs(tfs, false)
				feeder.OnEnvEnd = envEnd
				return feeder, nil
			},
			DirtyVers: make(chan int, 5),
			Deps:      deps,
			WsSubs:    wsSubs,
		},
		Deps:          deps,
		catalog:       catalog,
		Symbols:       symbols,
		SeriesWatcher: watcher,
	}
	watcher.OnDataMsg = MakeOnSeriesMsg(provider)
	watcher.OnTrades = makeOnTrade(provider)
	watcher.OnDepth = makeOnDepth(provider)
	provider.generationFactory = func(ctx context.Context, plan *source.SubscriptionPlan) (*LiveProvider, error) {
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
	if p == nil || p.Deps == nil || p.Deps.Callbacks == nil || p.Deps.IsolatedSubscriptions {
		return
	}
	lifecycle, ok := p.Deps.Callbacks.(data.LifecycleRegistrar)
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
	p.OpMu.Lock()
	defer p.OpMu.Unlock()
	newHolds, sinceMap, delPairs, err := p.SubWarmPairsLocked(items, delOther, nil)
	if err != nil {
		return err
	}
	if len(newHolds) > 0 {
		var jobs []WatchJob
		minSince := p.Deps.TimeMS()
		for _, h := range newHolds {
			sta := h.GetStates()[0]
			sid := h.GetSid()
			symbol := h.GetSymbol()
			since, ok := sinceMap[sid]
			if ok {
				minSince = min(minSince, since)
			}
			if p.Symbols == nil {
				return errs.NewMsg(core.ErrInvalidSymbol, "%s not found in runtime symbol state", symbol)
			}
			exs := p.Symbols.BySID(sid)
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
				p.Symbols.AddHourSymbol(exs)
			} else {
				if ok {
					jobs = append(jobs, WatchJob{
						Ins:       exs,
						Symbol:    symbol,
						TimeFrame: sta.TimeFrame,
						Since:     since,
					})
				}
				p.Symbols.Sub1mSymbol(exs)
			}
		}
		if len(jobs) > 0 && p.SeriesWatcher != nil {
			// each job is watched with the identity of its instrument's market
			err = p.WatchJobs("", "", "ohlcv", jobs...)
			if err != nil {
				return err
			}
		}
		registry := p.WsRegistry()
		for _, msgType := range data.WsTypes(registry) {
			pairs := data.WsPairs(registry, msgType)
			jobs = make([]WatchJob, 0, len(pairs))
			for _, pair := range pairs {
				ins := p.Symbols.BySID(pair)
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
	p.OpMu.Lock()
	defer p.OpMu.Unlock()
	removed := p.UnSubPairsLocked(pairs...)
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
	if p.Deps != nil && p.Deps.Callbacks != nil && !p.Deps.Callbacks.EnterCallback() {
		return false
	}
	p.handlerWait.Add(1)
	return true
}

func (p *LiveProvider) leaveHandler() {
	p.handlerWait.Done()
	if p.Deps != nil && p.Deps.Callbacks != nil {
		p.Deps.Callbacks.LeaveCallback()
	}
}

func (p *LiveProvider) joinHandlers() {
	p.handlerWait.Wait()
}

func (p *LiveProvider) runHandler(hold data.IDataFeeder, tfMSecs int64, msg *spider.SeriesMsg, rows []*orm.DataSeries) {
	if p.subscriptionSink != nil {
		if projector, ok := hold.(interface {
			EnrichSubscriptionInput(string, []*orm.DataSeries) ([]*orm.DataSeries, *errs.Error)
		}); ok {
			projected, err := projector.EnrichSubscriptionInput(utils2.SecsToTF(msg.TFSecs), rows)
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
		p.AdoptLine(hold, exs)
	}
	_, err := hold.OnNewData(tfMSecs, rows)
	if err != nil {
		p.Deps.Logger().Error("onNewData fail", zap.Int32("sid", msg.Sid), zap.Error(err))
		if p.subscriptionSink != nil {
			p.subscriptionSink.report(err)
		}
		return
	}
	if p.OnDataSeries != nil {
		err = p.OnDataSeries(msg, rows)
		if err != nil {
			p.Deps.Logger().Error("OnDataSeries fail", zap.Int32("sid", msg.Sid), zap.Error(err))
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

func MakeOnSeriesMsg(p *LiveProvider) func(msg *spider.SeriesMsg) {
	return func(msg *spider.SeriesMsg) {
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
	exs, msg, hold := target.ins, target.msg, target.Hold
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
	states := hold.GetStates()
	finestSecs := 0
	if msg.Interval <= 5 {
		finestSecs = states[0].TFSecs
	}
	done := slot.gate.Admit(pipeline.GateInput{
		Rows:         msg.Rows,
		IntervalSecs: msg.Interval,
		TFSecs:       msg.TFSecs,
		FinestSecs:   finestSecs,
		NowMS:        p.Deps.TimeMS(),
		BarEnd:       func(timeMS int64) int64 { return exs.Calendar().BarEnd(tfMSecs, timeMS) },
		Ins:          exs,
	})
	if len(done) > 0 {
		handleNewRows(done)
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
		data.ForEachWsJob(p.WsRegistry(), core.WsSubTrade, ins.ID, func(job series.WsJob) {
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
		data.ForEachWsJob(p.WsRegistry(), core.WsSubDepth, ins.ID, func(job series.WsJob) {
			job.OnWsDepth(dep)
		})
	}
}

func fireWsSeries(p *LiveProvider, msg *spider.SeriesMsg) {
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
	if p.Deps != nil {
		hasBook := false
		if p.Deps.Core != nil {
			_, hasBook = p.Deps.Core.GetOdBook(exs.ID)
		}
		if !hasBook {
			if prices := p.Deps.PriceState(); prices != nil {
				prices.SetPriceAt(p.Deps.TimeMS(), exs, view.Close, view.Close)
			}
		}
	}
	data.ForEachWsJob(p.WsRegistry(), core.WsSubKLine, exs.ID, func(job series.WsJob) {
		job.OnWsSeries(exs, last, view)
	})
}
