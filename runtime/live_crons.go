package runtime

import (
	"fmt"

	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/banbox/banbot/strat/engine"

	trd "github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/pkg/sched"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datalive "github.com/banbox/banbot/data/live"
	datasource "github.com/banbox/banbot/data/source"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/notify"
	rpc "github.com/banbox/banbot/notify/channel"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// runtimeRunGate skips a scheduled invocation while the previous one is still
// running. Cron jobs must never queue work that mutates the same runtime.
type runtimeRunGate struct{ sync.Mutex }

func (g *runtimeRunGate) run(fn func()) bool {
	if !g.TryLock() {
		return false
	}
	defer g.Unlock()
	fn()
	return true
}

func runtimeConfig(deps *biz.RuntimeDeps) *config.Config {
	if deps == nil || deps.Config == nil {
		return nil
	}
	return deps.Config.View()
}

func runtimeDataDeps(deps *biz.RuntimeDeps, catalog *datasource.DataSourceCatalog) *data.RuntimeDeps {
	if deps == nil {
		return nil
	}
	return &data.RuntimeDeps{
		Env: &rtenv.Env{Core: deps.Core, Clock: deps.Clock, Config: deps.Config, Symbols: deps.Symbols, Storage: deps.Storage, Markets: deps.Markets, Kill: deps.Kill},

		Market: deps.Market, Strategies: deps.Strategies,
		Catalog: catalog, Callbacks: nil,
	}
}

// fetchHourKlinesFromWithRuntime is fetchHourKlinesWithRuntime with an explicit
// source of the hour-only symbol set. The in-process path reads the runtime symbol
// state; the execution-backed path isolates the provider's symbol state, so its
// entries pass the set derived from their own subscriptions.
func fetchHourKlinesFromWithRuntime(scheduler sched.Scheduler, dp *datalive.LiveProvider, deps *biz.RuntimeDeps,
	catalog *datasource.DataSourceCatalog, hourOnly func() map[int32]*orm.Instrument) {
	if scheduler == nil || dp == nil || deps == nil || deps.Symbols == nil || hourOnly == nil {
		return
	}
	endMap := make(map[int32]int64)
	var gate runtimeRunGate
	_, err := scheduler.AddFunc("0 0 * * * *", func() {
		gate.run(func() {
			exsList := hourOnly()
			if len(exsList) == 0 {
				return
			}
			for sid := range exsList {
				if _, ok := endMap[sid]; !ok {
					endMap[sid] = 0
				}
			}
			for sid := range endMap {
				if _, ok := exsList[sid]; !ok {
					delete(endMap, sid)
				}
			}
			datalive.DownEmitHourKlines(runtimeDataDeps(deps, catalog), dp, endMap)
		})
	})
	if err != nil {
		deps.Logger().Error("add runtime FetchHourKlines fail", zap.Error(err))
	}
}

// cronLoadMarketsWithRuntime reloads the market table of every venue session of the runtime's markets. A venue
// that fails is logged and does not stop the others.
func cronLoadMarketsWithRuntime(scheduler sched.Scheduler, markets *exgmarket.Markets, symbols *ormCatalog.Catalog,
	snapshot *config.Spec, runtimeCore *core.State,
) {
	if scheduler == nil || markets.Len() == 0 {
		return
	}
	var gate runtimeRunGate
	_, err := scheduler.AddFunc("30 3 */2 * * *", func() {
		gate.run(func() {
			for _, venue := range markets.Venues() {
				if _, loadErr := ormCatalog.LoadMarkets(symbols, venue.Exchange(), true, ormCatalog.MarketLoadOf(snapshot, runtimeCore)); loadErr != nil {
					runtimeCore.Log().Error("runtime LoadMarkets fail", zap.String("venue", venue.ID), zap.Error(loadErr))
				}
			}
		})
	})
	if err != nil {
		runtimeCore.Log().Error("add runtime CronLoadMarkets fail", zap.Error(err))
	}
}

func cronKlineDelaysWithRuntime(scheduler sched.Scheduler, dp *datalive.LiveProvider, copied *marketstate.PairCopiedState,
	clock func() int64, deps *biz.RuntimeDeps) {
	if scheduler == nil || dp == nil || copied == nil {
		return
	}
	if clock == nil {
		if deps.Clock == nil {
			return
		}
		clock = deps.Clock.TimeMS
	}
	cfg := runtimeConfig(deps)
	closeOnStuck := 20
	if cfg != nil && cfg.CloseOnStuck > 0 {
		closeOnStuck = cfg.CloseOnStuck
	}
	lastNotifyDelay := int64(0)
	stuckCount := 0
	var gate runtimeRunGate
	logDelay := func(message string) {
		now := clock()
		deps.Logger().Warn(message)
		if now-lastNotifyDelay > 600000 {
			lastNotifyDelay = now
			sendRuntimeMessage(deps, map[string]interface{}{"type": rpc.MsgTypeException, "status": message})
		}
	}
	_, err := scheduler.AddFunc("30 * * * * *", func() {
		gate.run(func() {
			if deps.Core != nil {
				select {
				case <-deps.Core.Done():
					return
				default:
				}
			}
			if len(dp.GetJobs("ohlcv")) == 0 {
				return
			}
			now := clock()
			// Progress is tracked as the label of the next bar each instrument's calendar expects. While the
			// most advanced one lies in the future (a break, a night, a weekend, a holiday) nothing is late, and
			// after a reopening the delay counts from that open, not from the last bar before the close.
			nextBarMS := copied.LastBarMs()
			if nextBarMS > now {
				stuckCount = 0
				return
			}
			if delaySecs := int((now - max(copied.LastCopiedMs(), nextBarMS)) / 1000); delaySecs > 120 {
				logDelay("Listen to the spider kline timeout!")
				stuckCount++
				if stuckCount > closeOnStuck {
					for account, accountCfg := range deps.AccountConfigs() {
						if accountCfg == nil || accountCfg.NoTrade || deps.Orders == nil || deps.Trading == nil {
							continue
						}
						orders, lock := deps.Orders.GetOpenODs(account)
						lock.Lock()
						list := colls.ValsOfMap(orders)
						lock.Unlock()
						if len(list) == 0 {
							continue
						}
						closed, failed, closeErr := biz.CloseAccOrders(deps.Trading, account, list, &strat.ExitReq{Tag: core.ExitTagDataStuck, Force: true})
						if closeErr != nil {
							deps.Logger().Error("close runtime orders on stuck fail", zap.String("account", account), zap.Int("success", closed), zap.Int("fail", failed), zap.Error(closeErr))
						}
					}
					stuckCount = 0
				}
				return
			}
			stuckCount = 0
			fails := make(map[string][]string)
			for pair, wait := range copied.GetPairCopieds() {
				if wait[0]+wait[1]*2 > now {
					continue
				}
				timeoutMin := strconv.Itoa(int((now-wait[0])/60000)) + "mins"
				fails[timeoutMin] = append(fails[timeoutMin], pairLabel(deps.Symbols, pair))
			}
			if len(fails) > 0 {
				logDelay("Listen to the spider kline timeout:" + core.FormatPairGroups(fails, false))
			}
		})
	})
	if err != nil {
		deps.Logger().Error("add runtime Monitor Klines fail", zap.Error(err))
	}
}

func cronKlineSummaryWithRuntime(scheduler sched.Scheduler, state *core.State, symbols *ormCatalog.Catalog) {
	if scheduler == nil || state == nil {
		return
	}
	var gate runtimeRunGate
	_, err := scheduler.AddFunc("30 1-59/10 * * * *", func() {
		gate.run(func() {
			groups := make(map[string][]string)
			for tf, pairs := range state.DrainTfPairHits() {
				byHits := make(map[int][]string)
				for pair, hits := range pairs {
					byHits[hits] = append(byHits[hits], pairLabel(symbols, pair))
				}
				for hits, items := range byHits {
					groups[fmt.Sprintf("%s_%d: %d", tf, hits, len(items))] = items
				}
			}
			if len(groups) > 0 {
				state.Log().Info(fmt.Sprintf("receive bars in 10 mins:\n%s", core.FormatPairGroups(groups, true)))
			}
		})
	})
	if err != nil {
		state.Log().Error("add runtime Receive Klines Summary fail", zap.Error(err))
	}
}

func cronDumpStratOutputsWithRuntime(scheduler sched.Scheduler, state *engine.State, cfg *config.Config, dataDir string) {
	if scheduler == nil || state == nil || cfg == nil || dataDir == "" {
		return
	}
	logDir := filepath.Join(dataDir, "logs")
	var gate runtimeRunGate
	_, err := scheduler.AddFunc("31 * * * * *", func() {
		gate.run(func() {
			groups := make(map[string][]string)
			for _, items := range state.PairStrategiesView() {
				for _, strategy := range items {
					if strategy == nil {
						continue
					}
					if rows := strategy.DrainOutputs(); len(rows) > 0 {
						groups[strategy.Name] = append(groups[strategy.Name], rows...)
					}
				}
			}
			for name, lines := range groups {
				name = strings.ReplaceAll(name, ":", "_")
				if err := fsx.EnsureDir(logDir, 0755); err != nil {
					log.Error("create runtime strategy output directory fail", zap.Error(err))
					continue
				}
				path := filepath.Join(logDir, fmt.Sprintf("%s_%s.log", cfg.Name, name))
				file, openErr := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
				if openErr != nil {
					log.Error("create runtime strategy output file fail", zap.String("name", name), zap.Error(openErr))
					continue
				}
				_, writeErr := file.WriteString(strings.Join(lines, "\n") + "\n")
				if writeErr != nil {
					log.Error("write runtime strategy output fail", zap.Error(writeErr))
				}
				if closeErr := file.Close(); closeErr != nil {
					log.Error("close runtime strategy output file fail", zap.Error(closeErr))
				}
			}
		})
	})
	if err != nil {
		log.Error("add runtime CronDumpStratOutputs fail", zap.Error(err))
	}
}

// sendRuntimeMessage delivers a notification through the runtime-owned notifier;
// without bound dependencies or a notifier it does nothing.
func sendRuntimeMessage(deps *biz.RuntimeDeps, message map[string]interface{}) {
	if deps == nil || deps.Notifications == nil {
		return
	}
	notify.SendMap(deps.Context(), deps.Notifications, message)
}

// cronEquityCurve records the live equity curve every trd.EquityIntervalMS
// (5 minutes, at second 20 to stay clear of the minute-edge jobs). The recorder
// serializes its own runs, and a failure only logs.
func cronEquityCurve(scheduler sched.Scheduler, rec *trd.EquityRecorder, deps *biz.RuntimeDeps) {
	if scheduler == nil || rec == nil {
		return
	}
	var gate runtimeRunGate
	_, err := scheduler.AddFunc("20 */5 * * * *", func() {
		gate.run(func() { rec.RecordAll(true) })
	})
	if err != nil {
		deps.Logger().Error("add runtime equity curve cron fail", zap.Error(err))
	}
}

// pairLabel names an instrument id for the log: its configured pair name (`label@symbol` when several markets list
// the symbol), "sid N" for one the catalog does not know.
func pairLabel(symbols *ormCatalog.Catalog, sid int32) string {
	if symbols != nil {
		if ins := symbols.BySID(sid); ins != nil {
			return symbols.PairName(ins)
		}
	}
	return fmt.Sprintf("sid %d", sid)
}

// ---- execution robot task registry ----

// ExecutionRobotCronOptions tunes StartExecutionRobotCrons.
type ExecutionRobotCronOptions struct {
	// HourOnlySymbols returns the symbols whose finest kline subscription is
	// 1h or coarser. Their bars are only delivered by the hourly repair job.
	// The execution-backed provider isolates its own symbol state, so the
	// runtime symbol state never lists them; entries derive the set from their
	// subscriptions. Nil falls back to the runtime symbol state.
	HourOnlySymbols func() map[int32]*orm.Instrument
	// Received is the feed progress the delay monitor reads: when the last row
	// arrived and, per pair, its bar end and timeframe. The caller must update
	// it from the rows this runtime actually feeds to strategies. The
	// execution-backed provider keeps its own isolated market state, so the
	// trader's state is never written on this path; reading it would report a
	// permanent timeout and, through close_on_stuck, close every open order.
	// Nil disables the delay monitor.
	Received *marketstate.PairCopiedState
	// equity is the live equity-curve recorder; set by StartExecutionRobotCrons.
	equity *trd.EquityRecorder
}

// StartExecutionRobotCrons registers the maintenance jobs that are meaningful
// for a runtime on the execution-backed path and starts its scheduler. The
// scheduler belongs to the Runtime and is stopped by Runtime.Close.
//
// Only jobs that need nothing beyond public market data and the runtime's own
// strategy state are registered: hourly kline repair, market reload, kline
// delay monitor, receive summary, strategy output dump and the live equity
// curve recorder (when the runtime has an order state). Pair rotation,
// fatal-loss check, trigger-order verification, balance/position polling,
// wallet snapshots and the live-vs-backtest comparison depend on the in-process
// wallet/order manager or on private exchange endpoints and are never
// registered here.
//
// Call it once per runtime after the provider is installed. A failure here is
// auxiliary: callers log it and keep trading.
func StartExecutionRobotCrons(trader *LiveShell, dp *datalive.LiveProvider, opts ExecutionRobotCronOptions) *errs.Error {
	if trader == nil || dp == nil {
		return errs.NewMsg(core.ErrBadConfig, "execution robot crons require a trader and a live provider")
	}
	deps := trader.RuntimeDependencies()
	if deps == nil {
		return errs.NewMsg(core.ErrBadConfig, "execution robot crons require a runtime-bound trader")
	}
	scheduler := trader.schedulerForRun()
	if scheduler == nil {
		return errs.NewMsg(core.ErrBadConfig, "execution robot crons require the runtime scheduler")
	}
	var catalog *datasource.DataSourceCatalog
	if trader.dataDeps != nil {
		catalog = trader.dataDeps.Catalog
	}
	if deps.Orders != nil {
		opts.equity = trd.NewEquityRecorder(deps, trader.currentTimeMS)
	}
	runExecutionRobotCrons(scheduler, deps, dp, catalog, opts.Received, trader.currentTimeMS, opts)
	if rec := opts.equity; rec != nil {
		// Record once right away, and once more while shutting down. The final
		// record skips wallet sync so it cannot delay the stop.
		goroutine.Go(deps.Context(), "runtime.StartExecutionRobotCrons", func() { rec.RecordAll(true) })
		trader.registerShutdownStop(func() { rec.RecordAll(false) })
	}
	return nil
}

func runExecutionRobotCrons(scheduler sched.Scheduler, deps *biz.RuntimeDeps, dp *datalive.LiveProvider,
	catalog *datasource.DataSourceCatalog, copied *marketstate.PairCopiedState, clock func() int64, opts ExecutionRobotCronOptions) {
	registerExecutionRobotCrons(scheduler, deps, dp, catalog, copied, clock, opts)
	scheduler.Start()
}

func registerExecutionRobotCrons(scheduler sched.Scheduler, deps *biz.RuntimeDeps, dp *datalive.LiveProvider,
	catalog *datasource.DataSourceCatalog, copied *marketstate.PairCopiedState, clock func() int64, opts ExecutionRobotCronOptions) {
	hourOnly := opts.HourOnlySymbols
	if hourOnly == nil && deps.Symbols != nil {
		hourOnly = deps.Symbols.GetHourOnlySymbols
	}
	fetchHourKlinesFromWithRuntime(scheduler, dp, deps, catalog, hourOnly)
	cronLoadMarketsWithRuntime(scheduler, deps.Markets, deps.Symbols, deps.Config, deps.Core)
	cronKlineDelaysWithRuntime(scheduler, dp, copied, clock, deps)
	cronKlineSummaryWithRuntime(scheduler, deps.Core, deps.Symbols)
	cronEquityCurve(scheduler, opts.equity, deps)
	startAdvice(scheduler, deps)
	if cfg := runtimeConfig(deps); cfg != nil {
		dataDir := ""
		if deps.Config != nil {
			dataDir = deps.Config.DataDir()
		}
		cronDumpStratOutputsWithRuntime(scheduler, deps.Strategies, cfg, dataDir)
	}
}
