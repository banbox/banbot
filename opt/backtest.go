package opt

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	acct "github.com/banbox/banbot/biz/account"
	ords "github.com/banbox/banbot/biz/orders"
	trd "github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datareplay "github.com/banbox/banbot/data/replay"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/ormo"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/sched"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	banutils "github.com/banbox/banexg/utils"
	"github.com/banbox/cron/v3"
	"go.uber.org/zap"
)

const (
	ShowNum                       = 600
	runtimeMinPairCronGapMS int64 = 30 * 60 * 1000
)

type liquidationInfo struct {
	atMS   int64
	symbol string
	reason string
	cause  string // core.LiquidationMargin / core.LiquidationEquityDepleted
}

type BackTestLite struct {
	trd.Trader
	*BTResult
	dp           *datareplay.HistProvider
	symbols      *ormCatalog.Catalog
	mode         BacktestMode // Full (reported run) or Trial (hyper optimization evaluation)
	runErr       *errs.Error
	stoppedEarly bool
	liquidation  *liquidationInfo // the account blew up (charge_on_bomb off): the run ends normally, see BTResult.applyLiquidation
	eqDirty      bool             // the wallet or an open order changed since the last equity check, see checkEquityDepleted
	// investPending: TotalInvest still has to be valued, see priceInvest
	investPending bool
	advice        *adviceReplay // the replayed recording of ai_advice, nil when none is
}

type BackTest struct {
	*BackTestLite
	lastDumpMs    int64 // The last time the backtest status was saved 上一次保存回测状态的时间
	PBar          *cliui.StagedPrg
	afterBacktest func(*BackTest)
	// OrderLifecycle writes order-lifecycle.jsonl next to the report of a full (non-optimization) run.
	OrderLifecycle       bool
	nextRefresh          int64 // The time of the next refresh of the trading pair 下一次刷新交易对的时间
	schedule             cron.Schedule
	seriesRuntime        *datasource.SeriesRuntime
	loopMainFn           func() *errs.Error
	historicalCloseMS    []int64
	historicalCloseIndex int
	hasMarketReferences  bool
	// slot is the equity sample of the bar time being processed: logState runs once all bars of the bar time have
	// been fed (the first bar of the next bar time, or the end of the run, flushes it); bt_legacy_equity_sampling
	// logs right after the first bar instead.
	slot              slotSampler
	outputOwned       bool
	schedulerMu       sync.Mutex
	runScheduler      sched.Scheduler
	runSchedulerOwned bool
}

func (b *BackTest) SetAfterBacktest(callback func(*BackTest)) {
	if b != nil {
		b.afterBacktest = callback
	}
}

func (b *BackTest) runAfterBacktestCallback() {
	if b == nil {
		return
	}
	if b.afterBacktest != nil {
		b.afterBacktest(b)
	}
}

func (b *BackTestLite) runConfig() *config.Config {
	if b != nil && b.RuntimeDependencies() != nil {
		return b.RuntimeDependencies().ConfigView()
	}
	return nil
}

func (b *BackTestLite) runSnapshot() *config.Spec {
	if b != nil && b.RuntimeDependencies() != nil {
		return b.RuntimeDependencies().Config
	}
	return nil
}

func (b *BackTestLite) runTimeRange() *config.TimeTuple {
	if cfg := b.runConfig(); cfg != nil {
		return cfg.TimeRange
	}
	return nil
}

func (b *BackTestLite) strictBacktest() bool {
	if b != nil && b.RuntimeDependencies() != nil {
		return b.RuntimeDependencies().StrictBacktest()
	}
	return false
}

func (b *BackTestLite) defaultAccount() string {
	if b != nil {
		if deps := b.RuntimeDependencies(); deps != nil {
			if deps.DefaultAccount != "" {
				return deps.DefaultAccount
			}
			if deps.Config != nil {
				return deps.Config.DefaultAccount()
			}
			if accounts := deps.AccountConfigs(); len(accounts) == 1 {
				for account := range accounts {
					return account
				}
			}
			return "default"
		}
	}
	return ""
}

func (b *BackTestLite) accountConfigs() map[string]*config.AccountConfig {
	if b != nil {
		if deps := b.RuntimeDependencies(); deps != nil {
			return deps.AccountConfigs()
		}
	}
	return nil
}

func runtimeConfigForDeps(deps *biz.RuntimeDeps) *config.Config {
	if deps == nil {
		return nil
	}
	return deps.ConfigView()
}

func runtimeTimeRangeForDeps(deps *biz.RuntimeDeps) *config.TimeTuple {
	if deps != nil {
		if cfg := deps.ConfigView(); cfg != nil {
			return cfg.TimeRange
		}
		return nil
	}
	return nil
}

func runtimeCronSchedule(exp string) (cron.Schedule, error) {
	parser := cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	return parser.Parse(exp, time.UTC)
}

/*
NewBackTestLite 创建一个临时内部回测，仅用于寻找回测未平仓订单来接力
Create a temporary internal backtest, solely for the purpose of finding backtest open orders to relay.
*/

// NewBackTestLite constructs an isolated backtest runner. All
// runtime-owned state, including the symbol catalog and data-provider
// projection, comes from deps.
func NewBackTestLite(deps *biz.RuntimeDeps, mode BacktestMode, onBar data.FnDataSeries, getEnd data.FnGetInt64, pBar *cliui.StagedPrg) (*BackTestLite, *errs.Error) {
	if err := trd.BindRuntimeDeps(deps); err != nil {
		return nil, err
	}
	trader, err := trd.NewTrader(deps)
	if err != nil {
		return nil, err
	}
	bound := trader.RuntimeDependencies()
	dataDeps := bound.DataDeps()
	if identityErr := venueIdentityErr(dataDeps); identityErr != nil {
		return nil, errs.New(core.ErrRunTime, identityErr)
	}
	lite := newBackTestLite(trader, bound.Symbols, mode, onBar, getEnd, pBar, dataDeps)
	if lite.runErr != nil {
		return nil, lite.runErr
	}
	return lite, nil
}

func newBackTestLite(trader trd.Trader, symbols *ormCatalog.Catalog, mode BacktestMode, onBar data.FnDataSeries, getEnd data.FnGetInt64, pBar *cliui.StagedPrg, dataDeps *data.RuntimeDeps) *BackTestLite {
	b := &BackTestLite{
		Trader:   trader,
		BTResult: NewBTResult(),
		symbols:  symbols,
		mode:     mode,
	}
	deps := b.RuntimeDependencies()
	if deps == nil {
		b.runErr = errs.NewMsg(core.ErrRunTime, "explicit runtime dependencies are required for backtest")
		return b
	}
	symbols = deps.Symbols
	dataDeps = deps.DataDeps()
	b.symbols = symbols
	b.BTResult.runtimeDeps = deps
	b.BTResult.reportDeps = reportDepsFromRuntime(deps)
	if runtimeDepsErr := validateBacktestRuntimeDeps(deps, symbols); runtimeDepsErr != nil {
		b.runErr = runtimeDepsErr
		return b
	}
	if identityErr := venueIdentityErr(dataDeps); identityErr != nil {
		b.runErr = errs.New(core.ErrRunTime, identityErr)
		return b
	}
	wallets := biz.InitFakeWallets(deps)
	b.TotalInvest = wallets.TotalLegal(nil, false)
	// funds held in another currency than the base one have no rate before the first prices
	b.investPending = len(wallets.Unpriced()) > 0
	if onBar == nil {
		onBar = func(evt *orm.DataSeries) {
			b.FeedDataSeries(evt)
		}
	}
	provider, providerErr := datareplay.NewHistProvider(dataDeps, onBar, b.OnEnvEnd, getEnd, mode == ModeFull, pBar)
	if providerErr != nil {
		b.runErr = providerErr
		return b
	}
	b.dp = provider
	b.dp.SetDrainObserver(func(visibleMS int64) *errs.Error {
		if deps.Strategies.DerivedSubscriptions() == nil {
			return nil
		}
		current := b.TimeMS()
		b.SetTimeMS(visibleMS)
		defer b.SetTimeMS(current)
		return b.Trader.FlushDerived(visibleMS, false)
	})
	b.dp.SetAllowDownload(backtestKlineDownloadAllowed(mode, deps))
	deps.Core.OnExit(b.dp.Terminate)
	pairHooks := engine.PairUpdateHooks{
		SubWarmPairs:  b.dp.SubWarmPairs,
		SymbolState:   symbols,
		Core:          deps.Core,
		StrategyState: deps.Strategies,
		ExitOrders: func(acc string, orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error {
			return biz.GetOdMgr(deps.Trading, acc).ExitAndFill(orders, req)
		},
	}
	deps.Strategies.SetPairUpdateHooks(pairHooks)
	stopBacktest := deps.Core.Stop
	if mode == ModeTrial {
		stopBacktest = b.dp.Terminate
	}
	ords.InitSimOrderMgr(deps, b.orderCB, mode == ModeFull, stopBacktest)
	b.setRunError(b.bindAdvice(deps))
	return b
}

// priceInvest values the initial funds in the base currency at the first prices the run has, for funds whose rate
// was unknown when the wallets were built. It does nothing once priced.
func (b *BackTestLite) priceInvest() {
	if !b.investPending {
		return
	}
	deps := b.RuntimeDependencies()
	if deps == nil || deps.Trading == nil {
		return
	}
	wallets := b.reportWallet()
	if wallets == nil || len(wallets.Unpriced()) > 0 {
		return
	}
	b.TotalInvest = wallets.TotalLegal(nil, false)
	b.investPending, b.investFXPriced = false, true
}

func backtestKlineDownloadAllowed(mode BacktestMode, deps *biz.RuntimeDeps) bool {
	if mode == ModeTrial || deps == nil {
		return false
	}
	cfg := deps.ConfigView()
	return cfg == nil || !cfg.BTNoKlineDownload
}

func (b *BackTestLite) FeedDataSeries(evt *orm.DataSeries) bool {
	if b == nil || evt == nil {
		return false
	}
	if deps := b.RuntimeDependencies(); deps != nil && deps.Core != nil {
		select {
		case <-deps.Core.Done():
			return false
		default:
		}
	}
	if b.liquidation != nil {
		// a bankrupt account opens nothing any more
		return false
	}
	auxiliary := b.Trader.IsAuxiliaryMarketSeries(evt)
	if auxiliary {
		defer b.SetTimeMS(b.TimeMS())
	}
	b.SetTimeMS(seriesEndMS(evt))
	isKline := orm.NormalizeSeriesSource(evt.Source) == orm.SeriesSourceKline && evt.HasOHLCV()
	curTime := b.TimeMS()
	if isKline {
		b.dispatchEarlierBatches(curTime, evt.IsWarmUp)
	}
	if auxiliary || !isKline {
		if err := b.Trader.FeedDataSeries(evt); err != nil {
			b.Logger().Error("FeedDataSeries fail", zap.Int32("sid", evt.Sid), zap.Error(err))
			b.setRunError(err)
			return false
		}
		return true
	}
	if !evt.IsWarmUp {
		b.priceInvest() // at the last warm-up price, before this bar trades
	}
	b.BarNum += 1
	if curTime > b.lastTime {
		b.lastTime = curTime
		b.TimeNum += 1
		if !evt.IsWarmUp {
			b.setCheckWallets(true)
			b.eqDirty = true
		}
	}
	if errRun := b.Trader.FeedDataSeries(evt); errRun != nil {
		if errRun.Code == core.ErrLiquidation {
			b.onLiquidation(evt.Symbol())
		} else {
			b.Logger().Error("FeedDataSeries fail", zap.String("p", evt.Symbol()), zap.Error(errRun))
			b.setRunError(errRun)
		}
		return false
	}
	if !evt.IsWarmUp {
		b.priceInvest() // a run without warm-up has its first price only now
	}
	if !evt.IsWarmUp && b.eqDirty && b.checkEquityDepleted(evt.Symbol()) {
		return false
	}
	if !b.botRunning() {
		b.stoppedEarly = true
		b.dp.Terminate()
		return false
	}
	return true
}

func (b *BackTestLite) dispatchEarlierBatches(curTime int64, warmup bool) {
	batchState := b.batchStateForRun()
	lastBatchMS := batchState.LastBatchMS()
	if curTime > lastBatchMS {
		// Dispatch the previous close before delivering any later reference or trading prices.
		b.fireReadyBatchesAt(curTime, lastBatchMS, warmup)
		batchState.SetLastBatchMS(curTime)
		b.SetTimeMS(curTime)
	}
}

func (b *BackTestLite) fireReadyBatchesAt(readyMS, decisionMS int64, warmup bool) {
	current := b.TimeMS()
	b.SetTimeMS(decisionMS)
	defer b.SetTimeMS(current)
	waitNum := trd.TryFireBatches(b.RuntimeDependencies(), b.batchStateForRun(), readyMS, warmup)
	if waitNum > 0 {
		b.Logger().Warn(fmt.Sprintf("batch job exec fail, wait: %v", waitNum))
	}
}

// SetTimeMS keeps the legacy feeder facade aligned with the explicit clock
// without changing the process clock.
func (b *BackTestLite) SetTimeMS(timeMS int64) {
	b.Trader.SetTimeMS(timeMS)
}

func seriesEndMS(evt *orm.DataSeries) int64 {
	if evt == nil {
		return 0
	}
	if evt.EndMS > evt.TimeMS {
		return evt.EndMS
	}
	if evt.TimeFrame != "" {
		return evt.TimeMS + int64(banutils.TFToSecs(evt.TimeFrame))*1000
	}
	return evt.TimeMS
}

func (b *BackTestLite) runtimeCore() *core.State {
	if b == nil {
		return nil
	}
	if deps := b.RuntimeDependencies(); deps != nil {
		return deps.Core
	}
	return nil
}

func (b *BackTestLite) setCheckWallets(check bool) {
	if state := b.runtimeCore(); state != nil {
		state.SetCheckWallets(check)
	}
}

func (b *BackTestLite) checkWallets() bool {
	if state := b.runtimeCore(); state != nil {
		return state.ShouldCheckWallets()
	}
	return false
}

func (b *BackTestLite) botRunning() bool {
	if state := b.runtimeCore(); state != nil {
		return state.IsBotRunning()
	}
	return false
}

func (b *BackTestLite) batchStateForRun() *engine.BatchState {
	return b.Trader.BatchState()
}

func (b *BackTestLite) setRunError(err *errs.Error) {
	if err == nil || b.runErr != nil {
		return
	}
	b.runErr = err
	if b.dp != nil {
		b.dp.Terminate()
	}
}

func (b *BackTestLite) resolveLoopError(err *errs.Error) *errs.Error {
	if err != nil {
		return err
	}
	return b.runErr
}

func (b *BackTestLite) onLiquidation(symbol string) {
	date := b.dateStr(b.TimeMS(), "")
	chargeOnBomb := false
	if cfg := b.runConfig(); cfg != nil {
		chargeOnBomb = cfg.ChargeOnBomb
	}
	if chargeOnBomb {
		deps := b.RuntimeDependencies()
		if deps == nil {
			b.setRunError(errs.NewMsg(core.ErrRunTime, "explicit runtime dependencies are required for liquidation"))
			return
		}
		wallets := biz.InitFakeWallets(deps, symbol)
		oldVal := wallets.TotalLegal(nil, false)
		newVal := wallets.TotalLegal(nil, false)
		b.TotalInvest += newVal - oldVal
		b.Logger().Warn(fmt.Sprintf("wallet %s BOMB at %s, reset wallet and continue..", symbol, date))
	} else {
		reason := fmt.Sprintf("wallet %s BOMB at %s, exit", symbol, date)
		b.Logger().Warn(reason)
		// Every backtest mode (plain, optimisation trial, holdout) ends the same way: stop feeding, close the
		// positions and report equity 0 from here to the end of the window. The runtime context is NOT cancelled
		// (that used to turn a bankrupt strategy into an engine failure, "context canceled").
		if b.liquidation == nil {
			b.liquidation = &liquidationInfo{atMS: b.TimeMS(), symbol: symbol, reason: reason, cause: core.LiquidationMargin}
			b.dp.Terminate()
		}
	}
}

// checkEquityDepleted ends the run as a bankruptcy (liquidation cause equity_depleted) when the account value is <= 0:
// the wallet balance plus the unrealized profit of the open orders, both read now (not the wallet's cached
// UnrealizedPOL, which can still hold orders closed after its last refresh). The ledger's liquidation check
// (maintenance margin) covers margined positions; this one also ends an account whose realized losses (stops, fees,
// funding) ate the balance while nothing margined is open. It runs only
// when an order changed or a new bar time started (eqDirty). charge_on_bomb keeps its own "reset wallet" behaviour.
func (b *BackTestLite) checkEquityDepleted(symbol string) bool {
	b.eqDirty = false
	if b.liquidation != nil {
		return true
	}
	if cfg := b.runConfig(); cfg != nil && cfg.ChargeOnBomb {
		return false
	}
	deps := b.RuntimeDependencies()
	if deps == nil || deps.Orders == nil || deps.Trading == nil {
		return false
	}
	account := b.defaultAccount()
	if deps.DefaultAccount != "" {
		account = deps.DefaultAccount
	}
	wallets := deps.Trading.Wallet(account)
	if wallets == nil {
		return false
	}
	openOds, lock := deps.Orders.GetOpenODs(account)
	lock.Lock()
	open := make([]*ormo.InOutOrder, 0, len(openOds))
	for _, od := range openOds {
		open = append(open, od)
	}
	lock.Unlock()
	equity := wallets.EquityWithOrders(open)
	if equity > 0 {
		return false
	}
	date := b.dateStr(b.TimeMS(), "")
	reason := fmt.Sprintf("wallet equity %.4f <= 0 at %s (%s), exit", equity, date, symbol)
	b.Logger().Warn(reason)
	b.liquidation = &liquidationInfo{atMS: b.TimeMS(), symbol: symbol, reason: reason, cause: core.LiquidationEquityDepleted}
	b.dp.Terminate()
	return true
}

// checkFinalBalance: the positions are closed now (end of the run window or early stop). A balance <= 0 left after that
// closing (the last marks were still positive: exit slippage, fees, funding, the delist penalty ate the rest) is a
// bankruptcy at the end of the run, same as equity_depleted during it.
func (b *BackTestLite) checkFinalBalance(wallets *acct.VenueBalances) {
	if b.liquidation != nil || wallets == nil {
		return
	}
	if cfg := b.runConfig(); cfg != nil && cfg.ChargeOnBomb {
		return
	}
	if equity := wallets.EquityWithOrders(nil); equity <= 0 {
		reason := fmt.Sprintf("wallet equity %.4f <= 0 at %s (final balance after closing the positions), exit", equity, b.dateStr(b.TimeMS(), ""))
		b.Logger().Warn(reason)
		b.liquidation = &liquidationInfo{atMS: b.TimeMS(), reason: reason, cause: core.LiquidationEquityDepleted}
	}
}

func (b *BackTestLite) orderCB(order *ormo.InOutOrder, isEnter bool) {
	b.eqDirty = true
	account := b.defaultAccount()
	var deps *biz.RuntimeDeps
	if b != nil {
		deps = b.RuntimeDependencies()
	}
	if deps == nil {
		b.setRunError(errs.NewMsg(core.ErrRunTime, "explicit runtime dependencies are required for order callback"))
		return
	}
	if deps.DefaultAccount != "" {
		account = deps.DefaultAccount
	}
	wallets := deps.Trading.Wallet(account)
	if isEnter {
		openNum := deps.Orders.OpenNum(account, ormo.InOutStatusPartEnter)
		if openNum > b.MaxOpenOrders {
			b.MaxOpenOrders = openNum
		}
	} else {
		if wallets == nil {
			b.setRunError(errs.NewMsg(core.ErrRunTime, "runtime wallet is required for order callback"))
			return
		}
		// 更新单笔开单金额
		wallets.TryUpdateStakePctAmt()
		cfg := b.runConfig()
		if cfg != nil && cfg.DrawBalanceOver > 0 {
			quotes := cfg.QuoteCurrencies()
			quoteLegal := wallets.AvaLegal(quotes)
			if quoteLegal > cfg.DrawBalanceOver {
				wallets.WithdrawLegal(quoteLegal-cfg.DrawBalanceOver, quotes)
			}
		}
	}
}

// The pipeline stages of a backtest and their weights in its reported progress; replay ("runBT") is last and
// advances with simulated time.
var (
	backtestStages       = []string{"init", "listMs", "loadPairs", "tfScores", "loadJobs", "warmJobs", "downKline", "runBT"}
	backtestStageWeights = []float64{1, 1, 2, 2, 1, 2, 10, 10}
)

// BacktestReplayFraction turns the reported progress of a time-series backtest into the share of its simulated
// period already replayed. ok is false while preparation stages run and once progress reaches 1.
func BacktestReplayFraction(progress float64) (fraction float64, ok bool) {
	total, prep := 0.0, 0.0
	for i, weight := range backtestStageWeights {
		total += weight
		if i < len(backtestStageWeights)-1 {
			prep += weight
		}
	}
	replay := total - prep
	fraction = (progress*total - prep) / replay
	if fraction <= 1e-9 || progress >= 1 {
		return 0, false
	}
	return fraction, true
}

// NewBackTest constructs a backtest over one explicit runtime.
// Its symbol state and data-provider dependencies are projected from deps.
func NewBackTest(deps *biz.RuntimeDeps, opts BacktestOptions) (*BackTest, *errs.Error) {
	if err := trd.BindRuntimeDeps(deps); err != nil {
		return nil, err
	}
	trader, err := trd.NewTrader(deps)
	if err != nil {
		return nil, err
	}
	bound := trader.RuntimeDependencies()
	dataDeps := bound.DataDeps()
	if identityErr := venueIdentityErr(dataDeps); identityErr != nil {
		return nil, errs.New(core.ErrRunTime, identityErr)
	}
	return newBackTest(trader, bound.Symbols, opts.Mode, opts.OutDir, dataDeps)
}

func newBackTest(trader trd.Trader, symbols *ormCatalog.Catalog, mode BacktestMode, outDir string, dataDeps *data.RuntimeDeps) (*BackTest, *errs.Error) {
	deps := trader.RuntimeDependencies()
	if deps == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "explicit runtime dependencies are required for backtest")
	}
	if err := validateBacktestRuntimeDeps(deps, deps.Symbols); err != nil {
		return nil, err
	}
	b := &BackTest{
		PBar: cliui.NewStagedPrg(backtestStages, backtestStageWeights),
	}
	getEnd := func() int64 {
		if b.nextRefresh > 0 {
			return b.nextRefresh
		}
		runRange := b.runTimeRange()
		if runRange == nil {
			return 0
		}
		return runRange.EndMS
	}
	b.BackTestLite = newBackTestLite(trader, symbols, mode, b.FeedDataSeries, getEnd, b.PBar, dataDeps)
	if b.BackTestLite.runErr != nil {
		return nil, b.BackTestLite.runErr
	}
	if outDir == "" && mode == ModeFull {
		cfg := b.runConfig()
		if cfg == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "backtest runtime config is required")
		}
		hash, err := cfg.HashCode()
		if err != nil {
			return nil, err
		}
		snapshot := b.runSnapshot()
		if snapshot == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "backtest runtime configuration is required")
		}
		baseDir := filepath.Join(snapshot.DataDir(), "backtest", hash)
		allocatedDir, outputErr := config.AllocateOutputDir(baseDir)
		if outputErr != nil {
			return nil, errs.New(core.ErrIOWriteFail, outputErr)
		}
		outDir = allocatedDir
		b.outputOwned = true
	}
	snapshot := b.runSnapshot()
	if snapshot == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "backtest runtime configuration is required")
	}
	b.OutDir = snapshot.ParsePath(outDir)
	if cfg := b.runConfig(); cfg != nil {
		config.LoadPerfsWithCoreState(snapshot.DataDir(), b.runtimeCore(), cfg.StratPerf)
	}
	return b, nil
}

func (b *BackTest) Init() *errs.Error {
	if b != nil && b.BackTestLite != nil && b.BackTestLite.runErr != nil {
		// Runtime dependency binding errors are recorded by the lite runner so
		// its constructor remains source-compatible. Surface them before any
		// listing, provider, or adapter operation can run.
		return b.BackTestLite.runErr
	}
	cfg := b.runConfig()
	runRange := b.runTimeRange()
	if cfg == nil || runRange == nil {
		return errs.NewMsg(core.ErrBadConfig, "backtest runtime config and time range are required")
	}
	if err := validateBacktestRuntimeDeps(b.RuntimeDependencies(), b.symbols); err != nil {
		return err
	}
	b.SetTimeMS(runRange.StartMS)
	b.historicalCloseMS = historicalCloseBoundaries(cfg.HistoricalCoverage, runRange)
	b.historicalCloseIndex = 0
	b.hasMarketReferences = false
	b.MinReal = math.MaxFloat64
	snapshot := b.runSnapshot()
	if snapshot == nil {
		return errs.NewMsg(core.ErrBadConfig, "backtest runtime configuration is required")
	}
	dataDir := snapshot.DataDir()
	b.Logger().Info("backtest config summary",
		zap.Bool("questdb", b.runtimeQuestDB()),
		zap.String("data_dir", dataDir),
		zap.String("timerange", cfg.TimeRangeRaw),
		zap.String("time_start", cfg.TimeStart),
		zap.String("time_end", cfg.TimeEnd),
		zap.Int("pair_count", len(cfg.Pairs)),
		zap.Int("run_policy_count", len(cfg.TimeSeriesPolicies())),
		zap.Int("pair_filter_count", len(cfg.PairFilters)),
		zap.Int("run_tf_count", len(cfg.RunTimeframes)),
		zap.Float64("stake_amount", cfg.StakeAmount),
		zap.Float64("bt_net_cost", cfg.BTNetCost),
		zap.Int("order_bar_max", cfg.OrderBarMax),
		zap.String("out_dir", b.OutDir))
	if b.OutDir != "" {
		err_ := os.MkdirAll(b.OutDir, 0755)
		if err_ != nil {
			return errs.New(core.ErrIOWriteFail, err_)
		}
	}
	deps := b.RuntimeDependencies()
	if deps == nil || deps.Core == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime core is required for backtest initialization")
	}
	startAt, endAt := int64(0), int64(0)
	if deps.Config != nil {
		if cfg := deps.Config.View(); cfg != nil && cfg.TimeRange != nil {
			startAt, endAt = cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
		}
	}
	if startAt == 0 {
		startAt = deps.Core.StartAt()
	}
	err := ormo.InitTaskWithState(deps.Orders, deps.DefaultAccount, deps.Core.Mode().String(), startAt, endAt, b.mode == ModeFull)
	if err != nil {
		return err
	}
	err = b.initTaskOut()
	if err != nil {
		return err
	}
	b.PBar.SetProgress("init", 1)
	if b.symbols == nil || deps.Markets.Len() == 0 {
		return errs.NewMsg(core.ErrRunTime, "runtime symbols and markets are required for listing dates")
	}
	// listing dates come from the data venue of every market
	for _, venue := range deps.Markets.DataVenues() {
		if err = download.InitListDatesWithExchange(b.backtestSeriesContext(), b.symbols, venue.Exchange()); err != nil {
			return err
		}
	}
	b.PBar.SetProgress("listMs", 1)
	// 交易对初始化
	err = refreshPairJobs(b.dp, b.symbols, b.RuntimeDependencies(), b.mode == ModeFull, true, b.PBar)
	if err != nil {
		return err
	}
	_, err = b.syncThirdPartySeriesRange()
	if err != nil {
		return err
	}
	return nil
}

func (b *BackTest) syncThirdPartySeriesRange() (*datasource.SeriesPlan, *errs.Error) {
	jobs, collectErr := collectBacktestJobsForBacktest(b)
	if collectErr != nil {
		return nil, collectErr
	}
	seriesRuntime := b.thirdPartyRuntime()
	var plan *datasource.SeriesPlan
	var err error
	plan, err = backtestBootstrapPlanWithCatalog(b.backtestSeriesContext(), seriesRuntime.Catalog, jobs, b.runTimeRange())
	if err != nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "%v", err)
	}
	if err := seriesRuntime.Ensure(b.backtestSeriesContext(), plan); err != nil {
		return plan, errs.New(core.ErrRunTime, err)
	}
	if b.BackTestLite != nil && b.dp != nil {
		if err := b.dp.SetSeriesSubs(plan.Subs); err != nil {
			return plan, err
		}
	}
	return plan, nil
}

func (b *BackTest) ensureThirdPartySeriesRange() (*datasource.SeriesPlan, *errs.Error) {
	return b.syncThirdPartySeriesRange()
}

func (b *BackTest) thirdPartyRuntime() *datasource.SeriesRuntime {
	if b.seriesRuntime == nil {
		var catalog *datasource.DataSourceCatalog
		if b.dp != nil {
			catalog = b.dp.DataSourceCatalog()
		}
		b.seriesRuntime = datasource.NewSeriesRuntimeWithCatalog(catalog)
		if deps := b.RuntimeDependencies(); deps != nil {
			b.seriesRuntime.Repo = ormSeries.NewSeriesRepo(deps.Storage)
		}
	}
	return b.seriesRuntime
}

func (b *BackTest) runtimeQuestDB() bool {
	if b != nil && b.RuntimeDependencies() != nil {
		deps := b.RuntimeDependencies()
		return deps.Storage != nil && deps.Storage.IsQuestDB()
	}
	return false
}

func (b *BackTest) backtestSeriesContext() context.Context {
	if b != nil && b.BackTestLite != nil && b.RuntimeDependencies() != nil {
		if deps := b.RuntimeDependencies(); deps.Core != nil && deps.Core.Context() != nil {
			return deps.Core.Context()
		}
	}
	return context.Background()
}

func collectBacktestJobsForBacktest(b *BackTest) ([]*strat.StratJob, *errs.Error) {
	if b == nil || b.BackTestLite == nil || b.RuntimeDependencies() == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "explicit runtime dependencies are required for backtest series")
	}
	deps := b.RuntimeDependencies()
	if deps.Strategies == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime strategy state is required for backtest series")
	}
	return collectBacktestJobsFromMap(deps.Strategies, deps.Strategies.JobMapsView(deps.DefaultAccount)), nil
}

func collectBacktestJobsFromMap(state *engine.State, jobsByEnv map[strat.EnvKey]map[string]*strat.StratJob) []*strat.StratJob {
	seen := make(map[*strat.StratJob]bool)
	var jobs []*strat.StratJob
	// the legacy order: the "symbol_timeframe" label, then the instrument id
	label := func(key strat.EnvKey) string {
		if ins := state.Symbols.BySID(key.Sid); ins != nil {
			return ins.Symbol + "_" + key.TF
		}
		return "_" + key.TF
	}
	envKeys := colls.KeysOfMap(jobsByEnv)
	slices.SortFunc(envKeys, func(a, b strat.EnvKey) int {
		if c := cmp.Compare(label(a), label(b)); c != 0 {
			return c
		}
		return cmp.Compare(a.Sid, b.Sid)
	})
	for _, envKey := range envKeys {
		stgMap := jobsByEnv[envKey]
		stgNames := make([]string, 0, len(stgMap))
		for stgName := range stgMap {
			stgNames = append(stgNames, stgName)
		}
		sort.Strings(stgNames)
		for _, stgName := range stgNames {
			job := stgMap[stgName]
			if job == nil || seen[job] {
				continue
			}
			seen[job] = true
			jobs = append(jobs, job)
		}
	}
	return jobs
}

func backtestBootstrapPlanWithCatalog(ctx context.Context, catalog *datasource.DataSourceCatalog, jobs []*strat.StratJob, tr *config.TimeTuple) (*datasource.SeriesPlan, error) {
	if tr == nil {
		return nil, fmt.Errorf("bootstrap collect phase=collect: time range is required")
	}
	if tr.StartMS >= tr.EndMS {
		return nil, fmt.Errorf("bootstrap collect phase=collect: invalid time range")
	}
	if catalog == nil {
		return nil, fmt.Errorf("bootstrap collect phase=collect: explicit data source catalog is required")
	}
	return datasource.NewSeriesPlanWithCatalog(ctx, catalog, engine.DataJobs(jobs), tr.StartMS, tr.EndMS)
}

func (b *BackTest) FeedDataSeries(evt *orm.DataSeries) {
	if orm.NormalizeSeriesSource(evt.Source) != orm.SeriesSourceKline || !evt.HasOHLCV() {
		_ = b.BackTestLite.FeedDataSeries(evt)
		return
	}
	auxiliary := b.Trader.IsAuxiliaryMarketSeries(evt)
	b.hasMarketReferences = b.hasMarketReferences || auxiliary
	boundaryTime := evt.TimeMS
	if b.hasMarketReferences {
		// Feeds arrive in close order. A candle that ends at the boundary
		// belongs to the preceding segment, even if its market differs.
		boundaryTime = seriesEndMS(evt) - 1
	}
	if (!b.hasMarketReferences || !evt.IsWarmUp) && b.shouldCloseHistoricalBoundary(boundaryTime) {
		b.flushSlotSample() // the equity of the finished bar time, before the boundary closes positions
		if err := b.closeHistoricalBoundaries(boundaryTime); err != nil {
			b.setRunError(err)
			return
		}
	}
	if !evt.IsWarmUp {
		b.priceInvest()
		b.observeIntrabar(evt, seriesEndMS(evt))
	}
	if auxiliary {
		_ = b.BackTestLite.FeedDataSeries(evt)
		return
	}
	curTime := b.TimeMS()
	legacySampling := b.legacyEquitySampling()
	if !legacySampling && !evt.IsWarmUp && b.slot.due(seriesEndMS(evt)) {
		// every bar of the previous bar time has been fed: its equity is complete
		b.flushSlotSample()
	}
	ok := b.BackTestLite.FeedDataSeries(evt)
	if !evt.IsWarmUp && b.checkWallets() {
		b.setCheckWallets(false)
		if legacySampling {
			b.logState(evt.TimeMS, curTime, b.openOrderNum())
		} else {
			b.slot.arm(evt.TimeMS, seriesEndMS(evt))
		}
	}
	if ok && b.nextRefresh > 0 && evt.TimeMS >= b.nextRefresh {
		// 刷新交易对
		refreshMs := evt.TimeMS // 这里bar.Time 可能远大于b.nextRefresh，所以应当用bar.Time
		b.nextRefresh = b.schedule.Next(time.UnixMilli(evt.TimeMS)).UnixMilli()
		b.SetTimeMS(refreshMs)
		err := refreshPairJobs(b.dp, b.symbols, b.RuntimeDependencies(), b.mode == ModeFull, false, nil)
		b.SetTimeMS(curTime)
		dateStr := b.dateStr(refreshMs, "")
		if err != nil {
			b.Logger().Error("RefreshPairJobs", zap.String("date", dateStr), zap.Error(err))
			b.setRunError(err)
			return
		} else {
			if _, err := b.syncThirdPartySeriesRange(); err != nil {
				b.Logger().Error("ensure third-party series after pair refresh", zap.String("date", dateStr), zap.Error(err))
				b.setRunError(err)
				return
			}
			b.Logger().Info("refreshed pairs at", zap.String("date", dateStr))
		}
		b.dp.SetDirty()
	}
}

func (b *BackTest) legacyEquitySampling() bool {
	deps := b.RuntimeDependencies()
	return deps != nil && deps.Config != nil && deps.Config.View().LegacyEquitySampling()
}

func (b *BackTest) openOrderNum() int {
	if deps := b.RuntimeDependencies(); deps != nil && deps.Orders != nil {
		return deps.Orders.OpenNum(b.defaultAccount(), ormo.InOutStatusPartEnter)
	}
	return 0
}

// flushSlotSample logs the equity of the finished bar time: every symbol marked at that bar time's close.
func (b *BackTest) flushSlotSample() {
	if startMS, stampMS, ok := b.slot.take(); ok {
		b.logState(startMS, stampMS, b.openOrderNum())
	}
}

func historicalCloseBoundaries(coverage *config.HistoricalCoverageConfig, runRange *config.TimeTuple) []int64 {
	if coverage == nil || runRange == nil {
		return nil
	}
	result := make([]int64, 0, 2)
	if endMS := coverage.BaselineEndMS; endMS > runRange.StartMS && runRange.EndMS > endMS &&
		(len(result) == 0 || result[len(result)-1] != endMS) {
		result = append(result, endMS)
	}
	if endMS := coverage.HistoricalResultEndMS; endMS > runRange.StartMS && runRange.EndMS > endMS &&
		(len(result) == 0 || result[len(result)-1] != endMS) {
		result = append(result, endMS)
	}
	return result
}

func (b *BackTest) shouldCloseHistoricalBoundary(eventMS int64) bool {
	return b.historicalCloseIndex < len(b.historicalCloseMS) &&
		eventMS >= b.historicalCloseMS[b.historicalCloseIndex]
}

func (b *BackTest) closeHistoricalBoundaries(eventMS int64) *errs.Error {
	for b.shouldCloseHistoricalBoundary(eventMS) {
		account := b.defaultAccount()
		deps := b.RuntimeDependencies()
		if deps == nil {
			return errs.NewMsg(core.ErrRunTime, "explicit runtime dependencies are required for historical cleanup")
		}
		cutoff := b.historicalCloseMS[b.historicalCloseIndex]
		if lastClose := b.batchStateForRun().LastBatchMS(); b.hasMarketReferences && lastClose <= cutoff {
			// Finish trading decisions whose input closes belonged to the
			// preceding segment before closing its orders.
			b.fireReadyBatchesAt(cutoff+core.DelayBatchMS, lastClose, false)
		}
		if err := ords.CloseBacktestOrdersAt(deps.Trading, account, cutoff); err != nil {
			return err
		}
		b.historicalCloseIndex++
	}
	return nil
}

// RunContext distinguishes caller cancellation from an intentional local
// early stop (for example liquidation). The Runtime owns input cancellation;
// this context also prevents a stopped provider from publishing a full report.
func (b *BackTest) RunContext(ctx context.Context) *errs.Error {
	completed := false
	defer func() {
		if !completed && b != nil && b.outputOwned && b.OutDir != "" {
			_ = os.RemoveAll(b.OutDir)
		}
	}()
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	err := b.initRefreshCron()
	if err != nil {
		b.Logger().Error("init pair cron fail", zap.Error(err))
		return err
	}
	lifecycle := b.startOrderLifecycle()
	if lifecycle != nil {
		defer lifecycle.finish(false)
	}
	err = b.Init()
	if err != nil {
		b.Logger().Error("backtest init fail", zap.Error(err))
		return err
	}
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	if closeSignals := b.startSignalLog(); closeSignals != nil {
		defer func() { closeSignals(completed) }()
	}
	if b.mode == ModeFull {
		b.cronDumpBtStatus()
		b.schedulerForRun().Start()
	}
	btStart := btime.UTCTime()
	loopMainFn := b.loopMainFn
	if loopMainFn == nil {
		loopMainFn = b.dp.LoopMain
	}
	err = b.resolveLoopErrorContext(ctx, loopMainFn())
	if b.mode == ModeFull {
		b.stopRunScheduler()
	}
	if err != nil {
		b.Logger().Error("backtest loop fail", zap.Error(err))
		return err
	}
	if b.liquidation == nil {
		// the last bar time's equity, before any position is closed
		b.flushSlotSample()
	}
	// Some feeders finish without emitting a bar at or after a historical
	// cutoff (for example when every series ends at the old baseline). Ensure
	// those positions are closed before the final cleanup uses the new end.
	if err := b.closeHistoricalBoundaries(math.MaxInt64); err != nil {
		b.Logger().Error("close historical boundaries fail", zap.Error(err))
		return err
	}
	btCost := btime.UTCTime() - btStart
	account := b.defaultAccount()
	deps := b.RuntimeDependencies()
	if deps == nil {
		return errs.NewMsg(core.ErrRunTime, "explicit runtime dependencies are required for backtest")
	}
	if deps.DefaultAccount != "" {
		account = deps.DefaultAccount
	}
	odMgr := biz.GetOdMgr(deps.Trading, account)
	wallets := deps.Trading.Wallet(account)
	if odMgr == nil {
		return errs.NewMsg(core.ErrRunTime, "backtest order manager is not initialized")
	}
	err = odMgr.CleanUp()
	if deps.Strategies != nil {
		deps.Strategies.ExitJobs()
	}
	if err != nil {
		b.Logger().Error("backtest clean orders fail", zap.Error(err))
		return err
	}
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	if wallets == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime wallet is required for backtest")
	}
	b.checkFinalBalance(wallets)
	if liq := b.liquidation; liq != nil {
		relabelLiquidationExits(b.historyOrders())
		b.normalizeBacktestResultRange()
		b.applyLiquidation(wallets, liq.atMS, liq.symbol, liq.reason, liq.cause)
	} else {
		b.stateMu.Lock()
		b.logPlot(wallets, b.TimeMS(), -1, -1)
		b.stateMu.Unlock()
		b.normalizeBacktestResultRange()
	}
	if err := b.Collect(); err != nil {
		b.Logger().Error("backtest report collect fail", zap.Error(err))
		return err
	}
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	b.finishAdvice()
	b.runAfterBacktestCallback()
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	if b.mode == ModeFull {
		b.Logger().Info(fmt.Sprintf("Complete! cost: %.1fs, avg: %.1f bar/s", btCost, float64(b.BarNum)/btCost))
		var failOpens string
		if deps.Strategies != nil {
			failOpens = deps.Strategies.DumpAccFailOpens()
		}
		if failOpens != "" {
			b.Logger().Info("fail open tag nums:\n" + failOpens)
		}
		if err := b.printBtResult(true); err != nil {
			return err
		}
		b.writeRunCard()
	}
	if lifecycle != nil {
		if err := lifecycle.finish(ctx.Err() == nil); err != nil {
			b.Logger().Warn("publish order lifecycle sidecar", zap.Error(err))
		}
	}
	if fault := b.goroutineFault(); fault != nil {
		return fault
	}
	completed = true
	return nil
}

// relabelLiquidationExits marks the forced closes made at the liquidation (the end-of-run clean up uses bot_stop).
func relabelLiquidationExits(orders []*ormo.InOutOrder) {
	for _, od := range orders {
		if od.ExitTag == core.ExitTagBotStop {
			od.ExitTag = core.ExitTagLiquidation
		}
	}
}

func (b *BackTest) normalizeBacktestResultRange() {
	if b == nil {
		return
	}
	normalizeBacktestResultRangeForTimeRange(b.BTResult, b.stoppedEarly, b.runTimeRange())
}

func normalizeBacktestResultRangeForTimeRange(result *BTResult, stoppedEarly bool, runRange *config.TimeTuple) {
	if stoppedEarly {
		return
	}
	if result == nil || runRange == nil || runRange.StartMS <= 0 ||
		runRange.EndMS <= runRange.StartMS {
		return
	}
	result.StartMS = runRange.StartMS
	result.EndMS = runRange.EndMS
}

func (b *BackTest) resolveLoopError(err *errs.Error) *errs.Error {
	if err != nil {
		return err
	}
	if b.BackTestLite != nil {
		return b.BackTestLite.resolveLoopError(nil)
	}
	return nil
}

// goroutineFault is the panic of a background goroutine of the run (lifecycle.Go reports it to the runtime's
// core state); the run returns it instead of a result computed after the worker died.
func (b *BackTest) goroutineFault() *errs.Error {
	if fault := b.BackTestLite.runtimeCore().Fault(); fault != nil {
		return errs.New(core.ErrRunTime, fault)
	}
	return nil
}

func (b *BackTest) resolveLoopErrorContext(ctx context.Context, err *errs.Error) *errs.Error {
	if fault := b.goroutineFault(); fault != nil {
		return fault
	}
	if err := b.resolveLoopError(err); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	return nil
}

func (b *BackTest) initTaskOut() *errs.Error {
	account := b.defaultAccount()
	_, ok := b.accountConfigs()[account]
	if !ok {
		return errs.NewMsg(core.ErrBadConfig, "default account %q is invalid", account)
	}
	cfg := b.runConfig()
	if cfg != nil && cfg.StakePct > 0 {
		b.Logger().Warn("stake_amt may result in inconsistent order amounts with each backtest!")
	}
	return nil
}

func (b *BackTest) cronDumpBtStatus() {
	if b.strictBacktest() {
		return
	}
	b.lastDumpMs = btime.UTCStamp()
	_, err_ := b.schedulerForRun().AddFunc("30 * * * * *", func() {
		curTime := btime.UTCStamp()
		if curTime-b.lastDumpMs < 300000 {
			// 5分钟保存一次回测状态
			return
		}
		b.lastDumpMs = curTime
		b.Logger().Info("dump backTest status to files...")
		b.stateMu.Lock()
		defer b.stateMu.Unlock()
		if err := b.collect(); err != nil {
			b.Logger().Error("dump backTest status collect fail", zap.Error(err))
			return
		}
		if err := b.printBtResult(false); err != nil {
			b.Logger().Error("dump backTest status fail", zap.Error(err))
		}
	})
	if err_ != nil {
		b.Logger().Error("add Dump BackTest Status fail", zap.Error(err_))
	}
}

func (b *BackTest) schedulerForRun() sched.Scheduler {
	if b == nil {
		return sched.NewScheduler()
	}
	b.schedulerMu.Lock()
	defer b.schedulerMu.Unlock()
	if b.runScheduler != nil {
		return b.runScheduler
	}
	if deps := b.RuntimeDependencies(); deps != nil {
		if deps.Scheduler != nil {
			b.runScheduler = deps.Scheduler
			// A scheduler supplied through RuntimeDeps belongs to its caller
			// (normally Runtime). BackTest may add jobs and start it, but must
			// leave shutdown to the scheduler owner so another runner sharing
			// the Runtime cannot be stopped early.
			b.runSchedulerOwned = false
			return b.runScheduler
		}
		lang := ""
		if deps.Config != nil {
			if cfg := deps.Config.View(); cfg != nil {
				lang = cfg.NTPLangCode
			}
		}
		// Keep the fallback private to this BackTest. Run, status-dump, and
		// cleanup must all address the same scheduler instance.
		b.runScheduler = sched.NewSchedulerWithConfig(time.UTC, lang)
		b.runSchedulerOwned = true
		return b.runScheduler
	}
	b.runScheduler = sched.NewSchedulerWithConfig(time.UTC, "")
	b.runSchedulerOwned = true
	return b.runScheduler
}

func (b *BackTest) ownsRunScheduler() bool {
	if b == nil {
		return false
	}
	b.schedulerMu.Lock()
	defer b.schedulerMu.Unlock()
	return b.runSchedulerOwned
}

func (b *BackTest) stopRunScheduler() {
	if b == nil || !b.ownsRunScheduler() {
		return
	}
	if scheduler := b.schedulerForRun(); scheduler != nil {
		stop := scheduler.Stop()
		if stop != nil && stop.Done() != nil {
			<-stop.Done()
		}
	}
}

func (b *BackTest) initRefreshCron() *errs.Error {
	cfg := b.runConfig()
	runRange := b.runTimeRange()
	if cfg == nil || cfg.PairMgr == nil || cfg.PairMgr.Cron == "" {
		return nil
	}
	if runRange == nil {
		return errs.NewMsg(core.ErrBadConfig, "backtest time range is required for pair refresh")
	}
	if cfg.PairMgr.Cron != "" {
		var err_ error
		b.schedule, err_ = runtimeCronSchedule(cfg.PairMgr.Cron)
		if err_ != nil {
			return errs.New(core.ErrBadConfig, err_)
		}
		baseMS := runRange.StartMS
		for {
			baseTime := time.UnixMilli(baseMS)
			b.nextRefresh = b.schedule.Next(baseTime).UnixMilli()
			if b.nextRefresh-baseMS > runtimeMinPairCronGapMS {
				break
			}
			baseMS = b.nextRefresh
		}
	}
	return nil
}

// refreshPairJobs refreshes jobs and relay state for one owner.
func refreshPairJobs(dp data.IProvider, symbols *ormCatalog.Catalog, deps *biz.RuntimeDeps, showLog, isFirst bool, pBar *cliui.StagedPrg) *errs.Error {
	if deps == nil {
		return errs.NewMsg(core.ErrRunTime, "explicit runtime dependencies are required for pair refresh")
	}
	if symbols == nil {
		symbols = deps.Symbols
	}
	if err := validateBacktestRuntimeDeps(deps, symbols); err != nil {
		return err
	}
	if dp == nil {
		return errs.NewMsg(core.ErrRunTime, "backtest data provider is required for pair refresh")
	}
	cfg := runtimeConfigForDeps(deps)
	runRange := runtimeTimeRangeForDeps(deps)
	curTime := deps.Clock.TimeMS()
	envReal := deps.Core.IsReal()
	if isFirst {
		if cfg != nil && cfg.PairMgr != nil && cfg.PairMgr.Cron != "" {
			schedule, err_ := runtimeCronSchedule(cfg.PairMgr.Cron)
			if err_ != nil {
				return errs.New(errs.CodeRunTime, err_)
			}
			curTime = sched.CronAlign(schedule, btime.ToTime(curTime)).UnixMilli()
		} else if !envReal && cfg != nil && cfg.PairMgr != nil && cfg.PairMgr.UseLatest && runRange != nil {
			// 回测时配置use_latest=true，且cron为空，则使用最新时间刷新交易品种
			curTime = min(curTime, runRange.EndMS)
		}
	}
	var pairs []*orm.Instrument
	var pairTfScores map[int32]map[string]float64
	var err *errs.Error
	pairs, pairTfScores, err = trd.RefreshPairs(deps, showLog, curTime, pBar)
	if err != nil {
		return err
	}
	if err = syncRuntimePairsWithConfig(deps.Core, symbols, pairs, cfg); err != nil {
		return err
	}
	// store the currently running jobs and mark them as prohibited from running
	// 获取旧的已运行一段时间的任务（在刷新任务前运行），标记为禁止运行
	forbidJobs := deps.Strategies.JobKeysAll()
	// 刷新交易任务
	warms, err := trd.RefreshJobs(deps, symbols, pairs, pairTfScores, showLog, pBar)
	if err != nil {
		return err
	}
	if isFirst {
		// 监听订单状态变化，触发策略的OnOrderChange
		trd.InitOdSubs(deps)
	}
	// relay the simulate open position orders for new symbols at this time
	// 接力入场新品种的截止此时模拟持仓订单
	err = relayUnFinishOrdersWithDeps(pairTfScores, forbidJobs, isFirst, symbols, deps)
	if err != nil {
		return err
	}
	symbols.ResetSubSymbol()
	// warm up for new symbols
	return dp.SubWarmPairs(warms, true)
}

// venueIdentityErr fails closed when the data venue of a market cannot prove its identity (its adapter panics
// or reports incomplete metadata): a back-test never runs on a venue it cannot name.
func venueIdentityErr(dataDeps *data.RuntimeDeps) error {
	if dataDeps == nil {
		return nil
	}
	if dataDeps.IdentityErr != nil {
		return dataDeps.IdentityErr
	}
	for _, market := range dataDeps.Markets.List() {
		if _, _, err := dataDeps.ForMarket(market).ResolveIdentity(); err != nil {
			return fmt.Errorf("market %s: %w", market.Label, err)
		}
	}
	return nil
}

func validateBacktestRuntimeDeps(deps *biz.RuntimeDeps, symbols *ormCatalog.Catalog) *errs.Error {
	if deps == nil {
		return errs.NewMsg(core.ErrRunTime, "explicit runtime dependencies are required for backtest")
	}
	if deps.Core == nil || deps.Clock == nil || deps.Market == nil || deps.Strategies == nil ||
		deps.Orders == nil || deps.Trading == nil || deps.Config == nil || deps.Accounts == nil ||
		deps.Symbols == nil || symbols == nil || deps.Markets.Len() == 0 {
		return errs.NewMsg(core.ErrRunTime, "backtest runtime dependencies are incomplete")
	}
	return nil
}

func syncRuntimePairsWithConfig(state *core.State, symbols *ormCatalog.Catalog, pairs []*orm.Instrument, cfg *config.Config) *errs.Error {
	if state == nil {
		return nil
	}
	sids := make([]int32, 0, len(pairs))
	for _, ins := range pairs {
		sids = append(sids, ins.ID)
	}
	additionalAllowed := make([]int32, 0)
	if cfg != nil {
		for _, policy := range cfg.TimeSeriesPolicies() {
			if policy == nil || len(policy.Pairs) == 0 {
				continue
			}
			// a policy names its pairs in each of its own markets
			items, err := symbols.ResolveNames(policy.Pairs, policy.Markets, cfg.QuoteCurrencies()...)
			if err != nil {
				return err
			}
			for _, ins := range items {
				additionalAllowed = append(additionalAllowed, ins.ID)
			}
		}
	}
	state.SetPairs(sids, additionalAllowed)
	return nil
}

/*
获取模拟回测的未完成订单，接力入场；
应在RefreshJobs之后再调用，否则入场订单可能被视为旧的平仓掉
*/

func relayUnFinishOrdersWithDeps(pairTfScores map[int32]map[string]float64, forbidJobs map[strat.EnvKey]map[string]bool,
	isFirst bool, symbols *ormCatalog.Catalog, deps *biz.RuntimeDeps) *errs.Error {
	if deps == nil {
		return errs.NewMsg(core.ErrRunTime, "relay requires explicit runtime dependencies")
	}
	cfg := deps.ConfigView()
	if cfg == nil || !cfg.RelaySimUnFinish {
		return nil
	}
	if deps.Core == nil || deps.Clock == nil || deps.Strategies == nil || deps.Orders == nil || deps.Trading == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime relay requires core, clock, strategy, order, and trading state")
	}
	simEndMS := deps.Clock.TimeMS()
	relayOpens := make(map[string]*ormo.InOutOrder)
	relayDones := make(map[string]*ormo.InOutOrder)
	for _, group := range deps.Strategies.RelayPolicyGroups() {
		if group == nil || len(group.Policies) == 0 || group.StartMS >= simEndMS {
			continue
		}
		tempDeps, lite, cleanup, err := newRelayRuntime(deps, symbols, group, simEndMS, forbidJobs, pairTfScores)
		if err != nil {
			return err
		}
		var admitted []*orm.Instrument
		for _, sid := range tempDeps.Core.AdmissionPairs() {
			if ins := symbols.BySID(sid); ins != nil {
				admitted = append(admitted, ins)
			}
		}
		warms, _, loadErr := tempDeps.Strategies.LoadJobs(admitted, pairTfScores, tempDeps.Orders)
		if loadErr != nil {
			cleanup()
			return loadErr
		}
		if len(warms) > 0 {
			if warmErr := lite.dp.SubWarmPairs(warms, true); warmErr != nil {
				cleanup()
				return warmErr
			}
			if runErr := lite.resolveLoopError(lite.dp.LoopMain()); runErr != nil {
				cleanup()
				return runErr
			}
		}
		collectRelayOrders(tempDeps.Orders, tempDeps.DefaultAccount, relayOpens, relayDones)
		cleanup()
	}
	return syncSimOrdersWithDeps(deps, isFirst, relayOpens, relayDones)
}

// newRelayRuntime forks the parent runtime for the replay of one policy group: the fork shares the parent's
// venues, catalog and storage and owns its core, clock, strategy, order and wallet state (biz.Forker).
func newRelayRuntime(parent *biz.RuntimeDeps, symbols *ormCatalog.Catalog, group *engine.PolicyGroup,
	simEndMS int64, forbidJobs map[strat.EnvKey]map[string]bool, pairTfScores map[int32]map[string]float64,
) (*biz.RuntimeDeps, *BackTestLite, func(), *errs.Error) {
	if parent.Forker == nil {
		return nil, nil, func() {}, errs.NewMsg(core.ErrRunTime, "relay requires a forkable runtime")
	}
	runConfig := parent.Config.View().Clone()
	runConfig.TimeRange = &config.TimeTuple{StartMS: group.StartMS, EndMS: simEndMS}
	runConfig.Policies = make([]*config.RunPolicyConfig, len(group.Policies))
	for i, policy := range group.Policies {
		if policy != nil {
			runConfig.Policies[i] = policy.Clone()
		}
	}
	forked, shutdown, err := parent.Forker.ForkDeps(biz.ForkSpec{Config: runConfig, StartAt: group.StartMS,
		AdmissionPairs: parent.Core.AdmissionPairs()})
	if err != nil {
		return nil, nil, func() {}, errs.New(core.ErrRunTime, err)
	}
	trader, traderErr := trd.NewTrader(forked)
	if traderErr != nil {
		shutdown()
		return nil, nil, func() {}, traderErr
	}
	tempDeps := trader.RuntimeDependencies()
	if err := ormo.InitTasksWithState(tempDeps.Orders, runtimeAccountNames(tempDeps.AccountConfigs()),
		core.RunModeBackTest, group.StartMS, simEndMS, false); err != nil {
		shutdown()
		return nil, nil, func() {}, err
	}
	tempDeps.Strategies.SetForbidJobs(forbidJobs)
	lite := newBackTestLite(trader, symbols, ModeTrial, nil, nil, nil, tempDeps.DataDeps())
	cleanup := func() {
		if lite != nil && lite.dp != nil {
			lite.dp.Terminate()
		}
		shutdown()
	}
	return tempDeps, lite, cleanup, nil
}

func runtimeAccountNames(accounts map[string]*config.AccountConfig) []string {
	result := make([]string, 0, len(accounts))
	for account := range accounts {
		result = append(result, account)
	}
	sort.Strings(result)
	return result
}

func collectRelayOrders(state *ormo.OrderState, account string, opens, dones map[string]*ormo.InOutOrder) {
	if state == nil {
		return
	}
	openOrders, lock := state.GetOpenODs(account)
	lock.Lock()
	for _, order := range openOrders {
		if order == nil {
			continue
		}
		if order.Status >= ormo.InOutStatusPartEnter && order.ExitTag == "" {
			opens[order.KeyAlign()] = order
		} else if order.Status >= ormo.InOutStatusFullExit {
			dones[order.KeyAlign()] = order
		}
	}
	lock.Unlock()
	for _, order := range state.HistoricalOrders() {
		if order != nil {
			dones[order.KeyAlign()] = order
		}
	}
}

func syncSimOrdersWithDeps(deps *biz.RuntimeDeps, isFirst bool, relayOpens, relayDones map[string]*ormo.InOutOrder) *errs.Error {
	if deps == nil || deps.Orders == nil || deps.Trading == nil || deps.Strategies == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime relay state is incomplete")
	}
	accounts := deps.AccountConfigs()
	strict := deps.OrderedBacktest()
	if isFirst {
		closeNums := make(map[string]int)
		for _, account := range runtimeAccountNames(accounts) {
			cfg := accounts[account]
			if cfg == nil || cfg.NoTrade {
				continue
			}
			manager := biz.GetOdMgr(deps.Trading, account)
			if manager == nil {
				continue
			}
			openOrders, lock := deps.Orders.GetOpenODs(account)
			var exits []*ormo.InOutOrder
			lock.Lock()
			for _, order := range openOrders {
				if _, ok := relayDones[order.KeyAlign()]; ok {
					exits = append(exits, order)
				}
			}
			lock.Unlock()
			if len(exits) == 0 {
				continue
			}
			if err := manager.ExitAndFill(exits, &strat.ExitReq{Tag: core.ExitTagExitDelay}); err != nil {
				return err
			}
			closeNums[account] = len(exits)
		}
		if len(closeNums) > 0 {
			deps.Logger().Info("closed delayed order", zap.Any("nums", closeNums))
		}
	}
	if len(relayOpens) == 0 {
		return nil
	}
	for _, account := range runtimeAccountNames(accounts) {
		cfg := accounts[account]
		if cfg == nil || cfg.NoTrade {
			continue
		}
		manager := biz.GetOdMgr(deps.Trading, account)
		if manager == nil {
			continue
		}
		jobs := deps.Strategies.JobMapsView(account)
		openOrders, lock := deps.Orders.GetOpenODs(account)
		current := make(map[string]*ormo.InOutOrder, len(openOrders))
		lock.Lock()
		for _, order := range openOrders {
			current[order.KeyAlign()] = order
		}
		lock.Unlock()
		allowed := make([]*ormo.InOutOrder, 0, len(relayOpens))
		for _, key := range sortedMapKeys(relayOpens, strict) {
			order := relayOpens[key]
			if _, exists := current[key]; exists {
				continue
			}
			if strategyJobs := jobs[strat.EnvKey{Sid: int32(order.Sid), TF: order.Timeframe}]; strategyJobs != nil {
				if job := strategyJobs[order.Strategy]; job != nil {
					engine.Of(job).AddOrderCount(1)
					allowed = append(allowed, order)
				}
			}
		}
		if len(allowed) > 0 {
			simMgr, ok := manager.(acct.SimOrderMgr)
			if !ok {
				return errs.NewMsg(core.ErrRunTime, "relaying orders requires the simulation order manager")
			}
			if err := simMgr.RelayOrders(allowed); err != nil {
				return err
			}
		}
	}
	return nil
}

func sortedMapKeys(items map[string]*ormo.InOutOrder, strict bool) []string {
	keys := make([]string, 0, len(items))
	for key := range items {
		keys = append(keys, key)
	}
	if strict {
		sort.Strings(keys)
	}
	return keys
}
