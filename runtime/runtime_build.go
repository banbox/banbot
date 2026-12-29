package runtime

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/marketstate"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/sched"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/script/stratjs"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/bntp"
)

// runtimeBuild is the state of one NewRuntime call. The first group is the resolved plan; the second group
// is what must be released when construction fails (see cleanup).
type runtimeBuild struct {
	p       *Process
	ordinal uint64
	opts    Options

	snapshot       *config.Spec
	snapshotConfig *config.Config
	hasMarkets     bool
	pairs          []string
	pairsFromCfg   bool

	sidRegistryURL         string
	sidRegistry            *ormCatalog.SymbolSIDRegistry
	allocator              *ormCatalog.SIDAllocator
	allocatorNamespace     string
	schedulerClaim         *schedulerClaim
	schedulerClaimReleased bool
	constructed            bool
}

// NewRuntime builds one runtime. Stages: options -> storage namespace -> pairs -> core/clock -> symbol
// catalog -> scheduler -> accounts -> assemble -> fenced venues -> execution composition -> register.
// A failed construction releases the shared dependencies it acquired (see cleanup).
func (p *Process) NewRuntime(opts Options) (*Runtime, error) {
	if p == nil {
		return nil, fmt.Errorf("runtime: nil Process")
	}
	if err := p.beginRuntimeConstruction(); err != nil {
		return nil, err
	}
	rb := &runtimeBuild{p: p}
	defer rb.cleanup()
	return rb.build(opts)
}

func (rb *runtimeBuild) cleanup() {
	p := rb.p
	p.finishRuntimeConstruction()
	if !rb.constructed {
		// Wait for sibling constructors before deciding whether shared state is
		// still referenced. This also lets the final failed constructor clean
		// up resources created by an earlier failed sibling.
		p.waitForRuntimeConstructions()
		p.releaseFailedRuntimeDependencies(rb.allocatorNamespace, rb.allocator, rb.sidRegistryURL, rb.sidRegistry)
		if rb.schedulerClaim != nil && !rb.schedulerClaimReleased {
			p.releaseSchedulerClaim(rb.schedulerClaim)
		}
	}
}

// abort closes a half-built runtime; its scheduler claim is released by the runtime's own close hooks.
func (rb *runtimeBuild) abort(runtime *Runtime, err error) (*Runtime, error) {
	runtime.Close()
	runtime.Join()
	rb.schedulerClaimReleased = true
	return nil, err
}

func (rb *runtimeBuild) build(opts Options) (*Runtime, error) {
	p := rb.p
	rb.ordinal = p.nextID.Add(1)
	if err := rb.resolveOptions(&opts); err != nil {
		return nil, err
	}
	storageNamespace, err := resolveStorageNamespace(opts, rb.snapshot, rb.ordinal)
	if err != nil {
		return nil, err
	}
	rb.allocatorNamespace = storageNamespace
	if err := rb.initSIDRegistry(); err != nil {
		return nil, err
	}
	if err := rb.resolvePairs(); err != nil {
		return nil, err
	}
	// core.NewState returns *errs.Error: keep its nil check on that concrete type
	coreState, coreErr := core.NewState(opts.Context, coreOptions(opts)...)
	if coreErr != nil {
		return nil, coreErr
	}
	clock := btime.NewClockState(coreState.IsBacktest(), rb.snapshot.Location())
	if opts.StartAt != 0 {
		clock.SetTimeMS(opts.StartAt)
	}
	symbols, err := rb.symbolCatalog(storageNamespace)
	if err != nil {
		coreState.Close()
		return nil, err
	}
	scheduler, err := rb.acquireScheduler()
	if err != nil {
		coreState.Close()
		return nil, err
	}
	defaultAccount, runtimeAccounts := resolveRuntimeAccounts(opts, rb.snapshotConfig)
	runtime := rb.assemble(coreState, clock, symbols, scheduler, defaultAccount, runtimeAccounts)
	if opts.FencedExecution != nil {
		finishBinding, err := rb.bindFenced(runtime, symbols)
		if err != nil {
			return rb.abort(runtime, err)
		}
		defer func() { finishBinding(rb.constructed) }()
	}
	runtime.exec, err = p.composeExec(runtime, &rb.opts)
	if err != nil {
		return rb.abort(runtime, err)
	}
	if bindErr := trader.BindRuntimeDeps(runtime.BizDeps()); bindErr != nil {
		return rb.abort(runtime, fmt.Errorf("runtime: bind dependencies: %w", bindErr))
	}
	if runtime.Catalog != nil {
		runtime.Catalog.BindEnv(runtime.DataDeps())
	}
	if err := bindAdviceService(runtime, adviceSetup{}); err != nil {
		return rb.abort(runtime, err)
	}
	var leaveDirectory func()
	runtime.Notifications, leaveDirectory = newNotificationSession(runtime.BizDeps(), p.notifyDir)
	runtime.OnClose(leaveDirectory)
	runtime.OnClose(runtime.Notifications.Stop)
	runtime.OnCloseWait(runtime.Notifications.Join)
	if err := rb.register(runtime); err != nil {
		return rb.abort(runtime, err)
	}
	rb.constructed = true
	return runtime, nil
}

// resolveOptions defaults the display location, env and concurrency from the config snapshot and
// validates the execution composition and venue identities.
func (rb *runtimeBuild) resolveOptions(opts *Options) error {
	if opts.DisplayLocation == nil {
		location, err := opts.Config.ResolveDisplayLocation("")
		if err != nil {
			return err
		}
		opts.DisplayLocation = location
	}
	rb.snapshot = config.NewSpecWithDirs(opts.Config, opts.DataDir, opts.StrategyDir, opts.DisplayLocation)
	rb.snapshotConfig = rb.snapshot.View()
	if rb.snapshotConfig != nil {
		if opts.Env == "" {
			opts.Env = rb.snapshotConfig.Env
		}
		if opts.ConcurNum <= 0 && rb.snapshotConfig.ConcurNum > 0 {
			opts.ConcurNum = rb.snapshotConfig.ConcurNum
		}
	}
	rb.hasMarkets = opts.Markets.Len() > 0
	if err := validateExecOptions(opts, rb.hasMarkets); err != nil {
		return err
	}
	if err := validateRuntimeMarkets(opts.Markets); err != nil {
		return err
	}
	if rb.snapshotConfig != nil && rb.snapshotConfig.Database != nil {
		dbCfg := rb.snapshotConfig.Database
		if strings.TrimSpace(dbCfg.Url) != "" {
			if opts.Storage == nil {
				return fmt.Errorf("runtime: storage is required when database configuration is provided")
			}
			if err := opts.Storage.ValidateConfig(dbCfg, rb.snapshot.DataDir()); err != nil {
				return fmt.Errorf("runtime: storage/database mismatch: %w", err)
			}
		}
	}
	rb.opts = *opts
	return nil
}

// resolveStorageNamespace is the allocator namespace: the supplied storage's identity, else the options'
// canonical namespace, else a private per-runtime one (no storage identity means no safe sharing boundary).
func resolveStorageNamespace(opts Options, snapshot *config.Spec, ordinal uint64) (string, error) {
	namespace := runtimeStorageNamespace(opts, snapshot)
	if opts.Storage != nil {
		if opts.Storage.Identity() == "" {
			return "", fmt.Errorf("runtime: storage identity is required")
		}
		if requested := strings.TrimSpace(opts.StorageNamespace); requested != "" {
			// Explicit namespaces are stored with an internal prefix so they do
			// not collide with canonical database identities. Accept either the
			// caller's fully-qualified identity or its short option spelling.
			storageIdentity := opts.Storage.Identity()
			if storageIdentity != requested && storageIdentity != "explicit:"+requested {
				return "", fmt.Errorf("runtime: allocator namespace does not match supplied storage")
			}
		}
		namespace = opts.Storage.Identity()
	}
	if namespace == "" {
		namespace = fmt.Sprintf("runtime:%d", ordinal)
	}
	return namespace, nil
}

func (rb *runtimeBuild) initSIDRegistry() error {
	if rb.snapshotConfig == nil || rb.snapshotConfig.Database == nil {
		return nil
	}
	var err error
	rb.sidRegistryURL = strings.TrimSpace(rb.snapshotConfig.Database.SIDRegistryURL)
	rb.sidRegistry, _, err = rb.p.initSIDRegistryOwned(rb.sidRegistryURL, rb.snapshotConfig.Database.AutoCreate)
	if err != nil {
		return fmt.Errorf("runtime: initialize SID registry: %w", err)
	}
	return nil
}

// resolvePairs takes the explicit pairs or, failing that, the configured ones and validates explicit pairs
// of a single-market runtime.
func (rb *runtimeBuild) resolvePairs() error {
	opts := &rb.opts
	active := opts.Pairs
	rb.pairsFromCfg = active == nil
	if rb.pairsFromCfg && rb.snapshotConfig != nil {
		// names as written in the configuration; SyncMarkets replaces them by canonical symbols
		active = rb.snapshotConfig.Pairs
	}
	rb.pairs = slices.Clone(active)
	if sole := soleMarket(opts.Markets); sole != nil && !rb.pairsFromCfg {
		// Explicit runtime pairs are canonical symbols. The exchange metadata parser expects raw exchange
		// IDs, so use the runtime-aware resolver at this boundary instead of mapping canonical symbols a
		// second time. With several markets the venue of a pair is known once the catalog is synced
		// (SyncMarkets validates there).
		for _, pair := range rb.pairs {
			if _, err := exgvenue.ResolveRuntimePriceSymbol(sole.DataExchange(), pair); err != nil {
				return fmt.Errorf("runtime: validate configured symbols: %w", err)
			}
		}
	}
	return nil
}

func coreOptions(opts Options) []core.Option {
	coreOpts := []core.Option{
		core.WithMode(core.ParseMode(opts.Mode)),
		core.WithEnv(core.ParseEnv(opts.Env)),
		core.WithStartAt(opts.StartAt),
		core.WithMarkets(opts.Markets.Refs()),
		core.WithNetDisable(opts.NetDisable),
		core.WithParallelOnBar(opts.ParallelOnBar),
	}
	if opts.Logger != nil {
		coreOpts = append(coreOpts, core.WithLogger(opts.Logger))
	}
	if opts.NumTaCache > 0 {
		coreOpts = append(coreOpts, core.WithNumTaCache(opts.NumTaCache))
	}
	if opts.ConcurNum > 0 {
		coreOpts = append(coreOpts, core.WithConcurNum(opts.ConcurNum))
	}
	return coreOpts
}

// symbolCatalog allocates the symbol-ID allocator and returns the shared or a fresh symbol catalog.
func (rb *runtimeBuild) symbolCatalog(storageNamespace string) (*ormCatalog.Catalog, error) {
	opts := &rb.opts
	// Keep venue-free runtimes usable for non-symbol capabilities: their catalog resolves bare symbols on a
	// venue no exchange has. A runtime with markets resolves symbols through them (Catalog.BindMarkets).
	symbolExchange := unconfiguredIdentity
	if rb.hasMarkets {
		symbolExchange = defaultSymbolVenue(opts.Markets)
	}
	var err error
	rb.allocator, err = rb.p.initSymbolAllocator(storageNamespace, opts.DataDir, rb.sidRegistry)
	if err != nil {
		return nil, err
	}
	symbols := opts.SharedSymbols
	if symbols != nil {
		return symbols, nil
	}
	symbols = ormCatalog.NewCatalogWithAllocatorForVenue(rb.allocator, symbolExchange)
	if rb.hasMarkets {
		// sid -> Instrument -> MarketCtx; the rule profile of an instrument is its market's profile
		symbols.BindMarkets(opts.Markets)
	}
	if err := symbols.BindStorage(opts.Storage); err != nil {
		return nil, fmt.Errorf("runtime: bind storage: %w", err)
	}
	if opts.DataDir != "" {
		if err := ormCatalog.BindExSymbolRecoveryDir(symbols, opts.DataDir); err != nil {
			return nil, fmt.Errorf("runtime: bind symbol recovery directory: %w", err)
		}
	}
	return symbols, nil
}

// acquireScheduler uses the supplied scheduler or creates one, then claims it.
func (rb *runtimeBuild) acquireScheduler() (sched.Scheduler, error) {
	p, opts := rb.p, &rb.opts
	schedulerLang := opts.SchedulerLang
	if schedulerLang == "" && rb.snapshotConfig != nil {
		schedulerLang = rb.snapshotConfig.NTPLangCode
	}
	scheduler := opts.Scheduler
	if scheduler == nil {
		// the NTP clock of a scheduler writes the process-wide language code: concurrent constructions (forks) are
		// serialized
		p.schedulerInitMu.Lock()
		if schedulerLang == bntp.LangCode {
			// already in effect: leave the global alone, other runtimes read it while they run
			schedulerLang = ""
		}
		scheduler = sched.NewSchedulerWithConfig(time.UTC, schedulerLang)
		p.schedulerInitMu.Unlock()
	}
	var err error
	rb.schedulerClaim, err = p.claimScheduler(scheduler, opts.SchedulerBorrowed)
	if err != nil {
		return nil, err
	}
	return scheduler, nil
}

// resolveRuntimeAccounts picks the default account and the execution account set. Only live runs bind
// real accounts (EnvReal = live && env != dry_run): a backtest/data run from a config with
// env: prod must not require a tradable account.
func resolveRuntimeAccounts(opts Options, snapshotConfig *config.Config) (string, map[string]*config.AccountConfig) {
	configuredAccounts := map[string]*config.AccountConfig(nil)
	if opts.Config != nil {
		configuredAccounts = opts.Config.Accounts
	} else if snapshotConfig != nil {
		configuredAccounts = snapshotConfig.Accounts
	}
	prod := core.RealEnv(opts.Env) && opts.Mode != core.RunModeBackTest
	defaultAccount := runtimeDefaultAccount(prod, configuredAccounts)
	if opts.AccountOwnerKey != nil {
		defaultAccount = opts.AccountOwnerKey.Account
	} else if opts.HubOrderBridge != nil && opts.HubOrderBridge.Account.Account != "" {
		// a Hub robot runs for one named Hub account, also on paper (dry_run): the runtime keeps the account's name
		// instead of the shared paper account name, so its markets (bound to that account) and its jobs agree
		defaultAccount = opts.HubOrderBridge.Account.Account
	}
	return defaultAccount, runtimeExecutionAccounts(prod, configuredAccounts, defaultAccount)
}

// assemble creates the Runtime value from the resolved parts.
func (rb *runtimeBuild) assemble(coreState *core.State, clock *btime.ClockState, symbols *ormCatalog.Catalog, scheduler sched.Scheduler,
	defaultAccount string, accounts map[string]*config.AccountConfig) *Runtime {
	p, opts := rb.p, &rb.opts
	catalog := opts.Catalog
	if catalog == nil {
		catalog = datasource.NewDataSourceCatalog()
	}
	id := opts.ID
	if id == "" {
		id = fmt.Sprintf("runtime-%d", rb.ordinal)
	}
	market := marketstate.NewMarketState()
	market.Prices.SetParityCurrencies(rb.snapshotConfig.ParityCurrencies()...)
	if coreState.IsLive() {
		market.Prices.SetDecisionBound(marketstate.DecisionPriceMaxAgeMS, clock.TimeMS)
	}
	strategies := engine.NewState()
	stratjs.Attach(strategies, p.scripts.Load())
	runtime := &Runtime{
		sourcePlanOptions: opts.SourcePlanOptions,
		Process:           p,
		ID:                id,
		Env: &rtenv.Env{
			Core: coreState, Config: rb.snapshot, Clock: clock, Symbols: symbols,
			Storage: opts.Storage, Markets: opts.Markets, Kill: p.kill,
		},
		Market:            market,
		Batch:             engine.NewBatchState(),
		Strategies:        strategies,
		Accounts:          rtenv.NewAccountBook(accounts),
		defaultAccount:    defaultAccount,
		Orders:            ormo.NewOrderState(),
		Trading:           biz.NewTradingState(),
		Cron:              scheduler,
		pairsFromConfig:   rb.pairsFromCfg,
		initialPairs:      rb.pairs,
		Catalog:           catalog,
		schedulerClaim:    rb.schedulerClaim,
		schedulerBorrowed: opts.SchedulerBorrowed,
		symbolsSynced:     opts.SharedSymbols != nil,
		built:             *opts,
	}
	if hp := p.filterHost.Load(); hp != nil {
		goods.AttachScriptFilterHost(symbols, *hp)
	}
	runtime.symbolsShared.Store(opts.SharedSymbols != nil || opts.KeepSymbols)
	runtime.Orders.SetLive(coreState.IsLive())
	runtime.publishInitialPairs()
	return runtime
}

// bindFenced fences every trading venue session of the markets for this runtime only: each account
// writes through the session of its own broker.
func (rb *runtimeBuild) bindFenced(runtime *Runtime, symbols *ormCatalog.Catalog) (func(bool), error) {
	opts := &rb.opts
	view, wrappers, finishBinding, err := rb.p.bindFencedVenues(runtime, opts.Markets, *opts.FencedExecution)
	if err != nil {
		return nil, err
	}
	// this runtime's own view of the markets, with the fenced sessions in place of the shared ones
	runtime.Env = runtime.Env.With(func(e *rtenv.Env) { e.Markets = view })
	runtime.Core.SetMarkets(runtime.Markets.Refs())
	symbols.BindMarkets(runtime.Markets)
	for _, wrapped := range wrappers {
		runtime.OnClose(wrapped.Stop)
		runtime.OnCloseWait(wrapped.Join)
	}
	return finishBinding, nil
}

// register publishes the runtime on its process.
func (rb *runtimeBuild) register(runtime *Runtime) error {
	p := rb.p
	p.runtimeMu.Lock()
	defer p.runtimeMu.Unlock()
	if p.closed {
		return fmt.Errorf("runtime: process is closed")
	}
	if !p.registered {
		p.registered = true
		registerActiveProcess(p)
	}
	p.runtimes = append(p.runtimes, runtime)
	p.hasAccountOwners = p.hasAccountOwners || runtime.exec.holdsAccounts()
	return nil
}
