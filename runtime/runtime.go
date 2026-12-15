package runtime

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/goods"

	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz/trader"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/internal/shutdown"
	"github.com/banbox/banbot/marketstate"
	rpc "github.com/banbox/banbot/notify/channel"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/sched"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/script/stratjs"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// defaultSymbolVenue is the venue bare symbols resolve on: the data venue every market of the set reads from.
// Markets that read different venues have no common default, so it is "" and a bare symbol must be resolved
// through its market (Catalog.BindMarkets) or named with its venue; nothing silently picks the first market.
func defaultSymbolVenue(markets *exgmarket.Markets) string {
	venue := ""
	for _, market := range markets.List() {
		id := market.DataVenueID()
		if venue != "" && id != venue {
			return ""
		}
		venue = id
	}
	return venue
}

const unconfiguredIdentity = "<runtime-unconfigured>"

// Process owns construction state and explicitly borrowed account services.
// Runtime data remains independent unless a shared service is requested.
type Process struct {
	schedulerInitMu sync.Mutex
	nextID          atomic.Uint64
	// scripts is the script wiring every Runtime of the process hands to its engine.State.
	scripts atomic.Pointer[stratjs.Host]
	// filterHost is the ScriptFilter wiring attached to the catalog of every Runtime of the process.
	filterHost atomic.Pointer[goods.ScriptFilterHost]
	// kill is the kill switch every Runtime of the Process carries in its Env; set is the registry it joins
	// while it holds runtimes.
	kill *core.KillSwitch
	set  *ProcessSet

	runtimeMu           sync.Mutex
	runtimes            []*Runtime
	runtimeConstructing int
	runtimeCond         *sync.Cond
	registered          bool
	closed              bool
	closeDone           chan struct{}
	closeErr            error
	accountOwners       account.AccountRegistry
	hasAccountOwners    bool
	sharedAccountMu     sync.Mutex
	sharedAccounts      map[ledger.AccountKey]*account.SharedAccount
	fencedSenders       map[string]*fencedSenderBinding

	symbolAllocatorMu sync.Mutex
	symbolAllocators  map[string]*ormCatalog.SIDAllocator
	sidRegistryMu     sync.Mutex
	sidRegistries     map[string]*ormCatalog.SymbolSIDRegistry
	schedulerMu       sync.Mutex
	schedulerClaims   []*schedulerClaim
	// notifyDir lists the accounts of the process for the bot commands of the notification sessions.
	notifyDir *rpc.Directory
}

// schedulerClaim records one Process binding to an externally supplied
// scheduler. A scheduler can be shared only when every binding explicitly
// marks it borrowed; otherwise Runtime.Close would have no safe way to stop
// only its own jobs.
type schedulerClaim struct {
	scheduler sched.Scheduler
	borrowed  bool
	refs      int
}

// ProcessSet is the registry of Process owners that hold active runtimes or retained account services. A
// process owner (entry.Root) hands one set to every Process it creates so signal handling and panic paths can
// stop and join them all; Processes of different sets never see each other. Registration is low frequency.
type ProcessSet struct {
	mu    sync.Mutex
	items map[*Process]struct{}
}

// NewProcessSet returns an empty set.
func NewProcessSet() *ProcessSet { return &ProcessSet{items: make(map[*Process]struct{})} }

func (s *ProcessSet) add(process *Process) {
	s.mu.Lock()
	s.items[process] = struct{}{}
	s.mu.Unlock()
}

func (s *ProcessSet) remove(process *Process) {
	s.mu.Lock()
	delete(s.items, process)
	s.mu.Unlock()
}

func (s *ProcessSet) has(process *Process) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.items[process]
	return ok
}

func (s *ProcessSet) snapshot() []*Process {
	s.mu.Lock()
	processes := make([]*Process, 0, len(s.items))
	for process := range s.items {
		processes = append(processes, process)
	}
	s.mu.Unlock()
	return processes
}

// Stop publishes cancellation to every Process of the set. The snapshot keeps registry locking out of Runtime
// stop hooks and preserves isolation between Runtime instances.
func (s *ProcessSet) Stop() {
	for _, process := range s.snapshot() {
		process.Stop()
	}
}

// StopAndWait publishes cancellation and waits for every Process owner to finish its Runtime cleanup. Callers
// use this at process shutdown; ordinary cancellation should continue to use Stop when the caller owns the
// subsequent Close/Join boundary.
func (s *ProcessSet) StopAndWait() {
	for _, process := range s.snapshot() {
		process.Stop()
		process.Close()
	}
}

func registerActiveProcess(process *Process) {
	if process != nil {
		process.set.add(process)
	}
}

func unregisterActiveProcess(process *Process) {
	if process != nil {
		process.set.remove(process)
	}
}

// SetScriptHost sets the script wiring ("js:" strategies, ctx.notify, trade authorization) that Runtimes created
// afterwards attach to their strategy state. A nil host leaves them without scripts.
func (p *Process) SetScriptHost(h *stratjs.Host) {
	if p != nil {
		stratjs.Register()
		p.scripts.Store(h)
	}
}

// ProcessOption configures NewProcess.
type ProcessOption func(*Process)

// WithKillSwitch makes every Runtime of the Process share k with the other Processes of its owner. Without it
// the Process owns a private switch.
func WithKillSwitch(k *core.KillSwitch) ProcessOption {
	return func(p *Process) {
		if k != nil {
			p.kill = k
		}
	}
}

// WithProcessSet registers the Process in set while it holds runtimes. Without it the Process has a private set.
func WithProcessSet(set *ProcessSet) ProcessOption {
	return func(p *Process) {
		if set != nil {
			p.set = set
		}
	}
}

// NewProcess creates a Process owner. Independent Processes share no state unless options say so.
// SetScriptFilterHost sets the ScriptFilter wiring that Runtimes created afterwards attach to their instrument
// catalog. A nil host leaves them without it (ScriptFilter then passes the candidates through).
func (p *Process) SetScriptFilterHost(h goods.ScriptFilterHost) {
	if p == nil {
		return
	}
	if h == nil {
		p.filterHost.Store(nil)
		return
	}
	p.filterHost.Store(&h)
}

func NewProcess(opts ...ProcessOption) *Process {
	process := &Process{
		kill:             core.NewKillSwitch(),
		set:              NewProcessSet(),
		symbolAllocators: make(map[string]*ormCatalog.SIDAllocator),
		sidRegistries:    make(map[string]*ormCatalog.SymbolSIDRegistry),
		notifyDir:        rpc.NewDirectory(),
	}
	for _, opt := range opts {
		opt(process)
	}
	process.runtimeCond = sync.NewCond(&process.runtimeMu)
	return process
}

// runtimeExecutionAccounts selects and clones the mutable account state once
// at the Runtime composition root. Downstream packages receive this owned map
// directly and never infer it from an immutable config snapshot.
// cloneRuntimeAccounts returns the accounts the runtime trades with. The configurations are immutable, so the
// map is the only thing copied.
func cloneRuntimeAccounts(accounts map[string]*config.AccountConfig) map[string]*config.AccountConfig {
	res := make(map[string]*config.AccountConfig, len(accounts))
	for name, account := range accounts {
		res[name] = account
	}
	return res
}

func runtimeExecutionAccounts(prod bool, accounts map[string]*config.AccountConfig, defaultAccount string) map[string]*config.AccountConfig {
	if prod {
		return cloneRuntimeAccounts(accounts)
	}
	if defaultAccount == "" {
		defaultAccount = "default"
	}
	if len(accounts) == 0 {
		return map[string]*config.AccountConfig{defaultAccount: {}}
	}
	if account := accounts[defaultAccount]; account != nil && !account.NoTrade {
		return cloneRuntimeAccounts(map[string]*config.AccountConfig{defaultAccount: account})
	}
	names := make([]string, 0, len(accounts))
	for name, account := range accounts {
		// no_trade accounts never carry orders (they never take a default account)
		if account != nil && !account.NoTrade {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	if len(names) == 0 {
		return map[string]*config.AccountConfig{defaultAccount: {}}
	}
	return cloneRuntimeAccounts(map[string]*config.AccountConfig{defaultAccount: accounts[names[0]]})
}

func runtimeDefaultAccount(prod bool, accounts map[string]*config.AccountConfig) string {
	if !prod {
		return "default"
	}
	names := make([]string, 0, len(accounts))
	for name, account := range accounts {
		if account != nil && !account.NoTrade {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	if len(names) == 0 {
		return ""
	}
	return names[0]
}

func (p *Process) runtimeConditionLocked() *sync.Cond {
	if p.runtimeCond == nil {
		p.runtimeCond = sync.NewCond(&p.runtimeMu)
	}
	return p.runtimeCond
}

func (p *Process) beginRuntimeConstruction() error {
	p.runtimeMu.Lock()
	defer p.runtimeMu.Unlock()
	if p.closed {
		return fmt.Errorf("runtime: process is closed")
	}
	p.runtimeConstructing++
	return nil
}

func (p *Process) finishRuntimeConstruction() {
	p.runtimeMu.Lock()
	p.runtimeConstructing--
	if p.runtimeConstructing == 0 {
		p.runtimeConditionLocked().Broadcast()
	}
	p.runtimeMu.Unlock()
}

func (p *Process) unregisterRuntime(target *Runtime) {
	if p == nil || target == nil {
		return
	}
	p.runtimeMu.Lock()
	for index, runtime := range p.runtimes {
		if runtime != target {
			continue
		}
		copy(p.runtimes[index:], p.runtimes[index+1:])
		p.runtimes[len(p.runtimes)-1] = nil
		p.runtimes = p.runtimes[:len(p.runtimes)-1]
		if len(p.runtimes) == 0 && p.runtimeConstructing == 0 && p.registered && !p.hasAccountOwners {
			p.registered = false
			// Keep the process registry transition in the same critical
			// section as the owner state transition. NewRuntime uses this
			// lock order too; moving this call after Unlock loses a newly
			// registered runtime in a close/new interleaving.
			unregisterActiveProcess(p)
		}
		p.runtimeMu.Unlock()
		return
	}
	p.runtimeMu.Unlock()
}

func (p *Process) initSIDRegistry(url string, autoCreate bool) (*ormCatalog.SymbolSIDRegistry, error) {
	registry, _, err := p.initSIDRegistryOwned(url, autoCreate)
	return registry, err
}

// initSIDRegistryOwned is the construction-boundary variant of
// initSIDRegistry. The created flag lets NewRuntime roll back a registry that
// was allocated for a failed construction, while keeping shared registries
// alive for sibling runtimes.
func (p *Process) initSIDRegistryOwned(url string, autoCreate bool) (*ormCatalog.SymbolSIDRegistry, bool, error) {
	if p == nil || strings.TrimSpace(url) == "" {
		return nil, false, nil
	}
	url = strings.TrimSpace(url)
	p.sidRegistryMu.Lock()
	defer p.sidRegistryMu.Unlock()
	if p.sidRegistries == nil {
		p.sidRegistries = make(map[string]*ormCatalog.SymbolSIDRegistry)
	}
	if registry := p.sidRegistries[url]; registry != nil {
		if registry.AutoCreate() != autoCreate {
			return nil, false, fmt.Errorf("runtime: SID registry %q already uses auto-create=%t, requested %t", url, registry.AutoCreate(), autoCreate)
		}
		return registry, false, nil
	}
	registry, err := ormCatalog.NewSymbolSIDRegistry(url, autoCreate)
	if err != nil {
		return nil, false, err
	}
	p.sidRegistries[url] = registry
	return registry, true, nil
}

func (p *Process) initSymbolAllocator(namespace, dataDir string, registry *ormCatalog.SymbolSIDRegistry) (*ormCatalog.SIDAllocator, error) {
	if p == nil {
		return nil, fmt.Errorf("runtime: nil Process")
	}
	p.symbolAllocatorMu.Lock()
	defer p.symbolAllocatorMu.Unlock()
	if p.symbolAllocators == nil {
		p.symbolAllocators = make(map[string]*ormCatalog.SIDAllocator)
	}
	allocator := p.symbolAllocators[namespace]
	if allocator == nil {
		allocator = ormCatalog.NewSIDAllocatorForStorageWithRegistry(namespace, dataDir, registry)
		p.symbolAllocators[namespace] = allocator
	} else if err := allocator.BindSIDRegistry(registry); err != nil {
		return nil, err
	}
	return allocator, nil
}

func sameScheduler(left, right sched.Scheduler) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	leftType, rightType := reflect.TypeOf(left), reflect.TypeOf(right)
	if leftType != rightType {
		return false
	}
	if leftType.Comparable() {
		return left == right
	}
	leftValue, rightValue := reflect.ValueOf(left), reflect.ValueOf(right)
	if leftValue.Kind() == reflect.Pointer {
		return leftValue.Pointer() == rightValue.Pointer()
	}
	return false
}

func (p *Process) claimScheduler(scheduler sched.Scheduler, borrowed bool) (*schedulerClaim, error) {
	if p == nil || scheduler == nil {
		return nil, nil
	}
	p.schedulerMu.Lock()
	defer p.schedulerMu.Unlock()
	for _, claim := range p.schedulerClaims {
		if claim == nil || !sameScheduler(claim.scheduler, scheduler) {
			continue
		}
		if !borrowed || !claim.borrowed {
			return nil, fmt.Errorf("runtime: scheduler is already bound; shared schedulers must be explicitly borrowed by every runtime")
		}
		claim.refs++
		return claim, nil
	}
	claim := &schedulerClaim{scheduler: scheduler, borrowed: borrowed, refs: 1}
	p.schedulerClaims = append(p.schedulerClaims, claim)
	return claim, nil
}

func (p *Process) releaseSchedulerClaim(claim *schedulerClaim) {
	if p == nil || claim == nil {
		return
	}
	p.schedulerMu.Lock()
	if claim.refs > 0 {
		claim.refs--
	}
	if claim.refs == 0 {
		for index, current := range p.schedulerClaims {
			if current != claim {
				continue
			}
			copy(p.schedulerClaims[index:], p.schedulerClaims[index+1:])
			p.schedulerClaims[len(p.schedulerClaims)-1] = nil
			p.schedulerClaims = p.schedulerClaims[:len(p.schedulerClaims)-1]
			break
		}
	}
	p.schedulerMu.Unlock()
}

func (p *Process) waitForRuntimeConstructions() {
	if p == nil {
		return
	}
	p.runtimeMu.Lock()
	condition := p.runtimeConditionLocked()
	for p.runtimeConstructing > 0 {
		condition.Wait()
	}
	p.runtimeMu.Unlock()
}

// releaseFailedRuntimeDependencies removes process-scoped state created by a
// failed construction after all sibling constructors have quiesced. A shared
// allocator or registry remains alive when a successfully registered Runtime
// still references it.
func (p *Process) releaseFailedRuntimeDependencies(namespace string, allocator *ormCatalog.SIDAllocator,
	registryURL string, registry *ormCatalog.SymbolSIDRegistry) {
	if p == nil {
		return
	}
	p.runtimeMu.Lock()
	if p.runtimeConstructing != 0 {
		p.runtimeMu.Unlock()
		return
	}
	allocatorUsed := false
	for _, runtime := range p.runtimes {
		if runtime != nil && runtime.Symbols != nil && runtime.Symbols.SIDAllocator() == allocator {
			allocatorUsed = true
			break
		}
	}
	p.symbolAllocatorMu.Lock()
	if allocator != nil && !allocatorUsed && strings.TrimSpace(namespace) != "" &&
		p.symbolAllocators[namespace] == allocator {
		delete(p.symbolAllocators, namespace)
	}
	registryUsed := false
	if registry != nil {
		for _, current := range p.symbolAllocators {
			if current != nil && current.SIDRegistry() == registry {
				registryUsed = true
				break
			}
		}
	}
	p.symbolAllocatorMu.Unlock()
	if registry != nil && !registryUsed {
		p.sidRegistryMu.Lock()
		if strings.TrimSpace(registryURL) != "" && p.sidRegistries[registryURL] == registry {
			delete(p.sidRegistries, registryURL)
			registry.Close()
		}
		p.sidRegistryMu.Unlock()
	}
	p.runtimeMu.Unlock()
}

// Close releases process-owned low-frequency dependencies after all runtimes
// created by this Process have stopped. NewRuntime calls already in progress
// are allowed to finish construction, then are either registered or closed if
// this Process has started closing.
func (p *Process) Close() {
	if p == nil {
		return
	}
	p.runtimeMu.Lock()
	if p.closed {
		done := p.closeDone
		p.runtimeMu.Unlock()
		if done != nil {
			<-done
		}
		return
	}
	p.closed = true
	p.closeDone = make(chan struct{})
	done := p.closeDone
	condition := p.runtimeConditionLocked()
	for p.runtimeConstructing > 0 {
		condition.Wait()
	}
	runtimes := slices.Clone(p.runtimes)
	p.runtimeMu.Unlock()

	p.accountOwners.Stop()
	for _, runtime := range runtimes {
		if runtime != nil {
			runtime.Close()
		}
	}
	for _, runtime := range runtimes {
		if runtime != nil {
			runtime.Join()
		}
	}
	p.accountOwners.Join()
	closeErr := p.closeSharedAccounts()
	p.runtimeMu.Lock()
	p.closeErr = closeErr
	p.runtimeMu.Unlock()
	if closeErr != nil {
		log.Error("process shared account close failed", zap.Error(closeErr))
	}

	p.sidRegistryMu.Lock()
	registries := make([]*ormCatalog.SymbolSIDRegistry, 0, len(p.sidRegistries))
	for _, registry := range p.sidRegistries {
		registries = append(registries, registry)
	}
	p.sidRegistries = make(map[string]*ormCatalog.SymbolSIDRegistry)
	p.sidRegistryMu.Unlock()
	for _, registry := range registries {
		registry.Close()
	}
	p.runtimeMu.Lock()
	if p.registered {
		p.registered = false
		unregisterActiveProcess(p)
	}
	p.runtimeMu.Unlock()
	close(done)
}

// Stop publishes cancellation for every Runtime currently owned by this
// Process. It is intentionally non-owning: callers still use Close/Join to
// wait for component cleanup and release process-scoped resources.
func (p *Process) Stop() {
	if p == nil {
		return
	}
	p.runtimeMu.Lock()
	runtimes := slices.Clone(p.runtimes)
	p.runtimeMu.Unlock()
	p.accountOwners.Stop()
	for _, runtime := range runtimes {
		if runtime != nil {
			runtime.Stop()
		}
	}
}

type Options struct {
	HubOrderBridge  *biz.HubOrderBridgeConfig
	HubMarketData   bool // public inputs for remote Hub execution; no local account owner
	FencedExecution *FencedExecutionOptions
	// AccountOwnerKey opts into the P0 local owner foundation. Until the P4
	// trading bridge exists, only Other mode without an exchange is admitted.
	AccountOwnerKey *ledger.AccountKey
	// SharedExecution installs one process-owned ledger/executor/adapter for
	// AccountOwnerKey. The in-process trading paths remain fenced until their bridge
	// has completed its capability and migration checks.
	SharedExecution *account.SharedExecutionOptions
	// SharedMarketData explicitly permits an exchange for realtime market-data
	// ingestion in Other mode. It does not install in-process trading managers.
	SharedMarketData  bool
	SharedOrderBridge *biz.SharedOrderBridgeConfig
	Logger            *zap.Logger
	ID                string
	Mode              string
	Env               string
	StartAt           int64
	Context           context.Context
	Config            *config.Config
	// SourcePlanOptions supplies typed data namespace and read/queue budgets.
	// Runtime compilation owns anchors and managed-readiness requirements.
	SourcePlanOptions datasource.SubscriptionPlanOptions
	DataDir           string
	StrategyDir       string
	// StorageNamespace explicitly distinguishes allocator ownership. When empty,
	// allocator ownership is derived from canonical database identity; DataDir
	// remains a recovery root and must not split allocators for the same DB.
	StorageNamespace string
	Storage          *ormStorage.Storage
	// Markets are the runtime's markets (exgmarket.NewMarkets, or exgmarket.MarketsOf for an existing venue session): the
	// venue sessions are created by the caller, shared between the markets that use them, and stay owned by
	// the caller. nil = a venue-free runtime (non-symbol capabilities only).
	Markets         *exgmarket.Markets
	DisplayLocation *time.Location
	SchedulerLang   string
	NumTaCache      int
	ConcurNum       int
	Pairs           []string
	NetDisable      bool
	ParallelOnBar   bool
	Scheduler       sched.Scheduler
	// SchedulerBorrowed must be true for every Runtime that shares an external
	// scheduler. Borrowed schedulers are never stopped by Runtime.Close; their
	// owner is responsible for stopping them after all runtimes have joined.
	SchedulerBorrowed bool
	Catalog           *datasource.DataSourceCatalog
	// SharedSymbols derives the runtime from an instrument catalog that is already synced (Runtime.Fork, the
	// session sync cache): the runtime uses it instead of building its own, SyncMarkets skips the instrument
	// sync, and closing the runtime leaves the catalog untouched. The catalog must be bound to the same Markets
	// and Storage.
	SharedSymbols *ormCatalog.Catalog
	// KeepSymbols makes the runtime leave its catalog intact on close, for a catalog the caller reuses
	// (SharedSymbols of later runtimes).
	KeepSymbols bool
}

// Runtime is the typed composition root for the first migration slice. The
// remaining domain managers will be added here as they leave their former
// facades; no domain package imports runtime.
type Runtime struct {
	// FactorState is installed only for a task using the cross-sectional engine.
	// Pure TS tasks retain their existing event and indicator state without it.
	FactorState *FactorState
	Process     *Process
	ID          string
	// Env is the runtime's immutable shared handles (Core, Clock, Config, Symbols, Storage, Markets): built once at
	// construction and handed to every package's Deps by pointer.
	*rtenv.Env
	Market     *marketstate.MarketState
	Batch      *engine.BatchState
	Strategies *engine.State
	// Accounts is the mutable execution account state (with its lock) shared by Trader, Wallet, and Strategy
	// for this Runtime. Config remains an immutable snapshot.
	Accounts          *rtenv.AccountBook
	defaultAccount    string
	Orders            *ormo.OrderState
	Trading           *biz.TradingState
	Cron              sched.Scheduler
	Notifications     *rpc.Session
	Catalog           *datasource.DataSourceCatalog
	sourcePlanOptions datasource.SubscriptionPlanOptions
	// pairsFromConfig: the active pairs are the configuration's `pairs` (re-published after SyncMarkets resolved
	// them), not an explicit Options.Pairs list.
	pairsFromConfig bool
	// initialPairs are the pair names the runtime was constructed with (Options.Pairs, or the configuration's `pairs`);
	// they are published as instrument ids once the catalog can resolve them (publishInitialPairs).
	initialPairs      []string
	schedulerClaim    *schedulerClaim
	schedulerBorrowed bool
	// exec is the execution composition (local, shared account or Hub); set once at construction.
	exec            Exec
	factorTSTrader  *trader.Trader
	factorTSSubs    []*series.DataSub
	factorDashboard atomic.Pointer[FactorLiveSubscription]
	// symbolsShared: the catalog is owned beyond this runtime (a Fork source or derived runtime, a cached
	// catalog); closing the runtime must not reset it. symbolsSynced: the instrument sync already ran for it.
	symbolsShared atomic.Bool
	symbolsSynced bool
	// built are the options the runtime was constructed with; Fork derives from them.
	built Options

	// life is the stop/close state machine (see lifecycle).
	life lifecycle

	// svc holds the lazily created per-runtime background services (live hooks, perf tracker,
	// notifier, signal pusher); each is stopped by a Runtime.OnClose hook and cleared there.
	svc runtimeServices
}

// validateRuntimeMarkets rejects markets whose venue session cannot prove its identity: an adapter without
// an id would pair instruments and routing metadata with another venue.
func validateRuntimeMarkets(markets *exgmarket.Markets) error {
	for _, venue := range markets.Venues() {
		info, err := runtimeExchangeInfo(venue.Exchange())
		if err != nil {
			return fmt.Errorf("runtime: adapter identity of venue %q is unavailable: %w", venue.ID, err)
		}
		if info == nil || info.ID == "" {
			return fmt.Errorf("runtime: adapter identity metadata of venue %q is incomplete", venue.ID)
		}
		if info.ID != venue.ID {
			return fmt.Errorf("runtime: venue identity %q does not match adapter %q", venue.ID, info.ID)
		}
	}
	return nil
}

// soleMarket returns the only market of a single-market runtime, else nil.
func soleMarket(markets *exgmarket.Markets) *exgmarket.MarketCtx {
	if markets.Len() == 1 {
		return markets.First()
	}
	return nil
}

func runtimeExchangeInfo(exchange banexg.Venue) (info *banexg.ExgInfo, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			info = nil
			err = fmt.Errorf("adapter Info panicked: %v", recovered)
		}
	}()
	if exchange == nil {
		return nil, fmt.Errorf("adapter is nil")
	}
	info = exchange.Info()
	if info == nil {
		return nil, fmt.Errorf("adapter Info returned nil")
	}
	return info, nil
}

func runtimeStorageNamespace(opts Options, snapshot *config.Spec) string {
	if namespace := strings.TrimSpace(opts.StorageNamespace); namespace != "" {
		return "explicit:" + namespace
	}
	databaseIdentity := ""
	if snapshot != nil {
		cfg := snapshot.View()
		if cfg != nil && cfg.Database != nil {
			databaseIdentity = ormStorage.CanonicalDatabaseIdentityForType(cfg.Database.Url, snapshot.DataDir(), cfg.Database.DbType)
		}
	}
	if databaseIdentity != "" {
		return databaseIdentity
	}
	dataDir := strings.TrimSpace(opts.DataDir)
	if snapshot != nil && strings.TrimSpace(snapshot.DataDir()) != "" {
		dataDir = strings.TrimSpace(snapshot.DataDir())
	}
	if dataDir == "" {
		return ""
	}
	dataDir = filepath.Clean(dataDir)
	if absolute, err := filepath.Abs(dataDir); err == nil {
		dataDir = absolute
	}
	return "data-dir:" + dataDir
}

func (r *Runtime) Context() context.Context {
	if r == nil || r.Core == nil {
		return nil
	}
	return r.Core.Context()
}

// BizDeps returns the dependency set consumed by biz and live components. It
// shares the runtime's Env and the data-side deps; nothing is copied per
// field except the subsystem handles the runtime itself owns.
func (r *Runtime) BizDeps() *biz.RuntimeDeps {
	if r == nil {
		return &biz.RuntimeDeps{Env: &rtenv.Env{}}
	}
	deps := &biz.RuntimeDeps{
		ExecBinding:    r.execBinding(),
		Env:            r.Env,
		Data:           r.DataDeps(),
		Market:         r.Market,
		Batch:          r.Batch,
		Strategies:     r.Strategies,
		Orders:         r.Orders,
		Trading:        r.Trading,
		Accounts:       r.Accounts,
		Scheduler:      r.Scheduler(),
		DefaultAccount: r.defaultAccount,
		Catalog:        r.Catalog,
		Callbacks:      r,
		Forker:         r,
	}
	// An interface holding a nil *rpc.Session would pass nil checks; bind only a real session.
	if r.Notifications != nil {
		deps.Notifications = r.Notifications
		deps.ScriptCommands = r.Notifications
		deps.NotificationTester = rpc.TestNotifications
	}
	return deps
}

// DataDeps returns the dependency set consumed by data providers, built
// directly from the runtime's Env. The Runtime itself is the callback
// admission barrier.
func (r *Runtime) DataDeps() *data.RuntimeDeps {
	if r == nil {
		return nil
	}
	return data.NewRuntimeDeps(r.Env, r.Market, r.Strategies, r.Catalog, r)
}

// AccountOwner returns this runtime's borrowed local service, or nil for the
// default composition. It does not enable shared order managers.
func (r *Runtime) AccountOwner() *account.AccountHandle {
	if r == nil {
		return nil
	}
	if r.exec == nil {
		return nil
	}
	return r.exec.owner()
}

func (r *Runtime) execBinding() biz.ExecBinding {
	if r.exec == nil {
		return biz.LocalExec()
	}
	return r.exec.binding()
}

// execBridge is the strategy/instrument bridge of the runtime's execution composition (nil: none).
func (r *Runtime) execBridge() *biz.SharedOrderBridgeConfig {
	if r.exec == nil {
		return nil
	}
	return r.exec.bridge()
}

// liveDataIngress reports that the runtime ingests realtime market data itself (shared account or Hub inputs).
func (r *Runtime) liveDataIngress() bool { return r.exec != nil && r.exec.liveData() }

// EnterCallback admits a callback that may call Runtime.Close. Close changes
// the phase before it waits for callbacks, so a callback closing its own
// runtime can request asynchronous close without waiting for itself.
func (r *Runtime) EnterCallback() bool {
	if r == nil {
		return false
	}
	return r.life.admit(func() bool { return r.Core != nil && r.Core.Context().Err() != nil })
}

// LeaveCallback releases a callback admitted by EnterCallback.
func (r *Runtime) LeaveCallback() {
	if r == nil {
		return
	}
	r.life.release()
}

func (r *Runtime) Done() <-chan struct{} {
	if r == nil || r.Core == nil {
		return nil
	}
	return r.Core.Done()
}

// Scheduler returns the scheduler owned by this Runtime. Callers of the Cron field keep
// using it; typed runners must schedule work on this instance.
func (r *Runtime) Scheduler() sched.Scheduler {
	if r == nil {
		return nil
	}
	return r.Cron
}

// OnClose registers a low-frequency lifecycle hook. Hooks run once, last registered first, after the
// runtime cancellation signal is published and before owned state is reset.
// A hook registered after shutdown runs immediately.
func (r *Runtime) OnClose(call func()) {
	if r == nil || r.Core == nil {
		return
	}
	r.Core.OnExit(call)
}

// OnCloseWait registers an owner-side join hook on the same exit stack as OnClose. Stop callbacks must remain
// non-blocking because they can be invoked by a worker callback; Close runs these hooks after every OnClose
// hook and the scheduler drain started, before resetting Runtime-owned state. A hook registered while waiting is
// tracked before reset; one registered after the join phase waits for the reset to finish and then runs.
func (r *Runtime) OnCloseWait(call func()) {
	if r == nil || call == nil {
		return
	}
	r.OnCloseWaitCtx(func(context.Context) error { call(); return nil })
}

// OnCloseWaitCtx is OnCloseWait for a hook that takes the shutdown context and reports an error.
func (r *Runtime) OnCloseWaitCtx(call shutdown.Hook) {
	if r == nil || r.Core == nil || call == nil {
		return
	}
	if r.Core.TryOnExitWait(call) {
		return
	}
	if done := r.life.lateWait(); done != nil {
		<-done
	}
	if err := call(r.Core.ExitContext()); err != nil {
		log.Warn("close wait hook failed", zap.Error(err))
	}
}

// Stop publishes cancellation and runs OnClose hooks. It does not wait for
// OnCloseWait hooks or reset Runtime-owned state; Close owns that phase. Stop
// is non-blocking for a concurrent or recursive call while the owner is
// running the synchronous stop hooks.
func (r *Runtime) Stop() {
	if r == nil || !r.life.beginStop() {
		return
	}
	defer r.finishStop()
	if r.exec != nil {
		r.exec.stop()
	}
	r.stopScheduler()
	if r.Core != nil {
		r.Core.Stop()
	}
}

// finishStop releases the stop owner. A Close request that arrived while the
// stop hooks were running is promoted to the close owner here, after all stop
// callbacks have returned.
func (r *Runtime) finishStop() {
	if r == nil {
		return
	}
	if r.life.endStop() {
		// Stop may be running from a scheduler/provider callback. Its join
		// context can include that callback, so the callback cannot own the
		// continuation or wait for closeOwned itself.
		goroutine.Go(r.Context(), "runtime.Runtime.finishStop", func() { r.closeOwned() })
	}
}

// Close has one owner: the first caller runs Stop, joins OnCloseWait hooks, and
// resets owned state. Calls arriving while Stop is active record a close
// request and return so an OnClose hook can safely reenter Close. Calls from
// an active callback lease also return; Join waits for the owner to finish.
func (r *Runtime) Close() {
	if r == nil {
		return
	}
	action, done := r.life.beginClose()
	switch action {
	case closeRunSync:
		r.closeOwned()
	case closeRunAsync:
		// Publish cancellation before returning to a callback. The callback
		// lease keeps reset in closeOwned until the callback has unwound.
		r.Stop()
		goroutine.Go(r.Context(), "runtime.Runtime.Close", func() { r.closeOwned() })
	case closeAwait:
		if done != nil {
			<-done
		}
	}
}

// Shutdown is Close followed by Join: it returns once every owned component
// has stopped. It is the single teardown call for composed runtimes.
func (r *Runtime) Shutdown() {
	r.Close()
	r.Join()
}

// Join waits for a requested Close to finish. It is a no-op before Close starts
// and during an unrequested synchronous stop phase. Stop-hook owner callbacks
// must not call Join: a requested close can only finish after the callback
// returns, so doing so would wait on the caller itself.
func (r *Runtime) Join() {
	if r == nil {
		return
	}
	if done := r.life.joinDone(); done != nil {
		<-done
	}
}

func (r *Runtime) closeOwned() {
	defer r.finishClose()

	// Stop scheduler admission before canceling domain components. Stop runs the
	// Core hooks synchronously and preserves their registration order.
	r.Stop()
	r.life.waitStop()
	drained := r.life.beginJoin()
	if r.Core != nil {
		r.Core.JoinExit(drained)
	}
	r.life.endJoin()
	// Provider joins normally cover the callback source, but keep the lease
	// barrier here so every callback source obeys the same reset-before-return
	// invariant.
	r.life.callbackWait.Wait()
	if r.Market != nil {
		r.Market.Reset()
	}
	if r.Symbols != nil && !r.symbolsShared.Load() {
		r.Symbols.Reset()
	}
	if r.Batch != nil {
		r.Batch.Reset()
	}
	if r.Strategies != nil {
		r.Strategies.Reset()
	}
	if r.Orders != nil {
		r.Orders.Reset()
	}
	if r.Trading != nil {
		r.Trading.Reset()
	}
	r.Catalog = nil
	if r.Core != nil {
		r.Core.Close()
	}
}

func (r *Runtime) stopScheduler() {
	if r == nil || r.Cron == nil || r.schedulerBorrowed || !r.life.beginSchedulerStop() {
		return
	}
	r.life.endSchedulerStop(r.Cron.Stop())
}

func (r *Runtime) finishClose() {
	if !r.life.finish() {
		return
	}
	if process := r.Process; process != nil {
		process.unregisterRuntime(r)
		process.releaseSchedulerClaim(r.schedulerClaim)
	}
	r.schedulerClaim = nil
}

// KillSwitch is the kill switch every Runtime of the Process carries.
func (p *Process) KillSwitch() *core.KillSwitch { return p.kill }
