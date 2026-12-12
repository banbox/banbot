package runtime

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/sched"
	"github.com/banbox/banbot/series"

	"github.com/banbox/bntp"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rpc"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// defaultSymbolVenue is the venue bare symbols resolve on: the data venue every market of the set reads from.
// Markets that read different venues have no common default, so it is "" and a bare symbol must be resolved
// through its market (Catalog.BindMarkets) or named with its venue; nothing silently picks the first market.
func defaultSymbolVenue(markets *exg.Markets) string {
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

type closePhase uint8

const (
	closeOpen closePhase = iota
	closeStopping
	closeWaiting
	closeResetting
	closeClosed
)

// Process owns construction state and explicitly borrowed account services.
// Runtime data remains independent unless a shared service is requested.
type Process struct {
	schedulerInitMu sync.Mutex
	nextID          atomic.Uint64
	// scripts is the script wiring every Runtime of the process hands to its strat.State.
	scripts atomic.Pointer[strat.ScriptHost]

	runtimeMu           sync.Mutex
	runtimes            []*Runtime
	runtimeConstructing int
	runtimeCond         *sync.Cond
	registered          bool
	closed              bool
	closeDone           chan struct{}
	closeErr            error
	accountOwners       execution.AccountRegistry
	hasAccountOwners    bool
	sharedAccountMu     sync.Mutex
	sharedAccounts      map[execution.AccountKey]*execution.SharedAccount
	legacySenders       map[string]*legacySenderBinding

	symbolAllocatorMu sync.Mutex
	symbolAllocators  map[string]*orm.SIDAllocator
	sidRegistryMu     sync.Mutex
	sidRegistries     map[string]*orm.SymbolSIDRegistry
	schedulerMu       sync.Mutex
	schedulerClaims   []*schedulerClaim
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

// activeProcesses is a low-frequency lifecycle registry used by process
// signal handling. It contains Process owners with active runtimes or retained
// account services; dependencies remain owned by the Process itself.
var activeProcesses = struct {
	sync.Mutex
	items map[*Process]struct{}
}{items: make(map[*Process]struct{})}

func registerActiveProcess(process *Process) {
	if process == nil {
		return
	}
	activeProcesses.Lock()
	activeProcesses.items[process] = struct{}{}
	activeProcesses.Unlock()
}

func unregisterActiveProcess(process *Process) {
	if process == nil {
		return
	}
	activeProcesses.Lock()
	delete(activeProcesses.items, process)
	activeProcesses.Unlock()
}

// StopProcesses publishes cancellation to every active Process. The snapshot
// keeps registry locking out of Runtime stop hooks and preserves isolation
// between Runtime instances.
func StopProcesses() {
	activeProcesses.Lock()
	processes := make([]*Process, 0, len(activeProcesses.items))
	for process := range activeProcesses.items {
		processes = append(processes, process)
	}
	activeProcesses.Unlock()
	for _, process := range processes {
		process.Stop()
	}
}

// StopAndWaitProcesses publishes cancellation and waits for every active
// process owner to finish its Runtime cleanup. Callers use this at process
// shutdown; ordinary cancellation should continue to use StopProcesses when
// the caller owns the subsequent Close/Join boundary.
func StopAndWaitProcesses() {
	activeProcesses.Lock()
	processes := make([]*Process, 0, len(activeProcesses.items))
	for process := range activeProcesses.items {
		processes = append(processes, process)
	}
	activeProcesses.Unlock()
	for _, process := range processes {
		process.Stop()
		process.Close()
	}
}

// SetScriptHost sets the script wiring ("js:" strategies, ctx.notify, trade authorization) that Runtimes created
// afterwards attach to their strategy state. A nil host leaves them without scripts.
func (p *Process) SetScriptHost(h *strat.ScriptHost) {
	if p != nil {
		p.scripts.Store(h)
	}
}

func NewProcess() *Process {
	process := &Process{
		symbolAllocators: make(map[string]*orm.SIDAllocator),
		sidRegistries:    make(map[string]*orm.SymbolSIDRegistry),
	}
	process.runtimeCond = sync.NewCond(&process.runtimeMu)
	return process
}

// runtimeExecutionAccounts selects and clones the mutable account state once
// at the Runtime composition root. Downstream packages receive this owned map
// directly and never infer it from an immutable config snapshot.
func runtimeExecutionAccounts(prod bool, accounts map[string]*config.AccountConfig, defaultAccount string) map[string]*config.AccountConfig {
	if prod {
		return config.CloneAccountConfigsForRuntime(accounts)
	}
	if defaultAccount == "" {
		defaultAccount = "default"
	}
	if len(accounts) == 0 {
		return map[string]*config.AccountConfig{defaultAccount: {}}
	}
	if account := accounts[defaultAccount]; account != nil && !account.NoTrade {
		return config.CloneAccountConfigsForRuntime(map[string]*config.AccountConfig{defaultAccount: account})
	}
	names := make([]string, 0, len(accounts))
	for name, account := range accounts {
		// no_trade accounts never carry orders (legacy: they go to BakAccounts and a blank default account is used)
		if account != nil && !account.NoTrade {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	if len(names) == 0 {
		return map[string]*config.AccountConfig{defaultAccount: {}}
	}
	return config.CloneAccountConfigsForRuntime(map[string]*config.AccountConfig{defaultAccount: accounts[names[0]]})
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

func (p *Process) initSIDRegistry(url string, autoCreate bool) (*orm.SymbolSIDRegistry, error) {
	registry, _, err := p.initSIDRegistryOwned(url, autoCreate)
	return registry, err
}

// initSIDRegistryOwned is the construction-boundary variant of
// initSIDRegistry. The created flag lets NewRuntime roll back a registry that
// was allocated for a failed construction, while keeping shared registries
// alive for sibling runtimes.
func (p *Process) initSIDRegistryOwned(url string, autoCreate bool) (*orm.SymbolSIDRegistry, bool, error) {
	if p == nil || strings.TrimSpace(url) == "" {
		return nil, false, nil
	}
	url = strings.TrimSpace(url)
	p.sidRegistryMu.Lock()
	defer p.sidRegistryMu.Unlock()
	if p.sidRegistries == nil {
		p.sidRegistries = make(map[string]*orm.SymbolSIDRegistry)
	}
	if registry := p.sidRegistries[url]; registry != nil {
		if registry.AutoCreate() != autoCreate {
			return nil, false, fmt.Errorf("runtime: SID registry %q already uses auto-create=%t, requested %t", url, registry.AutoCreate(), autoCreate)
		}
		return registry, false, nil
	}
	registry, err := orm.NewSymbolSIDRegistry(url, autoCreate)
	if err != nil {
		return nil, false, err
	}
	p.sidRegistries[url] = registry
	return registry, true, nil
}

func (p *Process) initSymbolAllocator(namespace, dataDir string, registry *orm.SymbolSIDRegistry) (*orm.SIDAllocator, error) {
	if p == nil {
		return nil, fmt.Errorf("runtime: nil Process")
	}
	p.symbolAllocatorMu.Lock()
	defer p.symbolAllocatorMu.Unlock()
	if p.symbolAllocators == nil {
		p.symbolAllocators = make(map[string]*orm.SIDAllocator)
	}
	allocator := p.symbolAllocators[namespace]
	if allocator == nil {
		allocator = orm.NewSIDAllocatorForStorageWithRegistry(namespace, dataDir, registry)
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
func (p *Process) releaseFailedRuntimeDependencies(namespace string, allocator *orm.SIDAllocator,
	registryURL string, registry *orm.SymbolSIDRegistry) {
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
	registries := make([]*orm.SymbolSIDRegistry, 0, len(p.sidRegistries))
	for _, registry := range p.sidRegistries {
		registries = append(registries, registry)
	}
	p.sidRegistries = make(map[string]*orm.SymbolSIDRegistry)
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
	LegacyExecution *LegacyExecutionOptions
	// AccountOwnerKey opts into the P0 local owner foundation. Until the P4
	// trading bridge exists, only Other mode without an exchange is admitted.
	AccountOwnerKey *execution.AccountKey
	// SharedExecution installs one process-owned ledger/executor/adapter for
	// AccountOwnerKey. The legacy trading paths remain fenced until their bridge
	// has completed its capability and migration checks.
	SharedExecution *execution.SharedExecutionOptions
	// SharedMarketData explicitly permits an exchange for realtime market-data
	// ingestion in Other mode. It does not install legacy trading managers.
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
	SourcePlanOptions data.SubscriptionPlanOptions
	DataDir           string
	StrategyDir       string
	// StorageNamespace explicitly distinguishes allocator ownership. When empty,
	// allocator ownership is derived from canonical database identity; DataDir
	// remains a recovery root and must not split allocators for the same DB.
	StorageNamespace string
	Storage          *orm.Storage
	// Markets are the runtime's markets (exg.NewMarkets, or exg.MarketsOf for an existing venue session): the
	// venue sessions are created by the caller, shared between the markets that use them, and stay owned by
	// the caller. nil = a venue-free runtime (non-symbol capabilities only).
	Markets         *exg.Markets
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
	Catalog           *data.DataSourceCatalog
	Dump              *orm.DumpSink
	// SharedSymbols derives the runtime from an instrument catalog that is already synced (Runtime.Fork, the
	// session sync cache): the runtime uses it instead of building its own, SyncMarkets skips the instrument
	// sync, and closing the runtime leaves the catalog untouched. The catalog must be bound to the same Markets
	// and Storage.
	SharedSymbols *orm.Catalog
	// KeepSymbols makes the runtime leave its catalog intact on close, for a catalog the caller reuses
	// (SharedSymbols of later runtimes).
	KeepSymbols bool
}

// Runtime is the typed composition root for the first migration slice. The
// remaining domain managers will be added here as they leave their legacy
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
	Batch      *strat.BatchState
	Strategies *strat.State
	// Accounts is the mutable execution account state shared by Trader, Wallet,
	// and Strategy for this Runtime. Config remains an immutable snapshot.
	Accounts          map[string]*config.AccountConfig
	defaultAccount    string
	accountsMu        sync.RWMutex
	Orders            *ormo.OrderState
	Trading           *biz.TradingState
	Cron              sched.Scheduler
	Notifications     *rpc.Session
	Catalog           *data.DataSourceCatalog
	sourcePlanOptions data.SubscriptionPlanOptions
	// pairsFromConfig: the active pairs are the configuration's `pairs` (re-published after SyncMarkets resolved
	// them), not an explicit Options.Pairs list.
	pairsFromConfig bool
	// initialPairs are the pair names the runtime was constructed with (Options.Pairs, or the configuration's `pairs`);
	// they are published as instrument ids once the catalog can resolve them (publishInitialPairs).
	initialPairs       []string
	Dump               *orm.DumpSink
	schedulerClaim     *schedulerClaim
	schedulerBorrowed  bool
	accountOwner       *execution.AccountHandle
	sharedExecution    *execution.SharedAccountBorrow
	sharedMarketData   bool
	hubMarketData      bool
	sharedOrderBridge  *biz.SharedOrderBridgeConfig
	hubOrderBridge     *biz.HubOrderBridgeConfig
	factorLegacyTrader *biz.Trader
	factorLegacySubs   []*series.DataSub
	factorDashboard    atomic.Pointer[FactorLiveSubscription]
	// symbolsShared: the catalog is owned beyond this runtime (a Fork source or derived runtime, a cached
	// catalog); closing the runtime must not reset it. symbolsSynced: the instrument sync already ran for it.
	symbolsShared atomic.Bool
	symbolsSynced bool
	// built are the options the runtime was constructed with; Fork derives from them.
	built Options

	closeMu           sync.Mutex
	closeDone         chan struct{}
	closeWaiters      []func()
	closeWaitNotify   chan struct{}
	schedulerStop     context.Context
	schedulerStopping bool
	schedulerStopped  bool
	stopDone          chan struct{}
	closePhase        closePhase
	stopActive        bool
	closeRequested    bool
	activeCallbacks   atomic.Int64
	callbackWait      sync.WaitGroup
}

func (p *Process) NewRuntime(opts Options) (*Runtime, error) {
	if p == nil {
		return nil, fmt.Errorf("runtime: nil Process")
	}
	if err := p.beginRuntimeConstruction(); err != nil {
		return nil, err
	}
	var sidRegistryURL string
	var sidRegistry *orm.SymbolSIDRegistry
	var allocator *orm.SIDAllocator
	var allocatorNamespace string
	var schedulerClaim *schedulerClaim
	schedulerClaimReleased := false
	constructed := false
	defer func() {
		p.finishRuntimeConstruction()
		if !constructed {
			// Wait for sibling constructors before deciding whether shared state is
			// still referenced. This also lets the final failed constructor clean
			// up resources created by an earlier failed sibling.
			p.waitForRuntimeConstructions()
			p.releaseFailedRuntimeDependencies(allocatorNamespace, allocator, sidRegistryURL, sidRegistry)
			if schedulerClaim != nil && !schedulerClaimReleased {
				p.releaseSchedulerClaim(schedulerClaim)
			}
		}
	}()

	runtimeOrdinal := p.nextID.Add(1)
	if opts.DisplayLocation == nil {
		location, err := opts.Config.ResolveDisplayLocation("")
		if err != nil {
			return nil, err
		}
		opts.DisplayLocation = location
	}
	snapshot := config.NewSnapshotWithDirs(opts.Config, opts.DataDir, opts.StrategyDir, opts.DisplayLocation)
	snapshotConfig := snapshot.View()
	if snapshotConfig != nil {
		if opts.Env == "" {
			opts.Env = snapshotConfig.Env
		}
		if opts.ConcurNum <= 0 && snapshotConfig.ConcurNum > 0 {
			opts.ConcurNum = snapshotConfig.ConcurNum
		}
	}
	hasMarkets := opts.Markets.Len() > 0
	if opts.HubOrderBridge != nil && opts.HubOrderBridge.LocalAccount {
		// The only SharedExecution + HubOrderBridge composition: an embedded
		// production robot whose Hub is an in-process port onto the very account
		// this runtime borrows (biz.HubOrderMgr over execution.EmbeddedHub). Nothing else may differ.
		bridge := opts.HubOrderBridge
		if opts.SharedExecution == nil || opts.AccountOwnerKey == nil || *opts.AccountOwnerKey != bridge.Account || opts.SharedOrderBridge != nil || opts.LegacyExecution != nil || opts.HubMarketData || !opts.SharedMarketData || opts.Env != core.RunEnvProd || opts.Mode != core.RunModeLive {
			return nil, fmt.Errorf("runtime: local-account Hub bridge requires one production runtime borrowing the bridged account")
		}
		if err := bridge.Validate(); err != nil {
			return nil, err
		}
	} else if opts.HubOrderBridge != nil {
		if opts.SharedExecution != nil || opts.SharedOrderBridge != nil || opts.LegacyExecution != nil || opts.AccountOwnerKey != nil || opts.SharedMarketData || (opts.Env != core.RunEnvProd && opts.Env != core.RunEnvDryRun) || opts.Mode != core.RunModeLive && opts.Mode != core.RunModeData {
			return nil, fmt.Errorf("runtime: Hub bridge requires live/dry-run remote execution without local owner")
		}
		if err := opts.HubOrderBridge.Validate(); err != nil {
			return nil, err
		}
	}
	if opts.HubMarketData && (!hasMarkets || opts.SharedExecution != nil || opts.SharedOrderBridge != nil || opts.LegacyExecution != nil || opts.AccountOwnerKey != nil || opts.SharedMarketData || (opts.Env != core.RunEnvProd && opts.Env != core.RunEnvDryRun) || (opts.Mode != core.RunModeLive && opts.Mode != core.RunModeData)) {
		return nil, fmt.Errorf("runtime: Hub public market data requires remote live/dry-run composition without local execution")
	}
	if opts.SharedExecution != nil && opts.AccountOwnerKey == nil {
		return nil, fmt.Errorf("runtime: shared execution requires AccountOwnerKey")
	}
	if opts.LegacyExecution != nil {
		if opts.SharedExecution != nil || opts.AccountOwnerKey != nil || !hasMarkets || opts.Env != core.RunEnvProd || opts.Mode != core.RunModeLive && opts.Mode != core.RunModeOther {
			return nil, fmt.Errorf("runtime: legacy execution requires one production TS exchange and no shared ledger")
		}
		if err := opts.LegacyExecution.Validate(); err != nil {
			return nil, err
		}
	}
	if opts.SharedExecution != nil {
		if err := opts.SharedExecution.Validate(); err != nil {
			return nil, err
		}
	}
	if opts.SharedMarketData && opts.SharedExecution == nil {
		return nil, fmt.Errorf("runtime: shared market data requires shared execution composition")
	}
	if opts.SharedOrderBridge != nil {
		if opts.SharedExecution == nil {
			return nil, fmt.Errorf("runtime: shared legacy bridge requires shared execution")
		}
		// biz.SharedOrderMgr is the backtest order manager. Live and dry-run
		// accounts trade through biz.HubOrderMgr (HubOrderBridge).
		if opts.Mode != core.RunModeBackTest {
			return nil, fmt.Errorf("runtime: shared legacy bridge (SharedOrderMgr) is backtest-only; live accounts use a Hub order bridge")
		}
		if err := opts.SharedOrderBridge.Validate(); err != nil {
			return nil, err
		}
	}
	if opts.AccountOwnerKey != nil {
		if err := opts.AccountOwnerKey.Validate(); err != nil {
			return nil, err
		}
		if (hasMarkets && !opts.SharedMarketData && opts.SharedOrderBridge == nil) || (opts.Mode != "" && opts.Mode != core.RunModeOther && !(opts.SharedMarketData && opts.Mode == core.RunModeLive) && opts.SharedOrderBridge == nil) || (opts.Env == core.RunEnvProd && (opts.SharedExecution == nil || !opts.SharedExecution.AuthoritativeSnapshot || (!opts.SharedMarketData && opts.SharedOrderBridge == nil))) {
			return nil, fmt.Errorf("runtime: account owner foundation supports non-trading composition only; shared trading bridge is not installed")
		}
	}
	if err := validateRuntimeMarkets(opts.Markets); err != nil {
		return nil, err
	}
	// Keep venue-free runtimes usable for non-symbol capabilities: their catalog resolves bare symbols on a
	// venue no exchange has. A runtime with markets resolves symbols through them (Catalog.BindMarkets).
	symbolExchange := unconfiguredIdentity
	if hasMarkets {
		symbolExchange = defaultSymbolVenue(opts.Markets)
	}
	catalog := opts.Catalog
	if catalog == nil {
		catalog = data.NewDataSourceCatalog()
	}
	if snapshotConfig != nil && snapshotConfig.Database != nil {
		dbCfg := snapshotConfig.Database
		if strings.TrimSpace(dbCfg.Url) != "" {
			if opts.Storage == nil {
				return nil, fmt.Errorf("runtime: storage is required when database configuration is provided")
			}
			if err := opts.Storage.ValidateConfig(dbCfg, snapshot.DataDir); err != nil {
				return nil, fmt.Errorf("runtime: storage/database mismatch: %w", err)
			}
		}
	}
	schedulerLang := opts.SchedulerLang
	if schedulerLang == "" && snapshotConfig != nil {
		schedulerLang = snapshotConfig.NTPLangCode
	}
	scheduler := opts.Scheduler
	id := opts.ID
	if id == "" {
		id = fmt.Sprintf("runtime-%d", runtimeOrdinal)
	}
	storageNamespace := runtimeStorageNamespace(opts, snapshot)
	if opts.Storage != nil {
		if opts.Storage.Identity() == "" {
			return nil, fmt.Errorf("runtime: storage identity is required")
		}
		if requested := strings.TrimSpace(opts.StorageNamespace); requested != "" {
			// Explicit namespaces are stored with an internal prefix so they do
			// not collide with canonical database identities. Accept either the
			// caller's fully-qualified identity or its short option spelling.
			storageIdentity := opts.Storage.Identity()
			if storageIdentity != requested && storageIdentity != "explicit:"+requested {
				return nil, fmt.Errorf("runtime: allocator namespace does not match supplied storage")
			}
		}
		storageNamespace = opts.Storage.Identity()
	}
	if storageNamespace == "" {
		// No storage identity means this runtime has no safe sharing boundary.
		// Keep its allocator private instead of merging it into a literal default.
		storageNamespace = fmt.Sprintf("runtime:%d", runtimeOrdinal)
	}
	allocatorNamespace = storageNamespace
	if snapshotConfig != nil && snapshotConfig.Database != nil {
		var registryErr error
		sidRegistryURL = strings.TrimSpace(snapshotConfig.Database.SIDRegistryURL)
		sidRegistry, _, registryErr = p.initSIDRegistryOwned(sidRegistryURL, snapshotConfig.Database.AutoCreate)
		if registryErr != nil {
			return nil, fmt.Errorf("runtime: initialize SID registry: %w", registryErr)
		}
	}
	activePairs := opts.Pairs
	pairsFromConfig := activePairs == nil
	if pairsFromConfig && snapshotConfig != nil {
		// names as written in the configuration; SyncMarkets replaces them by canonical symbols
		activePairs = snapshotConfig.Pairs
	}
	activePairs = slices.Clone(activePairs)
	if sole := soleMarket(opts.Markets); sole != nil && !pairsFromConfig {
		// Explicit runtime pairs are canonical symbols. The exchange metadata parser expects raw exchange
		// IDs, so use the runtime-aware resolver at this boundary instead of mapping canonical symbols a
		// second time. With several markets the venue of a pair is known once the catalog is synced
		// (SyncMarkets validates there).
		for _, pair := range activePairs {
			if _, err := exg.ResolveRuntimePriceSymbol(sole.DataExchange(), pair); err != nil {
				return nil, fmt.Errorf("runtime: validate configured symbols: %w", err)
			}
		}
	}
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
	coreState, err := core.NewState(opts.Context, coreOpts...)
	if err != nil {
		return nil, err
	}
	clock := btime.NewClockState(coreState.IsBacktest(), snapshot.Location())
	if opts.StartAt != 0 {
		clock.SetTimeMS(opts.StartAt)
	}
	closeCoreOnError := func(err error) (*Runtime, error) {
		coreState.Close()
		return nil, err
	}
	var allocatorErr error
	allocator, allocatorErr = p.initSymbolAllocator(storageNamespace, opts.DataDir, sidRegistry)
	if allocatorErr != nil {
		return closeCoreOnError(allocatorErr)
	}
	symbols := opts.SharedSymbols
	if symbols == nil {
		symbols = orm.NewCatalogWithAllocatorForVenue(allocator, symbolExchange)
		if hasMarkets {
			// sid -> Instrument -> MarketCtx; the rule profile of an instrument is its market's profile
			symbols.BindMarkets(opts.Markets)
		}
		if err := symbols.BindStorage(opts.Storage); err != nil {
			return closeCoreOnError(fmt.Errorf("runtime: bind storage: %w", err))
		}
		if opts.DataDir != "" {
			if err := orm.BindExSymbolRecoveryDir(symbols, opts.DataDir); err != nil {
				return closeCoreOnError(fmt.Errorf("runtime: bind symbol recovery directory: %w", err))
			}
		}
	}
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
	schedulerClaim, allocatorErr = p.claimScheduler(scheduler, opts.SchedulerBorrowed)
	if allocatorErr != nil {
		return closeCoreOnError(allocatorErr)
	}
	configuredAccounts := map[string]*config.AccountConfig(nil)
	if opts.Config != nil {
		configuredAccounts = opts.Config.Accounts
	} else if snapshotConfig != nil {
		configuredAccounts = snapshotConfig.Accounts
	}
	// Only live runs bind real accounts (legacy EnvReal = live && env != dry_run). A backtest/data run
	// from a config with env: prod must not require a tradable account.
	prod := opts.Env == core.RunEnvProd && opts.Mode != core.RunModeBackTest
	defaultAccount := runtimeDefaultAccount(prod, configuredAccounts)
	if opts.AccountOwnerKey != nil {
		defaultAccount = opts.AccountOwnerKey.Account
	}
	runtimeAccounts := runtimeExecutionAccounts(prod, configuredAccounts, defaultAccount)
	market := marketstate.NewMarketState()
	market.Prices.SetParityCurrencies(snapshotConfig.ParityCurrencies()...)
	strategies := strat.NewState()
	strategies.SetScriptHost(p.scripts.Load())
	runtime := &Runtime{
		sourcePlanOptions: opts.SourcePlanOptions,
		Process:           p,
		ID:                id,
		Env: &rtenv.Env{
			Core: coreState, Config: snapshot, Clock: clock, Symbols: symbols,
			Storage: opts.Storage, Markets: opts.Markets,
		},
		Market:            market,
		Batch:             strat.NewBatchState(),
		Strategies:        strategies,
		Accounts:          runtimeAccounts,
		defaultAccount:    defaultAccount,
		Orders:            ormo.NewOrderState(),
		Trading:           biz.NewTradingState(),
		Cron:              scheduler,
		pairsFromConfig:   pairsFromConfig,
		initialPairs:      activePairs,
		Catalog:           catalog,
		Dump:              opts.Dump,
		schedulerClaim:    schedulerClaim,
		schedulerBorrowed: opts.SchedulerBorrowed,
		closeDone:         make(chan struct{}),
		symbolsSynced:     opts.SharedSymbols != nil,
		built:             opts,
	}
	runtime.symbolsShared.Store(opts.SharedSymbols != nil || opts.KeepSymbols)
	runtime.Orders.SetLive(coreState.IsLive())
	runtime.publishInitialPairs()
	if opts.LegacyExecution != nil {
		// The legacy sender fences every trading venue session of the markets for this runtime only: each account
		// writes through the session of its own broker.
		view, wrappers, finishBinding, acquireErr := p.bindLegacyVenues(runtime, opts.Markets, *opts.LegacyExecution)
		if acquireErr != nil {
			runtime.Close()
			runtime.Join()
			schedulerClaimReleased = true
			return nil, acquireErr
		}
		// this runtime's own view of the markets, with the fenced sessions in place of the shared ones
		runtime.Env = runtime.Env.With(func(e *rtenv.Env) { e.Markets = view })
		runtime.Core.SetMarkets(runtime.Markets.Refs())
		symbols.BindMarkets(runtime.Markets)
		for _, wrapped := range wrappers {
			runtime.OnClose(wrapped.Stop)
			runtime.OnCloseWait(wrapped.Join)
		}
		defer func() { finishBinding(constructed) }()
	}
	if opts.HubOrderBridge != nil {
		runtime.hubOrderBridge = opts.HubOrderBridge
		bridge := opts.HubOrderBridge.Bridge
		runtime.sharedOrderBridge = &bridge
	}
	runtime.hubMarketData = opts.HubMarketData
	if opts.AccountOwnerKey != nil {
		var acquireErr error
		runtime.accountOwner, acquireErr = p.accountOwners.Acquire(*opts.AccountOwnerKey)
		if acquireErr != nil {
			runtime.Close()
			runtime.Join()
			schedulerClaimReleased = true
			return nil, acquireErr
		}
		runtime.OnClose(runtime.accountOwner.Release)
		if opts.SharedExecution != nil {
			if opts.SharedExecution.Calendars == nil && symbols != nil {
				// the account counts the settlement date of a bond trade by the runtime's calendars
				opts.SharedExecution.Calendars = symbols.Calendars().ByID
			}
			runtime.sharedExecution, acquireErr = p.acquireSharedAccount(*opts.AccountOwnerKey, *opts.SharedExecution)
			if acquireErr != nil {
				runtime.Close()
				runtime.Join()
				schedulerClaimReleased = true
				return nil, acquireErr
			}
			runtime.OnClose(runtime.sharedExecution.Release)
			runtime.sharedMarketData = opts.SharedMarketData
			// A local-account Hub bridge keeps the bridge copy installed above (jobs,
			// risk policy and quotes below use it); no SharedOrderBridge exists then.
			if opts.HubOrderBridge == nil || !opts.HubOrderBridge.LocalAccount {
				runtime.sharedOrderBridge = opts.SharedOrderBridge
			}
			if bridge := runtime.sharedOrderBridge; bridge != nil {
				risk := bridge.Risk
				risk.StrategyGrossLimits = maps.Clone(bridge.Risk.StrategyGrossLimits)
				known := map[execution.StrategyID]bool{}
				for _, binding := range bridge.Strategies {
					known[binding.ID] = true
				}
				for id := range risk.StrategyGrossLimits {
					if !known[id] {
						delete(risk.StrategyGrossLimits, id)
					}
				}
				acquireErr = runtime.sharedExecution.RegisterRiskPolicy("shared-risk-v1", risk)
				if acquireErr == nil {
					instruments := make([]execution.Instrument, 0, len(bridge.Instruments))
					for _, instrument := range bridge.Instruments {
						instruments = append(instruments, instrument)
					}
					acquireErr = runtime.sharedExecution.RegisterAccountQuotes(instruments, func(ctx context.Context, id string, now int64) (execution.VisibleQuote, error) {
						if bridge.QuoteContext != nil {
							return bridge.QuoteContext(ctx, id, now)
						}
						return bridge.Quote(id, now)
					}, runtime.Clock.TimeMS)
				}
				if acquireErr != nil {
					runtime.Close()
					runtime.Join()
					schedulerClaimReleased = true
					return nil, acquireErr
				}
			}
		}
	}
	if bindErr := biz.BindRuntimeDeps(runtime.BizDeps()); bindErr != nil {
		runtime.Close()
		runtime.Join()
		schedulerClaimReleased = true
		return nil, fmt.Errorf("runtime: bind dependencies: %w", bindErr)
	}
	if runtime.Catalog != nil {
		runtime.Catalog.BindRuntimeDeps(runtime.DataDeps())
	}
	runtime.Notifications = newNotificationSession(runtime.BizDeps())
	runtime.OnClose(runtime.Notifications.Stop)
	runtime.OnCloseWait(runtime.Notifications.Join)

	p.runtimeMu.Lock()
	if p.closed {
		p.runtimeMu.Unlock()
		runtime.Close()
		runtime.Join()
		schedulerClaimReleased = true
		return nil, fmt.Errorf("runtime: process is closed")
	}
	if !p.registered {
		p.registered = true
		registerActiveProcess(p)
	}
	p.runtimes = append(p.runtimes, runtime)
	p.hasAccountOwners = p.hasAccountOwners || runtime.accountOwner != nil || opts.LegacyExecution != nil
	p.runtimeMu.Unlock()
	constructed = true
	return runtime, nil
}

// validateRuntimeMarkets rejects markets whose venue session cannot prove its identity: an adapter without
// an id would pair instruments and routing metadata with another venue.
func validateRuntimeMarkets(markets *exg.Markets) error {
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
func soleMarket(markets *exg.Markets) *exg.MarketCtx {
	if markets.Len() == 1 {
		return markets.First()
	}
	return nil
}

func runtimeExchangeInfo(exchange banexg.BanExchange) (info *banexg.ExgInfo, err error) {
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

func runtimeStorageNamespace(opts Options, snapshot *config.Snapshot) string {
	if namespace := strings.TrimSpace(opts.StorageNamespace); namespace != "" {
		return "explicit:" + namespace
	}
	databaseIdentity := ""
	if snapshot != nil {
		cfg := snapshot.View()
		if cfg != nil && cfg.Database != nil {
			databaseIdentity = orm.CanonicalDatabaseIdentityForType(cfg.Database.Url, snapshot.DataDir, cfg.Database.DbType)
		}
	}
	if databaseIdentity != "" {
		return databaseIdentity
	}
	dataDir := strings.TrimSpace(opts.DataDir)
	if snapshot != nil && strings.TrimSpace(snapshot.DataDir) != "" {
		dataDir = strings.TrimSpace(snapshot.DataDir)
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
	bridge := r.sharedOrderBridge
	if r.hubOrderBridge != nil {
		bridge = nil
	}
	deps := &biz.RuntimeDeps{
		Env:               r.Env,
		Data:              r.DataDeps(),
		HubOrderBridge:    r.hubOrderBridge,
		SharedExecution:   r.sharedExecution,
		SharedOrderBridge: bridge,
		Market:            r.Market,
		Batch:             r.Batch,
		Strategies:        r.Strategies,
		Orders:            r.Orders,
		Trading:           r.Trading,
		Accounts:          r.Accounts,
		AccountsMu:        &r.accountsMu,
		Dump:              r.Dump,
		Scheduler:         r.Scheduler(),
		DefaultAccount:    r.defaultAccount,
		Catalog:           r.Catalog,
		Callbacks:         r,
		Forker:            r,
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
	return data.NewRuntimeDeps(r.Env, r.Market, r.Strategies, r.Catalog, r.Dump, r)
}

// AccountOwner returns this runtime's borrowed local service, or nil for the
// default legacy composition. It does not enable shared order managers.
func (r *Runtime) AccountOwner() *execution.AccountHandle {
	if r == nil {
		return nil
	}
	return r.accountOwner
}

// EnterCallback admits a callback that may call Runtime.Close. Close changes
// the phase before it waits for callbacks, so a callback closing its own
// runtime can request asynchronous close without waiting for itself.
func (r *Runtime) EnterCallback() bool {
	if r == nil {
		return false
	}
	r.closeMu.Lock()
	if r.closePhase != closeOpen || r.Core != nil && r.Core.Context().Err() != nil {
		r.closeMu.Unlock()
		return false
	}
	r.activeCallbacks.Add(1)
	r.callbackWait.Add(1)
	r.closeMu.Unlock()
	return true
}

// LeaveCallback releases a callback admitted by EnterCallback.
func (r *Runtime) LeaveCallback() {
	if r == nil {
		return
	}
	r.activeCallbacks.Add(-1)
	r.callbackWait.Done()
}

func (r *Runtime) Done() <-chan struct{} {
	if r == nil || r.Core == nil {
		return nil
	}
	return r.Core.Done()
}

// Scheduler returns the scheduler owned by this Runtime. Legacy callers keep
// using com.Cron; typed runners must schedule work on this instance.
func (r *Runtime) Scheduler() sched.Scheduler {
	if r == nil {
		return nil
	}
	return r.Cron
}

// OnClose registers a low-frequency lifecycle hook. Hooks run once after the
// runtime cancellation signal is published and before owned state is reset.
// A hook registered after shutdown runs immediately.
func (r *Runtime) OnClose(call func()) {
	if r == nil || r.Core == nil {
		return
	}
	r.Core.OnExit(call)
}

// OnCloseWait registers an owner-side join hook. Stop callbacks must remain
// non-blocking because they can be invoked by a worker callback; Close runs
// these hooks after cancellation and before resetting Runtime-owned state.
// A hook registered while waiting is tracked before reset; one registered after
// reset starts waits for Close to finish and then runs immediately.
func (r *Runtime) OnCloseWait(call func()) {
	if r == nil || call == nil {
		return
	}
	r.closeMu.Lock()
	switch r.closePhase {
	case closeOpen, closeStopping, closeWaiting:
		r.closeWaiters = append(r.closeWaiters, call)
		if r.closePhase == closeWaiting {
			if r.closeWaitNotify == nil {
				r.closeWaitNotify = make(chan struct{})
			}
			close(r.closeWaitNotify)
			r.closeWaitNotify = make(chan struct{})
		}
		r.closeMu.Unlock()
		return
	case closeResetting:
		done := r.closeDone
		r.closeMu.Unlock()
		if done != nil {
			<-done
		}
		call()
		return
	case closeClosed:
		r.closeMu.Unlock()
		call()
	default:
		r.closeMu.Unlock()
		call()
	}
}

// Stop publishes cancellation and runs OnClose hooks. It does not wait for
// OnCloseWait hooks or reset Runtime-owned state; Close owns that phase. Stop
// is non-blocking for a concurrent or recursive call while the owner is
// running the synchronous stop hooks.
func (r *Runtime) Stop() {
	if r == nil {
		return
	}
	r.closeMu.Lock()
	if r.stopActive {
		r.closeMu.Unlock()
		return
	}
	r.stopActive = true
	r.stopDone = make(chan struct{})
	r.closeMu.Unlock()
	defer r.finishStop()
	if r.sharedExecution != nil {
		r.sharedExecution.Stop()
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
	var takeClose bool
	r.closeMu.Lock()
	r.stopActive = false
	if done := r.stopDone; done != nil {
		close(done)
		r.stopDone = nil
	}
	if r.closeRequested {
		if r.closePhase == closeOpen {
			if r.closeDone == nil {
				r.closeDone = make(chan struct{})
			}
			r.closePhase = closeStopping
			takeClose = true
		}
	}
	r.closeMu.Unlock()
	if takeClose {
		// Stop may be running from a scheduler/provider callback. Its join
		// context can include that callback, so the callback cannot own the
		// continuation or wait for closeOwned itself.
		go r.closeOwned()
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
	r.closeMu.Lock()
	if r.stopActive {
		if r.closeDone == nil {
			r.closeDone = make(chan struct{})
		}
		r.closeRequested = true
		r.closeMu.Unlock()
		return
	}
	switch r.closePhase {
	case closeOpen:
		if r.closeDone == nil {
			r.closeDone = make(chan struct{})
		}
		r.closePhase = closeStopping
		async := r.activeCallbacks.Load() > 0
		r.closeMu.Unlock()
		if async {
			// Publish cancellation before returning to a callback. The callback
			// lease keeps reset in closeOwned until the callback has unwound.
			r.Stop()
			go r.closeOwned()
			return
		}
		r.closeOwned()
	case closeStopping:
		if r.activeCallbacks.Load() > 0 {
			r.closeMu.Unlock()
			return
		}
		// Reentrant calls from a stop callback are handled by the stopActive
		// branch above. Once Stop has released that flag, every other caller
		// must wait for the close owner to finish.
		done := r.closeDone
		r.closeMu.Unlock()
		if done != nil {
			<-done
		}
	case closeWaiting:
		if r.activeCallbacks.Load() > 0 {
			r.closeMu.Unlock()
			return
		}
		done := r.closeDone
		r.closeMu.Unlock()
		if done != nil {
			<-done
		}
	case closeResetting, closeClosed:
		if r.closePhase == closeResetting && r.activeCallbacks.Load() > 0 {
			r.closeMu.Unlock()
			return
		}
		done := r.closeDone
		r.closeMu.Unlock()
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
	r.closeMu.Lock()
	if r.closePhase == closeOpen && !r.closeRequested {
		r.closeMu.Unlock()
		return
	}
	done := r.closeDone
	r.closeMu.Unlock()
	if done != nil {
		<-done
	}
}

func (r *Runtime) closeOwned() {
	defer r.finishClose()

	// Stop scheduler admission before canceling domain components. Stop runs the
	// Core hooks synchronously and preserves their registration order.
	r.Stop()
	r.waitStop()

	r.closeMu.Lock()
	r.closePhase = closeWaiting
	if r.closeWaitNotify == nil {
		r.closeWaitNotify = make(chan struct{})
	}
	schedulerJoined := r.schedulerStop == nil
	r.closeMu.Unlock()
	for {
		r.closeMu.Lock()
		waiters := r.closeWaiters
		r.closeWaiters = nil
		r.closeMu.Unlock()
		for _, wait := range waiters {
			if wait != nil {
				wait()
			}
		}
		if len(waiters) > 0 {
			continue
		}

		r.closeMu.Lock()
		if len(r.closeWaiters) > 0 {
			r.closeMu.Unlock()
			continue
		}
		if schedulerJoined {
			r.closePhase = closeResetting
			r.closeMu.Unlock()
			break
		}
		stop := r.schedulerStop
		notify := r.closeWaitNotify
		r.closeMu.Unlock()

		select {
		case <-stop.Done():
			schedulerJoined = true
		case <-notify:
		}
	}
	// Provider joins normally cover the callback source, but keep the lease
	// barrier here so every callback source obeys the same reset-before-return
	// invariant.
	r.callbackWait.Wait()
	if r.Dump != nil {
		_ = r.Dump.Close()
	}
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

func (r *Runtime) waitStop() {
	if r == nil {
		return
	}
	r.closeMu.Lock()
	done := r.stopDone
	active := r.stopActive
	r.closeMu.Unlock()
	if active && done != nil {
		<-done
	}
}

func (r *Runtime) stopScheduler() {
	if r == nil || r.Cron == nil || r.schedulerBorrowed {
		return
	}
	r.closeMu.Lock()
	if r.schedulerStopped || r.schedulerStopping {
		r.closeMu.Unlock()
		return
	}
	r.schedulerStopping = true
	scheduler := r.Cron
	r.closeMu.Unlock()
	stop := scheduler.Stop()
	r.closeMu.Lock()
	r.schedulerStop = stop
	r.schedulerStopping = false
	r.schedulerStopped = true
	r.closeMu.Unlock()
}

func (r *Runtime) finishClose() {
	process := r.Process
	r.closeMu.Lock()
	if r.closePhase != closeClosed {
		if r.closeDone == nil {
			r.closeDone = make(chan struct{})
		}
		r.closeRequested = false
		r.closePhase = closeClosed
		close(r.closeDone)
		r.closeMu.Unlock()
		if process != nil {
			process.unregisterRuntime(r)
			process.releaseSchedulerClaim(r.schedulerClaim)
		}
		r.schedulerClaim = nil
		return
	}
	r.closeMu.Unlock()
}
