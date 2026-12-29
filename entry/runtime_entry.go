package entry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	exacct "github.com/banbox/banbot/execution/account"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/internal/startfail"
	rpc "github.com/banbox/banbot/notify/channel"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormDownload "github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/web"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type explicitEntrySession struct {
	// started: a robot of the run reached its trading loop (live_supervise.go).
	started atomic.Bool
	// root is the process owner the session belongs to; a session built without one gets a Root of its own
	// (sessionRoot).
	root        *Root
	rootOnce    sync.Once
	process     *runtime.Process
	runSpec     *config.Spec
	ctx         context.Context
	cancel      context.CancelFunc
	storage     *ormStorage.Storage
	netDisable  bool
	noLifecycle bool
	cpuProfile  bool
	memProfile  bool
	logOptions  config.LogOptions
	logLocation *time.Location
	logger      *zap.Logger
	closeLogger func()
	profileMu   sync.Mutex
	// marketsMu guards the venue sessions of the process: one exgmarket.Markets per (environment, account binding,
	// markets/venues/accounts configuration), shared by every runtime of this session that uses the same
	// configuration and closed with the session.
	marketsMu sync.Mutex
	markets   map[string]*exgmarket.Markets
	// pendingDone: the pending kline inserts of exited processes were recovered (once per session), under pendingMu.
	pendingMu   sync.Mutex
	pendingDone bool
	// symbols caches the synced instrument catalog of back-test and data runtimes by symbolsKey, so the runtimes
	// of one session after the first (trials, report and tool runs) do not sync the same markets again.
	symbols map[string]*ormCatalog.Catalog
	// brackets records the venue sessions whose leverage brackets are installed (once per session).
	brackets map[banexg.Venue]bool
	// live are the venue sessions of the execution compositions of the session (ensureVenues).
	live *exgmarket.Markets
	// newVenue replaces the venue constructor (exgmarket.MarketOptions.New); nil = the banexg registry.
	newVenue func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error)
	// hooks replace launch stages (test doubles of the Launcher); the zero value runs the real stages.
	hooks LaunchHooks
	// verifyGate holds the robots of a live run after their account check until every account passed (nil: a
	// robot launched on its own).
	verifyGate *verifyGate
	// dash is the dashboard API server shared by the robots of the live run (dashboardServer); dashAccounts are
	// the accounts the run serves.
	dashMu         sync.Mutex
	dash           *web.Server
	dashAccounts   []string
	profileStarted bool
	profileStop    func()
}

// sessionRoot is the session's Root, created on first use for a session assembled without one. The robots of one
// session start concurrently and must share it: it holds their kill switch and script host.
func (s *explicitEntrySession) sessionRoot() *Root {
	s.rootOnce.Do(func() {
		if s.root == nil {
			s.root = NewRoot()
		}
	})
	return s.root
}

func openExplicitEntrySession(p Process, commands ...string) (*explicitEntrySession, *config.Spec, *errs.Error) {
	spec, err := p.loadSpec()
	if err != nil {
		return nil, nil, err
	}
	return openExplicitEntrySessionFromSpec(p, spec, commands...)
}

func openExplicitEntrySessionFromSpec(p Process, spec *config.Spec, commands ...string) (*explicitEntrySession, *config.Spec, *errs.Error) {
	return openExplicitEntrySessionFromSpecContext(context.Background(), p, spec, commands...)
}

func openExplicitEntrySessionFromSpecContext(parent context.Context, p Process, spec *config.Spec, commands ...string) (*explicitEntrySession, *config.Spec, *errs.Error) {
	if parent == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "session context is required")
	}
	if err := parent.Err(); err != nil {
		return nil, nil, errs.New(core.ErrRunTime, err)
	}
	if spec == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "RunSpec is required")
	}
	snapshot, err := spec.ForRuntime()
	if err != nil {
		return nil, nil, err
	}
	cfg := snapshot.View()
	if cfg == nil || cfg.Database == nil {
		return nil, nil, errs.New(core.ErrBadConfig, config.NewIssue(config.CodeDatabaseRequired, "database", "database config is required"))
	}
	// Scripts (js: strategies, ScriptFilter) resolve from the shared registry
	// in every command: backtest, optimize, dev server and live.
	scripts, scriptErr := p.root().installScriptHost(snapshot.DataDir())
	if scriptErr != nil {
		return nil, nil, errs.New(core.ErrRunTime, scriptErr)
	}
	logOptions := runtimeLogOptions(p.Log, snapshot, commands...)
	logger, closeLogger, logErr := openEntryLogger(logOptions, snapshot.Location())
	if logErr != nil {
		return nil, nil, logErr
	}
	opened := false
	defer func() {
		if !opened {
			closeLogger()
		}
	}()
	ctx, cancel := context.WithCancel(parent)
	storage, err := ormStorage.OpenStorage(ctx, cfg.Database, snapshot.DataDir())
	if err != nil {
		cancel()
		return nil, nil, err
	}
	if storage, err = ensureSchemaGuarded(ctx, storage, cfg.Database, snapshot.DataDir()); err != nil {
		if storage != nil {
			storage.Close()
		}
		cancel()
		return nil, nil, err
	}
	opened = true
	process := p.root().NewProcess()
	scripts.attach(process)
	return &explicitEntrySession{
		root:        p.root(),
		process:     process,
		runSpec:     spec,
		ctx:         ctx,
		cancel:      cancel,
		storage:     storage,
		netDisable:  p.NetOff,
		noLifecycle: p.NoLifecycle,
		cpuProfile:  p.CPUProfile,
		memProfile:  p.MemProfile,
		logOptions:  logOptions,
		logLocation: snapshot.Location(),
		logger:      logger,
		closeLogger: closeLogger,
	}, snapshot, nil
}

// realAccounts is the account rule of a run: only a live production run binds the configured accounts under
// their own names; every other run trades all markets through the one paper account (runtime.NewRuntime applies
// the same rule to its account state).
func realAccounts(env, mode string) bool {
	return core.RealEnv(env) && mode != core.RunModeBackTest
}

// marketsFor returns the markets of a configuration: the venue sessions are created once per (venue id, options,
// environment) by exgmarket.NewMarkets and shared by the markets and by the runtimes of this session that use the same
// markets, venues and accounts. The session owns them (close).
func (s *explicitEntrySession) marketsFor(cfg *config.Config, mode string) (*exgmarket.Markets, *errs.Error) {
	if s == nil || cfg == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime session is not configured")
	}
	real := realAccounts(cfg.Env, mode)
	key := marketsKey(cfg, real, s.netDisable)
	s.marketsMu.Lock()
	defer s.marketsMu.Unlock()
	if markets := s.markets[key]; markets != nil {
		return markets, nil
	}
	env := cfg.Env
	if !real && env == core.RunEnvTest {
		// a back-test never touches the test network: it trades on paper like any other non-live run
		env = core.RunEnvDryRun
	}
	markets, err := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{Env: env, RealAccounts: real, NetDisable: s.netDisable, New: s.newVenue})
	if err != nil {
		return nil, err
	}
	if s.markets == nil {
		s.markets = make(map[string]*exgmarket.Markets)
	}
	s.markets[key] = markets
	return markets, nil
}

// offlineIfUnreachable loads the market tables a back-test of snapshot needs and, when a venue cannot serve one,
// turns the session offline so that the run resolves its instruments from the stored master, as the Web workbench
// does when it starts without the exchange. A table that loads stays on its venue session for the run.
func (s *explicitEntrySession) offlineIfUnreachable(snapshot *config.Spec) *errs.Error {
	if s.netDisable {
		return nil
	}
	markets, err := s.marketsFor(snapshot.View(), core.RunModeBackTest)
	if err != nil {
		return err
	}
	for _, market := range markets.List() {
		exchange := market.DataExchange()
		if exchange == nil || hasExplicitMarketSnapshot(snapshot, core.RunModeBackTest, exgvenue.VenueID(exchange)) {
			continue
		}
		if _, err := exchange.LoadMarkets(false, map[string]interface{}{banexg.ParamContext: s.ctx}); err != nil {
			if s.ctx.Err() != nil {
				return errs.New(core.ErrRunTime, s.ctx.Err())
			}
			s.logger.Warn("exchange unreachable, back-testing OFFLINE on the stored instrument master (no downloads)",
				zap.String("venue", exgvenue.VenueID(exchange)), zap.String("error", err.Short()))
			s.netDisable = true
			return nil
		}
	}
	return nil
}

// marketsKey fingerprints what decides the venue sessions of a configuration.
func marketsKey(cfg *config.Config, real, netDisable bool) string {
	sum := sha256.New()
	fmt.Fprintf(sum, "%s|%t|%t|", cfg.Env, real, netDisable)
	// encoding/json writes map keys in sorted order, so equal sections give equal bytes
	for _, section := range []any{cfg.Markets, cfg.Venues, cfg.Accounts} {
		raw, err := json.Marshal(section)
		if err != nil {
			// not comparable: never share
			return fmt.Sprintf("%p", cfg)
		}
		sum.Write(raw)
		sum.Write([]byte{0})
	}
	return hex.EncodeToString(sum.Sum(nil))
}

// syncRuntime is the start-up step of every entry path that built a runtime with markets (live robots,
// back-tests, optimisation, data download, tools, factor runs, Hub robots): Runtime.SyncMarkets (instrument sync
// and resolution of the configured instrument names), then the contract margin rules of the venues.
func (s *explicitEntrySession) syncRuntime(ctx context.Context, rt *runtime.Runtime) *errs.Error {
	if s == nil || rt == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime session is not configured")
	}
	if ctx == nil {
		ctx = rt.Context()
	}
	if _, err := rt.SyncMarkets(ctx); err != nil {
		return err
	}
	s.recoverPendingInserts(ctx, rt)
	s.marketsMu.Lock()
	defer s.marketsMu.Unlock()
	if s.brackets == nil {
		s.brackets = make(map[banexg.Venue]bool)
	}
	return initLeverageBrackets(rt.Markets, rt.Config, rt.Core.Mode().String(), s.netDisable, s.logger, s.brackets)
}

// recoverPendingInserts recovers the pending-insert markers that exited processes left in the kline storage
// (series.Store.UpdatePendingIns), once per session and only for a writable storage. A marker of a live process
// stays; a failure is logged and not fatal: the next download that meets the marker takes it over.
func (s *explicitEntrySession) recoverPendingInserts(ctx context.Context, rt *runtime.Runtime) {
	if s.storage.ReadOnly() || rt.Storage == nil {
		return
	}
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	if s.pendingDone {
		return
	}
	logger := s.logger
	if logger == nil {
		logger = zap.NewNop()
	}
	q, conn, err := rt.Storage.Conn(ctx)
	if err != nil {
		logger.Warn("recover pending kline inserts: no connection", zap.Error(err))
		return
	}
	defer conn.Release()
	q = ormCatalog.On(q).WithSeriesCatalog(rt.Symbols)
	if err = series.On(q).UpdatePendingIns(ctx); err != nil {
		logger.Warn("recover pending kline inserts failed", zap.Error(err))
		return
	}
	s.pendingDone = true
}

// initLeverageBrackets prepares the contract margin rules of every market's rule venue (its trading venue, else
// its data venue) once per venue session. A venue whose adapter has no leverage brackets, or whose session is
// not a contract session, is skipped. Offline replays and runs on a configured market snapshot use the adapter's
// deterministic defaults; networked runs first load the rules of the account bound to the venue. A live run with
// an account does not fall back to the defaults when that load fails (any error but missing credentials): the
// start fails, because the maintenance margin and liquidation distance of the account's own tiers decide the risk.
func initLeverageBrackets(markets *exgmarket.Markets, snapshot *config.Spec, mode string, netDisabled bool, logger *zap.Logger, done map[banexg.Venue]bool) *errs.Error {
	for _, market := range markets.List() {
		exchange := market.PaperExchange()
		if exchange == nil || done[exchange] {
			continue
		}
		info := exchange.Info()
		if info == nil || !exchange.IsContract(info.MarketType) {
			continue
		}
		capability, ok := exgvenue.Capability[banexg.LeverageBrackets](exchange)
		if !ok {
			continue
		}
		if done != nil {
			done[exchange] = true
		}
		account := ""
		if market.CanTrade() && len(market.Accounts) > 0 {
			account = market.Accounts[0]
		}
		if netDisabled || !market.CanTrade() || hasExplicitMarketSnapshot(snapshot, mode, exgvenue.VenueID(exchange)) {
			if err := exgvenue.InitLeverageBrackets(exchange); err != nil {
				return err
			}
			continue
		}
		err := capability.LoadLeverageBrackets(false, map[string]interface{}{banexg.ParamAccount: account})
		if err == nil {
			continue
		}
		if mode == core.RunModeLive && account != "" && err.Code != errs.CodeCredsRequired {
			// A live account trades under its own margin tiers: default tiers would size the maintenance margin
			// and the liquidation distance of a leveraged position wrongly, so the start stops here instead of
			// carrying on with a warning. Without credentials (dry_run, a Hub host) the defaults are expected.
			code := core.ErrBadConfig
			if exacct.TransientAccountReadError(err) {
				code = err.Code // the venue did not answer: a restart may succeed
			}
			return errs.New(code, startfail.Refuse(fmt.Errorf("account %s: the leverage brackets of %s could not be loaded, a live start does not fall back to default tiers: %s", account, exgvenue.VenueID(exchange), err.Short()),
				"leverage_tiers_not_loaded", map[string]any{"account": account, "venue": exgvenue.VenueID(exchange)}))
		}
		if logger != nil {
			if err.Code == errs.CodeCredsRequired {
				// Backtests and data commands normally run without API keys; the default brackets are expected there.
				logger.Debug("no API credentials, use default leverage brackets for maint margin", zap.String("venue", exgvenue.VenueID(exchange)), zap.String("error", err.Short()))
			} else if account == "" && err.Code == errs.CodeAccKeyError {
				// A Hub holds no account credentials (they arrive with robot registration).
				logger.Info("no account configured on this process, use default leverage brackets for maint margin", zap.String("venue", exgvenue.VenueID(exchange)), zap.String("error", err.Short()))
			} else {
				logger.Error("LoadLeverageBrackets fail, maint margin calculation may have large deviation", zap.String("venue", exgvenue.VenueID(exchange)), zap.String("error", err.Short()))
			}
		}
		if err := exgvenue.InitLeverageBrackets(exchange); err != nil {
			return err
		}
	}
	return nil
}

// hasExplicitMarketSnapshot reports whether `venues.<venue>.market_snapshot` replaces the venue's market table
// in this run mode.
func hasExplicitMarketSnapshot(snapshot *config.Spec, mode, venue string) bool {
	if mode != core.RunModeBackTest && mode != core.RunModeData {
		return false
	}
	if snapshot == nil || snapshot.View() == nil {
		return false
	}
	return snapshot.View().Venues[venue]["market_snapshot"] != nil
}

// loggerContext is the ctx exception notifications from the runtime logger run under.
func (s *explicitEntrySession) loggerContext() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

func (s *explicitEntrySession) configureRuntimeLogger(session *rpc.Session) (*zap.Logger, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime session is not configured")
	}
	if s.logger == nil {
		var err *errs.Error
		s.logger, s.closeLogger, err = openEntryLogger(s.logOptions, s.logLocation)
		if err != nil {
			return nil, err
		}
	}
	if session == nil {
		return s.logger, nil
	}
	return s.logger.WithOptions(zap.WrapCore(func(base zapcore.Core) zapcore.Core {
		return zapcore.NewTee(base, rpc.NewExcNotifyWithSession(s.loggerContext(), session))
	})), nil
}

func (s *explicitEntrySession) startProfiles() *errs.Error {
	if s == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime session is not configured")
	}
	s.profileMu.Lock()
	if s.profileStarted {
		s.profileMu.Unlock()
		return nil
	}
	cleanup, err := startProfilesFor(s.cpuProfile, s.memProfile)
	if err != nil {
		s.profileMu.Unlock()
		return err
	}
	s.profileStarted = true
	s.profileStop = cleanup
	s.profileMu.Unlock()
	return nil
}

func (s *explicitEntrySession) close() {
	if s == nil {
		return
	}
	s.dashMu.Lock()
	dash := s.dash
	s.dashMu.Unlock()
	dash.Stop()
	if s.process != nil {
		s.process.Close()
	}
	if s.storage != nil {
		s.storage.Close()
	}
	s.marketsMu.Lock()
	for _, markets := range s.markets {
		markets.Close()
	}
	s.markets, s.brackets, s.symbols = nil, nil, nil
	s.marketsMu.Unlock()
	if s.cancel != nil {
		s.cancel()
	}
	s.profileMu.Lock()
	if s.profileStop != nil {
		s.profileStop()
		s.profileStop = nil
	}
	s.profileStarted = false
	s.profileMu.Unlock()
	if s.closeLogger != nil {
		s.closeLogger()
		s.closeLogger = nil
	}
}

// newRuntime is the one composition of a runtime with markets: the session's venue sessions of the
// configuration, the runtime, then the start-up sync (syncRuntime).
func (s *explicitEntrySession) newRuntime(snapshot *config.Spec, mode string, startAt int64) (*runtime.Runtime, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime session is not configured")
	}
	return s.newRuntimeContext(s.ctx, snapshot, mode, startAt)
}

func (s *explicitEntrySession) newRuntimeContext(ctx context.Context, snapshot *config.Spec, mode string, startAt int64) (*runtime.Runtime, *errs.Error) {
	if s == nil || snapshot == nil || snapshot.View() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime session is not configured")
	}
	markets, err := s.marketsFor(snapshot.View(), mode)
	if err != nil {
		return nil, err
	}
	key := symbolsKey(snapshot, mode, s.netDisable)
	shared, cached := s.cachedSymbols(key)
	rt, err := s.composeRuntime(ctx, snapshot, mode, startAt, markets, func(o *runtime.Options) {
		o.SharedSymbols = shared
		o.KeepSymbols = key != ""
	})
	if err != nil {
		return nil, err
	}
	if err = s.syncRuntime(ctx, rt); err != nil {
		rt.Shutdown()
		return nil, err
	}
	if key != "" && !cached {
		s.storeSymbols(key, rt.Symbols)
	}
	return rt, nil
}

// symbolsKey fingerprints what decides the synced instrument catalog of a back-test or data runtime: the venue
// sessions (marketsKey), the run mode, the data directory and the rule-history policy. "" = not cacheable (live
// runtimes refresh the instrument master).
func symbolsKey(snapshot *config.Spec, mode string, netDisable bool) string {
	cfg := snapshot.View()
	if cfg == nil || (mode != core.RunModeBackTest && mode != core.RunModeData) {
		return ""
	}
	return fmt.Sprintf("%s|%s|%s|%s|%v|%v", marketsKey(cfg, realAccounts(cfg.Env, mode), netDisable), mode, snapshot.DataDir(),
		cfg.RulesBeforeFirst(), cfg.BTRulesFloorNotional, cfg.BTRulesFloorQty)
}

func (s *explicitEntrySession) cachedSymbols(key string) (*ormCatalog.Catalog, bool) {
	if key == "" {
		return nil, false
	}
	s.marketsMu.Lock()
	defer s.marketsMu.Unlock()
	catalog := s.symbols[key]
	return catalog, catalog != nil
}

func (s *explicitEntrySession) storeSymbols(key string, catalog *ormCatalog.Catalog) {
	s.marketsMu.Lock()
	defer s.marketsMu.Unlock()
	if s.symbols == nil {
		s.symbols = make(map[string]*ormCatalog.Catalog)
	}
	if s.symbols[key] == nil {
		s.symbols[key] = catalog
	}
}

// newStorageRuntime composes a venue-free runtime (storage, catalog and configuration only) for commands that
// never reach a venue.
func (s *explicitEntrySession) newStorageRuntime(snapshot *config.Spec, mode string, startAt int64) (*runtime.Runtime, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime session is not configured")
	}
	return s.newStorageRuntimeContext(s.ctx, snapshot, mode, startAt)
}

func (s *explicitEntrySession) newStorageRuntimeContext(ctx context.Context, snapshot *config.Spec, mode string, startAt int64) (*runtime.Runtime, *errs.Error) {
	return s.composeRuntime(ctx, snapshot, mode, startAt, nil)
}

// senderLeaseDir is the directory of the account leases a production runtime's fenced order sender holds:
// execution.sender_lease_dir when configured, else <data dir>/execution/leases. Every writer of an account (the
// runtime, `tool position-mode`) uses it so that they exclude each other.
func senderLeaseDir(spec *config.Spec, dataDir string) (string, error) {
	leaseDir := filepath.Join(dataDir, "execution", "leases")
	if spec != nil {
		if configured, _ := spec.View().Execution["sender_lease_dir"].(string); configured != "" {
			var err error
			if leaseDir, err = spec.ResolvePath("execution.sender_lease_dir"); err != nil {
				return "", err
			}
		}
	}
	return filepath.Abs(leaseDir)
}

func (s *explicitEntrySession) composeRuntime(ctx context.Context, snapshot *config.Spec, mode string, startAt int64, markets *exgmarket.Markets, adjust ...func(*runtime.Options)) (*runtime.Runtime, *errs.Error) {
	if ctx == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, errs.New(core.ErrRunTime, err)
	}
	if s == nil || s.process == nil || snapshot == nil || snapshot.View() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime session is not configured")
	}
	cfg := snapshot.View()
	catalog, catalogErr := datasource.RuntimeCatalogFromRegisteredSources()
	if catalogErr != nil {
		return nil, errs.New(core.ErrRunTime, catalogErr)
	}
	var fenced *runtime.FencedExecutionOptions
	if core.RealEnv(cfg.Env) && (mode == core.RunModeLive || mode == core.RunModeOther) && markets.Len() > 0 {
		// The fenced order sender fences every trading venue session of the markets (runtime.bindFencedVenues).
		leaseDir, pathErr := senderLeaseDir(s.runSpec, snapshot.DataDir())
		if pathErr != nil {
			return nil, errs.New(core.ErrBadConfig, pathErr)
		}
		if len(markets.TradeVenues()) > 0 {
			fenced = &runtime.FencedExecutionOptions{SenderLeaseDir: leaseDir}
		}
	}
	options := runtime.Options{
		Context:         ctx,
		Logger:          s.logger,
		Config:          cfg,
		DataDir:         snapshot.DataDir(),
		StrategyDir:     snapshot.StrategyDir(),
		Mode:            mode,
		Env:             cfg.Env,
		StartAt:         startAt,
		DisplayLocation: snapshot.Location(),
		NetDisable:      s.netDisable,
		Markets:         markets,
		Storage:         s.storage,
		Catalog:         catalog,
		FencedExecution: fenced,
	}
	for _, fn := range adjust {
		fn(&options)
	}
	rt, err := s.process.NewRuntime(options)
	if err != nil {
		return nil, errs.New(errs.CodeRunTime, err)
	}
	rt.Core.SetLogFile(s.logOptions.File)
	return rt, nil
}

func runExplicitBackTest(opts RunOptions) *errs.Error {
	return runExplicitBackTestContext(context.Background(), opts)
}

func runExplicitBackTestContext(ctx context.Context, opts RunOptions) *errs.Error {
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	spec, specErr := opts.loadSpec()
	if specErr != nil {
		return specErr
	}
	return runExplicitBackTestSpecContext(ctx, opts, spec)
}

// runExplicitBackTestSpecContext replays the RunSpec with its strategy engine (a Composite when several share
// the run).
func runExplicitBackTestSpecContext(ctx context.Context, opts RunOptions, spec *config.Spec) *errs.Error {
	err := runBacktestEngines(ctx, &BacktestEnv{Options: opts, Spec: spec})
	if err == nil {
		return nil
	}
	var coded *errs.Error
	if errors.As(err, &coded) {
		return coded
	}
	return errs.NewMsg(core.ErrRunTime, "%v", err)
}

// runTimeSeriesBacktest is the time-series engine's replay: the policies run on opt.BackTest, results in the
// output directory.
func runTimeSeriesBacktest(ctx context.Context, opts RunOptions, spec *config.Spec) *errs.Error {
	sessionProcess := opts.Process
	if sessionProcess.Log.File == "" && opts.Out != "" {
		// like a plain backtest: keep the run log next to the results; bansite validates and archives <out>/out.log
		sessionProcess.Log.File = filepath.Join(opts.Out, "out.log")
	}
	sessionProcess.Log.Buffered = true
	session, snapshot, err := openExplicitEntrySessionFromSpecContext(ctx, sessionProcess, spec)
	if err != nil {
		return err
	}
	defer session.close()
	cfg := snapshot.View()
	if opts.OfflineFallback {
		if err := session.offlineIfUnreachable(snapshot); err != nil {
			return err
		}
	}
	outPath := opts.Out
	allocatedOutput := false
	if outPath == "" {
		hash, hashErr := cfg.HashCode()
		if hashErr != nil {
			return hashErr
		}
		basePath := snapshot.ParsePath(fmt.Sprintf("$backtest/%s", hash))
		allocatedPath, pathErr := config.AllocateOutputDir(basePath)
		if pathErr != nil {
			return errs.New(errs.CodeIOWriteFail, pathErr)
		}
		outPath = allocatedPath
		allocatedOutput = true
	}
	orderLifecycle := opts.OrderLifecycle
	keepOutput := !allocatedOutput
	defer func() {
		if allocatedOutput && !keepOutput {
			_ = os.RemoveAll(outPath)
		}
	}()
	if opts.Separate && len(cfg.TimeSeriesPolicies()) > 1 {
		if adviceErr := cfg.ValidateAdvicePolicies(); adviceErr != nil {
			return errs.New(core.ErrBadConfig, adviceErr)
		}
		session.logger.Info("run backtest separately for policies", zap.Int("num", len(cfg.TimeSeriesPolicies())))
		// the policies run one after another on forks of one base runtime: markets and venues are synced once
		// and the bars of the shared pairs are read once
		runner := session.trialRunner(1)
		defer runner.Close()
		progress := opts.progressSink()
		policies := cfg.TimeSeriesPolicies()
		for i, policy := range policies {
			if policy == nil {
				return errs.NewMsg(core.ErrBadConfig, "nil run policy")
			}
			session.logger.Info("start backtest", zap.Int("id", i+1), zap.String("name", policy.Name))
			policyCfg := cfg.CloneForRun()
			policyCfg.Policies = []*config.RunPolicyConfig{policy.Clone()}
			policyCfg.NarrowAdvice()
			policySnapshot := config.NewSpecWithDirs(policyCfg, snapshot.DataDir(), snapshot.StrategyDir(), snapshot.Location())
			policyOut := filepath.Join(outPath, fmt.Sprintf("policy_%d", i+1))
			policyOut, runErr := runForkedBackTest(session, runner, policySnapshot, policyOut, orderLifecycle,
				policyProgress(progress, i, len(policies)))
			if runErr != nil {
				return runErr
			}
		}
		if configErr := writeDesensitizedBacktestConfig(outPath, cfg); configErr != nil {
			return configErr
		}
		keepOutput = true
		return nil
	}
	_, err = runExplicitBackTestOnce(session, snapshot, outPath, opts.progressSink(), orderLifecycle)
	if err == nil {
		keepOutput = true
	}
	return err
}

func writeDesensitizedBacktestConfig(outDir string, cfg *config.Config) *errs.Error {
	if cfg == nil || outDir == "" {
		return errs.NewMsg(core.ErrBadConfig, "backtest output config is not configured")
	}
	data, err := cfg.SnapshotYAML()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return errs.New(core.ErrIOWriteFail, err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "config.yml"), data, 0644); err != nil {
		return errs.New(core.ErrIOWriteFail, err)
	}
	return nil
}

func runExplicitBackTestOnce(session *explicitEntrySession, snapshot *config.Spec, outDir string, progress cliui.FnTaskPrg, orderLifecycle bool) (string, *errs.Error) {
	var result string
	err := session.withRuntime(ProfileBacktest, snapshot, func(rt *runtime.Runtime) *errs.Error {
		logger, logErr := session.configureRuntimeLogger(rt.Notifications)
		if logErr != nil {
			return logErr
		}
		rt.Core.SetLogger(logger)
		b, err := opt.NewBackTest(rt.BizDeps(), opt.BacktestOptions{Mode: opt.ModeFull, OutDir: outDir})
		if err != nil {
			return err
		}
		b.OrderLifecycle = orderLifecycle
		if profileErr := session.commandLauncher(CommandBacktest).StartProfiles(); profileErr != nil {
			return profileErr
		}
		if progress != nil {
			b.PBar.AddTrigger("", progress)
		}
		var runErr *errs.Error
		result, runErr = executeBackTest(b.OutDir, func() *errs.Error { return b.RunContext(session.ctx) })
		return runErr
	})
	return result, err
}

// policyProgress maps the progress of the idx-th of n sequential runs onto the whole: run idx covers
// [idx/n, (idx+1)/n]. nil stays nil.
func policyProgress(progress cliui.FnTaskPrg, idx, n int) cliui.FnTaskPrg {
	if progress == nil || n < 1 {
		return nil
	}
	return func(task string, rate float64) {
		progress(task, (float64(idx)+rate)/float64(n))
	}
}

// runForkedBackTest runs one full back-test on a fork of the runner's base runtime.
func runForkedBackTest(session *explicitEntrySession, runner *opt.TrialRunner, snapshot *config.Spec, outDir string, orderLifecycle bool, progress cliui.FnTaskPrg) (string, *errs.Error) {
	b, cleanup, err := runner.Backtest(snapshot, opt.BacktestOptions{Mode: opt.ModeFull, OutDir: outDir})
	if err != nil {
		return "", err
	}
	defer cleanup()
	b.OrderLifecycle = orderLifecycle
	if progress != nil {
		b.PBar.AddTrigger("", progress)
	}
	return executeBackTest(b.OutDir, func() *errs.Error { return b.RunContext(session.ctx) })
}

func runExplicitTrade(opts RunOptions, startup runtime.ShellStartupFunc) *errs.Error {
	return runExplicitTradeContext(context.Background(), opts, startup)
}

func runExplicitTradeContext(ctx context.Context, opts RunOptions, startup runtime.ShellStartupFunc) *errs.Error {
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	opts.Load = LiveLoadOptions(opts.Load)
	spec, err := opts.loadSpec()
	if err != nil {
		return err
	}
	return runExplicitTradeSpecContext(ctx, opts, spec, startup)
}

func unsupportedLiveEnvMessage(env string) string { return config.UnsupportedLiveEnvMessage(env) }

// rejectUnsupportedLiveEnv refuses, at startup, the live environments only the removed order stack
// served: anything but prod and dry_run (testnet). Market types are not refused here: every instrument is
// accepted or refused on its own when its account registers it (accountUnits).
func rejectUnsupportedLiveEnv(spec *config.Spec) *errs.Error {
	if spec == nil || spec.View() == nil {
		return nil
	}
	if err := config.ValidateLiveEnv(spec.View().Env); err != nil {
		return errs.NewMsg(core.ErrBadConfig, "%s", err.Error())
	}
	return nil
}

func runExplicitDownData(p Process) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	return session.withRuntime(ProfileData, snapshot, func(rt *runtime.Runtime) *errs.Error {
		logger, logErr := session.configureRuntimeLogger(rt.Notifications)
		if logErr != nil {
			return logErr
		}
		rt.Core.SetLogger(logger)
		if profileErr := session.commandLauncher(CommandData).StartProfiles(); profileErr != nil {
			return profileErr
		}
		return downloadRunPairs(rt, snapshot, logger)
	})
}

// downloadRunPairs downloads the klines of the run's pairs and timeframes from the data venue of each pair.
func downloadRunPairs(rt *runtime.Runtime, snapshot *config.Spec, logger *zap.Logger) *errs.Error {
	cfg := snapshot.View()
	pairs, err := goods.RefreshPairList(&goods.FilterContext{
		Env: &rtenv.Env{Core: rt.Core, Clock: rt.Clock, Symbols: rt.Symbols, Storage: rt.Storage, Markets: rt.Markets, Kill: rt.Kill, Config: config.WrapSpec(cfg, snapshot.DataDir())},

		ShowLog: true,
	}, rt.Clock.TimeMS())
	if err != nil {
		return err
	}
	if len(pairs) == 0 {
		logger.Warn("no pairs to download")
		return nil
	}
	timeframes := cfg.RunTimeframes
	logger.Info("start down kline for pairs", zap.Int("num", len(pairs)), zap.Strings("tfs", timeframes))
	exsMap := make(map[int32]*orm.Instrument, len(pairs))
	for _, exs := range pairs {
		exsMap[exs.ID] = exs
	}
	var startMS, endMS int64
	if cfg.TimeRange != nil {
		startMS, endMS = cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	}
	options := ormStorage.NewKlineRuntimeOptions(rt.Core, cfg, rt.Clock.TimeMS(), rt.Storage)
	// every instrument is downloaded from the data venue of its own market
	groups, venues, err := instrumentsByDataVenue(rt.Symbols, exsMap)
	if err != nil {
		return err
	}
	for _, tf := range timeframes {
		for _, exchange := range venues {
			if err := ormDownload.BulkDownOHLCVWithOptions(exchange, groups[exchange], tf, startMS, endMS, 0, nil, options); err != nil {
				return err
			}
		}
	}
	return nil
}

// openTrialBase opens the base runtime of a trial run: the markets of the snapshot are synced once, and every
// trial forks it (opt.TrialRunner), so process resources stay shared while each trial owns its strategy, order,
// wallet and clock state.
func (s *explicitEntrySession) openTrialBase(snapshot *config.Spec) (*biz.RuntimeDeps, func(), *errs.Error) {
	if snapshot == nil || snapshot.View() == nil || snapshot.View().TimeRange == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "backtest time range is required")
	}
	rt, err := s.openRuntime(ProfileTrial, snapshot)
	if err != nil {
		return nil, nil, err
	}
	logger, err := s.configureRuntimeLogger(rt.Notifications)
	if err != nil {
		rt.Shutdown()
		return nil, nil, err
	}
	rt.Core.SetLogger(logger)
	return rt.BizDeps(), rt.Shutdown, nil
}

// trialRunner is the runner of the session's back-test family: trials of optimize, bt-opt, sim-bt, separate
// policy runs and research share one base runtime and one history cache.
func (s *explicitEntrySession) trialRunner(parallel int) *opt.TrialRunner {
	return opt.NewSharedTrialRunner(s.openTrialBase, opt.TrialRunnerOptions{Parallel: parallel})
}

// RunSimulation runs a backtest simulation from the report directory o.In (tool sim-bt).
func RunSimulation(p Process, o opt.Options) *errs.Error {
	if o.In == "" {
		return errs.NewMsg(core.ErrBadConfig, "simulation input directory is required")
	}
	p.Load.Configs = append(append(config.ArrString(nil), p.Load.Configs...), filepath.Join(o.In, "config.yml"))
	return RunOptimization(p, o, opt.RunSimBT)
}

// RunOptimization runs one of the optimization tools (opt.RunOptimize, opt.RunBTOverOpt, opt.CollectOptLog,
// opt.RunRollBTPicker, ...) on a trial runner of the configured session.
func RunOptimization(p Process, o opt.Options, run func(*opt.Options, *config.Spec, *opt.TrialRunner) *errs.Error) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	o.In = snapshot.ParsePath(o.In)
	o.Out = snapshot.ParsePath(o.Out)
	if err := session.commandLauncher(CommandOptimize).StartProfiles(); err != nil {
		return err
	}
	runner := session.trialRunner(o.Parallel)
	defer runner.Close()
	return run(&o, snapshot, runner)
}

// RunReport builds a backtest result from orders.gob and the config (tool bt-result).
func RunReport(p Process, o opt.Options) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	return session.withRuntime(ProfileBacktest, snapshot, func(rt *runtime.Runtime) *errs.Error {
		return opt.BuildBtResult(&o, rt.BizDeps())
	})
}

// RunBtFactors backtests factors with orders (tool bt-factor) on a runtime of the given config files.
func RunBtFactors(configs []string, env config.EnvPolicy, options opt.BtFactorsOptions) error {
	p := Process{Load: config.LoadOptions{Configs: config.ArrString(configs), Env: env}}
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	var runErr error
	if err := session.withRuntime(ProfileBacktest, snapshot, func(rt *runtime.Runtime) *errs.Error {
		runErr = opt.BtFactors(options, rt.BizDeps())
		return nil
	}); err != nil {
		return err
	}
	return runErr
}
