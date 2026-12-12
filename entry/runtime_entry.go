package entry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/live"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rpc"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type explicitEntrySession struct {
	process     *runtime.Process
	runSpec     *config.RunSpec
	ctx         context.Context
	cancel      context.CancelFunc
	storage     *orm.Storage
	netDisable  bool
	cpuProfile  bool
	memProfile  bool
	logArgs     config.CmdArgs
	logLocation *time.Location
	logger      *zap.Logger
	closeLogger func()
	profileMu   sync.Mutex
	// marketsMu guards the venue sessions of the process: one exg.Markets per (environment, account binding,
	// markets/venues/accounts configuration), shared by every runtime of this session that uses the same
	// configuration and closed with the session.
	marketsMu sync.Mutex
	markets   map[string]*exg.Markets
	// symbols caches the synced instrument catalog of back-test and data runtimes by symbolsKey, so the runtimes
	// of one session after the first (trials, report and tool runs) do not sync the same markets again.
	symbols map[string]*orm.Catalog
	// brackets records the venue sessions whose leverage brackets are installed (once per session).
	brackets map[banexg.BanExchange]bool
	// live are the venue sessions of the execution compositions of the session (ensureVenues).
	live *exg.Markets
	// newVenue replaces the venue constructor (exg.MarketOptions.New); nil = the banexg registry.
	newVenue func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error)
	// hooks replace launch stages (test doubles of the Launcher); the zero value runs the real stages.
	hooks          LaunchHooks
	profileStarted bool
	profileStop    func()
}

func openExplicitEntrySession(args *config.CmdArgs, commands ...string) (*explicitEntrySession, *config.Snapshot, *errs.Error) {
	if args == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "command arguments are required")
	}
	spec, err := loadCommandRunSpec(args)
	if err != nil {
		return nil, nil, err
	}
	return openExplicitEntrySessionFromSpec(args, spec, commands...)
}

func openExplicitEntrySessionFromSpec(args *config.CmdArgs, spec *config.RunSpec, commands ...string) (*explicitEntrySession, *config.Snapshot, *errs.Error) {
	return openExplicitEntrySessionFromSpecContext(context.Background(), args, spec, commands...)
}

func openExplicitEntrySessionFromSpecContext(parent context.Context, args *config.CmdArgs, spec *config.RunSpec, commands ...string) (*explicitEntrySession, *config.Snapshot, *errs.Error) {
	if parent == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "session context is required")
	}
	if err := parent.Err(); err != nil {
		return nil, nil, errs.New(core.ErrRunTime, err)
	}
	if args == nil || spec == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "command arguments and RunSpec are required")
	}
	snapshot, err := spec.RuntimeSnapshot()
	if err != nil {
		return nil, nil, err
	}
	cfg := snapshot.View()
	if cfg == nil || cfg.Database == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "database config is required")
	}
	// Scripts (js: strategies, ScriptFilter) resolve from the shared registry
	// in every command: backtest, optimize, dev server and live.
	scripts, scriptErr := installScriptHost(snapshot.DataDir)
	if scriptErr != nil {
		return nil, nil, errs.New(core.ErrRunTime, scriptErr)
	}
	logArgs := runtimeLogArgs(*args, snapshot, commands...)
	logger, closeLogger, logErr := openEntryLogger(logArgs, snapshot.Location())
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
	storage, err := orm.OpenStorage(ctx, cfg.Database, snapshot.DataDir)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	if err = storage.EnsureSchema(ctx, cfg.Database); err != nil {
		storage.Close()
		cancel()
		return nil, nil, err
	}
	opened = true
	process := runtime.NewProcess()
	if scripts != nil {
		process.SetScriptHost(scripts.host)
	}
	return &explicitEntrySession{
		process:     process,
		runSpec:     spec,
		ctx:         ctx,
		cancel:      cancel,
		storage:     storage,
		netDisable:  args.NetDisable,
		cpuProfile:  args.CPUProfile,
		memProfile:  args.MemProfile,
		logArgs:     logArgs,
		logLocation: snapshot.Location(),
		logger:      logger,
		closeLogger: closeLogger,
	}, snapshot, nil
}

// realAccounts is the account rule of a run: only a live production run binds the configured accounts under
// their own names; every other run trades all markets through the one paper account (runtime.NewRuntime applies
// the same rule to its account state).
func realAccounts(env, mode string) bool {
	return env == core.RunEnvProd && mode != core.RunModeBackTest
}

// marketsFor returns the markets of a configuration: the venue sessions are created once per (venue id, options,
// environment) by exg.NewMarkets and shared by the markets and by the runtimes of this session that use the same
// markets, venues and accounts. The session owns them (close).
func (s *explicitEntrySession) marketsFor(cfg *config.Config, mode string) (*exg.Markets, *errs.Error) {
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
	markets, err := exg.NewMarkets(cfg, exg.MarketOptions{Env: cfg.Env, RealAccounts: real, NetDisable: s.netDisable, New: s.newVenue})
	if err != nil {
		return nil, err
	}
	if s.markets == nil {
		s.markets = make(map[string]*exg.Markets)
	}
	s.markets[key] = markets
	return markets, nil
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
	s.marketsMu.Lock()
	defer s.marketsMu.Unlock()
	if s.brackets == nil {
		s.brackets = make(map[banexg.BanExchange]bool)
	}
	return initLeverageBrackets(rt.Markets, rt.Config, rt.Core.Mode().String(), s.netDisable, s.logger, s.brackets)
}

// initLeverageBrackets prepares the contract margin rules of every market's rule venue (its trading venue, else
// its data venue) once per venue session. A venue whose adapter has no leverage brackets, or whose session is
// not a contract session, is skipped. Offline replays and runs on a configured market snapshot use the adapter's
// deterministic defaults; networked runs first load the rules of the account bound to the venue.
func initLeverageBrackets(markets *exg.Markets, snapshot *config.Snapshot, mode string, netDisabled bool, logger *zap.Logger, done map[banexg.BanExchange]bool) *errs.Error {
	for _, market := range markets.List() {
		exchange := market.PaperExchange()
		if exchange == nil || done[exchange] {
			continue
		}
		info := exchange.Info()
		if info == nil || !exchange.IsContract(info.MarketType) {
			continue
		}
		capability, ok := exg.Capability[banexg.LeverageBrackets](exchange)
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
		if netDisabled || !market.CanTrade() || hasExplicitMarketSnapshot(snapshot, mode, exg.VenueID(exchange)) {
			if err := exg.InitLeverageBrackets(exchange); err != nil {
				return err
			}
			continue
		}
		err := capability.LoadLeverageBrackets(false, map[string]interface{}{banexg.ParamAccount: account})
		if err == nil {
			continue
		}
		if logger != nil {
			if err.Code == errs.CodeCredsRequired {
				// Backtests and data commands normally run without API keys; the default brackets are expected there.
				logger.Debug("no API credentials, use default leverage brackets for maint margin", zap.String("venue", exg.VenueID(exchange)), zap.String("err", err.Short()))
			} else if account == "" && err.Code == errs.CodeAccKeyError {
				// A Hub holds no account credentials (they arrive with robot registration).
				logger.Info("no account configured on this process, use default leverage brackets for maint margin", zap.String("venue", exg.VenueID(exchange)), zap.String("err", err.Short()))
			} else {
				logger.Error("LoadLeverageBrackets fail, maint margin calculation may have large deviation", zap.String("venue", exg.VenueID(exchange)), zap.String("err", err.Short()))
			}
		}
		if err := exg.InitLeverageBrackets(exchange); err != nil {
			return err
		}
	}
	return nil
}

// hasExplicitMarketSnapshot reports whether `venues.<venue>.market_snapshot` replaces the venue's market table
// in this run mode.
func hasExplicitMarketSnapshot(snapshot *config.Snapshot, mode, venue string) bool {
	if mode != core.RunModeBackTest && mode != core.RunModeData {
		return false
	}
	if snapshot == nil || snapshot.View() == nil {
		return false
	}
	return snapshot.View().Venues[venue]["market_snapshot"] != nil
}

func (s *explicitEntrySession) configureRuntimeLogger(session *rpc.Session) (*zap.Logger, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime session is not configured")
	}
	if s.logger == nil {
		var err *errs.Error
		s.logger, s.closeLogger, err = openEntryLogger(s.logArgs, s.logLocation)
		if err != nil {
			return nil, err
		}
	}
	if session == nil {
		return s.logger, nil
	}
	return s.logger.WithOptions(zap.WrapCore(func(base zapcore.Core) zapcore.Core {
		return zapcore.NewTee(base, rpc.NewExcNotifyWithSession(session))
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
func (s *explicitEntrySession) newRuntime(snapshot *config.Snapshot, mode string, startAt int64) (*runtime.Runtime, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime session is not configured")
	}
	return s.newRuntimeContext(s.ctx, snapshot, mode, startAt)
}

func (s *explicitEntrySession) newRuntimeContext(ctx context.Context, snapshot *config.Snapshot, mode string, startAt int64) (*runtime.Runtime, *errs.Error) {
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
func symbolsKey(snapshot *config.Snapshot, mode string, netDisable bool) string {
	cfg := snapshot.View()
	if cfg == nil || (mode != core.RunModeBackTest && mode != core.RunModeData) {
		return ""
	}
	return fmt.Sprintf("%s|%s|%s|%s|%v|%v", marketsKey(cfg, realAccounts(cfg.Env, mode), netDisable), mode, snapshot.DataDir,
		cfg.RulesBeforeFirst(), cfg.BTRulesFloorNotional, cfg.BTRulesFloorQty)
}

func (s *explicitEntrySession) cachedSymbols(key string) (*orm.Catalog, bool) {
	if key == "" {
		return nil, false
	}
	s.marketsMu.Lock()
	defer s.marketsMu.Unlock()
	catalog := s.symbols[key]
	return catalog, catalog != nil
}

func (s *explicitEntrySession) storeSymbols(key string, catalog *orm.Catalog) {
	s.marketsMu.Lock()
	defer s.marketsMu.Unlock()
	if s.symbols == nil {
		s.symbols = make(map[string]*orm.Catalog)
	}
	if s.symbols[key] == nil {
		s.symbols[key] = catalog
	}
}

// newStorageRuntime composes a venue-free runtime (storage, catalog and configuration only) for commands that
// never reach a venue.
func (s *explicitEntrySession) newStorageRuntime(snapshot *config.Snapshot, mode string, startAt int64) (*runtime.Runtime, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime session is not configured")
	}
	return s.newStorageRuntimeContext(s.ctx, snapshot, mode, startAt)
}

func (s *explicitEntrySession) newStorageRuntimeContext(ctx context.Context, snapshot *config.Snapshot, mode string, startAt int64) (*runtime.Runtime, *errs.Error) {
	return s.composeRuntime(ctx, snapshot, mode, startAt, nil)
}

func (s *explicitEntrySession) composeRuntime(ctx context.Context, snapshot *config.Snapshot, mode string, startAt int64, markets *exg.Markets, adjust ...func(*runtime.Options)) (*runtime.Runtime, *errs.Error) {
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
	catalog, catalogErr := data.RuntimeCatalogFromRegisteredSources()
	if catalogErr != nil {
		return nil, errs.New(core.ErrRunTime, catalogErr)
	}
	var legacy *runtime.LegacyExecutionOptions
	if cfg.Env == core.RunEnvProd && (mode == core.RunModeLive || mode == core.RunModeOther) && markets.Len() > 0 {
		// The legacy order sender fences every trading venue session of the markets (runtime.bindLegacyVenues).
		leaseDir := filepath.Join(snapshot.DataDir, "execution", "leases")
		if s.runSpec != nil {
			if path, ok := s.runSpec.Config().Execution["sender_lease_dir"].(string); ok && path != "" {
				var pathErr error
				leaseDir, pathErr = s.runSpec.ResolvePath("execution.sender_lease_dir")
				if pathErr != nil {
					return nil, errs.New(core.ErrBadConfig, pathErr)
				}
			}
		}
		var pathErr error
		leaseDir, pathErr = filepath.Abs(leaseDir)
		if pathErr != nil {
			return nil, errs.New(core.ErrBadConfig, pathErr)
		}
		if len(markets.TradeVenues()) > 0 {
			legacy = &runtime.LegacyExecutionOptions{SenderLeaseDir: leaseDir}
		}
	}
	options := runtime.Options{
		Context:         ctx,
		Logger:          s.logger,
		Config:          cfg,
		DataDir:         snapshot.DataDir,
		StrategyDir:     snapshot.StrategyDir,
		Mode:            mode,
		Env:             cfg.Env,
		StartAt:         startAt,
		DisplayLocation: snapshot.Location(),
		NetDisable:      s.netDisable,
		Markets:         markets,
		Storage:         s.storage,
		Catalog:         catalog,
		LegacyExecution: legacy,
	}
	for _, fn := range adjust {
		fn(&options)
	}
	rt, err := s.process.NewRuntime(options)
	if err != nil {
		return nil, errs.New(errs.CodeRunTime, err)
	}
	rt.Core.SetLogFile(s.logArgs.Logfile)
	return rt, nil
}

func runExplicitBackTest(args *config.CmdArgs) *errs.Error {
	return runExplicitBackTestContext(context.Background(), args)
}

func runExplicitBackTestContext(ctx context.Context, args *config.CmdArgs) *errs.Error {
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	spec, specErr := loadCommandRunSpec(args)
	if specErr != nil {
		return specErr
	}
	return runExplicitBackTestSpecContext(ctx, args, spec)
}

func runExplicitBackTestSpecContext(ctx context.Context, args *config.CmdArgs, spec *config.RunSpec) *errs.Error {
	engines := spec.Engines()
	if slices.Contains(engines, config.EngineFactor) {
		return unifiedFactorBacktestContext(ctx, args, spec)
	}
	if err := validateLegacyHistory(spec); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	sessionArgs := args
	if args != nil {
		copied := *args
		if args.Logfile == "" && args.OutPath != "" {
			// like the legacy backtest: keep the run log next to the results; bansite validates and archives <out>/out.log
			copied.Logfile = filepath.Join(args.OutPath, "out.log")
		}
		copied.BufferedLog = true
		sessionArgs = &copied
	}
	session, snapshot, err := openExplicitEntrySessionFromSpecContext(ctx, sessionArgs, spec)
	if err != nil {
		return err
	}
	defer session.close()
	cfg := snapshot.View()
	outPath := args.OutPath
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
	orderLifecycle := orderLifecycleEnabled(args)
	keepOutput := !allocatedOutput
	defer func() {
		if allocatedOutput && !keepOutput {
			_ = os.RemoveAll(outPath)
		}
	}()
	if args.Separate && len(cfg.RunPolicy) > 1 {
		session.logger.Info("run backtest separately for policies", zap.Int("num", len(cfg.RunPolicy)))
		// the policies run one after another on forks of one base runtime: markets and venues are synced once
		// and the bars of the shared pairs are read once
		runner := session.trialRunner(1)
		defer runner.Close()
		for i, policy := range cfg.RunPolicy {
			if policy == nil {
				return errs.NewMsg(core.ErrBadConfig, "nil run policy")
			}
			session.logger.Info("start backtest", zap.Int("id", i+1), zap.String("name", policy.Name))
			policyCfg := cfg.Clone()
			policyCfg.RunPolicy = []*config.RunPolicyConfig{policy.Clone()}
			policySnapshot := config.NewSnapshotWithDirs(policyCfg, snapshot.DataDir, snapshot.StrategyDir, snapshot.Location())
			policyOut := filepath.Join(outPath, fmt.Sprintf("policy_%d", i+1))
			policyOut, runErr := runForkedBackTest(session, runner, policySnapshot, policyOut, orderLifecycle)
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
	_, err = runExplicitBackTestOnce(session, snapshot, outPath, args.PrgOut, orderLifecycle)
	if err == nil {
		keepOutput = true
	}
	return err
}

func writeDesensitizedBacktestConfig(outDir string, cfg *config.Config) *errs.Error {
	if cfg == nil || outDir == "" {
		return errs.NewMsg(core.ErrBadConfig, "backtest output config is not configured")
	}
	data, err := cfg.Desensitize().DumpYaml()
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

func runExplicitBackTestOnce(session *explicitEntrySession, snapshot *config.Snapshot, outDir, prgOut string, orderLifecycle bool) (string, *errs.Error) {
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
		if prgOut != "" {
			lastSave := btime.UTCStamp()
			b.PBar.AddTrigger("", func(_ string, rate float64) {
				cur := btime.UTCStamp()
				if cur-lastSave < 200 && rate < 1 {
					return
				}
				lastSave = cur
				fmt.Printf("%s: %v\n", prgOut, rate)
			})
		}
		var runErr *errs.Error
		result, runErr = executeBackTest(b.OutDir, func() *errs.Error { return b.RunContext(session.ctx) })
		return runErr
	})
	return result, err
}

// runForkedBackTest runs one full back-test on a fork of the runner's base runtime.
func runForkedBackTest(session *explicitEntrySession, runner *opt.TrialRunner, snapshot *config.Snapshot, outDir string, orderLifecycle bool) (string, *errs.Error) {
	b, cleanup, err := runner.Backtest(snapshot, opt.BacktestOptions{Mode: opt.ModeFull, OutDir: outDir})
	if err != nil {
		return "", err
	}
	defer cleanup()
	b.OrderLifecycle = orderLifecycle
	return executeBackTest(b.OutDir, func() *errs.Error { return b.RunContext(session.ctx) })
}

func runExplicitTrade(args *config.CmdArgs, startup live.ShellStartupFunc) *errs.Error {
	return runExplicitTradeContext(context.Background(), args, startup)
}

func runExplicitTradeContext(ctx context.Context, args *config.CmdArgs, startup live.ShellStartupFunc) *errs.Error {
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	spec, err := loadCommandRunSpec(args)
	if err != nil {
		return err
	}
	return runExplicitTradeSpecContext(ctx, args, spec, startup)
}

func runExplicitTradeSpecContext(ctx context.Context, args *config.CmdArgs, spec *config.RunSpec, startup live.ShellStartupFunc) *errs.Error {
	plan, planErr := NewRunPlan(spec, CommandTrade)
	if planErr != nil {
		// Only an unset env reaches the generic refusal (normalized configs default to dry_run). Keep the
		// history check first so a cold-history declaration is still reported before the refusal.
		if spec != nil && spec.Config() != nil && spec.Config().Root.Env == "" {
			if err := validateLegacyHistory(spec); err != nil {
				return errs.New(core.ErrBadConfig, err)
			}
		}
		return errs.NewMsg(core.ErrBadConfig, "%s", planErr.Error())
	}
	switch plan.Route {
	case RouteFactor:
		configs, buildErr := buildFactorConfigs(spec, runner.Trade)
		if buildErr != nil {
			return errs.New(core.ErrBadConfig, buildErr)
		}
		if runErr := runFactorLiveSpecWithArgs(ctx, args, spec, configs, "", os.Stdout, startup); runErr != nil {
			return errs.New(core.ErrRunTime, runErr)
		}
	default:
		if err := runTimeSeriesExecution(ctx, args, spec, startup); err != nil {
			return errs.New(core.ErrRunTime, err)
		}
	}
	return nil
}

func unsupportedLiveEnvMessage(env string) string { return config.UnsupportedLiveEnvMessage(env) }

// rejectUnsupportedLiveEnv refuses, at startup, the live environments only the removed legacy order stack
// served: anything but prod and dry_run (testnet). Market types are not refused here: every instrument is
// accepted or refused on its own when its account registers it (accountUnits).
func rejectUnsupportedLiveEnv(spec *config.RunSpec) *errs.Error {
	if spec == nil || spec.Config() == nil {
		return nil
	}
	if err := config.ValidateLiveEnv(spec.Config().Root.Env); err != nil {
		return errs.NewMsg(core.ErrBadConfig, "%s", err.Error())
	}
	return nil
}

func runExplicitDownData(args *config.CmdArgs) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(args)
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
func downloadRunPairs(rt *runtime.Runtime, snapshot *config.Snapshot, logger *zap.Logger) *errs.Error {
	cfg := snapshot.View()
	pairs, err := goods.RefreshPairList(&goods.RuntimeDeps{
		Env: &rtenv.Env{Core: rt.Core, Clock: rt.Clock, Symbols: rt.Symbols, Storage: rt.Storage, Markets: rt.Markets, Config: config.WrapSnapshot(cfg, snapshot.DataDir)},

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
	options := orm.NewKlineRuntimeOptions(rt.Core, cfg, rt.Clock.TimeMS(), rt.Storage)
	// every instrument is downloaded from the data venue of its own market
	groups, venues, err := instrumentsByDataVenue(rt.Symbols, exsMap)
	if err != nil {
		return err
	}
	for _, tf := range timeframes {
		for _, exchange := range venues {
			if err := orm.BulkDownOHLCVWithOptions(exchange, groups[exchange], tf, startMS, endMS, 0, nil, options); err != nil {
				return err
			}
		}
	}
	return nil
}

// openTrialBase opens the base runtime of a trial run: the markets of the snapshot are synced once, and every
// trial forks it (opt.TrialRunner), so process resources stay shared while each trial owns its strategy, order,
// wallet and clock state.
func (s *explicitEntrySession) openTrialBase(snapshot *config.Snapshot) (*biz.RuntimeDeps, func(), *errs.Error) {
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

func runExplicitSimulation(args *config.CmdArgs) *errs.Error {
	if args == nil || args.InPath == "" {
		return errs.NewMsg(core.ErrBadConfig, "simulation input directory is required")
	}
	input := *args
	input.Configs = append(append(config.ArrString(nil), args.Configs...), filepath.Join(args.InPath, "config.yml"))
	return runExplicitOptimization(&input, opt.RunSimBT)
}

func runExplicitOptimization(args *config.CmdArgs, run func(*config.CmdArgs, *config.Snapshot, *opt.TrialRunner) *errs.Error) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	input := *args
	input.InPath = snapshot.ParsePath(input.InPath)
	input.OutPath = snapshot.ParsePath(input.OutPath)
	resolveOptimizeEnv(&input)
	if err := session.commandLauncher(CommandOptimize).StartProfiles(); err != nil {
		return err
	}
	runner := session.trialRunner(input.Parallel)
	defer runner.Close()
	return run(&input, snapshot, runner)
}

func runExplicitReport(args *config.CmdArgs) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	return session.withRuntime(ProfileBacktest, snapshot, func(rt *runtime.Runtime) *errs.Error {
		return opt.BuildBtResult(args, rt.BizDeps())
	})
}

func runExplicitFactors(configs, raw []string) error {
	args := &config.CmdArgs{Configs: config.ArrString(configs)}
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	var runErr error
	if err := session.withRuntime(ProfileBacktest, snapshot, func(rt *runtime.Runtime) *errs.Error {
		runErr = opt.BtFactors(raw, rt.BizDeps())
		return nil
	}); err != nil {
		return err
	}
	return runErr
}
