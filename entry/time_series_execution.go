package entry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/live"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
)

// These declarations describe an account, not a synthetic factor strategy.
// All risk, capital and unit choices remain explicit configuration inputs.
func buildTimeSeriesLiveConfigs(spec *config.RunSpec) (map[string]runner.Config, error) {
	u := spec.Config()
	if (u.Root.Env != core.RunEnvProd && u.Root.Env != core.RunEnvDryRun) || len(u.Root.Markets) == 0 {
		return nil, errors.New("time-series execution: Hub execution requires a prod or dry_run account and configured markets")
	}
	result := map[string]runner.Config{}
	for _, policy := range u.RunPolicy {
		if policy.Engine != config.EngineTimeSeries {
			continue
		}
		accounts, err := u.PolicyAccounts(policy)
		if err != nil {
			return nil, err
		}
		for _, account := range accounts {
			if _, exists := result[account]; exists {
				continue
			}
			c := runner.Config{AccountID: account, ExpiryMS: 60_000, FundingSource: "execution_funding"}
			c.Manifest.Costs.FundingPolicy, _ = accountExecutionFields(u, account)["funding_policy"].(string)
			if err := applyAccountExecutionConfig(spec, account, &c.Execution); err != nil {
				return nil, fmt.Errorf("time-series execution: account %s: %w", account, err)
			}
			e := c.Execution
			// The account settles in one currency: the one its declared units share. A declaration that only
			// names instruments (units derived from the venue) or mixes currencies is settled once the venue
			// metadata is known (completeTimeSeriesAccount).
			c.Manifest.Currency = declaredSettlement(e.Instruments, u.Root.BaseCurrency)
			if c.Manifest.Currency != "" {
				nav := u.Root.WalletAmounts[c.Manifest.Currency]
				if nav <= 0 || math.IsNaN(nav) || math.IsInf(nav, 0) {
					return nil, fmt.Errorf("time-series execution: explicit positive wallet_amounts capital is required (wallet_amounts.%s)", c.Manifest.Currency)
				}
				c.InitialNAV, c.AccountInitialNAV = nav, nav
			}
			if policy := c.Manifest.Costs.FundingPolicy; policy != "" || declaresFunding(e.Instruments) {
				if u.Root.Env == core.RunEnvDryRun && policy != "explicit-zero" {
					return nil, errors.New("time-series execution: dry_run Hub requires funding_policy: explicit-zero until simulated funding ingestion is supported")
				}
				if u.Root.Env == core.RunEnvProd && policy != "required-stream" {
					return nil, fmt.Errorf("time-series execution: account %s requires a durable live ledger, explicit units, funding and positive risk limits", account)
				}
			}
			if e.HistoryPath != "" || e.PaperFillModel != "" || e.StorePath == "" || e.SenderLeaseDir == "" || !e.MarginRate.IsPositive() || e.MarginRate.GreaterThan(dnum.NewFromInt(1)) || !e.MaxAccountMargin.IsPositive() || !e.MaxVirtualGross.IsPositive() || !e.StrategyGrossLimit.IsPositive() || len(e.Instruments) == 0 {
				return nil, fmt.Errorf("time-series execution: account %s requires a durable live ledger, explicit units, funding and positive risk limits", account)
			}
			c.Snapshot.SIDMap = map[int32]string{}
			pairs := slices.Clone(u.Root.Pairs)
			for _, configured := range u.RunPolicy {
				if configured.Engine == config.EngineTimeSeries && mixedLivePolicyAccount(u, configured, account) {
					pairs = append(pairs, configured.Pairs...)
				}
			}
			for sid, unit := range e.Instruments {
				if sid <= 0 || unit.ID == "" {
					return nil, errors.New("time-series execution: explicit SID/symbol units required")
				}
				// A declaration is either complete (explicit units of any valuation the ledger knows) or names
				// the instrument only (`{id: ...}`): its units then come from the broker's metadata and the
				// market's rule profile.
				if !derivedUnit(unit) {
					if err := unit.Validate(); err != nil {
						return nil, fmt.Errorf("time-series execution: %w", err)
					}
				}
				// The TS declaration uses canonical venue symbols as instrument IDs.
				c.Snapshot.SIDMap[sid] = unit.ID
			}
			for _, pair := range pairs {
				found := false
				for _, symbol := range c.Snapshot.SIDMap {
					found = found || symbol == pair
				}
				if !found {
					return nil, fmt.Errorf("time-series execution: pair %s requires explicit SID/instrument units", pair)
				}
			}
			result[account] = c
		}
	}
	if len(result) == 0 {
		return nil, errors.New("time-series execution: no configured trading strategy")
	}
	return result, nil
}

// declaredSettlement is the settlement currency a declaration fixes before any venue is asked: the one currency
// its explicit units share, the base currency when nothing is declared, else "" (derived units, mixed currencies).
func declaredSettlement(units map[int32]execution.Instrument, base string) string {
	if len(units) == 0 {
		return base
	}
	currency := ""
	for _, unit := range units {
		if derivedUnit(unit) {
			return ""
		}
		if currency != "" && unit.SettlementCurrency != currency {
			return ""
		}
		currency = unit.SettlementCurrency
	}
	return currency
}

// declaresFunding reports whether an explicit unit is a perpetual: such an account must state how funding is
// settled.
func declaresFunding(units map[int32]execution.Instrument) bool {
	for _, unit := range units {
		if !derivedUnit(unit) && unit.HasPerpetualFunding() {
			return true
		}
	}
	return false
}

// completeTimeSeriesAccount finishes a time-series account declaration once its instruments are resolved
// (bindingUnits): the capital is the wallet amount in the account's settlement currency, and an account that
// holds perpetuals must have declared its funding policy.
func completeTimeSeriesAccount(root *config.Config, c *runner.Config) error {
	if c.StrategyID != "" {
		return nil
	}
	if c.InitialNAV <= 0 {
		nav := root.WalletAmounts[c.Manifest.Currency]
		if nav <= 0 || math.IsNaN(nav) || math.IsInf(nav, 0) {
			return fmt.Errorf("time-series execution: account %s settles in %s: explicit positive wallet_amounts.%s capital is required", c.AccountID, c.Manifest.Currency, c.Manifest.Currency)
		}
		c.InitialNAV, c.AccountInitialNAV = nav, nav
	}
	funding := false
	for _, unit := range c.Execution.Instruments {
		funding = funding || unit.HasPerpetualFunding()
	}
	policy := c.Manifest.Costs.FundingPolicy
	switch {
	case !funding && policy == "":
		// nothing to fund: stated explicitly so that every later check reads a decided policy
		c.Manifest.Costs.FundingPolicy = "explicit-zero"
	case funding && root.Env == core.RunEnvDryRun && policy != "explicit-zero":
		return errors.New("time-series execution: dry_run Hub requires funding_policy: explicit-zero until simulated funding ingestion is supported")
	case funding && root.Env == core.RunEnvProd && policy != "required-stream":
		return fmt.Errorf("time-series execution: account %s holds perpetual contracts: funding_policy: required-stream is required", c.AccountID)
	}
	return nil
}

func runTimeSeriesExecution(ctx context.Context, args *config.CmdArgs, spec *config.RunSpec, startup live.CryptoTraderStartupFunc) (result error) {
	if err := rejectExecutionDump(args); err != nil {
		return err
	}
	configs, err := buildTimeSeriesLiveConfigs(spec)
	if err != nil {
		return err
	}
	var accounts []string
	for account := range configs {
		accounts = append(accounts, account)
	}
	slices.Sort(accounts)
	if timeSeriesUsesHub(spec, accounts) {
		return runTimeSeriesHubSpec(ctx, args, spec, configs, accounts, startup)
	}
	if spec.Config().Root.Env == core.RunEnvDryRun {
		return errors.New("time-series execution: dry_run requires Hub paper execution; embedded live adapters are forbidden")
	}
	factories, err := resolveFactorLiveFactories(spec, accounts, "")
	if err != nil {
		return err
	}
	session, snapshot, openErr := openExplicitEntrySessionFromSpecContext(ctx, args, spec, "trade")
	if openErr != nil {
		return openErr
	}
	var bindings []FactorLiveBinding
	defer func() { result = errors.Join(result, closeFactorLiveSession(session, bindings)) }()
	// every account owner drives the session of its own broker (accounts.<name>.venue)
	if _, err := session.ensureVenues(snapshot, core.RunModeLive); err != nil {
		return err
	}
	if profileErr := session.startProfiles(); profileErr != nil {
		return profileErr
	}
	// Prepare all accounts before any strategy receives live observations.
	for _, account := range accounts {
		c := configs[account]
		venue, _, refused, resolveErr := session.resolveAccount(snapshot.View(), &c)
		if resolveErr != nil {
			return resolveErr
		}
		configs[account] = c
		binding, err := factories[account](ctx, venue.Exchange, snapshot, c)
		binding.venue, binding.refused = venue, refused
		bindings = append(bindings, binding)
		if err != nil {
			return err
		}
		if _, err := session.prepareMixedLiveBinding(snapshot, configs[account], &bindings[len(bindings)-1]); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, len(accounts))
	for i, account := range accounts {
		go func(c runner.Config, binding FactorLiveBinding) {
			results <- session.runTimeSeriesExecutionAccount(ctx, snapshot, c, binding, startup)
			cancel()
		}(configs[account], bindings[i])
	}
	for range accounts {
		result = errors.Join(result, <-results)
	}
	return result
}

func (s *explicitEntrySession) runTimeSeriesExecutionAccount(ctx context.Context, snapshot *config.Snapshot, c runner.Config, binding FactorLiveBinding, startup live.CryptoTraderStartupFunc) (result error) {
	journal := openRobotLifecycle(snapshot, binding.Account)
	defer finishRobotLifecycle(journal, &result)
	if binding.Legacy == nil || binding.Legacy.Bridge == nil || binding.Transport == nil || binding.Account.Account != c.AccountID || binding.Account.SettlementDomain != c.Manifest.Currency || binding.VerifyFunding == nil {
		return errors.New("time-series execution: complete verified account binding required")
	}
	if evidence, err := binding.VerifyFunding(ctx, c.Manifest.Costs.FundingPolicy); err != nil || evidence == "" {
		return errors.Join(errors.New("time-series execution: authoritative funding evidence required"), err)
	}
	venue, venueErr := s.bindingVenue(snapshot.View(), &binding, c.AccountID)
	if venueErr != nil {
		return venueErr
	}
	units := slices.Clone(binding.AccountInstruments)
	if len(units) == 0 {
		for sid, unit := range c.Execution.Instruments {
			units = append(units, execution.BanexgInstrument{Symbol: c.Snapshot.SIDMap[sid], Instrument: unit})
		}
	}
	for symbol, instrument := range binding.Legacy.Bridge.Instruments {
		found := false
		for _, unit := range units {
			found = found || unit.Symbol == symbol && sameFactorInstrument(unit.Instrument, instrument)
		}
		if !found {
			return fmt.Errorf("time-series execution: bridge instrument %s lacks matching account SDK units", symbol)
		}
	}
	if leverage, levErr := declaredAccountLeverage(snapshot.View(), c.AccountID); levErr != nil || leverage > 0 {
		return errors.Join(errors.New("time-series execution: declared leverage is applied by the Hub account owner; embedded execution providers do not support it"), levErr)
	}
	adapter, err := execution.NewBanexgAdapter(ctx, venue.Exchange, execution.BanexgAdapterConfig{Account: binding.Account, Instruments: units, Transport: binding.Transport, Absence: binding.Absence})
	if err != nil {
		return err
	}
	bridge := *binding.Legacy.Bridge
	// One shared reuse window for the bridge and the account's pending
	// execution: time-series consumers need a valid quote, not a fresh REST
	// book per read (see execution.EmbeddedQuoteReuse).
	observe := execution.ReuseRecentQuotes(adapter.Observe, execution.EmbeddedQuoteReuse)
	bridge.QuoteContext = func(ctx context.Context, id string, _ int64) (execution.VisibleQuote, error) {
		return observe(ctx, id)
	}
	bridge.OrderPolicy = execution.OrderPolicy{Mode: c.Execution.OrderMode, NearLimitBPS: c.Execution.NearLimitBPS, ProtectionMode: c.Execution.ProtectionMode}
	bridge.DefaultLimitPrice = adapter.DefaultLimitPrice
	if err := bridge.Validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(c.Execution.StorePath), 0755); err != nil {
		return err
	}
	if err := os.MkdirAll(c.Execution.SenderLeaseDir, 0755); err != nil {
		return err
	}
	catalog, err := data.RuntimeCatalogFromRegisteredSources()
	if err != nil {
		return err
	}
	for _, source := range binding.Sources {
		if err := catalog.RegisterDataSource(source); err != nil {
			return err
		}
	}
	cfg := mixedLiveAccountConfig(snapshot.View(), c.AccountID, mixedLivePolicies(s.runSpec, c.AccountID))
	cfg.APIServer = accountDashboardConfig(snapshot.View(), c.AccountID)
	sourceOptions, err := factorSourcePlanOptions(s.runSpec.Config().Data)
	if err != nil {
		return err
	}
	options := execution.SharedExecutionOptions{StorePath: c.Execution.StorePath, SenderLeaseDir: c.Execution.SenderLeaseDir, Adapter: adapter, AuthoritativeSnapshot: true, Instruments: ruleBoundUnits(units), SubmitGuard: biz.SubmitGuardOf(cfg)}
	options.TakeoverStrategy, err = executionTakeoverOwner(cfg, &bridge)
	if err != nil {
		return err
	}
	runtimeOptions := runtimepkg.Options{Context: ctx, Logger: s.logger, Config: cfg, DataDir: snapshot.DataDir, StrategyDir: snapshot.StrategyDir, Mode: core.RunModeLive, Env: cfg.Env, Markets: s.accountMarkets(venue), Storage: s.storage, Catalog: catalog, AccountOwnerKey: &binding.Account, SharedExecution: &options, SharedMarketData: true, SourcePlanOptions: sourceOptions, NetDisable: s.netDisable, DisplayLocation: snapshot.Location()}
	// The order facade is always biz.HubOrderMgr over an in-process Hub port.
	// The runtime borrows the account (via BorrowAccount below) and neither it
	// nor the Hub ever closes it twice.
	borrow, err := s.process.BorrowAccount(binding.Account, options)
	if err != nil {
		return err
	}
	defer borrow.Release()
	embedded, err := execution.NewEmbeddedHub(ctx, borrow.Service(), time.Second)
	if err != nil {
		return err
	}
	// Registered before the runtime: runs after rt.Close, once the
	// HubOrderMgr no longer polls the port.
	defer func() { result = errors.Join(result, embedded.Close()) }()
	hubBridge, err := tsHubLocalBridge(snapshot, binding.Account, bridge, embedded.Port())
	if err != nil {
		return err
	}
	hubBridge.Refused = binding.refused
	runtimeOptions.HubOrderBridge = hubBridge
	rt, err := s.process.NewRuntime(runtimeOptions)
	if err != nil {
		return err
	}
	defer func() { rt.Close(); rt.Join() }()
	// Notifications (rpc_channels) for this execution-backed runtime; never fails the robot.
	defer attachRuntimeNotifications(rt)()
	rt.Core.SetLogFile(s.logArgs.Logfile)
	warnIgnoredExecutionConfig(snapshot.View())
	// Embedded mode holds the account credentials. The execution-backed order
	// managers do not honour AccountConfig.NoTrade, so a failed check stops the
	// robot (fail closed) instead of silently trading a misconfigured account.
	if checkErr := s.verifyEmbeddedAccounts(rt.BizDeps()); checkErr != nil {
		return checkErr
	}
	for _, symbol := range binding.Symbols {
		if err := rt.Symbols.CacheChecked(symbol); err != nil {
			return err
		}
	}
	// start-up sync of the runtime's markets: instruments, then the configured names (Runtime.SyncMarkets)
	if syncErr := s.syncRuntime(ctx, rt); syncErr != nil {
		return syncErr
	}
	account := rt.SharedExecution()
	var instruments []execution.Instrument
	for _, unit := range units {
		instruments = append(instruments, unit.Instrument)
	}
	if err := account.RegisterAccountQuotes(instruments, func(ctx context.Context, id string, _ int64) (execution.VisibleQuote, error) {
		return observe(ctx, id)
	}, rt.Clock.TimeMS); err != nil {
		return err
	}
	strategies := map[execution.StrategyID]bool{}
	if binding.Legacy.automatic {
		for _, configured := range bridge.Strategies {
			strategies[configured.ID] = true
		}
	} else {
		for _, job := range binding.Legacy.Jobs {
			if job == nil || job.Strat == nil {
				return errors.New("time-series execution: incomplete legacy job")
			}
			configured, ok := bridge.Strategies[job.Strat.Name]
			if !ok {
				return errors.New("time-series execution: legacy job strategy is undeclared")
			}
			strategies[configured.ID] = true
		}
	}
	if err := account.ValidateAccountBindings(strategies); err != nil {
		return err
	}
	if binding.BootstrapCapital {
		if err := account.BootstrapCapital(ctx, binding.Legacy.capital, rt.Clock.TimeMS()); err != nil {
			return err
		}
	}
	if err := account.RecoverStartupOrders(ctx, journal); err != nil {
		return err
	}
	if err := adapter.RecoverCash(ctx, account); err != nil {
		return err
	}
	if err := account.ReconcileStartup("time-series-live-startup", rt.Clock.TimeMS(), journal); err != nil {
		return err
	}
	if err := account.StartObservedReports(ctx, journal); err != nil {
		return err
	}
	if err := bindTimeSeriesJobs(func() error {
		if binding.Legacy.automatic {
			return loadMixedLiveJobs(rt, &binding)
		}
		return rt.BindFactorLegacyJobs(binding.Legacy.Jobs, binding.Legacy.Subscriptions)
	}); err != nil {
		return err
	}
	trader, traderErr := live.NewCryptoTraderWithRuntimeDeps(rt.BizDeps())
	if traderErr != nil {
		return traderErr
	}
	// Scripts must be installed before StartWebAPI: the MCP registry is built there.
	if err := startScriptHost(trader); err != nil {
		return err
	}
	// The dashboard reads this runtime's projected orders and archived history.
	trader.SetDashboardLifecycle(c.AccountID, journal, nil)
	if apiErr := trader.StartWebAPI(); apiErr != nil {
		return apiErr
	}
	if startup != nil {
		if err := startup(ctx, trader); err != nil {
			return err
		}
	}
	rt.NotifyStarted()
	provider, providerErr := rt.NewFactorLiveProvider(func(*orm.DataSeries) {}, nil)
	if providerErr != nil {
		return providerErr
	}
	installation, err := rt.InstallTimeSeriesLive(provider)
	if err != nil {
		return err
	}
	defer func() { installation.Stop(); result = errors.Join(result, installation.Join()) }()
	startExecutionRobotCrons(rt, trader, provider, binding.Legacy.Subscriptions)
	reports, err := account.ReportErrors()
	if err != nil {
		return err
	}
	// Funding is recovered by the account's private report worker (on demand
	// after a cash mismatch and at least every few minutes, tolerating transient
	// venue errors). A separate 5s poll here exhausted the venue's income rate
	// limit and froze the account on the first transient failure.
	//
	// A failed HubOrderMgr stops the runtime; the account is frozen below.
	runtimeDone := rt.Context().Done()
	defer journal.BeginStop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-runtimeDone:
			err := hubRobotRuntimeError(rt, c.AccountID)
			if manager, ok := biz.GetOdMgrWithState(rt.Trading, c.AccountID).(*biz.HubOrderMgr); ok && manager.LastError() != nil {
				err = errors.Join(err, account.FreezeFailure("time-series-hub-facade-error", rt.Clock.TimeMS()))
			}
			return err
		case err := <-reports:
			return err
		case err := <-installation.Errors():
			return errors.Join(err, account.FreezeFailure("time-series-source-error", rt.Clock.TimeMS()))
		}
	}
}

// bindTimeSeriesJobs runs the job binding. The Hub order manager is built there
// and its constructor panics when the one-time legacy checkpoint import refuses
// an unmappable order; that must fail this account's startup with the cause, not
// crash the process.
func bindTimeSeriesJobs(bind func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("time-series execution: Hub order manager startup failed: %v", recovered)
		}
	}()
	return bind()
}
