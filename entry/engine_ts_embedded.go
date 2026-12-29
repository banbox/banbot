package entry

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datalive "github.com/banbox/banbot/data/live"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	venuepkg "github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/lifecycle"
	runtimepkg "github.com/banbox/banbot/runtime"
)

// buildTimeSeriesLiveConfigs resolves the execution declaration of every account of a time-series live run (see
// resolveTSExecution) into runner configurations. These declarations describe an account, not a synthetic factor
// strategy; nothing a plain bot configuration can tell is asked of the user, and every explicit key wins.
func buildTimeSeriesLiveConfigs(spec *config.Spec) (map[string]runner.Config, error) {
	u := spec.View()
	if (!core.RealEnv(u.Env) && u.Env != core.RunEnvDryRun) || len(u.Markets) == 0 {
		return nil, errors.New("time-series execution: Hub execution requires a prod, test or dry_run account and configured markets")
	}
	decls, byAccount, err := resolveTimeSeriesAccounts(spec)
	if err != nil {
		return nil, err
	}
	if failed := issueError(flattenIssues(byAccount)); failed != nil {
		return nil, failed
	}
	if len(decls) == 0 {
		return nil, errors.New("time-series execution: no configured trading strategy")
	}
	result := make(map[string]runner.Config, len(decls))
	for account, decl := range decls {
		result[account] = decl.runnerConfig(u)
	}
	return result, nil
}

// resolveTimeSeriesAccounts resolves the declaration of every account the time-series policies trade on, with the
// problems found per account (including what two accounts must not share).
func resolveTimeSeriesAccounts(spec *config.Spec) (map[string]*tsExecutionDecl, map[string][]config.Issue, error) {
	u := spec.View()
	decls := map[string]*tsExecutionDecl{}
	byAccount := map[string][]config.Issue{}
	for _, policy := range u.Policies {
		if policy.Engine != config.EngineTimeSeries {
			continue
		}
		accounts, err := u.PolicyAccounts(policy)
		if err != nil {
			return nil, nil, err
		}
		for _, account := range accounts {
			if _, exists := decls[account]; exists {
				continue
			}
			decl, found := resolveTSExecution(spec, u, account)
			decls[account] = decl
			if len(found) > 0 {
				byAccount[account] = found
			}
		}
	}
	duplicateStoreIssues(spec, u, decls, byAccount)
	sharedCapitalIssues(u, decls, byAccount)
	return decls, byAccount, nil
}

// flattenIssues lists the per-account problems in account order.
func flattenIssues(byAccount map[string][]config.Issue) []config.Issue {
	var all []config.Issue
	for _, account := range slices.Sorted(maps.Keys(byAccount)) {
		all = append(all, byAccount[account]...)
	}
	return all
}

// duplicateStoreIssues refuses two accounts that would write one ledger file: one account, one ledger (the sender
// lease directory is shared by design, its leases are keyed by the account). The later account of the pair gets the
// issue. An account that trades through the Hub has no robot-side store (the host chooses the Hub's paths), so it is
// not checked.
func duplicateStoreIssues(spec *config.Spec, u *config.Config, decls map[string]*tsExecutionDecl, byAccount map[string][]config.Issue) {
	owner := map[string]string{}
	for _, account := range slices.Sorted(maps.Keys(decls)) {
		if timeSeriesUsesHub(spec, []string{account}) {
			continue
		}
		path := decls[account].Execution.StorePath
		if path == "" {
			continue
		}
		path = filepath.Clean(path)
		if first, taken := owner[path]; taken {
			field := "execution.store"
			if _, ok := u.AccountExecution[account]["store"]; ok {
				field = "accounts." + account + ".store"
			}
			byAccount[account] = append(byAccount[account], *config.NewIssue(CodeExecutionStoreDuplicate, field, "time-series execution: accounts %s and %s would write the same ledger store; give every account its own store (or leave it unset)", first, account))
			continue
		}
		owner[path] = account
	}
}

// sharedCapitalIssues refuses, in a real run (prod, test), two accounts that settle in one currency and both inherit
// the top-level wallet_amounts: the top-level amount is one budget that is never split, so each account would read
// all of it and the risk budget of the bot would be a multiple of what was allocated. Every account that inherits
// the shared amount gets the issue; the fix is accounts.<name>.wallet_amounts for each of them. A paper run
// (dry_run) keeps one ledger per account and puts no real money behind it, so each account starts with the amount.
func sharedCapitalIssues(u *config.Config, decls map[string]*tsExecutionDecl, byAccount map[string][]config.Issue) {
	if !core.RealEnv(u.Env) {
		return
	}
	sharing := map[string][]string{}
	for _, account := range slices.Sorted(maps.Keys(decls)) {
		if d := decls[account]; d.Capital > 0 && !d.CapitalOwn {
			sharing[d.Settlement] = append(sharing[d.Settlement], account)
		}
	}
	for _, currency := range slices.Sorted(maps.Keys(sharing)) {
		accounts := sharing[currency]
		if len(accounts) < 2 {
			continue
		}
		for _, account := range accounts {
			byAccount[account] = append(byAccount[account], *config.NewIssue(CodeExecutionCapitalShared, "accounts."+account+".wallet_amounts."+currency,
				"time-series execution: accounts %s settle in %s and all read the one wallet_amounts.%s, which is not split between accounts: write accounts.<name>.wallet_amounts.%s for each of them (the amount allocated to that account)",
				strings.Join(accounts, ", "), currency, currency, currency))
		}
	}
}

// runnerConfig is the account declaration the run binds: the capital, the effective execution keys and the SID map
// of the declared and derived instruments.
func (d *tsExecutionDecl) runnerConfig(u *config.Config) runner.Config {
	c := runner.Config{
		AccountConfig: runner.AccountConfig{AccountID: d.Account},
		DecisionConfig: runner.DecisionConfig{
			ExpiryMS: 60_000,
		},
		InputConfig: runner.InputConfig{
			FundingSource: "execution_funding",
		},
	}
	c.Execution = d.Execution
	c.Manifest.Costs.FundingPolicy = d.FundingPolicy
	c.Manifest.Currency = d.Settlement
	c.InitialNAV, c.AccountInitialNAV = d.Capital, d.Capital
	c.Snapshot.SIDMap = d.SIDMap()
	return c
}

const errDryRunFundingPolicy = "time-series execution: dry_run funding_policy must be venue-rate (funding from the venue's funding-rate feed, zero with a warning when the venue has none) or explicit-zero (no funding)"

// paperFundingPolicy reports whether a dry_run time-series account may declare policy ("" only when allowEmpty).
func paperFundingPolicy(policy string, allowEmpty bool) bool {
	return policy == config.FundingVenueRate || policy == config.FundingExplicitZero || allowEmpty && policy == ""
}

// inverseBaseError refuses a coin-margined account whose base_currency is not its settlement currency. base_currency
// is one value per configuration, so contracts settled in another coin need their own configuration and process.
func inverseBaseError(account, settlement, base string) error {
	return fmt.Errorf("time-series execution: account %s holds coin-margined contracts settled in %s: set base_currency: %s and write stake_amount and wallet_amounts in %s (base_currency %s amounts are not converted; contracts settled in another coin need their own configuration)", account, settlement, settlement, settlement, base)
}

// completeTimeSeriesAccount finishes a time-series account declaration once its instruments are resolved
// (bindingUnits): the capital is the wallet amount in the account's settlement currency, and the funding policy is
// decided from the account's own units when it is not written: required-stream for a real account holding
// perpetuals, venue-rate for a paper one, explicit-zero when nothing is funded. Only a written policy that
// contradicts the units is an error; there is never a silent zero for a funded account.
func completeTimeSeriesAccount(root *config.Config, c *runner.Config) error {
	if c.StrategyID != "" {
		return nil
	}
	if c.InitialNAV <= 0 {
		nav, _ := root.AccountCapital(c.AccountID, c.Manifest.Currency)
		if nav <= 0 || math.IsNaN(nav) || math.IsInf(nav, 0) {
			return fmt.Errorf("time-series execution: account %s settles in %s: explicit positive wallet_amounts.%s capital is required", c.AccountID, c.Manifest.Currency, c.Manifest.Currency)
		}
		c.InitialNAV, c.AccountInitialNAV = nav, nav
	}
	funding := false
	for _, unit := range c.Execution.Instruments {
		funding = funding || unit.HasPerpetualFunding()
		// EnterReq amounts (stake_amount, LegalCost) are in base_currency, but the time-series owner sizes orders
		// in the settlement currency without FX conversion: a coin-margined account quoted in USD would order in coin.
		if unit.IsInverse() && root.BaseCurrency != "" && !strings.EqualFold(root.BaseCurrency, c.Manifest.Currency) {
			return inverseBaseError(c.AccountID, c.Manifest.Currency, root.BaseCurrency)
		}
	}
	policy := c.Manifest.Costs.FundingPolicy
	switch {
	case !funding && policy == "":
		// nothing to fund: stated explicitly so that every later check reads a decided policy
		c.Manifest.Costs.FundingPolicy = "explicit-zero"
	case funding && root.Env == core.RunEnvDryRun && policy == "":
		// a paper account follows the venue's funding unless the user chose explicit-zero
		c.Manifest.Costs.FundingPolicy = config.FundingVenueRate
	case funding && root.Env == core.RunEnvDryRun && !paperFundingPolicy(policy, false):
		return errors.New(errDryRunFundingPolicy)
	case funding && core.RealEnv(root.Env) && policy == "":
		// a real account settles perpetual funding from the venue stream; the verified binding (VerifyFunding) still
		// has to prove it before the account trades
		c.Manifest.Costs.FundingPolicy = "required-stream"
	case funding && core.RealEnv(root.Env) && policy != "required-stream":
		return fmt.Errorf("time-series execution: account %s holds perpetual contracts: funding_policy: required-stream is required", c.AccountID)
	}
	return nil
}

// runTimeSeriesExecutionAccount runs one embedded time-series account owner: plan (validation), assemble
// (adapter, bridge, runtime options), launch, run.
func (s *explicitEntrySession) runTimeSeriesExecutionAccount(ctx context.Context, snapshot *config.Spec, c runner.Config, binding FactorLiveBinding, startup runtimepkg.ShellStartupFunc) (result error) {
	journal := s.openRobotLifecycle(snapshot, binding.Account)
	defer finishRobotLifecycle(journal, &result)
	plan, err := s.planTimeSeriesExecution(ctx, snapshot, c, &binding)
	if err != nil {
		return err
	}
	asm, err := s.assembleTimeSeriesExecution(ctx, snapshot, c, &binding, plan)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, asm.release()) }()
	launcher := s.liveLauncher(TopologyEmbedded)
	handle, err := launcher.Open(ctx, LiveRobot{Account: c.AccountID, Snapshot: snapshot, Options: asm.options, Symbols: binding.Symbols, Journal: journal, Startup: startup,
		Prepare:  func(rt *runtimepkg.Runtime) error { return asm.bringUp(ctx, rt, c, &binding, journal) },
		BindJobs: tsJobsBinder(&binding)})
	if err != nil {
		return err
	}
	defer handle.Shutdown()
	account := handle.Runtime.SharedExecution()
	installation, err := installTimeSeriesData(launcher, handle, &binding)
	if err != nil {
		return err
	}
	defer func() { installation.Stop(); result = errors.Join(result, installation.Join()) }()
	reports, err := account.ReportErrors()
	if err != nil {
		return err
	}
	defer journal.BeginStop()
	s.markStarted()
	return unmanagedPositions(handle.Runtime, c.AccountID, waitTimeSeriesEmbedded(ctx, handle.Runtime, account, installation, reports, c.AccountID))
}

// timeSeriesExecutionPlan is the validated account facts of an embedded time-series robot.
type timeSeriesExecutionPlan struct {
	venue *accountVenue
	units []venue.BanexgInstrument
}

// planTimeSeriesExecution validates the account binding and resolves its instrument units. It creates no
// resource apart from the funding evidence request.
func (s *explicitEntrySession) planTimeSeriesExecution(ctx context.Context, snapshot *config.Spec, c runner.Config, binding *FactorLiveBinding) (timeSeriesExecutionPlan, error) {
	var plan timeSeriesExecutionPlan
	if binding.TS == nil || binding.TS.Bridge == nil || binding.Transport == nil || binding.Account.Account != c.AccountID || binding.Account.SettlementDomain != c.Manifest.Currency || binding.VerifyFunding == nil {
		return plan, errors.New("time-series execution: complete verified account binding required")
	}
	if evidence, err := binding.VerifyFunding(ctx, c.Manifest.Costs.FundingPolicy); err != nil || evidence == "" {
		return plan, errors.Join(errors.New("time-series execution: authoritative funding evidence required"), err)
	}
	venue, venueErr := s.bindingVenue(snapshot.View(), binding, c.AccountID)
	if venueErr != nil {
		return plan, venueErr
	}
	plan.venue = venue
	plan.units = slices.Clone(binding.AccountInstruments)
	if len(plan.units) == 0 {
		for sid, unit := range c.Execution.Instruments {
			plan.units = append(plan.units, venuepkg.BanexgInstrument{Symbol: c.Snapshot.SIDMap[sid], Instrument: unit})
		}
	}
	for symbol, instrument := range binding.TS.Bridge.Instruments {
		found := false
		for _, unit := range plan.units {
			found = found || unit.Symbol == symbol && sameFactorInstrument(unit.Instrument, instrument)
		}
		if !found {
			return plan, fmt.Errorf("time-series execution: bridge instrument %s lacks matching account SDK units", symbol)
		}
	}
	if leverage, levErr := declaredAccountLeverage(snapshot.View(), c.AccountID); levErr != nil || leverage > 0 && !spotSession(snapshot.View(), c.AccountID) {
		return plan, errors.Join(errors.New("time-series execution: declared leverage is applied by the Hub account owner; embedded execution providers do not support it"), levErr)
	}
	return plan, nil
}

// timeSeriesExecutionAssembly is the wired (not yet started) account owner of an embedded robot.
type timeSeriesExecutionAssembly struct {
	options runtimepkg.Options
	adapter *venue.BanexgAdapter
	bridge  biz.SharedOrderBridgeConfig
	units   []venue.BanexgInstrument
	observe func(context.Context, string) (ledger.VisibleQuote, error)
	release func() error
}

// assembleTimeSeriesExecution wires the account owner of an embedded time-series robot: the venue adapter, the
// strategy bridge, the shared execution options and the in-process Hub port the order manager trades through.
// release closes the Hub port and the borrowed account after the runtime has shut down.
func (s *explicitEntrySession) assembleTimeSeriesExecution(ctx context.Context, snapshot *config.Spec, c runner.Config, binding *FactorLiveBinding, plan timeSeriesExecutionPlan) (asm *timeSeriesExecutionAssembly, err error) {
	asm = &timeSeriesExecutionAssembly{units: plan.units, release: func() error { return nil }}
	asm.adapter, err = venue.NewBanexgAdapter(ctx, plan.venue.Exchange, venue.BanexgAdapterConfig{Account: binding.Account, Instruments: plan.units, Transport: binding.Transport, Absence: binding.Absence})
	if err != nil {
		return nil, err
	}
	asm.bridge = *binding.TS.Bridge
	// One shared reuse window for the bridge and the account's pending
	// execution: time-series consumers need a valid quote, not a fresh REST
	// book per read (see exacct.EmbeddedQuoteReuse).
	asm.observe = exacct.ReuseRecentQuotes(asm.adapter.Observe, exacct.EmbeddedQuoteReuse)
	asm.bridge.QuoteContext = func(ctx context.Context, id string, _ int64) (ledger.VisibleQuote, error) {
		return asm.observe(ctx, id)
	}
	asm.bridge.OrderPolicy = ledger.OrderPolicy{Mode: c.Execution.OrderMode, NearLimitBPS: c.Execution.NearLimitBPS, ProtectionMode: c.Execution.ProtectionMode}
	asm.bridge.DefaultLimitPrice = asm.adapter.DefaultLimitPrice
	if err = asm.bridge.Validate(); err != nil {
		return nil, err
	}
	for _, dir := range []string{filepath.Dir(c.Execution.StorePath), c.Execution.SenderLeaseDir} {
		if err = os.MkdirAll(dir, 0755); err != nil {
			return nil, err
		}
	}
	catalog, err := bindingCatalog(binding)
	if err != nil {
		return nil, err
	}
	cfg := s.liveAccountConfig(snapshot, c.AccountID)
	sourceOptions, err := factorSourcePlanOptions(s.runSpec.View().Data)
	if err != nil {
		return nil, err
	}
	options := exacct.SharedExecutionOptions{StorePath: c.Execution.StorePath, SenderLeaseDir: c.Execution.SenderLeaseDir, Adapter: asm.adapter, AuthoritativeSnapshot: true, Instruments: ruleBoundUnits(plan.units), SubmitGuard: orders.SubmitGuardOf(cfg), EntryGate: orders.EntryGateOf(cfg), LateFeeCap: orders.LateFeeCapOf(cfg), Lease: botlease.Process()}
	if options.TakeoverStrategy, err = executionTakeoverOwner(cfg, &asm.bridge); err != nil {
		return nil, err
	}
	asm.options = s.liveRuntimeOptions(ctx, snapshot, cfg, plan.venue, catalog, sourceOptions)
	asm.options.AccountOwnerKey, asm.options.SharedExecution, asm.options.SharedMarketData = &binding.Account, &options, true
	// The order facade is always orders.TSOrderMgr over an in-process Hub port.
	// The runtime borrows the account (via BorrowAccount below) and neither it
	// nor the Hub ever closes it twice.
	borrow, err := s.process.BorrowAccount(binding.Account, options)
	if err != nil {
		return nil, err
	}
	embedded, err := hub.NewEmbeddedHub(ctx, snapshot.View().Env, borrow.Service(), time.Second)
	if err != nil {
		borrow.Release()
		return nil, err
	}
	// Closed after the runtime: the TSOrderMgr no longer polls the port.
	asm.release = func() error { err := embedded.Close(); borrow.Release(); return err }
	hubBridge, err := tsHubLocalBridge(snapshot, binding.Account, asm.bridge, embedded.Port())
	if err != nil {
		return nil, errors.Join(err, asm.release())
	}
	hubBridge.Refused = binding.refused
	asm.options.HubOrderBridge = hubBridge
	return asm, nil
}

// timeSeriesStrategies lists the strategy IDs the account's bridge and TS jobs bind.
func timeSeriesStrategies(bridge *biz.SharedOrderBridgeConfig, ts *FactorTSLiveBinding, scope string) (map[ledger.StrategyID]bool, error) {
	strategies := map[ledger.StrategyID]bool{}
	if ts.automatic {
		for _, configured := range bridge.Strategies {
			strategies[configured.ID] = true
		}
		return strategies, nil
	}
	for _, job := range ts.Jobs {
		if job == nil || job.Strat == nil {
			return nil, fmt.Errorf("%s: incomplete TS job", scope)
		}
		configured, ok := bridge.Strategies[job.Strat.Name]
		if !ok {
			return nil, fmt.Errorf("%s: TS job strategy is undeclared", scope)
		}
		strategies[configured.ID] = true
	}
	return strategies, nil
}

// bringUp is the account bring-up of an embedded robot after the market sync: quote sources, strategy bindings,
// capital, startup order recovery, cash recovery, reconciliation and the observed report workers.
func (a *timeSeriesExecutionAssembly) bringUp(ctx context.Context, rt *runtimepkg.Runtime, c runner.Config, binding *FactorLiveBinding, journal *lifecycle.Journal) error {
	account := rt.SharedExecution()
	instruments := make([]ledger.Instrument, 0, len(a.units))
	for _, unit := range a.units {
		instruments = append(instruments, unit.Instrument)
	}
	if err := account.RegisterAccountQuotes(instruments, func(ctx context.Context, id string, _ int64) (ledger.VisibleQuote, error) {
		return a.observe(ctx, id)
	}, rt.Clock.TimeMS); err != nil {
		return err
	}
	// The TS jobs are bound after the bring-up (Launcher stage bind); automatic bindings declare theirs up front.
	strategies, err := timeSeriesStrategies(&a.bridge, binding.TS, "time-series execution")
	if err != nil {
		return err
	}
	if err := account.ValidateAccountBindings(strategies); err != nil {
		return err
	}
	if binding.BootstrapCapital {
		if err := account.BootstrapDeclaredCapital(ctx, binding.TS.capital, dnum.NewFromFloat(mixedPolicyNAV(c)), rt.Clock.TimeMS()); err != nil {
			return err
		}
	}
	if err := startupAccountChecks(ctx, account, a.adapter.RecoverCash, "time-series-live-startup", rt.Clock.TimeMS, journal); err != nil {
		return err
	}
	return account.StartObservedReports(ctx, journal)
}

// waitTimeSeriesEmbedded ends with the context, the runtime (a failed TSOrderMgr), the account's report worker
// or the market data subscription; a failed order manager or source freezes the account.
//
// Funding is recovered by the account's private report worker (on demand after a cash mismatch and at least
// every few minutes, tolerating transient venue errors). A separate 5s poll here exhausted the venue's income
// rate limit and froze the account on the first transient failure.
func waitTimeSeriesEmbedded(ctx context.Context, rt *runtimepkg.Runtime, account *exacct.SharedAccountBorrow, installation *datalive.SubscriptionInstallation, reports <-chan error, accountID string) error {
	runtimeDone := rt.Context().Done()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-runtimeDone:
		err := hubRobotRuntimeError(rt, accountID)
		if manager, ok := biz.GetOdMgr(rt.Trading, accountID).(*orders.TSOrderMgr); ok && manager.LastError() != nil {
			err = errors.Join(err, account.FreezeFailure("time-series-hub-facade-error", rt.Clock.TimeMS()))
		}
		return err
	case err := <-reports:
		return err
	case err := <-installation.Errors():
		return errors.Join(err, account.FreezeFailure("time-series-source-error", rt.Clock.TimeMS()))
	}
}

// bindTimeSeriesJobs runs the job binding. The Hub order manager is built there
// and its constructor panics when the one-time TS checkpoint import refuses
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
