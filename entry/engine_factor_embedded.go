package entry

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/lifecycle"
	runtimepkg "github.com/banbox/banbot/runtime"
)

func (s *explicitEntrySession) runFactorsLive(ctx context.Context, snapshot *config.Spec, configs []runner.Config, binding FactorLiveBinding, out io.Writer, sourceOptions ...datasource.SubscriptionPlanOptions) (resultErr error) {
	return s.runFactorsLiveWithStartup(ctx, snapshot, configs, binding, out, nil, sourceOptions...)
}

// runFactorsLiveWithStartup runs one embedded factor account owner: plan (validation), assemble (adapter,
// bridges, runtime options), launch, run the engines.
func (s *explicitEntrySession) runFactorsLiveWithStartup(ctx context.Context, snapshot *config.Spec, configs []runner.Config, binding FactorLiveBinding, out io.Writer, startup runtimepkg.ShellStartupFunc, sourceOptions ...datasource.SubscriptionPlanOptions) (resultErr error) {
	c, venue, err := s.checkFactorLiveBinding(snapshot, configs, &binding)
	if err != nil {
		return err
	}
	journal := s.openRobotLifecycle(snapshot, binding.Account)
	defer finishRobotLifecycle(journal, &resultErr)
	plan, err := s.planFactorLive(ctx, snapshot, c, configs, &binding, venue)
	if err != nil {
		return err
	}
	var planOptions datasource.SubscriptionPlanOptions
	if len(sourceOptions) > 0 {
		planOptions = sourceOptions[0]
	}
	asm, err := s.assembleFactorLive(ctx, snapshot, plan, &binding, planOptions)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, asm.release()) }()
	launcher := s.liveLauncher(TopologyEmbedded)
	handle, err := launcher.Open(ctx, LiveRobot{Account: c.AccountID, Snapshot: snapshot, Options: asm.options, Symbols: binding.Symbols, Journal: journal, Startup: startup,
		Prepare:  func(rt *runtimepkg.Runtime) error { return asm.bringUp(ctx, rt, plan, &binding, journal) },
		BindJobs: tsJobsBinder(&binding)})
	if err != nil {
		return err
	}
	defer handle.Shutdown()
	return runEmbeddedFactorEngines(ctx, launcher, handle, asm, plan, &binding, journal, out)
}

// checkFactorLiveBinding is the resource-free validation of a factor live account: the configs, the verified
// binding metadata and the account's venue.
func (s *explicitEntrySession) checkFactorLiveBinding(snapshot *config.Spec, configs []runner.Config, binding *FactorLiveBinding) (runner.Config, *accountVenue, error) {
	for _, cfg := range configs {
		if err := validateFactorLiveConfig(cfg); err != nil {
			return runner.Config{}, nil, err
		}
	}
	c, err := factorLiveAccountConfig(configs)
	if err != nil {
		return c, nil, err
	}
	if len(c.Chunks) != 0 || binding.Record == nil || binding.Transport == nil || binding.Account.Account != c.AccountID || binding.Account.SettlementDomain != c.Manifest.Currency {
		return c, nil, errors.New("factor: live requires current record metadata, verified transport and matching account/currency")
	}
	if snapshot == nil || snapshot.View() == nil || s.liveMarkets() == nil {
		return c, nil, errors.New("factor: live runtime exchange configuration required")
	}
	venue, venueErr := s.bindingVenue(snapshot.View(), binding, c.AccountID)
	if venueErr != nil {
		return c, nil, venueErr
	}
	return c, venue, nil
}

// factorLivePlan is the validated account facts of an embedded factor robot.
type factorLivePlan struct {
	c         runner.Config
	configs   []runner.Config
	venue     *accountVenue
	policy    string
	tsCapital map[ledger.StrategyID]dnum.Dec
	autoTS    bool
	units     []venue.BanexgInstrument
}

// planFactorLive prepares the strategy configs, the mixed time-series binding, the funding evidence and the
// account's instrument units. It creates no runtime resource.
func (s *explicitEntrySession) planFactorLive(ctx context.Context, snapshot *config.Spec, c runner.Config, configs []runner.Config, binding *FactorLiveBinding, venue *accountVenue) (*factorLivePlan, error) {
	plan := &factorLivePlan{c: c, venue: venue, configs: append([]runner.Config(nil), configs...), policy: c.Manifest.Costs.FundingPolicy}
	for index, cfg := range plan.configs {
		if err := runner.ValidateLiveConfig(cfg); err != nil {
			return nil, err
		}
		prepared, err := runner.PreparePortfolioConfig(cfg)
		if err != nil {
			return nil, err
		}
		if err := bindFactorLiveGrid(&prepared, binding.Symbols); err != nil {
			return nil, err
		}
		plan.configs[index] = prepared
	}
	var err error
	if plan.tsCapital, err = s.prepareMixedLiveBinding(snapshot, c, binding); err != nil {
		return nil, err
	}
	plan.autoTS = binding.TS != nil && binding.TS.automatic
	if (plan.policy != "explicit-zero" && plan.policy != "required-stream") || binding.VerifyFunding == nil {
		return nil, errors.New("factor: live funding policy requires verified session evidence")
	}
	if evidence, err := binding.VerifyFunding(ctx, plan.policy); err != nil {
		return nil, err
	} else if evidence == "" {
		return nil, errors.New("factor: funding session evidence absent")
	}
	if plan.units, err = factorLiveUnits(c, binding); err != nil {
		return nil, err
	}
	return plan, nil
}

// factorLiveUnits merges the account's SDK units with the explicit execution units of the strategy and checks
// that every required SID has units and every unit identity is valid and unique.
func factorLiveUnits(c runner.Config, binding *FactorLiveBinding) ([]venue.BanexgInstrument, error) {
	e := c.Execution
	units := make([]venue.BanexgInstrument, 0, len(e.Instruments))
	units = append(units, binding.AccountInstruments...)
	for sid, unit := range e.Instruments {
		symbol := binding.Symbols[sid]
		if symbol == nil || symbol.ID != sid || symbol.Symbol == "" || c.Snapshot.SIDMap[sid] != symbol.Symbol {
			return nil, fmt.Errorf("factor: live SID %d missing symbol/manifest mapping", sid)
		}
		found := false
		for _, existing := range units {
			if existing.Instrument.ID == unit.ID {
				a, _ := json.Marshal(existing.Instrument)
				b, _ := json.Marshal(unit)
				if existing.Symbol != symbol.Symbol || string(a) != string(b) {
					return nil, errors.New("factor: conflicting explicit account instrument mapping")
				}
				found = true
			}
		}
		if !found {
			units = append(units, venue.BanexgInstrument{Symbol: symbol.Symbol, Instrument: unit})
		}
	}
	required := append([]int32(nil), c.Snapshot.Universe.Tracked...)
	for _, sid := range c.Snapshot.Universe.Investable {
		if slices.Contains(c.Snapshot.Universe.Tradable, sid) {
			required = append(required, sid)
		}
	}
	for _, sid := range required {
		if _, ok := e.Instruments[sid]; !ok {
			return nil, fmt.Errorf("factor: execution live SID %d has no instrument units", sid)
		}
	}
	unitIDs, unitSymbols := map[string]bool{}, map[string]bool{}
	for _, unit := range units {
		if err := unit.Instrument.Validate(); err != nil {
			return nil, err
		}
		if unit.Symbol == "" || strings.TrimSpace(unit.Symbol) != unit.Symbol || unit.Instrument.SettlementCurrency != binding.Account.SettlementDomain || unitIDs[unit.Instrument.ID] || unitSymbols[unit.Symbol] {
			return nil, errors.New("factor: invalid or duplicate account instrument mapping")
		}
		unitIDs[unit.Instrument.ID], unitSymbols[unit.Symbol] = true, true
	}
	return units, nil
}

// factorLiveAssembly is the wired (not yet started) account owner of an embedded factor robot.
type factorLiveAssembly struct {
	options   runtimepkg.Options
	cfg       *config.Config
	adapter   *venue.BanexgAdapter
	observe   func(context.Context, string) (ledger.VisibleQuote, error)
	bridge    *biz.SharedOrderBridgeConfig
	hubBridge *biz.HubOrderBridgeConfig
	release   func() error
}

// assembleFactorLive wires the account owner: the venue adapter, the time-series bridge of a mixed account, the
// shared execution options and, for a mixed account, the in-process Hub port its order manager trades through.
func (s *explicitEntrySession) assembleFactorLive(ctx context.Context, snapshot *config.Spec, plan *factorLivePlan, binding *FactorLiveBinding, planOptions datasource.SubscriptionPlanOptions) (asm *factorLiveAssembly, err error) {
	e := plan.c.Execution
	asm = &factorLiveAssembly{release: func() error { return nil }}
	for _, dir := range []string{filepath.Dir(e.StorePath), e.SenderLeaseDir} {
		if err = os.MkdirAll(dir, 0755); err != nil {
			return nil, err
		}
	}
	asm.adapter, err = venue.NewBanexgAdapter(ctx, plan.venue.Exchange, venue.BanexgAdapterConfig{Account: binding.Account, Instruments: plan.units, Transport: binding.Transport, Absence: binding.Absence})
	if err != nil {
		return nil, err
	}
	// One reuse window shared by the bridge quote and the account quote source.
	asm.observe = exacct.ReuseRecentQuotes(asm.adapter.Observe, exacct.EmbeddedQuoteReuse)
	catalog, err := bindingCatalog(binding)
	if err != nil {
		return nil, err
	}
	asm.cfg = s.liveAccountConfig(snapshot, plan.c.AccountID)
	opts := exacct.SharedExecutionOptions{StorePath: e.StorePath, SenderLeaseDir: e.SenderLeaseDir, Adapter: asm.adapter, AuthoritativeSnapshot: true, Instruments: ruleBoundUnits(plan.units), SubmitGuard: orders.SubmitGuardOf(asm.cfg), EntryGate: orders.EntryGateOf(asm.cfg), LateFeeCap: orders.LateFeeCapOf(asm.cfg), Lease: botlease.Process()}
	if binding.TS != nil {
		if asm.bridge, err = asm.tsBridge(binding, plan); err != nil {
			return nil, err
		}
	}
	if opts.TakeoverStrategy, err = executionTakeoverOwner(asm.cfg, asm.bridge); err != nil {
		return nil, err
	}
	asm.options = s.liveRuntimeOptions(ctx, snapshot, asm.cfg, plan.venue, catalog, planOptions)
	asm.options.AccountOwnerKey, asm.options.SharedExecution, asm.options.SharedMarketData = &binding.Account, &opts, true
	if asm.bridge == nil {
		return asm, nil
	}
	// The time-series part of a mixed account trades through orders.TSOrderMgr
	// over an in-process Hub port onto this very account (the shared order bridge is
	// backtest-only). The factor runner keeps using the borrowed account
	// directly, with strategy IDs distinct from the bridge's.
	borrow, err := s.process.BorrowAccount(binding.Account, opts)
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
	if asm.hubBridge, err = tsHubLocalBridge(snapshot, binding.Account, *asm.bridge, embedded.Port()); err != nil {
		return nil, errors.Join(err, asm.release())
	}
	asm.options.HubOrderBridge = asm.hubBridge
	return asm, nil
}

// tsBridge is the strategy bridge of the time-series part of a mixed account.
func (a *factorLiveAssembly) tsBridge(binding *FactorLiveBinding, plan *factorLivePlan) (*biz.SharedOrderBridgeConfig, error) {
	if binding.TS.Bridge == nil || !plan.autoTS && len(binding.TS.Jobs) == 0 {
		return nil, errors.New("factor: TS bridge and configured jobs required")
	}
	bridge := *binding.TS.Bridge
	for _, instrument := range bridge.Instruments {
		found := false
		for _, unit := range plan.units {
			if unit.Instrument.ID == instrument.ID {
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("factor: TS instrument %s requires explicit account SDK mapping", instrument.ID)
		}
	}
	// The runtime registers this function as the account's quote source (the
	// first registration wins). Reads within EmbeddedQuoteReuse share one REST
	// book; the factor runner marks its reads with WithQuoteNotBefore (its
	// executable time), so it never receives a quote observed earlier.
	bridge.QuoteContext = func(ctx context.Context, id string, _ int64) (ledger.VisibleQuote, error) {
		return a.observe(ctx, id)
	}
	bridge.DefaultLimitPrice = a.adapter.DefaultLimitPrice
	if err := bridge.Validate(); err != nil {
		return nil, err
	}
	return &bridge, nil
}

// bringUp is the account bring-up after the market sync: quote sources, strategy bindings, capital, startup
// order recovery, cash recovery, reconciliation and the observed report workers.
func (a *factorLiveAssembly) bringUp(ctx context.Context, rt *runtimepkg.Runtime, plan *factorLivePlan, binding *FactorLiveBinding, journal *lifecycle.Journal) error {
	account := rt.SharedExecution()
	instruments := make([]ledger.Instrument, 0, len(plan.units))
	for _, i := range plan.units {
		instruments = append(instruments, i.Instrument)
	}
	if err := account.RegisterAccountQuotes(instruments, func(ctx context.Context, id string, _ int64) (ledger.VisibleQuote, error) {
		return a.observe(ctx, id)
	}, rt.Clock.TimeMS); err != nil {
		return err
	}
	strategies, err := plan.strategies(a.bridge, binding)
	if err != nil {
		return err
	}
	if err := account.ValidateAccountBindings(strategies); err != nil {
		return err
	}
	if binding.BootstrapCapital {
		capital, err := plan.capital()
		if err != nil {
			return err
		}
		if err := account.BootstrapCapital(ctx, capital, rt.Clock.TimeMS()); err != nil {
			return err
		}
	}
	if err := account.RecoverStartupOrders(ctx, journal); err != nil {
		return err
	}
	if err := a.adapter.RecoverCash(ctx, account); err != nil {
		return err
	}
	if err := account.ReconcileStartup("factor-live-startup", rt.Clock.TimeMS(), journal); err != nil {
		return err
	}
	return account.StartObservedReports(ctx, journal)
}

// strategies lists every strategy ID the account binds: the factor strategies and the bridge's time-series ones.
func (p *factorLivePlan) strategies(bridge *biz.SharedOrderBridgeConfig, binding *FactorLiveBinding) (map[ledger.StrategyID]bool, error) {
	strategies := map[ledger.StrategyID]bool{}
	for _, cfg := range p.configs {
		strategies[ledger.StrategyID(cfg.StrategyID)] = true
	}
	if binding.TS == nil {
		return strategies, nil
	}
	ts, err := timeSeriesStrategies(bridge, binding.TS, "factor")
	if err != nil {
		return nil, err
	}
	for id := range ts {
		strategies[id] = true
	}
	return strategies, nil
}

// capital is the initial capital of every strategy of the account.
func (p *factorLivePlan) capital() (map[ledger.StrategyID]dnum.Dec, error) {
	capital := map[ledger.StrategyID]dnum.Dec{}
	for id, value := range p.tsCapital {
		capital[id] = value
	}
	for _, cfg := range p.configs {
		if cfg.InitialNAV <= 0 || math.IsNaN(cfg.InitialNAV) || math.IsInf(cfg.InitialNAV, 0) {
			return nil, errors.New("factor: explicit positive initial_nav required for live capital allocation")
		}
		capital[ledger.StrategyID(cfg.StrategyID)] = dnum.NewFromFloat(cfg.InitialNAV)
	}
	return capital, nil
}

// newEmbeddedFactorEngines builds one live engine per strategy over the account's shared execution.
func newEmbeddedFactorEngines(rt *runtimepkg.Runtime, account *exacct.SharedAccountBorrow, plan *factorLivePlan, binding *FactorLiveBinding, out io.Writer) (*factorEngines, error) {
	group := runner.NewComputationGroup()
	f := &factorEngines{configs: slices.Clone(plan.configs)}
	writer := &factorLiveWriter{Writer: out}
	for index, cfg := range f.configs {
		sink, err := newEmbeddedFactorSink(rt, account, plan, binding, cfg)
		if err != nil {
			return f, err
		}
		if err := sink.RegisterExecution(rt.Context()); err != nil {
			return f, err
		}
		f.configs[index].ComputationGroup = group
		f.configs[index].ComputationContext = runner.ComputationContext{DataNamespace: rt.ID, ClockDomain: rt.ID, SamplingIdentity: "live-publication-v1"}
		engine, err := runner.NewLive(rt.Context(), f.configs[index], sink, rt.Clock.TimeMS, &runner.JSONOutput{Writer: writer, SIDs: cfg.Snapshot.Universe.Evaluation, NoPanel: cfg.Panel == "none"})
		if err != nil {
			return f, err
		}
		f.add(engine, cfg.DecisionInterval, binding.Record)
	}
	return f, nil
}

// newEmbeddedFactorSink is the account sink of one strategy.
func newEmbeddedFactorSink(rt *runtimepkg.Runtime, account *exacct.SharedAccountBorrow, plan *factorLivePlan, binding *FactorLiveBinding, cfg runner.Config) (*faccount.AccountSink, error) {
	e := cfg.Execution
	sink := &faccount.AccountSink{Account: account, AccountID: cfg.AccountID, StrategyID: cfg.StrategyID, Currency: cfg.Manifest.Currency, Instruments: e.Instruments, Clock: rt.Clock.TimeMS, AuthoritativeFunding: true,
		VisibleQuote: func(ctx context.Context, instrument string, _ int64) (ledger.VisibleQuote, error) {
			return account.VisibleQuote(ctx, instrument, rt.Clock.TimeMS())
		},
		Risk: ledger.PortfolioRisk{MarginRate: e.MarginRate, MaxAccountMargin: e.MaxAccountMargin, MaxVirtualGross: e.MaxVirtualGross, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{ledger.StrategyID(cfg.StrategyID): e.StrategyGrossLimit}}}
	if plan.policy == "required-stream" {
		sink.FundingInstruments = map[int32]ledger.Instrument{}
		for _, unit := range plan.units {
			found := false
			for sid, symbol := range binding.Symbols {
				if symbol.Symbol == unit.Symbol {
					sink.FundingInstruments[sid] = unit.Instrument
					found = true
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("factor: account funding SID mapping missing: %s", unit.Symbol)
			}
		}
	}
	sink.PolicySIDMap = make(map[int32]string, len(cfg.Snapshot.SIDMap))
	for sid, symbol := range cfg.Snapshot.SIDMap {
		sink.PolicySIDMap[sid] = symbol
	}
	return sink, nil
}

// runEmbeddedFactorEngines runs the engines of a started embedded factor robot until the context, the runtime
// (a failed time-series order manager), the account's report worker or a source ends, then stops everything in
// order: engines' provider, source owner, runtime, and finally drains the failure streams.
func runEmbeddedFactorEngines(ctx context.Context, launcher *Launcher, handle *LiveHandle, asm *factorLiveAssembly, plan *factorLivePlan, binding *FactorLiveBinding, journal *lifecycle.Journal, out io.Writer) (resultErr error) {
	rt := handle.Runtime
	account := rt.SharedExecution()
	engines, err := newEmbeddedFactorEngines(rt, account, plan, binding, out)
	defer func() { resultErr = errors.Join(resultErr, engines.shutdown()) }()
	if err != nil {
		return err
	}
	reports, err := account.ReportErrors()
	if err != nil {
		return err
	}
	provider, failures, bindErr := rt.BindFactorsLive(engines.engines, binding.Record, engines.intervals)
	if bindErr != nil {
		return bindErr
	}
	defer func() {
		rt.Stop()
		if err := provider.Stop(); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
		provider.Join()
	}()
	sourceOwner, err := rt.InstallFactorsLive(provider, engines.engines, engines.configs, engines.mappers)
	if err != nil {
		return err
	}
	if asm.cfg.APIServer != nil && asm.cfg.APIServer.Enable {
		sourceOwner.ExposeDashboard()
	}
	launcher.StartCrons(handle, provider, tsSubscriptions(binding))
	streamErrors := sourceOwner.Errors()
	var result error
	launcher.Session.markStarted()
	// Only a time-series order manager can stop the runtime by itself.
	var runtimeDone <-chan struct{}
	if asm.hubBridge != nil {
		runtimeDone = rt.Context().Done()
	}
	select {
	case <-sourceOwner.Done():
	case result = <-failures:
	case result = <-streamErrors:
	case result = <-reports:
	case <-runtimeDone:
		// A failed TSOrderMgr stops the runtime; the account is frozen.
		result = hubRobotRuntimeError(rt, plan.c.AccountID)
		if manager, ok := biz.GetOdMgr(rt.Trading, plan.c.AccountID).(*orders.TSOrderMgr); ok && manager.LastError() != nil {
			result = errors.Join(result, account.FreezeFailure("time-series-hub-facade-error", rt.Clock.TimeMS()))
		}
	case <-ctx.Done():
		result = ctx.Err()
	}
	journal.BeginStop()
	rt.Stop()
	if err := provider.Stop(); err != nil {
		result = errors.Join(result, err)
	}
	provider.Join()
	sourceOwner.Stop()
	result = errors.Join(result, sourceOwner.Join())
	result = unmanagedLots(ctx, rt, plan.c.AccountID, account.Snapshot, result)
	// Source Join retains producer failures even when provider shutdown wins
	// the select. Complete owned source/report lifecycles before draining causes.
	rt.Shutdown()
	return errors.Join(drainFailures(result, failures, streamErrors, reports), ctx.Err())
}

// drainFailures joins the failures already published on the streams into result. A provider can finish
// immediately after a source stops it: the published failure is retained even when the loop completion won.
func drainFailures(result error, streams ...<-chan error) error {
	for _, failures := range streams {
	drain:
		for {
			select {
			case err, ok := <-failures:
				if !ok {
					break drain
				}
				result = errors.Join(result, err)
			default:
				break drain
			}
		}
	}
	return result
}
