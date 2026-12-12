package entry

import (
	"context"
	"errors"
	"fmt"
	"github.com/banbox/banbot/series"
	"io"
	"path/filepath"
	"slices"
	"sync"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/factor"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/live"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// FactorLiveBinding is supplied at the banbot composition boundary. The SDK
// never needs to import a banbot proof interface. Transport.Verify must establish
// actual session capabilities; YAML flags cannot establish those guarantees.
type FactorLiveBinding struct {
	Account            execution.AccountKey
	Transport          execution.BanexgExecutionTransport
	Symbols            map[int32]*orm.Instrument
	Absence            func(error) bool
	Record             func(*orm.DataSeries, int64) (factor.VersionRecord, error)
	AccountInstruments []execution.BanexgInstrument
	Legacy             *FactorLegacyLiveBinding
	// VerifyFunding proves either authoritative cash settlement metadata or
	// absence of funding obligations for the supplied policy and instruments.
	VerifyFunding func(context.Context, string) (string, error)
	// Sources are fresh account-local providers, never process-global closures.
	Sources []data.DataSource
	// BootstrapCapital seeds only an empty ledger from a verified flat account.
	BootstrapCapital bool
	// venue is the account's broker session and refused the instruments the account does not trade, with the
	// typed reason an order on one of them gets (resolveAccount).
	venue   *accountVenue
	refused map[string]error
	units   []accountUnit
	// Close joins resources created by this factory, after account work joins.
	// It also cleans partial resources when the factory returns an error. The
	// entry session owns the shared SDK exchange; Close must not close it.
	Close func() error
}

type FactorLegacyLiveBinding struct {
	Bridge        *biz.SharedOrderBridgeConfig
	Jobs          []*strat.StratJob
	Subscriptions []*series.DataSub
	automatic     bool
	capital       map[execution.StrategyID]dnum.Dec
}

type FactorLiveBindingFactory func(context.Context, banexg.BanExchange, *config.Snapshot, runner.Config) (FactorLiveBinding, error)

var factorLiveBindings = struct {
	sync.RWMutex
	items map[string]FactorLiveBindingFactory
}{items: make(map[string]FactorLiveBindingFactory)}

// RegisterFactorLiveBinding installs a verified session integration supplied by
// an embedding application. Registrations cannot silently replace one another.
func RegisterFactorLiveBinding(name string, factory FactorLiveBindingFactory) error {
	if name == "" || factory == nil {
		return errors.New("factor: live binding name and factory required")
	}
	factorLiveBindings.Lock()
	defer factorLiveBindings.Unlock()
	if factorLiveBindings.items[name] != nil {
		return fmt.Errorf("factor: live binding %q already registered", name)
	}
	factorLiveBindings.items[name] = factory
	return nil
}

func factorLiveFactory(name string) (FactorLiveBindingFactory, error) {
	if name == "" || name == "banexg" {
		return newBanexgFactorLiveBinding, nil
	}
	factorLiveBindings.RLock()
	f := factorLiveBindings.items[name]
	factorLiveBindings.RUnlock()
	if f == nil {
		return nil, fmt.Errorf("factor: unsupported live capability: binding %q is not registered", name)
	}
	return f, nil
}

// resolveFactorLiveFactories applies the provider precedence per account:
// explicit CLI name, account override, global execution default, then the
// registry default. It validates every provider before opening any session.
func resolveFactorLiveFactories(spec *config.RunSpec, accounts []string, cliName string) (map[string]FactorLiveBindingFactory, error) {
	if spec == nil {
		return nil, errors.New("factor: live configuration is required")
	}
	result := make(map[string]FactorLiveBindingFactory, len(accounts))
	global, _ := spec.Config().Execution["live_provider"].(string)
	for _, account := range accounts {
		provider := cliName
		if provider == "" {
			provider, _ = spec.Config().AccountExecution[account]["live_provider"].(string)
		}
		if provider == "" {
			provider = global
		}
		factory, err := factorLiveFactory(provider)
		if err != nil {
			return nil, fmt.Errorf("account %s: %w", account, err)
		}
		result[account] = factory
	}
	return result, nil
}

func closeFactorLiveBindings(bindings []FactorLiveBinding) (result error) {
	for i := len(bindings) - 1; i >= 0; i-- {
		if bindings[i].Close != nil {
			result = errors.Join(result, bindings[i].Close())
		}
	}
	return result
}

// Preparation owns partial sessions until every account is ready. No account
// starts trading while another factory is still capable of failing.
func prepareFactorLiveBindings(ctx context.Context, factory FactorLiveBindingFactory, exchange banexg.BanExchange, snapshot *config.Snapshot, accounts []string, configs map[string]runner.Config) (bindings []FactorLiveBinding, resultErr error) {
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, closeFactorLiveBindings(bindings))
			bindings = nil
		}
	}()
	for _, account := range accounts {
		if err := ctx.Err(); err != nil {
			return bindings, err
		}
		binding, err := factory(ctx, exchange, snapshot, configs[account])
		bindings = append(bindings, binding)
		if err != nil {
			return bindings, err
		}
	}
	return bindings, ctx.Err()
}

func closeFactorLiveSession(session *explicitEntrySession, bindings []FactorLiveBinding) error {
	// A binding may own transport workers still used by the Process. Join all
	// admitted operations before closing those workers and the shared exchange.
	session.process.Close()
	result := errors.Join(session.process.CloseError(), closeFactorLiveBindings(bindings))
	session.close()
	return result
}

func factorLiveUsesHub(u *config.UnifiedConfig, configs []runner.Config, name string) (bool, error) {
	hubMode := name == "" || name == "banexg" || name == "hub"
	if name == "" {
		hasHub, hasEmbedded := false, false
		for _, c := range configs {
			provider, _ := accountExecutionFields(u, c.AccountID)["live_provider"].(string)
			if provider == "" || provider == "banexg" || provider == "hub" {
				hasHub = true
			} else {
				hasEmbedded = true
			}
		}
		if hasHub && hasEmbedded {
			return false, errors.New("factor: cannot mix default Hub and embedded execution providers in one robot")
		}
		hubMode = hasHub
	}
	return hubMode, nil
}

// runFactorLiveSpecWithArgs is the CLI/runtime integration boundary for factor
// live runs, preserving command arguments, logging and the startup lifecycle.
func runFactorLiveSpecWithArgs(ctx context.Context, args *config.CmdArgs, spec *config.RunSpec, configs []runner.Config, name string, out io.Writer, startup live.ShellStartupFunc) (resultErr error) {
	if len(configs) == 0 || spec == nil {
		return errors.New("factor: live strategies are required")
	}
	if args == nil {
		args = &config.CmdArgs{}
	}
	if err := rejectUnsupportedLiveEnv(spec); err != nil {
		return err
	}
	if err := rejectExecutionDump(args); err != nil {
		return err
	}
	hubMode, err := factorLiveUsesHub(spec.Config(), configs, name)
	if err != nil {
		return err
	}
	if err := validateFactorLivePlan(spec, configs, hubMode); err != nil {
		return err
	}
	sourceOptions, err := factorSourcePlanOptions(spec.Config().Data)
	if err != nil {
		return err
	}
	groups := map[string][]runner.Config{}
	mergedAccounts := map[string]runner.Config{}
	var accounts []string
	for _, c := range configs {
		if _, exists := groups[c.AccountID]; !exists {
			accounts = append(accounts, c.AccountID)
		}
		groups[c.AccountID] = append(groups[c.AccountID], c)
	}
	for _, account := range accounts {
		merged, err := factorLiveAccountConfig(groups[account])
		if err != nil {
			return err
		}
		mergedAccounts[account] = merged
	}
	var tsAccounts []string
	for _, policy := range spec.Config().RunPolicy {
		if policy.Engine == config.EngineTimeSeries {
			policyAccounts, err := spec.Config().PolicyAccounts(policy)
			if err != nil {
				return err
			}
			for _, account := range policyAccounts {
				if groups[account] == nil && !slices.Contains(tsAccounts, account) {
					tsAccounts = append(tsAccounts, account)
				}
			}
		}
	}
	if hubMode {
		return runFactorHubSpec(ctx, args, spec, groups, mergedAccounts, accounts, tsAccounts, out, startup, sourceOptions)
	}
	var tsConfigs map[string]runner.Config
	var tsFactories map[string]FactorLiveBindingFactory
	if len(tsAccounts) > 0 && spec.Config().Root.Env == core.RunEnvProd {
		tsConfigs, err = buildTimeSeriesLiveConfigs(spec)
		if err != nil {
			return err
		}
		tsFactories, err = resolveFactorLiveFactories(spec, tsAccounts, "")
		if err != nil {
			return err
		}
	}
	factories, err := resolveFactorLiveFactories(spec, accounts, name)
	if err != nil {
		return err
	}
	session, snapshot, openErr := openExplicitEntrySessionFromSpecContext(ctx, args, spec, "factor", "trade")
	if openErr != nil {
		return openErr
	}
	var bindings []FactorLiveBinding
	defer func() { resultErr = errors.Join(resultErr, closeFactorLiveSession(session, bindings)) }()
	// every embedded account owner drives the session of its own broker (accounts.<name>.venue)
	if _, err := session.ensureVenues(snapshot, core.RunModeLive); err != nil {
		return err
	}
	venues := map[string]*accountVenue{}
	for _, account := range accounts {
		venue, venueErr := session.accountVenue(snapshot.View(), account)
		if venueErr != nil {
			return venueErr
		}
		venues[account] = venue
	}
	if err := session.liveLauncher(TopologyEmbedded).StartProfiles(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	writer := &factorLiveWriter{Writer: out}
	results := make(chan error, len(accounts)+len(tsAccounts))
	// prepareFactorLiveBindings is account-scoped; route each request to its
	// already validated provider while retaining one cleanup lifecycle.
	routedFactory := func(ctx context.Context, _ banexg.BanExchange, snapshot *config.Snapshot, cfg runner.Config) (FactorLiveBinding, error) {
		factory := factories[cfg.AccountID]
		if factory == nil {
			return FactorLiveBinding{}, fmt.Errorf("account %s: live provider is not configured", cfg.AccountID)
		}
		// the session of the account's own broker
		binding, err := factory(ctx, venues[cfg.AccountID].Exchange, snapshot, cfg)
		binding.venue = venues[cfg.AccountID]
		return binding, err
	}
	bindings, err = prepareFactorLiveBindings(ctx, routedFactory, nil, snapshot, accounts, mergedAccounts)
	if err != nil {
		return err
	}
	for index, account := range accounts {
		if _, err := session.prepareMixedLiveBinding(snapshot, mergedAccounts[account], &bindings[index]); err != nil {
			return err
		}
	}
	tsBindings := map[string]FactorLiveBinding{}
	for _, account := range tsAccounts {
		if tsFactories == nil {
			continue
		}
		c := tsConfigs[account]
		venue, _, refused, resolveErr := session.resolveAccount(snapshot.View(), &c)
		if resolveErr != nil {
			return resolveErr
		}
		tsConfigs[account] = c
		binding, err := tsFactories[account](ctx, venue.Exchange, snapshot, c)
		binding.venue, binding.refused = venue, refused
		bindings = append(bindings, binding)
		if err != nil {
			return err
		}
		if _, err := session.prepareMixedLiveBinding(snapshot, tsConfigs[account], &bindings[len(bindings)-1]); err != nil {
			return err
		}
		tsBindings[account] = bindings[len(bindings)-1]
	}
	for index, account := range accounts {
		group, binding := groups[account], bindings[index]
		go func() {
			err := session.runFactorsLiveWithStartup(ctx, snapshot, group, binding, writer, startup, sourceOptions)
			results <- err
			cancel()
		}()
	}
	for _, account := range tsAccounts {
		go func() {
			if binding, ok := tsBindings[account]; ok {
				results <- session.runTimeSeriesExecutionAccount(ctx, snapshot, tsConfigs[account], binding, startup)
			} else {
				results <- session.runMixedLiveTSAccount(ctx, snapshot, account, startup)
			}
			cancel()
		}()
	}
	for range len(accounts) + len(tsAccounts) {
		resultErr = errors.Join(resultErr, <-results)
	}
	return resultErr
}

// Check all choices that need no session evidence before creating resources.
// Binding-specific symbol and venue capabilities are checked after preparation.
func validateFactorLiveConfig(c runner.Config) error { return validateFactorLiveConfigMode(c, true) }

func validateFactorLiveConfigMode(c runner.Config, local bool) error {
	if c.Execution.HistoryPath != "" {
		return errors.New("factor: cold history is only available for simulated replay")
	}
	if len(c.Chunks) != 0 {
		return errors.New("factor: live trade refuses archive chunks; use --dry-run for archive replay")
	}
	e := c.Execution
	if !e.MarginRate.IsPositive() || e.MarginRate.GreaterThan(dnum.NewFromInt(1)) || !e.MaxAccountMargin.IsPositive() || !e.MaxVirtualGross.IsPositive() || !e.StrategyGrossLimit.IsPositive() || len(e.Instruments) == 0 {
		return errors.New("factor: live requires explicit instrument units and positive absolute risk limits")
	}
	if local && (!filepath.IsAbs(e.StorePath) || !filepath.IsAbs(e.SenderLeaseDir)) {
		return errors.New("factor: live ledger and sender lease paths must be absolute")
	}
	for _, sid := range append(slices.Clone(c.Snapshot.Universe.Tracked), c.Snapshot.Universe.Investable...) {
		if slices.Contains(c.Snapshot.Universe.Tracked, sid) || slices.Contains(c.Snapshot.Universe.Tradable, sid) {
			if _, exists := e.Instruments[sid]; !exists {
				return fmt.Errorf("factor: execution live SID %d has no instrument units", sid)
			}
		}
	}
	seen := make(map[string]bool, len(e.Instruments))
	for sid, unit := range e.Instruments {
		if err := unit.Validate(); err != nil {
			return err
		}
		if sid <= 0 || seen[unit.ID] || unit.SettlementCurrency != c.Manifest.Currency || c.Snapshot.SIDMap[sid] == "" {
			return fmt.Errorf("factor: invalid live instrument identity or currency for SID %d", sid)
		}
		seen[unit.ID] = true
	}
	if c.Prices.Source == "" || c.Prices.Field == "" || c.Prices.TimeFrame != "event" && c.Prices.TimeFrame != "1m" {
		return errors.New("factor: live requires event or 1m observable price metadata")
	}
	return runner.ValidateLiveConfig(c)
}

func (s *explicitEntrySession) runFactorLive(ctx context.Context, snapshot *config.Snapshot, c runner.Config, binding FactorLiveBinding, out io.Writer) (resultErr error) {
	return s.runFactorsLive(ctx, snapshot, []runner.Config{c}, binding, out)
}

type factorLiveWriter struct {
	sync.Mutex
	Writer io.Writer
}

func (w *factorLiveWriter) Write(p []byte) (int, error) {
	w.Lock()
	defer w.Unlock()
	return w.Writer.Write(p)
}

// One account gets one verified transport, provider and owner. Strategy limits
// remain independent while common account policy must agree before any I/O.
func factorLiveAccountConfig(configs []runner.Config) (runner.Config, error) {
	if len(configs) == 0 {
		return runner.Config{}, errors.New("factor: live strategies required")
	}
	c := configs[0]
	c.Snapshot = factor.CloneSnapshotSpec(c.Snapshot)
	if c.Snapshot.SIDMap == nil {
		c.Snapshot.SIDMap = map[int32]string{}
	}
	c.Execution.Instruments = map[int32]execution.Instrument{}
	seen := map[string]bool{}
	for _, cfg := range configs {
		if cfg.Execution.HistoryPath != "" {
			return runner.Config{}, errors.New("factor: cold history is only available for simulated replay")
		}
		if cfg.StrategyID == "" || seen[cfg.StrategyID] || len(cfg.Chunks) != 0 || cfg.AccountID != c.AccountID || cfg.Manifest.Currency != c.Manifest.Currency || cfg.Manifest.Costs.FundingPolicy != c.Manifest.Costs.FundingPolicy || cfg.FundingSource != c.FundingSource || cfg.Execution.StorePath != c.Execution.StorePath || cfg.Execution.SenderLeaseDir != c.Execution.SenderLeaseDir || !cfg.Execution.MarginRate.Equal(c.Execution.MarginRate) || !cfg.Execution.MaxAccountMargin.Equal(c.Execution.MaxAccountMargin) || !cfg.Execution.MaxVirtualGross.Equal(c.Execution.MaxVirtualGross) {
			return runner.Config{}, errors.New("factor: incompatible shared live account strategy declarations")
		}
		seen[cfg.StrategyID] = true
		for source, version := range cfg.Snapshot.SourceVersions {
			if previous := c.Snapshot.SourceVersions[source]; previous != "" && previous != version {
				return runner.Config{}, errors.New("factor: conflicting shared live source versions")
			}
			if c.Snapshot.SourceVersions == nil {
				c.Snapshot.SourceVersions = map[string]string{}
			}
			c.Snapshot.SourceVersions[source] = version
		}
		for sid, symbol := range cfg.Snapshot.SIDMap {
			if previous, ok := c.Snapshot.SIDMap[sid]; ok && previous != symbol {
				return runner.Config{}, errors.New("factor: conflicting live SID mapping")
			}
			c.Snapshot.SIDMap[sid] = symbol
		}
		for sid, asset := range cfg.Snapshot.Assets {
			if c.Snapshot.Assets == nil {
				c.Snapshot.Assets = map[int32]string{}
			}
			c.Snapshot.Assets[sid] = asset
		}
		for sid, unit := range cfg.Execution.Instruments {
			if previous, ok := c.Execution.Instruments[sid]; ok && (previous.ID != unit.ID || previous.Version != unit.Version || previous.Valuation != unit.Valuation || previous.SettlementCurrency != unit.SettlementCurrency || previous.MoneyScale != unit.MoneyScale || previous.MinSteps != unit.MinSteps || !previous.QuantityStep.Equal(unit.QuantityStep) || !previous.ContractSize.Equal(unit.ContractSize) || !previous.PriceTick.Equal(unit.PriceTick) || !previous.MinNotional.Equal(unit.MinNotional)) {
				return runner.Config{}, errors.New("factor: conflicting live instrument units")
			}
			c.Execution.Instruments[sid] = unit
		}
		for _, pools := range []struct {
			dst *[]int32
			src []int32
		}{{&c.Snapshot.Universe.Tracked, cfg.Snapshot.Universe.Tracked}, {&c.Snapshot.Universe.Investable, cfg.Snapshot.Universe.Investable}, {&c.Snapshot.Universe.Tradable, cfg.Snapshot.Universe.Tradable}, {&c.Snapshot.Universe.Reference, cfg.Snapshot.Universe.Reference}, {&c.Snapshot.Universe.Evaluation, cfg.Snapshot.Universe.Evaluation}} {
			for _, sid := range pools.src {
				if !slices.Contains(*pools.dst, sid) {
					*pools.dst = append(*pools.dst, sid)
				}
			}
		}
	}
	return c, nil
}

func factorLiveKlineSubscriptions(engine *runner.Live, c runner.Config, symbols map[int32]*orm.Instrument) ([]data.Subscription, error) {
	var subs []data.Subscription
	add := func(input factor.InputSpec, sids []int32) error {
		if input.Source != orm.SeriesSourceKline {
			return nil
		}
		for _, sid := range sids {
			symbol := symbols[sid]
			if symbol == nil || symbol.ID != sid || symbol.Symbol != c.Snapshot.SIDMap[sid] {
				return fmt.Errorf("factor: live kline SID %d mapping is absent or mismatched", sid)
			}
			subs = append(subs, data.Subscription{Source: input.Source, Ins: symbol, TimeFrame: input.TimeFrame, Fields: append([]string(nil), input.Fields...), WarmupNum: input.WarmupLength})
		}
		return nil
	}
	baseDataSIDs := slices.Compact(append(append([]int32(nil), c.Snapshot.Universe.Investable...), c.Snapshot.Universe.Reference...))
	slices.Sort(baseDataSIDs)
	baseDataSIDs = slices.Compact(baseDataSIDs)
	for _, input := range engine.ScopedInputs() {
		var sids []int32
		if input.AllAssets {
			sids = append(sids, baseDataSIDs...)
		}
		for _, sym := range input.RefSymbols {
			refSID, ok := c.Snapshot.ResolveSymbolSID(sym)
			if !ok {
				return nil, fmt.Errorf("factor: live reference symbol %q missing from SIDMap", sym)
			}
			sids = append(sids, refSID)
		}
		slices.Sort(sids)
		sids = slices.Compact(sids)
		if err := add(input.InputSpec, sids); err != nil {
			return nil, err
		}
	}
	if err := add(factor.InputSpec{Source: c.Prices.Source, TimeFrame: c.Prices.TimeFrame, Fields: []string{c.Prices.Field}}, engine.ExecutionSIDs()); err != nil {
		return nil, err
	}
	return subs, nil
}

// validateFactorLivePlan is the resource-free legality check of a factor live run: the shared config rules
// (config.ValidateLiveRunPlan) plus the per-account runner checks.
func validateFactorLivePlan(spec *config.RunSpec, configs []runner.Config, hub bool) error {
	facts := config.LiveRunFacts{Hub: hub}
	for _, c := range configs {
		facts.FundingPolicies = append(facts.FundingPolicies, c.Manifest.Costs.FundingPolicy)
	}
	if err := spec.Config().ValidateLiveRunPlan(facts, func(name string) bool {
		_, ok := strat.GetStrategyFactory(name)
		return ok
	}); err != nil {
		return err
	}
	for _, c := range configs {
		if err := validateFactorLiveConfigMode(c, !hub); err != nil {
			return err
		}
	}
	return nil
}
