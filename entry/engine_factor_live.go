package entry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"sync"

	"github.com/banbox/banbot/internal/registry"

	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/runner"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// FactorLiveBinding is supplied at the banbot composition boundary. The SDK
// never needs to import a banbot proof interface. Transport.Verify must establish
// actual session capabilities; YAML flags cannot establish those guarantees.
type FactorLiveBinding struct {
	Account            ledger.AccountKey
	Transport          venue.BanexgExecutionTransport
	Symbols            map[int32]*orm.Instrument
	Absence            func(error) bool
	Record             func(*orm.DataSeries, int64) (fstore.VersionRecord, error)
	AccountInstruments []venue.BanexgInstrument
	TS                 *FactorTSLiveBinding
	// VerifyFunding proves either authoritative cash settlement metadata or
	// absence of funding obligations for the supplied policy and instruments.
	VerifyFunding func(context.Context, string) (string, error)
	// Sources are fresh account-local providers, never process-global closures.
	Sources []datasource.DataSource
	// BootstrapCapital seeds only an empty ledger from a verified flat account.
	BootstrapCapital bool
	// venue is the account's broker session and refused the instruments the account does not trade, with the
	// typed reason an order on one of them gets (resolveAccount).
	venue   *accountVenue
	refused map[string]error
	units   []accountUnit
	// scales are the money scales a Hub reported for the account ledger it owns; nil in an embedded binding,
	// which reads its own ledger.
	scales *store.MoneyScales
	// Close joins resources created by this factory, after account work joins.
	// It also cleans partial resources when the factory returns an error. The
	// entry session owns the shared SDK exchange; Close must not close it.
	Close func() error
}

type FactorTSLiveBinding struct {
	Bridge        *biz.SharedOrderBridgeConfig
	Jobs          []*strat.StratJob
	Subscriptions []*series.DataSub
	automatic     bool
	capital       map[ledger.StrategyID]dnum.Dec
	defaultSplit  bool // capital is the equal split of several strategies (timeSeriesCapital)
}

type FactorLiveBindingFactory func(context.Context, banexg.Venue, *config.Spec, runner.Config) (FactorLiveBinding, error)

var factorLiveBindings = registry.New[string, FactorLiveBindingFactory]("entry.factor-live-binding")

// RegisterFactorLiveBinding installs a verified session integration supplied by
// an embedding application. Registrations cannot silently replace one another.
func RegisterFactorLiveBinding(name string, factory FactorLiveBindingFactory) error {
	if name == "" || factory == nil {
		return errors.New("factor: live binding name and factory required")
	}
	if err := factorLiveBindings.Register(name, factory); err != nil {
		return fmt.Errorf("factor: live binding %q already registered: %w", name, err)
	}
	return nil
}

func factorLiveFactory(name string) (FactorLiveBindingFactory, error) {
	if name == "" || name == "banexg" {
		return newBanexgFactorLiveBinding, nil
	}
	f, ok := factorLiveBindings.Lookup(name)
	if !ok {
		return nil, fmt.Errorf("factor: unsupported live capability: binding %q is not registered", name)
	}
	return f, nil
}

// resolveFactorLiveFactories applies the provider precedence per account:
// explicit CLI name, account override, global execution default, then the
// registry default. It validates every provider before opening any session.
func resolveFactorLiveFactories(spec *config.Spec, accounts []string, cliName string) (map[string]FactorLiveBindingFactory, error) {
	if spec == nil {
		return nil, errors.New("factor: live configuration is required")
	}
	result := make(map[string]FactorLiveBindingFactory, len(accounts))
	global, _ := spec.View().Execution["live_provider"].(string)
	for _, account := range accounts {
		provider := cliName
		if provider == "" {
			provider, _ = spec.View().AccountExecution[account]["live_provider"].(string)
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
func prepareFactorLiveBindings(ctx context.Context, factory FactorLiveBindingFactory, exchange banexg.Venue, snapshot *config.Spec, accounts []string, configs map[string]runner.Config) (bindings []FactorLiveBinding, resultErr error) {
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

func factorLiveUsesHub(u *config.Config, configs []runner.Config, name string) (bool, error) {
	accounts := make([]string, 0, len(configs))
	for _, c := range configs {
		accounts = append(accounts, c.AccountID)
	}
	return liveProviderTopology(u, accounts, name)
}

// factorLiveRunPlan is the resource-free plan of a factor live run: its topology and the strategies grouped by
// account.
type factorLiveRunPlan struct {
	hub           bool
	groups        map[string][]runner.Config
	merged        map[string]runner.Config
	accounts      []string
	sourceOptions datasource.SubscriptionPlanOptions
}

// planFactorLiveRun validates a factor live run against the run-plan rules and groups its strategies by account.
func planFactorLiveRun(opts RunOptions, spec *config.Spec, configs []runner.Config, name string) (*factorLiveRunPlan, error) {
	if len(configs) == 0 || spec == nil {
		return nil, errors.New("factor: live strategies are required")
	}
	if err := rejectUnsupportedLiveEnv(spec); err != nil {
		return nil, err
	}
	if err := rejectLiveOut(opts); err != nil {
		return nil, err
	}
	plan := &factorLiveRunPlan{groups: map[string][]runner.Config{}, merged: map[string]runner.Config{}}
	var err error
	if plan.hub, err = factorLiveUsesHub(spec.View(), configs, name); err != nil {
		return nil, err
	}
	if err = validateFactorLivePlan(spec, configs, plan.hub); err != nil {
		return nil, err
	}
	if plan.sourceOptions, err = factorSourcePlanOptions(spec.View().Data); err != nil {
		return nil, err
	}
	for _, c := range configs {
		if _, exists := plan.groups[c.AccountID]; !exists {
			plan.accounts = append(plan.accounts, c.AccountID)
		}
		plan.groups[c.AccountID] = append(plan.groups[c.AccountID], c)
	}
	for _, account := range plan.accounts {
		if plan.merged[account], err = factorLiveAccountConfig(plan.groups[account]); err != nil {
			return nil, err
		}
	}
	return plan, nil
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

func (s *explicitEntrySession) runFactorLive(ctx context.Context, snapshot *config.Spec, c runner.Config, binding FactorLiveBinding, out io.Writer) (resultErr error) {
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
	c.Snapshot = fcore.CloneSnapshotSpec(c.Snapshot)
	if c.Snapshot.SIDMap == nil {
		c.Snapshot.SIDMap = map[int32]string{}
	}
	c.Execution.Instruments = map[int32]ledger.Instrument{}
	seen := map[string]bool{}
	for _, cfg := range configs {
		if cfg.Execution.HistoryPath != "" {
			return runner.Config{}, errors.New("factor: cold history is only available for simulated replay")
		}
		if seen[cfg.StrategyID] || !sharedLiveAccountCompatible(c, cfg) {
			return runner.Config{}, errors.New("factor: incompatible shared live account strategy declarations")
		}
		seen[cfg.StrategyID] = true
		if err := mergeLiveSnapshot(&c, cfg); err != nil {
			return runner.Config{}, err
		}
		if err := mergeLiveInstruments(&c, cfg); err != nil {
			return runner.Config{}, err
		}
		mergeLiveUniverse(&c, cfg)
	}
	return c, nil
}

// sharedLiveAccountCompatible reports whether cfg may share the live account of c: a named strategy without
// chunks, on the same account, currency, funding, store, sender lease and margin limits.
func sharedLiveAccountCompatible(c, cfg runner.Config) bool {
	return cfg.StrategyID != "" && len(cfg.Chunks) == 0 &&
		cfg.AccountID == c.AccountID &&
		cfg.Manifest.Currency == c.Manifest.Currency &&
		cfg.Manifest.Costs.FundingPolicy == c.Manifest.Costs.FundingPolicy &&
		cfg.FundingSource == c.FundingSource &&
		cfg.Execution.StorePath == c.Execution.StorePath &&
		cfg.Execution.SenderLeaseDir == c.Execution.SenderLeaseDir &&
		cfg.Execution.MarginRate.Equal(c.Execution.MarginRate) &&
		cfg.Execution.MaxAccountMargin.Equal(c.Execution.MaxAccountMargin) &&
		cfg.Execution.MaxVirtualGross.Equal(c.Execution.MaxVirtualGross)
}

// mergeLiveSnapshot folds the source versions, SID mapping and assets of cfg into c, rejecting conflicts.
func mergeLiveSnapshot(c *runner.Config, cfg runner.Config) error {
	for source, version := range cfg.Snapshot.SourceVersions {
		if previous := c.Snapshot.SourceVersions[source]; previous != "" && previous != version {
			return errors.New("factor: conflicting shared live source versions")
		}
		if c.Snapshot.SourceVersions == nil {
			c.Snapshot.SourceVersions = map[string]string{}
		}
		c.Snapshot.SourceVersions[source] = version
	}
	for sid, symbol := range cfg.Snapshot.SIDMap {
		if previous, ok := c.Snapshot.SIDMap[sid]; ok && previous != symbol {
			return errors.New("factor: conflicting live SID mapping")
		}
		c.Snapshot.SIDMap[sid] = symbol
	}
	for sid, asset := range cfg.Snapshot.Assets {
		if c.Snapshot.Assets == nil {
			c.Snapshot.Assets = map[int32]string{}
		}
		c.Snapshot.Assets[sid] = asset
	}
	return nil
}

func liveInstrumentUnitsEqual(a, b ledger.Instrument) bool {
	return a.ID == b.ID && a.Version == b.Version && a.Valuation == b.Valuation &&
		a.SettlementCurrency == b.SettlementCurrency && a.MoneyScale == b.MoneyScale && a.MinSteps == b.MinSteps &&
		a.QuantityStep.Equal(b.QuantityStep) && a.ContractSize.Equal(b.ContractSize) &&
		a.PriceTick.Equal(b.PriceTick) && a.MinNotional.Equal(b.MinNotional)
}

// mergeLiveInstruments folds the instrument units of cfg into c, rejecting a unit that differs from a known one.
func mergeLiveInstruments(c *runner.Config, cfg runner.Config) error {
	for sid, unit := range cfg.Execution.Instruments {
		if previous, ok := c.Execution.Instruments[sid]; ok && !liveInstrumentUnitsEqual(previous, unit) {
			return errors.New("factor: conflicting live instrument units")
		}
		c.Execution.Instruments[sid] = unit
	}
	return nil
}

// mergeLiveUniverse unions the universe pools of cfg into c.
func mergeLiveUniverse(c *runner.Config, cfg runner.Config) {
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

func factorLiveKlineSubscriptions(engine *runner.Live, c runner.Config, symbols map[int32]*orm.Instrument) ([]datasource.Subscription, error) {
	var subs []datasource.Subscription
	add := func(input fcore.InputSpec, sids []int32) error {
		if input.Source != orm.SeriesSourceKline {
			return nil
		}
		for _, sid := range sids {
			symbol := symbols[sid]
			if symbol == nil || symbol.ID != sid || symbol.Symbol != c.Snapshot.SIDMap[sid] {
				return fmt.Errorf("factor: live kline SID %d mapping is absent or mismatched", sid)
			}
			subs = append(subs, datasource.Subscription{Source: input.Source, Ins: symbol, TimeFrame: input.TimeFrame, Fields: append([]string(nil), input.Fields...), WarmupNum: input.WarmupLength})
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
	if err := add(fcore.InputSpec{Source: c.Prices.Source, TimeFrame: c.Prices.TimeFrame, Fields: []string{c.Prices.Field}}, engine.ExecutionSIDs()); err != nil {
		return nil, err
	}
	return subs, nil
}

// validateFactorLivePlan is the resource-free legality check of a factor live run: the shared config rules
// (config.ValidateLiveRunPlan) plus the per-account runner checks.
func validateFactorLivePlan(spec *config.Spec, configs []runner.Config, hub bool) error {
	facts := config.LiveRunFacts{Hub: hub}
	for _, c := range configs {
		facts.FundingPolicies = append(facts.FundingPolicies, c.Manifest.Costs.FundingPolicy)
	}
	if err := spec.View().ValidateLiveRunPlan(facts, func(name string) bool {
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

// liveVersionRecorder builds the FactorLiveBinding.Record hook: it stamps a live observation with its source
// lineage (versions maps series.Source to a version) and the conservative reception time as publication
// evidence. Every field and concrete type of the series, including NULL, is preserved.
func liveVersionRecorder(versions map[string]string) func(*orm.DataSeries, int64) (fstore.VersionRecord, error) {
	return func(series *orm.DataSeries, received int64) (fstore.VersionRecord, error) {
		if series == nil || series.TimeMS < 0 || received < 0 {
			return fstore.VersionRecord{}, errors.New("factor: invalid live observation")
		}
		event := series.EndMS
		if event == 0 || series.TimeFrame == "event" {
			event = series.TimeMS
		}
		version := versions[series.Source]
		if version == "" || event > received {
			return fstore.VersionRecord{}, errors.New("factor: missing source lineage or future live observation")
		}
		return fstore.CloneVersionRecord(fstore.VersionRecord{Series: *series, EventTime: event, Revision: uint64(received) + 1, AvailableAt: received, IngestedAt: received, SourceVersion: version})
	}
}
