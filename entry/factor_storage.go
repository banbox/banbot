package entry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	venuepkg "github.com/banbox/banbot/execution/venue"
	exgvenue "github.com/banbox/banbot/exg/venue"
	fcore "github.com/banbox/banbot/factor/core"
	finput "github.com/banbox/banbot/factor/input"
	finputs "github.com/banbox/banbot/factor/inputs"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/refdata"
	ormSeries "github.com/banbox/banbot/orm/series"
	runtimectx "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/utils"
)

// Preflight is side-effect free: neither a database nor execution account is
// opened before the definition, range, budgets and PIT policy are accepted.
func preflightFactorStorageConfig(spec *config.Spec, c *runner.Config) error {
	u := spec.View()
	pit, _ := u.Data["pit_policy"].(string)
	if pit != "static-approximation" && pit != "strict" {
		return errors.New("factor: ordinary historical storage requires explicit data.pit_policy: static-approximation; strict requires an immutable revision reader")
	}
	if pit == "strict" {
		return errors.New("factor: strict PIT cannot be proven by the ordinary latest-value storage adapter; use an immutable revision archive or an attested HistoricalInputFactory")
	}
	snapshot, err := spec.ForRuntime()
	if err != nil {
		return err
	}
	cfg := snapshot.View()
	if cfg.TimeRange == nil || cfg.TimeRange.StartMS <= 0 || cfg.TimeRange.EndMS < cfg.TimeRange.StartMS {
		return errors.New("factor: historical storage requires a valid time_range")
	}
	if c.MaxRecords <= 0 || c.MaxPending <= 0 || c.DecisionInterval <= 0 || c.LatencyMS <= 0 || c.ExpiryMS <= c.LatencyMS {
		return errors.New("factor: positive bounded historical replay configuration required")
	}
	if c.Manifest.Costs.FundingPolicy != "explicit-zero" && c.Manifest.Costs.FundingPolicy != "required-stream" && c.Manifest.Costs.FundingPolicy != "storage" {
		return errors.New("factor: execution.funding_policy must explicitly declare explicit-zero, required-stream or storage")
	}
	if c.Manifest.Costs.FundingPolicy == "storage" && c.FundingSource == "" {
		c.FundingSource = orm.SeriesSourceFundingRate
	}
	if (c.Manifest.Costs.FundingPolicy == "required-stream" || c.Manifest.Costs.FundingPolicy == "storage") && c.FundingSource == "" {
		return errors.New("factor: required funding source must be declared")
	}
	c.Snapshot.VisibilityPolicy = pit
	if c.Snapshot.AdjustmentVersion == "" {
		c.Snapshot.AdjustmentVersion = "raw"
	}
	if c.Prices.Source == "" {
		if c.Mode == runner.Events {
			c.Prices = runner.PriceStream{Source: orm.SeriesSourceKline, TimeFrame: "1m", Field: "close"}
		} else if c.Expressions != nil {
			c.Prices = runner.PriceStream{Source: orm.SeriesSourceKline, TimeFrame: c.Expressions.TimeFrame, Field: "close"}
		} else {
			c.Prices = runner.PriceStream{Source: c.Factor.Source, TimeFrame: c.Factor.TimeFrame, Field: c.Factor.Field}
		}
	}
	if c.Mode == runner.Events && c.Prices.TimeFrame != "event" && c.Prices.TimeFrame != "1m" {
		return errors.New("factor: events storage replay requires tick or 1m observable prices")
	}
	if c.Mode == runner.Events {
		leverage := cfg.Leverage
		if leverage <= 0 {
			leverage = 1
		}
		accountNAV := c.AccountInitialNAV
		if accountNAV == 0 {
			accountNAV = c.InitialNAV
		}
		if c.Execution.MarginRate.IsZero() {
			c.Execution.MarginRate = dnum.NewFromInt(1).Div(dnum.NewFromFloat(leverage))
		}
		if c.Execution.MaxAccountMargin.IsZero() {
			c.Execution.MaxAccountMargin = dnum.NewFromFloat(accountNAV)
		}
		if c.Execution.MaxVirtualGross.IsZero() {
			c.Execution.MaxVirtualGross = dnum.NewFromFloat(accountNAV * leverage)
		}
		if c.Execution.StrategyGrossLimit.IsZero() {
			c.Execution.StrategyGrossLimit = dnum.NewFromFloat(c.InitialNAV * leverage)
		}
	}
	plan, _, compileErr := runner.CompileDefinition(*c)
	if compileErr != nil {
		return compileErr
	}
	return validateFactorKlineTimeframes(plan.Inputs(), c.Prices)
}

// validateFactorKlineTimeframes rejects K-line timeframes the storage cannot
// serve before any database is opened. Stored timeframes and exact multiples of
// them (resampled at read time, as in the time-series engine) are accepted.
func validateFactorKlineTimeframes(inputs []fcore.InputSpec, prices runner.PriceStream) error {
	check := func(source, timeframe, what string) error {
		if timeframe == "" || timeframe == "event" {
			return nil
		}
		if orm.IsPriceKlineSource(source) {
			if !orm.IsPriceKlineTimeFrame(timeframe) {
				return fmt.Errorf("factor: %s: unsupported %s timeframe %q", what, source, timeframe)
			}
			return nil
		}
		if source != orm.SeriesSourceKline {
			return nil
		}
		if err := ormSeries.ValidateKlineTimeframe(timeframe); err != nil {
			return fmt.Errorf("factor: %s: %w", what, err)
		}
		return nil
	}
	for _, input := range inputs {
		if err := check(input.Source, input.TimeFrame, "decision/input timeframe"); err != nil {
			return err
		}
	}
	return check(prices.Source, prices.TimeFrame, "prices.timeframe")
}

type factorStorageInput struct {
	finput.HistoricalInputFactory
	assembly      *factorStorageAssembly
	plan          *datasource.SubscriptionPlan
	bootstrapOnce sync.Once
	bootstrapErr  error
}

func (f *factorStorageInput) InputBudgetReport() any { return f.plan.BudgetReport() }

func (f *factorStorageInput) Open(ctx context.Context, c finput.Rules, chunk finput.Chunk) (finput.HistoricalInput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := f.plan.Validate(); err != nil {
		return nil, err
	}
	f.bootstrapOnce.Do(func() {
		if f.assembly.bootstrap != nil {
			f.bootstrapErr = f.assembly.bootstrap(ctx, f.plan)
		}
	})
	if f.bootstrapErr != nil {
		return nil, f.bootstrapErr
	}
	if err := f.plan.Validate(); err != nil {
		return nil, err
	}
	if c.Snapshot.Schemas[orm.SeriesSourceKline] != "" {
		actual, err := f.assembly.klineSchemaHash(ctx, f.plan)
		if err != nil {
			return nil, err
		}
		if actual != c.Snapshot.Schemas[orm.SeriesSourceKline] {
			return nil, errors.New("factor: kline schema changed after subscription compilation")
		}
	}
	return f.HistoricalInputFactory.Open(ctx, c, chunk)
}

type factorStorageAssembly struct {
	spec      *config.Spec
	runtime   *runtimectx.Runtime
	requests  []datasource.SubscriptionRequest
	query     func(context.Context, orm.Subscription, int64, int64, int) ([]*orm.DataSeries, error)
	bootstrap func(context.Context, *datasource.SubscriptionPlan) error
}

// weightsOnlyFactorRun reports whether the run is factor Weights replay only (no time-series policy, no Events/Trade
// strategy): the one path validated for static pairs the exchange no longer lists.
func weightsOnlyFactorRun(spec *config.Spec, configs []runner.Config) bool {
	for _, policy := range spec.View().Policies {
		if !policy.IsEngine(config.EngineFactor) {
			return false
		}
	}
	for i := range configs {
		if configs[i].Mode != runner.Weights {
			return false
		}
	}
	return len(configs) > 0
}

// prepareFactorStorageInputs keeps the source session alive until all replay
// consumers have stopped and joined. It never exports a temporary archive.
func prepareFactorStorageInputs(ctx context.Context, p Process, spec *config.Spec, configs []runner.Config) ([]runner.Config, func() error, error) {
	out, cleanup, _, err := prepareFactorStorageInputsReport(ctx, p, spec, configs)
	return out, cleanup, err
}

// prepareFactorStorageInputsReport is prepareFactorStorageInputs that also returns the pool members the pair refresh left
// out because they have no stored data inside the backtest window (run.json skipped_pairs; nil when none).
func prepareFactorStorageInputsReport(ctx context.Context, p Process, spec *config.Spec, configs []runner.Config) ([]runner.Config, func() error, []download.SkippedPair, error) {
	var skippedOut []download.SkippedPair
	if ctx == nil {
		return nil, nil, nil, errors.New("factor: historical storage context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	needed := false
	for i := range configs {
		if len(configs[i].Chunks) == 0 {
			needed = true
			if err := preflightFactorStorageConfig(spec, &configs[i]); err != nil {
				return nil, nil, nil, err
			}
		}
	}
	if !needed {
		return configs, func() error { return nil }, nil, nil
	}
	session, snapshot, openErr := openExplicitEntrySessionFromSpecContext(ctx, p, spec, "factor", "historical")
	if openErr != nil {
		return nil, nil, nil, openErr
	}
	cleanup := func() error { session.close(); return session.process.CloseError() }
	// markets -> runtime -> Runtime.SyncMarkets, like every other back-test entry
	task, err := session.openRuntime(ProfileBacktest, snapshot)
	if err != nil {
		return nil, nil, nil, errors.Join(err, cleanup())
	}
	pairDeps := &goods.FilterContext{
		Env:               &rtenv.Env{Core: task.Core, Clock: task.Clock, Symbols: task.Symbols, Storage: task.Storage, Markets: task.Markets, Config: snapshot},
		AllowRetiredPairs: weightsOnlyFactorRun(spec, configs)}
	pairs, pairErr := goods.RefreshPairList(pairDeps, task.Clock.TimeMS())
	skippedOut = pairDeps.SkippedPairs
	if pairErr != nil {
		return nil, nil, nil, errors.Join(pairErr, cleanup())
	}
	if len(pairs) == 0 {
		return nil, nil, nil, errors.Join(errors.New("factor: historical storage universe has no ordinary pairs"), cleanup())
	}
	repo := ormSeries.NewSeriesRepo(task.Storage)
	query := func(readCtx context.Context, sub orm.Subscription, start, end int64, limit int) ([]*orm.DataSeries, error) {
		return task.Catalog.ReadRuntimePage(readCtx, repo, task.DataDeps(), sub, start, end, limit)
	}
	prepared, assembleErr := assembleFactorStorageInputs(ctx, spec, task, configs, pairs, query)
	if assembleErr != nil {
		return nil, nil, nil, errors.Join(assembleErr, cleanup())
	}
	for i := range prepared {
		c := &prepared[i]
		if c.Mode != runner.Events || len(c.Chunks) > 0 {
			continue
		}
		units := map[int32]ledger.Instrument{}
		for sid, unit := range c.Execution.Instruments {
			units[sid] = unit
		}
		for _, sid := range append(slices.Clone(c.Snapshot.Universe.Tracked), c.Snapshot.Universe.Investable...) {
			if _, exists := units[sid]; exists {
				continue
			}
			symbol := task.Symbols.BySID(sid)
			// the venue whose instrument rules a simulated fill uses: the instrument's own market
			venue := task.Symbols.PaperExchange(symbol)
			if venue == nil {
				return nil, nil, nil, errors.Join(fmt.Errorf("factor: SID %d belongs to no market of this runtime", sid), cleanup())
			}
			market, marketErr := download.LookupVenueMarket(venue, symbol.Symbol)
			if marketErr != nil {
				return nil, nil, nil, errors.Join(marketErr, cleanup())
			}
			settleCode := market.Settle
			if market.Spot && settleCode == "" {
				settleCode = market.Quote
			}
			currency := venue.CurrencyByCode(settleCode)
			unit, unitErr := venuepkg.InstrumentFromBanexgMarket(symbol.Symbol, market, currency, banexgRules(exgvenue.VenueID(venue), market))
			unit = unit.Plain() // this replay path still uses the flat fee model
			if unitErr != nil {
				return nil, nil, nil, errors.Join(unitErr, cleanup())
			}
			if unit.SettlementCurrency != c.Manifest.Currency {
				return nil, nil, nil, errors.Join(errors.New("factor: market settlement metadata differs from configured currency"), cleanup())
			}
			units[sid] = unit
		}
		c.Execution.Instruments = units
	}
	if len(skippedOut) > 0 {
		// BtFeatureLevel 11: a pairs strategy skips the pairs whose legs the pool refresh left out (no data in the window).
		unavailable := make(map[string]string, len(skippedOut))
		for _, s := range skippedOut {
			unavailable[s.Symbol] = s.Reason
		}
		for i := range prepared {
			prepared[i].UnavailableSymbols = unavailable
		}
	}
	return prepared, cleanup, skippedOut, nil
}

func assembleFactorStorageInputs(ctx context.Context, spec *config.Spec, task *runtimectx.Runtime, configs []runner.Config, pairs []*orm.Instrument, query func(context.Context, orm.Subscription, int64, int64, int) ([]*orm.DataSeries, error)) ([]runner.Config, error) {
	if task == nil || task.Catalog == nil || task.Symbols == nil || query == nil {
		return nil, errors.New("factor: storage runtime, source catalog, symbols and page reader required")
	}
	configs = slices.Clone(configs)
	u := spec.View()
	policies := []*config.RunPolicyConfig{}
	for _, policy := range u.Policies {
		if policy.Engine == config.EngineFactor {
			policies = append(policies, policy)
		}
	}
	if len(policies) != len(configs) {
		return nil, errors.New("factor: storage strategies must match policy declarations")
	}
	assembly := &factorStorageAssembly{spec: spec, runtime: task, query: query}
	if task.Storage != nil {
		assembly.bootstrap = func(ctx context.Context, plan *datasource.SubscriptionPlan) error {
			return plan.Bootstrap(ctx, ormSeries.NewSeriesRepo(task.Storage))
		}
	}
	if err := attachFactorStorageSideInputs(ctx, task, configs); err != nil {
		return nil, err
	}
	for index := range configs {
		c := &configs[index]
		if len(c.Chunks) > 0 {
			continue
		}
		c.Snapshot = fcore.CloneSnapshotSpec(c.Snapshot)
		if err := resolveFactorStorageUniverse(task, c, policies[index], pairs); err != nil {
			return nil, err
		}
		if err := bindFactorStorageSymbols(task, c); err != nil {
			return nil, err
		}
		plan, _, err := runner.CompileDefinition(*c)
		if err != nil {
			return nil, err
		}
		if err := bindFactorStorageReferenceSymbols(task, c, plan); err != nil {
			return nil, err
		}
		if err := assembly.addConfigRequests(task, c, plan); err != nil {
			return nil, err
		}
	}
	return assembly.install(ctx, configs, nil)
}

// attachFactorStorageSideInputs wires fundamentals and group memberships as side inputs read from the same storage
// as the series: the loader is asked only when a plan reads fundamentals, the membership history is one small as-of
// index per run.
func attachFactorStorageSideInputs(ctx context.Context, task *runtimectx.Runtime, configs []runner.Config) error {
	if task.Storage == nil {
		return nil
	}
	var membership *refdata.MembershipIndex
	for index := range configs {
		if configs[index].Fin == nil && configs[index].FinLoader == nil {
			configs[index].FinLoader = runner.NewStorageFin(task.Storage)
		}
		if configs[index].Membership != nil {
			continue
		}
		if membership == nil {
			loaded, err := runner.LoadStorageMembership(ctx, task.Storage)
			if err != nil {
				return err
			}
			membership = loaded
		}
		configs[index].Membership = membership
	}
	return nil
}

// resolveFactorStorageUniverse derives the default storage universe for a config whose snapshot names none.
func resolveFactorStorageUniverse(task *runtimectx.Runtime, c *runner.Config, policy *config.RunPolicyConfig, pairs []*orm.Instrument) error {
	selected := pairs
	if len(policy.Pairs) > 0 {
		// a policy names its pairs in each of its own markets
		var quotes []string
		if cfg := task.Config.View(); cfg != nil {
			quotes = cfg.QuoteCurrencies()
		}
		named, err := task.Symbols.ResolveNames(policy.Pairs, policy.Markets, quotes...)
		if err != nil {
			return err
		}
		selected = named
	}
	ids := []int32{}
	for _, symbol := range selected {
		ids = append(ids, symbol.ID)
	}
	if len(ids) == 0 {
		return errors.New("factor: storage policy has an empty universe")
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	ids = slices.Compact(ids)
	if c.Snapshot.Universe.Version == "" {
		raw, _ := json.Marshal(ids)
		digest := sha256.Sum256(raw)
		isStatic := !c.EffectiveRollingUniverse().Enabled()
		prefix := "storage-static:"
		if !isStatic {
			prefix = "storage-rolling:"
		}
		c.Snapshot.Universe = fcore.Universe{Version: prefix + hex.EncodeToString(digest[:]), Investable: ids, Reference: ids, Tradable: ids, Evaluation: ids, Tracked: ids, Static: isStatic}
	}
	return nil
}

// bindFactorStorageSymbols fills SIDMap/Assets/SpotSIDs/calendar labels for every universe SID.
func bindFactorStorageSymbols(task *runtimectx.Runtime, c *runner.Config) error {
	if c.Snapshot.SIDMap == nil {
		c.Snapshot.SIDMap = map[int32]string{}
	}
	requiredIDs := slices.Clone(c.Snapshot.Universe.Tracked)
	requiredIDs = append(requiredIDs, c.Snapshot.Universe.Investable...)
	requiredIDs = append(requiredIDs, c.Snapshot.Universe.Reference...)
	requiredIDs = append(requiredIDs, c.Snapshot.Universe.Evaluation...)
	spotSet := make(map[int32]bool)
	for _, sid := range c.SpotSIDs {
		spotSet[sid] = true
	}
	var cals []*calendar.Calendar
	var instruments []*orm.Instrument
	for _, sid := range requiredIDs {
		symbol := task.Symbols.BySID(sid)
		if symbol == nil {
			return fmt.Errorf("factor: storage SID %d missing symbol identity", sid)
		}
		instruments = append(instruments, symbol)
		if cal := symbol.Calendar(); !slices.Contains(cals, cal) {
			cals = append(cals, cal)
		}
		if declared := c.Snapshot.SIDMap[sid]; declared != "" && declared != symbol.Symbol {
			return fmt.Errorf("factor: storage SID %d identity mismatch", sid)
		}
		c.Snapshot.SIDMap[sid] = symbol.Symbol
		if c.Snapshot.Assets == nil {
			c.Snapshot.Assets = map[int32]string{}
		}
		c.Snapshot.Assets[sid] = symbol.Asset
		if symbol.Kind == orm.KindSpot {
			spotSet[sid] = true
		}
	}
	var startMS, endMS int64
	if view := task.Config.View(); view != nil && view.TimeRange != nil {
		startMS, endMS = view.TimeRange.StartMS, view.TimeRange.EndMS
		c.Manifest.Labels = slices.Clone(c.Manifest.Labels)
		calendarLabelPeriods(c.Manifest.Labels, view.TimeRange.EndMS, cals)
	}
	if err := bindFactorGridCalendar(c, instruments, startMS, endMS, "run_timeframes"); err != nil {
		return err
	}
	if len(spotSet) > 0 {
		spotIDs := make([]int32, 0, len(spotSet))
		for sid := range spotSet {
			spotIDs = append(spotIDs, sid)
		}
		sort.Slice(spotIDs, func(i, j int) bool { return spotIDs[i] < spotIDs[j] })
		c.SpotSIDs = spotIDs
	}
	return nil
}

func bindFactorStorageReferenceSymbols(task *runtimectx.Runtime, c *runner.Config, plan *fcore.Plan) error {
	for _, refSym := range plan.ReferenceSymbols() {
		symbol, refErr := task.Symbols.Resolve(refSym)
		if refErr != nil {
			return fmt.Errorf("factor: storage reference symbol %q: %w", refSym, refErr)
		}
		if declared := c.Snapshot.SIDMap[symbol.ID]; declared != "" && declared != symbol.Symbol {
			return fmt.Errorf("factor: storage SID %d identity mismatch", symbol.ID)
		}
		c.Snapshot.SIDMap[symbol.ID] = symbol.Symbol
	}
	return nil
}

// addRequest appends one required subscription request per SID.
func (a *factorStorageAssembly) addRequest(source, freq string, fields []string, warm int, sids []int32, consumer string, maxAge int64) error {
	for _, sid := range sids {
		symbol := a.runtime.Symbols.BySID(sid)
		if symbol == nil {
			return fmt.Errorf("factor: storage SID %d missing source identity", sid)
		}
		a.requests = append(a.requests, datasource.SubscriptionRequest{Subscription: orm.Subscription{Source: source, TimeFrame: freq, Fields: fields, WarmupNum: warm, Ins: symbol}, Consumer: consumer, Required: true, MaxAgeMS: maxAge})
	}
	return nil
}

// addConfigRequests registers the factor inputs, rolling-universe volume, price and funding streams of one config.
func (a *factorStorageAssembly) addConfigRequests(task *runtimectx.Runtime, c *runner.Config, plan *fcore.Plan) error {
	factorIDs := slices.Compact(append(slices.Clone(c.Snapshot.Universe.Reference), c.Snapshot.Universe.Investable...))
	if err := a.addScopedInputRequests(c, plan, factorIDs); err != nil {
		return err
	}
	if roll := c.EffectiveRollingUniverse(); roll != nil && roll.Enabled() {
		norm, err := finputs.NormalizeRollingUniverseConfig(*roll)
		if err != nil {
			return err
		}
		if _, err := finputs.ResolveAlwaysIncludeSIDs(norm.AlwaysInclude, factorIDs, c.Snapshot.SIDMap); err != nil {
			return err
		}
		volTF := plan.TimeFrame()
		if volTF == "" {
			volTF = c.Factor.TimeFrame
		}
		if volTF != "" && volTF != "event" {
			if err := a.addRequest(orm.SeriesSourceKline, volTF, []string{"close", "volume", "quote"}, norm.RequiredWarmupBars(c.DecisionInterval), factorIDs, "universe:"+c.StrategyID, 0); err != nil {
				return err
			}
		}
	}
	executionIDs := append(slices.Clone(c.Snapshot.Universe.Investable), c.Snapshot.Universe.Tracked...)
	if err := a.addRequest(c.Prices.Source, c.Prices.TimeFrame, []string{c.Prices.Field}, 0, executionIDs, "price:"+c.StrategyID, 0); err != nil {
		return err
	}
	if c.Manifest.Costs.FundingPolicy == "required-stream" || c.Manifest.Costs.FundingPolicy == "storage" {
		return a.addFundingRequests(task, c, executionIDs)
	}
	return nil
}

func (a *factorStorageAssembly) addFundingRequests(task *runtimectx.Runtime, c *runner.Config, executionIDs []int32) error {
	fundingTF := "event"
	fundingWarm := 0
	if src := task.Catalog.GetDataSource(c.FundingSource); src != nil && src.Info() != nil && src.Info().TimeFrame != "" {
		fundingTF = src.Info().TimeFrame
		if fundingTF != "event" {
			fundingWarm = 1
		}
	}
	fundingIDs := make([]int32, 0, len(executionIDs))
	for _, sid := range executionIDs {
		symbol := task.Symbols.BySID(sid)
		if symbol != nil && symbol.Kind == orm.KindSpot {
			continue
		}
		if unit, ok := c.Execution.Instruments[sid]; ok && !unit.HasPerpetualFunding() {
			continue
		}
		fundingIDs = append(fundingIDs, sid)
	}
	if len(fundingIDs) > 0 {
		return a.addRequest(c.FundingSource, fundingTF, []string{"rate"}, fundingWarm, fundingIDs, "funding:"+c.StrategyID, 0)
	}
	return nil
}

func (a *factorStorageAssembly) addScopedInputRequests(c *runner.Config, plan *fcore.Plan, factorIDs []int32) error {
	needStopOHLC := c.Manifest.Portfolio.Holding != nil && c.Manifest.Portfolio.Holding.HasStopProtection()
	scopedInputs := runner.ResearchInputs(*c, plan)
	hasAsOfLookback := false
	for _, input := range scopedInputs {
		if input.AsOfLatest && input.TimeFrame != "" && input.TimeFrame != "event" {
			hasAsOfLookback = true
			break
		}
	}
	for _, input := range scopedInputs {
		fields := input.Fields
		if needStopOHLC && input.Source == orm.SeriesSourceKline && input.TimeFrame == plan.TimeFrame() {
			fields = append(slices.Clone(fields), "high", "low", "close")
			sort.Strings(fields)
			fields = slices.Compact(fields)
		}
		warm := input.WarmupLength
		if hasAsOfLookback && !input.AsOfLatest && warm == 0 && input.TimeFrame != "" && input.TimeFrame != "event" {
			warm = 1
		}
		if input.AsOfLatest && input.TimeFrame != "" && input.TimeFrame != "event" {
			if stepSecs, tfErr := utils.TFToSecSafe(input.TimeFrame); tfErr == nil && stepSecs > 0 {
				stepMS := int64(stepSecs) * 1000
				lookbackMS := int64(plan.WarmupLength()) * c.DecisionInterval
				if input.MaxAge > 0 && input.MaxAge > stepMS {
					lookbackMS += input.MaxAge
				}
				needed := int((lookbackMS+stepMS-1)/stepMS) + 1
				if needed > warm {
					warm = needed
				}
			}
		}
		var targetSIDs []int32
		if input.AllAssets {
			targetSIDs = append(targetSIDs, factorIDs...)
		}
		for _, refSym := range input.RefSymbols {
			if refSID, ok := c.Snapshot.ResolveSymbolSID(refSym); ok {
				targetSIDs = append(targetSIDs, refSID)
			}
		}
		sort.Slice(targetSIDs, func(i, j int) bool { return targetSIDs[i] < targetSIDs[j] })
		targetSIDs = slices.Compact(targetSIDs)
		if err := a.addRequest(input.Source, input.TimeFrame, fields, warm, targetSIDs, "factor:"+c.StrategyID, input.MaxAge); err != nil {
			return err
		}
	}
	return nil
}

type factorStorageReadOptions struct {
	page, prefetch, concurrency int
	pageBytes                   int64
}

// storageReadOptions decodes the page/prefetch tuning keys of the run's data section.
func (a *factorStorageAssembly) storageReadOptions(configs []runner.Config) (factorStorageReadOptions, error) {
	u := a.spec.View()
	o := factorStorageReadOptions{page: 20000}
	if value, ok := u.Data["page_rows"]; ok {
		if err := decodeFactorFields(map[string]any{"PageRows": value}, &struct{ PageRows *int }{&o.page}); err != nil {
			return o, err
		}
	}
	if value, ok := u.Data["prefetch_rows"]; ok {
		if err := decodeFactorFields(map[string]any{"PrefetchRows": value}, &struct{ PrefetchRows *int }{&o.prefetch}); err != nil {
			return o, err
		}
	} else {
		for _, c := range configs {
			if len(c.Chunks) == 0 && (o.prefetch == 0 || c.MaxRecords/2 < o.prefetch) {
				o.prefetch = c.MaxRecords / 2
			}
		}
	}
	if value, ok := u.Data["page_bytes"]; ok {
		if err := decodeFactorFields(map[string]any{"PageBytes": value}, &struct{ PageBytes *int64 }{&o.pageBytes}); err != nil {
			return o, err
		}
	}
	if value, ok := u.Data["prefetch_concurrency"]; ok {
		if err := decodeFactorFields(map[string]any{"PrefetchConcurrency": value}, &struct{ PrefetchConcurrency *int }{&o.concurrency}); err != nil {
			return o, err
		}
	}
	return o, nil
}

// storageStreams builds the runner streams of a compiled plan; one source identity is shared across every
// timeframe of that source.
func (a *factorStorageAssembly) storageStreams(ctx context.Context, plan *datasource.SubscriptionPlan) ([]finput.StorageStream, map[string]datasource.SubscriptionSourceMetadata, error) {
	streams := []finput.StorageStream{}
	meta := plan.SourceMetadata()
	if _, exists := meta[orm.SeriesSourceKline]; exists {
		schema, err := a.klineSchemaHash(ctx, plan)
		if err != nil {
			return nil, nil, err
		}
		meta[orm.SeriesSourceKline] = datasource.SubscriptionSourceMetadata{Version: "storage-latest:" + schema, SchemaHash: schema}
	}
	for _, stream := range plan.Streams() {
		identity := meta[stream.Subscription.Source]
		if identity.Version == "" {
			identity.Version = "storage-latest:" + identity.SchemaHash
		}
		meta[stream.Subscription.Source] = identity
		streams = append(streams, finput.StorageStream{Subscription: stream.Subscription, WarmupStartMS: stream.WarmupStartMS, SourceVersion: identity.Version, SchemaHash: identity.SchemaHash})
	}
	for i := range streams {
		identity := meta[streams[i].Subscription.Source]
		streams[i].SourceVersion = identity.Version
		streams[i].SchemaHash = identity.SchemaHash
	}
	return streams, meta, nil
}

func (a *factorStorageAssembly) install(ctx context.Context, configs []runner.Config, extra []*orm.Subscription) ([]runner.Config, error) {
	u := a.spec.View()
	snapshot, snapshotErr := a.spec.ForRuntime()
	if snapshotErr != nil {
		return nil, snapshotErr
	}
	timeRange := snapshot.View().TimeRange
	requests := slices.Clone(a.requests)
	for _, sub := range extra {
		if sub != nil {
			requests = append(requests, datasource.SubscriptionRequest{Subscription: *sub, Consumer: "time-series", Required: true})
		}
	}
	namespace := a.runtime.ID
	if a.runtime.Storage != nil {
		namespace = a.runtime.Storage.Identity()
	}
	if configured, ok := u.Data["namespace"].(string); ok {
		namespace += "/namespace/" + configured
	}
	ro, err := a.storageReadOptions(configs)
	if err != nil {
		return nil, err
	}
	plan, err := a.runtime.Catalog.CompileSubscriptionPlan(ctx, requests, datasource.SubscriptionPlanOptions{Namespace: namespace, AnchorMS: timeRange.StartMS, EndMS: timeRange.EndMS, PageRows: ro.page, PrefetchRows: ro.prefetch, PageBytes: ro.pageBytes})
	if err != nil {
		return nil, err
	}
	streams, meta, err := a.storageStreams(ctx, plan)
	if err != nil {
		return nil, err
	}
	options := plan.Options()
	for _, c := range configs {
		if len(c.Chunks) == 0 && c.MaxRecords < options.PrefetchRows+len(streams) {
			return nil, errors.New("factor: max_records must cover compiled prefetch plus stream snapshots")
		}
	}
	queryPage := func(ctx context.Context, sub orm.Subscription, start, end int64, limit int) ([]*orm.DataSeries, error) {
		ctx = orm.WithSeriesReadByteLimit(ctx, options.PageBytes)
		rows, err := a.query(ctx, sub, start, end, limit)
		if err == nil {
			err = orm.CheckDataSeriesBytes(ctx, rows)
		}
		if err != nil {
			return nil, err
		}
		return rows, nil
	}
	factory, err := finput.NewStorageInputFactory(finput.StorageInputOptions{Namespace: namespace, PITPolicy: "static-approximation", FromMS: timeRange.StartMS, ToMS: timeRange.EndMS, PageRows: options.PageRows, PrefetchRows: options.PrefetchRows, PrefetchConcurrency: ro.concurrency, Streams: streams, QueryPage: queryPage, OwnedPages: true})
	if err != nil {
		return nil, err
	}
	input := &factorStorageInput{HistoricalInputFactory: factory, assembly: a, plan: plan}
	return attachFactorStorageInput(configs, input, meta, namespace), nil
}

// attachFactorStorageInput clones configs and stamps source identities, the shared input and the namespace.
func attachFactorStorageInput(configs []runner.Config, input *factorStorageInput, meta map[string]datasource.SubscriptionSourceMetadata, namespace string) []runner.Config {
	configs = slices.Clone(configs)
	for i := range configs {
		c := &configs[i]
		if len(c.Chunks) > 0 {
			continue
		}
		c.Snapshot = fcore.CloneSnapshotSpec(c.Snapshot)
		if c.Snapshot.Schemas == nil {
			c.Snapshot.Schemas = map[string]string{}
		}
		if c.Snapshot.SourceVersions == nil {
			c.Snapshot.SourceVersions = map[string]string{}
		}
		for source, identity := range meta {
			c.Snapshot.Schemas[source] = identity.SchemaHash
			c.Snapshot.SourceVersions[source] = identity.Version
		}
		c.HistoricalInput = input
		c.ComputationContext.DataNamespace = namespace
	}
	return configs
}

// klineSchemaHash identifies the physical K-line projection the plan reads. Bars are stored per bar family, so
// the projection is described per (timeframe, family of the subscribed instruments). The default family keeps
// the bare timeframe as its projection key; other families are keyed "<family>:<timeframe>".
func (a *factorStorageAssembly) klineSchemaHash(ctx context.Context, plan *datasource.SubscriptionPlan) (string, error) {
	type projection struct {
		key, tf string
		ins     *orm.Instrument // one instrument of the family: it selects the bar table
	}
	defaultFam := (*orm.Instrument)(nil).BarFamily()
	famOrder := map[string]int{}
	for i, fam := range orm.BarFamilies() {
		famOrder[fam.Name] = i
	}
	fields := map[string][]string{}
	items := map[string]*projection{}
	for _, stream := range plan.Streams() {
		if stream.Subscription.Source == orm.SeriesSourceKline {
			tf := stream.Subscription.TimeFrame
			fam := stream.Subscription.Ins.BarFamily()
			key := tf
			if fam != defaultFam {
				key = fam.Name + ":" + tf
			}
			if items[key] == nil {
				items[key] = &projection{key: key, tf: tf, ins: stream.Subscription.Ins}
			}
			fields[key] = orm.MergeSeriesFields(fields[key], stream.Subscription.Fields, stream.Subscription.SeriesFields)
		}
	}
	order := make([]*projection, 0, len(items))
	for key, item := range items {
		order = append(order, item)
		sort.Strings(fields[key])
	}
	sort.Slice(order, func(i, j int) bool {
		if order[i].tf != order[j].tf {
			return order[i].tf < order[j].tf
		}
		return famOrder[order[i].ins.BarFamily().Name] < famOrder[order[j].ins.BarFamily().Name]
	})
	schemas := make([]ormSeries.KlineProjectionSchema, 0, len(fields))
	prefix := "projection-metadata-only:"
	if a.runtime.Storage != nil && len(fields) > 0 {
		session, conn, err := a.runtime.Storage.Conn(ctx)
		if err != nil {
			return "", err
		}
		defer conn.Release()
		for _, item := range order {
			schema, err := ormSeries.On(session).ReadBarProjectionSchema(ctx, item.ins, item.tf, fields[item.key])
			if err != nil {
				return "", err
			}
			schemas = append(schemas, schema)
		}
		prefix = ""
	}
	raw, err := json.Marshal(struct {
		Namespace, Source string
		Projection        map[string][]string
		Schemas           []ormSeries.KlineProjectionSchema
	}{plan.Options().Namespace, orm.SeriesSourceKline, fields, schemas})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return prefix + hex.EncodeToString(digest[:]), nil
}

// Called after actual mixed TS jobs exist, before opening any replay reader.
// This rebuilds the immutable union plan without repeating strategy startup.
func extendFactorStorageInputs(ctx context.Context, configs []runner.Config, subs []*orm.Subscription) ([]runner.Config, error) {
	for _, c := range configs {
		if input, ok := c.HistoricalInput.(*factorStorageInput); ok {
			return input.assembly.install(ctx, configs, subs)
		}
	}
	return configs, nil
}
