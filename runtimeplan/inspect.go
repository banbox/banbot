package runtimeplan

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/strat"
	utils2 "github.com/banbox/banexg/utils"
	ta "github.com/banbox/banta"
	"gopkg.in/yaml.v3"
)

func DecodeRequest(data []byte) (*RequestV1, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var req RequestV1
	if err := dec.Decode(&req); err != nil {
		return nil, fmt.Errorf("decode runtime data plan request: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("decode runtime data plan request: trailing JSON value")
		}
		return nil, fmt.Errorf("decode runtime data plan request: %w", err)
	}
	return &req, nil
}

func Inspect(req *RequestV1, dataDir string) (*OutputV1, error) {
	requestHash, cfg, err := validateRequest(req)
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(dataDir) {
		return nil, fmt.Errorf("runtime data plan data directory must be absolute")
	}
	if err := cfg.NormalizeRunPolicies(); err != nil {
		return nil, fmt.Errorf("initialize runtime data plan config: %s", err.Short())
	}
	if cfg.PairMgr == nil {
		cfg.PairMgr = &config.PairMgrConfig{}
	}
	if len(cfg.RunTimeframes) == 0 {
		cfg.RunTimeframes = canonicalizedStrings(config.SplitTimeFrames(cfg.TimeFrames))
	}
	cfg.Pairs = slices.Clone(req.InitialSymbols)
	cfg.TimeRange = &config.TimeTuple{StartMS: req.TimeStartMS, EndMS: req.TimeEndMS}
	snapshot := config.NewSpecWithDirs(cfg, dataDir, "")
	cfg = snapshot.View()

	var marketRefs []core.MarketRef
	for _, label := range cfg.MarketLabels() {
		market := cfg.Markets[label]
		marketRefs = append(marketRefs, core.MarketRef{Label: label, Profile: market.Profile,
			DataVenue: market.DataVenue(), TradeVenue: market.TradeVenue(), Type: market.Type})
	}
	runtimeCore, coreErr := core.NewState(nil, core.WithMode(core.ModeBacktest), core.WithMarkets(marketRefs), core.WithNetDisable(true))
	if coreErr != nil {
		return nil, fmt.Errorf("initialize runtime data plan core state: %s", coreErr.Short())
	}
	defer runtimeCore.Close()
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(req.TimeStartMS)

	symbols := make([]*orm.Instrument, 0, len(req.MarketUniverse))
	for _, item := range req.MarketUniverse {
		if cfg.Markets[item.Market] == nil {
			return nil, fmt.Errorf("install frozen market universe: unknown market %q of %s", item.Market, item.Symbol)
		}
		symbols = append(symbols, &orm.Instrument{
			ID: item.SID, Scope: item.Venue, Asset: item.Asset, Kind: item.Kind, Inverse: item.Inverse,
			Symbol: item.Symbol, Base: item.Base, Quote: item.Quote, Settle: item.Settle, Combined: item.Combined, ListMs: item.ListMS, DelistMs: item.DelistMS,
		})
	}
	// the frozen universe is the whole catalog: the configured markets select instruments by (data venue, market
	// label) below (configKey). Bare symbols resolve on the data venue the markets share; markets on several
	// venues leave the catalog without a default venue, so a bare symbol is ambiguous instead of silently taken
	// from whichever market sorts first
	symbolState := ormCatalog.NewCatalogForVenue(sharedDataVenue(cfg))
	if err := symbolState.SetInstruments(symbols); err != nil {
		return nil, fmt.Errorf("install frozen market universe: %w", err)
	}

	strategyState := engine.NewStateWithEnv(&rtenv.Env{Core: runtimeCore, Clock: clock, Config: config.WrapSpec(cfg, ""), Symbols: symbolState})
	semantic := collectSemanticPlan(req, cfg, symbolState, strategyState, runtimeCore, snapshot.DefaultAccount())
	output := &OutputV1{
		Version: Version, RequestSHA256: requestHash, SelectionMode: semantic.SelectionMode,
		InitialSymbols: semantic.InitialSymbols, Policies: semantic.Policies,
		Requirements: semantic.Requirements, Unsupported: semantic.Unsupported,
	}
	output.SemanticPlanSHA256, err = SemanticPlanSHA256(semantic)
	if err != nil {
		return nil, err
	}
	if len(output.Unsupported) > 0 {
		return output, fmt.Errorf("runtime data plan contains %d unsupported item(s)", len(output.Unsupported))
	}
	return output, nil
}

func MarshalOutput(output *OutputV1) ([]byte, error) {
	data, err := json.Marshal(output)
	if err != nil {
		return nil, fmt.Errorf("marshal runtime data plan output: %w", err)
	}
	return data, nil
}

// RequestSHA256 returns the canonical versioned digest of a runtime plan request.
func RequestSHA256(request RequestV1) (string, error) {
	return hashJSON(requestHashDomain, request)
}

// SemanticPlanSHA256 returns the canonical versioned digest of a semantic runtime plan.
func SemanticPlanSHA256(plan SemanticPlanV1) (string, error) {
	return hashJSON(semanticHashDomain, plan)
}

// MarketUniverseSHA256 returns the canonical versioned digest of a market universe.
func MarketUniverseSHA256(markets []MarketSymbolV1) (string, error) {
	return hashJSON(universeHashDomain, markets)
}

// InputPairsSHA256 returns the canonical versioned digest of the ordered input symbols.
func InputPairsSHA256(symbols []string) (string, error) {
	return hashJSON(pairsHashDomain, symbols)
}

func validateRequest(req *RequestV1) (string, *config.Config, error) {
	if req == nil || req.Version != Version {
		return "", nil, fmt.Errorf("runtime data plan request version must be %d", Version)
	}
	requiredText := map[string]string{
		"compile_key": req.CompileKey, "compile_base_name": req.CompileBaseName,
		"compile_version": req.CompileVersion, "banbot_commit": req.BanbotCommit,
	}
	for name, value := range requiredText {
		if strings.TrimSpace(value) == "" {
			return "", nil, fmt.Errorf("%s is required", name)
		}
	}
	hashes := map[string]string{
		"strategy_input_sha256":         req.StrategyInputSHA256,
		"strategy_source_sha256":        req.StrategySourceSHA256,
		"compile_manifest_sha256":       req.CompileManifestSHA256,
		"compiled_binary_sha256":        req.CompiledBinarySHA256,
		"banbot_source_manifest_sha256": req.BanbotSourceManifestSHA256,
		"config_sha256":                 req.ConfigSHA256,
		"config_semantic_sha256":        req.ConfigSemanticSHA256,
		"market_universe_sha256":        req.MarketUniverseSHA256,
		"input_pairs_sha256":            req.InputPairsSHA256,
	}
	for name, value := range hashes {
		if !validSHA256(value) {
			return "", nil, fmt.Errorf("%s must be a lowercase SHA-256", name)
		}
	}
	if (strings.TrimSpace(req.MarketSnapshotIdentity) == "") !=
		(strings.TrimSpace(req.MarketSnapshotSHA256) == "") {
		return "", nil, fmt.Errorf("market snapshot identity and SHA-256 must be provided together")
	}
	if req.MarketSnapshotIdentity != "" && !validSHA256(req.MarketSnapshotSHA256) {
		return "", nil, fmt.Errorf("market_snapshot_sha256 must be a lowercase SHA-256")
	}
	if req.ConfigYAML == "" || rawHash([]byte(req.ConfigYAML)) != req.ConfigSHA256 {
		return "", nil, fmt.Errorf("config_sha256 does not match exact config_yaml bytes")
	}
	if req.TimeStartMS < 100_000_000_000 || req.TimeEndMS <= req.TimeStartMS {
		return "", nil, fmt.Errorf("invalid runtime data plan time range")
	}
	if req.MarketUniverse == nil || !canonicalUniverse(req.MarketUniverse) {
		return "", nil, fmt.Errorf("market_universe must be sorted, unique, and valid")
	}
	universeHash, err := MarketUniverseSHA256(req.MarketUniverse)
	if err != nil {
		return "", nil, fmt.Errorf("hash market_universe: %w", err)
	}
	if universeHash != req.MarketUniverseSHA256 {
		return "", nil, fmt.Errorf("market_universe_sha256 mismatch")
	}
	if req.InitialSymbols == nil || !orderedUniqueStrings(req.InitialSymbols) {
		return "", nil, fmt.Errorf("initial_symbols must be ordered, unique, and valid")
	}
	pairsHash, err := InputPairsSHA256(req.InitialSymbols)
	if err != nil {
		return "", nil, fmt.Errorf("hash initial_symbols: %w", err)
	}
	if pairsHash != req.InputPairsSHA256 {
		return "", nil, fmt.Errorf("input_pairs_sha256 mismatch")
	}
	var cfg config.Config
	if err := yaml.Unmarshal([]byte(req.ConfigYAML), &cfg); err != nil {
		return "", nil, fmt.Errorf("decode config_yaml: %w", err)
	}
	if len(cfg.Markets) == 0 {
		return "", nil, fmt.Errorf("config_yaml markets is required")
	}
	if err := cfg.NormalizeMarkets(); err != nil {
		return "", nil, fmt.Errorf("config_yaml markets: %s", err.Short())
	}
	if len(cfg.TimeSeriesPolicies()) == 0 {
		return "", nil, fmt.Errorf("config_yaml run_policy is required")
	}
	requestHash, err := RequestSHA256(*req)
	if err != nil {
		return "", nil, fmt.Errorf("hash runtime data plan request: %w", err)
	}
	return requestHash, &cfg, nil
}

// planCollector is the shared context of one collectSemanticPlan run.
type planCollector struct {
	plan           *SemanticPlanV1
	req            *RequestV1
	cfg            *config.Config
	universe       *frozenUniverse
	envs           map[string]*ta.BarEnv
	defaultAccount string
	strategyState  *engine.State
	runtimeCore    *core.State
}

func collectSemanticPlan(req *RequestV1, cfg *config.Config, symbolState *ormCatalog.Catalog,
	strategyState *engine.State, runtimeCore *core.State, defaultAccount string,
) SemanticPlanV1 {
	plan := SemanticPlanV1{
		Version: Version, SelectionMode: SelectionMode, InitialSymbols: slices.Clone(req.InitialSymbols),
		Policies: make([]PolicyV1, 0, len(cfg.TimeSeriesPolicies())), Requirements: []RequirementV1{}, Unsupported: []UnsupportedV1{},
	}
	universe := newFrozenUniverse(req, cfg, symbolState)
	for _, symbol := range req.InitialSymbols {
		if universe.byKey[configKey(symbol)] == nil {
			plan.Unsupported = append(plan.Unsupported, unsupported("symbol_outside_snapshot", "", symbol, "", "initial symbol is outside the configured frozen market"))
		}
	}
	frameworkPairListSymbols := frameworkPairListInputs(req, cfg)
	// CalcPairTfScores still evaluates the frozen symbols in strict replay. Keep
	// the 600-bar score requirements even when pair-list discovery is skipped.
	frameworkPairScoreSymbols := slices.Clone(req.InitialSymbols)

	pc := &planCollector{plan: &plan, req: req, cfg: cfg, universe: universe, envs: make(map[string]*ta.BarEnv),
		defaultAccount: defaultAccount, strategyState: strategyState, runtimeCore: runtimeCore}
	for _, policy := range cfg.TimeSeriesPolicies() {
		frameworkPairScoreSymbols = append(frameworkPairScoreSymbols, pc.collectPolicy(policy)...)
	}
	collectFrameworkRequirements(&plan, cfg, universe, frameworkPairListSymbols,
		stableUniqueStrings(frameworkPairScoreSymbols))
	canonicalizePlan(&plan)
	return plan
}

// newFrozenUniverse indexes the request's market universe by symbol key, market label and configured name.
func newFrozenUniverse(req *RequestV1, cfg *config.Config, symbolState *ormCatalog.Catalog) *frozenUniverse {
	universe := &frozenUniverse{byKey: make(map[string]*orm.Instrument, len(req.MarketUniverse)), labels: make(map[int32]string, len(req.MarketUniverse)), byIdent: make(map[string]string, len(req.MarketUniverse))}
	for _, item := range req.MarketUniverse {
		exs := symbolState.BySID(item.SID)
		universe.byKey[symbolKey(item.Venue, item.Market, item.Symbol)] = exs
		universe.labels[item.SID] = item.Market
		if _, ok := universe.byIdent[item.Venue+"\x00"+item.Symbol]; !ok {
			universe.byIdent[item.Venue+"\x00"+item.Symbol] = item.Market
		}
	}
	// A symbol the configuration names is the instrument of the first configured market, in label order, that
	// the frozen universe lists it under on the market's data venue.
	for _, label := range cfg.MarketLabels() {
		market := cfg.Markets[label]
		for _, item := range req.MarketUniverse {
			if item.Venue != market.DataVenue() || item.Market != label {
				continue
			}
			if key := configKey(item.Symbol); universe.byKey[key] == nil {
				universe.byKey[key] = universe.byKey[symbolKey(item.Venue, item.Market, item.Symbol)]
			}
		}
	}
	return universe
}

// frameworkPairListInputs is the symbol set the framework pair-list refresh reads.
func frameworkPairListInputs(req *RequestV1, cfg *config.Config) []string {
	frozenStaticPairs := len(req.InitialSymbols) > 0 && len(cfg.PairFilters) == 0 &&
		(cfg.PairMgr == nil || !cfg.PairMgr.ForceFilters) && cfg.BTStrict && cfg.BTNoKlineDownload
	symbols := slices.Clone(req.InitialSymbols)
	if frozenStaticPairs {
		// Strict replay already binds the static universe and forbids downloads.
		// The static pair-list path does not read its one-bar discovery input.
		symbols = nil
	}
	for _, policy := range cfg.TimeSeriesPolicies() {
		symbols = append(symbols, policy.Pairs...)
	}
	return stableUniqueStrings(symbols)
}

// collectPolicy plans one policy and appends its PolicyV1 and unsupported items. It returns the selected
// symbols that feed the framework pair-score requirements (nil when the policy stops before selection).
func (pc *planCollector) collectPolicy(policy *config.RunPolicyConfig) []string {
	plan, cfg := pc.plan, pc.cfg
	policyID := policy.ID()
	base, panicText := makeStrategy(pc.strategyState, policy)
	if panicText != "" {
		plan.Unsupported = append(plan.Unsupported, unsupported("constructor_panic", policyID, "", "", panicText))
		plan.Policies = append(plan.Policies, PolicyV1{PolicyID: policyID, SelectedSymbols: []string{}, CoverageSymbols: []string{}, AllowedRunTimeframes: []string{}})
		return nil
	}
	baseAllowed := allowedTimeframes(base, cfg.RunTimeframes)
	if policy.RefineTF == nil && !base.RefineTF.IsZero() {
		policy.RefineTF = base.RefineTF.Selector()
	}
	if len(policy.Filters) > 0 {
		plan.Unsupported = append(plan.Unsupported, unsupported("policy_filters_require_runtime_data", policyID, "", "", "run_policy filters cannot be evaluated without runtime market data"))
		plan.Policies = append(plan.Policies, PolicyV1{PolicyID: policyID, SelectedSymbols: []string{}, CoverageSymbols: []string{}, AllowedRunTimeframes: baseAllowed})
		return nil
	}
	selected := pc.selectSymbols(policy, base, policyID)
	scoreSymbols := slices.Clone(selected)
	maxPair, maxPairErr := effectivePolicyMaxPair(policy, cfg, pc.defaultAccount)
	if maxPairErr != "" {
		plan.Unsupported = append(plan.Unsupported, unsupported("invalid_max_pair", policyID, "", "", maxPairErr))
		selected = selected[:0]
	} else if maxPair > 0 && len(selected) > maxPair {
		selected = selected[:maxPair]
	}
	coverage := canonicalizedStrings(selected)
	if base.PickTimeFrame != nil {
		plan.Unsupported = append(plan.Unsupported, unsupported("pick_timeframe_requires_scores", policyID, "", "", "PickTimeFrame requires runtime timeframe scores that are absent from request v1"))
		plan.Policies = append(plan.Policies, PolicyV1{PolicyID: policyID, SelectedSymbols: selected, CoverageSymbols: coverage, AllowedRunTimeframes: baseAllowed})
		return scoreSymbols
	}
	allowed := pc.collectPolicyJobs(policy, base, policyID, baseAllowed, selected)
	plan.Policies = append(plan.Policies, PolicyV1{PolicyID: policyID, SelectedSymbols: selected, CoverageSymbols: coverage, AllowedRunTimeframes: allowed})
	return scoreSymbols
}

// selectSymbols resolves the policy's symbols (OnSymbols included) and drops those that are invalid or
// outside the frozen universe.
func (pc *planCollector) selectSymbols(policy *config.RunPolicyConfig, base *strat.TradeStrat, policyID string) []string {
	plan := pc.plan
	selected := pc.req.InitialSymbols
	if len(policy.Pairs) > 0 {
		selected = policy.Pairs
	}
	selected = slices.Clone(selected)
	if base.OnSymbols != nil {
		var callbackPanic string
		selected, callbackPanic = callOnSymbols(base, selected)
		if callbackPanic != "" {
			plan.Unsupported = append(plan.Unsupported, unsupported("callback_panic", policyID, "", "", "OnSymbols: "+callbackPanic))
			selected = nil
		}
	}
	selected = stableUniqueStrings(selected)
	validSelected := selected[:0]
	for _, symbol := range selected {
		if symbol == "" || strings.TrimSpace(symbol) != symbol {
			plan.Unsupported = append(plan.Unsupported, unsupported("invalid_symbol", policyID, symbol, "", "selected symbol must be a non-empty canonical string"))
			continue
		}
		if pc.universe.byKey[configKey(symbol)] == nil {
			plan.Unsupported = append(plan.Unsupported, unsupported("symbol_outside_snapshot", policyID, symbol, "", "selected symbol is outside the configured frozen market"))
			continue
		}
		validSelected = append(validSelected, symbol)
	}
	return validSelected
}

// collectPolicyJobs collects the per-symbol, per-timeframe jobs and returns the sorted allowed timeframes.
func (pc *planCollector) collectPolicyJobs(policy *config.RunPolicyConfig, base *strat.TradeStrat, policyID string, baseAllowed, selected []string) []string {
	plan, cfg := pc.plan, pc.cfg
	allowedSet := make(map[string]bool)
	for _, tf := range baseAllowed {
		if _, tfErr := utils2.TFToSecSafe(tf); tfErr != nil {
			plan.Unsupported = append(plan.Unsupported, unsupported("invalid_timeframe", policyID, "", tf, tfErr.Error()))
			continue
		}
		allowedSet[tf] = true
	}
	for _, symbol := range selected {
		jobSymbol := pc.universe.byKey[configKey(symbol)]
		if jobSymbol == nil {
			plan.Unsupported = append(plan.Unsupported, unsupported("symbol_outside_snapshot", policyID, symbol, "", "selected symbol is outside the configured frozen market"))
			continue
		}
		jobPolicy, pairSpecific := policy.PairDup("", symbol)
		jobStrategy := base
		if pairSpecific {
			var panicText string
			jobStrategy, panicText = makeStrategy(pc.strategyState, jobPolicy)
			if panicText != "" {
				plan.Unsupported = append(plan.Unsupported, unsupported("constructor_panic", policyID, symbol, "", panicText))
				continue
			}
			if jobStrategy.PickTimeFrame != nil {
				plan.Unsupported = append(plan.Unsupported, unsupported("pick_timeframe_requires_scores", policyID, symbol, "", "pair-specific PickTimeFrame requires runtime timeframe scores that are absent from request v1"))
				continue
			}
		}
		for _, tf := range allowedTimeframes(jobStrategy, cfg.RunTimeframes) {
			if _, tfErr := utils2.TFToSecSafe(tf); tfErr != nil {
				plan.Unsupported = append(plan.Unsupported, unsupported("invalid_timeframe", policyID, symbol, tf, tfErr.Error()))
				continue
			}
			allowedSet[tf] = true
			collectJob(plan, pc.universe, pc.envs, policyID, jobStrategy, jobSymbol, tf, pc.defaultAccount, pc.strategyState, pc.runtimeCore)
		}
	}
	allowed := make([]string, 0, len(allowedSet))
	for tf := range allowedSet {
		allowed = append(allowed, tf)
	}
	slices.Sort(allowed)
	if len(allowed) == 0 {
		plan.Unsupported = append(plan.Unsupported, unsupported("invalid_timeframe", policyID, "", "", "strategy has no allowed run timeframe"))
	}
	return allowed
}

// configKey is the universe key of a symbol as the configuration names it (resolved through the configured
// markets by collectSemanticPlan).
func configKey(symbol string) string {
	return symbolKey("", "", symbol)
}

func collectFrameworkRequirements(plan *SemanticPlanV1, cfg *config.Config, universe *frozenUniverse,
	pairListSymbols, pairScoreSymbols []string,
) {
	const (
		frameworkPolicyID = "__framework__"
		staticPairTF      = "1h" // goods.RefreshPairList reads one bar for explicit pairs.
		pairScoreBars     = 600  // strat.CalcPairTfScores scores every allowed timeframe.
	)
	if cfg.PairMgr != nil && cfg.PairMgr.ForceFilters && len(cfg.PairFilters) > 1 {
		plan.Unsupported = append(plan.Unsupported, unsupported("forced_pair_filters_require_runtime_data",
			frameworkPolicyID, "", "", "forced pair filters cannot be inspected without runtime market data"))
		return
	}
	scoreTimeframes := slices.Clone(cfg.RunTimeframes)
	for _, policy := range plan.Policies {
		scoreTimeframes = append(scoreTimeframes, policy.AllowedRunTimeframes...)
	}
	scoreTimeframes = canonicalizedStrings(scoreTimeframes)
	for _, symbol := range pairListSymbols {
		target := universe.byKey[configKey(symbol)]
		if target == nil {
			plan.Unsupported = append(plan.Unsupported, unsupported("symbol_outside_snapshot", frameworkPolicyID,
				symbol, "", "framework pair-list symbol is outside the configured frozen market"))
			continue
		}
		addRequirement(plan, RequirementV1{
			PolicyID: frameworkPolicyID, JobExchange: target.Scope, JobMarket: universe.label(target),
			JobSymbol: symbol, JobTimeframe: staticPairTF, Source: orm.SeriesSourceKline,
			TargetExchange: target.Scope, TargetMarket: universe.label(target), TargetSymbol: symbol,
			Timeframe: staticPairTF, WarmupBars: 1, Fields: orm.DefaultKlineFields(),
			SeriesFields: []string{}, Reason: "pair_list",
		})
	}
	for _, timeframe := range scoreTimeframes {
		seconds, err := utils2.TFToSecSafe(timeframe)
		if err == nil && seconds < 60 {
			return
		}
	}
	for _, symbol := range pairScoreSymbols {
		target := universe.byKey[configKey(symbol)]
		if target == nil {
			plan.Unsupported = append(plan.Unsupported, unsupported("symbol_outside_snapshot", frameworkPolicyID,
				symbol, "", "framework pair-score symbol is outside the configured frozen market"))
			continue
		}
		for _, timeframe := range scoreTimeframes {
			addRequirement(plan, RequirementV1{
				PolicyID: frameworkPolicyID, JobExchange: target.Scope, JobMarket: universe.label(target),
				JobSymbol: symbol, JobTimeframe: timeframe, Source: orm.SeriesSourceKline,
				TargetExchange: target.Scope, TargetMarket: universe.label(target), TargetSymbol: symbol,
				Timeframe: timeframe, WarmupBars: pairScoreBars, Fields: orm.DefaultKlineFields(),
				SeriesFields: []string{}, Reason: "pair_score",
			})
		}
	}
}

func collectJob(plan *SemanticPlanV1, universe *frozenUniverse, envs map[string]*ta.BarEnv,
	policyID string, strategy *strat.TradeStrat, symbol *orm.Instrument, tf, defaultAccount string, strategyState *engine.State, runtimeCore *core.State,
) {
	if _, err := utils2.TFToSecSafe(tf); err != nil {
		plan.Unsupported = append(plan.Unsupported, unsupported("invalid_timeframe", policyID, symbol.Symbol, tf, err.Error()))
		return
	}
	env, err := inspectionBarEnv(envs, universe.label(symbol), symbol, tf, runtimeCore)
	if err != nil {
		plan.Unsupported = append(plan.Unsupported, unsupported("invalid_timeframe", policyID, symbol.Symbol, tf, err.Error()))
		return
	}
	planJob := strat.NewPlanJob(strategy, env, symbol, tf, defaultAccount)
	job := planJob.Job
	engine.Of(job).BindRuntimeState(strategyState, runtimeCore, strategyState.Clock)
	addRequirement(plan, RequirementV1{
		PolicyID: policyID, JobExchange: symbol.Scope, JobMarket: universe.label(symbol), JobSymbol: symbol.Symbol, JobTimeframe: tf,
		Source: orm.SeriesSourceKline, TargetExchange: symbol.Scope, TargetMarket: universe.label(symbol), TargetSymbol: symbol.Symbol,
		Timeframe: tf, WarmupBars: max(0, strategy.WarmupNum), Fields: orm.DefaultKlineFields(), SeriesFields: []string{}, Reason: "primary",
	})
	if strategy.Policy.RefineTF == nil && !strategy.RefineTF.IsZero() {
		strategy.Policy.RefineTF = strategy.RefineTF.Selector()
	}
	matchTF, panicText := refineTimeframe(strategyState, strategy.Name, tf)
	if panicText != "" {
		plan.Unsupported = append(plan.Unsupported, unsupported("invalid_timeframe", policyID, symbol.Symbol, tf, "refine timeframe: "+panicText))
		return
	}
	if matchTF != tf {
		addRequirement(plan, RequirementV1{
			PolicyID: policyID, JobExchange: symbol.Scope, JobMarket: universe.label(symbol), JobSymbol: symbol.Symbol, JobTimeframe: tf,
			Source: orm.SeriesSourceKline, TargetExchange: symbol.Scope, TargetMarket: universe.label(symbol), TargetSymbol: symbol.Symbol,
			Timeframe: matchTF, WarmupBars: 0, Fields: orm.DefaultKlineFields(), SeriesFields: []string{}, Reason: "primary",
		})
	}
	if strategy.OnStartUp != nil {
		panicText := callJobCallback(strategy.OnStartUp, job)
		if effect := inspectionOrderEffect(planJob, "OnStartUp"); effect != "" {
			plan.Unsupported = append(plan.Unsupported, unsupported("startup_order_effect", policyID, symbol.Symbol, tf, effect))
			return
		}
		if panicText != "" {
			plan.Unsupported = append(plan.Unsupported, unsupported("callback_panic", policyID, symbol.Symbol, tf, "OnStartUp: "+panicText))
			return
		}
	}
	if strategy.OnPairInfos != nil {
		items, panicText := callPairInfos(strategy, job)
		if effect := inspectionOrderEffect(planJob, "OnPairInfos"); effect != "" {
			plan.Unsupported = append(plan.Unsupported, unsupported("startup_order_effect", policyID, symbol.Symbol, tf, effect))
			return
		} else if panicText != "" {
			plan.Unsupported = append(plan.Unsupported, unsupported("callback_panic", policyID, symbol.Symbol, tf, "OnPairInfos: "+panicText))
		} else {
			for _, sub := range items {
				if sub == nil {
					continue
				}
				targetSymbol := symbol.Symbol
				if sub.Pair != "" && sub.Pair != "_cur_" {
					targetSymbol = sub.Pair
				}
				target := universe.byKey[symbolKey(symbol.Scope, universe.label(symbol), targetSymbol)]
				collectSubscription(plan, universe, policyID, job, target, orm.SeriesSourceKline, sub.TimeFrame, sub.WarmupNum,
					orm.DefaultKlineFields(), nil, "pair_info", targetSymbol)
			}
		}
	}
	if strategy.OnDataSubs != nil {
		items, panicText := callDataSubs(strategy, job)
		if effect := inspectionOrderEffect(planJob, "OnDataSubs"); effect != "" {
			plan.Unsupported = append(plan.Unsupported, unsupported("startup_order_effect", policyID, symbol.Symbol, tf, effect))
			return
		} else if panicText != "" {
			plan.Unsupported = append(plan.Unsupported, unsupported("callback_panic", policyID, symbol.Symbol, tf, "OnDataSubs: "+panicText))
		} else {
			for _, sub := range items {
				if sub == nil {
					continue
				}
				if sub.Source == orm.SeriesSourceDerived {
					if strategy.OnData == nil {
						plan.Unsupported = append(plan.Unsupported, unsupported("invalid_subscription", policyID, symbol.Symbol, tf, "derived subscriptions require OnData"))
						continue
					}
					_, legs, err := engine.Of(job).Eng().ExpandDerivedSub(sub)
					if err != nil {
						plan.Unsupported = append(plan.Unsupported, unsupported("invalid_subscription", policyID, symbol.Symbol, tf, err.Error()))
						continue
					}
					for _, leg := range legs {
						collectSubscription(plan, universe, policyID, job, leg.Ins, leg.Source, leg.TimeFrame, leg.WarmupNum,
							leg.Fields, nil, "derived_leg", leg.Ins.Symbol)
					}
					continue
				}
				target := sub.Ins
				if target == nil {
					target = symbol
				}
				targetSymbol := target.Symbol
				frozen := universe.byKey[symbolKey(target.Scope, universe.label(target), target.Symbol)]
				if target == symbol {
					frozen = symbol
				} else if frozen != nil && target.ID > 0 && target.ID != frozen.ID {
					frozen = nil
				}
				source := orm.NormalizeSeriesSource(sub.Source)
				seriesFields := orm.MergeSeriesFields(sub.SeriesFields)
				fields := orm.NormalizeSeriesFields(source, sub.Fields)
				if len(seriesFields) > 0 {
					fields = orm.MergeSeriesFields(fields, seriesFields)
				}
				collectSubscription(plan, universe, policyID, job, frozen, source, sub.TimeFrame, sub.WarmupNum,
					fields, seriesFields, "data_sub", targetSymbol)
			}
		}
	}
}

func inspectionBarEnv(envs map[string]*ta.BarEnv, market string, symbol *orm.Instrument, tf string, runtimeCore *core.State) (*ta.BarEnv, error) {
	key := strings.Join([]string{symbol.Symbol, tf}, "_")
	if env := envs[key]; env != nil {
		return env, nil
	}
	env, err := ta.NewBarEnv(symbol.Scope, market, symbol.Symbol, tf)
	if err != nil {
		return nil, err
	}
	env.MaxCache = runtimeCore.NumTaCache()
	env.Data.Store("sid", int64(symbol.ID))
	envs[key] = env
	return env, nil
}

func inspectionOrderEffect(plan *strat.PlanJob, callback string) string {
	job := plan.Job
	if effects := plan.Effects(); len(effects) > 0 {
		return callback + " invoked forbidden order API: " + strings.Join(stableUniqueStrings(effects), ",")
	}
	snapshot := engine.Of(job).ExecutionSnapshot()
	if len(snapshot.Entrys) > 0 || len(snapshot.Exits) > 0 || len(snapshot.LongOrders) > 0 || len(snapshot.ShortOrders) > 0 || snapshot.OrderNum != 0 || snapshot.EnteredNum != 0 {
		return callback + " directly changed order lifecycle state"
	}
	return ""
}

func collectSubscription(plan *SemanticPlanV1, universe *frozenUniverse, policyID string, job *strat.StratJob, target *orm.Instrument,
	source, tf string, warmup int, fields, seriesFields []string, reason, targetSymbol string,
) {
	if target == nil {
		plan.Unsupported = append(plan.Unsupported, unsupported("symbol_outside_snapshot", policyID, job.Ins.Symbol, job.TimeFrame,
			"subscription target is outside the frozen market: "+targetSymbol))
		return
	}
	if source != orm.SeriesSourceKline {
		plan.Unsupported = append(plan.Unsupported, unsupported("unsupported_source", policyID, job.Ins.Symbol, job.TimeFrame,
			"unsupported data source: "+source))
		return
	}
	if _, err := utils2.TFToSecSafe(tf); err != nil {
		plan.Unsupported = append(plan.Unsupported, unsupported("invalid_subscription", policyID, job.Ins.Symbol, job.TimeFrame,
			"invalid subscription timeframe: "+tf))
		return
	}
	allowed := orm.DefaultKlineFields()
	for _, field := range append(slices.Clone(fields), seriesFields...) {
		if !slices.Contains(allowed, field) {
			plan.Unsupported = append(plan.Unsupported, unsupported("unsupported_field", policyID, job.Ins.Symbol, job.TimeFrame,
				"unsupported K-line field: "+field))
			return
		}
	}
	addRequirement(plan, RequirementV1{
		PolicyID: policyID, JobExchange: job.Ins.Scope, JobMarket: universe.label(job.Ins),
		JobSymbol: job.Ins.Symbol, JobTimeframe: job.TimeFrame, Source: source,
		TargetExchange: target.Scope, TargetMarket: universe.label(target), TargetSymbol: target.Symbol,
		Timeframe: tf, WarmupBars: max(0, warmup), Fields: canonicalizedStrings(fields),
		SeriesFields: canonicalizedStrings(seriesFields), Reason: reason,
	})
}

func allowedTimeframes(strategy *strat.TradeStrat, runtimeTimeframes []string) []string {
	items := strategy.RunTimeFrames
	if len(items) == 0 {
		items = runtimeTimeframes
	}
	return canonicalizedStrings(items)
}

func makeStrategy(strategyState *engine.State, policy *config.RunPolicyConfig) (result *strat.TradeStrat, panicText string) {
	defer func() {
		if value := recover(); value != nil {
			panicText = fmt.Sprint(value)
		}
	}()
	result, err := strategyState.NewStrategyChecked(policy)
	if err != nil {
		return nil, err.Short()
	}
	if result == nil {
		panicText = "strategy constructor returned nil"
	}
	return
}

func callOnSymbols(strategy *strat.TradeStrat, symbols []string) (result []string, panicText string) {
	defer func() {
		if value := recover(); value != nil {
			panicText = fmt.Sprint(value)
		}
	}()
	return strategy.OnSymbols(slices.Clone(symbols)), ""
}

func callJobCallback(callback func(*strat.StratJob), job *strat.StratJob) (panicText string) {
	defer func() {
		if value := recover(); value != nil {
			panicText = fmt.Sprint(value)
		}
	}()
	callback(job)
	return ""
}

func callPairInfos(strategy *strat.TradeStrat, job *strat.StratJob) (result []*strat.PairSub, panicText string) {
	defer func() {
		if value := recover(); value != nil {
			panicText = fmt.Sprint(value)
		}
	}()
	return strategy.OnPairInfos(job), ""
}

func callDataSubs(strategy *strat.TradeStrat, job *strat.StratJob) (result []*series.DataSub, panicText string) {
	defer func() {
		if value := recover(); value != nil {
			panicText = fmt.Sprint(value)
		}
	}()
	return strategy.OnDataSubs(job), ""
}

func refineTimeframe(strategyState *engine.State, strategyName, tf string) (result, panicText string) {
	defer func() {
		if value := recover(); value != nil {
			panicText = fmt.Sprint(value)
		}
	}()
	return strategyState.RefineTimeFrame(strategyName, tf), ""
}

func addRequirement(plan *SemanticPlanV1, item RequirementV1) {
	item.Fields = canonicalizedStrings(item.Fields)
	item.SeriesFields = canonicalizedStrings(item.SeriesFields)
	plan.Requirements = append(plan.Requirements, item)
}

func canonicalizePlan(plan *SemanticPlanV1) {
	for i := range plan.Policies {
		plan.Policies[i].SelectedSymbols = stableUniqueStrings(plan.Policies[i].SelectedSymbols)
		plan.Policies[i].CoverageSymbols = canonicalizedStrings(plan.Policies[i].CoverageSymbols)
		plan.Policies[i].AllowedRunTimeframes = canonicalizedStrings(plan.Policies[i].AllowedRunTimeframes)
	}
	slices.SortFunc(plan.Policies, func(a, b PolicyV1) int { return cmp.Compare(a.PolicyID, b.PolicyID) })
	plan.Policies = slices.CompactFunc(plan.Policies, func(a, b PolicyV1) bool { return a.PolicyID == b.PolicyID })
	slices.SortFunc(plan.Requirements, compareRequirements)
	plan.Requirements = mergeRequirements(plan.Requirements)
	slices.SortFunc(plan.Unsupported, compareUnsupported)
	plan.Unsupported = slices.CompactFunc(plan.Unsupported, func(a, b UnsupportedV1) bool { return a == b })
}

func mergeRequirements(items []RequirementV1) []RequirementV1 {
	if len(items) == 0 {
		return []RequirementV1{}
	}
	out := items[:0]
	for _, item := range items {
		if len(out) == 0 || requirementIdentity(out[len(out)-1]) != requirementIdentity(item) {
			out = append(out, item)
			continue
		}
		last := &out[len(out)-1]
		last.WarmupBars = max(last.WarmupBars, item.WarmupBars)
		last.Fields = canonicalizedStrings(append(last.Fields, item.Fields...))
		last.SeriesFields = canonicalizedStrings(append(last.SeriesFields, item.SeriesFields...))
	}
	return out
}

func compareRequirements(a, b RequirementV1) int {
	if order := cmp.Compare(requirementIdentity(a), requirementIdentity(b)); order != 0 {
		return order
	}
	return cmp.Compare(a.WarmupBars, b.WarmupBars)
}

func requirementIdentity(item RequirementV1) string {
	return strings.Join([]string{item.PolicyID, item.JobExchange, item.JobMarket, item.JobSymbol, item.JobTimeframe,
		item.Source, item.TargetExchange, item.TargetMarket, item.TargetSymbol, item.Timeframe, item.Reason}, "\x00")
}

func compareUnsupported(a, b UnsupportedV1) int {
	return cmp.Compare(strings.Join([]string{a.Code, a.PolicyID, a.JobSymbol, a.JobTimeframe, a.Message}, "\x00"),
		strings.Join([]string{b.Code, b.PolicyID, b.JobSymbol, b.JobTimeframe, b.Message}, "\x00"))
}

func unsupported(code, policyID, symbol, tf, message string) UnsupportedV1 {
	return UnsupportedV1{Code: code, PolicyID: policyID, JobSymbol: symbol, JobTimeframe: tf, Message: message}
}

func canonicalUniverse(items []MarketSymbolV1) bool {
	seenSID := make(map[int32]bool, len(items))
	seenKey := make(map[string]bool, len(items))
	for i, item := range items {
		if item.SID <= 0 || item.Venue == "" || item.Market == "" || item.Kind == "" || item.Symbol == "" || item.ListMS < 0 || item.DelistMS < 0 || seenSID[item.SID] {
			return false
		}
		key := symbolKey(item.Venue, item.Market, item.Symbol)
		if seenKey[key] || i > 0 && compareMarketSymbols(items[i-1], item) >= 0 {
			return false
		}
		seenSID[item.SID], seenKey[key] = true, true
	}
	return true
}

func compareMarketSymbols(a, b MarketSymbolV1) int {
	if order := cmp.Compare(a.Venue, b.Venue); order != 0 {
		return order
	}
	if order := cmp.Compare(a.Market, b.Market); order != 0 {
		return order
	}
	if order := cmp.Compare(a.Symbol, b.Symbol); order != 0 {
		return order
	}
	return cmp.Compare(a.SID, b.SID)
}

func orderedUniqueStrings(items []string) bool {
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		if item == "" || strings.TrimSpace(item) != item || seen[item] {
			return false
		}
		seen[item] = true
	}
	return true
}

func canonicalizedStrings(items []string) []string {
	out := slices.Clone(items)
	slices.Sort(out)
	out = slices.Compact(out)
	if out == nil {
		return []string{}
	}
	return out
}

func stableUniqueStrings(items []string) []string {
	seen := make(map[string]bool, len(items))
	out := make([]string, 0, len(items))
	for _, item := range items {
		if !seen[item] {
			seen[item] = true
			out = append(out, item)
		}
	}
	return out
}

func effectivePolicyMaxPair(policy *config.RunPolicyConfig, cfg *config.Config, defaultAccount string) (int, string) {
	if policy.MaxPair < 0 {
		return 0, "run_policy max_pair must not be negative"
	}
	if policy.MaxPair != 0 {
		return policy.MaxPair, ""
	}
	names := make([]string, 0, len(cfg.Accounts))
	for name, account := range cfg.Accounts {
		if account != nil && !account.NoTrade {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	if slices.Contains(names, defaultAccount) {
		return checkedAccountMaxPair(cfg.Accounts[defaultAccount].MaxPair)
	}
	if len(names) > 0 {
		return checkedAccountMaxPair(cfg.Accounts[names[0]].MaxPair)
	}
	return 999, ""
}

func checkedAccountMaxPair(limit int) (int, string) {
	if limit < 0 {
		return 0, "backtest account max_pair must not be negative"
	}
	if limit == 0 {
		return 999, ""
	}
	return limit, ""
}

// frozenUniverse is the instruments of the frozen market universe: byKey is keyed by symbolKey (the entries
// configKey adds name a symbol as the configuration writes it), labels maps a sid to the label of the market
// that lists it.
type frozenUniverse struct {
	byKey  map[string]*orm.Instrument
	labels map[int32]string
	// byIdent maps (scope, symbol) to the label of the first market listing it, for instruments without a sid
	byIdent map[string]string
}

// label is the market label of an instrument of the universe, "" for any other.
func (u *frozenUniverse) label(ins *orm.Instrument) string {
	if u == nil || ins == nil {
		return ""
	}
	if label, ok := u.labels[ins.ID]; ok && ins.ID > 0 {
		return label
	}
	return u.byIdent[ins.Scope+"\x00"+ins.Symbol]
}

// symbolKey identifies an instrument by data venue, market label and symbol.
func symbolKey(exchange, market, symbol string) string {
	return exchange + "\x00" + market + "\x00" + symbol
}

func validSHA256(value string) bool {
	if len(value) != sha256.Size*2 || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func rawHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func domainHash(domain string, data []byte) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte(domain))
	_, _ = hash.Write(data)
	return hex.EncodeToString(hash.Sum(nil))
}

func hashJSON(domain string, value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return domainHash(domain, data), nil
}

// sharedDataVenue is the data venue every configured market uses, "" when they differ (or there are none).
func sharedDataVenue(cfg *config.Config) string {
	venue, seen := "", false
	for _, label := range cfg.MarketLabels() {
		market := cfg.Markets[label]
		if market == nil {
			continue
		}
		if !seen {
			venue, seen = market.DataVenue(), true
		} else if market.DataVenue() != venue {
			return ""
		}
	}
	return venue
}
