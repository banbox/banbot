package goods

import (
	"fmt"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
)

// Where the instruments of a selection entry came from.
const (
	SourcePairs     = "pairs"     // explicit names: `run_policy[].pairs` or `pairs`
	SourceUniverse  = "universe"  // a `universe` of the policy or of the market
	SourcePairlists = "pairlists" // the top-level `pairlists`, the default universe of markets that have none
)

// SelectionEntry is the instruments one policy trades on one market.
type SelectionEntry struct {
	// Policy is nil when the configuration has no run_policy (the implicit policy of data tools).
	Policy      *config.RunPolicyConfig
	Market      *exgmarket.MarketCtx // nil only when the caller scoped the dependencies to a venue without a market
	Source      string
	Instruments []*orm.Instrument
	// Contracts is the futures contract chain metadata of a futures universe (nil otherwise).
	Contracts []*ContractSet
}

// Pairs are the symbols of the entry's instruments, in order.
func (e *SelectionEntry) Pairs() []string {
	res := make([]string, len(e.Instruments))
	for i, ins := range e.Instruments {
		res[i] = ins.Symbol
	}
	return res
}

// Selection is the result of one refresh: for every (policy, market) the instruments chosen at AsOfMS.
type Selection struct {
	AsOfMS  int64
	Entries []*SelectionEntry      // policy order, then market label order
	Skipped []download.SkippedPair // AllowRetiredPairs: pool members without stored data inside the back-test window

	labels []string // markets in label order
}

func (s *Selection) marketOrder(entry *SelectionEntry) int {
	label := marketLabelOfEntry(entry)
	if i := slices.Index(s.labels, label); i >= 0 {
		return i
	}
	s.labels = append(s.labels, label)
	return len(s.labels) - 1
}

func marketLabelOfEntry(e *SelectionEntry) string {
	if e.Market != nil {
		return e.Market.Label
	}
	return ""
}

// Instruments is the union of every entry: markets in label order, inside a market in selection order, a sid once.
func (s *Selection) Instruments() []*orm.Instrument {
	return s.union(func(*SelectionEntry) bool { return true })
}

// Pairs are the symbols of Instruments. The same symbol listed by two markets appears once: use Instruments to
// tell them apart.
func (s *Selection) Pairs() []string {
	var res []string
	for _, ins := range s.Instruments() {
		if !slices.Contains(res, ins.Symbol) {
			res = append(res, ins.Symbol)
		}
	}
	return res
}

// ForPolicy is the union of the entries of one policy (matched by RunPolicyConfig.ID; "" = the implicit policy).
func (s *Selection) ForPolicy(policyID string) []*orm.Instrument {
	return s.union(func(e *SelectionEntry) bool { return policyIDOf(e.Policy) == policyID })
}

// ForMarket is the union of the entries of one market label.
func (s *Selection) ForMarket(label string) []*orm.Instrument {
	return s.union(func(e *SelectionEntry) bool { return marketLabelOfEntry(e) == label })
}

// Contracts lists the futures contract sets of every entry, products ascending, one set per (market, product, mode).
func (s *Selection) Contracts() []*ContractSet {
	var res []*ContractSet
	seen := make(map[string]bool)
	for _, e := range s.Entries {
		for _, set := range e.Contracts {
			if key := marketLabelOfEntry(e) + "|" + set.Product + "|" + set.Mode; !seen[key] {
				seen[key] = true
				res = append(res, set)
			}
		}
	}
	slices.SortStableFunc(res, func(a, b *ContractSet) int { return strings.Compare(a.Product, b.Product) })
	return res
}

func policyIDOf(p *config.RunPolicyConfig) string {
	if p == nil {
		return ""
	}
	return p.ID()
}

func (s *Selection) union(keep func(*SelectionEntry) bool) []*orm.Instrument {
	for _, e := range s.Entries {
		s.marketOrder(e)
	}
	order := make([]int, len(s.Entries))
	for i, e := range s.Entries {
		order[i] = i
		_ = e
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return slices.Index(s.labels, marketLabelOfEntry(s.Entries[a])) - slices.Index(s.labels, marketLabelOfEntry(s.Entries[b]))
	})
	var res []*orm.Instrument
	seen := make(map[int32]bool)
	for _, i := range order {
		e := s.Entries[i]
		if !keep(e) {
			continue
		}
		for _, ins := range e.Instruments {
			if !seen[ins.ID] {
				seen[ins.ID] = true
				res = append(res, ins)
			}
		}
	}
	return res
}

// part is the computed instruments of one (market, source) shared by the policies that resolve to it.
type part struct {
	pairs     []string
	contracts []*ContractSet
	skipped   []download.SkippedPair
}

// RefreshSelection chooses the instruments of every (policy, market) at timeMS. For each pair of a policy and a
// market that the policy runs on (`run_policy[].markets`, default every market):
//
//  1. the explicit names of the policy that belong to the market (`run_policy[].pairs`, read in the policy's
//     markets; when the policy has no pairs and no universe, the top-level `pairs`, read in every market, of which
//     the policy keeps those of its markets) are used as they are;
//  2. else the universe of the policy, else of the market (`markets.<label>.universe`) produces dynamically;
//  3. else the top-level `pairlists` produce dynamically (the default universe);
//  4. else the market has nothing to trade and the refresh fails: "market X has no pairs or universe".
//
// A market choosing explicit names never switches another market to explicit names: every market decides for
// itself. A name that no market of the policy lists is an error, as is a wrong name in a universe `symbols`.
// The refresh changes no runtime state besides registering the selected instruments in the catalog.
func RefreshSelection(deps *FilterContext, timeMS int64) (*Selection, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime dependencies are required for pair refresh")
	}
	if deps.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for pair refresh")
	}
	if deps.ConfigView() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime config is required for pair refresh")
	}
	if deps.Core == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime core state is required for pair refresh")
	}
	cfg := deps.ConfigView()
	var scopes []*FilterContext
	if deps.scoped() {
		scopes = []*FilterContext{deps}
	} else {
		markets, err := deps.marketList()
		if err != nil {
			return nil, err
		}
		for _, market := range markets {
			scopes = append(scopes, deps.forMarket(market))
		}
	}
	policies := selectionPolicies(cfg)
	run := &selectionRun{deps: deps, scopes: scopes, timeMS: timeMS, parts: make(map[string]*part), sel: &Selection{AsOfMS: timeMS}}
	for _, scope := range scopes {
		run.sel.labels = append(run.sel.labels, marketLabelOf(scope))
	}
	for _, policy := range policies {
		if err := run.policy(policy); err != nil {
			return nil, err
		}
	}
	return run.sel, nil
}

// selectionPolicies lists the policies whose pairs the selection reads: every time-series policy, and every policy of
// another engine (factor ...) that names its own `pairs`. A policy of another engine without pairs trades the
// top-level pool (the nil policy), which is read when no time-series policy exists and a pool is configured, or
// when nothing else would be selected (the market then reports that it has no pairs or universe).
func selectionPolicies(cfg *config.Config) []*config.RunPolicyConfig {
	var policies []*config.RunPolicyConfig
	timeSeries, named := 0, 0
	for _, policy := range cfg.Policies {
		if policy == nil {
			continue
		}
		switch {
		case policy.IsEngine(config.EngineTimeSeries):
			policies = append(policies, policy)
			timeSeries++
		case len(policy.Pairs) > 0:
			policies = append(policies, policy)
			named++
		}
	}
	if timeSeries == 0 && (named == 0 || hasRootPool(cfg)) {
		policies = append(policies, nil)
	}
	return policies
}

// hasRootPool reports whether the configuration names a pool outside the policies: top-level pairs, a market
// universe or pairlists.
func hasRootPool(cfg *config.Config) bool {
	if len(cfg.Pairs) > 0 || len(pairFilters(cfg)) > 0 {
		return true
	}
	for _, market := range cfg.Markets {
		if market != nil && market.Universe != nil {
			return true
		}
	}
	return false
}

type selectionRun struct {
	deps   *FilterContext
	scopes []*FilterContext
	timeMS int64
	parts  map[string]*part
	sel    *Selection
}

func (r *selectionRun) policy(policy *config.RunPolicyConfig) *errs.Error {
	cfg := r.deps.ConfigView()
	var labels []string
	policyName := ""
	if policy != nil {
		labels, policyName = policy.Markets, policy.Name
	}
	wrap := func(err *errs.Error) *errs.Error {
		if policyName == "" {
			return err
		}
		return errs.NewMsg(err.Code, "run_policy %s: %s", policyName, err.Message())
	}
	scopes, err := r.policyScopes(labels)
	if err != nil {
		return wrap(err)
	}
	// The policy's own names are read in the policy's markets only. The top-level names serve every policy: they
	// are read in all markets and each policy keeps those of its own markets.
	var names []string
	root := false
	if policy != nil {
		names = policy.Pairs
	}
	if len(names) == 0 && (policy == nil || policy.Universe == nil) {
		names, root = cfg.Pairs, true
	}
	lookup := labels
	if root {
		lookup = nil
	}
	byMarket, err := r.groupNames(names, lookup, scopes)
	if err != nil {
		return wrap(err)
	}
	for _, scope := range scopes {
		label := marketLabelOf(scope)
		entry := &SelectionEntry{Policy: policy, Market: scope.Market}
		var key string
		var compute func() (*part, *errs.Error)
		switch uni := cfg.UniverseOf(policy, label); {
		case len(byMarket[label]) > 0:
			symbols := byMarket[label]
			entry.Source, key = SourcePairs, label+"|pairs|"+strings.Join(symbols, ",")
			compute = func() (*part, *errs.Error) { return r.explicit(scope, symbols) }
		case uni != nil:
			entry.Source, key = SourceUniverse, fmt.Sprintf("%s|universe|%p", label, uni)
			compute = func() (*part, *errs.Error) { return r.universe(scope, uni) }
		case len(pairFilters(cfg)) > 0:
			entry.Source, key = SourcePairlists, label+"|pairlists"
			compute = func() (*part, *errs.Error) { return r.pairlists(scope) }
		default:
			return wrap(errs.NewMsg(core.ErrBadConfig, "market %s has no pairs or universe: write `pairs` for it, a `universe` under markets.%s or the run_policy, or `pairlists`", label, label))
		}
		got := r.parts[key]
		if got == nil {
			var partErr *errs.Error
			if got, partErr = compute(); partErr != nil {
				if len(r.scopes) > 1 {
					partErr = errs.NewMsg(partErr.Code, "market %s: %s", label, partErr.Message())
				}
				return wrap(partErr)
			}
			r.parts[key] = got
			r.sel.Skipped = append(r.sel.Skipped, got.skipped...)
		}
		if entry.Instruments, err = scope.instruments(got.pairs); err != nil {
			return wrap(err)
		}
		entry.Contracts = got.contracts
		r.sel.Entries = append(r.sel.Entries, entry)
	}
	return nil
}

// policyScopes picks the markets a policy runs on out of the selection's markets.
func (r *selectionRun) policyScopes(labels []string) ([]*FilterContext, *errs.Error) {
	if len(labels) == 0 || r.deps.scoped() {
		if r.deps.scoped() && len(labels) > 0 && r.deps.Market != nil && !slices.Contains(labels, r.deps.Market.Label) {
			return nil, nil // the policy does not run on the market the caller scoped the refresh to
		}
		return r.scopes, nil
	}
	res := make([]*FilterContext, 0, len(labels))
	for _, label := range labels {
		if !slices.ContainsFunc(r.scopes, func(s *FilterContext) bool { return marketLabelOf(s) == label }) {
			return nil, errs.NewMsg(core.ErrBadConfig, "market %s is not part of this pair selection", label)
		}
	}
	for _, scope := range r.scopes {
		if slices.Contains(labels, marketLabelOf(scope)) {
			res = append(res, scope)
		}
	}
	return res, nil
}

// groupNames resolves the configured names inside the policy's markets and groups the canonical symbols by market
// label. A name no market lists is an error.
func (r *selectionRun) groupNames(names, labels []string, scopes []*FilterContext) (map[string][]string, *errs.Error) {
	res := make(map[string][]string)
	if len(names) == 0 || len(scopes) == 0 {
		return res, nil
	}
	if r.deps.scoped() {
		// the caller named the venue: the names are its symbols
		res[marketLabelOf(r.deps)] = slices.Clone(names)
		return res, nil
	}
	prefer := r.deps.ConfigView().QuoteCurrencies()
	for _, name := range names {
		refs, err := r.deps.Symbols.FindMarkets(name, labels, prefer...)
		if err != nil {
			return nil, err
		}
		for _, ref := range refs {
			if !slices.ContainsFunc(scopes, func(s *FilterContext) bool { return marketLabelOf(s) == ref.Market.Label }) {
				if !slices.ContainsFunc(r.scopes, func(s *FilterContext) bool { return marketLabelOf(s) == ref.Market.Label }) {
					return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s belongs to market %s, which is not part of this pair selection", name, ref.Market.Label)
				}
				continue // a market this policy does not run on
			}
			if list := res[ref.Market.Label]; !slices.Contains(list, ref.Symbol) {
				res[ref.Market.Label] = append(list, ref.Symbol)
			}
		}
	}
	return res, nil
}

// explicit selects the named instruments of a market.
func (r *selectionRun) explicit(scope *FilterContext, symbols []string) (*part, *errs.Error) {
	cfg := r.deps.ConfigView()
	scope = scopeCopy(scope)
	pairs, _, err := selectExplicit(scope, symbols, r.timeMS)
	if err != nil {
		return nil, err
	}
	if pairMgrForceFilters(cfg) {
		// force_filters: the pairlists' filters (all but the producer) apply to named pairs too
		filters, filterErr := GetPairFiltersWithConfig(pairFilters(cfg), false, cfg)
		if filterErr != nil {
			return nil, filterErr
		}
		if len(filters) > 0 {
			filters = filters[1:]
		}
		if pairs, err = FilterPairs(filters, scope, pairs, r.timeMS); err != nil {
			return nil, err
		}
	}
	return &part{pairs: applyPairMgr(cfg, pairs), skipped: scope.SkippedPairs}, nil
}

// universe produces the instruments of a configured universe.
func (r *selectionRun) universe(scope *FilterContext, cfg *config.UniverseConfig) (*part, *errs.Error) {
	uni, err := NewUniverse(cfg, r.deps.ConfigView())
	if err != nil {
		return nil, err
	}
	scope = scopeCopy(scope)
	prod, err := uni.Select(scope, r.timeMS)
	if err != nil {
		return nil, err
	}
	return &part{pairs: prod.Symbols, contracts: prod.Contracts, skipped: scope.SkippedPairs}, nil
}

// pairlists produces the instruments of the default universe, the top-level `pairlists`.
func (r *selectionRun) pairlists(scope *FilterContext) (*part, *errs.Error) {
	uni, err := pairlistsUniverse(r.deps.ConfigView())
	if err != nil {
		return nil, err
	}
	scope = scopeCopy(scope)
	prod, err := uni.Select(scope, r.timeMS)
	if err != nil {
		return nil, err
	}
	return &part{pairs: applyPairMgr(r.deps.ConfigView(), prod.Symbols), contracts: prod.Contracts, skipped: scope.SkippedPairs}, nil
}

func scopeCopy(d *FilterContext) *FilterContext {
	res := *d
	res.SkippedPairs = nil
	return &res
}

// applyPairMgr applies the `pairmgr` offset and limit.
func applyPairMgr(cfg *config.Config, pairs []string) []string {
	mgr := pairMgr(cfg)
	if mgr == nil {
		return pairs
	}
	if mgr.Offset > 0 {
		if mgr.Offset < len(pairs) {
			pairs = pairs[mgr.Offset:]
		} else {
			pairs = nil
		}
	}
	if mgr.Limit > 0 && mgr.Limit < len(pairs) {
		pairs = pairs[:mgr.Limit]
	}
	return pairs
}

// selectExplicit registers the named instruments of one market (deps is scoped to it) and drops those whose
// minimum order cost exceeds the stake. skipped lists the pool members left out for lack of stored data
// (AllowRetiredPairs); deps.SkippedPairs carries the same list.
func selectExplicit(deps *FilterContext, pairs []string, timeMS int64) ([]string, []download.SkippedPair, *errs.Error) {
	cfg := deps.ConfigView()
	if len(pairs) == 0 {
		return nil, nil, nil
	}
	// Named pairs must be registered before any historical scoring/filtering resolves them through the
	// runtime-owned catalog.
	if deps.AllowRetiredPairs {
		// factor Weights backtest (PIT rule): a pool member without any stored data in this window is unavailable for it,
		// not a reason to fail the run; the rest of the pool goes on
		skipped, skipErr := download.EnsureCurSymbolsSkippingUnavailable(deps.Context(), deps.Symbols, deps.Exchange, pairs, deps.ConfigView(), deps.DataDir(), deps.Core)
		if skipErr != nil {
			return nil, nil, skipErr
		}
		if len(skipped) > 0 {
			drop := make(map[string]bool, len(skipped))
			names := make([]string, len(skipped))
			for i, sp := range skipped {
				drop[sp.Symbol], names[i] = true, sp.Symbol
			}
			kept := make([]string, 0, len(pairs)-len(skipped))
			for _, sym := range pairs {
				if !drop[sym] {
					kept = append(kept, sym)
				}
			}
			pairs, deps.SkippedPairs = kept, skipped
			log.Warn(fmt.Sprintf("pool members without stored data inside the backtest window skipped: %s", strings.Join(names, ",")))
		}
	} else if err := download.EnsureCurSymbolsWithRuntimeConfigRetired(deps.Context(), deps.Symbols, deps.Exchange, pairs,
		deps.ConfigView(), deps.DataDir(), deps.Core, false); err != nil {
		return nil, nil, err
	}
	if len(pairs) > 0 && !freezeExplicitPairs(deps, cfg, pairs) {
		pairVols, volErr := deps.symbolVols(pairs, "", deps.priceTimeframe(), 1, timeMS, true)
		if volErr != nil {
			return nil, nil, volErr
		}
		if volErr = deps.toBaseCurrency(pairVols, config.TopByVolume, timeMS, false); volErr != nil {
			return nil, nil, volErr
		}
		kept, _ := filterByMinCostWithRuntime(deps.Exchange, pairVols, cfg, deps.ShowLog)
		pairs = keepRetiredStaticPairs(deps, pairVols, kept)
	}
	return pairs, deps.SkippedPairs, nil
}
