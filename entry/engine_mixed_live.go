package entry

import (
	"fmt"
	"maps"
	"slices"
	"sort"

	ords "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func mixedLiveAccountConfig(cfg *config.Config, account string, policies []*config.RunPolicyConfig) *config.Config {
	root := cfg
	cfg = cfg.CloneForRun()
	// Config.CloneForRun deliberately omits the notification sections; carry them as
	// deep copies so this account's runtime session can build its channels.
	if dropped := cfg.CopyNotifications(root, account, notificationInboundOwner(root, account)); len(dropped) > 0 {
		log.Warn("telegram channels are not started for this account: one bot token allows a single command listener per process, it runs on the first trading account",
			zap.String("account", account), zap.Strings("channels", dropped), zap.String("owner", notificationInboundAccount(root)))
	}
	cfg.Accounts = map[string]*config.AccountConfig{account: cfg.Accounts[account]}
	cfg.Policies = nil
	for _, p := range policies {
		cfg.Policies = append(cfg.Policies, p.Clone())
	}
	return cfg
}

// notificationInboundAccount names the one account runtime of this process that
// may open inbound notification listeners (telegram command polling or the
// dashboard bot connection): the first tradable account by name. Outbound-only
// channels (wework, mail) are enabled for every account.
func notificationInboundAccount(root *config.Config) string {
	if root == nil {
		return ""
	}
	owner := ""
	for name, acc := range root.Accounts {
		if acc != nil && acc.NoTrade {
			continue
		}
		if owner == "" || name < owner {
			owner = name
		}
	}
	return owner
}

func notificationInboundOwner(root *config.Config, account string) bool {
	if root != nil && len(root.Accounts) <= 1 {
		return true
	}
	return notificationInboundAccount(root) == account
}

// accountDashboardConfig returns the api_server section for one account's
// runtime. Config.Clone leaves it out, and each account of an execution robot
// has a runtime of its own: with several accounts they would all bind the same
// port, so the dashboard is only served by single-account robots.
func accountDashboardConfig(root *config.Config, account string) *config.APIServerConfig {
	if root == nil || root.APIServer == nil || !root.APIServer.Enable {
		return nil
	}
	if len(root.Accounts) != 1 {
		log.Warn("api_server is not started: an execution robot serves the dashboard for a single account only", zap.String("account", account), zap.Int("accounts", len(root.Accounts)))
		return nil
	}
	server := *root.APIServer
	server.CORSOrigins = slices.Clone(root.APIServer.CORSOrigins)
	server.Users = slices.Clone(root.APIServer.Users)
	return &server
}

func mixedLivePolicies(spec *config.Spec, account string) []*config.RunPolicyConfig {
	if spec == nil {
		return nil
	}
	u := spec.View()
	var result []*config.RunPolicyConfig
	for _, p := range u.Policies {
		if p.Engine == config.EngineTimeSeries && mixedLivePolicyAccount(u, p, account) {
			result = append(result, p.Clone())
		}
	}
	return result
}

func mixedLivePolicyAccount(u *config.Config, policy *config.RunPolicyConfig, account string) bool {
	accounts, err := u.PolicyAccounts(policy)
	return err == nil && slices.Contains(accounts, account)
}

// mixedPolicyNAV is the account NAV the TS policies' capital weights apply to.
func mixedPolicyNAV(c runner.Config) float64 {
	if c.AccountInitialNAV > 0 {
		return c.AccountInitialNAV
	}
	return c.InitialNAV
}

// mixedPairList is the sorted, de-duplicated pair set of the configuration and the TS policies; when
// that is empty the symbols already bound are used.
func mixedPairList(cfgPairs []string, policies []*config.RunPolicyConfig, bound map[int32]*orm.Instrument) []string {
	pairs := slices.Clone(cfgPairs)
	for _, p := range policies {
		pairs = append(pairs, p.Pairs...)
	}
	sort.Strings(pairs)
	pairs = slices.Compact(pairs)
	if len(pairs) == 0 {
		for _, symbol := range bound {
			pairs = append(pairs, symbol.Symbol)
		}
		sort.Strings(pairs)
	}
	return pairs
}

// prepareMixedLiveBinding: leverage gate -> custom legacy bridge verification, or an automatic bridge
// built from the account's instruments and TS policies.
func (s *explicitEntrySession) prepareMixedLiveBinding(snapshot *config.Spec, c runner.Config, binding *FactorLiveBinding) (map[ledger.StrategyID]dnum.Dec, error) {
	capital := map[ledger.StrategyID]dnum.Dec{}
	binding.Symbols = maps.Clone(binding.Symbols)
	policies := mixedLivePolicies(s.runSpec, c.AccountID)
	if len(policies) == 0 {
		return capital, nil
	}
	u := s.runSpec.View()
	if u.Env == core.RunEnvProd {
		account := u.Accounts[c.AccountID]
		if binding.Transport != nil && (u.Leverage > 0 || account != nil && account.Leverage > 0) {
			return nil, fmt.Errorf("mixed live: account %s declared leverage is applied by the Hub account owner; embedded execution providers do not support it", c.AccountID)
		}
	}
	if binding.Legacy != nil {
		return s.verifyCustomLegacy(u, c, binding)
	}
	e := c.Execution
	bridge := &biz.SharedOrderBridgeConfig{Version: "v1", Instruments: map[string]ledger.Instrument{}, Strategies: map[string]biz.SharedStrategyBinding{}, IntentTTLMS: c.ExpiryMS, Risk: ledger.PortfolioRisk{MarginRate: e.MarginRate, MaxAccountMargin: e.MaxAccountMargin, MaxVirtualGross: e.MaxVirtualGross, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{}}}
	bridge.OrderPolicy = ledger.OrderPolicy{Mode: e.OrderMode, NearLimitBPS: e.NearLimitBPS, ProtectionMode: e.ProtectionMode}
	for _, unit := range e.Instruments {
		bridge.Instruments[unit.ID] = unit
	}
	cfg := snapshot.View()
	for _, pair := range mixedPairList(cfg.Pairs, policies, binding.Symbols) {
		if err := s.bindMixedPair(snapshot, c, binding, bridge, pair); err != nil {
			return nil, err
		}
	}
	if err := bindMixedStrategies(u, cfg, c, bridge, capital); err != nil {
		return nil, err
	}
	binding.Legacy = &FactorLegacyLiveBinding{Bridge: bridge, automatic: true, capital: capital}
	return capital, nil
}

// verifyCustomLegacy checks that a caller-supplied legacy bridge covers every configured TS policy of the
// account and returns each policy's capital.
func (s *explicitEntrySession) verifyCustomLegacy(u *config.Config, c runner.Config, binding *FactorLiveBinding) (map[ledger.StrategyID]dnum.Dec, error) {
	capital := map[ledger.StrategyID]dnum.Dec{}
	if binding.Legacy.Bridge != nil {
		binding.Legacy.Bridge.OrderPolicy = ledger.OrderPolicy{Mode: c.Execution.OrderMode, NearLimitBPS: c.Execution.NearLimitBPS, ProtectionMode: c.Execution.ProtectionMode}
	}
	if binding.Legacy.automatic {
		return binding.Legacy.capital, nil
	}
	if binding.Legacy.Bridge == nil {
		return nil, fmt.Errorf("mixed live: custom legacy bridge is missing")
	}
	for _, policy := range u.Policies {
		if policy.Engine != config.EngineTimeSeries || !mixedLivePolicyAccount(u, policy, c.AccountID) {
			continue
		}
		id := policy.StrategyID
		if id == "" {
			id = policy.ID()
		}
		bound, ok := binding.Legacy.Bridge.Strategies[policy.ID()]
		found := false
		for _, job := range binding.Legacy.Jobs {
			if job != nil && job.Strat != nil && job.Strat.Name == policy.ID() {
				found = true
			}
		}
		if !ok || bound.ID != ledger.StrategyID(id) || !found {
			return nil, fmt.Errorf("mixed live: custom legacy binding omits configured TS policy %s", id)
		}
		capital[bound.ID] = dnum.NewFromFloat(mixedPolicyNAV(c) * policyCapitalWeight(u, policy, c.AccountID))
	}
	return capital, nil
}

// bindMixedPair makes one pair tradable on the bridge (or records why this account refuses it) and
// registers its instrument for the account.
func (s *explicitEntrySession) bindMixedPair(snapshot *config.Spec, c runner.Config, binding *FactorLiveBinding, bridge *biz.SharedOrderBridgeConfig, pair string) error {
	unit, ok := bridge.Instruments[pair]
	if !ok {
		if binding.refused[pair] != nil {
			// a pair of a market this account does not trade: read for its data, orders are refused
			return nil
		}
		venue, venueErr := s.bindingVenue(snapshot.View(), binding, c.AccountID)
		if venueErr != nil {
			return venueErr
		}
		if listed, listErr := venue.Exchange.GetMarket(pair); listErr != nil || listed == nil {
			if binding.refused == nil {
				binding.refused = map[string]error{}
			}
			binding.refused[pair] = notTradedHere(venue, s.liveMarkets(), pair)
			return nil
		}
		var err error
		unit, err = mixedReplayInstrument(venue.Exchange, pair, c.Manifest.Currency)
		if err != nil {
			return err
		}
		bridge.Instruments[pair] = unit
	}
	for _, existing := range binding.AccountInstruments {
		if existing.Symbol == pair {
			if !sameFactorInstrument(existing.Instrument, unit) {
				return fmt.Errorf("mixed live: conflicting instrument %s", pair)
			}
			return nil
		}
	}
	binding.AccountInstruments = append(binding.AccountInstruments, venue.BanexgInstrument{Symbol: pair, Instrument: unit})
	return nil
}

// bindMixedStrategies registers each TS policy of the account on the bridge and fills its capital.
func bindMixedStrategies(u, cfg *config.Config, c runner.Config, bridge *biz.SharedOrderBridgeConfig, capital map[ledger.StrategyID]dnum.Dec) error {
	e := c.Execution
	for _, p := range u.Policies {
		if p.Engine != config.EngineTimeSeries || !mixedLivePolicyAccount(u, p, c.AccountID) {
			continue
		}
		if _, ok := strat.GetStrategyFactory(p.Name); !ok {
			return fmt.Errorf("mixed live: TS strategy %s is not registered", p.Name)
		}
		id := p.StrategyID
		if id == "" {
			id = p.ID()
		}
		amount := dnum.NewFromFloat(mixedPolicyNAV(c) * policyCapitalWeight(u, p, c.AccountID))
		if !amount.IsPositive() {
			return fmt.Errorf("mixed live: TS strategy %s requires positive capital", id)
		}
		stake := dnum.NewFromFloat(cfg.StakePct / 100)
		if stake.IsZero() && cfg.StakeAmount > 0 {
			stake = dnum.NewFromFloat(cfg.StakeAmount).Div(amount)
		}
		sid := ledger.StrategyID(id)
		bridge.Strategies[p.ID()] = biz.SharedStrategyBinding{ID: sid, StakeNAVFraction: stake, MaxNotional: e.StrategyGrossLimit}
		bridge.Risk.StrategyGrossLimits[sid] = e.StrategyGrossLimit
		capital[sid] = amount
	}
	return nil
}

func loadMixedLiveJobs(rt *runtimepkg.Runtime, binding *FactorLiveBinding) error {
	cfg := rt.BizDeps().Config.View()
	pairs := slices.Clone(cfg.Pairs)
	for _, p := range cfg.TimeSeriesPolicies() {
		pairs = append(pairs, p.Pairs...)
	}
	if len(pairs) == 0 {
		for _, symbol := range binding.Symbols {
			pairs = append(pairs, symbol.Symbol)
		}
	}
	sort.Strings(pairs)
	pairs = slices.Compact(pairs)
	instruments, err := mixedPairs(rt, pairs)
	if err != nil {
		return err
	}
	scores, err := mixedTimeFrameScores(rt, instruments)
	if err != nil {
		return err
	}
	ords.InitBridgeOrderMgr(rt.BizDeps(), rt.OrderNotifyCallback())
	if _, _, err := rt.Strategies.LoadJobs(instruments, scores, rt.Orders); err != nil {
		return err
	}
	binding.Legacy.Jobs = rt.Strategies.CollectJobs()
	for _, job := range binding.Legacy.Jobs {
		binding.Symbols[job.Ins.ID] = job.Ins
		binding.Legacy.Subscriptions = append(binding.Legacy.Subscriptions, &series.DataSub{Source: orm.SeriesSourceKline, Ins: job.Ins, TimeFrame: job.TimeFrame, WarmupNum: job.Strat.WarmupNum})
		for _, sub := range strat.CollectDataSubsWithSymbolState(rt.Symbols, job) {
			if sub.Source != orm.SeriesSourceDerived {
				binding.Legacy.Subscriptions = append(binding.Legacy.Subscriptions, sub)
			}
		}
	}
	for _, sub := range binding.Legacy.Subscriptions {
		if sub.Ins != nil {
			binding.Symbols[sub.Ins.ID] = sub.Ins
		}
	}
	return rt.BindFactorLegacyJobs(binding.Legacy.Jobs, binding.Legacy.Subscriptions)
}
