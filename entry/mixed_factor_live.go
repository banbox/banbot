package entry

import (
	"github.com/banbox/banbot/series"
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/live"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func mixedLiveAccountConfig(cfg *config.Config, account string, policies []*config.RunPolicyConfig) *config.Config {
	root := cfg
	cfg = cfg.Clone()
	// Config.Clone deliberately omits the notification sections; carry them as
	// deep copies so this account's runtime session can build its channels.
	if dropped := cfg.CopyNotifications(root, account, notificationInboundOwner(root, account)); len(dropped) > 0 {
		log.Warn("telegram channels are not started for this account: one bot token allows a single command listener per process, it runs on the first trading account",
			zap.String("account", account), zap.Strings("channels", dropped), zap.String("owner", notificationInboundAccount(root)))
	}
	cfg.Accounts = map[string]*config.AccountConfig{account: cfg.Accounts[account]}
	cfg.RunPolicy = nil
	for _, p := range policies {
		cfg.RunPolicy = append(cfg.RunPolicy, p.Clone())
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

func mixedLivePolicies(spec *config.RunSpec, account string) []*config.RunPolicyConfig {
	if spec == nil {
		return nil
	}
	u := spec.Config()
	var result []*config.RunPolicyConfig
	for _, p := range u.RunPolicy {
		if p.Engine == config.EngineTimeSeries && mixedLivePolicyAccount(u, p, account) {
			result = append(result, p.RunPolicyConfig.Clone())
		}
	}
	return result
}

func mixedLivePolicyAccount(u *config.UnifiedConfig, policy *config.PolicyV2, account string) bool {
	accounts, err := u.PolicyAccounts(policy)
	return err == nil && slices.Contains(accounts, account)
}
func (s *explicitEntrySession) prepareMixedLiveBinding(snapshot *config.Snapshot, c runner.Config, binding *FactorLiveBinding) (map[execution.StrategyID]dnum.Dec, error) {
	capital := map[execution.StrategyID]dnum.Dec{}
	binding.Symbols = maps.Clone(binding.Symbols)
	policies := mixedLivePolicies(s.runSpec, c.AccountID)
	if len(policies) == 0 {
		return capital, nil
	}
	u := s.runSpec.Config()
	if u.Root.Env == core.RunEnvProd {
		account := u.Root.Accounts[c.AccountID]
		if binding.Transport != nil && (u.Root.Leverage > 0 || account != nil && account.Leverage > 0) {
			return nil, fmt.Errorf("mixed live: account %s declared leverage is applied by the Hub account owner; embedded execution providers do not support it", c.AccountID)
		}
	}
	if binding.Legacy != nil {
		if binding.Legacy.Bridge != nil {
			binding.Legacy.Bridge.OrderPolicy = execution.OrderPolicy{Mode: c.Execution.OrderMode, NearLimitBPS: c.Execution.NearLimitBPS, ProtectionMode: c.Execution.ProtectionMode}
		}
		if binding.Legacy.automatic {
			return binding.Legacy.capital, nil
		}
		if binding.Legacy.Bridge == nil {
			return nil, fmt.Errorf("mixed live: custom legacy bridge is missing")
		}
		u := s.runSpec.Config()
		for _, policy := range u.RunPolicy {
			if policy.Engine != config.EngineTimeSeries || !mixedLivePolicyAccount(u, policy, c.AccountID) {
				continue
			}
			id := policy.ID
			if id == "" {
				id = policy.RunPolicyConfig.ID()
			}
			bound, ok := binding.Legacy.Bridge.Strategies[policy.RunPolicyConfig.ID()]
			found := false
			for _, job := range binding.Legacy.Jobs {
				if job != nil && job.Strat != nil && job.Strat.Name == policy.RunPolicyConfig.ID() {
					found = true
				}
			}
			if !ok || bound.ID != execution.StrategyID(id) || !found {
				return nil, fmt.Errorf("mixed live: custom legacy binding omits configured TS policy %s", id)
			}
			nav := c.AccountInitialNAV
			if nav <= 0 {
				nav = c.InitialNAV
			}
			capital[bound.ID] = dnum.NewFromFloat(nav * policyCapitalWeight(u, policy, c.AccountID))
		}
		return capital, nil
	}
	e := c.Execution
	bridge := &biz.SharedOrderBridgeConfig{Version: "v1", Instruments: map[string]execution.Instrument{}, Strategies: map[string]biz.SharedStrategyBinding{}, IntentTTLMS: c.ExpiryMS, Risk: execution.PortfolioRisk{MarginRate: e.MarginRate, MaxAccountMargin: e.MaxAccountMargin, MaxVirtualGross: e.MaxVirtualGross, StrategyGrossLimits: map[execution.StrategyID]dnum.Dec{}}}
	bridge.OrderPolicy = execution.OrderPolicy{Mode: e.OrderMode, NearLimitBPS: e.NearLimitBPS, ProtectionMode: e.ProtectionMode}
	for _, unit := range e.Instruments {
		bridge.Instruments[unit.ID] = unit
	}
	cfg := snapshot.View()
	pairs := slices.Clone(cfg.Pairs)
	for _, p := range policies {
		pairs = append(pairs, p.Pairs...)
	}
	sort.Strings(pairs)
	pairs = slices.Compact(pairs)
	if len(pairs) == 0 {
		for _, symbol := range binding.Symbols {
			pairs = append(pairs, symbol.Symbol)
		}
		sort.Strings(pairs)
	}
	for _, pair := range pairs {
		unit, ok := bridge.Instruments[pair]
		if !ok {
			if binding.refused[pair] != nil {
				// a pair of a market this account does not trade: read for its data, orders are refused
				continue
			}
			venue, venueErr := s.bindingVenue(snapshot.View(), binding, c.AccountID)
			if venueErr != nil {
				return nil, venueErr
			}
			if listed, listErr := venue.Exchange.GetMarket(pair); listErr != nil || listed == nil {
				if binding.refused == nil {
					binding.refused = map[string]error{}
				}
				binding.refused[pair] = notTradedHere(venue, s.liveMarkets(), pair)
				continue
			}
			var err error
			unit, err = mixedReplayInstrument(venue.Exchange, pair, c.Manifest.Currency)
			if err != nil {
				return nil, err
			}
			bridge.Instruments[pair] = unit
		}
		found := false
		for _, existing := range binding.AccountInstruments {
			if existing.Symbol == pair {
				found = true
				if !sameFactorInstrument(existing.Instrument, unit) {
					return nil, fmt.Errorf("mixed live: conflicting instrument %s", pair)
				}
				break
			}
		}
		if !found {
			binding.AccountInstruments = append(binding.AccountInstruments, execution.BanexgInstrument{Symbol: pair, Instrument: unit})
		}
	}
	for _, p := range u.RunPolicy {
		if p.Engine != config.EngineTimeSeries || !mixedLivePolicyAccount(u, p, c.AccountID) {
			continue
		}
		if _, ok := strat.GetStrategyFactory(p.Name); !ok {
			return nil, fmt.Errorf("mixed live: TS strategy %s is not registered", p.Name)
		}
		id := p.ID
		if id == "" {
			id = p.RunPolicyConfig.ID()
		}
		nav := c.AccountInitialNAV
		if nav <= 0 {
			nav = c.InitialNAV
		}
		amount := dnum.NewFromFloat(nav * policyCapitalWeight(u, p, c.AccountID))
		if !amount.IsPositive() {
			return nil, fmt.Errorf("mixed live: TS strategy %s requires positive capital", id)
		}
		stake := dnum.NewFromFloat(cfg.StakePct / 100)
		if stake.IsZero() && cfg.StakeAmount > 0 {
			stake = dnum.NewFromFloat(cfg.StakeAmount).Div(amount)
		}
		sid := execution.StrategyID(id)
		bridge.Strategies[p.RunPolicyConfig.ID()] = biz.SharedStrategyBinding{ID: sid, StakeNAVFraction: stake, MaxNotional: e.StrategyGrossLimit}
		bridge.Risk.StrategyGrossLimits[sid] = e.StrategyGrossLimit
		capital[sid] = amount
	}
	binding.Legacy = &FactorLegacyLiveBinding{Bridge: bridge, automatic: true, capital: capital}
	return capital, nil
}
func loadMixedLiveJobs(rt *runtimepkg.Runtime, binding *FactorLiveBinding) error {
	cfg := rt.BizDeps().Config.View()
	pairs := slices.Clone(cfg.Pairs)
	for _, p := range cfg.RunPolicy {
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
	biz.InitLocalOrderMgrWithRuntimeDeps(rt.BizDeps(), rt.OrderNotifyCallback(), false)
	if _, _, err := strat.LoadStratJobsWithState(rt.Strategies, rt.Core, rt.Symbols, instruments, scores, rt.Orders); err != nil {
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
func (s *explicitEntrySession) runMixedLiveTSAccount(ctx context.Context, snapshot *config.Snapshot, account string, startup live.CryptoTraderStartupFunc) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if snapshot.View().Env == core.RunEnvProd {
		configs, err := buildTimeSeriesLiveConfigs(s.runSpec)
		if err != nil {
			return err
		}
		c, exists := configs[account]
		if !exists {
			return fmt.Errorf("time-series execution: account %s has no explicit strategy binding", account)
		}
		factories, err := resolveFactorLiveFactories(s.runSpec, []string{account}, "")
		if err != nil {
			return err
		}
		venue, _, refused, resolveErr := s.resolveAccount(snapshot.View(), &c)
		if resolveErr != nil {
			return resolveErr
		}
		binding, err := factories[account](ctx, venue.Exchange, snapshot, c)
		binding.venue, binding.refused = venue, refused
		if binding.Close != nil {
			defer binding.Close()
		}
		if err != nil {
			return err
		}
		if _, err := s.prepareMixedLiveBinding(snapshot, c, &binding); err != nil {
			return err
		}
		return s.runTimeSeriesExecutionAccount(ctx, snapshot, c, binding, startup)
	}
	return fmt.Errorf("%s", unsupportedLiveEnvMessage(snapshot.View().Env))
}
