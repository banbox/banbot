package entry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"sort"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banexg/log"
	"github.com/go-viper/mapstructure/v2"
	"go.uber.org/zap"
)

func robotHubSocket(spec *config.Spec, account, dataDir string) (string, error) {
	fields := accountExecutionFields(spec.View(), account)
	if _, ok := fields["hub_socket"]; ok {
		field := "execution.hub_socket"
		if _, ok := spec.View().AccountExecution[account]["hub_socket"]; ok {
			field = "accounts." + account + ".hub_socket"
		}
		return spec.ResolvePath(field)
	}
	path := filepath.Join(dataDir, "execution", "hub.sock")
	if !filepath.IsAbs(path) {
		return "", errors.New("hub: absolute data directory or hub_socket required")
	}
	return path, nil
}

func robotPublicSnapshot(snapshot *config.Spec) (*config.Spec, error) {
	if snapshot == nil || snapshot.View() == nil || len(snapshot.View().Markets) == 0 {
		return nil, errors.New("hub robot: `markets` configuration required")
	}
	return snapshot.Derive(func(public *config.Config) {
		public.Accounts = nil
		public.Venues = nil
		for _, market := range public.Markets {
			if market != nil {
				market.Options = nil
			}
		}
	}), nil
}

// ensureRobotPublicExchange creates the public venue sessions of a Hub robot: every market of the configuration,
// without credentials. Each account of the robot then trades the markets of its own broker (accountVenue).
func ensureRobotPublicExchange(session *explicitEntrySession, public *config.Spec) error {
	if session.liveMarkets() != nil {
		return errors.New("hub robot: public exchange already initialized")
	}
	if _, err := session.ensureVenues(public, core.RunModeLive); err != nil {
		return err
	}
	return nil
}

// ledgerScaleSource is how a Hub robot reads the money scales of the account ledger its Hub owns; nil when there
// is no Hub to ask.
type ledgerScaleSource func(context.Context, ledger.AccountKey) (store.MoneyScales, error)

// robotPublicBinding resolves what one account of a Hub robot registers, from public venue metadata only: the
// account key (broker session, account, settlement currency), the instruments the account trades and the ones
// it refuses. c keeps the supported units and its settlement currency (bindingUnits); a time-series account is
// completed by its caller before (completeTimeSeriesAccount).
func robotPublicBinding(ctx context.Context, venue *accountVenue, markets *exgmarket.Markets, snapshot *config.Spec, c *runner.Config, hubScales ledgerScaleSource) (FactorLiveBinding, error) {
	var binding FactorLiveBinding
	if snapshot == nil || snapshot.View() == nil || len(snapshot.View().Markets) == 0 || venue == nil || venue.Exchange == nil || c == nil {
		return binding, errors.New("hub robot: public exchange required")
	}
	cfg := snapshot.View()
	if !core.RealEnv(cfg.Env) && cfg.Env != core.RunEnvDryRun {
		return binding, errors.New("hub robot: prod, test or dry_run environment required")
	}
	declared := *c
	var scales store.MoneyScales
	if hubScales != nil {
		// this pass only resolves the account key: a declared unit is compared once the ledger's scales are known
		c.Execution.Instruments = make(map[int32]ledger.Instrument, len(declared.Execution.Instruments))
		for sid, unit := range declared.Execution.Instruments {
			c.Execution.Instruments[sid] = ledger.Instrument{ID: unit.ID}
		}
	}
	symbols, units, refused, err := bindingUnits(venue, markets, c, cfg, scales)
	if err != nil {
		return binding, fmt.Errorf("hub robot: %w", err)
	}
	if hubScales != nil {
		// the account key names the ledger, so it is resolved once before the ledger's scales are known and the
		// instruments are then derived again with them
		key := ledger.AccountKey{VenueSessionIdentity: venue.Identity(cfg.Env), Account: c.AccountID, SettlementDomain: c.Manifest.Currency}
		if scales, err = hubScales(ctx, key); err != nil {
			return binding, fmt.Errorf("hub robot: read the money scales of the account ledger from the Hub: %w", err)
		}
		*c = declared
		if symbols, units, refused, err = bindingUnits(venue, markets, c, cfg, scales); err != nil {
			return binding, fmt.Errorf("hub robot: %w", err)
		}
		binding.scales = &scales
	}
	logRefused(c.AccountID, refused)
	binding.Account = ledger.AccountKey{VenueSessionIdentity: venue.Identity(cfg.Env), Account: c.AccountID, SettlementDomain: c.Manifest.Currency}
	binding.Symbols = symbols
	binding.venue, binding.refused, binding.units = venue, refused, units
	binding.Record = liveVersionRecorder(c.Snapshot.SourceVersions)
	return binding, ctx.Err()
}

// robotTSBinding is robotPublicBinding for a pure time-series account: once its instruments and settlement
// currency are resolved, the declaration is completed with its capital and funding policy and the account key
// is rebuilt for the completed declaration.
func robotTSBinding(ctx context.Context, venue *accountVenue, markets *exgmarket.Markets, root *config.Config, public *config.Spec, c *runner.Config, hubScales ledgerScaleSource) (FactorLiveBinding, error) {
	binding, err := robotPublicBinding(ctx, venue, markets, public, c, hubScales)
	if err != nil {
		return binding, err
	}
	if err := completeTimeSeriesAccount(root, c); err != nil {
		return binding, err
	}
	return binding, nil
}

// registerRobotHubAccount builds the account's Hub registration (capital and risk, instruments, then the
// prod credential/takeover or the paper account) and sends it.
func registerRobotHubAccount(ctx context.Context, client *hub.HubClient, snapshot *config.Spec, configs []runner.Config, binding FactorLiveBinding) (ledger.AccountKey, error) {
	key := binding.Account
	if len(configs) == 0 || snapshot == nil || snapshot.View() == nil {
		return key, errors.New("hub robot: account configuration required")
	}
	cfg := snapshot.View()
	// one Hub account owns the session of the account's broker
	broker, marketType, label, venueErr := registrationVenue(cfg, binding, key.Account)
	if venueErr != nil {
		return key, venueErr
	}
	first := configs[0]
	e := first.Execution
	request := HubAccountConfig{Exchange: broker, Origin: registrationOrigin(), PositionMode: cfg.PositionModeOf(key.Account), Capital: map[ledger.StrategyID]dnum.Dec{}, Risk: ledger.PortfolioRisk{MarginRate: e.MarginRate, MaxAccountMargin: e.MaxAccountMargin, MaxVirtualGross: e.MaxVirtualGross, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{}}}
	if first.StrategyID == "" {
		// a time-series account declares its own capital (the policies' weights split it): the account must hold it
		request.AccountCapital = dnum.NewFromFloat(mixedPolicyNAV(first))
	}
	units, err := collectHubUnits(&request, configs, key, binding)
	if err != nil {
		return key, err
	}
	if err := applyHubInstruments(&request, units, cfg, key.Account, label); err != nil {
		return key, err
	}
	if err := applyHubExecutionMode(&request, cfg, configs, binding, key, broker, marketType, label); err != nil {
		return key, err
	}
	body, err := json.Marshal(request)
	if err != nil {
		return key, err
	}
	if err = client.Register(ctx, hub.HubAccountRegistration{Account: key, Env: cfg.Env, Configuration: body}); err != nil {
		return key, err
	}
	// a leased robot does not run against a Hub that would not enforce its lease
	return key, client.BindLease(ctx, key, slices.Sorted(maps.Keys(request.Capital)))
}

// keepRobotHubAccount registers the account of a running robot and keeps it registered: after the Hub restarts the
// client sends the same registration again (hub.HubClient.Keep).
func keepRobotHubAccount(ctx context.Context, client *hub.HubClient, snapshot *config.Spec, configs []runner.Config, binding FactorLiveBinding) (ledger.AccountKey, error) {
	key, err := registerRobotHubAccount(ctx, client, snapshot, configs, binding)
	if err != nil {
		return key, err
	}
	client.Keep(ctx, key, func(ctx context.Context) error {
		_, err := registerRobotHubAccount(ctx, client, snapshot, configs, binding)
		return err
	})
	return key, nil
}

// collectHubUnits gathers the per-strategy capital and the instrument units the account trades into
// request, and returns the units by instrument ID.
func collectHubUnits(request *HubAccountConfig, configs []runner.Config, key ledger.AccountKey, binding FactorLiveBinding) (map[string]venue.BanexgInstrument, error) {
	units := map[string]venue.BanexgInstrument{}
	for _, c := range configs {
		if c.AccountID != key.Account || c.Manifest.Currency != key.SettlementDomain {
			return nil, errors.New("hub robot: inconsistent account configuration")
		}
		if c.StrategyID != "" {
			id := ledger.StrategyID(c.StrategyID)
			request.Capital[id] = dnum.NewFromFloat(c.InitialNAV)
			request.Risk.StrategyGrossLimits[id] = c.Execution.StrategyGrossLimit
		}
		for sid, unit := range c.Execution.Instruments {
			symbol := c.Snapshot.SIDMap[sid]
			if binding.refused[symbol] != nil {
				// not traded by this account (another market's instrument, or one the ledger refuses)
				continue
			}
			units[unit.ID] = venue.BanexgInstrument{Symbol: symbol, Instrument: unit}
		}
	}
	for _, unit := range binding.AccountInstruments {
		units[unit.Instrument.ID] = unit
	}
	for _, resolved := range binding.units {
		// derived (rule-bound) units replace their name-only declaration; the host re-derives them from its
		// own venue metadata with the same rule profile and calendar
		if resolved.Unit.Instrument.ID != "" {
			if _, declared := units[resolved.Unit.Instrument.ID]; declared {
				units[resolved.Unit.Instrument.ID] = resolved.Unit
			}
		}
		if resolved.Market == nil || resolved.Symbol == nil {
			continue
		}
		if request.Markets == nil {
			request.Markets = map[string]HubInstrumentMarket{}
		}
		request.Markets[resolved.Symbol.Symbol] = HubInstrumentMarket{Profile: resolved.Market.Profile, DataVenue: resolved.Market.DataVenueID(), DataType: marketTypeOf(resolved.Market), Override: marketRuleOverride(resolved.Market, resolved.Symbol, binding.venue.positionLayer(resolved.Symbol)).String()}
	}
	if binding.TS != nil {
		request.DefaultSplit = binding.TS.defaultSplit
		for id, capital := range binding.TS.capital {
			request.Capital[id] = capital
			request.Risk.StrategyGrossLimits[id] = binding.TS.Bridge.Risk.StrategyGrossLimits[id]
		}
	}
	return units, nil
}

// applyHubInstruments sorts the units into the request, applying the declared leverage and margin mode to
// margined instruments.
func applyHubInstruments(request *HubAccountConfig, units map[string]venue.BanexgInstrument, cfg *config.Config, account, label string) error {
	leverage, err := declaredAccountLeverage(cfg, account)
	if err != nil {
		return err
	}
	marginMode, marginSet := cfg.ExplicitMarginMode(account, label)
	for _, unit := range units {
		if unit.Leverage == 0 && !unit.Instrument.IsSpot() {
			// the declared account leverage applies to margined instruments only
			unit.Leverage = leverage
		}
		if marginSet && !unit.Instrument.IsSpot() && unit.MarginMode == "" {
			// the venue's margin mode of a contract is the configured one; fully paid instruments ignore it
			if marginMode == config.MarginIsolated && !core.RealEnv(cfg.Env) {
				return fmt.Errorf("hub robot: margin_mode isolated is not supported in %s: the paper account of the execution path models cross margin only (use cross here, or run the backtest with isolated)", cfg.Env)
			}
			unit.MarginMode = marginMode
		}
		request.Instruments = append(request.Instruments, unit)
	}
	sort.Slice(request.Instruments, func(i, j int) bool {
		return request.Instruments[i].Instrument.ID < request.Instruments[j].Instrument.ID
	})
	return nil
}

// applyHubExecutionMode fills the production credential and takeover owner, or the paper account's cash
// and costs for non-production environments.
func applyHubExecutionMode(request *HubAccountConfig, cfg *config.Config, configs []runner.Config, binding FactorLiveBinding, key ledger.AccountKey, broker, marketType, label string) error {
	first := configs[0]
	if core.RealEnv(cfg.Env) {
		request.Credential = cfg.Accounts[key.Account]
		var err error
		var bridge = binding.TS
		if bridge != nil {
			request.Takeover, err = executionTakeoverOwner(cfg, bridge.Bridge)
		} else {
			request.Takeover, err = executionTakeoverOwner(cfg, nil)
		}
		if err != nil {
			return err
		}
	} else {
		nav := first.AccountInitialNAV
		if nav <= 0 {
			nav = first.InitialNAV
		}
		request.PaperCash = dnum.NewFromFloat(nav)
		request.PaperFunding = first.Manifest.Costs.FundingPolicy
		feeRate := first.Manifest.Costs.FeeRate
		if feeRate == 0 && pureTimeSeriesAccount(configs) {
			// A time-series account declares no factor cost model; without this
			// its simulated fills would be free. Use the taker fee the exchange
			// section configures for this market, as the wallet-based dry run did.
			var feeErr error
			if feeRate, feeErr = configuredTakerFee(cfg, broker, marketType); feeErr != nil {
				return feeErr
			}
			if feeRate == 0 && chargesPaperFee(request.Instruments) {
				log.Warn("dry_run fills are simulated without fees: set venues.<id>.fees.<type>.taker", zap.String("account", key.Account), zap.String("venue", broker), zap.String("market", label))
			}
		}
		request.PaperFee = dnum.NewFromFloat(feeRate)
		request.PaperSlippage = dnum.NewFromFloat(first.Manifest.Costs.SlippageRate)
		for _, c := range configs {
			if c.Manifest.Costs.FeeRate != first.Manifest.Costs.FeeRate || c.Manifest.Costs.SlippageRate != first.Manifest.Costs.SlippageRate {
				return errors.New("hub robot: inconsistent account paper costs")
			}
		}
	}
	return nil
}

// declaredAccountLeverage is the fixed venue leverage declared for every
// instrument of an account: accounts.<name>.leverage, else the root leverage.
// Zero leaves the venue setting untouched.
func declaredAccountLeverage(cfg *config.Config, account string) (int, error) {
	if cfg == nil {
		return 0, nil
	}
	value := cfg.Leverage
	if acc := cfg.Accounts[account]; acc != nil && acc.Leverage > 0 {
		value = acc.Leverage
	}
	if value == 0 {
		return 0, nil
	}
	if value < 1 || value > 125 || value != math.Trunc(value) {
		return 0, fmt.Errorf("hub robot: account %s leverage %v must be a whole number between 1 and 125", account, value)
	}
	return int(value), nil
}

// chargesPaperFee reports whether fills of the account may be priced by the flat paper fee rate: rule-bound
// instruments pay the itemised fees of their rule set instead, so a zero flat rate does not make them free.
func chargesPaperFee(units []venue.BanexgInstrument) bool {
	for _, unit := range units {
		if unit.Instrument.Rules == nil && !unit.Instrument.RuleBound() {
			return true
		}
	}
	return len(units) == 0
}

// pureTimeSeriesAccount reports whether no factor strategy contributes to the
// account: time-series accounts are declared with an empty strategy ID.
func pureTimeSeriesAccount(configs []runner.Config) bool {
	for _, c := range configs {
		if c.StrategyID != "" {
			return false
		}
	}
	return len(configs) > 0
}

// registrationVenue names the broker session a Hub account registration is for: the binding's resolved venue,
// else (a binding built without a session) the account's config.AccountBinding.
func registrationVenue(cfg *config.Config, binding FactorLiveBinding, account string) (broker, marketType, label string, err error) {
	if venue := binding.venue; venue != nil {
		if len(venue.Markets) > 0 {
			label = venue.Markets[0].Label
		}
		return venue.VenueID, venue.Type, label, nil
	}
	bound, bindErr := bindAccount(cfg, account)
	if bindErr != nil {
		return "", "", "", bindErr
	}
	return bound.Venue, bound.Type, bound.Labels[0], nil
}

// configuredTakerFee reads venues.<venue>.fees.<type>.taker for the broker session of an account (overlaid with
// the options of the first market that trades on it with that type), the same option the venue session uses to
// calculate fees. It prices the simulated fills of plain instrument descriptors; rule-bound instruments pay the
// itemised fees of their rule set. A missing section yields zero; a malformed or out-of-range value is an error.
func configuredTakerFee(cfg *config.Config, venue, marketType string) (float64, error) {
	if cfg == nil || len(cfg.Markets) == 0 || venue == "" {
		return 0, nil
	}
	var market *config.MarketConfig
	for _, label := range cfg.MarketLabels() {
		if candidate := cfg.Markets[label]; candidate != nil && candidate.TradeVenue() == venue && candidate.Type == marketType {
			market = candidate
			break
		}
	}
	raw, ok := cfg.VenueOptions(venue, market)["fees"]
	if !ok || raw == nil {
		return 0, nil
	}
	var fees map[string]map[string]float64
	if err := mapstructure.Decode(raw, &fees); err != nil {
		return 0, fmt.Errorf("hub robot: invalid venues.%s.fees: %w", venue, err)
	}
	taker := fees[marketType]["taker"]
	if taker < 0 || taker >= 1 || math.IsNaN(taker) {
		return 0, fmt.Errorf("hub robot: venues.%s.fees.%s.taker must be a rate in [0, 1): %v", venue, marketType, taker)
	}
	return taker, nil
}
