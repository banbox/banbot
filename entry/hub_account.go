package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	exgmarket "github.com/banbox/banbot/exg/market"

	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// HubAccountConfig is sent privately by a robot. Hub YAML accounts are never
// consulted. Store paths are chosen by the host, not supplied over RPC.
type HubAccountConfig struct {
	// Exchange is the broker of the account: the venue its orders go to. The venue market type of the session is
	// part of the account identity (venueSessionIdentity).
	Exchange    string
	Credential  *config.AccountConfig
	Instruments []venue.BanexgInstrument
	// Markets says, per instrument symbol, which rule profile the instrument's descriptor was derived with and
	// where its public bars come from (the data venue of its market, which need not be the broker).
	Markets map[string]HubInstrumentMarket `json:",omitempty"`
	Capital map[ledger.StrategyID]dnum.Dec
	// AccountCapital is the capital the robot declares for the whole account (zero = none): the real settled cash
	// must cover it when the account's capital is bootstrapped.
	AccountCapital dnum.Dec `json:",omitempty"`
	// DefaultSplit says that Capital is the equal split of several strategies without a capital_weight
	// (timeSeriesCapital).
	DefaultSplit  bool `json:",omitempty"`
	Risk          ledger.PortfolioRisk
	Takeover      ledger.StrategyID
	PaperCash     dnum.Dec
	PaperFee      dnum.Dec
	PaperSlippage dnum.Dec
	// PositionMode is the account's position-mode policy (accounts.<name>.position_mode: oneway, hedge or auto; ""
	// = oneway). The Hub holds the venue session: it checks the exchange account against it before it registers
	// the account, with the same preflight.EvaluatePositionMode as an embedded start.
	PositionMode string `json:",omitempty"`
	// PaperFunding is the dry_run funding policy (config.FundingVenueRate / config.FundingExplicitZero); ""
	// is venue-rate. Only a dry_run account with perpetual instruments has funding.
	PaperFunding string `json:",omitempty"`
	// Origin names who registers (OS user and host): the audit entry of an amendment records it.
	Origin string `json:",omitempty"`
}

// HubInstrumentMarket is what a robot declares about the market of one registered instrument.
type HubInstrumentMarket struct {
	Profile   string `json:",omitempty"` // rule profile of the market ("" = the default of the asset class)
	DataVenue string `json:",omitempty"` // venue the instrument's bars are read from ("" = the broker)
	DataType  string `json:",omitempty"` // venue market type of the data session
	Override  string `json:",omitempty"` // the instrument's rule patch (marketRuleOverride, rule.Patch.String)
}

// override parses the instrument's rule patch; nil when there is none.
func (m HubInstrumentMarket) override() (*rule.Patch, error) {
	if m.Override == "" {
		return nil, nil
	}
	return profile.ParsePatch([]byte(m.Override))
}

// sessionMarketType reads the venue market type back from an account's venue-session identity
// (venueSessionIdentity); false when the identity is not one of venue in env.
func sessionMarketType(identity, venue, env string) (string, bool) {
	if venue == "" || env == "" {
		return "", false
	}
	if identity == venue+"/"+env {
		return "", true
	}
	prefix, suffix := venue+"/", "/"+env
	if strings.HasPrefix(identity, prefix) && strings.HasSuffix(identity, suffix) && len(identity) > len(prefix)+len(suffix) {
		if marketType := identity[len(prefix) : len(identity)-len(suffix)]; !strings.Contains(marketType, "/") {
			return marketType, true
		}
	}
	return "", false
}

func decodeHubAccountConfig(request hub.HubAccountRegistration) (HubAccountConfig, error) {
	var c HubAccountConfig
	d := json.NewDecoder(bytes.NewReader(request.Configuration))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, errors.New("hub: invalid account configuration")
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return c, errors.New("hub: account configuration must contain one object")
	}
	if !hub.ValidEnv(request.Env) {
		return c, errors.New("hub: only prod, test and dry_run accounts are supported")
	}
	if err := request.Account.Validate(); err != nil {
		return c, err
	}
	if _, ok := sessionMarketType(request.Account.VenueSessionIdentity, c.Exchange, request.Env); !ok || len(c.Instruments) == 0 || len(c.Capital) == 0 {
		return c, errors.New("hub: explicit venue session identity, instruments and strategy capital required")
	}
	if err := checkHubAccountCredentials(c, request.Env); err != nil {
		return c, err
	}
	if err := checkHubAccountInstruments(c, request); err != nil {
		return c, err
	}
	if !c.Risk.MarginRate.IsPositive() || c.Risk.MarginRate.GreaterThan(dnum.NewFromInt(1)) || !c.Risk.MaxAccountMargin.IsPositive() || !c.Risk.MaxVirtualGross.IsPositive() || len(c.Risk.StrategyGrossLimits) != len(c.Capital) {
		return c, errors.New("hub: explicit positive account and strategy risk limits required")
	}
	if err := checkHubAccountLeverage(c); err != nil {
		return c, err
	}
	for id, capital := range c.Capital {
		if id == "" || !capital.IsPositive() || !c.Risk.StrategyGrossLimits[id].IsPositive() {
			return c, errors.New("hub: positive strategy capital and gross limit required")
		}
	}
	return c, nil
}

// checkHubAccountCredentials requires the trading credentials of the environment (prod or test: each environment
// reads only its own block) without paper settings in a real account, and simulated cash without credentials or
// takeover in dry_run.
func checkHubAccountCredentials(c HubAccountConfig, env string) error {
	if core.RealEnv(env) {
		if c.Credential == nil || c.Credential.NoTrade || !c.PaperCash.IsZero() || !c.PaperFee.IsZero() || !c.PaperSlippage.IsZero() {
			return fmt.Errorf("hub: %s requires trading credentials and no paper settings", envLabel(env))
		}
		secret := c.Credential.Secret(c.Exchange, env)
		if secret.Empty() {
			return fmt.Errorf("hub: missing %s credentials", envLabel(env))
		}
	} else if c.Credential != nil || c.Takeover != "" || !c.PaperCash.IsPositive() {
		return errors.New("hub: dry_run requires positive simulated cash and forbids credentials or external takeover")
	}
	if c.PaperFunding != "" && (core.RealEnv(env) || c.PaperFunding != config.FundingVenueRate && c.PaperFunding != config.FundingExplicitZero) {
		return fmt.Errorf("hub: paper funding policy %q is not %s or %s (dry_run only)", c.PaperFunding, config.FundingVenueRate, config.FundingExplicitZero)
	}
	return nil
}

// checkHubAccountInstruments validates every declared instrument unit and that symbols and IDs are unique.
func checkHubAccountInstruments(c HubAccountConfig, request hub.HubAccountRegistration) error {
	symbols, ids := map[string]bool{}, map[string]bool{}
	for _, unit := range c.Instruments {
		if err := unit.Instrument.Validate(); err != nil {
			return err
		}
		if unit.Symbol == "" || symbols[unit.Symbol] || ids[unit.Instrument.ID] {
			return errors.New("hub: unique instruments required")
		}
		// every valuation the ledger knows is accepted; what it cannot carry live is refused by type
		if err := ledgerSupports(unit.Instrument, nil, request.Account.SettlementDomain, !core.RealEnv(request.Env)); err != nil {
			return err
		}
		symbols[unit.Symbol], ids[unit.Instrument.ID] = true, true
	}
	return nil
}

// checkHubAccountLeverage validates the declared instrument leverage against the account margin rate.
func checkHubAccountLeverage(c HubAccountConfig) error {
	for _, unit := range c.Instruments {
		if unit.Leverage < 0 || unit.Leverage > 125 || unit.Leverage > 0 && unit.Instrument.IsSpot() {
			return errors.New("hub: declared instrument leverage must be between 1 and 125 and only for margined instruments")
		}
		// Account margin accounting must be at least as conservative as the venue.
		if unit.Leverage > 0 && c.Risk.MarginRate.Mul(dnum.NewFromInt(int64(unit.Leverage))).LessThan(dnum.NewFromInt(1)) {
			return fmt.Errorf("hub: instrument %s leverage %d requires margin_rate >= 1/%d", unit.Instrument.ID, unit.Leverage, unit.Leverage)
		}
	}
	return nil
}

// newHubAccountFactory creates no private clients until the first registration.
func newHubAccountFactory(root, leaseDir string, netDisabled, noLifecycle bool) hub.HubAccountFactory {
	return newHubAccountFactoryWith(root, leaseDir, netDisabled, noLifecycle, nil, nil)
}

// newHubAccountFactoryWith is newHubAccountFactory with the venue constructor replaced (nil = the banexg
// registry): how tests put fake brokers behind a Hub.
func newHubAccountFactoryWith(root, leaseDir string, netDisabled, noLifecycle bool, newVenue func(string, map[string]interface{}) (banexg.Venue, *errs.Error), onPaper func(*venue.PaperAdapter)) hub.HubAccountFactory {
	return func(ctx context.Context, request hub.HubAccountRegistration) (binding hub.HubAccountBinding, result error) {
		plan, err := planHubAccount(ctx, root, leaseDir, newVenue != nil, request)
		if err != nil {
			return binding, err
		}
		c := plan.Config
		markets, exchange, err := openHubVenue(request, c, netDisabled, newVenue)
		if err != nil {
			return binding, err
		}
		s := &hubSession{markets: markets, result: &result, noLifecycle: noLifecycle, onPaper: onPaper}
		defer func() {
			if result != nil {
				result = errors.Join(result, s.shutdown())
			}
		}()
		scales, err := ledgerMoneyScales(ctx, hubLedgerPath(root, request.Account))
		if err != nil {
			return binding, err
		}
		// the declared capital is a floor for opening the account: one that already has its declaration is registered
		// again whatever the balance has become (a restarted Hub has to take its exits and stops), and entries are
		// held by the ledger's own funding checks
		checked := c // Instruments stays shared, so a re-bound descriptor reaches c
		if plan.File != nil {
			checked.AccountCapital = dnum.Zero
		}
		ruleBound, err := verifyHubInstruments(ctx, exchange, request, &checked, scales)
		if err != nil {
			return binding, explainContractUnits(err, plan, hubAccountDirectory(root, request.Account))
		}
		adapter, err := s.openHubAccount(ctx, root, leaseDir, request, c, exchange, ruleBound)
		if err != nil {
			return binding, err
		}
		borrow := s.account.Borrow()
		defer borrow.Release()
		if err := s.startupHubAccount(ctx, borrow, adapter, root, request, plan); err != nil {
			return binding, err
		}
		additional, err := s.runHubAccount(ctx, root, request, c, exchange, adapter)
		if err != nil {
			return binding, err
		}
		return hub.HubAccountBinding{Account: s.account, Shutdown: s.shutdown, RegisterAdditional: additional, Lifecycle: s.journal}, nil
	}
}

// planHubAccount validates the registration and host config before any venue is built.
func planHubAccount(ctx context.Context, root, leaseDir string, customVenue bool, request hub.HubAccountRegistration) (hubPlan, error) {
	c, err := decodeHubAccountConfig(request)
	plan := hubPlan{Config: c, Incoming: c}
	if err != nil {
		return plan, err
	}
	if core.RealEnv(request.Env) && !filepath.IsAbs(leaseDir) {
		return plan, fmt.Errorf("hub: %s requires an explicit absolute sender lease directory shared with the stopped robot owner", envLabel(request.Env))
	}
	if core.RealEnv(request.Env) && !customVenue {
		// the credential fields a venue needs are the venue's own declaration (banexg descriptor); the
		// message names fields only, never values
		if credErr := config.CheckCredentials(c.Exchange, c.Credential.Secret(c.Exchange, request.Env)); credErr != nil {
			return plan, fmt.Errorf("hub: %s credentials: %w", envLabel(request.Env), credErr)
		}
	}
	return planHubDeclaration(ctx, root, request, c)
}

// planHubDeclaration reads the declaration file of the account and derives what the host builds from.
func planHubDeclaration(ctx context.Context, root string, request hub.HubAccountRegistration, c HubAccountConfig) (hubPlan, error) {
	plan := hubPlan{Config: c, Incoming: c}
	var err error
	if plan.File, err = loadHubHostDeclaration(ctx, root, request, c); err != nil {
		return plan, err
	}
	if plan.File != nil {
		// the host builds from the registered universe as the amendment will leave it (an amendment the rules refuse
		// fails at start, before anything trades)
		merged := diffRegistration(plan.File.config(), c, registrationBind).Result
		merged.Credential, merged.Origin = c.Credential, c.Origin
		plan.Config = merged
	}
	return plan, nil
}

// openHubVenue builds the markets and the trade exchange. One Hub account owns the session of ONE broker: a
// single market on the registered venue with the session's market type, labelled by the venue id. A
// registration names the venue only, so the market is not validated by Config.NormalizeMarkets; the venue
// itself is validated by exgmarket.NewMarkets. The owner needs no kline source (TradeOnly): it reads the broker's
// own books.
func openHubVenue(request hub.HubAccountRegistration, c HubAccountConfig, netDisabled bool, newVenue func(string, map[string]interface{}) (banexg.Venue, *errs.Error)) (*exgmarket.Markets, banexg.Venue, error) {
	marketType, _ := sessionMarketType(request.Account.VenueSessionIdentity, c.Exchange, request.Env)
	cfg := &config.Config{Env: request.Env, Markets: map[string]*config.MarketConfig{c.Exchange: {Venue: c.Exchange, Type: marketType}}, BaseCurrency: request.Account.SettlementDomain}
	if c.Credential != nil {
		credential := *c.Credential
		credential.Venue = c.Exchange
		cfg.Accounts = map[string]*config.AccountConfig{request.Account.Account: &credential}
	}
	markets, exErr := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{Env: request.Env, RealAccounts: core.RealEnv(request.Env), NetDisable: netDisabled, TradeOnly: true, New: newVenue})
	if exErr != nil {
		return nil, nil, exErr
	}
	exchange, exErr := markets.First().TradeExchange()
	if exErr != nil {
		markets.Close()
		return nil, nil, exErr
	}
	return markets, exchange, nil
}

// hubSession owns the resources whose close order Shutdown fixes.
type hubSession struct {
	markets     *exgmarket.Markets
	registry    account.AccountRegistry
	account     *account.SharedAccount
	market      *venue.AccountMarketStream
	once        sync.Once
	closeErr    error
	journal     *lifecycle.Journal
	noLifecycle bool
	stopLedger  func()
	result      *error
	// onPaper sees the paper venue of a dry_run account as it is built (tests inject faults into it).
	onPaper func(*venue.PaperAdapter)
}

func (s *hubSession) shutdown() error {
	s.once.Do(func() {
		s.journal.BeginStop()
		if s.stopLedger != nil {
			s.stopLedger()
		}
		if s.market != nil {
			s.closeErr = errors.Join(s.closeErr, s.market.Close())
		}
		s.registry.Stop()
		s.registry.Join()
		if s.account != nil {
			s.closeErr = errors.Join(s.closeErr, s.account.Close())
		}
		s.markets.Close()
		s.journal.Finish(errors.Join(*s.result, s.closeErr))
	})
	return s.closeErr
}

// oldContractUnitsError is a declared instrument carrying the venue contract size on top of base-unit quantities.
type oldContractUnitsError struct {
	instrument string
	declared   dnum.Dec
}

func (e *oldContractUnitsError) Error() string {
	return fmt.Sprintf("hub: instrument %s declares contract size %s: %v", e.instrument, e.declared, store.ErrContractSizeUnits)
}

func (e *oldContractUnitsError) Unwrap() error { return store.ErrContractSizeUnits }

// explainContractUnits says what to change for an old-unit declaration. Only an account whose declaration file
// was written with that size has a store to remove; otherwise (a new account, or a registered one with the right
// size) the size comes from the configuration.
func explainContractUnits(err error, plan hubPlan, directory string) error {
	var old *oldContractUnitsError
	if !errors.As(err, &old) {
		return err
	}
	if plan.File != nil {
		for _, unit := range plan.File.Instruments {
			if unit.Instrument.ID == old.instrument && unit.Instrument.ContractSize.Equal(old.declared) {
				return fmt.Errorf("%w (account directory %s)", err, directory)
			}
		}
	}
	return fmt.Errorf("hub: instrument %s declares contract_size %s, but crypto linear quantities are base-asset units (not the venue's contracts): set its contract_size to 1 in the configuration, or remove the explicit instrument declaration so the venue metadata is used; no account data has to be removed", old.instrument, old.declared)
}

// verifyHubInstruments loads the markets and checks every declared instrument against the broker's metadata,
// re-binding rule-derived descriptors in c; it returns the re-bound ones.
func verifyHubInstruments(ctx context.Context, exchange banexg.Venue, request hub.HubAccountRegistration, c *HubAccountConfig, scales store.MoneyScales) ([]ledger.Instrument, error) {
	if err := loadMarketsAtStart(ctx, exchange); err != nil {
		return nil, err
	}
	var ruleBound []ledger.Instrument
	for index, unit := range c.Instruments {
		m, marketErr := exchange.GetMarket(unit.Symbol)
		if marketErr != nil {
			return nil, marketErr
		}
		if m == nil {
			return nil, errors.New("hub: normalized exchange market is missing")
		}
		// the same derivation the robot used: the broker's metadata, the market's rule profile and the
		// instrument's calendar
		override, err := c.Markets[unit.Symbol].override()
		if err != nil {
			return nil, fmt.Errorf("hub: instrument %s rule override: %w", unit.Symbol, err)
		}
		expected, err := venue.InstrumentFromBanexgMarket(unit.Instrument.ID, m, settleCurrency(exchange, m), withUnderlying(exchange, m, withScales(scales, profileRules(c.Exchange, c.Markets[unit.Symbol].Profile, unit.Instrument.Calendar, override))))
		if err != nil {
			if errors.Is(err, ledger.ErrUnsupported) {
				return nil, err
			}
			return nil, fmt.Errorf("hub: declared instrument %s disagrees with normalized exchange metadata: %w", unit.Instrument.ID, err)
		}
		if store.OldContractUnits(expected, unit.Instrument) {
			// registered (or declared by a robot not upgraded with the Hub) before amounts were valued as base units
			return nil, &oldContractUnitsError{instrument: unit.Instrument.ID, declared: unit.Instrument.ContractSize}
		}
		if diff := hubInstrumentDiff(unit.Instrument, expected); diff != "" {
			return nil, fmt.Errorf("hub: declared instrument %s disagrees with normalized exchange metadata: %s", unit.Instrument.ID, diff)
		}
		if unit.Instrument.RuleBound() {
			// a rule-derived descriptor travels without its rule set: re-bind it by version
			if unit.Instrument.Version != expected.Version {
				return nil, fmt.Errorf("hub: instrument %s was derived from other rules than this host's (profile %q)", unit.Instrument.ID, c.Markets[unit.Symbol].Profile)
			}
			c.Instruments[index].Instrument = expected
			ruleBound = append(ruleBound, expected)
		}
		if err := ledgerSupports(c.Instruments[index].Instrument, m, request.Account.SettlementDomain, !core.RealEnv(request.Env)); err != nil {
			return nil, err
		}
	}
	if err := verifyHubProductionAccountFor(exchange, request, c.Credential, c.Exchange, c.PositionMode, c.AccountCapital); err != nil {
		return nil, err
	}
	return ruleBound, nil
}

// openHubAccount acquires the account owner, prepares the store directories, builds the adapter and the
// shared account, and opens the lifecycle journal.
func (s *hubSession) openHubAccount(ctx context.Context, root, leaseDir string, request hub.HubAccountRegistration, c HubAccountConfig, exchange banexg.Venue, ruleBound []ledger.Instrument) (ledger.ExecutionAdapter, error) {
	owner, err := s.registry.Acquire(request.Account)
	if err != nil {
		return nil, err
	}
	var adapter ledger.ExecutionAdapter
	options := account.SharedExecutionOptions{AuthoritativeSnapshot: true, TakeoverStrategy: c.Takeover, Lease: botlease.Process()}
	directory := hubAccountDirectory(root, request.Account)
	if mkdirErr := os.MkdirAll(directory, 0700); mkdirErr != nil {
		return nil, mkdirErr
	}
	options.StorePath = hubLedgerPath(root, request.Account)
	// bound right after the store is opened, before the (paper) venue restores its journal from it
	options.Instruments = ruleBound
	options.SenderLeaseDir = leaseDir
	if request.Env == core.RunEnvDryRun && options.SenderLeaseDir == "" {
		options.SenderLeaseDir = filepath.Join(root, DefaultSenderLeaseDirName)
	}
	if mkdirErr := os.MkdirAll(options.SenderLeaseDir, 0700); mkdirErr != nil {
		return nil, mkdirErr
	}
	if request.Env == core.RunEnvDryRun {
		var paper *venue.PaperAdapter
		if paper, err = venue.NewDurablePaperAdapter(c.PaperCash, c.PaperFee, c.PaperSlippage, venue.PaperBidAsk); err == nil {
			adapter = paper.Amendable() // its cash and costs follow the registration's amendments
			if s.onPaper != nil {
				s.onPaper(paper)
			}
		}
	} else {
		adapter, err = venue.NewBanexgAdapter(ctx, exchange, venue.BanexgAdapterConfig{Account: request.Account, Instruments: c.Instruments, Transport: venue.NewBanexgTransport()})
	}
	if err != nil {
		return nil, err
	}
	options.Adapter = adapter
	s.account, err = account.NewSharedAccount(owner, options)
	if err != nil {
		return nil, err
	}
	if !s.noLifecycle {
		s.journal = lifecycle.Open(filepath.Join(directory, "lifecycle.json"))
		s.journal.Record("startup", "started")
	}
	return adapter, nil
}

// startupHubAccount settles what the account is registered with, registers its risk policy, bootstraps the capital
// of a new ledger and runs the startup recovery/reconcile sequence. A declaration that differs from the registered one
// is amended after the recovery has brought the ledger to the venue's state (the rules decide against it) and before
// the venue leverage is applied and the ledger is reconciled.
func (s *hubSession) startupHubAccount(ctx context.Context, borrow *account.SharedAccountBorrow, adapter ledger.ExecutionAdapter, root string, request hub.HubAccountRegistration, plan hubPlan) error {
	retry := func(stage string, op func() error) error { return account.StartupRetry.Do(ctx, stage, op) }
	var registered *HubAccountConfig
	var revision int64
	err := retry("account registration", func() (err error) {
		registered, revision, err = registerHubAccount(ctx, borrow, root, request, plan)
		return err
	})
	if err != nil {
		return err
	}
	// RegisterAccountQuotes is installed by the market stream below. Startup
	// inventory recovery does not synthesize prices or adopt raw positions.
	if err := retry("order recovery", func() error { return borrow.RecoverStartupOrders(ctx, s.journal) }); err != nil {
		return err
	}
	live, isLive := adapter.(*venue.BanexgAdapter)
	if isLive {
		if err := retry("cash recovery", func() error { return live.RecoverCash(ctx, borrow) }); err != nil {
			return err
		}
	}
	if registered != nil {
		if _, err := amendHubRegistration(ctx, borrow, root, request, *registered, revision, plan.Incoming, registrationBind); err != nil {
			return err
		}
	}
	if err := syncHubRegistrationAudit(ctx, borrow, hubAccountDirectory(root, request.Account)); err != nil {
		return err
	}
	if isLive {
		if err := retry("account leverage", func() error { return live.ApplyLeverage(ctx) }); err != nil {
			return err
		}
	}
	now := time.Now().UnixMilli()
	err = retry("account reconciliation", func() error {
		return borrow.ReconcileStartup("hub-startup", now, s.journal)
	})
	if err != nil && isLive && account.LedgerDiffersFromVenue(err) {
		// Exiting would leave no dashboard to repair the difference with: start frozen, so that nothing trades,
		// and let the operator align the ledger with the exchange or restore it there.
		log.Error("hub: the ledger does not match the exchange; the account starts frozen (see the risk page)", zap.Error(err))
		return borrow.FreezeFailureWithCause("hub-startup-reconcile", err, now)
	}
	return err
}

// runHubAccount starts the market stream, the additional registration and the settlement host.
func (s *hubSession) runHubAccount(ctx context.Context, root string, request hub.HubAccountRegistration, c HubAccountConfig, exchange banexg.Venue, adapter ledger.ExecutionAdapter) (func(context.Context, hub.HubAccountRegistration) error, error) {
	strategies := map[ledger.StrategyID]bool{}
	for id := range c.Capital {
		strategies[id] = true
	}
	var err error
	s.market, err = venue.StartBanexgMarketStream(ctx, s.account, exchange, c.Instruments, 5*time.Second, func(account *account.SharedAccountBorrow) error {
		return account.ValidateAccountBindings(strategies)
	}, func(account *account.SharedAccountBorrow) error {
		// dry_run runs the same worker against the paper venue so owner
		// maintenance and fail-closed freezing match live.
		return account.StartObservedReports(ctx, s.journal)
	})
	if err != nil {
		return nil, err
	}
	additional := hubAdditionalRegistration(root, s.account)
	// The Hub's own settlement host is the wall-clock fallback for the always-open instruments: it applies
	// through the same path as the events the strategy processes ship (SharedAccountBorrow.ApplySettle,
	// `/v1/settle-event`), under the same deterministic event identities, so whichever emitter is first
	// wins and the other is a no-op. Instruments with a session calendar are emitted by the processes
	// that have the calendars and bars; the host cannot resolve them and leaves them to those.
	paper, _ := adapter.(*venue.PaperAdapter)
	if host := newLedgerHost(c.Instruments, nil, paper, ledgerSink(ctx, s.account)); host.Tracked() > 0 {
		host.SetSource(ledgerSource(ctx, s.account))
		host.SetLag(hubClockLag.Milliseconds())
		hostCtx, stopHost := context.WithCancel(context.WithoutCancel(ctx))
		hostDone := make(chan struct{})
		goroutine.Go(hostCtx, "entry.hubSession.runHubAccount", func() { defer close(hostDone); host.Run(hostCtx, 30*time.Second) })
		s.stopLedger = func() { stopHost(); <-hostDone }
	}
	if request.Env == core.RunEnvDryRun {
		if stop := s.startPaperFunding(ctx, request.Account, c, exchange); stop != nil {
			prev := s.stopLedger
			s.stopLedger = func() {
				stop()
				if prev != nil {
					prev()
				}
			}
		}
	}
	return additional, nil
}

func hubInstrumentMatches(declared, expected ledger.Instrument) bool {
	return hubInstrumentDiff(declared, expected) == ""
}

// hubInstrumentDiff names the units of declared that disagree with expected ("" = none). A declaration may be
// stricter than the venue in its minimums.
func hubInstrumentDiff(declared, expected ledger.Instrument) string {
	var diffs []string
	check := func(name string, ok bool, got, want any) {
		if !ok {
			diffs = append(diffs, fmt.Sprintf("%s declared %v, exchange %v", name, got, want))
		}
	}
	check("id", declared.ID == expected.ID, declared.ID, expected.ID)
	check("valuation", declared.Valuation == expected.Valuation, declared.Valuation, expected.Valuation)
	check("settlement_currency", declared.SettlementCurrency == expected.SettlementCurrency, declared.SettlementCurrency, expected.SettlementCurrency)
	check("quantity_step", declared.QuantityStep.Equal(expected.QuantityStep), declared.QuantityStep, expected.QuantityStep)
	check("price_tick", declared.PriceTick.Equal(expected.PriceTick), declared.PriceTick, expected.PriceTick)
	check("contract_size", declared.ContractSize.Equal(expected.ContractSize), declared.ContractSize, expected.ContractSize)
	check("money_scale", declared.MoneyScale == expected.MoneyScale, declared.MoneyScale, expected.MoneyScale)
	check("min_steps", declared.MinSteps >= expected.MinSteps, declared.MinSteps, expected.MinSteps)
	check("min_notional", !declared.MinNotional.LessThan(expected.MinNotional), declared.MinNotional, expected.MinNotional)
	return strings.Join(diffs, "; ")
}

// envLabel names a real environment in refusals: "production" or "TESTNET".
func envLabel(env string) string {
	if env == core.RunEnvTest {
		return "TESTNET"
	}
	return "production"
}
