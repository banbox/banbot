package entry

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	venuepkg "github.com/banbox/banbot/execution/venue"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// accountVenue is the trading side of ONE execution account: the account is bound to one broker session
// (`accounts.<name>.venue` and `market_type`, config.BindAccount), reaches it through one venue session, and
// trades the markets of the runtime that trade through that session. Every other market of the runtime is data only for this account: an order on one of
// their instruments is refused when it is placed (TSOrderMgr), never at start-up.
type accountVenue struct {
	Account string
	VenueID string
	// Type is the venue market type of the session ("" = the venue's default).
	Type     string
	Exchange banexg.Venue
	// Markets are the markets of the runtime the account trades, in label order.
	Markets []*exgmarket.MarketCtx
	// Paper is true when the account is simulated (dry_run): the ledger fills orders itself and never reaches
	// the venue, so what only a real venue session cannot carry (options) is admitted.
	Paper bool
	// PositionPolicy is accounts.<name>.position_mode (oneway, hedge or auto) and PositionMode the mode the
	// account trades in (banexg.PosModeOneWay / PosModeHedge): the policy, or for auto the exchange account's own
	// mode. Both are set by bindPositionMode; the instruments of the account are shaped by PositionMode.
	PositionPolicy string
	PositionMode   string
	// scales are the money scales of the account's ledger (ledgerMoneyScales), set on the copy of the venue its
	// instruments are resolved with.
	scales store.MoneyScales
}

// venueSessionIdentity is the stable, non-secret identity of a trading venue session in an environment: the first
// field of an ledger.AccountKey.
func venueSessionIdentity(venue, marketType, env string) string {
	if marketType == "" {
		return venue + "/" + env
	}
	return venue + "/" + marketType + "/" + env
}

// Identity is the venue-session identity of the account's ledger.AccountKey.
func (v *accountVenue) Identity(env string) string {
	return venueSessionIdentity(v.VenueID, v.Type, env)
}

// Trades reports whether the account trades market.
func (v *accountVenue) Trades(market *exgmarket.MarketCtx) bool {
	if v == nil || market == nil {
		return false
	}
	for _, own := range v.Markets {
		if own.Label == market.Label {
			return true
		}
	}
	return false
}

// bindAccount is config.BindAccount as the typed error of a start: a refusal is a config.Issue (code and field
// intact for errors.As) under core.ErrBadConfig, and errs.CodeNotSupport when no market has a broker at all.
func bindAccount(cfg *config.Config, account string) (config.AccountBinding, *errs.Error) {
	if cfg == nil {
		return config.AccountBinding{}, errs.NewMsg(core.ErrBadConfig, "account %s: configuration is required", account)
	}
	binding, issue := cfg.BindAccount(account)
	if issue == nil {
		return binding, nil
	}
	if len(cfg.TradeSessions()) == 0 {
		return binding, errs.New(errs.CodeNotSupport, issue)
	}
	return binding, errs.New(core.ErrBadConfig, issue)
}

// resolveAccountVenue binds an account to its broker session among the runtime's markets: the markets of the
// account's config.AccountBinding (the one resolution `validate-config --for live` also runs) that the runtime
// trades. cfg is the configuration that declares the account (a robot's public session carries no accounts);
// markets are the venue sessions.
func resolveAccountVenue(cfg *config.Config, markets *exgmarket.Markets, account string) (*accountVenue, *errs.Error) {
	sessions := markets.TradeVenues()
	var binding config.AccountBinding
	var traded []*exgmarket.MarketCtx
	var err *errs.Error
	if cfg != nil && len(cfg.TradeSessions()) == 0 && cfg.Accounts[account] != nil && cfg.Accounts[account].Venue != "" {
		// a configuration without markets (an application that builds the runtime itself) names the venue only
		binding.Venue = cfg.Accounts[account].Venue
		traded = markets.TradeMarkets(binding.Venue)
	} else if binding, err = bindAccount(cfg, account); err == nil {
		for _, label := range binding.Labels {
			if market := markets.Get(label); market != nil && market.CanTrade() {
				traded = append(traded, market)
			}
		}
	}
	if (err != nil || len(traded) == 0) && len(sessions) == 1 {
		// a runtime with one trading session has one broker: the account keeps the name its configuration
		// gives the venue (the identity of its ledger) and trades through that session
		binding.Venue, err = sessions[0].ID, nil
		traded = markets.TradeMarkets(binding.Venue)
	}
	if err != nil {
		return nil, err
	}
	if len(traded) == 0 {
		return nil, errs.NewMsg(errs.CodeNotSupport, "account %s has no trading venue: no market of this runtime trades on %s", account, binding.Venue)
	}
	venue := &accountVenue{Account: account, VenueID: binding.Venue, Markets: traded, Paper: cfg != nil && cfg.Env == core.RunEnvDryRun}
	session := traded[0].Trade
	for _, market := range traded[1:] {
		if market.Trade != session {
			// the binding names markets of one session (config.TradeSessions mirrors exg/market); a runtime that
			// opened them differently cannot be driven by one execution account
			return nil, errs.NewMsg(errs.CodeNotSupport, "account %s trades venue %s through several sessions (markets %s and %s): one execution account drives one venue session", account, binding.Venue, traded[0].Label, market.Label)
		}
	}
	venue.Exchange, venue.Type = session.Exchange(), session.Type
	if venue.Type == "" {
		if info := venue.Exchange.Info(); info != nil {
			venue.Type = info.MarketType
		}
	}
	return venue, nil
}

// accountMarketsView is the market set of the runtime of ONE account: the same venue sessions (not owned), every
// market of the configuration kept for its data, and only the account's own markets traded by it.
func accountMarketsView(markets *exgmarket.Markets, venue *accountVenue) *exgmarket.Markets {
	view := markets.Rebind(nil, nil)
	for _, market := range view.List() {
		if venue.Trades(market) {
			market.Accounts = []string{venue.Account}
		} else {
			market.Accounts = nil
		}
	}
	return view
}

// errNotTraded is the typed refusal of an order on an instrument the account cannot trade.
func errNotTraded(format string, args ...any) error {
	return errs.NewMsg(errs.CodeNotSupport, format, args...)
}

// accountUnit is one instrument an execution account registers.
type accountUnit struct {
	SID    int32
	Market *exgmarket.MarketCtx
	Symbol *orm.Instrument
	Unit   venuepkg.BanexgInstrument
}

// accountUnits resolves the instruments one execution account registers from its declaration (sid -> canonical
// symbol, with optional explicit units) against the broker's own market table:
//
//   - an instrument is the account's when the broker lists it and one of the account's markets accepts it;
//   - its ledger descriptor is derived from the broker's metadata and the market's rule profile
//     (venue.InstrumentFromBanexgMarket). A declaration that carries explicit units is cross-checked
//     against it and used as declared (a plain descriptor); a declaration that only names the instrument takes
//     the derived, rule-bound descriptor;
//   - what the account cannot trade is refused per instrument and never blocks the others: an instrument of a
//     market the account does not trade, of a market without a broker (typed errs.CodeNotSupport), or one the
//     ledger does not support (*ledger.UnsupportedError: options, physical delivery, a settlement currency
//     other than the account's).
//
// domain is the account's settlement currency ("" = take it from the instruments, see settlementDomain).
func accountUnits(venue *accountVenue, all *exgmarket.Markets, declared map[int32]ledger.Instrument, sidMap map[int32]string, domain string) (units []accountUnit, refused map[string]error, err error) {
	refused = make(map[string]error)
	sids := make([]int32, 0, len(sidMap))
	for sid := range sidMap {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	exchange := venue.Exchange
	info := exchange.Info()
	for _, sid := range sids {
		symbol := sidMap[sid]
		market, marketErr := exchange.GetMarket(symbol)
		if marketErr != nil || market == nil {
			refused[symbol] = notTradedHere(venue, all, symbol)
			continue
		}
		ins, insErr := orm.NewInstrument(venue.VenueID, info, market)
		if insErr != nil {
			return nil, nil, insErr
		}
		if !isDerivedSID(sid) {
			// a derived instrument has no catalog SID: the runtime catalog assigns it when it syncs the markets
			ins.ID = sid
		}
		var owner *exgmarket.MarketCtx
		for _, candidate := range venue.Markets {
			if candidate.Accepts(ins.Asset, ins.Kind, ins.Inverse, ins.Quote, ins.Settle) {
				owner = candidate
				break
			}
		}
		if owner == nil {
			refused[symbol] = notTradedHere(venue, all, symbol)
			continue
		}
		unit, hasUnit := declared[sid]
		if !hasUnit {
			// a subscribed instrument without an execution declaration: data only
			units = append(units, accountUnit{SID: sid, Market: owner, Symbol: ins})
			continue
		}
		rules := withScales(venue.scales, marketRules(venue.VenueID, owner, ins, venue.positionLayer(ins)))
		if derivedUnit(unit) {
			// a bare declaration may still state the money scale the ledger's owner uses (doc/upgrading.md)
			rules.MoneyScale = unit.MoneyScale
		}
		expected, deriveErr := venuepkg.InstrumentFromBanexgMarket(unit.ID, market, settleCurrency(exchange, market), withUnderlying(exchange, market, rules))
		if deriveErr != nil {
			if errors.Is(deriveErr, ledger.ErrUnsupported) {
				refused[symbol] = deriveErr
				continue
			}
			return nil, nil, fmt.Errorf("instrument %s (SID %d): %w", symbol, sid, deriveErr)
		}
		if derivedUnit(unit) {
			unit = expected
		} else {
			if valErr := unit.Validate(); valErr != nil {
				return nil, nil, fmt.Errorf("instrument %s (SID %d): %w", symbol, sid, valErr)
			}
			if diff := hubInstrumentDiff(unit, expected); diff != "" {
				return nil, nil, fmt.Errorf("instrument %s (SID %d): declared units disagree with the venue metadata of %s: %s", symbol, sid, venue.VenueID, diff)
			}
			if unit.RuleBound() {
				if unit.Version != expected.Version {
					return nil, nil, fmt.Errorf("instrument %s (SID %d): declared rule version differs from the current rules of market %s", symbol, sid, owner.Label)
				}
				unit = expected
			}
		}
		if supportErr := ledgerSupports(unit, market, domain, venue.Paper); supportErr != nil {
			refused[symbol] = supportErr
			continue
		}
		units = append(units, accountUnit{SID: sid, Market: owner, Symbol: ins, Unit: venuepkg.BanexgInstrument{Symbol: symbol, Instrument: unit}})
	}
	return units, refused, nil
}

// derivedUnit reports whether a declaration only names the instrument: its units come from the venue.
func derivedUnit(unit ledger.Instrument) bool {
	return unit.Valuation == "" && unit.Version == "" && unit.QuantityStep.IsZero() && unit.PriceTick.IsZero()
}

// notTradedHere explains why an account cannot trade a symbol: a market without a broker, a market of another
// broker, or no market at all.
func notTradedHere(venue *accountVenue, all *exgmarket.Markets, symbol string) error {
	for _, market := range all.List() {
		if venue.Trades(market) {
			continue
		}
		exchange := market.DataExchange()
		if market.CanTrade() {
			exchange = market.Trade.Exchange()
		}
		if exchange == nil {
			continue
		}
		if listed, err := exchange.GetMarket(symbol); err != nil || listed == nil {
			continue
		}
		if !market.CanTrade() {
			return errNotTraded("market %s has no broker: %s can only be researched and backtested", market.Label, symbol)
		}
		return errNotTraded("instrument %s belongs to market %s (broker %s), which account %s (broker %s) does not trade", symbol, market.Label, market.TradeVenueID(), venue.Account, venue.VenueID)
	}
	return errNotTraded("instrument %s belongs to no market account %s trades on %s", symbol, venue.Account, venue.VenueID)
}

// ledgerSupports refuses, with the typed *ledger.UnsupportedError, an instrument the account ledger cannot
// carry. Single-leg options and bonds are carried by the account store on a real venue session and on a
// simulated (dry_run) one alike; what stays refused is physical delivery of a futures contract and an
// instrument settled in a currency other than the account's. Multi-leg orders, portfolio margin and inverse
// options are refused where they are built (InstrumentFromBanexgMarket, the order path).
func ledgerSupports(unit ledger.Instrument, market *banexg.Market, domain string, paper bool) error {
	if unit.Rules != nil && unit.Rules.Settlement().Delivery == "physical" && unit.Valuation != ledger.ValuationSpot && !unit.IsOption() {
		return &ledger.UnsupportedError{Feature: "physical delivery of a contract (the ledger settles contracts in cash)", Instrument: unit.ID}
	}
	if domain != "" && unit.SettlementCurrency != domain {
		// strategy attribution, the risk budget and the venue cash reconciliation of an account run in one
		// currency
		return &ledger.UnsupportedError{Feature: "instrument settled in " + unit.SettlementCurrency + " on an account whose settlement currency is " + domain, Instrument: unit.ID}
	}
	return nil
}

// settlementDomain is the one currency an execution account's capital, risk budget and cash reconciliation are
// expressed in: the settlement currency its instruments share, else the base currency when some of them settle
// in it (the others are refused per instrument by ledgerSupports).
func settlementDomain(units []accountUnit, base string) (string, error) {
	seen := map[string]bool{}
	for _, unit := range units {
		if unit.Unit.Instrument.ID != "" {
			seen[unit.Unit.Instrument.SettlementCurrency] = true
		}
	}
	switch {
	case len(seen) == 0:
		if base == "" {
			return "", errors.New("no instrument to settle and no base currency")
		}
		return base, nil
	case len(seen) == 1:
		for currency := range seen {
			return currency, nil
		}
	case seen[base]:
		return base, nil
	}
	currencies := make([]string, 0, len(seen))
	for currency := range seen {
		currencies = append(currencies, currency)
	}
	sort.Strings(currencies)
	return "", fmt.Errorf("the account's instruments settle in %s and none of them in base_currency %s: one execution account settles in one currency", strings.Join(currencies, ", "), base)
}

// logRefused records every instrument an account refused, once at start-up.
func logRefused(account string, refused map[string]error) {
	symbols := make([]string, 0, len(refused))
	for symbol := range refused {
		symbols = append(symbols, symbol)
	}
	sort.Strings(symbols)
	for _, symbol := range symbols {
		log.Warn("instrument is not traded by this account: its orders are refused", zap.String("account", account), zap.String("symbol", symbol), zap.Error(refused[symbol]))
	}
}

// expandShortNames rewrites the name-only declarations written short (`BTC`) to the venue symbols the account's
// markets give them, through the resolution `pairs` get everywhere else (Catalog.MarketSymbol: the market's quote,
// then prefer). The instrument ID is the symbol, so both are rewritten. A name listed by several markets of the
// account declares one instrument per market; a name no market lists stays and is refused by accountUnits.
func expandShortNames(venue *accountVenue, c *runner.Config, prefer []string) error {
	var symbols *ormCatalog.Catalog // the venue market tables alone resolve a name
	sids := slices.Sorted(maps.Keys(c.Snapshot.SIDMap))
	declared := make(map[string]bool, len(sids))
	for _, sid := range sids {
		declared[c.Snapshot.SIDMap[sid]] = true
	}
	next := derivedSIDBase
	if len(sids) > 0 && sids[0] < 0 {
		next = min(next, sids[0]-1)
	}
	for _, sid := range sids {
		name := c.Snapshot.SIDMap[sid]
		unit, hasUnit := c.Execution.Instruments[sid]
		if _, quote, _, _ := core.SplitSymbol(name); quote != "" || strings.Contains(name, ".") || hasUnit && !derivedUnit(unit) {
			continue
		}
		var found []string
		for _, market := range venue.Markets {
			symbol, err := symbols.MarketSymbol(market, name, prefer...)
			if err != nil {
				if err.Code == core.ErrInvalidSymbol && !strings.Contains(err.Short(), "ambiguous") {
					continue
				}
				return err
			}
			if !slices.Contains(found, symbol) {
				found = append(found, symbol)
			}
		}
		if len(found) == 0 || len(found) == 1 && found[0] == name {
			continue
		}
		delete(c.Snapshot.SIDMap, sid)
		delete(c.Execution.Instruments, sid)
		target := sid
		for _, symbol := range found {
			if declared[symbol] {
				continue // also written in full
			}
			declared[symbol] = true
			if target == 0 {
				target, next = next, next-1
			}
			c.Snapshot.SIDMap[target] = symbol
			if hasUnit {
				c.Execution.Instruments[target] = ledger.Instrument{ID: symbol}
			}
			target = 0
		}
	}
	return nil
}

// bindingUnits applies an account's resolved instruments to its declaration: c keeps the supported units only
// (so every later consumer registers what the account really trades) and the result lists them with their
// catalog identities.
func bindingUnits(venue *accountVenue, all *exgmarket.Markets, c *runner.Config, cfg *config.Config, scales store.MoneyScales) (symbols map[int32]*orm.Instrument, units []accountUnit, refused map[string]error, err error) {
	if err = expandShortNames(venue, c, cfg.QuoteCurrencies()); err != nil {
		return nil, nil, nil, fmt.Errorf("account %s: %w", c.AccountID, err)
	}
	resolving := *venue
	resolving.scales = scales
	units, refused, err = accountUnits(&resolving, all, c.Execution.Instruments, c.Snapshot.SIDMap, "")
	if err != nil {
		return nil, nil, nil, err
	}
	domain := c.Manifest.Currency
	if domain == "" {
		if domain, err = settlementDomain(units, cfg.BaseCurrency); err != nil {
			return nil, nil, nil, fmt.Errorf("account %s: %w", c.AccountID, err)
		}
	}
	kept := make(map[int32]ledger.Instrument, len(units))
	symbols = make(map[int32]*orm.Instrument, len(units))
	accepted := units[:0]
	for _, unit := range units {
		if unit.Unit.Instrument.ID != "" {
			if supportErr := ledgerSupports(unit.Unit.Instrument, nil, domain, venue.Paper); supportErr != nil {
				refused[unit.Unit.Symbol] = supportErr
				continue
			}
			kept[unit.SID] = unit.Unit.Instrument
		}
		if !isDerivedSID(unit.SID) {
			symbols[unit.SID] = unit.Symbol
		}
		accepted = append(accepted, unit)
	}
	c.Execution.Instruments = kept
	c.Manifest.Currency = domain
	return symbols, accepted, refused, nil
}

// resolveAccount binds one account declaration to its broker session and resolves the instruments it registers:
// c keeps the supported units, its settlement currency and (for a time-series account) its capital. cfg is the
// configuration that declares the account.
func (s *explicitEntrySession) resolveAccount(cfg *config.Config, c *runner.Config) (*accountVenue, map[int32]*orm.Instrument, map[string]error, error) {
	venue, venueErr := s.accountVenue(cfg, c.AccountID)
	if venueErr != nil {
		return nil, nil, nil, venueErr
	}
	scales, err := ledgerMoneyScales(context.Background(), c.Execution.StorePath)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("account %s: %w", c.AccountID, err)
	}
	symbols, _, refused, err := bindingUnits(venue, s.liveMarkets(), c, cfg, scales)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := completeTimeSeriesAccount(cfg, c); err != nil {
		return nil, nil, nil, err
	}
	logRefused(c.AccountID, refused)
	return venue, symbols, refused, nil
}

// bindingVenue is the broker session of a prepared binding; a binding built outside resolveAccount (an embedding
// application, a test) is resolved here from its account name.
func (s *explicitEntrySession) bindingVenue(cfg *config.Config, binding *FactorLiveBinding, account string) (*accountVenue, error) {
	if binding.venue != nil {
		return binding.venue, nil
	}
	venue, err := s.accountVenue(cfg, account)
	if err != nil {
		return nil, err
	}
	binding.venue = venue
	return venue, nil
}
