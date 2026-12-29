package market

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
	"github.com/banbox/banexg/errs"
	"github.com/go-viper/mapstructure/v2"
)

// Venue is one adapter session. It is created once per (venue id, options, environment) and shared by every
// market that uses the venue that way: a market that reads data from it and another that trades on it hold the
// same *Venue.
type Venue struct {
	ID string // banexg venue id
	// Key identifies the session: venue id, environment, market type, contract type and an options fingerprint.
	Key string
	// Type is the market type the session is set to ("" = the adapter's default).
	Type     string
	exchange banexg.Venue
}

// SessionIdentity is the stable, non-secret identity of the session as an account owner: "<venue id>:<env>", or
// "<venue id>/<type>:<env>" when the runtime trades on several sessions (sessions > 1) and the market type is set.
// Every writer of an account (the fenced order sender of a runtime, `tool position-mode`) derives the lease key
// of the physical account from it, so they all collide on the same lease.
func (v *Venue) SessionIdentity(env string, sessions int) (string, error) {
	if v == nil || v.ID == "" || env == "" {
		return "", errors.New("session identity requires a venue id and an environment")
	}
	if sessions > 1 && v.Type != "" {
		return v.ID + "/" + v.Type + ":" + env, nil
	}
	return v.ID + ":" + env, nil
}

// Exchange is the session's venue: the core Venue interface. Anything beyond it (orders, balances, streams ...) is a
// capability the venue may lack: resolve it with exgvenue.Capability / Require / Supports.
func (v *Venue) Exchange() banexg.Venue {
	if v == nil {
		return nil
	}
	return v.exchange
}

// MarketCtx is one configured market of a runtime: the user label, the rule profile, the venue its data comes
// from, the venue its orders go to (nil: research and backtest only), the instrument filter and the accounts
// that trade it. An instrument reaches it through the catalog: sid -> orm.Instrument -> Catalog.MarketOf.
type MarketCtx struct {
	Label   string
	Profile string
	// Type is the venue market type of the market ("" = the venue's default); see Params.
	Type string
	// Assets, Kinds, Quotes and Settles restrict the venue's instruments to the market's; empty = no restriction.
	// Quotes is also the preference order when a short name (a base currency) is expanded.
	Assets, Kinds, Quotes, Settles []string

	Data  *Venue // market data and reference data
	Trade *Venue // orders and account state; nil = no broker

	// Accounts are the account names that trade this market, sorted.
	Accounts []string

	// classRule and symbolRules are the user's rule patches (`markets.<label>.rules`), see RulePatches.
	classRule   *rule.Patch
	symbolRules map[string]*rule.Patch

	calMu     sync.RWMutex
	calendars []string
}

// SetRulePatches sets the market's own rule patches: one for every instrument and one per instrument symbol.
func (m *MarketCtx) SetRulePatches(class *rule.Patch, symbols map[string]*rule.Patch) {
	if m != nil {
		m.classRule, m.symbolRules = class, symbols
	}
}

// RulePatches returns the user's rule patches that apply to a symbol of this market: the market-wide one and
// the instrument's own (either may be nil). Both go above the profile and the venue facts, the symbol one last.
func (m *MarketCtx) RulePatches(symbol string) (class, own *rule.Patch) {
	if m == nil {
		return nil, nil
	}
	return m.classRule, m.symbolRules[symbol]
}

// DataExchange is the venue klines and reference data are read from.
func (m *MarketCtx) DataExchange() banexg.Venue {
	if m == nil {
		return nil
	}
	return m.Data.Exchange()
}

// DataVenueID is the id of the data venue.
func (m *MarketCtx) DataVenueID() string {
	if m == nil || m.Data == nil {
		return ""
	}
	return m.Data.ID
}

// TradeVenueID is the id of the trading venue, "" when the market has no broker.
func (m *MarketCtx) TradeVenueID() string {
	if m == nil || m.Trade == nil {
		return ""
	}
	return m.Trade.ID
}

// CanTrade reports whether the market has a broker.
func (m *MarketCtx) CanTrade() bool {
	return m != nil && m.Trade != nil && m.Trade.exchange != nil
}

// TradeExchange is the venue orders are sent to. A market without a broker yields a typed not-supported error.
func (m *MarketCtx) TradeExchange() (banexg.Venue, *errs.Error) {
	if m == nil {
		return nil, errs.NewMsg(errs.CodeNotSupport, "no market context: trading is not supported")
	}
	if !m.CanTrade() {
		return nil, errs.NewMsg(errs.CodeNotSupport, "market %s has no broker: it can only be researched and backtested", m.Label)
	}
	return m.Trade.exchange, nil
}

// PaperExchange is the venue whose instrument rules a simulated fill uses: the broker when there is one, else
// the data venue.
func (m *MarketCtx) PaperExchange() banexg.Venue {
	if m.CanTrade() {
		return m.Trade.exchange
	}
	return m.DataExchange()
}

// Params returns params (a copy, never nil) carrying the market's venue market type, for requests that must name
// it when the session serves more than one type.
func (m *MarketCtx) Params(params map[string]interface{}) map[string]interface{} {
	res := make(map[string]interface{}, len(params)+1)
	maps.Copy(res, params)
	if m != nil && m.Type != "" {
		if _, ok := res[banexg.ParamMarket]; !ok {
			res[banexg.ParamMarket] = m.Type
		}
	}
	return res
}

// Accepts applies the market's instrument filter on the identity fields of an instrument. An empty Kinds list
// falls back to the contract forms the venue market type (Type) can list: spot and margin list spot instruments,
// linear and inverse list perps and dated futures, option lists options; no Type = every kind.
// A linear or inverse Type also bounds the margining: the two share a venue and contract kinds, so without this an
// instrument would be claimed by whichever of the two markets comes first.
func (m *MarketCtx) Accepts(asset, kind string, inverse bool, quote, settle string) bool {
	if m == nil {
		return false
	}
	kinds := m.Kinds
	if len(kinds) == 0 {
		kinds = typeKinds(m.Type)
	}
	if len(m.Assets) > 0 && !slices.Contains(m.Assets, asset) {
		return false
	}
	if len(kinds) > 0 && !slices.Contains(kinds, kind) {
		return false
	}
	if m.Type == banexg.MarketLinear || m.Type == banexg.MarketInverse {
		if form := MarketTypeOf(kind, inverse); (form == banexg.MarketLinear || form == banexg.MarketInverse) && form != m.Type {
			return false
		}
	}
	if len(m.Quotes) > 0 && !slices.Contains(m.Quotes, quote) {
		return false
	}
	if len(m.Settles) > 0 && settle != "" && !slices.Contains(m.Settles, settle) {
		return false
	}
	return true
}

// typeKinds are the instrument kinds (orm.Kind*) a venue market type lists; nil = unrestricted.
func typeKinds(marketType string) []string {
	switch marketType {
	case banexg.MarketSpot, banexg.MarketMargin:
		return []string{"spot"}
	case banexg.MarketLinear, banexg.MarketInverse:
		return []string{"perp", "future"}
	case banexg.MarketOption:
		return []string{"option"}
	}
	return nil
}

// TradedBy reports whether account trades this market.
func (m *MarketCtx) TradedBy(account string) bool {
	return m != nil && slices.Contains(m.Accounts, account)
}

// AddCalendar records a calendar id used by the market's instruments.
func (m *MarketCtx) AddCalendar(id string) {
	if m == nil || id == "" {
		return
	}
	m.calMu.Lock()
	if !slices.Contains(m.calendars, id) {
		m.calendars = append(m.calendars, id)
		slices.Sort(m.calendars)
	}
	m.calMu.Unlock()
}

// Calendars lists the calendar ids of the market's instruments seen so far, sorted.
func (m *MarketCtx) Calendars() []string {
	if m == nil {
		return nil
	}
	m.calMu.RLock()
	defer m.calMu.RUnlock()
	return slices.Clone(m.calendars)
}

// Markets is the set of markets of one runtime, in label order, with the venue sessions they share.
type Markets struct {
	list    []*MarketCtx
	byLabel map[string]*MarketCtx
	venues  []*Venue
	owned   bool
}

// MarketOptions controls how NewMarkets creates venue sessions.
type MarketOptions struct {
	// Env is the run environment (core.RunEnv*): it selects credentials and the venue's test network. Under
	// core.RunEnvTest only the trading sessions use the test network; the data sessions read production, public
	// and without credentials.
	Env string
	// RealAccounts binds every tradable account under its own name (live trading). Otherwise the accounts of a
	// venue collapse into one paper account named config.DefAcc.
	RealAccounts bool
	NetDisable   bool
	// TradeOnly opens only the trading venue of every market and uses it as the data venue too: the markets of
	// an account owner that sends orders and reads the broker's own books (a Hub account), which needs no kline
	// source. A market without a broker is an error then.
	TradeOnly bool
	// New creates a venue session; nil = bex.New. Tests supply fakes here.
	New func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error)
}

// NewMarkets creates the market contexts of a normalized configuration (config.Config.NormalizeMarkets) and one
// venue session per (venue id, options, environment). The result owns the sessions: Close releases them.
func NewMarkets(cfg *config.Config, opts MarketOptions) (*Markets, *errs.Error) {
	if cfg == nil || len(cfg.Markets) == 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "`markets` is required")
	}
	create := opts.New
	if create == nil {
		create = bex.New
	}
	set := &Markets{byLabel: make(map[string]*MarketCtx), owned: true}
	brokers := cfg.TradeVenues()
	sessions := make(map[string]*Venue)
	open := func(label, id string, market *config.MarketConfig, data bool) (*Venue, *errs.Error) {
		env, isBroker := opts.Env, slices.Contains(brokers, id)
		if data && env == core.RunEnvTest {
			// The test environment is the trading side: klines and the instrument master are shared with every
			// other run of the store, so a test run reads them from production, through a public session that
			// holds no credentials (a separate session even when the venue also trades).
			env, isBroker = "", false
		}
		options, err := venueOptions(cfg, id, market, env, opts.RealAccounts, isBroker)
		if err != nil {
			return nil, err
		}
		key := venueKey(id, env, options)
		if venue := sessions[key]; venue != nil {
			return venue, nil
		}
		raw, err := create(id, options)
		if err != nil {
			return nil, errs.NewMsg(err.Code, "markets.%s: create venue %s: %s", label, id, err.Short())
		}
		if raw == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "markets.%s: venue %s was not created", label, id)
		}
		if opts.NetDisable {
			raw.SetNetDisable(true)
		}
		venue := &Venue{ID: id, Key: key, Type: market.Type, exchange: raw}
		sessions[key] = venue
		set.venues = append(set.venues, venue)
		return venue, nil
	}
	for _, label := range cfg.MarketLabels() {
		market := cfg.Markets[label]
		if market == nil || market.DataVenue() == "" {
			set.Close()
			return nil, errs.NewMsg(core.ErrBadConfig, "markets.%s: a data venue is required", label)
		}
		if opts.TradeOnly && market.TradeVenue() == "" {
			set.Close()
			return nil, errs.NewMsg(errs.CodeNotSupport, "markets.%s has no broker: it can only be researched and backtested", label)
		}
		ctx := &MarketCtx{
			Label: label, Profile: market.Profile, Type: market.Type,
			Assets: slices.Clone(market.Asset), Kinds: slices.Clone(market.Kind),
			Quotes: slices.Clone(market.Quote), Settles: slices.Clone(market.Settle),
		}
		if ctx.Profile == "" {
			ctx.Profile = label
		}
		rawClass, rawSymbols := market.Rules.Raw()
		classRule, symbolRules, ruleErr := profile.ParseMarketPatches("markets."+label+".rules", rawClass, rawSymbols)
		if ruleErr != nil {
			set.Close()
			return nil, errs.NewMsg(core.ErrBadConfig, "%s", ruleErr.Error())
		}
		ctx.SetRulePatches(classRule, symbolRules)
		var err *errs.Error
		tradeID := market.TradeVenue()
		if !opts.TradeOnly {
			if ctx.Data, err = open(label, market.DataVenue(), market, true); err != nil {
				set.Close()
				return nil, err
			}
			if _, ok := exgvenue.Capability[banexg.OHLCVFetcher](ctx.Data.exchange); !ok {
				set.Close()
				return nil, errs.NewMsg(errs.CodeNotSupport, "markets.%s: data venue %s cannot serve klines (OHLCVFetcher is not supported by venue %s)", label, ctx.Data.ID, ctx.Data.ID)
			}
		}
		if tradeID != "" {
			if ctx.Trade, err = open(label, tradeID, market, false); err != nil {
				set.Close()
				return nil, err
			}
			if _, ok := exgvenue.Capability[banexg.OrderTrader](ctx.Trade.exchange); !ok {
				set.Close()
				return nil, errs.NewMsg(errs.CodeNotSupport, "markets.%s: broker %s cannot trade (OrderTrader is not supported by venue %s)", label, ctx.Trade.ID, ctx.Trade.ID)
			}
			if opts.TradeOnly {
				ctx.Data = ctx.Trade
			}
		}
		ctx.Accounts = marketAccounts(cfg, tradeID, market.Type, opts.RealAccounts)
		set.list = append(set.list, ctx)
		set.byLabel[label] = ctx
	}
	return set, nil
}

// marketAccounts lists the accounts that trade a market. Live trading: the tradable accounts bound to its broker
// session (venue and market type). Otherwise the single paper account, which trades every market.
func marketAccounts(cfg *config.Config, broker, marketType string, real bool) []string {
	if !real {
		return []string{config.DefAcc}
	}
	if broker == "" {
		return nil
	}
	var names []string
	for _, name := range slices.Sorted(maps.Keys(cfg.Accounts)) {
		account := cfg.Accounts[name]
		if account != nil && !account.NoTrade && account.TradesSession(broker, marketType) {
			names = append(names, name)
		}
	}
	return names
}

// venueOptions builds the banexg options of a venue session: `venues.<id>` overlaid with the market's `options`,
// the market type, the environment, the proxy and, for a trading venue, the credentials of its accounts.
func venueOptions(cfg *config.Config, id string, market *config.MarketConfig, env string, real, isBroker bool) (map[string]interface{}, *errs.Error) {
	raw := cfg.VenueOptions(id, market)
	options := make(map[string]interface{}, len(raw)+6)
	for key, val := range raw {
		key = textx.SnakeToCamel(key)
		if key == banexg.OptFees {
			var target = make(map[string]map[string]float64)
			if err := mapstructure.Decode(val, &target); err != nil {
				return nil, errs.New(core.ErrBadConfig, err)
			}
			options[key] = target
		} else {
			options[key] = val
		}
	}
	if isBroker {
		creds := map[string]map[string]interface{}{}
		var defAcc string
		names := slices.Sorted(maps.Keys(cfg.Accounts))
		for _, name := range names {
			account := cfg.Accounts[name]
			if account == nil || !account.NoTrade || !account.TradesOn(id) {
				continue
			}
			creds[name] = account.Secret(id, env).Options()
			creds[name][banexg.OptNoTrade] = true
			defAcc = name
		}
		paper := ""
		for _, name := range names {
			account := cfg.Accounts[name]
			if account == nil || account.NoTrade || !account.TradesOn(id) {
				continue
			}
			key := name
			if !real {
				// every tradable account of a dry run or backtest is the one paper account; an account
				// named like it wins, else the first one
				if paper != "" && name != config.DefAcc {
					continue
				}
				key, paper = config.DefAcc, name
			} else if account.Venue != id || (market != nil && !account.TradesSession(id, market.Type)) {
				// live trading needs an account that names its venue (NormalizeMarkets binds it); a session
				// holds the credentials of the accounts of its own market type only
				continue
			}
			creds[key] = account.Secret(id, env).Options()
			defAcc = key
		}
		if !real && paper == "" {
			creds[config.DefAcc] = map[string]interface{}{banexg.OptApiKey: "", banexg.OptApiSecret: "", banexg.OptPassword: ""}
			defAcc = config.DefAcc
		}
		if len(creds) > 0 {
			options[banexg.OptAccCreds] = creds
			if defAcc != "" {
				options[banexg.OptAccName] = defAcc
			}
		}
	}
	if market != nil && market.Type != "" {
		options[banexg.OptMarketType] = market.Type
	}
	if market != nil {
		if contract := config.ContractType(market.Kind); contract != "" {
			options[banexg.OptContractType] = contract
		}
	}
	if env == core.RunEnvTest {
		options[banexg.OptEnv] = env
	}
	if _, ok := options[banexg.OptProxy]; !ok {
		options[banexg.OptProxy] = config.ExchangeProxyOption(raw)
	}
	return options, nil
}

// venueKey fingerprints a session: same id, environment and options = same session.
func venueKey(id, env string, options map[string]interface{}) string {
	sum := sha256.New()
	// encoding/json writes map keys in sorted order, so equal options give equal bytes
	if data, err := json.Marshal(options); err == nil {
		sum.Write(data)
	} else {
		for _, key := range slices.Sorted(maps.Keys(options)) {
			sum.Write([]byte(key))
		}
	}
	marketType, _ := options[banexg.OptMarketType].(string)
	contract, _ := options[banexg.OptContractType].(string)
	return strings.Join([]string{id, env, marketType, contract, hex.EncodeToString(sum.Sum(nil))[:12]}, "|")
}

// MarketsOf builds a market set over sessions the caller already owns: one market per exchange, labelled
// "<venue id>_<market type>" (just the venue id when it reports no type), with the exchange as both data and
// trading venue and the paper account bound. Closing the set does not close the sessions. It serves tools that
// work on one venue and tests with fake adapters.
func MarketsOf(exchanges ...banexg.Venue) *Markets {
	set := &Markets{byLabel: make(map[string]*MarketCtx)}
	for _, exchange := range exchanges {
		if exchange == nil {
			continue
		}
		id, marketType := exgvenue.VenueID(exchange), ""
		func() {
			defer func() { _ = recover() }()
			if info := exchange.Info(); info != nil {
				marketType = info.MarketType
			}
		}()
		label := id
		if marketType != "" {
			label = id + "_" + marketType
		}
		set.AddMarket(&MarketCtx{Label: label, Type: marketType, Accounts: []string{config.DefAcc}}, exchange, exchange)
	}
	return set
}

// AddMarket adds a market over existing sessions (trade may be nil). Sessions are shared with the markets
// already in the set that use the same exchange object. It is meant for composition in code; configured
// runtimes use NewMarkets.
func (s *Markets) AddMarket(ctx *MarketCtx, data, trade banexg.Venue) *MarketCtx {
	if s == nil || ctx == nil || data == nil {
		return nil
	}
	if s.byLabel == nil {
		s.byLabel = make(map[string]*MarketCtx)
	}
	ctx.Data = s.session(data, ctx.Type)
	if trade != nil {
		ctx.Trade = s.session(trade, ctx.Type)
	}
	if ctx.Profile == "" && config.IsRuleProfile(ctx.Label) {
		// like the configuration: a label that names an embedded rule profile is the profile. Otherwise the
		// market has none and the catalog derives each instrument's profile from its asset class.
		ctx.Profile = ctx.Label
	}
	if old := s.byLabel[ctx.Label]; old != nil {
		s.list = slices.DeleteFunc(s.list, func(item *MarketCtx) bool { return item == old })
	}
	s.byLabel[ctx.Label] = ctx
	s.list = append(s.list, ctx)
	slices.SortStableFunc(s.list, func(a, b *MarketCtx) int { return strings.Compare(a.Label, b.Label) })
	return ctx
}

func (s *Markets) session(exchange banexg.Venue, marketType string) *Venue {
	for _, venue := range s.venues {
		if sameSession(venue.exchange, exchange) {
			return venue
		}
	}
	id := exgvenue.VenueID(exchange)
	venue := &Venue{ID: id, Key: id + "|" + marketType, Type: marketType, exchange: exchange}
	s.venues = append(s.venues, venue)
	return venue
}

// List returns the markets in label order. The slice is shared: do not modify it.
func (s *Markets) List() []*MarketCtx {
	if s == nil {
		return nil
	}
	return s.list
}

// Len is the number of markets.
func (s *Markets) Len() int {
	if s == nil {
		return 0
	}
	return len(s.list)
}

// Get returns a market by label, nil when unknown.
func (s *Markets) Get(label string) *MarketCtx {
	if s == nil {
		return nil
	}
	return s.byLabel[label]
}

// Labels lists the market labels in order.
func (s *Markets) Labels() []string {
	if s == nil {
		return nil
	}
	labels := make([]string, 0, len(s.list))
	for _, market := range s.list {
		labels = append(labels, market.Label)
	}
	return labels
}

// Select returns the named markets in the given order; no labels = every market. An unknown label is an error.
func (s *Markets) Select(labels ...string) ([]*MarketCtx, *errs.Error) {
	if len(labels) == 0 {
		return s.List(), nil
	}
	res := make([]*MarketCtx, 0, len(labels))
	for _, label := range labels {
		market := s.Get(label)
		if market == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "unknown market %q, configured markets: %s", label, strings.Join(s.Labels(), ", "))
		}
		res = append(res, market)
	}
	return res, nil
}

// First is the first market in label order, nil for an empty set. Code that has an instrument must use the
// instrument's own market (orm.Catalog.MarketOf); First is for the remaining callers that work on "the" venue of
// a runtime, which is only well defined when the runtime has one market.
func (s *Markets) First() *MarketCtx {
	if s == nil || len(s.list) == 0 {
		return nil
	}
	return s.list[0]
}

// Sole returns the only market of the set, with an error naming the markets when there are several: for
// operations that cannot yet tell which market they act on.
func (s *Markets) Sole(operation string) (*MarketCtx, *errs.Error) {
	switch s.Len() {
	case 0:
		return nil, errs.NewMsg(core.ErrBadConfig, "%s: no market is configured", operation)
	case 1:
		return s.list[0], nil
	}
	return nil, errs.NewMsg(errs.CodeNotSupport, "%s works on one market, this runtime has %d (%s): name the market", operation, s.Len(), strings.Join(s.Labels(), ", "))
}

// Pick returns the market named by label, or the only market when label is empty. With several markets and no
// label the typed CodeNotSupport error names the labels and selector (how the caller chooses one, e.g.
// "--market <label>"); an unknown label is a CodeParamInvalid error naming the labels.
func (s *Markets) Pick(operation, label, selector string) (*MarketCtx, *errs.Error) {
	if label != "" {
		if market := s.Get(label); market != nil {
			return market, nil
		}
		return nil, errs.NewMsg(errs.CodeParamInvalid, "%s: unknown market %q, markets of this runtime: %s", operation, label, strings.Join(s.Labels(), ", "))
	}
	if s.Len() > 1 {
		return nil, errs.NewMsg(errs.CodeNotSupport, "%s works on one market, this runtime has %d (%s): select one with %s", operation, s.Len(), strings.Join(s.Labels(), ", "), selector)
	}
	return s.Sole(operation)
}

// Venues lists the distinct venue sessions of the set, in creation order.
func (s *Markets) Venues() []*Venue {
	if s == nil {
		return nil
	}
	return s.venues
}

// DataVenues lists the distinct sessions markets read data from.
func (s *Markets) DataVenues() []*Venue {
	var res []*Venue
	for _, market := range s.List() {
		if market.Data != nil && !slices.Contains(res, market.Data) {
			res = append(res, market.Data)
		}
	}
	return res
}

// TradeVenues lists the distinct sessions markets trade on.
func (s *Markets) TradeVenues() []*Venue {
	var res []*Venue
	for _, market := range s.List() {
		if market.Trade != nil && !slices.Contains(res, market.Trade) {
			res = append(res, market.Trade)
		}
	}
	return res
}

// OnVenue lists the markets that read data from or trade on venue id.
func (s *Markets) OnVenue(id string) []*MarketCtx {
	var res []*MarketCtx
	for _, market := range s.List() {
		if market.DataVenueID() == id || market.TradeVenueID() == id {
			res = append(res, market)
		}
	}
	return res
}

// AccountExchange returns the trading venue of an account: the broker of the markets the account trades. An
// account that trades several venues (the paper account of a multi-broker runtime) or none has no single venue
// and yields a typed error.
func (s *Markets) AccountExchange(account string) (banexg.Venue, *errs.Error) {
	var found *Venue
	for _, market := range s.List() {
		if !market.CanTrade() || !market.TradedBy(account) {
			continue
		}
		if found != nil && found != market.Trade {
			return nil, errs.NewMsg(errs.CodeNotSupport, "account %s trades on several venues (%s, %s): no single account venue", account, found.ID, market.Trade.ID)
		}
		found = market.Trade
	}
	if found == nil {
		return nil, errs.NewMsg(errs.CodeNotSupport, "account %s has no trading venue: no market with a broker is bound to it", account)
	}
	return found.exchange, nil
}

// AccountMarkets lists the markets account trades (a broker is bound and the account is one of the market's), in
// label order.
func (s *Markets) AccountMarkets(account string) []*MarketCtx {
	var res []*MarketCtx
	for _, market := range s.List() {
		if market.CanTrade() && market.TradedBy(account) {
			res = append(res, market)
		}
	}
	return res
}

// TradeMarkets lists the markets whose broker is venue id, in label order.
func (s *Markets) TradeMarkets(id string) []*MarketCtx {
	var res []*MarketCtx
	for _, market := range s.List() {
		if market.CanTrade() && market.Trade.ID == id {
			res = append(res, market)
		}
	}
	return res
}

// Rebind returns a copy of the set in which every market that used session old uses exchange instead (a wrapper
// installed by one runtime around a shared session). The copy does not own the sessions.
func (s *Markets) Rebind(old, exchange banexg.Venue) *Markets {
	if s == nil {
		return nil
	}
	res := &Markets{byLabel: make(map[string]*MarketCtx, len(s.list))}
	swap := make(map[*Venue]*Venue, len(s.venues))
	for _, venue := range s.venues {
		next := venue
		if old != nil && sameSession(venue.exchange, old) {
			copied := *venue
			copied.exchange = exchange
			next = &copied
		}
		swap[venue] = next
		res.venues = append(res.venues, next)
	}
	for _, market := range s.list {
		copied := &MarketCtx{
			Label: market.Label, Profile: market.Profile, Type: market.Type,
			Assets: market.Assets, Kinds: market.Kinds, Quotes: market.Quotes, Settles: market.Settles,
			Data: swap[market.Data], Accounts: slices.Clone(market.Accounts), calendars: market.Calendars(),
			classRule: market.classRule, symbolRules: market.symbolRules,
		}
		if market.Trade != nil {
			copied.Trade = swap[market.Trade]
		}
		res.list = append(res.list, copied)
		res.byLabel[copied.Label] = copied
	}
	return res
}

// Close releases the sessions the set created (NewMarkets). Sets built over existing sessions close nothing.
func (s *Markets) Close() {
	if s == nil || !s.owned {
		return
	}
	for _, venue := range s.venues {
		if venue.exchange != nil {
			_ = venue.exchange.Close()
		}
	}
	s.owned = false
}

// Refs returns the plain identities of the markets, in label order (core.State.Markets).
func (s *Markets) Refs() []core.MarketRef {
	refs := make([]core.MarketRef, 0, s.Len())
	for _, market := range s.List() {
		refs = append(refs, core.MarketRef{Label: market.Label, Profile: market.Profile,
			DataVenue: market.DataVenueID(), TradeVenue: market.TradeVenueID(), Type: market.Type})
	}
	return refs
}

// sameSession reports whether two adapters are the same session object. An adapter of a non-comparable dynamic
// type (a struct value holding a slice or map) is never the same as another: comparing it would panic.
func sameSession(a, b banexg.Venue) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if !reflect.TypeOf(a).Comparable() || !reflect.TypeOf(b).Comparable() {
		return false
	}
	return a == b
}
