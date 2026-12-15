package config

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
	"github.com/banbox/banexg/errs"
)

// MarketConfig is one entry of `markets`. The key is a user label; the entry says where the market's data comes
// from, where its orders go, which rule profile applies and which of the venue's instruments belong to it.
//
//	markets:
//	  crypto:   {venue: binance, type: linear}            # venue = data and broker are the same
//	  cn_stock: {data: tushare}                           # no broker: research / backtest only
//	  us_stock: {data: eodhd, broker: longbridge}
//
// 一个市场：标签由用户取；说明行情来自哪里、订单发往哪里、使用哪个规则 profile、包含场所的哪些品种。
type MarketConfig struct {
	// Profile names the rule profile (calendar, lot, T+N, fee template). It defaults to the label when the label
	// is an embedded profile, and is required otherwise.
	Profile string `yaml:"profile,omitempty" mapstructure:"profile" doc:"Rule profile (trading calendar, lot, T+N, fee template); defaults to the label when the label is an embedded profile." doc_zh:"规则 profile（交易日历、手数、T+N、费用模板）；标签本身是内置 profile 时可省略"`
	// Venue is shorthand for data == broker.
	Venue string `yaml:"venue,omitempty" mapstructure:"venue" doc:"Venue id (banexg registered name); shorthand for data == broker, never together with data/broker." doc_zh:"场所 id（banexg 注册名）；行情与交易同一场所的简写，不能与 data/broker 同时写"`
	// Data is the venue klines and reference data are read from.
	Data string `yaml:"data,omitempty" mapstructure:"data" doc:"Venue klines and reference data are read from; must provide klines." doc_zh:"行情与参考数据场所，须能提供 K 线"`
	// Broker is the venue orders are sent to. Empty = the market can only be researched and backtested.
	Broker string `yaml:"broker,omitempty" mapstructure:"broker" doc:"Venue orders are sent to; empty = research and backtest only." doc_zh:"下单场所；省略 = 只能研究和回测"`

	// Type is the venue's market type (banexg: spot / margin / linear / inverse / option). Empty = the venue's
	// default. It selects the venue's instruments and is passed to the venue with every request.
	Type string `yaml:"type,omitempty" mapstructure:"type" schema:"enum=spot|margin|linear|inverse|option hint" doc:"Venue market type; empty = the venue default. It selects the venue instruments and is sent with every request." doc_zh:"场所的市场类型；省略使用场所默认值，随每个请求传给场所"`
	// Asset, Kind, Quote and Settle filter the venue's instruments; empty = no restriction.
	// Asset: crypto / stock / etf / index / future / forex / cfd / bond. Kind: spot / perp / future / option.
	Asset  []string `yaml:"asset,omitempty,flow" mapstructure:"asset" doc:"Asset class filter: crypto stock etf index future forex cfd bond; empty = no filter." doc_zh:"资产类别过滤；为空不限制"`
	Kind   []string `yaml:"kind,omitempty,flow" mapstructure:"kind" doc:"Contract form filter: spot perp future option; empty = no filter." doc_zh:"合约形态过滤：spot perp future option；为空不限制"`
	Quote  []string `yaml:"quote,omitempty,flow" mapstructure:"quote" doc:"Quote currency filter and the preference order when short symbol names expand; empty = no filter." doc_zh:"计价币过滤，同时是简写品种名展开时的计价币优先顺序"`
	Settle []string `yaml:"settle,omitempty,flow" mapstructure:"settle" doc:"Settlement currency filter; empty = no filter." doc_zh:"结算币过滤；为空不限制"`

	// MarginMode overrides margin_mode (cross | isolated) of the account for the contracts of this market. Empty =
	// the account's / the root setting. Fully paid (spot-like) instruments ignore it.
	MarginMode string `yaml:"margin_mode,omitempty" mapstructure:"margin_mode" doc:"Overrides margin_mode (cross | isolated) for the contracts of this market." doc_zh:"覆盖本市场合约的 margin_mode"`

	// Adjust is the price adjustment of the market's bars at read time: none / pre / post. Empty = pre (dynamic
	// forward adjustment: the newest bar is the raw, tradable price). Bars are always stored raw.
	Adjust string `yaml:"adjust,omitempty" mapstructure:"adjust" schema:"enum=none|pre|post hint" doc:"Price adjustment of the market bars at read time; empty = pre. Bars are always stored raw." doc_zh:"K 线读取时的复权方式；省略为 pre，库中始终存原始价"`

	// Rules are the user's own rule patches for this market: `class` for every instrument, `symbols` per
	// instrument, applied above the profile and the venue facts (see MarketRules).
	Rules *MarketRules `yaml:"rules,omitempty" mapstructure:"rules" doc:"Rule patches of this market: class for every instrument, symbols per instrument." doc_zh:"本市场的规则补丁：class 对全部品种，symbols 按品种"`

	// Options are passed to the venue's adapters on top of `venues.<id>` (proxy, fees, timeouts ...).
	Options map[string]interface{} `yaml:"options,omitempty" mapstructure:"options" doc:"Options passed to the venue adapters on top of venues.<id> (proxy, fees, timeouts ...)." doc_zh:"仅对本市场生效的场所参数，覆盖在 venues.<id> 之上"`

	// Roll configures the continuous futures of this market: how the roll table (which contract a continuous
	// instrument trades from when) is derived and when a position in a contract is closed before expiry.
	Roll *RollConfig `yaml:"roll,omitempty" mapstructure:"roll" doc:"Continuous futures roll settings of this market." doc_zh:"本市场连续合约的换月规则"`

	// Universe chooses the instruments of this market for every policy that names no pairs or universe of its
	// own (see UniverseConfig).
	Universe *UniverseConfig `yaml:"universe,omitempty" mapstructure:"universe" doc:"Instruments of this market for every policy that names no pairs or universe of its own." doc_zh:"本市场的默认品种池"`
}

// MarketKinds are the contract forms an instrument filter may name (orm.Kind*).
var MarketKinds = []string{"spot", "perp", "future", "option"}

// MarketTypes are the venue market types banexg knows.
var MarketTypes = []string{banexg.MarketSpot, banexg.MarketMargin, banexg.MarketLinear, banexg.MarketInverse, banexg.MarketOption}

// MarketAdjusts are the read-time price adjustments of a market's bars (orm.AdjMode*); empty = pre.
var MarketAdjusts = []string{"none", "pre", "post"}

// MarketAssets are the asset classes banexg knows.
var MarketAssets = []string{banexg.AssetCrypto, banexg.AssetStock, banexg.AssetETF, banexg.AssetIndex,
	banexg.AssetFuture, banexg.AssetForex, banexg.AssetCFD, banexg.AssetBond}

var marketLabelPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// DataVenue is the venue market data is read from.
func (m *MarketConfig) DataVenue() string {
	if m == nil {
		return ""
	}
	if m.Data != "" {
		return m.Data
	}
	return m.Venue
}

// TradeVenue is the venue orders are sent to; "" = research / backtest only.
func (m *MarketConfig) TradeVenue() string {
	if m == nil {
		return ""
	}
	if m.Broker != "" {
		return m.Broker
	}
	return m.Venue
}

// Clone returns an independent copy.
func (m *MarketConfig) Clone() *MarketConfig {
	if m == nil {
		return nil
	}
	return cloneConfigValue(m).(*MarketConfig)
}

// SingleMarket is the markets section of a runtime with one market whose data and trading venue are the same.
// It is a convenience for tools and tests that build a Config in code.
func SingleMarket(label, venue, marketType string) map[string]*MarketConfig {
	return map[string]*MarketConfig{label: {Venue: venue, Type: marketType}}
}

// MarketLabels lists the configured market labels in their stable (sorted) order.
func (c *Config) MarketLabels() []string {
	if c == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(c.Markets))
}

// PolicyMarkets lists the market labels a policy runs on: its own `markets`, else every configured market.
func (c *Config) PolicyMarkets(policy *RunPolicyConfig) []string {
	if policy != nil && len(policy.Markets) > 0 {
		return slices.Clone(policy.Markets)
	}
	return c.MarketLabels()
}

// TradeVenues lists the distinct trading venues of the configured markets, sorted.
func (c *Config) TradeVenues() []string {
	if c == nil {
		return nil
	}
	seen := make(map[string]bool)
	for _, market := range c.Markets {
		if venue := market.TradeVenue(); venue != "" {
			seen[venue] = true
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

// ParityCurrencies lists the currencies worth exactly one unit of the base currency: the base currency itself
// and the configured pegged tokens. Nothing else is assumed to be par, fiat or not.
func (c *Config) ParityCurrencies() []string {
	if c == nil || c.BaseCurrency == "" {
		return nil
	}
	return append([]string{c.BaseCurrency}, c.PeggedCurrencies...)
}

// QuoteCurrencies lists the currencies positions of the configured markets are priced in, as far as the
// configuration says: the base currency first, then every market's `quote` in label order.
func (c *Config) QuoteCurrencies() []string {
	if c == nil {
		return nil
	}
	var res []string
	add := func(code string) {
		if code != "" && !slices.Contains(res, code) {
			res = append(res, code)
		}
	}
	add(c.BaseCurrency)
	for _, label := range c.MarketLabels() {
		for _, code := range c.Markets[label].Quote {
			add(code)
		}
	}
	return res
}

// VenueOptions returns the options of a venue for one market: `venues.<id>` overlaid with the market's own
// `options`. The result is a fresh map.
func (c *Config) VenueOptions(venue string, market *MarketConfig) map[string]interface{} {
	res := make(map[string]interface{})
	if c != nil {
		for key, value := range c.Venues[venue] {
			res[key] = cloneConfigValue(value)
		}
	}
	if market != nil {
		for key, value := range market.Options {
			res[key] = cloneConfigValue(value)
		}
	}
	return res
}

// venueNames lists every venue banexg registers.
func venueNames() []string {
	entries := bex.Find[banexg.Venue]()
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name)
	}
	return names
}

// brokerNames lists the registered venues that can trade.
func brokerNames() []string {
	entries := bex.Find[banexg.OrderTrader]()
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name)
	}
	return names
}

func venueKnown(name string) bool {
	return bex.Supports[banexg.Venue](name)
}

// ruleProfileNames lists the embedded rule profiles.
func ruleProfileNames() []string { return profile.Profiles() }

func normalizeCodes(field string, values []string, upper bool, allowed []string) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	res := make([]string, 0, len(values))
	for _, raw := range values {
		value := strings.TrimSpace(raw)
		if upper {
			value = strings.ToUpper(value)
		} else {
			value = strings.ToLower(value)
		}
		if value == "" {
			continue
		}
		if allowed != nil && !slices.Contains(allowed, value) {
			return nil, NewIssue(CodeMarketFilterUnknown, field, "%s: unknown value %q, expected one of: %s", field, raw, strings.Join(allowed, ", "))
		}
		if !slices.Contains(res, value) {
			res = append(res, value)
		}
	}
	if len(res) == 0 {
		return nil, nil
	}
	return res, nil
}

// NormalizeMarkets validates `markets`, `venues`, `base_currency`, the venue binding of `accounts` and the
// `markets` of every policy, and fills their defaults. It only consults the banexg registry and the embedded rule
// profiles: no venue is created and nothing is read from the network.
func (c *Config) NormalizeMarkets() (res *errs.Error) {
	defer func() { res = c.scrubErr(res) }()
	if err := c.normalizeMarkets(); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	return nil
}

func (c *Config) normalizeMarkets() error {
	if c == nil {
		return fmt.Errorf("configuration is required")
	}
	if len(c.Markets) == 0 {
		return NewIssue(CodeMarketsRequired, "markets", "`markets` is required: declare at least one market, e.g. `markets: {crypto: {venue: binance, type: linear}}`")
	}
	profiles := profile.Profiles()
	for _, label := range c.MarketLabels() {
		if err := normalizeMarket(label, c.Markets[label], profiles); err != nil {
			return err
		}
	}
	for _, venue := range slices.Sorted(maps.Keys(c.Venues)) {
		if !venueKnown(venue) {
			return NewIssue(CodeVenueUnknown, "venues."+venue, "venues.%s: unknown venue, registered venues: %s", venue, strings.Join(venueNames(), ", "))
		}
	}
	if err := c.normalizeCurrencies(); err != nil {
		return err
	}
	if err := c.normalizeAccountVenues(); err != nil {
		return err
	}
	for i, policy := range c.Policies {
		if policy == nil || !policy.IsEngine(EngineTimeSeries) {
			continue
		}
		if err := c.normalizePolicyMarkets(fmt.Sprintf("run_policy[%d]", i), policy); err != nil {
			return err
		}
	}
	return c.normalizeUniverses()
}

// normalizeMarket validates one market block: venues, rule profile, type, adjustment, roll and filters.
func normalizeMarket(label string, market *MarketConfig, profiles []string) error {
	path := "markets." + label
	if !marketLabelPattern.MatchString(label) {
		return NewIssue(CodeMarketLabelInvalid, path, "%s: a market label must match %s", path, marketLabelPattern.String())
	}
	if market == nil {
		return NewIssue(CodeMarketVenueRequired, path+".venue", "%s: a venue is required (`venue`, or `data` with an optional `broker`)", path)
	}
	market.Venue, market.Data = strings.TrimSpace(market.Venue), strings.TrimSpace(market.Data)
	market.Broker, market.Profile = strings.TrimSpace(market.Broker), strings.TrimSpace(market.Profile)
	if err := checkMarketVenues(path, market); err != nil {
		return err
	}
	if market.Profile == "" {
		if !slices.Contains(profiles, label) {
			return NewIssue(CodeProfileRequired, path+".profile", "%s.profile is required: %q is not an embedded rule profile (%s)", path, label, strings.Join(profiles, ", "))
		}
		market.Profile = label
	} else if !slices.Contains(profiles, market.Profile) {
		return NewIssue(CodeProfileUnknown, path+".profile", "%s.profile: unknown rule profile %q, embedded profiles: %s", path, market.Profile, strings.Join(profiles, ", "))
	}
	class, symbols := market.Rules.Raw()
	if err := profile.ValidatePatches(path+".rules", class, symbols); err != nil {
		return err
	}
	market.Type = strings.ToLower(strings.TrimSpace(market.Type))
	if market.Type != "" && !slices.Contains(MarketTypes, market.Type) {
		return NewIssue(CodeMarketTypeUnknown, path+".type", "%s.type: unknown market type %q, expected one of: %s", path, market.Type, strings.Join(MarketTypes, ", "))
	}
	market.Adjust = strings.ToLower(strings.TrimSpace(market.Adjust))
	if market.Adjust != "" && !slices.Contains(MarketAdjusts, market.Adjust) {
		return NewIssue(CodeMarketAdjustUnknown, path+".adjust", "%s.adjust: unknown price adjustment %q, expected one of: %s", path, market.Adjust, strings.Join(MarketAdjusts, ", "))
	}
	if market.Roll != nil {
		if err := market.Roll.Normalize(path + ".roll"); err != nil {
			return err
		}
	}
	// assign only on success: a rejected filter must stay in the config, not be erased by the failed call
	assets, err := normalizeCodes(path+".asset", market.Asset, false, MarketAssets)
	if err != nil {
		return err
	}
	kinds, err := normalizeCodes(path+".kind", market.Kind, false, MarketKinds)
	if err != nil {
		return err
	}
	market.Asset, market.Kind = assets, kinds
	market.Quote, _ = normalizeCodes(path+".quote", market.Quote, true, nil)
	market.Settle, _ = normalizeCodes(path+".settle", market.Settle, true, nil)
	return nil
}

// checkMarketVenues validates the data and trading venue of a market against the banexg registry.
func checkMarketVenues(path string, market *MarketConfig) error {
	if market.Venue != "" && (market.Data != "" || market.Broker != "") {
		return NewIssue(CodeMarketVenueConflict, path+".venue", "%s: use either `venue` (data and broker are the same) or `data` with an optional `broker`, not both", path)
	}
	if market.DataVenue() == "" {
		return NewIssue(CodeMarketVenueRequired, path+".venue", "%s: a data venue is required (`venue` or `data`)", path)
	}
	dataField, brokerField := path+".data", path+".broker"
	if market.Venue != "" {
		dataField, brokerField = path+".venue", path+".venue"
	}
	data, broker := market.DataVenue(), market.TradeVenue()
	if !venueKnown(data) {
		return NewIssue(CodeVenueUnknown, dataField, "%s: unknown venue %q, registered venues: %s", dataField, data, strings.Join(venueNames(), ", "))
	}
	if !bex.Supports[banexg.OHLCVFetcher](data) {
		return NewIssue(CodeVenueNoKlines, dataField, "%s: venue %q cannot serve klines (it lacks the OHLCVFetcher capability), pick a data venue", dataField, data)
	}
	if broker == "" {
		return nil
	}
	if !venueKnown(broker) {
		return NewIssue(CodeVenueUnknown, brokerField, "%s: unknown venue %q, registered trading venues: %s", brokerField, broker, strings.Join(brokerNames(), ", "))
	}
	if !bex.Supports[banexg.OrderTrader](broker) {
		if market.Venue != "" {
			return NewIssue(CodeVenueNoTrading, brokerField, "%s: venue %q cannot trade (it lacks the OrderTrader capability); write `data: %s` to research and backtest this market, and add a `broker` to trade it", brokerField, broker, broker)
		}
		return NewIssue(CodeVenueNoTrading, brokerField, "%s: venue %q cannot trade (it lacks the OrderTrader capability), registered trading venues: %s", brokerField, broker, strings.Join(brokerNames(), ", "))
	}
	return nil
}

// normalizeCurrencies fixes the base currency and the pegged currencies. An omitted base_currency is inferred
// only when it is unambiguous: every market that declares a quote declares exactly one, they are all the same
// currency, and no market is coin-margined (type inverse: its equity is held in the settle coin, which the quote
// does not name). Anything else is a typed error instead of a silent pick of the first quote.
func (c *Config) normalizeCurrencies() error {
	c.BaseCurrency = strings.ToUpper(strings.TrimSpace(c.BaseCurrency))
	if c.BaseCurrency == "" {
		quotes := make(map[string]bool)
		for _, label := range c.MarketLabels() {
			market := c.Markets[label]
			if strings.EqualFold(strings.TrimSpace(market.Type), "inverse") {
				return NewIssue(CodeBaseCurrencyAmbiguous, "base_currency", "`base_currency` is required for the coin-margined market %q (type inverse): its positions settle in the %s coin while `quote` names the pricing currency, so write the currency stake amounts, wallets and account equity are expressed in (the settle coin, or the quote currency for a reporting view)", label, settleHint(market))
			}
			if len(market.Quote) > 1 {
				return NewIssue(CodeBaseCurrencyAmbiguous, "base_currency", "`base_currency` is required: market %q lists several quote currencies (%s) and the first is not taken silently; write the currency stake amounts, wallets and account equity are expressed in", label, strings.Join(market.Quote, ", "))
			}
			if len(market.Quote) > 0 {
				quotes[market.Quote[0]] = true
			}
		}
		if len(quotes) != 1 {
			return NewIssue(CodeBaseCurrencyRequired, "base_currency", "`base_currency` is required: the currency stake amounts, wallets and account equity are expressed in (e.g. USD, USDT, CNY)")
		}
		for quote := range quotes {
			c.BaseCurrency = quote
		}
	}
	pegged := make([]string, 0, len(c.PeggedCurrencies))
	for _, code := range c.PeggedCurrencies {
		if code = strings.ToUpper(strings.TrimSpace(code)); code != "" && code != c.BaseCurrency && !slices.Contains(pegged, code) {
			pegged = append(pegged, code)
		}
	}
	c.PeggedCurrencies = pegged
	return nil
}

// settleHint names the settle currencies of a market for an error message.
func settleHint(m *MarketConfig) string {
	if len(m.Settle) == 0 {
		return "settle"
	}
	return strings.Join(m.Settle, "/")
}

func (c *Config) normalizePolicyMarkets(path string, policy *RunPolicyConfig) error {
	if len(policy.Markets) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(policy.Markets))
	out := make([]string, 0, len(policy.Markets))
	for _, raw := range policy.Markets {
		label := strings.TrimSpace(raw)
		if c.Markets[label] == nil {
			return NewIssue(CodeMarketUnknown, path+".markets", "%s.markets: unknown market %q, configured markets: %s", path, raw, strings.Join(c.MarketLabels(), ", "))
		}
		if !seen[label] {
			seen[label] = true
			out = append(out, label)
		}
	}
	policy.Markets = out
	return nil
}

// normalizeAccountVenues binds every account to its trading venue. An account without `venue` takes the only
// trading venue of the markets, or the only venue that has a market of its `market_type`; an account without
// credentials and without `venue` otherwise stays unbound (a paper account that can trade every market in a
// backtest; a live start binds it with BindAccount). Every credential block of a bound account that is not empty
// must carry what its venue requires (CheckCredentials).
func (c *Config) normalizeAccountVenues() error {
	brokers := c.TradeVenues()
	sessions := c.TradeSessions()
	for _, name := range slices.Sorted(maps.Keys(c.Accounts)) {
		account := c.Accounts[name]
		if account == nil {
			continue
		}
		account.Venue = strings.TrimSpace(account.Venue)
		account.MarketType = strings.ToLower(strings.TrimSpace(account.MarketType))
		if account.MarketType != "" && !slices.Contains(MarketTypes, account.MarketType) {
			return NewIssue(CodeMarketTypeUnknown, "accounts."+name+".market_type", "accounts.%s.market_type: unknown market type %q, expected one of: %s", name, account.MarketType, strings.Join(MarketTypes, ", "))
		}
		if account.Venue != "" {
			if !slices.Contains(brokers, account.Venue) {
				if len(brokers) == 0 {
					return NewIssue(CodeAccountVenue, "accounts."+name+".venue", "accounts.%s.venue: %q is not the broker of any market (no market has a broker)", name, account.Venue)
				}
				return NewIssue(CodeAccountVenue, "accounts."+name+".venue", "accounts.%s.venue: %q is not the broker of any market, trading venues of `markets`: %s", name, account.Venue, strings.Join(brokers, ", "))
			}
		} else {
			typed := distinct(slices.DeleteFunc(slices.Clone(sessions), func(s TradeSession) bool { return account.MarketType == "" || s.Type != account.MarketType }), func(s TradeSession) string { return s.Venue })
			switch {
			case len(brokers) == 1:
				account.Venue = brokers[0]
			case len(typed) == 1:
				account.Venue = typed[0]
			case len(brokers) > 1 && account.HasCredentials():
				return NewIssue(CodeAccountVenue, "accounts."+name+".venue", "accounts.%s.venue is required: the markets trade on several venues (%s)", name, strings.Join(brokers, ", "))
			}
		}
		if account.Venue != "" && account.MarketType != "" && !slices.ContainsFunc(sessions, func(s TradeSession) bool { return s.Venue == account.Venue && s.Type == account.MarketType }) {
			return NewIssue(CodeAccountMarketType, "accounts."+name+".market_type", "accounts.%s.market_type: no market that trades on %s has market type %q (a market that names no `type` uses the venue default and matches no account market_type)", name, account.Venue, account.MarketType)
		}
		if err := account.checkCredentials("accounts." + name); err != nil {
			return err
		}
	}
	return nil
}

// HasCredentials reports whether the account carries any API credential.
func (a *AccountConfig) HasCredentials() bool {
	if a == nil {
		return false
	}
	return !a.Prod.Empty() || !a.Test.Empty()
}

// TradesOn reports whether the account may send orders to venue (any of its market types): it is bound to it, or
// it is unbound (paper).
func (a *AccountConfig) TradesOn(venue string) bool {
	return a != nil && (a.Venue == "" || a.Venue == venue)
}

// Secret selects the account's credentials for a venue and environment. An account bound to another venue has
// none there; the result is never nil.
func (a *AccountConfig) Secret(venue, env string) *ApiSecretConfig {
	if a == nil || (a.Venue != "" && venue != "" && a.Venue != venue) {
		return &ApiSecretConfig{}
	}
	if env == core.RunEnvTest {
		if a.Test != nil {
			return a.Test
		}
	} else if a.Prod != nil {
		return a.Prod
	}
	return &ApiSecretConfig{}
}

// IsRuleProfile reports whether name is an embedded rule profile (a market label that is one needs no `profile`).
func IsRuleProfile(name string) bool {
	return slices.Contains(ruleProfileNames(), name)
}
