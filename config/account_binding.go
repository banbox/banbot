package config

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
)

// An execution account drives exactly one trading venue session: one ledger, one cash balance, one order stream
// and one sender lease. A trading venue session is what the markets open: a trading venue, a market type and the
// venue options of the market (TradeSessions). Which session an account trades is its binding (BindAccount): the
// account's own `venue` and `market_type` when it names them, else the only session of the markets.
//
// BindAccount is the single resolution: the live start (entry.resolveAccountVenue), the Hub registration, the
// credentials of the venue sessions (exg/market) and `tool validate-config --for live` all call it, so the static
// result and the start cannot disagree.

// ContractType is the banexg contract type a single-kind instrument filter restricts a session to ("" = none).
func ContractType(kinds []string) string {
	if len(kinds) != 1 {
		return ""
	}
	switch kinds[0] {
	case "perp":
		return banexg.MarketSwap
	case "future":
		return banexg.MarketFuture
	}
	return ""
}

// TradeSession is one trading venue session of the configured markets.
type TradeSession struct {
	// Venue is the trading venue id (the broker of the markets).
	Venue string
	// Type is the configured market type of the markets ("" = the venue's default).
	Type string
	// Labels are the markets that trade through the session, in label order.
	Labels []string
	// fingerprint tells sessions of one venue and type apart: the venue options of the market and its contract type.
	fingerprint string
}

// TypeName is Type for a message: the default type is named.
func (s TradeSession) TypeName() string {
	if s.Type == "" {
		return "default"
	}
	return s.Type
}

// TradeSessions lists the trading venue sessions the configured markets open (markets without a broker open none),
// sorted by venue, type and first label. Markets share a session when their venue, type, venue options and
// contract type are the same, as exg/market opens them.
func (c *Config) TradeSessions() []TradeSession {
	if c == nil {
		return nil
	}
	var res []TradeSession
	for _, label := range c.MarketLabels() {
		market := c.Markets[label]
		venue := market.TradeVenue()
		if venue == "" {
			continue
		}
		fingerprint := sessionFingerprint(c.VenueOptions(venue, market), ContractType(market.Kind))
		at := slices.IndexFunc(res, func(s TradeSession) bool {
			return s.Venue == venue && s.Type == market.Type && s.fingerprint == fingerprint
		})
		if at < 0 {
			res = append(res, TradeSession{Venue: venue, Type: market.Type, fingerprint: fingerprint})
			at = len(res) - 1
		}
		res[at].Labels = append(res[at].Labels, label)
	}
	sort.SliceStable(res, func(i, j int) bool {
		if res[i].Venue != res[j].Venue {
			return res[i].Venue < res[j].Venue
		}
		if res[i].Type != res[j].Type {
			return res[i].Type < res[j].Type
		}
		return res[i].Labels[0] < res[j].Labels[0]
	})
	return res
}

func sessionFingerprint(options map[string]interface{}, contract string) string {
	// encoding/json writes map keys in sorted order, so equal options give equal bytes
	raw, err := json.Marshal(options)
	if err != nil {
		raw = []byte(fmt.Sprint(options))
	}
	return contract + "|" + string(raw)
}

// AccountBinding is the trading side of one account: the venue session it trades and the markets of that session.
type AccountBinding struct {
	Account string
	Venue   string
	// Type is the configured market type of the session ("" = the venue's default).
	Type   string
	Labels []string
}

// TradesSession reports whether the account is bound to a venue session of venue and marketType: it names the
// venue, and either names no market type or the same one. An account that names no venue is not bound (paper).
func (a *AccountConfig) TradesSession(venue, marketType string) bool {
	return a != nil && a.Venue == venue && (a.MarketType == "" || a.MarketType == marketType)
}

// BindAccount resolves the venue session account trades (see the file comment). An account the configuration
// does not declare is a bare one, bound only when the markets have one session. A refusal is a typed *Issue:
//
//   - CodeAccountVenue: the account names a venue no market trades on, or names none while the markets trade on
//     several venues;
//   - CodeAccountMarketType: the market type matches no market of the venue, or the venue trades several market
//     types and the account names none;
//   - CodeAccountSession: the venue and market type are the same but the markets open several sessions (their
//     `options` differ).
func (c *Config) BindAccount(account string) (AccountBinding, *Issue) {
	declared := c.Accounts[account]
	if declared == nil {
		declared = &AccountConfig{}
	}
	venueField, typeField := "accounts."+account+".venue", "accounts."+account+".market_type"
	sessions := c.TradeSessions()
	if len(sessions) == 0 {
		return AccountBinding{}, NewIssue(CodeAccountVenue, venueField, "account %s has no trading venue: no market has a broker", account)
	}
	venues := distinct(sessions, func(s TradeSession) string { return s.Venue })
	candidates := sessions
	if declared.Venue != "" {
		candidates = slices.DeleteFunc(slices.Clone(candidates), func(s TradeSession) bool { return s.Venue != declared.Venue })
		if len(candidates) == 0 {
			return AccountBinding{}, NewIssue(CodeAccountVenue, venueField, "accounts.%s.venue: %q is not the broker of any market, trading venues of `markets`: %s", account, declared.Venue, strings.Join(venues, ", "))
		}
	}
	if declared.MarketType != "" {
		of := candidates
		candidates = slices.DeleteFunc(slices.Clone(candidates), func(s TradeSession) bool { return s.Type != declared.MarketType })
		if len(candidates) == 0 {
			return AccountBinding{}, NewIssue(CodeAccountMarketType, typeField, "accounts.%s.market_type: no market that trades on %s has market type %q, market types: %s (a market that names no `type` uses the venue default and matches no account market_type)", account, strings.Join(distinct(of, func(s TradeSession) string { return s.Venue }), ", "), declared.MarketType, joinTypes(of))
		}
	}
	if len(candidates) == 1 {
		one := candidates[0]
		return AccountBinding{Account: account, Venue: one.Venue, Type: one.Type, Labels: slices.Clone(one.Labels)}, nil
	}
	if names := distinct(candidates, func(s TradeSession) string { return s.Venue }); len(names) > 1 {
		return AccountBinding{}, NewIssue(CodeAccountVenue, venueField, "accounts.%s.venue is required: the markets trade on several venues (%s); one account drives one venue, declare an account per venue", account, strings.Join(names, ", "))
	}
	venue := candidates[0].Venue
	if types := distinct(candidates, func(s TradeSession) string { return s.TypeName() }); len(types) > 1 {
		return AccountBinding{}, NewIssue(CodeAccountMarketType, typeField, "accounts.%s.market_type is required: venue %s trades several market types (%s); one account drives one venue session, declare an account per market type", account, venue, strings.Join(types, ", "))
	}
	return AccountBinding{}, NewIssue(CodeAccountSession, typeField, "account %s trades venue %s through several sessions (markets %s): their `options` differ, one account drives one venue session", account, venue, joinLabels(candidates))
}

// distinct lists the values of key over sessions, first occurrence first.
func distinct(sessions []TradeSession, key func(TradeSession) string) []string {
	var res []string
	for _, s := range sessions {
		if value := key(s); !slices.Contains(res, value) {
			res = append(res, value)
		}
	}
	return res
}

func joinTypes(sessions []TradeSession) string {
	return strings.Join(distinct(sessions, func(s TradeSession) string { return s.TypeName() }), ", ")
}

func joinLabels(sessions []TradeSession) string {
	var labels []string
	for _, s := range sessions {
		labels = append(labels, s.Labels...)
	}
	return strings.Join(labels, ", ")
}

// BindAccounts binds every named account (BindAccount) and, when all of them resolved, reports what they leave
// out: a market with a broker that none of them trades (CodeMarketWithoutAccount) is an error when a run_policy
// runs on it, since that policy could never trade it, and a warning (data only) otherwise.
// The result lists the bindings of the accounts that resolved, in the order of accounts.
func (c *Config) BindAccounts(accounts []string) ([]AccountBinding, []Issue) {
	var bindings []AccountBinding
	var issues []Issue
	for _, name := range accounts {
		binding, issue := c.BindAccount(name)
		if issue != nil {
			issues = append(issues, *issue)
			continue
		}
		bindings = append(bindings, binding)
	}
	if len(issues) > 0 {
		return bindings, issues
	}
	for _, session := range c.TradeSessions() {
		if slices.ContainsFunc(bindings, func(b AccountBinding) bool {
			return b.Venue == session.Venue && b.Type == session.Type && slices.Equal(b.Labels, session.Labels)
		}) {
			continue
		}
		for _, label := range session.Labels {
			severity := SeverityWarning
			use := "its instruments are data only and orders on them are refused"
			if c.policyUsesMarket(label) {
				severity = SeverityError
				use = "a run_policy runs on it and could never trade it"
			}
			issues = append(issues, Issue{Code: CodeMarketWithoutAccount, Field: "markets." + label, Severity: severity,
				Message: fmt.Sprintf("no account of this run trades market %s (venue %s, market type %s): %s; bind an account to it (accounts.<name>.venue / market_type), which a run_policy without `account` then trades on", label, session.Venue, session.TypeName(), use)})
		}
	}
	return bindings, issues
}

// policyUsesMarket reports whether a run policy runs on the market label: its own `markets`, else every market.
func (c *Config) policyUsesMarket(label string) bool {
	for _, policy := range c.Policies {
		if policy != nil && slices.Contains(c.PolicyMarkets(policy), label) {
			return true
		}
	}
	return false
}

// SymbolFitsMarketType reports whether a unified symbol can belong to a session of the market type: a spot pair has
// no settle part, an inverse contract settles in its base and a linear one in anything else (usually its quote,
// but some venues quote in USD and settle in a stablecoin: BTC/USD:USDC). The other types
// (including the venue default "") take every symbol.
func SymbolFitsMarketType(symbol, marketType string) bool {
	base, _, settle, _ := core.SplitSymbol(symbol)
	switch marketType {
	case banexg.MarketSpot:
		return settle == ""
	case banexg.MarketLinear:
		return settle != "" && settle != base
	case banexg.MarketInverse:
		return settle != "" && settle == base
	}
	return true
}
