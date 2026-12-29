package config

import (
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
)

// The pairs of a time-series account. Which instruments an execution account registers, and in which currency it
// settles, is decided by the markets of the venue session it is bound to (BindAccount): a pair that belongs to a
// market of another session is never part of the account. The configuration alone cannot ask the venue which market
// lists a name, so AccountPairs attributes a name statically:
//
//   - `label@name` belongs to that market only (the explicit form; no other test is applied);
//   - otherwise the markets of the account's session that the name can belong to, judged by what the market declares
//     (`type`, `kind`, `quote`, `settle`, `asset`, the rule profile) against what the name shows (a quote and a settle
//     part: `BTC/USDT`, `BTC/USDT:USDT`; an exchange code: `AAPL.US`, `600519.SH`; a bare short name `BTC`).
//
// A name no market of the session can hold is not the account's. The live start still asks the venue per
// instrument and refuses what it does not list, so a wrong static guess can only drop a name here (write
// `label@name` to force it), never trade it on another venue.

// PairLabelSep separates the market label from the symbol in a configured pair name: `us_stock@AAPL`.
const PairLabelSep = "@"

// AccountPair is one symbol the time-series policies of an account trade and the markets of the account's session
// that can hold it.
type AccountPair struct {
	Symbol string
	Labels []string
	// Names are the configured spellings of the pair (`label@symbol` or the plain symbol), sorted.
	Names []string
}

// SplitPairName splits a configured pair name into the market label and the symbol. A name without a label, or one
// whose prefix is not a configured market, is a plain symbol (label "").
func (c *Config) SplitPairName(name string) (label, symbol string) {
	name = strings.TrimSpace(name)
	idx := strings.Index(name, PairLabelSep)
	if idx <= 0 || idx == len(name)-1 {
		return "", name
	}
	if c != nil && c.Markets[name[:idx]] != nil {
		return name[:idx], name[idx+1:]
	}
	return "", name
}

// PolicyScope is the markets of an account's session a policy runs on: its `markets` (else all) within the labels of
// the account's binding. labels == nil means the account has no resolved binding: the policy's own markets apply.
func (c *Config) PolicyScope(policy *RunPolicyConfig, labels []string) []string {
	scope := c.PolicyMarkets(policy)
	if labels == nil {
		return scope
	}
	return slices.DeleteFunc(scope, func(label string) bool { return !slices.Contains(labels, label) })
}

// PolicyPairNames are the pair names a policy trades: its own `pairs`, else (when it has no `universe`) the root
// `pairs` that every policy without names of its own reads (goods.RefreshSelection).
func (c *Config) PolicyPairNames(policy *RunPolicyConfig) []string {
	switch {
	case len(policy.Pairs) > 0:
		return policy.Pairs
	case policy.Universe == nil:
		return c.Pairs
	}
	return nil
}

// AccountPairs lists the symbols the time-series policies that trade on account name, restricted to the markets of
// the account's venue session (the same BindAccount every other consumer calls), sorted by symbol. An account whose
// binding does not resolve is reported by BindAccount itself; its pairs are then taken from every market.
func (c *Config) AccountPairs(account string) []AccountPair {
	var labels []string
	if binding, issue := c.BindAccount(account); issue == nil {
		labels = binding.Labels
	}
	found := map[string]*AccountPair{}
	policies := c.TimeSeriesPolicies()
	virtual := len(policies) == 0
	if virtual {
		// a configuration without a time-series policy: the root pairs, read in every market of the session
		policies = []*RunPolicyConfig{{}}
	}
	for _, policy := range policies {
		if !virtual {
			if accounts, err := c.PolicyAccounts(policy); err != nil || !slices.Contains(accounts, account) {
				continue
			}
		}
		scope := c.PolicyScope(policy, labels)
		for _, name := range c.PolicyPairNames(policy) {
			label, symbol := c.SplitPairName(name)
			if symbol == "" {
				continue
			}
			var holders []string
			switch {
			case len(c.Markets) == 0:
				// no markets declared (a configuration built in code): nothing to attribute the name by
			case label != "":
				if slices.Contains(scope, label) {
					holders = []string{label}
				}
			default:
				for _, candidate := range scope {
					if c.Markets[candidate].MayHold(candidate, symbol) {
						holders = append(holders, candidate)
					}
				}
			}
			if len(holders) == 0 && len(c.Markets) > 0 {
				continue
			}
			pair := found[symbol]
			if pair == nil {
				pair = &AccountPair{Symbol: symbol}
				found[symbol] = pair
			}
			if name = strings.TrimSpace(name); !slices.Contains(pair.Names, name) {
				pair.Names = append(pair.Names, name)
			}
			for _, holder := range holders {
				if !slices.Contains(pair.Labels, holder) {
					pair.Labels = append(pair.Labels, holder)
				}
			}
		}
	}
	res := make([]AccountPair, 0, len(found))
	for _, pair := range found {
		sort.Strings(pair.Labels)
		sort.Strings(pair.Names)
		res = append(res, *pair)
	}
	sort.Slice(res, func(i, j int) bool { return res[i].Symbol < res[j].Symbol })
	return res
}

// MayHold reports whether the market labelled label can list the symbol, as far as the declaration of the market and
// the shape of the name tell (see the comment at the top of this file). It never answers "no" for a name it cannot
// judge (a short name such as `BTC`, which each market expands by its own `quote`).
func (m *MarketConfig) MayHold(label, symbol string) bool {
	if m == nil {
		return false
	}
	_, quote, settle, ident := core.SplitSymbol(symbol)
	// the market type is read off the quote and settle parts: a name without them (`BTC`) says nothing about it
	if quote != "" && !SymbolFitsMarketType(symbol, m.Type) {
		return false
	}
	switch {
	case quote != "":
		if len(m.Quote) > 0 && !slices.Contains(m.Quote, quote) {
			return false
		}
		if settle != "" && len(m.Settle) > 0 && !slices.Contains(m.Settle, settle) {
			return false
		}
		if len(m.Kind) > 0 && !slices.Contains(m.Kind, symbolKind(settle, ident)) {
			return false
		}
	case strings.Contains(symbol, "."):
		// an exchange code (AAPL.US, 600519.SH): it names no quote, so a market that is defined by one (quote or settle
		// filter, a contract type) is not where it lives
		if len(m.Quote) > 0 || len(m.Settle) > 0 || m.Type == banexg.MarketLinear || m.Type == banexg.MarketInverse || m.Type == banexg.MarketOption {
			return false
		}
	}
	classes := m.assetClasses(label)
	if len(classes) == 0 {
		return true
	}
	var shown []string
	switch {
	case quote != "":
		shown = quotedAssets
	case strings.Contains(symbol, "."):
		shown = codedAssets
	default:
		return true
	}
	return slices.ContainsFunc(classes, func(class string) bool { return slices.Contains(shown, class) })
}

// Asset classes a name can show: a symbol with a quote part is a crypto, forex or cfd pair; an exchange code is a
// stock, fund, index, future, cfd or bond.
var (
	quotedAssets = []string{banexg.AssetCrypto, banexg.AssetForex, banexg.AssetCFD}
	codedAssets  = []string{banexg.AssetStock, banexg.AssetETF, banexg.AssetIndex, banexg.AssetFuture, banexg.AssetCFD, banexg.AssetBond}
)

// symbolKind is the contract form a quoted name shows (orm.Kind*): spot without a settle part, perp with one and no
// expiry, future with an expiry.
func symbolKind(settle, ident string) string {
	switch {
	case settle == "":
		return "spot"
	case ident == "":
		return "perp"
	}
	return "future"
}

// assetClasses are the asset classes the market holds: its `asset` filter, else the class of its rule profile
// (nil = unknown, any).
func (m *MarketConfig) assetClasses(label string) []string {
	if len(m.Asset) > 0 {
		return m.Asset
	}
	profile := m.Profile
	if profile == "" {
		profile = label
	}
	switch profile {
	case "crypto":
		return []string{banexg.AssetCrypto}
	case "forex":
		return []string{banexg.AssetForex}
	case "us_stock", "hk_stock", "cn_stock":
		return []string{banexg.AssetStock, banexg.AssetETF, banexg.AssetIndex}
	case "bond":
		return []string{banexg.AssetBond}
	case "cn_future", "us_future":
		return []string{banexg.AssetFuture}
	}
	return nil
}

// DeclaredSettlement is the one currency the market's own declaration fixes: its single `settle`, else its single
// `quote` (not for an inverse market, which settles in the base coin). "" = the market names none.
func (m *MarketConfig) DeclaredSettlement() string {
	switch {
	case m == nil:
		return ""
	case len(m.Settle) == 1:
		return m.Settle[0]
	case len(m.Quote) == 1 && m.Type != banexg.MarketInverse:
		return m.Quote[0]
	}
	return ""
}
