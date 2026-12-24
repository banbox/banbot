package entry

import (
	"fmt"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/store"
	venuepkg "github.com/banbox/banbot/execution/venue"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

// banexgRules is how this composition root turns venue market metadata into execution instruments: the
// embedded rule profiles, the profile named by the instrument's asset class and currency
// (ormCatalog.DefaultRuleProfile). The trading calendar id is left to the caller.
func banexgRules(venue string, market *banexg.Market) venuepkg.BanexgRules {
	return venuepkg.BanexgRules{Venue: venue, Resolve: func(spec *rule.Spec) (*rule.RuleSet, error) {
		resolver, err := ormCatalog.EmbeddedRuleResolver()
		if err != nil {
			return nil, err
		}
		profile := ormCatalog.DefaultRuleProfile(&orm.Instrument{Symbol: spec.Symbol, Scope: spec.Scope, Asset: spec.Asset, Quote: spec.Quote, Settle: spec.Settle})
		if profile == "" {
			return nil, fmt.Errorf("execution: no rule profile is known for %s (asset %q)", spec.Symbol, spec.Asset)
		}
		return resolver.Resolve(profile, spec)
	}}
}

// profileRules is banexgRules with an explicit rule profile, trading calendar and instrument rule patch: the
// profile of the instrument's market when it names an embedded profile (a market labelled in code may not), else
// the default of its asset class. override is the layer above everything else (marketRuleOverride).
func profileRules(venue, profile, calendar string, override *rule.Patch) venuepkg.BanexgRules {
	return venuepkg.BanexgRules{Venue: venue, Calendar: calendar, Override: override, Resolve: func(spec *rule.Spec) (*rule.RuleSet, error) {
		resolver, err := ormCatalog.EmbeddedRuleResolver()
		if err != nil {
			return nil, err
		}
		name := profile
		if name == "" || !config.IsRuleProfile(name) {
			name = ormCatalog.DefaultRuleProfile(&orm.Instrument{Symbol: spec.Symbol, Scope: spec.Scope, Asset: spec.Asset, Quote: spec.Quote, Settle: spec.Settle})
		}
		if name == "" {
			return nil, fmt.Errorf("execution: no rule profile is known for %s (asset %q)", spec.Symbol, spec.Asset)
		}
		return resolver.Resolve(name, spec)
	}}
}

// marketRules derives an instrument's rules from the market it is traded in: the market's rule profile and the
// instrument's own trading calendar (a round-the-clock instrument keeps the account default "").
func marketRules(venue string, market *exgmarket.MarketCtx, ins *orm.Instrument, account *rule.Patch) venuepkg.BanexgRules {
	profile, calendarID := "", ""
	if market != nil {
		profile = market.Profile
	}
	if ins != nil && ins.CalendarID != calendar.FullDayID {
		calendarID = ins.CalendarID
	}
	return profileRules(venue, profile, calendarID, marketRuleOverride(market, ins, account))
}

// marketRuleOverride is the rule patch an instrument gets on top of its profile and the venue facts, in the
// precedence of the catalog (ormCatalog.Catalog.RuleSet): the market's class patch, the instrument's stored
// rule_overrides, then the market's patch for the symbol, then the account's layer (positionModeLayer: the
// position mode is a fact of the exchange account, not a choice of the instrument). nil = none. A stored patch
// that does not parse is ignored here: the catalog reports it when it resolves the instrument.
func marketRuleOverride(market *exgmarket.MarketCtx, ins *orm.Instrument, account *rule.Patch) *rule.Patch {
	if ins == nil {
		return nil
	}
	var stored *rule.Patch
	if ins.RuleOverrides != "" {
		stored, _ = profile.ParsePatch([]byte(ins.RuleOverrides))
	}
	class, own := market.RulePatches(ins.Symbol)
	return rule.MergePatches(class, stored, own, account)
}

// withScales is rules deriving instruments at the money scales of an existing ledger.
func withScales(scales store.MoneyScales, rules venuepkg.BanexgRules) venuepkg.BanexgRules {
	rules.Scales = scales
	return rules
}

// withUnderlying names the ledger instrument an option is written on: the market the venue's raw underlying
// identifier resolves to on the same exchange (its symbol is the ledger id). An underlying the venue does not
// list stays unresolved, and the option is refused with a typed unsupported error (never guessed).
func withUnderlying(exchange banexg.Venue, market *banexg.Market, rules venuepkg.BanexgRules) venuepkg.BanexgRules {
	if market == nil || !market.Option || market.Underlying == "" || exchange == nil {
		return rules
	}
	if under, err := exchange.GetMarket(market.Underlying); err == nil && under != nil && under.Symbol != "" && !under.Option {
		rules.UnderlyingID = under.Symbol
	}
	return rules
}
