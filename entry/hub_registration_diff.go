package entry

import (
	"fmt"
	"slices"
	"sort"
	"strconv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
)

// The rules that decide a declaration against the registration of the account (RegistrationChange.Rule). Every rule
// has one verdict that does not need the account's state (will_apply, will_refuse), or says that the account's
// balance or positions decide it at start (decided_at_start) and what the start requires.
const (
	// RuleInstrumentAdded: an instrument joins the account's universe. Always applied (at a Hub start).
	RuleInstrumentAdded = "registration_instrument_added"
	// RuleInstrumentRemoved: the declaration (a complete one: it names every registered strategy) leaves an
	// instrument out. Applied when the account has no position, order or target in it.
	RuleInstrumentRemoved = "registration_instrument_removed"
	// RuleInstrumentChanged: the descriptor or the market of a registered instrument changed. Refused.
	RuleInstrumentChanged = "registration_instrument_changed"
	// RuleLeverageChanged: the leverage or the margin mode of an instrument changed. Applied when the account has no
	// position or order in the instrument.
	RuleLeverageChanged = "registration_leverage_changed"
	// RuleStrategyAdded: a strategy the account has not registered joins it. Applied when unassigned cash covers its capital.
	RuleStrategyAdded = "registration_strategy_added"
	// RuleCapitalRaised: a strategy's capital grows. Applied when the unassigned cash (the venue's settled cash
	// beyond the ledger's included) covers the raise.
	RuleCapitalRaised = "registration_capital_raised"
	// RuleCapitalLowered: a strategy's capital shrinks. Applied when the strategy is flat and holds the cash.
	RuleCapitalLowered = "registration_capital_lowered"
	// RuleAccountCapitalRaised: the declared account capital grows. Applied when the venue's settled cash covers it.
	RuleAccountCapitalRaised = "registration_account_capital_raised"
	// RuleAccountCapitalLowered: the declared account capital shrinks. Always applied.
	RuleAccountCapitalLowered = "registration_account_capital_lowered"
	// RuleLimitRaised: a risk limit grows (or margin_rate shrinks). Always applied.
	RuleLimitRaised = "registration_limit_raised"
	// RuleLimitLowered: a risk limit shrinks (or margin_rate grows). Applied when the strategy (strategy_gross_limit)
	// or the account (the account limits) is flat.
	RuleLimitLowered = "registration_limit_lowered"
	// RulePaperCashChanged: the paper account's cash changed. Applied when the unassigned cash covers a withdrawal.
	RulePaperCashChanged = "registration_paper_cash_changed"
	// RuleAccountSettingChanged: paper fee, paper slippage, position mode or paper funding changed. Applied when
	// the account is flat with no open order.
	RuleAccountSettingChanged = "registration_account_setting_changed"
	// RuleIdentityChanged: the broker or the takeover owner changed. Refused: they are the identity of the account.
	RuleIdentityChanged = "registration_identity_changed"
	// RulePartialDeclaration: an account-level field changed in a declaration that does not name every registered
	// strategy. Refused: only a declaration of the whole account may change what all its strategies share.
	RulePartialDeclaration = "registration_partial_declaration"
	// RuleHubBusy: a Hub that already holds the account for a robot refuses account-level changes; they are
	// decided when the Hub binds the account (restart the Hub).
	RuleHubBusy = "registration_hub_busy"
)

// registrationMode says where a declaration meets the registration.
type registrationMode int

const (
	// registrationBind: the Hub binds the account (a start). The declaration may be the whole account's.
	registrationBind registrationMode = iota
	// registrationLive: the Hub already holds the account for a robot and another registers: only strategy-level
	// changes (and nothing else that differs) are admitted.
	registrationLive
)

// registrationPlan is the outcome of comparing a declaration with the registration.
type registrationPlan struct {
	// Changes lists every field that differs, each with its verdict.
	Changes []account.RegistrationChange
	// Result is the declaration the account is registered with once the changes are applied; Declared the strategies
	// the declaration names.
	Result       HubAccountConfig
	Declared     []ledger.StrategyID
	requirements []account.RegistrationRequirement
	strategies   []account.StrategyAmendment
	policy       bool
	declaredCap  dnum.Dec
	cashChange   int
	importCash   bool
	paper        *account.PaperAmendment
}

// Refused returns the changes the rules refuse without looking at the account's state.
func (p registrationPlan) Refused() []account.RegistrationChange {
	var out []account.RegistrationChange
	for _, c := range p.Changes {
		if c.Verdict == account.VerdictRefuse {
			out = append(out, c)
		}
	}
	return out
}

// regWords renders a value for a change line.
func regDec(v dnum.Dec) string { return v.String() }

func effectivePositionMode(mode string) string {
	if mode == "" {
		return config.PositionModeOneWay
	}
	return mode
}

func effectivePaperFunding(policy string) string {
	if policy == "" {
		return config.FundingVenueRate
	}
	return policy
}

func registrationStrategies(c HubAccountConfig) []ledger.StrategyID {
	ids := make([]ledger.StrategyID, 0, len(c.Capital))
	for id := range c.Capital {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// diffRegistration compares a declaration with the registration of the account and decides every difference by
// its rule. It reads no state: what the rules leave to the account's balance or positions is a requirement for the
// amendment (registrationPlan) and verdict decided_at_start.
func diffRegistration(registered, declared HubAccountConfig, mode registrationMode) registrationPlan {
	d := &registrationDiff{reg: registered, dec: declared, mode: mode, cashChange: -1}
	d.plan.Declared = registrationStrategies(declared)
	d.complete = mode == registrationBind
	for id := range registered.Capital {
		if _, ok := declared.Capital[id]; !ok {
			d.complete = false
		}
	}
	d.result = cloneRegistration(registered)
	d.identity()
	d.instruments()
	d.strategies()
	d.accountLimits()
	d.paper()
	d.plan.Result = d.result
	d.plan.cashChange = d.cashChange
	d.plan.importCash = d.importCash
	return d.plan
}

type registrationDiff struct {
	reg, dec   HubAccountConfig
	mode       registrationMode
	complete   bool // a bind whose declaration names every registered strategy
	result     HubAccountConfig
	plan       registrationPlan
	cashChange int
	importCash bool
}

// add records a change and returns its index.
func (d *registrationDiff) add(c account.RegistrationChange) int {
	d.plan.Changes = append(d.plan.Changes, c)
	return len(d.plan.Changes) - 1
}

// accountLevel records a change of what all the strategies of the account share: a declaration that is not the
// whole account's, or arrives while a Hub holds the account for a robot, cannot change it.
func (d *registrationDiff) accountLevel(c account.RegistrationChange) int {
	switch {
	case d.mode == registrationLive:
		c.Verdict, c.Rule, c.Reason = account.VerdictRefuse, RuleHubBusy, "the Hub already holds this account for a connected robot; account-level changes are decided when the Hub binds the account (restart the Hub)"
	case !d.complete:
		c.Verdict, c.Rule, c.Reason = account.VerdictRefuse, RulePartialDeclaration, "the configuration does not name every registered strategy, so it cannot change what they share: declare the whole account"
	}
	return d.add(c)
}

func (d *registrationDiff) require(change int, kind account.RequirementKind, subject string) {
	if d.plan.Changes[change].Verdict == account.VerdictRefuse {
		return
	}
	d.plan.requirements = append(d.plan.requirements, account.RegistrationRequirement{Change: change, Kind: kind, Subject: subject})
}

func (d *registrationDiff) identity() {
	if d.reg.Exchange != d.dec.Exchange {
		d.add(account.RegistrationChange{Field: "exchange", ConfigKey: "markets", Registered: d.reg.Exchange, Declared: d.dec.Exchange, Rule: RuleIdentityChanged, Verdict: account.VerdictRefuse, Reason: "the broker is the identity of the account; use another account"})
	}
	if d.reg.Takeover != d.dec.Takeover {
		d.add(account.RegistrationChange{Field: "takeover", ConfigKey: "take_over_strat", Registered: string(d.reg.Takeover), Declared: string(d.dec.Takeover), Rule: RuleIdentityChanged, Verdict: account.VerdictRefuse, Reason: "the takeover owner of the account's existing positions is fixed at its first start"})
	}
}

func (d *registrationDiff) instruments() {
	registered := map[string]venue.BanexgInstrument{}
	for _, unit := range d.reg.Instruments {
		registered[unit.Symbol] = unit
	}
	declared := map[string]bool{}
	for _, unit := range d.dec.Instruments {
		declared[unit.Symbol] = true
		old, ok := registered[unit.Symbol]
		if !ok {
			c := account.RegistrationChange{Field: "instruments", ConfigKey: "pairs", Subject: unit.Symbol, Registered: "-", Declared: unit.Symbol, Rule: RuleInstrumentAdded, Verdict: account.VerdictApply}
			if d.mode == registrationLive {
				c.Verdict, c.Rule, c.Reason = account.VerdictRefuse, RuleHubBusy, "the Hub already holds this account for a connected robot; an instrument joins the account when the Hub binds it (restart the Hub)"
			}
			d.add(c)
			d.result.Instruments = append(d.result.Instruments, unit)
			if market, has := d.dec.Markets[unit.Symbol]; has {
				if d.result.Markets == nil {
					d.result.Markets = map[string]HubInstrumentMarket{}
				}
				d.result.Markets[unit.Symbol] = market
			}
			continue
		}
		if !sameFactorInstrument(old.Instrument, unit.Instrument) {
			reason := "the instrument's descriptor (tick, step, contract size, rules) differs from the registered one"
			if old.Instrument.MoneyScale != unit.Instrument.MoneyScale {
				reason += fmt.Sprintf(": money_scale registered %d, declared %d (a robot derives with the ledger's scales, so upgrade the robot with the Hub)", old.Instrument.MoneyScale, unit.Instrument.MoneyScale)
			}
			d.add(account.RegistrationChange{Field: "instruments", Subject: unit.Symbol, Registered: old.Instrument.ID + " v" + old.Instrument.Version, Declared: unit.Instrument.ID + " v" + unit.Instrument.Version, Rule: RuleInstrumentChanged, Verdict: account.VerdictRefuse, Reason: reason})
			continue
		}
		if d.reg.Markets[unit.Symbol] != d.dec.Markets[unit.Symbol] {
			d.add(account.RegistrationChange{Field: "market", Subject: unit.Symbol, Registered: marketLabel(d.reg.Markets[unit.Symbol]), Declared: marketLabel(d.dec.Markets[unit.Symbol]), Rule: RuleInstrumentChanged, Verdict: account.VerdictRefuse, Reason: "the market (rule profile, data venue, rule patch) of a registered instrument cannot change"})
			continue
		}
		if old.Leverage != unit.Leverage || old.MarginMode != unit.MarginMode {
			field, from, to, key := "leverage", strconv.Itoa(old.Leverage), strconv.Itoa(unit.Leverage), "leverage"
			if old.Leverage == unit.Leverage {
				field, from, to, key = "margin_mode", old.MarginMode, unit.MarginMode, "margin_mode"
			}
			change := d.accountLevel(account.RegistrationChange{Field: field, ConfigKey: key, Subject: unit.Symbol, Registered: from, Declared: to, Rule: RuleLeverageChanged, Verdict: account.VerdictAtStart, Reason: "applied when the account has no position or order in the instrument"})
			d.require(change, account.RequireInstrumentIdle, unit.Instrument.ID)
			for i := range d.result.Instruments {
				if d.result.Instruments[i].Symbol == unit.Symbol {
					d.result.Instruments[i].Leverage, d.result.Instruments[i].MarginMode = unit.Leverage, unit.MarginMode
				}
			}
		}
	}
	var removed []string
	for symbol := range registered {
		if !declared[symbol] {
			removed = append(removed, symbol)
		}
	}
	sort.Strings(removed)
	for _, symbol := range removed {
		if !d.complete {
			continue // a declaration that is not the whole account's names its own subset: the universe stays
		}
		unit := registered[symbol]
		change := d.add(account.RegistrationChange{Field: "instruments", ConfigKey: "pairs", Subject: symbol, Registered: symbol, Declared: "-", Rule: RuleInstrumentRemoved, Verdict: account.VerdictAtStart, Reason: "applied when the account has no position, order or target in the instrument"})
		d.require(change, account.RequireInstrumentIdle, unit.Instrument.ID)
		d.result.Instruments = slices.DeleteFunc(d.result.Instruments, func(u venue.BanexgInstrument) bool { return u.Symbol == symbol })
		delete(d.result.Markets, symbol)
	}
	sort.Slice(d.result.Instruments, func(i, j int) bool {
		return d.result.Instruments[i].Instrument.ID < d.result.Instruments[j].Instrument.ID
	})
}

func marketLabel(m HubInstrumentMarket) string {
	return m.Profile + "|" + m.DataVenue + "|" + m.DataType + "|" + m.Override
}

func (d *registrationDiff) strategies() {
	universeChanged := slices.ContainsFunc(d.plan.Changes, func(c account.RegistrationChange) bool {
		return c.Field == "instruments" && c.Verdict != account.VerdictRefuse
	})
	for _, id := range d.plan.Declared {
		capital, limit := d.dec.Capital[id], d.dec.Risk.StrategyGrossLimits[id]
		oldCapital, known := d.reg.Capital[id]
		if known && d.declaredWithWholeAccount(id) {
			capital = oldCapital
		}
		oldLimit := d.reg.Risk.StrategyGrossLimits[id]
		amend := account.StrategyAmendment{Strategy: id, Capital: capital, OldCapital: oldCapital, GrossLimit: limit, CapitalChange: -1}
		if universeChanged {
			amend.Instruments = d.instrumentIDs()
		}
		if !known {
			index := d.add(account.RegistrationChange{Field: "capital", ConfigKey: "wallet_amounts", Subject: string(id), Registered: "-", Declared: regDec(capital), Rule: RuleStrategyAdded, Verdict: account.VerdictAtStart, Reason: "applied when the account's unassigned cash covers the capital"})
			amend.New, amend.CapitalChange = true, index
			amend.Instruments = d.instrumentIDs()
			d.plan.policy = true
			d.result.Capital[id] = capital
			d.result.Risk.StrategyGrossLimits[id] = limit
			d.plan.strategies = append(d.plan.strategies, amend)
			d.importCash = true
			continue
		}
		changed := false
		if !capital.Equal(oldCapital) {
			changed = true
			c := account.RegistrationChange{Field: "capital", ConfigKey: "wallet_amounts", Subject: string(id), Registered: regDec(oldCapital), Declared: regDec(capital), Rule: RuleCapitalRaised, Verdict: account.VerdictAtStart, Reason: "applied when the account's unassigned cash (with the venue's settled cash) covers the raise"}
			if capital.LessThan(oldCapital) {
				c.Rule, c.Reason = RuleCapitalLowered, "applied when the strategy is flat and the removed capital is its cash"
			}
			index := d.add(c)
			amend.CapitalChange = index
			if capital.LessThan(oldCapital) {
				d.require(index, account.RequireStrategyFlat, string(id))
			}
			d.result.Capital[id] = capital
			d.importCash = true
		}
		if !limit.Equal(oldLimit) {
			changed = true
			c := account.RegistrationChange{Field: "strategy_gross_limit", ConfigKey: "strategy_gross_limit", Subject: string(id), Registered: regDec(oldLimit), Declared: regDec(limit), Rule: RuleLimitRaised, Verdict: account.VerdictApply}
			index := d.add(c)
			if limit.LessThan(oldLimit) {
				d.plan.Changes[index].Rule, d.plan.Changes[index].Verdict, d.plan.Changes[index].Reason = RuleLimitLowered, account.VerdictAtStart, "applied when the strategy is flat"
				d.require(index, account.RequireStrategyFlat, string(id))
			}
			d.result.Risk.StrategyGrossLimits[id] = limit
			d.plan.policy = true
		}
		// a strategy keeps its instrument allowlist in step with the universe it declares
		if changed || universeChanged {
			d.plan.strategies = append(d.plan.strategies, amend)
		}
	}
}

// declaredWithWholeAccount reports a strategy of an account registered before several strategies split its capital by
// default, when each of them was declared with all of it: it keeps that while no capital_weight is configured and the
// account capital is the same, so that an upgrade changes no running account. An account registered with one strategy
// is split like any other when strategies join it.
func (d *registrationDiff) declaredWithWholeAccount(id ledger.StrategyID) bool {
	if !d.dec.DefaultSplit || len(d.reg.Capital) < 2 || !d.reg.AccountCapital.IsPositive() || !d.reg.AccountCapital.Equal(d.dec.AccountCapital) {
		return false
	}
	for _, capital := range d.reg.Capital {
		if !capital.Equal(d.reg.AccountCapital) {
			return false
		}
	}
	_, registered := d.reg.Capital[id]
	return registered
}

func (d *registrationDiff) instrumentIDs() []string {
	ids := make([]string, 0, len(d.dec.Instruments))
	for _, unit := range d.dec.Instruments {
		ids = append(ids, unit.Instrument.ID)
	}
	sort.Strings(ids)
	return ids
}

func (d *registrationDiff) accountLimits() {
	type limit struct {
		field          string
		old, new       dnum.Dec
		loosenWhenMore bool
		target         *dnum.Dec
	}
	for _, l := range []limit{
		{"margin_rate", d.reg.Risk.MarginRate, d.dec.Risk.MarginRate, false, &d.result.Risk.MarginRate},
		{"max_account_margin", d.reg.Risk.MaxAccountMargin, d.dec.Risk.MaxAccountMargin, true, &d.result.Risk.MaxAccountMargin},
		{"max_virtual_gross", d.reg.Risk.MaxVirtualGross, d.dec.Risk.MaxVirtualGross, true, &d.result.Risk.MaxVirtualGross},
	} {
		if l.old.Equal(l.new) {
			continue
		}
		loosened := l.new.GreaterThan(l.old) == l.loosenWhenMore
		c := account.RegistrationChange{Field: l.field, ConfigKey: l.field, Registered: regDec(l.old), Declared: regDec(l.new), Rule: RuleLimitRaised, Verdict: account.VerdictApply}
		if !loosened {
			c.Rule, c.Verdict, c.Reason = RuleLimitLowered, account.VerdictAtStart, "applied when the account is flat with no open order"
		}
		index := d.accountLevel(c)
		if !loosened {
			d.require(index, account.RequireAccountFlat, "")
		}
		*l.target = l.new
		d.plan.policy = true
	}
	if !d.reg.AccountCapital.Equal(d.dec.AccountCapital) {
		c := account.RegistrationChange{Field: "account_capital", ConfigKey: "wallet_amounts", Registered: regDec(d.reg.AccountCapital), Declared: regDec(d.dec.AccountCapital), Rule: RuleAccountCapitalLowered, Verdict: account.VerdictApply}
		if d.dec.AccountCapital.GreaterThan(d.reg.AccountCapital) {
			c.Rule, c.Verdict, c.Reason = RuleAccountCapitalRaised, account.VerdictAtStart, "applied when the venue's settled cash covers the declared capital"
			d.plan.declaredCap = d.dec.AccountCapital
		}
		index := d.accountLevel(c)
		if c.Verdict == account.VerdictAtStart {
			d.cashChange = index
		}
		d.result.AccountCapital = d.dec.AccountCapital
		d.importCash = d.importCash || d.dec.AccountCapital.GreaterThan(d.reg.AccountCapital)
	}
}

func (d *registrationDiff) paper() {
	var amend account.PaperAmendment
	touched := false
	if !d.reg.PaperCash.Equal(d.dec.PaperCash) {
		index := d.accountLevel(account.RegistrationChange{Field: "paper_cash", ConfigKey: "wallet_amounts", Registered: regDec(d.reg.PaperCash), Declared: regDec(d.dec.PaperCash), Rule: RulePaperCashChanged, Verdict: account.VerdictAtStart, Reason: "the paper account is credited or debited the difference; a withdrawal needs that much unassigned cash"})
		amend.CashDelta = d.dec.PaperCash.Sub(d.reg.PaperCash)
		d.result.PaperCash = d.dec.PaperCash
		d.importCash, touched = true, true
		if d.cashChange < 0 {
			d.cashChange = index
		}
	}
	setting := func(field, from, to string, apply func()) {
		index := d.accountLevel(account.RegistrationChange{Field: field, Registered: from, Declared: to, Rule: RuleAccountSettingChanged, Verdict: account.VerdictAtStart, Reason: "applied when the account is flat with no open order"})
		d.require(index, account.RequireAccountFlat, "")
		apply()
	}
	if !d.reg.PaperFee.Equal(d.dec.PaperFee) {
		fee := d.dec.PaperFee
		setting("paper_fee", regDec(d.reg.PaperFee), regDec(fee), func() { amend.Fee, d.result.PaperFee, touched = &fee, fee, true })
	}
	if !d.reg.PaperSlippage.Equal(d.dec.PaperSlippage) {
		slip := d.dec.PaperSlippage
		setting("paper_slippage", regDec(d.reg.PaperSlippage), regDec(slip), func() { amend.Slippage, d.result.PaperSlippage, touched = &slip, slip, true })
	}
	if effectivePositionMode(d.reg.PositionMode) != effectivePositionMode(d.dec.PositionMode) {
		setting("position_mode", effectivePositionMode(d.reg.PositionMode), effectivePositionMode(d.dec.PositionMode), func() { d.result.PositionMode = d.dec.PositionMode })
	}
	if effectivePaperFunding(d.reg.PaperFunding) != effectivePaperFunding(d.dec.PaperFunding) {
		setting("paper_funding", effectivePaperFunding(d.reg.PaperFunding), effectivePaperFunding(d.dec.PaperFunding), func() { d.result.PaperFunding = d.dec.PaperFunding })
	}
	if touched {
		d.plan.paper = &amend
	}
}

func cloneRegistration(c HubAccountConfig) HubAccountConfig {
	c.Credential = nil
	c.Instruments = slices.Clone(c.Instruments)
	if c.Markets != nil {
		m := make(map[string]HubInstrumentMarket, len(c.Markets))
		for k, v := range c.Markets {
			m[k] = v
		}
		c.Markets = m
	}
	capital := make(map[ledger.StrategyID]dnum.Dec, len(c.Capital))
	for k, v := range c.Capital {
		capital[k] = v
	}
	c.Capital = capital
	limits := make(map[ledger.StrategyID]dnum.Dec, len(c.Risk.StrategyGrossLimits))
	for k, v := range c.Risk.StrategyGrossLimits {
		limits[k] = v
	}
	c.Risk.StrategyGrossLimits = limits
	return c
}

// registrationPolicy is the account policy of a declaration.
func registrationPolicy(key ledger.AccountKey, risk ledger.PortfolioRisk) store.AccountPolicy {
	limits := make(map[ledger.StrategyID]dnum.Dec, len(risk.StrategyGrossLimits))
	for k, v := range risk.StrategyGrossLimits {
		limits[k] = v
	}
	return store.AccountPolicy{Version: "hub-v1", Currency: key.SettlementDomain, MarginRate: risk.MarginRate, MaxAccountMargin: risk.MaxAccountMargin, MaxVirtualGross: risk.MaxVirtualGross, StrategyGrossLimits: limits}
}
