package entry

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
)

// LiveRegistrationSchemaVersion is the schema of LiveRegistration (execution[].registration of validate-config).
const LiveRegistrationSchemaVersion = 1

// Statuses of LiveRegistration.
const (
	RegistrationStatusCompared       = "compared"        // a registration was read and compared with the configuration
	RegistrationStatusNoDataDir      = "no_data_dir"     // the data directory (or its execution/ folder) does not exist here: nothing to compare with
	RegistrationStatusNoRegistration = "no_registration" // the account has not been registered yet: the first start registers the configuration as it is
	RegistrationStatusUnreadable     = "unreadable"      // the declaration file exists but cannot be read
	RegistrationStatusEmbedded       = "embedded"        // an embedded account keeps its immutable baseline: changes need a new ledger
)

// Verdicts of a LiveRegistrationField.
const (
	FieldUnchanged = "unchanged"
	// FieldWillApply: the start applies the change (it needs nothing from the account's state).
	FieldWillApply = "will_apply"
	// FieldWillRefuse: the start refuses the change whatever the state is (Reason says why).
	FieldWillRefuse = "will_refuse"
	// FieldDecidedAtStart: the start checks the account's state (positions, orders, cash) and applies or refuses.
	FieldDecidedAtStart = "decided_at_start"
)

// LiveRegistration compares the declaration an account is registered with (host-declaration-v1.json of its Hub
// directory) with the one the current configuration derives, field by field, for `tool validate-config --for live`.
// The comparison is the start's own: the declaration the configuration derives is diffed against the registered one by
// diffRegistration, so a field has the rule code and the verdict the start will reach. Only what needs the venue's
// market metadata is listed in NotCompared, with the reason.
type LiveRegistration struct {
	SchemaVersion int    `json:"schema_version"`
	Status        string `json:"status"`
	Reason        string `json:"reason,omitempty"`
	// Revision is the registered revision (1 = never amended).
	Revision    int64                   `json:"revision,omitempty"`
	Fields      []LiveRegistrationField `json:"fields,omitempty"`
	NotCompared []LiveNotCompared       `json:"not_compared,omitempty"`
}

// LiveNotCompared names what the report cannot know before the start and why.
type LiveNotCompared struct {
	Field  string `json:"field"`
	Reason string `json:"reason"`
}

// LiveRegistrationField is one compared field. Code is the stable rule code of the start (hub_registration_diff.go).
type LiveRegistrationField struct {
	Field      string `json:"field"`
	Subject    string `json:"subject,omitempty"`
	Registered string `json:"registered"`
	Config     string `json:"config"`
	Verdict    string `json:"verdict"`
	Code       string `json:"code,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

var registrationNotCompared = []LiveNotCompared{
	{Field: "instrument_descriptors", Reason: "tick, step, contract size and rule profile of an instrument come from the venue's market metadata, which is loaded at start; a changed descriptor of a registered instrument is refused then as registration_instrument_changed"},
}

// inspectRegistration compares the registration of an account of the "hub" topology with its static declaration.
func inspectRegistration(spec *config.Spec, d *tsExecutionDecl, hubMode string) *LiveRegistration {
	out := &LiveRegistration{SchemaVersion: LiveRegistrationSchemaVersion, NotCompared: registrationNotCompared}
	path := ledgerStorePath(spec, d.Account)
	if spec.DataDir() == "" || path == "" {
		out.Status, out.Reason = RegistrationStatusNoDataDir, "no data directory: nothing registered can be read"
		return out
	}
	body, err := os.ReadFile(filepath.Join(filepath.Dir(path), hubHostManifestName))
	switch {
	case errors.Is(err, os.ErrNotExist):
		if _, statErr := os.Stat(filepath.Join(spec.DataDir(), "execution")); statErr != nil {
			out.Status, out.Reason = RegistrationStatusNoDataDir, "the data directory has no execution/ folder: nothing registered can be read here"
		} else {
			out.Status, out.Reason = RegistrationStatusNoRegistration, "this account is not registered yet: the first start registers the configuration as it is"
		}
		return out
	case err != nil:
		out.Status, out.Reason = RegistrationStatusUnreadable, err.Error()
		return out
	}
	var registered hubHostDeclaration
	if err := json.Unmarshal(body, &registered); err != nil || registered.Version != 1 {
		out.Status, out.Reason = RegistrationStatusUnreadable, "the declaration file is not a version 1 declaration"
		return out
	}
	out.Status, out.Revision = RegistrationStatusCompared, registered.Revision
	declared, notes := staticHubDeclaration(spec, d, registered.config())
	out.NotCompared = append(out.NotCompared, notes...)
	out.Fields = compareRegistration(registered.config(), declared, hubMode == HubModeExternal)
	return out
}

// staticHubDeclaration is the HubAccountConfig the robot would register for the account, as far as the configuration
// tells without loading the venue's markets (registerRobotHubAccount derives the same values). What only the venue
// knows is taken from the registered declaration, so it never shows as a change: the instrument descriptors and the
// rule profile of each market.
func staticHubDeclaration(spec *config.Spec, d *tsExecutionDecl, registered HubAccountConfig) (HubAccountConfig, []LiveNotCompared) {
	u := spec.View()
	var notes []LiveNotCompared
	declared := cloneRegistration(registered)
	e := d.Execution
	account := d.Account
	broker, marketType, label := registered.Exchange, "", ""
	if bound, err := bindAccount(u, account); err == nil {
		broker, marketType = bound.Venue, bound.Type
		if len(bound.Labels) > 0 {
			label = bound.Labels[0]
		}
	}
	declared.Exchange = broker
	declared.PositionMode = u.PositionModeOf(account)
	declared.AccountCapital = dnum.NewFromFloat(d.Capital)
	declared.Risk.MarginRate, declared.Risk.MaxAccountMargin, declared.Risk.MaxVirtualGross = e.MarginRate, e.MaxAccountMargin, e.MaxVirtualGross
	// strategies: one per time-series policy of the account, the account capital split by capital_weight
	declared.Capital, declared.DefaultSplit = map[ledger.StrategyID]dnum.Dec{}, false
	shares, defaulted, err := timeSeriesCapital(u, account, d.Capital)
	if err != nil {
		notes = append(notes, LiveNotCompared{Field: "capital", Reason: err.Error()})
		shares = registered.Capital
	}
	declared.DefaultSplit = defaulted
	declared.Risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{}
	var takeover ledger.StrategyID
	for _, p := range u.Policies {
		if p.Engine != config.EngineTimeSeries || !mixedLivePolicyAccount(u, p, account) {
			continue
		}
		id := p.StrategyID
		if id == "" {
			id = p.ID()
		}
		declared.Capital[ledger.StrategyID(id)] = shares[ledger.StrategyID(id)]
		declared.Risk.StrategyGrossLimits[ledger.StrategyID(id)] = e.StrategyGrossLimit
		if u.TakeOverStrat != "" && (u.TakeOverStrat == p.ID() || u.TakeOverStrat == id) {
			takeover = ledger.StrategyID(id)
		}
	}
	declared.Takeover = ""
	if core.RealEnv(u.Env) {
		declared.Takeover = takeover
	} else {
		declared.PaperCash = dnum.NewFromFloat(d.Capital)
		declared.PaperFunding = d.FundingPolicy
		fee, err := configuredTakerFee(u, broker, marketType)
		if err != nil {
			notes = append(notes, LiveNotCompared{Field: "paper_fee", Reason: err.Error()})
			fee = 0
			declared.PaperFee = registered.PaperFee
		} else {
			declared.PaperFee = dnum.NewFromFloat(fee)
		}
		declared.PaperSlippage = dnum.Zero // a time-series account declares no cost model
	}
	// instruments: matched by symbol (the derivation's instrument ID is the pair); the registered descriptor stands
	// in for an existing one, the leverage and margin mode are the configured ones for a margined instrument
	leverage, levErr := declaredAccountLeverage(u, account)
	if levErr != nil {
		notes = append(notes, LiveNotCompared{Field: "leverage", Reason: levErr.Error()})
	}
	mode, modeSet := u.ExplicitMarginMode(account, label)
	have := map[string]venue.BanexgInstrument{}
	for _, unit := range registered.Instruments {
		have[unit.Symbol] = unit
	}
	declared.Instruments = nil
	for _, unit := range d.Instruments {
		matches := registeredNamed(registered.Instruments, have, unit.ID)
		if len(matches) == 0 {
			// a new instrument: only its name is known here
			declared.Instruments = append(declared.Instruments, venue.BanexgInstrument{Symbol: unit.ID, Instrument: ledger.Instrument{ID: unit.ID}})
			continue
		}
		for _, old := range matches {
			if levErr == nil && !old.Instrument.IsSpot() {
				old.Leverage = leverage
				if modeSet {
					old.MarginMode = mode
				} else {
					old.MarginMode = ""
				}
			}
			declared.Instruments = append(declared.Instruments, old)
		}
	}
	if declared.PaperFunding == "" && !core.RealEnv(u.Env) {
		// unset: venue-rate when an instrument pays funding, else explicit-zero (completeTimeSeriesAccount); an
		// instrument that is not registered yet is not known to pay any
		declared.PaperFunding = config.FundingExplicitZero
		for _, unit := range declared.Instruments {
			if unit.Instrument.HasPerpetualFunding() {
				declared.PaperFunding = config.FundingVenueRate
			}
		}
	}
	return declared, notes
}

// compareRegistration runs the start's own diff (bind mode) and reports each change with its rule code and verdict,
// then the compared fields that did not change.
func compareRegistration(registered, declared HubAccountConfig, external bool) []LiveRegistrationField {
	plan := diffRegistration(registered, declared, registrationBind)
	var out []LiveRegistrationField
	changed := map[string]bool{}
	for _, c := range plan.Changes {
		f := LiveRegistrationField{Field: c.Field, Subject: c.Subject, Registered: c.Registered, Config: c.Declared, Verdict: c.Verdict, Code: c.Rule, Reason: c.Reason}
		if external && c.Verdict != account.VerdictRefuse {
			// another robot's Hub may hold the account: the start then decides (registration_hub_busy) what it can apply
			f.Verdict, f.Reason = FieldDecidedAtStart, "applied when a Hub binds the account at its start; refused (registration_hub_busy) while a Hub holds the account for a connected robot"
		}
		out = append(out, f)
		changed[c.Field+"\x00"+c.Subject] = true
	}
	same := func(field, subject, value string) {
		if !changed[field+"\x00"+subject] {
			out = append(out, LiveRegistrationField{Field: field, Subject: subject, Registered: value, Config: value, Verdict: FieldUnchanged})
		}
	}
	same("account_capital", "", regDec(registered.AccountCapital))
	same("margin_rate", "", regDec(registered.Risk.MarginRate))
	same("max_account_margin", "", regDec(registered.Risk.MaxAccountMargin))
	same("max_virtual_gross", "", regDec(registered.Risk.MaxVirtualGross))
	same("position_mode", "", effectivePositionMode(registered.PositionMode))
	for _, id := range slices.Sorted(maps.Keys(registered.Capital)) {
		same("capital", string(id), regDec(registered.Capital[id]))
		same("strategy_gross_limit", string(id), regDec(registered.Risk.StrategyGrossLimits[id]))
	}
	if !registered.PaperCash.IsZero() || registered.PaperFunding != "" {
		same("paper_cash", "", regDec(registered.PaperCash))
		same("paper_fee", "", regDec(registered.PaperFee))
		same("paper_slippage", "", regDec(registered.PaperSlippage))
		same("paper_funding", "", effectivePaperFunding(registered.PaperFunding))
	}
	return out
}

// registeredNamed are the registered instruments a configured name stands for: the symbol itself, or for a short
// name (`BTC`, which the start expands against the venue's market table) those with that base currency.
func registeredNamed(registered []venue.BanexgInstrument, bySymbol map[string]venue.BanexgInstrument, name string) []venue.BanexgInstrument {
	if unit, ok := bySymbol[name]; ok {
		return []venue.BanexgInstrument{unit}
	}
	var found []venue.BanexgInstrument
	for _, unit := range registered {
		if base, quote, _, _ := core.SplitSymbol(unit.Symbol); base == name && quote != "" {
			found = append(found, unit)
		}
	}
	return found
}
