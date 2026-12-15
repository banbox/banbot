package entry

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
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
// Fields that need the venue (strategy capital, paper fee/slippage, instrument descriptors, leverage) are listed in
// NotCompared: the start decides them.
type LiveRegistration struct {
	SchemaVersion int    `json:"schema_version"`
	Status        string `json:"status"`
	Reason        string `json:"reason,omitempty"`
	// Revision is the registered revision (1 = never amended).
	Revision    int64                   `json:"revision,omitempty"`
	Fields      []LiveRegistrationField `json:"fields,omitempty"`
	NotCompared []string                `json:"not_compared,omitempty"`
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

var registrationNotCompared = []string{"capital[strategy]", "paper_fee", "paper_slippage", "paper_cash", "leverage", "instrument_descriptors", "position_mode", "paper_funding"}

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
	out.Fields = compareRegistration(registered, d, hubMode == HubModeExternal)
	return out
}

// compareRegistration applies the rules of the start (diffRegistration) at the granularity the static
// configuration has: the limits, the account capital and the instrument set.
func compareRegistration(registered hubHostDeclaration, d *tsExecutionDecl, external bool) []LiveRegistrationField {
	e := d.Execution
	var out []LiveRegistrationField
	// account-level fields: a Hub that holds the account (external) refuses them while another robot is connected
	account := func(f LiveRegistrationField) {
		if f.Verdict != FieldUnchanged && external {
			f.Verdict, f.Reason = FieldDecidedAtStart, "applied when a Hub binds the account at its start; refused while a Hub holds the account with another robot connected"
		}
		out = append(out, f)
	}
	number := func(field, subject string, was, now dnum.Dec, raised, lowered string, raiseVerdict, lowerVerdict, reason string) LiveRegistrationField {
		f := LiveRegistrationField{Field: field, Subject: subject, Registered: was.String(), Config: now.String(), Verdict: FieldUnchanged}
		switch c := now.Cmp(was); {
		case c > 0:
			f.Verdict, f.Code = raiseVerdict, raised
		case c < 0:
			f.Verdict, f.Code = lowerVerdict, lowered
		}
		if f.Verdict == FieldDecidedAtStart {
			f.Reason = reason
		}
		return f
	}
	if !registered.AccountCapital.IsZero() {
		f := number("account_capital", "", registered.AccountCapital, dnum.NewFromFloat(d.Capital), RuleAccountCapitalRaised, RuleAccountCapitalLowered, FieldDecidedAtStart, FieldDecidedAtStart, "the venue's settled cash must cover a raised capital; a lowered one must be unencumbered cash")
		account(f)
	}
	// a higher margin rate is a lower limit
	mr := number("margin_rate", "", registered.Risk.MarginRate, e.MarginRate, RuleLimitLowered, RuleLimitRaised, FieldDecidedAtStart, FieldWillApply, "lowering a limit needs the account flat")
	account(mr)
	account(number("max_account_margin", "", registered.Risk.MaxAccountMargin, e.MaxAccountMargin, RuleLimitRaised, RuleLimitLowered, FieldWillApply, FieldDecidedAtStart, "lowering a limit needs the account flat"))
	account(number("max_virtual_gross", "", registered.Risk.MaxVirtualGross, e.MaxVirtualGross, RuleLimitRaised, RuleLimitLowered, FieldWillApply, FieldDecidedAtStart, "lowering a limit needs the account flat"))
	strategies := make([]string, 0, len(registered.Risk.StrategyGrossLimits))
	for id := range registered.Risk.StrategyGrossLimits {
		strategies = append(strategies, string(id))
	}
	slices.Sort(strategies)
	for _, id := range strategies {
		out = append(out, number("strategy_gross_limit", id, registered.Risk.StrategyGrossLimits[ledger.StrategyID(id)], e.StrategyGrossLimit, RuleLimitRaised, RuleLimitLowered, FieldWillApply, FieldDecidedAtStart, "lowering a limit needs the strategy flat"))
	}
	// instruments by ID
	have := map[string]bool{}
	for _, unit := range registered.Instruments {
		have[unit.Instrument.ID] = true
	}
	want := map[string]bool{}
	for _, unit := range d.Instruments {
		want[unit.ID] = true
		if !have[unit.ID] {
			out = append(out, LiveRegistrationField{Field: "instruments", Subject: unit.ID, Registered: "absent", Config: "declared", Verdict: FieldWillApply, Code: RuleInstrumentAdded})
		}
	}
	for _, unit := range registered.Instruments {
		if !want[unit.Instrument.ID] {
			out = append(out, LiveRegistrationField{Field: "instruments", Subject: unit.Instrument.ID, Registered: "registered", Config: "absent", Verdict: FieldDecidedAtStart, Code: RuleInstrumentRemoved, Reason: "removed only if no strategy holds a position or an open order in it and the declaration names the whole account"})
		}
	}
	return out
}
