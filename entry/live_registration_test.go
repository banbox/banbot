package entry

import (
	"encoding/json"
	"github.com/banbox/banbot/execution/dnum"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/hub"
)

const registrationSpecBody = "env: prod\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\npairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']\nwallet_amounts: {USDT: 1000}\naccounts: {acc: {venue: binance}}\n"

func registrationDecl(t *testing.T) (*tsExecutionDecl, string) {
	t.Helper()
	spec := accountsSpec(t, registrationSpecBody)
	decl, issues := resolveTSExecution(spec, spec.View(), "acc")
	if decl == nil || len(issues) != 0 {
		t.Fatal(decl, issues)
	}
	return decl, ledgerStorePath(spec, "acc")
}

// validate-config says plainly when there is nothing to compare with.
func TestLiveRegistrationReportWithoutDataDirOrRegistration(t *testing.T) {
	spec := accountsSpec(t, registrationSpecBody)
	decl, _ := resolveTSExecution(spec, spec.View(), "acc")
	if got := inspectRegistration(spec, decl, HubModeInProcess); got.Status != RegistrationStatusNoDataDir || got.Reason == "" || len(got.Fields) != 0 {
		t.Fatal(got)
	}
	if err := os.MkdirAll(filepath.Join(spec.DataDir(), "execution"), 0o700); err != nil {
		t.Fatal(err)
	}
	if got := inspectRegistration(spec, decl, HubModeInProcess); got.Status != RegistrationStatusNoRegistration || got.SchemaVersion != 1 {
		t.Fatal(got)
	}
	path := ledgerStorePath(spec, "acc")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(path), hubHostManifestName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := inspectRegistration(spec, decl, HubModeInProcess); got.Status != RegistrationStatusUnreadable {
		t.Fatal(got)
	}
}

const paperRegistrationSpecBody = "env: dry_run\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\npairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']\nwallet_amounts: {USDT: 1000}\nleverage: 3\naccounts: {acc: {venue: binance, position_mode: oneway}}\nvenues: {binance: {fees: {linear: {taker: 0.001}}}}\nrun_policy:\n  - {name: Demo}\n"

// registeredFrom writes the declaration file an earlier start of spec would have registered (its static declaration
// over a perpetual-instrument skeleton) and returns it.
func registeredFrom(t *testing.T, spec *config.Spec) hubHostDeclaration {
	t.Helper()
	decl, issues := resolveTSExecution(spec, spec.View(), "acc")
	if decl == nil || len(issues) != 0 {
		t.Fatal(decl, issues)
	}
	_, base := hubConfigFixture()
	skeleton := cloneRegistration(base)
	skeleton.Instruments = nil
	for _, unit := range decl.Instruments {
		perp := base.Instruments[0]
		perp.Symbol, perp.Instrument.ID = unit.ID, unit.ID
		skeleton.Instruments = append(skeleton.Instruments, perp)
	}
	registered, _ := staticHubDeclaration(spec, decl, skeleton)
	file := newHubHostDeclaration(hub.HubAccountRegistration{}, registered, 2)
	path := ledgerStorePath(spec, "acc")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(file)
	if err := os.WriteFile(filepath.Join(filepath.Dir(path), hubHostManifestName), body, 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func fieldsOf(r *LiveRegistration) map[string]LiveRegistrationField {
	out := map[string]LiveRegistrationField{}
	for _, f := range r.Fields {
		out[f.Field+"/"+f.Subject] = f
	}
	return out
}

// The report of an unchanged configuration has no change; each edit a user makes shows up with the rule code and the
// verdict the start reaches.
func TestLiveRegistrationReportDerivesEveryConfigurableField(t *testing.T) {
	spec := accountsSpec(t, paperRegistrationSpecBody)
	registeredFrom(t, spec)
	report := func(s *config.Spec, mode string) *LiveRegistration {
		decl, issues := resolveTSExecution(s, s.View(), "acc")
		if decl == nil || len(issues) != 0 {
			t.Fatal(issues)
		}
		return inspectRegistration(s, decl, mode)
	}
	base := report(spec, HubModeInProcess)
	if base.Status != RegistrationStatusCompared || base.Revision != 2 {
		t.Fatal(base)
	}
	for _, f := range base.Fields {
		if f.Verdict != FieldUnchanged {
			t.Fatalf("the configuration the account was registered with differs from itself: %+v", f)
		}
	}
	cases := []struct {
		name    string
		edit    func(*config.Config)
		field   string // "field/subject" that must show
		rule    string
		verdict string
	}{
		{"capital raised", func(c *config.Config) { c.WalletAmounts = map[string]float64{"USDT": 1500} }, "account_capital/", RuleAccountCapitalRaised, FieldDecidedAtStart},
		{"strategy capital raised", func(c *config.Config) { c.WalletAmounts = map[string]float64{"USDT": 1500} }, "capital/Demo", RuleCapitalRaised, FieldDecidedAtStart},
		{"strategy capital lowered", func(c *config.Config) { c.WalletAmounts = map[string]float64{"USDT": 600} }, "capital/Demo", RuleCapitalLowered, FieldDecidedAtStart},
		{"leverage", func(c *config.Config) { c.Leverage = 5 }, "leverage/BTC/USDT:USDT", RuleLeverageChanged, FieldDecidedAtStart},
		{"position mode", func(c *config.Config) { c.Accounts["acc"].PositionMode = "hedge" }, "position_mode/", RuleAccountSettingChanged, FieldDecidedAtStart},
		{"instrument added", func(c *config.Config) { c.Pairs = append(c.Pairs, "SOL/USDT:USDT") }, "instruments/SOL/USDT:USDT", RuleInstrumentAdded, FieldWillApply},
		{"instrument removed", func(c *config.Config) { c.Pairs = c.Pairs[:1] }, "instruments/ETH/USDT:USDT", RuleInstrumentRemoved, FieldDecidedAtStart},
		{"paper fee", func(c *config.Config) {
			c.Venues["binance"] = map[string]interface{}{"fees": map[string]interface{}{"linear": map[string]interface{}{"taker": 0.002}}}
		}, "paper_fee/", RuleAccountSettingChanged, FieldDecidedAtStart},
		{"paper funding", func(c *config.Config) {
			if c.Execution == nil {
				c.Execution = map[string]any{}
			}
			c.Execution["funding_policy"] = "explicit-zero"
		}, "paper_funding/", RuleAccountSettingChanged, FieldDecidedAtStart},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			edited := spec.Derive(tc.edit)
			got := fieldsOf(report(edited, HubModeInProcess))
			f, ok := got[tc.field]
			if !ok || f.Code != tc.rule || f.Verdict != tc.verdict || f.Registered == "" || f.Config == "" {
				t.Fatalf("%s: %+v (all: %+v)", tc.field, f, got)
			}
			// the start's own diff of the same pair reaches the same rule and class
			decl, _ := resolveTSExecution(edited, edited.View(), "acc")
			var registered hubHostDeclaration
			body, _ := os.ReadFile(filepath.Join(filepath.Dir(ledgerStorePath(edited, "acc")), hubHostManifestName))
			_ = json.Unmarshal(body, &registered)
			declared, _ := staticHubDeclaration(edited, decl, registered.config())
			found := false
			for _, c := range diffRegistration(registered.config(), declared, registrationBind).Changes {
				if c.Field+"/"+c.Subject == tc.field {
					found = c.Rule == f.Code && c.Verdict == f.Verdict
				}
			}
			if !found {
				t.Fatal("the report and the start's diff disagree on", tc.field)
			}
		})
	}
	// an external Hub may hold the account: what would apply is decided at start
	external := fieldsOf(report(spec.Derive(func(c *config.Config) { c.Pairs = append(c.Pairs, "SOL/USDT:USDT") }), HubModeExternal))
	if f := external["instruments/SOL/USDT:USDT"]; f.Verdict != FieldDecidedAtStart || !strings.Contains(f.Reason, "registration_hub_busy") {
		t.Fatal(f)
	}
	// only what the venue knows stays out, each with its reason
	for _, n := range base.NotCompared {
		if n.Field == "" || n.Reason == "" {
			t.Fatal(n)
		}
	}
	// read-only: nothing is created or written (safe while the robot runs, even in a read-only account directory)
	list := func() string {
		var names []string
		_ = filepath.WalkDir(spec.DataDir(), func(path string, d os.DirEntry, err error) error {
			if err == nil {
				info, _ := d.Info()
				names = append(names, path+"|"+info.ModTime().String()+"|"+itoa(int(info.Size())))
			}
			return nil
		})
		return strings.Join(names, "\n")
	}
	before := list()
	dir := filepath.Dir(ledgerStorePath(spec, "acc"))
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o700)
	if again := report(spec, HubModeInProcess); again.Status != RegistrationStatusCompared || list() != before {
		t.Fatal("the report touched the data directory")
	}
	raw, _ := json.Marshal(base.Fields[0])
	for _, key := range []string{`"field"`, `"registered"`, `"config"`, `"verdict"`} {
		if !strings.Contains(string(raw), key) {
			t.Fatalf("%s missing in %s", key, raw)
		}
	}
}

// The report states plainly when there is nothing to compare with.
// An embedded account reports the limit instead of a comparison.
func TestLiveRegistrationReportEmbeddedKeepsItsBaseline(t *testing.T) {
	spec := accountsSpec(t, "env: prod\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\npairs: ['BTC/USDT:USDT']\nwallet_amounts: {USDT: 1000}\nexecution: {live_provider: test-embedded-private}\naccounts: {acc: {venue: binance}}\n")
	decl, _ := resolveTSExecution(spec, spec.View(), "acc")
	out := liveExecution(spec, spec.View(), RunPlan{Topology: TopologyEmbedded}, decl)
	if out.Registration == nil || out.Registration.Status != RegistrationStatusEmbedded {
		t.Fatal(out.Registration)
	}
}

// Identity and limits: a registered broker that differs from the configured one and a registered limit that the
// configuration changes are reported with the start's rule codes (refused / raised / lowered).
func TestLiveRegistrationReportIdentityAndLimits(t *testing.T) {
	spec := accountsSpec(t, paperRegistrationSpecBody)
	file := registeredFrom(t, spec)
	file.Exchange = "other"
	file.Risk.MaxAccountMargin = file.Risk.MaxAccountMargin.Div(dnumTwo)
	file.Risk.MaxVirtualGross = file.Risk.MaxVirtualGross.Mul(dnumTwo)
	body, _ := json.Marshal(file)
	if err := os.WriteFile(filepath.Join(filepath.Dir(ledgerStorePath(spec, "acc")), hubHostManifestName), body, 0o600); err != nil {
		t.Fatal(err)
	}
	decl, _ := resolveTSExecution(spec, spec.View(), "acc")
	got := fieldsOf(inspectRegistration(spec, decl, HubModeInProcess))
	for key, want := range map[string][2]string{
		"exchange/":           {RuleIdentityChanged, FieldWillRefuse},
		"max_account_margin/": {RuleLimitRaised, FieldWillApply},
		"max_virtual_gross/":  {RuleLimitLowered, FieldDecidedAtStart},
	} {
		if f := got[key]; f.Code != want[0] || f.Verdict != want[1] {
			t.Errorf("%s: %+v, want %v", key, f, want)
		}
	}
}

var dnumTwo = dnum.NewFromInt(2)

// The registration report of a spot account takes the fully paid values of the derivation (margin_rate 1, limits
// within the capital) whatever the root `leverage` and the shared `execution` caps say, so a start that registers
// the account that way shows no change in them.
func TestLiveRegistrationDeclaresFullyPaidRiskForSpotAccount(t *testing.T) {
	spec := accountsSpec(t, "env: dry_run\nmarkets: {spot: {venue: binance, type: spot}}\nbase_currency: USDT\npairs: ['BTC/USDT']\nwallet_amounts: {USDT: 1000}\nleverage: 3\n"+
		"accounts: {acc: {venue: binance, market_type: spot}}\nexecution: {margin_rate: '0.1', max_virtual_gross: '9000'}\nrun_policy:\n  - {name: Demo}\n")
	decl, issues := resolveTSExecution(spec, spec.View(), "acc")
	if decl == nil || len(issues) != 0 || !decl.FullyPaid {
		t.Fatal(decl, issues)
	}
	declared, _ := staticHubDeclaration(spec, decl, HubAccountConfig{})
	if declared.Risk.MarginRate.String() != "1" || declared.Risk.MaxVirtualGross.String() != "1000" || declared.Risk.MaxAccountMargin.String() != "1000" {
		t.Fatalf("declared risk of the spot account: %+v", declared.Risk)
	}
}
