package entry

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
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

// Every compared field carries the registered value, the configured value and the verdict the start will reach.
func TestLiveRegistrationReportVerdicts(t *testing.T) {
	spec := accountsSpec(t, registrationSpecBody)
	decl, _ := resolveTSExecution(spec, spec.View(), "acc")
	e := decl.Execution
	registered := hubHostDeclaration{Version: 1, Revision: 3, AccountCapital: dnum.NewFromInt(500),
		Risk:        ledger.PortfolioRisk{MarginRate: e.MarginRate, MaxAccountMargin: e.MaxAccountMargin.Mul(dnum.NewFromInt(2)), MaxVirtualGross: e.MaxVirtualGross.Div(dnum.NewFromInt(2)), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"s": e.StrategyGrossLimit}},
		Instruments: []venue.BanexgInstrument{{Instrument: ledger.Instrument{ID: decl.Instruments[0].ID}}, {Instrument: ledger.Instrument{ID: "GONE"}}}}
	path := ledgerStorePath(spec, "acc")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(registered)
	if err := os.WriteFile(filepath.Join(filepath.Dir(path), hubHostManifestName), body, 0o600); err != nil {
		t.Fatal(err)
	}
	got := inspectRegistration(spec, decl, HubModeInProcess)
	if got.Status != RegistrationStatusCompared || got.Revision != 3 || len(got.NotCompared) == 0 {
		t.Fatal(got)
	}
	verdict := map[string]LiveRegistrationField{}
	for _, f := range got.Fields {
		verdict[f.Field+"/"+f.Subject] = f
	}
	want := map[string][2]string{
		"account_capital/":       {FieldDecidedAtStart, RuleAccountCapitalRaised},
		"margin_rate/":           {FieldUnchanged, ""},
		"max_account_margin/":    {FieldDecidedAtStart, RuleLimitLowered},
		"max_virtual_gross/":     {FieldWillApply, RuleLimitRaised},
		"strategy_gross_limit/s": {FieldUnchanged, ""},
		"instruments/GONE":       {FieldDecidedAtStart, RuleInstrumentRemoved},
	}
	if len(decl.Instruments) > 1 {
		want["instruments/"+decl.Instruments[1].ID] = [2]string{FieldWillApply, RuleInstrumentAdded}
	}
	for key, w := range want {
		f, ok := verdict[key]
		if !ok || f.Verdict != w[0] || f.Code != w[1] || f.Registered == "" || f.Config == "" {
			t.Errorf("%s: %+v, want %v", key, f, w)
		}
	}
	// read-only: nothing is created or written, so it is safe while the robot runs (the account directory may even be read-only)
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
	if err := os.Chmod(filepath.Dir(path), 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(filepath.Dir(path), 0o700)
	if again := inspectRegistration(spec, decl, HubModeInProcess); again.Status != RegistrationStatusCompared || list() != before {
		t.Fatal("the report touched the data directory", again.Status)
	}
	// a Hub holding the account (external) defers the account-level changes to the start
	external := inspectRegistration(spec, decl, HubModeExternal)
	for _, f := range external.Fields {
		if f.Field == "max_virtual_gross" && (f.Verdict != FieldDecidedAtStart || !strings.Contains(f.Reason, "Hub")) {
			t.Fatal(f)
		}
	}
	// JSON shape
	raw, _ := json.Marshal(got.Fields[0])
	for _, key := range []string{`"field"`, `"registered"`, `"config"`, `"verdict"`} {
		if !strings.Contains(string(raw), key) {
			t.Fatalf("%s missing in %s", key, raw)
		}
	}
}

// An embedded account reports the limit instead of a comparison.
func TestLiveRegistrationReportEmbeddedKeepsItsBaseline(t *testing.T) {
	spec := accountsSpec(t, "env: prod\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\npairs: ['BTC/USDT:USDT']\nwallet_amounts: {USDT: 1000}\nexecution: {live_provider: test-embedded-private}\naccounts: {acc: {venue: binance}}\n")
	decl, _ := resolveTSExecution(spec, spec.View(), "acc")
	out := liveExecution(spec, spec.View(), RunPlan{Topology: TopologyEmbedded}, decl)
	if out.Registration == nil || out.Registration.Status != RegistrationStatusEmbedded {
		t.Fatal(out.Registration)
	}
}
