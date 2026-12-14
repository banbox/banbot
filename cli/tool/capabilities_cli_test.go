package tool

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/cli/cmdkit"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

// TestCapabilitiesPayloadGolden pins the JSON shape of `tool capabilities`: field names, nesting, empty lists
// (never null) and the schema_version.
func TestCapabilitiesPayloadGolden(t *testing.T) {
	view := &readmodel.ProfileView{Name: "cn_stock", Description: "China A-shares", Timezone: "Asia/Shanghai",
		Sessions: []readmodel.SessionPolicy{{Kind: "default", Mode: "continuous"}},
		Capabilities: &readmodel.Capabilities{AdjFactors: true, Fundamentals: true, Maturity: "verified",
			Evidence: readmodel.Evidence{E2E: []string{"entry:TestE2EAShares"}, Rules: []string{}, Paper: []string{}}}}
	cov := &readmodel.ReferenceCoverage{
		Fundamentals: []readmodel.FinStatementCoverage{{Statement: "income", Table: "fin_income", Instruments: 2, Rows: 9, FirstPeriodEnd: 1, LastPeriodEnd: 2, LastPublishedMs: 3},
			{Statement: "valuation", Table: "fin_valuation"}},
		Membership: &readmodel.GroupCoveragePage{Total: 1, Items: []readmodel.GroupCoverage{{Group: "index:000300.SH", Intervals: 5, Current: 3, MinStartMs: 0, MaxEndMs: 9, ThroughMs: 10, SnapshotMs: 8}}},
		FXPairs:    1,
		Pairs: &readmodel.InstrumentCoveragePage{Table: "fx_rate_1d", Total: 1, Next: "v1.7",
			Items: []readmodel.InstrumentCoverage{{Sid: 7, Symbol: "USD/CNY", Rows: 3, FirstMs: 1, LastMs: 2}}},
	}
	payloads := map[string]any{
		"capabilities":          CapabilitiesPayload{SchemaVersion: 1, Profiles: []*readmodel.ProfileView{view}},
		"capabilities_coverage": CapabilitiesPayload{SchemaVersion: 1, Backend: "questdb", Profiles: []*readmodel.ProfileView{view}, Coverage: cov},
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(payloads), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "capabilities_payloads.golden.json")
	if *updateGolden {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(raw) {
		t.Fatalf("the capabilities JSON shape changed; review and run go test ./cli/tool -run TestCapabilitiesPayloadGolden -update\n%s", raw)
	}
}

// TestCapabilitiesWithoutDatabase shows the declarations need no database: every embedded profile is listed
// with its declaration and a derived maturity.
func TestCapabilitiesWithoutDatabase(t *testing.T) {
	e := runJSON(t, NewCapabilities(), []string{"--json"})
	if e.Error != nil || e.exit != "" {
		t.Fatalf("error %+v exit %q", e.Error, e.exit)
	}
	var data CapabilitiesPayload
	if err := json.Unmarshal(e.Data, &data); err != nil {
		t.Fatal(err)
	}
	if data.SchemaVersion != 1 || data.Backend != "" || data.Coverage != nil || len(data.Profiles) < 8 {
		t.Fatalf("payload = %+v", data)
	}
	for _, p := range data.Profiles {
		if p.Capabilities == nil || p.Capabilities.Maturity == "" || p.Timezone == "" || p.Description == "" {
			t.Errorf("profile %s: %+v", p.Name, p)
		}
	}
	for name, args := range map[string][]string{"statement without coverage": {"--statement", "income"}, "both pages": {"--coverage", "--statement", "income", "--fx-pairs"}} {
		if e := runJSON(t, NewCapabilities(), append(args, "--json")); e.Error == nil || e.Error.Code != "invalid_arguments" {
			t.Errorf("%s: %+v exit %q", name, e.Error, e.exit)
		}
	}
}

func TestRealDBQuestCapabilitiesCommand(t *testing.T) {
	realDBCapabilitiesCommand(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleCapabilitiesCommand(t *testing.T) {
	realDBCapabilitiesCommand(t, ormtest.RealDBPgEnv, "timescale")
}

func realDBCapabilitiesCommand(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	readmodeltest.Seed(ctx, t, st, dataDir)
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	yml := fmt.Sprintf("database:\n  url: %q\n  db_type: %s\n", os.Getenv(env), dbType)
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) CapabilitiesPayload {
		t.Helper()
		e := runJSON(t, NewCapabilities(), append(args, "--json", "--no-default", "--config", cfgPath))
		if e.Error != nil || e.exit != "" {
			t.Fatalf("%v: error %+v exit %q", args, e.Error, e.exit)
		}
		var data CapabilitiesPayload
		if err := json.Unmarshal(e.Data, &data); err != nil {
			t.Fatal(err)
		}
		return data
	}
	data := run("--coverage")
	if data.Backend != dbType || data.Coverage == nil || len(data.Coverage.Fundamentals) != 4 || data.Coverage.Membership == nil || len(data.Profiles) < 8 {
		t.Fatalf("coverage payload = %+v", data)
	}
	if data = run("--coverage", "--statement", "income", "--limit", "2"); data.Coverage.Instruments == nil || data.Coverage.Instruments.Table != "fin_income" {
		t.Fatalf("statement page = %+v", data.Coverage)
	}
	if data = run("--coverage", "--fx-pairs", "--limit", "2"); data.Coverage.Pairs == nil || data.Coverage.Pairs.Table != "fx_rate_1d" {
		t.Fatalf("pairs page = %+v", data.Coverage)
	}
	e := runJSON(t, NewCapabilities(), []string{"--json", "--no-default", "--config", cfgPath, "--coverage", "--statement", "nope"})
	if e.Error == nil || e.Error.Code != "invalid_arguments" {
		t.Fatalf("bad statement: %+v exit %q", e.Error, e.exit)
	}
}
