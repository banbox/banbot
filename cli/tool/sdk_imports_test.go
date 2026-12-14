package tool

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/sdkset"
)

// The JSON of `tool sdk-imports --json` is a stable contract: schema_version, per-package mode and symbols. The
// golden file is what a consumer (the site allowlist) syncs from; UPDATE_GOLDEN=1 regenerates it, together with the
// snapshot of the surface (internal/sdkset/sdk_import_set.txt) a deliberate SDK change updates.
func TestSDKImportsJSONGolden(t *testing.T) {
	cmd := NewSDKImports()
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetArgs([]string{"--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	var env struct {
		Version int             `json:"version"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &env); err != nil || env.Version != 1 {
		t.Fatalf("bad envelope: %v %s", err, stdout.String())
	}
	var exp sdkset.Export
	if err := json.Unmarshal(env.Data, &exp); err != nil || exp.SchemaVersion != sdkset.SchemaVersion {
		t.Fatalf("bad export: %v", err)
	}
	// the shape a consumer relies on: restricted packages list exactly their names, whole ones many symbols
	modes := map[string]string{}
	for _, p := range exp.Packages {
		modes[p.ImportPath] = p.Mode
		if p.Mode == sdkset.ModeSymbols && len(p.Names) == 0 {
			t.Errorf("%s: symbols mode without names", p.ImportPath)
		}
	}
	for path, mode := range map[string]string{
		"github.com/banbox/banbot/strat":            sdkset.ModeSymbols,
		"github.com/banbox/banbot/strat/kit":        sdkset.ModePackage,
		"github.com/banbox/banexg":                  sdkset.ModeSymbols,
		"github.com/banbox/banexg/errs":             sdkset.ModeSymbols,
		"github.com/banbox/banexg/log":              sdkset.ModeSymbols,
		"go.uber.org/zap":                           sdkset.ModeSymbols,
		"github.com/banbox/banbot/factor/research":  sdkset.ModeSymbols,
		"github.com/banbox/banbot/core":             sdkset.ModeSymbols,
		"github.com/banbox/banbot/market/calendar":  sdkset.ModeSymbols,
		"github.com/banbox/banbot/orm":              sdkset.ModeSymbols,
		"github.com/banbox/banbot/orm/catalog":      sdkset.ModeSymbols,
		"github.com/banbox/banbot/factor/runner":    sdkset.ModeSymbols,
		"github.com/banbox/banta":                   sdkset.ModeModule,
		"gonum.org/v1/gonum/floats":                 sdkset.ModeModule,
		"gonum.org/v1/gonum/stat/distuv":            sdkset.ModeModule,
		"github.com/banbox/banbot/factor/portfolio": sdkset.ModeSymbols,
	} {
		if modes[path] != mode {
			t.Errorf("%s: mode %q, want %q", path, modes[path], mode)
		}
	}
	// the engine assembly of the factor runner and the storage types of the data model stay out of the set
	for _, p := range exp.Packages {
		for _, name := range p.Names {
			switch p.ImportPath + "." + name {
			case "github.com/banbox/banbot/factor/runner.NewLive", "github.com/banbox/banbot/factor/runner.NewPaperSink",
				"github.com/banbox/banbot/factor/runner.NewHubAccountSink", "github.com/banbox/banbot/orm/catalog.Catalog",
				"github.com/banbox/banbot/orm/ormo.Queries", "github.com/banbox/banbot/orm/fin.Store",
				"github.com/banbox/banbot/strat.Kernel", "github.com/banbox/banbot/strat.NewJob", "github.com/banbox/banbot/strat.UnregisterStrategy",
				"github.com/banbox/banbot/strat.RegisterStrategyResolver", "github.com/banbox/banexg.Venue", "github.com/banbox/banexg.NewHttpClient",
				"github.com/banbox/banexg/log.Setup", "github.com/banbox/banexg/errs.PrintErr", "go.uber.org/zap.ReplaceGlobals":
				t.Errorf("%s is engine-side and must not be exported", p.ImportPath+"."+name)
			}
		}
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, env.Data, "", "  "); err != nil {
		t.Fatal(err)
	}
	pretty.WriteByte('\n')
	const golden = "testdata/sdk_imports.golden.json"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(golden, pretty.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil || !bytes.Equal(pretty.Bytes(), want) {
		t.Fatalf("sdk-imports JSON changed (UPDATE_GOLDEN=1 regenerates): %v", err)
	}
}

func TestSDKImportsText(t *testing.T) {
	cmd := NewSDKImports()
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetArgs(nil)
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "github.com/banbox/banbot/factor/research\tsymbols\t3 names") {
		t.Fatalf("text output:\n%s", stdout.String())
	}
}
