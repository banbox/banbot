package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/banbox/banbot/internal/testenv/factorfx"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/runner"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

// realTempDir is t.TempDir with symlinks resolved (see factorfx.RealTempDir).
func realTempDir(t *testing.T) string { return factorfx.RealTempDir(t) }

func factorYAMLFixture(t *testing.T) (string, string) { return factorfx.FactorYAMLFixture(t) }

func loadFactorYAMLSpec(paths []string) (*config.Spec, error) {
	spec, err := config.LoadSpec(&config.LoadOptions{Configs: config.ArrString(paths), NoDefault: true}, false)
	if err != nil {
		return nil, err
	}
	return spec, nil
}

func TestUnifiedFactorYAMLCommandsAndOrdinaryBacktest(t *testing.T) {
	dir, path := factorYAMLFixture(t)
	var out bytes.Buffer
	process := Process{Load: config.LoadOptions{NoDefault: true, Configs: config.ArrString{path}}}
	if err := Research(context.Background(), RunOptions{Process: process}, &out); err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte{'\n'})
	var result runner.Result
	if err := json.Unmarshal(lines[len(lines)-1], &result); err != nil {
		t.Fatal(err)
	}
	if result.Decisions != 8 || result.ManifestID == "" || !result.Manifest.StaticUniverse {
		t.Fatalf("simple YAML did not derive archive identity: %+v", result)
	}
	outPath := filepath.Join(dir, "result")
	if err := runExplicitBackTest(RunOptions{Process: Process{Load: config.LoadOptions{Configs: config.ArrString{path}, NoDefault: true}}, Out: outPath}); err != nil {
		t.Fatal(err)
	}
	artifacts, err := filepath.Glob(filepath.Join(outPath, "run.json"))
	if err != nil || len(artifacts) != 1 {
		t.Fatalf("ordinary backtest artifact missing: %v %v", artifacts, err)
	}
	var artifact struct {
		Version int
		Status  string
		Results []runner.Result
	}
	raw, _ := os.ReadFile(artifacts[0])
	if err := json.Unmarshal(raw, &artifact); err != nil {
		t.Fatal(err)
	}
	if artifact.Version != 1 || len(artifact.Results) != 1 || artifact.Results[0].Decisions != 8 {
		t.Fatalf("wrong result artifact %s", raw)
	}
	for _, name := range []string{"config.yml", "resolved.json", "events.jsonl", "strategy-1.json"} {
		if _, err := os.Stat(filepath.Join(outPath, name)); err != nil {
			t.Fatal(err)
		}
	}
	if databases, _ := filepath.Glob(filepath.Join(dir, "*.db")); len(databases) > 0 {
		t.Fatalf("ordinary factor replay created SQL: %v", databases)
	}
	manifest, err := research.ReadRunManifest(os.DirFS(outPath))
	if err != nil || manifest.Command != "backtest" || manifest.Status != artifact.Status || manifest.Find(research.RoleResult) != "run.json" || manifest.Find(research.RoleStrategy) != "strategy-1.json" {
		t.Fatalf("backtest run manifest = %+v err = %v", manifest, err)
	}
}

func TestFlatFactorYAMLWithoutMarkerResolvesArchiveAndAccountOrigin(t *testing.T) {
	dir, nested := factorYAMLFixture(t)
	flat := filepath.Join(dir, "flat.yml")
	raw, err := os.ReadFile(nested)
	if err != nil {
		t.Fatal(err)
	}
	text := strings.Replace(string(raw), "config_version: 2\n", "", 1)
	text = strings.Replace(text, "    factor:\n      archive: data.gob", "    archive: data.gob", 1)
	text = strings.Replace(text, "execution: {mode: weights, funding_policy: explicit-zero}", "execution: {mode: weights, funding_policy: explicit-zero}\naccounts:\n  default:\n    history: account-history", 1)
	if err := os.WriteFile(flat, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	spec, err := loadFactorYAMLSpec([]string{flat})
	if err != nil {
		t.Fatal(err)
	}
	configs, err := buildFactorConfigs(spec, runner.Weights)
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 1 || configs[0].Chunks[0].Path != filepath.Join(dir, "data.gob") {
		t.Fatalf("flat archive path = %+v", configs)
	}
	if got, err := accountHistoryPath(spec, "default"); err != nil || got != filepath.Join(dir, "account-history") {
		t.Fatalf("account history path = %q, %v", got, err)
	}
}

func TestFactorArchiveFundingIdentityAndAccountOverrides(t *testing.T) {
	dir, path := factorYAMLFixture(t)
	store, err := fstore.OpenVersionStore(filepath.Join(dir, "data.gob"), 100)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := store.Records()
	if err != nil {
		t.Fatal(err)
	}
	augmented, _ := fstore.NewVersionStore(100)
	for _, row := range rows {
		if err := augmented.Put(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := augmented.Put(fstore.VersionRecord{Series: orm.DataSeries{Source: "funding", Sid: 9, TimeMS: 3600000, EndMS: 3600001, TimeFrame: "event", Values: map[string]any{"rate": 0.0}}, EventTime: 3600001, AvailableAt: 3600001, IngestedAt: 3600001, Revision: 1, SourceVersion: "v1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := augmented.Export(filepath.Join(dir, "extra.gob")); err != nil {
		t.Fatal(err)
	}
	body, _ := os.ReadFile(path)
	body = append([]byte("accounts: {default: {}}\n"), body...)
	body = []byte(strings.Replace(string(body), "archive: data.gob", "archive: extra.gob", 1))
	body = []byte(strings.Replace(string(body), "params: {window: 2, k: 1}", "params: {window: 2, k: 1, custom_parameter: 7}", 1))
	body = []byte(strings.Replace(string(body), "execution: {mode: weights, funding_policy: explicit-zero}", "execution:\n  mode: weights\n  funding_policy: explicit-zero\n  store: root.db\n  sender_lease_dir: root-leases\n  accounts:\n    default:\n      store: account.db\n      sender_lease_dir: account-leases\n      margin_rate: '0.25'", 1))
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	spec, err := loadFactorYAMLSpec([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	configs, err := buildFactorConfigs(spec, runner.Weights)
	if err != nil {
		t.Fatal(err)
	}
	c := configs[0]
	if slices.Contains(c.Snapshot.Universe.Investable, int32(9)) || !slices.Contains(c.Snapshot.Universe.Tracked, int32(9)) {
		t.Fatalf("funding identity changed investment universe: %+v", c.Snapshot.Universe)
	}
	if c.Execution.StorePath != filepath.Join(dir, "account.db") || c.Execution.SenderLeaseDir != filepath.Join(dir, "account-leases") || c.Execution.MarginRate.String() != "0.25" || c.Manifest.Parameters["custom_parameter"] != 7 {
		t.Fatalf("advanced settings lost: %+v %+v", c.Execution, c.Manifest.Parameters)
	}
}

func factorEventsYAMLFixture(t *testing.T) (string, string) {
	return factorfx.FactorEventsYAMLFixture(t)
}

// A hosted configuration cannot point the archive outside the data directory and its own config directory: the
// path is refused before anything opens it, by the config build as well as by Run.
func TestFactorArchiveIsConfinedToDataAndConfigDirectories(t *testing.T) {
	dir, path := factorYAMLFixture(t)
	outside := realTempDir(t)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	load := func(text string) (*config.Spec, error) {
		cfg := filepath.Join(dir, "escape.yml")
		if err := os.WriteFile(cfg, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		spec, loadErr := config.LoadSpec(&config.LoadOptions{Configs: config.ArrString{cfg}, NoDefault: true, DataDir: dir}, false)
		if loadErr != nil {
			return nil, loadErr
		}
		return spec, nil
	}
	spec, err := load(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buildFactorConfigs(spec, runner.Research); err != nil {
		t.Fatalf("an archive next to the config file must stay allowed: %v", err)
	}
	for _, archive := range []string{filepath.Join(outside, "x.gob"), "../../../../../../etc/passwd"} {
		bad := strings.Replace(string(raw), "archive: data.gob", "archive: "+archive, 1)
		if bad == string(raw) {
			t.Skip("fixture has no `archive: data.gob` line to rewrite")
		}
		spec, err := load(bad)
		if err != nil {
			continue // rejected earlier still counts
		}
		if _, err := buildFactorConfigs(spec, runner.Research); err == nil || !strings.Contains(err.Error(), "data directory") {
			t.Errorf("archive %q must be refused by the config build, got %v", archive, err)
		}
	}
}
