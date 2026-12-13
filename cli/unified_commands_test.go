package cli

import (
	"bytes"
	"encoding/json"
	"github.com/banbox/banbot/internal/testenv/factorfx"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
)

func TestUnifiedCommandLocations(t *testing.T) {
	for _, path := range [][]string{{"backtest"}, {"trade"}, {"research"}, {"data", "archive"}, {"validate"}, {"explain"}} {
		command, remaining, err := NewRootCommand().Find(path)
		if err != nil || len(remaining) != 0 || command.Name() != path[len(path)-1] {
			t.Fatalf("missing command %v: %v %v", path, remaining, err)
		}
	}
	removed := NewRootCommand()
	removed.SetOut(&bytes.Buffer{})
	removed.SetErr(&bytes.Buffer{})
	removed.SetArgs([]string{"factor", "backtest"})
	if err := removed.Execute(); err == nil {
		t.Fatal("removed factor command is still callable")
	}
	for _, name := range []string{"backtest", "trade", "research"} {
		root := NewRootCommand()
		command, _, _ := root.Find([]string{name})
		if command.Flags().Lookup("factor-config") != nil || command.Flags().Lookup("no-default").DefValue != "false" {
			t.Fatalf("%s retained factor-specific configuration options", name)
		}
		root.SetArgs([]string{name, "--factor-config", "removed.json"})
		root.SetErr(&bytes.Buffer{})
		if err := root.Execute(); err == nil || !strings.Contains(err.Error(), "unknown flag: --factor-config") {
			t.Fatalf("%s accepted a removed import flag: %v", name, err)
		}
	}
}

func TestUnifiedConfigPathsAreLiteralAndOverlaysUseRepeatedFlags(t *testing.T) {
	dir, path := factorfx.FactorYAMLFixture(t)
	literal := filepath.Join(dir, "factor,one.yml")
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(literal, body, 0600); err != nil {
		t.Fatal(err)
	}
	overlay := filepath.Join(dir, "overlay.yml")
	if err := os.WriteFile(overlay, []byte("wallet_amounts: {USD: 20000}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"research", "backtest"} {
		root := NewRootCommand()
		var output bytes.Buffer
		root.SetOut(&output)
		args := []string{name, "--no-default", "--config", literal, "--config", overlay}
		if name == "backtest" {
			args = append(args, "--out", filepath.Join(dir, "literal-result"))
		}
		root.SetArgs(args)
		if err := root.Execute(); err != nil {
			t.Fatalf("%s split a literal filename: %v", name, err)
		}
		lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte{'\n'})
		var result runner.Result
		if err := json.Unmarshal(lines[len(lines)-1], &result); err != nil || result.Decisions != 8 {
			t.Fatalf("%s output: %s (%v)", name, output.Bytes(), err)
		}
	}
}

func TestUnifiedResearchLoadsDefaultYAML(t *testing.T) {
	dir, path := factorfx.FactorYAMLFixture(t)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), body, 0600); err != nil {
		t.Fatal(err)
	}
	root := NewRootCommand()
	var output bytes.Buffer
	root.SetOut(&output)
	root.SetArgs([]string{"research", "--datadir", dir})
	if err := root.Execute(); err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte{'\n'})
	var result runner.Result
	if err := json.Unmarshal(lines[len(lines)-1], &result); err != nil || result.Decisions != 8 {
		t.Fatalf("research did not use default YAML: %s (%v)", output.Bytes(), err)
	}
}

func TestUnifiedTradeDryRunReplaysYAMLArchive(t *testing.T) {
	dir, path := factorfx.FactorEventsYAMLFixture(t)
	root := NewRootCommand()
	var output bytes.Buffer
	root.SetOut(&output)
	outPath := filepath.Join(dir, "replay")
	root.SetArgs([]string{"trade", "--no-default", "--dry-run", "--config", path, "--out", outPath})
	if err := root.Execute(); err != nil {
		t.Fatal(err)
	}
	var artifact struct {
		Status  string
		Results []runner.Result
	}
	raw, err := os.ReadFile(filepath.Join(outPath, "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &artifact); err != nil || artifact.Status == "" || len(artifact.Results) != 1 || artifact.Results[0].Decisions != 8 || artifact.Results[0].Executions == 0 {
		t.Fatalf("historical simulation failed: status=%s results=%d (%v)", artifact.Status, len(artifact.Results), err)
	}
}

func TestExecutionModeOverrideKeepsOriginalSpecAndFlagOrigin(t *testing.T) {
	_, path := factorfx.FactorYAMLFixture(t)
	spec, err := config.LoadSpec(&config.LoadOptions{Configs: []string{path}, NoDefault: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	override := spec.WithExecutionMode(string(runner.Events), "--dry-run")
	if spec.View().Execution["mode"] != "weights" || override.View().Execution["mode"] != "events" {
		t.Fatal("mode override mutated the original spec")
	}
	origin, ok := override.Origin("execution.mode")
	if !ok || origin != (config.FieldOrigin{Source: "--dry-run", Kind: "cli"}) {
		t.Fatal("mode override lost the actual flag origin", origin)
	}
}

func TestUnifiedBacktestPreservesModeAndArtifacts(t *testing.T) {
	dir, path := factorfx.FactorYAMLFixture(t)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	body = bytes.Replace(body, []byte("mode: weights"), []byte("mode: events"), 1)
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	outPath := filepath.Join(dir, "result")
	root := NewRootCommand()
	var output bytes.Buffer
	root.SetOut(&output)
	root.SetArgs([]string{"backtest", "--no-default", "--config", path, "--mode", "weights", "--out", outPath})
	if err := root.Execute(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"config.yml", "resolved.json", "events.jsonl", "run.json", "strategy-1.json"} {
		if _, err := os.Stat(filepath.Join(outPath, name)); err != nil {
			t.Fatalf("missing %s: %v", name, err)
		}
	}
	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte{'\n'})
	var result runner.Result
	if err := json.Unmarshal(lines[len(lines)-1], &result); err != nil || result.Decisions != 8 {
		t.Fatalf("replay output: %s (%v)", output.Bytes(), err)
	}
	effective, err := os.ReadFile(filepath.Join(outPath, "config.yml"))
	if err != nil || !bytes.Contains(effective, []byte("mode: weights")) {
		t.Fatalf("mode override missing from effective config: %s (%v)", effective, err)
	}
}

func TestMixedBacktestRejectsWeightsBeforeResources(t *testing.T) {
	dir, path := factorfx.FactorYAMLFixture(t)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	body = append([]byte("time_start: '19700101'\ntime_end: '19700102'\n"), body...)
	body = bytes.Replace(body, []byte("    engine: factor"), []byte("    engine: factor\n    capital_weight: 0.5"), 1)
	body = append(body, []byte("  - name: time-series-fixture\n    capital_weight: 0.5\n    run_timeframes: [1h]\n")...)
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	root := NewRootCommand()
	root.SetOut(&bytes.Buffer{})
	root.SetErr(&bytes.Buffer{})
	outPath := filepath.Join(dir, "rejected")
	root.SetArgs([]string{"backtest", "--no-default", "--config", path, "--out", outPath})
	if err := root.Execute(); err == nil || !strings.Contains(err.Error(), "mixed backtest requires") {
		t.Fatalf("mixed backtest silently skipped TS policies: %v", err)
	}
	if _, err := os.Stat(outPath); !os.IsNotExist(err) {
		t.Fatal("invalid mixed backtest allocated output")
	}
}
