package entry

import (
	"github.com/banbox/banbot/strat/engine"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"gopkg.in/yaml.v3"
)

func TestBacktestPreflightChecksRegisteredTimeSeriesStrategy(t *testing.T) {
	const name = "ma:demo"
	dir := t.TempDir()
	spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: "time_start: '20250101'\ntime_end: '20250701'\nrun_policy: [{name: ma:demo, run_timeframes: [1h]}]\n"}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if _, err := InspectBacktestRunSpec(spec); err == nil || !strings.Contains(err.Error(), "strategy not found: "+name) {
		t.Fatalf("inspect error = %v, want missing strategy", err)
	}
	if err := ValidateBacktestRunSpec(spec); err == nil || !strings.Contains(err.Error(), "strategy not found: "+name) {
		t.Fatalf("submission preflight error = %v, want missing strategy", err)
	}
	strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat {
		t.Fatal("preflight ran the strategy constructor")
		return nil
	})
	t.Cleanup(func() { engine.UnregisterStrategy(name) })
	if _, err := InspectBacktestRunSpec(spec); err != nil {
		t.Fatal(err)
	}
	if err := ValidateBacktestRunSpec(spec); err != nil {
		t.Fatal(err)
	}
}

func TestUIStaticPreflightDoesNotReadArchive(t *testing.T) {
	dir, path := factorYAMLFixture(t)
	if err := os.Remove(filepath.Join(dir, "data.gob")); err != nil {
		t.Fatal(err)
	}
	spec, err := loadFactorYAMLSpec([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(path)
	inspection, err := InspectBacktestRunSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	if inspection.DataChecked || inspection.ExecutionMode != "weights" || len(inspection.Strategies) != 1 || inspection.Strategies[0].ID != "MomentumVol" || len(inspection.Warnings) == 0 {
		t.Fatalf("bad inspection: %+v", inspection)
	}
	if err := ValidateBacktestRunSpec(spec); err == nil {
		t.Fatal("full backtest preflight accepted missing archive")
	}
	after, _ := os.ReadFile(path)
	if string(before) != string(after) {
		t.Fatal("static inspection rewrote source")
	}
	if databases, _ := filepath.Glob(filepath.Join(dir, "*.db")); len(databases) != 0 {
		t.Fatal("static inspection opened execution storage")
	}
}

func TestUIStaticPreflightUsesBacktestModesAndDefaults(t *testing.T) {
	for _, mode := range []string{"weights", "events", "research"} {
		t.Run(mode, func(t *testing.T) {
			spec := storageEntrySpec(t, "static-approximation").WithExecutionMode(mode, "test")
			inspection, err := InspectBacktestRunSpec(spec)
			if mode == "research" {
				if err == nil || !strings.Contains(err.Error(), "weights or events") {
					t.Fatalf("research accepted: %v", err)
				}
				return
			}
			if err != nil || inspection.ExecutionMode != mode || inspection.Strategies[0].TimeFrame != "1h" {
				t.Fatalf("inspection=%+v error=%v", inspection, err)
			}
			if err := ValidateBacktestRunSpec(spec); err != nil {
				t.Fatalf("CLI preflight differs: %v", err)
			}
		})
	}
	if _, err := InspectBacktestRunSpec((*config.Spec)(nil)); err == nil {
		t.Fatal("nil spec accepted")
	}
}

func TestUIStaticPreflightRejectsMixedWeightsAndMultipleFactorPeriods(t *testing.T) {
	base := storageEntrySpec(t, "static-approximation")
	raw, err := base.EffectiveYAML(false)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ mode, reason string }{
		{"weights", "mixed backtest requires"},
		{"events", "one decision timeframe"},
	} {
		var root map[string]any
		if err := yaml.Unmarshal(raw, &root); err != nil {
			t.Fatal(err)
		}
		policies := root["run_policy"].([]any)
		policy := policies[0].(map[string]any)
		if test.mode == "weights" {
			policy["capital_weight"] = 0.5
			root["run_policy"] = append(policies, map[string]any{"name": "trend", "engine": "time_series", "id": "trend", "capital_weight": 0.5})
		} else {
			policy["run_timeframes"] = []string{"1h", "4h"}
		}
		body, err := yaml.Marshal(root)
		if err != nil {
			t.Fatal(err)
		}
		spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: string(body)}, false)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		_, err = InspectBacktestRunSpec(spec.WithExecutionMode(test.mode, "test"))
		if err == nil || !strings.Contains(err.Error(), test.reason) {
			t.Fatalf("bad config admitted: %v, expected %s", err, test.reason)
		}
	}
}

func TestUIStaticPreflightDefersOnlyArchiveDerivedFunding(t *testing.T) {
	dir, path := factorYAMLFixture(t)
	archive := filepath.Join(dir, "data.gob")
	store, err := fstore.OpenVersionStore(archive, 100)
	if err != nil {
		t.Fatal(err)
	}
	const hour int64 = 3600000
	if err := store.Put(fstore.VersionRecord{Series: orm.DataSeries{Source: "funding", Sid: 1, TimeMS: hour - 1, EndMS: hour, TimeFrame: "event", Closed: true, Values: map[string]any{"rate": float64(0)}}, EventTime: hour, AvailableAt: hour, IngestedAt: hour, Revision: 1, SourceVersion: "v1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Export(filepath.Join(dir, "funding.gob")); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := strings.Replace(string(raw), ", funding_policy: explicit-zero", "", 1)
	text = strings.Replace(text, "archive: data.gob", "archive: funding.gob", 1)
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	spec, err := loadFactorYAMLSpec([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	inspection, err := InspectBacktestRunSpec(spec)
	if err != nil {
		t.Fatal("valid archive-derived funding rejected", err)
	}
	if _, exists := inspection.Strategies[0].Resolved["funding_policy"]; exists {
		t.Fatal("unchecked archive funding was presented as resolved")
	}
	if err := ValidateBacktestRunSpec(spec); err != nil {
		t.Fatal("CLI preflight differs", err)
	}
	bad := strings.Replace(text, "mode: weights", "mode: weights, funding_policy: invalid", 1)
	if err := os.WriteFile(path, []byte(bad), 0600); err != nil {
		t.Fatal(err)
	}
	spec, err = loadFactorYAMLSpec([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := InspectBacktestRunSpec(spec); err == nil || !strings.Contains(err.Error(), "funding must") {
		t.Fatalf("invalid explicit policy accepted: %v", err)
	}
}

func TestBacktestPreflightNeedsTheAdviceRecording(t *testing.T) {
	dir := t.TempDir()
	const name = "ma:advice_preflight"
	strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat { return nil })
	t.Cleanup(func() { engine.UnregisterStrategy(name) })
	spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: "time_start: '20250101'\ntime_end: '20250701'\n" +
		"run_policy: [{name: " + name + ", run_timeframes: [1h]}]\nai_advice: {mode: replay, replay: {file: $/advice.jsonl}}\n"}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	path := filepath.Join(dir, "advice.jsonl")
	_, inspectErr := InspectBacktestRunSpec(spec)
	for _, err := range []error{inspectErr, ValidateBacktestRunSpec(spec)} {
		if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "ai_advice.replay.file") {
			t.Fatalf("preflight error = %v, want the missing path %s", err, path)
		}
	}
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectBacktestRunSpec(spec); err != nil {
		t.Fatal(err)
	}
	if err := ValidateBacktestRunSpec(spec); err != nil {
		t.Fatal(err)
	}
}
