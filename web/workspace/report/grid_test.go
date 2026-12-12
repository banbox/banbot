package report

import (
	"strings"
	"testing"
)

func TestRerunArgsRewritesLegacyFlags(t *testing.T) {
	fallback := "--out $backtest/new --prg uiPrg --no-default --config $backtest/new/config.yml"
	for name, original := range map[string]string{
		"legacy":  "-separate -out $backtest/old -prg uiPrg -no-default -config $backtest/old/config.yml",
		"current": "--separate --out $backtest/old --prg uiPrg --no-default --config $backtest/old/config.yml",
	} {
		got, err := RerunArgs(original, "$backtest/new", fallback)
		want := "--separate --out $backtest/new --prg uiPrg --no-default --config $backtest/new/config.yml"
		if err != nil || got != want {
			t.Fatalf("%s: RerunArgs = %q, %v, want %q", name, got, err, want)
		}
	}
	if got, err := RerunArgs("", "$backtest/new", fallback); err != nil || got != fallback {
		t.Fatalf("empty original = %q, %v", got, err)
	}
	for _, bad := range []string{"--out /abs --config $backtest/x/config.yml", "--out $backtest/x", "--out $backtest/a --out $backtest/b --config $backtest/c/config.yml"} {
		if _, err := RerunArgs(bad, "$backtest/new", fallback); err == nil {
			t.Fatalf("RerunArgs accepted %q", bad)
		}
	}
}

func TestExpandGridIsBounded(t *testing.T) {
	rows, err := ExpandGrid(map[string][]float64{"a": {1, 2}, "b": {3, 4, 5}})
	if err != nil || len(rows) != 6 {
		t.Fatalf("rows = %v, %v", rows, err)
	}
	if _, err := ExpandGrid(map[string][]float64{"a": make([]float64, GridLimit+1)}); err == nil {
		t.Fatal("oversized grid accepted")
	}
	if _, err := ExpandGrid(map[string][]float64{"a": {1, 1}}); err == nil {
		t.Fatal("duplicate values accepted")
	}
}

func TestGridYAMLTargetsTimeSeriesPolicies(t *testing.T) {
	raw := []byte("run_policy:\n  - name: a\n    params: {lookback: 5}\n")
	out, err := GridYAML(raw, map[string]float64{"lookback": 9})
	if err != nil || !strings.Contains(string(out), "lookback: 9") {
		t.Fatalf("out=%s err=%v", out, err)
	}
	for _, field := range []string{"run_policy.1.params.x", "run_policy.0.x", "run_policy.-1.params.x"} {
		if _, err := GridYAML(raw, map[string]float64{field: 1}); err == nil {
			t.Errorf("%s accepted", field)
		}
	}
	two := []byte("run_policy:\n  - {name: a}\n  - {name: b}\n")
	if _, err := GridYAML(two, map[string]float64{"lookback": 1}); err == nil {
		t.Error("bare name over two policies accepted")
	}
	factor := []byte("run_policy:\n  - {name: a, engine: factor}\n")
	if _, err := GridYAML(factor, map[string]float64{"lookback": 1}); err == nil {
		t.Error("factor policy accepted")
	}
}
