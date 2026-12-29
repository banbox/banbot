package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/expr"
	"github.com/banbox/banbot/factor/runner"
)

func TestExpressionYAMLResearchAndBacktest(t *testing.T) {
	t.Setenv("BanDataDir", t.TempDir())
	_, path := factorYAMLFixture(t)
	formula := `      expressions:
        schema_version: 1
        timeframe: 1h
        bindings:
          kline: {source: kline, timeframe: 1h}
        params: {window: 2}
        lets:
          mom: "ts.return(kline.close, param.window)"
        outputs:
          momentum: "cs.zscore(factor.mom)"
          risk_adjusted: "cs.zscore(factor.mom / max(ts.std(ts.return(kline.close, 1), param.window, 0), 1e-8))"
        combine:
          method: fixed
          weights: {momentum: 0.5, risk_adjusted: 0.5}
`
	raw, _ := os.ReadFile(path)
	body := strings.Replace(string(raw), "name: MomentumVol", "name: MyFormula", 1) + formula
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	process := Process{Load: config.LoadOptions{NoDefault: true, Configs: config.ArrString{path}}}
	for name, run := range map[string]func(out *bytes.Buffer) error{
		"research": func(out *bytes.Buffer) error {
			return Research(context.Background(), RunOptions{Process: process}, out)
		},
		"backtest": func(out *bytes.Buffer) error {
			return Backtest(context.Background(), RunOptions{Process: process}, "", nil, out)
		},
	} {
		var out bytes.Buffer
		if err := run(&out); err != nil {
			t.Fatal(name, err)
		}
		lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte{'\n'})
		var result runner.Result
		if err := json.Unmarshal(lines[len(lines)-1], &result); err != nil {
			t.Fatal(err)
		}
		if result.Decisions != 8 || result.Manifest.FactorPlanHash == "" || len(result.Manifest.Combo.Columns) != 2 {
			t.Fatalf("expression pipeline missing: %+v", result)
		}
	}
	for _, invalid := range []string{
		strings.Replace(body, "schema_version: 1", "schema_version: 1\n        typo: 1", 1),
		strings.Replace(body, "      expressions:", "      definition: momentum-vol\n      expressions:", 1),
		strings.Replace(body, "timeframe: 1h", "timeframe: 1d", 1),
		strings.Replace(body, "cs.zscore(factor.mom)", "cs.zscore(label.future)", 1),
	} {
		if err := os.WriteFile(path, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		spec, err := loadFactorYAMLSpec([]string{path})
		if err == nil {
			_, err = buildFactorConfigs(spec, runner.Weights)
		}
		if err == nil {
			t.Fatal("invalid expression YAML accepted")
		}
	}
}

func TestExpressionsNeverUseFactorFieldAsPrice(t *testing.T) {
	c := runner.Config{
		DecisionConfig: runner.DecisionConfig{
			Expressions: &expr.Spec{TimeFrame: "1h"},
		},
	}
	c.Factor.Source, c.Factor.Field = "funding", "rate"
	c.Snapshot.Schemas = map[string]string{"funding": "v1"}
	if err := deriveArchivePrice(&c); err == nil {
		t.Fatal("expression factor field inferred as execution price")
	}
}
