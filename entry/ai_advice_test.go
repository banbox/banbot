package entry

import (
	"reflect"
	"strings"
	"testing"
)

func TestRunPlanChecksAdvice(t *testing.T) {
	prod := timeSeriesExecutionYAML()
	plain, err := NewRunPlan(planSpec(t, prod), CommandTrade)
	if err != nil {
		t.Fatal(err)
	}
	off, err := NewRunPlan(planSpec(t, prod+"\nai_advice: {mode: off}\n"), CommandTrade)
	if err != nil || !reflect.DeepEqual(off, plain) {
		t.Fatalf("mode off changed the plan: %+v %v", off, err)
	}
	for env, want := range map[string]string{"prod": "env prod", "test": "env test", "dry_run": "ai_advice.model"} {
		for _, mode := range []string{"shadow", "paper"} {
			spec := planSpec(t, strings.Replace(prod, "env: prod", "env: "+env, 1)+"\nai_advice: {mode: "+mode+"}\n")
			if _, err := NewRunPlan(spec, CommandTrade); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s in env %s: %v", mode, env, err)
			}
			if _, err := NewRunPlan(spec, CommandBacktest); err != nil {
				t.Errorf("%s: a backtest of the same configuration is refused: %v", mode, err)
			}
		}
	}
}
