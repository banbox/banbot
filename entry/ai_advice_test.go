package entry

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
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

// Runs with a factor policy take other paths than NewRunPlan and opt.NewBackTest, so the commands themselves are tried.
func TestCommandsCheckAdviceWithFactorPolicies(t *testing.T) {
	strat.RegisterStrategy("advice-mixed-ts", func(*config.RunPolicyConfig) *strat.TradeStrat { return &strat.TradeStrat{} })
	run := func(env, section string, command func(context.Context, RunOptions) error) error {
		body := "config_version: 2\ntime_start: '20240101'\ntime_end: '20240102'\nenv: " + env + "\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\naccounts: {default: {}}\nexecution: {funding_policy: required-stream}\nai_advice: " + section +
			"\nrun_policy:\n  - name: momentum-vol\n    engine: factor\n    capital_weight: 0.5\n    pairs: ['ASSET1/USD:USD', 'ASSET2/USD:USD']\n    run_timeframes: [1h]\n    params: {window: 2, k: 1}\n  - name: advice-mixed-ts\n    capital_weight: 0.5\n    run_timeframes: [1m]\n"
		path := filepath.Join(t.TempDir(), "c.yml")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return command(context.Background(), RunOptions{Process: Process{Load: config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), Configs: []string{path}}}})
	}
	trade := func(dryRun bool) func(context.Context, RunOptions) error {
		return func(ctx context.Context, opts RunOptions) error {
			return Trade(ctx, opts, TradeOptions{DryRun: dryRun}, io.Discard)
		}
	}
	backtest := func(ctx context.Context, opts RunOptions) error { return Backtest(ctx, opts, "", nil, io.Discard) }
	const replay = "{mode: replay, replay: {file: does-not-exist.jsonl}}"
	for _, tc := range []struct {
		name, env, section, want string
		command                  func(context.Context, RunOptions) error
	}{
		{"trade prod", "prod", "{mode: paper}", "env prod", trade(false)},
		{"trade testnet", "test", "{mode: shadow}", "env test", trade(false)},
		{"trade dry_run", "dry_run", "{mode: paper}", "ai_advice.model", trade(false)},
		{"trade --dry-run", "dry_run", replay, "factor policy", trade(true)},
		{"backtest", "dry_run", replay, "factor policy", backtest},
	} {
		if err := run(tc.env, tc.section, tc.command); err == nil || !strings.Contains(err.Error(), "ai_advice") || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

// The complete example of the guide starts a dry run as it is, in both languages, and mode paper only needs its mode changed.
func TestGuideAdviceExample(t *testing.T) {
	values := map[string]string{"BOT_DATABASE_URL": "postgresql://u:p@127.0.0.1:5432/x", "BOT_JWT_SECRET": strings.Repeat("s", 40), "BOT_PASSWORD": "p",
		"ADVISOR_API_KEY": "k", "ADVISOR_BASE_URL": "https://example.com/v1"}
	for _, lang := range []string{"en-US", "zh-CN"} {
		page, err := os.ReadFile(filepath.Join("..", "bandoc", lang, "guide", "ai_advice.md"))
		if err != nil {
			t.Fatal(err)
		}
		_, body, found := strings.Cut(string(page), "```yaml title=\"advice.yml\"\n")
		body, _, closed := strings.Cut(body, "```")
		if !found || !closed {
			t.Fatalf("%s: no example", lang)
		}
		for _, mode := range []string{"shadow", "paper"} {
			spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, TimeRangeOptional: true, DataDir: t.TempDir(), ConfigData: strings.Replace(body, "mode: shadow", "mode: "+mode, 1),
				Env: config.EnvLookup(func(name string) (string, bool) { v, ok := values[name]; return v, ok })}, false)
			if err != nil {
				t.Fatalf("%s: %v", lang, err)
			}
			plan, err2 := NewRunPlan(spec, CommandTrade)
			cfg := spec.View()
			if err2 != nil || cfg.AdviceMode() != mode || len(plan.Accounts) != 1 || plan.Accounts[0] != "user1" || cfg.APIServer.Users[0].AccRoles["user1"] != "admin" {
				t.Errorf("%s %s: %+v %v", lang, mode, plan, err2)
			}
			if short, err := cfg.AdviceBudgetShortage(); short != "" || err != nil || cfg.AIAdvice.ShortPosture() != "" {
				t.Errorf("%s: %s %v", lang, short, err)
			}
		}
	}
}
