package backtest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/workspace/runcfg"

	"github.com/banbox/banbot/config"
)

func TestWebBacktestUsesUnifiedRunSpecWithoutTSProjection(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		t.Run(fmt.Sprintf("mixed=%v", mixed), func(t *testing.T) {
			server := newTestDevServer(t.TempDir())
			t.Cleanup(func() { server.Stop(); server.Join() })
			raw := webFactorConfig
			if mixed {
				raw = strings.Replace(raw, "execution:\n", "  - name: trend\n    engine: time_series\n    id: trend-ts\n    capital_weight: 0.5\nexecution:\n", 1)
				raw += "markets:\n  crypto: {venue: binance, type: linear}\ntime_start: '2024-01-01'\ntime_end: '2024-01-02'\nwallet_amounts: {USDT: 10000}\nbase_currency: USDT\nstake_amount: 10\ndatabase:\n  url: postgres://local/test\nrun_timeframes: [1m]\n"
			}
			called := false
			server.backtestPreflight = func(spec *config.RunSpec) error {
				called = true
				if spec.Config().Data["namespace"] != "research-input" || spec.Config().Execution["mode"] != "events" {
					return fmt.Errorf("advanced fields were lost")
				}
				return nil
			}
			dir, paths, err := runcfg.Prepare(server.ProjectPath, map[string]string{"@config.yml": raw}, []string{"@config.yml"})
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			spec, metadata, output, err := server.loadBacktestRunSpec(paths)
			if err != nil {
				t.Fatal(err)
			}
			if !called || len(metadata.RunPolicy) != len(spec.Config().RunPolicy) || !strings.Contains(string(output), "engine: factor") || !strings.Contains(string(output), "namespace: research-input") {
				t.Fatalf("unified Web config was projected to TS: metadata=%v output=%s", metadata.RunPolicy, output)
			}
			archive, err := spec.ResolvePath("run_policy[0].archive")
			if err != nil || archive != filepath.Join(server.DataDir(), "fixtures", "history.jsonl") {
				t.Fatalf("archive lost original source base: %q error=%v", archive, err)
			}
			if err := os.WriteFile(filepath.Join(server.DataDir(), "replay.yml"), output, 0600); err != nil {
				t.Fatal(err)
			}
			os.RemoveAll(dir)
			reloaded, specErr := config.LoadRunSpec(&config.CmdArgs{Configs: []string{filepath.Join(server.DataDir(), "replay.yml")}, NoDefault: true, DataDir: server.DataDir()}, false)
			if specErr != nil {
				t.Fatal(specErr)
			}
			resolved, err := reloaded.ResolvePath("run_policy[0].archive")
			if err != nil || archive != resolved {
				t.Fatalf("queued config depends on deleted request temp directory: %q error=%v", resolved, err)
			}
		})
	}
}

func TestWebBacktestRetainsTSProfileAndPreflightFailures(t *testing.T) {
	server := newTestDevServer(t.TempDir())
	t.Cleanup(func() { server.Stop(); server.Join() })
	for _, test := range []struct{ name, raw, want string }{
		{"legacy-ts-profile", separateTestConfig, "wallet_amounts is required"},
		{"factor-without-preflight", webFactorConfig, "unified backtest preflight is not configured"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, paths, err := runcfg.Prepare(server.ProjectPath, map[string]string{"@config.yml": test.raw}, []string{"@config.yml"})
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			_, _, _, err = server.loadBacktestRunSpec(paths)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("validation error=%v, want %s", err, test.want)
			}
		})
	}
	server.backtestPreflight = func(*config.RunSpec) error { return fmt.Errorf("mode/capability rejected before services") }
	dir, paths, err := runcfg.Prepare(server.ProjectPath, map[string]string{"@config.yml": webFactorConfig}, []string{"@config.yml"})
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	_, _, _, err = server.loadBacktestRunSpec(paths)
	if err == nil || !strings.Contains(err.Error(), "rejected before services") {
		t.Fatalf("preflight rejection lost: %v", err)
	}
}
