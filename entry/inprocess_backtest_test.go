package entry

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/banbox/banexg"
	"github.com/spf13/pflag"
)

func flagNames(set *pflag.FlagSet) []string {
	var names []string
	set.VisitAll(func(f *pflag.Flag) { names = append(names, f.Name) })
	slices.Sort(names)
	return names
}

// The in-process executor parses the stored command line with its own binder list; it must accept exactly the
// flags of the `backtest` subcommand.
func TestInProcessBacktestFlagsMatchCommand(t *testing.T) {
	want := flagNames(newStrategyBacktestCommand(nil).Flags())
	command := newConfigCommandContext("backtest", "", nil, true, backtestBinders...)
	command.Flags().String("mode", "", "")
	if got := flagNames(command.Flags()); !slices.Equal(got, want) {
		t.Fatalf("flags differ:\n got %v\nwant %v", got, want)
	}
}

func TestParseBacktestArgs(t *testing.T) {
	args, mode, err := parseBacktestArgs(strings.Split("--out $backtest/a --config c.yml --separate --prg uiPrg --net-off", " "))
	if err != nil {
		t.Fatal(err)
	}
	if args.OutPath != "$backtest/a" || !args.Separate || args.PrgOut != "uiPrg" || !args.NetDisable || mode != "" ||
		len(args.Configs) != 1 || args.Configs[0] != "c.yml" {
		t.Fatalf("unexpected args %+v mode=%q", args, mode)
	}
	if _, _, err := parseBacktestArgs([]string{"--no-such-flag"}); err == nil {
		t.Fatal("unknown flag must fail")
	}
}

func TestInProcessBacktestRefusesWhatItCannotRun(t *testing.T) {
	dir := t.TempDir()
	executor := NewInProcessBacktests(dir, dir, nil)
	defer executor.Close()
	cfg := filepath.Join(dir, "factor.yml")
	if err := os.WriteFile(cfg, []byte("run_policy:\n  - name: f\n    engine: factor\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, args := range map[string]string{
		"no out":      "--no-default --config " + cfg,
		"mode":        "--no-default --mode events --out " + filepath.Join(dir, "o") + " --config " + cfg,
		"factor spec": "--no-default --out " + filepath.Join(dir, "o") + " --config " + cfg,
	} {
		err := executor.Run(t.Context(), &ormu.Task{Args: args}, nil)
		if !errors.Is(err, sched.ErrNotInProcess) {
			t.Fatalf("%s: want ErrNotInProcess, got %v", name, err)
		}
	}
}

func TestBacktestExecutorSelection(t *testing.T) {
	snapshot := config.NewSnapshotWithDirs(&config.Config{}, t.TempDir(), t.TempDir(), nil)
	t.Setenv(BacktestExecutorEnv, "subprocess")
	if executor, closeFn := newBacktestExecutor(snapshot, nil); executor != nil {
		closeFn()
		t.Fatal("subprocess must keep the child-process backend")
	}
	t.Setenv(BacktestExecutorEnv, "")
	executor, closeFn := newBacktestExecutor(snapshot, nil)
	defer closeFn()
	if _, ok := executor.(*InProcessBacktests); !ok {
		t.Fatalf("default executor is %T", executor)
	}
}

// A task run in-process writes the same report files and out.log as the standalone command, and the runs of one
// configuration share one base runtime and history cache.
func TestInProcessBacktestMatchesStandaloneRun(t *testing.T) {
	glRegisterStrategies()
	v := glVariants[0]
	old := glSyms
	glSyms = v.syms[:2]
	defer func() { glSyms = old }()
	bars := glGenBars()
	perSym := make([][]e2eBar, len(glSyms))
	for _, b := range bars {
		perSym[b.sym] = append(perSym[b.sym], e2eBar{MS: b.ms, O: b.o, H: b.h, L: b.l, C: b.c, V: 100_000})
	}
	e2eRun(t, "inprocess_backtest", func(env *e2eEnv) *e2eSetup {
		markets := make([]*banexg.Market, len(glSyms))
		for i, s := range glSyms {
			markets[i] = glMarketOf(s, v.market)
		}
		inss := env.Seed(env.Venue("binance", v.market, markets...))
		for i, s := range glSyms {
			env.InsertBars(inss[s], glTF, perSym[i])
		}
		cfg := fmt.Sprintf(`
markets:
  crypto: {venue: binance, type: %s, quote: [USDT]}
base_currency: USDT
stake_amount: 200
leverage: 1
wallet_amounts: {USDT: 20000}
run_timeframes: [%s]
pairs: [%s]
run_policy:
  - name: bl:ma_cross
    dirt: long
`, v.market, glTF, strings.Join(glSyms, ", "))
		setup := &e2eSetup{Config: cfg, TimeStart: "2024-01-01T00:00:00Z", TimeEnd: "2024-01-20T00:00:00Z"}
		setup.Checks = func(t *testing.T, standalone *e2eResult) {
			cfgPath := filepath.Join(t.TempDir(), "run.yml")
			if err := os.WriteFile(cfgPath, []byte(env.configText(setup)), 0o600); err != nil {
				t.Fatal(err)
			}
			executor := NewInProcessBacktests(env.DataDir, env.DataDir, nil)
			defer executor.Close()
			var last *e2eResult
			for range 2 {
				out := t.TempDir()
				rates := 0
				task := &ormu.Task{Args: fmt.Sprintf("--no-default --datadir %s --net-off --config %s --out %s", env.DataDir, cfgPath, out)}
				if err := executor.Run(t.Context(), task, func(float64) { rates++ }); err != nil {
					t.Fatalf("in-process run: %v", err)
				}
				// the progress bar notifies at most once per interval: a short run may report nothing
				t.Logf("progress notifications: %d", rates)
				logText, err := os.ReadFile(filepath.Join(out, "out.log"))
				if err != nil || len(logText) == 0 {
					t.Fatalf("out.log missing or empty: %v", err)
				}
				last = e2eLoadResult(t, env.Backend.Name, env.Tag, out)
			}
			if last.Dump != standalone.Dump {
				t.Fatalf("in-process result differs from the standalone run:\n%s", firstDiff(standalone.Dump, last.Dump))
			}
			executor.mu.Lock()
			groups := len(executor.groups)
			executor.mu.Unlock()
			if groups != 1 {
				t.Fatalf("runs of one configuration must share one group, got %d", groups)
			}
		}
		return setup
	})
}
