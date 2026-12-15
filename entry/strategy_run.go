package entry

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
)

// Backtest runs the `backtest` command: the time-series and factor policies of the RunSpec replay on the
// engine plan. mode overrides the factor execution.mode ("" keeps the YAML); out receives factor results.
func Backtest(ctx context.Context, opts RunOptions, mode string, factory FactorSinkFactory, out io.Writer) error {
	spec, loadErr := opts.loadSpec()
	if loadErr != nil {
		return loadErr
	}
	if mode != "" {
		if mode != string(runner.Weights) && mode != string(runner.Events) {
			return errors.New("backtest: --mode must be weights or events")
		}
		spec = spec.WithExecutionMode(mode, "--mode")
	}
	if err := runBacktestEngines(ctx, &BacktestEnv{Options: opts, Spec: spec, Out: out, Factory: factory, Mode: mode}); err != nil {
		return err
	}
	return nil
}

// TradeOptions are the controls of the `trade` command beyond the shared run options.
type TradeOptions struct {
	DryRun   bool   // replay factor and mixed policies with historical input and simulated execution
	Provider string // overrides the registered factor live binding
}

// Trade runs the `trade` command: the engines of the RunSpec trade live (or replay with DryRun).
func Trade(ctx context.Context, opts RunOptions, o TradeOptions, out io.Writer) error {
	if !o.DryRun {
		opts.Load = LiveLoadOptions(opts.Load)
	}
	spec, loadErr := opts.loadSpec()
	if loadErr != nil {
		return loadErr
	}
	if o.DryRun || o.Provider != "" {
		if !slices.Contains(spec.Engines(), config.EngineFactor) {
			return errors.New("trade: --dry-run and --live-provider require a factor policy; use env: dry_run for time-series live simulation")
		}
	}
	if o.DryRun {
		spec = spec.WithExecutionMode(string(runner.Events), "--dry-run")
		if err := runBacktestEngines(ctx, &BacktestEnv{Options: opts, Spec: spec, Out: out}); err != nil {
			return err
		}
		return nil
	}
	if slices.Contains(spec.Engines(), config.EngineFactor) {
		return runTrade(ctx, opts, spec, nil, liveOptions{Provider: o.Provider, Out: out})
	}
	if err := runExplicitTradeSpecContext(ctx, opts, spec, nil); err != nil {
		return err
	}
	return nil
}

// Research runs the `research` command: factor policies replay with immutable historical input.
func Research(ctx context.Context, opts RunOptions, out io.Writer) error {
	spec, loadErr := opts.loadSpec()
	if loadErr != nil {
		return loadErr
	}
	configs, err := buildFactorConfigs(spec, runner.Research)
	if err != nil {
		return err
	}
	if err := validateFactorReplayConfigs(configs); err != nil {
		return err
	}
	if err := validateAccountHistoryPaths(spec, configs); err != nil {
		return err
	}
	if opts.Out != "" {
		// --out: the same run directory a factor backtest writes (config, events, run.json, run-manifest.json)
		if err := unifiedFactorBacktestOutputContext(ctx, &BacktestEnv{Options: opts, Spec: spec, Out: out, Command: researchCommand}, configs); err != nil {
			return err
		}
		return nil
	}
	return runFactorReplayCommand(ctx, opts, spec, configs, nil, out)
}

// researchCommand is the run manifest's command name of `research --out`.
const researchCommand = "research"

func runFactorReplayCommand(ctx context.Context, opts RunOptions, spec *config.Spec, configs []runner.Config, factory FactorSinkFactory, out io.Writer) (resultErr error) {
	stopProfiles, profileErr := startProfilesFor(opts.CPUProfile, opts.MemProfile)
	if profileErr != nil {
		return profileErr
	}
	if stopProfiles != nil {
		defer stopProfiles()
	}
	configs, cleanup, prepareErr := prepareFactorStorageInputs(ctx, opts.Process, spec, configs)
	if prepareErr != nil {
		return prepareErr
	}
	defer func() { resultErr = errors.Join(resultErr, cleanup()) }()
	results, err := runFactorConfigs(ctx, opts.Root, configs, factory, out)
	if err != nil {
		return err
	}
	return writeFactorResults(out, results)
}

func writeFactorResults(out io.Writer, results []runner.Result) error {
	if len(results) == 1 {
		return json.NewEncoder(out).Encode(results[0])
	}
	return json.NewEncoder(out).Encode(results)
}
