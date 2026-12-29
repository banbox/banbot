package entry

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/banbox/banbot/internal/fsroot"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/script/stratjs"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func factorBacktestMode(spec *config.Spec) (runner.Mode, error) {
	u := spec.View()
	mode := runner.Events
	if configured, ok := u.Execution["mode"].(string); ok {
		mode = runner.Mode(configured)
	}
	if mode != runner.Weights && mode != runner.Events {
		return "", errors.New("backtest execution.mode must be weights or events")
	}
	if mode != runner.Events && slices.Contains(spec.Engines(), config.EngineTimeSeries) {
		return "", errors.New("mixed backtest requires execution.mode: events")
	}
	return mode, nil
}

// ValidateBacktestRunSpec checks replay inputs and strategy registration before
// Web or MCP queues the backtest.
func ValidateBacktestRunSpec(spec *config.Spec) error {
	return validateBacktestRunSpec(spec, nil)
}

// validateBacktestRunSpec is ValidateBacktestRunSpec accepting also the strategy names known reports.
func validateBacktestRunSpec(spec *config.Spec, known func(string) bool) error {
	if spec == nil {
		return errors.New("backtest RunSpec is required")
	}
	engine, err := engineForSpec(spec)
	if err != nil {
		return err
	}
	if _, err := engine.Plan(spec, CommandBacktest); err != nil {
		return err
	}
	if err := validateAdviceRecording(spec); err != nil {
		return err
	}
	return validateBacktestStrategyNames(spec, known)
}

// validateAdviceRecording refuses a backtest that replays a recording which is not there.
func validateAdviceRecording(spec *config.Spec) error {
	cfg := spec.View()
	if cfg.AdviceMode() != config.AdviceReplay || cfg.AIAdvice.Replay.File == "" {
		return nil
	}
	path := spec.ParsePath(cfg.AIAdvice.Replay.File)
	info, err := os.Stat(path)
	if err == nil && !info.IsDir() {
		return nil
	}
	if abs, absErr := filepath.Abs(path); absErr == nil {
		path = abs
	}
	reason := "is a directory"
	if errors.Is(err, fs.ErrNotExist) {
		reason = "does not exist"
	} else if err != nil {
		reason = "cannot be read"
	}
	return errs.New(core.ErrBadConfig, config.NewIssue(config.CodeInvalidValue, "ai_advice.replay.file",
		"ai_advice.replay.file: the advice recording %s %s; mode replay applies an exported recording (JSONL)", path, reason))
}

func validateBacktestStrategyNames(spec *config.Spec, known func(string) bool) error {
	// Script strategies resolve against the active workspace store at runtime.
	var issues []config.Issue
	for i, policy := range spec.View().Policies {
		if policy == nil || !policy.IsEngine(config.EngineTimeSeries) || strings.HasPrefix(policy.Name, stratjs.Prefix) {
			continue
		}
		if _, ok := strat.GetStrategyFactory(policy.Name); !ok && (known == nil || !known(policy.Name)) {
			issues = append(issues, *config.NewIssue(CodeStrategyNotFound, fmt.Sprintf("run_policy[%d].name", i),
				"strategy not found: %s (build and run the strategy project that registers it)", policy.Name))
		}
	}
	if len(issues) > 0 {
		return errs.New(core.ErrBadConfig, &config.IssueList{Issues: issues})
	}
	return nil
}

// validatedFactorBacktestConfigs is the resource-free boundary shared by
// preflight and execution. Storage inputs are assembled only after it succeeds.
func validatedFactorBacktestConfigs(spec *config.Spec) ([]runner.Config, error) {
	mode, err := factorBacktestMode(spec)
	if err != nil {
		return nil, err
	}
	configs, err := buildFactorConfigs(spec, mode)
	if err != nil {
		return nil, err
	}
	if err := validateFactorReplayConfigs(configs); err != nil {
		return nil, err
	}
	if err := validateAccountHistoryPaths(spec, configs); err != nil {
		return nil, err
	}
	return configs, nil
}

func validateFactorReplayConfigs(configs []runner.Config) error {
	for _, c := range configs {
		if err := runner.ValidateReplayConfig(c, len(c.Chunks) > 0); err != nil {
			return err
		}
	}
	return nil
}

// unifiedFactorBacktestOutputContext replays the factor strategies of the environment, optionally with the
// time-series guests of a Composite on the shared account and clock. configs are the validated strategies of the
// plan (nil = validated here).
func unifiedFactorBacktestOutputContext(ctx context.Context, env *BacktestEnv, configs []runner.Config) (resultErr *errs.Error) {
	opts, spec, out := env.Options, env.Spec, env.Out
	command := cmp.Or(env.Command, string(CommandBacktest))
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	if configs == nil {
		var err error
		if configs, err = validatedFactorBacktestConfigs(spec); err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
	}
	stopProfiles, profileErr := startProfilesFor(opts.CPUProfile, opts.MemProfile)
	if profileErr != nil {
		return profileErr
	}
	if stopProfiles != nil {
		defer stopProfiles()
	}
	configs, cleanup, skippedPairs, err := prepareFactorStorageInputsReport(ctx, opts.Process, spec, configs)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	joinError := func(cause error, code int) {
		if cause == nil {
			return
		}
		var primary error
		if resultErr != nil {
			primary = resultErr
		}
		// errs.New unwraps the first nested *errs.Error, discarding joined
		// siblings. Preserve the complete failure text at this API boundary.
		resultErr = errs.NewMsg(code, "%v", errors.Join(primary, cause))
	}
	storageClosed := false
	closeStorage := func() error {
		if storageClosed {
			return nil
		}
		storageClosed = true
		return cleanup()
	}
	defer func() { joinError(closeStorage(), core.ErrRunTime) }()
	base := opts.Out
	if strings.HasPrefix(base, "$") || strings.HasPrefix(base, "@") {
		dir := config.ResolveDataDir(opts.Load.DataDir)
		if dir == "" {
			return errs.NewMsg(core.ErrBadConfig, "DataDir is required for prefixed output paths")
		}
		base = config.NewSpecWithDirs(nil, dir, "").ParsePath(base)
	}
	if base == "" {
		dir := opts.Load.DataDir
		if dir == "" {
			dir = os.Getenv("BanDataDir")
		}
		if dir == "" {
			if len(configs[0].Chunks) > 0 {
				dir = filepath.Dir(configs[0].Chunks[0].Path)
			} else if snapshot, snapshotErr := spec.ForRuntime(); snapshotErr == nil {
				dir = snapshot.DataDir()
			}
		}
		base = filepath.Join(dir, "backtest", "factor")
	}
	path, err := config.AllocateOutputDir(base)
	if err != nil {
		return errs.New(core.ErrIOWriteFail, err)
	}
	raw, err := spec.EffectiveYAML(true)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if err := config.WriteConfigAtomic(filepath.Join(path, "config.yml"), nil, raw); err != nil {
		return errs.New(core.ErrIOWriteFail, err)
	}
	if err := writeResolvedFactorConfig(filepath.Join(path, "resolved.json"), spec, configs); err != nil {
		return errs.New(core.ErrIOWriteFail, err)
	}
	file, err := os.OpenFile(filepath.Join(path, "events.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return errs.New(core.ErrIOWriteFail, err)
	}
	// Only the file side is buffered; stdout (out) keeps per-event delivery because
	// bansite derives progress and the run start time from the decision events.
	// Every exit path (return, error, panic unwinding) reaches the deferred finish,
	// whose Sync flushes the buffer before the file is closed.
	events := newBufferedEventFile(file)
	var results []runner.Result
	defer func() {
		resultErr = finishUnifiedFactorBacktestSkipped(path, command, events, closeStorage, results, resultErr, skippedPairs)
	}()
	for i := range configs {
		configs[i].ArtifactPath = filepath.Join(path, fmt.Sprintf("strategy-%d.json", i+1))
		// the output directory is the host's choice (--out / run directory), not the configuration's
		files, withErr := fsroot.RootOf(configs[i].Files).With(path)
		if withErr != nil {
			return errs.New(core.ErrIOWriteFail, withErr)
		}
		configs[i].Files = fsroot.GrantOf(files)
	}
	var writer io.Writer = events
	if out != nil {
		writer = io.MultiWriter(events, out)
	}
	if len(env.guests) > 0 {
		results, err = runMixedFactorConfigs(ctx, env.Options.Root, spec, configs, env.guests, writer)
	} else {
		results, err = runFactorConfigs(ctx, env.Options.Root, configs, nil, writer)
	}
	if err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	if out != nil {
		if err := writeFactorResults(out, results); err != nil {
			return errs.New(core.ErrIOWriteFail, err)
		}
	}
	return nil
}

// eventsFile is the events.jsonl handle finishUnifiedFactorBacktest syncs and closes.
type eventsFile interface {
	Sync() error
	Close() error
}

// bufferedEventFile batches the many small JSON event lines into large file writes
// (one write syscall per line dominated statarb runs). Bytes and order are
// unchanged; Sync flushes first, so Sync+Close persists everything written.
type bufferedEventFile struct {
	*os.File
	buffer *bufio.Writer
}

func newBufferedEventFile(file *os.File) *bufferedEventFile {
	return &bufferedEventFile{File: file, buffer: bufio.NewWriterSize(file, 1<<20)}
}

func (f *bufferedEventFile) Write(p []byte) (int, error) { return f.buffer.Write(p) }

func (f *bufferedEventFile) Sync() error {
	return errors.Join(f.buffer.Flush(), f.File.Sync())
}

// Completion includes closing the output and storage runtime. Publish the
// aggregate status only after both have joined, preserving every failure.
func finishUnifiedFactorBacktest(path string, file eventsFile, cleanup func() error, results []runner.Result, resultErr *errs.Error) *errs.Error {
	return finishUnifiedFactorBacktestSkipped(path, string(CommandBacktest), file, cleanup, results, resultErr, nil)
}

// finishUnifiedFactorBacktestSkipped writes run.json; skipped (pool members without stored data inside the window, BtFeatureLevel 9)
// becomes the `skipped_pairs` field, present only when something was skipped so every other run.json stays byte-identical.
func finishUnifiedFactorBacktestSkipped(path, command string, file eventsFile, cleanup func() error, results []runner.Result, resultErr *errs.Error, skipped []download.SkippedPair) *errs.Error {
	joinError := func(cause error, code int) {
		if cause != nil {
			var primary error
			if resultErr != nil {
				primary = resultErr
			}
			resultErr = errs.NewMsg(code, "%v", errors.Join(primary, cause))
		}
	}
	joinError(errors.Join(file.Sync(), file.Close()), core.ErrIOWriteFail)
	joinError(cleanup(), core.ErrRunTime)
	status := "complete"
	var reasons []string
	if resultErr != nil {
		status, reasons = "incomplete", []string{resultErr.Error()}
	}
	for _, result := range results {
		if result.Unresolved > 0 || research.HasError(result.Issues) {
			status = "incomplete"
		}
	}
	// BtFeatureLevel 11: pairs a statarb run skipped (a leg without data in the window) join skipped_pairs; when every pair
	// was skipped the run is a normal no-trade run flagged all_pairs_unavailable. Both fields are omitted otherwise.
	allUnavailable := false
	skipped = slices.Clone(skipped)
	for _, result := range results {
		for _, pair := range result.Pairs {
			if pair.Unavailable != "" {
				skipped = append(skipped, download.SkippedPair{Symbol: pair.UnavailableLeg, Reason: pair.Unavailable, Pair: pair.Y + "/" + pair.X})
			}
		}
		allUnavailable = allUnavailable || result.AllPairsUnavailable
	}
	artifact := struct {
		Version int
		Status  string
		Errors  []string `json:",omitempty"`
		Results []runner.Result
		// SkippedPairs: pool members the engine left out for this window (no stored klines inside it); omitted when none
		SkippedPairs []download.SkippedPair `json:"skipped_pairs,omitempty"`
		// AllPairsUnavailable: every statarb pair was skipped, no trades (BtFeatureLevel 11)
		AllPairsUnavailable bool `json:"all_pairs_unavailable,omitempty"`
	}{1, status, reasons, results, skipped, allUnavailable}
	body, err := json.Marshal(artifact)
	if err == nil {
		if writeErr := config.WriteConfigAtomic(filepath.Join(path, "run.json"), nil, append(body, '\n')); writeErr != nil {
			err = writeErr
		}
	}
	joinError(err, core.ErrIOWriteFail)
	// the manifest indexes the directory last, once every artifact is complete (research.RunManifest)
	joinError(writeRunManifest(path, command, status, len(results)), core.ErrIOWriteFail)
	return resultErr
}

// writeRunManifest writes run-manifest.json, the versioned index of the run directory.
func writeRunManifest(path, command, status string, strategies int) error {
	manifest, err := research.BuildRunManifest(os.DirFS(path), command, status, strategies)
	if err != nil {
		return err
	}
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	if writeErr := config.WriteConfigAtomic(filepath.Join(path, research.RunManifestFile), nil, append(body, '\n')); writeErr != nil {
		return writeErr
	}
	return nil
}
