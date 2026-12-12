package report

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm/ormu"
)

// Unified is the run.json aggregate the ordinary backtest command publishes after cleanup.
// Its strategy results are preserved without fabricating legacy TS metrics.
type Unified struct {
	Version int
	Status  string
	Errors  []string `json:",omitempty"`
	Results []runner.Result
}

// BacktestArgs builds the command line of a web backtest run (the arguments after "backtest").
func BacktestArgs(spec *config.RunSpec, taskPath string, separate bool) string {
	outPath := taskPath
	if slices.Contains(spec.Engines(), config.EngineFactor) {
		// The task root owns config/logs; unified entry reserves a fresh run
		// directory below it instead of allocating an unrelated sibling.
		outPath += "/run"
	}
	args := fmt.Sprintf("--out %s --prg uiPrg --no-default --config %s/config.yml", outPath, taskPath)
	if separate {
		args = "--separate " + args
	}
	return args
}

// ReadUnified reads run.json of a task directory or its run subdirectory; (nil, "", nil) means none.
func ReadUnified(base string) (*Unified, string, error) {
	for _, dir := range []string{base, filepath.Join(base, "run")} {
		raw, err := os.ReadFile(filepath.Join(dir, "run.json"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		report, err := DecodeUnified(raw)
		return report, dir, err
	}
	return nil, "", nil
}

// DecodeUnified validates and decodes a run.json payload.
func DecodeUnified(raw []byte) (*Unified, error) {
	var report Unified
	if err := json.Unmarshal(raw, &report); err != nil {
		return nil, fmt.Errorf("unified backtest artifact: %w", err)
	}
	if report.Version != 1 || (report.Status != "complete" && report.Status != "incomplete") {
		return nil, fmt.Errorf("unsupported unified backtest artifact version/status")
	}
	return &report, nil
}

// CollectUnifiedTask builds the task row of a finished unified run found below rootDir/relPath;
// (nil, nil) means the directory holds no unified report.
func CollectUnifiedTask(rootDir, relPath string) (*ormu.Task, error) {
	base, err := ResolveRoot(rootDir, relPath)
	if err != nil {
		return nil, err
	}
	run, reportDir, err := ReadUnified(base)
	if err != nil || run == nil {
		return nil, err
	}
	spec, specErr := config.LoadRunSpec(&config.CmdArgs{Configs: []string{filepath.Join(reportDir, "config.yml")}, NoDefault: true}, false)
	if specErr != nil {
		return nil, specErr
	}
	cfg := TaskConfig(spec)
	status := int64(ormu.BtStatusDone)
	if run.Status != "complete" || len(run.Errors) > 0 || len(run.Results) == 0 {
		status = ormu.BtStatusFail
	}
	for _, result := range run.Results {
		if result.Unresolved > 0 {
			status = ormu.BtStatusFail
		}
	}
	reportPath, err := filepath.Rel(rootDir, reportDir)
	if err != nil {
		return nil, err
	}
	info, err := json.Marshal(map[string]any{"unified": true, "reportPaths": []string{filepath.ToSlash(reportPath)}, "run": run})
	if err != nil {
		return nil, err
	}
	fileInfo, err := os.Stat(filepath.Join(reportDir, "run.json"))
	if err != nil {
		return nil, err
	}
	start, stop := int64(0), int64(0)
	if cfg.TimeRange != nil {
		start, stop = cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	}
	return &ormu.Task{Mode: "backtest", Path: relPath, Strats: strings.Join(cfg.Strats(), ","), Periods: strings.Join(cfg.RunTimeFrames(), ","), Pairs: cfg.ShowPairs(),
		CreateAt: fileInfo.ModTime().UnixMilli(), StartAt: start, StopAt: stop, Status: status, Progress: 1, Info: string(info)}, nil
}

// TaskConfig is the task-list view of a run spec: the root configuration with one policy config per
// run policy. It supplies metadata only; the runnable config remains the complete RunSpec.
func TaskConfig(spec *config.RunSpec) *config.Config {
	u := spec.Config()
	cfg := u.Root.Clone()
	cfg.RunPolicy = nil
	for _, policy := range u.RunPolicy {
		cfg.RunPolicy = append(cfg.RunPolicy, policy.RunPolicyConfig.Clone())
	}
	return cfg
}
