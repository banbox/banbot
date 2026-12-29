package research

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"github.com/banbox/banexg/errs"
)

// ErrPreflightUnavailable means the server has no static preflight to inspect a backtest with.
var ErrPreflightUnavailable = errors.New("static preflight is not configured")

// LoadRunSpec loads config files into a run spec, its task-list config and effective YAML. preflight
// is the unified backtest preflight; the factor engine cannot run without it.
func LoadRunSpec(dataDir string, env config.EnvPolicy, paths []string, preflight func(*config.Spec) error) (*config.Spec, *config.Config, []byte, error) {
	spec, err := config.LoadSpec(&config.LoadOptions{Configs: paths, NoDefault: true, DataDir: dataDir, Env: env}, false)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(spec.View().Policies) == 0 {
		return nil, nil, nil, errs.NewMsg(errs.CodeParamRequired, "run_policy is required")
	}
	if preflight != nil {
		if err := preflight(spec); err != nil {
			return nil, nil, nil, err
		}
	} else if slices.Contains(spec.Engines(), config.EngineFactor) {
		return nil, nil, nil, fmt.Errorf("unified backtest preflight is not configured")
	}
	// This view supplies task-list metadata only. The runnable config remains the complete RunSpec.
	cfg := report.TaskConfig(spec)
	if slices.Contains(spec.Engines(), config.EngineTimeSeries) {
		if err := runcfg.ValidateTimeSeries(cfg); err != nil {
			return nil, nil, nil, err
		}
	}
	raw, exportErr := spec.EffectiveYAML(false)
	return spec, cfg, raw, exportErr
}

// InspectBacktest validates inline editor YAML without queueing it and adds the stored K-line coverage.
// projectPath resolves the project paths inline files are prepared against.
func InspectBacktest(ctx context.Context, deps *data.RuntimeDeps, dataDir string, env config.EnvPolicy, projectPath func(string) (string, error), configs map[string]string, paths []string,
	inspect func(*config.Spec) (*Inspection, error)) (*Inspection, error) {
	if inspect == nil {
		return nil, ErrPreflightUnavailable
	}
	dir, files, err := runcfg.Prepare(projectPath, configs, paths)
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	spec, specErr := config.LoadSpec(&config.LoadOptions{Configs: files, NoDefault: true, DataDir: dataDir, Env: env}, false)
	if specErr != nil {
		return nil, specErr
	}
	inspection, err := inspect(spec)
	if err != nil {
		return nil, err
	}
	if slices.Contains(spec.Engines(), config.EngineTimeSeries) {
		if err := runcfg.ValidateTimeSeries(report.TaskConfig(spec)); err != nil {
			return nil, err
		}
	}
	inspection.Origins = spec.Origins()
	inspection.RemapSources(files, paths)
	if slices.Contains(inspection.Engines, config.EngineTimeSeries) {
		coverCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		inspection.DataCoverage, inspection.DataChecked = BacktestCoverage(coverCtx, deps, dataDir, report.TaskConfig(spec), spec.View().Policies, spec.Engines())
		if inspection.DataChecked {
			inspection.Warnings = slices.DeleteFunc(inspection.Warnings, func(issue PreflightIssue) bool { return issue.Code == "data_not_checked" })
		}
	}
	inspection.DataCheck = NewDataCheck(report.TaskConfig(spec), inspection.DataCoverage, inspection.DataChecked)
	if len(inspection.DataCoverage) > 0 {
		// coverage was looked at: the static warning must not say it was not
		for i, issue := range inspection.Warnings {
			if issue.Code == "data_not_checked" {
				inspection.Warnings[i].Message = "Data coverage was only partly checked (see data_check); archive identity, market metadata and live readiness are not checked."
			}
		}
	}
	return inspection, nil
}
