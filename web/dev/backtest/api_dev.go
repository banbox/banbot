package backtest

import (
	"fmt"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"github.com/banbox/banexg/errs"
)

func (s *Handlers) loadBacktestRunSpec(paths []string) (*config.Spec, *config.Config, []byte, error) {
	spec, err := config.LoadSpec(&config.LoadOptions{Configs: paths, NoDefault: true, DataDir: s.DataDir()}, false)
	if err != nil {
		return nil, nil, nil, err
	}
	u := spec.View()
	if len(u.Policies) == 0 {
		return nil, nil, nil, errs.NewMsg(errs.CodeParamRequired, "run_policy is required")
	}
	if s.backtestPreflight != nil {
		if err := s.backtestPreflight(spec); err != nil {
			return nil, nil, nil, err
		}
	} else if slices.Contains(spec.Engines(), config.EngineFactor) {
		return nil, nil, nil, fmt.Errorf("unified backtest preflight is not configured")
	}
	// This view supplies task-list metadata only. The runnable config remains
	// the complete RunSpec and reaches the ordinary unified backtest command.
	cfg := report.TaskConfig(spec)
	if slices.Contains(spec.Engines(), config.EngineTimeSeries) {
		if err := runcfg.ValidateTimeSeries(cfg); err != nil {
			return nil, nil, nil, err
		}
	}
	raw, exportErr := spec.EffectiveYAML(false)
	return spec, cfg, raw, exportErr
}
