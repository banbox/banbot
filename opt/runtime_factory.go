package opt

import (
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// BacktestFactory creates one isolated backtest runtime from an owned config
// snapshot. The cleanup function releases only state created for that run.
type BacktestFactory func(snapshot *config.Snapshot, opts BacktestOptions) (*BackTest, func(), *errs.Error)

func deriveBacktestSnapshot(source *config.Snapshot, startMS, endMS int64, pairs []string,
	policies []*config.RunPolicyConfig) *config.Snapshot {
	if source == nil {
		return nil
	}
	derived := source.Clone()
	cfg := derived.View()
	if cfg == nil {
		return derived
	}
	cfg.TimeRange = &config.TimeTuple{StartMS: startMS, EndMS: endMS}
	cfg.Pairs = slices.Clone(pairs)
	cfg.RunPolicy = make([]*config.RunPolicyConfig, len(policies))
	for i, policy := range policies {
		if policy != nil {
			cfg.RunPolicy[i] = policy.Clone()
		}
	}
	return derived
}

func deriveBacktestSnapshotForPolicies(source *config.Snapshot, policies []*config.RunPolicyConfig) *config.Snapshot {
	if source == nil || source.View() == nil || source.View().TimeRange == nil {
		return nil
	}
	cfg := source.View()
	return deriveBacktestSnapshot(source, cfg.TimeRange.StartMS, cfg.TimeRange.EndMS, cfg.Pairs, policies)
}

// BacktestMode selects what a back-test run produces.
type BacktestMode uint8

const (
	// ModeFull is a reported run: progress bars, status dumps, the run scheduler, order and signal output, the
	// report files in OutDir.
	ModeFull BacktestMode = iota
	// ModeTrial is one evaluation of a hyper-optimization or research run: no progress bars, dumps or detailed order
	// output, no data download, no run scheduler. The caller reads the result from the BTResult.
	ModeTrial
)

// BacktestOptions are the per-run options of a back-test.
type BacktestOptions struct {
	Mode BacktestMode
	// OutDir is the output directory of a full run ("" allocates one under the data directory).
	OutDir string
	// Logger is the logger of the run (nil: the base runtime's logger). A shared TrialRunner forks it into the run,
	// so concurrent runs of one base can log to their own files.
	Logger *zap.Logger
}
