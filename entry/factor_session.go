package entry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/expr"
	"github.com/banbox/banbot/factor/runner"
)

// ErrStopReplay ends a ReplayFactorLines early without failing: a line handler returns it once it has what it needs.
var ErrStopReplay = errors.New("stop factor replay")

// ErrNoFactorPolicy reports a run configuration without a factor policy. buildFactorConfigs returns it before any
// other stage, so every factor command (research, factor-values, screen) can tell it from a query failure.
var ErrNoFactorPolicy = errors.New("factor: run_policy contains no factor strategy")

// AmbiguousPolicyError reports several factor policies where one has to be chosen.
type AmbiguousPolicyError struct{ Policies []string }

func (e *AmbiguousPolicyError) Error() string {
	return fmt.Sprintf("the configuration has several factor policies %v: choose one with --policy", e.Policies)
}

// UnknownPolicyError reports a --policy that names no factor policy of the configuration.
type UnknownPolicyError struct {
	Policy   string
	Policies []string
}

func (e *UnknownPolicyError) Error() string {
	return fmt.Sprintf("no factor policy %q: the configuration has %v", e.Policy, e.Policies)
}

// factorSession is one read-only factor replay: the policy configuration the commands `factor-values` and
// `screen` replay through the same code path as `research`.
type factorSession struct {
	// Policy selects the factor policy by strategy id ("" = the only one).
	Policy string
	// Spec replaces the expressions of the selected policy (nil = the configured ones).
	Spec *expr.Spec
	// Adjust edits the selected configuration before the replay (nil = none).
	Adjust func(*runner.Config) error
}

// selectFactorConfig keeps the one factor configuration the session replays.
func (s factorSession) selectFactorConfig(configs []runner.Config) ([]runner.Config, error) {
	ids := make([]string, len(configs))
	for i, c := range configs {
		ids[i] = c.StrategyID
	}
	if len(configs) == 0 {
		return nil, ErrNoFactorPolicy
	}
	pick := -1
	switch {
	case s.Policy != "":
		for i, id := range ids {
			if id == s.Policy {
				pick = i
			}
		}
		if pick < 0 {
			return nil, &UnknownPolicyError{Policy: s.Policy, Policies: ids}
		}
	case len(configs) > 1:
		return nil, &AmbiguousPolicyError{Policies: ids}
	default:
		pick = 0
	}
	chosen := configs[pick]
	if s.Spec != nil {
		spec := expr.CloneSpec(*s.Spec)
		if chosen.Expressions != nil && spec.TimeFrame == "" {
			spec.TimeFrame = chosen.Expressions.TimeFrame
		}
		chosen.Expressions = &spec
		chosen.Definition, chosen.Plan = "", nil
		if _, _, err := runner.CompileDefinition(chosen); err != nil {
			return nil, fmt.Errorf("spec: %w", err)
		}
	}
	if s.Adjust != nil {
		if err := s.Adjust(&chosen); err != nil {
			return nil, err
		}
	}
	return []runner.Config{chosen}, nil
}

// lineWriter hands every complete line written to it to handle; a handle error ends the stream.
type lineWriter struct {
	buf    []byte
	handle func([]byte) error
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			return len(p), nil
		}
		line := w.buf[:i]
		err := w.handle(line)
		w.buf = w.buf[i+1:]
		if err != nil {
			return len(p), err
		}
	}
}

// sessionLeadMargin pads the warm-up of a session replay with calendar slack (holidays, weekends, session gaps).
const sessionLeadMargin = 14 * 86_400_000

// sessionTiming is the replay timing of the selected policy: how long before a window the replay has to start, and
// the decision grid the policy's decisions fall on.
type sessionTiming struct {
	// LeadMS is three times the warm-up of the plan in decision intervals, plus a calendar margin. Windowed operators
	// are then exact; a recursive one (ema) carries the state of a replay that started there.
	LeadMS int64
	// Grid is the decision grid of the run (epoch multiples of the decision interval, the origin of multi-day bars
	// or the bars of a session calendar).
	Grid fcore.GridClock
}

// timing resolves the replay timing of the selected policy of the configuration.
func (s factorSession) timing(opts RunOptions) (sessionTiming, error) {
	spec, loadErr := opts.loadSpec()
	if loadErr != nil {
		return sessionTiming{}, loadErr
	}
	configs, err := buildFactorConfigs(spec, runner.Weights)
	if err != nil {
		return sessionTiming{}, err
	}
	if configs, err = s.selectFactorConfig(configs); err != nil {
		return sessionTiming{}, err
	}
	plan, _, err := runner.CompileDefinition(configs[0])
	if err != nil {
		return sessionTiming{}, err
	}
	return sessionTiming{LeadMS: 3*int64(plan.WarmupLength())*configs[0].DecisionInterval + sessionLeadMargin, Grid: configs[0].GridClock()}, nil
}

// leadMS is how long before a window the replay of the session has to start for the window's values to be
// computed from a warmed-up state (sessionTiming.LeadMS).
func (s factorSession) leadMS(opts RunOptions) (int64, error) {
	t, err := s.timing(opts)
	return t.LeadMS, err
}

// replayFactorLines replays the selected factor policy like a weights-mode `backtest` (same configuration build,
// validation, storage inputs and runner; the factor values and the funnel do not depend on the execution mode,
// and weights needs no paper accounts) and hands every output line to handle. It returns the instrument names of the run
// (sid -> symbol) and the load of the configuration; ErrStopReplay from handle ends the replay without an error.
func replayFactorLines(ctx context.Context, opts RunOptions, session factorSession, handle func(line []byte) error) (symbols map[int32]string, resultErr error) {
	spec, loadErr := opts.loadSpec()
	if loadErr != nil {
		return nil, loadErr
	}
	configs, err := buildFactorConfigs(spec, runner.Weights)
	if err != nil {
		return nil, err
	}
	if configs, err = session.selectFactorConfig(configs); err != nil {
		return nil, err
	}
	if err = validateFactorReplayConfigs(configs); err != nil {
		return nil, err
	}
	if err = validateAccountHistoryPaths(spec, configs); err != nil {
		return nil, err
	}
	configs, cleanup, err := prepareFactorStorageInputs(ctx, opts.Process, spec, configs)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, cleanup()) }()
	symbols = map[int32]string{}
	for _, c := range configs {
		maps.Copy(symbols, c.Snapshot.SIDMap)
	}
	_, err = runFactorConfigs(ctx, opts.Root, configs, nil, &lineWriter{handle: handle})
	if errors.Is(err, ErrStopReplay) {
		err = nil
	}
	return symbols, err
}
