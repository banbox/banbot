// Package strategy describes the strategies the built binary registers.
package strategy

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/pkg/childenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/workspace/fail"
)

// Param is one hyper-parameter a time-series strategy declares.
type Param struct {
	Name    string  `json:"name"`
	Type    string  `json:"type"`
	Default float64 `json:"default"`
	Minimum float64 `json:"minimum"`
	Maximum float64 `json:"maximum"`
}

// Info is the parameter list of a time-series strategy.
type Info struct {
	Name       string  `json:"name"`
	Parameters []Param `json:"parameters"`
}

// Describe inspects a registered strategy or factor definition. engine is "", time_series or factor;
// "" picks the factor definition for a "factor:" name or an unregistered one. The result is an Info
// for a time-series strategy and the factor definition metadata otherwise.
func Describe(name, engine string) (result any, err error) {
	factory, ok := strat.GetStrategyFactory(name)
	switch engine {
	case config.EngineFactor, "":
		if engine == config.EngineFactor || !ok || strings.HasPrefix(name, "factor:") {
			factorName := strings.TrimPrefix(name, "factor:")
			if name == "MomentumVol" {
				factorName = "momentum-vol"
			}
			if metadata, found := runner.DescribeDefinition(factorName); found {
				return metadata, nil
			}
			return nil, fail.NotFound("name", "strategy is not registered")
		}
	case config.EngineTimeSeries:
	default:
		return nil, fail.Invalid("engine", "expected time_series or factor")
	}
	if !ok {
		return nil, fail.NotFound("name", "time-series strategy is not registered")
	}
	defer func() {
		if recover() != nil {
			result, err = nil, fail.Failed("inspection", "name", "strategy could not declare parameters without a run configuration")
		}
	}()
	policy := &config.RunPolicyConfig{Name: name}
	factory(policy)
	params := policy.HyperParams()
	slices.SortFunc(params, func(a, b *core.Param) int { return strings.Compare(a.Name, b.Name) })
	info := Info{Name: name, Parameters: make([]Param, 0, len(params))}
	for _, p := range params {
		param := Param{Name: p.Name, Type: "number", Default: p.Mean, Minimum: p.Min, Maximum: p.Max}
		if p.IsInt {
			param.Type, param.Minimum, param.Maximum = "integer", math.Ceil(p.Min), math.Floor(p.Max)
		}
		info.Parameters = append(info.Parameters, param)
	}
	return info, nil
}

// Available lists the strategies registered in this executable by running its list_strats tool.
func Available(ctx context.Context) ([]string, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, exe, "tool", "list_strats")
	// the executable holds the user's strategies, whose init() runs: no environment of this process, no HOME
	cleanup, err := childenv.Isolate(cmd, childenv.Strategy())
	if err != nil {
		return nil, fmt.Errorf("list strategies: %w", err)
	}
	defer cleanup()
	output, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("list strategies: %w", err)
	}
	return strings.Split(strings.TrimSpace(string(output)), "\n"), nil
}
