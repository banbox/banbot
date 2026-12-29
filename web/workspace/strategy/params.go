// Package strategy describes the strategies the built binary registers.
package strategy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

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
// for a time-series strategy and the factor definition metadata otherwise. After a build replaced the
// executable, the new program answers: this process still holds the strategies it was compiled with.
func Describe(ctx context.Context, name, engine string) (any, error) {
	if !rebuilt() {
		return DescribeRegistered(name, engine)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return describeChild(ctx, name, engine)
}

// started is the executable as it was when the process began.
var started = statExecutable()

var rebuilt = func() bool {
	now := statExecutable()
	return started != nil && now != nil && (now.Size() != started.Size() || !now.ModTime().Equal(started.ModTime()))
}

func statExecutable() os.FileInfo {
	path, err := os.Executable()
	if err != nil {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil
	}
	return info
}

// describeChild runs `tool list_strats --describe` of the current executable file.
var describeChild = func(ctx context.Context, name, engine string) (any, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, exe, "tool", "list_strats", "--describe="+name, "--engine="+engine)
	// same isolation as Available: the user's strategy init() runs in the child
	cleanup, err := childenv.Isolate(cmd, childenv.Strategy())
	if err != nil {
		return nil, fmt.Errorf("describe strategy: %w", err)
	}
	defer cleanup()
	output, err := cmd.Output()
	// the last line is the answer; a strategy package may print while it loads
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	var reply Reply
	if parseErr := json.Unmarshal([]byte(lines[len(lines)-1]), &reply); parseErr != nil {
		return nil, fmt.Errorf("describe strategy with the rebuilt program: %w", errors.Join(err, parseErr))
	}
	if reply.Error != "" {
		return nil, fail.Invalid("name", reply.Error)
	}
	return reply.Result, nil
}

// Reply is the one JSON line `tool list_strats --describe` prints.
type Reply struct {
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// DescribeRegistered is Describe for the strategies compiled into this process.
func DescribeRegistered(name, engine string) (result any, err error) {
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
