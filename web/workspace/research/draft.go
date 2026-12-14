package research

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"gopkg.in/yaml.v3"
)

// DataDraftWindow selects the instrument window a data backtest draft replays.
type DataDraftWindow struct {
	Timeframe      string
	StartMS, EndMS int64
}

func setWindow(fields map[string]any, start, end int64) {
	delete(fields, "timerange")
	fields["time_start"] = time.UnixMilli(start).UTC().Format(time.RFC3339Nano)
	fields["time_end"] = time.UnixMilli(end).UTC().Format(time.RFC3339Nano)
}

// DataDraft narrows a configuration to one instrument of one of its markets: the time-series
// policies keep only that pair, timeframe and market. The configuration must define the market.
func DataDraft(raw []byte, args DataDraftWindow, pair, market string) ([]byte, error) {
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	policies, _ := fields["run_policy"].([]any)
	var selected []any
	for _, value := range policies {
		policy, _ := value.(map[string]any)
		engine, _ := policy["engine"].(string)
		if policy == nil || (engine != "" && engine != config.EngineTimeSeries) {
			continue
		}
		policy["pairs"] = []string{pair}
		policy["markets"] = []string{market}
		policy["run_timeframes"] = []string{args.Timeframe}
		delete(policy, "filters")
		selected = append(selected, policy)
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("configure a time-series strategy before starting a K-line backtest")
	}
	if markets, _ := fields["markets"].(map[string]any); markets[market] == nil {
		return nil, fmt.Errorf("the configuration does not define market %s", market)
	}
	fields["run_policy"] = selected
	fields["pairs"] = []string{pair}
	fields["run_timeframes"] = []string{args.Timeframe}
	delete(fields, "pairlists")
	delete(fields, "pairmgr")
	delete(fields, "historical_coverage")
	setWindow(fields, args.StartMS, args.EndMS)
	return yaml.Marshal(fields)
}

// TrialDraft turns an optimization snapshot and one trial into the backtest configuration that replays it.
func TrialDraft(raw []byte, trial opt.WorkbenchTrial) ([]byte, error) {
	if trial.StartMS <= 0 || trial.StartMS >= trial.EndMS {
		return nil, fmt.Errorf("trial time window is unavailable")
	}
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	var policy map[string]any
	if trial.ReplayPolicy != "" && trial.ReplayPairs != nil {
		if err := yaml.Unmarshal([]byte(trial.ReplayPolicy), &policy); err != nil || policy == nil {
			return nil, fmt.Errorf("trial policy snapshot is invalid")
		}
		fields["pairs"] = *trial.ReplayPairs
	} else {
		var err error
		policy, err = legacyTrialPolicy(fields, trial)
		if err != nil {
			return nil, err
		}
	}
	fields["run_policy"] = []any{policy}
	setWindow(fields, trial.StartMS, trial.EndMS)
	return yaml.Marshal(fields)
}

func legacyTrialPolicy(fields map[string]any, trial opt.WorkbenchTrial) (map[string]any, error) {
	group, key, _ := strings.Cut(trial.Group, " · ")
	parts := strings.SplitN(key, "/", 3)
	policies, _ := fields["run_policy"].([]any)
	index, err := strconv.Atoi(group)
	if err != nil || index < 1 || index > len(policies) || len(parts) != 3 {
		return nil, fmt.Errorf("trial policy could not be identified in the optimization snapshot")
	}
	policy, _ := policies[index-1].(map[string]any)
	name, direction, _ := strings.Cut(parts[0], ":")
	if policy == nil || policy["name"] != name {
		return nil, fmt.Errorf("trial strategy does not match the optimization snapshot")
	}
	switch direction {
	case "l":
		policy["dirt"] = "long"
	case "s":
		policy["dirt"] = "short"
	default:
		delete(policy, "dirt")
	}
	if parts[1] != "" {
		policy["run_timeframes"] = strings.Split(parts[1], "|")
	}
	if parts[2] != "" {
		policy["pairs"] = strings.Split(parts[2], "|")
	}
	params, _ := policy["params"].(map[string]any)
	if params == nil {
		params = make(map[string]any)
	}
	for key, value := range trial.Params {
		params[key] = value
	}
	policy["params"] = params
	return policy, nil
}

// OptimizeDraft turns the configuration snapshot of a finished backtest into the draft of an optimization of
// the same window. startAt and stopAt are the task window; hasConfig tells whether the task kept its own config.
func OptimizeDraft(snapshot string, startAt, stopAt int64, hasConfig bool) ([]byte, int64, int64, error) {
	// the snapshot is only read to build a draft; submitting the draft validates it strictly
	spec, warnings, err := config.ParseStored([]byte(snapshot), "task.yml", config.EnvDisabled())
	if err != nil {
		return nil, 0, 0, fmt.Errorf("saved backtest configuration is invalid")
	}
	config.LogStoredWarnings("task.yml", warnings)
	cfg := spec.View()
	if len(cfg.TimeSeriesPolicies()) == 0 {
		return nil, 0, 0, fmt.Errorf("optimization requires a time-series strategy")
	}
	start, end := startAt, stopAt
	// Imported legacy reports can have day-aligned task metadata.
	if !hasConfig {
		root := cfg
		if root.TimeStart != "" && root.TimeEnd != "" {
			start, _ = btime.ParseTimeMS(root.TimeStart)
			end, _ = btime.ParseTimeMS(root.TimeEnd)
		} else if root.TimeStart == "" && root.TimeRangeRaw != "" {
			start, end, _ = config.ParseTimeRange(root.TimeRangeRaw)
		}
	}
	if start <= 0 || end <= start {
		return nil, 0, 0, fmt.Errorf("backtest time window is unavailable")
	}
	var fields map[string]any
	if err := yaml.Unmarshal([]byte(snapshot), &fields); err != nil {
		return nil, 0, 0, fmt.Errorf("saved backtest configuration is invalid")
	}
	setWindow(fields, start, end)
	raw, yamlErr := yaml.Marshal(fields)
	return raw, start, end, yamlErr
}
