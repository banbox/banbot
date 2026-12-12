package report

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"gopkg.in/yaml.v3"
)

// GridLimit bounds both the parameter dimensions and the combinations of one grid run.
const GridLimit = 64

// BatchInfo marks a task as one member of a parameter grid batch.
type BatchInfo struct {
	BatchID     string             `json:"batchId,omitempty"`
	BatchSize   int                `json:"batchSize,omitempty"`
	BatchParams map[string]float64 `json:"batchParams,omitempty"`
}

// WithBatch carries the batch marker of a task over to a rewritten info payload.
func WithBatch(task *ormu.Task, info string) string {
	var batch BatchInfo
	if json.Unmarshal([]byte(task.Info), &batch) != nil || batch.BatchID == "" {
		return info
	}
	fields := make(map[string]json.RawMessage)
	if info != "" && (json.Unmarshal([]byte(info), &fields) != nil || fields == nil) {
		encoded, _ := json.Marshal(info)
		fields = map[string]json.RawMessage{"info": encoded}
	}
	for key, value := range map[string]any{"batchId": batch.BatchID, "batchSize": batch.BatchSize, "batchParams": batch.BatchParams} {
		fields[key], _ = json.Marshal(value)
	}
	raw, _ := json.Marshal(fields)
	return string(raw)
}

// legacyFlag reports whether arg is one of the single-dash spellings older web runs recorded;
// reruns write them as --flag.
func legacyFlag(arg string) bool {
	switch arg {
	case "-out", "-config", "-separate", "-prg", "-no-default":
		return true
	}
	return false
}

// RerunArgs preserves the recorded flags of a backtest, changing only the output and config
// destinations. Recorded single-dash spellings of the web flags are rewritten to the --flag form.
func RerunArgs(original, newPath, fallback string) (string, error) {
	if original == "" {
		return fallback, nil
	}
	args := strings.Split(original, " ")
	for i, arg := range args {
		if legacyFlag(arg) {
			args[i] = "-" + arg
		}
	}
	output, input := false, false
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--out", "--config":
			if i+1 >= len(args) || !strings.HasPrefix(args[i+1], "$backtest/") {
				return "", fmt.Errorf("invalid recorded backtest %s path", args[i])
			}
			if args[i] == "--out" && !output {
				suffix := ""
				if strings.HasSuffix(args[i+1], "/run") && strings.Contains(fallback, "--out "+newPath+"/run ") {
					suffix = "/run"
				}
				args[i+1], output = newPath+suffix, true
			} else if args[i] == "--config" && !input {
				args[i+1], input = newPath+"/config.yml", true
			} else {
				return "", fmt.Errorf("duplicate recorded backtest flag %s", args[i])
			}
			i++
		}
	}
	if !output || !input {
		return "", errors.New("recorded backtest is missing --out or --config")
	}
	return strings.Join(args, " "), nil
}

// ExpandGrid expands the parameter dimensions into one row per combination.
func ExpandGrid(dimensions map[string][]float64) ([]map[string]float64, error) {
	if len(dimensions) == 0 || len(dimensions) > GridLimit {
		return nil, fmt.Errorf("grid must define 1 to %d parameter dimensions", GridLimit)
	}
	keys := make([]string, 0, len(dimensions))
	size := 1
	for key, values := range dimensions {
		if strings.TrimSpace(key) != key || key == "" || len(values) == 0 {
			return nil, fmt.Errorf("grid parameter %q requires a name and values", key)
		}
		if len(values) > GridLimit/size {
			return nil, fmt.Errorf("grid exceeds %d combinations", GridLimit)
		}
		seen := make(map[float64]bool, len(values))
		for _, value := range values {
			if math.IsNaN(value) || math.IsInf(value, 0) || seen[value] {
				return nil, fmt.Errorf("grid parameter %q requires distinct finite values", key)
			}
			seen[value] = true
		}
		keys = append(keys, key)
		size *= len(values)
	}
	slices.Sort(keys)
	rows := make([]map[string]float64, size)
	for i := range rows {
		rows[i] = make(map[string]float64, len(keys))
		index := i
		for _, key := range keys {
			values := dimensions[key]
			rows[i][key] = values[index%len(values)]
			index /= len(values)
		}
	}
	return rows, nil
}

// GridYAML writes the values of one grid row into the run policy parameters of a configuration.
func GridYAML(raw []byte, values map[string]float64) ([]byte, error) {
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	policies, _ := fields["run_policy"].([]any)
	seen := make(map[string]bool, len(values))
	for field, value := range values {
		policyIndex, name := 0, field
		if strings.HasPrefix(field, "run_policy.") {
			parts := strings.SplitN(field, ".", 4)
			if len(parts) != 4 || parts[2] != "params" {
				return nil, fmt.Errorf("invalid policy parameter %q", field)
			}
			var err error
			policyIndex, err = strconv.Atoi(parts[1])
			if err != nil || policyIndex < 0 {
				return nil, fmt.Errorf("invalid policy index in %q", field)
			}
			name = parts[3]
		} else if len(policies) != 1 {
			return nil, fmt.Errorf("%q must identify a policy as run_policy.<index>.params.<name>", field)
		}
		if name == "" || policyIndex >= len(policies) {
			return nil, fmt.Errorf("invalid policy parameter %q", field)
		}
		policy, _ := policies[policyIndex].(map[string]any)
		if policy == nil || policy["engine"] == config.EngineFactor {
			return nil, fmt.Errorf("%q must select a time-series policy", field)
		}
		key := strconv.Itoa(policyIndex) + ":" + name
		if seen[key] {
			return nil, fmt.Errorf("duplicate grid parameter %q", field)
		}
		seen[key] = true
		params, _ := policy["params"].(map[string]any)
		if params == nil {
			params = make(map[string]any)
			policy["params"] = params
		}
		params[name] = value
	}
	return yaml.Marshal(fields)
}
