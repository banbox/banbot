package artifact

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"gopkg.in/yaml.v3"
)

// GridLimit caps the dimensions and combinations of a grid and the runs of a batch.
const GridLimit = 64

// ExpandGrid expands parameter dimensions into every combination, in a stable order.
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

// GridYAML overrides time-series policy parameters in an effective configuration. A field is either a bare
// name (single policy) or run_policy.<index>.params.<name>.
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
