// Package capweight reads the capital_weight of a run_policy entry, which a policy that names its engine holds in a
// typed field and one without `engine` keeps among its open parameters.
package capweight

import (
	"fmt"
	"math"
	"strconv"
)

// Invalid is the refusal of a written weight that is not usable; the argument is the strategy name.
const Invalid = "run_policy %q: capital_weight must be a number between 0 and 1"

// Read returns the written weight: typed, else more["capital_weight"]. written is false when there is none; valid is
// false for one that is not a number in [0, 1].
func Read(typed *float64, more map[string]any) (weight float64, written, valid bool) {
	if typed != nil {
		weight = *typed
	} else {
		value, ok := more["capital_weight"]
		if !ok {
			return 0, false, true
		}
		var err error
		if weight, err = strconv.ParseFloat(fmt.Sprint(value), 64); err != nil {
			weight = math.NaN()
		}
	}
	if !(weight >= 0 && weight <= 1) {
		return 0, true, false
	}
	return weight, true, true
}
