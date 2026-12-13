package ledger

import (
	"errors"
	"math"

	"github.com/banbox/banbot/execution/dnum"
)

func DecimalBoundary(value float64) (dnum.Dec, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return dnum.Zero, errors.New("execution: nonfinite banexg numeric value")
	}
	return dnum.NewFromFloat(value), nil
}
